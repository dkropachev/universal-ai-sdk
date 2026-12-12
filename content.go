package agents

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"mime"
	"net/url"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	ErrInvalidContent     = errors.New("invalid message content")
	ErrUnsupportedContent = typed(ErrUnsupportedFeature, "unsupported message content feature")
)

// These are SDK admission bounds, not selected-model or provider limits.
const (
	MaxContentBlocks = 64
	MaxContentBytes  = 8 << 20
	MaxImagePixels   = 25_000_000
)

type ContentType string

const (
	ContentText         ContentType = "text"
	ContentImage        ContentType = "image"
	ContentResource     ContentType = "resource"
	ContentResourceLink ContentType = "resource_link"
)

// ContentBlock selects exactly one payload by Type. Text uses Text; other
// variants use their matching pointer. Content is input, never diagnostic data.
type ContentBlock struct {
	Type         ContentType
	Text         string
	Image        *ImageContent
	Resource     *ResourceContent
	ResourceLink *ResourceLinkContent
}

// ImageContent embeds PNG, JPEG or GIF bytes. Supply Data OR Path and the exact
// MediaType. Paths are regular files, resolved against AgentConfig.Directory
// (the process working directory when unset), and read before task acceptance.
// Callers must not mutate input concurrently with a submission call.
type ImageContent struct {
	MediaType string
	Data      []byte
	Path      string
}

// ResourceContent embeds bytes with an absolute identifying URI. The URI is
// metadata and is never fetched by the SDK. Data OR Path is required. Supported
// media types are text/plain (UTF-8), application/pdf and application/octet-stream.
type ResourceContent struct {
	URI       string
	MediaType string
	Data      []byte
	Path      string
}

// ResourceLinkContent is a reference, distinct from embedded content. The SDK
// never downloads it; the native harness and its tools may access references.
// MediaType is optional for custom backends; pinned native bindings reject it.
type ResourceLinkContent struct {
	URI       string
	Name      string
	MediaType string
}

// BackendContentValidator opts a backend into ordered content. It must check
// support without submitting work and be safe for concurrent calls. Requests
// are disposable copies of validated, bounded snapshots. Returning any error
// from a custom validator rejects admission as ErrUnsupportedContent; error
// payloads are not exposed. The built-in SDKRuntime also retains its safe typed
// unavailable category when runtime negotiation prevents content admission.
// Backends must not emit or account attachment contents, paths or identifiers.
// Wrappers must forward this interface when they support Content.
type BackendContentValidator interface {
	ValidateContent(Request) error
}

func copyContent(blocks []ContentBlock) []ContentBlock {
	if blocks == nil {
		return nil
	}
	copy := append([]ContentBlock(nil), blocks...)
	for i := range copy {
		if b := copy[i].Image; b != nil {
			x := *b
			x.Data = bytes.Clone(x.Data)
			copy[i].Image = &x
		}
		if b := copy[i].Resource; b != nil {
			x := *b
			x.Data = bytes.Clone(x.Data)
			copy[i].Resource = &x
		}
		if b := copy[i].ResourceLink; b != nil {
			x := *b
			copy[i].ResourceLink = &x
		}
	}
	return copy
}

func snapshotContent(ctx context.Context, directory string, blocks []ContentBlock) ([]ContentBlock, error) {
	if len(blocks) == 0 || len(blocks) > MaxContentBlocks {
		return nil, ErrInvalidContent
	}
	result := make([]ContentBlock, len(blocks))
	remaining, substantive := MaxContentBytes, false
	for i, block := range blocks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		bad := func() ([]ContentBlock, error) { return nil, fmt.Errorf("%w at block %d", ErrInvalidContent, i) }
		payloads := 0
		for _, present := range []bool{block.Image != nil, block.Resource != nil, block.ResourceLink != nil} {
			if present {
				payloads++
			}
		}
		x := ContentBlock{Type: block.Type}
		switch block.Type {
		case ContentText:
			if payloads != 0 || !utf8.ValidString(block.Text) || len(block.Text) > remaining {
				return bad()
			}
			x.Text = block.Text
			remaining -= len(block.Text)
			substantive = substantive || strings.TrimSpace(block.Text) != ""
		case ContentImage:
			if payloads != 1 || block.Image == nil || block.Text != "" {
				return bad()
			}
			v := *block.Image
			if v.MediaType != "image/png" && v.MediaType != "image/jpeg" && v.MediaType != "image/gif" {
				return bad()
			}
			data, err := contentBytes(ctx, directory, v.Path, v.Data, remaining)
			if err != nil {
				return nil, err
			}
			config, format, err := image.DecodeConfig(bytes.NewReader(data))
			if err != nil || "image/"+format != v.MediaType || config.Width <= 0 || config.Height <= 0 || int64(config.Width) > MaxImagePixels/int64(config.Height) {
				return bad()
			}
			v.Path, v.Data = "", data
			x.Image = &v
			remaining -= len(data)
			substantive = true
		case ContentResource:
			if payloads != 1 || block.Resource == nil || block.Text != "" {
				return bad()
			}
			v := *block.Resource
			if !validContentURI(v.URI) || len(v.URI) > remaining {
				return bad()
			}
			if v.MediaType != "text/plain" && v.MediaType != "application/pdf" && v.MediaType != "application/octet-stream" {
				return bad()
			}
			remaining -= len(v.URI)
			data, err := contentBytes(ctx, directory, v.Path, v.Data, remaining)
			if err != nil {
				return nil, err
			}
			if v.MediaType == "text/plain" && !utf8.Valid(data) || v.MediaType == "application/pdf" && !bytes.HasPrefix(data, []byte("%PDF-")) {
				return bad()
			}
			v.Path, v.Data = "", data
			x.Resource = &v
			remaining -= len(data)
			substantive = true
		case ContentResourceLink:
			if payloads != 1 || block.ResourceLink == nil || block.Text != "" {
				return bad()
			}
			v := *block.ResourceLink
			if !validContentURI(v.URI) || !validContentString(v.Name, 1024) || strings.TrimSpace(v.Name) == "" || len(v.MediaType) > 256 {
				return bad()
			}
			if v.MediaType != "" {
				media, params, err := mime.ParseMediaType(v.MediaType)
				kind, subtype, hasSubtype := strings.Cut(media, "/")
				if err != nil || !hasSubtype || kind == "" || subtype == "" || len(params) != 0 || media != v.MediaType {
					return bad()
				}
			}
			size := len(v.URI) + len(v.Name) + len(v.MediaType)
			if size > remaining {
				return bad()
			}
			remaining -= size
			x.ResourceLink = &v
			substantive = true
		default:
			return bad()
		}
		result[i] = x
	}
	if !substantive {
		return nil, ErrInvalidContent
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func validContentString(s string, limit int) bool {
	return len(s) <= limit && utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
}

func validContentURI(s string) bool {
	if !validContentString(s, 4096) {
		return false
	}
	u, err := url.Parse(s)
	return err == nil && u.IsAbs() && u.User == nil && (u.Scheme != "http" && u.Scheme != "https" || u.Host != "")
}

func contentBytes(ctx context.Context, directory, path string, data []byte, remaining int) ([]byte, error) {
	if (path == "") == (data == nil) {
		return nil, ErrInvalidContent
	}
	if path == "" {
		if len(data) == 0 || len(data) > remaining {
			return nil, ErrInvalidContent
		}
		return bytes.Clone(data), nil
	}
	if !validContentString(path, 4096) {
		return nil, ErrInvalidContent
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(directory, path)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := openContentFile(path)
	if err != nil {
		return nil, ErrInvalidContent
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Size() <= 0 || stat.Size() > int64(remaining) {
		return nil, ErrInvalidContent
	}
	var result bytes.Buffer
	reader := io.LimitReader(file, int64(remaining)+1)
	buffer := make([]byte, 64<<10)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, err := reader.Read(buffer)
		if result.Len()+n > remaining {
			return nil, ErrInvalidContent
		}
		result.Write(buffer[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, ErrInvalidContent
		}
	}
	if result.Len() == 0 {
		return nil, ErrInvalidContent
	}
	return result.Bytes(), nil
}

func checkBackendContent(backend Backend, request Request) error {
	v, ok := backend.(BackendContentValidator)
	if !ok {
		return ErrUnsupportedContent
	}
	request.Agent = copyConfig(request.Agent)
	request.Content = copyContent(request.Content)
	// Only the concrete built-in runtime has SDK-owned error producers. Never
	// infer trust from an arbitrary validator's error type, fields or chain;
	// custom backends and wrappers retain the opaque rejection contract.
	if native, ok := backend.(*SDKRuntime); ok {
		return native.ValidateContent(request)
	}
	if v.ValidateContent(request) != nil {
		return ErrUnsupportedContent
	}
	return nil
}
