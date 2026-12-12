package agents

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// ValidateContent checks the initialized native binding's content transport.
// It makes no model request and does not claim selected-model media support.
func (r *SDKRuntime) ValidateContent(request Request) error {
	r.mu.Lock()
	n := r.agents[request.AgentID]
	r.mu.Unlock()
	if n == nil {
		return ErrUnsupportedContent
	}
	return n.checkContent(request.Content)
}

func (n *nativeAgent) checkContent(content []ContentBlock) error {
	for _, block := range content {
		switch block.Type {
		case ContentText:
		case ContentImage:
			if n.config.Provider == Antigravity && !n.promptImages {
				return &Error{Kind: ErrUnavailable, Provider: Antigravity, Operation: "content", cause: ErrUnsupportedContent}
			}
		case ContentResource:
			if n.config.Provider == Codex {
				return ErrUnsupportedContent
			}
			if n.config.Provider == Antigravity && !n.promptResources {
				return &Error{Kind: ErrUnavailable, Provider: Antigravity, Operation: "content", cause: ErrUnsupportedContent}
			}
			if block.Resource == nil || block.Resource.MediaType == "application/octet-stream" {
				return ErrUnsupportedContent
			}
			if n.config.Provider == Antigravity {
				scheme, _, _ := strings.Cut(block.Resource.URI, ":")
				// The pinned whole-file branch adds a file reference alongside
				// supplied nonempty text. Reject file URIs to avoid that reference.
				if strings.EqualFold(scheme, "file") {
					return ErrUnsupportedContent
				}
			}
		case ContentResourceLink:
			if n.config.Provider != Antigravity || block.ResourceLink == nil || block.ResourceLink.MediaType != "" {
				return ErrUnsupportedContent
			}
		default:
			return ErrUnsupportedContent
		}
	}
	return nil
}

func (n *nativeAgent) nativeInput(ctx context.Context, prompt string, content []ContentBlock) (any, func(), error) {
	cleanup := func() {}
	if content == nil {
		if n.config.Provider == Claude {
			return prompt, cleanup, nil
		}
		block := map[string]any{"type": "text", "text": prompt}
		if n.config.Provider == Codex {
			block["text_elements"] = []any{}
		}
		return []map[string]any{block}, cleanup, nil
	}
	input := make([]map[string]any, 0, len(content))
	var directory string
	cleanup = func() {
		if directory != "" {
			_ = os.RemoveAll(directory)
		}
	}
	failed := func(err error) (any, func(), error) { cleanup(); return nil, func() {}, err }
	for i, block := range content {
		if err := ctx.Err(); err != nil {
			return failed(err)
		}
		var wire map[string]any
		switch block.Type {
		case ContentText:
			wire = map[string]any{"type": "text", "text": block.Text}
			if n.config.Provider == Codex {
				wire["text_elements"] = []any{}
			}
		case ContentImage:
			image := block.Image
			switch n.config.Provider {
			case Codex:
				if directory == "" {
					var err error
					directory, err = os.MkdirTemp("", "universal-content-")
					if err != nil {
						return failed(errors.New("cannot prepare native image input"))
					}
					absoluteDirectory, err := filepath.Abs(directory)
					if err != nil {
						return failed(errors.New("cannot prepare native image input"))
					}
					directory = absoluteDirectory
				}
				path := filepath.Join(directory, strconv.Itoa(i))
				if err := os.WriteFile(path, image.Data, 0600); err != nil {
					return failed(errors.New("cannot prepare native image input"))
				}
				wire = map[string]any{"type": "localImage", "path": path}
			case Claude:
				wire = map[string]any{"type": "image", "source": map[string]any{"type": "base64", "media_type": image.MediaType, "data": base64.StdEncoding.EncodeToString(image.Data)}}
			case Antigravity:
				wire = map[string]any{"type": "image", "mimeType": image.MediaType, "data": base64.StdEncoding.EncodeToString(image.Data)}
			}
		case ContentResource:
			resource := block.Resource
			if n.config.Provider == Claude {
				source := map[string]any{"type": "base64", "media_type": resource.MediaType, "data": base64.StdEncoding.EncodeToString(resource.Data)}
				if resource.MediaType == "text/plain" {
					source["type"], source["data"] = "text", string(resource.Data)
				}
				// URI is identifying context, not a request to fetch it.
				wire = map[string]any{"type": "document", "source": source, "context": resource.URI}
			} else {
				value := map[string]any{"uri": resource.URI, "mimeType": resource.MediaType}
				if resource.MediaType == "text/plain" {
					value["text"] = string(resource.Data)
				} else {
					value["blob"] = base64.StdEncoding.EncodeToString(resource.Data)
				}
				wire = map[string]any{"type": "resource", "resource": value}
			}
		case ContentResourceLink:
			resource := block.ResourceLink
			wire = map[string]any{"type": "resource_link", "uri": resource.URI, "name": resource.Name}
		}
		input = append(input, wire)
	}
	return input, cleanup, nil
}
