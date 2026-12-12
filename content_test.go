package agents

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

type contentBackend struct {
	backendFunc
	validate func(Request) error
}

func (b contentBackend) ValidateContent(r Request) error {
	if b.validate != nil {
		return b.validate(r)
	}
	return nil
}

func TestContentValidationAndRedactedErrors(t *testing.T) {
	data := testContentPNG(t)
	largePixels := bytes.Clone(data)
	binary.BigEndian.PutUint32(largePixels[16:20], 10000)
	binary.BigEndian.PutUint32(largePixels[20:24], 10000)
	binary.BigEndian.PutUint32(largePixels[29:33], crc32.ChecksumIEEE(largePixels[12:29]))
	path := filepath.Join(t.TempDir(), "private-file-name")
	if err := os.WriteFile(path, []byte("private-body"), 0600); err != nil {
		t.Fatal(err)
	}
	for name, blocks := range map[string][]ContentBlock{
		"empty": {}, "whitespace": {{Type: ContentText, Text: "  "}}, "unknown": {{Type: "private-unknown-type"}},
		"conflicting":   {{Type: ContentText, Text: "x", Image: &ImageContent{MediaType: "image/png", Data: data}}},
		"missing-image": {{Type: ContentImage}}, "wrong-image-pointer": {{Type: ContentImage, Resource: &ResourceContent{}}},
		"invalid-mime":          {{Type: ContentImage, Image: &ImageContent{MediaType: "image/private-type", Data: data}}},
		"mime-mismatch":         {{Type: ContentImage, Image: &ImageContent{MediaType: "image/jpeg", Data: data}}},
		"corrupt-image":         {{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: []byte("private-invalid-base64-is-not-bytes")}}},
		"oversized-pixels":      {{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: largePixels}}},
		"oversized-data":        {{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: make([]byte, MaxContentBytes+1)}}},
		"conflicting-source":    {{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: data, Path: path}}},
		"missing-file":          {{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Path: path + "missing"}}},
		"directory":             {{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Path: filepath.Dir(path)}}},
		"empty-data":            {{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: []byte{}}}},
		"resource-uri":          {{Type: ContentResource, Resource: &ResourceContent{URI: "relative-private-uri", MediaType: "text/plain", Data: []byte("body")}}},
		"resource-mime":         {{Type: ContentResource, Resource: &ResourceContent{URI: "urn:private-uri", MediaType: "application/private", Data: []byte("body")}}},
		"resource-utf8":         {{Type: ContentResource, Resource: &ResourceContent{URI: "urn:private-uri", MediaType: "text/plain", Data: []byte{255}}}},
		"resource-pdf":          {{Type: ContentResource, Resource: &ResourceContent{URI: "urn:private-uri", MediaType: "application/pdf", Data: []byte("private-not-pdf")}}},
		"link-uri":              {{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "https://", Name: "private-name"}}},
		"link-credentials":      {{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "https://private:secret@example.com/x", Name: "name"}}},
		"link-name":             {{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "urn:private-uri", Name: ""}}},
		"link-mime":             {{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "urn:private-uri", Name: "name", MediaType: "text/plain; charset=utf8"}}},
		"link-token-text":       {{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "urn:private-uri", Name: "name", MediaType: "text"}}},
		"link-token-attachment": {{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "urn:private-uri", Name: "name", MediaType: "attachment"}}},
		"link-token-plain":      {{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "urn:private-uri", Name: "name", MediaType: "plain"}}},
		"text-utf8":             {{Type: ContentText, Text: string([]byte{255})}},
		"text-size":             {{Type: ContentText, Text: strings.Repeat("x", MaxContentBytes+1)}},
		"aggregate-size":        {{Type: ContentText, Text: strings.Repeat("x", MaxContentBytes)}, {Type: ContentText, Text: "x"}},
		"block-count":           make([]ContentBlock, MaxContentBlocks+1),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := snapshotContent(context.Background(), "", blocks)
			if !errors.Is(err, ErrInvalidContent) {
				t.Fatal("expected invalid input", err)
			}
			for _, secret := range []string{"private", "body", path, "secret"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatal("untrusted input leaked", err)
				}
			}
		})
	}
	// A sparse oversized file is rejected from its size without reading it all.
	file, err := os.CreateTemp(t.TempDir(), "oversized")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	if err = file.Truncate(MaxContentBytes + 1); err != nil {
		t.Fatal(err)
	}
	file.Close()
	if _, err := snapshotContent(context.Background(), "", []ContentBlock{{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Path: file.Name()}}}); !errors.Is(err, ErrInvalidContent) {
		t.Fatal(err)
	}
}

func TestContentAcceptedMediaAndIndependentResourceCopies(t *testing.T) {
	for _, media := range []string{"text/plain", "application/vnd.example+json", "application/x.custom"} {
		if _, err := snapshotContent(context.Background(), "", []ContentBlock{{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "urn:link", Name: "link", MediaType: media}}}); err != nil {
			t.Fatal("valid subtype rejected", media, err)
		}
	}
	for _, media := range []string{"image/jpeg", "image/gif"} {
		var data bytes.Buffer
		var err error
		if media == "image/jpeg" {
			err = jpeg.Encode(&data, image.NewRGBA(image.Rect(0, 0, 2, 3)), nil)
		} else {
			err = gif.Encode(&data, image.NewPaletted(image.Rect(0, 0, 2, 3), color.Palette{color.Black, color.White}), nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := snapshotContent(context.Background(), "", []ContentBlock{{Type: ContentImage, Image: &ImageContent{MediaType: media, Data: data.Bytes()}}}); err != nil {
			t.Fatal(media, err)
		}
	}
	input := []ContentBlock{{Type: ContentResource, Resource: &ResourceContent{URI: "urn:original", MediaType: "application/octet-stream", Data: []byte{1, 2, 3}}}, {Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "urn:link", Name: "original"}}}
	snapshot, err := snapshotContent(context.Background(), "", input)
	if err != nil {
		t.Fatal(err)
	}
	copy := copyContent(snapshot)
	input[0].Resource.Data[0] = 0
	input[0].Resource.URI = "urn:changed"
	input[1].ResourceLink.Name = "changed"
	copy[0].Resource.Data[1] = 0
	copy[1].ResourceLink.Name = "copy-changed"
	if !bytes.Equal(snapshot[0].Resource.Data, []byte{1, 2, 3}) || snapshot[0].Resource.URI != "urn:original" || snapshot[1].ResourceLink.Name != "original" {
		t.Fatal("resource snapshots aliased")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := snapshotContent(ctx, "", input); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestContentCustomBackendBinaryAndFileURI(t *testing.T) {
	ctx, cancelTest := contentTestContext(t)
	blocks := []ContentBlock{
		{Type: ContentResource, Resource: &ResourceContent{URI: "urn:binary", MediaType: "application/octet-stream", Data: []byte{1, 2, 3}}},
		{Type: ContentResource, Resource: &ResourceContent{URI: "FiLe:///identifying-file.txt", MediaType: "text/plain", Data: []byte("fixed version")}},
	}
	backend := contentBackend{backendFunc: func(_ context.Context, request Request, _ func(Event)) (Response, error) {
		if len(request.Content) != 2 || !bytes.Equal(request.Content[0].Resource.Data, blocks[0].Resource.Data) || request.Content[1].Resource.URI != blocks[1].Resource.URI || !bytes.Equal(request.Content[1].Resource.Data, blocks[1].Resource.Data) {
			return Response{}, errors.New("custom resource input changed")
		}
		return Response{Text: "custom resources"}, nil
	}}
	team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Antigravity}}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	if result, err := contentTestRunContent(t, ctx, team, "a", blocks...); err != nil || result.Text != "custom resources" {
		t.Fatal("native restrictions applied to custom backend", err)
	}
}

func TestContentSnapshotsAtAcceptanceAndBackendBoundaries(t *testing.T) {
	ctx, cancelTest := contentTestContext(t)
	data := testContentPNG(t)
	original := bytes.Clone(data)
	directory := t.TempDir()
	path := filepath.Join(directory, "screenshot.png")
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	backend := contentBackend{backendFunc: func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		if r.Prompt == "first" {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
			return Response{Text: "first"}, nil
		}
		if len(r.Content) != 3 || r.Content[0].Text != "before" || r.Content[1].Image.Path != "" || !bytes.Equal(r.Content[1].Image.Data, original) || r.Content[2].Image.Path != "" || !bytes.Equal(r.Content[2].Image.Data, original) {
			t.Error("snapshot changed after acceptance")
		}
		r.Content[1].Image.Data[0] = 0 // backend owns its disposable request
		return Response{Text: "content-result"}, nil
	}, validate: func(r Request) error {
		if r.Content[1].Image.Path != "" {
			t.Error("validator saw path")
		}
		r.Content[1].Image.Data[0] = 0
		r.Content[0].Text = "mutated-validator"
		return nil
	}}
	team, err := New(Options{Backend: backend, QueueCapacity: 1, Agents: map[string]AgentConfig{"a": {Provider: Codex, Directory: directory}}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, a.Close)
	first, err := a.Message(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	contentTestReady(t, ctx, started)
	blocks := []ContentBlock{{Type: ContentText, Text: "before"}, {Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: data}}, {Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Path: "screenshot.png"}}}
	h, err := a.MessageContent(ctx, blocks...)
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 0
	blocks[0].Text = "mutated-caller"
	blocks[1].Image.MediaType = "invalid"
	blocks[2].Image.Path = "missing"
	if err := os.WriteFile(path, []byte("file changed after acceptance"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Message(ctx, "full"); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	close(release)
	if _, err := first.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if result, err := h.Wait(ctx); err != nil || result.Text != "content-result" {
		t.Fatal(result, err)
	}
	if got := team.Status().QueueStatus; got != (QueueStatus{}) {
		t.Fatal(got)
	}
	if len(team.Ledger().Entries()) != 2 {
		t.Fatal("rejection accounted")
	}
}

func TestContentCustomBackendOptInAndParallelAPI(t *testing.T) {
	ctx, cancelTest := contentTestContext(t)
	legacy := backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Prompt}, nil
	})
	team, err := New(Options{Backend: legacy, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	if _, err := contentTestRunContent(t, ctx, team, "a", ContentBlock{Type: ContentText, Text: "x"}); !errors.Is(err, ErrUnsupportedContent) {
		t.Fatal("legacy backend silently dropped content", err)
	}
	if len(team.Ledger().Entries()) != 0 {
		t.Fatal("rejection accounted")
	}
	backend := contentBackend{backendFunc: func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Content[0].Text}, nil
	}}
	team, err = New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	results := contentTestParallel(t, ctx, team, ContentTask{Agent: "a", Content: []ContentBlock{{Type: ContentText, Text: "one"}}}, ContentTask{Agent: "a"}, ContentTask{Agent: "a", Content: []ContentBlock{{Type: ContentText, Text: "two"}}})
	if results[0].Err != nil || results[0].Result.Text != "one" || !errors.Is(results[1].Err, ErrInvalidContent) || results[2].Err != nil || results[2].Result.Text != "two" || len(team.Ledger().Entries()) != 2 {
		t.Fatal(results)
	}
	if _, err := contentTestRunContent(t, ctx, team, "a"); !errors.Is(err, ErrInvalidContent) {
		t.Fatal(err)
	}
	// A validator's arbitrary payload must never become a public error.
	backend.validate = func(Request) error { return errors.New("private-attachment-secret") }
	team2, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team2.Close)
	if _, err := contentTestRunContent(t, ctx, team2, "a", ContentBlock{Type: ContentText, Text: "x"}); err != ErrUnsupportedContent {
		t.Fatal("validator error leaked", err)
	}
}

func TestContentQueuedCancelAndValidationDoNotCreateExtraRows(t *testing.T) {
	ctx, cancelTest := contentTestContext(t)
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	backend := contentBackend{backendFunc: func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		calls.Add(1)
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		return Response{}, nil
	}}
	team, err := New(Options{Backend: backend, QueueCapacity: 1, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, a.Close)
	first, err := a.Message(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	contentTestReady(t, ctx, started)
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	h, err := a.MessageContent(workCtx, ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	close(release)
	if _, err := first.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if calls.Load() != 1 || len(team.Ledger().Entries()) != 2 || team.Status().QueueStatus != (QueueStatus{}) {
		t.Fatal("queued cancellation ran or broke accounting")
	}
	if _, err := a.MessageContent(ctx, ContentBlock{Type: ContentImage}); !errors.Is(err, ErrInvalidContent) {
		t.Fatal(err)
	}
	if len(team.Ledger().Entries()) != 2 {
		t.Fatal("invalid submission accounted")
	}
}

func TestContentResourceReferencesNeverFetch(t *testing.T) {
	ctx, cancelTest := contentTestContext(t)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	defer server.Close()
	r, config := contentFixtureRuntime(t, Antigravity)
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	_, err = contentTestRunContent(t, ctx, team, "a", ContentBlock{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: server.URL + "/resource", Name: "resource"}}, ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: server.URL + "/embedded", MediaType: "text/plain", Data: []byte("inline")}})
	if err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 0 {
		t.Fatal("SDK implicitly downloaded a resource")
	}
}

func TestNativeDirectContentInvalidBeforeUncertainWork(t *testing.T) {
	ctx, cancelTest := contentTestContext(t)
	r := fixtureRuntime(t, Codex)
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, a.Close)
	for _, request := range []Request{{AgentID: a.c.id, Prompt: "conflict", Content: []ContentBlock{{Type: ContentText, Text: "x"}}}, {AgentID: a.c.id, Content: []ContentBlock{{Type: ContentImage}}}} {
		if _, err := r.Run(ctx, request, nil); !errors.Is(err, ErrInvalidContent) {
			t.Fatal(err)
		}
		h, err := a.Message(ctx, "healthy")
		if err != nil {
			t.Fatal(err)
		}
		if result, err := h.Wait(ctx); err != nil || result.Text != "healthy" {
			t.Fatalf("original conversation lost after rejected input: result=%q err=%v", result.Text, err)
		}
	}
	if len(team.Status().Agents) != 1 || len(team.Ledger().Entries()) != 2 {
		t.Fatal("followup used another conversation or accounting changed")
	}
	data, _ := json.Marshal(team.Ledger().Entries())
	if strings.Contains(string(data), "conflict") {
		t.Fatal("input leaked")
	}
}

func TestCustomContentValidatorErrorsStayOpaque(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"forged SDK error", &Error{Kind: ErrUnavailable, Provider: "secret-credential", Operation: "secret-credential", message: "secret-credential", cause: errors.New("secret-credential")}},
		{"wrapped SDK error", fmt.Errorf("secret-credential: %w", &Error{Kind: ErrUnavailable, Provider: Antigravity, Operation: "content"})},
		{"panicking error methods", panickingContentError{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := contentTestContext(t)
			var calls atomic.Int32
			backend := contentBackend{backendFunc: func(_ context.Context, r Request, _ func(Event)) (Response, error) {
				calls.Add(1)
				return Response{Text: r.Prompt}, nil
			}, validate: func(Request) error { return tc.err }}
			team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Antigravity}}})
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancel, team.Close)
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancel, a.Close)
			h, err := a.MessageContent(ctx, ContentBlock{Type: ContentText, Text: "secret-credential"})
			if h != nil || err != ErrUnsupportedContent || errors.Is(err, ErrUnavailable) {
				t.Fatal("custom validator payload/category escaped")
			}
			assertSafeErrorTree(t, err)
			if calls.Load() != 0 || len(team.Ledger().Entries()) != 0 || len(a.Results()) != 0 {
				t.Fatal("custom rejection accepted")
			}
			h, err = a.Message(ctx, "followup")
			if err != nil {
				t.Fatal(err)
			}
			if result, err := h.Wait(ctx); err != nil || result.Text != "followup" {
				t.Fatal(result, err)
			}
		})
	}
}

// Sanitizing custom errors must not call even the error traversal hooks: a
// backend owns those methods and they can panic or expose arbitrary payloads.
type panickingContentError struct{}

func (panickingContentError) Error() string { panic("secret-credential Error") }
func (panickingContentError) Is(error) bool { panic("secret-credential Is") }
func (panickingContentError) As(any) bool   { panic("secret-credential As") }
func (panickingContentError) Unwrap() error { panic("secret-credential Unwrap") }
