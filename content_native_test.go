package agents

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type contentCapture struct {
	Blocks json.RawMessage
	Files  map[string][]byte
	Modes  map[string]uint32
}

// Called only in the offline subprocess fixture. Capture the complete ordered
// wire array and read local image files while the native turn is still alive.
func fixtureContentText(provider Provider, raw json.RawMessage) string {
	if path := os.Getenv("FIXTURE_CONTENT_CAPTURE"); path != "" {
		capture := contentCapture{Blocks: raw, Files: make(map[string][]byte), Modes: make(map[string]uint32)}
		if provider == Codex {
			var blocks []struct{ Type, Path string }
			_ = json.Unmarshal(raw, &blocks)
			for _, block := range blocks {
				if block.Type == "localImage" {
					data, err := os.ReadFile(block.Path)
					if err != nil {
						os.Exit(20)
					}
					stat, err := os.Stat(block.Path)
					if err != nil {
						os.Exit(20)
					}
					capture.Files[block.Path], capture.Modes[block.Path] = data, uint32(stat.Mode().Perm())
				}
			}
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			os.Exit(20)
		}
		if json.NewEncoder(file).Encode(capture) != nil {
			os.Exit(20)
		}
		if file.Close() != nil {
			os.Exit(20)
		}
		// Publish readiness only after the complete JSON record is closed.
		if os.WriteFile(path+".ready", nil, 0600) != nil {
			os.Exit(20)
		}
	}
	var plain string
	if json.Unmarshal(raw, &plain) == nil {
		return plain
	}
	var blocks []struct{ Type, Text string }
	_ = json.Unmarshal(raw, &blocks)
	for _, block := range blocks {
		if block.Type == "text" {
			return block.Text
		}
	}
	return "attachment-only"
}

func fixturePromptCapabilities() any {
	if os.Getenv("FIXTURE_NO_CONTENT_CAPS") == "1" {
		return nil
	}
	return map[string]bool{"image": os.Getenv("FIXTURE_NO_CONTENT_IMAGE") != "1", "embeddedContext": os.Getenv("FIXTURE_NO_CONTENT_RESOURCE") != "1"}
}

func testContentPNG(t *testing.T) []byte {
	t.Helper()
	var result bytes.Buffer
	if err := png.Encode(&result, image.NewRGBA(image.Rect(0, 0, 2, 3))); err != nil {
		t.Fatal(err)
	}
	return result.Bytes()
}

func readContentCaptures(t *testing.T, path string) []contentCapture {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	var result []contentCapture
	for decoder.More() {
		var row contentCapture
		if err := decoder.Decode(&row); err != nil {
			t.Fatal(err)
		}
		result = append(result, row)
	}
	return result
}

func TestNativeOrderedContentAndRedaction(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude, Antigravity} {
		t.Run(string(provider), func(t *testing.T) {
			ctx, cancelTest := contentTestContext(t)
			capturePath := filepath.Join(t.TempDir(), "capture")
			runtime, config := contentFixtureRuntime(t, provider, "FIXTURE_CONTENT_CAPTURE="+capturePath)
			var mu sync.Mutex
			var events []Event
			team, err := New(Options{Backend: runtime, Agents: map[string]AgentConfig{"a": config}, OnEvent: func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() }})
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancelTest, team.Close)
			data := testContentPNG(t)
			imagePath := filepath.Join(t.TempDir(), "sensitive-attachment-path.png")
			if err := os.WriteFile(imagePath, data, 0600); err != nil {
				t.Fatal(err)
			}
			blocks := []ContentBlock{{Type: ContentText, Text: "content-fixture"}, {Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Path: imagePath}}, {Type: ContentText, Text: "after-image"}}
			if provider != Codex {
				blocks = append(blocks, ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:private-document-identity", MediaType: "text/plain", Data: []byte("private-document-body")}}, ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:private-pdf-identity", MediaType: "application/pdf", Data: []byte("%PDF-private-body")}})
			}
			if provider == Antigravity {
				blocks = append(blocks, ContentBlock{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "https://example.invalid/private-resource", Name: "private-resource-name"}})
			}
			result, err := contentTestRunContent(t, ctx, team, "a", blocks...)
			if err != nil || result.Text != "content-fixture" {
				t.Fatalf("content result=%q err=%v", result.Text, err)
			}
			captures := readContentCaptures(t, capturePath)
			if len(captures) != 1 {
				t.Fatal("unexpected prompt count", len(captures))
			}
			var wire []map[string]any
			if err := json.Unmarshal(captures[0].Blocks, &wire); err != nil {
				t.Fatal(err)
			}
			if len(wire) != len(blocks) || wire[0]["text"] != "content-fixture" || wire[2]["text"] != "after-image" {
				t.Fatal("lost order", wire)
			}
			expectedImage := map[string]any{"type": "image"}
			switch provider {
			case Codex:
				path, ok := wire[1]["path"].(string)
				if !ok || wire[1]["type"] != "localImage" || !bytes.Equal(captures[0].Files[path], data) || captures[0].Modes[path] != 0600 {
					t.Fatal("invalid local image")
				}
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("image snapshot not cleaned", err)
				}
				if !reflect.DeepEqual(wire[0]["text_elements"], []any{}) {
					t.Fatal("missing Codex text elements")
				}
			case Claude:
				expectedImage["source"] = map[string]any{"type": "base64", "media_type": "image/png", "data": base64.StdEncoding.EncodeToString(data)}
			case Antigravity:
				expectedImage["mimeType"], expectedImage["data"] = "image/png", base64.StdEncoding.EncodeToString(data)
			}
			if provider != Codex && !reflect.DeepEqual(wire[1], expectedImage) {
				t.Fatal("image mapping differs")
			}
			if provider == Claude {
				want := map[string]any{"type": "document", "context": "urn:private-document-identity", "source": map[string]any{"type": "text", "media_type": "text/plain", "data": "private-document-body"}}
				if !reflect.DeepEqual(wire[3], want) {
					t.Fatal("plain document mapping differs", wire[3])
				}
				want = map[string]any{"type": "document", "context": "urn:private-pdf-identity", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": base64.StdEncoding.EncodeToString([]byte("%PDF-private-body"))}}
				if !reflect.DeepEqual(wire[4], want) {
					t.Fatal("PDF mapping differs")
				}
			} else if provider == Antigravity {
				if !reflect.DeepEqual(wire[3], map[string]any{"type": "resource", "resource": map[string]any{"uri": "urn:private-document-identity", "mimeType": "text/plain", "text": "private-document-body"}}) {
					t.Fatal("embedded text mapping differs")
				}
				if !reflect.DeepEqual(wire[4], map[string]any{"type": "resource", "resource": map[string]any{"uri": "urn:private-pdf-identity", "mimeType": "application/pdf", "blob": base64.StdEncoding.EncodeToString([]byte("%PDF-private-body"))}}) {
					t.Fatal("embedded PDF mapping differs")
				}
				if !reflect.DeepEqual(wire[5], map[string]any{"type": "resource_link", "uri": "https://example.invalid/private-resource", "name": "private-resource-name"}) {
					t.Fatal("link mapping differs")
				}
			}
			mu.Lock()
			diagnostics, _ := json.Marshal(events)
			mu.Unlock()
			ledger, _ := json.Marshal(team.Ledger().Entries())
			for _, secret := range []string{imagePath, "private-document-identity", "private-document-body", "private-resource", base64.StdEncoding.EncodeToString(data)} {
				if strings.Contains(string(diagnostics), secret) || strings.Contains(string(ledger), secret) {
					t.Fatal("attachment leaked into diagnostics/accounting")
				}
			}
			if _, err := contentTestRunContent(t, ctx, team, "a", ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: data}}); err != nil {
				t.Fatal("attachment-only", err)
			}
			if _, err := contentTestRun(t, ctx, team, "a", "legacy"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNativeContentRejectionPreservesConversation(t *testing.T) {
	resource := ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:secret-resource", MediaType: "text/plain", Data: []byte("secret-resource-data")}}
	link := ContentBlock{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "https://example.invalid/secret-link", Name: "secret-name"}}
	sourcePath := filepath.Join(t.TempDir(), "secret-source")
	if err := os.WriteFile(sourcePath, []byte("secret-resource-data"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		p     Provider
		env   string
		block ContentBlock
	}{
		{"codex-resource", Codex, "", resource}, {"codex-link", Codex, "", link}, {"claude-link", Claude, "", link},
		{"claude-blob", Claude, "", ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:blob", MediaType: "application/octet-stream", Data: []byte("blob")}}},
		{"acp-blob", Antigravity, "", ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:blob", MediaType: "application/octet-stream", Data: []byte("blob")}}},
		{"acp-blob-path", Antigravity, "", ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:blob", MediaType: "application/octet-stream", Path: sourcePath}}},
		{"acp-file-text", Antigravity, "", ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "file:///secret-file.txt", MediaType: "text/plain", Data: []byte("accepted version")}}},
		{"acp-file-text-case", Antigravity, "", ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "FiLe:///secret-file.txt", MediaType: "text/plain", Data: []byte("accepted version")}}},
		{"acp-file-text-path", Antigravity, "", ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "file:///secret-file.txt", MediaType: "text/plain", Path: sourcePath}}},
		{"acp-file-pdf", Antigravity, "", ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "file:///secret-file.pdf", MediaType: "application/pdf", Data: []byte("%PDF-accepted version")}}},
		{"acp-file-query", Antigravity, "", ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "file:///secret-file.txt?version=1", MediaType: "text/plain", Data: []byte("accepted version")}}},
		{"acp-link-mime", Antigravity, "", ContentBlock{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: "https://example.invalid/secret-link", Name: "secret-name", MediaType: "text/plain"}}},
		{"acp-image-absent", Antigravity, "FIXTURE_NO_CONTENT_CAPS=1", ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}}},
		{"acp-image-false", Antigravity, "FIXTURE_NO_CONTENT_IMAGE=1", ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}}},
		{"acp-embedded-false", Antigravity, "FIXTURE_NO_CONTENT_RESOURCE=1", resource},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancelTest := contentTestContext(t)
			path := filepath.Join(t.TempDir(), "capture")
			r, config := contentFixtureRuntime(t, test.p, test.env, "FIXTURE_CONTENT_CAPTURE="+path)
			team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}})
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancelTest, team.Close)
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancelTest, a.Close)
			if h, err := a.MessageContent(ctx, test.block); h != nil || !errors.Is(err, ErrUnsupportedContent) {
				t.Fatal("unsupported input accepted", h, err)
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("rejected prompt sent")
			}
			if len(team.Ledger().Entries()) != 0 {
				t.Fatal("rejected task accounted")
			}
			// Direct backend callers must get the same rejection without poisoning.
			if _, err := r.Run(ctx, Request{AgentID: a.c.id, Content: []ContentBlock{test.block}}, nil); !errors.Is(err, ErrUnsupportedContent) {
				t.Fatal(err)
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) || len(team.Ledger().Entries()) != 0 {
				t.Fatal("direct rejected prompt sent or accounted")
			}
			h, err := a.Message(ctx, "healthy-followup")
			if err != nil {
				t.Fatal(err)
			}
			if result, err := h.Wait(ctx); err != nil || result.Text != "healthy-followup" {
				t.Fatal("healthy followup failed", err)
			}
			if len(readContentCaptures(t, path)) != 1 || len(team.Ledger().Entries()) != 1 {
				t.Fatal("unexpected prompt or ledger count")
			}
		})
	}
}

func TestNativeContentCancelCleansSnapshotsWithoutReplay(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude, Antigravity} {
		t.Run(string(provider), func(t *testing.T) {
			ctx, cancelTest := contentTestContext(t)
			path := filepath.Join(t.TempDir(), "capture")
			r, config := contentFixtureRuntime(t, provider, "FIXTURE_CONTENT_CAPTURE="+path)
			team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}})
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancelTest, team.Close)
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancelTest, a.Close)
			workCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			h, err := a.MessageContent(workCtx, ContentBlock{Type: ContentText, Text: "hang"}, ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}})
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				_, err := os.Stat(path + ".ready")
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("native input not observed")
				}
				time.Sleep(time.Millisecond)
			}
			cancel()
			if _, err := h.Wait(ctx); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			for name := range readContentCaptures(t, path)[0].Files {
				if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("cancel left image file", err)
				}
			}
			next, err := a.Message(ctx, "later")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := next.Wait(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("uncertain conversation replayed")
			}
			if len(readContentCaptures(t, path)) != 1 || len(team.Ledger().Entries()) != 2 {
				t.Fatal("replay or accounting count")
			}
		})
	}
}

func TestNativeContentFileLinkRemainsReference(t *testing.T) {
	ctx, cancelTest := contentTestContext(t)
	path := filepath.Join(t.TempDir(), "capture")
	r, config := contentFixtureRuntime(t, Antigravity, "FIXTURE_CONTENT_CAPTURE="+path)
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	uri := "file:///intentionally-referenced-file.txt"
	if _, err := contentTestRunContent(t, ctx, team, "a", ContentBlock{Type: ContentResourceLink, ResourceLink: &ResourceLinkContent{URI: uri, Name: "reference"}}); err != nil {
		t.Fatal(err)
	}
	captures := readContentCaptures(t, path)
	var wire []map[string]any
	if len(captures) != 1 || json.Unmarshal(captures[0].Blocks, &wire) != nil || !reflect.DeepEqual(wire, []map[string]any{{"type": "resource_link", "uri": uri, "name": "reference"}}) {
		t.Fatal("file link changed or omitted")
	}
}

func TestCodexContentAbsolutePathsWithRelativeTempDirectory(t *testing.T) {
	ctx, cancelTest := contentTestContext(t)
	path := filepath.Join(t.TempDir(), "capture")
	tempDirectory, agentDirectory := t.TempDir(), t.TempDir()
	r, config := contentFixtureRuntime(t, Codex, "FIXTURE_CONTENT_CAPTURE="+path)
	config.Directory = agentDirectory
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relativeTemp, err := filepath.Rel(cwd, tempDirectory)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(key, relativeTemp)
	}
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancelTest, team.Close)
	data := testContentPNG(t)
	if _, err := contentTestRunContent(t, ctx, team, "a", ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: data}}); err != nil {
		t.Fatal("native fixture could not read prepared image from its working directory:", err)
	}
	captures := readContentCaptures(t, path)
	if len(captures) != 1 || len(captures[0].Files) != 1 {
		t.Fatal("image not captured")
	}
	for name, captured := range captures[0].Files {
		if !filepath.IsAbs(name) || !bytes.Equal(captured, data) {
			t.Fatal("prepared path is relative or image bytes changed")
		}
		if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("prepared image was not cleaned up", err)
		}
	}
}

func TestNativeContentStructuredAndStreaming(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude} {
		t.Run(string(provider), func(t *testing.T) {
			ctx, cancelTest := contentTestContext(t)
			r := fixtureRuntime(t, provider, "FIXTURE_EXPECT_PARTIAL=1")
			var mu sync.Mutex
			outputs := 0
			team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": {Provider: provider, StreamOutput: true, OutputSchema: map[string]any{"type": "object", "properties": map[string]any{"count": map[string]any{"type": "integer"}}, "required": []string{"count"}, "additionalProperties": false}}}, OnEvent: func(e Event) {
				if e.Type == EventOutputDelta || e.Type == EventOutputMessage {
					mu.Lock()
					outputs++
					mu.Unlock()
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancelTest, team.Close)
			result, err := contentTestRunContent(t, ctx, team, "a", ContentBlock{Type: ContentText, Text: "structured"}, ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}})
			if err != nil {
				t.Fatal(err)
			}
			var value struct {
				Count int `json:"count"`
			}
			if err := json.Unmarshal(result.Structured, &value); err != nil || value.Count != 1 {
				t.Fatal("structured output lost", err)
			}
			mu.Lock()
			defer mu.Unlock()
			if outputs == 0 {
				t.Fatal("content suppressed streamed output")
			}
			if len(team.Ledger().Entries()) != 1 {
				t.Fatal("missing accounting")
			}
		})
	}
}
