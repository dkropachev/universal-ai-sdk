package agents

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// These are opt-in integration smoke tests. They use prepared native credentials
// and never trigger Login, installation, shell commands, or file operations.
func TestLiveSmokeCodex(t *testing.T)  { testLiveSmoke(t, Codex) }
func TestLiveSmokeClaude(t *testing.T) { testLiveSmoke(t, Claude) }
func testLiveSmoke(t *testing.T, p Provider) {
	prefix := "UNIVERSAL_LIVE_" + strings.ToUpper(string(p))
	if os.Getenv(prefix) != "1" {
		t.Skip("requires explicit live provider opt-in and prepared credentials")
	}
	directory := os.Getenv("UNIVERSAL_LIVE_DIR")
	if directory == "" {
		t.Fatal("UNIVERSAL_LIVE_DIR is required")
	}
	runtime := &SDKRuntime{Directory: directory}
	var calls atomic.Int32
	sentinel := "probe-" + newID()
	config := AgentConfig{Provider: p, Directory: t.TempDir(), Billing: Subscription,
		Model:        os.Getenv(prefix + "_MODEL"),
		Instructions: "This is a minimal integration test. Answer concisely. Use only the registered Go MCP tool when requested; do not run shell commands or change files.",
		Tools:        []Tool{{Name: "library_probe", Description: "Return this test's unique sentinel", InputSchema: map[string]any{"type": "object", "additionalProperties": false}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) { calls.Add(1); return sentinel, ctx.Err() }}},
	}
	if p == Codex {
		config.Native = map[string]any{"thread": map[string]any{"approvalPolicy": "never", "sandbox": "read-only"}}
	}
	if p == Claude {
		config.Native = map[string]any{"tools": []string{}, "permissionMode": "default"}
	}
	team, err := New(Options{Backend: runtime, Agents: map[string]AgentConfig{"smoke": config}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	agent, err := team.Start(ctx, "smoke")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	prompts := []string{
		"Reply with exactly: ready",
		"Call the library_probe MCP tool once, with an empty JSON object, and reply with its exact returned sentinel.",
		"Repeat the exact sentinel returned by the preceding tool call. Do not call any tool.",
	}
	ids := map[string]bool{}
	for i, prompt := range prompts {
		before := calls.Load()
		h, err := agent.Message(ctx, prompt)
		if err != nil {
			t.Fatal(err)
		}
		result, err := h.Wait(ctx)
		if err != nil {
			t.Fatalf("message %d: %v", i+1, err)
		}
		if i == 0 && strings.TrimSpace(strings.ToLower(result.Text)) != "ready" {
			t.Fatalf("prompt did not return expected ready response")
		}
		if i > 0 && !strings.Contains(result.Text, sentinel) {
			t.Fatalf("message %d did not preserve tool sentinel (tool calls=%d, response=%q)", i+1, calls.Load(), result.Text)
		}
		if i == 1 && calls.Load() != before+1 {
			t.Fatal("model did not execute exactly one Go tool call")
		}
		if i == 2 && calls.Load() != before {
			t.Fatal("follow-up called tool instead of recalling the conversation")
		}
		if ids[result.TaskID] || result.TaskID == "" {
			t.Fatal("messages did not receive distinct task IDs")
		}
		ids[result.TaskID] = true
		again, err := h.Wait(ctx)
		if err != nil || again.TaskID != result.TaskID || again.Text != result.Text {
			t.Fatal("repeated wait changed result")
		}
		t.Logf("message %d passed; status=%s, usage_models=%d", i+1, result.Cost.Status, len(result.Cost.Models))
	}
	if err := agent.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if len(agent.Results()) != 3 || len(team.Ledger().Entries()) != 3 {
		t.Fatal("missing results or per-message accounting")
	}
	if err := agent.Close(); err != nil {
		t.Fatal(err)
	}
	runtime.mu.Lock()
	remaining := len(runtime.agents)
	runtime.mu.Unlock()
	if remaining != 0 {
		t.Fatal("native resources remained after Close")
	}
}
