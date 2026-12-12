package agents

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// These notification shapes come from the exact 0.172.0 generated schemas;
// their initialize/MCP producers are pinned in child-contract.json.
//
//go:embed contracts/codex/0.172.0/notification-status.fixture.json
var codexStringStatusFixture []byte

func fixtureCodexStringStatuses(root string, send func(any)) {
	if os.Getenv("FIXTURE_CODEX_STRING_STATUS") != "1" {
		return
	}
	var frames []wireFrame
	if json.Unmarshal(codexStringStatusFixture, &frames) != nil {
		os.Exit(21)
	}
	for _, f := range frames {
		if f.Method == "mcpServer/startupStatus/updated" {
			if root == "" {
				continue
			}
			p := object(f.Params)
			p["threadId"], _ = json.Marshal(root)
			f.Params, _ = json.Marshal(p)
		}
		send(f)
	}
}

func TestNativeCodexStringStatusNotifications(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	release := filepath.Join(t.TempDir(), "release")
	toolRelease := release + "-tool"
	b := fixtureRuntime(t, Codex, "FIXTURE_CODEX_STRING_STATUS=1", "FIXTURE_CHILD_RELEASE="+release, "FIXTURE_CHILD_TOOL_RELEASE="+toolRelease)
	var calls atomic.Int32
	tools := make(chan NativeToolExecution, 1)
	req := Request{AgentID: "status-instance", TaskID: "ordinary-task", Agent: AgentConfig{Provider: Codex, Model: "test", Tools: []Tool{
		{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { calls.Add(1); return 42, nil }},
		{Name: "child_tool", InputSchema: map[string]any{"type": "object"}, Execute: func(c context.Context, _ json.RawMessage) (any, error) {
			v, _ := NativeToolContext(c)
			select {
			case tools <- v:
			case <-c.Done():
				return nil, c.Err()
			}
			return "ok", nil
		}},
	}}}
	if err := b.Start(ctx, req); err != nil {
		t.Fatal("startup notification compatibility:", err)
	}
	defer func() {
		cancel()
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := b.CloseAgent(cleanup, req.AgentID); err != nil {
			t.Error(err)
		}
	}()
	b.mu.Lock()
	n := b.agents[req.AgentID]
	b.mu.Unlock()
	if err := n.router.synchronize(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := b.NativeChildren(req.AgentID)
	if err != nil || s.Err != nil || len(s.Children) != 0 {
		t.Fatalf("startup fabricated/lost children: %+v %v", s, err)
	}
	req.Prompt = "tool"
	answer, err := b.Run(ctx, req, func(Event) {})
	if err != nil || answer.Text != "42" || calls.Load() != 1 {
		t.Fatalf("active ordinary MCP: %+v %v calls=%d", answer, err, calls.Load())
	}
	s, err = b.NativeChildren(req.AgentID)
	if err != nil || s.Err != nil || len(s.Children) != 0 {
		t.Fatalf("ordinary status became child evidence: %+v %v", s, err)
	}
	events := make(chan NativeChildEvent, 32)
	if err := b.ObserveNativeChildren(ctx, req.AgentID, func(e NativeChildEvent) {
		select {
		case events <- e:
		case <-ctx.Done():
		}
	}); err != nil {
		t.Fatal(err)
	}
	req.TaskID = "child-launch"
	req.Prompt = "native-children"
	answer, err = b.Run(ctx, req, func(Event) {})
	if err != nil || answer.Text != "parent done" {
		t.Fatalf("parent: %+v %v", answer, err)
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	// A separate barrier makes identity observation precede HTTP execution;
	// transport and HTTP scheduling need not have the same delivery order.
	observed := false
	for !observed {
		select {
		case event := <-events:
			observed = event.Child != nil && event.Child.Usage.TotalTokens != nil
		case <-ctx.Done():
			t.Fatal("child observation deadline", ctx.Err())
		}
	}
	if err := os.WriteFile(toolRelease, nil, 0600); err != nil {
		t.Fatal(err)
	}
	var info NativeToolExecution
	select {
	case info = <-tools:
	case <-ctx.Done():
		t.Fatal("between-turn MCP deadline", ctx.Err())
	}
	if info.Origin != NativeToolChild || info.ChildID == "" || info.OriginKnown || info.WorkID != "" {
		t.Fatalf("between-turn context: %+v", info)
	}
	if err := n.router.synchronize(ctx); err != nil {
		t.Fatal("between-turn notification compatibility:", err)
	}
	s, err = b.NativeChildren(req.AgentID)
	if err != nil || s.Err != nil || s.ObservationLost || len(s.Children) != 1 || s.Children[0].TaskID != "child-launch" {
		t.Fatalf("between-turn snapshot: %+v %v", s, err)
	}
	for len(events) > 0 {
		e := <-events
		data, _ := json.Marshal(e)
		if strings.Contains(string(data), "private-server-sentinel") || strings.Contains(string(data), "private-installation-sentinel") {
			t.Fatalf("unrelated notification emitted as child: %s", data)
		}
	}
	req.TaskID = "followup"
	req.Prompt = "done"
	answer, err = b.Run(ctx, req, func(Event) {})
	if err != nil || answer.Text != "done" {
		t.Fatalf("follow-up lost conversation: %+v %v", answer, err)
	}
}

func TestNativeCodexStatusPayloadsStayMethodScoped(t *testing.T) {
	r := parserRouter(Codex)
	var frames []wireFrame
	if err := json.Unmarshal(codexStringStatusFixture, &frames); err != nil {
		t.Fatal(err)
	}
	for _, f := range frames {
		updates, consumed, terminal, err := r.codex(f)
		if err != nil || len(updates) != 0 || consumed || terminal {
			t.Fatalf("unrelated notification changed handling: %s %v", f.Method, err)
		}
	}
	// Keep strict validation for actual child ThreadStatus; skipping all status
	// payloads would mask this protocol failure and discard valid child progress.
	_, _, _, err := r.codex(wireFrame{Method: "thread/status/changed", Params: json.RawMessage(`{"threadId":"child","status":"running"}`)})
	if !errors.Is(err, ErrProtocolFailure) {
		t.Fatalf("malformed child status accepted: %v", err)
	}
	parseChild(t, r, "thread/started", `{"thread":{"id":"child","parentThreadId":"private-root"}}`)
	parseChild(t, r, "thread/status/changed", `{"threadId":"child","status":{"type":"active"}}`)
	if r.snapshot().Children[0].State != NativeChildRunning {
		t.Fatal("valid child status lost")
	}
}
