package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"
)

// Malformed main results are intentional robustness inputs, not pinned producer
// behavior. The subprocess stays connected and waits for another user frame.
func fixtureClaudeTerminalCases(prompt, root string, send func(any)) bool {
	result := map[string]any{"type": "result", "subtype": "success", "session_id": root, "parent_tool_use_id": nil, "result": "valid parent"}
	switch prompt {
	case "claude-result-missing-session":
		delete(result, "session_id")
	case "claude-result-foreign-session":
		result["session_id"] = "private-foreign-session"
	case "claude-result-child-controls":
		for _, session := range []string{"", root, "private-foreign-session"} {
			send(map[string]any{"type": "result", "subtype": "success", "session_id": session, "parent_tool_use_id": "private-child-tool", "result": "must not settle parent"})
		}
		// Unrelated child lifecycle observations still cannot settle the parent.
		send(map[string]any{"type": "system", "subtype": "task_notification", "session_id": "private-foreign-session", "task_id": "private-other-child", "status": "completed"})
	default:
		return false
	}
	send(result)
	return true
}

func TestNativeClaudeMainTerminalConversationValidation(t *testing.T) {
	for _, mode := range []string{"missing-session", "foreign-session", "child-controls"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			b := fixtureRuntime(t, Claude)
			req := Request{AgentID: "terminal-instance", TaskID: "terminal-task", Agent: AgentConfig{Provider: Claude, Model: "test"}, Prompt: "claude-result-" + mode}
			if err := b.Start(ctx, req); err != nil {
				t.Fatal(err)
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
			answer, err := b.Run(ctx, req, nil)
			if mode == "child-controls" {
				if err != nil || answer.Text != "valid parent" || n.conn.ctx.Err() != nil {
					t.Fatalf("child/unrelated result settled or poisoned parent: %+v %v", answer, err)
				}
				if s := n.router.snapshot(); len(s.Children) != 0 || s.Err != nil {
					t.Fatal("unrelated frames became child evidence", s)
				}
				return
			}
			if !errors.Is(err, ErrProtocolFailure) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				t.Fatalf("invalid main result must fail protocol before deadline: %+v %v", answer, err)
			}
			if n.conn.ctx.Err() == nil {
				t.Fatal("invalid main terminal kept the native connection usable")
			}
		})
	}
}

func TestNativeClaudeFinalUsageAfterTerminalPatch(t *testing.T) {
	for _, status := range []string{"completed", "failed", "stopped"} {
		for _, progress := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/progress=%t", status, progress), func(t *testing.T) {
				r := parserRouter(Claude)
				send := func(subtype, run string, extra map[string]any) []NativeChildEvent {
					v := map[string]any{"type": "system", "subtype": subtype, "session_id": "private-root", "task_id": "private-child"}
					if run != "" {
						v["run_id"] = run
					}
					for key, value := range extra {
						v[key] = value
					}
					data, _ := json.Marshal(v)
					return parseChild(t, r, "", string(data))
				}
				usage := func(tokens int) map[string]any {
					return map[string]any{"total_tokens": tokens, "tool_uses": 2, "duration_ms": 9}
				}
				send("task_started", "002", map[string]any{"task_type": "local_agent"})
				if progress {
					send("task_progress", "002", map[string]any{"usage": usage(3)})
				}
				patch := status
				if patch == "stopped" {
					patch = "killed" // Pinned task_updated status; notification says stopped.
				}
				send("task_updated", "002", map[string]any{"patch": map[string]any{"status": patch}})
				before := r.snapshot().Children[0]
				if !before.Terminal || before.State != childState(status) {
					t.Fatal("terminal patch was not observed", before)
				}
				// An absent final usage field preserves the last observation.
				send("task_notification", "002", map[string]any{"status": status})
				missing := r.snapshot().Children[0]
				if progress && (missing.Usage.TotalTokens == nil || *missing.Usage.TotalTokens != 3) || !progress && missing.Usage.TotalTokens != nil {
					t.Fatal("absent final usage changed evidence", missing)
				}
				final := map[string]any{"status": status, "usage": usage(10)}
				send("task_notification", "002", final)
				c := r.snapshot().Children[0]
				if !c.Terminal || c.State != before.State || c.RunID != before.RunID || c.ChildID != before.ChildID || c.Usage.Scope != "run" || c.Usage.TotalTokens == nil || *c.Usage.TotalTokens != 10 || c.Usage.ToolUses == nil || *c.Usage.ToolUses != 2 || c.Usage.DurationMS == nil || *c.Usage.DurationMS != 9 {
					t.Fatalf("same-run final counters lost after terminal patch: %+v", c)
				}
				duplicate := send("task_notification", "002", final)
				if len(duplicate) != 1 || duplicate[0].Kind != "" {
					t.Fatal("identical final notification was not deduplicated", duplicate)
				}
				// Late contradictory status cannot replace an established outcome.
				send("task_notification", "002", map[string]any{"status": "completed", "usage": usage(10)})
				// Progress cannot regress terminal evidence or overwrite final counters.
				send("task_progress", "002", map[string]any{"usage": usage(4)})
				for _, run := range []string{"001", ""} {
					send("task_notification", run, map[string]any{"status": "failed", "usage": usage(99)})
				}
				c = r.snapshot().Children[0]
				if c.State != before.State || !c.Terminal || c.Usage.TotalTokens == nil || *c.Usage.TotalTokens != 10 {
					t.Fatal("late/unidentified event changed final evidence", c)
				}
				send("task_started", "003", map[string]any{"task_type": "local_agent"})
				send("task_notification", "002", final)
				c = r.snapshot().Children[0]
				if c.Terminal || c.State != NativeChildRunning || c.RunID == before.RunID || c.Usage.TotalTokens != nil {
					t.Fatal("old final counters leaked into the new run", c)
				}
			})
		}
	}
}
