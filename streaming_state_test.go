package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func fixtureStreamingState(p Provider, prompt, session string, send func(any), reply func(any)) bool {
	if p == Claude && strings.HasPrefix(prompt, "stream-completed-blocks-") {
		fixtureClaudeCompletedBlocks(strings.Contains(prompt, "full"), session, os.Getenv("FIXTURE_EXPECT_PARTIAL") == "1", send)
		if strings.HasSuffix(prompt, "hang") {
			time.Sleep(time.Hour)
			os.Exit(0)
		}
		send(map[string]any{"type": "result", "session_id": session, "parent_tool_use_id": nil, "subtype": "error_during_execution", "is_error": true, "errors": []string{"secret-native-error"}, "total_cost_usd": 0.01})
		return true
	}
	if p != Antigravity || prompt != "stream-acp-status" {
		return false
	}
	update := func(v map[string]any) {
		send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": session, "update": v}})
	}
	update(map[string]any{"sessionUpdate": "tool_call", "toolCallId": "native-main", "kind": "execute", "title": "secret-title", "content": []any{}})
	for _, fields := range []map[string]any{
		{"status": "in_progress"},
		{"content": []any{map[string]any{"type": "content", "content": map[string]any{"type": "text", "text": "secret-tool-output"}}}},
		{"status": "completed"},
		{"title": "secret-title", "content": []any{}},
		{"status": "future-secret-status"},
		{"content": []any{}},
		{"status": "failed"},
		{"content": []any{}},
		{"status": ""},
		{"content": []any{}},
	} {
		fields["sessionUpdate"] = "tool_call_update"
		fields["toolCallId"] = "native-main"
		update(fields)
	}
	update(map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "native-unknown", "content": []any{}})
	update(map[string]any{"sessionUpdate": "tool_call", "toolCallId": "native-initial", "kind": "read", "title": "secret-read"})
	update(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "Done"}})
	update(map[string]any{"sessionUpdate": "usage_update", "cost": map[string]any{"currency": "USD", "amount": 0.02}})
	reply(map[string]any{"stopReason": "end_turn"})
	return true
}

func fixtureClaudeCompletedBlocks(full bool, session string, indexed bool, send func(any)) {
	frame := func(v map[string]any) { v["session_id"] = session; v["parent_tool_use_id"] = nil; send(v) }
	event := func(v map[string]any) { frame(map[string]any{"type": "stream_event", "event": v}) }
	assistant := func(id string, content any) {
		frame(map[string]any{"type": "assistant", "message": map[string]any{"id": id, "content": content}})
	}
	// A distinct earlier message must not consume the next message's cursor.
	assistant("earlier-message", []any{map[string]any{"type": "text", "text": "Earlier"}})
	if indexed {
		event(map[string]any{"type": "message_start", "message": map[string]any{"id": "completed-message"}})
	}
	blocks := []map[string]any{
		{"type": "thinking", "thinking": "secret-thinking"},
		{"type": "text", "text": "First"},
		{"type": "tool_use", "id": "native-tool", "name": "secret-tool", "input": map[string]any{"value": "secret-input"}},
		{"type": "text", "text": "Second"},
	}
	for i, block := range blocks {
		if indexed {
			start := map[string]any{"type": block["type"]}
			if id, ok := block["id"]; ok {
				start["id"] = id
			}
			event(map[string]any{"type": "content_block_start", "index": i, "content_block": start})
			if text, ok := block["text"].(string); ok {
				for _, part := range []string{text[:2], text[2:]} {
					event(map[string]any{"type": "content_block_delta", "index": i, "delta": map[string]any{"type": "text_delta", "text": part}})
				}
			}
		}
		assistant("completed-message", []any{block})
	}
	if full {
		// Full arrays are positional snapshots, including after singleton delivery.
		assistant("completed-message", blocks)
		assistant("completed-message", blocks)
	}
}

func TestClaudeCompletedBlocksRetained(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, mode := range []string{"singleton", "full"} {
			t.Run(strconv.FormatBool(enabled)+"/"+mode, func(t *testing.T) {
				var mu sync.Mutex
				var events []Event
				team := streamingTeam(t, Claude, enabled, func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() })
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				a, err := team.Start(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				defer a.Close()
				h, err := a.Message(ctx, "stream-completed-blocks-"+mode)
				if err != nil {
					t.Fatal(err)
				}
				r, err := h.Wait(ctx)
				if err == nil || r.Text != "FirstSecond" || r.Cost.ReportedUSD == nil || *r.Cost.ReportedUSD != 0.01 {
					t.Fatalf("completed-block partial: %+v, %v", r, err)
				}
				mu.Lock()
				defer mu.Unlock()
				for _, e := range events {
					if strings.Contains(string(e.Data), "secret-") {
						t.Fatal("nontext block entered events")
					}
					if !enabled && (e.Type == EventOutputDelta || e.Type == EventOutputMessage || e.Type == EventNativeProgress) {
						t.Fatal("default delivery emitted native output")
					}
				}
			})
		}
	}
}

func TestClaudeCompletedBlockSnapshots(t *testing.T) {
	for _, indexed := range []bool{false, true} {
		t.Run(strconv.FormatBool(indexed), func(t *testing.T) {
			var events []Event
			c := newClaudeOutput(func(e Event) { events = append(events, e) })
			var consumeErr error
			fixtureClaudeCompletedBlocks(true, "session", indexed, func(v any) {
				raw, err := json.Marshal(v)
				if err == nil {
					err = c.consume(raw)
				}
				if err != nil && consumeErr == nil {
					consumeErr = err
				}
			})
			if consumeErr != nil {
				t.Fatal(consumeErr)
			}
			if c.output.latest != "completed-message" || c.output.text("completed-message") != "FirstSecond" || c.output.text("earlier-message") != "Earlier" {
				t.Fatal("completed blocks or message boundaries lost")
			}
			if len(c.output.messages["completed-message"].blocks) != 2 {
				t.Fatal("snapshots appended duplicate blocks")
			}
			state := map[string]map[int]string{}
			for _, e := range events {
				if strings.Contains(string(e.Data), "secret-") {
					t.Fatal("nontext metadata escaped")
				}
				if e.Type != EventOutputDelta && e.Type != EventOutputMessage {
					continue
				}
				var out OutputEvent
				if err := json.Unmarshal(e.Data, &out); err != nil {
					t.Fatal(err)
				}
				if state[out.MessageID] == nil {
					state[out.MessageID] = map[int]string{}
				}
				if e.Type == EventOutputDelta {
					state[out.MessageID][out.BlockIndex] += out.Text
				} else {
					state[out.MessageID][out.BlockIndex] = out.Text
				}
			}
			main := state[c.output.messages["completed-message"].id]
			if len(main) != 2 || main[1] != "First" || main[3] != "Second" {
				t.Fatalf("block positions or replacements: %v", main)
			}
		})
	}
}

func TestClaudeDefaultCompletedBlocksOnCancel(t *testing.T) {
	rt := fixtureRuntime(t, Claude, "FIXTURE_EXPECT_PARTIAL=0")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	id := "completed-cancel"
	if err := rt.Start(ctx, Request{AgentID: id, Agent: AgentConfig{Provider: Claude, Model: "test"}}); err != nil {
		t.Fatal(err)
	}
	defer rt.CloseAgent(context.Background(), id)
	rt.mu.Lock()
	native := rt.agents[id]
	rt.mu.Unlock()
	work, stop := context.WithCancel(ctx)
	defer stop()
	parsed := make(chan struct{})
	var once sync.Once
	type outcome struct {
		response Response
		err      error
	}
	done := make(chan outcome, 1)
	go func() {
		// Observe the internal parser directly: SDKRuntime suppresses this sink when
		// StreamOutput is false. This handshake proves both unindexed blocks were
		// consumed before cancellation without enabling public streaming.
		scope, err := native.router.begin(Request{AgentID: id})
		if err != nil {
			done <- outcome{err: err}
			return
		}
		defer native.router.end(scope)
		r, err := native.runClaude(work, "stream-completed-blocks-singleton-hang", func(e Event) {
			if e.Type == EventOutputMessage {
				var out OutputEvent
				if json.Unmarshal(e.Data, &out) == nil && out.Text == "Second" {
					once.Do(func() { close(parsed) })
				}
			}
		}, scope)
		done <- outcome{r, err}
	}()
	select {
	case <-parsed:
	case <-ctx.Done():
		t.Fatal("native completed blocks never parsed")
	}
	stop()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case out := <-done:
		if !errors.Is(out.err, context.Canceled) || out.response.Text != "FirstSecond" {
			t.Fatalf("canceled completed blocks: %q, %v", out.response.Text, out.err)
		}
	case <-timer.C:
		t.Fatal("canceled parser did not return")
	}
}

func TestACPProgressRetainsOmittedStatus(t *testing.T) {
	var mu sync.Mutex
	var events []Event
	team := streamingTeam(t, Antigravity, true, func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	h, err := a.Message(ctx, "stream-acp-status")
	if err != nil {
		t.Fatal(err)
	}
	r, err := h.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r.Text != "Done" || r.Cost.ReportedUSD == nil || *r.Cost.ReportedUSD != 0.02 {
		t.Fatalf("progress result: %+v", r)
	}
	mu.Lock()
	defer mu.Unlock()
	var progress []NativeProgressEvent
	for _, e := range events {
		if strings.Contains(string(e.Data), "secret-") {
			t.Fatalf("progress metadata escaped: %s", e.Data)
		}
		if e.Type != EventNativeProgress {
			continue
		}
		if e.TaskID != r.TaskID || e.Agent != "a" || e.Provider != Antigravity {
			t.Fatal("progress lost task correlation")
		}
		var out NativeProgressEvent
		if err := json.Unmarshal(e.Data, &out); err != nil {
			t.Fatal(err)
		}
		progress = append(progress, out)
	}
	statuses := []string{"started", "running", "running", "completed", "completed", "unknown", "unknown", "failed", "failed", "unknown", "unknown", "unknown", "started"}
	if len(progress) != len(statuses) {
		t.Fatalf("progress count %d", len(progress))
	}
	for i, out := range progress {
		kind := "execute"
		if i == 11 {
			kind = "tool"
		} else if i == 12 {
			kind = "read"
		}
		if out.Status != statuses[i] || out.Kind != kind || out.ID == "" {
			t.Fatalf("progress %d: %+v", i, out)
		}
		if i < 11 && out.ID != progress[0].ID {
			t.Fatal("content-only update changed operation identity")
		}
	}
	if progress[11].ID == progress[0].ID || progress[12].ID == progress[0].ID || progress[11].ID == progress[12].ID {
		t.Fatal("distinct operations share an ID")
	}
}
