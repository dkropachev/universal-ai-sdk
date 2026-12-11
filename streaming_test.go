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

// These frames use the reviewed native contracts; secret fields deliberately
// exercise the public event allowlist. The fixture runs in a native subprocess.
func fixtureStream(p Provider, prompt, session, turn string, send func(any), reply func(any)) bool {
	if !strings.HasPrefix(prompt, "stream-") {
		return false
	}
	if marker := os.Getenv("FIXTURE_STREAM_RUN_COUNT"); marker != "" {
		file, err := os.OpenFile(marker, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			os.Exit(11)
		}
		if _, err = file.WriteString(prompt + "\n"); err != nil {
			os.Exit(11)
		}
		file.Close()
	}
	if fixtureStreamingState(p, prompt, session, send, reply) {
		return true
	}
	if p == Claude && strings.HasPrefix(prompt, "stream-api-error-") {
		frame := func(v map[string]any) { v["session_id"] = session; v["parent_tool_use_id"] = nil; send(v) }
		if strings.HasSuffix(prompt, "partial") {
			frame(map[string]any{"type": "stream_event", "event": map[string]any{"type": "message_start", "message": map[string]any{"id": "safe-answer"}}})
			frame(map[string]any{"type": "stream_event", "event": map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}}})
			frame(map[string]any{"type": "stream_event", "event": map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "Safe partial"}}})
			frame(map[string]any{"type": "assistant", "message": map[string]any{"id": "safe-answer", "content": []any{map[string]any{"type": "text", "text": "Safe partial"}}}})
		}
		if !strings.Contains(prompt, "result-only") {
			frame(map[string]any{"type": "assistant", "error": "authentication_failed", "message": map[string]any{"id": "provider-diagnostic", "content": []any{map[string]any{"type": "text", "text": "secret-auth-diagnostic"}}}})
		}
		result := map[string]any{"type": "result", "subtype": "error_during_execution", "is_error": true, "errors": []string{"secret-native-error"}, "total_cost_usd": 0.01}
		if strings.Contains(prompt, "result") {
			result["subtype"] = "success"
			result["result"] = "secret-result-diagnostic"
		}
		if strings.Contains(prompt, "unchecked") {
			result["permission_denials"] = []any{map[string]any{"tool_name": "secret-tool", "tool_use_id": "secret-id", "tool_input": map[string]any{}, "auto_mode_unchecked": "no_verdict"}}
		}
		frame(result)
		return true
	}
	if p == Claude && strings.HasPrefix(prompt, "stream-permission-denial") {
		frame := func(v map[string]any) { v["session_id"] = session; v["parent_tool_use_id"] = nil; send(v) }
		if strings.Contains(prompt, "after-error") {
			frame(map[string]any{"type": "assistant", "error": "rate_limit", "message": map[string]any{"id": "retry-diagnostic", "content": []any{map[string]any{"type": "text", "text": "secret-retry-diagnostic"}}}})
		}
		text := "Genuine final answer"
		// Also exercise a result without cached assistant text, so falling
		// back to a block cannot hide rejection of the documented result.
		if !strings.Contains(prompt, "result-only") {
			fixtureAnswerStream(Claude, text, session, "genuine-answer", send)
		}
		denial := "no_check_in_session"
		if strings.Contains(prompt, "no-verdict") {
			denial = "no_verdict"
		}
		frame(map[string]any{"type": "result", "subtype": "success", "is_error": true, "result": text, "total_cost_usd": 0.01, "permission_denials": []any{map[string]any{"tool_name": "secret-tool-name", "tool_use_id": "secret-native-id", "tool_input": map[string]any{"value": "secret-input"}, "auto_mode_unchecked": denial}}})
		return true
	}
	notify := func(method string, params any) {
		send(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
	}
	delta := func(text string) {}
	complete := func() {}
	fail := prompt == "stream-fail"
	switch p {
	case Codex:
		frame := func(method string, fields map[string]any) {
			fields["threadId"] = session
			fields["turnId"] = turn
			notify(method, fields)
		}
		notify("thread/tokenUsage/updated", map[string]any{"threadId": session, "tokenUsage": map[string]any{"total": map[string]any{"inputTokens": 100, "outputTokens": 20}}})
		notify("item/agentMessage/delta", map[string]any{"threadId": "foreign", "turnId": turn, "itemId": "foreign", "delta": "secret-foreign"})
		frame("item/started", map[string]any{"item": map[string]any{"type": "agentMessage", "id": "native-preamble", "phase": "commentary"}})
		frame("item/agentMessage/delta", map[string]any{"itemId": "native-preamble", "delta": "Working"})
		frame("item/completed", map[string]any{"item": map[string]any{"type": "agentMessage", "id": "native-preamble", "phase": "commentary", "text": "Working"}})
		frame("item/started", map[string]any{"item": map[string]any{"type": "agentMessage", "id": "native-message", "phase": "final_answer"}})
		delta = func(text string) {
			frame("item/agentMessage/delta", map[string]any{"itemId": "native-message", "delta": text})
		}
		frame("item/started", map[string]any{"item": map[string]any{"type": "mcpToolCall", "id": "native-tool", "arguments": "secret-input", "server": "secret-server"}})
		frame("item/mcpToolCall/progress", map[string]any{"itemId": "native-tool", "message": "secret-progress"})
		frame("item/completed", map[string]any{"item": map[string]any{"type": "mcpToolCall", "id": "native-tool", "status": "completed", "result": "secret-output"}})
		complete = func() {
			if !fail {
				frame("item/completed", map[string]any{"item": map[string]any{"type": "agentMessage", "id": "native-message", "text": "Hello!", "phase": "final_answer"}})
				frame("item/agentMessage/delta", map[string]any{"itemId": "native-message", "delta": "secret-late"})
			}
			status := "completed"
			if fail {
				status = "failed"
			}
			notify("turn/completed", map[string]any{"threadId": session, "turn": map[string]any{"id": turn, "status": status, "error": "secret-error"}})
		}
	case Claude:
		frame := func(v map[string]any) { v["session_id"] = session; v["parent_tool_use_id"] = nil; send(v) }
		event := func(v map[string]any) {
			frame(map[string]any{"type": "stream_event", "uuid": "secret-frame", "event": v})
		}
		// A separate message verifies that consumers preserve message identity.
		event(map[string]any{"type": "message_start", "message": map[string]any{"id": "native-preamble"}})
		event(map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}})
		event(map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": "Working"}})
		frame(map[string]any{"type": "assistant", "message": map[string]any{"id": "native-preamble", "content": []any{map[string]any{"type": "text", "text": "Working"}}}})
		frame(map[string]any{"type": "user", "message": map[string]any{"content": "replayed prompt"}})
		frame(map[string]any{"type": "assistant", "message": map[string]any{"id": "native-tool-message", "content": []any{map[string]any{"type": "tool_use", "id": "native-tool", "input": "secret-input", "name": "secret-name"}}}})
		frame(map[string]any{"type": "tool_progress", "tool_use_id": "native-tool", "tool_name": "secret-name", "elapsed_time_seconds": 1})
		frame(map[string]any{"type": "user", "message": map[string]any{"content": []any{map[string]any{"type": "tool_result", "tool_use_id": "native-tool", "content": "secret-output"}}}})
		event(map[string]any{"type": "message_start", "message": map[string]any{"id": "native-message"}})
		event(map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "thinking", "thinking": "secret-thinking"}})
		event(map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "thinking_delta", "thinking": "secret-thinking"}})
		event(map[string]any{"type": "content_block_start", "index": 1, "content_block": map[string]any{"type": "text", "text": ""}})
		delta = func(text string) {
			event(map[string]any{"type": "content_block_delta", "index": 1, "delta": map[string]any{"type": "text_delta", "text": text}})
		}
		send(map[string]any{"type": "assistant", "session_id": session, "parent_tool_use_id": "subagent", "message": map[string]any{"id": "foreign", "content": []any{map[string]any{"type": "text", "text": "secret-subagent"}}}})
		complete = func() {
			status := "success"
			text := "Hello!"
			if fail {
				status = "error_during_execution"
				text = ""
			} else {
				frame(map[string]any{"type": "assistant", "message": map[string]any{"id": "native-message", "content": []any{map[string]any{"type": "text", "text": "Hello!"}}}})
			}
			frame(map[string]any{"type": "result", "subtype": status, "is_error": fail, "result": text, "errors": []string{"secret-error"}, "total_cost_usd": 0.01})
		}
	case Antigravity:
		update := func(v map[string]any) { notify("session/update", map[string]any{"sessionId": session, "update": v}) }
		notify("session/update", map[string]any{"sessionId": "foreign", "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": "secret-foreign"}}})
		update(map[string]any{"sessionUpdate": "tool_call", "toolCallId": "native-tool", "kind": "execute", "status": "pending", "title": "secret-title", "rawInput": "secret-input", "content": []any{}})
		update(map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "native-tool", "status": "in_progress", "content": []any{map[string]any{"type": "content", "content": map[string]any{"type": "text", "text": "secret-tool-content"}}}})
		update(map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "native-tool", "status": "completed", "rawOutput": "secret-output", "content": []any{}})
		update(map[string]any{"sessionUpdate": "usage_update", "cost": map[string]any{"currency": "USD", "amount": 0.02}})
		delta = func(text string) {
			update(map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": text}})
		}
		complete = func() {
			stop := "end_turn"
			if fail {
				stop = "cancelled"
			} else {
				delta("!")
			}
			reply(map[string]any{"stopReason": stop})
		}
	}
	delta("Hel")
	if marker := os.Getenv("FIXTURE_STREAM_RELEASE"); marker != "" {
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, err := os.Stat(marker); err == nil {
				break
			}
			if time.Now().After(deadline) {
				os.Exit(10)
			}
			time.Sleep(time.Millisecond)
		}
	}
	if prompt == "stream-hang" {
		time.Sleep(time.Hour)
		os.Exit(0)
	}
	if prompt == "stream-overflow" {
		delta(strings.Repeat("x", streamByteLimit+1))
		time.Sleep(time.Hour)
		os.Exit(0)
	}
	delta("lo")
	complete()
	return true
}

func streamingTeam(t *testing.T, p Provider, enabled bool, onEvent func(Event), extra ...string) *Orchestrator {
	t.Helper()
	flag := "0"
	if enabled {
		flag = "1"
	}
	rt := fixtureRuntime(t, p, append([]string{"FIXTURE_EXPECT_PARTIAL=" + flag}, extra...)...)
	config := AgentConfig{Provider: p, Model: "test", StreamOutput: enabled}
	if p == Antigravity {
		config.Billing = API
		rt.Env = append(rt.Env, "GEMINI_API_KEY=fixture")
	}
	team, err := New(Options{Backend: rt, Agents: map[string]AgentConfig{"a": config}, OnEvent: onEvent})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { team.Close() })
	return team
}

func TestNativeStreaming(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		for _, enabled := range []bool{false, true} {
			name := string(p)
			if enabled {
				name += "/enabled"
			} else {
				name += "/default"
			}
			t.Run(name, func(t *testing.T) {
				var mu sync.Mutex
				var events []Event
				team := streamingTeam(t, p, enabled, func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() })
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				a, err := team.Start(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				defer a.Close()
				h, err := a.Message(ctx, "stream-ok")
				if err != nil {
					t.Fatal(err)
				}
				result, err := h.Wait(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if result.Text != "Hello!" {
					t.Fatalf("final answer %q", result.Text)
				}
				mu.Lock()
				defer mu.Unlock()
				states := map[string]map[int]string{}
				deltas, snapshots, progress := 0, 0, 0
				var toolID string
				terminal := false
				for _, e := range events {
					if e.Type == "task.completed" {
						terminal = true
					}
					if e.Type != EventOutputDelta && e.Type != EventOutputMessage && e.Type != EventNativeProgress {
						continue
					}
					if terminal {
						t.Fatal("stream event delivered after successful task completion")
					}
					if !enabled {
						t.Fatalf("stream event without opt-in: %s", e.Type)
					}
					if e.TaskID != result.TaskID || e.Agent != "a" || e.Provider != p {
						t.Fatalf("bad correlation: %+v", e)
					}
					if strings.Contains(string(e.Data), "secret") || strings.Contains(string(e.Data), "native-") {
						t.Fatalf("native metadata escaped: %s", e.Data)
					}
					if e.Type == EventNativeProgress {
						var v NativeProgressEvent
						if err := json.Unmarshal(e.Data, &v); err != nil {
							t.Fatal(err)
						}
						if v.ID == "" || (toolID != "" && toolID != v.ID) {
							t.Fatalf("operation identity: %+v", v)
						}
						toolID = v.ID
						if progress >= 3 {
							t.Fatal("extra progress event")
						}
						wantStatus := []string{"started", "running", "completed"}[progress]
						wantKind := "tool"
						if p == Codex {
							wantKind = "mcp_tool"
						} else if p == Antigravity {
							wantKind = "execute"
						}
						if v.Status != wantStatus || v.Kind != wantKind {
							t.Fatalf("progress metadata: %+v", v)
						}
						progress++
						continue
					}
					var v OutputEvent
					if err := json.Unmarshal(e.Data, &v); err != nil {
						t.Fatal(err)
					}
					if v.MessageID == "" {
						t.Fatal("missing message identity")
					}
					if states[v.MessageID] == nil {
						states[v.MessageID] = map[int]string{}
					}
					if e.Type == EventOutputDelta {
						states[v.MessageID][v.BlockIndex] += v.Text
						deltas++
					} else {
						states[v.MessageID][v.BlockIndex] = v.Text
						snapshots++
					}
				}
				if !terminal {
					t.Fatal("missing successful completion")
				}
				if enabled {
					found := false
					for _, blocks := range states {
						for _, text := range blocks {
							if text == "Hello!" {
								found = true
							}
						}
					}
					if !found || deltas < 2 || snapshots < 1 || progress != 3 {
						t.Fatalf("stream states=%v counts=%d/%d/%d", states, deltas, snapshots, progress)
					}
					if (p == Claude || p == Codex) && len(states) != 2 {
						t.Fatalf("message count %d", len(states))
					}
				}
			})
		}
	}
}

func TestNativeStreamingPartialFailure(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		t.Run(string(p), func(t *testing.T) {
			team := streamingTeam(t, p, true, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			h, err := a.Message(ctx, "stream-fail")
			if err != nil {
				t.Fatal(err)
			}
			r, err := h.Wait(ctx)
			if err == nil || r.Text != "Hello" {
				t.Fatalf("partial result %+v, %v", r, err)
			}
			if (p == Claude || p == Antigravity) && r.Cost.ReportedUSD == nil {
				t.Fatal("partial spending lost")
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatal("raw error escaped")
			}
		})
	}
}

func TestNativeStreamingBlockedCancellation(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		t.Run(string(p), func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			team := streamingTeam(t, p, true, func(e Event) {
				if e.Type == EventOutputDelta {
					once.Do(func() { close(entered) })
					<-release
				}
			})
			// Release before cleanup waits for the callback. Every wait below is bounded.
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { unblock(); a.Close() }()
			taskCtx, stop := context.WithCancel(ctx)
			defer stop()
			h, err := a.Message(taskCtx, "stream-hang")
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("native output never started")
			}
			stop()
			waitCtx, done := context.WithTimeout(context.Background(), 2*time.Second)
			defer done()
			_, err = h.Wait(waitCtx)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel: %v", err)
			}
			// A failed native instance rejects followups before allocating another worker,
			// even while its first callback is still blocked.
			for i := 0; i < 3; i++ {
				next, err := a.Message(waitCtx, "stream-ok")
				if err != nil {
					t.Fatal(err)
				}
				_, err = next.Wait(waitCtx)
				if err == nil || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("followup: %v", err)
				}
			}
		})
	}
}

func TestNativeStreamingDeliveryFailures(t *testing.T) {
	for _, scenario := range []string{"overflow", "panic"} {
		t.Run(scenario, func(t *testing.T) {
			team := streamingTeam(t, Codex, true, func(e Event) {
				if scenario == "panic" && e.Type == EventOutputDelta {
					panic("secret-panic")
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			prompt := "stream-ok"
			want := ErrStreamHandler
			if scenario == "overflow" {
				prompt = "stream-overflow"
				want = ErrStreamBackpressure
			}
			h, err := a.Message(ctx, prompt)
			if err != nil {
				t.Fatal(err)
			}
			_, err = h.Wait(ctx)
			if !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatal("callback panic escaped")
			}
		})
	}
}

func TestStreamDeliveryCountBound(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	d := newStreamDelivery(ctx, cancel, func(Event) { once.Do(func() { close(entered) }); <-release })
	defer close(release)
	// Independently bound both send and finish. A blocking-send regression can
	// ignore ctx while holding a full queue, so ctx alone cannot bound this test.
	done := make(chan error, 1)
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	go func() {
		d.send(Event{})
		select {
		case <-entered:
		case <-ctx.Done():
			done <- ctx.Err()
			return
		}
		for i := 0; i < streamEventLimit+1; i++ {
			d.send(Event{})
		}
		done <- d.finish()
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrStreamBackpressure) {
			t.Fatalf("count bound: %v", err)
		}
	case <-timer.C:
		t.Fatal("delivery send/finish did not return within 2s")
	}
}

func TestStreamingPreservesStructuredFollowups(t *testing.T) {
	for _, p := range []Provider{Codex, Claude} {
		t.Run(string(p), func(t *testing.T) {
			rt := fixtureRuntime(t, p, "FIXTURE_EXPECT_PARTIAL=1")
			var mu sync.Mutex
			events := map[string][]Event{}
			team, err := New(Options{Backend: rt, Agents: map[string]AgentConfig{"a": {Provider: p, Model: "test", StreamOutput: true, OutputSchema: countOutputSchema()}}, OnEvent: func(e Event) {
				if e.Type == EventOutputDelta || e.Type == EventOutputMessage {
					mu.Lock()
					events[e.TaskID] = append(events[e.TaskID], e)
					mu.Unlock()
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			defer team.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			previousMessage := ""
			for i := 1; i <= 2; i++ {
				h, err := a.Message(ctx, "structured")
				if err != nil {
					t.Fatal(err)
				}
				r, err := h.Wait(ctx)
				if err != nil {
					t.Fatal(err)
				}
				v, err := DecodeStructured[struct {
					Count int `json:"count"`
				}](r)
				if err != nil || v.Count != i {
					t.Fatalf("structured followup: %+v, %v", v, err)
				}
				mu.Lock()
				current := append([]Event(nil), events[r.TaskID]...)
				mu.Unlock()
				if len(current) != 3 || current[0].Type != EventOutputDelta || current[1].Type != EventOutputDelta || current[2].Type != EventOutputMessage {
					t.Fatalf("missing ordered schema-call stream: %+v", current)
				}
				var messageID, assembled string
				for _, e := range current {
					var out OutputEvent
					if err := json.Unmarshal(e.Data, &out); err != nil {
						t.Fatal(err)
					}
					if e.Agent != "a" || e.Provider != p || out.MessageID == "" || out.BlockIndex != 0 {
						t.Fatalf("stream correlation: %+v %+v", e, out)
					}
					if messageID == "" {
						messageID = out.MessageID
					} else if messageID != out.MessageID {
						t.Fatal("one answer changed message identity")
					}
					if e.Type == EventOutputDelta {
						assembled += out.Text
					} else {
						if out.Text != assembled {
							t.Fatal("schema-call snapshot disagrees with deltas")
						}
						assembled = out.Text
					}
				}
				if assembled != r.Text || messageID == previousMessage {
					t.Fatalf("schema-call stream/final identity: %q != %q", assembled, r.Text)
				}
				previousMessage = messageID
			}
		})
	}
}

// A real message identity and two chunks precede the complete block. The final
// result/turn frame is supplied by the surrounding structured-output fixture.
func fixtureAnswerStream(p Provider, text, session, turn string, send func(any)) {
	chunks := []string{text[:len(text)/2], text[len(text)/2:]}
	if p == Codex {
		frame := func(method string, fields map[string]any) {
			fields["threadId"] = session
			fields["turnId"] = turn
			send(map[string]any{"jsonrpc": "2.0", "method": method, "params": fields})
		}
		id := "answer-" + turn
		frame("item/started", map[string]any{"item": map[string]any{"type": "agentMessage", "id": id, "phase": "final_answer"}})
		for _, chunk := range chunks {
			frame("item/agentMessage/delta", map[string]any{"itemId": id, "delta": chunk})
		}
		frame("item/completed", map[string]any{"item": map[string]any{"type": "agentMessage", "id": id, "phase": "final_answer", "text": text}})
	} else {
		frame := func(v map[string]any) { v["session_id"] = session; v["parent_tool_use_id"] = nil; send(v) }
		event := func(v map[string]any) { frame(map[string]any{"type": "stream_event", "event": v}) }
		event(map[string]any{"type": "message_start", "message": map[string]any{"id": turn}})
		event(map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}})
		for _, chunk := range chunks {
			event(map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": chunk}})
		}
		frame(map[string]any{"type": "assistant", "message": map[string]any{"id": turn, "content": []any{map[string]any{"type": "text", "text": text}}}})
	}
}

func TestNativeFailureDoesNotWaitForBlockedDelivery(t *testing.T) {
	marker := t.TempDir() + "/started"
	entered, release := make(chan error, 1), make(chan struct{})
	team := streamingTeam(t, Codex, true, func(e Event) {
		if e.Type == EventOutputDelta {
			entered <- os.WriteFile(marker, []byte("ready"), 0600)
			<-release
		}
	}, "FIXTURE_STREAM_RELEASE="+marker)
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { unblock(); a.Close() }()
	h, err := a.Message(ctx, "stream-fail")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-entered:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("native output never entered callback")
	}
	waitCtx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	r, err := h.Wait(waitCtx)
	if err == nil || errors.Is(err, context.DeadlineExceeded) || r.Text != "Hello" {
		t.Fatalf("native failure with blocked delivery: %q, %v", r.Text, err)
	}
}

func TestClaudeSyntheticErrorsDoNotBecomeAnswers(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(strconv.FormatBool(partial), func(t *testing.T) {
			var mu sync.Mutex
			var events []Event
			team := streamingTeam(t, Claude, true, func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() })
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			prompt, want := "stream-api-error-empty", ""
			if partial {
				prompt, want = "stream-api-error-partial", "Safe partial"
			}
			h, err := a.Message(ctx, prompt)
			if err != nil {
				t.Fatal(err)
			}
			r, err := h.Wait(ctx)
			if err == nil || r.Text != want || r.Cost.ReportedUSD == nil {
				t.Fatalf("diagnostic result: %+v, %v", r, err)
			}
			mu.Lock()
			encoded, marshalErr := json.Marshal(events)
			mu.Unlock()
			if marshalErr != nil {
				t.Fatal(marshalErr)
			}
			result, _ := json.Marshal(r)
			if strings.Contains(string(encoded)+string(result)+err.Error(), "secret-") || strings.Contains(string(encoded)+string(result), "authentication_failed") {
				t.Fatal("provider diagnostic escaped")
			}
		})
	}
	// Every documented discriminator must be excluded, independently of native
	// failure canceling queued callbacks before they can be observed.
	for _, kind := range []string{"authentication_failed", "oauth_org_not_allowed", "account_on_hold", "verification_required", "billing_error", "rate_limit", "overloaded", "invalid_request", "model_not_found", "server_error", "unknown", "max_output_tokens", "cloud_credential_error"} {
		t.Run(kind, func(t *testing.T) {
			var events []Event
			c := newClaudeOutput(func(e Event) { events = append(events, e) })
			c.output.output(EventOutputDelta, "safe", 0, "Safe partial", "")
			events = nil
			raw, _ := json.Marshal(map[string]any{"type": "assistant", "error": kind, "message": map[string]any{"id": "safe", "content": []any{map[string]any{"type": "text", "text": "secret-diagnostic"}}}})
			if err := c.consume(raw); err != nil {
				t.Fatal(err)
			}
			if len(events) != 0 || c.output.latest != "safe" || c.output.text("safe") != "Safe partial" {
				t.Fatal("synthetic assistant changed model answer")
			}
		})
	}
}

func TestOutputPhaseNormalization(t *testing.T) {
	var events []Event
	o := newNativeOutput(func(e Event) { events = append(events, e) })
	for _, phase := range []string{"commentary", "partial_answer", "final_answer", "unknown", "provider-secret"} {
		key := phase
		o.message(key).phase = outputPhase(phase)
		o.output(EventOutputDelta, key, 0, "text", "")
		o.output(EventOutputMessage, key, 0, "text", phase)
		want := outputPhase(phase)
		for _, e := range events[len(events)-2:] {
			var out OutputEvent
			if err := json.Unmarshal(e.Data, &out); err != nil {
				t.Fatal(err)
			}
			if out.Phase != want {
				t.Fatalf("phase %q -> %q, want %q", phase, out.Phase, want)
			}
		}
	}
	o.output(EventOutputDelta, "preserve", 0, "a", "final_answer")
	o.output(EventOutputDelta, "preserve", 0, "b", "")
	var last OutputEvent
	_ = json.Unmarshal(events[len(events)-1].Data, &last)
	if last.Phase != "final_answer" {
		t.Fatal("absent delta phase erased known phase")
	}
}

// Report bytes/op for growing one-byte streams. This includes per-event JSON
// encoding and the final ordered block join; doubling input should double work,
// rather than copying every cumulative prefix at each delta.
func BenchmarkNativeOutputDeltas(b *testing.B) {
	for _, size := range []int{2048, 4096, 8192} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for n := 0; n < b.N; n++ {
				o := newNativeOutput(func(Event) {})
				for i := 0; i < size; i++ {
					o.output(EventOutputDelta, "answer", i%2, "x", "")
				}
				if len(o.text("answer")) != size {
					b.Fatal("partial text lost")
				}
			}
		})
	}
}

func TestACPToolContentDoesNotBreakConversation(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			var mu sync.Mutex
			var events []Event
			team := streamingTeam(t, Antigravity, enabled, func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() })
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			for _, prompt := range []string{"stream-ok", "identity"} {
				h, err := a.Message(ctx, prompt)
				if err != nil {
					t.Fatal(err)
				}
				r, err := h.Wait(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if r.Text == "" || r.Cost.ReportedUSD == nil || *r.Cost.ReportedUSD != 0.02 {
					t.Fatalf("tool-content result/followup: %+v", r)
				}
				if prompt == "stream-ok" && r.Text != "Hello!" {
					t.Fatalf("tool text entered answer: %q", r.Text)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			progress := 0
			for _, e := range events {
				if strings.Contains(string(e.Data), "secret-") {
					t.Fatalf("tool content escaped: %s", e.Data)
				}
				if e.Type == EventNativeProgress {
					progress++
				}
				if !enabled && (e.Type == EventNativeProgress || e.Type == EventOutputDelta || e.Type == EventOutputMessage) {
					t.Fatal("output without opt-in")
				}
			}
			if enabled && progress != 3 {
				t.Fatalf("tool content interrupted progress: %d", progress)
			}
		})
	}
}

func TestClaudeFailedSuccessResultText(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, partial := range []bool{false, true} {
			for _, variant := range []string{"result", "result-only", "result-unchecked"} {
				name := strconv.FormatBool(enabled) + "/" + strconv.FormatBool(partial) + "/" + variant
				t.Run(name, func(t *testing.T) {
					marker := t.TempDir() + "/native-runs"
					var mu sync.Mutex
					var events []Event
					team := streamingTeam(t, Claude, enabled, func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() }, "FIXTURE_STREAM_RUN_COUNT="+marker)
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					a, err := team.Start(ctx, "a")
					if err != nil {
						t.Fatal(err)
					}
					defer a.Close()
					suffix, want := "empty", ""
					if partial {
						suffix, want = "partial", "Safe partial"
					}
					h, err := a.Message(ctx, "stream-api-error-"+variant+"-"+suffix)
					if err != nil {
						t.Fatal(err)
					}
					r, err := h.Wait(ctx)
					if err == nil || r.Text != want || r.Cost.ReportedUSD == nil || *r.Cost.ReportedUSD != 0.01 {
						t.Fatalf("API-error result: %+v, %v", r, err)
					}
					mu.Lock()
					public, _ := json.Marshal(events)
					mu.Unlock()
					encoded, _ := json.Marshal(r)
					if strings.Contains(string(public)+string(encoded)+err.Error(), "secret-") {
						t.Fatal("API diagnostic became public content")
					}
					if !enabled {
						for _, e := range events {
							if e.Type == EventOutputDelta || e.Type == EventOutputMessage || e.Type == EventNativeProgress {
								t.Fatal("API-error output without opt-in")
							}
						}
					}
					assertClaudeFailureNotReplayed(t, a, ctx, marker)
				})
			}
		}
	}
}

func TestClaudeUncheckedDenialPreservesModelResult(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, suffix := range []string{"", "-no-verdict", "-after-error", "-result-only"} {
			t.Run(strconv.FormatBool(enabled)+suffix, func(t *testing.T) {
				marker := t.TempDir() + "/native-runs"
				var mu sync.Mutex
				var events []Event
				team := streamingTeam(t, Claude, enabled, func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() }, "FIXTURE_STREAM_RUN_COUNT="+marker)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				a, err := team.Start(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				defer a.Close()
				h, err := a.Message(ctx, "stream-permission-denial"+suffix)
				if err != nil {
					t.Fatal(err)
				}
				r, err := h.Wait(ctx)
				if err == nil || r.Text != "Genuine final answer" || r.Cost.ReportedUSD == nil || *r.Cost.ReportedUSD != 0.01 {
					t.Fatalf("unchecked-denial result: %+v, %v", r, err)
				}
				mu.Lock()
				public, _ := json.Marshal(events)
				mu.Unlock()
				result, _ := json.Marshal(r)
				if strings.Contains(string(public)+string(result)+err.Error(), "secret-") {
					t.Fatal("native permission metadata escaped")
				}
				assertClaudeFailureNotReplayed(t, a, ctx, marker)
			})
		}
	}
}

func assertClaudeFailureNotReplayed(t *testing.T, a *Agent, ctx context.Context, marker string) {
	t.Helper()
	h, err := a.Message(ctx, "stream-ok")
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Wait(ctx)
	if err == nil || !strings.Contains(err.Error(), "conversation is lost or uncertain") {
		t.Fatalf("failed conversation admitted followup: %v", err)
	}
	attempts, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(attempts), "\n") != 1 {
		t.Fatalf("native work replayed: %q", attempts)
	}
}
