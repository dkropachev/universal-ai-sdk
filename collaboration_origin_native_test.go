package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type collaborationOriginReply struct {
	Case     string `json:"case"`
	Rejected bool   `json:"rejected"`
	Text     string `json:"text"`
}

// This runs in the deterministic native subprocess. The main/child labels are
// fixture scenarios, not authenticated origin claims. Codex metadata distinguishes
// canonical callId from optional original model itemId, as in rust-v0.172.0.
// None of these fields establishes original SDK work in the bundled adapter.
func fixtureCollaborationToolCalls(provider Provider, prompt, thread, turn, endpoint, token string, send func(any)) (string, bool) {
	if !strings.HasPrefix(prompt, "collaboration-origin-") {
		return "", false
	}
	parts := strings.SplitN(prompt, ":", 2)
	if len(parts) != 2 {
		return "invalid origin fixture", true
	}
	toolName := parts[1]
	arguments := any(map[string]any{"text": "report"})
	if toolName == "collaboration" {
		arguments = map[string]any{"operation": "report", "input": arguments}
	}
	tests := []struct {
		name, thread, turn, call string
		meta                     bool
	}{
		{"unknown", "", "", "", false},
		{"main", thread, turn, "canonical-" + turn, true},
		{"child", thread + "-child", turn, "child-" + turn, true},
		{"foreign", "foreign-thread", turn, "foreign-call", true},
		{"late", thread, "turn-1", "canonical-turn-1", true},
		{"identity-only", thread, turn, "", true},
	}
	var replies []collaborationOriginReply
	for _, test := range tests {
		params := map[string]any{"name": toolName, "arguments": arguments}
		if test.meta {
			params["_meta"] = map[string]any{"threadId": test.thread, "sessionId": test.thread, "callId": test.call, "windowId": "window-" + test.turn, "itemId": "original-model-item-" + test.turn, "agentId": "claimed-main", "taskId": "claimed-current-work"}
		}
		if provider == Codex && test.call != "" {
			send(map[string]any{"jsonrpc": "2.0", "method": "item/started", "params": map[string]any{"threadId": test.thread, "turnId": test.turn, "item": map[string]any{"id": test.call, "type": "mcpToolCall", "server": "universal", "tool": toolName, "arguments": arguments, "status": "inProgress"}}})
		}
		replies = append(replies, fixtureOriginHTTP(endpoint, token, test.name, params))
	}
	// Ordinary native tools still execute, with the unchanged provider contract.
	replies = append(replies, fixtureOriginHTTP(endpoint, token, "ordinary", map[string]any{"name": "add", "arguments": map[string]any{"a": 20, "b": 22}}))
	data, _ := json.Marshal(replies)
	return string(data), true
}

func fixtureOriginHTTP(endpoint, token, name string, params map[string]any) collaborationOriginReply {
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return collaborationOriginReply{Case: name, Text: "fixture request failed"}
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return collaborationOriginReply{Case: name, Text: "fixture HTTP failed"}
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK {
		return collaborationOriginReply{Case: name, Text: "fixture HTTP response failed"}
	}
	var decoded struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if json.Unmarshal(data, &decoded) != nil || len(decoded.Result.Content) != 1 {
		return collaborationOriginReply{Case: name, Text: "fixture MCP result failed"}
	}
	return collaborationOriginReply{Case: name, Rejected: decoded.Result.IsError, Text: decoded.Result.Content[0].Text}
}

func TestCollaborationNativeOriginFailsClosedAcrossTurnsAndMemberships(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude, Antigravity} {
		for _, generic := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/generic=%v", provider, generic), func(t *testing.T) {
				backend := fixtureRuntime(t, provider, "GEMINI_API_KEY=fixture-api-key")
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				input := make(chan Work, 1)
				h := newCollaborationTest(t, CollaborationOptions{Work: input})
				var privileged, ordinary, inheritedStamp atomic.Int32
				op := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
					privileged.Add(1)
					return "unauthorized", nil
				})
				var prepared []Tool
				var bridge *CollaborationBridge
				if generic {
					bridge = mustBridge(t, op)
					prepared = []Tool{bridge.Tool()}
				} else {
					var err error
					prepared, err = h.Tools("p", op)
					if err != nil {
						t.Fatal(err)
					}
				}
				name := prepared[0].Name
				prepared = append(prepared, Tool{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
					if stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution); ok && (stamp.controller != nil || stamp.membership != nil || stamp.taskID != "") {
						inheritedStamp.Add(1)
					}
					ordinary.Add(1)
					return 42, nil
				}})
				config := AgentConfig{Provider: provider, Model: "test", Tools: prepared}
				if provider == Antigravity {
					config.Billing = API
				}
				team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": config}})
				if err != nil {
					t.Fatal(err)
				}
				var agent *Agent
				// Capture ownership before Start or an assertion can fail. Cancel first,
				// and bound process cleanup even when the regression unexpectedly admits.
				t.Cleanup(func() {
					cancel()
					done := make(chan struct{})
					go func() { _ = team.Close(); close(done) }()
					select {
					case <-done:
					case <-time.After(3 * time.Second):
						t.Error("native origin cleanup timed out")
					}
					runtime.KeepAlive(agent)
				})
				agent, err = team.Start(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				defer runtime.KeepAlive(agent)
				for work := 1; work <= 2; work++ {
					if generic {
						if err := bridge.Bind(h, "p", agent); err != nil {
							t.Fatal(err)
						}
					}
					if err := h.Attach("p", agent); err != nil {
						t.Fatal(err)
					}
					input <- Work{ID: fmt.Sprintf("sdk-work-%d", work), Goal: fmt.Sprintf("collaboration-origin-%d:%s", work, name), Assignee: "p", Context: ctx}
					if receipt := collabReceive(t, h.Admissions()); !receipt.Admitted {
						t.Fatal(receipt)
					}
					outcome := collabReceive(t, h.Outcomes())
					if outcome.Outcome.Err != nil {
						t.Fatal(outcome.Outcome.Err)
					}
					var replies []collaborationOriginReply
					if err := json.Unmarshal([]byte(outcome.Outcome.Result.Text), &replies); err != nil {
						t.Fatal(err, outcome.Outcome.Result.Text)
					}
					if len(replies) != 7 {
						t.Fatal(replies)
					}
					for _, reply := range replies {
						if reply.Case == "ordinary" {
							if reply.Rejected || reply.Text != "42" {
								t.Fatal("ordinary native tool changed", reply)
							}
							continue
						}
						if !reply.Rejected || reply.Text != ErrCollaborationOrigin.Error() {
							t.Fatal("unknown native origin admitted", reply)
						}
					}
					if privileged.Load() != 0 || ordinary.Load() != int32(work) || inheritedStamp.Load() != 0 {
						t.Fatal("incorrect host callbacks or inherited authority", privileged.Load(), ordinary.Load(), inheritedStamp.Load())
					}
					if err := h.Detach("p"); err != nil {
						t.Fatal(err)
					}
				}
				// A late HTTP caller between turns has no active scope either. It cannot
				// regain access from the endpoint token or retained native identity.
				backend.mu.Lock()
				native := backend.agents[agent.Status().AgentID]
				backend.mu.Unlock()
				reply := fixtureOriginHTTP(native.tools.url, native.tools.token, "between-turns", map[string]any{"name": name, "arguments": map[string]any{"operation": "report", "input": map[string]any{"text": "late"}}, "_meta": map[string]any{"threadId": native.conversation, "callId": "canonical-turn-1"}})
				if !reply.Rejected || reply.Text != ErrCollaborationOrigin.Error() || privileged.Load() != 0 {
					t.Fatal(reply, privileged.Load())
				}
			})
		}
	}
}
