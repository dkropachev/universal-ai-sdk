package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"
)

// This subprocess emits the reviewed provider shapes after a host-controlled
// barrier. No authenticated native process or model is involved.
func fixtureNativeChildren(p Provider, prompt, root, turn, endpoint, token string, send func(any)) bool {
	if prompt != "native-children" && prompt != "native-children-followup" {
		return false
	}
	child := "private-child-sentinel"
	notify := func(method string, params any) {
		send(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
	}
	task := func(subtype string, extra map[string]any) {
		v := map[string]any{"type": "system", "subtype": subtype, "session_id": root, "task_id": child, "run_id": "private-run-001"}
		for k, x := range extra {
			v[k] = x
		}
		send(v)
	}
	finish := func(total int) {
		if p == Claude {
			send(map[string]any{"type": "result", "subtype": "success", "session_id": root, "parent_tool_use_id": nil, "result": "parent done", "total_cost_usd": float64(total) / 100, "modelUsage": map[string]any{"test": map[string]any{"inputTokens": total, "outputTokens": 0, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0, "webSearchRequests": 0}}})
		} else {
			notify("item/completed", map[string]any{"threadId": root, "turnId": turn, "item": map[string]any{"id": "answer", "type": "agentMessage", "text": "parent done", "phase": "final_answer"}})
			notify("thread/tokenUsage/updated", map[string]any{"threadId": root, "turnId": turn, "tokenUsage": map[string]any{"total": map[string]any{"inputTokens": total, "outputTokens": 0, "cachedInputTokens": 0, "reasoningOutputTokens": 0, "totalTokens": total}}})
			notify("turn/completed", map[string]any{"threadId": root, "turn": map[string]any{"id": turn, "status": "completed"}})
		}
	}
	if prompt == "native-children-followup" {
		if p == Claude {
			task("task_updated", map[string]any{"patch": map[string]any{"status": "completed"}})
			task("task_notification", map[string]any{"status": "completed", "summary": "private-summary-sentinel", "usage": map[string]any{"total_tokens": 10, "tool_uses": 2, "duration_ms": 9}})
		} else {
			notify("item/completed", map[string]any{"threadId": root, "turnId": "turn-1", "item": map[string]any{"type": "subAgentActivity", "agentThreadId": child, "kind": "completed"}})
			notify("turn/completed", map[string]any{"threadId": child, "turn": map[string]any{"id": "private-child-turn", "status": "completed"}})
		}
		finish(10)
		return true
	}
	if p == Claude {
		send(map[string]any{"type": "assistant", "session_id": root, "parent_tool_use_id": nil, "message": map[string]any{"content": []any{map[string]any{"type": "tool_use", "id": "private-spawn", "name": "Agent"}}}})
	} else {
		notify("item/completed", map[string]any{"threadId": root, "turnId": turn, "item": map[string]any{"type": "collabAgentToolCall", "tool": "spawnAgent", "senderThreadId": root, "receiverThreadIds": []string{child}, "agentsStates": map[string]any{child: map[string]any{"status": "running"}}}})
	}
	finish(7)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(os.Getenv("FIXTURE_CHILD_RELEASE")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			os.Exit(19)
		}
		time.Sleep(time.Millisecond)
	}
	if p == Codex {
		fixtureCodexStringStatuses(root, send)
	}
	if p == Claude {
		task("task_started", map[string]any{"task_type": "local_agent", "subagent_type": "general-purpose", "tool_use_id": "private-spawn", "description": "private-description-sentinel"})
		task("task_progress", map[string]any{"usage": map[string]any{"total_tokens": 3, "tool_uses": 1, "duration_ms": 5}})
	} else {
		notify("thread/started", map[string]any{"thread": map[string]any{"id": child, "parentThreadId": root, "sessionId": "private-child-session"}})
		notify("turn/started", map[string]any{"threadId": child, "turn": map[string]any{"id": "private-child-turn", "status": "inProgress"}})
		notify("thread/tokenUsage/updated", map[string]any{"threadId": child, "turnId": "private-child-turn", "tokenUsage": map[string]any{"total": map[string]any{"totalTokens": 3}}})
	}
	if path := os.Getenv("FIXTURE_CHILD_TOOL_RELEASE"); path != "" {
		deadline := time.Now().Add(10 * time.Second)
		for {
			if _, err := os.Stat(path); err == nil {
				break
			}
			if time.Now().After(deadline) {
				os.Exit(22)
			}
			time.Sleep(time.Millisecond)
		}
	}
	reply := fixtureOriginHTTP(endpoint, token, "child", map[string]any{"name": "child_tool", "arguments": map[string]any{}, "_meta": map[string]any{"threadId": child, "sessionId": "private-child-session"}})
	if reply.Rejected {
		os.Exit(20)
	}
	return true
}

func receiveChild(t *testing.T, ctx context.Context, events <-chan Event, match func(NativeChild) bool) NativeChild {
	t.Helper()
	for {
		select {
		case <-ctx.Done():
			t.Fatal("child event deadline", ctx.Err())
			return NativeChild{}
		case event := <-events:
			if event.Type != EventNativeChild {
				continue
			}
			var v NativeChildEvent
			if err := json.Unmarshal(event.Data, &v); err != nil {
				t.Fatal(err)
			}
			if v.Child != nil && match(*v.Child) {
				return *v.Child
			}
		}
	}
}
func TestNativeChildrenBetweenTurns(t *testing.T) {
	for _, p := range []Provider{Claude, Codex} {
		t.Run(string(p), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			release := filepath.Join(t.TempDir(), "release")
			toolRelease := release + "-tool"
			backend := fixtureRuntime(t, p, "FIXTURE_CHILD_RELEASE="+release, "FIXTURE_CHILD_TOOL_RELEASE="+toolRelease)
			events := make(chan Event, 64)
			tools := make(chan NativeToolExecution, 2)
			team, err := New(Options{Backend: backend, Concurrency: 1, Prices: testPrices(), OnEvent: func(e Event) {
				select {
				case events <- e:
				case <-ctx.Done():
				}
			}, Agents: map[string]AgentConfig{"a": {Provider: p, Model: "test", Tools: []Tool{{Name: "child_tool", InputSchema: map[string]any{"type": "object"}, Execute: func(c context.Context, _ json.RawMessage) (any, error) {
				info, ok := NativeToolContext(c)
				if !ok {
					return nil, errors.New("missing context")
				}
				select {
				case tools <- info:
				case <-ctx.Done():
				}
				return "ok", nil
			}}}}}})
			if err != nil {
				t.Fatal(err)
			}
			var a *Agent
			defer func() { closeChildTeam(t, team, cancel); goruntime.KeepAlive(a) }()
			a, err = team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			first, err := a.Message(ctx, "native-children")
			if err != nil {
				t.Fatal(err)
			}
			result, err := first.Wait(ctx)
			if err != nil || result.Text != "parent done" {
				t.Fatalf("parent: %+v %v", result, err)
			}
			if err := os.WriteFile(release, nil, 0600); err != nil {
				t.Fatal(err)
			}
			child := receiveChild(t, ctx, events, func(c NativeChild) bool { return c.Usage.TotalTokens != nil && *c.Usage.TotalTokens == 3 })
			if child.TaskID != result.TaskID || !child.OriginKnown || !child.AncestryKnown || child.Terminal || child.RunID == "" {
				t.Fatalf("child: %+v parent: %+v", child, result)
			}
			// Stdio observation and HTTP execution have independent scheduling.
			// Release the call only after the child/session has been observed.
			select {
			case <-tools:
				t.Fatal("tool ran before its observation barrier was released")
			default:
			}
			if err := os.WriteFile(toolRelease, nil, 0600); err != nil {
				t.Fatal(err)
			}
			select {
			case info := <-tools:
				if info.AgentID != a.c.id || info.OriginKnown || info.TaskID != "" || info.WorkID != "" {
					t.Fatalf("tool work attribution: %+v", info)
				}
				if p == Codex && (info.Origin != NativeToolChild || info.ChildID != child.ChildID) {
					t.Fatalf("codex context: %+v", info)
				}
				if p == Claude && (info.Origin != NativeToolUnknown || info.ChildID != "") {
					t.Fatalf("claude context: %+v", info)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			second, err := a.Message(ctx, "native-children-followup")
			if err != nil {
				t.Fatal(err)
			}
			secondResult, err := second.Wait(ctx)
			if err != nil {
				t.Fatal(err)
			}
			terminal := receiveChild(t, ctx, events, func(c NativeChild) bool {
				return c.Terminal && (p != Claude || c.Usage.TotalTokens != nil && *c.Usage.TotalTokens == 10)
			})
			if terminal.TaskID != result.TaskID || terminal.TaskID == secondResult.TaskID || terminal.ChildID != child.ChildID || terminal.State != NativeChildCompleted {
				t.Fatalf("late terminal: %+v", terminal)
			}
			snapshot, err := a.NativeChildren()
			if err != nil || snapshot.Complete || len(snapshot.Children) != 1 || snapshot.Children[0].State != NativeChildCompleted {
				t.Fatalf("snapshot: %+v %v", snapshot, err)
			}
			data, _ := json.Marshal(snapshot)
			if strings.Contains(string(data), "private-") {
				t.Fatalf("native metadata leaked: %s", data)
			}
			// Child counters never create an additional ledger row or inflate parent totals.
			rows := team.Ledger().Entries()
			if len(rows) != 2 {
				t.Fatalf("ledger: %+v", rows)
			}
			if p == Claude {
				sum := 0.0
				for _, row := range rows {
					if row.ReportedUSD == nil {
						t.Fatalf("missing reported aggregate: %+v", row)
					}
					sum += *row.ReportedUSD
				}
				if sum != .10 {
					t.Fatalf("aggregate charged %v", sum)
				}
			}
			cancel()
			closed := make(chan error, 1)
			go func() { closed <- a.Close() }()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(6 * time.Second):
				t.Fatal("agent close timed out")
			}
			snapshot, err = a.NativeChildren()
			if err != nil || !snapshot.ObservationLost || snapshot.Children[0].State != NativeChildCompleted {
				t.Fatalf("closed snapshot: %+v %v", snapshot, err)
			}
		})
	}
}

func parserRouter(p Provider) *nativeRouter {
	return &nativeRouter{n: &nativeAgent{config: AgentConfig{Provider: p}}, id: "host", root: "private-root", origins: map[string]nativeOrigin{}, toolOrigins: map[string]nativeOrigin{}, toolParents: map[string]string{}, children: map[string]*nativeChildRecord{}}
}
func parseChild(t *testing.T, r *nativeRouter, method, body string) []NativeChildEvent {
	t.Helper()
	f := wireFrame{Method: method, Params: json.RawMessage(body), raw: json.RawMessage(body)}
	var out []NativeChildEvent
	var err error
	if r.n.config.Provider == Claude {
		out, _, _, err = r.claude(f)
	} else {
		out, _, _, err = r.codex(f)
	}
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func TestNativeChildClaudePartialAndRunOrdering(t *testing.T) {
	r := parserRouter(Claude)
	send := func(sub, extra string) []NativeChildEvent {
		return parseChild(t, r, "", fmt.Sprintf(`{"type":"system","subtype":%q,"session_id":"private-root","task_id":"private-child","run_id":"002"%s}`, sub, extra))
	}
	send("task_notification", `,"status":"completed"`)
	if len(r.snapshot().Children) != 0 {
		t.Fatal("unclassified task exposed")
	}
	send("task_started", `,"task_type":"local_agent"`)
	c := r.snapshot().Children[0]
	if !c.Terminal || c.State != NativeChildCompleted || c.OriginKnown || c.AncestryKnown {
		t.Fatalf("terminal-before-start: %+v", c)
	}
	if got := send("task_notification", `,"status":"completed"`); len(got) != 1 || got[0].Kind != "" {
		t.Fatal("duplicate terminal not deduplicated", got)
	}
	send("task_updated", `,"patch":{"description":"private-description"}`)
	parseChild(t, r, "", `{"type":"system","subtype":"task_started","session_id":"private-root","task_id":"private-child","run_id":"003","task_type":"local_agent"}`)
	parseChild(t, r, "", `{"type":"system","subtype":"task_notification","session_id":"private-root","task_id":"private-child","run_id":"001","status":"failed"}`)
	parseChild(t, r, "", `{"type":"system","subtype":"task_notification","session_id":"private-root","task_id":"private-child","status":"completed"}`)
	c = r.snapshot().Children[0]
	if c.RunID == "" || c.RunID == r.children["private-child"].run || c.Terminal || c.State != NativeChildRunning || !c.Uncertain {
		t.Fatalf("run ordering: %+v", c)
	}
	parseChild(t, r, "", `{"type":"system","subtype":"background_tasks_changed","session_id":"private-root","tasks":[{"task_id":"private-child","run_id":"003","task_type":"local_agent"}]}`)
	parseChild(t, r, "", `{"type":"system","subtype":"background_tasks_changed","session_id":"private-root","tasks":[]}`)
	c = r.snapshot().Children[0]
	if c.Terminal || c.State != NativeChildUnknown || c.Live == nil || *c.Live {
		t.Fatalf("membership disappearance: %+v", c)
	}
	for _, kind := range []string{"local_bash", "mcp_task", "local_workflow"} {
		parseChild(t, r, "", fmt.Sprintf(`{"type":"system","subtype":"task_started","session_id":"private-root","task_id":%q,"task_type":%q}`, kind, kind))
	}
	parseChild(t, r, "", `{"type":"system","subtype":"task_started","session_id":"private-root","task_id":"main","task_type":"local_agent","subagent_type":"main-session"}`)
	if len(r.snapshot().Children) != 1 {
		t.Fatal("non-child task exposed")
	}
}
func TestNativeChildCodexAncestryAndFollowup(t *testing.T) {
	r := parserRouter(Codex)
	r.origins["private-turn"] = nativeOrigin{task: "host-task"}
	meta := json.RawMessage(`{"threadId":"private-grandchild","sessionId":"private-session"}`)
	if info := r.toolContext(meta); info.Origin != NativeToolUnknown || info.ChildID != "" || info.OriginKnown {
		t.Fatalf("unobserved child gained tool identity: %+v", info)
	}
	parseChild(t, r, "turn/completed", `{"threadId":"private-grandchild","turn":{"id":"early","status":"completed"}}`)
	parseChild(t, r, "thread/started", `{"thread":{"id":"private-grandchild","parentThreadId":"private-child","sessionId":"private-session"}}`)
	if len(r.snapshot().Children) != 0 {
		t.Fatal("foreign orphan exposed")
	}
	parseChild(t, r, "item/completed", `{"threadId":"private-root","turnId":"private-turn","item":{"type":"collabAgentToolCall","tool":"spawnAgent","senderThreadId":"private-root","receiverThreadIds":["private-child"],"agentsStates":{"private-child":{"status":"running"}}}}`)
	if len(r.snapshot().Children) != 2 {
		t.Fatal("deferred ancestry not repaired")
	}
	grand := r.children["private-grandchild"]
	if !grand.value.Terminal || grand.value.ParentChildID != r.children["private-child"].value.ChildID || grand.value.TaskID != "host-task" {
		t.Fatalf("nested child: %+v", grand.value)
	}
	parseChild(t, r, "turn/started", `{"threadId":"private-grandchild","turn":{"id":"new","status":"inProgress"}}`)
	parseChild(t, r, "turn/completed", `{"threadId":"private-grandchild","turn":{"id":"early","status":"completed"}}`)
	parseChild(t, r, "thread/status/changed", `{"threadId":"private-grandchild","status":{"type":"idle"}}`)
	if grand.value.Terminal || grand.value.State != NativeChildIdle {
		t.Fatalf("idle means completed: %+v", grand.value)
	}
	// Tool identity is checked before closure; closure revokes that observation.
	info := r.toolContext(meta)
	if info.Origin != NativeToolChild || info.ChildID != grand.value.ChildID || info.OriginKnown {
		t.Fatalf("child context: %+v", info)
	}
	parseChild(t, r, "thread/closed", `{"threadId":"private-grandchild"}`)
	if grand.value.Terminal || !grand.value.ObservationLost || grand.value.State != NativeChildUnknown {
		t.Fatalf("closure fabricated terminal: %+v", grand.value)
	}
	for _, meta := range []string{`{}`, `{"threadId":"private-grandchild","sessionId":"wrong"}`, `{"threadId":"foreign","sessionId":"private-session"}`} {
		if r.toolContext(json.RawMessage(meta)).Origin != NativeToolUnknown {
			t.Fatal("unproven metadata accepted")
		}
	}
	copy := r.snapshot()
	copy.Children[0].State = NativeChildFailed
	if r.snapshot().Children[0].State == NativeChildFailed {
		t.Fatal("snapshot aliased")
	}
}

func TestNativeChildDeferredOriginAndUnknownLauncher(t *testing.T) {
	r := parserRouter(Claude)
	// An unbound nested assistant is never mistaken for a root launcher.
	parseChild(t, r, "", `{"type":"assistant","session_id":"private-root","parent_tool_use_id":"missing-launcher","message":{"content":[{"type":"tool_use","id":"nested-spawn","name":"Agent"}]}}`)
	parseChild(t, r, "", `{"type":"system","subtype":"task_started","session_id":"private-root","task_id":"nested","run_id":"001","task_type":"local_agent","tool_use_id":"nested-spawn"}`)
	c := r.snapshot().Children[0]
	if c.AncestryKnown || c.OriginKnown {
		t.Fatalf("unknown launcher became root: %+v", c)
	}
	codex := parserRouter(Codex)
	parseChild(t, codex, "thread/started", `{"thread":{"id":"child","sessionId":"session","source":{"subAgent":{"thread_spawn":{"parent_thread_id":"private-root","depth":1}}}}}`)
	if len(codex.snapshot().Children) != 1 || !codex.snapshot().Children[0].AncestryKnown {
		t.Fatal("source ancestry not recognized")
	}
	parseChild(t, codex, "thread/started", `{"thread":{"id":"child","sessionId":"session","parentThreadId":"unobserved-parent"}}`)
	c = codex.snapshot().Children[0]
	if c.AncestryKnown || c.ParentChildID != "" || !c.Uncertain {
		t.Fatalf("contradictory ancestry retained: %+v", c)
	}
}

func TestNativeChildParentResponseRaceAndHistoricalFilter(t *testing.T) {
	r := parserRouter(Codex)
	s, err := r.begin(Request{TaskID: "host-task", Correlation: Correlation{WorkID: "work"}})
	if err != nil {
		t.Fatal(err)
	}
	// The sole intake can see a completion before turn/start's caller binds its
	// response. Binding must recognize exactly that queued terminal, preserving it.
	r.route(wireFrame{Method: "turn/completed", Params: json.RawMessage(`{"threadId":"private-root","turn":{"id":"early","status":"completed"}}`)})
	if err := r.bindTurn(s, "early"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.settled:
	default:
		t.Fatal("exact terminal settlement lost")
	}
	if len(s.events) != 1 {
		t.Fatal("completion not retained for parent collector")
	}
	r.end(s)
	newer, err := r.begin(Request{TaskID: "new-host-task"})
	if err != nil {
		t.Fatal(err)
	}
	defer r.end(newer)
	if err := r.bindTurn(newer, "newer"); err != nil {
		t.Fatal(err)
	}
	parseChild(t, r, "item/completed", `{"threadId":"private-root","turnId":"early","item":{"type":"subAgentActivity","agentThreadId":"late-child","kind":"started"}}`)
	c := r.snapshot().Children[0]
	if c.TaskID != "host-task" || c.WorkID != "work" {
		t.Fatalf("historical attribution changed: %+v", c)
	}
	r.route(wireFrame{Method: "turn/completed", Params: json.RawMessage(`{"threadId":"private-root","turn":{"id":"early","status":"completed"}}`)})
	if len(newer.events) != 0 {
		t.Fatal("old terminal routed to new parent")
	}
	select {
	case <-newer.settled:
		t.Fatal("old terminal settled newer turn")
	default:
	}
}
