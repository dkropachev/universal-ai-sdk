package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type collaborationToolSession struct {
	ctx     context.Context
	request Request
	finish  chan struct{}
}

func toolSessionBackend(sessions chan<- collaborationToolSession) Backend {
	return backendFunc(func(ctx context.Context, request Request, _ func(Event)) (Response, error) {
		s := collaborationToolSession{ctx, request, make(chan struct{})}
		select {
		case sessions <- s:
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
		select {
		case <-s.finish:
			return Response{Text: "completed", Accounting: testAccounting()}, nil
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
	})
}
func toolTestTeam(t *testing.T, tools []Tool, backend Backend) (*Orchestrator, *Agent) {
	t.Helper()
	o, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: tools}}, Prices: testPrices()})
	if err != nil {
		t.Fatal(err)
	}
	var a *Agent
	t.Cleanup(func() {
		done := make(chan struct{})
		go func() { _ = o.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("tool team cleanup timed out")
		}
		runtime.KeepAlive(a)
	})
	a, err = o.Start(context.Background(), "same")
	if err != nil {
		t.Fatal(err)
	}
	return o, a
}
func testOperation(handler func(context.Context, CollaborationInvocation, json.RawMessage) (any, error)) CollaborationOperation {
	return CollaborationOperation{Name: "report", Description: "Submit a bounded report to host policy.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string", "minLength": 1, "maxLength": 32}}, "required": []string{"text"}, "additionalProperties": false}, Execute: handler}
}
func mustBridge(t *testing.T, operations ...CollaborationOperation) *CollaborationBridge {
	t.Helper()
	b, err := NewCollaborationBridge(operations...)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func submitToolWork(t *testing.T, h *Collaboration, input chan<- Work, sessions <-chan collaborationToolSession, id string) collaborationToolSession {
	t.Helper()
	select {
	case input <- Work{ID: id, Goal: "invoke tools", Assignee: "p"}:
	case <-time.After(3 * time.Second):
		t.Fatal("work submission timed out")
	}
	if admission := collabReceive(t, h.Admissions()); !admission.Admitted {
		t.Fatal(admission)
	}
	return collabReceive(t, sessions)
}
func finishToolWork(t *testing.T, h *Collaboration, s collaborationToolSession) {
	t.Helper()
	close(s.finish)
	if outcome := collabReceive(t, h.Outcomes()); outcome.Outcome.Err != nil {
		t.Fatal(outcome)
	}
}
func toolRPC(t *testing.T, e *toolEndpoint, method string, params any) json.RawMessage {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+e.token)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 {
		t.Fatal(response.StatusCode, string(data))
	}
	var reply struct{ Result json.RawMessage }
	if err := json.Unmarshal(data, &reply); err != nil {
		t.Fatal(err)
	}
	return reply.Result
}

func TestCollaborationToolsConstructionOrdersAndImmutableCatalog(t *testing.T) {
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint("generic=", generic), func(t *testing.T) {
			sessions := make(chan collaborationToolSession, 2)
			calls := make(chan CollaborationInvocation, 4)
			operation := testOperation(func(ctx context.Context, inv CollaborationInvocation, input json.RawMessage) (any, error) {
				calls <- inv
				return json.RawMessage(input), nil
			})
			input := make(chan Work, 2)
			var h *Collaboration
			var bridge *CollaborationBridge
			var tools []Tool
			if generic {
				bridge = mustBridge(t, operation)
				tools = []Tool{bridge.Tool()}
			} else {
				h = newCollaborationTest(t, CollaborationOptions{Work: input})
				var err error
				tools, err = h.Tools("p", operation)
				if err != nil {
					t.Fatal(err)
				}
			}
			original, _ := json.Marshal(tools)
			operation.InputSchema["type"] = "string" // original caller definition is no longer owned.
			team, a := toolTestTeam(t, tools, toolSessionBackend(sessions))
			defer runtime.KeepAlive(a)

			startupEndpoint, err := openTools(a.c.config)
			if err != nil {
				t.Fatal(err)
			}
			defer startupEndpoint.close()
			startupSpecs := toolRPC(t, startupEndpoint, "tools/list", nil)
			if generic {
				h = newCollaborationTest(t, CollaborationOptions{Work: input})
				if err := h.Attach("p", a); !errors.Is(err, ErrCollaborationTools) {
					t.Fatal("unbound attached", err)
				}
				if err := bridge.Bind(h, "p", a); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Attach("p", a); err != nil {
				t.Fatal(err)
			}
			s := submitToolWork(t, h, input, sessions, "first")
			endpoint, err := openTools(s.request.Agent)
			if err != nil {
				t.Fatal(err)
			}
			defer endpoint.close()
			endpoint.begin(s.ctx, func(Event) {})
			before := toolRPC(t, endpoint, "tools/list", nil)
			if !bytes.Equal(startupSpecs, before) {
				t.Fatal("binding changed pre-start catalog")
			}
			arg := json.RawMessage(`{"text":"hello"}`)
			if generic {
				arg = json.RawMessage(`{"operation":"report","input":{"text":"hello"}}`)
			}
			reply := toolRPC(t, endpoint, "tools/call", map[string]any{"name": tools[0].Name, "arguments": arg})
			if !strings.Contains(string(reply), `"isError":true`) || !strings.Contains(string(reply), "external native tool provenance is unavailable") {
				t.Fatal("HTTP call inherited trusted backend authority", string(reply))
			}
			if _, err := s.request.Agent.Tools[0].Execute(externalToolContext(s.ctx), arg); !errors.Is(err, ErrCollaborationOrigin) || !errors.Is(err, ErrUnsupportedFeature) {
				t.Fatal("untyped unknown-origin failure", err)
			}
			if _, err := s.request.Agent.Tools[0].Execute(s.ctx, arg); err != nil {
				t.Fatal("trusted custom backend call", err)
			}
			inv := collabReceive(t, calls)
			if inv.AgentID != a.Status().AgentID || inv.CollaborationID != h.ID() || inv.Participant != "p" || inv.WorkID != "first" || inv.TaskID != s.request.TaskID || inv.MembershipRevision == 0 || inv.GrantRevision == 0 {
				t.Fatal(inv, s.request)
			}
			if err := h.SetToolGrants("p"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.request.Agent.Tools[0].Execute(s.ctx, arg); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("revoked call", err)
			}
			if err := h.SetToolGrants("p", "not-installed"); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal(err)
			}
			if err := h.SetToolGrants("p", "report"); err != nil {
				t.Fatal(err)
			}
			if _, err := s.request.Agent.Tools[0].Execute(s.ctx, arg); err != nil {
				t.Fatal(err)
			}
			restored := collabReceive(t, calls)
			if restored.GrantRevision <= inv.GrantRevision || restored.MembershipRevision != inv.MembershipRevision {
				t.Fatal(restored, inv)
			}
			if !bytes.Equal(before, toolRPC(t, endpoint, "tools/list", nil)) {
				t.Fatal("grant update changed advertised tools")
			}
			finishToolWork(t, h, s)
			if _, err := s.request.Agent.Tools[0].Execute(context.WithoutCancel(s.ctx), arg); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("finished task retained authority", err)
			}
			if err := h.Detach("p"); err != nil {
				t.Fatal(err)
			}
			if generic {
				if err := bridge.Bind(h, "p", a); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Attach("p", a); err != nil {
				t.Fatal(err)
			}
			s2 := submitToolWork(t, h, input, sessions, "second")
			if _, err := s2.request.Agent.Tools[0].Execute(s2.ctx, arg); err != nil {
				t.Fatal(err)
			}
			second := collabReceive(t, calls)
			if second.MembershipRevision <= inv.MembershipRevision || second.AgentID != inv.AgentID {
				t.Fatal(inv, second)
			}
			if _, err := s.request.Agent.Tools[0].Execute(s.ctx, arg); err == nil {
				t.Fatal("stale task dispatched")
			}
			finishToolWork(t, h, s2)
			if err := h.Detach("p"); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, toolRPC(t, endpoint, "tools/list", nil)) {
				t.Fatal("detach/rebind changed advertised tools")
			}
			installed, _ := json.Marshal(a.c.config.Tools)
			if !bytes.Equal(original, installed) {
				t.Fatalf("binding changed startup definitions\n%s\n%s", original, installed)
			}
			// Same-name starts materialize independent wrappers and need their own membership.
			b, err := team.Start(context.Background(), "same")
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.KeepAlive(b)
			if b.Status().AgentID == a.Status().AgentID {
				t.Fatal("instance reused")
			}
			if generic {
				if err := h.Attach("p", b); !errors.Is(err, ErrCollaborationTools) {
					t.Fatal("other instance inherited binding", err)
				}
			}
		})
	}
}

func TestCollaborationToolsIdentityAndOperationValidation(t *testing.T) {
	for _, generic := range []bool{false, true} {
		t.Run(fmt.Sprint(generic), func(t *testing.T) {
			var count atomic.Int32
			op := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) {
				count.Add(1)
				return "receipt", nil
			})
			input := make(chan Work, 1)
			h := newCollaborationTest(t, CollaborationOptions{Work: input})
			var tools []Tool
			var bridge *CollaborationBridge
			if generic {
				bridge = mustBridge(t, op)
				tools = []Tool{bridge.Tool()}
			} else {
				var err error
				tools, err = h.Tools("p", op)
				if err != nil {
					t.Fatal(err)
				}
			}
			sessions := make(chan collaborationToolSession, 2)
			team, a := toolTestTeam(t, tools, toolSessionBackend(sessions))
			defer runtime.KeepAlive(a)
			if generic {
				if err := bridge.Bind(h, "p", a); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Attach("forged", a); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal(err)
			}
			other := newCollaborationTest(t, CollaborationOptions{})
			if err := other.Attach("p", a); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal(err)
			}
			if err := h.Attach("p", a); err != nil {
				t.Fatal(err)
			}
			s := submitToolWork(t, h, input, sessions, "real")
			tool := s.request.Agent.Tools[0]
			valid := json.RawMessage(`{"text":"yes"}`)
			if generic {
				valid = json.RawMessage(`{"operation":"report","input":{"text":"yes"}}`)
			}
			b, err := team.Start(context.Background(), "same")
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.KeepAlive(b)
			if _, err := b.c.config.Tools[0].Execute(s.ctx, valid); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("wrong instance authorized", err)
			}
			if _, err := tool.Execute(context.WithValue(context.Background(), "agentId", a.Status().AgentID), valid); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("forged context authorized", err)
			}
			invalid := []string{`{}`, `null`, `[]`, `{"text":3}`, `{"text":""}`, `{"text":"yes","sender":"p"}`, `{"text":"yes","membershipRevision":1}`, `{"text":"yes"} {}`}
			if generic {
				for i, v := range invalid {
					invalid[i] = `{"operation":"report","input":` + v + `}`
				}
				invalid = append(invalid, `{"operation":"unknown","input":{}}`, `{"operation":"report","input":{"text":"yes"},"sender":"p"}`, `{"input":{}}`, `{"operation":"report","operation":"report","input":{"text":"yes"}}`, `{"operation":"report"}`, `{"operation":"report","input":{"text":"yes"}} {}`)
			}
			for _, arg := range invalid {
				if _, err := tool.Execute(s.ctx, json.RawMessage(arg)); err == nil {
					t.Fatal("invalid input authorized", arg)
				}
			}
			if count.Load() != 0 {
				t.Fatal("invalid inputs reached host", count.Load())
			}
			if _, err := tool.Execute(s.ctx, valid); err != nil {
				t.Fatal(err)
			}
			if count.Load() != 1 {
				t.Fatal(count.Load())
			}
			finishToolWork(t, h, s)
			if err := h.Detach("p"); err != nil {
				t.Fatal(err)
			}
			// An ordinary attributed Message cannot supply membership authority.
			task, err := a.MessageWithOptions(context.Background(), "spoof", MessageOptions{Correlation: s.request.Correlation})
			if err != nil {
				t.Fatal(err)
			}
			ordinary := collabReceive(t, sessions)
			if _, err := ordinary.request.Agent.Tools[0].Execute(ordinary.ctx, valid); !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("forged labels authorized", err)
			}
			close(ordinary.finish)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err := task.Wait(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCollaborationToolRevocationBoundaryAndBusyDetach(t *testing.T) {
	input := make(chan Work, 1)
	sessions := make(chan collaborationToolSession, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input})
	entered := make(chan CollaborationInvocation, 1)
	canceled := make(chan struct{}, 1)
	bridge := mustBridge(t, testOperation(func(ctx context.Context, inv CollaborationInvocation, _ json.RawMessage) (any, error) {
		// These calls take SDK locks; a dispatch must release them before callbacks.
		_ = h.Snapshot()
		entered <- inv
		select {
		case <-ctx.Done():
			canceled <- struct{}{}
			return "admitted receipt", nil
		case <-time.After(2 * time.Second):
			return nil, errors.New("revocation failed to cancel callback")
		}
	}))
	_, a := toolTestTeam(t, []Tool{bridge.Tool()}, toolSessionBackend(sessions))
	defer runtime.KeepAlive(a)
	if err := bridge.Bind(h, "p", a); err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p", a); err != nil {
		t.Fatal(err)
	}
	s := submitToolWork(t, h, input, sessions, "w")
	callResult := make(chan error, 1)
	go func() {
		_, err := s.request.Agent.Tools[0].Execute(s.ctx, json.RawMessage(`{"operation":"report","input":{"text":"ready"}}`))
		callResult <- err
	}()
	inv := collabReceive(t, entered)
	if err := h.Detach("p"); !errors.Is(err, ErrAgentBusy) {
		t.Fatal("busy detach altered membership", err)
	}
	if err := bridge.Bind(h, "p", a); !errors.Is(err, ErrAgentLeased) {
		t.Fatal("active rebind", err)
	}
	if err := h.SetToolGrants("p"); err != nil {
		t.Fatal(err)
	}
	collabReceive(t, canceled)
	if err := collabReceive(t, callResult); err != nil {
		t.Fatal("admitted callback could not finish", err)
	}
	if inv.Participant != "p" || inv.MembershipRevision == 0 || inv.GrantRevision == 0 {
		t.Fatal(inv)
	}
	if _, err := s.request.Agent.Tools[0].Execute(s.ctx, json.RawMessage(`{"operation":"report","input":{"text":"later"}}`)); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal("call admitted after revocation", err)
	}
	finishToolWork(t, h, s)
	if err := h.Detach("p"); err != nil {
		t.Fatal(err)
	}
	if err := bridge.Bind(h, "p", a); err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p", a); err != nil {
		t.Fatal(err)
	}
	s2 := submitToolWork(t, h, input, sessions, "new")
	// Ignore old cancellation deliberately: membership, rather than only ctx.Err,
	// must reject an old execution stamp after reattachment of the same instance.
	if _, err := s.request.Agent.Tools[0].Execute(context.WithoutCancel(s.ctx), json.RawMessage(`{"operation":"report","input":{"text":"stale"}}`)); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal("stale membership authorized", err)
	}
	if _, err := s2.request.Agent.Tools[0].Execute(s2.ctx, json.RawMessage(`{"operation":"report","input":{"text":"revoked"}}`)); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal("reattach silently restored grant", err)
	}
	finishToolWork(t, h, s2)
}

func TestCollaborationToolBindingDetachAndGrantRaces(t *testing.T) {
	bridge := mustBridge(t, testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return "receipt", nil }))
	input := make(chan Work, 1)
	sessions := make(chan collaborationToolSession, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, MaxWork: 128, AdmissionCapacity: 128, OutcomeCapacity: 128, EventCapacity: 2048})
	_, a := toolTestTeam(t, []Tool{bridge.Tool()}, toolSessionBackend(sessions))
	defer runtime.KeepAlive(a)
	for round := 0; round < 25; round++ {
		if err := bridge.Bind(h, "p", a); err != nil {
			t.Fatal(err)
		}
		if err := h.Attach("p", a); err != nil {
			t.Fatal(err)
		}
		s := submitToolWork(t, h, input, sessions, fmt.Sprint(round))
		var wg sync.WaitGroup
		for worker := 0; worker < 4; worker++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					if worker%2 == 0 {
						_ = h.SetToolGrants("p", "report")
					} else {
						_, _ = s.request.Agent.Tools[0].Execute(s.ctx, json.RawMessage(`{"operation":"report","input":{"text":"race"}}`))
					}
				}
			}(worker)
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		collabDone(t, done)
		finishToolWork(t, h, s)
		start := make(chan struct{})
		results := make(chan error, 3)
		go func() { <-start; results <- h.Detach("p") }()
		go func() { <-start; results <- bridge.Bind(h, "p", a) }()
		go func() { <-start; results <- h.SetToolGrants("p") }()
		close(start)
		for i := 0; i < 3; i++ {
			if err := collabReceive(t, results); err != nil && !errors.Is(err, ErrOwnershipConflict) {
				t.Fatal(err)
			}
		}
		if len(h.Snapshot().Participants) != 0 {
			t.Fatal("detach lost its lease boundary")
		}
		if _, err := s.request.Agent.Tools[0].Execute(context.WithoutCancel(s.ctx), json.RawMessage(`{"operation":"report","input":{"text":"stale"}}`)); !errors.Is(err, ErrCollaborationTools) {
			t.Fatal(err)
		}
	}
}

func TestCollaborationToolReadinessAndTemplateFailures(t *testing.T) {
	h := newCollaborationTest(t, CollaborationOptions{})
	backend := backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil })
	_, unprepared := toolTestTeam(t, nil, backend)
	defer runtime.KeepAlive(unprepared)
	if err := h.Attach("p", unprepared); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal("unprepared agent attached", err)
	}
	bridge := mustBridge(t, testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }))
	if err := bridge.Bind(h, "p", unprepared); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal("bridge installed after start", err)
	}
	_, prepared := toolTestTeam(t, []Tool{bridge.Tool()}, backend)
	defer runtime.KeepAlive(prepared)
	otherBridge := mustBridge(t, testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil }))
	if err := otherBridge.Bind(h, "p", prepared); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal("foreign bridge bound", err)
	}
	if err := bridge.Bind(h, "", prepared); err == nil {
		t.Fatal("empty participant bound")
	}
	if err := bridge.Bind(h, "p", prepared); err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p", prepared); err != nil {
		t.Fatal(err)
	}
	if err := h.Detach("p"); err != nil {
		t.Fatal(err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bridge.Bind(h, "p", prepared); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*Tool)
	}{
		{"name", func(tool *Tool) { tool.Name = "different" }},
		{"description", func(tool *Tool) { tool.Description = "different" }},
		{"schema", func(tool *Tool) { tool.InputSchema["additionalProperties"] = true }},
	} {
		t.Run("altered_"+test.name, func(t *testing.T) {
			tool := bridge.Tool()
			test.mutate(&tool)
			team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"same": {Provider: Codex, Tools: []Tool{tool}}}})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			var started *Agent
			// Register before Start: a regression can unexpectedly create an owner.
			t.Cleanup(func() {
				cancel()
				done := make(chan error, 1)
				go func() { done <- team.Close() }()
				select {
				case err := <-done:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(3 * time.Second):
					t.Error("altered-template cleanup timed out")
				}
				runtime.KeepAlive(started)
			})
			started, err = team.Start(ctx, "same")
			if !errors.Is(err, ErrCollaborationTools) {
				t.Fatal("altered definition started", err)
			}
		})
	}
	op := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
	if _, err := NewCollaborationBridge(); err == nil {
		t.Fatal("empty operation catalog")
	}
	if _, err := NewCollaborationBridge(op, op); err == nil {
		t.Fatal("duplicate operation")
	}
	op.InputSchema = map[string]any{"type": "object", "properties": map[string]any{"sender": map[string]any{"type": "string"}}}
	if _, err := NewCollaborationBridge(op); err == nil {
		t.Fatal("sender schema accepted")
	}
}

func TestCollaborationOperationSchemaErrors(t *testing.T) {
	op := testOperation(func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return nil, nil })
	for _, schema := range []map[string]any{
		{"type": "object", "bad": func() {}},
		{"type": "object", "$ref": "https://invalid.example/schema"},
		{"type": "object", "properties": true},
	} {
		op.InputSchema = schema
		if _, err := NewCollaborationBridge(op); err == nil {
			t.Fatal("invalid schema accepted")
		}
	}
}
