package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func closeChildTeam(t *testing.T, team *Orchestrator, cancel context.CancelFunc) {
	t.Helper()
	cancel()
	done := make(chan struct{})
	go func() { team.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Error("child observer cleanup timed out")
	}
}

func TestNativeChildrenCancellationAndProtocolLoss(t *testing.T) {
	for _, p := range []Provider{Claude, Codex} {
		for _, mode := range []string{"cancel", "protocol"} {
			t.Run(string(p)+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				release := filepath.Join(t.TempDir(), "release")
				backend := fixtureRuntime(t, p, "FIXTURE_CHILD_RELEASE="+release)
				events := make(chan Event, 32)
				team, err := New(Options{Backend: backend, OnEvent: func(e Event) {
					select {
					case events <- e:
					case <-ctx.Done():
					}
				}, Agents: map[string]AgentConfig{"a": {Provider: p, Model: "test", Tools: []Tool{{Name: "child_tool", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { return "ok", nil }}}}}})
				if err != nil {
					t.Fatal(err)
				}
				defer closeChildTeam(t, team, cancel)
				a, err := team.Start(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				defer runtime.KeepAlive(a)
				h, err := a.Message(ctx, "native-children")
				if err != nil {
					t.Fatal(err)
				}
				if _, err = h.Wait(ctx); err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(release, nil, 0600); err != nil {
					t.Fatal(err)
				}
				receiveChild(t, ctx, events, func(c NativeChild) bool { return c.Usage.TotalTokens != nil })
				if mode == "protocol" {
					backend.mu.Lock()
					native := backend.agents[a.Status().AgentID]
					backend.mu.Unlock()
					native.conn.fail(typed(ErrProtocolFailure, "offline fixture lost transport"))
				} else {
					taskCtx, stop := context.WithCancel(ctx)
					defer stop()
					h, err = a.Message(taskCtx, "stream-hang")
					if err != nil {
						t.Fatal(err)
					}
					// The router scope is installed before send, so cancellation is definitely
					// of an active parent run rather than just admission of a cancelled task.
					backend.mu.Lock()
					native := backend.agents[a.Status().AgentID]
					backend.mu.Unlock()
					collabEventually(t, func() bool {
						native.router.mu.Lock()
						defer native.router.mu.Unlock()
						return native.router.active != nil
					})
					stop()
					if _, err = h.Wait(ctx); !errors.Is(err, context.Canceled) {
						t.Fatalf("cancel: %v", err)
					}
				}
				collabEventually(t, func() bool { s, e := a.NativeChildren(); return e == nil && s.ObservationLost })
				s, err := a.NativeChildren()
				if err != nil || s.Err == nil || len(s.Children) != 1 || s.Children[0].Terminal || s.Children[0].State != NativeChildUnknown || !s.Children[0].Uncertain {
					t.Fatalf("lost snapshot: %+v %v", s, err)
				}
			})
		}
	}
}

type childBackend struct {
	mu        sync.Mutex
	snapshots map[string]NativeChildSnapshot
	emit      map[string]func(NativeChildEvent)
	calls     atomic.Int32
	closed    atomic.Int32
}

func newChildBackend() *childBackend {
	return &childBackend{snapshots: map[string]NativeChildSnapshot{}, emit: map[string]func(NativeChildEvent){}}
}
func (b *childBackend) NativeChildren(id string) (NativeChildSnapshot, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s, ok := b.snapshots[id]
	if !ok {
		s = NativeChildSnapshot{Support: SupportSupported, Availability: AvailabilityAvailable}
	}
	return copyChildSnapshot(s), nil
}
func (b *childBackend) ObserveNativeChildren(_ context.Context, id string, emit func(NativeChildEvent)) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.emit[id] = emit
	return nil
}
func (b *childBackend) CloseAgent(context.Context, string) error { b.closed.Add(1); return nil }
func (b *childBackend) Run(ctx context.Context, r Request, _ func(Event)) (Response, error) {
	b.calls.Add(1)
	if r.Prompt == "hold" {
		<-ctx.Done()
		return Response{}, ctx.Err()
	}
	return Response{Text: "done", Accounting: &NativeAccounting{Provider: Codex, Model: "test", Cumulative: false, Usage: json.RawMessage(`{"input_tokens":7,"output_tokens":0,"cached_input_tokens":0,"cache_write_input_tokens":0,"reasoning_output_tokens":0}`)}}, nil
}
func (b *childBackend) push(id string, c NativeChild) {
	b.mu.Lock()
	b.snapshots[id] = NativeChildSnapshot{Support: SupportSupported, Availability: AvailabilityAvailable, Children: []NativeChild{copyNativeChild(c)}}
	emit := b.emit[id]
	b.mu.Unlock()
	emit(NativeChildEvent{Kind: "observed", Child: &c})
}

func TestNativeChildrenIndependentAccountingAndBorrowedDetach(t *testing.T) {
	b := newChildBackend()
	o, a := collaborationFixture(t, b)
	defer runtime.KeepAlive(a)
	input := make(chan Work, 2)
	h := newCollaborationTest(t, CollaborationOptions{Work: input})
	attachTest(t, h, "p", a)
	input <- Work{ID: "first", Goal: "done", Assignee: "p"}
	if !collabReceive(t, h.Admissions()).Admitted {
		t.Fatal("not admitted")
	}
	out := collabReceive(t, h.Outcomes())
	tokens := 500.0
	c := NativeChild{AgentID: a.Status().AgentID, ChildID: "child", State: NativeChildRunning, Accounting: NativeChildIndependent, Usage: NativeChildUsage{Scope: "run", TotalTokens: &tokens}, TaskID: out.Outcome.Result.TaskID, Correlation: out.Correlation, OriginKnown: true}
	for i := 0; i < 2; i++ {
		b.push(c.AgentID, c)
	}
	if err := h.Detach("p"); err != nil {
		t.Fatal(err)
	}
	close(input)
	collabDone(t, h.Done())
	if b.closed.Load() != 0 || a.Status().Closed {
		t.Fatal("observation adopted or closed borrowed agent")
	}
	c.State = NativeChildCompleted
	c.Terminal = true
	b.push(c.AgentID, c)
	followCtx, cancelFollow := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelFollow()
	follow, err := a.Message(followCtx, "done")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = follow.Wait(followCtx); err != nil {
		t.Fatal(err)
	}
	rows := o.Ledger().Entries()
	if len(rows) != 2 || b.calls.Load() != 2 {
		t.Fatalf("independent observation charged or replayed: %+v", rows)
	}
	for _, row := range rows {
		if len(row.Models) != 1 || row.Models[0].Input == nil || *row.Models[0].Input != 7 {
			t.Fatalf("per-message independent accounting: %+v", row)
		}
	}
	s, err := a.NativeChildren()
	if err != nil || s.Children[0].State != NativeChildCompleted {
		t.Fatal(s, err)
	}
}
func TestNativeChildrenOverflowRetainsSnapshotAndCancelsCollaboration(t *testing.T) {
	b := newChildBackend()
	entered := make(chan struct{})
	unblock := make(chan struct{})
	var once sync.Once
	defer close(unblock)
	o, a := collaborationFixture(t, b, func(e Event) {
		if e.Type == EventNativeChild {
			once.Do(func() { close(entered) })
			<-unblock
		}
	})
	defer runtime.KeepAlive(a)
	input := make(chan Work, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input})
	attachTest(t, h, "p", a)
	input <- Work{ID: "active", Goal: "hold", Assignee: "p"}
	collabReceive(t, h.Admissions())
	collabEventually(t, func() bool { return b.calls.Load() == 1 })
	c := NativeChild{AgentID: a.Status().AgentID, ChildID: "child", State: NativeChildCompleted, Terminal: true, Accounting: NativeChildAccountingUnknown}
	b.push(c.AgentID, c)
	collabDone(t, entered)
	// One blocked user callback cannot prevent overflow recovery or Close.
	for i := 0; i < streamEventLimit+2; i++ {
		c.RunID = fmt.Sprint(i)
		b.push(c.AgentID, c)
	}
	collabDone(t, h.Done())
	if !errors.Is(h.Err(), ErrBackpressure) {
		t.Fatalf("overflow: %v", h.Err())
	}
	if a.Status().Closed {
		t.Fatal("delivery overflow closed borrowed agent")
	}
	s, err := a.NativeChildren()
	if err != nil || !s.ObservationLost || !errors.Is(s.Err, ErrBackpressure) || len(s.Children) != 1 || !s.Children[0].Terminal {
		t.Fatalf("snapshot: %+v %v", s, err)
	}
	if len(h.Snapshot().Work) != 1 || h.Snapshot().Work[0].Outcome == nil {
		t.Fatal("lost terminal collaboration outcome")
	}
	// Orchestrator Close is finite without a consumer releasing the callback.
	done := make(chan struct{})
	go func() { o.Close(); close(done) }()
	collabDone(t, done)
}
func TestNativeChildrenUnknownAndUnsupported(t *testing.T) {
	o, a := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	_ = o
	defer runtime.KeepAlive(a)
	s, err := a.NativeChildren()
	if err != nil || s.Support != SupportUnknown || s.Complete {
		t.Fatal(s, err)
	}
	r := parserRouter(Antigravity)
	s = r.snapshot()
	if s.Support != SupportUnsupported || s.Availability != AvailabilityUnknown || s.Complete {
		t.Fatal(s)
	}
	for _, p := range []Provider{Claude, Codex, Antigravity} {
		caps, _ := ReviewedCapabilities(p)
		want := SupportSupported
		if p == Antigravity {
			want = SupportUnsupported
		}
		if caps.Lookup(FeatureNativeChildren).Support != want {
			t.Fatal(p, caps)
		}
	}
}
func TestNativeChildFiniteRegistry(t *testing.T) {
	r := parserRouter(Codex)
	for i := 0; i < nativeChildLimit; i++ {
		_, err := r.child(fmt.Sprint(i))
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.child("overflow"); !errors.Is(err, ErrBackpressure) {
		t.Fatal(err)
	}
	if len(r.children) != nativeChildLimit {
		t.Fatal("unbounded registry")
	}
	c := r.children["0"]
	for i := 0; i < nativeChildRunLimit; i++ {
		if _, err := r.codexRun(c, fmt.Sprint(i), true); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := r.codexRun(c, "overflow", true); !errors.Is(err, ErrBackpressure) {
		t.Fatal(err)
	}
}

func TestNativeChildRuntimeObserverOverflowRetainsTerminal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b := fixtureRuntime(t, Codex)
	id := "observer-instance"
	if err := b.Start(ctx, Request{AgentID: id, Agent: AgentConfig{Provider: Codex, Model: "test"}}); err != nil {
		t.Fatal(err)
	}
	unblock := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(unblock) })
	defer func() {
		cancel()
		release.Do(func() { close(unblock) })
		cleanup, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := b.CloseAgent(cleanup, id); err != nil {
			t.Error(err)
		}
	}()
	entered := make(chan struct{})
	var once sync.Once
	if err := b.ObserveNativeChildren(ctx, id, func(NativeChildEvent) { once.Do(func() { close(entered) }); <-unblock }); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	n := b.agents[id]
	b.mu.Unlock()
	params, _ := json.Marshal(map[string]any{"thread": map[string]any{"id": "private-child", "parentThreadId": n.conversation}})
	n.router.route(wireFrame{Method: "thread/started", Params: params})
	collabDone(t, entered)
	n.router.route(wireFrame{Method: "turn/completed", Params: json.RawMessage(`{"threadId":"private-child","turn":{"id":"private-run","status":"completed"}}`)})
	for i := 0; i < streamEventLimit+2; i++ {
		params, _ = json.Marshal(map[string]any{"threadId": "private-child", "turnId": "private-run", "tokenUsage": map[string]any{"total": map[string]any{"totalTokens": i}}})
		n.router.route(wireFrame{Method: "thread/tokenUsage/updated", Params: params})
	}
	s, err := b.NativeChildren(id)
	if err != nil || !errors.Is(s.Err, ErrBackpressure) || !s.ObservationLost || len(s.Children) != 1 || !s.Children[0].Terminal || s.Children[0].State != NativeChildCompleted {
		t.Fatalf("runtime overflow snapshot: %+v %v", s, err)
	}
	collabDone(t, n.router.done)
	if n.conn.ctx.Err() == nil {
		t.Fatal("native intake overflow left connection usable")
	}
	if _, err := b.Run(ctx, Request{AgentID: id, TaskID: "after-overflow", Prompt: "must not run"}, nil); !errors.Is(err, ErrBackpressure) {
		t.Fatal("native overflow allowed replay or lost error category", err)
	}
}

func TestNativeChildCallbackCanReadSnapshot(t *testing.T) {
	b := newChildBackend()
	seen := make(chan NativeChildSnapshot, 1)
	var a *Agent
	o, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"a": {Provider: Codex}}, OnEvent: func(e Event) {
		if e.Type == EventNativeChild {
			s, err := a.NativeChildren()
			if err == nil {
				seen <- s
			}
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer closeChildTeam(t, o, cancel)
	a, err = o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(a)
	b.push(a.Status().AgentID, NativeChild{ChildID: "child", State: NativeChildRunning})
	if s := collabReceive(t, seen); len(s.Children) != 1 {
		t.Fatal(s)
	}
}

func TestNativeChildLateEventCannotEnterReattachedMembership(t *testing.T) {
	b := newChildBackend()
	_, a := collaborationFixture(t, b)
	defer runtime.KeepAlive(a)
	input := make(chan Work, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input})
	attachTest(t, h, "p", a)
	input <- Work{ID: "old", Goal: "done", Assignee: "p"}
	collabReceive(t, h.Admissions())
	out := collabReceive(t, h.Outcomes())
	e := Event{Type: EventNativeChild, AgentID: a.Status().AgentID, TaskID: out.Outcome.Result.TaskID, Correlation: out.Correlation, Data: json.RawMessage(`{"kind":"progress"}`)}
	h.mu.Lock()
	before := len(h.events)
	h.mu.Unlock()
	h.nativeChildEvent(a.c, e)
	h.mu.Lock()
	after := len(h.events)
	h.mu.Unlock()
	if after != before+1 {
		t.Fatal("matching original membership lost event")
	}
	if err := h.Detach("p"); err != nil {
		t.Fatal(err)
	}
	attachTest(t, h, "p", a)
	h.mu.Lock()
	before = len(h.events)
	h.mu.Unlock()
	h.nativeChildEvent(a.c, e)
	h.mu.Lock()
	after = len(h.events)
	h.mu.Unlock()
	if after != before {
		t.Fatal("old child entered reattached membership")
	}
	close(input)
	collabDone(t, h.Done())
	// Closed collaboration output must also safely reject late updates.
	h.nativeChildEvent(a.c, e)
}
