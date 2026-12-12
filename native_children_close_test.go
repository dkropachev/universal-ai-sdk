package agents

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The gate is reached by the controller's normal Agent.Close path after its
// earlier snapshot read. Both closer forms permit the old path negative control.
type gatedChildCloseBackend struct {
	*SDKRuntime
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
	handoffs atomic.Int32
	legacy   atomic.Int32
}

func (b *gatedChildCloseBackend) gate(ctx context.Context) error {
	b.once.Do(func() { close(b.entered) })
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (b *gatedChildCloseBackend) CloseAgent(ctx context.Context, id string) error {
	b.legacy.Add(1)
	if err := b.gate(ctx); err != nil {
		return err
	}
	return b.SDKRuntime.CloseAgent(ctx, id)
}
func (b *gatedChildCloseBackend) CloseAgentWithNativeChildren(ctx context.Context, id string) (NativeChildSnapshot, error) {
	b.handoffs.Add(1)
	if err := b.gate(ctx); err != nil {
		return NativeChildSnapshot{}, err
	}
	return b.SDKRuntime.CloseAgentWithNativeChildren(ctx, id)
}

func TestNativeChildrenCloseRetainsQueuedTerminalAfterEarlierRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	b := &gatedChildCloseBackend{SDKRuntime: fixtureRuntime(t, Codex), entered: make(chan struct{}), release: make(chan struct{})}
	o, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"a": {Provider: Codex, Model: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	var a *Agent
	var release sync.Once
	defer func() {
		cancel()
		release.Do(func() { close(b.release) })
		closeChildTeam(t, o, cancel)
		runtime.KeepAlive(a)
	}()
	a, err = o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	n := b.agents[a.Status().AgentID]
	b.mu.Unlock()
	for _, id := range []string{"private-terminal-child", "private-unsettled-child"} {
		params, _ := json.Marshal(map[string]any{"thread": map[string]any{"id": id, "parentThreadId": n.conversation}})
		n.router.route(wireFrame{Method: "thread/started", Params: params})
		params, _ = json.Marshal(map[string]any{"threadId": id, "turn": map[string]any{"id": "private-run", "status": "inProgress"}})
		n.router.route(wireFrame{Method: "turn/started", Params: params})
	}
	before, err := a.NativeChildren()
	if err != nil || len(before.Children) != 2 {
		t.Fatal(before, err)
	}
	n.router.mu.Lock()
	terminalID := n.router.children["private-terminal-child"].value.ChildID
	n.router.mu.Unlock()
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	collabDone(t, b.entered)
	a.c.children.mu.Lock()
	earlier := copyChildSnapshot(a.c.children.snapshot)
	a.c.children.mu.Unlock()
	if !earlier.ObservationLost {
		t.Fatal("earlier controller close snapshot was not captured")
	}
	for _, c := range earlier.Children {
		if c.Terminal {
			t.Fatal("terminal preceded the earlier cache read")
		}
	}
	select {
	case <-a.c.ctx.Done():
	default:
		t.Fatal("observer was not cancelled before final handoff")
	}
	// Queue a real normalized terminal on the existing notification intake, then
	// hold its router until the transport reader has closed. No callback drain or
	// direct SDKRuntime.CloseAgent call can supply the controller's recovery view.
	n.router.mu.Lock()
	var unlock sync.Once
	defer unlock.Do(n.router.mu.Unlock)
	select {
	case n.conn.events <- wireFrame{Method: "turn/completed", Params: json.RawMessage(`{"threadId":"private-terminal-child","turn":{"id":"private-run","status":"completed"}}`)}:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	release.Do(func() { close(b.release) })
	collabDone(t, n.conn.done)
	select {
	case <-n.router.done:
		t.Fatal("router exited before queued terminal could route")
	default:
	}
	unlock.Do(n.router.mu.Unlock)
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("normal Agent.Close deadline", ctx.Err())
	}
	select {
	case <-n.router.done:
	default:
		t.Fatal("close returned before router quiescence")
	}
	after, err := a.NativeChildren()
	if err != nil || !after.ObservationLost || len(after.Children) != 2 {
		t.Fatalf("closed recovery: %+v %v", after, err)
	}
	for _, c := range after.Children {
		if c.ChildID == terminalID {
			if !c.Terminal || c.State != NativeChildCompleted {
				t.Fatalf("shutdown terminal lost after earlier snapshot: %+v", c)
			}
		} else if c.Terminal || c.State != NativeChildUnknown || !c.Uncertain || !c.ObservationLost {
			t.Fatalf("shutdown invented unsettled outcome: %+v", c)
		}
	}
	if b.handoffs.Load() != 1 || b.legacy.Load() != 0 {
		t.Fatal("closer called more than once or final handoff bypassed", b.handoffs.Load(), b.legacy.Load())
	}
	b.mu.Lock()
	retained := len(b.agents)
	b.mu.Unlock()
	if retained != 0 {
		t.Fatal("closed native registry retained")
	}
}

type finalChildBackend struct {
	*childBackend
	final    NativeChildSnapshot
	closeErr error
	reads    atomic.Int32
	handoffs atomic.Int32
}

func (b *finalChildBackend) NativeChildren(id string) (NativeChildSnapshot, error) {
	b.reads.Add(1)
	return b.childBackend.NativeChildren(id)
}
func (b *finalChildBackend) CloseAgentWithNativeChildren(context.Context, string) (NativeChildSnapshot, error) {
	b.handoffs.Add(1)
	return copyChildSnapshot(b.final), b.closeErr
}
func TestNativeChildrenFinalHandoffFailureAndFrozenRecovery(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{false: "quiescent", true: "failed"}[failure], func(t *testing.T) {
			b := &finalChildBackend{childBackend: newChildBackend(), final: NativeChildSnapshot{Support: SupportSupported, Availability: AvailabilityAvailable, Children: []NativeChild{{ChildID: "a-terminal", RunID: "run", State: NativeChildCompleted, Terminal: true}, {ChildID: "b-pending", State: NativeChildRunning}}}}
			if failure {
				b.closeErr = context.DeadlineExceeded
			}
			o, a := collaborationFixture(t, b)
			_ = o
			defer runtime.KeepAlive(a)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			closed := make(chan error, 1)
			go func() { closed <- a.Close() }()
			select {
			case err := <-closed:
				if !errors.Is(err, b.closeErr) {
					t.Fatal(err, b.closeErr)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			reads := b.reads.Load()
			s, err := a.NativeChildren()
			if err != nil || len(s.Children) != 2 || !s.Children[0].Terminal || s.Children[1].State != NativeChildUnknown || !s.Children[1].Uncertain || !s.ObservationLost {
				t.Fatal(s, err)
			}
			if failure && !errors.Is(s.Err, context.DeadlineExceeded) {
				t.Fatal("closure error lost", s.Err)
			}
			if b.reads.Load() != reads || b.handoffs.Load() != 1 || b.closed.Load() != 0 {
				t.Fatal("final cache reread stale backend or double-closed")
			}
		})
	}
}

type legacyChildCloseBackend struct {
	*childBackend
	unavailable bool
	hideFinal   bool
}

func (b *legacyChildCloseBackend) NativeChildren(id string) (NativeChildSnapshot, error) {
	b.mu.Lock()
	unavailable := b.unavailable
	b.mu.Unlock()
	if unavailable {
		return NativeChildSnapshot{}, ErrUnavailable
	}
	return b.childBackend.NativeChildren(id)
}
func (b *legacyChildCloseBackend) CloseAgent(_ context.Context, id string) error {
	b.mu.Lock()
	s := b.snapshots[id]
	s.Children[0].State = NativeChildCompleted
	s.Children[0].Terminal = true
	b.snapshots[id] = s
	b.unavailable = b.hideFinal
	b.mu.Unlock()
	b.closed.Add(1)
	return nil
}
func TestNativeChildrenLegacyCloseUsesLastAvailableSnapshot(t *testing.T) {
	for _, hide := range []bool{false, true} {
		t.Run(map[bool]string{false: "available", true: "unavailable"}[hide], func(t *testing.T) {
			b := &legacyChildCloseBackend{childBackend: newChildBackend(), hideFinal: hide}
			_, a := collaborationFixture(t, b)
			defer runtime.KeepAlive(a)
			b.push(a.Status().AgentID, NativeChild{ChildID: "child", State: NativeChildRunning})
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			closed := make(chan error, 1)
			go func() { closed <- a.Close() }()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			s, err := a.NativeChildren()
			if err != nil || len(s.Children) != 1 || !s.ObservationLost {
				t.Fatal(s, err)
			}
			if hide {
				if s.Children[0].Terminal || s.Children[0].State != NativeChildUnknown {
					t.Fatal("unavailable final view fabricated terminal", s)
				}
			} else if !s.Children[0].Terminal {
				t.Fatal("available legacy final view lost", s)
			}
		})
	}
}

func TestNativeChildrenOptionalBackpressureLeavesBorrowedInstanceUsable(t *testing.T) {
	b := newChildBackend()
	o, a := collaborationFixture(t, b)
	_ = o
	defer runtime.KeepAlive(a)
	input := make(chan Work, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input})
	attachTest(t, h, "p", a)
	input <- Work{ID: "active", Goal: "hold", Assignee: "p"}
	collabReceive(t, h.Admissions())
	collabEventually(t, func() bool { return b.calls.Load() == 1 })
	b.mu.Lock()
	emit := b.emit[a.Status().AgentID]
	b.mu.Unlock()
	emit(NativeChildEvent{Kind: "observation_lost", Err: typed(ErrBackpressure, "private-backend-diagnostic")})
	collabDone(t, h.Done())
	if !errors.Is(h.Err(), ErrBackpressure) || a.Status().Closed || b.closed.Load() != 0 {
		t.Fatal("observation failure closed borrowed instance", h.Err())
	}
	s, err := a.NativeChildren()
	if err != nil || !errors.Is(s.Err, ErrBackpressure) || !s.ObservationLost || strings.Contains(s.Err.Error(), "private-backend-diagnostic") || strings.Contains(s.Err.Error(), "conversation cannot continue") {
		t.Fatal("observation error classification/recovery", s, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	follow, err := a.Message(ctx, "done")
	if err != nil {
		t.Fatal(err)
	}
	answer, err := follow.Wait(ctx)
	if err != nil || answer.Text != "done" || b.calls.Load() != 2 {
		t.Fatal("valid custom backend could not recover after observation failure", answer, err)
	}
	close(input)
}
