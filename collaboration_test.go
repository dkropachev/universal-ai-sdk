package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func collabReceive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value, ok := <-ch:
		if !ok {
			t.Fatal("channel closed early")
		}
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("channel receive timed out")
	}
	var zero T
	return zero
}
func collabClose(t *testing.T, h *Collaboration) error {
	t.Helper()
	finished := make(chan error, 1)
	go func() { finished <- h.Close() }()
	select {
	case err := <-finished:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("close timed out")
	}
	return nil
}
func collabDone(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("completion timed out")
	}
}
func collabEventually(t *testing.T, predicate func() bool) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if predicate() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("condition timed out")
		case <-tick.C:
		}
	}
}
func collaborationFixture(t *testing.T, backend Backend, events ...func(Event)) (*Orchestrator, *Agent) {
	t.Helper()
	options := Options{Backend: backend, Concurrency: 1, Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: []Tool{collaborationTestTool(t)}}}, Prices: testPrices()}
	if len(events) > 0 {
		options.OnEvent = events[0]
	}
	o, err := New(options)
	if err != nil {
		t.Fatal(err)
	}
	a, err := o.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		done := make(chan struct{})
		go func() { _ = o.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("orchestrator cleanup timed out")
		}
		runtime.KeepAlive(a)
	})
	return o, a
}
func newCollaborationTest(t *testing.T, options CollaborationOptions) *Collaboration {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	h, err := NewCollaboration(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { _ = h.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("collaboration cleanup timed out")
		}
	})
	return h
}
func collaborationTestTool(t *testing.T) Tool {
	t.Helper()
	bridge, err := NewCollaborationBridge(CollaborationOperation{Name: "report", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, CollaborationInvocation, json.RawMessage) (any, error) { return "ok", nil }})
	if err != nil {
		t.Fatal(err)
	}
	return bridge.Tool()
}
func bindTest(t *testing.T, h *Collaboration, alias string, a *Agent) {
	t.Helper()
	bridge := &CollaborationBridge{catalog: a.c.collaborationTools.catalog}
	if err := bridge.Bind(h, alias, a); err != nil {
		t.Fatal(err)
	}
}
func attachTest(t *testing.T, h *Collaboration, alias string, a *Agent) {
	t.Helper()
	bindTest(t, h, alias, a)
	if err := h.Attach(alias, a); err != nil {
		t.Fatal(err)
	}
}
func TestCollaborationDrainCorrelationAndSnapshot(t *testing.T) {
	var running, max atomic.Int32
	backend := backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
		n := running.Add(1)
		if n > max.Load() {
			max.Store(n)
		}
		defer running.Add(-1)
		emit(Event{Type: "model.progress", Data: []byte(`{"ok":true}`)})
		return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
	})
	o, a := collaborationFixture(t, backend)
	b, err := o.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(b)
	input := make(chan Work, 4)
	controls := make(chan CollaborationControl)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, Control: controls})
	attachTest(t, h, "left", a)
	attachTest(t, h, "right", b)
	for i := 0; i < 4; i++ {
		alias := "left"
		if i%2 == 1 {
			alias = "right"
		}
		input <- Work{ID: fmt.Sprint(i), Goal: fmt.Sprint(i), Assignee: alias}
		receipt := collabReceive(t, h.Admissions())
		if !receipt.Admitted || receipt.Err != nil {
			t.Fatal(receipt)
		}
	}
	close(controls)
	close(input)
	collabDone(t, h.Done())
	if h.Err() != nil || max.Load() != 1 {
		t.Fatalf("err=%v max=%d", h.Err(), max.Load())
	}
	snapshot := h.Snapshot()
	if !snapshot.Done || len(snapshot.Work) != 4 || len(snapshot.Participants) != 0 {
		t.Fatal(snapshot)
	}
	ids := map[string]bool{}
	for i, row := range snapshot.Work {
		if row.WorkID != fmt.Sprint(i) || row.State != "completed" || row.Outcome == nil {
			t.Fatal(row)
		}
		r := row.Outcome.Outcome.Result
		if r.Correlation != row.Correlation || r.AgentID != row.AgentID || ids[r.TaskID] {
			t.Fatal(r)
		}
		ids[r.TaskID] = true
		if len(r.Cost.Models) == 0 || r.Cost.Models[0].Input == nil || r.Cost.AppliedRates["test"].CacheRead == nil {
			t.Fatal("snapshot fixture must contain existing nested payloads")
		}
		*row.Outcome.Outcome.Result.Cost.Models[0].Input = -1
		*row.Outcome.Outcome.Result.Cost.AppliedRates["test"].CacheRead = -1
	}
	if len(o.Ledger().Entries()) != 4 {
		t.Fatal("accounting count")
	}
	count := 0
	for outcome := range h.Outcomes() {
		count++
		if outcome.State != "completed" {
			t.Fatal(outcome)
		}
	}
	if count != 4 {
		t.Fatal(count)
	}
	events := 0
	for e := range h.Events() {
		events++
		if e.Correlation.CollaborationID != h.ID() || e.TaskID == "" || e.AgentID == "" {
			t.Fatal(e)
		}
	}
	if events != 16 {
		t.Fatal(events)
	}
	for _, row := range h.Snapshot().Work {
		cost := row.Outcome.Outcome.Result.Cost
		if *cost.Models[0].Input < 0 || *cost.AppliedRates["test"].CacheRead < 0 {
			t.Fatal("snapshot aliases existing nested history payload")
		}
	}
	// Inputs remain caller-owned, including after SDK shutdown.
	if err := collabClose(t, h); err != nil {
		t.Fatal(err)
	}
	task, err := a.Message(context.Background(), "after close")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err = task.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}
func TestCollaborationAdmissionBoundsAndControls(t *testing.T) {
	started := make(chan struct{}, 1)
	o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		started <- struct{}{}
		<-ctx.Done()
		return Response{Text: "partial", Accounting: testAccounting()}, ctx.Err()
	}))
	input := make(chan Work, 8)
	control := make(chan CollaborationControl, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, Control: control, MaxPending: 1, MaxWork: 1})
	attachTest(t, h, "worker", a)
	input <- Work{ID: "one", Goal: "first", Assignee: "worker"}
	if !collabReceive(t, h.Admissions()).Admitted {
		t.Fatal("not admitted")
	}
	collabReceive(t, started)
	input <- Work{ID: "two", Goal: "second", Assignee: "worker"}
	if receipt := collabReceive(t, h.Admissions()); receipt.Admitted || !errors.Is(receipt.Err, ErrWorkLimit) {
		t.Fatal(receipt)
	}
	control <- CollaborationControl{CancelWorkID: "one"}
	outcome := collabReceive(t, h.Outcomes())
	if outcome.State != "cancelled" || outcome.Outcome.Result.Text != "partial" || !errors.Is(outcome.Outcome.Err, context.Canceled) {
		t.Fatal(outcome)
	}
	input <- Work{ID: "one", Goal: "duplicate", Assignee: "worker"}
	if receipt := collabReceive(t, h.Admissions()); receipt.Admitted || receipt.Err == nil {
		t.Fatal(receipt)
	}
	input <- Work{ID: "three", Goal: "over total", Assignee: "worker"}
	if receipt := collabReceive(t, h.Admissions()); !errors.Is(receipt.Err, ErrWorkLimit) {
		t.Fatal(receipt)
	}
	close(input)
	collabDone(t, h.Done())
	close(control)
	if len(h.Snapshot().Work) != 1 || len(o.Ledger().Entries()) != 1 {
		t.Fatal("rejected proposal produced terminal/accounting")
	}
}
func TestCollaborationOutputOverflowRecovery(t *testing.T) {
	for _, output := range []string{"admission", "outcome", "event"} {
		t.Run(output, func(t *testing.T) {
			started := make(chan struct{}, 4)
			_, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				started <- struct{}{}
				return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
			}))
			input := make(chan Work, 2)
			options := CollaborationOptions{Work: input}
			switch output {
			case "admission":
				options.AdmissionCapacity = 1
			case "outcome":
				options.OutcomeCapacity = 1
			case "event":
				options.EventCapacity = 1
			}
			h := newCollaborationTest(t, options)
			attachTest(t, h, "p", a)
			input <- Work{ID: "one", Goal: "one", Assignee: "p"}
			if output == "event" {
				collabDone(t, h.Done())
			} else {
				collabEventually(t, func() bool { s := h.Snapshot(); return len(s.Work) == 1 && s.Work[0].Outcome != nil })
				if output == "outcome" {
					if !collabReceive(t, h.Admissions()).Admitted {
						t.Fatal("not admitted")
					}
				}
				input <- Work{ID: "two", Goal: "two", Assignee: "p"}
				collabDone(t, h.Done())
			}
			if !errors.Is(h.Err(), ErrCollaborationOverflow) {
				t.Fatal(h.Err())
			}
			s := h.Snapshot()
			want := 2
			if output == "event" {
				want = 1
			}
			if len(s.Work) != want {
				t.Fatal(s)
			}
			for _, row := range s.Work {
				if row.Outcome == nil {
					t.Fatal("lost terminal outcome")
				}
			}
			// Overflow stops reading but does not close the caller's channel.
			input <- Work{Goal: "still caller owned"}
			close(input)
		})
	}
}
func TestCollaborationExclusiveLeaseAndDetach(t *testing.T) {
	_, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
	}))
	first := newCollaborationTest(t, CollaborationOptions{})
	second := newCollaborationTest(t, CollaborationOptions{})
	bindTest(t, first, "same", a)
	start := make(chan struct{})
	results := make(chan struct {
		h   *Collaboration
		err error
	}, 2)
	for _, h := range []*Collaboration{first, second} {
		go func(h *Collaboration) {
			<-start
			results <- struct {
				h   *Collaboration
				err error
			}{h, h.Attach("same", a)}
		}(h)
	}
	close(start)
	one, two := collabReceive(t, results), collabReceive(t, results)
	winner := one.h
	if one.err != nil {
		winner = two.h
	}
	if (one.err == nil) == (two.err == nil) {
		t.Fatal(one.err, two.err)
	}
	if one.err != nil && !errors.Is(one.err, ErrOwnershipConflict) || two.err != nil && !errors.Is(two.err, ErrOwnershipConflict) {
		t.Fatal(one.err, two.err)
	}
	if _, err := a.Message(context.Background(), "unrelated"); !errors.Is(err, ErrAgentLeased) {
		t.Fatal(err)
	}
	if _, err := a.MessageWithOptions(context.Background(), "spoof", MessageOptions{Correlation: Correlation{CollaborationID: winner.ID(), WorkID: "spoof", Participant: "same"}}); !errors.Is(err, ErrAgentLeased) {
		t.Fatal(err)
	}
	if _, err := a.MessageContent(context.Background(), ContentBlock{Type: ContentText, Text: "unrelated content"}); !errors.Is(err, ErrAgentLeased) {
		t.Fatal(err)
	}
	if err := winner.Detach("same"); err != nil {
		t.Fatal(err)
	}
	task, err := a.Message(context.Background(), "usable")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err = task.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	bindTest(t, second, "replacement", a)
	if err := second.Attach("replacement", a); err != nil {
		t.Fatal(err)
	}
}
func TestCollaborationExternalCloseAndShutdownRunning(t *testing.T) {
	for _, mode := range []string{"external", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			started := make(chan struct{}, 1)
			_, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
				started <- struct{}{}
				<-ctx.Done()
				return Response{Text: "partial", Accounting: testAccounting()}, ctx.Err()
			}))
			input := make(chan Work, 1)
			h := newCollaborationTest(t, CollaborationOptions{Work: input})
			attachTest(t, h, "p", a)
			input <- Work{ID: "work", Goal: "work", Assignee: "p"}
			if !collabReceive(t, h.Admissions()).Admitted {
				t.Fatal("not admitted")
			}
			collabReceive(t, started)
			if mode == "external" {
				done := make(chan struct{})
				go func() { _ = a.Close(); close(done) }()
				collabDone(t, done)
			} else {
				if err := collabClose(t, h); err != nil {
					t.Fatal(err)
				}
			}
			outcome := collabReceive(t, h.Outcomes())
			if outcome.State != "cancelled" || outcome.Outcome.Result.Text != "partial" {
				t.Fatal(outcome)
			}
			collabEventually(t, func() bool { return len(h.Snapshot().Participants) == 0 })
			close(input)
			collabDone(t, h.Done())
		})
	}
}
func TestCollaborationCloseAdmissionCancellationRaces(t *testing.T) {
	for iteration := 0; iteration < 30; iteration++ {
		o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			select {
			case <-ctx.Done():
				return Response{}, ctx.Err()
			default:
				return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
			}
		}))
		input := make(chan Work, 8)
		ctx, cancel := context.WithCancel(context.Background())
		h, err := NewCollaboration(ctx, CollaborationOptions{Work: input})
		if err != nil {
			t.Fatal(err)
		}
		attachTest(t, h, "p", a)
		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				input <- Work{ID: fmt.Sprint(i), Goal: "work", Assignee: "p"}
			}
			close(input)
		}()
		go func() { defer wg.Done(); cancel() }()
		go func() { defer wg.Done(); _ = h.Close() }()
		go func() { defer wg.Done(); _ = a.Close() }()
		finished := make(chan struct{})
		go func() { wg.Wait(); close(finished) }()
		collabDone(t, finished)
		collabDone(t, h.Done())
		accepted := 0
		for receipt := range h.Admissions() {
			if receipt.Admitted {
				accepted++
			}
		}
		s := h.Snapshot()
		if len(s.Work) != accepted {
			t.Fatal("admission mismatch", accepted, len(s.Work))
		}
		for _, row := range s.Work {
			if row.Outcome == nil {
				t.Fatal("missing terminal")
			}
		}
		// A task may be rejected by a simultaneous external close before native
		// acceptance. Every actual task still commits at most one ledger row.
		if len(o.Ledger().Entries()) > accepted {
			t.Fatal("duplicate accounting")
		}
		runtime.KeepAlive(a)
	}
}
func TestCollaborationNilClosedInputsAndTimeout(t *testing.T) {
	closedWork := make(chan Work)
	close(closedWork)
	closedControl := make(chan CollaborationControl)
	close(closedControl)
	h := newCollaborationTest(t, CollaborationOptions{Work: closedWork, Control: closedControl})
	collabDone(t, h.Done())
	idle := newCollaborationTest(t, CollaborationOptions{Control: closedControl})
	if err := collabClose(t, idle); err != nil {
		t.Fatal(err)
	}
	_, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		<-ctx.Done()
		return Response{Text: "partial"}, ctx.Err()
	}))
	input := make(chan Work, 4)
	timed := newCollaborationTest(t, CollaborationOptions{Work: input, WorkTimeout: 20 * time.Millisecond})
	attachTest(t, timed, "p", a)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, w := range []Work{{Goal: "cancelled", Assignee: "p", Context: canceled}, {Goal: "too long", Assignee: "p", Limits: WorkLimits{Timeout: time.Second}}, {Goal: "missing", Assignee: "absent"}} {
		input <- w
		if receipt := collabReceive(t, timed.Admissions()); receipt.Admitted || receipt.Err == nil {
			t.Fatal(receipt)
		}
	}
	input <- Work{Goal: "timeout", Assignee: "p"}
	receipt := collabReceive(t, timed.Admissions())
	if !receipt.Admitted || receipt.WorkID == "" {
		t.Fatal(receipt)
	}
	close(input)
	collabDone(t, timed.Done())
	outcome := collabReceive(t, timed.Outcomes())
	if outcome.State != "cancelled" || !errors.Is(outcome.Outcome.Err, context.DeadlineExceeded) {
		t.Fatal(outcome)
	}
}

func TestCollaborationTimeoutWhileWaitingForOnlySlot(t *testing.T) {
	started := make(chan string, 2)
	release := make(chan struct{})
	_, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		started <- r.Prompt
		select {
		case <-release:
			return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
	}))
	b, err := a.c.team.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(b)
	input := make(chan Work, 2)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, WorkTimeout: time.Second})
	attachTest(t, h, "one", a)
	attachTest(t, h, "two", b)
	input <- Work{ID: "running", Goal: "first", Assignee: "one"}
	collabReceive(t, h.Admissions())
	if collabReceive(t, started) != "first" {
		t.Fatal("wrong first request")
	}
	input <- Work{ID: "waiting", Goal: "second", Assignee: "two", Limits: WorkLimits{Timeout: 20 * time.Millisecond}}
	collabReceive(t, h.Admissions())
	outcome := collabReceive(t, h.Outcomes())
	if outcome.WorkID != "waiting" || !errors.Is(outcome.Outcome.Err, context.DeadlineExceeded) {
		t.Fatal(outcome)
	}
	select {
	case prompt := <-started:
		t.Fatal("waiting work entered native slot", prompt)
	default:
	}
	close(release)
	close(input)
	collabDone(t, h.Done())
	if len(a.c.team.Ledger().Entries()) != 2 {
		t.Fatal("missing terminal accounting")
	}
}

func TestCollaborationAttachBusyAndCancelOnQueueBoundary(t *testing.T) {
	var handle *Collaboration
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	var calls atomic.Int32
	o, err := New(Options{Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		calls.Add(1)
		return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
	}), Agents: map[string]AgentConfig{"a": {Provider: Codex, Tools: []Tool{collaborationTestTool(t)}}}, OnEvent: func(event Event) {
		if event.Type == "task.queued" && event.WorkID == "boundary" {
			_ = handle.Snapshot()
			cancelWork()
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	// Cancellation precedes a bounded cleanup so a failed assertion cannot strand
	// a callback or backend wait.
	t.Cleanup(func() {
		cancelWork()
		done := make(chan struct{})
		go func() { _ = o.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("cleanup timed out")
		}
	})
	a, err := o.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(a)
	input := make(chan Work, 1)
	handle = newCollaborationTest(t, CollaborationOptions{Work: input})
	attachTest(t, handle, "p", a)
	input <- Work{ID: "boundary", Goal: "cancel from acceptance event", Assignee: "p", Context: workCtx}
	collabReceive(t, handle.Admissions())
	close(input)
	collabDone(t, handle.Done())
	outcome := collabReceive(t, handle.Outcomes())
	if outcome.State != "cancelled" || calls.Load() != 0 || len(o.Ledger().Entries()) != 1 {
		t.Fatal(outcome, calls.Load())
	}
	// Ordinary work must finish before a collaboration can borrow the instance.
	entered := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, busy := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return Response{}, ctx.Err()
	}))
	task, err := busy.Message(ctx, "ordinary")
	if err != nil {
		t.Fatal(err)
	}
	collabReceive(t, entered)
	idle := newCollaborationTest(t, CollaborationOptions{})
	if err := idle.Attach("p", busy); !errors.Is(err, ErrAgentBusy) {
		t.Fatal(err)
	}
	cancel()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	_, _ = task.Wait(waitCtx)
	attachTest(t, idle, "p", busy)
}

func TestCollaborationInvalidConfigurationAndParticipantBounds(t *testing.T) {
	if _, err := NewCollaboration(nil, CollaborationOptions{}); err == nil {
		t.Fatal("nil context accepted")
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewCollaboration(canceled, CollaborationOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, options := range []CollaborationOptions{{MaxPending: -1}, {MaxWork: -1}, {MaxParticipants: -1}, {AdmissionCapacity: -1}, {OutcomeCapacity: -1}, {EventCapacity: -1}, {WorkTimeout: -1}} {
		if _, err := NewCollaboration(context.Background(), options); err == nil {
			t.Fatal(options)
		}
	}
	_, a := collaborationFixture(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }))
	h := newCollaborationTest(t, CollaborationOptions{MaxParticipants: 1})
	if err := h.Attach("", a); err == nil {
		t.Fatal("blank alias")
	}
	if err := h.Attach("p", nil); err == nil {
		t.Fatal("nil agent")
	}
	attachTest(t, h, "p", a)
	if err := h.Attach("other", a); !errors.Is(err, ErrWorkLimit) {
		t.Fatal(err)
	}
	if err := h.Detach("missing"); err == nil {
		t.Fatal("unknown alias")
	}
	if err := collabClose(t, h); err != nil {
		t.Fatal(err)
	}
	if err := h.Attach("p", a); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestCollaborationDetachRacesUnrelatedSubmission(t *testing.T) {
	_, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
	}))
	for i := 0; i < 30; i++ {
		h := newCollaborationTest(t, CollaborationOptions{})
		attachTest(t, h, "p", a)
		start := make(chan struct{})
		detachErr := make(chan error, 1)
		messageErr := make(chan error, 1)
		go func() { <-start; detachErr <- h.Detach("p") }()
		go func() {
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			task, err := a.Message(ctx, "ordinary")
			if err == nil {
				_, err = task.Wait(ctx)
			}
			messageErr <- err
		}()
		close(start)
		if err := collabReceive(t, detachErr); err != nil {
			t.Fatal(err)
		}
		if err := collabReceive(t, messageErr); err != nil && !errors.Is(err, ErrAgentLeased) {
			t.Fatal(err)
		}
		if err := collabClose(t, h); err != nil {
			t.Fatal(err)
		}
		if a.Status().Closed {
			t.Fatal("detach closed borrowed agent")
		}
	}
}

func TestCollaborationAliasAcrossReplacement(t *testing.T) {
	o, first := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
	}))
	second, err := o.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(second)
	input := make(chan Work, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input})
	attachTest(t, h, "builder", first)
	input <- Work{ID: "before", Goal: "before", Assignee: "builder"}
	beforeReceipt := collabReceive(t, h.Admissions())
	before := collabReceive(t, h.Outcomes())
	if err := h.Detach("builder"); err != nil {
		t.Fatal(err)
	}
	attachTest(t, h, "builder", second)
	input <- Work{ID: "after", Goal: "after", Assignee: "builder"}
	afterReceipt := collabReceive(t, h.Admissions())
	after := collabReceive(t, h.Outcomes())
	close(input)
	collabDone(t, h.Done())
	if before.Participant != after.Participant || before.AgentID == after.AgentID || beforeReceipt.AgentID != before.AgentID || afterReceipt.AgentID != after.AgentID {
		t.Fatal(before, after)
	}
	rows := h.Snapshot().Work
	if rows[0].AgentID != first.Status().AgentID || rows[1].AgentID != second.Status().AgentID {
		t.Fatal(rows)
	}
	entries := o.Ledger().Entries()
	if len(entries) != 2 || entries[0].Participant != "builder" || entries[1].Participant != "builder" || entries[0].AgentID == entries[1].AgentID {
		t.Fatal(entries)
	}
}

func TestCollaborationSameAgentQueuedDeadlineReleasesCapacity(t *testing.T) {
	started := make(chan string, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		started <- r.Prompt
		if r.Prompt == "first" {
			select {
			case <-release:
			case <-ctx.Done():
				return Response{Text: "first partial", Accounting: testAccounting()}, ctx.Err()
			}
		}
		accounting := testAccounting()
		accounting.Cumulative = true
		if r.Prompt == "first" || r.Prompt == "third" {
			tokens := 200
			if r.Prompt == "third" {
				tokens = 300
			}
			accounting.Usage = []byte(fmt.Sprintf(`{"input_tokens":%d,"cached_input_tokens":10,"cache_write_input_tokens":5,"output_tokens":20,"reasoning_output_tokens":5}`, tokens))
		}
		return Response{Text: r.Prompt, Accounting: accounting}, nil
	}))
	input := make(chan Work, 4)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, MaxPending: 2, WorkTimeout: 3 * time.Second})
	attachTest(t, h, "p", a)
	input <- Work{ID: "seed", Goal: "seed", Assignee: "p"}
	collabReceive(t, h.Admissions())
	collabReceive(t, h.Outcomes())
	if collabReceive(t, started) != "seed" {
		t.Fatal("wrong baseline seed")
	}
	input <- Work{ID: "first", Goal: "first", Assignee: "p"}
	collabReceive(t, h.Admissions())
	collabReceive(t, started)
	input <- Work{ID: "expires", Goal: "expires", Assignee: "p", Limits: WorkLimits{Timeout: 30 * time.Millisecond}}
	if !collabReceive(t, h.Admissions()).Admitted {
		t.Fatal("deadline work not admitted")
	}
	var expired WorkOutcome
	select {
	case expired = <-h.Outcomes():
	case <-time.After(400 * time.Millisecond):
		t.Fatal("queued deadline did not settle while the earlier backend remained running")
	}
	if expired.WorkID != "expires" || expired.State != "cancelled" || !errors.Is(expired.Outcome.Err, context.DeadlineExceeded) || expired.Outcome.Result.TaskID == "" {
		t.Fatal(expired)
	}
	status := a.Status()
	if status.Running != 1 || status.Queued != 0 || status.Finalizing != 0 {
		t.Fatal(status)
	}
	snapshot := h.Snapshot()
	if snapshot.Work[1].Outcome != nil || snapshot.Work[2].Outcome == nil {
		t.Fatal("wrong work settled", snapshot)
	}
	input <- Work{ID: "third", Goal: "third", Assignee: "p"}
	if receipt := collabReceive(t, h.Admissions()); !receipt.Admitted {
		t.Fatal("cancelled queue item retained pending capacity", receipt)
	}
	collabEventually(t, func() bool { return a.Status().Queued == 1 })
	releaseOnce.Do(func() { close(release) })
	close(input)
	collabDone(t, h.Done())
	if collabReceive(t, started) != "third" {
		t.Fatal("cancelled queued work entered backend")
	}
	select {
	case extra := <-started:
		t.Fatal("unexpected native run", extra)
	default:
	}
	entries := o.Ledger().Entries()
	if len(entries) != 4 {
		t.Fatal("accounting not committed once", entries)
	}
	for _, row := range h.Snapshot().Work {
		if row.WorkID == "third" || row.WorkID == "first" {
			models := row.Outcome.Outcome.Result.Cost.Models
			if len(models) != 1 || models[0].Input == nil || *models[0].Input != 100 {
				t.Fatal("queued cancellation changed cumulative native baseline", models)
			}
		}
	}
	seen := map[string]bool{}
	for _, entry := range entries {
		if seen[entry.TaskID] {
			t.Fatal("duplicate accounting", entry)
		}
		seen[entry.TaskID] = true
	}
	queued := map[string]bool{}
	terminal := map[string]int{}
	for event := range h.Events() {
		if event.Type == "task.queued" {
			queued[event.TaskID] = true
		}
		if event.Type == "task.completed" || event.Type == "task.cancelled" {
			if !queued[event.TaskID] {
				t.Fatal("terminal overtook queued publication", event)
			}
			terminal[event.TaskID]++
		}
	}
	if len(terminal) != 4 {
		t.Fatal(terminal)
	}
	for _, count := range terminal {
		if count != 1 {
			t.Fatal(terminal)
		}
	}
}

func TestCollaborationRunningDeadlinePreservesSettlement(t *testing.T) {
	started, cancelled := make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		close(started)
		<-ctx.Done()
		close(cancelled)
		select {
		case <-release:
		case <-time.After(time.Second):
			return Response{}, errors.New("test settlement barrier timed out")
		}
		return Response{Text: "late partial", Accounting: testAccounting()}, ctx.Err()
	}))
	input := make(chan Work, 1)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, WorkTimeout: 30 * time.Millisecond})
	attachTest(t, h, "p", a)
	input <- Work{ID: "running", Goal: "running", Assignee: "p"}
	collabReceive(t, h.Admissions())
	collabDone(t, started)
	collabDone(t, cancelled)
	if h.Snapshot().Work[0].Outcome != nil || len(o.Ledger().Entries()) != 0 {
		t.Fatal("running outcome published before backend settlement")
	}
	releaseOnce.Do(func() { close(release) })
	close(input)
	collabDone(t, h.Done())
	outcome := collabReceive(t, h.Outcomes())
	if outcome.State != "cancelled" || outcome.Outcome.Result.Text != "late partial" || outcome.Outcome.Result.Cost.EstimatedUSD == nil || len(o.Ledger().Entries()) != 1 {
		t.Fatal(outcome)
	}
}

func TestCollaborationOverflowCancelsRunningAndQueued(t *testing.T) {
	for _, output := range []string{"admission", "outcome", "event"} {
		t.Run(output, func(t *testing.T) {
			entered := make(chan struct{})
			emitOverflow := make(chan struct{})
			var calls atomic.Int32
			o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
				calls.Add(1)
				if r.Prompt != "running" {
					return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
				}
				close(entered)
				if output == "event" {
					select {
					case <-emitOverflow:
						emit(Event{Type: "model.progress"})
					case <-ctx.Done():
					}
				}
				<-ctx.Done()
				return Response{Text: "running partial", Accounting: testAccounting()}, ctx.Err()
			}))
			input := make(chan Work, 4)
			options := CollaborationOptions{Work: input, WorkTimeout: 3 * time.Second}
			if output == "admission" {
				options.AdmissionCapacity = 2
			}
			if output == "outcome" {
				options.OutcomeCapacity = 1
			}
			if output == "event" {
				options.EventCapacity = 3
			}
			h := newCollaborationTest(t, options)
			attachTest(t, h, "p", a)
			if output == "outcome" {
				input <- Work{ID: "seed", Goal: "seed", Assignee: "p"}
				collabReceive(t, h.Admissions())
				collabEventually(t, func() bool { return h.Snapshot().Work[0].Outcome != nil })
			}
			input <- Work{ID: "running", Goal: "running", Assignee: "p"}
			if output != "admission" {
				collabReceive(t, h.Admissions())
			}
			collabDone(t, entered)
			input <- Work{ID: "successor", Goal: "must not run", Assignee: "p"}
			if output != "admission" {
				collabReceive(t, h.Admissions())
			}
			collabEventually(t, func() bool { return a.Status().Queued == 1 })
			switch output {
			case "admission":
				input <- Work{ID: "trigger", Goal: "must not run either", Assignee: "p"}
			case "outcome":
				triggerCtx, cancelTrigger := context.WithCancel(context.Background())
				defer cancelTrigger()
				input <- Work{ID: "trigger", Goal: "must not run either", Assignee: "p", Context: triggerCtx}
				collabReceive(t, h.Admissions())
				collabEventually(t, func() bool { return a.Status().Queued == 2 })
				cancelTrigger()
			case "event":
				close(emitOverflow)
			}
			collabDone(t, h.Done())
			if !errors.Is(h.Err(), ErrCollaborationOverflow) {
				t.Fatal(h.Err())
			}
			want := 3
			if output == "outcome" {
				want = 4
			}
			if output == "event" {
				want = 2
			}
			snapshot := h.Snapshot()
			if len(snapshot.Work) != want || len(snapshot.Participants) != 0 {
				t.Fatal(snapshot)
			}
			for _, row := range snapshot.Work {
				if row.Outcome == nil {
					t.Fatal("lost admitted terminal", row)
				}
				if row.WorkID != "seed" && row.State != "cancelled" {
					t.Fatal("overflow did not cancel unfinished work", row)
				}
				if row.WorkID == "running" && (row.Outcome.Outcome.Result.Text != "running partial" || row.Outcome.Outcome.Result.Cost.EstimatedUSD == nil) {
					t.Fatal("lost running partial result/accounting", row)
				}
			}
			nativeWant := int32(1)
			if output == "outcome" {
				nativeWant = 2
			}
			if calls.Load() != nativeWant {
				t.Fatal("queued successor entered backend", calls.Load())
			}
			entries := o.Ledger().Entries()
			if len(entries) != want {
				t.Fatal("missing/duplicate accounting", entries)
			}
			seen := map[string]bool{}
			for _, entry := range entries {
				if seen[entry.TaskID] {
					t.Fatal("duplicate task accounting", entry)
				}
				seen[entry.TaskID] = true
			}
			if status := a.Status(); status.Queued != 0 || status.Running != 0 || status.Finalizing != 0 || status.Closed {
				t.Fatal(status)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			task, err := a.Message(ctx, "borrowed agent remains usable")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := task.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			close(input)
		})
	}
}

func TestCollaborationAgentCloseWaitsForRetiredAccounting(t *testing.T) {
	entered, retiring, backendClosed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	var callbackTimedOut atomic.Bool
	backend := &lifecycleBackend{backendFunc: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		close(entered)
		<-ctx.Done()
		return Response{Text: "partial", Accounting: testAccounting()}, ctx.Err()
	}), close: func(context.Context, string) error { close(backendClosed); return nil }}
	o, a := collaborationFixture(t, backend, func(e Event) {
		if e.WorkID == "retired" && e.Type == "task.cancelled" {
			close(retiring)
			select {
			case <-release:
			case <-time.After(time.Second):
				callbackTimedOut.Store(true)
			}
		}
	})
	input := make(chan Work, 2)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, WorkTimeout: 3 * time.Second})
	attachTest(t, h, "p", a)
	input <- Work{ID: "running", Goal: "running", Assignee: "p"}
	collabReceive(t, h.Admissions())
	collabDone(t, entered)
	input <- Work{ID: "retired", Goal: "must not run", Assignee: "p", Limits: WorkLimits{Timeout: 30 * time.Millisecond}}
	collabReceive(t, h.Admissions())
	collabDone(t, retiring)
	closed := make(chan struct{})
	go func() { _ = a.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("Agent.Close returned before retired terminal publication")
	case <-backendClosed:
		t.Fatal("backend released before retired terminal publication")
	case <-time.After(40 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	collabDone(t, closed)
	collabDone(t, backendClosed)
	close(input)
	collabDone(t, h.Done())
	if callbackTimedOut.Load() || len(o.Ledger().Entries()) != 2 || len(a.Results()) != 2 {
		t.Fatal("retirement did not settle exactly once")
	}
}

func TestCollaborationQueuedCancellationWaitsForAcceptanceCallback(t *testing.T) {
	entered, queued := make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	var returned, terminalOvertook, callbackTimedOut atomic.Bool
	var calls atomic.Int32
	o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		calls.Add(1)
		close(entered)
		<-ctx.Done()
		return Response{Text: "partial", Accounting: testAccounting()}, ctx.Err()
	}), func(e Event) {
		if e.WorkID != "queued" {
			return
		}
		if e.Type == "task.queued" {
			close(queued)
			select {
			case <-release:
			case <-time.After(time.Second):
				callbackTimedOut.Store(true)
			}
			returned.Store(true)
		}
		if e.Type == "task.cancelled" && !returned.Load() {
			terminalOvertook.Store(true)
		}
	})
	input := make(chan Work, 2)
	h := newCollaborationTest(t, CollaborationOptions{Work: input, WorkTimeout: 3 * time.Second})
	attachTest(t, h, "p", a)
	input <- Work{ID: "running", Goal: "running", Assignee: "p"}
	collabReceive(t, h.Admissions())
	collabDone(t, entered)
	input <- Work{ID: "queued", Goal: "must not run", Assignee: "p", Limits: WorkLimits{Timeout: 30 * time.Millisecond}}
	collabReceive(t, h.Admissions())
	collabDone(t, queued)
	closed := make(chan struct{})
	go func() { _ = h.Close(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("close passed the acceptance callback")
	case <-time.After(40 * time.Millisecond):
	}
	if h.Snapshot().Work[1].Outcome != nil {
		t.Fatal("terminal overtook queued callback")
	}
	releaseOnce.Do(func() { close(release) })
	collabDone(t, closed)
	if !returned.Load() || terminalOvertook.Load() || callbackTimedOut.Load() || calls.Load() != 1 || len(o.Ledger().Entries()) != 2 {
		t.Fatal("queued publication or accounting contract failed")
	}
	close(input)
}

func TestCollaborationCancelledQueueDequeueRaces(t *testing.T) {
	for i := 0; i < 40; i++ {
		started := make(chan struct{})
		release := make(chan struct{})
		o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			if r.Prompt == "first" {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return Response{Text: r.Prompt, Accounting: testAccounting()}, ctx.Err()
		}))
		input := make(chan Work, 2)
		h := newCollaborationTest(t, CollaborationOptions{Work: input, WorkTimeout: time.Second})
		attachTest(t, h, "p", a)
		input <- Work{ID: "first", Goal: "first", Assignee: "p"}
		collabReceive(t, h.Admissions())
		collabDone(t, started)
		ctx, cancel := context.WithCancel(context.Background())
		input <- Work{ID: "racing", Goal: "second", Assignee: "p", Context: ctx}
		collabReceive(t, h.Admissions())
		collabEventually(t, func() bool { return a.Status().Queued == 1 })
		close(input)
		wave := make(chan struct{})
		finished := make(chan struct{}, 2)
		go func() { <-wave; close(release); finished <- struct{}{} }()
		go func() { <-wave; cancel(); finished <- struct{}{} }()
		close(wave)
		collabReceive(t, finished)
		collabReceive(t, finished)
		collabDone(t, h.Done())
		entries := o.Ledger().Entries()
		results := a.Results()
		if len(entries) != 2 || len(results) != 2 || len(h.Snapshot().Work) != 2 {
			t.Fatal("lost/duplicate terminal accounting", entries, results)
		}
		seen := map[string]bool{}
		for _, entry := range entries {
			if seen[entry.TaskID] {
				t.Fatal("double accounting", entry)
			}
			seen[entry.TaskID] = true
		}
		if status := a.Status(); status.Queued != 0 || status.Running != 0 || status.Finalizing != 0 {
			t.Fatal(status)
		}
		if err := collabClose(t, h); err != nil {
			t.Fatal(err)
		}
		runtime.KeepAlive(a)
	}
}

func TestCollaborationAdmissionRacesIdleDetach(t *testing.T) {
	for iteration := 0; iteration < 40; iteration++ {
		started, cancelled := make(chan struct{}, 1), make(chan struct{}, 1)
		release := make(chan struct{})
		var calls atomic.Int32
		o, a := collaborationFixture(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			calls.Add(1)
			started <- struct{}{}
			select {
			case <-release:
				return Response{Text: "intact", Accounting: testAccounting()}, nil
			case <-ctx.Done():
				cancelled <- struct{}{}
				return Response{Text: "partial", Accounting: testAccounting()}, ctx.Err()
			}
		}))
		input := make(chan Work, 1)
		h := newCollaborationTest(t, CollaborationOptions{Work: input, WorkTimeout: time.Second})
		attachTest(t, h, "p", a)
		start := make(chan struct{})
		detached := make(chan error, 1)
		submitted := make(chan struct{}, 1)
		go func() { <-start; input <- Work{ID: "racing", Goal: "work", Assignee: "p"}; submitted <- struct{}{} }()
		go func() { <-start; detached <- h.Detach("p") }()
		close(start)
		detachErr := collabReceive(t, detached)
		collabReceive(t, submitted)
		receipt := collabReceive(t, h.Admissions())
		if detachErr == nil {
			if receipt.Admitted || receipt.Err == nil || len(h.Snapshot().Work) != 0 || calls.Load() != 0 {
				t.Fatal("detached participant admitted work", receipt)
			}
			close(release)
		} else {
			if !errors.Is(detachErr, ErrAgentBusy) || !receipt.Admitted {
				t.Fatal("admission/detachment boundary inconsistent", detachErr, receipt)
			}
			snapshot := h.Snapshot()
			if len(snapshot.Participants) != 1 || len(snapshot.Work) != 1 || snapshot.Work[0].Outcome != nil {
				t.Fatal("busy detach changed state", snapshot)
			}
			if _, err := a.Message(context.Background(), "unrelated"); !errors.Is(err, ErrAgentLeased) {
				t.Fatal("busy detach released ownership", err)
			}
			collabReceive(t, started)
			select {
			case <-cancelled:
				t.Fatal("busy detach cancelled admitted work")
			default:
			}
			close(release)
			outcome := collabReceive(t, h.Outcomes())
			if outcome.State != "completed" || outcome.Outcome.Result.Text != "intact" || outcome.Outcome.Result.Cost.EstimatedUSD == nil {
				t.Fatal(outcome)
			}
			if err := h.Detach("p"); err != nil {
				t.Fatal(err)
			}
		}
		close(input)
		collabDone(t, h.Done())
		count := 0
		if receipt.Admitted {
			count = 1
		}
		if len(o.Ledger().Entries()) != count || len(a.Results()) != count || len(h.Snapshot().Participants) != 0 || a.Status().Closed {
			t.Fatal("detachment ownership/accounting mismatch")
		}
		runtime.KeepAlive(a)
	}
}
