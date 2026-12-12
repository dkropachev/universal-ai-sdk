package agents

import (
	"context"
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
func collaborationFixture(t *testing.T, backend Backend) (*Orchestrator, *Agent) {
	t.Helper()
	o, err := New(Options{Backend: backend, Concurrency: 1, Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Prices: testPrices()})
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
func attachTest(t *testing.T, h *Collaboration, alias string, a *Agent) {
	t.Helper()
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
		row.Outcome.Outcome.Result.Cost.Notes = append(row.Outcome.Outcome.Result.Cost.Notes, "mutated")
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
		for _, note := range row.Outcome.Outcome.Result.Cost.Notes {
			if note == "mutated" {
				t.Fatal("snapshot aliases history")
			}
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
	if one.err != nil && !errors.Is(one.err, ErrAgentLeased) || two.err != nil && !errors.Is(two.err, ErrAgentLeased) {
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
	if err := second.Attach("replacement", a); err != nil {
		t.Fatal(err)
	}
}
func TestCollaborationExternalCloseAndDetachRunning(t *testing.T) {
	for _, mode := range []string{"external", "detach"} {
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
				if err := h.Detach("p"); err != nil {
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
	}), Agents: map[string]AgentConfig{"a": {Provider: Codex}}, OnEvent: func(event Event) {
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
