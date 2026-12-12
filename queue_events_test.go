package agents

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"sync"
	"testing"
)

type queueEventLog struct {
	mu     sync.Mutex
	events []Event
}

func (l *queueEventLog) append(e Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *queueEventLog) snapshot() []Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]Event(nil), l.events...)
}

func queueTaskEvents(events []Event) map[string][]string {
	byTask := make(map[string][]string)
	for _, e := range events {
		byTask[e.TaskID] = append(byTask[e.TaskID], e.Type)
	}
	return byTask
}

func TestQueueEventsAtAcceptanceAndRejectedAccounting(t *testing.T) {
	entered := make(chan Request, 1)
	release := make(chan struct{})
	var events queueEventLog
	var a *Agent
	var team *Orchestrator
	var ctx context.Context
	team, ctx = workloadTeam(t, Options{QueueCapacity: 1,
		Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			select {
			case entered <- r:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
			select {
			case <-release:
				return Response{}, nil
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		}), OnEvent: func(e Event) {
			// All callback phases permit reentrant synchronized reads, including
			// Results, which takes the controller lock used by submission.
			_ = a.Status()
			_ = a.DetailedStatus()
			_ = a.Results()
			_ = team.Status()
			_ = team.DetailedStatus()
			events.append(e)
		}})
	a = workloadAgent(t, team, ctx, "a")
	defer runtime.KeepAlive(a)
	first := workloadMessage(t, a, ctx, "first")
	running := workloadReceive(t, ctx, entered)
	correlation := Correlation{CollaborationID: "room", WorkID: "work", Participant: "builder"}
	secondCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	second, err := a.MessageWithOptions(secondCtx, "second", MessageOptions{Correlation: correlation})
	if err != nil {
		t.Fatal(err)
	}
	before := events.snapshot()
	if len(before) != 3 || before[0].Type != "task.queued" || before[1].Type != "task.started" || before[2].Type != "task.queued" {
		t.Fatal("second acceptance was invisible while first backend blocked", before)
	}
	queued := before[2]
	if queued.TaskID == "" || queued.TaskID == running.TaskID || queued.AgentID != running.AgentID || queued.Agent != "a" || queued.Provider != Codex || queued.Correlation != correlation {
		t.Fatalf("acceptance identity: %+v", queued)
	}
	if s := a.Status(); s.QueueStatus != (QueueStatus{Queued: 1, Running: 1}) || len(a.Results()) != 0 || len(team.Ledger().Entries()) != 0 {
		t.Fatal("acceptance state/accounting mismatch", s)
	}
	for name, submit := range map[string]func() (*TaskHandle, error){
		"queue full":      func() (*TaskHandle, error) { return a.Message(ctx, "full") },
		"invalid prompt":  func() (*TaskHandle, error) { return a.Message(ctx, " \t") },
		"invalid content": func() (*TaskHandle, error) { return a.MessageContent(ctx) },
		"invalid correlation": func() (*TaskHandle, error) {
			return a.MessageWithOptions(ctx, "bad", MessageOptions{Correlation: Correlation{WorkID: "unscoped"}})
		},
	} {
		if h, err := submit(); h != nil || err == nil || (name == "queue full" && !errors.Is(err, ErrQueueFull)) {
			t.Fatal(name, h, err)
		}
	}
	if !reflect.DeepEqual(before, events.snapshot()) || len(team.Ledger().Entries()) != 0 || a.Status().Queued != 1 {
		t.Fatal("rejection published an event or accepted accounting")
	}
	cancel() // Accepted cancellation must still publish exactly one terminal row.
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	if err := workloadReceive(t, ctx, closed); err != nil {
		t.Fatal(err)
	}
	for _, h := range []*TaskHandle{first, second} {
		if _, err := h.Wait(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal("shutdown failed to cancel accepted task", err)
		}
	}
	before = events.snapshot()
	if h, err := a.Message(ctx, "closed"); h != nil || !errors.Is(err, ErrClosed) {
		t.Fatal(h, err)
	}
	if !reflect.DeepEqual(before, events.snapshot()) || len(team.Ledger().Entries()) != 2 || len(a.Results()) != 2 || a.Status().QueueStatus != (QueueStatus{}) {
		t.Fatal("closed rejection changed accepted-task accounting")
	}
	byTask := queueTaskEvents(before)
	if len(byTask) != 2 || !reflect.DeepEqual(byTask[running.TaskID], []string{"task.queued", "task.started", "task.cancelled"}) || !reflect.DeepEqual(byTask[queued.TaskID], []string{"task.queued", "task.cancelled"}) {
		t.Fatal("accepted cancellation ordering", byTask)
	}
	if len(entered) != 0 {
		t.Fatal("cancelled queued message reached backend")
	}
}

func TestQueueCallbackCompletesBeforeExecutionAndShutdown(t *testing.T) {
	for _, action := range []string{"execute", "cancel", "agent close", "team close"} {
		t.Run(action, func(t *testing.T) {
			var events queueEventLog
			entered := make(chan Event, 1)
			release := make(chan struct{})
			runs := make(chan struct{}, 1)
			var a *Agent
			var ctx context.Context
			var team *Orchestrator
			team, ctx = workloadTeam(t, Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}},
				Backend: contentBackend{backendFunc: func(ctx context.Context, _ Request, emit func(Event)) (Response, error) {
					runs <- struct{}{}
					emit(Event{Type: "backend.event"})
					return Response{}, ctx.Err()
				}}, OnEvent: func(e Event) {
					if e.Type == "task.queued" {
						_ = a.Status()
						_ = a.Results()
						entered <- e
						select {
						case <-release:
						case <-ctx.Done():
						}
					}
					// Record queue publication at callback exit, so any successor
					// callback overtaking a blocked queued callback is visible.
					events.append(e)
				}})
			a = workloadAgent(t, team, ctx, "a")
			defer runtime.KeepAlive(a)
			messageCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			type submission struct {
				h   *TaskHandle
				err error
			}
			submitted := make(chan submission, 1)
			go func() {
				h, err := a.MessageContent(messageCtx, ContentBlock{Type: ContentText, Text: "message"})
				submitted <- submission{h, err}
			}()
			queued := workloadReceive(t, ctx, entered)
			// Let the controller take this message before inspecting the blocked
			// callback. This exercises the publication barrier even when the
			// execution goroutine wins the race with submission.
			workloadEventually(t, ctx, func() bool {
				a.c.mu.Lock()
				defer a.c.mu.Unlock()
				return a.c.running != nil && a.c.running.id == queued.TaskID
			})
			if s := team.Status(); s.QueueStatus != (QueueStatus{Queued: 1}) {
				t.Fatal("publication wait consumed native slot", s)
			}
			var closed chan error
			switch action {
			case "cancel":
				cancel()
			case "agent close", "team close":
				closed = make(chan error, 1)
				go func() {
					if action == "agent close" {
						closed <- a.Close()
					} else {
						closed <- team.Close()
					}
				}()
				workloadEventually(t, ctx, func() bool { return a.Status().Closed })
			}
			select {
			case s := <-submitted:
				t.Fatal("submission returned before synchronous callback", s.err)
			default:
			}
			select {
			case err := <-closed:
				t.Fatal("shutdown returned before accepted task publication", err)
			default:
			}
			if len(events.snapshot()) != 0 || len(runs) != 0 || len(team.Ledger().Entries()) != 0 || len(a.Results()) != 0 {
				t.Fatal("execution or terminal publication overtook queue callback")
			}
			close(release)
			s := workloadReceive(t, ctx, submitted)
			if s.err != nil || s.h == nil {
				t.Fatal("accepted submission lost during shutdown", s.err)
			}
			r, err := s.h.Wait(ctx)
			want := []string{"task.queued", "task.cancelled"}
			if action == "execute" {
				want = []string{"task.queued", "task.started", "backend.event", "task.completed"}
				if err != nil || len(runs) != 1 {
					t.Fatal("immediate execution failed", err, len(runs))
				}
			} else if !errors.Is(err, context.Canceled) || len(runs) != 0 {
				t.Fatal("cancelled publication ran backend", err, len(runs))
			}
			if closed != nil {
				if err := workloadReceive(t, ctx, closed); err != nil {
					t.Fatal(err)
				}
			}
			if got := queueTaskEvents(events.snapshot()); len(got) != 1 || !reflect.DeepEqual(got[queued.TaskID], want) || r.TaskID != queued.TaskID || len(team.Ledger().Entries()) != 1 || len(a.Results()) != 1 {
				t.Fatal("queue/terminal ordering or exactly-once outcome", got, r)
			}
		})
	}
}

func TestQueueEventsConcurrentSubmissionShutdownRace(t *testing.T) {
	for _, closeTeam := range []bool{false, true} {
		t.Run(fmt.Sprintf("team=%t", closeTeam), func(t *testing.T) {
			var events queueEventLog
			team, ctx := workloadTeam(t, Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}},
				Backend: backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
					return Response{}, ctx.Err()
				}), OnEvent: events.append})
			a := workloadAgent(t, team, ctx, "a")
			defer runtime.KeepAlive(a)
			// Guarantee some accepted work, then race the remaining admission
			// calls against closure. Either acceptance or ErrClosed is valid.
			handles := []*TaskHandle{workloadMessage(t, a, ctx, "accepted")}
			start := make(chan struct{})
			type submission struct {
				h   *TaskHandle
				err error
			}
			const count = 32
			submitted := make(chan submission, count)
			for i := 0; i < count; i++ {
				go func() {
					select {
					case <-start:
					case <-ctx.Done():
						submitted <- submission{err: ctx.Err()}
						return
					}
					h, err := a.Message(ctx, "race")
					submitted <- submission{h, err}
				}()
			}
			closed := make(chan error, 1)
			go func() {
				select {
				case <-start:
				case <-ctx.Done():
					closed <- ctx.Err()
					return
				}
				if closeTeam {
					closed <- team.Close()
				} else {
					closed <- a.Close()
				}
			}()
			close(start)
			for i := 0; i < count; i++ {
				s := workloadReceive(t, ctx, submitted)
				if s.err == nil && s.h != nil {
					handles = append(handles, s.h)
				} else if !errors.Is(s.err, ErrClosed) || s.h != nil {
					t.Fatal("unexpected admission result", s.h, s.err)
				}
			}
			if err := workloadReceive(t, ctx, closed); err != nil {
				t.Fatal(err)
			}
			accepted := make(map[string]bool)
			for _, h := range handles {
				r, err := h.Wait(ctx)
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				accepted[r.TaskID] = true
			}
			byTask := queueTaskEvents(events.snapshot())
			if len(accepted) != len(handles) || len(byTask) != len(handles) || len(team.Ledger().Entries()) != len(handles) || len(a.Results()) != len(handles) || a.Status().QueueStatus != (QueueStatus{}) {
				t.Fatal("shutdown lost/duplicated accepted accounting", len(handles), byTask)
			}
			for id, types := range byTask {
				if !accepted[id] || len(types) < 2 || types[0] != "task.queued" || (types[len(types)-1] != "task.completed" && types[len(types)-1] != "task.cancelled") {
					t.Fatal("shutdown per-task event order", id, types)
				}
				for _, kind := range types[1:] {
					if kind == "task.queued" {
						t.Fatal("duplicate queued event", id, types)
					}
				}
			}
			rows := make(map[string]bool)
			for _, row := range team.Ledger().Entries() {
				if !accepted[row.TaskID] || rows[row.TaskID] {
					t.Fatal("rejected or duplicate task reached ledger", row.TaskID)
				}
				rows[row.TaskID] = true
			}
		})
	}
}
