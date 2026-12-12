package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCorrelationConcurrentInstancesAndSnapshots(t *testing.T) {
	ctx, cancel := contentTestContext(t)
	ready := make(chan Request, 2)
	release := make(chan struct{})
	var mu sync.Mutex
	var events []Event
	team, err := New(Options{Concurrency: 2, Prices: testPrices(), Agents: map[string]AgentConfig{"same": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
			ready <- r
			select {
			case <-release:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
			emit(Event{Type: "peer.delivery", AgentID: "spoof", Correlation: Correlation{"spoof", "spoof", "spoof"}})
			return Response{Accounting: testAccounting()}, nil
		}), OnEvent: func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() },
	})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	a, err := team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	b, err := team.Start(ctx, "same")
	if err != nil {
		t.Fatal(err)
	}
	correlations := []Correlation{{"room", "one", "builder"}, {"room", "two", "reviewer"}}
	h1, err := a.MessageWithOptions(ctx, "one", MessageOptions{correlations[0]})
	if err != nil {
		t.Fatal(err)
	}
	h2, err := b.MessageWithOptions(ctx, "two", MessageOptions{correlations[1]})
	if err != nil {
		t.Fatal(err)
	}
	requests := map[string]Request{}
	for range 2 {
		select {
		case r := <-ready:
			requests[r.AgentID] = r
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if len(requests) != 2 {
		t.Fatal("same-name instances share identity")
	}
	snapshot := team.DetailedStatus()
	if snapshot.Running != 2 || len(snapshot.Agents) != 2 {
		t.Fatalf("snapshot: %+v", snapshot)
	}
	legacy := team.Status()
	if legacy.QueueStatus != snapshot.QueueStatus || !reflect.DeepEqual(legacy.Providers, snapshot.Providers) {
		t.Fatalf("detailed counters disagree with legacy snapshot: %+v %+v", snapshot, legacy)
	}
	legacyByID := make(map[string]AgentStatus)
	for _, row := range legacy.Agents {
		legacyByID[row.AgentID] = row
	}
	for _, row := range snapshot.Agents {
		if row.AgentStatus != legacyByID[row.AgentID] {
			t.Fatalf("detailed instance counters disagree: %+v", row)
		}
		r := requests[row.AgentID]
		if len(row.Tasks) != 1 || row.Tasks[0].TaskID != r.TaskID || row.Tasks[0].Correlation != r.Correlation || row.Tasks[0].State != "running" {
			t.Fatalf("snapshot/request mismatch: %+v %+v", row, r)
		}
	}
	// Provider rows and task slices are owned copies of the locked snapshot.
	snapshot.Providers[Codex] = QueueStatus{}
	if team.DetailedStatus().Providers[Codex].Running != 2 {
		t.Fatal("detailed provider snapshot aliases scheduler state")
	}
	// Returned task slices are owned snapshots, not the scheduler's storage.
	snapshot.Agents[0].Tasks[0].WorkID = "mutated"
	if team.DetailedStatus().Agents[0].Tasks[0].WorkID == "mutated" {
		t.Fatal("snapshot aliases scheduler state")
	}
	close(release)
	for i, h := range []*TaskHandle{h1, h2} {
		r, err := h.Wait(ctx)
		if err != nil {
			t.Fatal(err)
		}
		req := requests[r.AgentID]
		if r.AgentID == "" || r.TaskID != req.TaskID || r.Correlation != correlations[i] || r.Cost.AgentID != r.AgentID || r.Cost.Correlation != r.Correlation {
			t.Fatalf("outcome: %+v", r)
		}
		if got := team.Ledger().SummaryFor(SpendingFilter{AgentID: r.AgentID}); got.Tasks != 1 {
			t.Fatalf("instance filter: %+v", got)
		}
		if got := team.Ledger().SummaryFor(SpendingFilter{Correlation: r.Correlation, AgentID: r.AgentID, Agent: "same", RunID: team.RunID(), Provider: Codex}); got.Tasks != 1 {
			t.Fatalf("combined filter: %+v", got)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, event := range events {
		req, ok := requests[event.AgentID]
		if !ok || event.TaskID != req.TaskID || event.Correlation != req.Correlation {
			t.Fatalf("event attribution: %+v", event)
		}
	}
	if a.Status().Running != 0 || len(a.DetailedStatus().Tasks) != 0 || len(b.DetailedStatus().Tasks) != 0 {
		t.Fatal("completed tasks remain active")
	}
}

func TestCorrelationReplacementAndLegacyLedger(t *testing.T) {
	ctx, cancel := contentTestContext(t)
	path := filepath.Join(t.TempDir(), "ledger.jsonl")
	legacy := []byte(`{"taskId":"legacy","agent":"same","runId":"old","estimatedUsd":null,"reportedUsd":null}` + "\n")
	if err := os.WriteFile(path, legacy, 0600); err != nil {
		t.Fatal(err)
	}
	ledger, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ledger.Close() })
	team, err := New(Options{Ledger: ledger, Agents: map[string]AgentConfig{"same": {Provider: Codex}}, Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil })})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	correlation := Correlation{"room", "shared-work", "stable-builder"}
	var ids []string
	for range 2 {
		a, err := team.Start(ctx, "same")
		if err != nil {
			t.Fatal(err)
		}
		h, err := a.MessageWithOptions(ctx, "work", MessageOptions{correlation})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, a.Status().AgentID)
		// Close has no context parameter; bound the fixture operation separately
		// so a missing controller completion cannot block test cleanup.
		_, err = contentTestCall(t, ctx, func() (struct{}, error) {
			return struct{}{}, a.Close()
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if ids[0] == ids[1] {
		t.Fatal("replacement reused instance identity")
	}
	before := ledger.Entries()
	if before[0].Correlation != (Correlation{}) || before[0].AgentID != "" || before[0].EstimatedUSD != nil {
		t.Fatal("legacy absent identity/cost invented")
	}
	if before[1].AgentID != ids[0] || before[2].AgentID != ids[1] || before[1].Correlation != correlation || before[2].Correlation != correlation {
		t.Fatalf("replacement attribution: %+v", before)
	}
	for _, filter := range []SpendingFilter{{Correlation: Correlation{CollaborationID: "room"}}, {Correlation: Correlation{WorkID: "shared-work"}}, {Correlation: Correlation{Participant: "stable-builder"}}} {
		if got := ledger.SummaryFor(filter); got.Tasks != 2 || got.UnknownTasks != 2 {
			t.Fatalf("filter: %+v", got)
		}
	}
	if got := ledger.SummaryFor(SpendingFilter{Correlation: Correlation{Participant: "other"}}); got.Tasks != 0 {
		t.Fatalf("mismatch: %+v", got)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if !reflect.DeepEqual(before, restored.Entries()) {
		t.Fatal("historical attribution changed on reload")
	}
	data, err := json.Marshal(before[0])
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"agentId", "collaborationId", "workId", "participant"} {
		if _, exists := fields[key]; exists {
			t.Fatalf("legacy absent %s became present", key)
		}
	}
}

func TestCorrelationCancellationFailureAndRejection(t *testing.T) {
	ctx, cancel := contentTestContext(t)
	team, err := New(Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Backend: backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Accounting: testAccounting()}, errors.New("partial turn failed")
	})})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []Correlation{{CollaborationID: "only-room"}, {"room", " ", "alias"}} {
		if _, err := a.MessageWithOptions(ctx, "bad", MessageOptions{c}); err == nil {
			t.Fatal("accepted incomplete attribution")
		}
	}
	if a.Status().QueueStatus != (QueueStatus{}) || len(team.Ledger().Entries()) != 0 {
		t.Fatal("rejection accepted work")
	}
	c := Correlation{"room", "work", "alias"}
	for _, cancelled := range []bool{false, true} {
		taskCtx := ctx
		if cancelled {
			var stop context.CancelFunc
			taskCtx, stop = context.WithCancel(ctx)
			stop()
		}
		h, err := a.MessageWithOptions(taskCtx, "work", MessageOptions{c})
		if err != nil {
			t.Fatal(err)
		}
		r, err := h.Wait(ctx)
		if err == nil {
			t.Fatal("expected failed/cancelled outcome")
		}
		if r.Correlation != c || r.AgentID != a.Status().AgentID || r.Cost.Correlation != c || r.Cost.AgentID != r.AgentID {
			t.Fatalf("lost attribution: %+v", r)
		}
	}
	if len(team.Ledger().Entries()) != 2 {
		t.Fatal("terminal accounting was not recorded once")
	}
}

type correlationContentBackend struct{ backendFunc }

func (correlationContentBackend) ValidateContent(Request) error { return nil }

func TestCorrelationContentQueuedAndFinalizing(t *testing.T) {
	ctx, cancel := contentTestContext(t)
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var a *Agent
	var terminalSnapshots []AgentDetails
	var terminalMu sync.Mutex
	team, err := New(Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: correlationContentBackend{backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			started <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			if len(r.Content) != 1 || r.Correlation.WorkID != "first" {
				t.Errorf("content backend attribution: %+v", r)
			}
			return Response{}, ctx.Err()
		})}, OnEvent: func(e Event) {
			if e.Type == "task.completed" || e.Type == "task.cancelled" {
				// Reentrant snapshots use the same identity and finalization state.
				snapshot := a.DetailedStatus()
				terminalMu.Lock()
				terminalSnapshots = append(terminalSnapshots, snapshot)
				terminalMu.Unlock()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	a, err = team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	first := Correlation{"room", "first", "alias"}
	h, err := a.MessageContentWithOptions(ctx, MessageOptions{first}, ContentBlock{Type: ContentText, Text: "first"})
	if err != nil {
		t.Fatal(err)
	}
	contentTestReady(t, ctx, started)
	queuedCtx, stopQueued := context.WithCancel(ctx)
	stopQueued()
	second := Correlation{"room", "second", "alias"}
	queued, err := a.MessageWithOptions(queuedCtx, "cancelled", MessageOptions{second})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := a.DetailedStatus()
	if snapshot.Running != 1 || snapshot.Queued != 1 || len(snapshot.Tasks) != 2 {
		t.Fatalf("queued snapshot: %+v", snapshot)
	}
	expected := map[Correlation]string{first: "running", second: "queued"}
	for _, task := range snapshot.Tasks {
		state, ok := expected[task.Correlation]
		if !ok || task.State != state {
			t.Fatalf("unexpected task identity/state: %+v", task)
		}
		delete(expected, task.Correlation)
	}
	if len(expected) != 0 {
		t.Fatalf("missing tasks: %+v", expected)
	}
	close(release)
	if _, err := h.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := queued.Wait(ctx)
	if !errors.Is(err, context.Canceled) || result.Correlation != second {
		t.Fatalf("cancelled: %+v %v", result, err)
	}
	terminalMu.Lock()
	defer terminalMu.Unlock()
	if len(terminalSnapshots) != 2 {
		t.Fatalf("terminal snapshots: %+v", terminalSnapshots)
	}
	for _, row := range terminalSnapshots {
		finalizing := 0
		for _, task := range row.Tasks {
			if task.State == "finalizing" {
				finalizing++
			}
		}
		if finalizing != 1 || row.Finalizing != 1 {
			t.Fatalf("terminal state: %+v", row)
		}
	}
}

func TestCorrelationRejectsMalformedUTF8BeforeAcceptance(t *testing.T) {
	ctx, cancel := contentTestContext(t)
	var runs, events atomic.Int32
	team, err := New(Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: correlationContentBackend{backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
			runs.Add(1)
			return Response{}, nil
		})}, OnEvent: func(Event) { events.Add(1) },
	})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	for _, malformed := range []string{string([]byte{0xff}), string([]byte{0xfe}), string([]byte{0xed, 0xa0, 0x80})} {
		for field := range 3 {
			correlation := Correlation{"room", "work", "participant"}
			switch field {
			case 0:
				correlation.CollaborationID = malformed
			case 1:
				correlation.WorkID = malformed
			case 2:
				correlation.Participant = malformed
			}
			for _, content := range []bool{false, true} {
				var h *TaskHandle
				if content {
					h, err = a.MessageContentWithOptions(ctx, MessageOptions{correlation}, ContentBlock{Type: ContentText, Text: "work"})
				} else {
					h, err = a.MessageWithOptions(ctx, "work", MessageOptions{correlation})
				}
				if err == nil || h != nil {
					t.Fatalf("accepted malformed field %d (content %v): %q", field, content, correlation)
				}
			}
		}
	}
	if runs.Load() != 0 || events.Load() != 0 || len(a.Results()) != 0 || len(team.Ledger().Entries()) != 0 {
		t.Fatalf("rejected labels caused work/accounting: runs=%d events=%d results=%v ledger=%v", runs.Load(), events.Load(), a.Results(), team.Ledger().Entries())
	}
	if status := a.DetailedStatus(); status.QueueStatus != (QueueStatus{}) || len(status.Tasks) != 0 {
		t.Fatalf("rejection changed snapshot: %+v", status)
	}
}

func TestCorrelationUnicodeRoundTrip(t *testing.T) {
	for _, content := range []bool{false, true} {
		name := "text"
		if content {
			name = "content"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := contentTestContext(t)
			path := filepath.Join(t.TempDir(), "unicode.jsonl")
			ledger, err := OpenLedger(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { ledger.Close() })
			ready := make(chan Request, 1)
			release := make(chan struct{})
			var mu sync.Mutex
			var events []Event
			correlation := Correlation{"共同作業/é", "修正/🚀", "作成者/e\u0301"}
			team, err := New(Options{Ledger: ledger, Agents: map[string]AgentConfig{"a": {Provider: Codex}},
				Backend: correlationContentBackend{backendFunc(func(ctx context.Context, r Request, emit func(Event)) (Response, error) {
					ready <- r
					select {
					case <-release:
					case <-ctx.Done():
						return Response{}, ctx.Err()
					}
					emit(Event{Type: "unicode.observed"})
					return Response{Accounting: testAccounting()}, nil
				})}, OnEvent: func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() },
			})
			if err != nil {
				t.Fatal(err)
			}
			contentTestCleanup(t, cancel, team.Close)
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			// A task handle does not retain its Agent owner after the final DetailedStatus
			// call. Keep ownership through task completion and persistence checks.
			defer runtime.KeepAlive(a)
			var h *TaskHandle
			if content {
				h, err = a.MessageContentWithOptions(ctx, MessageOptions{correlation}, ContentBlock{Type: ContentText, Text: "work"})
			} else {
				h, err = a.MessageWithOptions(ctx, "work", MessageOptions{correlation})
			}
			if err != nil {
				t.Fatal(err)
			}
			var request Request
			select {
			case request = <-ready:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if request.Correlation != correlation {
				t.Fatalf("request labels changed: %+v", request)
			}
			status := a.DetailedStatus()
			if len(status.Tasks) != 1 || status.Tasks[0].Correlation != correlation || status.Tasks[0].TaskID != request.TaskID {
				t.Fatalf("snapshot labels changed: %+v", status)
			}
			// Collect while the backend is blocked, after the final Agent method
			// call, to exercise the owner's explicit lifetime boundary.
			runtime.GC()
			close(release)
			result, err := h.Wait(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if result.Correlation != correlation || result.Cost.Correlation != correlation || result.AgentID != status.AgentID {
				t.Fatalf("outcome labels changed: %+v", result)
			}
			mu.Lock()
			for _, event := range events {
				if event.Correlation != correlation || event.AgentID != status.AgentID || event.TaskID != result.TaskID {
					t.Errorf("event labels changed: %+v", event)
				}
			}
			if len(events) != 4 {
				t.Errorf("events: %+v", events)
			}
			mu.Unlock()
			rows := ledger.Entries()
			if len(rows) != 1 || rows[0].Correlation != correlation {
				t.Fatalf("ledger labels changed: %+v", rows)
			}
			if err := ledger.Close(); err != nil {
				t.Fatal(err)
			}
			restored, err := OpenLedger(path)
			if err != nil {
				t.Fatal(err)
			}
			defer restored.Close()
			if got := restored.Entries(); !reflect.DeepEqual(rows, got) {
				t.Fatalf("reloaded labels changed: %+v", got)
			}
			if got := restored.SummaryFor(SpendingFilter{Correlation: correlation, AgentID: status.AgentID}); got.Tasks != 1 {
				t.Fatalf("original labels miss persisted row: %+v", got)
			}
		})
	}
}
