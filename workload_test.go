package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"
)

func workloadTeam(t *testing.T, options Options) (*Orchestrator, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	team, err := New(options)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// Cancel before waiting for cleanup, including failed assertions that
		// leave a fixture waiting for an unreleased test barrier.
		cancel()
		done := make(chan error, 1)
		go func() { done <- team.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("workload fixture cleanup did not finish")
		}
	})
	return team, ctx
}

func workloadReceive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatal("workload fixture deadline", ctx.Err())
		var zero T
		return zero
	}
}

func workloadEventually(t *testing.T, ctx context.Context, predicate func() bool) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !predicate() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("workload state deadline", ctx.Err())
		}
	}
}

func workloadAgent(t *testing.T, team *Orchestrator, ctx context.Context, name string) *Agent {
	t.Helper()
	a, err := team.Start(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func workloadMessage(t *testing.T, a *Agent, ctx context.Context, prompt string) *TaskHandle {
	t.Helper()
	h, err := a.Message(ctx, prompt)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestQueueCapacityAcceptanceCancellationAndFIFO(t *testing.T) {
	entered := make(chan string, 4)
	release := make(chan struct{})
	team, ctx := workloadTeam(t, Options{QueueCapacity: 2, Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			select {
			case entered <- r.Prompt:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
			if r.Prompt == "first" {
				select {
				case <-release:
				case <-ctx.Done():
					return Response{}, ctx.Err()
				}
			}
			return Response{Text: r.Prompt, Accounting: testAccounting()}, nil
		})})
	a := workloadAgent(t, team, ctx, "a")
	first := workloadMessage(t, a, ctx, "first")
	if got := workloadReceive(t, ctx, entered); got != "first" {
		t.Fatal(got)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	canceled := workloadMessage(t, a, cancelCtx, "canceled")
	last := workloadMessage(t, a, ctx, "last")
	if h, err := a.Message(ctx, "rejected"); h != nil || !errors.Is(err, ErrQueueFull) {
		t.Fatal("saturated queue accepted work", h, err)
	}
	cancel()
	// Canceled accepted entries retain their capacity until FIFO processing;
	// freeing it while retaining the entry would allow an unbounded backlog.
	if h, err := a.Message(ctx, "also rejected"); h != nil || !errors.Is(err, ErrQueueFull) {
		t.Fatal(h, err)
	}
	if s := a.Status(); s.Queued != 2 || s.Running != 1 || s.Finalizing != 0 {
		t.Fatalf("status: %+v", s)
	}
	if len(team.Ledger().Entries()) != 0 {
		t.Fatal("unfinished or rejected work acquired ledger rows")
	}
	close(release)
	if r, err := first.Wait(ctx); err != nil || r.Text != "first" {
		t.Fatal(r, err)
	}
	if r, err := canceled.Wait(ctx); !errors.Is(err, context.Canceled) || r.Cost.Status != "cancelled" {
		t.Fatal(r, err)
	}
	if r, err := last.Wait(ctx); err != nil || r.Text != "last" {
		t.Fatal(r, err)
	}
	if got := workloadReceive(t, ctx, entered); got != "last" {
		t.Fatal("canceled queued message reached backend", got)
	}
	if len(entered) != 0 {
		t.Fatal("rejected message reached backend")
	}
	if err := a.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("barrier omitted accepted cancellation", err)
	}
	if got := a.Results(); len(got) != 3 || got[0].Result.Text != "first" || got[1].Result.Cost.Status != "cancelled" || got[2].Result.Text != "last" {
		t.Fatalf("submission-order outcomes: %+v", got)
	}
	if r, err := workloadMessage(t, a, ctx, "next").Wait(ctx); err != nil || r.Text != "next" {
		t.Fatal("capacity did not recover", r, err)
	}
	if s := a.Status(); s.QueueStatus != (QueueStatus{}) || len(team.Ledger().Entries()) != 4 {
		t.Fatal("unfinished counts or rejected rows", s, team.Ledger().Entries())
	}
}

func TestQueueCapacityConcurrentSubmissions(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var executed []string // Read only after every accepted handle completes.
	team, ctx := workloadTeam(t, Options{QueueCapacity: 8, Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			executed = append(executed, r.Prompt)
			if r.Prompt == "first" {
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return Response{}, ctx.Err()
				}
			}
			return Response{Text: r.Prompt}, nil
		})})
	a := workloadAgent(t, team, ctx, "a")
	first := workloadMessage(t, a, ctx, "first")
	workloadReceive(t, ctx, entered)
	type submission struct {
		h   *TaskHandle
		err error
	}
	start := make(chan struct{})
	submitted := make(chan submission, 32)
	for i := 0; i < cap(submitted); i++ {
		go func(i int) {
			select {
			case <-start:
			case <-ctx.Done():
				submitted <- submission{err: ctx.Err()}
				return
			}
			h, err := a.Message(ctx, fmt.Sprint(i))
			submitted <- submission{h, err}
		}(i)
	}
	close(start)
	handles := []*TaskHandle{first}
	rejected := 0
	for i := 0; i < cap(submitted); i++ {
		s := workloadReceive(t, ctx, submitted)
		if s.err == nil {
			handles = append(handles, s.h)
		} else if errors.Is(s.err, ErrQueueFull) && s.h == nil {
			rejected++
		} else {
			t.Fatal(s.err)
		}
	}
	if len(handles) != 9 || rejected != 24 || a.Status().Queued != 8 {
		t.Fatal("capacity overshot or acceptance lost", len(handles), rejected, a.Status())
	}
	close(release)
	for _, h := range handles {
		if _, err := h.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var outcomes []string
	for _, outcome := range a.Results() {
		outcomes = append(outcomes, outcome.Result.Text)
	}
	if !reflect.DeepEqual(executed, outcomes) || len(team.Ledger().Entries()) != len(handles) {
		t.Fatal("FIFO/accepted accounting mismatch", executed, outcomes)
	}
}

func TestProviderConcurrencyDoesNotReserveGlobalCapacity(t *testing.T) {
	entered := make(chan string, 8)
	releases := map[string]chan struct{}{}
	for _, name := range []string{"a1", "a2", "b1", "b2", "g"} {
		releases[name] = make(chan struct{})
	}
	var mu sync.Mutex
	active := map[Provider]int{}
	peak, total := 0, 0
	limits := map[Provider]int{Codex: 1, Claude: 1}
	team, ctx := workloadTeam(t, Options{Concurrency: 2, ProviderConcurrency: limits, QueueCapacity: 1,
		Agents: map[string]AgentConfig{"a": {Provider: Codex}, "b": {Provider: Claude}, "g": {Provider: Antigravity}},
		Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			mu.Lock()
			active[r.Agent.Provider]++
			total++
			if total > peak {
				peak = total
			}
			if total > 2 || (r.Agent.Provider != Antigravity && active[r.Agent.Provider] > 1) {
				t.Errorf("concurrency limit exceeded: %d %+v", total, active)
			}
			mu.Unlock()
			defer func() { mu.Lock(); total--; active[r.Agent.Provider]--; mu.Unlock() }()
			select {
			case entered <- r.Prompt:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
			select {
			case <-releases[r.Prompt]:
				return Response{Text: r.Prompt}, nil
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		})})
	// The configured map is a snapshot, not live caller-owned admission state.
	limits[Codex] = 10
	a1, a2 := workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")
	b1, b2 := workloadAgent(t, team, ctx, "b"), workloadAgent(t, team, ctx, "b")
	g := workloadAgent(t, team, ctx, "g")
	// Task handles do not retain Agent ownership; keep the fixture agents alive
	// until every accepted task has completed.
	defer runtime.KeepAlive([]*Agent{a1, a2, b1, b2, g})
	first := workloadMessage(t, a1, ctx, "a1")
	if got := workloadReceive(t, ctx, entered); got != "a1" {
		t.Fatal(got)
	}
	second := workloadMessage(t, a2, ctx, "a2")
	// Verify the provider-blocked head is already waiting before starting
	// another provider. A global-first implementation would hoard slot two.
	workloadEventually(t, ctx, func() bool {
		team.work.mu.Lock()
		defer team.work.mu.Unlock()
		return len(team.work.waiters) == 1
	})
	third := workloadMessage(t, b1, ctx, "b1")
	if got := workloadReceive(t, ctx, entered); got != "b1" {
		t.Fatal("provider-blocked work held global capacity", got)
	}
	fourth := workloadMessage(t, b2, ctx, "b2")
	workloadEventually(t, ctx, func() bool {
		team.work.mu.Lock()
		defer team.work.mu.Unlock()
		return len(team.work.waiters) == 2
	})
	fifth := workloadMessage(t, g, ctx, "g")
	workloadEventually(t, ctx, func() bool { return team.Status().Queued == 3 })
	if s := team.Status(); s.Running != 2 || s.Providers[Codex].Queued != 1 || s.Providers[Claude].Queued != 1 {
		t.Fatal(s)
	}
	close(releases["a1"])
	if got := workloadReceive(t, ctx, entered); got != "a2" {
		t.Fatal("older eligible waiter bypassed", got)
	}
	close(releases["b1"])
	if got := workloadReceive(t, ctx, entered); got != "b2" {
		t.Fatal("older eligible waiter bypassed", got)
	}
	close(releases["a2"])
	if got := workloadReceive(t, ctx, entered); got != "g" {
		t.Fatal(got)
	}
	close(releases["b2"])
	close(releases["g"])
	for _, h := range []*TaskHandle{first, second, third, fourth, fifth} {
		if _, err := h.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if peak != 2 || total != 0 || team.Status().QueueStatus != (QueueStatus{}) {
		t.Fatal(peak, total, team.Status())
	}
}

func TestAdmissionCancellationAndCloseDrainAcceptedWork(t *testing.T) {
	entered := make(chan struct{}, 1)
	team, ctx := workloadTeam(t, Options{Concurrency: 2, ProviderConcurrency: map[Provider]int{Codex: 1}, QueueCapacity: 2,
		Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
			select {
			case entered <- struct{}{}:
			case <-ctx.Done():
			}
			<-ctx.Done()
			return Response{Accounting: testAccounting()}, ctx.Err()
		})})
	a, b := workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")
	running := workloadMessage(t, a, ctx, "running")
	workloadReceive(t, ctx, entered)
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	waiting := workloadMessage(t, b, cancelCtx, "waiting")
	workloadEventually(t, ctx, func() bool {
		team.work.mu.Lock()
		defer team.work.mu.Unlock()
		return len(team.work.waiters) == 1
	})
	cancel()
	if r, err := waiting.Wait(ctx); !errors.Is(err, context.Canceled) || r.Cost.EstimatedUSD != nil {
		t.Fatal("canceled admission ran or lost outcome", r, err)
	}
	if b.Status().QueueStatus != (QueueStatus{}) {
		t.Fatal("canceled admission retained capacity", b.Status())
	}
	// The provider-blocked instance gets its entire own pending capacity.
	h1 := workloadMessage(t, b, ctx, "pending one")
	h2 := workloadMessage(t, b, ctx, "pending two")
	if h, err := b.Message(ctx, "full"); h != nil || !errors.Is(err, ErrQueueFull) {
		t.Fatal(h, err)
	}
	done := make(chan error, 1)
	go func() { done <- team.Close() }()
	if err := workloadReceive(t, ctx, done); err != nil {
		t.Fatal(err)
	}
	for _, h := range []*TaskHandle{running, h1, h2} {
		if r, err := h.Wait(ctx); !errors.Is(err, context.Canceled) || r.Cost.Status != "cancelled" {
			t.Fatal(r, err)
		}
	}
	if len(entered) != 0 || len(team.Ledger().Entries()) != 4 {
		t.Fatal("queued backend run or duplicate/missing accounting", len(entered), len(team.Ledger().Entries()))
	}
	if s := team.Status(); s.QueueStatus != (QueueStatus{}) || len(s.Agents) != 0 {
		t.Fatal("released instances retained in workload", s)
	}
	if s := b.Status(); !s.Closed || s.QueueStatus != (QueueStatus{}) {
		t.Fatal("closed agent status unavailable", s)
	}
	if h, err := b.Message(ctx, "closed"); h != nil || !errors.Is(err, ErrClosed) {
		t.Fatal(h, err)
	}
}

func TestWorkloadFinalizingAndSnapshotIsolation(t *testing.T) {
	finalizing := make(chan struct{}, 1)
	release := make(chan struct{})
	callbackCtx, callbackCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer callbackCancel()
	team, ctx := workloadTeam(t, Options{Concurrency: 1, QueueCapacity: 1, Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{Text: "done"}, nil }),
		OnEvent: func(e Event) {
			if e.Type == "task.completed" {
				select {
				case finalizing <- struct{}{}:
				case <-callbackCtx.Done():
				}
				select {
				case <-release:
				case <-callbackCtx.Done():
				}
			}
		}})
	// Callback cancellation must precede team cleanup on an assertion failure.
	t.Cleanup(callbackCancel)
	a := workloadAgent(t, team, ctx, "a")
	h := workloadMessage(t, a, ctx, "work")
	workloadReceive(t, ctx, finalizing)
	s := team.Status()
	if s.QueueStatus != (QueueStatus{Finalizing: 1}) || len(s.Agents) != 1 || s.Providers[Codex] != s.QueueStatus || s.Agents[0].QueueStatus != s.QueueStatus {
		t.Fatal("snapshot phases disagree", s)
	}
	s.Agents[0].Queued = -100
	s.Providers[Codex] = QueueStatus{Running: -100}
	if a.Status().Finalizing != 1 || team.Status().Providers[Codex].Finalizing != 1 {
		t.Fatal("snapshot aliases internal state")
	}
	close(release)
	if _, err := h.Wait(ctx); err != nil || a.Status().QueueStatus != (QueueStatus{}) {
		t.Fatal(err, a.Status())
	}
}

func TestWorkloadSnapshotDuringConcurrentTransitions(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	team, ctx := workloadTeam(t, Options{Concurrency: 2, ProviderConcurrency: map[Provider]int{Codex: 1},
		Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
			select {
			case entered <- struct{}{}:
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
			select {
			case <-release:
				return Response{}, nil
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		})})
	instances := []*Agent{workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")}
	done := make(chan error, len(instances))
	for _, a := range instances {
		go func(a *Agent) {
			for i := 0; i < 40; i++ {
				h, err := a.Message(ctx, "work")
				if err == nil {
					_, err = h.Wait(ctx)
				}
				if err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}(a)
	}
	for i := 0; i < 80; i++ {
		// Each snapshot overlaps a real admitted turn and possible submission
		// or finalization by the other independent instance.
		workloadReceive(t, ctx, entered)
		s := team.Status()
		var sum QueueStatus
		for _, row := range s.Agents {
			if row.Queued < 0 || row.Running < 0 || row.Finalizing < 0 {
				t.Fatal("negative snapshot", s)
			}
			addQueueStatus(&sum, row.QueueStatus)
		}
		if sum != s.QueueStatus || s.Providers[Codex] != sum || s.Running > 1 {
			t.Fatal("snapshot is not one coherent instant", s)
		}
		s.Providers[Codex] = QueueStatus{Queued: -1}
		if len(s.Agents) > 0 {
			s.Agents[0].Agent = "mutated"
		}
		select {
		case release <- struct{}{}:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for range instances {
		if err := workloadReceive(t, ctx, done); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWorkloadValidationFailureReleasesSlots(t *testing.T) {
	team, ctx := workloadTeam(t, Options{Concurrency: 1, ProviderConcurrency: map[Provider]int{Codex: 1}, QueueCapacity: 1,
		Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex, OutputSchema: countOutputSchema()}},
		Backend: backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
			data := json.RawMessage(`{"count":1}`)
			if r.Prompt == "invalid" {
				data = json.RawMessage(`{"count":0}`)
			}
			return Response{Text: r.Prompt, Structured: data, Accounting: testAccounting()}, nil
		})})
	a := workloadAgent(t, team, ctx, "a")
	if r, err := workloadMessage(t, a, ctx, "invalid").Wait(ctx); !errors.Is(err, ErrInvalidStructuredOutput) || r.Cost.EstimatedUSD == nil {
		t.Fatal("validation failure lost accounting", r, err)
	}
	if r, err := workloadMessage(t, a, ctx, "valid").Wait(ctx); err != nil || r.Text != "valid" || a.Status().QueueStatus != (QueueStatus{}) {
		t.Fatal("validation failure retained permit or queue capacity", r, err)
	}
}

func TestQueueSaturationThroughRunAndParallel(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	team, ctx := workloadTeam(t, Options{QueueCapacity: 1,
		Agents: map[string]AgentConfig{"a": {Provider: Codex}, "b": {Provider: Claude}},
		Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			if r.Prompt == "running" {
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return Response{}, ctx.Err()
				}
			}
			return Response{Text: r.Prompt}, nil
		})})
	done := make(chan error, 2)
	go func() { _, err := team.Run(ctx, "a", "running"); done <- err }()
	workloadReceive(t, ctx, entered)
	go func() { _, err := team.Run(ctx, "a", "queued"); done <- err }()
	workloadEventually(t, ctx, func() bool { return team.Status().Queued == 1 })
	if r, err := team.Run(ctx, "a", "rejected run"); !errors.Is(err, ErrQueueFull) || r.TaskID != "" {
		t.Fatal("Run accepted saturated message", r, err)
	}
	outcomes := team.Parallel(ctx, Task{Agent: "a", Prompt: "rejected parallel"}, Task{Agent: "b", Prompt: "sibling"})
	if len(outcomes) != 2 || !errors.Is(outcomes[0].Err, ErrQueueFull) || outcomes[0].Result.TaskID != "" || outcomes[1].Err != nil || outcomes[1].Result.Text != "sibling" {
		t.Fatal("Parallel lost rejection/input-order/sibling semantics", outcomes)
	}
	close(release)
	for i := 0; i < 2; i++ {
		if err := workloadReceive(t, ctx, done); err != nil {
			t.Fatal(err)
		}
	}
	if len(team.Ledger().Entries()) != 3 {
		t.Fatal("wrapper rejections acquired ledger rows", team.Ledger().Entries())
	}
}

func TestAdmissionGrantRacingCancellationReleasesCapacity(t *testing.T) {
	entered := make(chan struct{}, 1)
	holds := make(chan chan struct{}, 1)
	team, ctx := workloadTeam(t, Options{Concurrency: 2, ProviderConcurrency: map[Provider]int{Codex: 1},
		Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			if r.Prompt == "holder" {
				var release chan struct{}
				select {
				case release = <-holds:
				case <-ctx.Done():
					return Response{}, ctx.Err()
				}
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
					return Response{}, ctx.Err()
				}
			}
			return Response{Text: r.Prompt}, ctx.Err()
		})})
	a, b := workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")
	for i := 0; i < 24; i++ {
		release := make(chan struct{})
		holds <- release
		holder := workloadMessage(t, a, ctx, "holder")
		workloadReceive(t, ctx, entered)
		raceCtx, cancel := context.WithCancel(ctx)
		racing := workloadMessage(t, b, raceCtx, "racing")
		workloadEventually(t, ctx, func() bool {
			team.work.mu.Lock()
			defer team.work.mu.Unlock()
			return len(team.work.waiters) == 1
		})
		start := make(chan struct{})
		done := make(chan struct{}, 2)
		go func() { <-start; close(release); done <- struct{}{} }()
		go func() { <-start; cancel(); done <- struct{}{} }()
		close(start)
		for j := 0; j < 2; j++ {
			workloadReceive(t, ctx, done)
		}
		if _, err := holder.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := racing.Wait(ctx); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if r, err := workloadMessage(t, a, ctx, "survivor").Wait(ctx); err != nil || r.Text != "survivor" {
			t.Fatal("racing cancellation lost capacity", r, err)
		}
		if s := team.Status(); s.QueueStatus != (QueueStatus{}) {
			t.Fatal("racing cancellation left an admitted or pending task", s)
		}
	}
	if len(team.Ledger().Entries()) != 72 {
		t.Fatal("racing cancellation duplicated or lost accepted tasks")
	}
}

func TestWorkloadOptionsAndDefaultQueue(t *testing.T) {
	backend := backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil })
	for _, options := range []Options{
		{QueueCapacity: -1},
		{ProviderConcurrency: map[Provider]int{Codex: 0}},
		{ProviderConcurrency: map[Provider]int{Claude: -1}},
		{ProviderConcurrency: map[Provider]int{"unknown": 1}},
	} {
		options.Backend = backend
		options.Agents = map[string]AgentConfig{"a": {Provider: Codex}}
		if team, err := New(options); err == nil {
			_ = team.Close()
			t.Fatal("invalid workload options accepted", options)
		}
	}
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	team, ctx := workloadTeam(t, Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
				return Response{}, nil
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		})})
	a := workloadAgent(t, team, ctx, "a")
	workloadMessage(t, a, ctx, "running")
	workloadReceive(t, ctx, entered)
	for i := 0; i < 50; i++ {
		workloadMessage(t, a, ctx, "queued")
	}
	if a.Status().Queued != 50 || team.work.concurrency != 4 || len(team.work.providerLimits) != 0 {
		t.Fatal("unset workload defaults changed", a.Status())
	}
	close(release)
	if err := a.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}
