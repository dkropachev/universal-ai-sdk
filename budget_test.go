package agents

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func budgetLimit(limit, reserve float64) SpendingLimit {
	return SpendingLimit{LimitUSD: limit, ReservationUSD: reserve, Valuation: ReportedValuation, UnknownCost: DenyUnknownCost}
}

func budgetRead(t *testing.T, team *Orchestrator, name string) SpendingEligibility {
	t.Helper()
	s, err := team.SpendingEligibility(name)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func budgetReported(value float64) Response {
	return Response{Accounting: &NativeAccounting{Provider: Codex, ReportedUSD: USD(value)}}
}

func TestSpendingConcurrentRunAndNamedReservations(t *testing.T) {
	for _, scope := range []string{"run", "name", "both"} {
		t.Run(scope, func(t *testing.T) {
			limit := budgetLimit(1, 1)
			limits := &SpendingLimits{}
			if scope != "name" {
				limits.Run = &limit
			}
			if scope != "run" {
				limits.Agents = map[string]SpendingLimit{"a": limit}
			}
			entered, release := make(chan string, 24), make(chan struct{})
			var calls atomic.Int32
			team, ctx := workloadTeam(t, Options{Concurrency: 24, SpendingLimits: limits,
				Agents: map[string]AgentConfig{"a": {Provider: Codex}},
				Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
					calls.Add(1)
					entered <- r.AgentID
					select {
					case <-release:
						return budgetReported(1), nil
					case <-ctx.Done():
						return Response{}, ctx.Err()
					}
				})})
			start, outcomes := make(chan struct{}), make(chan Outcome, 24)
			for i := 0; i < cap(outcomes); i++ {
				a := workloadAgent(t, team, ctx, "a")
				go func() {
					defer runtime.KeepAlive(a) // Handles do not own their Agent.
					select {
					case <-start:
					case <-ctx.Done():
						outcomes <- Outcome{Err: ctx.Err()}
						return
					}
					h, err := a.Message(ctx, "compete")
					var result Result
					if err == nil {
						result, err = h.Wait(ctx)
					}
					outcomes <- Outcome{Result: result, Err: err}
				}()
			}
			close(start)
			workloadReceive(t, ctx, entered)
			seen := map[string]bool{}
			for i := 0; i < cap(outcomes)-1; i++ {
				o := workloadReceive(t, ctx, outcomes)
				var category *Error
				if !errors.Is(o.Err, ErrBudgetExhausted) || !errors.As(o.Err, &category) || category.Operation != "spending_admission" || o.Result.Cost.Status != "budget_denied" || o.Result.TaskID == "" {
					t.Fatal("accepted competitor did not get a typed denial", o)
				}
				if seen[o.Result.TaskID] {
					t.Fatal("duplicate task outcome")
				}
				seen[o.Result.TaskID] = true
				closeEnough(t, o.Result.Cost.EstimatedUSD, 0)
				closeEnough(t, o.Result.Cost.ReportedUSD, 0)
			}
			s := budgetRead(t, team, "a")
			if s.Eligible || s.Reason != ErrBudgetExhausted || calls.Load() != 1 || team.Status().Running != 1 {
				t.Fatal("same allowance spent independently", s, calls.Load(), team.Status())
			}
			for _, row := range []*SpendingAllowance{s.Run, s.NamedAgent} {
				if row != nil && (row.ReservedUSD != 1 || row.KnownSpentUSD != 0 || row.UnknownTasks != 0) {
					t.Fatal("reservation or denial poisoned valuation", row)
				}
			}
			close(release)
			if o := workloadReceive(t, ctx, outcomes); o.Err != nil {
				t.Fatal(o.Err)
			}
			if calls.Load() != 1 || len(team.Ledger().Entries()) != cap(outcomes) || team.Status().QueueStatus != (QueueStatus{}) {
				t.Fatal("admission lost accepted work or permits")
			}
		})
	}
}

func TestSpendingJointScopeRollbackAndStableName(t *testing.T) {
	var calls atomic.Int32
	run := budgetLimit(1, 1)
	team, ctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &run, Agents: map[string]SpendingLimit{"a": budgetLimit(.5, 1)}},
		Agents: map[string]AgentConfig{"a": {Provider: Codex}, "b": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
			calls.Add(1)
			return budgetReported(1), nil
		})})
	if _, err := team.Run(ctx, "a", "denied"); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatal(err)
	}
	if s := budgetRead(t, team, "b"); !s.Eligible || s.Run.AvailableUSD != 1 || s.Run.ReservedUSD != 0 {
		t.Fatal("failed named reservation retained run allowance", s)
	}
	first := workloadAgent(t, team, ctx, "b")
	if _, err := workloadMessage(t, first, ctx, "spend").Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	replacement := workloadAgent(t, team, ctx, "b")
	defer runtime.KeepAlive(replacement)
	if _, err := workloadMessage(t, replacement, ctx, "replacement").Wait(ctx); !errors.Is(err, ErrBudgetExhausted) || calls.Load() != 1 {
		t.Fatal("replacement reset run allowance", err)
	}
	// Named limits outlive independent instances even without a run limit.
	named, nctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Agents: map[string]SpendingLimit{"a": budgetLimit(1, 1)}},
		Agents:  map[string]AgentConfig{"a": {Provider: Codex}, "b": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return budgetReported(1), nil })})
	a := workloadAgent(t, named, nctx, "a")
	if _, err := workloadMessage(t, a, nctx, "spend").Wait(nctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	namedReplacement := workloadAgent(t, named, nctx, "a")
	defer runtime.KeepAlive(namedReplacement)
	if _, err := workloadMessage(t, namedReplacement, nctx, "new id").Wait(nctx); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatal("new native identity reset name allowance", err)
	}
	if _, err := named.Run(nctx, "b", "independent name"); err != nil {
		t.Fatal("named exhaustion blocked unrelated work", err)
	}
}

func TestSpendingSettlesBeforeReleasedPermitsAndSlowRecord(t *testing.T) {
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var calls atomic.Int32
	limit := budgetLimit(1, 1)
	team, ctx := workloadTeam(t, Options{Concurrency: 1, SpendingLimits: &SpendingLimits{Run: &limit},
		Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
			calls.Add(1)
			entered <- struct{}{}
			select {
			case <-release:
				return budgetReported(1), nil
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		})})
	a, b := workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")
	defer runtime.KeepAlive(a)
	defer runtime.KeepAlive(b)
	h := workloadMessage(t, a, ctx, "first")
	workloadReceive(t, ctx, entered)
	// Block Record, including in-memory append, without holding admission state.
	team.ledger.mu.Lock()
	var unlock sync.Once
	t.Cleanup(func() { unlock.Do(team.ledger.mu.Unlock) })
	close(release)
	workloadEventually(t, ctx, func() bool { return a.Status().Finalizing == 1 })
	s := budgetRead(t, team, "a")
	if s.Eligible || s.Run.ReservedUSD != 0 || s.Run.KnownSpentUSD != 1 || team.Status().Running != 0 {
		t.Fatal("released permit before settling reservation", s, team.Status())
	}
	second := workloadMessage(t, b, ctx, "next")
	workloadEventually(t, ctx, func() bool { return b.Status().Finalizing == 1 })
	if calls.Load() != 1 {
		t.Fatal("successor admitted from stale ledger")
	}
	unlock.Do(team.ledger.mu.Unlock)
	if _, err := h.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Wait(ctx); !errors.Is(err, ErrBudgetExhausted) || len(team.Ledger().Entries()) != 2 {
		t.Fatal(err)
	}
}

func TestSpendingUnknownPoliciesPreservePartialValues(t *testing.T) {
	partial := &NativeAccounting{Provider: Codex, Model: "test", Usage: json.RawMessage(`{"input_tokens":1000000,"cached_input_tokens":0,"cache_write_input_tokens":0}`)}
	for _, policy := range []UnknownCostPolicy{DenyUnknownCost, ReserveUnknownCost} {
		t.Run(string(policy), func(t *testing.T) {
			limit := SpendingLimit{LimitUSD: 3, ReservationUSD: 1, Valuation: EstimatedValuation, UnknownCost: policy}
			team, ctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &limit}, Prices: PriceBook{Codex: {"test": {Input: .25, Output: 1}}},
				Agents: map[string]AgentConfig{"a": {Provider: Codex, Billing: Subscription}},
				Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
					return Response{Accounting: partial}, nil
				})})
			if _, err := team.Run(ctx, "a", "partial"); err != nil {
				t.Fatal(err)
			}
			s := budgetRead(t, team, "a")
			if s.Run.SpentUSD != nil || s.Run.KnownSpentUSD != .25 || s.Run.UnknownTasks != 1 || s.Run.ReservedUSD != 0 {
				t.Fatal("unknown coerced to a total or partial value lost", s)
			}
			if policy == DenyUnknownCost {
				if s.Eligible || s.Reason != ErrBudgetUnknownCost {
					t.Fatal(s)
				}
				if _, err := team.Run(ctx, "a", "denied"); !errors.Is(err, ErrBudgetUnknownCost) {
					t.Fatal(err)
				}
				if budgetRead(t, team, "a").Run.UnknownTasks != 1 {
					t.Fatal("denied work counted as unknown incurred spending")
				}
			} else {
				if !s.Eligible || s.Run.RetainedUSD != .75 || s.Run.AvailableUSD != 2 {
					t.Fatal("reservation double-counted partial spending", s)
				}
				for i := 0; i < 2; i++ {
					if _, err := team.Run(ctx, "a", "unknown"); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := team.Run(ctx, "a", "exhausted"); !errors.Is(err, ErrBudgetExhausted) {
					t.Fatal(err)
				}
			}
			// Snapshots are detached, and repeated reads do not reserve allowance.
			before := budgetRead(t, team, "a")
			for i := 0; i < 3; i++ {
				if !reflect.DeepEqual(before, budgetRead(t, team, "a")) {
					t.Fatal("eligibility read mutated admission")
				}
			}
			before.Run.KnownSpentUSD = 999
			if budgetRead(t, team, "a").Run.KnownSpentUSD == 999 {
				t.Fatal("snapshot aliases policy")
			}
		})
	}
}

func TestSpendingEstimatedAndReportedValuesAreIndependent(t *testing.T) {
	for _, fixture := range []struct {
		name      string
		valuation SpendingValuation
		response  Response
		prices    PriceBook
		known     float64
		unknown   bool
	}{
		{"reported without tokens", ReportedValuation, budgetReported(.25), nil, .25, false},
		{"estimated without tariffs", EstimatedValuation, budgetReported(.25), nil, 0, true},
		{"estimated without reported", EstimatedValuation, Response{Accounting: testAccounting()}, testPrices(), .000387, false},
		{"reported without reported", ReportedValuation, Response{Accounting: testAccounting()}, testPrices(), 0, true},
		{"missing usage", EstimatedValuation, Response{}, testPrices(), 0, true},
		{"wrong provider", EstimatedValuation, Response{Accounting: &NativeAccounting{Provider: Claude, ReportedUSD: USD(1)}}, testPrices(), 0, true},
		{"overflowed estimate", EstimatedValuation, Response{Accounting: testAccounting()}, PriceBook{Codex: {"test": {Input: math.MaxFloat64, Output: 1}}}, 0, true},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			limit := budgetLimit(2, 1)
			limit.Valuation = fixture.valuation
			team, ctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &limit}, Prices: fixture.prices,
				Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return fixture.response, nil })})
			if _, err := team.Run(ctx, "a", "value"); err != nil {
				t.Fatal(err)
			}
			s := budgetRead(t, team, "a").Run
			if (s.SpentUSD == nil) != fixture.unknown || math.Abs(s.KnownSpentUSD-fixture.known) > 1e-12 {
				t.Fatal(s)
			}
		})
	}
}

func TestSpendingCancellationBeforeAndAfterModelWork(t *testing.T) {
	limit := budgetLimit(2, 1)
	var calls atomic.Int32
	var cancelStarted context.CancelFunc
	team, ctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &limit},
		Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		OnEvent: func(e Event) {
			if e.Type == "task.started" && cancelStarted != nil {
				cancelStarted()
			}
		}, Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
			calls.Add(1)
			return budgetReported(1), nil
		})})
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := team.Run(canceled, "a", "already canceled"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	startedCtx, startCancel := context.WithCancel(ctx)
	defer startCancel()
	cancelStarted = startCancel
	if _, err := team.Run(startedCtx, "a", "canceled in started callback"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// Calls are sequential and Wait includes terminal callback completion.
	cancelStarted = nil
	if s := budgetRead(t, team, "a"); !s.Eligible || s.Run.UnknownTasks != 0 || s.Run.KnownSpentUSD != 0 || s.Run.ReservedUSD != 0 || calls.Load() != 0 {
		t.Fatal("no-call cancellation leaked or invented spending", s)
	}
	if _, err := team.Run(ctx, "a", "survivor"); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 || len(team.Ledger().Entries()) != 3 {
		t.Fatal("cancellation lost accounting or invoked backend")
	}

	entered := make(chan struct{}, 1)
	partial, pctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &limit},
		Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Backend: backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
			entered <- struct{}{}
			<-ctx.Done()
			return budgetReported(.75), ctx.Err()
		})})
	a := workloadAgent(t, partial, pctx, "a")
	messageCtx, messageCancel := context.WithCancel(pctx)
	defer messageCancel()
	h := workloadMessage(t, a, messageCtx, "running")
	workloadReceive(t, pctx, entered)
	messageCancel()
	if _, err := h.Wait(pctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		_, _ = h.Wait(pctx)
		_ = a.Results()
	}
	if s := budgetRead(t, partial, "a").Run; s.KnownSpentUSD != .75 || s.ReservedUSD != 0 || len(partial.Ledger().Entries()) != 1 {
		t.Fatal("partial cancellation lost or duplicated spend", s)
	}
}

func TestSpendingBackendAndSchemaFailuresStillSettle(t *testing.T) {
	for _, schema := range []bool{false, true} {
		t.Run(map[bool]string{false: "backend", true: "schema"}[schema], func(t *testing.T) {
			limit := budgetLimit(1, 1)
			config := AgentConfig{Provider: Codex}
			if schema {
				config.OutputSchema = map[string]any{"type": "object", "required": []string{"ok"}}
			}
			team, ctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &limit}, Agents: map[string]AgentConfig{"a": config},
				Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
					r := budgetReported(1)
					if schema {
						r.Structured = json.RawMessage(`{}`)
						return r, nil
					}
					return r, ErrBudgetExhausted // Backend error is still incurred work.
				})})
			if r, err := team.Run(ctx, "a", "fails"); err == nil || r.Cost.Status != "failed" {
				t.Fatal("expected execution failure")
			}
			if _, err := team.Run(ctx, "a", "denied"); !errors.Is(err, ErrBudgetExhausted) {
				t.Fatal("failed task restored spent allowance", err)
			}
			if s := budgetRead(t, team, "a").Run; s.KnownSpentUSD != 1 || s.ReservedUSD != 0 || s.UnknownTasks != 0 {
				t.Fatal(s)
			}
		})
	}
}

func TestSpendingPersistenceFailureAndRunFiltering(t *testing.T) {
	path := filepath.Join(t.TempDir(), "costs.jsonl")
	ledger, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	if err := ledger.Record(Spending{TaskID: "old", RunID: "prior-run", Agent: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	ledger, err = OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	limit := budgetLimit(1, 1)
	team, ctx := workloadTeam(t, Options{Ledger: ledger, SpendingLimits: &SpendingLimits{Run: &limit}, Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return budgetReported(1), nil })})
	if s := budgetRead(t, team, "a"); !s.Eligible || s.Run.UnknownTasks != 0 {
		t.Fatal("old unknown run contaminated budget", s)
	}
	if err := ledger.file.Close(); err != nil {
		t.Fatal(err)
	}
	if r, err := team.Run(ctx, "a", "record fails"); err == nil || r.Cost.ReportedUSD == nil {
		t.Fatal("persistence failure hid model valuation", r, err)
	}
	if _, err := team.Run(ctx, "a", "denied"); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatal("disk failure restored allowance", err)
	}
	summary := ledger.SummaryFor(SpendingFilter{RunID: team.RunID()})
	if summary.Tasks != 2 || summary.UnknownReportedTasks != 0 || *summary.ReportedUSD != 1 || len(ledger.Entries()) != 3 {
		t.Fatal(summary, ledger.Entries())
	}
}

func TestSpendingBoundaryPrecisionOvershootAndConfiguration(t *testing.T) {
	limit := budgetLimit(.3, .1)
	team, ctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &limit}, Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return budgetReported(.1), nil })})
	limit.LimitUSD = 999 // New snapshots caller configuration.
	for i := 0; i < 3; i++ {
		if _, err := team.Run(ctx, "a", "decimal boundary"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := team.Run(ctx, "a", "exhausted"); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatal(err)
	}
	closeEnough(t, budgetRead(t, team, "a").Run.SpentUSD, .3)
	for _, invalid := range []SpendingLimit{
		{LimitUSD: 1, ReservationUSD: 1},
		{LimitUSD: 1, ReservationUSD: 1, Valuation: ReportedValuation},
		budgetLimit(-1, 1), budgetLimit(math.NaN(), 1), budgetLimit(1, math.Inf(1)), budgetLimit(1, 0), budgetLimit(1, 1e-14),
	} {
		if team, err := New(Options{SpendingLimits: &SpendingLimits{Run: &invalid}, Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
			t.Error("invalid policy ran")
			return Response{}, nil
		})}); err == nil {
			_ = team.Close()
			t.Fatal("invalid spending policy accepted", invalid)
		}
	}
	if _, err := team.SpendingEligibility("absent"); err == nil {
		t.Fatal("accepted unknown name")
	}
	overshoot := budgetLimit(.3, .1)
	other, otherCtx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &overshoot}, Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return budgetReported(.4), nil })})
	if _, err := other.Run(otherCtx, "a", "cost exceeds forecast"); err != nil {
		t.Fatal(err)
	}
	if s := budgetRead(t, other, "a"); s.Eligible || s.Run.KnownSpentUSD != .4 || s.Run.AvailableUSD != 0 {
		t.Fatal("actual overshoot hidden or treated as a cap", s)
	}
}

func TestSpendingAdmissionCancelCloseAndGrantRace(t *testing.T) {
	limit := budgetLimit(1, .25)
	entered, holds := make(chan struct{}, 1), make(chan chan struct{}, 1)
	team, ctx := workloadTeam(t, Options{ProviderConcurrency: map[Provider]int{Codex: 1}, SpendingLimits: &SpendingLimits{Run: &limit},
		Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Backend: backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
			if r.Prompt == "holder" {
				var release chan struct{}
				select {
				case release = <-holds:
				case <-ctx.Done():
					return budgetReported(0), ctx.Err()
				}
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return budgetReported(0), ctx.Err()
		})})
	a, b := workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")
	defer runtime.KeepAlive(a)
	defer runtime.KeepAlive(b)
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
		start, done := make(chan struct{}), make(chan struct{}, 2)
		go func() { <-start; close(release); done <- struct{}{} }()
		go func() { <-start; cancel(); done <- struct{}{} }()
		close(start)
		workloadReceive(t, ctx, done)
		workloadReceive(t, ctx, done)
		if _, err := holder.Wait(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := racing.Wait(ctx); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if _, err := workloadMessage(t, a, ctx, "survivor").Wait(ctx); err != nil {
			t.Fatal("grant/cancel race lost allowance or capacity", err)
		}
		if s := budgetRead(t, team, "a"); !s.Eligible || s.Run.ReservedUSD != 0 || s.Run.UnknownTasks != 0 || team.Status().QueueStatus != (QueueStatus{}) {
			t.Fatal("race leaked reservation", s, team.Status())
		}
	}
	if len(team.Ledger().Entries()) != 72 {
		t.Fatal("race duplicated/lost accepted accounting")
	}
	// Close drains provider-blocked and per-instance queued work without calls.
	release := make(chan struct{})
	holds <- release
	holder := workloadMessage(t, a, ctx, "holder")
	workloadReceive(t, ctx, entered)
	waiting := workloadMessage(t, b, ctx, "waiting")
	local := workloadMessage(t, b, ctx, "queued")
	workloadEventually(t, ctx, func() bool {
		// Controller locks may precede workload.mu. Prove both distinct pending
		// phases exist while the holder still blocks this provider's only slot.
		b.c.mu.Lock()
		defer b.c.mu.Unlock()
		team.work.mu.Lock()
		defer team.work.mu.Unlock()
		return len(team.work.waiters) == 1 && team.work.waiters[0].agent == b.c.work &&
			team.work.byProvider[Codex] == 1 && team.work.running == 1 &&
			b.c.running != nil && b.c.running.handle == waiting &&
			len(b.c.queue) == 1 && b.c.queue[0].handle == local
	})
	queued := []*TaskHandle{waiting, local}
	done := make(chan error, 1)
	go func() { done <- team.Close() }()
	if err := workloadReceive(t, ctx, done); err != nil {
		t.Fatal(err)
	}
	for _, h := range append(queued, holder) {
		if _, err := h.Wait(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	if s := budgetRead(t, team, "a").Run; s.ReservedUSD != 0 || s.UnknownTasks != 0 || len(team.Ledger().Entries()) != 75 || team.Status().QueueStatus != (QueueStatus{}) {
		t.Fatal("Close lost accounting/reservations", s)
	}
}

func TestSpendingContentRejectionQueueAndAcceptedDenial(t *testing.T) {
	limit := budgetLimit(1, 1)
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var calls atomic.Int32
	backend := contentBackend{backendFunc: func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
		calls.Add(1)
		entered <- struct{}{}
		select {
		case <-release:
			return budgetReported(1), nil
		case <-ctx.Done():
			return Response{}, ctx.Err()
		}
	}}
	team, ctx := workloadTeam(t, Options{QueueCapacity: 1, SpendingLimits: &SpendingLimits{Run: &limit}, Agents: map[string]AgentConfig{"a": {Provider: Codex}}, Backend: backend})
	a := workloadAgent(t, team, ctx, "a")
	h := workloadMessage(t, a, ctx, "first")
	workloadReceive(t, ctx, entered)
	if handle, err := a.MessageContent(ctx, ContentBlock{Type: ContentImage}); handle != nil || !errors.Is(err, ErrInvalidContent) {
		t.Fatal("invalid content accepted", handle, err)
	}
	payload := ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}}
	next, err := a.MessageContent(ctx, payload)
	if err != nil {
		t.Fatal(err)
	}
	if rejected, err := a.MessageContent(ctx, payload); rejected != nil || !errors.Is(err, ErrQueueFull) {
		t.Fatal(rejected, err)
	}
	close(release)
	if _, err := h.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if r, err := next.Wait(ctx); !errors.Is(err, ErrBudgetExhausted) || r.Cost.Status != "budget_denied" {
		t.Fatal(r, err)
	}
	for _, o := range team.ParallelContent(ctx, ContentTask{Agent: "a", Content: []ContentBlock{payload}}, ContentTask{Agent: "a"}) {
		if o.Result.TaskID != "" {
			if !errors.Is(o.Err, ErrBudgetExhausted) {
				t.Fatal(o)
			}
		} else if !errors.Is(o.Err, ErrInvalidContent) {
			t.Fatal(o)
		}
	}
	if calls.Load() != 1 || len(team.Ledger().Entries()) != 3 || len(a.Results()) != 2 {
		t.Fatal("rejections/accepted denial changed row ownership")
	}
	if s := budgetRead(t, team, "a").Run; s.UnknownTasks != 0 || s.KnownSpentUSD != 1 {
		t.Fatal(s)
	}
}

func TestSpendingCumulativeOwnershipAndNoCallBaseline(t *testing.T) {
	makeUsage := func(parent, child float64) *NativeAccounting {
		row := func(n float64) json.RawMessage {
			data, _ := json.Marshal(map[string]float64{"inputTokens": n, "outputTokens": 0, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0, "webSearchRequests": 0})
			return data
		}
		return &NativeAccounting{Provider: Claude, Cumulative: true, Models: map[string]json.RawMessage{"parent": row(parent * 1e6), "child": row(child * 1e6)}, ReportedUSD: USD(parent + child)}
	}
	limit := SpendingLimit{LimitUSD: 5, ReservationUSD: 1, Valuation: EstimatedValuation, UnknownCost: DenyUnknownCost}
	var calls atomic.Int32
	var cancelNext context.CancelFunc
	team, ctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &limit}, Prices: PriceBook{Claude: {"parent": {Input: 1}, "child": {Input: 1}}},
		Agents: map[string]AgentConfig{"a": {Provider: Claude, Billing: Subscription}},
		OnEvent: func(e Event) {
			if e.Type == "task.started" && cancelNext != nil {
				cancelNext()
			}
		}, Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
			if calls.Add(1) == 1 {
				return Response{Accounting: makeUsage(1, 2)}, nil
			}
			return Response{Accounting: makeUsage(2, 3)}, nil
		})})
	if _, err := team.Run(ctx, "a", "first"); err != nil {
		t.Fatal(err)
	}
	messageCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cancelNext = cancel
	if _, err := team.Run(messageCtx, "a", "no call"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancelNext = nil
	if r, err := team.Run(ctx, "a", "cumulative delta"); err != nil || r.Cost.EstimatedUSD == nil || *r.Cost.EstimatedUSD != 2 {
		t.Fatal("no-call baseline advanced or child usage duplicated", r, err)
	}
	if _, err := team.Run(ctx, "a", "exhausted"); !errors.Is(err, ErrBudgetExhausted) || calls.Load() != 2 {
		t.Fatal(err, calls.Load())
	}
	if s := budgetRead(t, team, "a").Run; s.KnownSpentUSD != 5 || s.UnknownTasks != 0 {
		t.Fatal(s)
	}
}

func TestSpendingNoLimitsPreservesUnknownAccountingAndQueryIsPure(t *testing.T) {
	var calls atomic.Int32
	team, ctx := workloadTeam(t, Options{Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { calls.Add(1); return Response{}, nil })})
	for i := 0; i < 3; i++ {
		if s := budgetRead(t, team, "a"); !s.Eligible || s.Run != nil || s.NamedAgent != nil || s.RunID != team.RunID() {
			t.Fatal(s)
		}
	}
	if calls.Load() != 0 || len(team.Ledger().Entries()) != 0 || len(team.Status().Agents) != 0 {
		t.Fatal("query started work or altered accounting")
	}
	for i := 0; i < 3; i++ {
		if r, err := team.Run(ctx, "a", "unknown unlimited"); err != nil || r.Cost.EstimatedUSD != nil || r.Cost.ReportedUSD != nil {
			t.Fatal(r, err)
		}
	}
	if calls.Load() != 3 || team.Ledger().Summary("").UnknownTasks != 3 {
		t.Fatal("limits changed unlimited behavior")
	}
}

func TestSpendingEligibilityInCallbackAndSlowTerminalPublication(t *testing.T) {
	limit := budgetLimit(1, 1)
	callback, release := make(chan SpendingEligibility, 1), make(chan struct{})
	var team *Orchestrator
	var ctx context.Context
	team, ctx = workloadTeam(t, Options{Concurrency: 1, SpendingLimits: &SpendingLimits{Run: &limit}, Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return budgetReported(1), nil }),
		OnEvent: func(e Event) {
			if e.Type == "task.completed" {
				s, err := team.SpendingEligibility("a")
				if err != nil {
					t.Error(err)
				}
				_ = team.Status()
				select {
				case callback <- s:
				case <-ctx.Done():
				}
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		}})
	a, b := workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")
	defer runtime.KeepAlive(a)
	defer runtime.KeepAlive(b)
	h := workloadMessage(t, a, ctx, "first")
	s := workloadReceive(t, ctx, callback)
	if s.Eligible || s.Run.KnownSpentUSD != 1 || s.Run.ReservedUSD != 0 || a.Status().Finalizing != 1 {
		t.Fatal(s)
	}
	if _, err := workloadMessage(t, b, ctx, "denied during callback").Wait(ctx); !errors.Is(err, ErrBudgetExhausted) {
		t.Fatal(err)
	}
	close(release)
	if _, err := h.Wait(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSpendingReportedCumulativeResetRemainsUnknown(t *testing.T) {
	var calls atomic.Int32
	limit := budgetLimit(1, .1)
	team, ctx := workloadTeam(t, Options{SpendingLimits: &SpendingLimits{Run: &limit}, Agents: map[string]AgentConfig{"a": {Provider: Antigravity, Billing: Subscription}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
			value := []float64{.2, .35, .1}[calls.Add(1)-1]
			return Response{Accounting: &NativeAccounting{Provider: Antigravity, ReportedUSD: USD(value), Cumulative: true}}, nil
		})})
	for i := 0; i < 3; i++ {
		if _, err := team.Run(ctx, "a", "reported only"); err != nil {
			t.Fatal(err)
		}
	}
	if s := budgetRead(t, team, "a"); s.Eligible || s.Reason != ErrBudgetUnknownCost || s.Run.SpentUSD != nil || s.Run.KnownSpentUSD != .35 || s.Run.UnknownTasks != 1 {
		t.Fatal("reset counted as zero or as repeated cumulative total", s)
	}
	if _, err := team.Run(ctx, "a", "no replay"); !errors.Is(err, ErrBudgetUnknownCost) || calls.Load() != 3 {
		t.Fatal(err)
	}
}

func TestSpendingLargeActualSumsCannotOverflowAdmission(t *testing.T) {
	limit := budgetLimit(10, 1)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	team, ctx := workloadTeam(t, Options{Concurrency: 2, SpendingLimits: &SpendingLimits{Run: &limit}, Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
			entered <- struct{}{}
			select {
			case <-release:
				return budgetReported(math.MaxFloat64), nil
			case <-ctx.Done():
				return Response{}, ctx.Err()
			}
		})})
	a, b := workloadAgent(t, team, ctx, "a"), workloadAgent(t, team, ctx, "a")
	defer runtime.KeepAlive(a)
	defer runtime.KeepAlive(b)
	first := workloadMessage(t, a, ctx, "first")
	second := workloadMessage(t, b, ctx, "second")
	workloadReceive(t, ctx, entered)
	workloadReceive(t, ctx, entered)
	runtime.GC() // Both Agent owners must survive while only handles are waited.
	close(release)
	for _, h := range []*TaskHandle{first, second} {
		if _, err := h.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	s := budgetRead(t, team, "a")
	if s.Eligible || s.Run.SpentUSD != nil || !s.Run.AmountsOverflow || s.Run.KnownSpentUSD != math.MaxFloat64 || s.Run.AvailableUSD != 0 {
		t.Fatal("aggregate overflow restored allowance or invented complete value", s)
	}
	if _, err := json.Marshal(s); err != nil {
		t.Fatal("snapshot exposed nonfinite currency", err)
	}
}
