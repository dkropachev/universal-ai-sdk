package agents

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type lifecycleBackend struct {
	backendFunc
	start func(context.Context, Request) error
	close func(context.Context, string) error
}

func (b *lifecycleBackend) Start(ctx context.Context, r Request) error {
	if b.start != nil {
		return b.start(ctx, r)
	}
	return nil
}
func (b *lifecycleBackend) CloseAgent(ctx context.Context, id string) error {
	if b.close != nil {
		return b.close(ctx, id)
	}
	return nil
}
func newTestTeam(t *testing.T, backend Backend) *Orchestrator {
	t.Helper()
	team, err := New(Options{Backend: backend, Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = team.Close() })
	return team
}

func TestAgentFIFOHandlesRepeatedWaitAndResults(t *testing.T) {
	firstStarted := make(chan struct{})
	release := make(chan struct{})
	var prompts []string
	backend := backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		prompts = append(prompts, r.Prompt)
		if r.Prompt == "first" {
			close(firstStarted)
			<-release
		}
		response := Response{Text: r.Prompt, Accounting: testAccounting()}
		if r.Prompt == "failure" {
			return response, errors.New("test failure")
		}
		return response, nil
	})
	team := newTestTeam(t, backend)
	a, err := team.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	handles := []*TaskHandle{}
	first, _ := a.Message(context.Background(), "first")
	handles = append(handles, first)
	<-firstStarted
	for _, prompt := range []string{"second", "failure", "fourth"} {
		h, err := a.Message(context.Background(), prompt)
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, h)
	}
	waitCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := first.Wait(waitCtx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if len(a.Results()) != 0 {
		t.Fatal("unfinished results exposed")
	}
	close(release)
	for i, h := range handles {
		r, err := h.Wait(context.Background())
		if (err != nil) != (i == 2) {
			t.Fatal(err)
		}
		again, againErr := h.Wait(context.Background())
		if again.TaskID != r.TaskID || again.Text != r.Text || againErr != err {
			t.Fatal("wait changed outcome")
		}
		r.Cost.Notes = append(r.Cost.Notes, "mutation")
	}
	if err := a.Wait(context.Background()); err == nil {
		t.Fatal("barrier omitted task failure")
	}
	outcomes := a.Results()
	if len(outcomes) != 4 || len(team.Ledger().Entries()) != 4 {
		t.Fatal("missing per-message rows")
	}
	seen := map[string]bool{}
	for i, o := range outcomes {
		if o.Result.Text != prompts[i] || seen[o.Result.TaskID] {
			t.Fatal("result order or identity")
		}
		seen[o.Result.TaskID] = true
	}
}

type observedWaitContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *observedWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}
func TestAgentWaitSubmissionBarrier(t *testing.T) {
	first := make(chan struct{})
	second := make(chan struct{})
	entered := make(chan string, 2)
	team := newTestTeam(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		entered <- r.Prompt
		if r.Prompt == "one" {
			<-first
		} else {
			<-second
		}
		return Response{Text: r.Prompt}, nil
	}))
	a, _ := team.Start(context.Background(), "a")
	defer a.Close()
	_, _ = a.Message(context.Background(), "one")
	<-entered
	ctx := &observedWaitContext{Context: context.Background(), observed: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- a.Wait(ctx) }()
	<-ctx.observed
	_, _ = a.Message(context.Background(), "two")
	close(first)
	<-entered
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("later message extended wait barrier")
	}
	close(second)
}

func TestMessageContextCancellationDoesNotCancelSiblingAndWaitDoesNotCancelWork(t *testing.T) {
	started := make(chan struct{})
	team := newTestTeam(t, backendFunc(func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		if r.Prompt == "cancel" {
			close(started)
			<-ctx.Done()
			return Response{Accounting: testAccounting()}, ctx.Err()
		}
		return Response{Text: r.Prompt}, nil
	}))
	a, _ := team.Start(context.Background(), "a")
	defer a.Close()
	ctx, cancel := context.WithCancel(context.Background())
	h, _ := a.Message(ctx, "cancel")
	<-started
	next, _ := a.Message(context.Background(), "next")
	cancel()
	if r, err := h.Wait(context.Background()); !errors.Is(err, context.Canceled) || r.Cost.Status != "cancelled" || r.Cost.EstimatedUSD == nil {
		t.Fatalf("%+v %v", r, err)
	}
	if r, err := next.Wait(context.Background()); err != nil || r.Text != "next" {
		t.Fatal(r, err)
	}
}

func TestStartNoWorkCloseAndGCPlumbing(t *testing.T) {
	var starts, runs, closes atomic.Int32
	closed := make(chan string, 4)
	backend := &lifecycleBackend{backendFunc: func(context.Context, Request, func(Event)) (Response, error) { runs.Add(1); return Response{}, nil }, start: func(context.Context, Request) error { starts.Add(1); return nil }, close: func(_ context.Context, id string) error { closes.Add(1); closed <- id; return nil }}
	team := newTestTeam(t, backend)
	func() {
		a, err := team.Start(context.Background(), "a")
		if err != nil {
			t.Fatal(err)
		}
		if runs.Load() != 0 {
			t.Fatal("Start submitted model work")
		}
		_ = a.Close()
		if _, err := a.Message(context.Background(), "later"); !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	}()
	// No task or registry holds the public Agent object strongly.
	func() {
		a, err := team.Start(context.Background(), "a")
		if err != nil {
			t.Fatal(err)
		}
		runtime.KeepAlive(a)
	}()
	deadline := time.After(3 * time.Second)
	for closes.Load() < 2 {
		runtime.GC()
		select {
		case <-closed:
		case <-deadline:
			t.Fatal("unowned agent controller was retained")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if starts.Load() != 2 || runs.Load() != 0 {
		t.Fatal("unexpected model work")
	}
}

func TestAgentCloseRecordsRunningAndQueuedOnce(t *testing.T) {
	entered := make(chan struct{})
	team := newTestTeam(t, backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
		close(entered)
		<-ctx.Done()
		return Response{}, ctx.Err()
	}))
	a, _ := team.Start(context.Background(), "a")
	h1, _ := a.Message(context.Background(), "one")
	<-entered
	h2, _ := a.Message(context.Background(), "two")
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for _, h := range []*TaskHandle{h1, h2} {
		r, err := h.Wait(context.Background())
		if !errors.Is(err, context.Canceled) || r.Cost.Status != "cancelled" {
			t.Fatal(r, err)
		}
	}
	if len(team.Ledger().Entries()) != 2 {
		t.Fatal("duplicate or missing accepted messages")
	}
}

func TestStartCancellationAndTeamCloseDuringInitialization(t *testing.T) {
	entered := make(chan struct{})
	cleaned := make(chan struct{})
	backend := &lifecycleBackend{backendFunc: func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }, start: func(ctx context.Context, r Request) error { close(entered); <-ctx.Done(); return ctx.Err() }, close: func(context.Context, string) error { close(cleaned); return nil }}
	team := newTestTeam(t, backend)
	done := make(chan error, 1)
	go func() { _, err := team.Start(context.Background(), "a"); done <- err }()
	<-entered
	if err := team.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err == nil {
		t.Fatal("initialization survived team close")
	}
	<-cleaned
}

func TestLogicalAgentIDAndCumulativePrivateBaselines(t *testing.T) {
	totals := map[string]int{}
	team := newTestTeam(t, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		totals[r.AgentID]++
		count := totals[r.AgentID]
		usage, _ := json.Marshal(map[string]int{"input_tokens": 100 * count, "output_tokens": 20 * count, "cached_input_tokens": 10 * count, "cache_write_input_tokens": 0})
		return Response{Text: r.AgentID, Accounting: &NativeAccounting{Provider: Codex, Model: "test", Usage: usage, Cumulative: true}}, nil
	}))
	a, _ := team.Start(context.Background(), "a")
	defer a.Close()
	b, _ := team.Start(context.Background(), "a")
	defer b.Close()
	var prior *float64
	var ids []string
	for _, agent := range []*Agent{a, a, b} {
		h, _ := agent.Message(context.Background(), "work")
		r, err := h.Wait(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if prior != nil {
			closeEnough(t, r.Cost.EstimatedUSD, *prior)
		}
		prior = r.Cost.EstimatedUSD
		ids = append(ids, r.Text)
	}
	if ids[0] != ids[1] || ids[1] == ids[2] {
		t.Fatal("logical IDs mixed")
	}
}
