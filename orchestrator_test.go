package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

type backendFunc func(context.Context, Request, func(Event)) (Response, error)

func (fn backendFunc) Run(ctx context.Context, request Request, emit func(Event)) (Response, error) {
	return fn(ctx, request, emit)
}

func testAccounting() *NativeAccounting {
	return &NativeAccounting{Provider: Codex, Model: "test", Usage: json.RawMessage(`{"input_tokens":100,"cached_input_tokens":10,"cache_write_input_tokens":5,"output_tokens":20,"reasoning_output_tokens":5}`)}
}

func testPrices() PriceBook {
	return PriceBook{Codex: {"test": {Input: 2, Output: 10, CacheRead: USD(0.2), CacheWrite: USD(3), Label: "test"}}}
}

func TestParallelLimitsAndAgentIdentity(t *testing.T) {
	var mu sync.Mutex
	active, peak := 0, 0
	perAgent := make(map[string]int)
	backend := backendFunc(func(ctx context.Context, request Request, emit func(Event)) (Response, error) {
		key := request.Agent.Instructions
		mu.Lock()
		active++
		perAgent[key]++
		if active > peak {
			peak = active
		}
		duplicate := perAgent[key] > 1
		mu.Unlock()
		if duplicate {
			t.Errorf("concurrent turns for agent %s", key)
		}
		select {
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
		}
		mu.Lock()
		active--
		perAgent[key]--
		mu.Unlock()
		text := request.Prompt
		text += " after " + key
		return Response{Text: text, Accounting: testAccounting()}, nil
	})
	team, err := New(Options{Backend: backend, Concurrency: 2, Prices: testPrices(), Agents: map[string]AgentConfig{
		"one": {Provider: Codex, Instructions: "session-one"}, "two": {Provider: Codex, Instructions: "session-two"}, "three": {Provider: Codex, Instructions: "session-three"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	outcomes := team.Parallel(context.Background(), Task{"one", "a"}, Task{"two", "b"}, Task{"one", "c"}, Task{"three", "d"})
	for i, outcome := range outcomes {
		if outcome.Err != nil {
			t.Fatalf("task %d: %v", i, outcome.Err)
		}
	}
	if peak != 2 {
		t.Fatalf("peak = %d, want 2", peak)
	}
	result, err := team.Run(context.Background(), "one", outcomes[1].Result.Text)
	if err != nil {
		t.Fatal(err)
	}
	if result.Text != "b after session-two after session-one" {
		t.Fatal(result.Text)
	}
	if got := team.Ledger().Summary(""); got.Tasks != 5 || got.UnknownTasks != 0 {
		t.Fatalf("summary: %+v", got)
	}

}

func TestFailureRecordsUsageAndDoesNotCancelSiblings(t *testing.T) {
	backend := backendFunc(func(_ context.Context, request Request, _ func(Event)) (Response, error) {
		response := Response{Accounting: testAccounting()}
		if request.Prompt == "fail" {
			return response, errors.New("provider failed after using tokens")
		}
		response.Text = "done"
		return response, nil
	})
	team, err := New(Options{Backend: backend, Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex}, "b": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	outcomes := team.Parallel(context.Background(), Task{"a", "fail"}, Task{"b", "ok"})
	if outcomes[0].Err == nil || outcomes[1].Err != nil {
		t.Fatalf("outcomes: %+v", outcomes)
	}
	if outcomes[0].Result.Cost.EstimatedUSD == nil || outcomes[0].Result.Cost.Status != "failed" {
		t.Fatalf("lost failure usage: %+v", outcomes[0])
	}
}

func TestCloseCancelsRunningAndQueuedTasks(t *testing.T) {
	started := make(chan struct{}, 1)
	backend := backendFunc(func(ctx context.Context, _ Request, _ func(Event)) (Response, error) {
		started <- struct{}{}
		<-ctx.Done()
		return Response{}, ctx.Err()
	})
	team, err := New(Options{Backend: backend, Concurrency: 1, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	go func() { _, err := team.Run(context.Background(), "a", "running"); done <- err }()
	<-started
	go func() { _, err := team.Run(context.Background(), "a", "queued"); done <- err }()
	if err := team.Close(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := <-done; err == nil {
			t.Fatal("expected cancellation or closed error")
		}
	}
	if _, err := team.Run(context.Background(), "a", "later"); err == nil {
		t.Fatal("accepted work after close")
	}
	for _, entry := range team.Ledger().Entries() {
		if entry.EstimatedUSD != nil {
			t.Fatal("unknown cancelled cost became zero")
		}
	}
}

func TestCancelledQueueAndValidation(t *testing.T) {
	backend := backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		t.Fatal("should not run")
		return Response{}, nil
	})
	team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := team.Run(ctx, "a", "cancel")
	if !errors.Is(err, context.Canceled) || result.Cost.Status != "cancelled" {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if team.Ledger().Summary("").UnknownTasks != 1 {
		t.Fatal("unknown costs not tracked")
	}
	if _, err := team.Run(context.Background(), "missing", "hi"); err == nil {
		t.Fatal("accepted unknown agent")
	}
	if _, err := team.Run(context.Background(), "a", " "); err == nil {
		t.Fatal("accepted empty prompt")
	}
	for _, options := range []Options{
		{}, {Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: "invalid"}}},
		{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex, Native: map[string]any{"bad": func() {}}}}},
	} {
		if _, err := New(options); err == nil {
			t.Fatal(fmt.Sprintf("accepted invalid options: %+v", options))
		}
	}
}

func TestLedgerFailureReturnsAgentResultAndSignalsAccountingError(t *testing.T) {
	ledger := NewLedger()
	ledger.Close()
	var eventType string
	team, err := New(Options{Ledger: ledger, Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex}},
		Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
			return Response{Text: "answer", Accounting: testAccounting()}, nil
		}),
		OnEvent: func(event Event) { eventType = event.Type },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	result, err := team.Run(context.Background(), "a", "hi")
	if err == nil || result.Text != "answer" || result.Cost.EstimatedUSD == nil || eventType != "task.accounting_failed" {
		t.Fatalf("result=%+v err=%v event=%s", result, err, eventType)
	}
}
