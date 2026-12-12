package agents

import (
	"context"
	"testing"
	"time"
)

const contentTestTimeout = 10 * time.Second

func contentTestContext(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), contentTestTimeout)
	t.Cleanup(cancel)
	return ctx, cancel
}

// Cancel work before closing, including when an assertion or local deadline
// fails. Bound cleanup independently so a broken finalizer cannot hang the suite.
func contentTestCleanup(t *testing.T, cancel context.CancelFunc, close func() error) {
	t.Helper()
	t.Cleanup(func() {
		cancel()
		done := make(chan error, 1)
		go func() { done <- close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Error("content fixture cleanup:", err)
			}
		case <-time.After(contentTestTimeout):
			t.Error("content fixture cleanup exceeded local deadline")
		}
	})
}

func contentTestReady(t *testing.T, ctx context.Context, ready <-chan struct{}) {
	t.Helper()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("content fixture readiness exceeded local deadline:", ctx.Err())
	}
}

// Wrapper APIs wait for final accounting internally. Give their regression
// assertions an outer deadline too, so missing finalization fails locally.
func contentTestCall[T any](t *testing.T, ctx context.Context, call func() (T, error)) (T, error) {
	t.Helper()
	type outcome struct {
		value T
		err   error
	}
	done := make(chan outcome, 1)
	go func() { value, err := call(); done <- outcome{value, err} }()
	select {
	case result := <-done:
		return result.value, result.err
	case <-ctx.Done():
		t.Fatal("content fixture operation exceeded local deadline:", ctx.Err())
		var zero T
		return zero, ctx.Err()
	}
}

func contentTestRunContent(t *testing.T, ctx context.Context, team *Orchestrator, name string, blocks ...ContentBlock) (Result, error) {
	t.Helper()
	return contentTestCall(t, ctx, func() (Result, error) { return team.RunContent(ctx, name, blocks...) })
}

func contentTestRun(t *testing.T, ctx context.Context, team *Orchestrator, name, prompt string) (Result, error) {
	t.Helper()
	return contentTestCall(t, ctx, func() (Result, error) { return team.Run(ctx, name, prompt) })
}

func contentTestParallel(t *testing.T, ctx context.Context, team *Orchestrator, tasks ...ContentTask) []Outcome {
	t.Helper()
	results, _ := contentTestCall(t, ctx, func() ([]Outcome, error) { return team.ParallelContent(ctx, tasks...), nil })
	return results
}

func contentFixtureRuntime(t *testing.T, provider Provider, extra ...string) (*SDKRuntime, AgentConfig) {
	t.Helper()
	runtime := fixtureRuntime(t, provider, extra...)
	config := AgentConfig{Provider: provider}
	if provider == Antigravity {
		// Exercise native API negotiation with a synthetic fixture-only key,
		// without consulting the host's D-Bus session, keyring or credentials.
		config.Billing = API
		runtime.Env = append(runtime.Env, "GEMINI_API_KEY=fixture-api-key")
	}
	return runtime, config
}
