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

// The installed test subprocess speaks the pinned native wire contracts. These
// tests exercise SDKRuntime's real cancellation/loss policy without a model or
// authenticated provider service.
func TestCollaborationNativeBusyDetachPreservesConversation(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude, Antigravity} {
		t.Run(string(provider), func(t *testing.T) {
			backend := fixtureRuntime(t, provider, "GEMINI_API_KEY=fixture-api-key")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			entered, cancelled := make(chan struct{}), make(chan struct{}, 1)
			release := make(chan struct{})
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })
			var calls atomic.Int32
			config := AgentConfig{Provider: provider, Model: "test", Tools: []Tool{{Name: "add", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "number"}, "b": map[string]any{"type": "number"}}, "required": []string{"a", "b"}, "additionalProperties": false}, Execute: func(toolCtx context.Context, _ json.RawMessage) (any, error) {
				if calls.Add(1) != 1 {
					return nil, errors.New("unexpected native replay")
				}
				close(entered)
				select {
				case <-release:
					return 42, nil
				case <-toolCtx.Done():
					cancelled <- struct{}{}
					return nil, toolCtx.Err()
				}
			}}}}
			config.Tools = append(config.Tools, collaborationTestTool(t))
			if provider == Antigravity {
				config.Billing = API
			}
			team, err := New(Options{Backend: backend, Concurrency: 1, Agents: map[string]AgentConfig{"a": config}, Prices: PriceBook{provider: testPrices()[Codex]}})
			if err != nil {
				t.Fatal(err)
			}
			var agent *Agent
			t.Cleanup(func() {
				cancel()
				releaseOnce.Do(func() { close(release) })
				done := make(chan struct{})
				go func() { _ = team.Close(); close(done) }()
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Error("native cleanup timed out")
				}
				runtime.KeepAlive(agent)
			})
			agent, err = team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.KeepAlive(agent)
			seed, err := agent.Message(ctx, "identity")
			if err != nil {
				t.Fatal(err)
			}
			identity, err := seed.Wait(ctx)
			if err != nil {
				t.Fatal(err)
			}
			id := agent.Status().AgentID
			backend.mu.Lock()
			native := backend.agents[id]
			backend.mu.Unlock()
			native.gate.Lock()
			connection, conversation := native.conn, native.conversation
			native.gate.Unlock()
			if conversation == "" {
				t.Fatal("fixture did not establish native conversation")
			}
			input := make(chan Work, 1)
			handle := newCollaborationTest(t, CollaborationOptions{Work: input, WorkTimeout: 2 * time.Second})
			attachTest(t, handle, "p", agent)
			input <- Work{ID: "borrowed", Goal: "tool", Assignee: "p", Context: ctx}
			if !collabReceive(t, handle.Admissions()).Admitted {
				t.Fatal("work rejected")
			}
			collabDone(t, entered)
			detachErr := handle.Detach("p")
			if !errors.Is(detachErr, ErrAgentBusy) {
				// On the former destructive path, settle cancellation and expose the real
				// native follow-up failure in the regression output before reporting it.
				releaseOnce.Do(func() { close(release) })
				outcome := collabReceive(t, handle.Outcomes())
				followup, submitErr := agent.Message(ctx, "identity")
				followupErr := submitErr
				if followup != nil {
					_, followupErr = followup.Wait(ctx)
				}
				t.Fatalf("busy detach=%v, work=%s/%v, native follow-up=%v", detachErr, outcome.State, outcome.Outcome.Err, followupErr)
			}
			select {
			case <-cancelled:
				t.Fatal("busy detach cancelled active native work")
			default:
			}
			snapshot := handle.Snapshot()
			if len(snapshot.Participants) != 1 || snapshot.Work[0].Outcome != nil {
				t.Fatal("busy detach changed lease or work", snapshot)
			}
			if _, err := agent.Message(ctx, "unrelated"); !errors.Is(err, ErrAgentLeased) {
				t.Fatal("busy detach released lease", err)
			}
			input <- Work{ID: "queued", Goal: "must not reach native execution", Assignee: "p", Context: ctx, Limits: WorkLimits{Timeout: 30 * time.Millisecond}}
			if receipt := collabReceive(t, handle.Admissions()); !receipt.Admitted {
				t.Fatal(receipt)
			}
			queued := collabReceive(t, handle.Outcomes())
			if queued.WorkID != "queued" || queued.State != "cancelled" || !errors.Is(queued.Outcome.Err, context.DeadlineExceeded) || queued.Outcome.Result.Cost.EstimatedUSD != nil || queued.Outcome.Result.Cost.ReportedUSD != nil {
				t.Fatal("queued cancellation invoked native work or lost unknown accounting", queued)
			}
			if err := handle.Detach("p"); !errors.Is(err, ErrAgentBusy) {
				t.Fatal("queued expiry changed running lease", err)
			}
			select {
			case <-cancelled:
				t.Fatal("queued cancellation interrupted the running native turn")
			default:
			}
			releaseOnce.Do(func() { close(release) })
			outcome := collabReceive(t, handle.Outcomes())
			if outcome.State != "completed" || outcome.Outcome.Err != nil || outcome.Outcome.Result.Text != "42" {
				t.Fatal(outcome)
			}
			if err := handle.Detach("p"); err != nil {
				t.Fatal(err)
			}
			followup, err := agent.Message(ctx, "identity")
			if err != nil {
				t.Fatal(err)
			}
			result, err := followup.Wait(ctx)
			if err != nil {
				t.Fatal("detached native conversation unusable", err)
			}
			backend.mu.Lock()
			retained := backend.agents[id]
			backend.mu.Unlock()
			native.gate.Lock()
			same := retained == native && native.conn == connection && native.conversation == conversation && !native.failed
			native.gate.Unlock()
			if !same || result.AgentID != identity.AgentID || result.Text != identity.Text || result.TaskID == identity.TaskID || calls.Load() != 1 {
				t.Fatal("native conversation restarted, replayed, or replaced")
			}
			entries := team.Ledger().Entries()
			if len(entries) != 4 {
				t.Fatal("native accounting not exactly once", entries)
			}
			for _, entry := range entries {
				if entry.AgentID != id {
					t.Fatal("instance attribution changed", entry)
				}
			}
			if provider != Antigravity {
				if identity.Cost.EstimatedUSD == nil || outcome.Outcome.Result.Cost.EstimatedUSD == nil || result.Cost.EstimatedUSD == nil {
					t.Fatal("lost native accounting")
				}
				closeEnough(t, outcome.Outcome.Result.Cost.EstimatedUSD, *identity.Cost.EstimatedUSD)
				closeEnough(t, result.Cost.EstimatedUSD, *identity.Cost.EstimatedUSD)
			} else {
				closeEnough(t, result.Cost.ReportedUSD, .02)
			}
			if len(handle.Snapshot().Participants) != 0 || agent.Status().Closed {
				t.Fatal("idle detach did not release open borrowed agent")
			}
			close(input)
			collabDone(t, handle.Done())
		})
	}
}
