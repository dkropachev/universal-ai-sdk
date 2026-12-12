package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Exact discriminator shapes from the pinned contracts; all free-form text is
// deliberately secret. Codes are meaningful only in the scoped ACP session call.
func fixtureDiscoveryFailure(p Provider, prompt, session, turn string, send func(any), id json.RawMessage) bool {
	if !strings.HasPrefix(prompt, "typed-") {
		return false
	}
	if p == Claude {
		kind := "secret-credential unknown error"
		switch prompt {
		case "typed-auth":
			kind = "authentication_failed"
		case "typed-model":
			kind = "model_not_found"
		}
		// A child diagnostic must not classify the main result.
		send(map[string]any{"type": "assistant", "session_id": session, "parent_tool_use_id": "child", "error": "authentication_failed"})
		send(map[string]any{"type": "assistant", "session_id": session, "parent_tool_use_id": nil, "error": kind, "message": map[string]any{"id": "diagnostic", "content": []any{map[string]any{"type": "text", "text": "secret-credential"}}}})
		send(map[string]any{"type": "result", "subtype": "error_during_execution", "is_error": true, "session_id": session, "errors": []string{"secret-credential"}})
	} else if p == Codex {
		kind := "secret-credential"
		status := "failed"
		switch prompt {
		case "typed-auth":
			kind = "unauthorized"
		case "typed-model":
			kind = "modelNotFound"
		case "typed-interrupted":
			status = "interrupted"
		}
		// Foreign terminal events cannot affect classification of this turn.
		send(map[string]any{"method": "turn/completed", "params": map[string]any{"threadId": "foreign", "turn": map[string]any{"id": turn, "status": "failed", "error": map[string]any{"codexErrorInfo": "unauthorized"}}}})
		send(map[string]any{"method": "turn/completed", "params": map[string]any{"threadId": session, "turn": map[string]any{"id": turn, "status": status, "error": map[string]any{"codexErrorInfo": kind, "message": "secret-credential"}}}})
	} else {
		code := -32602
		switch prompt {
		case "typed-auth":
			code = -32000
		case "typed-lost":
			code = -32002
		case "typed-unknown":
			code = -1
		}
		send(map[string]any{"id": id, "error": map[string]any{"code": code, "message": "secret-credential model not found authentication required", "data": map[string]any{"token": "secret-credential"}}})
	}
	return true
}
func TestNativeTypedFailureFixtures(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		for _, scenario := range []struct {
			prompt string
			kind   ErrorKind
		}{{"typed-auth", ErrAuthenticationRequired}, {"typed-model", ErrModelUnavailable}, {"typed-unknown", ErrNativeFailure}, {"malformed", ErrProtocolFailure}, {"crash", ErrConversationLost}, {"typed-interrupted", ErrInterrupted}, {"typed-lost", ErrConversationLost}} {
			if scenario.prompt == "typed-model" && p == Antigravity {
				scenario.kind = ErrNativeFailure
			}
			if scenario.prompt == "typed-interrupted" && p != Codex || scenario.prompt == "typed-lost" && p != Antigravity {
				continue
			}
			t.Run(string(p)+"/"+scenario.prompt, func(t *testing.T) {
				r := fixtureRuntime(t, p, "GEMINI_API_KEY=test")
				config := AgentConfig{Provider: p}
				if p == Antigravity {
					config.Billing = API
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				req := Request{AgentID: "private-logical-id", Agent: config, Prompt: scenario.prompt}
				if err := r.Start(ctx, req); err != nil {
					t.Fatal(err)
				}
				defer r.CloseAgent(context.Background(), req.AgentID)
				_, err := r.Run(ctx, req, nil)
				if !errors.Is(err, scenario.kind) {
					t.Fatalf("got %v want %v", err, scenario.kind)
				}
				assertSafeErrorTree(t, err)
				_, err = r.Run(ctx, req, nil)
				if !errors.Is(err, ErrConversationLost) {
					t.Fatalf("followup: %v", err)
				}
				snap, err := r.Capabilities(req.AgentID)
				if err != nil || snap.State != "lost" || snap.Lookup(FeatureImages).Availability != AvailabilityUnavailable {
					t.Fatalf("lost capabilities: %+v %v", snap, err)
				}
			})
		}
	}
}
func TestNativeAuthenticationAndStartupCategories(t *testing.T) {
	for _, tc := range []struct {
		p    Provider
		auth string
		kind ErrorKind
	}{{Codex, "expired", ErrAuthenticationRequired}, {Claude, "logged_out", ErrAuthenticationRequired}, {Claude, "expired", ErrUnavailable}} {
		t.Run(string(tc.p)+"/"+tc.auth, func(t *testing.T) {
			r := fixtureRuntime(t, tc.p, "FIXTURE_AUTH="+tc.auth)
			cleanupFixtureAgent(t, r, "a")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: tc.p}})
			if !errors.Is(err, tc.kind) {
				t.Fatalf("%s/%s: %v", tc.p, tc.auth, err)
			}
			assertSafeErrorTree(t, err)
		})
	}
	r := fixtureRuntime(t, Codex)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := Request{AgentID: "a", Agent: AgentConfig{Provider: Codex}}
	if err := r.Start(ctx, req); err != nil {
		t.Fatal(err)
	}
	defer r.CloseAgent(context.Background(), "a")
	if err := r.Start(ctx, req); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	bad := AgentConfig{Provider: Codex, Native: map[string]any{"secret-credential": true}}
	err := validateNativeOptions(bad)
	if !errors.Is(err, ErrUnsupportedFeature) {
		t.Fatal(err)
	}
	assertSafeErrorTree(t, err)
}

func TestNativeWrappedDeadlineAndQueuedCancellation(t *testing.T) {
	r := fixtureRuntime(t, Codex)
	setup, cancelSetup := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelSetup()
	req := Request{AgentID: "a", Agent: AgentConfig{Provider: Codex}, Prompt: "hang"}
	if err := r.Start(setup, req); err != nil {
		t.Fatal(err)
	}
	defer r.CloseAgent(context.Background(), "a")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := r.Run(ctx, req, nil)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrInterrupted) {
		t.Fatalf("lost deadline: %v", err)
	}
	assertSafeErrorTree(t, err)
	_, err = r.Run(setup, req, nil)
	if !errors.Is(err, ErrConversationLost) {
		t.Fatal(err)
	}
	team := newTestTeam(t, backendFunc(func(context.Context, Request, func(Event)) (Response, error) {
		t.Error("canceled queued task ran")
		return Response{}, nil
	}))
	a, err := team.Start(setup, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	canceled, stop := context.WithCancel(context.Background())
	stop()
	h, err := a.Message(canceled, "never run")
	if err != nil {
		t.Fatal(err)
	}
	result, err := h.Wait(setup)
	if !errors.Is(err, ErrInterrupted) || !errors.Is(err, context.Canceled) || result.Cost.Status != "cancelled" {
		t.Fatalf("queued outcome: %+v %v", result, err)
	}
}

// Register before Start so an unexpected successful initialization is released
// even when the rejection assertion exits the subtest. Cleanup has its own
// deadline, independent of an expired/canceled operation context.
func cleanupFixtureAgent(t *testing.T, r *SDKRuntime, id string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- r.CloseAgent(ctx, id) }()
		select {
		case err := <-done:
			if err != nil {
				t.Error("native fixture cleanup failed", err)
			}
		case <-ctx.Done():
			t.Error("native fixture cleanup did not complete", ctx.Err())
		}
	})
}

func TestClaudeHeadlessLoginRejectionGuidance(t *testing.T) {
	for _, auth := range []string{"logged_out", "expired"} {
		t.Run(auth, func(t *testing.T) {
			r := fixtureRuntime(t, Claude, "FIXTURE_AUTH="+auth)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := r.Login(ctx, Claude, LoginOptions{Mode: LoginHeadless})
			if !errors.Is(err, ErrUnsupportedFeature) {
				t.Fatalf("headless login: %v", err)
			}
			var classified *Error
			if !errors.As(err, &classified) || classified.Provider != Claude || classified.Operation != "login" {
				t.Fatal(err)
			}
			for _, guidance := range []string{"setup-token", "CLAUDE_CODE_OAUTH_TOKEN", "interactive machine"} {
				if !strings.Contains(err.Error(), guidance) {
					t.Fatalf("missing %q guidance: %v", guidance, err)
				}
			}
			assertSafeErrorTree(t, err)
		})
	}
}

func TestClaudeStructuredStatusAndExitBoundaries(t *testing.T) {
	for _, tc := range []struct {
		status string
		kind   ErrorKind
	}{
		{"authenticated", ""}, {"logged_out", ErrAuthenticationRequired},
		{"expired", ErrUnavailable}, {"logged_out_other_exit", ErrUnavailable}, {"logged_in_nonzero", ErrUnavailable},
		{"missing_status", ErrProtocolFailure}, {"malformed_status", ErrProtocolFailure}, {"logged_out_zero", ErrProtocolFailure},
		{"missing_status_nonzero", ErrUnavailable}, {"malformed_status_nonzero", ErrUnavailable}, {"invalid_status_type", ErrUnavailable},
		{"logged_in_api", ErrOwnershipConflict},
	} {
		t.Run(tc.status, func(t *testing.T) {
			r := fixtureRuntime(t, Claude, "FIXTURE_AUTH="+tc.status)
			cleanupFixtureAgent(t, r, "a")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: Claude}})
			if tc.kind == "" {
				if err != nil {
					t.Fatal("authenticated start failed", err)
				}
				return
			}
			if !errors.Is(err, tc.kind) {
				t.Fatalf("status boundary: got %v, want %v", err, tc.kind)
			}
			if tc.kind != ErrAuthenticationRequired && errors.Is(err, ErrAuthenticationRequired) {
				t.Fatal("unproven authentication classification", err)
			}
			var classified *Error
			if !errors.As(err, &classified) || classified.Provider != Claude || classified.Operation != "start" {
				t.Fatal("missing safe status context", err)
			}
			assertSafeErrorTree(t, err)
		})
	}
}

func TestClaudeStatusCancellationPrecedesStructuredOutput(t *testing.T) {
	for _, operation := range []string{"start", "login"} {
		for _, mode := range []string{"cancel", "deadline"} {
			t.Run(operation+"/"+mode, func(t *testing.T) {
				outer, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				ready := filepath.Join(t.TempDir(), "auth-ready")
				r := fixtureRuntime(t, Claude, "FIXTURE_AUTH=status_hang", "FIXTURE_AUTH_READY="+ready)
				cleanupFixtureAgent(t, r, "a")
				ctx, cancel := context.WithCancel(outer)
				want := error(context.Canceled)
				if mode == "deadline" {
					cancel()
					ctx, cancel = context.WithTimeout(outer, 2*time.Second)
					want = context.DeadlineExceeded
				}
				defer cancel()
				done := make(chan error, 1)
				go func() {
					if operation == "start" {
						done <- r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: Claude}})
					} else {
						done <- r.Login(ctx, Claude, LoginOptions{Mode: LoginHeadless})
					}
				}()
				// The fixture writes valid loggedIn:false before hanging. Require that
				// precise partial-output stimulus before cancellation/deadline completes.
				ticker := time.NewTicker(5 * time.Millisecond)
				defer ticker.Stop()
				for {
					if _, err := os.Stat(ready); err == nil {
						break
					}
					select {
					case err := <-done:
						t.Fatal("probe ended before structured status readiness", err)
					case <-ticker.C:
					case <-outer.Done():
						t.Fatal("auth readiness exceeded local deadline", outer.Err())
					}
				}
				if mode == "cancel" {
					cancel()
				}
				select {
				case err := <-done:
					if !errors.Is(err, want) || !errors.Is(err, ErrInterrupted) || errors.Is(err, ErrAuthenticationRequired) || errors.Is(err, ErrUnavailable) {
						t.Fatal("cancellation did not take priority", err)
					}
					assertSafeErrorTree(t, err)
				case <-outer.Done():
					t.Fatal("canceled auth status did not complete", outer.Err())
				}
			})
		}
	}
}
