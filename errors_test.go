package agents

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestErrorCategoriesAndSafeWrapping(t *testing.T) {
	for _, kind := range []ErrorKind{ErrAuthenticationRequired, ErrUnsupportedFeature, ErrUnavailable, ErrModelUnavailable, ErrProtocolFailure, ErrConversationLost, ErrBackpressure, ErrOwnershipConflict, ErrInterrupted, ErrNativeFailure} {
		t.Run(string(kind), func(t *testing.T) {
			for _, cancellation := range []error{nil, context.Canceled, context.DeadlineExceeded} {
				raw := errors.Join(typed(kind, "safe"), fmt.Errorf("secret-credential raw-frame: %w", cancellation))
				err := nativeFailure(Codex, "run", raw)
				var got *Error
				want := kind
				if kind == ErrNativeFailure && cancellation != nil {
					want = ErrInterrupted
				}
				if !errors.As(err, &got) || got.Kind != want || got.Provider != Codex || got.Operation != "run" || !errors.Is(err, want) {
					t.Fatalf("classification: %#v", err)
				}
				if cancellation != nil && !errors.Is(err, cancellation) {
					t.Fatal("lost cancellation")
				}
				assertSafeErrorTree(t, err)
			}
		})
	}
	for _, tc := range []struct {
		err  error
		kind ErrorKind
	}{
		{ErrQueueFull, ErrBackpressure}, {ErrClosed, ErrUnavailable}, {ErrUnsupportedContent, ErrUnsupportedFeature}, {ErrUnsupportedOutputSchema, ErrUnsupportedFeature}, {ErrQuestionUnsupported, ErrUnsupportedFeature}, {ErrQuestionUnavailable, ErrUnavailable}, {ErrQuestionCanceled, ErrInterrupted},
	} {
		if !errors.Is(tc.err, tc.kind) {
			t.Fatalf("%v lacks %v", tc.err, tc.kind)
		}
	}
	if !errors.Is(nativeFailure(Claude, "run", ErrModelUnavailable), ErrUnavailable) {
		t.Fatal("model unavailable lacks unavailable")
	}
	if !errors.Is(nativeFailure(Claude, "run", errors.Join(ErrUnsupportedContent, context.Canceled)), ErrUnsupportedContent) {
		t.Fatal("lost sentinel")
	}
	for _, err := range []error{context.Canceled, context.DeadlineExceeded} {
		got := nativeFailure(Codex, "run", fmt.Errorf("secret-credential: %w", err))
		if !errors.Is(got, ErrInterrupted) || !errors.Is(got, err) {
			t.Fatal(got)
		}
	}
	got := nativeFailure(Provider("secret-credential"), "start", errors.New("secret-credential authentication failed model not found"))
	var typedErr *Error
	errors.As(got, &typedErr)
	if typedErr.Provider != "" || !errors.Is(got, ErrNativeFailure) {
		t.Fatal(got)
	}
	assertSafeErrorTree(t, got)
}
func assertSafeErrorTree(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	if strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-credential") {
		t.Fatalf("unsafe error: %v", err)
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range many.Unwrap() {
			assertSafeErrorTree(t, e)
		}
	}
	if one, ok := err.(interface{ Unwrap() error }); ok {
		assertSafeErrorTree(t, one.Unwrap())
	}
}
func TestNativeClassificationRequiresScopedEvidence(t *testing.T) {
	for _, tc := range []struct {
		p      Provider
		method string
		code   int
		want   ErrorKind
	}{
		{Antigravity, "session/prompt", -32000, ErrAuthenticationRequired},
		{Antigravity, "session/set_model", -32000, ErrAuthenticationRequired},
		{Antigravity, "session/prompt", -32002, ErrConversationLost},
		{Antigravity, "session/set_model", -32002, ErrConversationLost},
		{Antigravity, "session/prompt", -32602, ErrNativeFailure},
		{Antigravity, "session/new", -32002, ErrNativeFailure},
		{Antigravity, "initialize", -32000, ErrNativeFailure},
		{Codex, "session/prompt", -32000, ErrNativeFailure},
		{Claude, "session/prompt", -32002, ErrNativeFailure},
	} {
		err := nativeFailure(tc.p, "run", &nativeRPCError{method: tc.method, code: tc.code})
		if !errors.Is(err, tc.want) {
			t.Fatalf("%+v: %v", tc, err)
		}
	}
	for _, tc := range []struct {
		raw  string
		want ErrorKind
	}{
		{`"unauthorized"`, ErrAuthenticationRequired}, {`"modelNotFound"`, ErrModelUnavailable}, {`"httpConnectionFailed"`, ErrNativeFailure}, {`{"unauthorized":"secret-credential"}`, ErrNativeFailure}, {`"secret-credential"`, ErrNativeFailure},
	} {
		if got := codexErrorKind([]byte(tc.raw)); got != tc.want {
			t.Fatalf("codex classification %s: %v", tc.raw, got)
		}
	}
	for _, tc := range []struct {
		raw  string
		want ErrorKind
	}{
		{"authentication_failed", ErrAuthenticationRequired}, {"cloud_credential_error", ErrAuthenticationRequired}, {"model_not_found", ErrModelUnavailable}, {"billing_error", ErrNativeFailure}, {"rate_limit", ErrNativeFailure}, {"oauth_org_not_allowed", ErrNativeFailure}, {"secret-credential authentication_failed", ErrNativeFailure},
	} {
		if got := claudeErrorKind(tc.raw); got != tc.want {
			t.Fatalf("claude classification %s: %v", tc.raw, got)
		}
	}
}
