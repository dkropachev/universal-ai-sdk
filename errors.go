package agents

import (
	"context"
	"errors"
)

// ErrorKind is a stable category accepted by errors.Is. Unknown native failures
// remain ErrNativeFailure rather than being classified from diagnostic text.
type ErrorKind string

const (
	ErrNativeFailure          ErrorKind = "native_failure"
	ErrAuthenticationRequired ErrorKind = "authentication_required"
	ErrUnsupportedFeature     ErrorKind = "unsupported_feature"
	ErrUnavailable            ErrorKind = "unavailable"
	ErrModelUnavailable       ErrorKind = "model_unavailable"
	ErrProtocolFailure        ErrorKind = "protocol_failure"
	ErrConversationLost       ErrorKind = "conversation_lost"
	ErrBackpressure           ErrorKind = "backpressure"
	ErrOwnershipConflict      ErrorKind = "ownership_conflict"
	ErrInterrupted            ErrorKind = "interrupted"
	ErrBudgetExhausted        ErrorKind = "budget_exhausted"
	ErrBudgetUnknownCost      ErrorKind = "budget_unknown_cost"
)

func (k ErrorKind) Error() string {
	switch k {
	case ErrAuthenticationRequired:
		return "authentication required"
	case ErrUnsupportedFeature:
		return "unsupported feature"
	case ErrUnavailable:
		return "feature unavailable"
	case ErrModelUnavailable:
		return "model unavailable"
	case ErrProtocolFailure:
		return "native protocol failure"
	case ErrConversationLost:
		return "native conversation is lost or uncertain; start a new agent explicitly"
	case ErrBackpressure:
		return "backpressure"
	case ErrOwnershipConflict:
		return "ownership conflict"
	case ErrInterrupted:
		return "interrupted"
	case ErrBudgetExhausted:
		return "spending admission allowance exhausted"
	case ErrBudgetUnknownCost:
		return "spending admission denied by unknown-cost policy"
	default:
		return "native failure; inspect the native application locally"
	}
}

// Error provides safe context for errors.As. Native errors retain only SDK
// categories, existing SDK sentinels and cancellation/deadline causes. Raw native
// frames, stderr, credentials and arbitrary provider payloads are never causes.
// Operation is an SDK operation, never a native conversation or model identifier.
type Error struct {
	Kind      ErrorKind
	Provider  Provider
	Operation string
	message   string
	cause     error
}

func (e *Error) Error() string {
	if e.message != "" {
		return e.message
	}
	return e.Kind.Error()
}
func (e *Error) Unwrap() error { return e.cause }
func (e *Error) Is(target error) bool {
	k, ok := target.(ErrorKind)
	return ok && (e.Kind == k || (e.Kind == ErrModelUnavailable && k == ErrUnavailable))
}
func typed(kind ErrorKind, message string) error { return &Error{Kind: kind, message: message} }

// nativeRPCError keeps only transport metadata. In particular it retains no
// message/data payload. Codes are interpreted only with their provider/method.
type nativeRPCError struct {
	code   int
	method string
}

func (*nativeRPCError) Error() string {
	return "native request rejected; inspect the native application locally"
}

func nativeFailure(p Provider, operation string, err error) error {
	p = safeProvider(p)
	if err == nil {
		return nil
	}
	kind := ErrNativeFailure
	var category ErrorKind
	if errors.As(err, &category) {
		kind = category
	}
	message := ""
	var safe *Error
	if errors.As(err, &safe) {
		kind = safe.Kind
		message = safe.message
	}
	var rpc *nativeRPCError
	if errors.As(err, &rpc) && p == Antigravity {
		switch rpc.method {
		case "session/prompt", "session/set_model":
			switch rpc.code {
			case -32000:
				kind = ErrAuthenticationRequired
			case -32002:
				kind = ErrConversationLost
			}
		}
	}
	cause := safeNativeSentinels(err)
	if kind == ErrNativeFailure && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		kind = ErrInterrupted
		message = ""
	}
	return &Error{Kind: kind, Provider: p, Operation: operation, message: message, cause: cause}
}

func safeNativeSentinels(err error) error {
	var causes []error
	for _, sentinel := range []error{context.Canceled, context.DeadlineExceeded, ErrInvalidContent, ErrUnsupportedContent, ErrInvalidOutputSchema, ErrUnsupportedOutputSchema, ErrInvalidStructuredOutput, ErrNoStructuredOutput, ErrDecodeStructuredOutput, ErrQuestionInvalid, ErrQuestionUnsupported, ErrQuestionUnavailable, ErrQuestionCanceled, ErrQuestionHandler, ErrStreamBackpressure, ErrStreamHandler} {
		if errors.Is(err, sentinel) {
			causes = append(causes, sentinel)
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		causes = append(causes, ErrInterrupted)
	}
	return errors.Join(causes...)
}

func safeProvider(p Provider) Provider {
	switch p {
	case Codex, Claude, Antigravity:
		return p
	}
	return ""
}
func (k ErrorKind) Is(target error) bool {
	t, ok := target.(ErrorKind)
	return ok && k == ErrModelUnavailable && t == ErrUnavailable
}
