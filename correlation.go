package agents

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"unicode/utf8"
)

// Correlation identifies collaboration work independently of an SDK instance.
// Participant is a stable, caller-assigned alias, not an agent configuration name.
// Use the same alias with a new Agent to retain attribution across replacement.
// All three fields must contain valid UTF-8 and be present together, or all empty
// for ordinary messages.
// These labels carry attribution only; they do not grant ownership or permissions.
type Correlation struct {
	CollaborationID string `json:"collaborationId,omitempty"`
	WorkID          string `json:"workId,omitempty"`
	Participant     string `json:"participant,omitempty"`
}

func (c Correlation) validate() error {
	if c == (Correlation{}) {
		return nil
	}
	if !utf8.ValidString(c.CollaborationID) || !utf8.ValidString(c.WorkID) || !utf8.ValidString(c.Participant) {
		return errors.New("correlation labels must be valid UTF-8")
	}
	if strings.TrimSpace(c.CollaborationID) == "" || strings.TrimSpace(c.WorkID) == "" || strings.TrimSpace(c.Participant) == "" {
		return errors.New("correlation requires collaboration ID, work ID, and participant")
	}
	return nil
}

// MessageOptions supplies immutable attribution for one accepted turn. Peer
// deliveries and supervisor turns can use their work's stable identity here.
// AgentID and TaskID are always stamped by the SDK, never supplied as labels.
type MessageOptions struct {
	Correlation Correlation
}

// MessageWithOptions is Message with explicit per-turn attribution. Rejected
// options do not accept work, emit events, or produce a spending record.
func (a *Agent) MessageWithOptions(ctx context.Context, prompt string, options MessageOptions) (*TaskHandle, error) {
	defer runtime.KeepAlive(a)
	return a.c.submitOptions(ctx, prompt, nil, options)
}

// MessageContentWithOptions is MessageContent with explicit per-turn attribution.
func (a *Agent) MessageContentWithOptions(ctx context.Context, options MessageOptions, blocks ...ContentBlock) (*TaskHandle, error) {
	defer runtime.KeepAlive(a)
	if len(blocks) == 0 {
		return nil, ErrInvalidContent
	}
	return a.c.submitOptions(ctx, "", blocks, options)
}
