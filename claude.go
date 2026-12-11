package agents

import (
	"context"
	"encoding/json"
	"errors"
)

func (n *nativeAgent) initClaude(ctx context.Context) error {
	// This is the SDK's {type:"preset", preset:"claude_code", append:...}
	// mapping: omit systemPrompt, which selects the coding preset. Sending an
	// empty systemPrompt would instead select the SDK's minimal prompt.
	params := map[string]any{"hooks": map[string]any{}}
	if n.config.Instructions != "" {
		params["appendSystemPrompt"] = n.config.Instructions
	}
	return n.conn.call(ctx, "initialize", params, nil)
}
func (n *nativeAgent) runClaude(ctx context.Context, prompt string, emit func(Event)) (response Response, err error) {
	output := newClaudeOutput(emit)
	defer func() {
		if err != nil && response.Text == "" && output.output.latest != "" {
			response.Text = output.output.text(output.output.latest)
		}
	}()
	if err := n.conn.send(map[string]any{"type": "user", "session_id": n.conversation, "parent_tool_use_id": nil, "message": map[string]any{"role": "user", "content": prompt}}); err != nil {
		return response, err
	}
	for {
		select {
		case <-ctx.Done():
			return response, ctx.Err()
		case f, ok := <-n.conn.events:
			if !ok {
				return response, n.conn.failure()
			}
			var p struct {
				Type            string                     `json:"type"`
				Subtype         string                     `json:"subtype"`
				SessionID       string                     `json:"session_id"`
				Result          string                     `json:"result"`
				Structured      json.RawMessage            `json:"structured_output"`
				IsError         bool                       `json:"is_error"`
				Usage           json.RawMessage            `json:"usage"`
				Models          map[string]json.RawMessage `json:"modelUsage"`
				Cost            *float64                   `json:"total_cost_usd"`
				ParentToolUseID *string                    `json:"parent_tool_use_id"`
			}
			if json.Unmarshal(f.raw, &p) != nil {
				return response, errors.New("malformed Claude event")
			}
			if p.Type == "system" && p.Subtype == "init" {
				if p.SessionID == "" {
					return response, errors.New("Claude initialization has no conversation identifier")
				}
				if n.conversation != "" && n.conversation != p.SessionID {
					return response, errors.New("Claude unexpectedly changed conversations")
				}
				n.conversation = p.SessionID
			}
			if n.config.StreamOutput && p.ParentToolUseID == nil && p.SessionID == n.conversation && p.Type != "result" {
				if err := output.consume(f.raw); err != nil {
					return response, errors.New("malformed Claude output event")
				}
			}
			if p.Type == "result" && p.ParentToolUseID == nil {
				if p.SessionID == "" || (n.conversation != "" && p.SessionID != n.conversation) {
					return response, errors.New("Claude result conversation mismatch")
				}
				n.conversation = p.SessionID
				if p.Result != "" || (!p.IsError && p.Subtype == "success") {
					response.Text = p.Result
				}
				if n.config.OutputSchema != nil {
					response.Structured = p.Structured
				}
				response.Usage = p.Usage
				response.Accounting = &NativeAccounting{Provider: Claude, Model: n.model, Usage: p.Usage, Models: p.Models, ReportedUSD: p.Cost, Cumulative: true}
				if p.IsError || p.Subtype != "success" {
					return response, errors.New("Claude returned a failed result; inspect native application locally")
				}
				return response, nil
			}
		}
	}
}
