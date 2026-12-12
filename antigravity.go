package agents

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
)

func (n *nativeAgent) initAntigravity(ctx context.Context, env []string, billing BillingMode) error {
	var init struct {
		ProtocolVersion int `json:"protocolVersion"`
		AuthMethods     []struct {
			ID string `json:"id"`
		} `json:"authMethods"`
		AgentInfo struct {
			Version string `json:"version"`
		} `json:"agentInfo"`
		AgentCapabilities struct {
			Prompt struct {
				Image           *bool `json:"image"`
				EmbeddedContext *bool `json:"embeddedContext"`
			} `json:"promptCapabilities"`
			MCP struct {
				HTTP *bool `json:"http"`
			} `json:"mcpCapabilities"`
			Meta struct {
				Antigravity struct {
					SystemPrompt struct {
						Append *bool `json:"append"`
					} `json:"systemPrompt"`
				} `json:"antigravity"`
			} `json:"_meta"`
		} `json:"agentCapabilities"`
	}
	if err := n.conn.call(ctx, "initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}, "clientInfo": map[string]any{"name": "universal-ai-sdk", "version": "2"}}, &init); err != nil {
		return err
	}
	if init.ProtocolVersion != 1 || init.AgentInfo.Version != "1.5.28" {
		return typed(ErrProtocolFailure, "unsupported Antigravity ACP binding")
	}
	n.promptImages = advertisedTrue(init.AgentCapabilities.Prompt.Image)
	n.promptResources = advertisedTrue(init.AgentCapabilities.Prompt.EmbeddedContext)
	n.observeCapability(FeatureImages, init.AgentCapabilities.Prompt.Image, "initialize.agentCapabilities.promptCapabilities.image")
	n.observeCapability(FeatureResources, init.AgentCapabilities.Prompt.EmbeddedContext, "initialize.agentCapabilities.promptCapabilities.embeddedContext")
	n.observeCapability(FeatureHTTPTools, init.AgentCapabilities.MCP.HTTP, "initialize.agentCapabilities.mcpCapabilities.http")
	n.observeCapability(FeatureInstructions, init.AgentCapabilities.Meta.Antigravity.SystemPrompt.Append, "initialize.agentCapabilities._meta.antigravity.systemPrompt.append")
	if n.config.Instructions != "" && !advertisedTrue(init.AgentCapabilities.Meta.Antigravity.SystemPrompt.Append) {
		return typed(ErrUnavailable, "Antigravity does not advertise prompt-append support")
	}
	if billing == API {
		method := "gemini-api-key"
		if envValue(env, "GOOGLE_GENAI_USE_VERTEXAI") == "true" || envValue(env, "GOOGLE_APPLICATION_CREDENTIALS") != "" {
			method = "agent-platform"
		}
		advertised := false
		for _, m := range init.AuthMethods {
			if m.ID == method {
				advertised = true
			}
		}
		if !advertised {
			return typed(ErrUnavailable, "Antigravity does not advertise the requested API authentication method")
		}
		if err := n.conn.call(ctx, "authenticate", map[string]any{"methodId": method}, nil); err != nil {
			return err
		}
	}
	cwd, err := workingDirectory(n.config)
	if err != nil {
		return err
	}
	servers := []any{}
	if len(n.tools.tools()) > 0 {
		if !advertisedTrue(init.AgentCapabilities.MCP.HTTP) {
			return typed(ErrUnavailable, "Antigravity does not advertise HTTP MCP support")
		}
		servers = append(servers, map[string]any{"type": "http", "name": "universal", "url": n.tools.url, "headers": []map[string]any{{"name": "Authorization", "value": "Bearer " + n.tools.token}}})
	}
	params := map[string]any{"cwd": cwd, "mcpServers": servers}
	if n.config.Instructions != "" {
		params["_meta"] = map[string]any{"antigravity": map[string]any{"systemPrompt": map[string]any{"append": n.config.Instructions}}}
	}
	var session struct {
		SessionID string `json:"sessionId"`
		Models    *struct {
			AvailableModels *[]struct {
				ModelID string `json:"modelId"`
			} `json:"availableModels"`
		} `json:"models"`
	}
	if err := n.conn.call(ctx, "session/new", params, &session); err != nil {
		return err
	}
	if session.SessionID == "" {
		return typed(ErrProtocolFailure, "Antigravity session response has no identifier")
	}
	n.conversation = session.SessionID
	if n.config.Model != "" {
		found := false
		if session.Models != nil && session.Models.AvailableModels != nil {
			for _, m := range *session.Models.AvailableModels {
				if m.ModelID == n.config.Model {
					found = true
				}
			}
		}
		if session.Models != nil && session.Models.AvailableModels != nil {
			n.observeCapability(FeatureModelSelection, &found, "session/new.models.availableModels; requested model membership")
		}
		if session.Models != nil && session.Models.AvailableModels != nil && !found {
			return typed(ErrModelUnavailable, "requested model is unavailable in Antigravity ACP's advertised catalog; partner models cannot be assumed available")
		}
		if err := n.conn.call(ctx, "session/set_model", map[string]any{"sessionId": n.conversation, "modelId": n.config.Model}, nil); err != nil {
			return err
		}
	}
	return nil
}
func (n *nativeAgent) runAntigravity(ctx context.Context, input []map[string]any, emit func(Event), turnScope *nativeTurnScope) (response Response, err error) {
	var answer strings.Builder
	defer func() { response.Text = answer.String() }()
	output := newNativeOutput(emit)
	type operationState struct{ kind, status string }
	operations := make(map[string]operationState)
	// ACP returns the prompt result only after the streamed session/update frames.
	// Keep consuming those frames while the RPC is pending.
	type result struct {
		StopReason string          `json:"stopReason"`
		Usage      json.RawMessage `json:"usage"`
	}
	type completed struct {
		value result
		err   error
	}
	done := make(chan completed, 1)
	go func() {
		var value result
		err := n.conn.call(ctx, "session/prompt", map[string]any{"sessionId": n.conversation, "prompt": input}, &value)
		if err == nil {
			err = n.router.synchronize(ctx)
		}
		done <- completed{value, err}
	}()
	consume := func(f wireFrame) error {
		if f.Method != "session/update" {
			return nil
		}
		var p struct {
			SessionID string `json:"sessionId"`
			Update    struct {
				Kind       string          `json:"sessionUpdate"`
				ToolCallID string          `json:"toolCallId"`
				ToolKind   string          `json:"kind"`
				Status     *string         `json:"status"`
				Content    json.RawMessage `json:"content"`
				Cost       *struct {
					Amount   *float64 `json:"amount"`
					Currency string   `json:"currency"`
				} `json:"cost"`
			} `json:"update"`
		}
		if json.Unmarshal(f.Params, &p) != nil {
			return typed(ErrProtocolFailure, "malformed ACP update")
		}
		if p.SessionID != n.conversation {
			return nil
		}
		switch p.Update.Kind {
		case "agent_message_chunk":
			// Message chunks contain one block; tool-call content is an array
			// of tool results and must stay outside this answer decoder.
			var content struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if json.Unmarshal(p.Update.Content, &content) != nil {
				return typed(ErrProtocolFailure, "malformed ACP message content")
			}
			if content.Type == "text" {
				answer.WriteString(content.Text)
				if n.config.StreamOutput {
					output.output(EventOutputDelta, "answer", 0, content.Text, "")
				}
			}
		case "tool_call", "tool_call_update":
			if n.config.StreamOutput && p.Update.ToolCallID != "" {
				state := operations[p.Update.ToolCallID]
				if p.Update.ToolKind != "" || state.kind == "" {
					state.kind = acpProgressKind(p.Update.ToolKind)
				}
				switch {
				case p.Update.Status != nil:
					state.status = progressStatus(*p.Update.Status)
				case p.Update.Kind == "tool_call":
					state.status = "started"
				case state.status == "":
					state.status = "unknown"
				}
				// ACP updates contain only changed fields. An omitted status
				// preserves the operation's known state, including terminal state.
				operations[p.Update.ToolCallID] = state
				output.progress(p.Update.ToolCallID, state.kind, state.status)
			}
		case "usage_update":
			// ACP used/size are context occupancy, never billable input/output tokens.
			if p.Update.Cost != nil && p.Update.Cost.Currency == "USD" {
				response.Accounting = &NativeAccounting{Provider: Antigravity, Model: n.model, ReportedUSD: p.Update.Cost.Amount, Cumulative: true}
			}
		}
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return response, ctx.Err()
		case f, ok := <-turnScope.events:
			if !ok {
				return response, n.conn.failure()
			}
			if err := consume(f); err != nil {
				return response, err
			}
		case ended := <-done:
			// The single reader enqueued all prior updates before delivering the reply.
			for {
				select {
				case f, ok := <-turnScope.events:
					if !ok {
						return response, n.conn.failure()
					}
					if err := consume(f); err != nil {
						return response, err
					}
				default:
					if ended.err != nil {
						return response, ended.err
					}
					if ended.value.StopReason == "cancelled" {
						return response, typed(ErrInterrupted, "native prompt interrupted")
					}
					if ended.value.StopReason != "end_turn" {
						return response, errors.New("Antigravity prompt did not complete normally")
					}
					if n.config.StreamOutput {
						output.output(EventOutputMessage, "answer", 0, answer.String(), "")
					}
					return response, nil
				}
			}
		}
	}
}

func acpProgressKind(kind string) string {
	switch kind {
	case "read", "edit", "delete", "move", "search", "execute", "fetch", "switch_mode", "other":
		return kind
	default:
		return "tool"
	}
}

func advertisedTrue(v *bool) bool { return v != nil && *v }
