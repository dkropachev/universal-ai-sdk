package agents

import (
	"context"
	"encoding/json"
)

func (n *nativeAgent) codexAccount(ctx context.Context, env []string, billing BillingMode) error {
	if err := n.conn.call(ctx, "initialize", map[string]any{"clientInfo": map[string]any{"name": "universal-ai-sdk", "version": "2"}, "capabilities": map[string]any{"experimentalApi": true}}, nil); err != nil {
		return err
	}
	if err := n.conn.notify("initialized", map[string]any{}); err != nil {
		return err
	}
	if billing == API {
		key := envValue(env, "CODEX_API_KEY")
		if key == "" {
			key = envValue(env, "OPENAI_API_KEY")
		}
		if key == "" {
			return typed(ErrAuthenticationRequired, "Codex API billing requires OPENAI_API_KEY or CODEX_API_KEY")
		}
		if err := n.conn.call(ctx, "account/login/start", map[string]any{"type": "apiKey", "apiKey": key}, nil); err != nil {
			return err
		}
	}
	var status struct {
		Account *struct {
			Type string `json:"type"`
		} `json:"account"`
		RequiresOpenAIAuth bool `json:"requiresOpenaiAuth"`
	}
	if err := n.conn.call(ctx, "account/read", map[string]any{"refreshToken": true}, &status); err != nil {
		return err
	}
	if status.Account == nil {
		if status.RequiresOpenAIAuth {
			return typed(ErrAuthenticationRequired, "Codex authentication required")
		}
		return typed(ErrNativeFailure, "native account unavailable")
	}
	if billing == Subscription && status.Account.Type != "chatgpt" {
		return typed(ErrOwnershipConflict, "Codex subscription billing requires native ChatGPT login; cached API authentication conflicts")
	}
	if billing == API && status.Account.Type != "apiKey" {
		return typed(ErrOwnershipConflict, "Codex native account is not using explicitly requested API billing")
	}
	return nil
}
func (n *nativeAgent) initCodex(ctx context.Context, env []string, billing BillingMode) error {
	if err := n.codexAccount(ctx, env, billing); err != nil {
		return err
	}
	params := nativeObject(n.config.Native, "thread")
	if n.config.Model != "" {
		params["model"] = n.config.Model
	}
	if n.config.Directory != "" {
		params["cwd"] = n.config.Directory
	}
	if n.config.Instructions != "" {
		params["developerInstructions"] = n.config.Instructions
	}
	if len(n.tools.tools()) > 0 {
		// Registering a Go handler authorizes its execution, as with Claude's
		// allowedTools. Scope this to the private server and its explicit catalog.
		var names []string
		for _, tool := range n.tools.tools() {
			names = append(names, tool.Name)
		}
		config := nativeObject(params, "config")
		config["mcp_servers.universal"] = map[string]any{
			"url": n.tools.url, "http_headers": map[string]any{"Authorization": "Bearer " + n.tools.token},
			"enabled_tools": names, "default_tools_approval_mode": "approve",
		}
		params["config"] = config
	}
	var result struct {
		Thread struct {
			ID string `json:"id"`
		} `json:"thread"`
		Model string `json:"model"`
	}
	if err := n.conn.call(ctx, "thread/start", params, &result); err != nil {
		return err
	}
	if result.Thread.ID == "" {
		return typed(ErrProtocolFailure, "Codex thread response has no identifier")
	}
	n.conversation = result.Thread.ID
	if result.Model != "" {
		n.model = result.Model
	}
	return nil
}
func (n *nativeAgent) runCodex(ctx context.Context, input []map[string]any, emit func(Event), turnScope *nativeTurnScope) (response Response, err error) {
	scope := n.beginQuestionTurn(ctx)
	defer n.endQuestionTurn(scope)
	params := nativeObject(n.config.Native, "turn")
	if n.config.OutputSchema != nil {
		params["outputSchema"] = n.config.OutputSchema
	}
	params["threadId"] = n.conversation
	params["input"] = input
	var started struct {
		Turn struct {
			ID string `json:"id"`
		} `json:"turn"`
	}
	if err := n.conn.call(ctx, "turn/start", params, &started); err != nil {
		return response, err
	}
	if started.Turn.ID == "" {
		return response, typed(ErrProtocolFailure, "Codex turn response has no identifier")
	}
	if err := n.router.bindTurn(turnScope, started.Turn.ID); err != nil {
		return response, err
	}
	scope.turn = started.Turn.ID
	close(scope.ready)
	var last, final string
	output := newNativeOutput(emit)
	// Materialize partial text once on failure, not for every incoming delta.
	defer func() {
		if err != nil && output.latest != "" {
			response.Text = output.text(output.latest)
		}
	}()
	for {
		select {
		case <-ctx.Done():
			// Closing the connection terminates uncertain work. Never replay it.
			return response, ctx.Err()
		case f, ok := <-turnScope.events:
			if !ok {
				return response, n.conn.failure()
			}
			var p struct {
				ThreadID string `json:"threadId"`
				TurnID   string `json:"turnId"`
				ItemID   string `json:"itemId"`
				Delta    string `json:"delta"`
				Item     struct {
					ID     string `json:"id"`
					Type   string `json:"type"`
					Text   string `json:"text"`
					Phase  string `json:"phase"`
					Status string `json:"status"`
				} `json:"item"`
				Turn struct {
					ID     string          `json:"id"`
					Status string          `json:"status"`
					Error  json.RawMessage `json:"error"`
				} `json:"turn"`
				TokenUsage struct {
					Total json.RawMessage `json:"total"`
				} `json:"tokenUsage"`
			}
			if json.Unmarshal(f.Params, &p) != nil {
				return response, typed(ErrProtocolFailure, "malformed Codex notification")
			}
			if p.ThreadID != "" && p.ThreadID != n.conversation {
				continue
			}
			if p.TurnID != "" && p.TurnID != started.Turn.ID {
				continue
			}
			switch f.Method {
			case "item/agentMessage/delta":
				if n.config.StreamOutput && p.ItemID != "" {
					output.output(EventOutputDelta, p.ItemID, 0, p.Delta, "")
				}
			case "item/started":
				if n.config.StreamOutput && p.Item.ID != "" {
					if p.Item.Type == "agentMessage" {
						output.message(p.Item.ID).phase = outputPhase(p.Item.Phase)
					} else if kind := codexProgressKind(p.Item.Type); kind != "" {
						output.progress(p.Item.ID, kind, "started")
					}
				}
			case "item/mcpToolCall/progress":
				if n.config.StreamOutput && p.ItemID != "" {
					// Native progress.message is arbitrary tool text, not metadata.
					output.progress(p.ItemID, "mcp_tool", "running")
				}
			case "item/completed":
				if p.Item.Type == "agentMessage" {
					last = p.Item.Text
					if p.Item.Phase == "final_answer" {
						final = last
					}
					if n.config.StreamOutput && p.Item.ID != "" {
						output.output(EventOutputMessage, p.Item.ID, 0, p.Item.Text, p.Item.Phase)
					}
				} else if n.config.StreamOutput && p.Item.ID != "" {
					if kind := codexProgressKind(p.Item.Type); kind != "" {
						status := p.Item.Status
						if status == "" {
							status = "completed"
						}
						output.progress(p.Item.ID, kind, progressStatus(status))
					}
				}
			case "thread/tokenUsage/updated":
				response.Usage = codexCumulativeUsage(p.TokenUsage.Total)
				response.Accounting = &NativeAccounting{Provider: Codex, Model: n.model, Usage: response.Usage, Cumulative: true}
			case "turn/completed":
				if p.Turn.ID != started.Turn.ID {
					continue
				}
				if p.Turn.Status == "completed" || response.Text == "" {
					response.Text = final
					if response.Text == "" {
						response.Text = last
					}
				}
				if p.Turn.Status != "completed" {
					kind := ErrNativeFailure
					if p.Turn.Status == "interrupted" {
						kind = ErrInterrupted
					} else {
						var failure struct {
							Info json.RawMessage `json:"codexErrorInfo"`
						}
						if json.Unmarshal(p.Turn.Error, &failure) == nil {
							kind = codexErrorKind(failure.Info)
						}
					}
					return response, typed(kind, "native turn failed or was interrupted; inspect the native application locally")
				}
				if n.config.OutputSchema != nil {
					response.Structured = json.RawMessage(response.Text)
				}
				return response, nil
			}
		}
	}
}

func progressStatus(status string) string {
	switch status {
	case "failed":
		return "failed"
	case "declined":
		return "denied"
	case "inProgress", "in_progress":
		return "running"
	case "pending":
		return "started"
	case "completed":
		return "completed"
	default:
		return "unknown"
	}
}

func codexProgressKind(kind string) string {
	switch kind {
	case "commandExecution":
		return "command"
	case "fileChange":
		return "file_change"
	case "mcpToolCall":
		return "mcp_tool"
	case "dynamicToolCall":
		return "tool"
	case "webSearch":
		return "web_search"
	case "contextCompaction":
		return "compaction"
	default:
		return ""
	}
}
func codexCumulativeUsage(total json.RawMessage) json.RawMessage {
	values := object(total)
	usage := map[string]any{}
	for target, source := range map[string]string{"input_tokens": "inputTokens", "cached_input_tokens": "cachedInputTokens", "cache_write_input_tokens": "cacheWriteInputTokens", "output_tokens": "outputTokens", "reasoning_output_tokens": "reasoningOutputTokens"} {
		usage[target] = counter(values, source)
		if source == "cacheWriteInputTokens" && len(values[source]) == 0 {
			usage[target] = 0
		}
	}
	result, _ := json.Marshal(usage)
	return result
}

func codexErrorKind(info json.RawMessage) ErrorKind {
	var value string
	if json.Unmarshal(info, &value) != nil {
		return ErrNativeFailure
	}
	switch value {
	case "unauthorized":
		return ErrAuthenticationRequired
	case "modelNotFound":
		return ErrModelUnavailable
	}
	return ErrNativeFailure
}
