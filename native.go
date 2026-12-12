package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
)

func nativeObject(native map[string]any, key string) map[string]any {
	if v, ok := native[key].(map[string]any); ok {
		return clone(v)
	}
	return make(map[string]any)
}
func validateNative(c AgentConfig) error {
	if _, err := compileOutputSchema(c.OutputSchema); err != nil {
		return err
	}
	return validateNativeOptions(c)
}

// This SDK-owned conflict is recognized by both public construction and native
// initialization. Keep its category and safe diagnostic identical at each entry.
func outputSchemaOwnershipError() error {
	return &Error{Kind: ErrOwnershipConflict, Provider: Codex, Operation: "configure", message: "OutputSchema conflicts with Native.turn.outputSchema"}
}

// validateNativeOptions checks the remaining options after schema compilation.
func validateNativeOptions(c AgentConfig) (err error) {
	defer func() {
		err = nativeFailure(c.Provider, "configure", err)
	}()
	if c.Provider != Codex && c.Provider != Claude && c.Provider != Antigravity {
		return typed(ErrUnsupportedFeature, "unsupported native provider")
	}
	if c.Billing != "" && c.Billing != UnknownBilling && c.Billing != Subscription && c.Billing != API {
		return typed(ErrUnsupportedFeature, "unsupported billing mode")
	}
	if c.OutputSchema != nil {
		if c.Provider == Antigravity {
			return ErrUnsupportedOutputSchema
		}
		if _, exists := nativeObject(c.Native, "turn")["outputSchema"]; c.Provider == Codex && exists {
			return outputSchemaOwnershipError()
		}
	}
	allowed := map[Provider]map[string]bool{
		Codex:       {"thread": true, "turn": true},
		Claude:      {"permissionMode": true, "tools": true, "settingSources": true, "effort": true, "maxTurns": true, "plugins": true},
		Antigravity: {"agent": true},
	}
	for key := range c.Native {
		if !allowed[c.Provider][key] {
			return typed(ErrUnsupportedFeature, "unsupported Native option; use SDKRuntime.Env, AgentConfig fields, and reviewed native options in sdks/")
		}
	}
	if c.Provider == Codex {
		sections := map[string]map[string]bool{
			"thread": {"approvalPolicy": true, "approvalsReviewer": true, "sandbox": true, "serviceTier": true, "config": true},
			"turn":   {"effort": true, "summary": true, "outputSchema": true},
		}
		if v, exists := nativeObject(c.Native, "thread")["config"]; exists {
			config, ok := v.(map[string]any)
			if !ok {
				return typed(ErrUnsupportedFeature, "Native.thread.config must be an object")
			}
			features := map[string]bool{"features.shell_tool": true, "features.unified_exec": true, "features.js_repl": true, "features.code_mode": true, "features.multi_agent": true, "features.multi_agent_v2": true}
			for key, v := range config {
				if !features[key] {
					return typed(ErrUnsupportedFeature, "unsupported Native.thread.config option; only reviewed tool feature switches are supported")
				}
				if _, ok := v.(bool); !ok {
					return typed(ErrUnsupportedFeature, fmt.Sprintf("Native.thread.config.%s must be boolean", key))
				}
			}
		}
		for section, keys := range sections {
			if v, exists := c.Native[section]; exists {
				obj, ok := v.(map[string]any)
				if !ok {
					return typed(ErrUnsupportedFeature, fmt.Sprintf("Native.%s must be an object", section))
				}
				for key := range obj {
					if !keys[key] {
						return typed(ErrUnsupportedFeature, fmt.Sprintf("unsupported or conflicting Native.%s option; use AgentConfig fields and consult sdks/codex.md", section))
					}
				}
			}
		}
	}
	if c.Provider == Claude {
		if v, ok := c.Native["permissionMode"]; ok {
			if v != "default" && v != "plan" && v != "acceptEdits" && v != "dontAsk" {
				return typed(ErrUnsupportedFeature, "unsupported Native.permissionMode; bypass modes conflict with typed approvals")
			}
		}
		for _, key := range []string{"tools", "settingSources", "plugins"} {
			if v, ok := c.Native[key]; ok {
				if _, err := stringList(v); err != nil {
					return typed(ErrUnsupportedFeature, fmt.Sprintf("Native.%s must be a string array", key))
				}
			}
		}
		if v, ok := c.Native["effort"]; ok {
			s, ok := v.(string)
			if !ok || !contains([]string{"low", "medium", "high", "xhigh", "max"}, s) {
				return typed(ErrUnsupportedFeature, "Native.effort must be low, medium, high, xhigh or max")
			}
		}
		if v, ok := c.Native["maxTurns"]; ok {
			b, _ := json.Marshal(v)
			var n int
			if json.Unmarshal(b, &n) != nil || n < 1 {
				return typed(ErrUnsupportedFeature, "Native.maxTurns must be a positive integer")
			}
		}
	}
	if c.Provider == Antigravity {
		if v, ok := c.Native["agent"]; ok {
			if s, ok := v.(string); !ok || s == "" {
				return typed(ErrUnsupportedFeature, "Native.agent must be a nonempty string")
			}
		}
	}
	return nil
}
func stringList(v any) ([]string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var list []string
	err = json.Unmarshal(b, &list)
	return list, err
}
func contains(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}
func (n *nativeAgent) arguments(env []string) []string {
	switch n.config.Provider {
	case Codex:
		return []string{"app-server"}
	case Antigravity:
		args := []string{"acp", "--stdio", "--app-data-dir", envValue(env, "ANTIGRAVITY_APP_DATA_DIR")}
		if agent, ok := n.config.Native["agent"].(string); ok {
			args = append(args, "--agent", agent)
		}
		return args
	default:
		args := []string{"--print", "--output-format", "stream-json", "--input-format", "stream-json", "--verbose", "--permission-prompt-tool=stdio"}
		if n.config.StreamOutput {
			args = append(args, "--include-partial-messages")
		}
		if n.config.OutputSchema != nil {
			schema, _ := json.Marshal(n.config.OutputSchema)
			args = append(args, "--json-schema", string(schema))
		}
		if n.config.Model != "" {
			args = append(args, "--model", n.config.Model)
		}
		for _, pair := range [][2]string{{"permissionMode", "--permission-mode"}, {"effort", "--effort"}, {"maxTurns", "--max-turns"}} {
			if v, ok := n.config.Native[pair[0]]; ok {
				args = append(args, pair[1], fmt.Sprint(v))
			}
		}
		for _, pair := range [][2]string{{"tools", "--tools"}, {"settingSources", "--setting-sources"}} {
			if v, ok := n.config.Native[pair[0]]; ok {
				list, _ := stringList(v)
				args = append(args, pair[1], strings.Join(list, ","))
			}
		}
		if v, ok := n.config.Native["plugins"]; ok {
			list, _ := stringList(v)
			for _, path := range list {
				args = append(args, "--plugin-dir", path)
			}
		}
		if len(n.tools.tools()) > 0 {
			mcp, _ := json.Marshal(map[string]any{"mcpServers": map[string]any{"universal": map[string]any{"type": "http", "url": n.tools.url, "headers": map[string]any{"Authorization": "Bearer " + n.tools.token}}}})
			args = append(args, "--mcp-config", string(mcp), "--allowedTools", "mcp__universal__*")
		}
		return args
	}
}

func (n *nativeAgent) callback(parent context.Context, f wireFrame) (any, error) {
	switch n.config.Provider {
	case Codex:
		switch f.Method {
		case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
			allow, err := n.tools.approval(parent, f.Method, "", f.Params)
			decision := "decline"
			if allow {
				decision = "accept"
			}
			return map[string]any{"decision": decision}, err
		case "item/permissions/requestApproval":
			allow, err := n.tools.approval(parent, f.Method, "", f.Params)
			permissions := json.RawMessage(`{}`)
			if allow {
				var p struct {
					Permissions json.RawMessage `json:"permissions"`
				}
				if json.Unmarshal(f.Params, &p) != nil {
					return nil, errors.New("invalid permissions")
				}
				permissions = p.Permissions
			}
			return map[string]any{"permissions": permissions, "scope": "turn"}, err
		case "item/tool/requestUserInput":
			return n.codexQuestion(parent, f.Params)
		case "mcpServer/elicitation/request":
			return map[string]any{"action": "decline"}, nil
		}
	case Claude:
		var p struct {
			Subtype  string          `json:"subtype"`
			ToolName string          `json:"tool_name"`
			Input    json.RawMessage `json:"input"`
		}
		if json.Unmarshal(f.Request, &p) != nil {
			return nil, errors.New("invalid Claude request")
		}
		if p.Subtype == "can_use_tool" {
			if p.ToolName == "AskUserQuestion" {
				return n.claudeQuestion(parent, p.Input)
			}
			allow, err := n.tools.approval(parent, p.Subtype, p.ToolName, p.Input)
			if allow {
				return map[string]any{"behavior": "allow", "updatedInput": p.Input}, err
			}
			return map[string]any{"behavior": "deny", "message": "Request denied by host"}, err
		}
	case Antigravity:
		if f.Method == "session/request_permission" {
			var p struct {
				SessionID string `json:"sessionId"`
				Options   []struct {
					OptionID string `json:"optionId"`
					Kind     string `json:"kind"`
				} `json:"options"`
			}
			if json.Unmarshal(f.Params, &p) != nil || p.SessionID != n.conversation {
				return nil, errors.New("invalid ACP permission request")
			}
			allow, err := n.tools.approval(parent, f.Method, "", f.Params)
			kind := "reject_once"
			if allow {
				kind = "allow_once"
			}
			for _, option := range p.Options {
				if option.Kind == kind {
					return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": option.OptionID}}, err
				}
			}
			return map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, err
		}
	}
	return nil, errors.New("unsupported native callback")
}

func workingDirectory(c AgentConfig) (string, error) {
	path := c.Directory
	if path == "" {
		path = "."
	}
	return filepath.Abs(path)
}
