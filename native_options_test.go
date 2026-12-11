package agents

import (
	"context"
	"encoding/json"
	"testing"
)

func TestReviewedCodexFeatureOverrides(t *testing.T) {
	valid := map[string]any{"features.shell_tool": false, "features.unified_exec": false, "features.js_repl": false, "features.code_mode": false, "features.multi_agent": false, "features.multi_agent_v2": false}
	config := AgentConfig{Provider: Codex, Native: map[string]any{"thread": map[string]any{"config": valid}}}
	if e := validateNative(config); e != nil {
		t.Fatal(e)
	}
	for key, v := range map[string]any{"mcp_servers.universal": map[string]any{}, "model": "override", "features.shell_tool": "false"} {
		config.Native["thread"] = map[string]any{"config": map[string]any{key: v}}
		if e := validateNative(config); e == nil {
			t.Fatalf("accepted unsupported config %s", key)
		}
	}
}

func TestCodexFeatureOverridesPreservedWithMCP(t *testing.T) {
	runtime := fixtureRuntime(t, Codex, "FIXTURE_EXPECT_RESTRICTED_TOOLS=1")
	features := map[string]any{"features.shell_tool": false, "features.unified_exec": false, "features.js_repl": false, "features.code_mode": false, "features.multi_agent": false, "features.multi_agent_v2": false}
	config := AgentConfig{Provider: Codex, Native: map[string]any{"thread": map[string]any{"config": features}}, Tools: []Tool{{Name: "add", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { return 42, nil }}}}
	team, e := New(Options{Backend: runtime, Agents: map[string]AgentConfig{"leaf": config}})
	if e != nil {
		t.Fatal(e)
	}
	defer team.Close()
	result, e := team.Run(context.Background(), "leaf", "tool")
	if e != nil || result.Text != "42" {
		t.Fatal(result, e)
	}
}
