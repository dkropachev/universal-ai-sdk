package agents

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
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

func TestNativeOptionDiagnosticsPreserveTrustedReasons(t *testing.T) {
	const secret = "secret-credential"
	cases := []struct {
		name   string
		config AgentConfig
		reason string
		kind   ErrorKind
	}{
		{"positive maxTurns", AgentConfig{Provider: Claude, Native: map[string]any{"maxTurns": 0}}, "Native.maxTurns must be a positive integer", ErrUnsupportedFeature},
		{"maxTurns secret value", AgentConfig{Provider: Claude, Native: map[string]any{"maxTurns": secret}}, "Native.maxTurns must be a positive integer", ErrUnsupportedFeature},
		{"tools array", AgentConfig{Provider: Claude, Native: map[string]any{"tools": []any{secret, 1}}}, "Native.tools must be a string array", ErrUnsupportedFeature},
		{"settings array", AgentConfig{Provider: Claude, Native: map[string]any{"settingSources": secret}}, "Native.settingSources must be a string array", ErrUnsupportedFeature},
		{"plugins marshal failure", AgentConfig{Provider: Claude, Native: map[string]any{"plugins": secretNativeJSON{}}}, "Native.plugins must be a string array", ErrUnsupportedFeature},
		{"effort range", AgentConfig{Provider: Claude, Native: map[string]any{"effort": secret}}, "Native.effort must be low, medium, high, xhigh or max", ErrUnsupportedFeature},
		{"thread object", AgentConfig{Provider: Codex, Native: map[string]any{"thread": secret}}, "Native.thread must be an object", ErrUnsupportedFeature},
		{"config object", AgentConfig{Provider: Codex, Native: map[string]any{"thread": map[string]any{"config": secret}}}, "Native.thread.config must be an object", ErrUnsupportedFeature},
		{"reviewed switch boolean", AgentConfig{Provider: Codex, Native: map[string]any{"thread": map[string]any{"config": map[string]any{"features.shell_tool": secret}}}}, "Native.thread.config.features.shell_tool must be boolean", ErrUnsupportedFeature},
		{"arbitrary config key", AgentConfig{Provider: Codex, Native: map[string]any{"thread": map[string]any{"config": map[string]any{secret: secret}}}}, "unsupported Native.thread.config option", ErrUnsupportedFeature},
		{"arbitrary option key", AgentConfig{Provider: Claude, Native: map[string]any{secret: secret}}, "unsupported Native option", ErrUnsupportedFeature},
		{"arbitrary thread key", AgentConfig{Provider: Codex, Native: map[string]any{"thread": map[string]any{secret: secret}}}, "unsupported or conflicting Native.thread option", ErrUnsupportedFeature},
		{"agent nonempty", AgentConfig{Provider: Antigravity, Native: map[string]any{"agent": 0}}, "Native.agent must be a nonempty string", ErrUnsupportedFeature},
		{"schema conflict", AgentConfig{Provider: Codex, OutputSchema: map[string]any{"type": "object"}, Native: map[string]any{"turn": map[string]any{"outputSchema": secret}}}, "OutputSchema conflicts with Native.turn.outputSchema", ErrOwnershipConflict},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Invalid options reject before environment setup. Exercise both the local
			// validator and the public Start boundary that performs a second safe wrap.
			for _, check := range []func() error{
				func() error { return validateNativeOptions(tc.config) },
				func() error {
					return (&SDKRuntime{}).Start(context.Background(), Request{AgentID: "a", Agent: tc.config})
				},
			} {
				err := check()
				if !errors.Is(err, tc.kind) || !strings.Contains(err.Error(), tc.reason) {
					t.Fatalf("diagnostic: %v, want %v / %s", err, tc.kind, tc.reason)
				}
				var sdkErr *Error
				if !errors.As(err, &sdkErr) || sdkErr.Provider != tc.config.Provider {
					t.Fatalf("missing safe context: %v", err)
				}
				assertSafeErrorTree(t, err)
			}
		})
	}
	for _, config := range []AgentConfig{
		{Provider: Claude, Native: map[string]any{"maxTurns": 1, "tools": []string{"Read"}, "settingSources": []string{"project"}, "plugins": []string{}, "effort": "high"}},
		{Provider: Codex, Native: map[string]any{"thread": map[string]any{"config": map[string]any{"features.shell_tool": false}}, "turn": map[string]any{"effort": "low"}}},
		{Provider: Antigravity, Native: map[string]any{"agent": "reviewed"}},
	} {
		if err := validateNativeOptions(config); err != nil {
			t.Fatal("valid options rejected", err)
		}
	}
}

type secretNativeJSON struct{}

func (secretNativeJSON) MarshalJSON() ([]byte, error) {
	return nil, errors.New("secret-credential arbitrary marshal failure")
}

func TestNativeConstructorCategoryParity(t *testing.T) {
	for _, tc := range []struct {
		name     string
		config   AgentConfig
		kind     ErrorKind
		sentinel error
	}{
		{"schema ownership", AgentConfig{Provider: Codex, OutputSchema: map[string]any{"type": "object"}, Native: map[string]any{"turn": map[string]any{"outputSchema": map[string]any{"secret-credential": true}}}}, ErrOwnershipConflict, nil},
		{"schema ownership arbitrary value", AgentConfig{Provider: Codex, OutputSchema: map[string]any{"type": "object"}, Native: map[string]any{"turn": map[string]any{"outputSchema": "secret-credential"}}}, ErrOwnershipConflict, nil},
		{"invalid output schema", AgentConfig{Provider: Codex, OutputSchema: map[string]any{"type": "secret-credential"}}, ErrUnsupportedFeature, ErrInvalidOutputSchema},
		{"unsupported output schema", AgentConfig{Provider: Antigravity, OutputSchema: map[string]any{"type": "object"}}, ErrUnsupportedFeature, ErrUnsupportedOutputSchema},
		{"unknown provider", AgentConfig{Provider: "secret-credential"}, ErrUnsupportedFeature, nil},
		{"invalid billing", AgentConfig{Provider: Codex, Billing: "secret-credential"}, ErrUnsupportedFeature, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, entry := range []string{"New", "Start"} {
				t.Run(entry, func(t *testing.T) {
					ctx, cancel := contentTestContext(t)
					runtime := &SDKRuntime{}
					var err error
					if entry == "New" {
						var team *Orchestrator
						team, err = New(Options{Backend: runtime, Agents: map[string]AgentConfig{"secret-credential": tc.config}})
						if team != nil {
							contentTestCleanup(t, cancel, team.Close)
						}
					} else {
						err = runtime.Start(ctx, Request{AgentID: "a", Agent: tc.config})
					}
					if !errors.Is(err, tc.kind) {
						t.Fatalf("%s: %v", entry, err)
					}
					if tc.sentinel != nil && !errors.Is(err, tc.sentinel) {
						t.Fatal("legacy matching lost", err)
					}
					var classified *Error
					if !errors.As(err, &classified) || classified.Provider != safeProvider(tc.config.Provider) {
						t.Fatal("safe context lost", err)
					}
					operation := "configure"
					if entry == "Start" {
						operation = "start"
					}
					if classified.Operation != operation {
						t.Fatal("wrong context", err)
					}
					assertSafeErrorTree(t, err)
				})
			}
		})
	}
	// The native constructor has its own trusted serialization diagnostic. Never
	// preserve arbitrary marshal errors merely because they arose during New.
	team, err := New(Options{Backend: &SDKRuntime{}, Agents: map[string]AgentConfig{"secret-credential": {Provider: Claude, Native: map[string]any{"plugins": secretNativeJSON{}}}}})
	if team != nil {
		_, cancel := contentTestContext(t)
		contentTestCleanup(t, cancel, team.Close)
	}
	if !errors.Is(err, ErrUnsupportedFeature) || !strings.Contains(err.Error(), "JSON-serializable") {
		t.Fatal(err)
	}
	assertSafeErrorTree(t, err)
	// Positive native construction remains pure; either schema surface alone is
	// valid. Required custom Backend compatibility and its own errors are intact.
	for _, config := range []AgentConfig{
		{Provider: Codex, OutputSchema: map[string]any{"type": "object"}},
		{Provider: Codex, Native: map[string]any{"turn": map[string]any{"outputSchema": map[string]any{"type": "object"}}}},
	} {
		_, cancel := contentTestContext(t)
		team, err := New(Options{Backend: &SDKRuntime{}, Agents: map[string]AgentConfig{"a": config}})
		if team != nil {
			contentTestCleanup(t, cancel, team.Close)
		}
		if err != nil {
			t.Fatal("valid constructor rejected", err)
		}
	}
	customErr := errors.New("custom backend error remains owned by the backend")
	backend := &lifecycleBackend{backendFunc: func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }, start: func(context.Context, Request) error { return customErr }}
	ctx, cancel := contentTestContext(t)
	team, err = New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex}}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	if _, err := team.Start(ctx, "a"); err != customErr {
		t.Fatal("custom error was reclassified", err)
	}
}
