package agents

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Optional no-model checks against unmodified pinned applications. These do not
// log in, load existing conversations, or send user prompts.
func TestOfficialNativeInitializers(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		t.Run(string(p), func(t *testing.T) {
			path := os.Getenv("UNIVERSAL_CONTRACT_" + strings.ToUpper(string(p)))
			if path == "" {
				t.Skip("optional pinned native binary contract check")
			}
			root := t.TempDir()
			if err := PrepareRuntime(root); err != nil {
				t.Fatal(err)
			}
			r := &SDKRuntime{Directory: root}
			env, err := r.environment(p, Subscription)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := verifyVersion(ctx, path, bindings()[p], env); err != nil {
				t.Fatal(err)
			}
			tools, err := openTools(AgentConfig{Provider: p, Tools: []Tool{{Name: "contract_probe", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) {
				t.Error("initialization invoked model tool")
				return nil, nil
			}}}})
			if err != nil {
				t.Fatal(err)
			}
			defer tools.close()
			n := &nativeAgent{config: AgentConfig{Provider: p, Directory: root, Instructions: "Native contract check; no model work."}, tools: tools}
			if p == Claude {
				// The pinned CLI accepts schema constraints alongside bidirectional
				// stream-json initialization, without submitting a model turn.
				n.config.OutputSchema = countOutputSchema()
				n.config.StreamOutput = true
			}
			n.conn, err = openConnection(path, n.arguments(env), env, root, p != Claude, 0, n.callback)
			if err != nil {
				t.Fatal(err)
			}
			defer n.conn.close()
			stop := context.AfterFunc(ctx, n.conn.close)
			defer stop()
			switch p {
			case Codex:
				if err := n.conn.call(ctx, "initialize", map[string]any{"clientInfo": map[string]any{"name": "universal-contract", "version": "1"}, "capabilities": map[string]any{"experimentalApi": true}}, nil); err != nil {
					t.Fatal(err)
				}
				if err := n.conn.notify("initialized", map[string]any{}); err != nil {
					t.Fatal(err)
				}
				var response struct {
					Thread struct {
						ID string `json:"id"`
					} `json:"thread"`
				}
				// New-thread creation configures MCP but does not submit a model turn.
				params := map[string]any{"cwd": root, "developerInstructions": n.config.Instructions, "config": map[string]any{"mcp_servers.universal": map[string]any{"url": tools.url, "http_headers": map[string]any{"Authorization": "Bearer " + tools.token}}}}
				if err := n.conn.call(ctx, "thread/start", params, &response); err != nil {
					t.Fatal(err)
				}
				if response.Thread.ID == "" {
					t.Fatal("missing official thread ID")
				}
			case Claude:
				if err := n.initClaude(ctx); err != nil {
					t.Fatal(err)
				}
			case Antigravity:
				var response struct {
					ProtocolVersion   int `json:"protocolVersion"`
					AgentCapabilities struct {
						MCP struct {
							HTTP bool `json:"http"`
						} `json:"mcpCapabilities"`
						Meta struct {
							Antigravity struct {
								SystemPrompt struct {
									Append bool `json:"append"`
								} `json:"systemPrompt"`
							} `json:"antigravity"`
						} `json:"_meta"`
					} `json:"agentCapabilities"`
				}
				if err := n.conn.call(ctx, "initialize", map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}, "clientInfo": map[string]any{"name": "universal-contract", "version": "1"}}, &response); err != nil {
					t.Fatal(err)
				}
				if response.ProtocolVersion != 1 || !response.AgentCapabilities.MCP.HTTP || !response.AgentCapabilities.Meta.Antigravity.SystemPrompt.Append {
					t.Fatal("official ACP capabilities changed")
				}
			}
			if entries, _ := filepath.Glob(filepath.Join(root, "providers", "*")); len(entries) != 0 {
				t.Fatal("contract test installed runtimes")
			}
		})
	}
}
