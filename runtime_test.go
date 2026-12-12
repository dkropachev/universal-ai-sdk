package agents

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestNativeFixture runs as a real subprocess. It speaks the documented wire
// protocols and intentionally interleaves callbacks, notifications and replies.
// It uses no JS/Python interpreter and never contacts a model service.
func TestNativeFixture(t *testing.T) {
	if os.Getenv("UNIVERSAL_NATIVE_FIXTURE") != "1" {
		return
	}
	defer os.Exit(0)
	p := Provider(os.Getenv("FIXTURE_PROVIDER"))
	args := os.Args
	if contains(args, "--version") {
		fmt.Println(bindings()[p].VersionOutput)
		return
	}
	if contains(args, "auth") || contains(args, "login") {
		if os.Getenv("FIXTURE_AUTH") == "expired" {
			fmt.Fprintln(os.Stderr, "secret-credential-do-not-log")
			os.Exit(1)
		}
		switch os.Getenv("FIXTURE_AUTH") {
		case "logged_out":
			fmt.Println(`{"loggedIn":false}`)
			os.Exit(1)
		case "logged_out_zero":
			fmt.Println(`{"loggedIn":false}`)
			return
		case "logged_out_other_exit":
			fmt.Println(`{"loggedIn":false,"secret":"secret-credential"}`)
			os.Exit(2)
		case "logged_in_nonzero":
			fmt.Println(`{"loggedIn":true,"secret":"secret-credential"}`)
			os.Exit(1)
		case "logged_in_api":
			fmt.Println(`{"loggedIn":true,"authMethod":"api_key"}`)
			return
		case "missing_status":
			fmt.Println(`{"secret":"secret-credential"}`)
			return
		case "missing_status_nonzero":
			fmt.Println(`{"secret":"secret-credential"}`)
			os.Exit(1)
		case "malformed_status":
			fmt.Println(`not-json secret-credential`)
			return
		case "malformed_status_nonzero":
			fmt.Println(`not-json secret-credential`)
			os.Exit(1)
		case "invalid_status_type":
			fmt.Println(`{"loggedIn":"secret-credential"}`)
			os.Exit(1)
		case "status_hang":
			fmt.Println(`{"loggedIn":false,"secret":"secret-credential"}`)
			if path := os.Getenv("FIXTURE_AUTH_READY"); path != "" {
				if os.WriteFile(path, nil, 0600) != nil {
					os.Exit(9)
				}
			}
			time.Sleep(time.Hour)
		}
		fmt.Println(`{"loggedIn":true,"authMethod":"oauth_token"}`)
		return
	}
	if expected := os.Getenv("FIXTURE_EXPECT_PARTIAL"); expected != "" && p == Claude && contains(args, "--include-partial-messages") != (expected == "1") {
		os.Exit(9)
	}
	decoder := json.NewDecoder(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	send := func(v any) {
		if encoder.Encode(v) != nil {
			os.Exit(2)
		}
	}
	var endpoint, token string
	var outputSchema json.RawMessage
	session := "fixture-" + fmt.Sprint(os.Getpid())
	turns := 0
	var initSeen bool
	for {
		var f map[string]json.RawMessage
		if err := decoder.Decode(&f); err != nil {
			return
		}
		str := func(k string) string { var v string; _ = json.Unmarshal(f[k], &v); return v }
		fixtureRecordQuestionReply(f)
		method := str("method")
		params := object(f["params"])
		reply := func(v any) { send(map[string]any{"jsonrpc": "2.0", "id": f["id"], "result": v}) }
		notify := func(method string, params any) {
			send(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
		}
		if p == Claude {
			if str("type") == "control_request" {
				request := object(f["request"])
				var subtype string
				_ = json.Unmarshal(request["subtype"], &subtype)
				if subtype != "initialize" || request["systemPrompt"] != nil {
					os.Exit(3)
				}
				initSeen = true
				for i, arg := range args {
					if arg == "--json-schema" && i+1 < len(args) {
						outputSchema = json.RawMessage(args[i+1])
					}
					if arg == "--mcp-config" && i+1 < len(args) {
						var config struct {
							Servers map[string]struct {
								URL     string            `json:"url"`
								Headers map[string]string `json:"headers"`
							} `json:"mcpServers"`
						}
						_ = json.Unmarshal([]byte(args[i+1]), &config)
						endpoint = config.Servers["universal"].URL
						token = strings.TrimPrefix(config.Servers["universal"].Headers["Authorization"], "Bearer ")
					}
				}
				fixtureCheckOutputSchema(outputSchema)
				send(map[string]any{"type": "control_response", "response": map[string]any{"subtype": "success", "request_id": str("request_id"), "response": map[string]any{}}})
				continue
			}
			if str("type") != "user" {
				continue
			}
			if !initSeen {
				os.Exit(4)
			}
			var message struct {
				Content json.RawMessage `json:"content"`
			}
			_ = json.Unmarshal(f["message"], &message)
			prompt := fixtureContentText(p, message.Content)
			turns++
			send(map[string]any{"type": "system", "subtype": "init", "session_id": session})
			if fixtureClaudeTerminalCases(prompt, session, send) {
				continue
			}
			if fixtureNativeChildren(p, prompt, session, "", endpoint, token, send) {
				continue
			}
			if fixtureStream(p, prompt, session, "", send, reply) {
				continue
			}
			if fixtureDiscoveryFailure(p, prompt, session, "", send, f["id"]) {
				continue
			}
			text, collaborationFixture := fixtureCollaborationToolCalls(p, prompt, session, fmt.Sprintf("turn-%d", turns), endpoint, token, send)
			if !collaborationFixture {
				text = fixturePrompt(prompt, endpoint, token, send)
			}
			if value, ok := fixtureQuestions(p, prompt, session, "", send, decoder); ok {
				text = value
			}
			if outputSchema != nil && prompt == "structured-missing" {
				// Valid JSON in ordinary text cannot substitute for a missing native
				// structured_output field.
				text = `{"count":999}`
			}
			if prompt == "approval" {
				send(map[string]any{"type": "control_request", "request_id": "approval", "request": map[string]any{"subtype": "can_use_tool", "tool_name": "Bash", "input": map[string]any{"command": "echo test"}}})
				// A keepalive while the host is answering verifies the continuous reader.
				send(map[string]any{"type": "keep_alive"})
				var response map[string]any
				_ = decoder.Decode(&response)
				data, _ := json.Marshal(response)
				text = string(data)
			}
			if outputSchema != nil && contains(args, "--include-partial-messages") {
				fixtureAnswerStream(Claude, text, session, fmt.Sprintf("answer-%d", turns), send)
			}
			result := map[string]any{"type": "result", "subtype": "success", "session_id": session, "parent_tool_use_id": nil, "result": text, "total_cost_usd": float64(turns) * .01, "modelUsage": map[string]any{"test": map[string]any{"inputTokens": 100 * turns, "outputTokens": 20 * turns, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0, "webSearchRequests": 0}}}
			if outputSchema != nil {
				if structured := fixtureStructuredOutput(prompt, turns); structured != nil {
					result["structured_output"] = structured
				}
			}
			send(result)
			continue
		}
		switch method {
		case "initialize":
			initSeen = true
			if p == Antigravity {
				appendSupported := os.Getenv("FIXTURE_NO_APPEND") != "1"
				reply(map[string]any{"protocolVersion": 1, "authMethods": []any{map[string]any{"id": "gemini-api-key"}, map[string]any{"id": "agent-platform"}}, "agentInfo": map[string]any{"version": "1.5.28"}, "agentCapabilities": map[string]any{"promptCapabilities": fixturePromptCapabilities(), "mcpCapabilities": map[string]any{"http": true}, "_meta": map[string]any{"antigravity": map[string]any{"systemPrompt": map[string]any{"append": appendSupported}}}}})
			} else {
				reply(map[string]any{})
			}
			if p == Codex {
				fixtureCodexStringStatuses("", send)
			}
		case "initialized":
		case "account/read":
			if string(params["refreshToken"]) != "true" {
				os.Exit(5)
			}
			if os.Getenv("FIXTURE_AUTH") == "expired" {
				reply(map[string]any{"account": nil, "requiresOpenaiAuth": true})
			} else {
				kind := "chatgpt"
				if os.Getenv("FIXTURE_API") == "1" {
					kind = "apiKey"
				}
				reply(map[string]any{"account": map[string]any{"type": kind}})
			}
		case "account/login/start":
			reply(map[string]any{})
		case "thread/start":
			if !initSeen {
				os.Exit(4)
			}
			config := object(params["config"])
			if os.Getenv("FIXTURE_EXPECT_RESTRICTED_TOOLS") == "1" {
				for _, key := range []string{"features.shell_tool", "features.unified_exec", "features.js_repl", "features.code_mode", "features.multi_agent", "features.multi_agent_v2"} {
					if string(config[key]) != "false" {
						os.Exit(7)
					}
				}
			}
			mcp := object(config["mcp_servers.universal"])
			_ = json.Unmarshal(mcp["url"], &endpoint)
			if endpoint != "" && (string(mcp["default_tools_approval_mode"]) != `"approve"` || mcp["enabled_tools"] == nil) {
				os.Exit(6)
			}
			headers := object(mcp["http_headers"])
			_ = json.Unmarshal(headers["Authorization"], &token)
			token = strings.TrimPrefix(token, "Bearer ")
			fixtureCodexStringStatuses(session, send)
			reply(map[string]any{"thread": map[string]any{"id": session}, "model": "test"})
		case "session/new":
			if !initSeen {
				os.Exit(4)
			}
			var servers []struct {
				URL     string `json:"url"`
				Headers []struct {
					Name  string `json:"name"`
					Value string `json:"value"`
				} `json:"headers"`
			}
			_ = json.Unmarshal(params["mcpServers"], &servers)
			if len(servers) > 0 {
				endpoint = servers[0].URL
				for _, h := range servers[0].Headers {
					if h.Name == "Authorization" {
						token = strings.TrimPrefix(h.Value, "Bearer ")
					}
				}
			}
			if os.Getenv("FIXTURE_NO_MODEL_CATALOG") == "1" {
				reply(map[string]any{"sessionId": session})
			} else {
				reply(map[string]any{"sessionId": session, "models": map[string]any{"availableModels": []any{map[string]any{"modelId": "test"}}}})
			}
		case "session/set_model":
			reply(map[string]any{})
		case "turn/start", "session/prompt":
			turns++
			turn := fmt.Sprintf("turn-%d", turns)
			var prompt string
			if p == Codex {
				outputSchema = params["outputSchema"]
				fixtureCheckOutputSchema(outputSchema)
				prompt = fixtureContentText(p, params["input"])
				reply(map[string]any{"turn": map[string]any{"id": turn}})
			} else {
				prompt = fixtureContentText(p, params["prompt"])
			}
			if p == Codex {
				fixtureCodexStringStatuses(session, send)
			}
			if fixtureNativeChildren(p, prompt, session, turn, endpoint, token, send) {
				continue
			}
			if fixtureStream(p, prompt, session, turn, send, reply) {
				continue
			}
			if fixtureDiscoveryFailure(p, prompt, session, turn, send, f["id"]) {
				continue
			}
			text, collaborationFixture := fixtureCollaborationToolCalls(p, prompt, session, turn, endpoint, token, send)
			if !collaborationFixture {
				text = fixturePrompt(prompt, endpoint, token, send)
			}
			if value, ok := fixtureQuestions(p, prompt, session, turn, send, decoder); ok {
				text = value
			}
			if prompt == "identity" {
				text = session
			}
			if prompt == "approval" {
				var callback any
				if p == Codex {
					callback = map[string]any{"jsonrpc": "2.0", "id": "approve", "method": "item/commandExecution/requestApproval", "params": map[string]any{"threadId": session, "turnId": turn, "command": "echo test"}}
				} else {
					callback = map[string]any{"jsonrpc": "2.0", "id": "approve", "method": "session/request_permission", "params": map[string]any{"sessionId": session, "options": []any{map[string]any{"optionId": "yes", "kind": "allow_once"}, map[string]any{"optionId": "no", "kind": "reject_once"}}}}
				}
				send(callback)
				notify("session/heartbeat", map[string]any{})
				text = fixtureCallbackReply(decoder, send)
			}
			if prompt == "question" && p == Codex {
				send(map[string]any{"id": "question", "method": "item/tool/requestUserInput", "params": map[string]any{"threadId": session, "turnId": turn, "itemId": "ask", "isBlocking": true, "questions": []any{map[string]any{"id": "q", "header": "Language", "question": "Which language?", "options": []any{}}}}})
				var response map[string]any
				_ = decoder.Decode(&response)
				b, _ := json.Marshal(response)
				text = string(b)
			}
			if prompt == "native-error" {
				send(map[string]any{"id": f["id"], "error": map[string]any{"code": -1, "message": "secret-credential-do-not-log"}})
				continue
			}
			if p == Codex {
				if outputSchema != nil {
					text = string(fixtureStructuredOutput(prompt, turns))
					if prompt == "structured-malformed" {
						text = `{"secret-credential-do-not-log":`
					}
				}
				notify("thread/tokenUsage/updated", map[string]any{"threadId": session, "tokenUsage": map[string]any{"total": map[string]any{"inputTokens": 100 * turns, "cachedInputTokens": 10 * turns, "outputTokens": 20 * turns}, "last": map[string]any{"inputTokens": 1}}})
				if outputSchema != nil && os.Getenv("FIXTURE_EXPECT_PARTIAL") == "1" {
					fixtureAnswerStream(Codex, text, session, turn, send)
				} else {
					notify("item/completed", map[string]any{"threadId": session, "turnId": turn, "item": map[string]any{"type": "agentMessage", "id": "answer-" + turn, "text": text, "phase": "final_answer"}})
				}
				notify("turn/completed", map[string]any{"threadId": session, "turn": map[string]any{"id": turn, "status": "completed"}})
			} else {
				notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{"sessionUpdate": "agent_message_chunk", "content": map[string]any{"type": "text", "text": text}}})
				notify("session/update", map[string]any{"sessionId": session, "update": map[string]any{"sessionUpdate": "usage_update", "used": 99999, "size": 200000, "cost": map[string]any{"amount": float64(turns) * .02, "currency": "USD"}}})
				reply(map[string]any{"stopReason": "end_turn"})
			}
		default:
			if f["id"] != nil {
				reply(map[string]any{})
			}
		}
	}
}

func fixtureCheckOutputSchema(raw json.RawMessage) {
	if expected := os.Getenv("FIXTURE_EXPECT_OUTPUT_SCHEMA"); expected != "" {
		var values [2]any
		for i, data := range [][]byte{raw, []byte(expected)} {
			decoder := json.NewDecoder(bytes.NewReader(data))
			decoder.UseNumber()
			if decoder.Decode(&values[i]) != nil || decoder.Decode(new(any)) != io.EOF {
				os.Exit(8)
			}
		}
		actualJSON, _ := json.Marshal(values[0])
		expectedJSON, _ := json.Marshal(values[1])
		if !bytes.Equal(actualJSON, expectedJSON) {
			os.Exit(8)
		}
	}
}

func TestNativeFixtureOutputSchemaPrecision(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, provider := range []Provider{Codex, Claude} {
		for _, bound := range []string{"9007199254740993", "9007199254740992"} {
			t.Run(string(provider)+"/"+bound, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				// Feed raw provider input to the subprocess, independently of the
				// SDK's schema serialization. Adjacent integers must not compare equal.
				wireSchema := `{"maximum":` + bound + `, "type":"number"}`
				args := []string{"-test.run=^TestNativeFixture$", "--"}
				input := "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}\n" +
					`{"jsonrpc":"2.0","id":2,"method":"turn/start","params":{"input":[{"type":"text","text":"structured"}],"outputSchema":` + wireSchema + "}}\n"
				if provider == Claude {
					args = append(args, "--json-schema", wireSchema)
					input = "{\"type\":\"control_request\",\"request_id\":\"1\",\"request\":{\"subtype\":\"initialize\"}}\n"
				}
				cmd := exec.CommandContext(ctx, executable, args...)
				cmd.Env = append(os.Environ(), "UNIVERSAL_NATIVE_FIXTURE=1", "FIXTURE_PROVIDER="+string(provider), `FIXTURE_EXPECT_OUTPUT_SCHEMA={"type":"number","maximum":9007199254740993}`)
				cmd.Stdin = strings.NewReader(input)
				err := cmd.Run()
				if ctx.Err() != nil {
					t.Fatal("fixture did not complete", ctx.Err())
				}
				if bound == "9007199254740993" {
					if err != nil {
						t.Fatal("fixture rejected the exact bound", err)
					}
				} else {
					var exit *exec.ExitError
					if !errors.As(err, &exit) || exit.ExitCode() != 8 {
						t.Fatal("fixture did not reject an adjacent wire bound with its schema mismatch status", err)
					}
				}
			})
		}
	}
}

func fixtureStructuredOutput(prompt string, turns int) json.RawMessage {
	switch prompt {
	case "structured-invalid":
		return json.RawMessage(`{"count":"secret-credential-do-not-log"}`)
	case "structured-out-of-range":
		return json.RawMessage(`{"count":1e9999999999}`)
	case "structured-missing":
		return nil
	case "structured-null":
		return json.RawMessage(`null`)
	default:
		return json.RawMessage(fmt.Sprintf(`{"count":%d}`, turns))
	}
}

func fixturePrompt(prompt, endpoint, token string, send func(any)) string {
	switch prompt {
	case "hang":
		time.Sleep(time.Hour)
	case "malformed":
		fmt.Fprintln(os.Stdout, "not-json secret-credential-do-not-log")
		time.Sleep(time.Hour)
	case "crash":
		fmt.Fprintln(os.Stderr, "secret-credential-do-not-log")
		os.Exit(7)
	case "tool", "input", "invalid-tool", "structured-cancel":
		name := "add"
		args := `{"a":20,"b":22}`
		if prompt == "input" {
			name = "request_input"
			args = `{"question":"Which language?"}`
		}
		if prompt == "invalid-tool" {
			args = `{"a":"bad","b":22}`
		}
		if prompt == "structured-cancel" {
			name = "native_started"
			args = `{}`
		}
		request, _ := http.NewRequest(http.MethodPost, endpoint, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+name+`","arguments":`+args+`}}`))
		request.Header.Set("Authorization", "Bearer "+token)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return "MCP failed"
		}
		defer response.Body.Close()
		body, _ := io.ReadAll(response.Body)
		if prompt == "structured-cancel" {
			// The host observes this native request before canceling. No usage
			// counters or model result have been emitted when cancellation occurs.
			time.Sleep(time.Hour)
		}
		var value struct {
			Result struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
				IsError bool `json:"isError"`
			} `json:"result"`
		}
		_ = json.Unmarshal(body, &value)
		if value.Result.IsError {
			return "tool-error"
		}
		if len(value.Result.Content) > 0 {
			return value.Result.Content[0].Text
		}
		return string(body)
	}
	return prompt
}

func fixtureRuntime(t *testing.T, p Provider, extra ...string) *SDKRuntime {
	t.Helper()
	root := t.TempDir()
	if err := PrepareRuntime(root); err != nil {
		t.Fatal(err)
	}
	b := bindings()[p]
	a := b.Artifacts["linux/amd64"]
	path := filepath.Join(root, "providers", string(p), b.Version, b.Executable)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	testBinary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// exec wrapper is deliberately a test artifact with a matching local receipt.
	wrapper := "#!/bin/sh\nexec '" + strings.ReplaceAll(testBinary, "'", "'\\''") + "' -test.run='^TestNativeFixture$' -- \"$@\"\n"
	if err := os.WriteFile(path, []byte(wrapper), 0500); err != nil {
		t.Fatal(err)
	}
	digest, _ := binaryDigest(path)
	receipt := installReceipt{Version: b.Version, ArtifactDigest: a.Digest, BinaryDigest: digest}
	for name, companion := range a.Companions {
		if err := os.WriteFile(filepath.Join(filepath.Dir(path), name), []byte(wrapper), 0500); err != nil {
			t.Fatal(err)
		}
		if receipt.Companions == nil {
			receipt.Companions = make(map[string]installReceipt)
		}
		receipt.Companions[name] = installReceipt{ArtifactDigest: companion.Digest, BinaryDigest: digest}
	}
	data, _ := json.Marshal(receipt)
	if err := os.WriteFile(filepath.Join(filepath.Dir(path), "receipt.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	return &SDKRuntime{Directory: root, Env: append([]string{"UNIVERSAL_NATIVE_FIXTURE=1", "FIXTURE_PROVIDER=" + string(p), "OPENAI_API_KEY=", "CODEX_API_KEY=", "CODEX_ACCESS_TOKEN=", "ANTHROPIC_API_KEY=", "ANTHROPIC_AUTH_TOKEN=", "CLAUDE_CODE_OAUTH_TOKEN=", "CLAUDE_CODE_USE_BEDROCK=", "CLAUDE_CODE_USE_VERTEX=", "CLAUDE_CODE_USE_FOUNDRY=", "GEMINI_API_KEY=", "GOOGLE_API_KEY=", "GOOGLE_APPLICATION_CREDENTIALS=", "GOOGLE_GENAI_USE_VERTEXAI="}, extra...)}
}

func TestNativeProtocolsToolsFollowupsAndIsolation(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		t.Run(string(p), func(t *testing.T) {
			runtime := fixtureRuntime(t, p)
			var calls atomic.Int32
			config := AgentConfig{Provider: p, Model: "test", Instructions: "Additional developer guidance", Tools: []Tool{{Name: "add", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "number"}, "b": map[string]any{"type": "number"}}, "required": []string{"a", "b"}, "additionalProperties": false}, Execute: func(ctx context.Context, b json.RawMessage) (any, error) { calls.Add(1); return 42, ctx.Err() }}}, OnInput: func(context.Context, string) (string, error) { return "Go", nil }, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) { return AllowOnce, nil }}
			if p == Antigravity {
				config.Billing = API
				runtime.Env = append(runtime.Env, "GEMINI_API_KEY=fixture-api-key")
			}
			team, err := New(Options{Backend: runtime, Prices: PriceBook{p: {"test": {Input: 2, Output: 10, CacheRead: USD(.2), CacheWrite: USD(0)}}}, Agents: map[string]AgentConfig{"a": config}})
			if err != nil {
				t.Fatal(err)
			}
			defer team.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			b, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			var prior *float64
			for _, prompt := range []string{"tool", "tool", "input", "invalid-tool", "approval"} {
				h, err := a.Message(ctx, prompt)
				if err != nil {
					t.Fatal(err)
				}
				r, err := h.Wait(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if prompt == "tool" && r.Text != "42" {
					t.Fatal(r.Text)
				}
				if prompt == "input" && r.Text != "Go" {
					t.Fatal(r.Text)
				}
				if prompt == "invalid-tool" && r.Text != "tool-error" {
					t.Fatal(r.Text)
				}
				if prompt == "approval" && !strings.Contains(r.Text, map[Provider]string{Codex: "accept", Claude: "allow", Antigravity: "yes"}[p]) {
					t.Fatal(r.Text)
				}
				if p == Antigravity {
					if r.Cost.EstimatedUSD != nil {
						t.Fatal("context occupancy was billed")
					}
					closeEnough(t, r.Cost.ReportedUSD, .02)
				} else if prompt == "tool" {
					if prior != nil {
						closeEnough(t, r.Cost.EstimatedUSD, *prior)
					}
					prior = r.Cost.EstimatedUSD
				}
			}
			if calls.Load() != 2 {
				t.Fatal("validation or tools failed", calls.Load())
			}
			if p != Claude {
				ha, _ := a.Message(ctx, "identity")
				hb, _ := b.Message(ctx, "identity")
				ra, _ := ha.Wait(ctx)
				rb, _ := hb.Wait(ctx)
				if ra.Text == rb.Text {
					t.Fatal("conversations mixed")
				}
			}
			if len(a.Results()) < 5 {
				t.Fatal("missing outcomes")
			}
		})
	}
}

func TestNativeFailuresNoReplayAndRedaction(t *testing.T) {
	for _, prompt := range []string{"crash", "malformed", "hang"} {
		t.Run(prompt, func(t *testing.T) {
			r := fixtureRuntime(t, Codex)
			var events []Event
			var eventsMu sync.Mutex
			team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": {Provider: Codex}}, OnEvent: func(e Event) { eventsMu.Lock(); events = append(events, e); eventsMu.Unlock() }})
			if err != nil {
				t.Fatal(err)
			}
			defer team.Close()
			a, err := team.Start(context.Background(), "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			h, _ := a.Message(ctx, prompt)
			result, err := h.Wait(context.Background())
			if err == nil {
				t.Fatal("missing error")
			}
			if strings.Contains(err.Error(), "secret-credential") {
				t.Fatal("leaked diagnostic")
			}
			h, _ = a.Message(context.Background(), "later")
			_, err = h.Wait(context.Background())
			if err == nil || !strings.Contains(err.Error(), "lost") {
				t.Fatal("silently replayed conversation", err)
			}
			eventsMu.Lock()
			data, _ := json.Marshal(events)
			eventsMu.Unlock()
			if strings.Contains(string(data), "secret-credential") {
				t.Fatal("leaked event")
			}
			if result.Cost.EstimatedUSD != nil || len(team.Ledger().Entries()) != 2 {
				t.Fatal("missing unknown costs")
			}
		})
	}
}

func TestRuntimeSetupAndIntegrity(t *testing.T) {
	root := filepath.Join(t.TempDir(), "private")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := PrepareRuntime(root); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if _, err := os.Stat(filepath.Join(root, "bindings.json")); err != nil {
		t.Fatal(err)
	}
	unrelated := t.TempDir()
	_ = os.WriteFile(filepath.Join(unrelated, "mine"), []byte("keep"), 0600)
	if PrepareRuntime(unrelated) == nil {
		t.Fatal("overwrote unrelated content")
	}
	r := fixtureRuntime(t, Codex)
	path := filepath.Join(r.Directory, "providers", "codex", "0.172.0", "codex")
	_ = os.Chmod(path, 0700)
	_ = os.WriteFile(path, []byte("broken"), 0500)
	if _, err := r.executable(context.Background(), Codex, os.Environ()); err == nil {
		t.Fatal("accepted corrupt binary")
	}
	if _, err := platformArtifact(bindings()[Codex], "windows", "amd64"); err == nil {
		t.Fatal("accepted unsupported OS")
	}
}

func TestInstallDownloadsIntegrityVersionAndReuse(t *testing.T) {
	payload := []byte("#!/bin/sh\necho fixture-v1\n")
	digest := sha256.Sum256(payload)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); _, _ = w.Write(payload) }))
	defer server.Close()
	a := artifact{URL: server.URL, Digest: "sha256:" + hex.EncodeToString(digest[:])}
	b := binding{Version: "1", Executable: "fixture", VersionOutput: "fixture-v1"}
	root := t.TempDir()
	if err := installArtifact(context.Background(), root, Codex, b, a, server.Client()); err != nil {
		t.Fatal(err)
	}
	if err := installArtifact(context.Background(), root, Codex, b, a, server.Client()); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 1 {
		t.Fatal("did not reuse verified installation")
	}
	bad := a
	bad.Digest = "sha256:" + strings.Repeat("0", 64)
	if err := installArtifact(context.Background(), t.TempDir(), Codex, b, bad, server.Client()); err == nil {
		t.Fatal("accepted checksum mismatch")
	}
	b.VersionOutput = "wrong"
	if err := installArtifact(context.Background(), t.TempDir(), Codex, b, a, server.Client()); err == nil {
		t.Fatal("accepted wrong binary version")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := installArtifact(ctx, t.TempDir(), Codex, b, a, server.Client()); err == nil {
		t.Fatal("ignored interrupted download")
	}
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "../escape", Typeflag: tar.TypeReg, Mode: 0700, Size: int64(len(payload))})
	_, _ = tw.Write(payload)
	tw.Close()
	gz.Close()
	archive := filepath.Join(t.TempDir(), "payload.gz")
	_ = os.WriteFile(archive, compressed.Bytes(), 0600)
	if extractBinary(archive, filepath.Join(t.TempDir(), "binary"), "fixture") == nil {
		t.Fatal("accepted malicious archive")
	}
}

func TestLoginReuseExpiryAndBillingConflicts(t *testing.T) {
	for _, p := range []Provider{Codex, Claude} {
		t.Run(string(p), func(t *testing.T) {
			r := fixtureRuntime(t, p)
			if err := r.Login(context.Background(), p, LoginOptions{Mode: LoginHeadless, Stdout: io.Discard, Stderr: io.Discard}); err != nil {
				t.Fatal(err)
			}
			r.Env = append(r.Env, "FIXTURE_AUTH=expired")
			if err := r.Start(context.Background(), Request{AgentID: newID(), Agent: AgentConfig{Provider: p}}); err == nil {
				t.Fatal("accepted expired login")
			}
		})
	}
	if billingConflict(Codex, Subscription, []string{"OPENAI_API_KEY=secret"}) == nil {
		t.Fatal("accepted subscription/API conflict")
	}
	if billingConflict(Claude, API, []string{"CLAUDE_CODE_OAUTH_TOKEN=secret"}) == nil {
		t.Fatal("accepted subscription token for API billing")
	}
	if err := checkKeyring([]string{}); err == nil || !strings.Contains(err.Error(), "D-Bus") {
		t.Fatal(err)
	}
	if err := validateNative(AgentConfig{Provider: Codex, Native: map[string]any{"client": map[string]any{}}}); err == nil {
		t.Fatal("accepted removed adapter option")
	}
	r := fixtureRuntime(t, Antigravity, "GEMINI_API_KEY=test", "FIXTURE_NO_APPEND=1")
	if err := r.Start(context.Background(), Request{AgentID: newID(), Agent: AgentConfig{Provider: Antigravity, Billing: API, Instructions: "extra"}}); err == nil {
		t.Fatal("ignored unsupported prompt append")
	}
}

func TestProtocolReaderContinuesDuringCallback(t *testing.T) {
	r := fixtureRuntime(t, Codex)
	env, _ := r.environment(Codex, Subscription)
	path, _ := r.executable(context.Background(), Codex, env)
	var conn *connection
	nested := make(chan error, 1)
	var err error
	conn, err = openConnection(path, []string{"app-server"}, env, "", true, 0, func(ctx context.Context, f wireFrame) (any, error) {
		var response any
		err := conn.call(ctx, "ping", map[string]any{}, &response)
		nested <- err
		return map[string]any{"decision": "decline"}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := conn.call(ctx, "initialize", map[string]any{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := conn.call(ctx, "thread/start", map[string]any{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := conn.call(ctx, "turn/start", map[string]any{"input": []any{map[string]any{"type": "text", "text": "approval", "text_elements": []any{}}}}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-nested:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("callback blocked the protocol reader")
	}

}

func fixtureCallbackReply(decoder *json.Decoder, send func(any)) string {
	for {
		var response map[string]json.RawMessage
		if decoder.Decode(&response) != nil {
			return "callback-decode-error"
		}
		if response["method"] != nil && response["id"] != nil {
			send(map[string]any{"id": response["id"], "result": map[string]any{"nested": true}})
			continue
		}
		data, _ := json.Marshal(response)
		return string(data)
	}
}

func TestConcurrentInstallAndInterruptedDownload(t *testing.T) {
	payload := []byte("#!/bin/sh\necho installed-fixture\n")
	hash := sha256.Sum256(payload)
	var requests atomic.Int32
	entered := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path == "/interrupt" {
			_, _ = w.Write(payload[:8])
			w.(http.Flusher).Flush()
			entered <- struct{}{}
			<-r.Context().Done()
			return
		}
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	a := artifact{URL: server.URL, Digest: "sha256:" + hex.EncodeToString(hash[:])}
	b := binding{Version: "1", Executable: "fixture", VersionOutput: "installed-fixture"}
	root := filepath.Join(t.TempDir(), "runtime")
	var wait sync.WaitGroup
	for i := 0; i < 6; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			unlock, err := setupLock(context.Background(), root)
			if err != nil {
				t.Error(err)
				return
			}
			defer unlock()
			if err := installArtifact(context.Background(), root, Codex, b, a, server.Client()); err != nil {
				t.Error(err)
			}
		}()
	}
	wait.Wait()
	if requests.Load() != 1 {
		t.Fatal("concurrent installation repeated download", requests.Load())
	}
	interruptedRoot := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	bad := a
	bad.URL += "/interrupt"
	go func() { done <- installArtifact(ctx, interruptedRoot, Codex, b, bad, server.Client()) }()
	<-entered
	cancel()
	if err := <-done; err == nil {
		t.Fatal("promoted interrupted download")
	}
	if _, err := os.Stat(filepath.Join(interruptedRoot, "providers", "codex", "1")); !os.IsNotExist(err) {
		t.Fatal("interrupted install became active", err)
	}
	if err := installArtifact(context.Background(), interruptedRoot, Codex, b, a, server.Client()); err != nil {
		t.Fatal("retry failed", err)
	}
}

func TestUnhandledNativeApprovalsAreDenied(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		t.Run(string(p), func(t *testing.T) {
			r := fixtureRuntime(t, p)
			config := AgentConfig{Provider: p}
			if p == Antigravity {
				config.Billing = API
				r.Env = append(r.Env, "GEMINI_API_KEY=fixture")
			}
			team := newTestTeamWithConfig(t, r, config)
			a, err := team.Start(context.Background(), "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			h, _ := a.Message(context.Background(), "approval")
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			result, err := h.Wait(ctx)
			if err != nil {
				t.Fatal(err)
			}
			expected := map[Provider]string{Codex: "decline", Claude: "deny", Antigravity: "no"}[p]
			if !strings.Contains(result.Text, expected) {
				t.Fatal("unhandled approval allowed", result.Text)
			}
		})
	}
}
func newTestTeamWithConfig(t *testing.T, b Backend, c AgentConfig) *Orchestrator {
	t.Helper()
	team, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"a": c}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = team.Close() })
	return team
}

func TestNativeFreeTextQuestionMapping(t *testing.T) {
	r := fixtureRuntime(t, Codex)
	team := newTestTeamWithConfig(t, r, AgentConfig{Provider: Codex, OnInput: func(ctx context.Context, question string) (string, error) {
		if question != "Which language?" {
			t.Error(question)
		}
		return "Go", ctx.Err()
	}})
	a, err := team.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	h, _ := a.Message(context.Background(), "question")
	result, err := h.Wait(context.Background())
	if err != nil || !strings.Contains(result.Text, "Go") {
		t.Fatal(result, err)
	}
}

func TestInstallRequiredCompanionIntegrityAndAtomicity(t *testing.T) {
	payload := []byte("#!/bin/sh\necho fixture-v1\n")
	digest := sha256.Sum256(payload)
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	companion := artifact{URL: server.URL, Digest: "sha256:" + hex.EncodeToString(digest[:])}
	a := companion
	a.Companions = map[string]artifact{"tool-host": companion}
	b := binding{Version: "1", Executable: "fixture", VersionOutput: "fixture-v1"}
	root := t.TempDir()
	if err := installArtifact(context.Background(), root, Codex, b, a, server.Client()); err != nil {
		t.Fatal(err)
	}
	if err := installArtifact(context.Background(), root, Codex, b, a, server.Client()); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 2 {
		t.Fatal("did not install and reuse both verified executables")
	}
	host := filepath.Join(root, "providers", "codex", "1", "tool-host")
	if err := os.Chmod(host, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(host, []byte("tampered"), 0500); err != nil {
		t.Fatal(err)
	}
	if err := installArtifact(context.Background(), root, Codex, b, a, server.Client()); err == nil {
		t.Fatal("accepted corrupt companion")
	}
	if err := os.Remove(host); err != nil {
		t.Fatal(err)
	}
	if err := installArtifact(context.Background(), root, Codex, b, a, server.Client()); err == nil {
		t.Fatal("accepted missing companion")
	}
	companion.Digest = "sha256:" + strings.Repeat("0", 64)
	a.Companions["tool-host"] = companion
	failedRoot := t.TempDir()
	if err := installArtifact(context.Background(), failedRoot, Codex, b, a, server.Client()); err == nil {
		t.Fatal("accepted companion checksum mismatch")
	}
	if _, err := os.Stat(filepath.Join(failedRoot, "providers", "codex", "1")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("promoted partially installed runtime")
	}
}

func TestCodexPreflightRequiresToolHost(t *testing.T) {
	r := fixtureRuntime(t, Codex)
	host := filepath.Join(r.Directory, "providers", "codex", bindings()[Codex].Version, "codex-code-mode-host")
	if err := os.Remove(host); err != nil {
		t.Fatal(err)
	}
	if _, err := r.executable(context.Background(), Codex, os.Environ()); err == nil || !strings.Contains(err.Error(), "companion") {
		t.Fatalf("missing host was not rejected before starting native work: %v", err)
	}
}
