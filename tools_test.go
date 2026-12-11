package agents

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMCPRejectedAttemptsHaveSafeFeedbackAndCorrelatedEvents(t *testing.T) {
	const secret = "credential-do-not-emit"
	var calls atomic.Int32
	endpoint, err := openTools(AgentConfig{Tools: []Tool{{Name: "search", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"context": map[string]any{"type": "integer", "minimum": 0, "maximum": 10}}, "required": []string{"context"}, "additionalProperties": false}, Execute: func(context.Context, json.RawMessage) (any, error) {
		calls.Add(1)
		return nil, errors.New(secret)
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.close()
	var mu sync.Mutex
	var events []Event
	endpoint.begin(context.Background(), func(e Event) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
	})
	for _, test := range []struct{ name, args, want, status string }{
		{"search", `{"context":14}`, `\"context\" must be <= 10`, "invalid_arguments"},
		{"search", `{"context":-1}`, `\"context\" must be >= 0`, "invalid_arguments"},
		{"search", `{"context":"` + secret + `"}`, "must have type integer", "invalid_arguments"},
		{"search", `{"context":2,"` + secret + `":1}`, "check required fields", "invalid_arguments"},
		{"search", `{"context":2}`, "tool call failed; check handler", "handler_error"},
		{secret, `{}`, "tool call failed; check handler", "handler_error"},
	} {
		body := `{"jsonrpc":"2.0","id":"` + secret + `","method":"tools/call","params":{"name":"` + test.name + `","arguments":` + test.args + `}}`
		req, _ := http.NewRequest(http.MethodPost, endpoint.url, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+endpoint.token)
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(response.Body)
		response.Body.Close()
		var reply struct {
			Result struct {
				Content []struct{ Text string }
				IsError bool
			}
		}
		if err := json.Unmarshal(data, &reply); err != nil {
			t.Fatal(err)
		}
		// Decode text separately: the JSON-RPC reply intentionally echoes its ID.
		text := reply.Result.Content[0].Text
		want := strings.ReplaceAll(test.want, `\"`, `"`)
		if !reply.Result.IsError || !strings.Contains(text, want) || strings.Contains(text, secret) {
			t.Fatal("unsafe or unhelpful error", text)
		}
		mu.Lock()
		if len(events) != 2 || events[0].Type != "tool.call" || events[1].Type != "tool.result" {
			t.Fatal("rejected attempt missing from events", events)
		}
		var start, end map[string]string
		_ = json.Unmarshal(events[0].Data, &start)
		_ = json.Unmarshal(events[1].Data, &end)
		if start["callId"] == "" || start["callId"] != end["callId"] || start["status"] != "started" || end["status"] != test.status {
			t.Fatal("missing correlation or outcome", start, end)
		}
		encoded, _ := json.Marshal(events)
		if strings.Contains(string(encoded), secret) {
			t.Fatal("events leaked submitted credentials")
		}
		events = nil
		mu.Unlock()
	}
	if calls.Load() != 1 {
		t.Fatal("rejected arguments reached handler", calls.Load())
	}
}

func TestMCPAuthorizationValidationFailureAndCancellation(t *testing.T) {
	var calls atomic.Int32
	endpoint, err := openTools(AgentConfig{Tools: []Tool{{Name: "test", InputSchema: map[string]any{"type": "object", "properties": map[string]any{"value": map[string]any{"type": "integer", "minimum": 1}}, "required": []string{"value"}, "additionalProperties": false}, Execute: func(ctx context.Context, b json.RawMessage) (any, error) {
		calls.Add(1)
		<-ctx.Done()
		return nil, ctx.Err()
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.close()
	request := func(token, args string) (int, string) {
		r, _ := http.NewRequest(http.MethodPost, endpoint.url, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"test","arguments":`+args+`}}`))
		r.Header.Set("Authorization", "Bearer "+token)
		response, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Error(err)
			return 0, ""
		}
		defer response.Body.Close()
		body, _ := io.ReadAll(response.Body)
		return response.StatusCode, string(body)
	}
	if status, _ := request("wrong", `{"value":1}`); status != 401 {
		t.Fatal(status)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	endpoint.begin(ctx, func(Event) {})
	for _, input := range []string{`{}`, `{"value":0}`, `{"value":"one"}`, `{"value":1,"extra":1}`} {
		_, body := request(endpoint.token, input)
		if !strings.Contains(body, `"isError":true`) {
			t.Fatal(body)
		}
	}
	if calls.Load() != 0 {
		t.Fatal("invalid inputs invoked handler")
	}
	done := make(chan string, 1)
	go func() { _, body := request(endpoint.token, `{"value":1}`); done <- body }()
	deadline := time.After(time.Second)
	for calls.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("handler never started")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case body := <-done:
		if !strings.Contains(body, `"isError":true`) {
			t.Fatal(body)
		}
	case <-time.After(time.Second):
		t.Fatal("tool cancellation did not propagate")
	}
	endpoint.end()
	_, body := request(endpoint.token, `{"value":1}`)
	if !strings.Contains(body, `"isError":true`) {
		t.Fatal("idle endpoint executed tool")
	}
}

func TestToolSchemasAreSelfContainedAndNativeQuestionsFaithful(t *testing.T) {
	tool := Tool{InputSchema: map[string]any{"type": "object", "properties": map[string]any{"remote": map[string]any{"$ref": "https://example.invalid/schema"}}}}
	if checkToolSchema(tool) == nil {
		t.Fatal("accepted remote schema reference")
	}
	for _, question := range []string{`{"questions":[{"id":"q","question":"Pick","options":[{"label":"a"}]}]}`, `{"questions":[{"id":"q","question":"Password","isSecret":true}]}`, `{"questions":[]}`} {
		if _, _, ok := plainQuestion(json.RawMessage(question)); ok {
			t.Fatal("flattened structured/secret native dialog")
		}
	}
	if id, q, ok := plainQuestion(json.RawMessage(`{"questions":[{"id":"q","question":"Which language?"}]}`)); !ok || id != "q" || q != "Which language?" {
		t.Fatal(id, q, ok)
	}
}
