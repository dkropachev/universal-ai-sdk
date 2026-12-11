package agents

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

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
