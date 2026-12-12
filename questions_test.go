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

func questionText(s string) *string { return &s }
func testQuestions() QuestionRequest {
	return QuestionRequest{Provider: Claude, Questions: []Question{
		{ID: "single", Text: "Choose language", Options: []QuestionOption{{ID: "go", Label: "Go"}, {ID: "rust", Label: "Rust"}}, AllowFreeText: true},
		{ID: "multi", Text: "Choose checks", Options: []QuestionOption{{ID: "unit", Label: "Unit"}, {ID: "race", Label: "Race"}}, MultiSelect: true},
	}}
}
func TestQuestionAnswerValidation(t *testing.T) {
	request := testQuestions()
	good := QuestionResponse{Answers: []QuestionAnswer{{QuestionID: "single", Text: questionText("Zig")}, {QuestionID: "multi", OptionIDs: []string{"race", "unit"}}}}
	if err := validateQuestions(request); err != nil {
		t.Fatal(err)
	}
	if err := validateAnswers(request, good); err != nil {
		t.Fatal(err)
	}
	for name, response := range map[string]QuestionResponse{
		"missing":               {},
		"unknown":               {Answers: []QuestionAnswer{{QuestionID: "unknown", Text: questionText("x")}, good.Answers[1]}},
		"duplicate question":    {Answers: []QuestionAnswer{good.Answers[0], good.Answers[0]}},
		"duplicate option":      {Answers: []QuestionAnswer{good.Answers[0], {QuestionID: "multi", OptionIDs: []string{"race", "race"}}}},
		"unknown option":        {Answers: []QuestionAnswer{good.Answers[0], {QuestionID: "multi", OptionIDs: []string{"unknown"}}}},
		"too many single":       {Answers: []QuestionAnswer{{QuestionID: "single", OptionIDs: []string{"go", "rust"}}, good.Answers[1]}},
		"text disallowed":       {Answers: []QuestionAnswer{good.Answers[0], {QuestionID: "multi", Text: questionText("none")}}},
		"text and selection":    {Answers: []QuestionAnswer{{QuestionID: "single", Text: questionText("x"), OptionIDs: []string{"go"}}, good.Answers[1]}},
		"canceled with answers": {Canceled: true, Answers: good.Answers},
	} {
		t.Run(name, func(t *testing.T) {
			if !errors.Is(validateAnswers(request, response), ErrQuestionInvalid) {
				t.Fatal(response)
			}
		})
	}
	if !errors.Is(validateAnswers(request, QuestionResponse{Canceled: true}), ErrQuestionCanceled) {
		t.Fatal("cancellation lost")
	}
	for _, mutate := range []func(*QuestionRequest){
		func(r *QuestionRequest) { r.Questions = nil }, func(r *QuestionRequest) { r.Questions[1].ID = "single" }, func(r *QuestionRequest) { r.Questions[0].Options[1].ID = "go" }, func(r *QuestionRequest) { r.Questions[0].Options[1].Label = "Go" }, func(r *QuestionRequest) { r.Questions[0].Text = " " },
	} {
		r := clone(request)
		mutate(&r)
		if validateQuestions(r) == nil {
			t.Fatal("invalid question accepted", r)
		}
	}
}
func TestQuestionHandlerCompatibilityIsolationAndSensitiveOptIn(t *testing.T) {
	var oldCalls, typedCalls atomic.Int32
	e := &toolEndpoint{config: AgentConfig{OnInput: func(context.Context, string) (string, error) { oldCalls.Add(1); return "old", nil }, OnQuestion: func(_ context.Context, r QuestionRequest) (QuestionResponse, error) {
		typedCalls.Add(1)
		q := r.Questions[0]
		r.Questions[0].Options[0].ID = "mutated"
		return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: q.ID, OptionIDs: []string{"go"}}}}, nil
	}}}
	request := QuestionRequest{Questions: testQuestions().Questions[:1]}
	if _, err := e.question(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if oldCalls.Load() != 0 || typedCalls.Load() != 1 || request.Questions[0].Options[0].ID != "go" {
		t.Fatal("precedence/isolation")
	}
	e.config.OnQuestion = nil
	if _, err := e.question(context.Background(), request); !errors.Is(err, ErrQuestionUnavailable) {
		t.Fatal(err)
	}
	request.Questions[0].Options = nil
	if r, err := e.question(context.Background(), request); err != nil || *r.Answers[0].Text != "old" {
		t.Fatal(r, err)
	}
	request.Questions[0].Sensitive = true
	e.config.OnQuestion = func(_ context.Context, r QuestionRequest) (QuestionResponse, error) {
		return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: r.Questions[0].ID, Text: questionText("secret")}}}, nil
	}
	if _, err := e.question(context.Background(), request); !errors.Is(err, ErrQuestionUnsupported) {
		t.Fatal(err)
	}
	e.config.AllowSensitiveQuestions = true
	if _, err := e.question(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	e.config.OnQuestion = func(context.Context, QuestionRequest) (QuestionResponse, error) {
		return QuestionResponse{}, errors.New("secret handler error")
	}
	if _, err := e.question(context.Background(), request); !errors.Is(err, ErrQuestionHandler) || strings.Contains(err.Error(), "secret") {
		t.Fatal(err)
	}
	e.config.OnQuestion = func(context.Context, QuestionRequest) (QuestionResponse, error) { panic("secret panic") }
	if _, err := e.question(context.Background(), request); !errors.Is(err, ErrQuestionHandler) {
		t.Fatal(err)
	}
}
func TestQuestionHandlerCanceledLateReturn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	e := &toolEndpoint{config: AgentConfig{OnQuestion: func(_ context.Context, r QuestionRequest) (QuestionResponse, error) {
		close(started)
		<-release
		return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: r.Questions[0].ID, Text: questionText("late secret")}}}, nil
	}}}
	request := QuestionRequest{Questions: []Question{{ID: "q", Text: "Input", AllowFreeText: true}}}
	go func() { _, err := e.question(ctx, request); done <- err }()
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("late handler did not return")
	}
}
func TestNativeQuestionWireMappings(t *testing.T) {
	codex := json.RawMessage(`{"threadId":"thread","turnId":"turn","itemId":"item","isBlocking":true,"questions":[{"id":"native-q","header":"Language","question":"Choose","isOther":true,"options":[{"label":"Go","description":"Compiled"},{"label":"Rust","description":"Safe"}]}]}`)
	_, r, err := parseCodexQuestions(codex)
	if err != nil {
		t.Fatal(err)
	}
	if r.Questions[0].ID != "native-q" || r.Questions[0].MultiSelect || !r.Questions[0].AllowFreeText || r.Questions[0].Options[0].ID == "Go" {
		t.Fatal(r)
	}
	response := QuestionResponse{Answers: []QuestionAnswer{{QuestionID: "native-q", OptionIDs: []string{r.Questions[0].Options[1].ID}}}}
	b, _ := json.Marshal(codexAnswers(r, response))
	if string(b) != `{"answers":{"native-q":{"answers":["Rust"]}}}` {
		t.Fatal(string(b))
	}
	for _, raw := range []string{strings.ReplaceAll(string(codex), `"description":"Compiled"`, `"missing":"Compiled"`), strings.ReplaceAll(string(codex), `"isBlocking":true`, `"isBlocking":true,"autoResolutionMs":"timeout"`)} {
		if _, _, err := parseCodexQuestions(json.RawMessage(raw)); err == nil {
			t.Fatal("invalid pinned request accepted")
		}
	}
	claude := json.RawMessage(`{"questions":[{"header":"Checks","question":"Pick checks","multiSelect":true,"options":[{"label":"Unit","description":"Fast","preview":"example"},{"label":"Race","description":"Concurrent"}]}],"metadata":{"source":"test"}}`)
	r, err = parseClaudeQuestions(claude)
	if err != nil {
		t.Fatal(err)
	}
	if r.Questions[0].ID == "Pick checks" || r.Questions[0].Options[0].Preview != "example" || !r.Questions[0].MultiSelect || !r.Questions[0].AllowFreeText {
		t.Fatal(r)
	}
	response = QuestionResponse{Answers: []QuestionAnswer{{QuestionID: r.Questions[0].ID, OptionIDs: []string{r.Questions[0].Options[1].ID, r.Questions[0].Options[0].ID}}}}
	b, _ = json.Marshal(claudeAnswers(claude, r, response))
	var wire struct {
		Behavior string `json:"behavior"`
		Input    struct {
			Answers  map[string]string `json:"answers"`
			Metadata map[string]string `json:"metadata"`
		} `json:"updatedInput"`
	}
	if json.Unmarshal(b, &wire) != nil || wire.Behavior != "allow" || wire.Input.Answers["Pick checks"] != "Race, Unit" || wire.Input.Metadata["source"] != "test" {
		t.Fatal(string(b))
	}
	for name, input := range map[string]string{
		"prefilled":           strings.TrimSuffix(string(claude), "}") + `,"answers":{"Pick checks":"Unit"}}`,
		"unknown":             strings.TrimSuffix(string(claude), "}") + `,"invented":true}`,
		"duplicate text":      `{"questions":[{"header":"x","question":"q","multiSelect":false,"options":[{"label":"a","description":""},{"label":"b","description":""}]},{"header":"y","question":"q","multiSelect":false,"options":[{"label":"a","description":""},{"label":"b","description":""}]}]}`,
		"comma":               strings.ReplaceAll(string(claude), `"Unit"`, `"Unit, integration"`),
		"missing description": strings.ReplaceAll(string(claude), `"description":"Fast",`, ""),
		"annotations":         strings.TrimSuffix(string(claude), "}") + `,"annotations":{"Pick checks":{"notes":"secret"}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseClaudeQuestions(json.RawMessage(input)); err == nil {
				t.Fatal("unsupported accepted")
			}
		})
	}
}
func TestSharedQuestionToolAndReservations(t *testing.T) {
	var got QuestionRequest
	config := AgentConfig{Provider: Antigravity, OnQuestion: func(_ context.Context, r QuestionRequest) (QuestionResponse, error) {
		got = r
		return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: "q", OptionIDs: []string{"a", "b"}}}}, nil
	}}
	e := &toolEndpoint{config: config}
	if err := checkToolSchema(questionTool()); err != nil {
		t.Fatal(err)
	}
	result, err := e.invoke(context.Background(), "request_questions", json.RawMessage(`{"questions":[{"id":"q","text":"Select","multiSelect":true,"options":[{"id":"a","label":"A"},{"id":"b","label":"B"}]}]}`))
	if err != nil || got.Provider != Antigravity || len(result.(QuestionResponse).Answers[0].OptionIDs) != 2 {
		t.Fatal(result, got, err)
	}
	config.Tools = []Tool{{Name: "request_questions", InputSchema: map[string]any{"type": "object"}, Execute: func(context.Context, json.RawMessage) (any, error) { return nil, nil }}}
	if team, err := New(Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), Agents: map[string]AgentConfig{"a": config}}); err == nil {
		team.Close()
		t.Fatal("reserved tool accepted")
	}
	config.Tools = nil
	config.OnQuestion = nil
	config.AllowSensitiveQuestions = true
	if team, err := New(Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), Agents: map[string]AgentConfig{"a": config}}); err == nil {
		team.Close()
		t.Fatal("sensitive without typed handler accepted")
	}
}

func TestMCPQuestionsCompatibilityAndContentIsolation(t *testing.T) {
	const secret = "question-private-value"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var rich, legacy atomic.Int32
	endpoint, err := openTools(AgentConfig{Provider: Antigravity, OnQuestion: func(_ context.Context, r QuestionRequest) (QuestionResponse, error) {
		rich.Add(1)
		if strings.HasSuffix(r.Questions[0].Text, "-cancel") {
			return QuestionResponse{Canceled: true}, nil
		}
		return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: r.Questions[0].ID, Text: questionText(secret)}}}, nil
	}, OnInput: func(context.Context, string) (string, error) { legacy.Add(1); return secret, nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.close()
	var mu sync.Mutex
	var events []Event
	endpoint.begin(ctx, func(e Event) { mu.Lock(); defer mu.Unlock(); events = append(events, e) })
	defer endpoint.end()
	for _, call := range []struct{ name, args string }{{"request_questions", `{"questions":[{"id":"q","text":"` + secret + `","allowFreeText":true}]}`}, {"request_input", `{"question":"` + secret + `"}`}, {"request_questions", `{"questions":[{"id":"q","text":"` + secret + `-cancel","allowFreeText":true}]}`}} {
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"` + call.name + `","arguments":` + call.args + `}}`
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.url, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+endpoint.token)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(call.args, "-cancel") {
			if !strings.Contains(string(data), `"isError":true`) || !strings.Contains(string(data), "tool call canceled") || strings.Contains(string(data), secret) {
				t.Fatal(string(data))
			}
		} else if strings.Contains(string(data), `"isError":true`) || !strings.Contains(string(data), secret) {
			t.Fatal(string(data))
		}
	}
	if rich.Load() != 2 || legacy.Load() != 1 {
		t.Fatal(rich.Load(), legacy.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	encoded, _ := json.Marshal(events)
	if len(events) != 6 || !strings.Contains(string(encoded), `"status":"canceled"`) || strings.Contains(string(encoded), secret) {
		t.Fatal("missing/redaction failure", string(encoded))
	}
}
