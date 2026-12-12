package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func fixtureRecordQuestionReply(f map[string]json.RawMessage) {
	marker := os.Getenv("FIXTURE_QUESTION_REPLIES")
	if marker == "" {
		return
	}
	var kind string
	_ = json.Unmarshal(f["type"], &kind)
	if kind == "control_response" || (f["id"] != nil && f["method"] == nil && (f["result"] != nil || f["error"] != nil)) {
		file, err := os.OpenFile(marker, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			os.Exit(25)
		}
		_, _ = file.WriteString("reply\n")
		file.Close()
	}
}
func fixtureQuestions(p Provider, prompt, session, turn string, send func(any), decoder *json.Decoder) (string, bool) {
	if !strings.HasPrefix(prompt, "questions-") {
		return "", false
	}
	if prompt == "questions-no-late" {
		return "No late response", true
	}
	options := []any{map[string]any{"label": "Go", "description": "Compiled"}, map[string]any{"label": "Rust", "description": "Safe"}}
	var request any
	if p == Codex {
		params := map[string]any{"threadId": session, "turnId": turn, "itemId": "question-item", "isBlocking": true, "questions": []any{
			map[string]any{"id": "native-language", "header": "Language", "question": "secret-question-language", "options": options, "isOther": true},
			map[string]any{"id": "native-free", "header": "Free", "question": "secret-question-free"},
		}}
		if prompt == "questions-stale" {
			params["turnId"] = "past-turn"
		}
		if prompt == "questions-unsupported" {
			params["multiSelect"] = true
		}
		var requestID any = "typed-question"
		switch prompt {
		case "questions-resolved-number":
			requestID = int64(-7)
		case "questions-resolved-string":
			requestID = "-7"
		case "questions-resolved-escaped":
			requestID = json.RawMessage(`"\u002d7"`)
		}
		request = map[string]any{"id": requestID, "method": "item/tool/requestUserInput", "params": params}
	} else {
		input := map[string]any{"questions": []any{
			map[string]any{"header": "Language", "question": "secret-question-language", "multiSelect": false, "options": options},
			map[string]any{"header": "Checks", "question": "secret-question-checks", "multiSelect": true, "options": []any{map[string]any{"label": "Unit", "description": "Fast"}, map[string]any{"label": "Race", "description": "Concurrent"}}},
			map[string]any{"header": "Flavor", "question": "secret-question-flavor", "multiSelect": false, "options": []any{map[string]any{"label": "Tea", "description": "Hot"}, map[string]any{"label": "Coffee", "description": "Dark"}}},
		}}
		if prompt == "questions-unsupported" {
			input["invented"] = true
		}
		request = map[string]any{"type": "control_request", "request_id": "typed-question", "request": map[string]any{"subtype": "can_use_tool", "tool_name": "AskUserQuestion", "tool_use_id": "native-tool-question", "input": input}}
	}
	send(request)
	if strings.HasPrefix(prompt, "questions-resolved-") {
		return fixtureResolvedQuestion(prompt, session, turn, send, decoder), true
	}
	if prompt == "questions-withdraw" || prompt == "questions-late" {
		deadline := time.NewTimer(3 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		marker := os.Getenv("FIXTURE_QUESTION_STARTED")
		for {
			if _, err := os.Stat(marker); err == nil {
				break
			}
			select {
			case <-deadline.C:
				os.Exit(26)
			case <-tick.C:
			}
		}
		if prompt == "questions-withdraw" {
			send(map[string]any{"type": "control_cancel_request", "request_id": "typed-question"})
			// Keep the native message active until withdrawal itself has canceled
			// the handler. Completion must not independently satisfy this case.
			for {
				if _, err := os.Stat(os.Getenv("FIXTURE_QUESTION_CANCELED")); err == nil {
					break
				}
				select {
				case <-deadline.C:
					os.Exit(30)
				case <-tick.C:
				}
			}
		}
		return "Question no longer needed", true
	}
	var response map[string]json.RawMessage
	if decoder.Decode(&response) != nil {
		os.Exit(27)
	}
	denied := false
	if p == Codex {
		denied = response["error"] != nil
		if !denied {
			var result struct {
				Answers map[string]struct {
					Answers []string `json:"answers"`
				} `json:"answers"`
			}
			_ = json.Unmarshal(response["result"], &result)
			if strings.Join(result.Answers["native-language"].Answers, ",") != "Rust,user_note: secret-selection-note" || strings.Join(result.Answers["native-free"].Answers, ",") != "user_note: secret-custom-answer" {
				os.Exit(28)
			}
		}
	} else {
		var envelope struct {
			Response struct {
				Behavior string `json:"behavior"`
				Input    struct {
					Answers map[string]string `json:"answers"`
				} `json:"updatedInput"`
			} `json:"response"`
			Subtype string `json:"subtype"`
		}
		_ = json.Unmarshal(response["response"], &envelope)
		denied = envelope.Subtype != "success" || envelope.Response.Behavior != "allow"
		if !denied {
			answers := envelope.Response.Input.Answers
			if answers["secret-question-language"] != "Rust" || answers["secret-question-checks"] != "Unit, Race" || answers["secret-question-flavor"] != "secret-custom-answer" {
				os.Exit(29)
			}
		}
	}
	if denied {
		return "Question rejected", true
	}
	return "Questions accepted", true
}

func nativeQuestionAnswer(_ context.Context, r QuestionRequest) (QuestionResponse, error) {
	response := QuestionResponse{}
	for _, q := range r.Questions {
		a := QuestionAnswer{QuestionID: q.ID}
		switch q.Header {
		case "Language":
			a.OptionIDs = []string{q.Options[1].ID}
			if q.AllowNotes {
				a.Notes = questionText("secret-selection-note")
			}
		case "Checks":
			a.OptionIDs = []string{q.Options[0].ID, q.Options[1].ID}
		default:
			a.Text = questionText("secret-custom-answer")
		}
		response.Answers = append(response.Answers, a)
	}
	return response, nil
}
func TestNativeTypedQuestionsAndRedaction(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude} {
		t.Run(string(provider), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			runtime := fixtureRuntime(t, provider)
			var mu sync.Mutex
			var events []Event
			var calls, approvals atomic.Int32
			team, err := New(Options{Backend: runtime, OnEvent: func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() }, Agents: map[string]AgentConfig{"a": {Provider: provider, OnQuestion: func(ctx context.Context, r QuestionRequest) (QuestionResponse, error) {
				calls.Add(1)
				if r.Provider != provider {
					t.Error(r.Provider)
				}
				for _, q := range r.Questions {
					if q.ID == "" {
						t.Error("missing id")
					}
					for _, o := range q.Options {
						if o.ID == o.Label {
							t.Error("native label presented as native option ID")
						}
					}
				}
				return nativeQuestionAnswer(ctx, r)
			}, OnApproval: func(context.Context, ApprovalRequest) (ApprovalDecision, error) { approvals.Add(1); return Deny, nil }}}})
			if err != nil {
				t.Fatal(err)
			}
			defer team.Close()
			for i := 0; i < 2; i++ {
				result, err := team.Run(ctx, "a", "questions-valid")
				if err != nil || result.Text != "Questions accepted" {
					t.Fatal(result, err)
				}
			}
			if calls.Load() != 2 || approvals.Load() != 0 {
				t.Fatal(calls.Load(), approvals.Load())
			}
			mu.Lock()
			data, _ := json.Marshal(events)
			mu.Unlock()
			ledger, _ := json.Marshal(team.Ledger().Entries())
			if strings.Contains(string(data), "secret-") || strings.Contains(string(ledger), "secret-") {
				t.Fatal("question contents leaked")
			}
			if len(team.Ledger().Entries()) != 2 {
				t.Fatal("accounting lost")
			}
		})
	}
}
func TestNativeQuestionsInvalidUnavailableAndCanceled(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude} {
		for _, mode := range []string{"unavailable", "invalid", "cancel", "handler-error", "unsupported", "stale"} {
			if provider == Claude && mode == "stale" {
				continue
			}
			t.Run(string(provider)+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				config := AgentConfig{Provider: provider}
				var calls atomic.Int32
				if mode != "unavailable" {
					config.OnQuestion = func(context.Context, QuestionRequest) (QuestionResponse, error) {
						calls.Add(1)
						switch mode {
						case "cancel":
							return QuestionResponse{Canceled: true}, nil
						case "handler-error":
							return QuestionResponse{}, errors.New("secret-handler-error")
						default:
							return QuestionResponse{}, nil
						}
					}
				}
				runtime := fixtureRuntime(t, provider)
				team := newTestTeamWithConfig(t, runtime, config)
				prompt := "questions-valid"
				if mode == "unsupported" || mode == "stale" {
					prompt = "questions-" + mode
				}
				result, err := team.Run(ctx, "a", prompt)
				if err != nil || result.Text != "Question rejected" {
					t.Fatal(result, err)
				}
				expected := int32(1)
				if mode == "unavailable" || mode == "unsupported" || mode == "stale" {
					expected = 0
				}
				if calls.Load() != expected {
					t.Fatal(calls.Load())
				}
				if len(team.Ledger().Entries()) != 1 {
					t.Fatal("ledger missing rejected question task")
				}
			})
		}
	}
}
func TestNativeQuestionWithdrawalAndLateCompletion(t *testing.T) {
	for _, mode := range []string{"questions-withdraw", "questions-late"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			dir := t.TempDir()
			started := filepath.Join(dir, "started")
			replies := filepath.Join(dir, "replies")
			canceled := filepath.Join(dir, "canceled")
			runtime := fixtureRuntime(t, Claude, "FIXTURE_QUESTION_STARTED="+started, "FIXTURE_QUESTION_REPLIES="+replies, "FIXTURE_QUESTION_CANCELED="+canceled)
			done := make(chan struct{})
			config := AgentConfig{Provider: Claude, OnQuestion: func(handlerCtx context.Context, r QuestionRequest) (QuestionResponse, error) {
				if err := os.WriteFile(started, []byte("ready"), 0600); err != nil {
					t.Error(err)
				}
				select {
				case <-handlerCtx.Done():
					if err := os.WriteFile(canceled, []byte("canceled"), 0600); err != nil {
						t.Error(err)
					}
				case <-ctx.Done():
					t.Error("question handler not canceled")
				}
				defer close(done)
				// Deliberately return a valid response after cancellation.
				return nativeQuestionAnswer(context.Background(), r)
			}}
			team := newTestTeamWithConfig(t, runtime, config)
			agent, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer agent.Close()
			task, err := agent.Message(ctx, mode)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = task.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			runtime.mu.Lock()
			native := runtime.agents[agent.c.id]
			runtime.mu.Unlock()
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				native.conn.mu.Lock()
				pending := len(native.conn.callbacks)
				native.conn.mu.Unlock()
				if pending == 0 {
					break
				}
				select {
				case <-ticker.C:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			next, err := agent.Message(ctx, "questions-no-late")
			if err != nil {
				t.Fatal(err)
			}
			if result, err := next.Wait(ctx); err != nil || result.Text != "No late response" {
				t.Fatal(result, err)
			}
			if data, err := os.ReadFile(replies); err == nil && len(data) > 0 {
				t.Fatal("late question response sent", string(data))
			} else if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
		})
	}
}

// Records complete protocol writes without a native process. callback() still
// performs its real intake, scheduling, dispatch and response serialization.
type questionReplyWriter struct{ replies chan []byte }

func (w questionReplyWriter) Write(data []byte) (int, error) {
	w.replies <- append([]byte(nil), data...)
	return len(data), nil
}
func (questionReplyWriter) Close() error { return nil }

func TestNativeQuestionIdleIntakeCannotAdoptSuccessor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var calls atomic.Int32
	tools := &toolEndpoint{config: AgentConfig{Provider: Claude, OnQuestion: func(ctx context.Context, r QuestionRequest) (QuestionResponse, error) {
		calls.Add(1)
		return nativeQuestionAnswer(ctx, r)
	}}}
	native := &nativeAgent{config: AgentConfig{Provider: Claude}, tools: tools}
	replies := make(chan []byte, 4)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	conn := &connection{ctx: ctx, callbacks: make(map[string]context.CancelFunc), stdin: questionReplyWriter{replies}}
	conn.handler = func(parent context.Context, f wireFrame) (any, error) {
		if f.RequestID == "startup" {
			return map[string]any{"startup": true}, parent.Err()
		}
		if f.RequestID == "idle" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return native.callback(parent, f)
	}
	// Complete A, then intake an old question during the idle gap.
	previous, cancelPrevious := context.WithCancel(ctx)
	conn.beginMessageCallbacks(previous)
	tools.begin(previous, func(Event) {})
	cancelPrevious()
	tools.end()
	conn.endMessageCallbacks(previous)
	request := json.RawMessage(`{"subtype":"can_use_tool","tool_name":"AskUserQuestion","input":{"questions":[{"header":"Language","question":"Old question","multiSelect":false,"options":[{"label":"Go","description":"Compiled"},{"label":"Rust","description":"Safe"}]}]}}`)
	conn.callback("idle", wireFrame{Type: "control_request", RequestID: "idle", Request: request})
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Install B before allowing native question dispatch. The intake ownership
	// must stay idle, even though tools.current would now find B.
	successor, cancelSuccessor := context.WithCancel(ctx)
	defer cancelSuccessor()
	conn.beginMessageCallbacks(successor)
	tools.begin(successor, func(Event) {})
	defer tools.end()
	unblock()
	nextReply := func() []byte {
		select {
		case data := <-replies:
			return data
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil
		}
	}
	data := nextReply()
	if calls.Load() != 0 || !strings.Contains(string(data), `"subtype":"error"`) || strings.Contains(string(data), `"behavior":"allow"`) {
		t.Fatalf("idle question acquired successor: %s, calls %d", data, calls.Load())
	}
	// An active intake still reaches the handler and returns a native answer.
	conn.callback("active", wireFrame{Type: "control_request", RequestID: "active", Request: request})
	data = nextReply()
	if calls.Load() != 1 || !strings.Contains(string(data), `"behavior":"allow"`) || !strings.Contains(string(data), `"Old question":"Rust"`) {
		t.Fatalf("active question rejected: %s, calls %d", data, calls.Load())
	}
	cancelSuccessor()
	tools.end()
	conn.endMessageCallbacks(successor)
	// Connection-scoped startup/control callbacks remain usable while idle.
	conn.callback("startup", wireFrame{Type: "control_request", RequestID: "startup"})
	if data = nextReply(); !strings.Contains(string(data), `"startup":true`) || strings.Contains(string(data), `"subtype":"error"`) {
		t.Fatalf("idle control callback rejected: %s", data)
	}
}

// Inject the supported resolution signal while the native turn stays open.
// This tests receipt handling, not a live single-client withdrawal trigger.
func fixtureResolvedQuestion(prompt, session, turn string, send func(any), decoder *json.Decoder) string {
	waitMarker := func(name string) {
		deadline := time.NewTimer(3 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			if _, err := os.Stat(os.Getenv(name)); err == nil {
				return
			}
			select {
			case <-deadline.C:
				os.Exit(31)
			case <-tick.C:
			}
		}
	}
	waitMarker("FIXTURE_QUESTION_STARTED")
	var probeID any = int64(-7)
	var resolvedID any = "-7"
	if prompt == "questions-resolved-number" {
		probeID = "-7"
		resolvedID = int64(-7)
	}
	send(map[string]any{"id": probeID, "method": "item/tool/requestUserInput", "params": map[string]any{"threadId": session, "turnId": turn, "itemId": "probe-item", "isBlocking": true, "questions": []any{map[string]any{"id": "probe", "header": "Probe", "question": "Other callback stays active"}}}})
	waitMarker("FIXTURE_QUESTION_PROBE_STARTED")
	send(map[string]any{"method": "serverRequest/resolved", "params": map[string]any{"threadId": session, "requestId": "unknown-request"}})
	send(map[string]any{"method": "serverRequest/resolved", "params": map[string]any{"threadId": session, "requestId": resolvedID}})
	// Completion must not independently cancel the withdrawn handler.
	waitMarker("FIXTURE_QUESTION_CANCELED")
	var response struct {
		ID     json.RawMessage `json:"id"`
		Error  json.RawMessage `json:"error"`
		Result struct {
			Answers map[string]struct {
				Answers []string `json:"answers"`
			} `json:"answers"`
		} `json:"result"`
	}
	if decoder.Decode(&response) != nil {
		os.Exit(32)
	}
	expected, _ := json.Marshal(probeID)
	actualKey, valid := rpcIDKey(response.ID)
	expectedKey, _ := rpcIDKey(expected)
	if !valid || actualKey != expectedKey || response.Error != nil || strings.Join(response.Result.Answers["probe"].Answers, ",") != "user_note: probe answer" {
		os.Exit(33)
	}
	return "Resolved question canceled; other callback answered"
}

func TestCodexResolvedQuestionCancelsOnlyMatchingRequest(t *testing.T) {
	for _, mode := range []string{"questions-resolved-number", "questions-resolved-string", "questions-resolved-escaped"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			dir := t.TempDir()
			started := filepath.Join(dir, "started")
			probe := filepath.Join(dir, "probe")
			canceled := filepath.Join(dir, "canceled")
			replies := filepath.Join(dir, "replies")
			runtime := fixtureRuntime(t, Codex, "FIXTURE_QUESTION_STARTED="+started, "FIXTURE_QUESTION_PROBE_STARTED="+probe, "FIXTURE_QUESTION_CANCELED="+canceled, "FIXTURE_QUESTION_REPLIES="+replies)
			withdrawn, done := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			config := AgentConfig{Provider: Codex, OnQuestion: func(handlerCtx context.Context, r QuestionRequest) (QuestionResponse, error) {
				calls.Add(1)
				if r.Questions[0].Header == "Probe" {
					if err := os.WriteFile(probe, []byte("ready"), 0600); err != nil {
						t.Error(err)
					}
					select {
					case <-withdrawn:
					case <-ctx.Done():
						return QuestionResponse{}, ctx.Err()
					case <-handlerCtx.Done():
						t.Error("resolution canceled the other callback")
						return QuestionResponse{}, handlerCtx.Err()
					}
					if handlerCtx.Err() != nil {
						t.Error("resolution canceled the other callback")
						return QuestionResponse{}, handlerCtx.Err()
					}
					return QuestionResponse{Answers: []QuestionAnswer{{QuestionID: r.Questions[0].ID, Text: questionText("probe answer")}}}, nil
				}
				defer close(done)
				if err := os.WriteFile(started, []byte("ready"), 0600); err != nil {
					t.Error(err)
				}
				select {
				case <-handlerCtx.Done():
					if err := os.WriteFile(canceled, []byte("canceled"), 0600); err != nil {
						t.Error(err)
					}
					close(withdrawn)
				case <-ctx.Done():
					t.Error("resolved callback remained active")
				}
				// A valid answer returned after resolution must never be serialized.
				return nativeQuestionAnswer(context.Background(), r)
			}}
			team := newTestTeamWithConfig(t, runtime, config)
			agent, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer agent.Close()
			task, err := agent.Message(ctx, mode)
			if err != nil {
				t.Fatal(err)
			}
			result, err := task.Wait(ctx)
			if err != nil || result.Text != "Resolved question canceled; other callback answered" {
				t.Fatal(result, err)
			}
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if calls.Load() != 2 {
				t.Fatal(calls.Load())
			}
			runtime.mu.Lock()
			native := runtime.agents[agent.c.id]
			runtime.mu.Unlock()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for {
				native.conn.mu.Lock()
				pending := len(native.conn.callbacks)
				native.conn.mu.Unlock()
				if pending == 0 {
					break
				}
				select {
				case <-tick.C:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			next, err := agent.Message(ctx, "questions-no-late")
			if err != nil {
				t.Fatal(err)
			}
			if result, err := next.Wait(ctx); err != nil || result.Text != "No late response" {
				t.Fatal(result, err)
			}
			if data, err := os.ReadFile(replies); err == nil && len(data) > 0 {
				t.Fatal("resolved callback sent a late reply", string(data))
			} else if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
		})
	}
}

// MarshalJSON runs after the callback handler has returned its validated reply.
// With the writer lock held by the test, readiness is an observable barrier:
// the reply is prepared for transport but cannot have started a write.
type preparedQuestionReply struct {
	value    any
	prepared chan<- struct{}
}

func (r preparedQuestionReply) MarshalJSON() ([]byte, error) {
	data, err := json.Marshal(r.value)
	if err != nil {
		return nil, err
	}
	r.prepared <- struct{}{}
	return data, nil
}

func TestCanceledQuestionReplyQueuedBehindWriter(t *testing.T) {
	for _, test := range []struct {
		provider Provider
		cancel   string
	}{{Codex, "request-resolution"}, {Codex, "message-completion"}, {Claude, "native-withdrawal"}, {Claude, "message-completion"}} {
		t.Run(string(test.provider)+"/"+test.cancel, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			message, cancelMessage := context.WithCancel(ctx)
			defer cancelMessage()
			var calls atomic.Int32
			tools := &toolEndpoint{config: AgentConfig{Provider: test.provider, OnQuestion: func(ctx context.Context, r QuestionRequest) (QuestionResponse, error) {
				calls.Add(1)
				return nativeQuestionAnswer(ctx, r)
			}}}
			tools.begin(message, func(Event) {})
			defer tools.end()
			native := &nativeAgent{config: AgentConfig{Provider: test.provider}, tools: tools, conversation: "thread"}
			request := wireFrame{Type: "control_request", RequestID: "question-request", Request: json.RawMessage(`{"subtype":"can_use_tool","tool_name":"AskUserQuestion","input":{"questions":[{"header":"Language","question":"Pick","multiSelect":false,"options":[{"label":"Go","description":"Compiled"},{"label":"Rust","description":"Safe"}]}]}}`)}
			key := request.RequestID
			if test.provider == Codex {
				scope := native.beginQuestionTurn(message)
				scope.turn = "turn"
				close(scope.ready)
				defer native.endQuestionTurn(scope)
				request = wireFrame{ID: json.RawMessage(`"question-request"`), Method: "item/tool/requestUserInput", Params: json.RawMessage(`{"threadId":"thread","turnId":"turn","itemId":"item","isBlocking":true,"questions":[{"id":"q","header":"Free","question":"Input"}]}`)}
				key, _ = rpcIDKey(request.ID)
			}
			writes := make(chan []byte, 2)
			prepared := make(chan struct{}, 1)
			conn := &connection{ctx: ctx, rpc: test.provider == Codex, callbacks: make(map[string]context.CancelFunc), stdin: questionReplyWriter{writes}}
			conn.handler = func(parent context.Context, f wireFrame) (any, error) {
				value, err := native.callback(parent, f)
				if err != nil {
					return nil, err
				}
				return preparedQuestionReply{value: value, prepared: prepared}, nil
			}
			conn.beginMessageCallbacks(message)
			defer conn.endMessageCallbacks(message)
			conn.writeMu.Lock()
			var unlockOnce sync.Once
			unlock := func() { unlockOnce.Do(func() { conn.writeMu.Unlock() }) }
			defer unlock()
			conn.callback(key, request)
			select {
			case <-prepared:
			case <-ctx.Done():
				t.Fatal("question reply not prepared", ctx.Err())
			}
			if calls.Load() != 1 {
				t.Fatal("question handler did not return", calls.Load())
			}
			// The existing native reader fixtures exercise signal -> cancelCallback.
			// Here cancellation is forced only after its validated reply is queued.
			if test.cancel == "message-completion" {
				cancelMessage()
			} else {
				conn.cancelCallback(key)
			}
			unlock()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for {
				conn.mu.Lock()
				pending := len(conn.callbacks)
				conn.mu.Unlock()
				if pending == 0 {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("queued reply did not finish", ctx.Err())
				case <-tick.C:
				}
			}
			select {
			case data := <-writes:
				t.Fatalf("canceled queued reply started a write: %s", data)
			default:
			}
			if ctx.Err() != nil || conn.err != nil {
				t.Fatal("skipped callback poisoned connection", ctx.Err(), conn.err)
			}
			if err := conn.send(map[string]any{"stillHealthy": true}); err != nil {
				t.Fatal(err)
			}
			select {
			case data := <-writes:
				if !strings.Contains(string(data), `"stillHealthy":true`) {
					t.Fatal(string(data))
				}
			case <-ctx.Done():
				t.Fatal("connection control write failed", ctx.Err())
			}
		})
	}
}
