package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func countOutputSchema() map[string]any {
	return map[string]any{
		"type":       "object",
		"properties": map[string]any{"count": map[string]any{"type": "integer", "minimum": 1}},
		"required":   []string{"count"}, "additionalProperties": false,
	}
}

func TestOutputSchemaValidationBeforeWork(t *testing.T) {
	for name, schema := range map[string]map[string]any{
		"invalid type":            {"type": "not-a-type"},
		"bad bound":               {"type": "number", "minimum": "one"},
		"remote reference":        {"$ref": "https://example.invalid/secret-credential-do-not-log"},
		"missing local reference": {"$ref": "#/$defs/missing"},
		"nonfinite number":        {"const": math.NaN()},
		"non-JSON value":          {"const": make(chan int)},
		"marshaler error":         {"const": secretSchemaMarshaler{}},
		"marshaler panic":         {"const": panickingSchemaMarshaler{}},
		"out-of-range exponent":   {"multipleOf": json.Number("1e9999999999")},
	} {
		t.Run(name, func(t *testing.T) {
			backend := &lifecycleBackend{
				backendFunc: func(context.Context, Request, func(Event)) (Response, error) {
					t.Error("ran with invalid schema")
					return Response{}, errors.New("ran with invalid schema")
				},
				start: func(context.Context, Request) error {
					t.Error("started with invalid schema")
					return errors.New("started with invalid schema")
				},
			}
			_, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex, OutputSchema: schema}}})
			if !errors.Is(err, ErrInvalidOutputSchema) || strings.Contains(err.Error(), "secret-credential") {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = (&SDKRuntime{}).Start(ctx, Request{AgentID: "invalid-schema", Agent: AgentConfig{Provider: Codex, OutputSchema: schema}})
			if !errors.Is(err, ErrInvalidOutputSchema) || strings.Contains(err.Error(), "secret-credential") {
				t.Fatal("direct runtime schema validation differed", err)
			}
		})
	}
	if _, err := New(Options{Backend: &SDKRuntime{}, Agents: map[string]AgentConfig{"a": {Provider: Antigravity, OutputSchema: countOutputSchema()}}}); !errors.Is(err, ErrUnsupportedOutputSchema) {
		t.Fatal("unsupported output schema accepted", err)
	}
	// Direct backend initialization also fails before installing/authenticating.
	if err := (&SDKRuntime{}).Start(context.Background(), Request{AgentID: "a", Agent: AgentConfig{Provider: Antigravity, OutputSchema: countOutputSchema()}}); !errors.Is(err, ErrUnsupportedOutputSchema) {
		t.Fatal("unsupported output schema reached runtime setup", err)
	}
	config := AgentConfig{Provider: Codex, OutputSchema: countOutputSchema(), Native: map[string]any{"turn": map[string]any{"outputSchema": map[string]any{}}}}
	if err := validateNative(config); err == nil {
		t.Fatal("accepted conflicting schema owners")
	}
	if _, err := New(Options{Backend: backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{}, nil }), Agents: map[string]AgentConfig{"a": config}}); err == nil {
		t.Fatal("orchestrator accepted conflicting schema owners")
	}
}

type secretSchemaMarshaler struct{}

func (secretSchemaMarshaler) MarshalJSON() ([]byte, error) {
	return nil, errors.New("secret-credential-do-not-log")
}

type panickingSchemaMarshaler struct{}

func (panickingSchemaMarshaler) MarshalJSON() ([]byte, error) {
	panic("secret-credential-do-not-log")
}

type statefulSchemaMarshaler struct {
	calls atomic.Int64
	after int64
	mode  string
}

func (m *statefulSchemaMarshaler) MarshalJSON() ([]byte, error) {
	if m.calls.Add(1) >= m.after {
		switch m.mode {
		case "error":
			return nil, errors.New("secret-credential-do-not-log")
		case "panic":
			panic("secret-credential-do-not-log")
		case "change":
			return []byte(`{"type":"string"}`), nil
		}
	}
	return []byte(`{"type":"integer","minimum":1,"maximum":9007199254740993}`), nil
}

func TestOutputSchemaSnapshot(t *testing.T) {
	for _, mode := range []string{"error", "panic", "change"} {
		for _, after := range []int64{2, 3} {
			t.Run(fmt.Sprintf("%s-after-%d", mode, after), func(t *testing.T) {
				marshaler := &statefulSchemaMarshaler{after: after, mode: mode}
				schema := countOutputSchema()
				schema["properties"].(map[string]any)["count"] = marshaler
				backend := backendFunc(func(_ context.Context, request Request, _ func(Event)) (Response, error) {
					count := request.Agent.OutputSchema["properties"].(map[string]any)["count"].(map[string]any)
					if count["type"] != "integer" || count["maximum"] != json.Number("9007199254740993") {
						return Response{}, errors.New("native configuration differs from initial schema snapshot")
					}
					count["type"] = "string"
					return Response{Structured: json.RawMessage(request.Prompt), Accounting: testAccounting()}, nil
				})
				team, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex, OutputSchema: schema}}})
				if err != nil {
					t.Fatal(err)
				}
				defer team.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				a, err := team.Start(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				defer a.Close()
				for _, prompt := range []string{`{"count":1}`, `{"count":9007199254740993}`} {
					h, err := a.Message(ctx, prompt)
					if err != nil {
						t.Fatal(err)
					}
					if result, err := h.Wait(ctx); err != nil || string(result.Structured) != prompt {
						t.Fatal(result, err)
					}
				}
				if marshaler.calls.Load() != 1 {
					t.Fatal("caller schema serialized repeatedly", marshaler.calls.Load())
				}
			})
		}
	}
}

func TestOutputSchemaDirectRuntimeSnapshot(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude} {
		for _, mode := range []string{"error", "panic", "change"} {
			for _, after := range []int64{2, 3} {
				t.Run(fmt.Sprintf("%s/%s-after-%d", provider, mode, after), func(t *testing.T) {
					marshaler := &statefulSchemaMarshaler{after: after, mode: mode}
					schema := countOutputSchema()
					schema["properties"].(map[string]any)["count"] = marshaler
					expected := countOutputSchema()
					expected["properties"].(map[string]any)["count"].(map[string]any)["maximum"] = json.Number("9007199254740993")
					encoded, err := json.Marshal(expected)
					if err != nil {
						t.Fatal(err)
					}
					runtime := fixtureRuntime(t, provider, "FIXTURE_EXPECT_OUTPUT_SCHEMA="+string(encoded))
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					request := Request{AgentID: "snapshot", Agent: AgentConfig{Provider: provider, OutputSchema: schema}, Prompt: "structured"}
					if err := runtime.Start(ctx, request); err != nil {
						t.Fatal(err)
					}
					defer runtime.CloseAgent(ctx, request.AgentID)
					if _, err := runtime.Run(ctx, request, nil); err != nil {
						t.Fatal(err)
					}
					count := runtime.agents[request.AgentID].config.OutputSchema["properties"].(map[string]any)["count"].(map[string]any)
					if count["type"] != "integer" || count["maximum"] != json.Number("9007199254740993") || marshaler.calls.Load() != 1 {
						t.Fatal("native configuration differs from initial schema snapshot", count, marshaler.calls.Load())
					}
				})
			}
		}
	}
}

func TestStructuredOutputOutOfRangeNumbers(t *testing.T) {
	validator, err := compileOutputSchema(map[string]any{"type": "number", "minimum": 0})
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{"1e9999999999", "1e-9999999999"} {
		data, err := validator.validate(json.RawMessage(input))
		if data != nil || !errors.Is(err, ErrInvalidStructuredOutput) || strings.Contains(err.Error(), input) {
			t.Fatal("out-of-range number did not produce a redacted validation error", data, err)
		}
	}
	if data, err := validator.validate(json.RawMessage(`9007199254740993`)); err != nil || string(data) != "9007199254740993" {
		t.Fatal("failed validation damaged validator or numeric precision", string(data), err)
	}
}

func TestStructuredOutputDuplicateMembers(t *testing.T) {
	validator, err := compileOutputSchema(map[string]any{
		"type": "object",
		"properties": map[string]any{"payload": map[string]any{
			"type": "object", "properties": map[string]any{"safe": map[string]any{"type": "integer"}},
			"required": []string{"safe"}, "additionalProperties": false,
		}},
		"required": []string{"payload"}, "additionalProperties": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := validator.validate(json.RawMessage(`{"payload":{"forbidden":"excluded"},"payload":{"safe":9007199254740993}}`))
	if err != nil {
		t.Fatal(err)
	}
	value, err := DecodeStructured[struct {
		Payload struct {
			Safe      int64
			Forbidden string
		}
	}](Result{Structured: data})
	if err != nil || value.Payload.Safe != 9007199254740993 || value.Payload.Forbidden != "" {
		t.Fatal("decoded value differs from schema-validated document", value, err)
	}
	if string(data) != `{"payload":{"safe":9007199254740993}}` {
		t.Fatal("published JSON differs from validated document", string(data))
	}
}

func TestOutputSchemaBundledResourcesAndNoRetrieval(t *testing.T) {
	validator, err := compileOutputSchema(map[string]any{"$ref": "http://json-schema.org/draft-07/schema#/definitions/nonNegativeInteger"})
	if err != nil {
		t.Fatal("bundled standard meta-schema reference rejected", err)
	}
	if _, err := validator.validate(json.RawMessage(`0`)); err != nil {
		t.Fatal(err)
	}
	if _, err := validator.validate(json.RawMessage(`-1`)); !errors.Is(err, ErrInvalidStructuredOutput) {
		t.Fatal(err)
	}
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(`{"type":"integer"}`))
	}))
	defer server.Close()
	file := filepath.Join(t.TempDir(), "schema.json")
	if err := os.WriteFile(file, []byte(`{"type":"integer"}`), 0600); err != nil {
		t.Fatal(err)
	}
	fileURL := (&url.URL{Scheme: "file", Path: file}).String()
	for _, ref := range []string{server.URL, fileURL} {
		if _, err := compileOutputSchema(map[string]any{"$ref": ref}); !errors.Is(err, ErrInvalidOutputSchema) {
			t.Fatal("external schema retrieval was allowed", ref, err)
		}
	}
	if requests.Load() != 0 {
		t.Fatal("output validation retrieved a remote schema")
	}
}

func TestStructuredOutputJSONAndDecoding(t *testing.T) {
	validator, err := compileOutputSchema(countOutputSchema())
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{"", "   ", "{} {}", `{"count":`, `{"count":"secret-credential-do-not-log"}`, `{"count":0}`, `{"count":1,"extra":true}`, "null"} {
		if data, err := validator.validate(json.RawMessage(input)); !errors.Is(err, ErrInvalidStructuredOutput) || data != nil || strings.Contains(err.Error(), "secret-credential") {
			t.Fatalf("input %q: %q, %v", input, data, err)
		}
	}
	data, err := validator.validate(json.RawMessage(`{"count":7}`))
	if err != nil {
		t.Fatal(err)
	}
	value, err := DecodeStructured[struct{ Count int }](Result{Structured: data})
	if err != nil || value.Count != 7 {
		t.Fatal(value, err)
	}
	if _, err := DecodeStructured[struct{ Count string }](Result{Structured: data}); !errors.Is(err, ErrDecodeStructuredOutput) {
		t.Fatal(err)
	}
	if _, err := DecodeStructured[any](Result{}); !errors.Is(err, ErrNoStructuredOutput) {
		t.Fatal(err)
	}
	if _, err := DecodeStructured[any](Result{Structured: json.RawMessage(`{} {}`)}); !errors.Is(err, ErrDecodeStructuredOutput) {
		t.Fatal(err)
	}
	if _, err := DecodeStructured[secretDecoder](Result{Structured: data}); !errors.Is(err, ErrDecodeStructuredOutput) || strings.Contains(err.Error(), "secret-credential") {
		t.Fatal("decoder error leaked output", err)
	}
	// An explicit JSON null is a value, distinct from an absent result.
	anySchema, err := compileOutputSchema(map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	null, err := anySchema.validate(json.RawMessage(`null`))
	if err != nil {
		t.Fatal(err)
	}
	if value, err := DecodeStructured[*int](Result{Structured: null}); err != nil || value != nil {
		t.Fatal(value, err)
	}
}

type secretDecoder struct{}

func (*secretDecoder) UnmarshalJSON([]byte) error {
	return errors.New("secret-credential-do-not-log")
}

func TestOutputSchemaLocalReferencesAndNumberPrecision(t *testing.T) {
	// An explicitly empty schema still requests structured output after a
	// configuration round trip; nil alone disables it.
	for _, schema := range []map[string]any{nil, {}} {
		data, err := json.Marshal(AgentConfig{OutputSchema: schema})
		if err != nil {
			t.Fatal(err)
		}
		var config AgentConfig
		if err := json.Unmarshal(data, &config); err != nil || (config.OutputSchema == nil) != (schema == nil) {
			t.Fatal("lost output schema presence", string(data), err)
		}
	}
	schema := map[string]any{
		"$defs": map[string]any{"large": map[string]any{"type": "integer", "minimum": json.Number("9007199254740993")}},
		"$ref":  "#/$defs/large",
	}
	validator, err := compileOutputSchema(copyOutputSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := validator.validate(json.RawMessage(`9007199254740992`)); !errors.Is(err, ErrInvalidStructuredOutput) {
		t.Fatal("rounded schema bound", err)
	}
	data, err := validator.validate(json.RawMessage(`9007199254740993`))
	if err != nil {
		t.Fatal(err)
	}
	if value, err := DecodeStructured[int64](Result{Structured: data}); err != nil || value != 9007199254740993 {
		t.Fatal(value, err)
	}
}

func TestStructuredOutputCustomBackendIsolationAndFailures(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	schema := countOutputSchema()
	backendErr := errors.New("backend error")
	backend := backendFunc(func(_ context.Context, request Request, _ func(Event)) (Response, error) {
		if request.Agent.OutputSchema["type"] != "object" {
			t.Error("schema configuration mutated")
			return Response{}, errors.New("schema configuration mutated")
		}
		request.Agent.OutputSchema["type"] = "string"
		response := Response{Text: `{"count":99}`, Structured: json.RawMessage(request.Prompt), Accounting: testAccounting()}
		if request.Prompt == "missing" {
			response.Structured = nil
		}
		if request.Prompt == "backend-error" {
			response.Structured = nil
			return response, backendErr
		}
		return response, nil
	})
	team, err := New(Options{Backend: backend, Prices: testPrices(), Agents: map[string]AgentConfig{"a": {Provider: Codex, OutputSchema: schema}}})
	if err != nil {
		t.Fatal(err)
	}
	defer team.Close()
	schema["type"] = "string"
	schema["properties"].(map[string]any)["count"].(map[string]any)["type"] = "string"
	agent, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	h, err := agent.Message(ctx, `{"count":1}`)
	if err != nil {
		t.Fatal(err)
	}
	result, err := h.Wait(ctx)
	if err != nil || string(result.Structured) != `{"count":1}` || result.Text != `{"count":99}` {
		t.Fatal(result, err)
	}
	result.Structured[0] = 'x'
	repeated, err := h.Wait(ctx)
	if err != nil || string(repeated.Structured) != `{"count":1}` {
		t.Fatal("repeated wait changed", repeated, err)
	}
	completed := agent.Results()
	completed[0].Result.Structured[0] = 'x'
	if string(agent.Results()[0].Result.Structured) != `{"count":1}` {
		t.Fatal("Results exposed mutable stored output")
	}
	for _, prompt := range []string{`{"count":0}`, "missing", "backend-error", `{"count":2}`} {
		h, err := agent.Message(ctx, prompt)
		if err != nil {
			t.Fatal(err)
		}
		r, err := h.Wait(ctx)
		switch prompt {
		case "backend-error":
			if !errors.Is(err, backendErr) || errors.Is(err, ErrInvalidStructuredOutput) {
				t.Fatal(err)
			}
		case `{"count":0}`, "missing":
			if !errors.Is(err, ErrInvalidStructuredOutput) || r.Structured != nil {
				t.Fatal(r, err)
			}
		default:
			if err != nil {
				t.Fatal(err)
			}
		}
		if r.Cost.EstimatedUSD == nil {
			t.Fatal("failure lost accounting", r.Cost)
		}
	}
	entries := team.Ledger().Entries()
	if len(entries) != 5 || entries[1].Status != "failed" || entries[2].Status != "failed" || entries[3].Status != "failed" || entries[4].Status != "completed" {
		t.Fatal(entries)
	}
}

func TestStructuredOutputNativeMappingsAndHealthyFollowups(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude} {
		t.Run(string(provider), func(t *testing.T) {
			schema := countOutputSchema()
			// Number bounds exercise the validator's numeric conversion even for
			// JSON-valid numbers whose exponents exceed its supported range.
			schema["properties"].(map[string]any)["count"].(map[string]any)["type"] = "number"
			encoded, _ := json.Marshal(schema)
			runtime := fixtureRuntime(t, provider, "FIXTURE_EXPECT_OUTPUT_SCHEMA="+string(encoded))
			prices := testPrices()
			prices[Claude] = prices[Codex]
			var mu sync.Mutex
			var events []Event
			team, err := New(Options{Backend: runtime, Prices: prices, Agents: map[string]AgentConfig{"a": {Provider: provider, OutputSchema: schema}}, OnEvent: func(e Event) { mu.Lock(); events = append(events, e); mu.Unlock() }})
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
			prompts := []string{"structured", "structured-invalid", "structured", "structured-missing", "structured-null", "structured", "structured-out-of-range", "structured"}
			if provider == Codex {
				prompts = append(prompts, "structured-malformed", "structured")
			}
			var conversation string
			var firstCost *float64
			for i, prompt := range prompts {
				h, err := a.Message(ctx, prompt)
				if err != nil {
					t.Fatal(err)
				}
				r, err := h.Wait(ctx)
				if prompt == "structured" {
					value, decodeErr := DecodeStructured[struct{ Count int }](r)
					if err != nil || decodeErr != nil || value.Count != i+1 {
						t.Fatal(r, err, decodeErr)
					}
					if provider == Claude && r.Text != prompt {
						t.Fatal("overwrote separate answer text", r.Text)
					}
				} else if !errors.Is(err, ErrInvalidStructuredOutput) || r.Structured != nil || strings.Contains(err.Error(), "secret-credential") {
					t.Fatal(r, err)
				}
				if i == 0 {
					conversation = runtime.agents[a.c.id].conversation
					firstCost = r.Cost.EstimatedUSD
				}
				if conversation == "" || runtime.agents[a.c.id].conversation != conversation || runtime.agents[a.c.id].failed {
					t.Fatal("local validation lost healthy conversation")
				}
				if firstCost == nil || r.Cost.EstimatedUSD == nil {
					t.Fatal("lost cost after validation", r.Cost)
				}
				closeEnough(t, r.Cost.EstimatedUSD, *firstCost)
			}
			if entries := team.Ledger().Entries(); len(entries) != len(prompts) || entries[1].Status != "failed" || entries[2].Status != "completed" || entries[6].Status != "failed" || entries[7].Status != "completed" {
				t.Fatal(entries)
			}
			mu.Lock()
			data, _ := json.Marshal(events)
			mu.Unlock()
			if strings.Contains(string(data), "secret-credential") {
				t.Fatal("raw output leaked into event diagnostics")
			}
		})
	}
}

func TestStructuredOutputCancellationAndTextCompatibility(t *testing.T) {
	for _, provider := range []Provider{Codex, Claude} {
		t.Run(string(provider), func(t *testing.T) {
			runtime := fixtureRuntime(t, provider)
			nativeStarted := make(chan struct{}, 1)
			var starts atomic.Int64
			startedTool := Tool{Name: "native_started", InputSchema: map[string]any{"type": "object", "additionalProperties": false}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
				starts.Add(1)
				select {
				case nativeStarted <- struct{}{}:
				default:
				}
				return true, ctx.Err()
			}}
			team, err := New(Options{Backend: runtime, Agents: map[string]AgentConfig{"a": {Provider: provider, OutputSchema: countOutputSchema(), Tools: []Tool{startedTool}}, "text": {Provider: provider}}})
			if err != nil {
				t.Fatal(err)
			}
			defer team.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			text, err := team.Run(ctx, "text", "ordinary answer")
			if err != nil || text.Text != "ordinary answer" || text.Structured != nil {
				t.Fatal(text, err)
			}
			a, err := team.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			work, stop := context.WithCancel(ctx)
			defer stop()
			h, err := a.Message(work, "structured-cancel")
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-nativeStarted:
			case <-ctx.Done():
				t.Fatal("native fixture did not handle the prompt", ctx.Err())
			}
			stop()
			r, err := h.Wait(ctx)
			if !errors.Is(err, context.Canceled) || r.Structured != nil || r.Cost.Status != "cancelled" || r.Cost.EstimatedUSD != nil || r.TaskID == "" {
				t.Fatal(r, err)
			}
			followup, err := a.Message(ctx, "structured")
			if err != nil {
				t.Fatal(err)
			}
			after, err := followup.Wait(ctx)
			if err == nil || !strings.Contains(err.Error(), "lost") || after.Structured != nil || starts.Load() != 1 {
				t.Fatal("uncertain conversation was replayed", after, err, starts.Load())
			}
			entries := team.Ledger().Entries()
			if len(entries) != 3 || entries[1].TaskID != r.TaskID || entries[1].Status != "cancelled" || entries[1].EstimatedUSD != nil || entries[2].Status != "failed" {
				t.Fatal("incorrect cancellation accounting", entries)
			}
		})
	}
}
