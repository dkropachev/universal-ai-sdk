package agents

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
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
	} {
		t.Run(name, func(t *testing.T) {
			backend := &lifecycleBackend{
				backendFunc: func(context.Context, Request, func(Event)) (Response, error) {
					t.Fatal("ran with invalid schema")
					return Response{}, nil
				},
				start: func(context.Context, Request) error { t.Fatal("started with invalid schema"); return nil },
			}
			_, err := New(Options{Backend: backend, Agents: map[string]AgentConfig{"a": {Provider: Codex, OutputSchema: schema}}})
			if !errors.Is(err, ErrInvalidOutputSchema) || strings.Contains(err.Error(), "secret-credential") {
				t.Fatal(err)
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
	schema := countOutputSchema()
	backendErr := errors.New("backend error")
	backend := backendFunc(func(_ context.Context, request Request, _ func(Event)) (Response, error) {
		if request.Agent.OutputSchema["type"] != "object" {
			t.Fatal("schema configuration mutated")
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
	agent, err := team.Start(context.Background(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	h, _ := agent.Message(context.Background(), `{"count":1}`)
	result, err := h.Wait(context.Background())
	if err != nil || string(result.Structured) != `{"count":1}` || result.Text != `{"count":99}` {
		t.Fatal(result, err)
	}
	result.Structured[0] = 'x'
	repeated, err := h.Wait(context.Background())
	if err != nil || string(repeated.Structured) != `{"count":1}` {
		t.Fatal("repeated wait changed", repeated, err)
	}
	completed := agent.Results()
	completed[0].Result.Structured[0] = 'x'
	if string(agent.Results()[0].Result.Structured) != `{"count":1}` {
		t.Fatal("Results exposed mutable stored output")
	}
	for _, prompt := range []string{`{"count":0}`, "missing", "backend-error", `{"count":2}`} {
		h, err := agent.Message(context.Background(), prompt)
		if err != nil {
			t.Fatal(err)
		}
		r, err := h.Wait(context.Background())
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
			prompts := []string{"structured", "structured-invalid", "structured", "structured-missing", "structured-null", "structured"}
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
			if entries := team.Ledger().Entries(); len(entries) != len(prompts) || entries[1].Status != "failed" || entries[2].Status != "completed" {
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
			team, err := New(Options{Backend: runtime, Agents: map[string]AgentConfig{"a": {Provider: provider, OutputSchema: countOutputSchema()}, "text": {Provider: provider}}})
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
			work, stop := context.WithTimeout(ctx, 150*time.Millisecond)
			defer stop()
			h, _ := a.Message(work, "hang")
			r, err := h.Wait(ctx)
			if !errors.Is(err, context.DeadlineExceeded) || r.Structured != nil || r.Cost.Status != "cancelled" {
				t.Fatal(r, err)
			}
		})
	}
}
