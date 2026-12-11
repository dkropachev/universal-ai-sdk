// Package demo contains a deterministic offline harness for workflow examples.
// It simulates usage and answers; it does not contact any model service.
package demo

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type Backend struct{}

func (Backend) Run(ctx context.Context, request agents.Request, emit func(agents.Event)) (agents.Response, error) {
	select {
	case <-time.After(50 * time.Millisecond):
	case <-ctx.Done():
		return agents.Response{}, ctx.Err()
	}
	for _, tool := range request.Agent.Tools {
		if tool.Name == "project_info" {
			emit(agents.Event{Type: "tool.call"})
			if _, err := tool.Execute(ctx, json.RawMessage(`{}`)); err != nil {
				return agents.Response{}, err
			}
			emit(agents.Event{Type: "tool.result"})
		}
	}
	accounting := &agents.NativeAccounting{Provider: request.Agent.Provider, Model: "demo"}
	switch request.Agent.Provider {
	case agents.Claude:
		turns := 1.0
		value, _ := json.Marshal(map[string]float64{"inputTokens": 1000 * turns, "outputTokens": 200 * turns, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0, "webSearchRequests": 0})
		accounting.Models = map[string]json.RawMessage{"demo": value}
		accounting.ReportedUSD = agents.USD(turns * 0.01)
	case agents.Codex:
		accounting.Usage = json.RawMessage(`{"input_tokens":1000,"cached_input_tokens":100,"cache_write_input_tokens":0,"output_tokens":200,"reasoning_output_tokens":50}`)
	case agents.Antigravity:
		accounting.Usage = json.RawMessage(`{"prompt_token_count":1000,"cached_content_token_count":100,"candidates_token_count":150,"thoughts_token_count":50,"total_token_count":1200}`)
	}
	return agents.Response{Text: fmt.Sprintf("[simulated %s] Completed task: %.120s", request.Agent.Provider, request.Prompt), Accounting: accounting}, nil
}

// Prices are invented example rates, deliberately unrelated to current pricing.
func Prices() agents.PriceBook {
	book := make(agents.PriceBook)
	for _, provider := range []agents.Provider{agents.Claude, agents.Codex, agents.Antigravity} {
		book[provider] = map[string]agents.Rates{"demo": {Input: 2, Output: 10, CacheRead: agents.USD(0.2), CacheWrite: agents.USD(2.5), Label: "synthetic demo tariff, not market pricing"}}
	}
	return book
}
