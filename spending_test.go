package agents

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func closeEnough(t *testing.T, got *float64, want float64) {
	t.Helper()
	if got == nil || math.Abs(*got-want) > 1e-12 {
		t.Fatalf("amount = %v, want %.12f", got, want)
	}
}

func TestCodexDisjointCostsAndNoReasoningDoubleCount(t *testing.T) {
	cost := estimate(testAccounting(), nil, false, AgentConfig{Provider: Codex}, testPrices())
	closeEnough(t, cost.EstimatedUSD, (85*2+10*0.2+5*3+20*10)/1e6)
	if cost.ReportedUSD != nil || cost.ChargedUSD != nil {
		t.Fatal("invented bill")
	}
}

func TestClaudeCumulativeAccountingAcrossResumes(t *testing.T) {
	makeSnapshot := func(input, output, usd float64) *NativeAccounting {
		data, _ := json.Marshal(map[string]float64{"inputTokens": input, "outputTokens": output, "cacheReadInputTokens": 0, "cacheCreationInputTokens": 0, "webSearchRequests": 0})
		return &NativeAccounting{Provider: Claude, Cumulative: true, Models: map[string]json.RawMessage{"model": data}, ReportedUSD: USD(usd)}
	}
	book := PriceBook{Claude: {"model": {Input: 2, Output: 10}}}
	config := AgentConfig{Provider: Claude, Billing: Subscription}
	first, second := makeSnapshot(1000, 200, .01), makeSnapshot(1500, 300, .015)
	cost := estimate(first, nil, false, config, book)
	closeEnough(t, cost.EstimatedUSD, .004)
	closeEnough(t, cost.ReportedUSD, .01)
	cost = estimate(second, first, true, config, book)
	closeEnough(t, cost.EstimatedUSD, .002)
	closeEnough(t, cost.ReportedUSD, .005)
	missing := estimate(second, nil, true, config, book)
	if missing.EstimatedUSD != nil || missing.ReportedUSD != nil {
		t.Fatal("counted unknown resumed history as a new turn")
	}
	reset := estimate(first, second, true, config, book)
	if reset.EstimatedUSD != nil || reset.ReportedUSD != nil {
		t.Fatal("negative/reset usage was priced")
	}
	// A previously used model with no new tokens needs no current tariff.
	zeroDelta := estimate(second, second, true, config, nil)
	closeEnough(t, zeroDelta.EstimatedUSD, 0)
}

func TestAntigravityThinkingAndCacheAccounting(t *testing.T) {
	current := &NativeAccounting{Provider: Antigravity, Model: "model", Usage: json.RawMessage(`{"prompt_token_count":1000,"cached_content_token_count":200,"candidates_token_count":300,"thoughts_token_count":100,"total_token_count":1400}`)}
	book := PriceBook{Antigravity: {"model": {Input: 2, Output: 10, CacheRead: USD(.2)}}}
	cost := estimate(current, nil, false, AgentConfig{Provider: Antigravity}, book)
	closeEnough(t, cost.EstimatedUSD, (800*2+200*.2+400*10)/1e6)
	if *cost.Models[0].Output != 400 {
		t.Fatal(cost.Models)
	}
}

func TestUnknownAndPartialPricesNeverBecomeZero(t *testing.T) {
	config := AgentConfig{Provider: Codex}
	unknown := estimate(testAccounting(), nil, false, config, nil)
	if unknown.EstimatedUSD != nil {
		t.Fatal("missing price became zero")
	}
	partial := estimate(testAccounting(), nil, false, config, PriceBook{Codex: {"test": {Input: 2, Output: 10}}})
	if partial.EstimatedUSD != nil || partial.KnownEstimatedUSD <= 0 {
		t.Fatal("missing cache tariff not marked partial")
	}
	missing := testAccounting()
	missing.Usage = json.RawMessage(`{"input_tokens":1,"output_tokens":2}`)
	if estimate(missing, nil, false, config, testPrices()).EstimatedUSD != nil {
		t.Fatal("missing counters became zero")
	}
	wrong := testAccounting()
	wrong.Provider = Claude
	if estimate(wrong, nil, false, config, testPrices()).EstimatedUSD != nil {
		t.Fatal("priced wrong provider usage")
	}
	if err := (PriceBook{Codex: {"bad": {Input: math.NaN()}}}).validate(); err == nil {
		t.Fatal("accepted NaN rate")
	}
}

func TestLedgerPersistenceConcurrencyAndUnknownTotals(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "spending.jsonl")
	ledger, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	for i := 0; i < 8; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if err := ledger.Record(Spending{TaskID: newID(), Agent: "a", EstimatedUSD: USD(.01), KnownEstimatedUSD: .01}); err != nil {
				t.Error(err)
			}
		}()
	}
	wait.Wait()
	if err := ledger.Record(Spending{TaskID: "unknown", Agent: "b"}); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Record(Spending{TaskID: "unknown"}); err == nil {
		t.Fatal("duplicate task accepted")
	}
	closeEnough(t, ledger.Summary("a").EstimatedUSD, .08)
	if summary := ledger.Summary(""); summary.EstimatedUSD != nil || summary.UnknownTasks != 1 || summary.Tasks != 9 {
		t.Fatal(summary)
	}
	entries := ledger.Entries()
	entries[0].Agent = "mutated"
	if ledger.Entries()[0].Agent != "a" {
		t.Fatal("ledger snapshot was mutable")
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}
	loaded, err := OpenLedger(path)
	if err != nil {
		t.Fatal(err)
	}
	defer loaded.Close()
	if loaded.Summary("").Tasks != 9 {
		t.Fatal("history was not restored")
	}
	if loaded.SummaryFor(SpendingFilter{Agent: "b"}).UnknownTasks != 1 {
		t.Fatal("filter lost unknown task")
	}
	bad := filepath.Join(t.TempDir(), "torn.jsonl")
	if err := os.WriteFile(bad, []byte(`{"taskId":`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenLedger(bad); err == nil {
		t.Fatal("ignored torn ledger row")
	}
}

func TestLedgerWriteFailurePreservesMemoryAndStopsAppending(t *testing.T) {
	ledger, err := OpenLedger(filepath.Join(t.TempDir(), "costs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	if err := ledger.file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Record(Spending{TaskID: "one", EstimatedUSD: USD(.01), KnownEstimatedUSD: .01}); err == nil {
		t.Fatal("hid persistence failure")
	}
	if err := ledger.Record(Spending{TaskID: "two"}); err == nil {
		t.Fatal("appended after persistence failure")
	}
	if len(ledger.Entries()) != 2 {
		t.Fatal("lost in-memory accounting evidence")
	}
}

func TestCumulativeCodexAcrossMultipleCallsAndMissingBaseline(t *testing.T) {
	config := AgentConfig{Provider: Codex, Model: "test"}
	first := &NativeAccounting{Provider: Codex, Model: "test", Cumulative: true, Usage: codexCumulativeUsage(json.RawMessage(`{"inputTokens":1000,"cachedInputTokens":100,"outputTokens":200}`))}
	second := &NativeAccounting{Provider: Codex, Model: "test", Cumulative: true, Usage: codexCumulativeUsage(json.RawMessage(`{"inputTokens":2500,"cachedInputTokens":300,"outputTokens":500}`))}
	cost := estimate(second, first, true, config, testPrices())
	closeEnough(t, cost.Models[0].Input, 1300)
	closeEnough(t, cost.Models[0].Output, 300)
	if cost.EstimatedUSD == nil {
		t.Fatal("lost complete cumulative usage")
	}
	if got := estimate(second, nil, true, config, testPrices()); got.EstimatedUSD != nil {
		t.Fatal("missing baseline fabricated delta")
	}
	reset := &NativeAccounting{Provider: Codex, Model: "test", Cumulative: true, Usage: codexCumulativeUsage(json.RawMessage(`{"inputTokens":1,"cachedInputTokens":0,"outputTokens":0}`))}
	if got := estimate(reset, second, true, config, testPrices()); got.EstimatedUSD != nil {
		t.Fatal("reset counters were billed as complete")
	}
}

func TestAntigravityOccupancyNeverBilledButUSDDeltasRemain(t *testing.T) {
	config := AgentConfig{Provider: Antigravity}
	first := &NativeAccounting{Provider: Antigravity, Cumulative: true, ReportedUSD: USD(.2)}
	second := &NativeAccounting{Provider: Antigravity, Cumulative: true, ReportedUSD: USD(.35)}
	cost := estimate(second, first, true, config, PriceBook{Antigravity: {"*": {Input: 1, Output: 1}}})
	if cost.EstimatedUSD != nil || len(cost.Models) != 0 {
		t.Fatal("invented billable tokens")
	}
	closeEnough(t, cost.ReportedUSD, .15)
}
