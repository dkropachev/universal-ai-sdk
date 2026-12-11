// Offline demo of fan-out, cancellation, per-task failures and cost records.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/examples/internal/demo"
)

func main() {
	ledger := agents.NewLedger()
	defer ledger.Close()
	team, err := agents.New(agents.Options{Backend: demo.Backend{}, Concurrency: 2, Prices: demo.Prices(), Ledger: ledger,
		Agents: map[string]agents.AgentConfig{
			"claude":      {Provider: agents.Claude, Billing: agents.Subscription},
			"codex":       {Provider: agents.Codex, Billing: agents.Subscription},
			"antigravity": {Provider: agents.Antigravity, Billing: agents.API},
		}})
	if err != nil {
		log.Fatal(err)
	}
	defer team.Close()
	fmt.Println("Offline simulation: three harnesses, concurrency two, synthetic dollar rates.")
	for _, outcome := range team.Parallel(context.Background(),
		agents.Task{Agent: "claude", Prompt: "Suggest a project name"},
		agents.Task{Agent: "codex", Prompt: "Suggest a directory layout"},
		agents.Task{Agent: "antigravity", Prompt: "Suggest validation steps"},
	) {
		fmt.Printf("%s: %s (error=%v)\n", outcome.Result.Agent, outcome.Result.Text, outcome.Err)
	}
	// An already-cancelled task is recorded with unknown usage, not a zero cost.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _ = team.Run(ctx, "codex", "This task will not start")
	data, _ := json.MarshalIndent(ledger.Summary(""), "", "  ")
	fmt.Println(string(data))
}
