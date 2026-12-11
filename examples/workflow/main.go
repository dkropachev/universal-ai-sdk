// A workflow is ordinary Go code importing the library. This program is an
// example consumer, not an application shipped by the library itself.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/examples/internal/demo"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	live := flag.Bool("live", false, "Use real harnesses and authentication; default is offline simulation")
	runtimeDir := flag.String("runtime", ".runtime", "Private native runtime directory")
	pricePath := flag.String("prices", "", "JSON PriceBook with explicit model rates; absent live rates mean unknown cost")
	ledgerPath := flag.String("ledger", "", "Optional persistent JSON-lines spending ledger")
	prompt := flag.String("prompt", "Design a small Go CLI that organizes project notes.", "Workflow goal")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	var backend agents.Backend = demo.Backend{}
	prices := demo.Prices()
	if *live {
		backend = &agents.SDKRuntime{Directory: *runtimeDir}
		prices = nil
		fmt.Println("Running live harnesses. Configure provider authentication before starting.")
	} else {
		fmt.Println("Offline workflow simulation; answers, usage and dollar rates are synthetic.")
	}
	if *pricePath != "" {
		data, err := os.ReadFile(*pricePath)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, &prices); err != nil {
			return err
		}
	}
	ledger := agents.NewLedger()
	if *ledgerPath != "" {
		var err error
		ledger, err = agents.OpenLedger(*ledgerPath)
		if err != nil {
			return err
		}
	}
	defer ledger.Close()
	projectInfo := agents.Tool{Name: "project_info", Description: "Read the project constraints.", InputSchema: map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false}, Execute: func(ctx context.Context, _ json.RawMessage) (any, error) {
		return map[string]any{"language": "Go", "scope": "a small local CLI", "requirement": "preserve user notes"}, ctx.Err()
	}}
	team, err := agents.New(agents.Options{
		Backend: backend, Concurrency: 3, Prices: prices, Ledger: ledger,
		Agents: map[string]agents.AgentConfig{
			"planner":  {Provider: agents.Claude, Instructions: "Use project_info, then make a concise plan. Synthesize other agents' results when asked.", Tools: []agents.Tool{projectInfo}, Billing: agents.Subscription, Native: map[string]any{"tools": []string{}, "permissionMode": "dontAsk"}},
			"builder":  {Provider: agents.Codex, Instructions: "Propose a concrete implementation. Do not edit files.", Billing: agents.Subscription, Native: map[string]any{"thread": map[string]any{"sandbox": "read-only", "approvalPolicy": "never"}}},
			"reviewer": {Provider: agents.Antigravity, Instructions: "Identify design risks and missing requirements. Do not edit files.", Billing: agents.Subscription, Native: map[string]any{}},
		},
		OnEvent: func(event agents.Event) {
			if event.Type == "task.started" || event.Type == "task.completed" {
				fmt.Printf("%s %s (%s)\n", event.Type, event.Agent, event.Provider)
			}
		},
	})
	if err != nil {
		return err
	}
	defer team.Close()
	plan, err := team.Run(ctx, "planner", *prompt)
	if err != nil {
		return err
	}
	// Different harnesses run concurrently in the same Go program.
	work := team.Parallel(ctx,
		agents.Task{Agent: "builder", Prompt: "Propose an implementation for this plan:\n" + plan.Text},
		agents.Task{Agent: "reviewer", Prompt: "Review this plan independently:\n" + plan.Text},
	)
	for _, outcome := range work {
		if outcome.Err != nil {
			return outcome.Err
		}
	}
	// Explicit handoff carries text. Each agent retains its own native session.
	final, err := team.Run(ctx, "planner", "Synthesize the implementation and review into a final recommendation.\nImplementation:\n"+work[0].Result.Text+"\nReview:\n"+work[1].Result.Text)
	if err != nil {
		return err
	}
	fmt.Println(final.Text)
	data, _ := json.MarshalIndent(ledger.Summary(""), "", "  ")
	fmt.Printf("Spending summary (estimated value, not invoices):\n%s\n", data)
	return nil
}
