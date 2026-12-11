// An owned agent processes queued messages FIFO and keeps its conversation.
package main

import (
	"context"
	"flag"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"github.com/dkropachev/universal-ai-sdk/examples/internal/demo"
	"log"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() error {
	live := flag.Bool("live", false, "Use a prepared native Codex runtime")
	directory := flag.String("runtime", ".runtime", "Private runtime directory")
	flag.Parse()
	var backend agents.Backend = demo.Backend{}
	prices := demo.Prices()
	if *live {
		backend = &agents.SDKRuntime{Directory: *directory}
		prices = nil
	} else {
		fmt.Println("Offline simulation; answers and rates are synthetic.")
	}
	team, err := agents.New(agents.Options{Backend: backend, Prices: prices, Agents: map[string]agents.AgentConfig{"builder": {Provider: agents.Codex, Billing: agents.Subscription, Instructions: "Answer in text; do not modify files."}}})
	if err != nil {
		return err
	}
	defer team.Close()
	ctx := context.Background()
	agent, err := team.Start(ctx, "builder")
	if err != nil {
		return err
	}
	defer agent.Close()
	work, err := agent.Message(ctx, "Suggest a Go project layout")
	if err != nil {
		return err
	}
	followup, err := agent.Message(ctx, "Review your preceding layout for unnecessary complexity")
	if err != nil {
		return err
	}
	for _, task := range []*agents.TaskHandle{work, followup} {
		result, err := task.Wait(ctx)
		if err != nil {
			return err
		}
		fmt.Println(result.Text)
	}
	if err := agent.Wait(ctx); err != nil {
		return err
	}
	fmt.Printf("Completed %d messages.\n", len(agent.Results()))
	return nil
}
