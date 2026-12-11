// This example passes validated JSON from a planner to a reviewer. It runs
// offline unless -live selects prepared, authenticated native runtimes.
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
)

type plan struct {
	Steps []string `json:"steps"`
}

type review struct {
	Summary string `json:"summary"`
}

// offlineBackend supplies synthetic JSON, which still goes through the same
// shared schema validation as native results.
type offlineBackend struct{}

func (offlineBackend) Run(ctx context.Context, request agents.Request, _ func(agents.Event)) (agents.Response, error) {
	var value any
	if request.Agent.Provider == agents.Claude {
		value = plan{Steps: []string{"Read requirements", "Implement the change", "Run relevant tests"}}
	} else {
		var proposed plan
		if err := json.Unmarshal([]byte(request.Prompt), &proposed); err != nil {
			return agents.Response{}, err
		}
		value = review{Summary: fmt.Sprintf("Reviewed %d planned steps.", len(proposed.Steps))}
	}
	data, err := json.Marshal(value)
	if err != nil {
		return agents.Response{}, err
	}
	return agents.Response{Text: "Offline result prepared.", Structured: data}, ctx.Err()
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	live := flag.Bool("live", false, "Use real native agents; default is an offline simulation")
	runtimeDir := flag.String("runtime", ".runtime", "Prepared private runtime directory")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	var backend agents.Backend = offlineBackend{}
	if *live {
		backend = &agents.SDKRuntime{Directory: *runtimeDir}
	} else {
		fmt.Println("Offline structured-output simulation; no model calls.")
	}
	team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{
		"planner": {
			Provider: agents.Claude, Billing: agents.Subscription,
			Instructions: "Produce a short implementation plan. Do not edit files.",
			Native:       map[string]any{"tools": []string{}, "permissionMode": "dontAsk"},
			OutputSchema: map[string]any{
				"type": "object", "properties": map[string]any{"steps": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "minItems": 1}},
				"required": []string{"steps"}, "additionalProperties": false,
			},
		},
		"reviewer": {
			Provider: agents.Codex, Billing: agents.Subscription,
			Instructions: "Review the JSON plan in the user message and return a concise summary. Do not edit files.",
			Native:       map[string]any{"thread": map[string]any{"sandbox": "read-only", "approvalPolicy": "never"}},
			OutputSchema: map[string]any{
				"type": "object", "properties": map[string]any{"summary": map[string]any{"type": "string"}},
				"required": []string{"summary"}, "additionalProperties": false,
			},
		},
	}})
	if err != nil {
		return err
	}
	defer team.Close()
	planned, err := team.Run(ctx, "planner", "Plan a small Go CLI that organizes project notes.")
	if err != nil {
		return err
	}
	value, err := agents.DecodeStructured[plan](planned)
	if err != nil {
		return err
	}
	// Marshal the decoded value for an explicit handoff. Providers keep separate
	// conversations; the receiving agent sees exactly this supplied plan.
	input, err := json.Marshal(value)
	if err != nil {
		return err
	}
	reviewed, err := team.Run(ctx, "reviewer", string(input))
	if err != nil {
		return err
	}
	verdict, err := agents.DecodeStructured[review](reviewed)
	if err != nil {
		return err
	}
	fmt.Println(string(planned.Structured))
	fmt.Println(verdict.Summary)
	return nil
}
