// Demonstrates a terminal question renderer. The default backend simulates one
// question locally; -live uses prepared native agents and consumes quota.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type offlineBackend struct{}

func (offlineBackend) Run(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
	// A custom backend supplies its own interaction. SDKRuntime translates and
	// validates the native/MCP versions of the same callback contract.
	response, err := r.Agent.OnQuestion(ctx, agents.QuestionRequest{Provider: r.Agent.Provider, Questions: []agents.Question{{ID: "checks", Header: "Checks", Text: "Which checks should run?", MultiSelect: true, AllowFreeText: true, Options: []agents.QuestionOption{{ID: "unit", Label: "Unit tests", Description: "Fast feedback"}, {ID: "race", Label: "Race tests", Description: "Concurrent access checks"}}}}})
	if err != nil {
		return agents.Response{}, err
	}
	if response.Canceled {
		return agents.Response{Text: "Question canceled."}, nil
	}
	return agents.Response{Text: fmt.Sprintf("Collected %d answer(s).", len(response.Answers))}, nil
}

// One scanner goroutine owns stdin for the process; the callback can return on
// cancellation even while the terminal is waiting for a line.
func terminal(ctx context.Context) func(context.Context, agents.QuestionRequest) (agents.QuestionResponse, error) {
	lines := make(chan string)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	return func(ctx context.Context, r agents.QuestionRequest) (agents.QuestionResponse, error) {
		response := agents.QuestionResponse{}
		for _, q := range r.Questions {
			fmt.Printf("%s: %s\n", q.Header, q.Text)
			for i, o := range q.Options {
				fmt.Printf("  %d. %s — %s\n", i+1, o.Label, o.Description)
				if o.Preview != "" {
					fmt.Println(o.Preview)
				}
			}
			fmt.Println("Enter option number(s), comma separated for multiple choices; /cancel cancels all questions.")
			if q.AllowFreeText {
				fmt.Println("Or enter text: followed by your custom answer.")
			}
			for {
				var line string
				var ok bool
				select {
				case <-ctx.Done():
					return agents.QuestionResponse{}, ctx.Err()
				case line, ok = <-lines:
					if !ok {
						return agents.QuestionResponse{}, io.EOF
					}
				}
				if line == "/cancel" {
					return agents.QuestionResponse{Canceled: true}, nil
				}
				a := agents.QuestionAnswer{QuestionID: q.ID}
				valid := true
				if q.AllowFreeText && strings.HasPrefix(line, "text:") {
					text := strings.TrimPrefix(line, "text:")
					a.Text = &text
				} else {
					seen := map[int]bool{}
					for _, part := range strings.Split(line, ",") {
						n, err := strconv.Atoi(strings.TrimSpace(part))
						if err != nil || n < 1 || n > len(q.Options) || seen[n] {
							valid = false
							break
						}
						seen[n] = true
						a.OptionIDs = append(a.OptionIDs, q.Options[n-1].ID)
					}
					if !q.MultiSelect && len(a.OptionIDs) != 1 {
						valid = false
					}
				}
				if !valid {
					fmt.Println("Invalid selection; try again.")
					continue
				}
				if q.AllowNotes && len(a.OptionIDs) > 0 {
					fmt.Println("Optional note (Enter leaves it blank; /cancel cancels all questions):")
					select {
					case <-ctx.Done():
						return agents.QuestionResponse{}, ctx.Err()
					case note, ok := <-lines:
						if !ok {
							return agents.QuestionResponse{}, io.EOF
						}
						if note == "/cancel" {
							return agents.QuestionResponse{Canceled: true}, nil
						}
						if note != "" {
							a.Notes = &note
						}
					}
				}
				response.Answers = append(response.Answers, a)
				break
			}
		}
		return response, nil
	}
}
func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
func run() error {
	live := flag.Bool("live", false, "Use a prepared native runtime (consumes quota)")
	dir := flag.String("runtime", ".runtime", "Private runtime directory")
	provider := flag.String("provider", "claude", "codex, claude or antigravity")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	var backend agents.Backend = offlineBackend{}
	if *live {
		backend = &agents.SDKRuntime{Directory: *dir}
	} else {
		fmt.Println("Offline interactive question simulation; no model calls.")
	}
	team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"interviewer": {Provider: agents.Provider(*provider), OnQuestion: terminal(ctx)}}})
	if err != nil {
		return err
	}
	defer team.Close()
	result, err := team.Run(ctx, "interviewer", "Ask me which checks to run, with Unit and Race choices. Use native user questions or the request_questions tool. After I answer, acknowledge briefly without repeating the answer. Do not run commands or change files.")
	if err != nil {
		return err
	}
	fmt.Println(result.Text)
	return nil
}
