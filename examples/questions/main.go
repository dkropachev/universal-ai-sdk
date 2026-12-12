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

// One scanner owns stdin. Whole dialogs own rendering and input together, so
// concurrent native callbacks cannot display or consume each other's answers.
func terminal(ctx context.Context) func(context.Context, agents.QuestionRequest) (agents.QuestionResponse, error) {
	handler, _ := terminalWithIO(ctx, os.Stdin, os.Stdout)
	return handler
}

// The caller owns input. A blocked Read still needs input or closure to finish;
// lifetime cancellation releases callbacks independently of that scanner read.
func terminalWithIO(lifetime context.Context, input io.Reader, output io.Writer) (func(context.Context, agents.QuestionRequest) (agents.QuestionResponse, error), <-chan struct{}) {
	lines := make(chan string)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		defer close(lines)
		scanner := bufio.NewScanner(input)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-lifetime.Done():
				return
			}
		}
	}()
	owner := make(chan struct{}, 1)
	owner <- struct{}{}
	contextError := func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return lifetime.Err()
	}
	readLine := func(ctx context.Context) (string, error) {
		if err := contextError(ctx); err != nil {
			return "", err
		}
		var line string
		var ok bool
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-lifetime.Done():
			return "", lifetime.Err()
		case line, ok = <-lines:
		}
		if err := contextError(ctx); err != nil {
			return "", err
		}
		if !ok {
			return "", io.EOF
		}
		return line, nil
	}
	handler := func(ctx context.Context, r agents.QuestionRequest) (agents.QuestionResponse, error) {
		if err := contextError(ctx); err != nil {
			return agents.QuestionResponse{}, err
		}
		select {
		case <-ctx.Done():
			return agents.QuestionResponse{}, ctx.Err()
		case <-lifetime.Done():
			return agents.QuestionResponse{}, lifetime.Err()
		case <-owner:
		}
		defer func() { owner <- struct{}{} }()
		// Cancellation and availability can become ready together. Recheck before
		// rendering or reading so a canceled waiter cannot acquire user input.
		if err := contextError(ctx); err != nil {
			return agents.QuestionResponse{}, err
		}
		response := agents.QuestionResponse{}
		for _, q := range r.Questions {
			if err := contextError(ctx); err != nil {
				return agents.QuestionResponse{}, err
			}
			fmt.Fprintf(output, "%s: %s\n", q.Header, q.Text)
			for i, o := range q.Options {
				fmt.Fprintf(output, "  %d. %s — %s\n", i+1, o.Label, o.Description)
				if o.Preview != "" {
					fmt.Fprintln(output, o.Preview)
				}
			}
			fmt.Fprintln(output, "Enter option number(s), comma separated for multiple choices; /cancel cancels all questions.")
			if q.AllowFreeText {
				fmt.Fprintln(output, "Or enter text: followed by your custom answer.")
			}
			for {
				line, err := readLine(ctx)
				if err != nil {
					return agents.QuestionResponse{}, err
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
					fmt.Fprintln(output, "Invalid selection; try again.")
					continue
				}
				if q.AllowNotes && len(a.OptionIDs) > 0 {
					fmt.Fprintln(output, "Optional note (Enter leaves it blank; /cancel cancels all questions):")
					note, err := readLine(ctx)
					if err != nil {
						return agents.QuestionResponse{}, err
					}
					if note == "/cancel" {
						return agents.QuestionResponse{Canceled: true}, nil
					}
					if note != "" {
						a.Notes = &note
					}
				}
				response.Answers = append(response.Answers, a)
				break
			}
		}
		return response, nil
	}
	return handler, stopped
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
