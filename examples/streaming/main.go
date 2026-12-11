// Demonstrates append/replacement events offline. Use -live for prepared native
// agents; model calls then use your configured account and consume quota.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type offlineBackend struct{}

func (offlineBackend) Run(ctx context.Context, _ agents.Request, emit func(agents.Event)) (agents.Response, error) {
	for _, part := range []string{"Hel", "lo"} {
		data, _ := json.Marshal(agents.OutputEvent{MessageID: "demo", Text: part, Phase: "unknown"})
		emit(agents.Event{Type: agents.EventOutputDelta, Data: data})
	}
	data, _ := json.Marshal(agents.OutputEvent{MessageID: "demo", Text: "Hello!", Phase: "unknown"})
	emit(agents.Event{Type: agents.EventOutputMessage, Data: data})
	return agents.Response{Text: "Hello!"}, ctx.Err()
}
func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() error {
	live := flag.Bool("live", false, "Use a prepared native runtime (consumes quota)")
	dir := flag.String("runtime", ".runtime", "Private runtime directory")
	provider := flag.String("provider", "codex", "codex, claude or antigravity")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	var backend agents.Backend = offlineBackend{}
	if *live {
		backend = &agents.SDKRuntime{Directory: *dir}
	} else {
		fmt.Println("Offline streaming simulation; no model calls.")
	}
	type blockKey struct {
		task, message string
		index         int
	}
	blocks := map[blockKey]string{}
	var mu sync.Mutex
	team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"writer": {Provider: agents.Provider(*provider), StreamOutput: true}}, OnEvent: func(e agents.Event) {
		if e.Type != agents.EventOutputDelta && e.Type != agents.EventOutputMessage {
			return
		}
		var out agents.OutputEvent
		if json.Unmarshal(e.Data, &out) != nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		key := blockKey{e.TaskID, out.MessageID, out.BlockIndex}
		if e.Type == agents.EventOutputDelta {
			blocks[key] += out.Text
		} else {
			blocks[key] = out.Text
		}
		// Display the current block, replacing snapshots instead of appending them.
		fmt.Printf("%s block %d: %s\n", e.Type, out.BlockIndex, blocks[key])
	}})
	if err != nil {
		return err
	}
	defer team.Close()
	result, err := team.Run(ctx, "writer", "Say hello briefly.")
	if err != nil {
		return err
	}
	fmt.Println("Final answer:", result.Text)
	return nil
}
