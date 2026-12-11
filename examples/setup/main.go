// Explicit native installation and subscription login; no model work is sent.
package main

import (
	"context"
	"flag"
	"fmt"
	agents "github.com/dkropachev/universal-ai-sdk"
	"log"
	"os"
	"os/signal"
	"strings"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() error {
	directory := flag.String("dir", ".runtime", "Dedicated native runtime directory")
	providers := flag.String("providers", "codex,claude,antigravity", "Comma-separated providers to install")
	login := flag.String("login", "", "Provider to sign in to after installation (optional)")
	headless := flag.Bool("headless", false, "Use the selected provider's supported headless flow")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var selected []agents.Provider
	for _, s := range strings.Split(*providers, ",") {
		selected = append(selected, agents.Provider(strings.TrimSpace(s)))
	}
	if err := agents.InstallRuntime(ctx, *directory, selected...); err != nil {
		return err
	}
	fmt.Printf("Pinned native runtimes installed in %s.\n", *directory)
	if *login != "" {
		r := &agents.SDKRuntime{Directory: *directory}
		mode := agents.LoginAutomatic
		if *headless {
			mode = agents.LoginHeadless
		}
		if err := r.Login(ctx, agents.Provider(*login), agents.LoginOptions{Mode: mode}); err != nil {
			return err
		}
		fmt.Printf("Native %s login is ready.\n", *login)
	}
	return nil
}
