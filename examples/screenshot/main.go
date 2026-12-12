// Review a screenshot through the shared ordered-content API. The default is an
// offline simulation; -live uses a prepared native runtime and consumes quota.
package main

import (
	"context"
	"flag"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	"image/png"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type offlineBackend struct{}

func (offlineBackend) ValidateContent(r agents.Request) error {
	for _, block := range r.Content {
		if block.Type != agents.ContentText && block.Type != agents.ContentImage {
			return agents.ErrUnsupportedContent
		}
	}
	return nil
}

func (offlineBackend) Run(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
	for _, block := range r.Content {
		if block.Image != nil {
			return agents.Response{Text: fmt.Sprintf("Offline simulation: received a %d-byte screenshot snapshot. Live mode asks the selected model to review it.", len(block.Image.Data))}, ctx.Err()
		}
	}
	return agents.Response{}, agents.ErrInvalidContent
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	live := flag.Bool("live", false, "Use a prepared native runtime; consumes model quota")
	runtimeDir := flag.String("runtime", ".runtime", "Prepared private runtime directory")
	provider := flag.String("provider", "codex", "codex, claude or antigravity")
	path := flag.String("image", "", "PNG screenshot; default creates a small synthetic UI screenshot")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if *path == "" {
		directory, err := os.MkdirTemp("", "screenshot-example-")
		if err != nil {
			return fmt.Errorf("cannot prepare example screenshot")
		}
		defer os.RemoveAll(directory)
		*path = filepath.Join(directory, "screenshot.png")
		if err := writeSyntheticScreenshot(*path); err != nil {
			return fmt.Errorf("cannot write example screenshot")
		}
	}
	var backend agents.Backend = offlineBackend{}
	if *live {
		backend = &agents.SDKRuntime{Directory: *runtimeDir}
	} else {
		fmt.Println("Offline screenshot simulation; no model calls.")
	}
	team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{"reviewer": {Provider: agents.Provider(*provider), Instructions: "Review UI screenshots for usability. Describe concrete improvements; do not edit files."}}})
	if err != nil {
		return err
	}
	defer team.Close()
	result, err := team.RunContent(ctx, "reviewer",
		agents.ContentBlock{Type: agents.ContentText, Text: "Review this screenshot for clipped controls, spacing and contrast. Suggest two improvements."},
		agents.ContentBlock{Type: agents.ContentImage, Image: &agents.ImageContent{MediaType: "image/png", Path: *path}},
	)
	if err != nil {
		return err
	}
	fmt.Println(result.Text)
	return nil
}

func writeSyntheticScreenshot(path string) error {
	canvas := image.NewRGBA(image.Rect(0, 0, 480, 260))
	draw.Draw(canvas, canvas.Bounds(), image.NewUniform(color.RGBA{246, 247, 249, 255}), image.Point{}, draw.Src)
	draw.Draw(canvas, image.Rect(0, 0, 480, 48), image.NewUniform(color.RGBA{35, 43, 62, 255}), image.Point{}, draw.Src)
	draw.Draw(canvas, image.Rect(24, 80, 456, 180), image.NewUniform(color.White), image.Point{}, draw.Src)
	draw.Draw(canvas, image.Rect(300, 202, 456, 242), image.NewUniform(color.RGBA{30, 85, 210, 255}), image.Point{}, draw.Src)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := png.Encode(file, canvas); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}
