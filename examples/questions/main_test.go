package main

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type terminalOutput struct {
	mu      sync.Mutex
	text    strings.Builder
	changed chan struct{}
}

func (o *terminalOutput) Write(data []byte) (int, error) {
	o.mu.Lock()
	n, err := o.text.Write(data)
	o.mu.Unlock()
	select {
	case o.changed <- struct{}{}:
	default:
	}
	return n, err
}
func (o *terminalOutput) snapshot() string { o.mu.Lock(); defer o.mu.Unlock(); return o.text.String() }

type terminalResult struct {
	response agents.QuestionResponse
	err      error
}
type terminalFixture struct {
	ctx       context.Context
	cancel    context.CancelFunc
	input     *io.PipeWriter
	output    *terminalOutput
	handler   func(context.Context, agents.QuestionRequest) (agents.QuestionResponse, error)
	callbacks sync.WaitGroup
}

func newTerminalFixture(t *testing.T) *terminalFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	reader, writer := io.Pipe()
	output := &terminalOutput{changed: make(chan struct{}, 1)}
	handler, stopped := terminalWithIO(ctx, reader, output)
	e := &terminalFixture{ctx: ctx, cancel: cancel, input: writer, output: output, handler: handler}
	// Close the injected reader on timeout too, so a failed synchronous test
	// write or scanner read cannot outlive the local deadline.
	stop := context.AfterFunc(ctx, func() { _ = reader.CloseWithError(ctx.Err()); _ = writer.CloseWithError(ctx.Err()) })
	t.Cleanup(func() {
		cancel()
		stop()
		_ = reader.Close()
		_ = writer.Close()
		done := make(chan struct{})
		go func() { e.callbacks.Wait(); <-stopped; close(done) }()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("terminal fixture did not stop")
		}
	})
	return e
}
func (e *terminalFixture) start(ctx context.Context, r agents.QuestionRequest) <-chan terminalResult {
	result := make(chan terminalResult, 1)
	e.callbacks.Add(1)
	go func() {
		defer e.callbacks.Done()
		response, err := e.handler(ctx, r)
		result <- terminalResult{response, err}
	}()
	return result
}
func (e *terminalFixture) waitText(t *testing.T, text string) {
	t.Helper()
	for {
		if strings.Contains(e.output.snapshot(), text) {
			return
		}
		select {
		case <-e.output.changed:
		case <-e.ctx.Done():
			t.Fatalf("missing terminal text %q: %v", text, e.ctx.Err())
		}
	}
}
func (e *terminalFixture) write(t *testing.T, text string) {
	t.Helper()
	if _, err := io.WriteString(e.input, text); err != nil {
		t.Fatal(err)
	}
}
func (e *terminalFixture) result(t *testing.T, result <-chan terminalResult) terminalResult {
	t.Helper()
	select {
	case r := <-result:
		return r
	case <-e.ctx.Done():
		t.Fatal(e.ctx.Err())
		return terminalResult{}
	}
}

// Done is first consulted when the callback attempts dialog ownership. If
// ownership is removed, the same observation happens only after it renders and
// reaches input, making the concurrent-rendering regression deterministic.
type attemptedTerminalContext struct {
	context.Context
	attempted chan struct{}
	once      sync.Once
}

func (c *attemptedTerminalContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.attempted) })
	return c.Context.Done()
}
func (e *terminalFixture) waitAttempt(t *testing.T, c *attemptedTerminalContext) {
	t.Helper()
	select {
	case <-c.attempted:
	case <-e.ctx.Done():
		t.Fatal("callback did not attempt dialog ownership", e.ctx.Err())
	}
}
func terminalChoice(id, text string) agents.QuestionRequest {
	return agents.QuestionRequest{Questions: []agents.Question{{ID: id, Text: text, Options: []agents.QuestionOption{{ID: id + "-option", Label: "Choice"}}}}}
}

func TestTerminalConcurrentDialogsStayTogether(t *testing.T) {
	e := newTerminalFixture(t)
	request := terminalChoice("a1", "alpha-first")
	request.Questions[0].AllowNotes = true
	request.Questions = append(request.Questions, agents.Question{ID: "a2", Text: "alpha-second", AllowFreeText: true})
	first := e.start(e.ctx, request)
	e.waitText(t, "alpha-first")
	waiting := &attemptedTerminalContext{Context: e.ctx, attempted: make(chan struct{})}
	second := e.start(waiting, terminalChoice("b", "beta-dialog"))
	e.waitAttempt(t, waiting)
	if strings.Contains(e.output.snapshot(), "beta-dialog") {
		t.Fatal("waiting dialog rendered over active question")
	}
	e.write(t, "1\n")
	e.waitText(t, "Optional note")
	if strings.Contains(e.output.snapshot(), "beta-dialog") {
		t.Fatal("waiting dialog rendered over active notes")
	}
	e.write(t, "alpha-note\n")
	e.waitText(t, "alpha-second")
	if strings.Contains(e.output.snapshot(), "beta-dialog") {
		t.Fatal("ownership released between questions")
	}
	e.write(t, "text:alpha-text\n")
	a := e.result(t, first)
	if a.err != nil || len(a.response.Answers) != 2 || a.response.Answers[0].QuestionID != "a1" || len(a.response.Answers[0].OptionIDs) != 1 || a.response.Answers[0].OptionIDs[0] != "a1-option" || a.response.Answers[0].Notes == nil || *a.response.Answers[0].Notes != "alpha-note" || a.response.Answers[1].QuestionID != "a2" || a.response.Answers[1].Text == nil || *a.response.Answers[1].Text != "alpha-text" {
		t.Fatal(a)
	}
	e.waitText(t, "beta-dialog")
	e.write(t, "1\n")
	b := e.result(t, second)
	if b.err != nil || len(b.response.Answers) != 1 || b.response.Answers[0].QuestionID != "b" || len(b.response.Answers[0].OptionIDs) != 1 || b.response.Answers[0].OptionIDs[0] != "b-option" {
		t.Fatal(b)
	}
}

func TestTerminalCanceledWaiterDoesNotRenderOrConsume(t *testing.T) {
	e := newTerminalFixture(t)
	first := e.start(e.ctx, terminalChoice("active", "active-dialog"))
	e.waitText(t, "active-dialog")
	waitCtx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	waiting := &attemptedTerminalContext{Context: waitCtx, attempted: make(chan struct{})}
	waiter := e.start(waiting, terminalChoice("waiter", "canceled-waiter"))
	e.waitAttempt(t, waiting)
	cancel()
	if result := e.result(t, waiter); !errors.Is(result.err, context.Canceled) || len(result.response.Answers) != 0 {
		t.Fatal(result)
	}
	if strings.Contains(e.output.snapshot(), "canceled-waiter") {
		t.Fatal("canceled waiter rendered")
	}
	e.write(t, "1\n")
	if result := e.result(t, first); result.err != nil || len(result.response.Answers) != 1 || result.response.Answers[0].QuestionID != "active" {
		t.Fatal("waiter consumed active answer", result)
	}
	healthy := e.start(e.ctx, terminalChoice("healthy", "healthy-dialog"))
	e.waitText(t, "healthy-dialog")
	e.write(t, "1\n")
	if result := e.result(t, healthy); result.err != nil || result.response.Answers[0].QuestionID != "healthy" {
		t.Fatal(result)
	}
}

func TestTerminalActiveCancellationReleasesOwnership(t *testing.T) {
	for _, stage := range []string{"selection", "notes"} {
		t.Run(stage, func(t *testing.T) {
			e := newTerminalFixture(t)
			activeCtx, cancel := context.WithCancel(e.ctx)
			defer cancel()
			request := terminalChoice("active", "cancel-active")
			request.Questions[0].AllowNotes = stage == "notes"
			active := e.start(activeCtx, request)
			e.waitText(t, "cancel-active")
			if stage == "notes" {
				e.write(t, "1\n")
				e.waitText(t, "Optional note")
			}
			waiting := &attemptedTerminalContext{Context: e.ctx, attempted: make(chan struct{})}
			healthy := e.start(waiting, terminalChoice("healthy", "after-cancellation"))
			e.waitAttempt(t, waiting)
			cancel()
			if result := e.result(t, active); !errors.Is(result.err, context.Canceled) || len(result.response.Answers) != 0 {
				t.Fatal(result)
			}
			e.waitText(t, "after-cancellation")
			e.write(t, "1\n")
			if result := e.result(t, healthy); result.err != nil || len(result.response.Answers) != 1 || result.response.Answers[0].QuestionID != "healthy" {
				t.Fatal(result)
			}
		})
	}
}

func TestTerminalAlreadyCanceledLeavesInputAvailable(t *testing.T) {
	e := newTerminalFixture(t)
	// Queue a line with the scanner before calling the canceled dialog. It must
	// remain available for the subsequent healthy owner.
	e.write(t, "1\n")
	ctx, cancel := context.WithCancel(e.ctx)
	cancel()
	result := e.result(t, e.start(ctx, terminalChoice("canceled", "must-not-render")))
	if !errors.Is(result.err, context.Canceled) || e.output.snapshot() != "" {
		t.Fatal(result, e.output.snapshot())
	}
	healthy := e.result(t, e.start(e.ctx, terminalChoice("healthy", "healthy-with-queued-input")))
	if healthy.err != nil || len(healthy.response.Answers) != 1 || healthy.response.Answers[0].OptionIDs[0] != "healthy-option" {
		t.Fatal(healthy)
	}
}

func TestTerminalLifetimeCancellationReleasesActiveDialog(t *testing.T) {
	e := newTerminalFixture(t)
	active := e.start(context.Background(), terminalChoice("active", "lifetime-dialog"))
	e.waitText(t, "lifetime-dialog")
	e.cancel()
	select {
	case result := <-active:
		if !errors.Is(result.err, context.Canceled) {
			t.Fatal(result)
		}
	case <-time.After(time.Second):
		t.Fatal("lifetime cancellation did not release active callback")
	}
}

func TestTerminalUserCancellationReleasesOwnership(t *testing.T) {
	e := newTerminalFixture(t)
	request := terminalChoice("active", "user-cancel-dialog")
	request.Questions[0].AllowNotes = true
	active := e.start(e.ctx, request)
	e.waitText(t, "user-cancel-dialog")
	e.write(t, "1\n")
	e.waitText(t, "Optional note")
	waiting := &attemptedTerminalContext{Context: e.ctx, attempted: make(chan struct{})}
	healthy := e.start(waiting, terminalChoice("healthy", "after-user-cancel"))
	e.waitAttempt(t, waiting)
	e.write(t, "/cancel\n")
	if result := e.result(t, active); result.err != nil || !result.response.Canceled || len(result.response.Answers) != 0 {
		t.Fatal(result)
	}
	e.waitText(t, "after-user-cancel")
	e.write(t, "1\n")
	if result := e.result(t, healthy); result.err != nil || len(result.response.Answers) != 1 || result.response.Answers[0].QuestionID != "healthy" {
		t.Fatal(result)
	}
}
