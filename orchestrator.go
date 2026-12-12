package agents

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"
)

var toolName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]{0,63}$`)
var ErrClosed = typed(ErrUnavailable, "agent or orchestrator is closed")

// Orchestrator owns configuration, wrapper-created agents and private controllers.
// Call Close to cancel work and release all remaining controllers.
type Orchestrator struct {
	configs     map[string]AgentConfig
	outputs     map[string]*outputValidator
	backend     Backend
	work        *workload
	prices      PriceBook
	ledger      *Ledger
	onEvent     func(Event)
	runID       string
	mu          sync.Mutex
	closed      bool
	controllers map[string]*controller
	wrappers    map[string]*controller
	starting    sync.WaitGroup
	closeOnce   sync.Once
	closeDone   chan struct{}
	closeErr    error
}

// Agent owns a conversation. Keep it alive while using its task handles.
// Explicit Close guarantees cleanup; a finalizer provides best-effort cleanup.
type Agent struct{ c *controller }

// TaskHandle is a repeatable wait for one accepted message. It does not own Agent.
type TaskHandle struct {
	done    chan struct{}
	outcome Outcome
}

type message struct {
	correlation Correlation
	ctx         context.Context
	cancel      context.CancelFunc
	stop        func() bool
	prompt      string
	content     []ContentBlock
	id          string
	accepted    time.Time
	handle      *TaskHandle
	queued      chan struct{} // Closed after the synchronous acceptance callback returns.
	event       func(Event)
}

type controller struct {
	team               *Orchestrator
	name, id           string
	config             AgentConfig
	work               *agentWork
	ctx                context.Context
	cancel             context.CancelFunc
	mu                 sync.Mutex
	queue              []*message
	running            *message
	handles            []*TaskHandle
	closed             bool
	wake               chan struct{}
	done               chan struct{}
	baseline           *NativeAccounting
	ran                bool
	closeErr           error
	lease              *Collaboration
	membership         *collaborationLease
	collaborationTools *collaborationToolState
	retiring           sync.WaitGroup
	children           controllerChildren
}

func New(options Options) (*Orchestrator, error) {
	if options.Backend == nil {
		return nil, errors.New("a Backend is required; use SDKRuntime for official harnesses")
	}
	if options.Concurrency < 0 {
		return nil, errors.New("concurrency cannot be negative")
	}
	if options.QueueCapacity < 0 {
		return nil, errors.New("queue capacity cannot be negative")
	}
	for provider, limit := range options.ProviderConcurrency {
		if provider != Codex && provider != Claude && provider != Antigravity {
			return nil, fmt.Errorf("unknown concurrency provider %q", provider)
		}
		if limit <= 0 {
			return nil, fmt.Errorf("provider %s concurrency must be positive", provider)
		}
	}
	if len(options.Agents) == 0 {
		return nil, errors.New("at least one named agent is required")
	}
	if err := options.Prices.validate(); err != nil {
		return nil, err
	}
	spending, err := newSpendingPolicy(options.SpendingLimits, options.Agents)
	if err != nil {
		return nil, err
	}
	if options.Concurrency == 0 {
		options.Concurrency = 4
	}
	if options.Ledger == nil {
		options.Ledger = NewLedger()
	}
	o := &Orchestrator{configs: make(map[string]AgentConfig), outputs: make(map[string]*outputValidator), backend: options.Backend,
		work: newWorkload(options.QueueCapacity, options.Concurrency, options.ProviderConcurrency), prices: clone(options.Prices), ledger: options.Ledger,
		onEvent: options.OnEvent, runID: newID(), controllers: make(map[string]*controller), wrappers: make(map[string]*controller), closeDone: make(chan struct{})}
	o.work.spending = spending
	_, nativeBackend := options.Backend.(*SDKRuntime)
	for name, config := range options.Agents {
		if strings.TrimSpace(name) == "" {
			return nil, errors.New("agent name cannot be empty")
		}
		output, err := compileOutputSchema(config.OutputSchema)
		if err != nil {
			if nativeBackend {
				return nil, outputSchemaConfigurationError(config.Provider)
			}
			return nil, fmt.Errorf("agent %s: %w", name, err)
		}
		if output != nil {
			config.OutputSchema = output.document
		}
		if _, err := json.Marshal(config); err != nil {
			if nativeBackend {
				return nil, nativeFailure(config.Provider, "configure", typed(ErrUnsupportedFeature, "agent configuration must be JSON-serializable"))
			}
			return nil, fmt.Errorf("agent %s: configuration must be JSON-serializable: %w", name, err)
		}
		if config.Provider != Claude && config.Provider != Codex && config.Provider != Antigravity {
			if nativeBackend {
				return nil, nativeFailure(config.Provider, "configure", typed(ErrUnsupportedFeature, "unsupported native provider"))
			}
			return nil, fmt.Errorf("agent %s: unknown provider %q", name, config.Provider)
		}
		if config.OutputSchema != nil {
			if _, exists := nativeObject(config.Native, "turn")["outputSchema"]; config.Provider == Codex && exists {
				if nativeBackend {
					return nil, outputSchemaOwnershipError()
				}
				return nil, fmt.Errorf("agent %s: OutputSchema conflicts with Native.turn.outputSchema", name)
			}
			if nativeBackend && config.Provider == Antigravity {
				return nil, nativeFailure(config.Provider, "configure", ErrUnsupportedOutputSchema)
			}
		}
		if config.Billing == "" {
			if _, ok := options.Backend.(*SDKRuntime); ok {
				config.Billing = Subscription
			} else {
				config.Billing = UnknownBilling
			}
		}
		if config.Billing != API && config.Billing != Subscription && config.Billing != UnknownBilling {
			if nativeBackend {
				return nil, nativeFailure(config.Provider, "configure", typed(ErrUnsupportedFeature, "unsupported billing mode"))
			}
			return nil, fmt.Errorf("agent %s: invalid billing mode", name)
		}
		seen := make(map[string]bool)
		for _, tool := range config.Tools {
			if !toolName.MatchString(tool.Name) || seen[tool.Name] || tool.Execute == nil || tool.InputSchema["type"] != "object" {
				return nil, fmt.Errorf("agent %s: invalid or duplicate tool %q", name, tool.Name)
			}
			if err := checkToolSchema(tool); err != nil {
				return nil, fmt.Errorf("tool %s: %w", tool.Name, err)
			}
			seen[tool.Name] = true
		}
		if config.OnInput != nil && seen["request_input"] {
			return nil, fmt.Errorf("agent %s: request_input is reserved when OnInput is set", name)
		}
		if config.OnQuestion != nil && seen["request_questions"] {
			return nil, fmt.Errorf("agent %s: request_questions is reserved when OnQuestion is set", name)
		}
		if config.AllowSensitiveQuestions && config.OnQuestion == nil {
			return nil, errors.New("AllowSensitiveQuestions requires OnQuestion")
		}
		o.configs[name] = copyConfig(config)
		o.outputs[name] = output
	}
	return o, nil
}

func copyConfig(config AgentConfig) AgentConfig {
	config.OutputSchema = copyOutputSchema(config.OutputSchema)
	config.Native = clone(config.Native)
	config.Tools = append([]Tool(nil), config.Tools...)
	for i := range config.Tools {
		config.Tools[i].InputSchema = clone(config.Tools[i].InputSchema)
	}
	return config
}

// Start initializes a new independent instance of a configured agent. ctx controls
// initialization only; each Message supplies its own work context.
func (o *Orchestrator) Start(ctx context.Context, name string) (*Agent, error) {
	c, err := o.start(ctx, name)
	if err != nil {
		return nil, err
	}
	a := &Agent{c: c}
	runtime.SetFinalizer(a, func(a *Agent) { a.c.shutdown() })
	return a, nil
}

func (o *Orchestrator) start(ctx context.Context, name string) (*controller, error) {
	config, ok := o.configs[name]
	if !ok {
		return nil, fmt.Errorf("unknown agent %q", name)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil, ErrClosed
	}
	o.starting.Add(1)
	life, cancel := context.WithCancel(context.Background())
	c := &controller{team: o, config: copyConfig(config), name: name, id: newID(), ctx: life, cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{})}
	c.work = o.work.register(c.id, name, config.Provider)
	o.controllers[c.id] = c
	o.mu.Unlock()
	defer o.starting.Done()
	initCtx, initCancel := context.WithCancel(ctx)
	stop := context.AfterFunc(life, initCancel)
	var err error
	err = c.prepareCollaborationTools()
	if b, ok := o.backend.(BackendStarter); ok && err == nil {
		err = b.Start(initCtx, Request{AgentID: c.id, Agent: copyConfig(c.config)})
	}
	if err == nil {
		err = c.beginChildObservation()
	}
	if err == nil {
		err = initCtx.Err()
	}
	stop()
	initCancel()
	o.mu.Lock()
	closed := o.closed
	o.mu.Unlock()
	if err != nil || closed {
		c.shutdown()
		c.release()
		if err == nil {
			err = ErrClosed
		}
		return nil, err
	}
	go c.loop()
	return c, nil
}

func (a *Agent) Message(ctx context.Context, prompt string) (*TaskHandle, error) {
	defer runtime.KeepAlive(a)
	return a.c.submit(ctx, prompt)
}

// MessageContent submits an ordered message. File inputs and bytes are validated
// and copied before acceptance; invalid/unsupported submissions have no ledger row.
func (a *Agent) MessageContent(ctx context.Context, blocks ...ContentBlock) (*TaskHandle, error) {
	defer runtime.KeepAlive(a)
	if len(blocks) == 0 {
		return nil, ErrInvalidContent
	}
	return a.c.submitContent(ctx, "", blocks)
}

func (c *controller) submit(ctx context.Context, prompt string) (*TaskHandle, error) {
	return c.submitContent(ctx, prompt, nil)
}

func (c *controller) submitContent(ctx context.Context, prompt string, blocks []ContentBlock) (*TaskHandle, error) {
	return c.submitOptions(ctx, prompt, blocks, MessageOptions{})
}

func (c *controller) submitOptions(ctx context.Context, prompt string, blocks []ContentBlock, options MessageOptions) (*TaskHandle, error) {
	return c.submitOwned(ctx, prompt, blocks, options, nil, nil)
}

func (c *controller) submitOwned(ctx context.Context, prompt string, blocks []ContentBlock, options MessageOptions, owner *Collaboration, event func(Event)) (*TaskHandle, error) {
	c.mu.Lock()
	var ownershipErr error
	if c.closed {
		ownershipErr = ErrClosed
	} else if c.lease != owner {
		ownershipErr = ErrAgentLeased
	}
	c.mu.Unlock()
	if ownershipErr != nil {
		return nil, ownershipErr
	}
	if err := options.Correlation.validate(); err != nil {
		return nil, err
	}
	var content []ContentBlock
	if blocks != nil {
		if prompt != "" {
			return nil, ErrInvalidContent
		}
		var err error
		content, err = snapshotContent(ctx, c.config.Directory, blocks)
		if err != nil {
			return nil, err
		}
		if err := checkBackendContent(c.team.backend, Request{Correlation: options.Correlation, AgentID: c.id, Agent: c.config, Content: content}); err != nil {
			return nil, err
		}
	} else if strings.TrimSpace(prompt) == "" {
		return nil, errors.New("prompt cannot be empty")
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if c.lease != owner {
		c.mu.Unlock()
		return nil, ErrAgentLeased
	}
	id := newID()
	if err := c.team.work.accept(c.work, id, options.Correlation); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	workCtx, cancel := context.WithCancel(ctx)
	workCtx = context.WithValue(workCtx, collaborationExecutionKey{}, collaborationExecution{controller: c, membership: c.membership, taskID: id, correlation: options.Correlation})
	stop := context.AfterFunc(c.ctx, cancel)
	h := &TaskHandle{done: make(chan struct{})}
	m := &message{ctx: workCtx, cancel: cancel, stop: stop, prompt: prompt, content: content, id: id, correlation: options.Correlation, accepted: time.Now().UTC(), handle: h, queued: make(chan struct{}), event: event}
	c.handles = append(c.handles, h)
	c.queue = append(c.queue, m)
	select {
	case c.wake <- struct{}{}:
	default:
	}
	c.mu.Unlock()
	// Acceptance is already visible to snapshots and shutdown. Keep callbacks
	// outside SDK locks, and let execution proceed only after publication ends.
	defer close(m.queued)
	c.emit(m, Event{Type: "task.queued"})
	return h, nil
}

func (h *TaskHandle) Wait(ctx context.Context) (Result, error) {
	select {
	case <-h.done:
		return copyResult(h.outcome.Result), h.outcome.Err
	default:
	}
	select {
	case <-h.done:
		return copyResult(h.outcome.Result), h.outcome.Err
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

func copyResult(r Result) Result {
	r.Cost = clone(r.Cost)
	r.Structured = append(json.RawMessage(nil), r.Structured...)
	return r
}

// Wait takes a submission barrier. Later messages cannot extend this wait.
func (a *Agent) Wait(ctx context.Context) error {
	defer runtime.KeepAlive(a)
	a.c.mu.Lock()
	handles := append([]*TaskHandle(nil), a.c.handles...)
	a.c.mu.Unlock()
	var errs []error
	for _, h := range handles {
		select {
		case <-h.done:
			errs = append(errs, h.outcome.Err)
			continue
		default:
		}
		select {
		case <-h.done:
			errs = append(errs, h.outcome.Err)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return errors.Join(errs...)
}

// Results returns completed outcomes in submission order, including failures.
func (a *Agent) Results() []Outcome {
	defer runtime.KeepAlive(a)
	a.c.mu.Lock()
	defer a.c.mu.Unlock()
	var results []Outcome
	for _, h := range a.c.handles {
		select {
		case <-h.done:
			results = append(results, Outcome{Result: copyResult(h.outcome.Result), Err: h.outcome.Err})
		default:
		}
	}
	return results
}

func (a *Agent) Close() error {
	defer runtime.KeepAlive(a)
	a.c.shutdown()
	<-a.c.done
	return a.c.closeErr
}

func (c *controller) shutdown() {
	c.mu.Lock()
	c.closed = true
	c.team.work.closeAgent(c.work)
	c.cancel()
	if c.running != nil {
		c.running.cancel()
	}
	for _, m := range c.queue {
		m.cancel()
	}
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *controller) release() {
	// The loop can finish while independently retired queue entries are still
	// publishing cancellation/accounting. No retirement can start after the loop
	// observes an empty queue under c.mu.
	c.retiring.Wait()
	c.endChildObservation() // Fallback for backends without a final handoff.
	var finalChildren NativeChildSnapshot
	if b, ok := c.team.backend.(BackendNativeChildrenCloser); ok {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		finalChildren, c.closeErr = b.CloseAgentWithNativeChildren(ctx, c.id)
		cancel()
	} else if b, ok := c.team.backend.(BackendCloser); ok {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		c.closeErr = b.CloseAgent(ctx, c.id)
		cancel()
		// A legacy observer may still expose its final state after closure.
		c.endChildObservation()
	}
	c.retainClosedChildSnapshot(finalChildren, c.closeErr)
	c.cancel()
	c.team.work.unregister(c.work)
	c.team.mu.Lock()
	delete(c.team.controllers, c.id)
	c.team.mu.Unlock()
	close(c.done)
}

func (c *controller) loop() {
	defer c.release()
	for {
		c.mu.Lock()
		if len(c.queue) == 0 {
			closed := c.closed
			c.mu.Unlock()
			if closed {
				return
			}
			<-c.wake
			continue
		}
		m := c.queue[0]
		c.queue[0] = nil
		c.queue = c.queue[1:]
		c.running = m
		c.mu.Unlock()
		// Cancellation and shutdown must also wait for the acceptance callback:
		// terminal publication cannot overtake task.queued. No slot is held here.
		<-m.queued
		c.execute(m)
		c.mu.Lock()
		c.running = nil
		c.mu.Unlock()
	}
}

// cancelQueued retires a collaboration message only while it still belongs to
// the queue. Dequeued turns keep their normal completion path so running partial
// results and cumulative accounting are never replaced by a synthetic outcome.
func (c *controller) cancelQueued(task *TaskHandle) bool {
	c.mu.Lock()
	var cancelled *message
	for i, m := range c.queue {
		if m.handle == task {
			c.retiring.Add(1)
			cancelled = m
			copy(c.queue[i:], c.queue[i+1:])
			c.queue[len(c.queue)-1] = nil
			c.queue = c.queue[:len(c.queue)-1]
			m.cancel() // execute must take its no-model cancellation path.
			break
		}
	}
	c.mu.Unlock()
	if cancelled == nil {
		return false
	}
	defer c.retiring.Done()
	// A cancellation cannot overtake the synchronous acceptance callback.
	<-cancelled.queued
	c.execute(cancelled)
	return true
}

func (c *controller) emit(m *message, e Event) {
	e.TaskID, e.AgentID, e.Agent, e.Provider = m.id, c.id, c.name, c.config.Provider
	e.Correlation = m.correlation
	if m.event != nil {
		m.event(e)
	}
	if c.team.onEvent != nil {
		c.team.onEvent(e)
	}
}

func (c *controller) execute(m *message) {
	defer func() { m.content = nil }()
	defer m.cancel()
	defer m.stop()
	emit := func(e Event) {
		c.emit(m, e)
	}
	var response Response
	runErr := m.ctx.Err()
	var cost Spending
	ran := false
	invoked := false
	var reservation *spendingReservation
	limited := len(c.team.work.spending.scopes(c.name)) > 0
	if runErr == nil {
		reservation, runErr = c.team.work.acquire(m.ctx, c.work, m.id)
		ran = runErr == nil
	}
	if ran {
		func() {
			defer func() { c.team.work.finalize(c.work, m.id, true, reservation, cost, invoked) }()
			if runErr = m.ctx.Err(); runErr != nil {
				return
			}
			emit(Event{Type: "task.started"})
			// A callback or collaboration overflow may cancel after admission.
			// Ordinary unlimited callers retain their backend cancellation contract.
			if limited || m.event != nil {
				if runErr = m.ctx.Err(); runErr != nil {
					return
				}
			}
			if runErr = c.rememberChildOrigin(m); runErr != nil {
				c.failChildObservation(runErr)
				return
			}
			invoked = true
			response, runErr = c.team.backend.Run(m.ctx, Request{Correlation: m.correlation, TaskID: m.id, AgentID: c.id, Agent: copyConfig(c.config), Prompt: m.prompt, Content: copyContent(m.content)}, emit)
			cost = estimate(response.Accounting, c.baseline, c.ran, c.config, c.team.prices)
			c.baseline = clone(response.Accounting)
			c.ran = true
			if output := c.team.outputs[c.name]; output != nil {
				if runErr == nil || len(response.Structured) > 0 {
					var validationErr error
					response.Structured, validationErr = output.validate(response.Structured)
					runErr = errors.Join(runErr, validationErr)
				}
			} else {
				response.Structured = nil
			}
		}()
	} else {
		c.team.work.finalize(c.work, m.id, false, nil, cost, false)
	}
	// Cancelled queue entries may finalize beside a native turn. They never
	// inspect or update that turn's cumulative accounting baseline.
	if cost.AppliedRates == nil {
		cost = estimate(nil, nil, false, c.config, c.team.prices)
	}
	if limited && !invoked {
		// Known no-model work is different from unreported incurred usage.
		// Denial/cancellation rows must not poison future spending eligibility.
		cost = Spending{EstimatedUSD: USD(0), ReportedUSD: USD(0), Notes: []string{"model_work_not_started"}}
	}
	if m.ctx.Err() != nil {
		runErr = errors.Join(runErr, m.ctx.Err())
	}
	status := "completed"
	if runErr != nil {
		status = "failed"
	}
	if !invoked && (errors.Is(runErr, ErrBudgetExhausted) || errors.Is(runErr, ErrBudgetUnknownCost)) {
		status = "budget_denied"
	}
	if m.ctx.Err() != nil {
		status = "cancelled"
	}
	cost.Correlation, cost.AgentID = m.correlation, c.id
	cost.TaskID, cost.RunID, cost.Agent, cost.Provider, cost.Billing = m.id, c.team.runID, c.name, c.config.Provider, c.config.Billing
	cost.StartedAt, cost.FinishedAt, cost.Status = m.accepted, time.Now().UTC(), status
	result := Result{Correlation: m.correlation, AgentID: c.id, TaskID: m.id, Agent: c.name, Provider: c.config.Provider, Text: response.Text, Structured: response.Structured, Cost: cost}
	if err := c.team.ledger.Record(cost); err != nil {
		runErr = errors.Join(runErr, fmt.Errorf("persist spending: %w", err))
	}
	kind := "task." + status
	if status == "completed" && runErr != nil {
		kind = "task.accounting_failed"
	}
	data, _ := json.Marshal(cost)
	emit(Event{Type: kind, Data: data})
	if (errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded)) && !errors.Is(runErr, ErrInterrupted) {
		runErr = errors.Join(&Error{Kind: ErrInterrupted, Provider: safeProvider(c.config.Provider), Operation: "message"}, runErr)
	}
	m.handle.outcome = Outcome{Result: result, Err: runErr}
	c.team.work.complete(c.work, m.id, m.handle.done)
}

func (o *Orchestrator) wrapper(ctx context.Context, name string) (*controller, error) {
	o.mu.Lock()
	c := o.wrappers[name]
	closed := o.closed
	o.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	if c != nil {
		return c, nil
	}
	initCtx := ctx
	if _, ok := o.backend.(BackendStarter); !ok {
		initCtx = context.WithoutCancel(ctx)
	}
	candidate, err := o.start(initCtx, name)
	if err != nil {
		return nil, err
	}
	o.mu.Lock()
	c = o.wrappers[name]
	if c == nil && !o.closed {
		o.wrappers[name] = candidate
		c = candidate
	}
	o.mu.Unlock()
	if c != candidate {
		candidate.shutdown()
		<-candidate.done
	}
	if c == nil {
		return nil, ErrClosed
	}
	return c, nil
}

// Run uses an orchestrator-owned agent, preserving its conversation across calls.
func (o *Orchestrator) Run(ctx context.Context, name, prompt string) (Result, error) {
	// Accept cancelled messages for accounting even if the wrapper is new.
	if strings.TrimSpace(prompt) == "" {
		return Result{}, errors.New("prompt cannot be empty")
	}
	c, err := o.wrapper(ctx, name)
	if err != nil {
		return Result{}, err
	}
	h, err := c.submit(ctx, prompt)
	if err != nil {
		return Result{}, err
	}
	return h.Wait(context.Background())
}

// RunContent uses the orchestrator-owned conversation for an ordered message.
func (o *Orchestrator) RunContent(ctx context.Context, name string, blocks ...ContentBlock) (Result, error) {
	if len(blocks) == 0 {
		return Result{}, ErrInvalidContent
	}
	c, err := o.wrapper(ctx, name)
	if err != nil {
		return Result{}, err
	}
	h, err := c.submitContent(ctx, "", blocks)
	if err != nil {
		return Result{}, err
	}
	return h.Wait(context.Background())
}

// Parallel submits in input order, then waits for every accepted message.
func (o *Orchestrator) Parallel(ctx context.Context, tasks ...Task) []Outcome {
	outcomes := make([]Outcome, len(tasks))
	handles := make([]*TaskHandle, len(tasks))
	for i, t := range tasks {
		c, err := o.wrapper(ctx, t.Agent)
		if err == nil {
			handles[i], err = c.submit(ctx, t.Prompt)
		}
		outcomes[i].Err = err
	}
	for i, h := range handles {
		if h != nil {
			outcomes[i].Result, outcomes[i].Err = h.Wait(context.Background())
		}
	}
	return outcomes
}

// ParallelContent submits ordered content messages in input order, then waits
// for every accepted task. Each rejected submission has no ledger row.
func (o *Orchestrator) ParallelContent(ctx context.Context, tasks ...ContentTask) []Outcome {
	outcomes := make([]Outcome, len(tasks))
	handles := make([]*TaskHandle, len(tasks))
	for i, task := range tasks {
		if len(task.Content) == 0 {
			outcomes[i].Err = ErrInvalidContent
			continue
		}
		c, err := o.wrapper(ctx, task.Agent)
		if err == nil {
			handles[i], err = c.submitContent(ctx, "", task.Content)
		}
		outcomes[i].Err = err
	}
	for i, handle := range handles {
		if handle != nil {
			outcomes[i].Result, outcomes[i].Err = handle.Wait(context.Background())
		}
	}
	return outcomes
}

func (o *Orchestrator) Ledger() *Ledger { return o.ledger }
func (o *Orchestrator) RunID() string   { return o.runID }
func (o *Orchestrator) Close() error {
	o.closeOnce.Do(func() {
		o.mu.Lock()
		o.closed = true
		for _, c := range o.controllers {
			c.shutdown()
		}
		o.mu.Unlock()
		o.starting.Wait()
		o.mu.Lock()
		cs := make([]*controller, 0, len(o.controllers))
		for _, c := range o.controllers {
			cs = append(cs, c)
		}
		o.mu.Unlock()
		for _, c := range cs {
			<-c.done
			o.closeErr = errors.Join(o.closeErr, c.closeErr)
		}
		close(o.closeDone)
	})
	<-o.closeDone
	return o.closeErr
}

func newID() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(value[:])
}
func clone[T any](value T) T {
	data, err := json.Marshal(value)
	if err != nil {
		panic(fmt.Sprintf("non-JSON configuration: %v", err))
	}
	var copy T
	if err := json.Unmarshal(data, &copy); err != nil {
		panic(err)
	}
	return copy
}
