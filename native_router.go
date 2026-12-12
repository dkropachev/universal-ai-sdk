package agents

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
)

// These finite bounds include unidentified records. Missing attribution never
// justifies unbounded buffering, eviction of evidence or a fabricated empty set.
const nativeChildLimit = 256
const nativeOriginLimit = 1024
const nativeChildRunLimit = 64

type nativeOrigin struct {
	correlation Correlation
	task        string
}
type nativeTurnScope struct {
	request Request
	turn    string
	events  chan wireFrame
	settled chan struct{} // Exact native parent terminal has passed through intake.
	ended   bool
	closed  bool
}
type nativeChildRecord struct {
	value                                    NativeChild
	known                                    bool
	key, run, parent, originTurn, originTool string
	session                                  string
	last                                     string
	runs                                     map[string]bool
}
type nativeObserver struct {
	ctx   context.Context
	emit  func(NativeChildEvent)
	queue chan NativeChildEvent
}
type nativeRouter struct {
	n           *nativeAgent
	id          string
	mu          sync.Mutex
	root        string
	active      *nativeTurnScope
	origins     map[string]nativeOrigin
	toolOrigins map[string]nativeOrigin
	toolParents map[string]string
	children    map[string]*nativeChildRecord
	err         error
	observer    *nativeObserver
	barriers    chan chan struct{}
	done        chan struct{}
}

func newNativeRouter(n *nativeAgent, id string) *nativeRouter {
	r := &nativeRouter{n: n, id: id, origins: make(map[string]nativeOrigin), toolOrigins: make(map[string]nativeOrigin), toolParents: make(map[string]string), children: make(map[string]*nativeChildRecord), barriers: make(chan chan struct{}), done: make(chan struct{})}
	go r.run()
	return r
}
func (r *nativeRouter) setRoot(root string) {
	r.mu.Lock()
	if root != "" {
		r.root = root
	}
	r.mu.Unlock()
}
func (r *nativeRouter) begin(request Request) (*nativeTurnScope, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return nil, r.err
	}
	if r.active != nil {
		return nil, typed(ErrOwnershipConflict, "native turn already registered")
	}
	s := &nativeTurnScope{request: Request{AgentID: request.AgentID, TaskID: request.TaskID, Correlation: request.Correlation}, events: make(chan wireFrame, streamEventLimit), settled: make(chan struct{})}
	r.active = s
	return s, nil
}
func (r *nativeRouter) end(s *nativeTurnScope) {
	r.mu.Lock()
	if r.active == s {
		r.active = nil
	}
	r.mu.Unlock()
}
func (r *nativeRouter) bindTurn(s *nativeTurnScope, turn string) error {
	if !privateNativeKey(turn) {
		err := typed(ErrProtocolFailure, "invalid native parent turn identity")
		r.fail(err)
		return err
	}
	r.mu.Lock()
	if r.active != s || r.err != nil {
		err := r.err
		r.mu.Unlock()
		if err == nil {
			err = ErrClosed
		}
		return err
	}
	s.turn = turn
	for count := len(s.events); count > 0; count-- {
		f := <-s.events
		var p struct {
			Thread string `json:"threadId"`
			Turn   struct {
				ID string `json:"id"`
			} `json:"turn"`
		}
		if f.Method == "turn/completed" && json.Unmarshal(f.Params, &p) == nil && p.Thread == r.root && p.Turn.ID == turn && !s.ended {
			s.ended = true
			close(s.settled)
		}
		s.events <- f
	}
	if len(r.origins) >= nativeOriginLimit && r.origins[turn].task == "" {
		r.mu.Unlock()
		r.fail(ErrNativeChildOverflow)
		return ErrNativeChildOverflow
	}
	r.origins[turn] = nativeOrigin{correlation: s.request.Correlation, task: s.request.TaskID}
	var updates []NativeChildEvent
	for _, c := range r.children {
		if c.originTurn == turn && !c.value.OriginKnown {
			r.origin(c, r.origins[turn])
			if c.known {
				updates = append(updates, r.update("observed", c))
			}
		}
	}
	r.mu.Unlock()
	r.publish(updates)
	return nil
}

// synchronize drains the finite notification prefix already queued before an RPC
// reply. ACP's prompt reply otherwise can overtake its earlier session updates.
func (r *nativeRouter) synchronize(ctx context.Context) error {
	ack := make(chan struct{})
	select {
	case r.barriers <- ack:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return r.failure()
	}
	select {
	case <-ack:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-r.done:
		return r.failure()
	}
}
func (r *nativeRouter) failure() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	return ErrClosed
}
func (r *nativeRouter) run() {
	defer close(r.done)
	for {
		select {
		case f, ok := <-r.n.conn.events:
			if !ok {
				r.fail(r.n.conn.failure())
				return
			}
			r.route(f)
		case ack := <-r.barriers:
			// A fixed prefix keeps barriers finite even if the provider keeps emitting.
			for count := len(r.n.conn.events); count > 0; count-- {
				f, ok := <-r.n.conn.events
				if !ok {
					r.fail(r.n.conn.failure())
					close(ack)
					return
				}
				r.route(f)
			}
			close(ack)
		}
	}
}
func (r *nativeRouter) route(f wireFrame) {
	r.mu.Lock()
	if r.err != nil {
		r.mu.Unlock()
		return
	}
	var updates []NativeChildEvent
	var consumed, terminal bool
	var err error
	switch r.n.config.Provider {
	case Claude:
		updates, consumed, terminal, err = r.claude(f)
	case Codex:
		updates, consumed, terminal, err = r.codex(f)
	}
	if err == nil && !consumed && r.active != nil && !r.active.ended {
		s := r.active
		select {
		case s.events <- f:
		default:
			err = ErrNativeChildOverflow
		}
		if err == nil && terminal {
			s.ended = true
			close(s.settled)
		}
	}
	r.mu.Unlock()
	r.publish(updates)
	if err != nil {
		r.fail(err)
	}
}

var ErrNativeChildOverflow = typed(ErrBackpressure, "native observation capacity exceeded; conversation cannot continue")

func (r *nativeRouter) fail(err error) {
	r.mu.Lock()
	if r.err != nil {
		r.mu.Unlock()
		return
	}
	if err == nil {
		err = typed(ErrConversationLost, "native observation ended")
	}
	r.err = err
	for _, c := range r.children {
		c.value.ObservationLost = true
		if !c.value.Terminal {
			c.value.State = NativeChildUnknown
			c.value.Uncertain = true
		}
	}
	if s := r.active; s != nil && !s.closed {
		s.closed = true
		close(s.events)
	}
	r.mu.Unlock()
	// No provider payload reaches a public error. connection.failure is SDK-owned.
	r.publish([]NativeChildEvent{{Kind: "observation_lost", Err: err}})
	r.n.conn.fail(err)
}
func (r *nativeRouter) snapshot() NativeChildSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	support := SupportSupported
	if r.n.config.Provider == Antigravity {
		support = SupportUnsupported
	}
	s := NativeChildSnapshot{Support: support, Availability: AvailabilityUnknown, Children: sortedChildren(r.children), Err: r.err, ObservationLost: r.err != nil}
	if support == SupportSupported && r.err == nil {
		s.Availability = AvailabilityAvailable
	}
	if r.err != nil {
		s.Availability = AvailabilityUnavailable
	}
	return s
}
func (r *nativeRouter) observe(ctx context.Context, emit func(NativeChildEvent)) error {
	r.mu.Lock()
	if r.observer != nil && r.observer.ctx.Err() == nil {
		r.mu.Unlock()
		return typed(ErrOwnershipConflict, "native child observer already registered")
	}
	o := &nativeObserver{ctx: ctx, emit: emit, queue: make(chan NativeChildEvent, streamEventLimit)}
	r.observer = o
	r.mu.Unlock()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-r.done:
				_ = callNativeChildHandler(emit, NativeChildEvent{Kind: "observation_lost", Err: r.failure()})
				return
			case v := <-o.queue:
				if ctx.Err() != nil {
					return
				}
				if err := callNativeChildHandler(emit, v); err != nil {
					r.fail(err)
					return
				}
			}
		}
	}()
	return nil
}
func callNativeChildHandler(emit func(NativeChildEvent), v NativeChildEvent) (err error) {
	defer func() {
		if recover() != nil {
			err = typed(ErrProtocolFailure, "native child observer callback panicked")
		}
	}()
	emit(v)
	return nil
}
func (r *nativeRouter) publish(events []NativeChildEvent) {
	if len(events) == 0 {
		return
	}
	r.mu.Lock()
	o := r.observer
	r.mu.Unlock()
	if o == nil || o.ctx.Err() != nil {
		return
	}
	for _, v := range events {
		if v.Kind == "" {
			continue
		}
		select {
		case o.queue <- v:
		default:
			// fail publishes once more; its full error queue must not recurse.
			r.mu.Lock()
			already := r.err != nil
			r.mu.Unlock()
			if !already {
				r.fail(ErrNativeChildOverflow)
			}
			return
		}
	}
}
func (r *nativeRouter) child(key string) (*nativeChildRecord, error) {
	if key == "" {
		return nil, nil
	}
	if c := r.children[key]; c != nil {
		return c, nil
	}
	if len(r.children) >= nativeChildLimit {
		return nil, ErrNativeChildOverflow
	}
	owner := NativeChildAccountingUnknown
	if r.n.config.Provider == Claude {
		owner = NativeChildParentAggregate
	}
	c := &nativeChildRecord{key: key, runs: make(map[string]bool), value: NativeChild{AgentID: r.id, ChildID: newID(), State: NativeChildUnknown, Uncertain: true, Accounting: owner}}
	r.children[key] = c
	return c, nil
}
func (r *nativeRouter) origin(c *nativeChildRecord, o nativeOrigin) {
	if c.value.OriginKnown || o.task == "" {
		return
	}
	c.value.TaskID = o.task
	c.value.Correlation = o.correlation
	c.value.OriginKnown = true
}
func (r *nativeRouter) update(kind string, c *nativeChildRecord) NativeChildEvent {
	v := copyNativeChild(c.value)
	raw, _ := json.Marshal(v)
	if c.last == string(raw) {
		return NativeChildEvent{}
	}
	c.last = string(raw)
	return NativeChildEvent{Kind: kind, Child: &v}
}

// parentCycle checks the complete private chain before either direct assignment
// or deferred repair publishes a host parent link. A bounded traversal also
// rejects a pre-existing loop in the proposed parent's chain.
func (r *nativeRouter) parentCycle(c *nativeChildRecord, key string) bool {
	for depth := 0; key != "" && depth <= len(r.children); depth++ {
		if key == c.key {
			return true
		}
		p := r.children[key]
		if p == nil {
			return false
		}
		key = p.parent
	}
	return key != ""
}

func (r *nativeRouter) parent(c *nativeChildRecord, key string, root bool) {
	if root {
		c.value.AncestryKnown = true
		c.value.ParentChildID = ""
		c.parent = ""
		return
	}
	if key == "" {
		return
	}
	if c.parent != key && c.value.AncestryKnown {
		c.value.AncestryKnown = false
		c.value.ParentChildID = ""
		c.value.Uncertain = true
	}
	c.parent = key
	if r.parentCycle(c, key) {
		c.value.AncestryKnown = false
		c.value.ParentChildID = ""
		c.value.Uncertain = true
		return
	}
	if p := r.children[key]; p != nil && p.known && p != c {
		c.value.ParentChildID = p.value.ChildID
		c.value.AncestryKnown = true
	}
}
func (r *nativeRouter) repairParents() []NativeChildEvent {
	var out []NativeChildEvent
	for round := 0; round < len(r.children); round++ {
		changed := false
		for _, c := range r.children {
			if !c.value.AncestryKnown && c.parent != "" && r.knownThread(c.parent) {
				// A contradictory cycle is incomplete evidence, never public ancestry.
				if r.parentCycle(c, c.parent) {
					c.value.Uncertain = true
					continue
				}
				c.known = true
				parent := c.parent
				r.parent(c, parent, parent == r.root)
				if p := r.children[parent]; p != nil {
					r.origin(c, nativeOrigin{task: p.value.TaskID, correlation: p.value.Correlation})
				}
				out = append(out, r.update("observed", c))
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	return out
}

func nativeTerminal(s NativeChildState) bool {
	switch s {
	case NativeChildCompleted, NativeChildFailed, NativeChildInterrupted, NativeChildStopped, NativeChildShutdown:
		return true
	}
	return false
}
func childState(s string) NativeChildState {
	switch s {
	case "pending", "pendingInit":
		return NativeChildPending
	case "running", "inProgress", "in_progress", "active":
		return NativeChildRunning
	case "idle":
		return NativeChildIdle
	case "paused":
		return NativeChildPaused
	case "completed":
		return NativeChildCompleted
	case "failed", "errored", "systemError":
		return NativeChildFailed
	case "interrupted":
		return NativeChildInterrupted
	case "stopped", "killed":
		return NativeChildStopped
	case "shutdown":
		return NativeChildShutdown
	default:
		return NativeChildUnknown
	}
}
func (r *nativeRouter) applyState(c *nativeChildRecord, state NativeChildState) {
	// Within a known run late progress cannot erase an observed terminal outcome.
	if c.value.Terminal {
		return
	}
	c.value.State = state
	c.value.Terminal = nativeTerminal(state)
}

// Exact provider metadata is attribution, never the collaboration execution stamp.
// A thread match identifies an observed child but does not prove originating work.
func (r *nativeRouter) toolContext(meta json.RawMessage) NativeToolExecution {
	v := NativeToolExecution{AgentID: r.id, Origin: NativeToolUnknown}
	if r.n.config.Provider != Codex {
		return v
	}
	var p struct {
		Thread  string `json:"threadId"`
		Session string `json:"sessionId"`
	}
	if json.Unmarshal(meta, &p) != nil || p.Thread == "" || p.Session == "" {
		return v
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return v
	}
	if c := r.children[p.Thread]; c != nil && c.known && !c.value.ObservationLost && c.session != "" && c.session == p.Session {
		v.Origin = NativeToolChild
		v.ChildID = c.value.ChildID
	}
	// Main/child identity does not authenticate the exact SDK message or run.
	// Keep TaskID, Correlation, RunID and OriginKnown absent at the HTTP boundary.
	return v
}

// Only SDK-owned errors are accepted by the controller's asynchronous path.
func safeChildError(err error) error {
	if errors.Is(err, ErrBackpressure) {
		return ErrNativeChildOverflow
	}
	return typed(ErrConversationLost, "native child observation unavailable")
}
