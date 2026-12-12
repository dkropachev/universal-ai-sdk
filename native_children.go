package agents

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"sort"
	"sync"
)

// EventNativeChild reports observed native activity, independently of parent
// message completion and StreamOutput. Its Data is a NativeChildEvent.
const EventNativeChild = "native.child"

// NativeChildState describes provider evidence, never host-authoritative work.
// A terminal run can be followed by another run of the same native child.
type NativeChildState string

const (
	NativeChildUnknown     NativeChildState = "unknown"
	NativeChildPending     NativeChildState = "pending"
	NativeChildRunning     NativeChildState = "running"
	NativeChildIdle        NativeChildState = "idle"
	NativeChildPaused      NativeChildState = "paused"
	NativeChildCompleted   NativeChildState = "completed"
	NativeChildFailed      NativeChildState = "failed"
	NativeChildInterrupted NativeChildState = "interrupted"
	NativeChildStopped     NativeChildState = "stopped"
	NativeChildShutdown    NativeChildState = "shutdown"
)

// NativeChildAccounting identifies the owner of monetary accounting. Progress
// counters are observations, never additional charges in the spending ledger.
type NativeChildAccounting string

const (
	NativeChildParentAggregate   NativeChildAccounting = "parent_aggregate"
	NativeChildAccountingUnknown NativeChildAccounting = "unknown"
	// Independent is available to optional backends with separately owned usage.
	// Observation does not submit another charge to the SDK ledger.
	NativeChildIndependent NativeChildAccounting = "independent"
)

// NativeChildUsage is a cumulative progress snapshot. Scope identifies run or
// thread totals; these are not deltas or a complete billable breakdown.
// Nil means unreported.
type NativeChildUsage struct {
	Scope       string   `json:"scope"` // run, thread, or unknown
	TotalTokens *float64 `json:"totalTokens,omitempty"`
	ToolUses    *float64 `json:"toolUses,omitempty"`
	DurationMS  *float64 `json:"durationMs,omitempty"`
}

// NativeChild contains only host-generated identities and normalized metadata.
// AgentID is the owning SDK instance, not another Agent. RunID is absent when
// the provider does not identify the run. OriginKnown and AncestryKnown are
// independent: missing attribution must not be interpreted as the current work.
// Terminal describes this run only. Live is optional background membership;
// disappearance without a terminal event does not establish completion.
type NativeChild struct {
	Correlation
	AgentID         string                `json:"agentId"`
	ChildID         string                `json:"childId"`
	RunID           string                `json:"runId,omitempty"`
	ParentChildID   string                `json:"parentChildId,omitempty"`
	TaskID          string                `json:"taskId,omitempty"`
	OriginKnown     bool                  `json:"originKnown"`
	AncestryKnown   bool                  `json:"ancestryKnown"`
	State           NativeChildState      `json:"state"`
	Terminal        bool                  `json:"terminal"`
	Live            *bool                 `json:"live,omitempty"`
	Uncertain       bool                  `json:"uncertain"`
	ObservationLost bool                  `json:"observationLost"`
	Accounting      NativeChildAccounting `json:"accounting"`
	Usage           NativeChildUsage      `json:"usage"`
}

// NativeChildToolEvent preserves Go-tool call metadata without attributing an
// external HTTP caller to whichever host work is currently running.
type NativeChildToolEvent struct {
	CallID  string           `json:"callId"`
	Name    string           `json:"name"`
	Status  string           `json:"status"`
	Error   string           `json:"error,omitempty"`
	Origin  NativeToolOrigin `json:"origin"`
	ChildID string           `json:"childId,omitempty"`
}

// NativeChildEvent reports observed, progress, terminal, observation_lost,
// tool.call or tool.result. Err is sanitized and omitted from JSON.
type NativeChildEvent struct {
	Kind  string                `json:"kind"`
	Child *NativeChild          `json:"child,omitempty"`
	Tool  *NativeChildToolEvent `json:"tool,omitempty"`
	Err   error                 `json:"-"`
}

// NativeChildSnapshot is a synchronized, owned recovery view. Children are
// sorted by host ID. Complete is always false for the pinned native adapters:
// supported observation does not guarantee exhaustive native child visibility.
// Err preserves observation failure even when event delivery was backpressured.
type NativeChildSnapshot struct {
	Support         Support
	Availability    Availability
	Complete        bool
	ObservationLost bool
	Err             error
	Children        []NativeChild
}

// BackendNativeChildren is optional. Existing Backend implementations remain
// valid. ObserveNativeChildren registers one nonblocking SDK callback until ctx
// ends; it must return promptly, never invoke a model, and report bounded queue
// failures through both an event and NativeChildren. Neither method authorizes
// native child adoption, replay, closure or independent spending charges.
type BackendNativeChildren interface {
	NativeChildren(agentID string) (NativeChildSnapshot, error)
	ObserveNativeChildren(ctx context.Context, agentID string, emit func(NativeChildEvent)) error
}

// BackendNativeChildrenCloser optionally closes an instance and returns an owned
// recovery snapshot after its observation intake has quiesced. It replaces the
// BackendCloser call for that instance. Implementations must honor ctx and must
// not wait for user callbacks. On failure, return the closure error and an
// explicitly lost/uncertain partial snapshot; do not claim quiescence.
// Legacy backends remain valid and retain their last available recovery view.
type BackendNativeChildrenCloser interface {
	CloseAgentWithNativeChildren(context.Context, string) (NativeChildSnapshot, error)
}

// NativeToolOrigin distinguishes verified native provenance from ordinary
// instance-scoped execution. Unknown must never be used as an authority grant.
type NativeToolOrigin string

const (
	NativeToolUnknown NativeToolOrigin = "unknown"
	NativeToolMain    NativeToolOrigin = "main"
	NativeToolChild   NativeToolOrigin = "native_child"
)

// NativeToolExecution is attribution only. Origin identifies an observed native
// thread. OriginKnown and the task/correlation fields require exact host-work
// provenance, which ordinary native HTTP metadata does not establish.
// A native child is not an admitted
// collaboration participant. Membership, grants and work authority still require
// the SDK's separate infrastructure proof. Native conversation IDs stay private.
type NativeToolExecution struct {
	Correlation
	AgentID     string
	ChildID     string
	RunID       string
	TaskID      string
	Origin      NativeToolOrigin
	OriginKnown bool
}
type nativeToolExecutionKey struct{}

// NativeToolContext returns verified attribution, or an explicit unknown origin
// for an SDKRuntime HTTP tool call. Custom backend contexts need not contain it.
func NativeToolContext(ctx context.Context) (NativeToolExecution, bool) {
	if ctx == nil {
		return NativeToolExecution{}, false
	}
	v, ok := ctx.Value(nativeToolExecutionKey{}).(NativeToolExecution)
	return v, ok
}

func copyNativeChild(c NativeChild) NativeChild {
	c.Live = copyCounterBool(c.Live)
	c.Usage.TotalTokens = copyCounter(c.Usage.TotalTokens)
	c.Usage.ToolUses = copyCounter(c.Usage.ToolUses)
	c.Usage.DurationMS = copyCounter(c.Usage.DurationMS)
	return c
}
func copyCounter(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
func copyCounterBool(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
func copyChildSnapshot(s NativeChildSnapshot) NativeChildSnapshot {
	s.Children = append([]NativeChild(nil), s.Children...)
	for i := range s.Children {
		s.Children[i] = copyNativeChild(s.Children[i])
	}
	return s
}
func lostChildSnapshot(s NativeChildSnapshot, err error) NativeChildSnapshot {
	s.ObservationLost = true
	s.Availability = AvailabilityUnavailable
	if s.Err == nil {
		s.Err = err
	}
	for i := range s.Children {
		s.Children[i].ObservationLost = true
		if !s.Children[i].Terminal {
			s.Children[i].State = NativeChildUnknown
			s.Children[i].Uncertain = true
		}
	}
	return s
}

// NativeChildren returns observed native children without starting model work.
// After Close, the last recovery snapshot remains available. Unsupported custom
// backends report unknown support; Antigravity reports explicitly unsupported.
func (a *Agent) NativeChildren() (NativeChildSnapshot, error) {
	defer runtime.KeepAlive(a)
	if a == nil || a.c == nil {
		return NativeChildSnapshot{}, ErrClosed
	}
	return a.c.nativeChildSnapshot()
}

type childOriginLease struct {
	lease       *collaborationLease
	correlation Correlation
}

type controllerChildren struct {
	mu       sync.Mutex
	snapshot NativeChildSnapshot
	delivery *streamDelivery
	origins  map[string]childOriginLease
	closed   bool
}

func (c *controller) nativeChildSnapshot() (NativeChildSnapshot, error) {
	c.children.mu.Lock()
	closed := c.children.closed
	c.children.mu.Unlock()
	var fresh NativeChildSnapshot
	var readErr error
	b, supported := c.team.backend.(BackendNativeChildren)
	if supported && !closed {
		// Backend methods run outside SDK locks. Closure may finish while this
		// read is in flight; the frozen handoff below takes precedence.
		fresh, readErr = b.NativeChildren(c.id)
	}
	c.children.mu.Lock()
	defer c.children.mu.Unlock()
	s := c.children.snapshot
	if supported && !closed && !c.children.closed {
		if readErr == nil {
			if s.Err != nil {
				fresh = lostChildSnapshot(fresh, s.Err)
				// Keep the original delivery failure even if the backend later
				// reports transport loss. ErrClosed is only a fallback marker.
				if !errors.Is(s.Err, ErrClosed) {
					fresh.Err = s.Err
				}
			}
			s = fresh
			c.children.snapshot = copyChildSnapshot(s)
		} else if s.Support == "" {
			return NativeChildSnapshot{}, readErr
		}
	}
	if s.Support == "" {
		s.Support = SupportUnknown
		s.Availability = AvailabilityUnknown
	}
	return copyChildSnapshot(s), nil
}

func (c *controller) beginChildObservation() error {
	b, ok := c.team.backend.(BackendNativeChildren)
	if !ok {
		return nil
	}
	initial, err := b.NativeChildren(c.id)
	if err != nil {
		return err
	}
	c.children.snapshot = copyChildSnapshot(initial)
	c.children.delivery = newStreamDelivery(c.ctx, func() {
		c.children.mu.Lock()
		d := c.children.delivery
		c.children.mu.Unlock()
		var err error
		if d != nil {
			d.mu.Lock()
			err = d.err
			d.mu.Unlock()
		}
		if err != nil {
			c.failChildObservation(err)
		}
	}, func(e Event) {
		c.mu.Lock()
		lease := c.lease
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return
		}
		if lease != nil {
			lease.nativeChildEvent(c, e)
		}
		if c.team.onEvent != nil {
			c.team.onEvent(e)
		}
	})
	return b.ObserveNativeChildren(c.ctx, c.id, c.acceptChildEvent)
}
func (c *controller) acceptChildEvent(v NativeChildEvent) {
	// Snapshot comes from the optional backend; this callback never calls user code.
	c.children.mu.Lock()
	d := c.children.delivery
	c.children.mu.Unlock()
	if v.Err != nil {
		c.failChildObservation(safeChildError(v.Err))
	}
	if d == nil {
		return
	}
	data, _ := json.Marshal(v)
	e := Event{Type: EventNativeChild, AgentID: c.id, Agent: c.name, Provider: c.config.Provider, Data: data}
	if v.Tool != nil {
		e.Type = v.Kind
		e.Data, _ = json.Marshal(v.Tool)
	}
	if v.Child != nil && v.Tool == nil {
		e.TaskID = v.Child.TaskID
		e.Correlation = v.Child.Correlation
	}
	d.send(e)
}
func (c *controller) failChildObservation(err error) {
	c.children.mu.Lock()
	c.children.snapshot = lostChildSnapshot(c.children.snapshot, err)
	c.children.mu.Unlock()
	c.mu.Lock()
	lease := c.lease
	c.mu.Unlock()
	if lease != nil {
		lease.failNativeChildren(c, err)
	}
	// The collaboration owns cancellation, not this borrowed Agent's lifetime.
	// A native protocol/router failure closes its own connection separately;
	// delivery-only failure leaves recovery and instance closure to the caller.
}
func (c *controller) endChildObservation() {
	s, _ := c.nativeChildSnapshot()
	c.children.mu.Lock()
	c.children.snapshot = lostChildSnapshot(s, ErrClosed)
	c.children.mu.Unlock()
}

// Freeze the final owned view after backend closure. No backend call or user
// callback runs under this lock, and later reads cannot overwrite the handoff
// with an unavailable or stale backend snapshot.
func (c *controller) retainClosedChildSnapshot(s NativeChildSnapshot, closeErr error) {
	c.children.mu.Lock()
	defer c.children.mu.Unlock()
	if s.Support == "" {
		s = copyChildSnapshot(c.children.snapshot)
	}
	prior := c.children.snapshot.Err
	if prior != nil && !errors.Is(prior, ErrClosed) {
		s.Err = errors.Join(prior, s.Err)
	}
	if closeErr != nil {
		s.Err = errors.Join(s.Err, closeErr)
	}
	c.children.snapshot = lostChildSnapshot(copyChildSnapshot(s), ErrClosed)
	c.children.closed = true
}

func (r *SDKRuntime) NativeChildren(id string) (NativeChildSnapshot, error) {
	r.mu.Lock()
	n := r.agents[id]
	r.mu.Unlock()
	if n == nil || n.router == nil {
		return NativeChildSnapshot{}, &Error{Kind: ErrUnavailable, Operation: "native_children"}
	}
	return n.router.snapshot(), nil
}
func (r *SDKRuntime) ObserveNativeChildren(ctx context.Context, id string, emit func(NativeChildEvent)) error {
	if ctx == nil || emit == nil {
		return errors.New("native child observation requires context and callback")
	}
	r.mu.Lock()
	n := r.agents[id]
	r.mu.Unlock()
	if n == nil || n.router == nil {
		return &Error{Kind: ErrUnavailable, Operation: "native_children"}
	}
	return n.router.observe(ctx, emit)
}
func sortedChildren(rows map[string]*nativeChildRecord) []NativeChild {
	out := []NativeChild{}
	for _, r := range rows {
		if r.known {
			out = append(out, copyNativeChild(r.value))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ChildID < out[j].ChildID })
	return out
}

// Remember the SDK execution's exact membership, not just public sender fields.
// Expired memberships can be discarded: their children remain instance-visible
// but must never enter a later lease, even for the same instance and alias.
func (c *controller) rememberChildOrigin(m *message) error {
	stamp, ok := m.ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
	if !ok || stamp.controller != c || stamp.membership == nil || stamp.taskID != m.id || stamp.correlation != m.correlation {
		return nil
	}
	c.children.mu.Lock()
	defer c.children.mu.Unlock()
	if c.children.delivery == nil {
		return nil
	}
	if c.children.origins == nil {
		c.children.origins = make(map[string]childOriginLease)
	}
	for task, origin := range c.children.origins {
		if origin.lease.context.Err() != nil {
			delete(c.children.origins, task)
		}
	}
	if len(c.children.origins) >= nativeOriginLimit {
		return ErrNativeChildOverflow
	}
	c.children.origins[m.id] = childOriginLease{lease: stamp.membership, correlation: stamp.correlation}
	return nil
}
func (c *controller) childEventLease(e Event) *collaborationLease {
	c.children.mu.Lock()
	defer c.children.mu.Unlock()
	origin := c.children.origins[e.TaskID]
	if origin.correlation != e.Correlation {
		return nil
	}
	return origin.lease
}

// Late child events are routed only to the still-current lease and its original
// admitted work. Unknown attribution is visible on the agent, never rebranded as
// the collaboration's current work or a replacement instance.
func (h *Collaboration) nativeChildEvent(c *controller, e Event) {
	origin := c.childEventLease(e)
	h.mu.Lock()
	defer h.mu.Unlock()
	lease := h.leases[e.Participant]
	work := h.byID[e.WorkID]
	if h.finished || e.CollaborationID != h.id || lease == nil || origin != lease || lease.agent.c != c || work == nil || work.row.AgentID != c.id || work.row.Participant != e.Participant {
		return
	}
	e.Data = append([]byte(nil), e.Data...)
	select {
	case h.events <- e:
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}
func (h *Collaboration) failNativeChildren(c *controller, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, lease := range h.leases {
		if lease.agent.c == c {
			h.stopLocked(err)
			return
		}
	}
}

// Ordinary registered HTTP tools use the connection/request lifetime, never the
// current parent's work stamp. Input callbacks still require an active turn.
func (e *toolEndpoint) externalCurrent(parent context.Context, name string, meta json.RawMessage) (context.Context, context.CancelFunc, func(Event), error) {
	ctx, cancel, emit, err := e.current(parent)
	e.mu.Lock()
	router := e.native
	e.mu.Unlock()
	if router == nil {
		return ctx, cancel, emit, err
	}
	interaction := name == "request_input" || name == "request_questions"
	if interaction && err != nil {
		return nil, nil, nil, err
	}
	if !interaction {
		// An ordinary native HTTP caller may be an older child, even while a
		// different host message is active. Do not borrow that message's scope.
		if cancel != nil {
			cancel()
		}
		if err != nil {
			for _, tool := range e.tools() {
				if tool.Name == name && tool.CollaborationBinding != nil {
					return nil, nil, nil, ErrCollaborationOrigin
				}
			}
		}
		if parent.Err() != nil {
			return nil, nil, nil, parent.Err()
		}
		if router.n.conn.ctx.Err() != nil {
			return nil, nil, nil, ErrClosed
		}
		ctx, cancel = context.WithCancel(router.n.conn.ctx)
		stop := context.AfterFunc(parent, cancel)
		originalCancel := cancel
		cancel = func() { stop(); originalCancel() }
		err = nil
	}
	info := router.toolContext(meta)
	ctx = context.WithValue(ctx, nativeToolExecutionKey{}, info)
	// The HTTP transport still shadows collaboration authority in ServeHTTP.
	// Native metadata annotates ordinary tool execution only.
	emit = func(event Event) {
		var v NativeChildToolEvent
		if json.Unmarshal(event.Data, &v) != nil {
			return
		}
		v.Origin = info.Origin
		v.ChildID = info.ChildID
		router.publish([]NativeChildEvent{{Kind: event.Type, Tool: &v}})
	}
	return ctx, cancel, emit, err
}
