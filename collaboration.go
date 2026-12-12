package agents

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	// ErrAgentLeased rejects unrelated submissions and competing attachments.
	ErrAgentLeased = typed(ErrOwnershipConflict, "agent is exclusively leased by a collaboration")
	// ErrAgentBusy rejects attachment or detachment while work is unfinished.
	ErrAgentBusy = typed(ErrOwnershipConflict, "agent has unfinished work")
	// ErrCollaborationOverflow means a bounded SDK output could not accept data.
	ErrCollaborationOverflow = typed(ErrBackpressure, "collaboration output overflow")
	// ErrWorkLimit rejects work before admission when an engine bound is reached.
	ErrWorkLimit = typed(ErrBackpressure, "collaboration work limit reached")
)

// WorkLimits bounds a work item's complete lifetime, including scheduler waits.
// Zero Timeout uses the collaboration's WorkTimeout; a larger value is rejected.
type WorkLimits struct{ Timeout time.Duration }

// Work is a proposal, not an admission. ID defaults to an SDK-generated ID.
// Assignee is an attached participant alias. Context may be nil. Goal is the
// message sent to that participant; only host code determines terminal status.
type Work struct {
	ID       string
	Goal     string
	Assignee string
	Context  context.Context
	Limits   WorkLimits
}

// CollaborationControl requests cancellation of an admitted work item. Unknown
// IDs are harmless. Closing this caller-owned channel disables controls only.
type CollaborationControl struct{ CancelWorkID string }

// CollaborationOptions bounds every SDK queue and retained work history. Zero
// values use defaults: 32 pending, 1024 total work, 32 participants, 32 admissions,
// 32 outcomes, 128 events, and five minutes per work item. Negative values fail.
// The SDK reads Work directly without an additional intake queue; the caller
// chooses its channel capacity. Neither input is ever closed by the SDK.
type CollaborationOptions struct {
	Work              <-chan Work
	Control           <-chan CollaborationControl
	MaxPending        int
	MaxWork           int
	MaxParticipants   int
	AdmissionCapacity int
	OutcomeCapacity   int
	EventCapacity     int
	WorkTimeout       time.Duration
	// Peers optionally enables host-reviewed peer routing.
	Peers *PeerOptions
}

// WorkAdmission is the separate admission receipt. Rejected proposals have Err
// and no terminal outcome. An admitted item is always retained in Snapshot.
type WorkAdmission struct {
	Correlation
	AgentID  string
	Admitted bool
	Err      error
}

// WorkOutcome is host-authoritative terminal state for one admitted work item.
// Outcome preserves partial results, accounting and execution errors.
type WorkOutcome struct {
	Correlation
	AgentID string
	State   string // completed, failed, or cancelled
	Outcome Outcome
}

// CollaborationWork describes admitted work. Outcome is set only when terminal.
type CollaborationWork struct {
	Correlation
	Goal    string
	AgentID string
	State   string // admitted, completed, failed, or cancelled
	Outcome *WorkOutcome
}

type CollaborationParticipant struct {
	Participant string
	AgentID     string
}

// CollaborationSnapshot is an independent, synchronized recovery view. Work is
// in admission order; participants are sorted by alias. Err is the first engine
// failure (ordinary work failures do not fail the collaboration).
type CollaborationSnapshot struct {
	ID           string
	Closed       bool // admission has stopped
	Done         bool
	Err          error
	Participants []CollaborationParticipant
	Work         []CollaborationWork
	Peers        *PeerSnapshot
}

type collaborationLease struct {
	agent    *Agent // Retain the owner: task handles do not own Agent.
	stop     chan struct{}
	handle   *Collaboration
	context  context.Context
	cancel   context.CancelFunc
	revision uint64
}
type collaborationWork struct {
	row          CollaborationWork
	cancel       context.CancelFunc
	routeContext context.Context
	routeCancel  context.CancelFunc
	peerActive   int
}

// Collaboration borrows agents exclusively without closing them. All outputs
// are SDK-owned, read-only, bounded, and closed exactly once before Done closes.
// Full admission/outcome/event outputs fail the engine and cancel unfinished
// work. Snapshot retains all admitted terminal outcomes even without consumers.
// Existing Backend implementations must honor cancellation; user callbacks must
// return, as with ordinary Agent.Close. Coordination holds no native slots.
type Collaboration struct {
	context            context.Context
	mu                 sync.Mutex
	id                 string
	options            CollaborationOptions
	accepting          bool
	finished           bool
	err                error
	leases             map[string]*collaborationLease
	work               []*collaborationWork
	byID               map[string]*collaborationWork
	active             int
	membershipRevision uint64
	peers              *collaborationPeers
	wake               chan struct{}
	admissions         chan WorkAdmission
	outcomes           chan WorkOutcome
	events             chan Event
	done               chan struct{}
}

// NewCollaboration creates the shared lifecycle engine. A nil Work input stays
// idle until cancellation or Close. Closing Work drains admitted work and ends
// the collaboration; it never waits for output consumers. Cancellation or Close
// stops admission and cancels work. Racing proposals may be admitted before that
// boundary; only an admission receipt or Snapshot establishes acceptance.
func NewCollaboration(ctx context.Context, options CollaborationOptions) (*Collaboration, error) {
	if ctx == nil {
		return nil, errors.New("collaboration context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fields := []*int{&options.MaxPending, &options.MaxWork, &options.MaxParticipants, &options.AdmissionCapacity, &options.OutcomeCapacity, &options.EventCapacity}
	defaults := []int{32, 1024, 32, 32, 32, 128}
	for i, p := range fields {
		if *p < 0 {
			return nil, errors.New("collaboration capacities cannot be negative")
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	if options.WorkTimeout < 0 {
		return nil, errors.New("work timeout cannot be negative")
	}
	if options.WorkTimeout == 0 {
		options.WorkTimeout = 5 * time.Minute
	}
	peers, err := newCollaborationPeers(options.Peers, options.WorkTimeout)
	if err != nil {
		return nil, err
	}
	h := &Collaboration{peers: peers, context: ctx, id: newID(), options: options, accepting: true, leases: make(map[string]*collaborationLease), byID: make(map[string]*collaborationWork), wake: make(chan struct{}, 1), admissions: make(chan WorkAdmission, options.AdmissionCapacity), outcomes: make(chan WorkOutcome, options.OutcomeCapacity), events: make(chan Event, options.EventCapacity), done: make(chan struct{})}
	go h.loop(ctx)
	return h, nil
}

func (h *Collaboration) ID() string                       { return h.id }
func (h *Collaboration) Admissions() <-chan WorkAdmission { return h.admissions }
func (h *Collaboration) Outcomes() <-chan WorkOutcome     { return h.outcomes }
func (h *Collaboration) Events() <-chan Event             { return h.events }
func (h *Collaboration) Done() <-chan struct{}            { return h.done }
func (h *Collaboration) Err() error                       { h.mu.Lock(); defer h.mu.Unlock(); return h.err }

// Attach atomically acquires an idle agent under a stable participant alias.
// Generated collaboration tools must already be configured before Agent startup
// and bound to this handle and alias. Missing/mismatched preparation returns
// ErrCollaborationTools; attachment adds no tools.
func (h *Collaboration) Attach(participant string, agent *Agent) error {
	if agent == nil || agent.c == nil {
		return errors.New("agent is required")
	}
	if err := (Correlation{CollaborationID: h.id, WorkID: "attachment", Participant: participant}).validate(); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.accepting {
		return ErrClosed
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if _, ok := h.leases[participant]; ok {
		return ErrAgentLeased
	}
	if len(h.leases) >= h.options.MaxParticipants {
		return ErrWorkLimit
	}
	c := agent.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.lease != nil {
		return ErrAgentLeased
	}
	for _, task := range c.handles {
		select {
		case <-task.done:
		default:
			return ErrAgentBusy
		}
	}
	if !h.toolsReadyLocked(c, participant) {
		return ErrCollaborationTools
	}
	h.membershipRevision++
	life, cancel := context.WithCancel(c.ctx)
	lease := &collaborationLease{agent: agent, stop: make(chan struct{}), handle: h, context: life, cancel: cancel, revision: h.membershipRevision}
	c.lease, c.membership = h, lease
	state := c.collaborationTools
	state.grantRevision++
	state.grantContext, state.grantCancel = context.WithCancel(life)
	h.leases[participant] = lease
	go func() {
		select {
		case <-c.ctx.Done():
			h.externalClose(participant, lease)
		case <-lease.stop:
		}
	}()
	return nil
}

// Detach releases an idle participant's lease without interrupting its native
// conversation. Unfinished admitted work returns ErrAgentBusy before changing
// work or ownership. Wait for normal settlement before retrying. The borrowed
// Agent stays open; earlier explicit cancellation/failure is not repaired.
func (h *Collaboration) Detach(participant string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.leases[participant]; !ok {
		return fmt.Errorf("unknown participant %q", participant)
	}
	for _, w := range h.work {
		if w.row.Participant == participant && w.row.Outcome == nil {
			return ErrAgentBusy
		}
	}
	if h.peerBusyLocked(participant) {
		return ErrAgentBusy
	}
	h.releaseLocked(participant)
	return nil
}
func (h *Collaboration) releaseLocked(participant string) {
	lease := h.leases[participant]
	if lease == nil {
		return
	}
	c := lease.agent.c
	c.mu.Lock()
	if c.lease == h {
		c.lease, c.membership = nil, nil
		c.collaborationTools.grantCancel()
	}
	c.mu.Unlock()
	lease.cancel()
	close(lease.stop)
	delete(h.leases, participant)
	h.membershipRevision++
}
func (h *Collaboration) externalClose(participant string, lease *collaborationLease) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.leases[participant] == lease {
		// External agent closure is already destructive. Cancel affected work
		// and release the stale attachment independently of public Detach.
		for _, w := range h.work {
			if w.row.Participant == participant && w.row.Outcome == nil {
				w.cancel()
			}
		}
		h.releaseLocked(participant)
	}
}
func (h *Collaboration) signal() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}
func (h *Collaboration) stopLocked(err error) {
	h.peerStopLocked()
	for _, lease := range h.leases {
		lease.cancel()
	}
	h.accepting = false
	if h.err == nil {
		h.err = err
	}
	for _, w := range h.work {
		if w.row.Outcome == nil {
			w.cancel()
		}
		if w.routeCancel != nil {
			w.routeCancel()
		}
	}
	h.signal()
}

// Close initiates cancellation and waits for terminal accounting and output
// closure. Repeated/concurrent calls share the same completion. Borrowed agents
// are released, never closed. Use Done to wait with a caller-selected deadline.
func (h *Collaboration) Close() error {
	h.mu.Lock()
	if !h.finished {
		h.stopLocked(nil)
	}
	h.mu.Unlock()
	<-h.done
	return h.Err()
}

func (h *Collaboration) loop(ctx context.Context) {
	work, control := h.options.Work, h.options.Control
	var decisions <-chan PeerDecision
	if h.peers != nil {
		decisions = h.peers.options.Decisions
	}
	for {
		h.mu.Lock()
		if !h.accepting {
			work = nil
		}
		if !h.accepting && h.active == 0 && (h.peers == nil || h.peers.pending == 0) {
			for alias := range h.leases {
				h.releaseLocked(alias)
			}
			h.finished = true
			close(h.admissions)
			close(h.outcomes)
			close(h.events)
			if h.peers != nil {
				close(h.peers.proposals)
				close(h.peers.receipts)
			}
			close(h.done)
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
		select {
		case <-ctx.Done():
			h.mu.Lock()
			h.stopLocked(ctx.Err())
			h.mu.Unlock()
			ctx = context.Background()
		case w, ok := <-work:
			if !ok {
				h.mu.Lock()
				h.accepting = false
				h.mu.Unlock()
				work = nil
			} else {
				h.admit(w)
			}
		case decision, ok := <-decisions:
			h.mu.Lock()
			if !ok {
				h.peerPolicyClosedLocked()
				decisions = nil
			} else {
				h.peerDecisionLocked(decision)
			}
			h.mu.Unlock()
		case command, ok := <-control:
			if !ok {
				control = nil
				continue
			}
			h.mu.Lock()
			if w := h.byID[command.CancelWorkID]; w != nil {
				if w.row.Outcome == nil {
					w.cancel()
				}
				if w.routeCancel != nil {
					w.routeCancel()
				}
			}
			h.mu.Unlock()
		case <-h.wake:
		}
	}
}
func (h *Collaboration) admit(proposal Work) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.accepting {
		return
	}
	if err := h.context.Err(); err != nil {
		h.stopLocked(err)
		return
	}
	if proposal.ID == "" {
		proposal.ID = newID()
	}
	correlation := Correlation{CollaborationID: h.id, WorkID: proposal.ID, Participant: proposal.Assignee}
	receipt := WorkAdmission{Correlation: correlation}
	lease := h.leases[proposal.Assignee]
	err := correlation.validate()
	if err == nil && strings.TrimSpace(proposal.Goal) == "" {
		err = errors.New("work goal cannot be empty")
	}
	if err == nil && lease == nil {
		err = errors.New("work assignee is not attached")
	}
	if err == nil && h.byID[proposal.ID] != nil {
		err = errors.New("duplicate work ID")
	}
	if err == nil && (h.active >= h.options.MaxPending || len(h.work) >= h.options.MaxWork) {
		err = ErrWorkLimit
	}
	if err == nil && (proposal.Limits.Timeout < 0 || proposal.Limits.Timeout > h.options.WorkTimeout) {
		err = errors.New("work timeout exceeds collaboration limit")
	}
	parent := proposal.Context
	if parent == nil {
		parent = context.Background()
	}
	if err == nil {
		err = parent.Err()
	}
	if err != nil {
		receipt.Err = err
	} else {
		timeout := proposal.Limits.Timeout
		if timeout == 0 {
			timeout = h.options.WorkTimeout
		}
		workCtx, cancel := context.WithTimeout(parent, timeout)
		w := &collaborationWork{row: CollaborationWork{Correlation: correlation, Goal: proposal.Goal, AgentID: lease.agent.c.id, State: "admitted"}, cancel: cancel}
		if h.peers != nil {
			deadline, _ := workCtx.Deadline()
			w.routeContext, w.routeCancel = context.WithDeadline(parent, deadline)
		}
		h.work = append(h.work, w)
		h.byID[proposal.ID] = w
		h.active++
		receipt.Admitted = true
		receipt.AgentID = lease.agent.c.id
		go h.execute(workCtx, w, lease)
	}
	select {
	case h.admissions <- receipt:
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}
func (h *Collaboration) emit(e Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.finished {
		return
	}
	e.Data = append([]byte(nil), e.Data...)
	select {
	case h.events <- e:
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}
func (h *Collaboration) execute(ctx context.Context, w *collaborationWork, lease *collaborationLease) {
	// The lease keeps the public owner reachable until final accounting completes.
	defer runtime.KeepAlive(lease.agent)
	task, err := lease.agent.c.submitOwned(ctx, w.row.Goal, nil, MessageOptions{Correlation: w.row.Correlation}, h, h.emit)
	var result Result
	if err == nil {
		select {
		case <-task.done:
		case <-ctx.Done():
			// Expired work still waiting behind another turn can settle now.
			// If already dequeued, retain the actual backend result/accounting.
			lease.agent.c.cancelQueued(task)
		}
		result, err = task.Wait(context.Background())
	}
	h.mu.Lock()
	terminal := WorkOutcome{Correlation: w.row.Correlation, AgentID: w.row.AgentID, State: "completed", Outcome: Outcome{Result: result, Err: err}}
	if err != nil {
		terminal.State = "failed"
	}
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		terminal.State = "cancelled"
		terminal.Outcome.Err = errors.Join(err, ctx.Err())
	}
	w.row.State = terminal.State
	stored := copyWorkOutcome(terminal)
	w.row.Outcome = &stored
	w.cancel()
	if w.routeCancel != nil && w.peerActive == 0 {
		w.routeCancel()
	}
	h.active--
	select {
	case h.outcomes <- copyWorkOutcome(terminal):
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
	h.signal()
	h.mu.Unlock()
}
func copyWorkOutcome(o WorkOutcome) WorkOutcome {
	o.Outcome.Result = copyResult(o.Outcome.Result)
	return o
}
func (h *Collaboration) Snapshot() CollaborationSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	snapshot := CollaborationSnapshot{ID: h.id, Closed: !h.accepting, Done: h.finished, Err: h.err, Peers: h.peerSnapshotLocked()}
	for alias, lease := range h.leases {
		snapshot.Participants = append(snapshot.Participants, CollaborationParticipant{Participant: alias, AgentID: lease.agent.c.id})
	}
	sort.Slice(snapshot.Participants, func(i, j int) bool {
		return snapshot.Participants[i].Participant < snapshot.Participants[j].Participant
	})
	for _, w := range h.work {
		row := w.row
		if row.Outcome != nil {
			outcome := copyWorkOutcome(*row.Outcome)
			row.Outcome = &outcome
		}
		snapshot.Work = append(snapshot.Work, row)
	}
	return snapshot
}
