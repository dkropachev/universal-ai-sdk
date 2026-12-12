package agents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	ErrPeerDecision     = typed(ErrOwnershipConflict, "peer decision is invalid or stale")
	ErrPeerConflict     = typed(ErrOwnershipConflict, "peer retry key conflicts with an earlier request")
	ErrPeerPolicyClosed = typed(ErrUnavailable, "peer decision input is closed")
)

// PeerOptions enables bounded, host-reviewed peer routing. Zero bounds default
// to 32 pending proposals, 128 lifetime proposals, 128 pending deliveries,
// 32 recipients, 16 KiB content, 1024 decisions, 32 proposal outputs and 128
// receipt outputs. Timeout defaults to one minute and cannot extend WorkTimeout.
// Peer keys, work IDs, aliases and group names use at most 256 UTF-8 bytes.
// Decisions belongs to the caller. A nil input never approves; a closed input
// rejects pending proposals. Neither channel sends nor tool receipts mean approval.
type PeerOptions struct {
	Decisions                                                        <-chan PeerDecision
	MaxPending, MaxProposals, MaxDeliveries, MaxRecipients           int
	MaxContentBytes, MaxDecisions, ProposalCapacity, ReceiptCapacity int
	Timeout                                                          time.Duration
}

// PeerRevision identifies the exact approved room view. Grants is an opaque
// SDK fingerprint; callers copy the whole value from a fresh snapshot. Zero is
// not a wildcard. Membership and group changes invalidate delayed decisions.
type PeerRevision struct {
	Membership, Groups uint64
	Grants             string
}

type PeerGroup struct {
	Name         string
	Participants []string
}

// PeerProposal is immutable SDK-stamped attribution and the requested payload.
// Candidates are frozen at proposal admission. A redirect explicitly chooses a
// different current recipient set; a group is never expanded again implicitly.
type PeerProposal struct {
	Correlation
	ProposalID, Key, AgentID, TaskID  string
	MembershipRevision, GrantRevision uint64
	Recipients                        []string
	Group, Content                    string
	Candidates                        []CollaborationParticipant
	Revision                          PeerRevision
	CreatedAt, Deadline               time.Time
}

// PeerDecision is a host-only routing instruction. Kind is approve, reject, or
// redirect. Approve requires exactly the proposal's candidate aliases and no
// replacement Content. Redirect supplies exact recipients and nonempty Content.
// ID is an idempotency key; an identical retry returns its original result.
// Revision must match the current Snapshot().Peers.Revision. Reason is bounded
// to MaxContentBytes. Decisions never set authoritative work status.
type PeerDecision struct {
	ID, ProposalID, WorkID, Kind string
	Revision                     PeerRevision
	Recipients                   []string
	Content, Reason              string
}

type PeerDecisionResult struct {
	Decision PeerDecision
	Applied  bool
	Err      error
}

// PeerDelivery records one approved immutable recipient instance. Mode is tool
// or turn. Tool delivery means the peer tool returned the payload, not that a
// model understood it. Turn results retain partial output and actual accounting.
type PeerDelivery struct {
	Correlation
	ID, ProposalID, AgentID, Sender, SenderAgentID, SenderTaskID string
	Content, State, Mode, TaskID                                 string
	Outcome                                                      Outcome
}

type PeerReceipt struct {
	ProposalID, WorkID, State string
	Err                       error
}
type PeerToolResult struct {
	Receipt    *PeerReceipt
	Deliveries []PeerDelivery
}
type PeerRoutingRecord struct {
	Proposal        PeerProposal
	State           string
	Decisions       []PeerDecisionResult
	ApprovedContent string
	Deliveries      []PeerDelivery
	Err             error
}
type PeerSnapshot struct {
	Revision  PeerRevision
	Groups    []PeerGroup
	Routes    []PeerRoutingRecord
	Decisions []PeerDecisionResult
}

type peerRoute struct {
	row        PeerRoutingRecord
	source     *collaborationLease
	work       *collaborationWork
	context    context.Context
	cancel     context.CancelFunc
	stopGrant  func() bool
	remaining  int
	terminal   bool
	deliveries []*peerDelivery
}
type peerDelivery struct {
	row      PeerDelivery
	lease    *collaborationLease
	boundary *TaskHandle
	claimed  chan struct{}
	terminal bool
}
type collaborationPeers struct {
	options               PeerOptions
	proposals             chan PeerProposal
	receipts              chan PeerReceipt
	groups                map[string][]string
	groupRevision         uint64
	routes                []*peerRoute
	byID                  map[string]*peerRoute
	byKey                 map[string]*peerRoute
	decisions             []PeerDecisionResult
	byDecision            map[string]PeerDecisionResult
	pending, deliveries   int
	policyClosed, stopped bool
}

func newCollaborationPeers(options *PeerOptions, workTimeout time.Duration) (*collaborationPeers, error) {
	if options == nil {
		return nil, nil
	}
	o := *options
	fields := []*int{&o.MaxPending, &o.MaxProposals, &o.MaxDeliveries, &o.MaxRecipients, &o.MaxContentBytes, &o.MaxDecisions, &o.ProposalCapacity, &o.ReceiptCapacity}
	defaults := []int{32, 128, 128, 32, 16 << 10, 1024, 32, 128}
	for i, p := range fields {
		if *p < 0 {
			return nil, errors.New("peer capacities cannot be negative")
		}
		if *p == 0 {
			*p = defaults[i]
		}
	}
	if o.Timeout < 0 {
		return nil, errors.New("peer timeout cannot be negative")
	}
	if o.Timeout == 0 {
		o.Timeout = time.Minute
		if o.Timeout > workTimeout {
			o.Timeout = workTimeout
		}
	}
	if o.Timeout > workTimeout {
		return nil, errors.New("peer timeout exceeds work timeout")
	}
	return &collaborationPeers{options: o, proposals: make(chan PeerProposal, o.ProposalCapacity), receipts: make(chan PeerReceipt, o.ReceiptCapacity), groups: make(map[string][]string), byID: make(map[string]*peerRoute), byKey: make(map[string]*peerRoute), byDecision: make(map[string]PeerDecisionResult)}, nil
}

// CollaborationPeerOperation prepares the fixed peer operation before Start.
// Input action is propose (key, content, recipients OR group) or receive. Identity
// and work come exclusively from C1's trusted Backend context. Bundled native
// external HTTP calls reject through ErrCollaborationOrigin. The operation never
// waits for host decisions, another model, or a native execution permit.
func CollaborationPeerOperation() CollaborationOperation {
	stringType := map[string]any{"type": "string", "minLength": 1}
	return CollaborationOperation{Name: "peer", Description: "Propose host-reviewed peer delivery or receive approved messages for the current work. Returns immediately; proposals do not grant approval.", InputSchema: map[string]any{
		"type": "object", "properties": map[string]any{"action": map[string]any{"type": "string", "enum": []string{"propose", "receive"}}, "key": stringType, "content": stringType, "recipients": map[string]any{"type": "array", "minItems": 1, "uniqueItems": true, "items": stringType}, "group": stringType}, "required": []string{"action"}, "additionalProperties": false,
	}, Execute: func(ctx context.Context, inv CollaborationInvocation, input json.RawMessage) (any, error) {
		stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
		if !ok || stamp.membership == nil || stamp.controller == nil {
			return nil, ErrCollaborationTools
		}
		var args struct {
			Action, Key, Content, Group string
			Recipients                  []string
		}
		if err := json.Unmarshal(input, &args); err != nil {
			return nil, &toolInputError{"invalid peer input"}
		}
		h := stamp.membership.handle
		h.mu.Lock()
		defer h.mu.Unlock()
		if err := h.peerInvocationLocked(ctx, inv, stamp); err != nil {
			return nil, err
		}
		if args.Action == "receive" {
			if args.Key != "" || args.Content != "" || args.Group != "" || len(args.Recipients) != 0 {
				return nil, &toolInputError{"receive accepts only action"}
			}
			return PeerToolResult{Deliveries: h.peerInboxLocked(inv)}, nil
		}
		if args.Action != "propose" {
			return nil, &toolInputError{"unknown peer action"}
		}
		receipt, err := h.peerProposeLocked(inv, stamp, args.Key, args.Content, args.Group, args.Recipients)
		if err != nil {
			return nil, err
		}
		return PeerToolResult{Receipt: &receipt, Deliveries: h.peerInboxLocked(inv)}, nil
	}}
}

func (h *Collaboration) PeerProposals() <-chan PeerProposal {
	if h.peers == nil {
		return nil
	}
	return h.peers.proposals
}
func (h *Collaboration) PeerReceipts() <-chan PeerReceipt {
	if h.peers == nil {
		return nil
	}
	return h.peers.receipts
}

func peerName(s string) bool {
	return len(s) > 0 && len(s) <= 256 && utf8.ValidString(s) && strings.TrimSpace(s) != ""
}
func peerAliases(values []string, limit int) ([]string, error) {
	if len(values) == 0 || len(values) > limit {
		return nil, &toolInputError{"invalid peer recipient count"}
	}
	out := append([]string(nil), values...)
	sort.Strings(out)
	for i, v := range out {
		if !peerName(v) || (i > 0 && out[i-1] == v) {
			return nil, &toolInputError{"invalid or duplicate peer recipient"}
		}
	}
	return out, nil
}

// SetPeerGroup explicitly updates host-owned group membership. It does not
// grant routing approval. Every successful update invalidates earlier revisions.
// Empty members remove the group. Membership must reference attached aliases.
func (h *Collaboration) SetPeerGroup(name string, members ...string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.peers
	if p == nil {
		return errors.New("peer routing is disabled")
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if !h.accepting || p.stopped {
		return ErrClosed
	}
	if !peerName(name) {
		return errors.New("invalid peer group name")
	}
	var aliases []string
	var err error
	if len(members) > 0 {
		aliases, err = peerAliases(members, p.options.MaxRecipients)
		if err != nil {
			return err
		}
	}
	for _, alias := range aliases {
		if h.leases[alias] == nil {
			return ErrCollaborationTools
		}
	}
	if len(p.groups) >= h.options.MaxParticipants && p.groups[name] == nil && len(aliases) > 0 {
		return ErrWorkLimit
	}
	if p.groupRevision == math.MaxUint64 {
		h.stopLocked(ErrPeerDecision)
		return ErrPeerDecision
	}
	p.groupRevision++
	if len(aliases) == 0 {
		delete(p.groups, name)
	} else {
		p.groups[name] = aliases
	}
	return nil
}

// h.mu precedes all controller locks. Including the complete grant epochs means
// direct C1 SetToolGrants cannot accidentally leave old routing permits valid.
func (h *Collaboration) peerRevisionLocked() PeerRevision {
	p := h.peers
	revision := PeerRevision{Membership: h.membershipRevision, Groups: p.groupRevision}
	aliases := make([]string, 0, len(h.leases))
	for alias := range h.leases {
		aliases = append(aliases, alias)
	}
	sort.Strings(aliases)
	hash := sha256.New()
	for _, alias := range aliases {
		lease := h.leases[alias]
		c := lease.agent.c
		c.mu.Lock()
		grant := c.collaborationTools.grantRevision
		c.mu.Unlock()
		fmt.Fprintf(hash, "%d:%s:%s:%d:%d;", len(alias), alias, c.id, lease.revision, grant)
	}
	revision.Grants = hex.EncodeToString(hash.Sum(nil))
	return revision
}
func (h *Collaboration) peerInvocationLocked(ctx context.Context, inv CollaborationInvocation, stamp collaborationExecution) error {
	if h.peers == nil {
		return errors.New("peer routing is disabled")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if h.finished || h.peers.stopped {
		return ErrClosed
	}
	c := stamp.controller
	c.mu.Lock()
	defer c.mu.Unlock()
	lease := stamp.membership
	state := c.collaborationTools
	if c.closed || c.running == nil || c.running.id != inv.TaskID || c.running.ctx.Err() != nil || c.membership != lease || h.leases[inv.Participant] != lease || lease.context.Err() != nil || state == nil || !state.grants["peer"] || state.grantRevision != inv.GrantRevision || lease.revision != inv.MembershipRevision || c.id != inv.AgentID || stamp.correlation != inv.Correlation || inv.CollaborationID != h.id {
		return ErrCollaborationTools
	}
	if len(inv.WorkID) > 256 || !peerName(inv.Participant) {
		return &toolInputError{"peer correlation labels exceed the 256-byte limit"}
	}
	w := h.byID[inv.WorkID]
	if w == nil || w.routeContext == nil || w.routeContext.Err() != nil {
		return ErrCollaborationTools
	}
	return nil
}
func (h *Collaboration) peerProposeLocked(inv CollaborationInvocation, stamp collaborationExecution, key, content, group string, recipients []string) (PeerReceipt, error) {
	p := h.peers
	if len(recipients) > p.options.MaxRecipients || !peerName(key) || !utf8.ValidString(content) || strings.TrimSpace(content) == "" || len(content) > p.options.MaxContentBytes || (group != "" && !peerName(group)) || (group == "") == (len(recipients) == 0) {
		return PeerReceipt{}, &toolInputError{"peer proposal requires bounded key/content and recipients or group"}
	}
	keyBytes, _ := json.Marshal([]string{inv.WorkID, inv.Participant, inv.AgentID, key})
	dedup := string(keyBytes)
	if old := p.byKey[dedup]; old != nil {
		requestRecipients := append([]string(nil), recipients...)
		sort.Strings(requestRecipients)
		if old.row.Proposal.Content != content || old.row.Proposal.Group != group || !reflect.DeepEqual(old.row.Proposal.Recipients, requestRecipients) {
			return PeerReceipt{}, ErrPeerConflict
		}
		return PeerReceipt{ProposalID: old.row.Proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}, nil
	}
	aliases := recipients
	var err error
	if group != "" {
		aliases = p.groups[group]
		if len(aliases) == 0 {
			return PeerReceipt{}, &toolInputError{"unknown or empty peer group"}
		}
	}
	aliases, err = peerAliases(aliases, p.options.MaxRecipients)
	if err != nil {
		return PeerReceipt{}, err
	}
	if p.policyClosed {
		return PeerReceipt{}, ErrPeerPolicyClosed
	}
	if len(p.routes) >= p.options.MaxProposals || p.pending >= p.options.MaxPending {
		h.stopLocked(ErrCollaborationOverflow)
		return PeerReceipt{}, ErrCollaborationOverflow
	}
	candidates := make([]CollaborationParticipant, 0, len(aliases))
	for _, alias := range aliases {
		lease := h.leases[alias]
		if lease == nil || lease.context.Err() != nil {
			return PeerReceipt{}, ErrCollaborationTools
		}
		candidates = append(candidates, CollaborationParticipant{Participant: alias, AgentID: lease.agent.c.id})
	}
	w := h.byID[inv.WorkID]
	routeCtx, cancel := context.WithTimeout(w.routeContext, p.options.Timeout)
	deadline, _ := routeCtx.Deadline()
	requested := append([]string(nil), recipients...)
	sort.Strings(requested)
	proposal := PeerProposal{Correlation: inv.Correlation, ProposalID: newID(), Key: key, AgentID: inv.AgentID, TaskID: inv.TaskID, MembershipRevision: inv.MembershipRevision, GrantRevision: inv.GrantRevision, Recipients: requested, Group: group, Content: content, Candidates: candidates, Revision: h.peerRevisionLocked(), CreatedAt: time.Now().UTC(), Deadline: deadline.UTC()}
	route := &peerRoute{row: PeerRoutingRecord{Proposal: proposal, State: "pending"}, source: stamp.membership, work: w, context: routeCtx, cancel: cancel}
	c := stamp.controller
	c.mu.Lock()
	route.stopGrant = context.AfterFunc(c.collaborationTools.grantContext, cancel)
	c.mu.Unlock()
	p.routes = append(p.routes, route)
	p.byID[proposal.ProposalID] = route
	p.byKey[dedup] = route
	p.pending++
	w.peerActive++
	var outputErr error
	select {
	case p.proposals <- copyPeerProposal(proposal):
	default:
		h.stopLocked(ErrCollaborationOverflow)
		outputErr = ErrCollaborationOverflow
	}
	go h.peerWatch(route)
	return PeerReceipt{ProposalID: proposal.ProposalID, WorkID: inv.WorkID, State: "proposed"}, outputErr
}
func (h *Collaboration) peerWatch(route *peerRoute) {
	<-route.context.Done()
	h.mu.Lock()
	defer h.mu.Unlock()
	if !route.terminal && route.remaining == 0 {
		h.peerFinishLocked(route, "cancelled", route.context.Err())
	}
}
func (h *Collaboration) peerFinishLocked(route *peerRoute, state string, err error) {
	if route.terminal {
		return
	}
	route.terminal = true
	route.row.State = state
	route.row.Err = err
	h.peers.pending--
	route.work.peerActive--
	route.stopGrant()
	route.cancel()
	if route.work.row.Outcome != nil && route.work.peerActive == 0 {
		route.work.routeCancel()
	}
	h.peerReceiptLocked(PeerReceipt{ProposalID: route.row.Proposal.ProposalID, WorkID: route.row.Proposal.WorkID, State: state, Err: err})
	h.signal()
}
func (h *Collaboration) peerReceiptLocked(receipt PeerReceipt) {
	select {
	case h.peers.receipts <- receipt:
	default:
		h.stopLocked(ErrCollaborationOverflow)
	}
}

func copyPeerProposal(p PeerProposal) PeerProposal {
	p.Recipients = append([]string(nil), p.Recipients...)
	p.Candidates = append([]CollaborationParticipant(nil), p.Candidates...)
	return p
}
func copyPeerDecision(d PeerDecision) PeerDecision {
	d.Recipients = append([]string(nil), d.Recipients...)
	return d
}
func copyPeerDecisionResult(r PeerDecisionResult) PeerDecisionResult {
	r.Decision = copyPeerDecision(r.Decision)
	return r
}
func copyPeerDelivery(d PeerDelivery) PeerDelivery {
	d.Outcome.Result = copyResult(d.Outcome.Result)
	return d
}

func (h *Collaboration) peerDecisionLocked(input PeerDecision) {
	p := h.peers
	// Reject oversized host input before retaining or copying it. Existing
	// accepted routes still have complete recoverable terminal history.
	if len(input.ID) > 256 || len(input.ProposalID) > 256 || len(input.WorkID) > 256 || len(input.Kind) > 16 || len(input.Revision.Grants) > 64 || len(input.Content) > p.options.MaxContentBytes || len(input.Reason) > p.options.MaxContentBytes || len(input.Recipients) > p.options.MaxRecipients {
		h.stopLocked(ErrCollaborationOverflow)
		return
	}
	for _, alias := range input.Recipients {
		if len(alias) > 256 {
			h.stopLocked(ErrCollaborationOverflow)
			return
		}
	}
	decision := copyPeerDecision(input)
	old, duplicate := p.byDecision[decision.ID]
	if duplicate && reflect.DeepEqual(old.Decision, decision) {
		return
	}
	if len(p.decisions) >= p.options.MaxDecisions {
		h.stopLocked(ErrCollaborationOverflow)
		return
	}
	result := PeerDecisionResult{Decision: decision}
	route := p.byID[decision.ProposalID]
	if duplicate {
		result.Err = ErrPeerConflict
	} else {
		result.Err = h.peerCommitLocked(route, decision)
	}
	result.Applied = result.Err == nil
	p.decisions = append(p.decisions, copyPeerDecisionResult(result))
	if peerName(decision.ID) && !duplicate {
		p.byDecision[decision.ID] = copyPeerDecisionResult(result)
	}
	if route != nil {
		route.row.Decisions = append(route.row.Decisions, copyPeerDecisionResult(result))
	}
	if result.Err != nil {
		h.peerReceiptLocked(PeerReceipt{ProposalID: decision.ProposalID, WorkID: decision.WorkID, State: "decision_rejected", Err: result.Err})
	}
}

// peerCommitLocked is the single revision-checked host transaction seam. All
// validation and capacity reservation precede any routing effect. C3 can stage
// richer state effects here; dispatch only observes fully committed intents.
func (h *Collaboration) peerCommitLocked(route *peerRoute, d PeerDecision) error {
	p := h.peers
	if !peerName(d.ID) || route == nil || route.terminal || route.row.State != "pending" || d.WorkID != route.row.Proposal.WorkID || p.stopped || p.policyClosed {
		return ErrPeerDecision
	}
	if !utf8.ValidString(d.Reason) || len(d.Reason) > p.options.MaxContentBytes || !utf8.ValidString(d.Content) || len(d.Content) > p.options.MaxContentBytes {
		return ErrPeerDecision
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if err := route.context.Err(); err != nil {
		return err
	}
	if !time.Now().Before(route.row.Proposal.Deadline) {
		return context.DeadlineExceeded
	}
	if d.Revision != h.peerRevisionLocked() {
		return ErrPeerDecision
	}
	proposal := route.row.Proposal
	c := route.source.agent.c
	c.mu.Lock()
	state := c.collaborationTools
	valid := h.leases[proposal.Participant] == route.source && c.membership == route.source && !c.closed && route.source.context.Err() == nil && state.grantRevision == proposal.GrantRevision && state.grants["peer"]
	c.mu.Unlock()
	if !valid {
		return ErrCollaborationTools
	}
	if d.Kind == "reject" {
		if len(d.Recipients) != 0 || d.Content != "" {
			return ErrPeerDecision
		}
		h.peerFinishLocked(route, "rejected", nil)
		return nil
	}
	aliases, err := peerAliases(d.Recipients, p.options.MaxRecipients)
	if err != nil {
		return ErrPeerDecision
	}
	content := proposal.Content
	switch d.Kind {
	case "approve":
		expected := make([]string, len(proposal.Candidates))
		for i, candidate := range proposal.Candidates {
			expected[i] = candidate.Participant
		}
		if d.Content != "" || !reflect.DeepEqual(aliases, expected) {
			return ErrPeerDecision
		}
		if proposal.Group != "" && !reflect.DeepEqual(p.groups[proposal.Group], expected) {
			return ErrPeerDecision
		}
	case "redirect":
		if strings.TrimSpace(d.Content) == "" {
			return ErrPeerDecision
		}
		content = d.Content
	default:
		return ErrPeerDecision
	}
	leases := make([]*collaborationLease, len(aliases))
	for i, alias := range aliases {
		lease := h.leases[alias]
		if lease == nil || lease.context.Err() != nil {
			return ErrCollaborationTools
		}
		target := lease.agent.c
		target.mu.Lock()
		valid := !target.closed && target.membership == lease
		target.mu.Unlock()
		if !valid {
			return ErrCollaborationTools
		}
		if d.Kind == "approve" && proposal.Candidates[i].AgentID != target.id {
			return ErrPeerDecision
		}
		leases[i] = lease
	}
	if len(leases) > p.options.MaxDeliveries-p.deliveries {
		h.stopLocked(ErrCollaborationOverflow)
		return ErrCollaborationOverflow
	}
	route.row.State = "approved"
	route.row.ApprovedContent = content
	route.remaining = len(leases)
	p.deliveries += len(leases)
	for i, lease := range leases {
		delivery := &peerDelivery{lease: lease, claimed: make(chan struct{}), row: PeerDelivery{Correlation: Correlation{CollaborationID: h.id, WorkID: proposal.WorkID, Participant: aliases[i]}, ID: newID(), ProposalID: proposal.ProposalID, AgentID: lease.agent.c.id, Sender: proposal.Participant, SenderAgentID: proposal.AgentID, SenderTaskID: proposal.TaskID, Content: content, State: "approved"}}
		route.deliveries = append(route.deliveries, delivery)
		go h.peerDeliver(route, delivery)
	}
	h.peerReceiptLocked(PeerReceipt{ProposalID: proposal.ProposalID, WorkID: proposal.WorkID, State: "approved"})
	return nil
}

func (h *Collaboration) peerInboxLocked(inv CollaborationInvocation) []PeerDelivery {
	var out []PeerDelivery
	for _, route := range h.peers.routes {
		if route.terminal || route.context.Err() != nil {
			continue
		}
		for _, delivery := range route.deliveries {
			if delivery.terminal || delivery.row.State != "waiting" || delivery.row.Participant != inv.Participant || delivery.row.AgentID != inv.AgentID || delivery.row.WorkID != inv.WorkID {
				continue
			}
			c := delivery.lease.agent.c
			c.mu.Lock()
			same := c.running != nil && c.running.handle == delivery.boundary && c.running.id == inv.TaskID
			c.mu.Unlock()
			if !same {
				continue
			}
			delivery.row.Mode = "tool"
			delivery.row.TaskID = inv.TaskID
			h.peerSettleDeliveryLocked(route, delivery, Outcome{}, nil, "delivered")
			close(delivery.claimed)
			out = append(out, copyPeerDelivery(delivery.row))
		}
	}
	return out
}

func (h *Collaboration) peerDeliver(route *peerRoute, delivery *peerDelivery) {
	defer runtime.KeepAlive(delivery.lease.agent)
	h.mu.Lock()
	if route.context.Err() != nil || delivery.lease.context.Err() != nil {
		err := errors.Join(route.context.Err(), delivery.lease.context.Err())
		h.peerSettleDeliveryLocked(route, delivery, Outcome{}, err, "cancelled")
		h.mu.Unlock()
		return
	}
	c := delivery.lease.agent.c
	c.mu.Lock()
	if c.running != nil && c.running.correlation.WorkID == delivery.row.WorkID && c.running.ctx.Err() == nil {
		delivery.boundary = c.running.handle
		delivery.row.State = "waiting"
	}
	c.mu.Unlock()
	boundary := delivery.boundary
	h.mu.Unlock()
	if boundary != nil {
		select {
		case <-delivery.claimed:
		case <-boundary.done:
		case <-route.context.Done():
		case <-delivery.lease.context.Done():
		}
	}
	h.mu.Lock()
	if delivery.terminal {
		h.mu.Unlock()
		return
	}
	if err := errors.Join(route.context.Err(), delivery.lease.context.Err()); err != nil {
		h.peerSettleDeliveryLocked(route, delivery, Outcome{}, err, "cancelled")
		h.mu.Unlock()
		return
	}
	// This claim wins over all later peer-inbox reads, even while submission waits
	// for a synchronous acceptance callback. No SDK lock encloses submitOwned.
	delivery.row.State = "dispatching"
	delivery.row.Mode = "turn"
	payload := copyPeerDelivery(delivery.row)
	h.mu.Unlock()
	encoded, _ := json.Marshal(payload)
	task, err := c.submitOwned(route.context, string(encoded), nil, MessageOptions{Correlation: payload.Correlation}, h, func(e Event) { h.peerEmit(delivery, e) })
	var result Result
	if err == nil {
		select {
		case <-task.done:
		case <-route.context.Done():
			c.cancelQueued(task)
		case <-delivery.lease.context.Done():
			c.cancelQueued(task)
		}
		result, err = task.Wait(context.Background())
	}
	h.mu.Lock()
	delivery.row.TaskID = result.TaskID
	if errors.Is(err, ErrBackpressure) {
		h.stopLocked(ErrCollaborationOverflow)
	}
	state := "completed"
	if err != nil {
		state = "failed"
	}
	if route.context.Err() != nil || delivery.lease.context.Err() != nil {
		state = "cancelled"
		err = errors.Join(err, route.context.Err(), delivery.lease.context.Err())
	}
	h.peerSettleDeliveryLocked(route, delivery, Outcome{Result: result, Err: err}, err, state)
	h.mu.Unlock()
}
func (h *Collaboration) peerSettleDeliveryLocked(route *peerRoute, delivery *peerDelivery, outcome Outcome, err error, state string) {
	if delivery.terminal {
		return
	}
	delivery.terminal = true
	delivery.row.State = state
	delivery.row.Outcome = outcome
	delivery.row.Outcome.Err = err
	route.remaining--
	h.peers.deliveries--
	if route.remaining == 0 {
		var failure error
		for _, d := range route.deliveries {
			failure = errors.Join(failure, d.row.Outcome.Err)
		}
		terminal := "completed"
		if failure != nil {
			terminal = "failed"
		}
		if route.context.Err() != nil {
			terminal = "cancelled"
			failure = errors.Join(failure, route.context.Err())
		}
		h.peerFinishLocked(route, terminal, failure)
	}
}
func (h *Collaboration) peerBusyLocked(participant string) bool {
	if h.peers == nil {
		return false
	}
	for _, route := range h.peers.routes {
		if route.terminal {
			continue
		}
		if route.row.Proposal.Participant == participant {
			return true
		}
		for _, d := range route.deliveries {
			if !d.terminal && d.row.Participant == participant {
				return true
			}
		}
	}
	return false
}
func (h *Collaboration) peerStopLocked() {
	if h.peers == nil {
		return
	}
	h.peers.stopped = true
	for _, route := range h.peers.routes {
		if !route.terminal {
			route.cancel()
		}
	}
}
func (h *Collaboration) peerPolicyClosedLocked() {
	h.peers.policyClosed = true
	for _, route := range h.peers.routes {
		if !route.terminal && route.row.State == "pending" {
			h.peerFinishLocked(route, "rejected", ErrPeerPolicyClosed)
		}
	}
}
func (h *Collaboration) peerSnapshotLocked() *PeerSnapshot {
	p := h.peers
	if p == nil {
		return nil
	}
	snapshot := &PeerSnapshot{Revision: h.peerRevisionLocked()}
	for name, aliases := range p.groups {
		snapshot.Groups = append(snapshot.Groups, PeerGroup{Name: name, Participants: append([]string(nil), aliases...)})
	}
	sort.Slice(snapshot.Groups, func(i, j int) bool { return snapshot.Groups[i].Name < snapshot.Groups[j].Name })
	for _, route := range p.routes {
		row := route.row
		row.Proposal = copyPeerProposal(row.Proposal)
		row.Decisions = nil
		row.Deliveries = nil
		for _, result := range route.row.Decisions {
			row.Decisions = append(row.Decisions, copyPeerDecisionResult(result))
		}
		for _, delivery := range route.deliveries {
			row.Deliveries = append(row.Deliveries, copyPeerDelivery(delivery.row))
		}
		snapshot.Routes = append(snapshot.Routes, row)
	}
	for _, result := range p.decisions {
		snapshot.Decisions = append(snapshot.Decisions, copyPeerDecisionResult(result))
	}
	return snapshot
}

// peerEmit captures the controller-stamped task identity at acceptance, before
// Backend.Run can begin. The normal emit path still owns event backpressure.
func (h *Collaboration) peerEmit(delivery *peerDelivery, e Event) {
	h.mu.Lock()
	if e.AgentID == delivery.row.AgentID && e.Correlation == delivery.row.Correlation && e.TaskID != "" {
		delivery.row.TaskID = e.TaskID
		switch e.Type {
		case "task.queued":
			delivery.row.State = "queued"
		case "task.started":
			delivery.row.State = "running"
		}
	}
	h.mu.Unlock()
	h.emit(e)
}

// peerOwnsEventLocked supplies exact recipient-turn attribution to an optional
// lifetime observer. The caller holds h.mu. A work ID or current instance alone
// never proves ownership; the SDK-recorded task and original lease must match.
func (h *Collaboration) peerOwnsEventLocked(c *controller, e Event) bool {
	if h.peers == nil || e.TaskID == "" || e.AgentID != c.id || e.CollaborationID != h.id || h.byID[e.WorkID] == nil {
		return false
	}
	for _, route := range h.peers.routes {
		for _, d := range route.deliveries {
			if d.row.TaskID == e.TaskID && d.row.AgentID == e.AgentID && d.row.Correlation == e.Correlation && d.lease.agent.c == c && h.leases[e.Participant] == d.lease {
				return true
			}
		}
	}
	return false
}
