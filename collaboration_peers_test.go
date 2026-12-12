package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"testing"
	"time"
)

type peerFixture struct {
	h         *Collaboration
	team      *Orchestrator
	agents    []*Agent
	work      chan Work
	control   chan CollaborationControl
	decisions chan PeerDecision
	sessions  chan collaborationToolSession
	cancel    context.CancelFunc
}

func newPeerFixture(t *testing.T, concurrency int, adjust func(*PeerOptions), prebound bool) *peerFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	f := &peerFixture{work: make(chan Work, 8), control: make(chan CollaborationControl, 8), decisions: make(chan PeerDecision, 8), sessions: make(chan collaborationToolSession, 16), cancel: cancel}
	po := PeerOptions{Decisions: f.decisions, Timeout: 5 * time.Second}
	if adjust != nil {
		adjust(&po)
	}
	var err error
	f.h, err = NewCollaboration(ctx, CollaborationOptions{Work: f.work, Control: f.control, WorkTimeout: 8 * time.Second, EventCapacity: 1024, OutcomeCapacity: 32, Peers: &po})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	configs := make(map[string]AgentConfig)
	bridge := mustBridge(t, CollaborationPeerOperation())
	for _, alias := range []string{"a", "b", "c"} {
		tools := []Tool{bridge.Tool()}
		if prebound {
			tools, err = f.h.Tools(alias, CollaborationPeerOperation())
			if err != nil {
				t.Fatal(err)
			}
		}
		name := alias
		if !prebound {
			name = "same"
		}
		configs[name] = AgentConfig{Provider: Codex, Tools: tools}
	}
	f.team, err = New(Options{Backend: toolSessionBackend(f.sessions), Concurrency: concurrency, Agents: configs, Prices: testPrices()})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { _ = f.h.Close(); _ = f.team.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("peer cleanup timed out")
		}
		runtime.KeepAlive(f.agents)
	})
	for _, alias := range []string{"a", "b", "c"} {
		name := alias
		if !prebound {
			name = "same"
		}
		agent, err := f.team.Start(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		f.agents = append(f.agents, agent)
		if !prebound {
			if err := bridge.Bind(f.h, alias, agent); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.h.Attach(alias, agent); err != nil {
			t.Fatal(err)
		}
	}
	return f
}
func (f *peerFixture) start(t *testing.T, id, alias string) collaborationToolSession {
	t.Helper()
	f.work <- Work{ID: id, Goal: "source", Assignee: alias}
	if a := collabReceive(t, f.h.Admissions()); !a.Admitted {
		t.Fatal(a)
	}
	return collabReceive(t, f.sessions)
}
func peerCall(t *testing.T, s collaborationToolSession, input any) (PeerToolResult, error) {
	t.Helper()
	raw, _ := json.Marshal(input)
	tool := s.request.Agent.Tools[0]
	if tool.Name == "collaboration" {
		raw, _ = json.Marshal(map[string]any{"operation": "peer", "input": input})
	}
	out, err := tool.Execute(s.ctx, raw)
	if err != nil {
		return PeerToolResult{}, err
	}
	result, ok := out.(PeerToolResult)
	if !ok {
		t.Fatalf("unexpected peer result %T", out)
	}
	return result, nil
}
func peerPropose(t *testing.T, s collaborationToolSession, key string, targets ...string) PeerToolResult {
	t.Helper()
	result, err := peerCall(t, s, map[string]any{"action": "propose", "key": key, "content": "payload " + key, "recipients": targets})
	if err != nil {
		t.Fatal(err)
	}
	return result
}
func peerDecisionFor(p PeerProposal, id, kind string) PeerDecision {
	aliases := make([]string, len(p.Candidates))
	for i, c := range p.Candidates {
		aliases[i] = c.Participant
	}
	return PeerDecision{ID: id, ProposalID: p.ProposalID, WorkID: p.WorkID, Kind: kind, Revision: p.Revision, Recipients: aliases}
}
func peerRouteSnapshot(t *testing.T, h *Collaboration, id string, terminal bool) PeerRoutingRecord {
	t.Helper()
	var result PeerRoutingRecord
	collabEventually(t, func() bool {
		for _, r := range h.Snapshot().Peers.Routes {
			if r.Proposal.ProposalID == id {
				result = r
				return !terminal || r.State == "completed" || r.State == "failed" || r.State == "cancelled" || r.State == "rejected"
			}
		}
		return false
	})
	return result
}
func finishPeerSession(s collaborationToolSession) { close(s.finish) }

func TestPeerDirectedAndGroupExactApproval(t *testing.T) {
	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			f := newPeerFixture(t, 3, nil, prebound)
			if err := f.h.SetPeerGroup("reviewers", "b", "c"); err != nil {
				t.Fatal(err)
			}
			source := f.start(t, "work", "a")
			got, err := peerCall(t, source, map[string]any{"action": "propose", "key": "group", "group": "reviewers", "content": "approved bytes"})
			if err != nil {
				t.Fatal(err)
			}
			p := collabReceive(t, f.h.PeerProposals())
			if p.ProposalID != got.Receipt.ProposalID || p.WorkID != "work" || p.AgentID != source.request.AgentID || p.Participant != "a" {
				t.Fatal(p, got)
			}
			select {
			case s := <-f.sessions:
				t.Fatal("unapproved native delivery", s.request)
			default:
			}
			// Proposal receipt does not hold a native slot or depend on source completion.
			finishPeerSession(source)
			original := collabReceive(t, f.h.Outcomes())
			if original.WorkID != "work" || original.Outcome.Err != nil {
				t.Fatal(original)
			}
			f.decisions <- peerDecisionFor(p, "approve", "approve")
			first, second := collabReceive(t, f.sessions), collabReceive(t, f.sessions)
			if first.request.AgentID == second.request.AgentID {
				t.Fatal("recipient instances collapsed")
			}
			for _, s := range []collaborationToolSession{first, second} {
				var d PeerDelivery
				if err := json.Unmarshal([]byte(s.request.Prompt), &d); err != nil {
					t.Fatal(err)
				}
				if d.Content != "approved bytes" || d.Sender != "a" || d.SenderAgentID != source.request.AgentID || d.WorkID != "work" || s.request.Correlation != d.Correlation {
					t.Fatal(d, s.request)
				}
				finishPeerSession(s)
			}
			row := peerRouteSnapshot(t, f.h, p.ProposalID, true)
			if row.State != "completed" || len(row.Deliveries) != 2 || len(row.Decisions) != 1 || !row.Decisions[0].Applied {
				t.Fatal(row)
			}
			for _, d := range row.Deliveries {
				if d.Outcome.Err != nil || d.Mode != "turn" || d.TaskID == "" || d.Outcome.Result.Cost.EstimatedUSD == nil {
					t.Fatal(d)
				}
			}
			// Independent snapshots cannot mutate the audit trail.
			snapshot := f.h.Snapshot()
			snapshot.Peers.Routes[0].Proposal.Candidates[0].AgentID = "forged"
			snapshot.Peers.Routes[0].Deliveries[0].Content = "forged"
			snapshot.Peers.Groups[0].Participants[0] = "forged"
			again := f.h.Snapshot()
			if again.Peers.Routes[0].Deliveries[0].Content != "approved bytes" || again.Peers.Groups[0].Participants[0] != "b" {
				t.Fatal(again)
			}
			if err := f.h.Detach("b"); err != nil {
				t.Fatal(err)
			}
			task, err := f.agents[1].Message(context.Background(), "after detach")
			if err != nil {
				t.Fatal(err)
			}
			s := collabReceive(t, f.sessions)
			finishPeerSession(s)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if _, err := task.Wait(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPeerConcurrencyOneImmediateAndDuplicateReceipts(t *testing.T) {
	f := newPeerFixture(t, 1, nil, false)
	s := f.start(t, "one", "a")
	first := peerPropose(t, s, "retry", "b")
	again := peerPropose(t, s, "retry", "b")
	if !reflect.DeepEqual(first, again) {
		t.Fatal(first, again)
	}
	if _, err := peerCall(t, s, map[string]any{"action": "propose", "key": "retry", "content": "different", "recipients": []string{"b"}}); !errors.Is(err, ErrPeerConflict) {
		t.Fatal(err)
	}
	p := collabReceive(t, f.h.PeerProposals())
	d := peerDecisionFor(p, "approve", "approve")
	f.decisions <- d
	collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 1 })
	select {
	case s := <-f.sessions:
		t.Fatal("delivery acquired source's only slot", s.request)
	default:
	}
	// An identical decision retry cannot create a second delivery.
	f.decisions <- d
	finishPeerSession(s)
	target := collabReceive(t, f.sessions)
	finishPeerSession(target)
	row := peerRouteSnapshot(t, f.h, p.ProposalID, true)
	if len(row.Deliveries) != 1 || len(row.Decisions) != 1 {
		t.Fatal(row)
	}
	if count := len(f.team.Ledger().Entries()); count != 2 {
		t.Fatalf("ledger entries %d", count)
	}
}

func TestPeerToolBoundaryAndFallbackClaims(t *testing.T) {
	for _, claim := range []bool{true, false} {
		t.Run(fmt.Sprint(claim), func(t *testing.T) {
			f := newPeerFixture(t, 2, nil, false)
			source := f.start(t, "chain", "a")
			root := peerPropose(t, source, "root", "b")
			p := collabReceive(t, f.h.PeerProposals())
			f.decisions <- peerDecisionFor(p, "root", "approve")
			target := collabReceive(t, f.sessions)
			reply := peerPropose(t, target, "reply", "a")
			rp := collabReceive(t, f.h.PeerProposals())
			f.decisions <- peerDecisionFor(rp, "reply", "approve")
			collabEventually(t, func() bool {
				r := peerRouteSnapshot(t, f.h, reply.Receipt.ProposalID, false)
				return len(r.Deliveries) == 1 && r.Deliveries[0].State == "waiting"
			})
			if claim {
				got, err := peerCall(t, source, map[string]any{"action": "receive"})
				if err != nil || len(got.Deliveries) != 1 {
					t.Fatal(got, err)
				}
				if got.Deliveries[0].Sender != "b" || got.Deliveries[0].WorkID != "chain" {
					t.Fatal(got)
				}
				again, err := peerCall(t, source, map[string]any{"action": "receive"})
				if err != nil || len(again.Deliveries) != 0 {
					t.Fatal(again, err)
				}
			}
			finishPeerSession(source)
			if !claim {
				fallback := collabReceive(t, f.sessions)
				if fallback.request.AgentID != source.request.AgentID {
					t.Fatal(fallback.request)
				}
				finishPeerSession(fallback)
			}
			row := peerRouteSnapshot(t, f.h, rp.ProposalID, true)
			mode := "turn"
			if claim {
				mode = "tool"
			}
			if len(row.Deliveries) != 1 || row.Deliveries[0].Mode != mode {
				t.Fatal(row)
			}
			finishPeerSession(target)
			if row := peerRouteSnapshot(t, f.h, root.Receipt.ProposalID, true); row.State != "completed" {
				t.Fatal(row)
			}
		})
	}
}

func TestPeerGroupRevisionRedirectAndDecisionHistory(t *testing.T) {
	f := newPeerFixture(t, 3, nil, false)
	if err := f.h.SetPeerGroup("g", "b"); err != nil {
		t.Fatal(err)
	}
	s := f.start(t, "groups", "a")
	request := map[string]any{"action": "propose", "key": "g", "content": "original", "group": "g"}
	receipt, err := peerCall(t, s, request)
	if err != nil {
		t.Fatal(err)
	}
	p := collabReceive(t, f.h.PeerProposals())
	if err := f.h.SetPeerGroup("g", "c"); err != nil {
		t.Fatal(err)
	}
	// The duplicate receipt survives a group update and does not re-resolve targets.
	retry, err := peerCall(t, s, request)
	if err != nil || !reflect.DeepEqual(receipt, retry) {
		t.Fatal(retry, err)
	}
	stale := peerDecisionFor(p, "stale", "approve")
	f.decisions <- stale
	collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 1 })
	row := peerRouteSnapshot(t, f.h, p.ProposalID, false)
	if !errors.Is(row.Decisions[0].Err, ErrPeerDecision) || len(row.Deliveries) != 0 {
		t.Fatal(row)
	}
	// A fresh version cannot silently approve membership removed from a group.
	stale.ID = "changed-group"
	stale.Revision = f.h.Snapshot().Peers.Revision
	f.decisions <- stale
	collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 2 })
	redirect := PeerDecision{ID: "redirect", ProposalID: p.ProposalID, WorkID: p.WorkID, Kind: "redirect", Revision: f.h.Snapshot().Peers.Revision, Recipients: []string{"c"}, Content: "exact redirect", Reason: "membership changed"}
	f.decisions <- redirect
	target := collabReceive(t, f.sessions)
	if target.request.AgentID != f.agents[2].Status().AgentID {
		t.Fatal(target.request)
	}
	var delivery PeerDelivery
	_ = json.Unmarshal([]byte(target.request.Prompt), &delivery)
	if delivery.Content != "exact redirect" {
		t.Fatal(delivery)
	}
	finishPeerSession(target)
	row = peerRouteSnapshot(t, f.h, p.ProposalID, true)
	if row.State != "completed" || row.Proposal.Content != "original" || row.ApprovedContent != "exact redirect" || len(row.Decisions) != 3 {
		t.Fatal(row)
	}
	conflict := redirect
	conflict.Content = "conflicting retry"
	f.decisions <- conflict
	collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 4 })
	row = peerRouteSnapshot(t, f.h, p.ProposalID, true)
	if !errors.Is(row.Decisions[3].Err, ErrPeerConflict) || row.ApprovedContent != "exact redirect" {
		t.Fatal(row)
	}
	finishPeerSession(s)
}

func TestPeerUnauthorizedMalformedAndOrigin(t *testing.T) {
	f := newPeerFixture(t, 1, nil, false)
	s := f.start(t, "secure", "a")
	for _, input := range []map[string]any{
		{"action": "propose", "key": "x", "content": "x", "recipients": []string{"not-attached"}},
		{"action": "propose", "key": "x", "content": "x", "recipients": []string{"b"}, "group": "g"},
		{"action": "propose", "key": "x", "content": "x", "recipients": []string{"b"}, "sender": "b"},
		{"action": "receive", "content": "not permitted"},
	} {
		if _, err := peerCall(t, s, input); err == nil {
			t.Fatal("accepted malformed proposal", input)
		}
	}
	tool := s.request.Agent.Tools[0]
	raw := json.RawMessage(`{"operation":"peer","input":{"action":"propose","key":"origin","content":"x","recipients":["b"]}}`)
	if _, err := tool.Execute(externalToolContext(s.ctx), raw); !errors.Is(err, ErrCollaborationOrigin) {
		t.Fatal(err)
	}
	if len(f.h.Snapshot().Peers.Routes) != 0 {
		t.Fatal("unauthorized routes recorded")
	}
	r := peerPropose(t, s, "secure", "b")
	p := collabReceive(t, f.h.PeerProposals())
	wrong := peerDecisionFor(p, "wrong-work", "approve")
	wrong.WorkID = "forged"
	f.decisions <- wrong
	collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 1 })
	if len(peerRouteSnapshot(t, f.h, r.Receipt.ProposalID, false).Deliveries) != 0 {
		t.Fatal("wrong-work decision delivered")
	}
	if err := f.h.SetToolGrants("a"); err != nil {
		t.Fatal(err)
	}
	row := peerRouteSnapshot(t, f.h, p.ProposalID, true)
	if row.State != "cancelled" {
		t.Fatal(row)
	}
	if _, err := peerCall(t, s, map[string]any{"action": "receive"}); !errors.Is(err, ErrCollaborationTools) {
		t.Fatal(err)
	}
	finishPeerSession(s)
}

func TestPeerDifferentWorkCannotClaimActiveInbox(t *testing.T) {
	f := newPeerFixture(t, 2, nil, false)
	source := f.start(t, "source-work", "a")
	target := f.start(t, "other-work", "b")
	peerPropose(t, source, "cross-work", "b")
	p := collabReceive(t, f.h.PeerProposals())
	f.decisions <- peerDecisionFor(p, "approve", "approve")
	collabEventually(t, func() bool { return len(peerRouteSnapshot(t, f.h, p.ProposalID, false).Deliveries) == 1 })
	result, err := peerCall(t, target, map[string]any{"action": "receive"})
	if err != nil || len(result.Deliveries) != 0 {
		t.Fatal(result, err)
	}
	finishPeerSession(target)
	delivery := collabReceive(t, f.sessions)
	if delivery.request.WorkID != "source-work" || delivery.request.Participant != "b" {
		t.Fatal(delivery.request)
	}
	finishPeerSession(delivery)
	finishPeerSession(source)
	if row := peerRouteSnapshot(t, f.h, p.ProposalID, true); row.Deliveries[0].Mode != "turn" {
		t.Fatal(row)
	}
}

func TestPeerCancellationAfterOriginalOutcomeAndPolicyClosure(t *testing.T) {
	for _, action := range []string{"cancel", "policy-close", "close", "external-close", "timeout"} {
		t.Run(action, func(t *testing.T) {
			f := newPeerFixture(t, 1, nil, false)
			source := f.start(t, "pending", "a")
			peerPropose(t, source, "pending", "b")
			p := collabReceive(t, f.h.PeerProposals())
			finishPeerSession(source)
			original := collabReceive(t, f.h.Outcomes())
			if err := f.h.Detach("a"); !errors.Is(err, ErrAgentBusy) {
				t.Fatal(err)
			}
			switch action {
			case "cancel":
				f.control <- CollaborationControl{CancelWorkID: "pending"}
			case "policy-close":
				close(f.decisions)
			case "close":
				_ = collabClose(t, f.h)
			case "external-close":
				if err := f.agents[0].Close(); err != nil {
					t.Fatal(err)
				}
			case "timeout":
				// Deterministically expire the source context without sleeping or changing
				// a production timer. Work cancellation and deadline cancellation share the
				// same route-context settlement path.
				f.h.mu.Lock()
				f.h.byID[p.WorkID].routeCancel()
				f.h.mu.Unlock()
			}
			row := peerRouteSnapshot(t, f.h, p.ProposalID, true)
			if row.State != "cancelled" && row.State != "rejected" {
				t.Fatal(row)
			}
			after := f.h.Snapshot().Work[0].Outcome
			if after.Outcome.Result.TaskID != original.Outcome.Result.TaskID || after.State != original.State {
				t.Fatal("rewrote source outcome", after, original)
			}
		})
	}
}

func TestPeerBoundedOverflowRetainsTerminalRoutes(t *testing.T) {
	for _, bound := range []string{"proposals", "pending", "history", "receipts", "deliveries", "decisions", "oversized-decision"} {
		t.Run(bound, func(t *testing.T) {
			f := newPeerFixture(t, 1, func(o *PeerOptions) {
				switch bound {
				case "proposals":
					o.ProposalCapacity = 1
				case "pending":
					o.MaxPending = 1
				case "history":
					o.MaxProposals = 1
				case "receipts":
					o.ReceiptCapacity = 1
				case "deliveries":
					o.MaxDeliveries = 1
				case "decisions":
					o.MaxDecisions = 1
				}
			}, false)
			source := f.start(t, "overflow", "a")
			first := peerPropose(t, source, "first", "b")
			p := collabReceive(t, f.h.PeerProposals())
			switch bound {
			case "proposals":
				peerPropose(t, source, "second", "b") // fill the abandoned output
				_, _ = peerCall(t, source, map[string]any{"action": "propose", "key": "third", "content": "third", "recipients": []string{"b"}})
			case "pending", "history":
				_, err := peerCall(t, source, map[string]any{"action": "propose", "key": "second", "content": "second", "recipients": []string{"b"}})
				if !errors.Is(err, ErrCollaborationOverflow) {
					t.Fatal(err)
				}
			case "receipts":
				d := peerDecisionFor(p, "reject1", "reject")
				d.Recipients = nil
				f.decisions <- d
				collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 1 })
				second := peerPropose(t, source, "second", "b")
				q := collabReceive(t, f.h.PeerProposals())
				if q.ProposalID != second.Receipt.ProposalID {
					t.Fatal(q)
				}
				d = peerDecisionFor(q, "reject2", "reject")
				d.Recipients = nil
				f.decisions <- d
			case "deliveries":
				f.decisions <- PeerDecision{ID: "fanout", ProposalID: p.ProposalID, WorkID: p.WorkID, Kind: "redirect", Revision: p.Revision, Recipients: []string{"b", "c"}, Content: "fanout"}
			case "decisions":
				d := peerDecisionFor(p, "bad1", "approve")
				d.WorkID = "wrong"
				f.decisions <- d
				collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 1 })
				d.ID = "bad2"
				f.decisions <- d
			case "oversized-decision":
				d := peerDecisionFor(p, "large", "approve")
				d.Content = string(make([]byte, (16<<10)+1))
				f.decisions <- d
			}
			collabDone(t, f.h.Done())
			if !errors.Is(f.h.Err(), ErrCollaborationOverflow) {
				t.Fatal(f.h.Err())
			}
			row := peerRouteSnapshot(t, f.h, first.Receipt.ProposalID, true)
			if row.State != "cancelled" && row.State != "rejected" {
				t.Fatal(row)
			}
			if f.h.Snapshot().Work[0].Outcome == nil {
				t.Fatal("lost source terminal outcome")
			}
		})
	}
}

// A controlled deadline context exercises expiry without wall-clock sleeps.
type peerDeadlineContext struct {
	context.Context
	done chan struct{}
}

func (c *peerDeadlineContext) Done() <-chan struct{}       { return c.done }
func (c *peerDeadlineContext) Deadline() (time.Time, bool) { return time.Now().Add(time.Hour), true }
func (c *peerDeadlineContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func TestPeerDeadlineExpiresMissingDecision(t *testing.T) {
	f := newPeerFixture(t, 1, func(o *PeerOptions) { o.Decisions = nil }, false)
	parent := &peerDeadlineContext{Context: context.Background(), done: make(chan struct{})}
	f.work <- Work{ID: "deadline", Goal: "source", Assignee: "a", Context: parent}
	if !collabReceive(t, f.h.Admissions()).Admitted {
		t.Fatal("admission rejected")
	}
	s := collabReceive(t, f.sessions)
	peerPropose(t, s, "deadline", "b")
	p := collabReceive(t, f.h.PeerProposals())
	finishPeerSession(s)
	_ = collabReceive(t, f.h.Outcomes())
	close(parent.done)
	row := peerRouteSnapshot(t, f.h, p.ProposalID, true)
	if row.State != "cancelled" || !errors.Is(row.Err, context.DeadlineExceeded) || len(row.Deliveries) != 0 {
		t.Fatal(row)
	}
	// Late policy cannot resurrect a terminal route.
	f.h.mu.Lock()
	f.h.peerDecisionLocked(peerDecisionFor(p, "late", "approve"))
	f.h.mu.Unlock()
	if f.h.Snapshot().Peers.Decisions[0].Applied {
		t.Fatal("late decision applied")
	}
}

func TestPeerCancelledDeliveryPreservesPartialAndUnknownSpending(t *testing.T) {
	f := newPeerFixture(t, 2, nil, false)
	entered := make(chan struct{})
	f.team.backend = backendFunc(func(ctx context.Context, req Request, emit func(Event)) (Response, error) {
		if req.Prompt == "source" {
			return toolSessionBackend(f.sessions).Run(ctx, req, emit)
		}
		close(entered)
		<-ctx.Done()
		return Response{Text: "partial peer answer"}, ctx.Err()
	})
	source := f.start(t, "partial", "a")
	peerPropose(t, source, "partial", "b")
	p := collabReceive(t, f.h.PeerProposals())
	finishPeerSession(source)
	original := collabReceive(t, f.h.Outcomes())
	f.decisions <- peerDecisionFor(p, "approve", "approve")
	collabDone(t, entered)
	f.control <- CollaborationControl{CancelWorkID: "partial"}
	row := peerRouteSnapshot(t, f.h, p.ProposalID, true)
	d := row.Deliveries[0]
	if row.State != "cancelled" || d.Outcome.Result.Text != "partial peer answer" || d.Outcome.Result.Cost.EstimatedUSD != nil || d.Outcome.Result.Cost.ReportedUSD != nil || !errors.Is(d.Outcome.Err, context.Canceled) {
		t.Fatal(row)
	}
	if d.Outcome.Result.WorkID != "partial" || d.Outcome.Result.Participant != "b" || d.TaskID == "" {
		t.Fatal(d)
	}
	if len(f.team.Ledger().Entries()) != 2 {
		t.Fatal(f.team.Ledger().Entries())
	}
	if f.h.Snapshot().Work[0].Outcome.Outcome.Result.TaskID != original.Outcome.Result.TaskID {
		t.Fatal("original outcome replaced")
	}
}

func TestPeerManyTurnsRemainSerialAndDrainClosedWork(t *testing.T) {
	f := newPeerFixture(t, 3, nil, false)
	a := f.start(t, "a-work", "a")
	c := f.start(t, "c-work", "c")
	if f.agents[0].Status().Agent != f.agents[2].Status().Agent {
		t.Fatal("fixture must use same-name instances")
	}
	peerPropose(t, a, "a-to-b", "b")
	p := collabReceive(t, f.h.PeerProposals())
	f.decisions <- peerDecisionFor(p, "a", "approve")
	b1 := collabReceive(t, f.sessions)
	peerPropose(t, c, "c-to-b", "b")
	q := collabReceive(t, f.h.PeerProposals())
	f.decisions <- peerDecisionFor(q, "c", "approve")
	collabEventually(t, func() bool { return f.agents[1].Status().Queued == 1 })
	select {
	case other := <-f.sessions:
		t.Fatal("simultaneous native turns on one instance", other.request)
	default:
	}
	finishPeerSession(a)
	finishPeerSession(c)
	close(f.work)
	finishPeerSession(b1)
	b2 := collabReceive(t, f.sessions)
	if b2.request.AgentID != b1.request.AgentID || b2.request.WorkID != "c-work" {
		t.Fatal(b2.request)
	}
	finishPeerSession(b2)
	collabDone(t, f.h.Done())
	if f.h.Err() != nil {
		t.Fatal(f.h.Err())
	}
	for _, row := range f.h.Snapshot().Peers.Routes {
		if row.State != "completed" {
			t.Fatal(row)
		}
	}
	if _, ok := <-f.h.PeerProposals(); ok {
		t.Fatal("proposal output open")
	}
}

func TestPeerInboxClaimRacesTurnCompletion(t *testing.T) {
	for n := 0; n < 12; n++ {
		f := newPeerFixture(t, 2, nil, false)
		source := f.start(t, "race", "a")
		peerPropose(t, source, "root", "b")
		p := collabReceive(t, f.h.PeerProposals())
		f.decisions <- peerDecisionFor(p, "root", "approve")
		target := collabReceive(t, f.sessions)
		peerPropose(t, target, "reply", "a")
		q := collabReceive(t, f.h.PeerProposals())
		f.decisions <- peerDecisionFor(q, "reply", "approve")
		collabEventually(t, func() bool {
			r := peerRouteSnapshot(t, f.h, q.ProposalID, false)
			return len(r.Deliveries) == 1 && r.Deliveries[0].State == "waiting"
		})
		done := make(chan PeerToolResult, 1)
		go func() { result, _ := peerCall(t, source, map[string]any{"action": "receive"}); done <- result }()
		finishPeerSession(source)
		result := collabReceive(t, done)
		if len(result.Deliveries) == 0 {
			fallback := collabReceive(t, f.sessions)
			finishPeerSession(fallback)
		}
		row := peerRouteSnapshot(t, f.h, q.ProposalID, true)
		if len(row.Deliveries) != 1 || row.State != "completed" {
			t.Fatal(row)
		}
		finishPeerSession(target)
		_ = peerRouteSnapshot(t, f.h, p.ProposalID, true)
		f.cancel()
		collabDone(t, f.h.Done())
	}
}

func TestPeerFanoutPreflightHasNoPartialEffects(t *testing.T) {
	f := newPeerFixture(t, 3, nil, false)
	source := f.start(t, "atomic", "a")
	peerPropose(t, source, "atomic", "b")
	p := collabReceive(t, f.h.PeerProposals())
	f.decisions <- PeerDecision{ID: "bad-target", ProposalID: p.ProposalID, WorkID: p.WorkID, Kind: "redirect", Revision: p.Revision, Recipients: []string{"b", "missing"}, Content: "must not deliver"}
	collabEventually(t, func() bool { return len(f.h.Snapshot().Peers.Decisions) == 1 })
	row := peerRouteSnapshot(t, f.h, p.ProposalID, false)
	if row.State != "pending" || len(row.Deliveries) != 0 || !errors.Is(row.Decisions[0].Err, ErrCollaborationTools) {
		t.Fatal(row)
	}
	select {
	case extra := <-f.sessions:
		t.Fatal("partial fanout escaped", extra.request)
	default:
	}
	decision := peerDecisionFor(p, "reject", "reject")
	decision.Recipients = nil
	f.decisions <- decision
	if row := peerRouteSnapshot(t, f.h, p.ProposalID, true); row.State != "rejected" {
		t.Fatal(row)
	}
	finishPeerSession(source)
}

func TestPeerFullRecipientQueueFailsCollaboration(t *testing.T) {
	f := newPeerFixture(t, 3, nil, false)
	f.team.work.mu.Lock()
	f.team.work.queueCapacity = 1
	f.team.work.mu.Unlock()
	source := f.start(t, "source", "a")
	_ = f.start(t, "busy", "b")
	f.work <- Work{ID: "queued", Goal: "source", Assignee: "b"}
	if !collabReceive(t, f.h.Admissions()).Admitted {
		t.Fatal("queued work rejected")
	}
	collabEventually(t, func() bool { return f.agents[1].Status().Queued == 1 })
	peerPropose(t, source, "overflow", "b")
	p := collabReceive(t, f.h.PeerProposals())
	f.decisions <- peerDecisionFor(p, "approve", "approve")
	collabDone(t, f.h.Done())
	if !errors.Is(f.h.Err(), ErrCollaborationOverflow) {
		t.Fatal(f.h.Err())
	}
	row := peerRouteSnapshot(t, f.h, p.ProposalID, true)
	if len(row.Deliveries) != 1 || !errors.Is(row.Deliveries[0].Outcome.Err, ErrQueueFull) {
		t.Fatal(row)
	}
	for _, w := range f.h.Snapshot().Work {
		if w.Outcome == nil {
			t.Fatal("lost work outcome", w)
		}
	}
}

func TestPeerRecipientEventProofIsExactAndExpiresWithLease(t *testing.T) {
	f := newPeerFixture(t, 2, nil, false)
	source := f.start(t, "event-work", "a")
	peerPropose(t, source, "event", "b")
	p := collabReceive(t, f.h.PeerProposals())
	f.decisions <- peerDecisionFor(p, "approve", "approve")
	target := collabReceive(t, f.sessions)
	row := peerRouteSnapshot(t, f.h, p.ProposalID, false)
	if row.Deliveries[0].TaskID != target.request.TaskID {
		t.Fatal("task identity absent before native completion", row)
	}
	c := f.agents[1].c
	valid := Event{Type: "native.child", TaskID: target.request.TaskID, AgentID: target.request.AgentID, Correlation: target.request.Correlation}
	check := func(e Event) bool { f.h.mu.Lock(); defer f.h.mu.Unlock(); return f.h.peerOwnsEventLocked(c, e) }
	if !check(valid) {
		t.Fatal("recipient proof rejected")
	}
	wrong := valid
	wrong.TaskID = source.request.TaskID
	if check(wrong) {
		t.Fatal("accepted source task as recipient proof")
	}
	wrong = valid
	wrong.WorkID = "other-work"
	if check(wrong) {
		t.Fatal("accepted wrong work")
	}
	wrong = valid
	wrong.Participant = "c"
	if check(wrong) {
		t.Fatal("accepted wrong alias")
	}
	wrong = valid
	wrong.AgentID = source.request.AgentID
	if check(wrong) {
		t.Fatal("accepted wrong instance")
	}
	finishPeerSession(target)
	_ = peerRouteSnapshot(t, f.h, p.ProposalID, true)
	if !check(valid) {
		t.Fatal("late child event lost original task proof")
	}
	if err := f.h.Detach("b"); err != nil {
		t.Fatal(err)
	}
	if check(valid) {
		t.Fatal("detached lease retained recipient authority")
	}
	finishPeerSession(source)
}
