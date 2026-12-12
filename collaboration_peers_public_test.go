package agents_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"testing"
	"time"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type publicPeerBackend struct{}

func (publicPeerBackend) Run(ctx context.Context, r agents.Request, _ func(agents.Event)) (agents.Response, error) {
	if r.Prompt == "source" {
		payload := json.RawMessage(`{"operation":"peer","input":{"action":"propose","key":"public","content":"review","recipients":["reviewer"]}}`)
		out, err := r.Agent.Tools[0].Execute(ctx, payload)
		if err != nil {
			return agents.Response{}, err
		}
		receipt, ok := out.(agents.PeerToolResult)
		if !ok || receipt.Receipt == nil {
			return agents.Response{}, errors.New("missing public peer receipt")
		}
		return agents.Response{Text: receipt.Receipt.ProposalID}, nil
	}
	var delivery agents.PeerDelivery
	if err := json.Unmarshal([]byte(r.Prompt), &delivery); err != nil {
		return agents.Response{}, err
	}
	return agents.Response{Text: delivery.Content}, nil
}

func TestPublicPeerConstructionAndApproval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	work := make(chan agents.Work, 1)
	decisions := make(chan agents.PeerDecision, 1)
	h, err := agents.NewCollaboration(ctx, agents.CollaborationOptions{Work: work, Peers: &agents.PeerOptions{Decisions: decisions}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	bridge, err := agents.NewCollaborationBridge(agents.CollaborationPeerOperation())
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	team, err := agents.New(agents.Options{Backend: publicPeerBackend{}, Concurrency: 1, Agents: map[string]agents.AgentConfig{"same": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}}}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	var owners []*agents.Agent
	t.Cleanup(func() {
		cancel()
		done := make(chan struct{})
		go func() { _ = h.Close(); _ = team.Close(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("public peer cleanup timed out")
		}
		runtime.KeepAlive(owners)
	})
	for _, alias := range []string{"writer", "reviewer"} {
		a, err := team.Start(ctx, "same")
		if err != nil {
			t.Fatal(err)
		}
		owners = append(owners, a)
		if err := bridge.Bind(h, alias, a); err != nil {
			t.Fatal(err)
		}
		if err := h.Attach(alias, a); err != nil {
			t.Fatal(err)
		}
	}
	work <- agents.Work{ID: "public", Goal: "source", Assignee: "writer"}
	var proposal agents.PeerProposal
	select {
	case proposal = <-h.PeerProposals():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	decisions <- agents.PeerDecision{ID: "approve", ProposalID: proposal.ProposalID, WorkID: proposal.WorkID, Kind: "approve", Revision: h.Snapshot().Peers.Revision, Recipients: []string{"reviewer"}}
	close(work)
	select {
	case <-h.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if h.Err() != nil {
		t.Fatal(h.Err())
	}
	row := h.Snapshot().Peers.Routes[0]
	if row.State != "completed" || row.Deliveries[0].Outcome.Result.Text != "review" || row.Deliveries[0].Outcome.Result.Agent != "same" {
		t.Fatal(row)
	}
}
