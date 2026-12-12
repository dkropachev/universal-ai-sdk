package agents

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestReviewedCapabilitiesPureAndOwned(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		s, err := ReviewedCapabilities(p)
		if err != nil {
			t.Fatal(err)
		}
		if s.State != "reviewed" || s.Version == "" || s.Protocol == "" || len(s.BindingFeatures) == 0 {
			t.Fatal(s)
		}
		for _, c := range s.Features {
			if c.Availability != AvailabilityUnknown || c.Evidence == "" {
				t.Fatal(c)
			}
		}
		if s.Lookup(FeatureInterrupt).Support != SupportUnsupported || s.Lookup("future").Support != SupportUnknown {
			t.Fatal(s)
		}
		s.Features[0].Support = SupportUnknown
		s.BindingFeatures[0] = "mutated"
		next, _ := ReviewedCapabilities(p)
		if next.Features[0].Support != SupportSupported || next.BindingFeatures[0] == "mutated" {
			t.Fatal("aliased")
		}
	}
	root := filepath.Join(t.TempDir(), "not-created")
	r := &SDKRuntime{Directory: root, Env: []string{"credential=secret-credential"}}
	if _, err := r.Capabilities("missing"); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatal("query touched runtime directory")
	}
	if _, err := ReviewedCapabilities("secret-credential"); !errors.Is(err, ErrUnsupportedFeature) {
		t.Fatal(err)
	}
}
func TestCachedCapabilityNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name string
		env  []string
		want Availability
	}{
		{"advertised", nil, AvailabilityAvailable},
		{"explicit-false", []string{"FIXTURE_NO_CONTENT_IMAGE=1"}, AvailabilityUnavailable},
		{"absent", []string{"FIXTURE_NO_CONTENT_CAPS=1"}, AvailabilityUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := fixtureRuntime(t, Antigravity, append(tc.env, "GEMINI_API_KEY=test")...)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req := Request{AgentID: "private-agent", Agent: AgentConfig{Provider: Antigravity, Billing: API, Model: "test"}}
			cleanupFixtureAgent(t, r, req.AgentID)
			if err := r.Start(ctx, req); err != nil {
				t.Fatal(err)
			}
			s, err := r.Capabilities(req.AgentID)
			if err != nil {
				t.Fatal(err)
			}
			image := s.Lookup(FeatureImages)
			if image.Support != SupportSupported || image.Availability != tc.want || image.RuntimeEvidence == "" || s.ObservedAt.IsZero() || s.State != "initialized" {
				t.Fatalf("%+v", s)
			}
			if s.Lookup(FeatureStructuredOutput).Support != SupportUnsupported || s.Lookup(FeatureModelSelection).Availability != AvailabilityAvailable {
				t.Fatal(s)
			}
			s.Features[0].Availability = AvailabilityUnknown
			s.BindingFeatures[0] = "mutated"
			next, _ := r.Capabilities(req.AgentID)
			if next.Lookup(FeatureImages).Availability != tc.want || next.BindingFeatures[0] == "mutated" {
				t.Fatal("aliased")
			}
			// Query remains responsive while Run owns the native conversation gate.
			n := r.agents[req.AgentID]
			n.gate.Lock()
			done := make(chan struct{})
			go func() { defer close(done); _, _ = r.Capabilities(req.AgentID) }()
			select {
			case <-done:
			case <-ctx.Done():
				n.gate.Unlock()
				t.Fatal("query waited for model work")
			}
			n.gate.Unlock()
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for j := 0; j < 20; j++ {
						if ctx.Err() != nil {
							return
						}
						_, _ = r.Capabilities(req.AgentID)
					}
				}()
			}
			completed := make(chan struct{})
			go func() { n.capabilityState("lost"); wg.Wait(); close(completed) }()
			select {
			case <-completed:
			case <-ctx.Done():
				t.Fatal("concurrent capability queries/state update did not complete", ctx.Err())
			}
		})
	}
}
func TestAbsentModelCatalogIsUnknown(t *testing.T) {
	r := fixtureRuntime(t, Antigravity, "GEMINI_API_KEY=test", "FIXTURE_NO_MODEL_CATALOG=1")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := Request{AgentID: "a", Agent: AgentConfig{Provider: Antigravity, Billing: API, Model: "test"}}
	if err := r.Start(ctx, req); err != nil {
		t.Fatal(err)
	}
	defer r.CloseAgent(context.Background(), "a")
	s, err := r.Capabilities("a")
	if err != nil || s.Lookup(FeatureModelSelection).Availability != AvailabilityUnknown {
		t.Fatal(s, err)
	}
}
func TestCustomBackendCapabilityCompatibility(t *testing.T) {
	// The unchanged required Backend needs only Run; no native optional operation.
	var backend Backend = backendFunc(func(context.Context, Request, func(Event)) (Response, error) { return Response{Text: "ok"}, nil })
	team := newTestTeam(t, backend)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	a, err := team.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	s, err := a.Capabilities()
	if err != nil || s.State != "unknown" || s.Lookup(FeatureImages).Support != SupportUnknown {
		t.Fatal(s, err)
	}
	if _, err := a.Message(ctx, "ok"); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Capabilities(); !errors.Is(err, ErrClosed) || !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
}

func TestCapabilityContentAdmissionAgreesWithRuntimeGate(t *testing.T) {
	for _, feature := range []Feature{FeatureImages, FeatureResources} {
		for _, advertisement := range []string{"true", "false", "absent"} {
			t.Run(string(feature)+"/"+advertisement, func(t *testing.T) {
				ctx, cancel := contentTestContext(t)
				capture := filepath.Join(t.TempDir(), "capture")
				env := []string{"FIXTURE_CONTENT_CAPTURE=" + capture}
				availability := AvailabilityAvailable
				if advertisement == "absent" {
					env = append(env, "FIXTURE_NO_CONTENT_CAPS=1")
					availability = AvailabilityUnknown
				}
				if advertisement == "false" {
					flag := "FIXTURE_NO_CONTENT_IMAGE=1"
					if feature == FeatureResources {
						flag = "FIXTURE_NO_CONTENT_RESOURCE=1"
					}
					env = append(env, flag)
					availability = AvailabilityUnavailable
				}
				r, config := contentFixtureRuntime(t, Antigravity, env...)
				team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}})
				if err != nil {
					t.Fatal(err)
				}
				contentTestCleanup(t, cancel, team.Close)
				a, err := team.Start(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				contentTestCleanup(t, cancel, a.Close)
				block := ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}}
				if feature == FeatureResources {
					block = ContentBlock{Type: ContentResource, Resource: &ResourceContent{URI: "urn:secret-credential", MediaType: "text/plain", Data: []byte("secret-credential resource")}}
				}
				snapshot, err := a.Capabilities()
				if err != nil {
					t.Fatal(err)
				}
				capability := snapshot.Lookup(feature)
				if capability.Support != SupportSupported || capability.Availability != availability {
					t.Fatalf("query: %+v", capability)
				}
				h, err := a.MessageContent(ctx, block)
				accepted := advertisement == "true"
				if accepted {
					if err != nil || h == nil {
						t.Fatal("advertised content rejected", err)
					}
					if _, err := h.Wait(ctx); err != nil {
						t.Fatal(err)
					}
				} else {
					assertUnavailableContent(t, err)
					if h != nil || len(a.Results()) != 0 || len(team.Ledger().Entries()) != 0 || a.Status().QueueStatus != (QueueStatus{}) {
						t.Fatal("rejected content was accepted or accounted")
					}
					if _, err := os.Stat(capture); !errors.Is(err, os.ErrNotExist) {
						t.Fatal("rejected content reached native model", err)
					}
				}
				// Rejection is local: the same owned Agent must still accept a turn.
				h, err = a.Message(ctx, "healthy-followup")
				if err != nil {
					t.Fatal(err)
				}
				result, err := h.Wait(ctx)
				if err != nil || result.Text != "healthy-followup" {
					t.Fatal("followup", result, err)
				}
				count := 1
				if accepted {
					count = 2
				}
				if len(readContentCaptures(t, capture)) != count || len(team.Ledger().Entries()) != count || len(a.Results()) != count {
					t.Fatal("unexpected native/task/ledger count")
				}
			})
		}
	}
}

func assertUnavailableContent(t *testing.T, err error) {
	t.Helper()
	var classified *Error
	if !errors.Is(err, ErrUnavailable) || !errors.Is(err, ErrUnsupportedContent) || !errors.As(err, &classified) || classified.Kind != ErrUnavailable || classified.Provider != Antigravity || classified.Operation != "content" {
		t.Fatalf("unavailable admission: %v", err)
	}
	assertSafeErrorTree(t, err)
}

func TestContentWrapperAvailabilityAdmission(t *testing.T) {
	ctx, cancel := contentTestContext(t)
	capture := filepath.Join(t.TempDir(), "capture")
	r, config := contentFixtureRuntime(t, Antigravity, "FIXTURE_NO_CONTENT_IMAGE=1", "FIXTURE_CONTENT_CAPTURE="+capture)
	team, err := New(Options{Backend: r, Agents: map[string]AgentConfig{"a": config}})
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, team.Close)
	block := ContentBlock{Type: ContentImage, Image: &ImageContent{MediaType: "image/png", Data: testContentPNG(t)}}
	result, err := contentTestRunContent(t, ctx, team, "a", block)
	assertUnavailableContent(t, err)
	if result.TaskID != "" {
		t.Fatal("rejected wrapper acquired task ID")
	}
	outcomes := contentTestParallel(t, ctx, team, ContentTask{Agent: "a", Content: []ContentBlock{block}})
	if len(outcomes) != 1 || outcomes[0].Result.TaskID != "" {
		t.Fatal(outcomes)
	}
	assertUnavailableContent(t, outcomes[0].Err)
	if len(team.Ledger().Entries()) != 0 || team.Status().QueueStatus != (QueueStatus{}) {
		t.Fatal("rejected wrapper accounted")
	}
	if _, err := os.Stat(capture); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("rejected wrapper reached model", err)
	}
	result, err = contentTestRun(t, ctx, team, "a", "healthy-followup")
	if err != nil || result.Text != "healthy-followup" {
		t.Fatal(result, err)
	}
	if len(readContentCaptures(t, capture)) != 1 || len(team.Ledger().Entries()) != 1 {
		t.Fatal("unexpected wrapper accounting")
	}
}
