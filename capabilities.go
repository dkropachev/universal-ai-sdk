package agents

import (
	"encoding/json"
	"runtime"
	"sync"
	"time"
)

// Support describes the reviewed shared adapter, independently of runtime
// negotiation or a particular model's ability to perform the requested task.
type Support string

const (
	SupportUnknown     Support = "unknown"
	SupportSupported   Support = "supported"
	SupportUnsupported Support = "unsupported"
)

type Availability string

const (
	AvailabilityUnknown     Availability = "unknown"
	AvailabilityAvailable   Availability = "available"
	AvailabilityUnavailable Availability = "unavailable"
)

type Feature string

const (
	FeatureImages             Feature = "images"
	FeatureResources          Feature = "embedded_resources"
	FeatureResourceLinks      Feature = "resource_links"
	FeatureStructuredOutput   Feature = "structured_output"
	FeatureStreaming          Feature = "streaming"
	FeatureHTTPTools          Feature = "http_mcp"
	FeatureInstructions       Feature = "instructions"
	FeatureQuestions          Feature = "native_questions"
	FeatureModelSelection     Feature = "model_selection"
	FeatureInterrupt          Feature = "interrupt"
	FeatureFork               Feature = "fork"
	FeatureResume             Feature = "resume"
	FeatureWorkspaceIsolation Feature = "workspace_isolation"
	FeatureNativeChildren     Feature = "native_children"
)

// Capability separates adapter support from observed runtime availability.
// Evidence and RuntimeEvidence name SDK-owned contracts/observations, never raw
// provider payloads. Unknown is not a promise that a submission will succeed.
type Capability struct {
	Feature         Feature
	Support         Support
	Availability    Availability
	Evidence        string
	RuntimeEvidence string
}

// CapabilitySnapshot is an owned copy. BindingFeatures describes the reviewed
// native manifest, which can include features absent from the shared adapter.
// State is reviewed, unknown, initialized or lost. ObservedAt is the most recent
// cached observation; this API does not check current credentials or entitlement.
type CapabilitySnapshot struct {
	Provider        Provider
	Version         string
	Protocol        string
	BindingFeatures []string
	Features        []Capability
	State           string
	ObservedAt      time.Time
}

func (s CapabilitySnapshot) Lookup(f Feature) Capability {
	for _, c := range s.Features {
		if c.Feature == f {
			return c
		}
	}
	return Capability{Feature: f, Support: SupportUnknown, Availability: AvailabilityUnknown}
}

// ReviewedCapabilities is pure: it reads embedded reviewed binding metadata and
// adapter contracts. It never reads credentials, installs, starts a process or
// invokes a model. Supported content remains subject to the documented subsets.
func ReviewedCapabilities(p Provider) (CapabilitySnapshot, error) {
	var manifest struct {
		Bindings map[Provider]struct {
			Version      string   `json:"version"`
			Protocol     string   `json:"protocol"`
			Capabilities []string `json:"capabilities"`
		} `json:"bindings"`
	}
	_ = json.Unmarshal(bindingManifest, &manifest)
	b, ok := manifest.Bindings[p]
	if !ok {
		return CapabilitySnapshot{}, &Error{Kind: ErrUnsupportedFeature, Operation: "capabilities"}
	}
	s := CapabilitySnapshot{Provider: p, Version: b.Version, Protocol: b.Protocol, BindingFeatures: append([]string(nil), b.Capabilities...), State: "reviewed"}
	for _, f := range []Feature{FeatureImages, FeatureResources, FeatureResourceLinks, FeatureStructuredOutput, FeatureStreaming, FeatureHTTPTools, FeatureInstructions, FeatureQuestions, FeatureModelSelection, FeatureInterrupt, FeatureFork, FeatureResume, FeatureWorkspaceIsolation, FeatureNativeChildren} {
		supported := true
		switch f {
		case FeatureNativeChildren:
			supported = p != Antigravity
		case FeatureResources:
			supported = p != Codex
		case FeatureResourceLinks:
			supported = p == Antigravity
		case FeatureStructuredOutput, FeatureQuestions:
			supported = p != Antigravity
		case FeatureInterrupt, FeatureFork, FeatureResume, FeatureWorkspaceIsolation:
			supported = false
		}
		support := SupportSupported
		if !supported {
			support = SupportUnsupported
		}
		evidence := "shared adapter; contracts/" + string(p) + "/" + b.Version
		if f == FeatureWorkspaceIsolation {
			evidence = "shared adapter; contracts/workspace-isolation.json"
		}
		s.Features = append(s.Features, Capability{Feature: f, Support: support, Availability: AvailabilityUnknown, Evidence: evidence})
	}
	return s, nil
}

// BackendCapabilities optionally supplies cached observations for a logical
// agent. It must not start processes, authenticate, install or submit model work.
// Backend remains unchanged; implementing this does not imply optional native
// interrupt, fork or resume operations exist.
type BackendCapabilities interface {
	Capabilities(agentID string) (CapabilitySnapshot, error)
}

// Capabilities returns cached backend observations. Custom backends without the
// optional interface report unknown rather than inheriting SDKRuntime claims.
func (a *Agent) Capabilities() (CapabilitySnapshot, error) {
	defer runtime.KeepAlive(a)
	if a == nil || a.c == nil {
		return CapabilitySnapshot{}, ErrClosed
	}
	c := a.c
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return CapabilitySnapshot{}, ErrClosed
	}
	if b, ok := c.team.backend.(BackendCapabilities); ok {
		return b.Capabilities(c.id)
	}
	return CapabilitySnapshot{Provider: c.config.Provider, State: "unknown"}, nil
}

type capabilityCache struct {
	mu       sync.Mutex
	snapshot CapabilitySnapshot
}

func cloneCapabilities(s CapabilitySnapshot) CapabilitySnapshot {
	s.BindingFeatures = append([]string(nil), s.BindingFeatures...)
	s.Features = append([]Capability(nil), s.Features...)
	return s
}
func (n *nativeAgent) observeCapability(f Feature, advertised *bool, evidence string) {
	n.capabilities.mu.Lock()
	defer n.capabilities.mu.Unlock()
	s := &n.capabilities.snapshot
	for i := range s.Features {
		c := &s.Features[i]
		if c.Feature != f {
			continue
		}
		c.Availability = AvailabilityUnknown
		if advertised != nil {
			c.Availability = AvailabilityUnavailable
			if *advertised {
				c.Availability = AvailabilityAvailable
			}
		}
		c.RuntimeEvidence = evidence
	}
	s.ObservedAt = time.Now()
}
func (n *nativeAgent) capabilityState(state string) {
	n.capabilities.mu.Lock()
	defer n.capabilities.mu.Unlock()
	n.capabilities.snapshot.State = state
	n.capabilities.snapshot.ObservedAt = time.Now()
}

// Capabilities reads cached negotiation for an initialized agent. Missing or
// closed logical agents return ErrUnavailable. It never calls a native peer.
func (r *SDKRuntime) Capabilities(id string) (CapabilitySnapshot, error) {
	r.mu.Lock()
	n := r.agents[id]
	r.mu.Unlock()
	if n == nil {
		return CapabilitySnapshot{}, &Error{Kind: ErrUnavailable, Operation: "capabilities"}
	}
	n.capabilities.mu.Lock()
	s := cloneCapabilities(n.capabilities.snapshot)
	n.capabilities.mu.Unlock()
	// Transport death can precede the next Run. Reflect it without probing/replay.
	lost := s.State == "lost"
	if n.conn != nil {
		select {
		case <-n.conn.done:
			lost = true
		default:
		}
	}
	if lost {
		s.State = "lost"
		for i := range s.Features {
			if s.Features[i].Support == SupportSupported {
				s.Features[i].Availability = AvailabilityUnavailable
				s.Features[i].RuntimeEvidence = "native conversation lost or uncertain"
			}
		}
	}
	return s, nil
}
