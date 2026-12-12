package agents

import (
	"encoding/json"
	"testing"
)

func assertNativeChildAncestryAcyclic(t *testing.T, rows []NativeChild) {
	t.Helper()
	byID := make(map[string]NativeChild, len(rows))
	for _, c := range rows {
		byID[c.ChildID] = c
		if !c.AncestryKnown && c.ParentChildID != "" {
			t.Fatalf("unknown ancestry retained parent: %+v", c)
		}
	}
	for _, c := range rows {
		visited := map[string]bool{}
		for current := c; current.ChildID != ""; current = byID[current.ParentChildID] {
			if visited[current.ChildID] {
				t.Fatalf("public ancestry cycle at %+v in %+v", current, rows)
			}
			visited[current.ChildID] = true
			if !current.AncestryKnown {
				break
			}
		}
	}
}

// These conflicting synthetic observations challenge defensive normalization;
// they do not assert that the pinned ordinary producers normally emit cycles.
func TestNativeChildContradictoryAncestryNeverPublishesCycle(t *testing.T) {
	tests := []struct {
		name             string
		edges            [][2]string
		knownViaActivity string
		final            [2]string
		conflict         string
		count            int
	}{
		{name: "known pair", edges: [][2]string{{"A", "private-root"}, {"B", "A"}}, final: [2]string{"A", "B"}, conflict: "A", count: 2},
		{name: "known longer chain", edges: [][2]string{{"A", "private-root"}, {"B", "A"}, {"C", "B"}}, final: [2]string{"A", "C"}, conflict: "A", count: 3},
		{name: "known self", edges: [][2]string{{"A", "private-root"}}, final: [2]string{"A", "A"}, conflict: "A", count: 1},
		{name: "unknown self", final: [2]string{"A", "A"}, conflict: "A", count: 0},
		{name: "deferred pair", edges: [][2]string{{"A", "B"}, {"B", "A"}}, knownViaActivity: "A", final: [2]string{"B", "A"}, conflict: "B", count: 2},
		{name: "deferred longer cycle", edges: [][2]string{{"A", "B"}, {"B", "C"}, {"C", "A"}}, knownViaActivity: "A", final: [2]string{"C", "A"}, conflict: "C", count: 2},
		{name: "repaired known parent", edges: [][2]string{{"A", "private-root"}, {"B", "C"}, {"C", "A"}}, final: [2]string{"A", "B"}, conflict: "A", count: 3},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := parserRouter(Codex)
			edge := func(link [2]string) {
				body, _ := json.Marshal(map[string]any{"thread": map[string]any{"id": link[0], "parentThreadId": link[1]}})
				parseChild(t, r, "thread/started", string(body))
				assertNativeChildAncestryAcyclic(t, r.snapshot().Children)
			}
			for _, link := range test.edges {
				edge(link)
			}
			if test.knownViaActivity != "" {
				body, _ := json.Marshal(map[string]any{"threadId": r.root, "item": map[string]any{"type": "subAgentActivity", "agentThreadId": test.knownViaActivity, "kind": "started"}})
				parseChild(t, r, "item/completed", string(body))
				assertNativeChildAncestryAcyclic(t, r.snapshot().Children)
			}
			edge(test.final)
			c := r.children[test.conflict].value
			if c.AncestryKnown || c.ParentChildID != "" || !c.Uncertain {
				t.Fatalf("conflict was published as known ancestry: %+v", c)
			}
			if len(r.snapshot().Children) != test.count {
				t.Fatalf("child visibility changed: %+v", r.snapshot())
			}
			// Deferred repair must not undo rejection through its known-parent path.
			r.repairParents()
			assertNativeChildAncestryAcyclic(t, r.snapshot().Children)
			c = r.children[test.conflict].value
			if c.AncestryKnown || c.ParentChildID != "" || !c.Uncertain {
				t.Fatalf("repair accepted contradiction: %+v", c)
			}
		})
	}
}

func TestNativeChildDeferredAncestryCanRecoverWithoutCycle(t *testing.T) {
	r := parserRouter(Codex)
	for _, link := range [][2]string{{"C", "B"}, {"B", "A"}, {"A", "private-root"}} {
		body, _ := json.Marshal(map[string]any{"thread": map[string]any{"id": link[0], "parentThreadId": link[1]}})
		parseChild(t, r, "thread/started", string(body))
		assertNativeChildAncestryAcyclic(t, r.snapshot().Children)
	}
	if len(r.snapshot().Children) != 3 {
		t.Fatal("valid deferred tree not repaired")
	}
	for _, c := range r.snapshot().Children {
		if !c.AncestryKnown {
			t.Fatalf("valid ancestry lost: %+v", c)
		}
	}
	parseChild(t, r, "thread/started", `{"thread":{"id":"A","parentThreadId":"C"}}`)
	if r.children["A"].value.AncestryKnown {
		t.Fatal("known-parent loop accepted")
	}
	parseChild(t, r, "thread/started", `{"thread":{"id":"A","parentThreadId":"private-root"}}`)
	assertNativeChildAncestryAcyclic(t, r.snapshot().Children)
	if !r.children["A"].value.AncestryKnown || r.children["A"].value.ParentChildID != "" {
		t.Fatal("explicit root ancestry did not restore evidence")
	}
}
