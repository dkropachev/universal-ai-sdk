package agents

import "encoding/json"

type codexChildFrame struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
	Thread   struct {
		ID      string          `json:"id"`
		Parent  *string         `json:"parentThreadId"`
		Session string          `json:"sessionId"`
		Source  json.RawMessage `json:"source"`
	} `json:"thread"`
	Status struct {
		Type string `json:"type"`
	} `json:"status"`
	Turn struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	} `json:"turn"`
	TokenUsage struct {
		Total json.RawMessage `json:"total"`
	} `json:"tokenUsage"`
	Item struct {
		Type      string   `json:"type"`
		ID        string   `json:"id"`
		Tool      string   `json:"tool"`
		Sender    string   `json:"senderThreadId"`
		Receivers []string `json:"receiverThreadIds"`
		States    map[string]struct {
			Status string `json:"status"`
		} `json:"agentsStates"`
		Agent string `json:"agentThreadId"`
		Kind  string `json:"kind"`
	} `json:"item"`
}

func (r *nativeRouter) knownThread(key string) bool {
	return key == r.root && key != "" || r.children[key] != nil && r.children[key].known
}
func (r *nativeRouter) codexRun(c *nativeChildRecord, turn string, start bool) (bool, error) {
	if !privateNativeKey(turn) {
		c.value.Uncertain = true
		return c.run == "", nil
	}
	if c.run == turn {
		return true, nil
	}
	if c.runs[turn] {
		return false, nil
	} // A late terminal/start of an older known run.
	if !start && c.run != "" {
		c.value.Uncertain = true
		return false, nil
	}
	if len(c.runs) >= nativeChildRunLimit {
		return false, ErrNativeChildOverflow
	}
	c.runs[turn] = true
	c.run = turn
	c.value.RunID = newID()
	c.value.State = NativeChildUnknown
	c.value.Terminal = false
	c.value.Usage = NativeChildUsage{}
	c.value.Uncertain = !start
	return true, nil
}
func (r *nativeRouter) codex(f wireFrame) ([]NativeChildEvent, bool, bool, error) {
	// Notification payloads are method-specific unions. Unrelated methods such
	// as remote-control and MCP startup use status:string, not ThreadStatus.
	// Leave those frames to the existing parent collector without child decoding.
	switch f.Method {
	case "item/started", "item/completed", "thread/started", "turn/started", "turn/completed", "thread/status/changed", "thread/tokenUsage/updated", "thread/closed":
	default:
		return nil, false, false, nil
	}
	var p codexChildFrame
	if json.Unmarshal(f.Params, &p) != nil {
		return nil, false, false, typed(ErrProtocolFailure, "malformed Codex observation")
	}
	var updates []NativeChildEvent
	if p.Item.Type == "collabAgentToolCall" && (f.Method == "item/started" || f.Method == "item/completed") {
		if !r.knownThread(p.Item.Sender) {
			return nil, true, false, nil
		}
		for _, key := range p.Item.Receivers {
			if key == r.root {
				continue
			}
			if !privateNativeKey(key) {
				return nil, true, false, typed(ErrProtocolFailure, "invalid Codex child identity")
			}
			c := r.children[key]
			if p.Item.Tool == "spawnAgent" {
				var err error
				c, err = r.child(key)
				if err != nil {
					return nil, true, false, err
				}
				c.known = true
				r.parent(c, p.Item.Sender, p.Item.Sender == r.root)
				if p.Item.Sender == r.root {
					if p.TurnID != "" && !privateNativeKey(p.TurnID) {
						return nil, true, false, typed(ErrProtocolFailure, "invalid Codex origin identity")
					}
					c.originTurn = p.TurnID
					r.origin(c, r.origins[p.TurnID])
				} else if parent := r.children[p.Item.Sender]; parent != nil {
					r.origin(c, nativeOrigin{task: parent.value.TaskID, correlation: parent.value.Correlation})
				}
			}
			if c == nil || !c.known {
				continue
			}
			if state, ok := p.Item.States[key]; ok {
				// agentsStates is last-known status, not a terminal for a different,
				// currently identified child turn. Preserve that distinction.
				if c.run == "" {
					r.applyState(c, childState(state.Status))
				} else if !c.value.Terminal {
					c.value.Uncertain = true
				}
			}
			kind := "observed"
			if c.value.Terminal {
				kind = "terminal"
			}
			updates = append(updates, r.update(kind, c))
		}
		return append(updates, r.repairParents()...), true, false, nil
	}
	if p.Item.Type == "subAgentActivity" && (f.Method == "item/started" || f.Method == "item/completed") {
		if !r.knownThread(p.ThreadID) || !privateNativeKey(p.Item.Agent) || p.Item.Agent == r.root {
			return nil, true, false, nil
		}
		c, err := r.child(p.Item.Agent)
		if err != nil {
			return nil, true, false, err
		}
		c.known = true
		if p.Item.Kind == "started" {
			if p.TurnID != "" && !privateNativeKey(p.TurnID) {
				return nil, true, false, typed(ErrProtocolFailure, "invalid Codex origin identity")
			}
			c.originTurn = p.TurnID
			r.origin(c, r.origins[p.TurnID])
		}
		// An activity's initiating thread is not necessarily the child's parent.
		if c.run == "" {
			switch p.Item.Kind {
			case "started", "interacted":
				r.applyState(c, NativeChildRunning)
			case "completed":
				r.applyState(c, NativeChildCompleted)
			case "interrupted":
				r.applyState(c, NativeChildInterrupted)
			}
		}
		kind := "observed"
		if c.value.Terminal {
			kind = "terminal"
		}
		return []NativeChildEvent{r.update(kind, c)}, true, false, nil
	}
	if f.Method == "thread/started" && p.Thread.ID != "" && p.Thread.ID != r.root {
		if !privateNativeKey(p.Thread.ID) || (p.Thread.Session != "" && !privateNativeKey(p.Thread.Session)) || (p.Thread.Parent != nil && *p.Thread.Parent != "" && !privateNativeKey(*p.Thread.Parent)) {
			return nil, true, false, typed(ErrProtocolFailure, "invalid Codex child identity")
		}
		c, err := r.child(p.Thread.ID)
		if err != nil {
			return nil, true, false, err
		}
		c.session = p.Thread.Session
		if p.Thread.Parent == nil && len(p.Thread.Source) > 0 {
			// SessionSource can also be a string; inspect only the object shape.
			var source struct {
				SubAgent struct {
					Spawn struct {
						Parent string `json:"parent_thread_id"`
					} `json:"thread_spawn"`
				} `json:"subAgent"`
			}
			if json.Unmarshal(p.Thread.Source, &source) == nil && privateNativeKey(source.SubAgent.Spawn.Parent) {
				p.Thread.Parent = &source.SubAgent.Spawn.Parent
			}
		}
		if p.Thread.Parent != nil {
			r.parent(c, *p.Thread.Parent, *p.Thread.Parent == r.root)
			if r.knownThread(*p.Thread.Parent) {
				c.known = true
			}
		}
		if c.known {
			updates = append(updates, r.update("observed", c))
		}
		return append(updates, r.repairParents()...), true, false, nil
	}
	if p.ThreadID != "" && p.ThreadID != r.root {
		if !privateNativeKey(p.ThreadID) {
			return nil, true, false, typed(ErrProtocolFailure, "invalid Codex child identity")
		}
		switch f.Method {
		case "turn/started", "turn/completed", "thread/status/changed", "thread/tokenUsage/updated", "thread/closed":
		default:
			return nil, true, false, nil
		}
		c, err := r.child(p.ThreadID)
		if err != nil {
			return nil, true, false, err
		}
		kind := "observed"
		switch f.Method {
		case "turn/started", "turn/completed":
			apply, err := r.codexRun(c, p.Turn.ID, f.Method == "turn/started")
			if err != nil {
				return nil, true, false, err
			}
			if !apply {
				return nil, true, false, nil
			}
			if f.Method == "turn/started" {
				r.applyState(c, NativeChildRunning)
			} else {
				r.applyState(c, childState(p.Turn.Status))
			}
		case "thread/tokenUsage/updated":
			// Token totals are cumulative per thread, not a per-run breakdown. They
			// remain observations and never enter the parent's cumulative accounting.
			if c.run != "" && p.TurnID != c.run {
				c.value.Uncertain = true
				break
			}
			c.value.Usage.Scope = "thread"
			c.value.Usage.TotalTokens = counter(object(p.TokenUsage.Total), "totalTokens")
			kind = "progress"
		case "thread/status/changed":
			if !c.value.Terminal {
				c.value.State = childState(p.Status.Type)
			}
			if p.Status.Type == "notLoaded" {
				c.value.Uncertain = true
			}
		case "thread/closed":
			c.value.ObservationLost = true
			if !c.value.Terminal {
				c.value.State = NativeChildUnknown
				c.value.Uncertain = true
			}
		}
		if c.value.Terminal {
			kind = "terminal"
		}
		if c.known {
			updates = append(updates, r.update(kind, c))
		}
		return updates, true, false, nil
	}
	// Historical parent events can carry child activity above, but cannot reach a
	// newer parent's text/accounting collector through this turn filter.
	if r.active != nil && r.active.turn != "" {
		turn := p.TurnID
		if turn == "" {
			turn = p.Turn.ID
		}
		if turn != "" && turn != r.active.turn {
			return nil, true, false, nil
		}
	}
	return nil, false, f.Method == "turn/completed" && r.active != nil && r.active.turn != "" && p.Turn.ID == r.active.turn, nil
}
