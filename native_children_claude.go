package agents

import "encoding/json"

type claudeChildFrame struct {
	Type         string          `json:"type"`
	Subtype      string          `json:"subtype"`
	Session      string          `json:"session_id"`
	ParentTool   *string         `json:"parent_tool_use_id"`
	Task         string          `json:"task_id"`
	Run          string          `json:"run_id"`
	Tool         string          `json:"tool_use_id"`
	TaskType     string          `json:"task_type"`
	SubagentType string          `json:"subagent_type"`
	ParentTask   string          `json:"parent_task_id"`
	Status       string          `json:"status"`
	Usage        json.RawMessage `json:"usage"`
	Patch        struct {
		Status *string `json:"status"`
	} `json:"patch"`
	Tasks []struct {
		Task     string `json:"task_id"`
		Run      string `json:"run_id"`
		Type     string `json:"task_type"`
		Subagent string `json:"subagent_type"`
		Parent   string `json:"parent_task_id"`
	} `json:"tasks"`
	Message struct {
		Content []struct {
			Type string `json:"type"`
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"content"`
	} `json:"message"`
}

func privateNativeKey(key string) bool { return key != "" && len(key) <= 1024 }
func (r *nativeRouter) claudeRun(c *nativeChildRecord, run string) bool {
	if run == "" {
		c.value.Uncertain = true
		return c.run == "" // An unidentified event cannot modify a known run.
	}
	if !privateNativeKey(run) {
		return false
	}
	if c.run != "" && run < c.run {
		return false
	}
	if run != c.run {
		c.run = run
		c.value.RunID = newID()
		c.value.Terminal = false
		c.value.State = NativeChildUnknown
		c.value.Usage = NativeChildUsage{}
		c.value.Uncertain = true
	}
	return true
}
func (r *nativeRouter) claude(f wireFrame) ([]NativeChildEvent, bool, bool, error) {
	// Decode only allowlisted fields. A user frame may have string message.content,
	// so only assistant frames are inspected for spawning tool identifiers.
	var envelope struct {
		Type    string  `json:"type"`
		Subtype string  `json:"subtype"`
		Session string  `json:"session_id"`
		Parent  *string `json:"parent_tool_use_id"`
	}
	if json.Unmarshal(f.raw, &envelope) != nil {
		return nil, false, false, typed(ErrProtocolFailure, "malformed Claude observation")
	}
	if envelope.Type == "system" && envelope.Subtype == "init" {
		if !privateNativeKey(envelope.Session) {
			return nil, false, false, typed(ErrProtocolFailure, "Claude initialization has no conversation identifier")
		}
		if r.root != "" && r.root != envelope.Session {
			return nil, false, false, typed(ErrConversationLost, "Claude unexpectedly changed conversations")
		}
		r.root = envelope.Session
	}
	// Main results must retain the collector's fail-closed conversation check.
	// Child/unrelated frames can be filtered, but silently swallowing a malformed
	// main terminal would leave the active turn waiting for another result.
	if envelope.Type == "result" && envelope.Parent == nil && (envelope.Session == "" || r.root != "" && envelope.Session != r.root) {
		return nil, false, false, typed(ErrProtocolFailure, "Claude result conversation mismatch")
	}
	if r.root == "" || envelope.Session != r.root {
		return nil, true, false, nil
	}
	childKind := envelope.Type == "system" && (envelope.Subtype == "task_started" || envelope.Subtype == "task_progress" || envelope.Subtype == "task_updated" || envelope.Subtype == "task_notification" || envelope.Subtype == "background_tasks_changed")
	if !childKind {
		if envelope.Type == "assistant" {
			var p claudeChildFrame
			if json.Unmarshal(f.raw, &p) != nil {
				return nil, false, false, typed(ErrProtocolFailure, "malformed Claude assistant observation")
			}
			var origin nativeOrigin
			parent := ""
			if p.ParentTool == nil {
				parent = r.root
				if r.active != nil && !r.active.ended {
					origin = nativeOrigin{task: r.active.request.TaskID, correlation: r.active.request.Correlation}
				}
			}
			if p.ParentTool != nil {
				for _, c := range r.children {
					if c.known && c.originTool == *p.ParentTool {
						origin = nativeOrigin{task: c.value.TaskID, correlation: c.value.Correlation}
						parent = c.key
						break
					}
				}
			}
			for _, block := range p.Message.Content {
				if block.Type == "tool_use" && block.Name == "Agent" && privateNativeKey(block.ID) {
					if len(r.toolOrigins) >= nativeOriginLimit {
						return nil, false, false, ErrNativeChildOverflow
					}
					r.toolOrigins[block.ID] = origin
					r.toolParents[block.ID] = parent
				}
			}
		}
		if envelope.Parent != nil {
			return nil, true, false, nil
		}
		return nil, false, envelope.Type == "result", nil
	}
	var p claudeChildFrame
	if json.Unmarshal(f.raw, &p) != nil {
		return nil, true, false, typed(ErrProtocolFailure, "malformed Claude child observation")
	}
	var updates []NativeChildEvent
	if p.Subtype == "background_tasks_changed" {
		live := make(map[string]bool)
		for _, task := range p.Tasks {
			if task.Type != "local_agent" || task.Subagent == "main-session" {
				continue
			}
			if !privateNativeKey(task.Task) || (task.Run != "" && !privateNativeKey(task.Run)) || (task.Parent != "" && !privateNativeKey(task.Parent)) {
				return nil, true, false, typed(ErrProtocolFailure, "invalid Claude child identity")
			}
			c, err := r.child(task.Task)
			if err != nil {
				return nil, true, false, err
			}
			c.known = true
			live[task.Task] = true
			if !r.claudeRun(c, task.Run) {
				continue
			}
			live[task.Task] = true
			yes := true
			c.value.Live = &yes
			r.parent(c, task.Parent, false)
			// Membership alone establishes liveness, not running/terminal state.
			updates = append(updates, r.update("observed", c))
		}
		for key, c := range r.children {
			if c.known && !live[key] && c.value.Live != nil && *c.value.Live {
				no := false
				c.value.Live = &no
				if !c.value.Terminal {
					c.value.State = NativeChildUnknown
					c.value.Uncertain = true
				}
				updates = append(updates, r.update("observed", c))
			}
		}
		return append(updates, r.repairParents()...), true, false, nil
	}
	if !privateNativeKey(p.Task) || (p.Run != "" && !privateNativeKey(p.Run)) || (p.ParentTask != "" && !privateNativeKey(p.ParentTask)) {
		return nil, true, false, typed(ErrProtocolFailure, "invalid Claude child identity")
	}
	// Explicitly non-agent tasks never become children, even with an Agent-like
	// description. Later progress without task_type must not resurrect them.
	if p.SubagentType == "main-session" || p.TaskType != "" && p.TaskType != "local_agent" {
		return nil, true, false, nil
	}
	c, err := r.child(p.Task)
	if err != nil {
		return nil, true, false, err
	}
	if p.TaskType == "local_agent" || p.SubagentType != "" {
		c.known = true
	}
	if !r.claudeRun(c, p.Run) {
		return nil, true, false, nil
	}
	if p.Tool != "" && privateNativeKey(p.Tool) {
		c.originTool = p.Tool
		if origin, ok := r.toolOrigins[p.Tool]; ok {
			r.origin(c, origin)
			r.parent(c, r.toolParents[p.Tool], r.toolParents[p.Tool] == r.root)
		}
	}
	if p.ParentTask != "" {
		r.parent(c, p.ParentTask, false)
	}
	kind := "observed"
	switch p.Subtype {
	case "task_started":
		if p.Run != "" {
			c.value.Uncertain = false
		}
		r.applyState(c, NativeChildRunning)
	case "task_progress":
		if !c.value.Terminal {
			c.value.Usage = NativeChildUsage{Scope: "run", TotalTokens: counter(object(p.Usage), "total_tokens"), ToolUses: counter(object(p.Usage), "tool_uses"), DurationMS: counter(object(p.Usage), "duration_ms")}
			r.applyState(c, NativeChildRunning)
		}
		kind = "progress"
	case "task_updated":
		if p.Patch.Status != nil {
			r.applyState(c, childState(*p.Patch.Status))
		}
	case "task_notification":
		// A same-run task_updated may establish terminal state before its
		// notification bookend supplies the final cumulative counters.
		if len(p.Usage) > 0 {
			c.value.Usage = NativeChildUsage{Scope: "run", TotalTokens: counter(object(p.Usage), "total_tokens"), ToolUses: counter(object(p.Usage), "tool_uses"), DurationMS: counter(object(p.Usage), "duration_ms")}
		}
		r.applyState(c, childState(p.Status))
	}
	if c.value.Terminal {
		kind = "terminal"
	}
	if c.known {
		updates = append(updates, r.update(kind, c))
	}
	return append(updates, r.repairParents()...), true, false, nil
}
