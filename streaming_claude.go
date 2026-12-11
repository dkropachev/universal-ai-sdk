package agents

import "encoding/json"

// Claude emits complete content blocks in addition to raw deltas. Track block
// identity so snapshots replace streamed text; never append a snapshot twice.
type claudeOutput struct {
	output    *nativeOutput
	message   string
	index     int
	blocks    map[int]string
	toolKinds map[string]string
	nextBlock map[string]int
}

func newClaudeOutput(emit func(Event)) *claudeOutput {
	return &claudeOutput{output: newNativeOutput(emit), blocks: make(map[int]string), toolKinds: make(map[string]string), nextBlock: make(map[string]int)}
}

type claudeContent struct {
	Type      string `json:"type"`
	Text      string `json:"text"`
	ID        string `json:"id"`
	ToolUseID string `json:"tool_use_id"`
	IsError   bool   `json:"is_error"`
}

func (c *claudeOutput) consume(raw json.RawMessage) error {
	var f struct {
		Type      string `json:"type"`
		Error     string `json:"error"`
		ToolUseID string `json:"tool_use_id"`
		Event     struct {
			Type    string `json:"type"`
			Index   int    `json:"index"`
			Message struct {
				ID string `json:"id"`
			} `json:"message"`
			Block claudeContent `json:"content_block"`
			Delta struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"delta"`
		} `json:"event"`
		Message struct {
			ID      string          `json:"id"`
			Content json.RawMessage `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal(raw, &f); err != nil {
		return err
	}
	// The pinned SDK marks synthetic provider/API diagnostics with error.
	// Their content is not a model answer, even though the frame is assistant.
	if f.Type == "assistant" && f.Error != "" {
		return nil
	}
	var content []claudeContent
	// Replayed user messages can contain a string rather than content blocks.
	if len(f.Message.Content) > 0 && f.Message.Content[0] == '[' {
		if err := json.Unmarshal(f.Message.Content, &content); err != nil {
			return err
		}
	}
	switch f.Type {
	case "stream_event":
		switch f.Event.Type {
		case "message_start":
			c.message = f.Event.Message.ID
			c.blocks = make(map[int]string)
		case "content_block_start":
			c.index = f.Event.Index
			c.blocks[c.index] = f.Event.Block.Type
			if f.Event.Block.Type == "tool_use" && f.Event.Block.ID != "" {
				c.toolKinds[f.Event.Block.ID] = "tool"
				c.output.progress(f.Event.Block.ID, "tool", "started")
			}
		case "content_block_delta":
			if c.message != "" && c.blocks[f.Event.Index] == "text" && f.Event.Delta.Type == "text_delta" {
				c.output.output(EventOutputDelta, c.message, f.Event.Index, f.Event.Delta.Text, "")
			}
		}
	case "assistant":
		if f.Message.ID == "" {
			break
		}
		for i, b := range content {
			index := i
			if len(content) == 1 {
				// Without partial events, consecutive singleton frames are
				// successive completed blocks of the same native message.
				index = c.nextBlock[f.Message.ID]
				if f.Message.ID == c.message && c.blocks[c.index] == b.Type {
					index = c.index
				}
			}
			c.nextBlock[f.Message.ID] = max(c.nextBlock[f.Message.ID], index+1)
			if b.Type == "text" {
				c.output.output(EventOutputMessage, f.Message.ID, index, b.Text, "")
			} else if b.Type == "tool_use" && b.ID != "" {
				if c.toolKinds[b.ID] == "" {
					c.toolKinds[b.ID] = "tool"
					c.output.progress(b.ID, "tool", "started")
				}
			}
		}
	case "tool_progress":
		if f.ToolUseID != "" {
			c.output.progress(f.ToolUseID, "tool", "running")
		}
	case "user":
		for _, b := range content {
			if b.Type == "tool_result" && b.ToolUseID != "" {
				status := "completed"
				if b.IsError {
					status = "failed"
				}
				c.output.progress(b.ToolUseID, "tool", status)
			}
		}
	}
	return nil
}
