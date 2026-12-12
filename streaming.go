package agents

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"sync"
)

const (
	EventOutputDelta    = "output.delta"
	EventOutputMessage  = "output.message"
	EventNativeProgress = "native.progress"
)

// OutputEvent is either an append (output.delta) or an authoritative replacement
// of one message block (output.message). MessageID is host-generated and scoped
// to a task. Blocks use zero-based indexes. Phase can be unknown, commentary,
// partial_answer or final_answer; not every harness supplies a phase.
// Wait's Result.Text remains the authoritative final answer for the whole task.
type OutputEvent struct {
	MessageID  string `json:"messageId"`
	BlockIndex int    `json:"blockIndex"`
	Text       string `json:"text"`
	Phase      string `json:"phase"`
}

// NativeProgressEvent contains metadata only. ID correlates a native operation
// within one task; it is unrelated to Go MCP tool.call callIds. Kind and Status
// are normalized SDK values, never native arguments, output or error messages.
type NativeProgressEvent struct {
	ID     string `json:"id"`
	Kind   string `json:"kind"`
	Status string `json:"status"`
}

var (
	ErrStreamBackpressure = typed(ErrBackpressure, "native output event buffer exceeded")
	ErrStreamHandler      = errors.New("native output event callback panicked")
)

// Bounds apply to pending native output/progress only, not model result storage.
const streamEventLimit = 256
const streamByteLimit = 1 << 20

type streamDelivery struct {
	ctx    context.Context
	cancel context.CancelFunc
	emit   func(Event)
	queue  chan Event
	done   chan struct{}
	mu     sync.Mutex
	bytes  int
	err    error
	closed bool
}

func newStreamDelivery(ctx context.Context, cancel context.CancelFunc, emit func(Event)) *streamDelivery {
	d := &streamDelivery{ctx: ctx, cancel: cancel, emit: emit, queue: make(chan Event, streamEventLimit), done: make(chan struct{})}
	go d.run()
	return d
}

func (d *streamDelivery) fail(err error) {
	d.mu.Lock()
	if d.err == nil {
		d.err = err
	}
	d.mu.Unlock()
	d.cancel()
}

func (d *streamDelivery) send(e Event) {
	d.mu.Lock()
	if d.closed || d.err != nil || d.ctx.Err() != nil {
		d.mu.Unlock()
		return
	}
	if len(d.queue) == cap(d.queue) || len(e.Data) > streamByteLimit-d.bytes {
		d.mu.Unlock()
		d.fail(ErrStreamBackpressure)
		return
	}
	d.bytes += len(e.Data)
	d.queue <- e
	d.mu.Unlock()
}

func (d *streamDelivery) run() {
	defer close(d.done)
	for {
		select {
		case <-d.ctx.Done():
			return
		case e, ok := <-d.queue:
			if !ok || d.ctx.Err() != nil {
				return
			}
			d.mu.Lock()
			d.bytes -= len(e.Data)
			d.mu.Unlock()
			if err := callStreamHandler(d.emit, e); err != nil {
				d.fail(err)
				return
			}
		}
	}
}

func callStreamHandler(emit func(Event), e Event) (err error) {
	defer func() {
		if recover() != nil {
			err = ErrStreamHandler
		}
	}()
	emit(e)
	return nil
}

func (d *streamDelivery) finish() error {
	d.mu.Lock()
	d.closed = true
	close(d.queue)
	d.mu.Unlock()
	select {
	case <-d.done:
	case <-d.ctx.Done():
	}
	d.mu.Lock()
	err := d.err
	d.mu.Unlock()
	return errors.Join(err, d.ctx.Err())
}

type outputBlock struct {
	text      strings.Builder
	completed bool
}
type outputMessage struct {
	id, phase string
	blocks    map[int]*outputBlock
}
type nativeOutput struct {
	emit       func(Event)
	messages   map[string]*outputMessage
	operations map[string]string
	latest     string
}

func newNativeOutput(emit func(Event)) *nativeOutput {
	return &nativeOutput{emit: emit, messages: make(map[string]*outputMessage), operations: make(map[string]string)}
}

func (o *nativeOutput) message(key string) *outputMessage {
	m := o.messages[key]
	if m == nil {
		m = &outputMessage{id: newID(), phase: "unknown", blocks: make(map[int]*outputBlock)}
		o.messages[key] = m
	}
	return m
}

func outputPhase(phase string) string {
	switch phase {
	case "commentary", "partial_answer", "final_answer":
		return phase
	default:
		return "unknown"
	}
}

func (o *nativeOutput) output(kind, key string, block int, text, phase string) {
	m := o.message(key)
	if phase != "" {
		m.phase = outputPhase(phase)
	}
	b := m.blocks[block]
	if b == nil {
		b = &outputBlock{}
		m.blocks[block] = b
	}
	if kind == EventOutputDelta {
		if b.completed {
			return
		}
		b.text.WriteString(text)
	} else {
		b.text.Reset()
		b.text.WriteString(text)
		b.completed = true
	}
	o.latest = key
	data, _ := json.Marshal(OutputEvent{MessageID: m.id, BlockIndex: block, Text: text, Phase: m.phase})
	o.emit(Event{Type: kind, Data: data})
}

func (o *nativeOutput) text(key string) string {
	m := o.message(key)
	indexes := make([]int, 0, len(m.blocks))
	for i := range m.blocks {
		indexes = append(indexes, i)
	}
	sort.Ints(indexes)
	var text strings.Builder
	size := 0
	for _, i := range indexes {
		size += m.blocks[i].text.Len()
	}
	text.Grow(size)
	for _, i := range indexes {
		text.WriteString(m.blocks[i].text.String())
	}
	return text.String()
}

func (o *nativeOutput) progress(key, kind, status string) {
	id := o.operations[key]
	if id == "" {
		id = newID()
		o.operations[key] = id
	}
	data, _ := json.Marshal(NativeProgressEvent{ID: id, Kind: kind, Status: status})
	o.emit(Event{Type: EventNativeProgress, Data: data})
}
