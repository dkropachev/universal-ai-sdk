package agents

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"time"
)

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}
type wireFrame struct {
	JSONRPC   string          `json:"jsonrpc,omitempty"`
	ID        json.RawMessage `json:"id,omitempty"`
	Method    string          `json:"method,omitempty"`
	Params    json.RawMessage `json:"params,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *rpcError       `json:"error,omitempty"`
	Type      string          `json:"type,omitempty"`
	RequestID string          `json:"request_id,omitempty"`
	Request   json.RawMessage `json:"request,omitempty"`
	Response  json.RawMessage `json:"response,omitempty"`
	raw       json.RawMessage
}

// A dedicated reader dispatches replies and callbacks without executing user code.
// A bounded event backlog fails the connection instead of silently losing usage.
type connection struct {
	cmd            *exec.Cmd
	stdin          io.WriteCloser
	stdout         io.ReadCloser
	mu             sync.Mutex
	writeMu        sync.Mutex
	pending        map[string]chan wireFrame
	callbacks      map[string]context.CancelFunc
	next           uint64
	events         chan wireFrame
	done           chan struct{}
	exited         chan struct{}
	closeDone      chan struct{}
	closeOnce      sync.Once
	err            error
	rpc            bool
	handler        func(context.Context, wireFrame) (any, error)
	ctx            context.Context
	cancel         context.CancelFunc
	maximum        int
	callbackParent context.Context
}

func openConnection(executable string, args, env []string, cwd string, rpc bool, maximum int, handler func(context.Context, wireFrame) (any, error)) (*connection, error) {
	ctx, cancel := context.WithCancel(context.Background())
	c := &connection{rpc: rpc, ctx: ctx, cancel: cancel, pending: make(map[string]chan wireFrame), callbacks: make(map[string]context.CancelFunc), events: make(chan wireFrame, 256), done: make(chan struct{}), exited: make(chan struct{}), closeDone: make(chan struct{}), handler: handler, maximum: maximum}
	if c.maximum <= 0 {
		c.maximum = 16 << 20
	}
	c.cmd = exec.Command(executable, args...)
	c.cmd.Env = env
	c.cmd.Dir = cwd
	configureProcess(c.cmd)
	// Native diagnostics may contain credentials. Drain without retaining them.
	c.cmd.Stderr = io.Discard
	var err error
	c.stdin, err = c.cmd.StdinPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		c.stdin.Close()
		cancel()
		return nil, err
	}
	c.stdout = reader
	c.cmd.Stdout = writer
	if err = c.cmd.Start(); err != nil {
		reader.Close()
		writer.Close()
		c.stdin.Close()
		cancel()
		return nil, typed(ErrUnavailable, "start native harness failed; check installed runtime and OS dependencies")
	}
	writer.Close()
	go func() { _ = c.cmd.Wait(); close(c.exited) }()
	go c.read(reader)
	return c, nil
}

func (c *connection) fail(err error) {
	c.mu.Lock()
	if c.err == nil {
		c.err = err
	}
	c.mu.Unlock()
	c.cancel()
	go c.close()
}
func (c *connection) failure() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	return typed(ErrConversationLost, "native connection lost; start a new agent explicitly")
}
func (c *connection) send(value any) error { return c.sendContext(c.ctx, value) }

// Request-scoped replies can wait behind another writer. Check their context
// under the writer lock immediately before starting the irreversible OS write.
func (c *connection) sendContext(ctx context.Context, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return typed(ErrProtocolFailure, "cannot encode native protocol frame")
	}
	data = append(data, '\n')
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.ctx.Err() != nil {
		return c.failure()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	_, err = c.stdin.Write(data)
	if err != nil {
		err = typed(ErrProtocolFailure, "native protocol write failed; conversation cannot continue")
		c.fail(err)
	}
	return err
}
func (c *connection) call(ctx context.Context, method string, params, result any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	c.next++
	id := strconv.FormatUint(c.next, 10)
	reply := make(chan wireFrame, 1)
	c.pending[id] = reply
	c.mu.Unlock()
	defer func() { c.mu.Lock(); delete(c.pending, id); c.mu.Unlock() }()
	var frame any
	if c.rpc {
		frame = map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(id), "method": method, "params": params}
	} else {
		request := map[string]any{"subtype": method}
		if params != nil {
			data, _ := json.Marshal(params)
			_ = json.Unmarshal(data, &request)
			request["subtype"] = method
		}
		frame = map[string]any{"type": "control_request", "request_id": id, "request": request}
	}
	// The reader remains live even if a callback is waiting for this reply.
	if err := c.send(frame); err != nil {
		return err
	}
	select {
	case f := <-reply:
		if f.Error != nil {
			return &nativeRPCError{code: f.Error.Code, method: method}
		}
		if result != nil {
			if err := json.Unmarshal(f.Result, result); err != nil {
				return typed(ErrProtocolFailure, "invalid native response")
			}
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.failure()
	}
}
func (c *connection) notify(method string, params any) error {
	return c.send(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

func (c *connection) read(reader io.ReadCloser) {
	defer reader.Close()
	defer close(c.done)
	defer close(c.events)
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, min(64<<10, c.maximum)), c.maximum)
	for scanner.Scan() {
		var f wireFrame
		// Claude's assistant.error is a string discriminator, while RPC errors
		// are objects. Decode the transport envelope before interpreting error.
		var envelope struct {
			*wireFrame
			Error json.RawMessage `json:"error"`
		}
		envelope.wireFrame = &f
		if err := json.Unmarshal(scanner.Bytes(), &envelope); err != nil {
			c.fail(typed(ErrProtocolFailure, "malformed native JSON frame"))
			return
		}
		if c.rpc && len(envelope.Error) > 0 {
			if err := json.Unmarshal(envelope.Error, &f.Error); err != nil {
				c.fail(typed(ErrProtocolFailure, "malformed native RPC error"))
				return
			}
		}
		f.raw = append(json.RawMessage(nil), scanner.Bytes()...)
		if !c.rpc {
			if f.Type == "" {
				c.fail(typed(ErrProtocolFailure, "native frame has no type"))
				return
			}
			switch f.Type {
			case "control_response":
				var response struct {
					Subtype   string          `json:"subtype"`
					RequestID string          `json:"request_id"`
					Response  json.RawMessage `json:"response"`
				}
				if json.Unmarshal(f.Response, &response) != nil || response.RequestID == "" {
					c.fail(typed(ErrProtocolFailure, "malformed native control response"))
					return
				}
				f.ID = json.RawMessage(response.RequestID)
				f.Result = response.Response
				if response.Subtype != "success" {
					f.Error = &rpcError{Code: -1}
				}
				c.deliver(string(f.ID), f)
				continue
			case "control_request":
				c.callback(f.RequestID, f)
				continue
			case "control_cancel_request":
				c.cancelCallback(f.RequestID)
				continue
			case "keep_alive":
				continue
			}
		} else {
			hasID := len(f.ID) > 0 && string(f.ID) != "null"
			key, valid := rpcIDKey(f.ID)
			if hasID && !valid {
				c.fail(typed(ErrProtocolFailure, "malformed native RPC identifier"))
				return
			}
			if len(f.Result) > 0 && f.Error != nil {
				c.fail(typed(ErrProtocolFailure, "native RPC response contains both result and error"))
				return
			}
			if f.Method != "" && hasID {
				c.callback(key, f)
				continue
			}
			if f.Method == "" {
				if !hasID || (len(f.Result) == 0 && f.Error == nil) {
					c.fail(typed(ErrProtocolFailure, "malformed native RPC response"))
					return
				}
				c.deliver(key, f)
				continue
			}
			if f.Method == "serverRequest/resolved" {
				var resolved struct {
					ThreadID  string          `json:"threadId"`
					RequestID json.RawMessage `json:"requestId"`
				}
				if json.Unmarshal(f.Params, &resolved) != nil || resolved.ThreadID == "" {
					c.fail(typed(ErrProtocolFailure, "malformed native request resolution"))
					return
				}
				resolvedKey, ok := rpcIDKey(resolved.RequestID)
				if !ok {
					c.fail(typed(ErrProtocolFailure, "malformed native request resolution"))
					return
				}
				c.cancelCallback(resolvedKey)
				continue
			}
		}
		select {
		case c.events <- f:
		default:
			c.fail(typed(ErrBackpressure, "native event backlog exceeded; conversation cannot continue"))
			return
		}
	}
	if scanner.Err() != nil {
		c.fail(typed(ErrProtocolFailure, "native protocol read failed or frame exceeded limit"))
		return
	}
	c.fail(typed(ErrConversationLost, "native protocol ended; conversation cannot continue"))
}
func (c *connection) deliver(id string, f wireFrame) {
	c.mu.Lock()
	ch := c.pending[id]
	c.mu.Unlock()
	if ch != nil {
		select {
		case ch <- f:
		default:
			c.fail(typed(ErrProtocolFailure, "duplicate native response"))
		}
	}
}

// An idle callback may use connection-scoped controls, but cannot acquire a
// later message's tools or input handlers after delayed dispatch.
type idleCallbackKey struct{}

// Capture the active message at frame intake, before callback goroutines can
// be delayed until another turn. Startup callbacks retain connection scope.
func (c *connection) beginMessageCallbacks(ctx context.Context) {
	c.mu.Lock()
	c.callbackParent = ctx
	c.mu.Unlock()
}
func (c *connection) endMessageCallbacks(ctx context.Context) {
	c.mu.Lock()
	if c.callbackParent == ctx {
		c.callbackParent = nil
	}
	c.mu.Unlock()
}

func (c *connection) callback(id string, f wireFrame) {
	if id == "" {
		c.fail(typed(ErrProtocolFailure, "native callback has no id"))
		return
	}
	c.mu.Lock()
	parent := c.callbackParent
	if parent == nil {
		parent = context.WithValue(c.ctx, idleCallbackKey{}, true)
	}
	ctx, cancel := context.WithCancel(parent)
	if _, ok := c.callbacks[id]; ok {
		c.mu.Unlock()
		cancel()
		c.fail(typed(ErrProtocolFailure, "duplicate native callback"))
		return
	}
	c.callbacks[id] = cancel
	c.mu.Unlock()
	go func() {
		defer cancel()
		defer func() { c.mu.Lock(); delete(c.callbacks, id); c.mu.Unlock() }()
		var value any
		var err error
		if c.handler == nil {
			err = typed(ErrProtocolFailure, "unsupported callback")
		} else {
			func() {
				defer func() {
					if recover() != nil {
						value = nil
						err = typed(ErrProtocolFailure, "native callback panicked")
					}
				}()
				value, err = c.handler(ctx, f)
			}()
		}
		if ctx.Err() != nil {
			return
		}
		var reply any
		if c.rpc {
			m := map[string]any{"jsonrpc": "2.0", "id": f.ID, "result": value}
			if err != nil {
				delete(m, "result")
				m["error"] = &rpcError{Code: -32601, Message: "unsupported or failed callback"}
			}
			reply = m
		} else {
			response := map[string]any{"subtype": "success", "request_id": f.RequestID, "response": value}
			if err != nil {
				delete(response, "response")
				response["subtype"] = "error"
				response["error"] = "unsupported or failed callback"
			}
			reply = map[string]any{"type": "control_response", "response": response}
		}
		_ = c.sendContext(ctx, reply)
	}()
}

func (c *connection) close() {
	c.closeOnce.Do(func() {
		c.cancel()
		_ = c.stdin.Close()
		terminateProcess(c.cmd)
		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-c.exited:
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
		}
		// Kill the group even if the parent exited, since descendants may retain pipes.
		killProcess(c.cmd)
		<-c.exited
		_ = c.stdout.Close()
		<-c.done
		close(c.closeDone)
	})
	<-c.closeDone
}

// RPC identities distinguish numbers from strings and compare decoded string
// values, including equivalent JSON escape spellings. The pinned ID is int64.
func rpcIDKey(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 {
		return "", false
	}
	if raw[0] == '"' {
		var value string
		if json.Unmarshal(raw, &value) != nil {
			return "", false
		}
		encoded, _ := json.Marshal(value)
		return string(encoded), true
	}
	value, err := strconv.ParseInt(string(raw), 10, 64)
	return strconv.FormatInt(value, 10), err == nil
}

// Keep the shared MCP endpoint's existing unsigned numeric ID acceptance.
func validRPCID(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	if raw[0] == '"' {
		var value string
		return json.Unmarshal(raw, &value) == nil
	}
	_, err := strconv.ParseUint(string(raw), 10, 64)
	return err == nil
}
func (c *connection) cancelCallback(id string) {
	c.mu.Lock()
	cancel := c.callbacks[id]
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
