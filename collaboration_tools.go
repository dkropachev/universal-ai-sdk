package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"runtime"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// ErrCollaborationTools rejects missing, altered, unbound or stale tool authority.
// It also matches ErrOwnershipConflict. It never changes the installed toolset.
var ErrCollaborationTools = typed(ErrOwnershipConflict, "collaboration tools are not authorized for this instance and membership")

// ErrCollaborationOrigin matches ErrUnsupportedFeature. External native HTTP
// calls cannot establish their exact originating SDK work through the bundled
// adapters, so collaboration operations reject them before invoking host code.
// Endpoint authentication, active-turn timing and submitted metadata are not
// proof of originating work. Ordinary Go tools retain their existing contract.
var ErrCollaborationOrigin = typed(ErrUnsupportedFeature, "collaboration operation requires verified originating SDK work; external native tool provenance is unavailable")

// This boundary is set only by the HTTP transport, never by model arguments.
// Keep the explicit unknown origin separate from ordinary Go callback context.
type collaborationExternalOriginKey struct{}

func externalToolContext(ctx context.Context) context.Context {
	// Do not give a native main/child/unknown caller the current parent's stamp.
	ctx = context.WithValue(ctx, collaborationExecutionKey{}, collaborationExecution{})
	return context.WithValue(ctx, collaborationExternalOriginKey{}, true)
}

// CollaborationOperation defines a host-approved operation before Agent startup.
// Name uses the same syntax as Tool.Name. InputSchema must describe an object.
// Execute must honor cancellation and return promptly, without waiting for another
// model. It runs outside SDK locks. Definitions are copied by the constructors.
// Operations submit proposals to host code; they confer no work-status authority.
type CollaborationOperation struct {
	Name        string
	Description string
	InputSchema map[string]any
	Execute     func(context.Context, CollaborationInvocation, json.RawMessage) (any, error)
}

// CollaborationInvocation is SDK-owned sender attribution, never read from model
// arguments. Revisions identify the membership and host grant at authorization.
// An authorized call may finish after revocation; its context is then canceled.
type CollaborationInvocation struct {
	Correlation
	AgentID            string
	TaskID             string
	MembershipRevision uint64
	GrantRevision      uint64
}

type collaborationOperation struct {
	definition CollaborationOperation
	schema     *jsonschema.Schema
}
type collaborationCatalog struct {
	operations  map[string]collaborationOperation
	order       []string
	handle      *Collaboration
	participant string
	generic     bool
}

// CollaborationToolBinding is opaque preparation metadata created by Tools or
// CollaborationBridge.Tool. Copy whole Tools into AgentConfig.Tools before Start;
// do not edit generated names, descriptions, schemas or this metadata.
type CollaborationToolBinding struct {
	catalog    *collaborationCatalog
	operation  string
	controller *controller
}

type collaborationToolState struct {
	catalog       *collaborationCatalog
	handle        *Collaboration
	participant   string
	grants        map[string]bool
	grantRevision uint64
	grantContext  context.Context
	grantCancel   context.CancelFunc
}

type collaborationExecutionKey struct{}
type collaborationExecution struct {
	controller  *controller
	membership  *collaborationLease
	taskID      string
	correlation Correlation
}

// CollaborationBridge supplies one stable generic tool named "collaboration".
// Install Tool before startup, then Bind to a collaboration and the exact started
// Agent before Attach. Binding and grants change authority, never tool schemas.
// A bridge may prepare multiple instances; each instance has independent binding.
// Operations require a trusted custom Backend calling with its Run context;
// external native HTTP calls return ErrCollaborationOrigin in bundled adapters.
type CollaborationBridge struct{ catalog *collaborationCatalog }

// NewCollaborationBridge snapshots 1–64 operations. A call has the strict envelope
// {"operation":"name","input":{...}}; input is validated against that operation's
// original schema even though the generic advertised schema stays unchanged.
func NewCollaborationBridge(operations ...CollaborationOperation) (*CollaborationBridge, error) {
	catalog, err := newCollaborationCatalog(operations)
	if err != nil {
		return nil, err
	}
	catalog.generic = true
	return &CollaborationBridge{catalog}, nil
}

// Tool returns an owned presentation snapshot of the preinstalled bridge.
func (b *CollaborationBridge) Tool() Tool {
	if b == nil || b.catalog == nil {
		return Tool{}
	}
	return collaborationTool(b.catalog, "")
}

// Bind binds only the matching bridge already installed on agent. It rejects a
// leased, busy or closed instance. A successful call does not acquire membership;
// Attach must still succeed. Rebinding an idle detached instance is supported.
func (b *CollaborationBridge) Bind(h *Collaboration, participant string, agent *Agent) error {
	if b == nil || b.catalog == nil || h == nil || agent == nil || agent.c == nil {
		return ErrCollaborationTools
	}
	defer runtime.KeepAlive(agent)
	h.mu.Lock()
	defer h.mu.Unlock()
	c := agent.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if !h.accepting || c.closed {
		return ErrClosed
	}
	if err := h.context.Err(); err != nil {
		return err
	}
	if err := (Correlation{CollaborationID: h.id, WorkID: "binding", Participant: participant}).validate(); err != nil {
		return err
	}
	if c.lease != nil {
		return ErrAgentLeased
	}
	if c.unfinishedLocked() {
		return ErrAgentBusy
	}
	if c.collaborationTools == nil || c.collaborationTools.catalog != b.catalog {
		return ErrCollaborationTools
	}
	c.collaborationTools.handle, c.collaborationTools.participant = h, participant
	return nil
}

// Tools builds ordinary per-operation Tools prebound to this collaboration and
// stable alias. Install them before Start, then Attach the resulting instance.
// Installing these definitions grants their operations initially; SetToolGrants
// can explicitly restrict or restore that subset without changing definitions.
// Operations require a trusted custom Backend calling with its Run context;
// bundled native HTTP calls return ErrCollaborationOrigin.
func (h *Collaboration) Tools(participant string, operations ...CollaborationOperation) ([]Tool, error) {
	if h == nil {
		return nil, ErrCollaborationTools
	}
	if err := (Correlation{CollaborationID: h.id, WorkID: "tools", Participant: participant}).validate(); err != nil {
		return nil, err
	}
	catalog, err := newCollaborationCatalog(operations)
	if err != nil {
		return nil, err
	}
	catalog.handle, catalog.participant = h, participant
	tools := make([]Tool, 0, len(catalog.order))
	for _, name := range catalog.order {
		tools = append(tools, collaborationTool(catalog, name))
	}
	return tools, nil
}

func newCollaborationCatalog(definitions []CollaborationOperation) (*collaborationCatalog, error) {
	if len(definitions) == 0 || len(definitions) > 64 {
		return nil, errors.New("collaboration tools require 1–64 operations")
	}
	catalog := &collaborationCatalog{operations: make(map[string]collaborationOperation)}
	for _, definition := range definitions {
		if !toolName.MatchString(definition.Name) || len(definition.Name) > 48 || definition.Execute == nil || definition.InputSchema["type"] != "object" {
			return nil, errors.New("invalid collaboration operation")
		}
		if _, exists := catalog.operations[definition.Name]; exists {
			return nil, errors.New("duplicate collaboration operation")
		}
		schema, err := compileTool(Tool{InputSchema: definition.InputSchema})
		if err != nil {
			return nil, err
		}
		definition.InputSchema = clone(definition.InputSchema)
		// Sender attribution lives only in CollaborationInvocation. Reserve these
		// top-level names even when the operation allows additional properties.
		properties, _ := definition.InputSchema["properties"].(map[string]any)
		for _, name := range collaborationSenderFields {
			if _, exists := properties[name]; exists {
				return nil, errors.New("operation schema uses a reserved sender field")
			}
		}
		catalog.operations[definition.Name] = collaborationOperation{definition, schema}
		catalog.order = append(catalog.order, definition.Name)
	}
	return catalog, nil
}

var collaborationSenderFields = []string{"sender", "participant", "agentId", "collaborationId", "workId", "taskId", "membershipRevision", "grantRevision"}

func collaborationTool(catalog *collaborationCatalog, operation string) Tool {
	binding := &CollaborationToolBinding{catalog: catalog, operation: operation}
	tool := Tool{CollaborationBinding: binding, Execute: binding.execute}
	if catalog.generic {
		tool.Name, tool.Description = "collaboration", "Invoke a host-approved collaboration operation. Sender identity is assigned by the SDK."
		tool.InputSchema = map[string]any{"type": "object", "properties": map[string]any{"operation": map[string]any{"type": "string", "minLength": 1, "maxLength": 48}, "input": map[string]any{"type": "object"}}, "required": []string{"operation", "input"}, "additionalProperties": false}
	} else {
		definition := catalog.operations[operation].definition
		tool.Name, tool.Description, tool.InputSchema = "collaboration_"+operation, definition.Description, clone(definition.InputSchema)
	}
	return tool
}

// prepareCollaborationTools runs before BackendStarter sees any definitions.
// A template is immutable; a separate binding wrapper belongs to each instance.
func (c *controller) prepareCollaborationTools() error {
	var catalog *collaborationCatalog
	seen := make(map[string]bool)
	for i := range c.config.Tools {
		tool := &c.config.Tools[i]
		binding := tool.CollaborationBinding
		if binding == nil {
			continue
		}
		if binding.catalog == nil || binding.controller != nil {
			return ErrCollaborationTools
		}
		if catalog != nil && catalog != binding.catalog {
			return ErrCollaborationTools
		}
		catalog = binding.catalog
		canonical := collaborationTool(catalog, binding.operation)
		if tool.Name != canonical.Name || tool.Description != canonical.Description || !reflect.DeepEqual(tool.InputSchema, clone(canonical.InputSchema)) {
			return ErrCollaborationTools
		}
		seen[binding.operation] = true
		installed := &CollaborationToolBinding{catalog: catalog, operation: binding.operation, controller: c}
		tool.CollaborationBinding, tool.Execute = installed, installed.execute
	}
	if catalog == nil {
		return nil
	}
	if !catalog.generic && len(seen) != len(catalog.operations) {
		return ErrCollaborationTools
	}
	grants := make(map[string]bool, len(catalog.operations))
	for name := range catalog.operations {
		grants[name] = true
	}
	c.collaborationTools = &collaborationToolState{catalog: catalog, handle: catalog.handle, participant: catalog.participant, grants: grants}
	return nil
}

func (c *controller) unfinishedLocked() bool {
	for _, task := range c.handles {
		select {
		case <-task.done:
		default:
			return true
		}
	}
	return false
}

// Called only under h.mu then c.mu, before a lease is acquired.
func (h *Collaboration) toolsReadyLocked(c *controller, participant string) bool {
	state := c.collaborationTools
	return state != nil && state.handle == h && state.participant == participant
}

// SetToolGrants is an explicit host approval/revocation of installed operations.
// Names not installed on the participant are rejected without changing policy.
// An empty list revokes all operations. Calls authorized before this update may
// finish with their old revision; their callback contexts are canceled.
func (h *Collaboration) SetToolGrants(participant string, operations ...string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	lease := h.leases[participant]
	if lease == nil {
		return ErrCollaborationTools
	}
	c := lease.agent.c
	c.mu.Lock()
	defer c.mu.Unlock()
	state := c.collaborationTools
	if lease.context.Err() != nil || c.closed {
		return ErrClosed
	}
	if len(operations) > 64 {
		return ErrCollaborationTools
	}
	grants := make(map[string]bool, len(operations))
	for _, name := range operations {
		if _, ok := state.catalog.operations[name]; !ok {
			return ErrCollaborationTools
		}
		grants[name] = true
	}
	state.grantCancel()
	state.grantRevision++
	state.grants = grants
	state.grantContext, state.grantCancel = context.WithCancel(lease.context)
	return nil
}

func (b *CollaborationToolBinding) execute(ctx context.Context, input json.RawMessage) (any, error) {
	if b == nil || b.controller == nil || ctx == nil {
		return nil, ErrCollaborationTools
	}
	if ctx.Value(collaborationExternalOriginKey{}) == true {
		return nil, ErrCollaborationOrigin
	}
	stamp, ok := ctx.Value(collaborationExecutionKey{}).(collaborationExecution)
	if !ok || stamp.controller != b.controller || stamp.membership == nil {
		return nil, ErrCollaborationTools
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(input) > 1<<20 {
		return nil, &toolInputError{"collaboration arguments exceed the input limit"}
	}
	operation := b.operation
	if b.catalog.generic {
		var err error
		operation, input, err = decodeCollaborationEnvelope(input)
		if err != nil {
			return nil, err
		}
	}
	definition, exists := b.catalog.operations[operation]
	if !exists {
		return nil, &toolInputError{"unknown collaboration operation"}
	}
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(input))
	if err != nil {
		return nil, &toolInputError{"collaboration input must be one JSON object"}
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, &toolInputError{"collaboration input must be one JSON object"}
	}
	for _, name := range collaborationSenderFields {
		if _, exists := object[name]; exists {
			return nil, &toolInputError{"sender attribution is assigned by the SDK"}
		}
	}
	if err := definition.schema.Validate(value); err != nil {
		return nil, inputValidationError(definition.schema, err)
	}
	c, lease := b.controller, stamp.membership
	h := lease.handle
	h.mu.Lock()
	c.mu.Lock()
	state := c.collaborationTools
	if c.closed || c.running == nil || c.running.id != stamp.taskID || c.running.ctx.Err() != nil || h.finished || h.context.Err() != nil || lease.context.Err() != nil || c.membership != lease || h.leases[state.participant] != lease || state.handle != h || state.catalog != b.catalog || !state.grants[operation] || stamp.correlation.CollaborationID != h.id || stamp.correlation.Participant != state.participant {
		c.mu.Unlock()
		h.mu.Unlock()
		return nil, ErrCollaborationTools
	}
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		h.mu.Unlock()
		return nil, err
	}
	invocation := CollaborationInvocation{Correlation: stamp.correlation, AgentID: c.id, TaskID: stamp.taskID, MembershipRevision: lease.revision, GrantRevision: state.grantRevision}
	callCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(state.grantContext, cancel)
	// The state lock defines operation admission. Never call host code here.
	c.mu.Unlock()
	h.mu.Unlock()
	defer cancel()
	defer stop()
	return definition.definition.Execute(callCtx, invocation, append(json.RawMessage(nil), input...))
}

// Decode the fixed bridge envelope without accepting duplicate or unknown keys.
func decodeCollaborationEnvelope(input json.RawMessage) (string, json.RawMessage, error) {
	invalid := &toolInputError{"invalid collaboration operation envelope"}
	decoder := json.NewDecoder(bytes.NewReader(input))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return "", nil, invalid
	}
	fields := make(map[string]json.RawMessage, 2)
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return "", nil, invalid
		}
		name, ok := key.(string)
		if !ok || (name != "operation" && name != "input") || fields[name] != nil {
			return "", nil, invalid
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return "", nil, invalid
		}
		fields[name] = value
	}
	if _, err := decoder.Token(); err != nil || decoder.Decode(new(any)) != io.EOF {
		return "", nil, invalid
	}
	var operation string
	if len(fields) != 2 || json.Unmarshal(fields["operation"], &operation) != nil || operation == "" {
		return "", nil, invalid
	}
	return operation, fields["input"], nil
}
