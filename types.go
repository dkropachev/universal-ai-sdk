package agents

import (
	"context"
	"encoding/json"
	"time"
)

type Provider string

const (
	Claude      Provider = "claude"
	Codex       Provider = "codex"
	Antigravity Provider = "antigravity"
)

type BillingMode string

const (
	Subscription   BillingMode = "subscription"
	API            BillingMode = "api"
	UnknownBilling BillingMode = "unknown"
)

// Tool input and output must be JSON values. Handlers should honor ctx.
type Tool struct {
	// CollaborationBinding is opaque metadata from collaboration tool builders.
	// Leave nil for ordinary Go tools. Install generated tools before Start.
	CollaborationBinding *CollaborationToolBinding                                     `json:"-"`
	Name                 string                                                        `json:"name"`
	Description          string                                                        `json:"description"`
	InputSchema          map[string]any                                                `json:"inputSchema"`
	Execute              func(ctx context.Context, input json.RawMessage) (any, error) `json:"-"`
}

type AgentConfig struct {
	Provider     Provider                                                   `json:"provider"`
	Model        string                                                     `json:"model,omitempty"`
	Instructions string                                                     `json:"instructions,omitempty"`
	Directory    string                                                     `json:"cwd,omitempty"`
	Tools        []Tool                                                     `json:"tools,omitempty"`
	OnInput      func(ctx context.Context, question string) (string, error) `json:"-"`
	// OnQuestion handles typed native and shared MCP questions. It takes precedence
	// over OnInput for native questions; request_input keeps using OnInput.
	OnQuestion func(context.Context, QuestionRequest) (QuestionResponse, error) `json:"-"`
	// AllowSensitiveQuestions explicitly permits isSecret questions to OnQuestion.
	// OnInput never receives sensitive questions.
	AllowSensitiveQuestions bool                                                             `json:"allowSensitiveQuestions,omitempty"`
	OnApproval              func(context.Context, ApprovalRequest) (ApprovalDecision, error) `json:"-"`
	// OutputSchema requests native schema-constrained output for this agent's
	// messages. Nil keeps ordinary text output. References resolve locally,
	// including bundled standard meta-schemas; external retrieval is disabled.
	OutputSchema map[string]any `json:"outputSchema"`
	// StreamOutput opts into output.delta, output.message and native.progress
	// events from SDKRuntime. Output events contain model-authored text.
	StreamOutput bool `json:"streamOutput,omitempty"`
	// Native contains options for the chosen harness only. Do not put credentials
	// in source code; prefer the runtime environment or a secret store.
	Native  map[string]any `json:"native,omitempty"`
	Billing BillingMode    `json:"-"`
}

// Request identifies a logical agent; native conversation state is private.
type Request struct {
	Correlation
	TaskID  string
	AgentID string
	Agent   AgentConfig
	Prompt  string
	// Content is an ordered message, mutually exclusive with Prompt. Backends
	// receive owned snapshots with file paths replaced by embedded bytes.
	Content []ContentBlock
}

// Response may contain accounting even when Backend.Run returns an error.
type Response struct {
	Text string `json:"text"`
	// Structured is the backend's JSON result, validated by the orchestrator
	// against AgentConfig.OutputSchema before it is exposed in Result.
	Structured json.RawMessage   `json:"structured,omitempty"`
	Usage      json.RawMessage   `json:"usage,omitempty"`
	Accounting *NativeAccounting `json:"accounting,omitempty"`
}

// BackendStarter optionally initializes resources without submitting model work.
type BackendStarter interface {
	Start(context.Context, Request) error
}

// BackendCloser releases resources for one logical agent, preserving credentials.
type BackendCloser interface {
	CloseAgent(context.Context, string) error
}

type ApprovalDecision string

const (
	Deny      ApprovalDecision = "deny"
	AllowOnce ApprovalDecision = "allow_once"
)

// ApprovalRequest describes one native authorization request. Details are
// provider-specific and are never included in library events or ledger rows.
type ApprovalRequest struct {
	Provider Provider
	Kind     string
	Tool     string
	Details  json.RawMessage
}

// NativeAccounting preserves usage without pretending every SDK has identical
// counters. SDKRuntime supplies these fields; custom backends may do the same.
type NativeAccounting struct {
	Provider    Provider                   `json:"provider"`
	Model       string                     `json:"model,omitempty"`
	Usage       json.RawMessage            `json:"usage,omitempty"`
	Models      map[string]json.RawMessage `json:"models,omitempty"`
	ReportedUSD *float64                   `json:"reportedUsd,omitempty"`
	Cumulative  bool                       `json:"cumulative,omitempty"`
}

// Backend implementations must honor cancellation and return partial accounting
// when available, including when returning an error.
type Backend interface {
	Run(ctx context.Context, request Request, emit func(Event)) (Response, error)
}

type Event struct {
	Correlation
	AgentID  string          `json:"agentId,omitempty"`
	Type     string          `json:"type"`
	TaskID   string          `json:"taskId,omitempty"`
	Agent    string          `json:"agent,omitempty"`
	Provider Provider        `json:"provider,omitempty"`
	Data     json.RawMessage `json:"data,omitempty"`
}

type Task struct {
	Agent  string
	Prompt string
}

// ContentTask is an ordered message for ParallelContent. Task retains its
// original two-field shape for existing positional and keyed string calls.
type ContentTask struct {
	Agent   string
	Content []ContentBlock
}

type Result struct {
	Correlation
	AgentID  string   `json:"agentId,omitempty"`
	TaskID   string   `json:"taskId"`
	Agent    string   `json:"agent"`
	Provider Provider `json:"provider"`
	Text     string   `json:"text"`
	// Structured contains one validated JSON value when OutputSchema is set.
	// It is absent when validation fails or structured output was not requested.
	Structured json.RawMessage `json:"structured,omitempty"`
	Cost       Spending        `json:"cost"`
}

type Outcome struct {
	Result Result
	Err    error
}

type Options struct {
	Agents  map[string]AgentConfig
	Backend Backend
	// Concurrency limits simultaneous turns across all named agents. Each agent
	// has a separate FIFO queue and private conversation. Defaults to four.
	Concurrency int
	// QueueCapacity bounds queued messages per agent instance, including its head
	// while waiting for execution capacity. Zero is unlimited. Running and
	// finalizing messages do not count. A full queue rejects with ErrQueueFull.
	QueueCapacity int
	// ProviderConcurrency adds positive per-provider turn limits. Omitted
	// providers have no additional limit; Concurrency always applies too.
	ProviderConcurrency map[Provider]int
	Prices              PriceBook
	Ledger              *Ledger
	// SpendingLimits optionally reserves caller forecasts before model work.
	// Nil preserves unlimited admission and existing accounting behavior.
	SpendingLimits *SpendingLimits
	// OnEvent runs outside SDK locks and can run concurrently. task.queued is
	// delivered synchronously during submission after acceptance; its callback
	// finishes before that task can start or finish. Optional native streaming
	// events use asynchronous delivery. Keep callbacks quick and concurrency-safe;
	// do not synchronously wait for or close the same agent from a callback.
	OnEvent func(Event)
}

type Spending struct {
	Correlation
	AgentID    string      `json:"agentId,omitempty"`
	TaskID     string      `json:"taskId"`
	RunID      string      `json:"runId"`
	Agent      string      `json:"agent"`
	Provider   Provider    `json:"provider"`
	Billing    BillingMode `json:"billing"`
	StartedAt  time.Time   `json:"startedAt"`
	FinishedAt time.Time   `json:"finishedAt"`
	Status     string      `json:"status"`
	// EstimatedUSD is API-equivalent token/tool value at configured rates.
	// Nil means incomplete or unavailable. KnownEstimatedUSD is a partial sum.
	EstimatedUSD      *float64 `json:"estimatedUsd"`
	KnownEstimatedUSD float64  `json:"knownEstimatedUsd"`
	// ReportedUSD is the SDK's own estimate for this turn, not an invoice.
	ReportedUSD *float64 `json:"reportedUsd"`
	// ChargedUSD stays unknown unless supplied by an external billing system.
	ChargedUSD   *float64         `json:"chargedUsd"`
	Models       []ModelUsage     `json:"models"`
	AppliedRates map[string]Rates `json:"appliedRates,omitempty"`
	Notes        []string         `json:"notes,omitempty"`
}
