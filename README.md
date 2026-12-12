# universal-ai-sdk

[![CI](https://github.com/dkropachev/universal-ai-sdk/actions/workflows/ci.yml/badge.svg)](https://github.com/dkropachev/universal-ai-sdk/actions/workflows/ci.yml)

A Go library for workflows that coordinate Codex, Claude Code, and Antigravity. Each agent object owns a private native conversation, a FIFO message queue, Go tools, callbacks, and accounting. Your workflow imports the module and builds its own executable.

```go
import agents "github.com/dkropachev/universal-ai-sdk"

team, err := agents.New(agents.Options{
    Backend: &agents.SDKRuntime{Directory: "/path/to/private-runtime"},
    Concurrency: 3,
    Agents: map[string]agents.AgentConfig{
        "builder": {Provider: agents.Codex, Billing: agents.Subscription},
    },
})
if err != nil { return err }
defer team.Close()

agent, err := team.Start(ctx, "builder") // Initializes; sends no model work.
if err != nil { return err }
defer agent.Close()

work, err := agent.Message(ctx, "Implement the change")
if err != nil { return err }
followup, err := agent.Message(ctx, "Review your changes")
if err != nil { return err }
result, err := work.Wait(ctx)
if err != nil { return err }
review, err := followup.Wait(ctx)
```

`Start` creates an independent instance every time, including when names or providers match. Messages execute in submission order within an instance. All instances share the orchestrator's concurrency limit (default four). An idle object keeps its harness alive; call `Close` to cancel outstanding messages and release resources. A finalizer supplies best-effort cleanup. `team.Close()` closes remaining controllers. Task handles do not keep their public agent object alive; keep the agent while using them.

A message's context controls queued and running work. A wait's context stops only that wait. Repeated `TaskHandle.Wait` calls return the same outcome. `agent.Wait(ctx)` captures a barrier over messages already accepted and returns their combined errors; later submissions do not extend it. `agent.Results()` returns completed outcomes in submission order, including failures. Every accepted message receives a distinct task ID and ledger row, including cancellations.

`team.Run(ctx, name, prompt)` uses an orchestrator-owned instance for that name and waits for one message. `Parallel(ctx, tasks...)` submits in input order and returns all outcomes in input order. A failure does not cancel siblings. Explicit `Start` instances and wrapper instances have separate conversations. Initialization failure rejects the submission before any task is accepted.

Set `Options.QueueCapacity` to a positive value to bound queued messages **per instance**; zero keeps the unlimited default. The bound includes the head while it waits for execution capacity, and excludes turns holding execution slots or finalizing their outcome. Submission is fail-fast: `errors.Is(err, agents.ErrQueueFull)` identifies rejection before a task, handle, or ledger row exists. For ordinary submissions, a canceled accepted message retains its place and queue capacity until FIFO processing records its cancellation. A string message submitted with an already-canceled context is still accepted for accounting when capacity is available; a full queue rejects it. `Run` and `Parallel` expose the same submission errors. Content submissions also require successful validation and snapshot preparation before acceptance.

`Options.ProviderConcurrency` adds positive limits by provider, for example `map[agents.Provider]int{agents.Codex: 2, agents.Claude: 1}`. Omitted providers have no extra cap. Provider and global capacity are granted together; provider-blocked work reserves no global slot. Admission follows arrival order among eligible instance heads, while provider-blocked heads can be bypassed. Each instance keeps its own FIFO order; cross-instance submission order is not promised. Limits cover turns, including streamed-output completion and output validation, rather than agent initialization or idle harnesses.

`agent.Status()` returns that instance's logical ID, name, provider, shutdown flag, and `Queued`, `Running`, and `Finalizing` counts. `team.Status()` returns the same counts for all owned instances and each provider in one synchronized snapshot. `Running` means holding execution slots; `Finalizing` means writing accounting or delivering the terminal lifecycle event after releasing those slots. Completed history is excluded, and released instances disappear from team snapshots; a retained closed agent still reports its final zero counts. Returned maps and slices are independent copies. Queue limits do not bound retained results or ledger history.

## Images and resources

Use `agent.MessageContent`, `team.RunContent`, or `team.ParallelContent` with `ContentTask` for ordered text, image, embedded-resource and resource-link blocks. Existing string methods and the original `Task` type keep their behavior.

```go
result, err := team.RunContent(ctx, "builder",
    agents.ContentBlock{Type: agents.ContentText, Text: "Review this UI screenshot."},
    agents.ContentBlock{Type: agents.ContentImage, Image: &agents.ImageContent{
        MediaType: "image/png", Path: "screenshot.png",
    }},
)
```

Images accept PNG/JPEG/GIF bytes (`Data`) or a regular file (`Path`). Files resolve against the agent directory and are read into bounded copies before acceptance. Caller changes after submission returns cannot alter a queued message. The SDK does not download resource references. `ErrInvalidContent` identifies invalid input; `ErrUnsupportedContent` identifies unavailable transport or unsupported content forms. These rejections send no model prompt and create no ledger row. Actual model acceptance remains provider-specific.

See the [content semantics and provider table](sdks/content.md). `go run ./examples/screenshot` demonstrates a screenshot review offline; `-live -runtime .runtime -provider codex -image screenshot.png` uses a prepared native agent and consumes quota.

## Native setup and login

Go 1.22+; native runtimes target Linux amd64/arm64. Live execution requires installed official binaries; Node and Python are unnecessary.

```sh
go run ./examples/setup -dir .runtime -providers codex -login codex
# On a machine without a browser:
go run ./examples/setup -dir .runtime -providers codex -login codex -headless
```

Or use `PrepareRuntime(dir)`, `InstallRuntime(ctx, dir, providers...)`, and `runtime.Login(ctx, provider, LoginOptions{})`. Prepare writes private metadata without downloading; Install verifies official artifact checksums and exact versions in staging before atomic promotion. Setup serializes concurrent installers and reuses verified binaries. Interrupted stages are discarded on the next setup. Unrelated directories and old adapter directories are rejected; choose a fresh directory for migration. Running agents never install or upgrade runtimes.

The reviewed bindings are **Codex 0.172.0**, **Claude Code 2.1.337**, and **Antigravity CLI 1.5.28**. [The manifest](bindings/manifest.json) records download URLs, checksums, protocol provenance, and capabilities. State and credentials persist under the runtime directory across workflow runs, but new agents always start new conversations. Native keyrings may remain shared by the OS user. Directory isolation is not an OS sandbox.

Login defaults to native subscription sign-in and reuses cached credentials. Codex headless login uses device authorization; Antigravity uses its URL/code flow and needs an unlocked Linux Secret Service keyring with D-Bus. Claude's pinned login has no device-auth command: automatic mode uses native interactive login, and headless automation requires explicitly provisioning `CLAUDE_CODE_OAUTH_TOKEN` from native `setup-token`. The SDK never extracts tokens, provisions secrets, or changes shell configuration.

Set `AgentConfig.Billing` explicitly when choosing API billing and provide credentials through `SDKRuntime.Env` or the inherited environment. Native runtimes default to subscription access. Conflicting subscription/API settings fail before work; API state is kept separately. The library never silently switches to API billing. Provider applications manage credential storage and renewal; cached authentication can still expire. See [authentication and compatibility](sdks/compatibility.md).

## Go tools and callbacks

```go
projectInfo := agents.Tool{
    Name: "project_info",
    Description: "Read project constraints",
    InputSchema: map[string]any{"type": "object", "additionalProperties": false},
    Execute: func(ctx context.Context, input json.RawMessage) (any, error) {
        return map[string]string{"language": "Go"}, ctx.Err()
    },
}
```

Register tools on `AgentConfig.Tools`. Each agent gets an authenticated loopback Go MCP endpoint. Self-contained JSON Schemas validate arguments before handlers execute; external schema downloads are rejected. Argument errors can identify a schema-owned top-level field and its numeric bound or expected type, without echoing submitted values. Other validation errors give generic schema guidance; arbitrary handler failures remain redacted MCP errors. Put important limits in tool descriptions too, because native tool presentations may omit schema constraints. Registered tools are an explicit capability grant; native permission policy can still affect when a harness calls them.

`OnQuestion(ctx, QuestionRequest)` handles typed questions from native Codex/Claude and the shared MCP `request_questions` tool. Render each question's text, header, options and optional preview. Return one `QuestionAnswer` per question, using its `QuestionID` and either selected `OptionIDs` or a `Text` pointer when `AllowFreeText` permits it. `MultiSelect` permits multiple option IDs. When `AllowNotes` is true, an optional `Notes` pointer can accompany selected option IDs; native Codex choices expose this capability. IDs are scoped to one callback: Codex question IDs retain native values; Claude question IDs and all native option IDs are host-generated because those native formats have no IDs. Shared MCP IDs retain the caller's values. Labels remain display/native answer values, separate from IDs.

Return `QuestionResponse{Canceled: true}` with no answers to cancel the whole request. Missing, duplicated or unknown answers/options, invalid cardinality and unsupported native forms fail explicitly. Cancellation sends a Codex RPC error or Claude denial; it does not necessarily stop the model's turn. Callbacks receive the active message context. Receiving Claude `control_cancel_request` or Codex `serverRequest/resolved` cancels the matching callback; message completion also cancels its callback context. The SDK rechecks that context after acquiring the serialized writer, immediately before calling the OS write, and skips the reply if canceled at that check. Later cancellation can race with the write and cannot retract it once started. Codex checks native thread/turn identity. Callbacks must honor cancellation: Go cannot forcibly stop arbitrary handler code.

Sensitive questions require both `OnQuestion` and `AllowSensitiveQuestions: true`; otherwise they are rejected before delivery. The SDK excludes question content, answers and callback errors from diagnostic events and spending records. Answers still reach the model, whose subsequent output can contain them. Keep your renderer, application logs and model-output handling appropriate for that content. See the [interactive question example](examples/questions/main.go) and [provider support](sdks/compatibility.md).

`OnInput(ctx, question)` continues to answer the shared `request_input` tool even when `OnQuestion` is configured. Native questions prefer `OnQuestion`; a single nonsensitive free-text question can fall back to `OnInput`. `OnApproval(ctx, ApprovalRequest)` separately returns `AllowOnce` or `Deny`. Questions never grant authorization. Unhandled approvals are denied. Native automatic permissions and hooks remain provider-specific; `AllowOnce` never saves a permanent grant.

Read loops keep running while callbacks execute. Tools and callbacks should honor cancellation. Arbitrary Go callback code cannot be forcibly terminated. `Options.OnEvent` receives task lifecycle, tool lifecycle, and approval-request events; it can run concurrently. Keep it quick and concurrency-safe; do not synchronously close or wait on the same agent from a callback. Raw native auth frames, stderr, provider errors, and tool arguments are excluded from SDK diagnostics/events. Your tool outputs and final model answers can contain whatever content your workflow supplies.

Each accepted message publishes exactly one `task.queued` event synchronously during submission, including while an earlier backend turn is blocked. Its callback runs outside SDK locks and finishes before that task can publish `task.started` or a terminal event, including cancellation. Callbacks can read `Status`, `DetailedStatus`, and `Results`. Rejected submissions publish no queue event and create no task or spending entry. A slow queue callback delays its submission and task execution without holding a native execution slot; callbacks for different tasks can overlap.

Go MCP `tool.call` and `tool.result` events include JSON `Data` with a host-generated `callId`, registered tool `name` (or `unknown`), `status` and safe `error` text. Calls rejected by input validation produce both events even though the handler does not run. Result statuses are `succeeded`, `invalid_arguments`, `handler_error` or `canceled`. Handler-only logs therefore do not count every model tool attempt; use these events for that accounting. Client request IDs, arguments, handler outputs and raw errors are excluded.

Common `Instructions` append developer guidance in Codex, select the coding preset plus appended instructions in Claude, and use Antigravity's advertised ACP prompt-append extension. Native loops, compaction, built-in tools and native subagents remain in their harness. Load skills through provider filesystem/plugin mechanisms. Cross-provider handoffs pass explicit text/results. A crash or uncertain interruption fails the conversation; start a new agent explicitly. Work is never replayed automatically.

## Streaming output and native progress

Set `AgentConfig.StreamOutput: true` to receive native content through `Options.OnEvent`. The default emits no model content. Treat these opt-in events as an explicit content surface: model-authored text can repeat prompt secrets or tool results. Apply your own storage and display policy.

| Event type | JSON `Data` | Consumer action |
|---|---|---|
| `output.delta` | `OutputEvent`: `messageId`, `blockIndex`, `text`, `phase` | Append text to this message block |
| `output.message` | Same fields | Replace this block with the authoritative snapshot |
| `native.progress` | `NativeProgressEvent`: `id`, `kind`, `status` | Update the native operation's metadata |

Every event carries the existing task ID, agent name and provider. Message and operation IDs are host-generated, scoped to the task, and never native conversation IDs. Keep state by task, message and block; do not append a snapshot to accumulated deltas. Blocks are zero-based. Phases are `unknown`, `commentary`, `partial_answer` or `final_answer` when supplied by the provider. Multiple messages can belong to one task. `Wait` and `Result.Text` remain authoritative for the whole task; progress completion does not mean the task completed. Streaming also works with `OutputSchema`, but partial text is not validated JSON; only `Result.Structured` is validated.

| Pinned backend | Text events | Native progress |
|---|---|---|
| Codex 0.172.0 | Agent-message deltas and completed snapshots; native phases when available | Command, file change, MCP/dynamic tool, web search and compaction item lifecycle; MCP progress heartbeat |
| Claude Code 2.1.337 | Main-conversation text deltas and complete blocks, using `--include-partial-messages`; message/block identity retained | Tool starts, tool-progress heartbeats, and tool-result completion/failure; subagent content excluded |
| Antigravity CLI 1.5.28 | ACP text chunks; one synthetic message per task with a snapshot at successful completion | ACP tool-call and tool-call-update kind/status metadata |

Progress statuses normalize to `started`, `running`, `completed`, `failed`, `denied` or `unknown`. Kinds use a fixed allowlist: Codex `command`, `file_change`, `mcp_tool`, `tool`, `web_search`, `compaction`; Claude `tool`; Antigravity `read`, `edit`, `delete`, `move`, `search`, `execute`, `fetch`, `switch_mode`, `other`, with `tool` as its fallback. Providers can omit lifecycle frames; the SDK does not infer unreported completion. Native progress IDs are separate from Go MCP `tool.call` call IDs. Tool names, arguments, results, paths, arbitrary progress text, reasoning/thinking, raw errors, auth frames and stderr are excluded from these metadata events.

Native content delivery uses one worker per running native instance, preserving its event order while its parser continues consuming usage and replies. Pending content/progress is bounded to 256 events and 1 MiB of encoded `Data`, plus one in-flight callback. Exceeding either bound fails the task with `ErrStreamBackpressure`; a content callback panic returns `ErrStreamHandler` without its panic value. Both stop the uncertain native conversation. Cancellation and native failure can discard queued events; partial result text and available accounting are retained. Successful `Wait` waits for delivery to finish before returning.

Callbacks must return promptly and remain concurrency-safe: lifecycle and Go tool callbacks retain their existing delivery behavior. Arbitrary Go callback code cannot be terminated. Cancellation releases task completion even if a content callback remains blocked; that failed native instance rejects later messages before creating another delivery worker. The one in-flight callback can finish after cancellation. Close the instance and start another only after addressing the blocked consumer. Do not synchronously close or wait on the same agent from its callback.

Run `go run ./examples/streaming` for an offline append/replacement demonstration, or add `-live -runtime .runtime -provider codex` for a prepared native agent. Live mode consumes quota.

## Structured output

Set `AgentConfig.OutputSchema` to request schema-constrained JSON for every message on that agent. The schema is copied and compiled during `New`. References resolve within the schema or the validator's bundled standard JSON Schema resources; network and file retrieval are disabled. Nil preserves ordinary text output. An empty schema object accepts any JSON value, subject to the native provider's schema restrictions.

```go
// In AgentConfig:
OutputSchema: map[string]any{
    "type": "object",
    "properties": map[string]any{"summary": map[string]any{"type": "string"}},
    "required": []string{"summary"},
    "additionalProperties": false,
},

// After a successful message:
result, err := team.Run(ctx, "reviewer", "Review the proposed change")
if err != nil { return err }
value, err := agents.DecodeStructured[struct {
    Summary string `json:"summary"`
}](result)
if err != nil { return err }
fmt.Println(value.Summary)
```

`Result.Structured` contains one locally validated JSON value, separate from `Result.Text`. It is serialized from the validated document: duplicate object members resolve to their last value, whitespace and key order may change, and numeric precision is preserved. Codex's text answer can itself be the JSON; Claude can return ordinary answer text alongside its `structured_output` result. Missing output, malformed JSON, or a schema mismatch returns `ErrInvalidStructuredOutput` and leaves `Structured` absent. Spending and text are retained, and a completed native conversation remains available for follow-ups after a local validation failure. Native execution failures and uncertain interruptions keep their existing conversation-failure behavior. Invalid schemas return `ErrInvalidOutputSchema`; decoding into an incompatible Go type returns `ErrDecodeStructuredOutput`, and decoding absent output returns `ErrNoStructuredOutput`. These errors do not echo model output values.

| Backend | Native constraint | Shared JSON validation |
|---|---|---|
| Codex 0.172.0 | `turn/start.outputSchema` | Final answer JSON |
| Claude Code 2.1.337 | `--json-schema` | Native `structured_output` field |
| Antigravity CLI 1.5.28 | No reviewed schema constraint | Requested schema rejected with `ErrUnsupportedOutputSchema` before model work |
| Custom `Backend` | Backend's responsibility | Set `Response.Structured`; the orchestrator validates it |

The native providers accept their own JSON Schema subsets; local schema validity does not guarantee that a provider accepts every schema. Native refusal remains an execution error. The SDK does not emulate native schema enforcement with prompt instructions. Shared `OutputSchema` and Codex's legacy `Native.turn.outputSchema` cannot both be set. The legacy native option still returns ordinary text without the shared validation/decoding contract. Structured data is excluded from SDK diagnostics and ledger records; explicitly returned text and JSON can contain workflow data.

Run `go run ./examples/structured` for an offline planner-to-reviewer JSON handoff. Its `-live -runtime .runtime` mode uses prepared Claude and Codex runtimes and consumes provider quota.

## Dollar accounting

`Options.Prices` supplies a `PriceBook` keyed by provider and exact model ID. Prices are USD per million tokens, with optional category prices. A `"*"` row is an explicit fallback tariff; there are no built-in market prices.

Each task records `estimatedUsd`, `knownEstimatedUsd`, `reportedUsd`, billing mode, disjoint token categories, applied prices, timestamps, status, and missing-data notes. Missing counters or prices leave estimates unknown. `chargedUsd` remains unknown. Subscription valuations and native estimates are **not invoices** or allocations of a subscription fee.

Cumulative usage baselines stay private to the agent. Codex uses full cumulative task deltas rather than last-model-call usage. Claude retains model-specific and reported native-subagent usage. Antigravity ACP context occupancy is not billable usage: token estimates stay unknown when no billable counters exist, while cumulative reported USD can yield deltas.

Every orchestrator gets an in-memory ledger. Use `OpenLedger(path)` for durable JSON lines, owned and closed by your program. Ledger write failures return alongside the model result while retaining in-memory evidence. `Ledger().Summary("")` covers all rows; `Summary("builder")` filters by name; `SummaryFor(SpendingFilter{RunID: team.RunID()})` isolates one workflow run. One process must own a ledger file; active work is not crash-recoverable.

### Spending admission

Set `Options.SpendingLimits` to limit admission within the current `team.RunID()`. A run limit covers every configured name; an entry in `Agents` covers all independent instances of that name, including replacement conversations. When both apply, each task must fit both allowances. Limits are copied by `New`; omitted scopes remain unlimited.

```go
limits := &agents.SpendingLimits{
    Run: &agents.SpendingLimit{
        LimitUSD: 5, ReservationUSD: 0.25,
        Valuation: agents.EstimatedValuation,
        UnknownCost: agents.DenyUnknownCost,
    },
    Agents: map[string]agents.SpendingLimit{
        "builder": {
            LimitUSD: 2, ReservationUSD: 0.25,
            Valuation: agents.EstimatedValuation,
            UnknownCost: agents.DenyUnknownCost,
        },
    },
}
// Supply limits as Options.SpendingLimits alongside Backend, Agents and Prices.
```

Each scope requires an explicit `Valuation`, `UnknownCost` policy and positive `ReservationUSD`. The reservation is your fixed forecast **per task in that scope**, in USD of the selected valuation. It is not a prediction made by the SDK. Choose it for your workload, including possible images, tools and native subagents; byte counts do not predict their cost. `EstimatedValuation` settles against the complete configured tariff estimate; `ReportedValuation` uses the native reported USD delta independently of token tariffs. No market prices are fetched. Limits can be zero to deny all new work; reservations must remain positive. Amounts round to 1e-12 USD, with decimal arithmetic for admission and settlement.

At execution admission, the SDK atomically reserves all applicable financial scopes and global/provider execution capacity. Accepted work that cannot fit its forecast is denied immediately, including when active reservations temporarily consume the allowance. It does not wait for those reservations to settle or automatically retry later. `errors.Is(err, agents.ErrBudgetExhausted)` identifies this outcome. Every accepted denial follows normal result and accounting completion. It uses ledger status `budget_denied` and event `task.budget_denied` unless cancellation arrives before terminal status selection. In that case cancellation takes precedence: the status/event are `cancelled`/`task.cancelled`, and the returned error preserves the budget-denial category. Rejected queue/content submissions still have no row. A limited task for which `Backend.Run` was never invoked has known zero estimated/reported value and the note `model_work_not_started`; it does not introduce unknown incurred spending. With limits unset, existing accounting and admission behavior is preserved.

Actual available valuation replaces the reservation before execution permits are released, even if the backend failed, output-schema validation failed, or the message was canceled. Slow or failed ledger writes cannot restore that allowance. When a valuation is incomplete, `DenyUnknownCost` preserves its known partial value and denies further admission with `ErrBudgetUnknownCost`. `ReserveUnknownCost` preserves the partial value and retains enough allowance that their sum is at least the original reservation. A partial value exceeding the reservation is retained in full. In both policies the settled total remains unknown; partial values and missing tariffs/counters never become a complete zero. Known actual costs can exceed forecasts and limits, exhausting later admission.

`team.SpendingEligibility("builder")` returns an owned advisory snapshot without starting a backend or reserving money. It includes the run/name scopes, a reason for denial, `SpentUSD` (nil for unknown), `KnownSpentUSD`, active `ReservedUSD`, uncertain `RetainedUSD`, `UnknownTasks` and the remaining `AvailableUSD` for admission. `AvailableUSD` is an allowance calculation, not a claim about remaining actual spending. A snapshot can become stale; actual admission always rechecks atomically. Extremely large aggregates that cannot fit `float64` set `AmountsOverflow`, saturate exposed lower bounds and leave `SpentUSD` nil. Internal admission arithmetic does not overflow.

These are valuation-based admission limits, **not strict charge caps**. Delayed/incomplete counters, actual costs above forecasts, concurrent in-flight work, native tools/subagents and subscription valuations limit accuracy. The policy does not stop already-running work when a budget is crossed. Message cancellation/`Close` retain available partial accounting and existing conversation-loss semantics; work is never replayed automatically. Canceling an interactive question alone does not end the model turn or release its reservation.

Policy state belongs to one orchestrator run, independently of ledger publication. Reusing/reopening a ledger retains completed accounting but starts a new allowance with a new `RunID`; historical rows and external `Ledger.Record` calls do not alter admission. Keep the ledger open until accepted work finishes. There is no recovery of active reservations after a crash. Existing cumulative SDK-turn deltas own reported parent/native-child usage once; recording a child total again would duplicate it. Visibility does not provide child-specific admission enforcement. Collaboration participant aliases, dedicated supervisor attribution and correlated parent/child recovery depend on [#21](https://github.com/dk-code-factory/universal-ai-sdk/issues/21); this API supplies base eligibility and configured-name limits without inventing that lifecycle.

## Examples and maintenance

```sh
go run ./examples/workflow   # Mixed providers; offline simulation by default.
go run ./examples/parallel
go run ./examples/queued     # Owned agent with queued follow-up work.
go test -race ./...
go vet ./...
./scripts/check-downstream.sh
go run ./cmd/bindings -report compatibility-report.json
```

See [examples](examples/README.md), [Codex](sdks/codex.md), [Claude](sdks/claude.md), [Antigravity](sdks/antigravity.md), and [compatibility](sdks/compatibility.md). Install from GitHub with `go get github.com/dkropachev/universal-ai-sdk@main` and import `github.com/dkropachev/universal-ai-sdk`. Version tags provide stable module versions.

Fixture tests use native Go subprocesses and require no model service. Separate live tests require explicit per-provider opt-in and prepared authentication; they consume quota and verify prompt/tool/follow-up/approval/cleanup behavior. Weekly CI publishes upstream compatibility reports as artifacts without updating bindings. A version upgrade requires reviewed contract changes and passing tests. See [binding maintenance](bindings/README.md).

The former public session/resume types, session accessors, native protocol clients, and Node/Python runtime fields have been removed. Keep an owned agent object for follow-ups and use `Request.AgentID` in custom backends. Optional `BackendStarter` initializes resources; `BackendCloser.CloseAgent` releases resources by logical ID. `Backend.Run` retains its signature.

## CI and releases

GitHub Actions runs formatting, unit/subprocess/race tests, vet, dependency checks and downstream compilation on pushes and pull requests with Go 1.22 and the current stable Go release. Authenticated live tests remain explicit local opt-ins; CI requires no provider credentials.

Pushing a version tag such as `v0.1.0` runs the same checks before creating a GitHub release with Linux amd64/arm64 workflow examples and SHA-256 checksums. These packages do not include provider binaries or credentials; use the setup example to install the pinned runtimes. Go consumers import the library at the version tag. No release is created merely by pushing to `main`.

## Errors and capability discovery

Use `errors.Is(err, agents.ErrAuthenticationRequired)` for categories and `errors.As(err, &sdkError)` with `var sdkError *agents.Error` for safe provider/operation context. Categories include `ErrUnsupportedFeature`, `ErrUnavailable`, `ErrModelUnavailable` (also unavailable), `ErrProtocolFailure`, `ErrConversationLost`, `ErrBackpressure`, `ErrOwnershipConflict`, `ErrInterrupted`, `ErrBudgetExhausted`, `ErrBudgetUnknownCost` and `ErrNativeFailure`. Existing sentinels such as `ErrQueueFull`, `ErrUnsupportedContent`, `ErrUnsupportedOutputSchema` and question/stream errors still match. Wrapped `context.Canceled` and `context.DeadlineExceeded` remain usable. Task cancellation is interrupted; canceling a wait stops only that wait.

Native classification uses explicit fields in the [pinned error contracts](contracts/errors.md). Generic provider errors stay `ErrNativeFailure`; diagnostic text is never parsed for authentication or model availability. Native errors retain no raw frames, stderr or arbitrary payload through their unwrap chain. Custom backend errors retain their existing behavior.

```go
reviewed, err := agents.ReviewedCapabilities(agents.Antigravity) // pure, before setup
if err != nil {
    return err
}
images := reviewed.Lookup(agents.FeatureImages)
// images.Support describes the reviewed shared adapter.
// images.Availability is unknown until the peer advertises a value.
cached, err := agent.Capabilities() // cached observations; no native request
```

`SupportSupported`, `SupportUnsupported` and `SupportUnknown` describe the shared adapter. `AvailabilityAvailable`, `AvailabilityUnavailable` and `AvailabilityUnknown` independently describe cached runtime observations. A supported feature with an explicit false advertisement is unavailable; an absent advertisement is unknown. Check both fields. `Evidence` names the reviewed contract; `RuntimeEvidence` names the observed field. Unknown feature names return unknown. `BindingFeatures` preserves the native manifest's reviewed claims, including native features the shared adapter does not expose. Shared interrupt, fork and resume are unsupported; this query adds no such operations.

Snapshots are independent copies with a binding version, protocol, observation time and state. Static state is `reviewed`; initialized native state is `initialized`; an unusable native instance is `lost`. Existing ACP initialization supplies image/resource, HTTP MCP and instruction advertisements. Its requested model's membership in an explicitly returned session catalog is a separate observation; a missing catalog remains unknown, even if model selection succeeds. Catalog membership does not establish entitlement or guarantee model-level content support. Codex and Claude do not advertise these shared feature booleans in their current initialization contracts, so their runtime availability remains unknown. This API does not submit a prompt to discover more information or refresh credentials/entitlements. Image/resource support covers only the [documented content subsets](#images-and-resources).

`SDKRuntime.Capabilities(logicalAgentID)` reads the same cache and returns `ErrUnavailable` for missing or closed agents. Prefer `Agent.Capabilities()` to keep instance identity private. Custom backends can implement optional `BackendCapabilities`; existing backends compile unchanged and otherwise return an unknown snapshot. A closed agent returns `ErrClosed`, which also matches unavailable.

Recover explicitly: authenticate with `SDKRuntime.Login` when required; change unsupported input/configuration; check provider access for unavailable models or features; wait or reduce submissions after backpressure; resolve conflicting ownership/configuration before retrying initialization. A protocol failure, native interruption or lost conversation can leave execution uncertain. Inspect the outcome and start a new agent when appropriate. Conversation loss describes this SDK instance's inability to continue, not proof that a provider deleted persisted history. Accepted work is never replayed automatically; retries can duplicate effects.

### Correlate shared work

Every accepted message exposes its SDK instance `AgentID` on events, results,
and spending rows. It is the same ID as `Agent.Status().AgentID`, including when
two instances have the same configuration name. Native conversation IDs stay
private.

Use explicit per-message labels for collaboration work:

```go
handle, err := builder.MessageWithOptions(ctx, "Review the patch", agents.MessageOptions{
    Correlation: agents.Correlation{
        CollaborationID: "review-room",
        WorkID:          "patch-42",
        Participant:     "builder",
    },
})
```

Supply all three labels as valid UTF-8 together, or leave all empty for ordinary
messages. Invalid UTF-8 is rejected before acceptance so JSON persistence cannot
change the identity.
`Participant` is a caller-assigned stable alias. Reuse it on a replacement agent
while the SDK assigns a distinct `AgentID`; prior events and ledger rows retain
the original instance identity. These labels express attribution and grant no
ownership or permissions. Peer-delivery and supervisor code can submit turns
with the same work identity using this API; it does not create those patterns
or observe native child agents.

`MessageContentWithOptions(ctx, options, blocks...)` adds the same labels to an
ordered content message. Existing `Message`, `MessageContent`, `Run`, and
`Parallel` calls continue to work with empty collaboration labels. Backends
receive copied labels and the accepted `TaskID` in `Request`; event identity is
stamped by the SDK even if the backend supplies different labels.

`Agent.DetailedStatus().Tasks` and each row in `team.DetailedStatus().Agents`
contain independent snapshots of unfinished tasks, sorted by `TaskID`. Each task has its correlation
and a `State` of `queued`, `running`, or `finalizing`, consistent with the existing
queue counters. Completed tasks leave these snapshots; results and ledger rows
retain their historical attribution. The detailed methods return
`AgentDetails` and `WorkloadDetails`. Existing `Status()` methods and the
comparable `AgentStatus` value retain their original shapes and equality
semantics.

`Ledger.SummaryFor` accepts `AgentID` and embedded `Correlation` filters in
addition to name, run, and provider. Nonempty filters combine with AND; empty
fields match all values. For example:

```go
summary := team.Ledger().SummaryFor(agents.SpendingFilter{
    AgentID: builder.Status().AgentID,
    Correlation: agents.Correlation{CollaborationID: "review-room"},
})
```

Old ledger rows keep absent identity fields empty and unknown costs unknown.
A collaboration filter does not assign an identity to an old unlabelled row.

### Workspace isolation and cleanup

Use `PrepareWorkspace` with `CallerWorkspace` to bind a caller-prepared directory before agent startup. Resource ownership is independent of agent ownership: closing or replacing an agent never implicitly cleans its workspace. Explicit `PreserveWorkspace` and `RemoveCleanWorkspace` policies retain caller directories, modified worktrees, and uncertain leftovers. `Snapshot` keeps ownership, paths, and failures inspectable.

Native isolation requires an optional backend contract with verified capability, creation receipts, and host-controlled cleanup. The pinned shared adapters currently reject native isolation; their ordinary working-directory options do not imply worktree creation. See [workspace ownership, usage, and provider limits](sdks/workspaces.md).

### Borrow agents through collaboration channels

Collaboration operation handlers currently support trusted custom `Backend`
implementations that call prepared handlers directly with their SDK `Run` context.
The bundled `SDKRuntime` adapters do not verify the exact originating SDK work of
external native HTTP MCP calls. These collaboration calls are rejected before
host code runs, including during an active parent turn. Calls reaching a prepared
handler return `ErrCollaborationOrigin` (matching `ErrUnsupportedFeature`);
malformed inputs can fail earlier during schema validation. Ordinary native Go
tools remain usable.
The examples below require a trusted custom `backend`.

`NewCollaboration(ctx, options)` supplies a shared bounded lifecycle for host code
that assigns work to caller-started agents. Prepare collaboration tools before
starting each agent, then bind and attach an idle instance under a stable alias with `handle.Attach("builder", builder)`, then send `agents.Work` values on
the caller-owned `options.Work` channel. Each envelope carries `ID`, `Goal`,
`Assignee`, optional `Context`, and `Limits.Timeout`. An empty ID is generated by
the SDK. Participant aliases and work IDs must be valid UTF-8. A work ID is unique
within that collaboration, including completed work.

Sending an envelope only proposes work. Read `handle.Admissions()` for the separate
`WorkAdmission`: `Admitted` establishes acceptance, while `Err` explains rejection.
Accepted work appears in `handle.Snapshot()` before its receipt is published.
`handle.Outcomes()` carries one host-authoritative `WorkOutcome` per admitted item,
with `completed`, `failed`, or `cancelled` state and its original `Outcome`.
Available partial text, structured output and unknown spending remain intact.
The engine stamps collaboration/work/participant correlation and the borrowed
`AgentID`; actual native turns retain their own SDK `TaskID` and existing ledger
accounting. Work rejected before agent submission has no native task or ledger row.
A work error does not by itself fail the engine.

```go
// Install the generic bridge before startup. This callback returns a receipt;
// host code retains authority over work completion and delivery policy.
report := agents.CollaborationOperation{
    Name: "report",
    Description: "Submit a report to host policy.",
    InputSchema: map[string]any{
        "type": "object",
        "properties": map[string]any{"text": map[string]any{"type": "string", "maxLength": 4096}},
        "required": []string{"text"}, "additionalProperties": false,
    },
    Execute: func(ctx context.Context, sender agents.CollaborationInvocation, input json.RawMessage) (any, error) {
        return map[string]any{"received": true, "workId": sender.WorkID}, ctx.Err()
    },
}
bridge, err := agents.NewCollaborationBridge(report)
if err != nil { return err }
team, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{
    "builder": {Provider: agents.Codex, Tools: []agents.Tool{bridge.Tool()}},
}})
if err != nil { return err }
defer team.Close()
builder, err := team.Start(ctx, "builder")
if err != nil { return err }
defer builder.Close()

work := make(chan agents.Work, 1) // caller owns and bounds intake
handle, err := agents.NewCollaboration(ctx, agents.CollaborationOptions{
    Work: work,
    MaxPending: 8,
    MaxWork: 100,
    WorkTimeout: time.Minute,
})
if err != nil { return err }
defer handle.Close()
if err := bridge.Bind(handle, "builder", builder); err != nil { return err }
if err := handle.Attach("builder", builder); err != nil { return err }

work <- agents.Work{ID: "patch-42", Goal: "Review the patch", Assignee: "builder"}
close(work) // finish intake; the engine drains admitted work

// Consume all SDK outputs together; streaming events may be frequent.
admissions, outcomes, events := handle.Admissions(), handle.Outcomes(), handle.Events()
for admissions != nil || outcomes != nil || events != nil {
    select {
    case receipt, ok := <-admissions:
        if !ok { admissions = nil; continue }
        if receipt.Err != nil { fmt.Println(receipt.WorkID, receipt.Err) }
    case outcome, ok := <-outcomes:
        if !ok { outcomes = nil; continue }
        fmt.Println(outcome.WorkID, outcome.State, outcome.Outcome.Result.Text)
    case event, ok := <-events:
        if !ok { events = nil; continue }
        fmt.Println(event.Type)
    }
}
<-handle.Done()
if err := handle.Err(); err != nil {
    // Snapshot retains every admitted terminal outcome, including outputs
    // that could not be delivered after a consumer stalled.
    snapshot := handle.Snapshot()
    fmt.Println(err, snapshot.Work)
}
```

The SDK reads intake directly; it has no hidden intake buffer. `MaxPending` bounds
admitted unfinished work and internal waiters (default 32). `MaxWork` bounds total
retained admissions (default 1024); completed entries remain available for recovery
until the handle is discarded. Reaching either bound rejects proposals with
`ErrWorkLimit`. `MaxParticipants` defaults to 32. Admission/outcome/event buffers
default to 32/32/128, configured with `AdmissionCapacity`, `OutcomeCapacity`, and
`EventCapacity`. All capacities must be positive or zero for defaults. Each work
item has a finite lifetime including agent queue and global/provider admission
waits: `WorkTimeout` defaults to five minutes; a work-specific timeout may shorten
that limit. A cancelled collaboration message still in its agent's queue is
removed and records its terminal outcome without waiting for an earlier native
turn; remaining turns retain their order. An already running turn must finish
cooperative cancellation and accounting so its partial result is preserved.
Coordination waits never reserve native execution capacity, including with global
concurrency one.

A full SDK output fails the collaboration with `ErrCollaborationOverflow`, stops
intake and cancels pending/running work. No output consumer is required for
shutdown: `Snapshot()` retains exactly one terminal outcome for every admitted
item. Channels may retain earlier buffered values and may omit later receipts,
events or outcomes after overflow; use the snapshot for recovery. Every output is
read-only, SDK-owned and closed exactly once before `Done()` closes. Returned
snapshots and result payloads are independent copies.

Closing the caller's work input stops admission and drains accepted work. A nil
work input stays idle until cancellation or `Close()`. The optional caller-owned
`Control` channel accepts `CollaborationControl{CancelWorkID: id}`; unknown or
already terminal IDs are harmless, and closing it only disables controls. The SDK
never closes either caller input. `Close()` and collaboration-context cancellation
stop intake and cancel unfinished work; racing sends may remain unreceived, so
producers should select on their context or `handle.Done()`. A receipt or snapshot,
not successful channel send, establishes admission. Repeated/concurrent `Close()`
calls wait for the same terminal accounting and output closure. `Done()` lets
callers apply their own wait deadline. Backends must honor cancellation and user
callbacks must return, as required by ordinary agent shutdown.

Attachment is exclusive across collaborations and rejects busy or closed agents
before collaboration work runs. Unrelated `Message`, content and attributed
submissions fail with `ErrAgentLeased` even if the labels match. These lease
conflicts match `ErrOwnershipConflict`; output and work-limit errors match
`ErrBackpressure`. `Detach(alias)` returns `ErrAgentBusy` while that participant
has unfinished admitted work, leaving its work and lease unchanged. After normal
settlement, successful detachment releases the lease without interrupting the
native conversation, and the borrowed agent can accept ordinary follow-ups.
Reattachment requires an idle instance. Use the same alias with a replacement
agent to preserve participant identity while prior snapshots retain the old
instance ID. External `Agent.Close()` cancels affected work and
releases its attachment. Collaboration detachment and closure never close a
borrowed agent. Shutdown and external agent closure still cancel unfinished
work. Native cancellation or failure can leave a conversation lost; detachment
does not repair it or replay work. Retain and explicitly close caller-owned
agents after use.

### Prepare and bind collaboration tools

Both construction orders use the same operation validation and authority checks
through the supported custom-backend path.
The agent-first example above installs `bridge.Tool()` before startup, creates a
collaboration, then calls `bridge.Bind(handle, alias, agent)` and `handle.Attach`.
The bridge advertises one tool named `collaboration` with a fixed envelope:
`{"operation":"report","input":{"text":"review ready"}}`. It rejects unknown
or duplicate envelope fields, unknown operations, invalid operation inputs and
spoofed sender fields. Define 1–64 operations before constructing the bridge.
Their names, schemas and callbacks remain fixed; descriptions should explain
input limits because the generic native schema cannot display every operation's
constraints. Host instructions should describe available operation names.

For collaboration-first construction, build ordinary tools from the existing
handle and install them before starting the instance:

```go
tools, err := handle.Tools("builder", report)
if err != nil { return err }
preboundTeam, err := agents.New(agents.Options{Backend: backend, Agents: map[string]agents.AgentConfig{
    "builder": {Provider: agents.Codex, Tools: tools},
}})
if err != nil { return err }
defer preboundTeam.Close()
preboundBuilder, err := preboundTeam.Start(ctx, "builder")
if err != nil { return err }
defer preboundBuilder.Close()
// The generated collaboration_report tool takes {"text":"review ready"}.
if err := handle.Attach("builder", preboundBuilder); err != nil { return err }
```

Use one complete collaboration operation catalog per instance, alongside any
ordinary Go tools. Generated tools carry opaque `Tool.CollaborationBinding`
metadata; install them intact. Changing their name, description or schema fails
startup. A named agent configuration may start multiple instances: wrappers and
bindings belong to each exact `AgentID`. Bind each generic instance explicitly;
binding one instance does not prepare another same-name instance. Bind rejects
busy, leased or closed instances and bridges not installed on that instance.
Attachment rejects absent tools, unbound bridges and mismatched collaborations
or aliases with `ErrCollaborationTools`, which matches `ErrOwnershipConflict`.
It never adds native tools to an unprepared running agent.

`CollaborationInvocation` supplies infrastructure-owned collaboration, work,
participant, instance and task identity, plus membership and grant revisions.
Public message correlation, model arguments and caller context keys cannot
supply sender authority. Supported direct custom-backend calls check the exact
active instance/task, current membership and current host grants. Detached or
replaced membership cannot reuse an earlier execution context. Operations run
outside SDK locks and should return receipts promptly, honor cancellation and
leave routing/work-status decisions to host policy. There is no public peer-send API or public pattern composition here.
Custom backends invoke the prepared `Request.Agent.Tools` handlers with their
`Run` context; reconstructing an unrelated context cannot supply SDK authority.
A custom backend must preserve this trust boundary rather than hand its `Run`
context to native/background callers with unverified origin.

External HTTP calls have explicitly unknown originating work in these adapters.
They never inherit the active parent's collaboration execution stamp. A bearer
endpoint token proves endpoint access, not main/child identity or original work.
Even native thread/session identity or an asserted `_meta` field cannot supply
that proof. Current Codex, Claude and Antigravity adapters therefore reject
HTTP collaboration-operation calls. Calls reaching the prepared handler receive
the safe provenance error; malformed inputs can fail earlier during schema
validation. Attachment checks preparation but does not promise native origin
support. This limitation concerns privileged collaboration dispatch, not native
MCP or background-task capability. No operation is attributed to later work or a replacement membership
by guessing from when its HTTP request arrives.

Installing the catalog initially approves its operations. Host code can call
`handle.SetToolGrants(alias, "report")` to restrict or restore a subset of those
installed names, or call it with no names to revoke all. Unknown names fail
without changing grants. Grants remain restricted after detach/rebind/reattach.
The authorization state lock is the dispatch boundary: revocation or release
that wins first rejects the call. A call authorized first may complete with its
original identity and revisions; revocation requests cancellation of its callback
context. Go code cannot be forcibly stopped. Public busy detach leaves active
work and its tool authority unchanged; shutdown and external closure cancel them.
Host operations requiring a later side-effect admission point must check their
captured revision there as part of their own transactional policy.

Binding, grants and detachment never change advertised names, descriptions or
schemas, so they do not invalidate a prompt cache through tool-definition changes.
Changing definitions requires a newly prepared replacement instance and can
invalidate the native provider's prompt cache; this API does not promise cache
retention across definition changes.

### Host-reviewed peer routing

Set `CollaborationOptions.Peers` to enable bounded peer proposals, decisions and
receipts. Install `CollaborationPeerOperation()` through `handle.Tools(alias,
operation)` or `NewCollaborationBridge(operation)` before starting agents. Both
construction orders keep the advertised schema fixed. These operations require a
trusted custom `Backend` invoking the installed tool with its original `Run`
context. Bundled native HTTP tools return `ErrCollaborationOrigin`: endpoint
credentials, model arguments and an active parent turn do not establish the
originating work or native-child authority. Ordinary Go tools keep their contract.

The fixed peer operation accepts either:

```json
{"action":"propose","key":"review-1","recipients":["reviewer"],"content":"Please check the result."}
```

or `{"action":"receive"}`. A proposal may use `"group":"reviewers"` instead
of `recipients`. Host code configures groups with
`handle.SetPeerGroup("reviewers", "reviewer", "tester")`. Group membership does
not grant routing approval. Sender, instance, task and work identity are stamped
by the SDK; identity fields in arguments are rejected. A repeated key within the
same work, participant and instance returns the original proposal receipt when
its content and targets match; conflicting retries return `ErrPeerConflict`.

Read `handle.PeerProposals()` and send host decisions on the caller-owned
`PeerOptions.Decisions` input. For example, approving a directed proposal uses
its exact candidate aliases and a current room revision:

```go
proposal := <-handle.PeerProposals()
decisions <- agents.PeerDecision{
    ID:         "decision-1",
    ProposalID: proposal.ProposalID,
    WorkID:     proposal.WorkID,
    Kind:       "approve",
    Revision:   handle.Snapshot().Peers.Revision,
    Recipients: []string{"reviewer"},
}
```

Use `reject` without recipients or replacement content, or `redirect` with exact
recipients and nonempty replacement content. An approval must match the frozen
candidate set and current group membership. Stale room revisions, changed grants,
wrong work IDs, detached instances and invalid recipients have no routing effect.
After a group change, host code must explicitly review the current snapshot and
redirect if it wants a different recipient set. An identical decision ID/payload
is idempotent; a conflicting retry is recorded without repeating effects.
Decisions govern delivery; they never finalize authoritative work status.

Peer tools return immediately with proposal receipts and eligible inbox messages.
They never wait for policy or another model and never acquire another execution
slot. Delivery accepted during an active turn can appear at the next peer-tool
boundary for the same work. If the turn ends first, the SDK queues one follow-up
turn. A recipient busy with different work receives a separate queued turn, so
accounting keeps the correct work identity. Ordinary tool output is unchanged;
there is no immediate native interruption or speaker scheduler. Independent
instances can progress concurrently while each instance runs one native turn at
a time, including when the orchestrator concurrency is one.

`PeerReceipts()` distinguishes approval and terminal routing results. Tool inbox
delivery means a payload was returned through the tool, not that a model read or
understood it. Follow-up turn results preserve partial output and accounting;
inbox delivery uses the existing turn's accounting without creating another
ledger entry. `Snapshot().Peers` retains copied proposals, decision attempts,
redirections, immutable recipient instances, delivery IDs, modes, task IDs and
terminal outcomes. Receipt/output loss does not erase these records or make a
retry a new delivery.

Proposal lifetimes are bounded by `PeerOptions.Timeout` and the original work
lifetime. Pending routing can outlive the original conversation outcome without
rewriting that outcome. `CancelWorkID` still cancels those routes after the
original turn finishes. Nil decision input causes expiry; closing it rejects
pending proposals and disables further proposals. Closing work input drains
accepted work and routing. Close, cancellation and external agent closure settle
routing and release borrowed agents without closing them automatically. Detach
returns `ErrAgentBusy` while the participant owns unsettled peer routing.

Peer keys, work IDs, aliases and group names used for routing are limited to
256 UTF-8 bytes. Peer options bound pending and lifetime proposals, pending deliveries, recipients,
content/reason bytes, retained decision attempts and SDK outputs. Saturation fails
the collaboration explicitly with `ErrCollaborationOverflow`, cancels unfinished
work and retains accepted terminal records in its snapshot. Oversized host input
is rejected before retention. Read outputs or recover through the snapshot;
submission and proposal receipts are separate from host approval. Caller inputs
remain caller-owned, and SDK outputs close exactly once before `Done` closes.
