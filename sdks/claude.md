# Claude Code binding

`AgentConfig.StreamOutput` adds `--include-partial-messages`. The matching official Agent SDK 0.3.337 defines the `stream_event` wrapper and complete `assistant` blocks. Text deltas use the native message ID and content-block index internally; public IDs are host-generated. Complete blocks replace partial text. Main-conversation output is selected by session and `parent_tool_use_id`; thinking and subagent content are excluded. Synthetic `assistant` frames marked with `error` are provider diagnostics and never become answer events or replace a genuine partial answer. Tool starts, progress heartbeats and tool-result completion emit metadata only. Block-stop marks generated input completion, not tool execution completion. See `contracts/claude/2.1.337/streaming-contract.json` for the reviewed package and flag contract.

Failed turns preserve available genuine assistant text and accounting. Native API-error result text is diagnostic and excluded, including results with `subtype: success` and `is_error: true`. Unchecked permission denials can set that same error flag while `result` still contains the genuine final answer; that answer remains in `Result.Text`. The task still returns an error and the uncertain conversation rejects further messages.

The Go adapter controls unmodified **Claude Code 2.1.337**, using bidirectional SDK stream-json over stdio. It retains one process per agent and submits sequential native user messages. Native tools, context management, compaction, subagents, skills and filesystem/plugin discovery remain in Claude Code.

Claude's default SDK prompt is minimal. The adapter explicitly uses the SDK mapping for `{type: "preset", preset: "claude_code", append: Instructions}`: omit `systemPrompt` from initialization and supply `appendSystemPrompt`. An empty `systemPrompt` would instead select the minimal prompt. This mapping was checked against the native initializer and the official SDK wrapper. See [official system-prompt documentation](https://code.claude.com/docs/en/agent-sdk/modifying-system-prompts).

Supported `Native` options:

| Field | Values |
|---|---|
| `permissionMode` | `default`, `plan`, `acceptEdits`, `dontAsk` |
| `tools` | Native built-in tool-name array; an empty array disables them |
| `settingSources` | Array of provider-supported setting sources |
| `effort` | `low`, `medium`, `high`, `xhigh`, `max` |
| `maxTurns` | Positive integer |
| `plugins` | Local native plugin directory paths |

Other SDK options, custom/replacement system prompts, resume IDs, custom transports, environment overrides and permission bypass modes are rejected. Configure environment through `SDKRuntime.Env`. Native settings may still govern automatic permissions and hooks; discovery is not identical to other providers.

Shared `AgentConfig.OutputSchema` supplies the pinned application's `--json-schema` option for its persistent stream-json process. Successful native results expose schema output in `structured_output`, which the adapter preserves separately from ordinary `result` text. The orchestrator validates that JSON locally before publishing `Result.Structured`. Missing structured output is an error even if ordinary answer text happens to contain valid JSON. A local validation failure retains usage and leaves a completed conversation available for follow-ups; native execution failures retain existing failure behavior. The reviewed flag and result-field evidence is recorded in `contracts/claude/2.1.337/structured-output-contract.json`.

Go tools use authenticated HTTP MCP. Their registration explicitly allows the `mcp__universal__*` capability. Native `can_use_tool` requests separately call `OnApproval`, with no saved permission update. Unhandled requests are denied. `AskUserQuestion` is handled separately by `OnQuestion`, never by `OnApproval`. The pinned tool supports 1–4 questions, each with 2–4 choices, descriptions, optional previews, a multi-select flag and automatic Other/free text. Native question/option IDs are absent: the SDK generates request-scoped IDs for the host and translates selected IDs back to labels. Replies preserve the original input and add `answers` keyed by exact question text. Native multi-select answers join labels with commas.

Duplicate question text or option labels, comma-bearing multi-select labels, nonempty prepopulated answers/annotations and unknown fields are rejected to avoid ambiguous or discarded semantics. A typed answer selects options OR supplies free text; notes attached to selections and unanswered annotations are unsupported by this adapter. The native `AskUserQuestionOutput` does declare `annotations[question].unanswered` (`skipped`, `replied_in_chat`, `dismissed`); the SDK does not synthesize these outcomes. Native AskUserQuestion has no sensitivity flag: shared MCP questions can explicitly request sensitive handling. Cancellation or unavailable/invalid handlers return a native denial, with no invented cancellation fields. `control_cancel_request` cancels the callback context; completed messages also end the input window. A reply waiting for the serialized writer is checked again after writer acquisition, immediately before calling the OS write, and skipped if canceled at that check. Later cancellation can race with the write and cannot retract it once started. The distinct native `request_user_dialog` API is unsupported. Shared `request_input` remains available for `OnInput`.

Native `modelUsage` and `total_cost_usd` are cumulative in a streaming conversation. Private baselines yield per-message deltas across models, including native subagent usage where reported. Main-loop-only usage is insufficient to value subagents; missing full model usage stays unknown. Native error and startup results can have incomplete/reset counters; those never become fabricated complete zero estimates.

Private `CLAUDE_CONFIG_DIR` preserves native state; `DISABLE_AUTOUPDATER=1` disables native updates. Automatic login delegates `claude auth login --claudeai`. Before work, native `auth status --json` must report a logged-in account; configured API/provider routes conflict with subscription mode.

For unattended execution, explicitly provision `CLAUDE_CODE_OAUTH_TOKEN`. Native `claude setup-token` generates a one-year token without persisting it; the workflow never captures or stores that output. The pinned application has no device-auth command, so headless Login reuses valid credentials/token configuration or returns this native setup guidance. Cached interactive logins still have renewal limits. See [official authentication documentation](https://code.claude.com/docs/en/authentication).

Users must run their own workflows with their own accounts. Hosted/commercial integration and credential intermediation have separate authentication restrictions; this library does not authorize sharing subscription tokens. Review [authentication and credential-use conditions](https://code.claude.com/docs/en/legal-and-compliance#authentication-and-credential-use) for your deployment.
