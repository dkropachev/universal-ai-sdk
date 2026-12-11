# Antigravity binding

`AgentConfig.StreamOutput` exposes text `agent_message_chunk` updates as deltas for one synthetic message per task, followed by a full snapshot on successful prompt completion. For the reviewed 1.5.28 binding, this adapter consumes text chunks without native message identity. It does not consume optional `messageId` values or infer boundaries between native assistant messages. `tool_call` and `tool_call_update` expose only normalized kind/status and a host-generated operation ID; native titles, locations, raw inputs and outputs are excluded. Updates that omit kind or status retain the last known value for that operation. The final `session/prompt` result remains authoritative for task completion.

The Go adapter controls unmodified **Antigravity CLI 1.5.28** (`agy acp --stdio`) using ACP 1. Checked-in initialization capabilities and CLI help live under `contracts/antigravity/1.5.28/`. Native tools, subagents, compaction and skill/plugin discovery remain native.

`Instructions` uses `_meta.antigravity.systemPrompt.append` when the initializer advertises that extension. Missing prompt-append or HTTP MCP capability rejects startup. Registered Go tools use ACP HTTP MCP server descriptors with an authenticated agent-specific endpoint. One process and one new ACP session belong to each Go agent. Protocol loss or uncertain cancellation fails that instance, without reconnecting or replaying work.

The supported `Native` field is `agent`, a nonempty native agent selector. Old Python `config`, `python`, `saveDir`, trajectories, resume, permission bypasses and replacement system prompts are rejected. Use native files/plugins for supported customization and `SDKRuntime.Env` for credentials. Model selection must match `session/new.models.availableModels`; partner catalogs available in other Antigravity products cannot be assumed available to a generic ACP client. See [ACP model availability](https://antigravity.google/docs/ide/extensions/acp/#models-and-thinking-level).

The pinned ACP contract advertises no output-schema constraint. `AgentConfig.OutputSchema` with `SDKRuntime` is rejected before model work with `ErrUnsupportedOutputSchema`; the SDK does not replace schema enforcement with prompt instructions. Custom backends remain responsible for their own native constraints and may supply `Response.Structured` for shared local validation.

`session/request_permission` maps to `OnApproval`. Allowing selects only an `allow_once` option; denying selects `reject_once`, or cancellation when no matching option exists. Permanent grants are never selected. Unsupported ACP client filesystem/terminal requests fail explicitly rather than running untracked host actions. Questions use the shared MCP `request_input` tool; there is no blanket mapping of arbitrary native dialogs.

ACP usage updates distinguish context occupancy (`used`/`size`) from billable tokens. The adapter does not value occupancy. API-equivalent token cost remains unknown without reported billable counters. Cumulative USD `cost` values can yield per-message deltas; other currencies and missing values remain unknown.

`ANTIGRAVITY_APP_DATA_DIR` and the ACP `--app-data-dir` flag isolate application state. `AGY_CLI_DISABLE_AUTO_UPDATE=1` suppresses the pinned CLI's self-updater. Subscription Login delegates native Google sign-in; headless mode uses `login --no-browser`. Cached auth is checked by `login --status` before startup. Explicit API credentials instead use ACP `authenticate` with the provider's advertised method; native OAuth status is not an API-key validity check.

Linux subscription authentication needs a running D-Bus session and an accessible, unlocked Secret Service keyring such as GNOME Keyring or KWallet. Setup probes the service without reading secrets. A directory does not isolate OS-user keyring storage. See [native Linux troubleshooting](https://antigravity.google/docs/cli/troubleshooting/).

Subscription access targets users running their own binaries and accounts. Hosted/commercial use and account credential intermediation require separate review of [Antigravity's current conditions](https://antigravity.google/docs/faq/).
