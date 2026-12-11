# Codex binding

`AgentConfig.StreamOutput` enables `item/agentMessage/delta` and completed agent-message snapshots, preserving item identity behind host-generated message IDs. Item lifecycle metadata and MCP progress become `native.progress`; free-form MCP messages, inputs and outputs are excluded. The reviewed delta/progress schemas are checked in alongside the existing app-server schemas. Completed message snapshots replace streamed blocks, and the completed turn still selects the authoritative final answer.

The Go adapter controls unmodified **codex-cli 0.172.0**, using the app-server's bidirectional JSON-RPC stdio protocol. [Official app-server documentation](https://learn.chatgpt.com/docs/app-server) describes initialization, threads, turns, approvals and authentication. Reviewed generated schemas are under `contracts/codex/0.172.0/`; the manifest pins official Linux release artifacts.

Installation includes the matching official `codex-code-mode-host` companion next to `codex`. Both archives are pinned by checksum and promoted together; startup verifies both executables before accepting work. The companion has no version command, so its version is bound through the pinned release artifact and verified receipt.

Each Go agent owns one app-server connection and one new thread. `Instructions` maps to `developerInstructions`, preserving native system instructions and tools. Go tools use a private authenticated HTTP MCP server configured on the thread. Explicitly registered Go tools are authorized on this private MCP server and restricted to its registered catalog, matching Claude’s allowed-tools behavior. Native shell/file authorization still uses the configured approval policy and `OnApproval`. Native skills/plugins, subagents and compaction remain native. Follow-ups reuse the same thread; thread loss or interruption fails subsequent messages until the workflow explicitly starts another agent.

Supported `Native` options:

| Object | Fields |
|---|---|
| `thread` | `approvalPolicy`, `approvalsReviewer`, `sandbox`, `serviceTier`, `config` |
| `turn` | `effort`, `summary`, `outputSchema` |

For example: `Native: map[string]any{"thread": map[string]any{"sandbox": "read-only", "approvalPolicy": "untrusted"}}`. Values must satisfy the pinned native schema. Thread/turn IDs, input, model, directory, instructions, credentials and MCP configuration belong to the controller and cannot be overridden. Old `client`, `codexPathOverride`, `sandboxMode`, `skipGitRepoCheck`, dynamic-tool, resume, and SDK execution options are rejected with migration guidance. Put filesystem skills and supported native settings in the private `CODEX_HOME` or project configuration.

`thread.config` accepts boolean switches for `features.shell_tool`, `features.unified_exec`, `features.js_repl`, `features.code_mode`, `features.multi_agent` and `features.multi_agent_v2`. A deterministic host can disable these model-facing tools while retaining its registered Go MCP tools. These switches come from the pinned native configuration schema; arbitrary configuration and MCP overrides are rejected. Omitted switches retain the provider defaults.

Shared `AgentConfig.OutputSchema` maps to `turn/start.outputSchema`, documented by the pinned generated schema. The final answer is parsed and validated locally before it appears in `Result.Structured`; ordinary `Result.Text` is retained. A local schema mismatch fails that task with its usage intact and leaves the completed thread available for a follow-up. Shared `OutputSchema` conflicts with the legacy `Native.turn.outputSchema` field; use one or the other. The legacy native-only option continues to return text without the shared validation contract.

Command/file-change authorization maps to `OnApproval`; allow-once returns native `accept`, denial returns `decline`. Additional permission requests receive only turn-scoped grants. Native policy may allow operations without a callback. `item/tool/requestUserInput` maps to `OnQuestion` with every question, native question ID, header, option label/description, free-text availability and sensitivity flag. Native options have no IDs, so the SDK generates request-scoped option IDs. The pinned protocol has no multi-select declaration; native choices are single-select, and `isOther` allows a separate free-text answer. A question with no options accepts free text and can fall back to `OnInput` when it is the only nonsensitive question.

`isSecret` requires explicit `AllowSensitiveQuestions` plus `OnQuestion`. The SDK validates thread/turn identity and answer membership before sending labels in the native `answers` map. Cancellation is an RPC error because this native response has no cancellation field. Deprecated `autoResolutionMs` never supplies an answer or approval. Unsupported question fields fail explicitly; MCP elicitations remain declined. Shared MCP `request_questions` also supports multi-select.

`thread/tokenUsage/updated.tokenUsage.total` provides the cumulative baseline. Per-message token deltas include every reported model call; `last` is not used. Cached input is disjoint from uncached input, and output already includes reasoning. Unreported model routing or tool costs remain outside the estimate.

Private `CODEX_HOME` retains native credentials; app-server itself performs refresh. Login checks `account/read` with native refresh enabled before work, and `LoginHeadless` delegates `codex login --device-auth`. Explicit API billing uses environment-provided `CODEX_API_KEY`/`OPENAI_API_KEY` through native account login in separate API state. Subscription/API conflicts fail. The app-server has no auto-upgrade operation in this execution path; binaries remain pinned. See [official authentication guidance](https://learn.chatgpt.com/docs/auth).

Subscription support is for users running their own workflow binaries with their own accounts. App-server authentication is not permitted for commercial or hosted services; those need the applicable supported authentication arrangement. Consult [the current auth endpoint conditions](https://learn.chatgpt.com/docs/app-server#auth-endpoints).
