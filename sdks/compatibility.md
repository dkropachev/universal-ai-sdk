# Runtime compatibility and migration

| Behavior | Codex 0.172.0 | Claude Code 2.1.337 | Antigravity CLI 1.5.28 |
|---|---|---|---|
| Native connection | app-server JSON-RPC stdio | SDK bidirectional stream-json | ACP 1 stdio |
| Additional instructions | Developer instructions | Coding preset + append | Advertised prompt-append extension |
| Go tools | Authenticated HTTP MCP | Authenticated HTTP MCP | Advertised HTTP MCP |
| Native authorization | Typed one-request decision | Typed tool decision | ACP allow-once option |
| Structured output | Native turn output schema + local JSON validation | Native JSON schema flag + structured result validation | Requested output schema rejected before model work |
| Usage | Cumulative token deltas | Cumulative per-model and USD deltas | Context occupancy excluded; USD deltas when reported |
| Native headless subscription login | Device authorization | Cached login or explicitly provisioned automation token | URL/code with Linux keyring |

The SDK preserves native loops and capabilities but does not promise identical tools, skill discovery, hooks, models, permissions, accounting or subscription eligibility. Each runtime stores private configuration under `Directory/state/<provider>`; API mode uses separate state. Installed binaries persist and never advance automatically. New agents start new conversations even across repeated workflow runs.

A private directory is configuration isolation, not an OS sandbox. Native tools run with their native permission policy and the workflow user's OS privileges. Go tools run in your process and must honor cancellation. Native keyrings can remain shared by the OS user. Closing agents releases processes and endpoints while preserving login/setup state. Linux process groups receive cooperative EOF/termination, then forced termination after a bounded grace period, including descendants.

Authentication is delegated to native provider applications. Login defaults to subscription, never falls back to API billing, and checks cached auth before starting work. Set API mode and credentials explicitly. Codex refreshes cached tokens during normal use; Claude automation can use an explicitly supplied `CLAUDE_CODE_OAUTH_TOKEN`, while ordinary logins have renewal limits. Antigravity requires accessible Linux keyring services for subscription sign-in.

These subscription paths target people executing their own workflow binaries with their own accounts. They do not establish permission for hosted commercial services or credential intermediation. Review [Codex auth endpoint conditions](https://learn.chatgpt.com/docs/app-server#auth-endpoints), [Claude credential conditions](https://code.claude.com/docs/en/legal-and-compliance#authentication-and-credential-use), and [Antigravity conditions](https://antigravity.google/docs/faq/). Use an appropriate provider-supported commercial/API arrangement where required.

## Migration

- Keep `Backend.Run(context.Context, Request, func(Event)) (Response, error)`. `Request.AgentID` now identifies a logical instance, including identical configurations.
- Remove public `Session`, `Resume`, `Result.Session`, session accessors and protocol clients. Retain an owned `Agent` and send follow-up messages. Conversation IDs and cumulative baselines stay private.
- Replace `SDKRuntime.Node`/`SessionDirectory` and all JavaScript/Python adapter options with a fresh private native runtime installed by `InstallRuntime`.
- Use `OnQuestion` for typed questions, `OnInput` for legacy free text, and `OnApproval` for authorization. Unhandled approvals are denied. Unsupported native dialogs fail explicitly.

| Question surface | Identity | Choices and free text | Sensitive handling |
| --- | --- | --- | --- |
| Codex native | Native question IDs; generated option IDs | Multiple questions; single-select plus optional notes; `isOther` adds None of the above; free text only without options | Native `isSecret` requires explicit opt-in |
| Claude native | Generated question and option IDs; native answers keyed by question text | 1–4 questions, 2–4 options, multi-select and Other; ambiguous text/labels and annotations rejected | No native sensitivity flag |
| Shared MCP, all providers | Caller-supplied question and option IDs | Multiple questions, single/multi-select, optional free text | Explicit `sensitive` requires opt-in |

Every typed response answers all questions once or cancels the entire request. Native cancellation becomes an error/denial; MCP cancellation becomes a tool error. `request_input` retains its original string contract. Native and shared question callbacks prefer `OnQuestion`; only a lone nonsensitive free-text native question falls back to `OnInput`. Question content and answers stay out of diagnostic/accounting events, but a model can repeat its inputs in model output. See each provider guide for pinned wire limits.
- Optional `BackendStarter.Start(ctx, Request)` initializes without model work. Optional `BackendCloser.CloseAgent(ctx, AgentID)` releases instance resources. Custom backends retain their own private state by AgentID.

Never replay a crashed or interrupted operation automatically. A failed native instance stays failed; explicitly starting another agent makes the loss of conversation visible. Accounting records accepted failures/cancellations once, and unknown values remain unknown. Provider estimates and subscription valuations are not charged amounts.
