# Native child observation

`Agent.NativeChildren()` returns an owned, synchronized snapshot without running a model. `OnEvent` receives `native.child` updates independently of `StreamOutput` and parent `TaskHandle.Wait`. Decode `Event.Data` into `NativeChildEvent`. A parent result can arrive before child start, progress or terminal activity. Child observation uses no host execution slot.

```go
snapshot, err := agent.NativeChildren()
if err != nil {
    return err
}
for _, child := range snapshot.Children {
    fmt.Println(child.ChildID, child.State, child.Terminal, child.OriginKnown)
}
```

Each child has a host-generated `ChildID`; a provider-identified run also has a host-generated `RunID`. Native conversation, task, session, tool-use and turn IDs remain private. `ParentChildID` is set only from observed ancestry. `OriginKnown` and `AncestryKnown` are separate: missing values never mean the current host task or the main native thread. Available child-launch `TaskID` and collaboration/work/participant correlation remain attached when a later parent turn starts. Late events enter a collaboration only while the same instance retains its lease and the original admitted work matches. This launch attribution is not proof of a later child run's host-work authority. Events do not complete or modify host-authoritative work status.

`State` describes evidence about a native run. `Terminal` does not mean that the child thread can never run again. A later identified run can resume the same child. Parent completion, idle/unloaded thread status, disappearance from background membership, process shutdown and host cancellation never establish child success. Missing starts, missing run identity and conflicting/incomplete observations retain uncertainty. `Live` is optional background membership, separate from terminal state. Unknown status values normalize to `unknown`.

| Pinned adapter | Observation | Accounting ownership | Ordinary Go-tool context |
|---|---|---|---|
| Claude Code 2.1.337 | Local-agent task lifecycle and replacement background membership | `parent_aggregate` where a later authoritative cumulative result includes the activity | Explicit `unknown` origin; ordinary external HTTP MCP does not identify the originating child |
| Codex 0.172.0 | Observed spawn/activity, child thread/turn/status and token notifications | `unknown` child-tree spending coverage | An observed child thread and matching session can identify a host `ChildID`; exact originating host work/run remains unknown |
| Antigravity 1.5.28 | `unsupported`; generic tool progress is not child evidence | Unknown | Unknown |
| Existing custom backend | `unknown` unless it implements `BackendNativeChildren` | Backend-declared ownership | Backend-defined context |

No pinned adapter guarantees exhaustive visibility. `Complete` remains false even when `Support` is `supported` and `Availability` is `available`. Native Codex creation notifications can be missed upstream without resynchronization. Claude does not emit an initial membership snapshot. The SDK does not resume/read/adopt native children to fill those gaps. Provider contract references are in `contracts/*/*/child-contract.json`.

`NativeToolContext(ctx)` returns explicit attribution for SDKRuntime HTTP tool calls. This metadata grants no collaboration membership, policy grant or work authority. The native HTTP collaboration operations still reject unproven exact work origin with `ErrCollaborationOrigin` (which matches `ErrUnsupportedFeature`). Missing, foreign, closed or mismatched child metadata yields unknown identity. Tool events have generated call IDs and optional child identity, with no fabricated host work correlation. Ordinary tools can run between parent turns under the native connection/request lifetime; input/question handlers still require an active interaction window. Canceling a native parent turn retains the existing policy of closing its uncertain native conversation.

`Usage` holds cumulative observation counters, with `Scope` identifying `run`, `thread`, or unknown. Nil counters mean unreported, not zero. Counters never create ledger rows. Claude cumulative `modelUsage`/`total_cost_usd` remains the single accounting owner; aggregate snapshots 7 then 10 charge 10 in total, even if child progress reports 3. Activity after the last aggregate has unknown final spending until another authoritative aggregate arrives. Codex child thread counters do not establish parent-tree coverage, prices, or separate billable deltas and are never added to the parent ledger. A custom backend can declare `independent` ownership; it remains responsible for returning authoritative per-message accounting once through `Backend.Run`. Repeated child observations do not submit another charge.

Host `Concurrency`, `ProviderConcurrency`, room/pipeline limits, spending reservations and work budgets govern admitted host turns and their reported accounting. Native children use provider scheduling, can outlive a parent execution slot, and are not portably gated or fully metered by these limits. Child observation provides no strict child concurrency or spending enforcement guarantee. No strict-child-enforcement configuration is offered.

Observation retains at most 256 child/unclassified records, 1,024 entries in each private origin/membership map, and 64 identified runs per Codex child. Notification/observer queues hold 256 events; controller delivery also limits pending encoded data to 1 MiB, plus one in-flight callback. Overflow records an error matching `ErrBackpressure`, preserves terminal child snapshots and collaboration outcomes, and cancels affected collaboration work. Native intake/router overflow also stops the uncertain connection. Delivery-only overflow preserves the caller-owned instance for recovery and explicit closure. Callback panic also fails delivery without exposing its panic value. User callbacks run outside SDK locks; keep them responsive. `Wait` settles the parent and does not drain lifetime child events.

`NativeChildren` retains a recovery snapshot after `Close`, including observation loss and known terminal evidence. SDKRuntime hands the final snapshot to the controller after notification intake exits, including terminal frames processed during shutdown. Custom backends can implement optional `BackendNativeChildrenCloser` for the same final handoff; legacy backends retain their last available view. Failed or timed-out closure retains a lost, uncertain partial view and the actual closure error. Closing the SDK instance ends its owned connection and observer; unsettled native children become unknown. This does not prove that provider-owned or off-host child work stopped. The SDK sends no per-child stop/close command, creates no child `Agent`, and never replays work. Collaboration detach leaves a borrowed agent and its instance-scoped observation with its caller; it removes the collaboration association. Observation failure, native cancellation or external instance closure can make that instance unusable as documented above.

Tests use bounded Go subprocess fixtures and fake backends for cross-turn delivery, ancestry, partial/out-of-order updates, cancellation, transport loss, accounting, tools, detach and overflow recovery. No authenticated model check is required; live checks remain explicit opt-ins.
