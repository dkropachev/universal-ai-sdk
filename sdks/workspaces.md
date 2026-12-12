# Workspace ownership and cleanup

`PrepareWorkspace` separates workspace resources from agent ownership. Choose an existing caller directory or verified provider-native creation explicitly. A directory binding is not a filesystem sandbox: native and Go tools retain their own permissions and can access other paths.

```go
workspace, err := agents.PrepareWorkspace(ctx, nil, agents.WorkspaceOptions{
    Mode: agents.CallerWorkspace,
    Directory: "/absolute/path/to/caller-prepared-checkout",
    Cleanup: agents.PreserveWorkspace,
})
if err != nil {
    return err
}
config, err := workspace.Bind(agents.AgentConfig{Provider: agents.Codex})
if err != nil {
    return err
}
// Supply config to Options.Agents before New/Start.
```

`Bind` copies the configuration, validates directory identity, and rejects conflicting directories. Native workspaces also reject a different provider. Both paths must be existing absolute plain directories; symlinks in a supplied path are rejected, including components followed by `..`. Caller-prepared worktrees, ordinary directories, and their files always remain caller-owned. Even `RemoveCleanWorkspace` cannot authorize their deletion.

For native creation, pass the backend used for execution and set `Mode: NativeWorkspace`, `Provider`, the caller-owned source checkout in `SourceDirectory`, and an existing private `Root`. Do not set `Directory`. The SDK reserves a unique container under Root, then supplies the source checkout, a new `worktree` path and ownership token to `BackendWorkspace.CreateWorkspace`. Only a matching creation receipt establishes native ownership. A nonnil workspace returned together with an error retains the container, requested path, ownership information, and error for inspection. Keep that handle even when creation fails or is canceled.

The optional `BackendWorkspace` contract leaves required `Backend` unchanged. A native provider must report `FeatureWorkspaceIsolation` as supported and available, with reviewed version and contract evidence. Unsupported support returns `ErrUnsupportedFeature`; unknown support or unknown/unavailable availability returns `ErrUnavailable`. This check does not launch a process or submit model work. The backend must create a new resource, never reuse a borrowed worktree, retain resources until explicit cleanup, and return ownership receipts on partially successful creation.

The bundled Codex 0.172.0, Claude 2.1.337, and Antigravity 1.5.28 shared adapters report native workspace isolation as unsupported. Claude's native CLI does have `--worktree [name]`; that flag alone does not establish SDK ownership or host-controlled cleanup. Creation can use native hooks and can reuse existing named worktrees, while the native session owns cleanup. The shared adapter therefore does not expose that flag as an isolation guarantee. See [the reviewed workspace contract](../contracts/workspace-isolation.json). Caller-prepared directories work with all three adapters.

`workspace.Snapshot()` returns synchronized owned state, including paths, separate container/native ownership, policy, modification observation, and the last error. Snapshots do not probe the provider. Workspace preparation and cleanup impose a 30-second deadline on backend operations; backends must honor their contexts. Caller cancellation can expire sooner. No resources are deleted automatically on creation failure, cancellation, agent closure, replacement, or garbage collection.

Quiesce agents and any other workspace users before calling `workspace.Cleanup(ctx)`. The workspace does not close or detach borrowed agents. Cleanup applies its configured policy:

- `PreserveWorkspace` (also the default) retains all resources.
- `RemoveCleanWorkspace` removes only a verified SDK-created native resource and its empty SDK container. Modified workspaces remain at their recorded paths with state `preserved_modified`. Unknown modification state or failed cleanup leaves `cleanup_failed` and its error.

A native backend must count untracked/ignored files and commits whose removal would lose work as modifications. Its removal operation must revalidate ownership and refuse new changes atomically with removal; a clean inspection alone is insufficient. The SDK rechecks root/container/directory identities around backend calls, rejects observed symlink or replacement paths, and never recursively deletes an unrecognized container. Root protection against concurrent mutation by other processes remains the caller's responsibility; this API is not an OS security boundary.

Cleanup calls serialize and successful removal is idempotent. Acknowledged native removal is not repeated if only removal of a nonempty container fails; reconcile its extra files and explicitly retry cleanup. An uncertain native failure is never retried automatically. Preserve and inspect it, reconcile the backend's state before an explicit retry, and do not recreate or replay the original creation. Without a validated native receipt, cleanup can remove only the SDK-created container if it is empty. Uncertain native leftovers require caller reconciliation and stay discoverable through the snapshot.
