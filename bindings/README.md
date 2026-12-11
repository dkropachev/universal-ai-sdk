# Binding maintenance

`manifest.json` is the reviewed source of exact versions, official artifact locations/checksums, capabilities and protocol provenance. Codex checksums come from official GitHub release asset digests, Claude checksums from the official release manifest, and Antigravity SHA-512 digests from official platform manifests. Historical URLs stay pinned when upstream rolling manifests advance. Artifact `companions` list additional required executables; Codex requires the matching `codex-code-mode-host`. Installation and reuse verify the entire set, and the metadata checker checks companion digests against the official release.

```sh
go run ./cmd/bindings -report compatibility-report.json
go run ./cmd/bindings -capture codex -executable /absolute/path/to/candidate/codex -out /tmp/candidate-codex
go run ./cmd/bindings -capture claude -executable /absolute/path/to/candidate/claude -out /tmp/candidate-claude
go run ./cmd/bindings -capture antigravity -executable /absolute/path/to/candidate/agy -out /tmp/candidate-agy
```

The checker reports release drift, metadata changes and unavailable checks explicitly. It never edits bindings or installed runtimes. Candidate capture uses private temporary state, sends no model prompt, and records version/help plus generated schemas or initialization capabilities. Claude captures response field names to exclude machine-specific tool inventories. Review native command output before checking artifacts into source control.

For an upgrade, review candidate contracts against supported operations, update the manifest and provider adapters/docs together, run unit/subprocess/race/vet/downstream compilation checks, and run opt-in live verification with your own account. Fixture success alone does not establish live compatibility or authentication renewal behavior. The weekly CI job uploads compatibility reports and a job summary; it does not upgrade installations or publish credentials.

The initial implementation verified release metadata, native binary versions and no-model initialization of the pinned applications. Authenticated live prompt/tool/approval execution remains opt-in. Architecture-specific artifact availability is recorded for Linux amd64/arm64; executing arm64 artifacts requires an arm64 host.

No-model checks can also exercise the Go initializers against supplied official binaries:

```sh
UNIVERSAL_CONTRACT_CODEX=/path/to/codex \
UNIVERSAL_CONTRACT_CLAUDE=/path/to/claude \
UNIVERSAL_CONTRACT_ANTIGRAVITY=/path/to/agy \
go test -run '^TestOfficialNativeInitializers$' -v
```

These checks use fresh private state. They test Codex thread creation with MCP configuration, Claude coding-preset initialization, and Antigravity's advertised ACP capabilities. They do not test subscription login/refresh against a service or submit model work.
