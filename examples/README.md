# Linux workflow examples

The repository is a library. These `main` packages demonstrate consumers that build their own workflow binaries.

```sh
go run ./examples/workflow
go run ./examples/parallel
go run ./examples/queued
go run ./examples/structured
go run ./examples/streaming
go run ./examples/questions
go build -o ./bin/workflow ./examples/workflow
```

Default demos are offline simulations with synthetic answers, usage and prices. The workflow plans with Claude, passes results to Codex and Antigravity concurrently, then asks Claude to synthesize the results. The queued demo owns an agent and submits a follow-up before waiting. The structured demo validates a Claude plan against JSON Schema, decodes it into a Go value, and passes the JSON to a Codex reviewer with its own output schema. Its offline backend reports no usage or prices. The questions demo renders typed choices, multiple selections, custom text and cancellation in the terminal; its default backend simulates a question locally and prints only an answer count or cancellation notice. In live mode it prints model output, which can repeat submitted answers. Concurrent callbacks use one whole-dialog terminal owner, including every question and optional note. The streaming demo appends deltas and replaces completed blocks, then prints the authoritative final answer; it also runs offline by default.

Install pinned native binaries and sign in explicitly:

```sh
go run ./examples/setup -dir .runtime -providers codex -login codex
go run ./examples/setup -dir .runtime -providers claude -login claude
go run ./examples/setup -dir .runtime -providers antigravity -login antigravity
./bin/workflow -live -runtime .runtime -ledger spending.jsonl
go run ./examples/queued -live -runtime .runtime
go run ./examples/questions -live -runtime .runtime -provider claude
```

Use `-headless` for Codex device authorization or Antigravity URL/code sign-in. Antigravity needs an unlocked Linux Secret Service keyring and D-Bus session. Claude headless automation requires explicitly provisioning a token produced by native `claude setup-token`; its output is a secret, and the SDK does not store it. Keep setup state across runs. Native authentication and OS dependencies remain prerequisites; building a Go workflow does not embed native executables.

Live examples default to subscription billing. Remove conflicting API/provider variables explicitly. `SDKRuntime.Env` supports API credentials when your agent explicitly selects API billing. Native permission policy and callbacks control built-in operations. The mixed-provider demo requests text proposals and uses a read-only Codex sandbox; approval callbacks are absent, so requests reaching the host are denied.

Supply `-prices /path/to/prices.json` to value reported usage. A price file is a serialized `agents.PriceBook`; values are USD per million tokens. Offline tariffs are deliberately invented. Live missing prices/counters remain unknown. Antigravity ACP occupancy never becomes a token estimate. Estimates are not invoices.

Opt-in live tests consume quota and require their own prepared runtime:

```sh
UNIVERSAL_LIVE_DIR="$PWD/.runtime" UNIVERSAL_LIVE_CODEX=1 go test -run '^TestLiveCodex$' -v
UNIVERSAL_LIVE_DIR="$PWD/.runtime" UNIVERSAL_LIVE_CLAUDE=1 go test -run '^TestLiveClaude$' -v
UNIVERSAL_LIVE_DIR="$PWD/.runtime" UNIVERSAL_LIVE_ANTIGRAVITY=1 go test -run '^TestLiveAntigravity$' -v
```

Each test sends a prompt, calls a Go tool, checks a follow-up, requests a native file operation that should need approval, and closes the agent. A test fails if the native permission policy does not exercise its approval callback. Fixture tests are separate and never need authentication.

For the smaller prompt/tool/follow-up smoke tests (no native file-operation or approval test):

```sh
UNIVERSAL_LIVE_DIR="$PWD/.runtime" UNIVERSAL_LIVE_CODEX=1 UNIVERSAL_LIVE_CLAUDE=1 \
go test -run '^TestLiveSmoke(Codex|Claude)$' -count=1 -v
```

These reuse prepared credentials, including an existing `CLAUDE_CODE_OAUTH_TOKEN` environment value. They never invoke Login or installation. Each provider gets three short messages, a unique Go-tool sentinel, repeated-handle checks, conversation recall and accounting/cleanup assertions. Optional `UNIVERSAL_LIVE_CODEX_MODEL` and `UNIVERSAL_LIVE_CLAUDE_MODEL` select models explicitly. Keep the runtime's credential files private.
