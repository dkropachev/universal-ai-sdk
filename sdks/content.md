# Ordered message content

`Agent.MessageContent(ctx, blocks...)` returns the same task handle as string `Message`. `Orchestrator.RunContent` waits on its named wrapper conversation. `ParallelContent(ctx, ContentTask{Agent: name, Content: blocks}, ...)` submits in input order and returns outcomes in input order. String methods and the two-field `Task` are unchanged. Direct backend requests can use `Request.Content`, mutually exclusive with `Request.Prompt`.

Use keyed `Request` literals, such as `Request{AgentID: id, Prompt: text}`, so added optional fields do not require changing positional literals. `Task` retains its original positional shape; `Request` now includes `Content`.

Each `ContentBlock.Type` selects exactly one payload:

| Type | Payload | Meaning |
|---|---|---|
| `ContentText` | `Text` | UTF-8 text at this position |
| `ContentImage` | `Image: &ImageContent{MediaType, Data or Path}` | Embedded PNG, JPEG or GIF image |
| `ContentResource` | `Resource: &ResourceContent{URI, MediaType, Data or Path}` | Embedded bytes with an absolute identifying URI |
| `ContentResourceLink` | `ResourceLink: &ResourceLinkContent{URI, Name, MediaType}` | Reference metadata, with optional media type |

Block order is preserved. Attachment-only messages are supported; an empty or all-whitespace text-only message is invalid. The API accepts raw `[]byte`, never a caller-supplied base64 string. The native mappers encode binary contents. Source variants outside this shared subset, including remote image URLs, Files API uploads and audio, are not exposed.

## Ownership, limits and paths

Content is validated and copied before queue acceptance, including the pinned native subset checks below. `Data` and `Path` are mutually exclusive; attachment data must be nonempty. Relative paths resolve against `AgentConfig.Directory`, or the process working directory when unset. Paths must identify readable regular files; Unix opens are nonblocking so a FIFO cannot stall admission. Files are read with a byte bound and cancellation checks, then closed. Accepted snapshots contain bytes and no source paths. Changes to bytes, block slices, structs or files after submission returns cannot change queued input. Do not mutate those inputs or files concurrently with submission. Reading is not an atomic filesystem snapshot.

The shared admission bounds are `MaxContentBlocks` (64), `MaxContentBytes` (8 MiB across decoded payloads, text and resource identifiers), and `MaxImagePixels` (25 million pixels from each image's header dimensions). Image headers must decode and match the declared `image/png`, `image/jpeg` or `image/gif` type. The SDK does not fully decode, inspect every animation frame, resize or re-encode images. Resources accept UTF-8 `text/plain`, `application/pdf` with a PDF header, or `application/octet-stream`, subject to provider support below. These checks do not establish that a complete image/PDF is well formed or meets a selected model's native limits.

Resource URIs must be absolute, bounded and free of embedded credentials or control characters. Link names are required and bounded; optional link media types must be bare MIME types without parameters. Embedded-resource URIs identify supplied bytes; links identify external resources. The SDK does not perform network retrieval for either. Within the supported native subset, embedding already-loaded bytes supplies the accepted version of a resource. Antigravity rejects every embedded `file:` URI before acceptance because its pinned mapper can add a file reference alongside supplied nonempty text; this conservative restriction also includes PDF, query and fragment forms. Use a non-file identifying URI, such as `urn:document:version`, when embedding bytes. A `ResourceLinkContent` with a file URI remains an intentional reference. A reference reaching a native harness can be read by that harness or its tools according to its own policy.

Snapshot preparation can return context cancellation before acceptance. Invalid inputs return `ErrInvalidContent`; unavailable or unsupported transport returns `ErrUnsupportedContent`, usable with `errors.Is`. Neither rejection creates a task or ledger row or poisons a healthy native conversation. Accepted messages retain the existing queue/cancellation/accounting contract. Snapshots consume memory while queued, including canceled messages awaiting FIFO finalization; configure `QueueCapacity` to bound pending messages. Concurrent callers preparing submissions can each hold their own bounded snapshot. Queue capacity does not bound this preparation memory or completed history.

## Pinned transport support

This table describes the SDK's reviewed wire mappings and checks. It does not guarantee that every selected model, cloud route or billing mode accepts each payload. Native media, size, page, pixel and model limits can be stricter; a native rejection remains an execution error. Live media acceptance has not been established by the offline fixtures.

| Pinned backend | Images | Embedded resources | Resource links |
|---|---|---|---|
| Codex 0.172.0 | `localImage` with a private file containing the accepted snapshot | Unsupported; rejected explicitly | Unsupported; rejected explicitly |
| Claude Code 2.1.337 | Ordered `image` blocks with a base64 source | `document` with UTF-8 text or base64 PDF; URI retained as document context. Generic binary rejected | Unsupported; rejected explicitly |
| Antigravity CLI 1.5.28 | ACP base64 `image`, only when the actual initialize response advertises `promptCapabilities.image` | ACP `resource` with UTF-8 text or base64 PDF, only when actual `promptCapabilities.embeddedContext` is true; generic binary and every embedded `file:` URI rejected | ACP `resource_link` with URI/name only; nonempty `MediaType` rejected because this pinned decoder discards it |
| Custom `Backend` | Must opt into `BackendContentValidator` | Same | Same |

Codex's pinned input schema has no generic resource variant. Its `mention` targets connectors/plugins and is not used as a resource substitute. The adapter does not assume its image URL string schema proves data-URI support. It instead writes a 0700 temporary directory with 0600 image files and absolute paths immediately before the native turn and attempts removal on every return, including cancellation and protocol failure. Normal completion/cancellation cleanup is covered by fixtures. OS removal failures or abrupt host termination can leave files; handle private temporary storage accordingly. Native harnesses may retain attachment data in their own state.

Claude's exact matching Agent SDK 0.3.337 declares ordered user content, but imports its API types from an unpinned `>=0.93.0` peer. The reviewed user-input source shapes instead come from schemas embedded in the checksum-matched CLI 2.1.337 binary and the matching wrapper's serialization path. They include base64/URL/file images and text/PDF/inline-block/URL/file documents; the adapter exposes the bounded subset above. Tool-output `ReadOutput` image/PDF types are separate evidence and are not treated as a user-input contract. See [the pinned input contract](../contracts/claude/2.1.337/input-content-contract.json).

Antigravity's captured pinned initialize response advertises image and embedded-context support. The adapter retains the actual response for each initialized process. Missing/false flags reject the corresponding content before sending `session/prompt`. See [the pinned response](../contracts/antigravity/1.5.28/initialize.response.json) and [ACP content definitions](https://agentclientprotocol.com/protocol/v1/content). These block shapes follow the current ACP v1 standard; the captured 1.5.28 initialization advertises transport capabilities but does not independently establish acceptance of every source by that exact binary/model.

The checksum-matched Antigravity 1.5.28 prompt mapper silently skips `application/octet-stream` blobs. For embedded text, it checks whole-file URIs and can construct a URI-only file item, then appends the supplied nonempty text. The restriction avoids the additional external reference; the native mapper preserves that text. The adapter explicitly rejects generic binary and all embedded `file:` URIs, with case-insensitive scheme matching, before queue acceptance or direct native submission. This includes file-URI PDF and query/fragment forms even where the exact mapper might retain their bytes. Non-file embedded text and PDF remain in the reviewed subset. The shared API and opted-in custom backends retain binary and file-URI resource support.

Static type and decoder/mapping evidence from the checksum-matched Antigravity 1.5.28 binary narrows link support: its `ResourceLinkContentBlock` stores URI, name and optional title, with no MIME field or raw unknown-field storage. Sending `mimeType` would discard the supplied metadata. The adapter therefore rejects MIME-bearing links before admission and sends ordinary URI/name links unchanged. Shared MIME validation still applies to custom backends that support the field. No title field is exposed by the shared API. See [the pinned input contract](../contracts/antigravity/1.5.28/input-content-contract.json) for the binary hash, native fields and static evidence limits.

Custom backends receive disposable content copies in both `ValidateContent(Request)` and `Run`. Validation must be concurrency-safe and must not submit model work. A backend without that interface rejects content rather than silently ignoring it. Arbitrary validator errors are collapsed to `ErrUnsupportedContent` so payloads cannot leak. A wrapper that handles content must forward validation and any needed `BackendStarter`/`BackendCloser` interfaces. Custom backends remain responsible for their own transport and event/error redaction.

## Privacy and recovery

SDK lifecycle events and spending records exclude attachment bytes, source paths, URIs and names. Content validation errors identify only a fixed kind and, where useful, a block index. Native raw errors are not returned as attachment diagnostics. Model answer text, structured results, opted-in output events, tool outputs and your own backend/logging code remain explicit content surfaces and can repeat supplied data.

Canceling queued content prevents native submission when its turn is processed. Canceling after native submission follows the existing uncertain-conversation policy: available accounting is retained, the native connection is closed, and no work is automatically replayed. Start a new agent explicitly when recovery is needed. The [screenshot example](../examples/screenshot/main.go) defaults to an offline synthetic screenshot; supply your own PNG and explicitly select live mode to review it with a prepared model.
