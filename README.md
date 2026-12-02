# Chat On Steroids ACP for T3 Code

Use a browser-backed ChatGPT conversation as a local ACP provider in T3 Code. The adapter connects T3 to the Chat On Steroids (CoS) local control API; it is not an OpenAI API client. New sessions use CoS's observed account models and direct conversation transport. Existing worker sessions remain compatible.

## Install

Requirements: Node.js 22+, Git, T3 Code with Local ACP command support, and a recent CoS desktop build with the direct-input, model-catalog, event-stream and stop API routes (tested against CoS 2.1.57). Run all three on the same machine and OS account.

1. Set up CoS, pair the browser extension, sign in to ChatGPT, connect the Core app, and enable **Local control API** and **Allow actions** in Settings > General > For developers. See the [CoS setup guide](https://github.com/totec448-spec/chat-on-steroids/blob/main/docs/setup.md#quick-start).
2. Approve the coding workspace in CoS. Also approve the adapter installation directory and its private state directory (default `~/.cos-acp`) if you want the model to use the local MCP relay, large handoffs and attachments.
3. Clone and install:

   ```sh
   git clone https://github.com/sting-raider/cos-acp.git
   cd cos-acp
   npm ci
   node -p "require('node:path').resolve('cos-acp.mjs')"
   ```

4. In T3 Code > Settings > Providers > Add provider > Show more > Local ACP command, select:

   | Field | Value |
   | --- | --- |
   | Display name | Chat On Steroids |
   | Executable | `node` (or absolute executable path) |
   | Arguments | Absolute path to `cos-acp.mjs` (one argument row) |

   Enter paths literally; T3 handles argument quoting. See the [T3 ACP provider guide](https://github.com/pingdotgg/t3code/blob/main/docs/user/providers-acp.md#add-an-agent).
5. Open a T3 thread, select one of your actual ChatGPT models and a reasoning level, and send `Reply with exactly COS-ACP-OK.` Send a follow-up and verify the same logical CoS session is used.

When updating, restart/reopen the affected T3 provider process so it loads the new source. Do not delete session state; it is required for continuity.

## Architecture and feature coverage

```text
T3 Code <-- ACP JSON-RPC / stdio --> cos-acp <-- local control API / SSE --> CoS --> ChatGPT
                                      |
                                      +-- private session-scoped MCP relay <-- CoS terminal
                                            |
                                            +-- T3 native and declared MCP servers
```

| Feature | Implementation |
| --- | --- |
| Model and reasoning selection | Account-observed catalog, persisted per session; legacy default hidden when live choices exist. |
| Streaming and completion | SSE plus incremental revision-cursor snapshots with overlap and full-journal recovery; assistant chunks and tool statuses forwarded. Fast replies without turn boundaries require a matching confirmed input and repeated settled live evidence. |
| Stop and recovery | Direct input cancellation and native stop confirmation; atomic persistence of input IDs and exact submission bodies before POST, followed by outbox/journal reconciliation on reconnect. ACP transport loss is not Stop. A confirmed never-delivered opening is reused, not duplicated. |
| Resume | ACP session ID remains mapped to the logical CoS session ID, including a delivered-session remap and cursor reset. Kernel-owned session leases serialize prompt/configuration mutations across adapter processes; stale in-memory state is refreshed before use. |
| Context usage | Estimated current-conversation count and configured capacity emitted as ACP usage updates, including metadata-triggered idle resets. Lifetime totals are not presented as current usage after a known compaction. |
| CoS auto-compaction | Matching handoff/resume markers and committed local handoff metadata keep the logical session stable. Completed compaction events precede fresh context usage. |
| T3 provider switching | Inline text and embedded text resources preserved. Oversized handoffs are saved verbatim in a private local file and referenced in the prompt. T3 creates outbound context handoffs from its own transcript. |
| T3 tools | ACP-declared stdio, streamable HTTP, and MCP-over-ACP servers; native tool-call notifications, paginated tools/resources/prompts, private image artifacts, and minimal durable tool recovery records. |
| Skills | Local skills advertised as `$skill` ACP commands (recognized by T3); selected SKILL.md paths and T3-injected instructions remain subject to CoS workspace permissions. |
| Session lifecycle | Resume and non-destructive close; additional workspace roots passed to CoS. Closing an active prompt requires Stop first. |
| Images | ACP input images and MCP image results become private local files for the CoS image-reading tool. |
| Goal and Loop | `/goal <objective>` and `/loop <task>` use direct follow-up turns; T3 Stop interrupts the loop. |

When sending Goal or Loop from another T3 agent, use `t3_thread_send` with `mode: "queue"` so the command starts its own turn. If a CoS agent calls that tool through this bridge, the relay supplies Queue for slash commands sent in Auto mode. For ordinary text, T3's generic ACP steering interrupts the active turn and restarts with the new direction. The bridge waits for the old CoS input to settle before it submits the replacement in the same chat.

### Context, compaction and handoff

CoS estimates context locally. It is not an exact measurement of ChatGPT's backend window. The adapter reads the configured CoS `sessions.limitTokens` and `compaction.autoTokens` settings. If the API supplies an explicit context size it wins; an environment override otherwise takes precedence over the local configured limit. The fallback for a known model/effort is 533,333 tokens. The tested installation used 533,333 maximum and 400,000 auto-compaction threshold.

T3's ACP usage parser displays used/max. The adapter additionally sends the compaction threshold in usage metadata; the tested T3 parser does not currently promote that metadata to its separate threshold marker.

To show the context indicator in the installed T3 UI, open the thread-details menu and enable **Context window** under **Show in thread details**. The explicit `threadDetailsItems.context` setting takes precedence over the older `threadDetailsUsageEnabled` default. A thread must have received a context usage update for the gauge to have numbers. If the setting is already enabled, reopen the thread after an idle provider reload and check again after a completed turn; the adapter cannot force the client renderer or change your UI preferences.

CoS uses a fresh ChatGPT conversation on compact-and-resume, but retains the same logical CoS session. The adapter identifies adjacent CoS internal handoff and resume messages, requiring a matching marker and journal handoff event. It tracks chained compactions, does not forward the internal handoff brief as the user's answer, and consults the live compaction job before admitting a new prompt. The local API has no dedicated cancel-compaction action, so stopping while CoS is between chats cannot always be confirmed. Unresolved inputs remain on disk for recovery rather than triggering a second prompt.

In v1.2.1, all response segments are retained even when a fast successor reply has no turn boundaries or when Goal/Loop buffers its output. Stop refreshes the live state when the generation changes. Context updates compare the API and local metadata conversation identities to reject stale pre-compaction token counts, and the reset marker is persisted only after the reset and usage notifications have been emitted.

In v1.2.2, an explicit Stop remains pending when CoS refuses cancellation of an opening or already-authorized browser input. The adapter returns control to T3 within its cancellation budget, retains ownership of the exact input, and continues reconciliation for up to two minutes. If the prompt arrives late, the adapter stops only the generation associated with that input. No subsequent prompt is submitted until the cancelled input is conclusively settled. Pending Stop intent is durable and is retried on idle resume even without another user message. A normal ACP disconnect is still not treated as Stop. If T3 forcibly terminates the adapter, recovery resumes when the provider reconnects; CoS cannot guarantee cancellation before a new chat opens.

In v1.2.3, an explicit Stop also launches a bounded, detached local recovery helper for an attempted/accepted input. It reads the durable Stop intent, acquires the same session lease, checks the exact input ID again, and only reconciles cancellation. It cannot send a prompt or stop an unrelated generation. It exits when the input settles or after at most 15 minutes. If the OS or T3 kills the entire process tree, or CoS remains unreachable, the durable intent is still recovered when the provider resumes. An ordinary RPC request cancellation or transport disconnect does not initiate a Stop. A failed or cancelled browser receipt without confirmed non-delivery preserves the original input instead of permitting a duplicate submission.

Snapshot, outbox and context reads are now single-flight and asynchronous relative to SSE forwarding; state changes and mutations remain serialized. Reads from an old conversation are aborted on remap. This removes adapter-side head-of-line blocking without changing CoS's browser admission, authorization or delivery process.

Compaction notifications are reconciled on resume, during/following prompts, and while the ACP process stays connected and idle. The idle watcher checks only local metadata changes and obtains a fresh CoS usage snapshot; it skips sessions owned by an active process. If CoS reports a superseded conversation or a busy compaction job, a new input waits for a settled logical session. T3-to-CoS handoff text uses the same prompt path; history outside T3's own handoff budget must be retrieved from T3, not reconstructed by the adapter. The actual T3 provider switch was validated CoS → Codex (full-thread summary) → CoS (delta since last seen), with the original CoS ACP session and logical CoS session retained. Subsequent native visual and delegated-tool turns also completed in the same thread. See [live validation](LIVE_VALIDATION.md).

### T3 MCP tools

T3 normally supplies native tools for orchestration, thread operations, browser preview, pull requests, and other integrations, as well as configured user MCP servers. The ACP process receives the server declarations, but browser ChatGPT does not inherit its environment. The adapter therefore adds a local command route to each direct prompt when supported servers exist.

Use the exact socket and helper path printed in the prompt. Commands are:

```text
node t3-tool.mjs <socket> servers
node t3-tool.mjs <socket> recovery
node t3-tool.mjs <socket> ack-recovery <toolCallId>
node t3-tool.mjs <socket> list <server>
node t3-tool.mjs <socket> schema <server> <tool>
node t3-tool.mjs <socket> call <server> <tool>
node t3-tool.mjs <socket> resources <server>
node t3-tool.mjs <socket> resource-templates <server>
node t3-tool.mjs <socket> read-resource <server> <uri>
node t3-tool.mjs <socket> prompts <server>
node t3-tool.mjs <socket> get-prompt <server> <name>
```

`call` and `get-prompt` read JSON arguments from stdin. For example, in PowerShell:

```powershell
'{}' | node <helper-path> <socket> call t3-code orchestrator_capabilities
```

The relay exposes only servers declared for the current ACP session. It retains the server command, headers and authorization inside the ACP process, not in the ChatGPT prompt. The local socket is active only for the prompt, with an opaque address rotated for new prompts and retained for an admitted pending prompt across restart. A kernel-owned per-session lease prevents concurrent adapter processes from submitting into the same mapping (Windows named pipe, Linux abstract socket, conservative loopback-port fallback on other platforms). T3's existing MCP permissions and tool confirmation flows still apply. The installed T3 draft uses `mcp/connect`, `mcp/message` with `connectionId`, and `mcp/disconnect`; SDK 2.6's newer server-ID carrier is selected only when the old connect method is absent. Credentials, session state and payloads must never be committed or shared. Keep the state directory owner-only, and do not forward secret values through chat or print secret files. CoS's independent filesystem and shell access follows CoS's permissions, not T3's sandbox; the adapter cannot impose a per-thread T3 sandbox on an already-running browser ChatGPT agent.

This is terminal-mediated access, not native dynamic tool registration inside ChatGPT. Native MCP calls also emit ACP tool-call lifecycle notifications so T3 can recognize tool names and results (secret-related calls omit raw input/output telemetry; common credential fields and credential shapes are redacted in duplicated telemetry, not in the actual authorized tool arguments/results). Native image output becomes a private local file instead of base64 in the duplicate tool history. Minimal lifecycle records in the sibling `tool-state/` directory contain call IDs, names and status only. An uncertain operation is not automatically replayed after disconnect. The `recovery` command reports reconciled call identities so the caller can inspect remote state before retrying a mutation. Tool availability and native presentation depend on the declared T3 catalog and its authorization/renderer. Discovery, orchestration, thread read, preview status, local skill access, actual HTML rendering, screenshot preview and native Codex delegation were verified live. Other declared tools use the same real execution path, but this is not proof that every individual workflow works. Legacy SSE MCP transport, unsolicited MCP sampling/elicitation, and arbitrary remote capabilities outside the declared catalog are not implemented. See the coverage distinctions in [live validation](LIVE_VALIDATION.md).

Recovered native tool records remain durable across repeated disconnects. Use `recovery` to inspect them, and `ack-recovery <toolCallId>` only after checking the native operation's actual outcome. This acknowledges the local recovery record, not the remote operation, and does not replay anything. The ledger refuses new tool calls when 256 outstanding records have accumulated rather than discarding uncertain outcomes. The relay address is scoped to the current prompt; it is not an additional security boundary against malicious processes running as the same OS user.

### Local skills

The adapter scans conventional project and home `.agents/skills`, `.codex/skills` and `.claude/skills` directories for SKILL.md front matter. Override the roots with `COS_ACP_SKILL_DIRS` (OS path-list separator) and exclude names with `COS_ACP_DISABLED_SKILLS` (comma-separated). An empty roots setting disables discovery. Project roots take precedence. Skills with `user-invocable: false` are excluded. The adapter advertises `$name` commands so T3 can expose skill selection; when selected, it tells CoS to read the actual file through its normal permission-checked tool. This is local skill discovery, not a clone of another provider's plugin marketplace or settings.

## Configuration

Set overrides in T3's provider environment and reload the provider after changing them.

| Variable | Default / purpose |
| --- | --- |
| `COS_DATA_DIR` | CoS user data containing `control-api/`; platform defaults are Windows `%APPDATA%/chat-on-steroids`, macOS `~/Library/Application Support/chat-on-steroids`, and Linux `$XDG_CONFIG_HOME/chat-on-steroids` or `~/.config/chat-on-steroids`. |
| `COS_ACP_STATE_DIR` | `~/.cos-acp/sessions`. Persistent session mappings; sibling directories hold local payloads and legacy worker locks. |
| `COS_ACP_CONTEXT_WINDOW` | Optional integer capacity override; `0` reports used tokens without a maximum. |
| `COS_ACP_DIRECT_POLL_MS` | 750 ms snapshot fallback interval. Streaming is preferred; reconciliation runs periodically. |
| `COS_ACP_IDLE_USAGE_MS` | 15000 ms metadata-watch interval for connected idle sessions (minimum 500 ms). No transcript scan or API request when metadata is unchanged. |
| `COS_ACP_PICKUP_MS` | 900000 ms for CoS to pick up a submitted message before the prompt fails. The input is kept for recovery. |
| `COS_ACP_STALL_MS` | 300000 ms. If CoS keeps a turn open but its page runs nothing (no reply, tool call or Stop) for this long, the bridge stops the turn and fails the prompt. CoS recovery notes do not count as activity. |
| `COS_ACP_STOP_WATCHDOG` | Enabled by default. Set `0` to disable the detached, exact-input Stop recovery helper (the in-process drain and resume recovery remain). |
| `COS_ACP_STOP_WATCHDOG_MS` | 900000 ms maximum detached recovery lifetime, clamped to 1000–900000 ms. Unconfirmed intent remains persisted. |
| `COS_ACP_TIMING` | Set `1` for sanitized stderr admission and browser delivery timings; no message text or tokens are logged. |
| `COS_ACP_SKILL_DIRS` | Optional OS-delimited absolute skill roots; empty disables discovery. |
| `COS_ACP_DISABLED_SKILLS` | Optional comma-separated excluded skill names. |
| `COS_ACP_LEGACY_WORKERS` | Set `1` to allow legacy worker fallback when the account model catalog is unavailable. Existing worker sessions retain their legacy transport. |
| `COS_ACP_MAX_WORKERS` | 16 cross-process legacy worker slots. This does not limit direct CoS conversations. |
| `COS_ACP_POLL_MS` | 5000 ms legacy worker polling interval. |

The direct-input API accepts at most 64,000 characters. The adapter preserves larger prompts in local payload files rather than clipping them. File access is required for this route. CoS control API v1 also clips projected assistant messages at 4,000 characters in the stock build; the adapter explicitly marks a truncated final rather than silently pretending the complete answer was delivered. It does not bypass CoS's API redaction by reading private raw message files. Image payloads are limited to 16 MiB and currently support PNG, JPEG, WebP and GIF. Native audio is not advertised. Private payloads and pending submission bodies are retained locally; remove them manually only when the associated thread no longer needs them.

Legacy worker prompts remain limited by the old worker API (4,000-character task/context fields). Legacy worker cancellation cannot guarantee remote interruption, and the worker route does not provide full direct context/tool parity.

## Optional Windows API capacity patch

The repository includes `patch-cos-app.mjs`, a separate optional local API rate-limit patch. It is not required for ordinary direct ACP operation. It is not applied automatically, does not change ChatGPT account limits, and can be incompatible with a newer CoS build.

- Run `node patch-cos-app.mjs --check` to check compatibility.
- Quit CoS fully before applying `node patch-cos-app.mjs`.
- The patch retains a backup. Quit CoS before undoing with `node patch-cos-app.mjs --undo`.
- CoS updates may replace the archive. Never run the patch on an active installation.

## Tests and known boundaries

Run `npm test` for local ACP stdio, fake CoS and MCP regression tests. They require no ChatGPT account.

The direct integration has also been tested with real CoS journals, including an actual compact-and-resume and a read-only ACP resume with context telemetry. The native T3 provider-switch RPC round trip and ACP-native tool bridge were exercised in a dedicated smoke thread; a fast-reply recording defect found in that test was reproduced and recovered with the updated adapter. See [live validation](LIVE_VALIDATION.md) for measured results and a repeatable procedure.

There is no full native transcript import/replay, native conversation fork/rollback, manual compaction API, native audio, or guarantee of exact backend context occupancy. CoS's public control API does not expose the full untruncated projected message or a dedicated cancel-compaction operation. Pending admitted prompts are deduplicated, but ACP does not supply a cross-process stable user-message acknowledgment ID that would safely distinguish an already-completed request retried after its response was lost from an intentional identical new prompt. Browser input delivery remains subject to CoS/browser latency. Do not treat this adapter as complete parity with every feature of every native T3 provider.

## License

[MIT](LICENSE). The original credential discovery and worker routes follow [cos-bridge](https://github.com/abdulsalamgs/cos-bridge). Independent integration for [Chat On Steroids](https://github.com/totec448-spec/chat-on-steroids) and [T3 Code](https://github.com/pingdotgg/t3code).
