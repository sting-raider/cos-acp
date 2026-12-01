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
| Streaming and completion | CoS SSE with reconciliation of journal revisions and polling fallback; assistant chunks and tool statuses forwarded. |
| Stop and recovery | Direct input cancellation and native stop confirmation; pending input hashes prevent duplicate submission on reconnect. |
| Resume | ACP session ID remains mapped to the logical CoS session ID, including a delivered-session remap. |
| Context usage | Estimated CoS context count and configured capacity emitted as ACP usage updates. |
| CoS auto-compaction | Matching handoff/resume markers and committed local handoff metadata keep the logical session stable. Completed compaction events precede fresh context usage. |
| T3 provider switching | Inline text and embedded text resources preserved. Oversized handoffs are saved verbatim in a private local file and referenced in the prompt. T3 creates outbound context handoffs from its own transcript. |
| T3 tools | ACP-declared stdio and streamable HTTP MCP servers can be discovered and called through the session-scoped terminal relay. |
| Skills | CoS-readable local skill files and T3-injected skill instructions can be used, subject to workspace permissions. |
| Images | ACP input images and MCP image results become private local files for the CoS image-reading tool. |
| Goal and Loop | `/goal <objective>` and `/loop <task>` use direct follow-up turns; T3 Stop interrupts the loop. |

### Context, compaction and handoff

CoS estimates context locally. It is not an exact measurement of ChatGPT's backend window. The adapter reads the configured CoS `sessions.limitTokens` and `compaction.autoTokens` settings. If the API supplies an explicit context size it wins; an environment override otherwise takes precedence over the local configured limit. The fallback for a known model/effort is 533,000 tokens. CoS's default settings on the tested installation were 533,333 maximum and 400,000 auto-compaction threshold.

T3's ACP usage parser displays used/max. The adapter additionally sends the compaction threshold in usage metadata; the tested T3 parser does not currently promote that metadata to its separate threshold marker.

CoS uses a fresh ChatGPT conversation on compact-and-resume, but retains the same logical CoS session. The adapter identifies adjacent CoS internal handoff and resume messages, requiring a matching marker and journal handoff event. It does not forward the internal handoff brief as the user's answer. A T3 cancellation still takes priority. The local API has no dedicated cancel-compaction action, so stopping while CoS is between chats cannot always be confirmed.

Compaction notifications are reconciled on resume and during/following prompts; a compaction occurring while the provider is idle may appear on its next interaction. T3-to-CoS handoff text uses the same prompt path; history outside T3's own handoff budget must be retrieved from T3, not reconstructed by the adapter.

### T3 MCP tools

T3 normally supplies native tools for orchestration, thread operations, browser preview, pull requests, and other integrations, as well as configured user MCP servers. The ACP process receives the server declarations, but browser ChatGPT does not inherit its environment. The adapter therefore adds a local command route to each direct prompt when supported servers exist.

Use the exact socket and helper path printed in the prompt. Commands are:

```text
node t3-tool.mjs <socket> servers
node t3-tool.mjs <socket> list <server>
node t3-tool.mjs <socket> schema <server> <tool>
node t3-tool.mjs <socket> call <server> <tool>
```

The last command reads JSON arguments from stdin. For example, in PowerShell:

```powershell
'{}' | node <helper-path> <socket> call t3-code orchestrator_capabilities
```

The relay exposes only servers declared for the current ACP session. It retains the server command, headers and authorization inside the ACP process, not in the ChatGPT prompt. The local socket is active only for the prompt. T3's existing permissions and tool confirmation flows still apply. Credentials, session state and payloads must never be committed or shared.

This is terminal-mediated access, not native dynamic tool registration inside ChatGPT. It does not automatically surface all tool calls as T3-native UI actions. Legacy SSE MCP transport, MCP-over-ACP-only servers, unsolicited MCP sampling/elicitation, and arbitrary remote MCP capabilities are not implemented. Tool availability depends on T3's declared server catalog and permission settings. Native browser use, orchestration and other workflows should be validated in a real T3 session.

## Configuration

Set overrides in T3's provider environment and reload the provider after changing them.

| Variable | Default / purpose |
| --- | --- |
| `COS_DATA_DIR` | CoS user data containing `control-api/`; platform defaults are Windows `%APPDATA%/chat-on-steroids`, macOS `~/Library/Application Support/chat-on-steroids`, and Linux `$XDG_CONFIG_HOME/chat-on-steroids` or `~/.config/chat-on-steroids`. |
| `COS_ACP_STATE_DIR` | `~/.cos-acp/sessions`. Persistent session mappings; sibling directories hold local payloads and legacy worker locks. |
| `COS_ACP_CONTEXT_WINDOW` | Optional integer capacity override; `0` reports used tokens without a maximum. |
| `COS_ACP_DIRECT_POLL_MS` | 750 ms snapshot fallback interval. Streaming is preferred; reconciliation runs periodically. |
| `COS_ACP_LEGACY_WORKERS` | Set `1` to allow legacy worker fallback when the account model catalog is unavailable. Existing worker sessions retain their legacy transport. |
| `COS_ACP_MAX_WORKERS` | 16 cross-process legacy worker slots. This does not limit direct CoS conversations. |
| `COS_ACP_POLL_MS` | 5000 ms legacy worker polling interval. |

The direct-input API accepts at most 64,000 characters. The adapter preserves larger prompts in local payload files rather than clipping them. File access is required for this route. Image payloads are limited to 16 MiB and currently support PNG, JPEG, WebP and GIF. Native audio is not advertised. Private payloads are retained for later conversation references; remove them manually when the associated thread no longer needs them.

Legacy worker prompts remain limited by the old worker API (4,000-character task/context fields). Legacy worker cancellation cannot guarantee remote interruption, and the worker route does not provide full direct context/tool parity.

## Optional Windows API capacity patch

The repository includes `patch-cos-app.mjs`, a separate optional local API rate-limit patch. It is not required for ordinary direct ACP operation. It is not applied automatically, does not change ChatGPT account limits, and can be incompatible with a newer CoS build.

- Run `node patch-cos-app.mjs --check` to check compatibility.
- Quit CoS fully before applying `node patch-cos-app.mjs`.
- The patch retains a backup. Quit CoS before undoing with `node patch-cos-app.mjs --undo`.
- CoS updates may replace the archive. Never run the patch on an active installation.

## Tests and known boundaries

Run `npm test` for local ACP stdio, fake CoS and MCP regression tests. They require no ChatGPT account.

The direct integration has also been tested with real CoS journals, including an actual compact-and-resume and a read-only ACP resume with context telemetry. Live T3 UI provider switching, every T3 MCP tool, and Stop while compaction is in progress still require user-side end-to-end validation.

There is no full native transcript import/replay, native conversation fork/rollback, manual compaction API, native audio, or guarantee of exact backend context occupancy. Browser input delivery remains subject to CoS/browser latency. Do not treat this adapter as complete parity with every feature of every native T3 provider.

## License

[MIT](LICENSE). The original credential discovery and worker routes follow [cos-bridge](https://github.com/abdulsalamgs/cos-bridge). Independent integration for [Chat On Steroids](https://github.com/totec448-spec/chat-on-steroids) and [T3 Code](https://github.com/pingdotgg/t3code).
