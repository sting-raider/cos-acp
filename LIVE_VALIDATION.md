# Live validation and coverage

The automated regression suite uses fake CoS control APIs and real ACP stdio. The following live checks were performed against a separate T3 smoke thread on Windows on 2026-12-01, without restarting CoS or disturbing other T3 agents.

| Check | Result |
| --- | --- |
| T3 → ACP → direct CoS → ChatGPT | Completed; real native ACP messages and tool updates reached T3. |
| T3 MCP-over-ACP | Discovered 85 tools; called `orchestrator_capabilities` successfully. T3 recorded the completed tool under its native name. |
| Local skills | Read six lines of an installed `SKILL.md` through CoS. |
| Context usage | T3 stored 19,476 used / 533,333 max for the initial smoke turn. The adapter labels the estimate in ACP metadata; T3 currently displays the numbers. |
| CoS → Codex | Real `provider.switch` RPC; T3 recorded `full_thread_summary`. Codex returned the exact earlier CoS nonce. |
| Codex → CoS | Real `provider.switch` RPC; T3 recorded `delta_since_target_last_seen` and retained the original ACP session and logical CoS session. ChatGPT returned both expected nonce lines. |
| Fast reply without boundaries | The first return answer was journaled as final but without turn-start/end events, so the older process timed out. Added a conservative live-state fallback; reproduced recovery over actual ACP stdio against an isolated state copy, with no second submission. Reloaded only the smoke provider; the next T3 turn completed with both markers and the original context. |
| Selected skill and read-only harness tools | A subsequent smoke turn read the complete selected 367-line skill; native `t3_thread_read` and `preview_status` appeared as completed T3 tool items. |
| Real Stop | The first visual smoke stalled upstream in CoS `native-busy` recovery before rendering. Stopped only that isolated run through T3's normal interrupt path. Verified T3 interrupted, CoS `lastTurnOutcome=stopped`, no active turn, no pending input, and the original logical session mapping retained. The subsequent render was verified separately below. |
| Native rendering after Stop (v1.2) | Reloaded only the idle smoke provider. `html_render` completed and T3 stored the real HTML attachment (title and 100 px frame height). The next answer contained the render nonce and both previous provider-switch nonces. The ACP and logical CoS IDs were unchanged. |
| Native screenshot preview (v1.2) | `html_preview` completed. T3 stored the 320 × 61 px screenshot metadata and the relay saved a valid 1,450-byte PNG locally. No console errors were reported. |
| Native cross-provider child (v1.2) | One `delegate_task` call with an explicit idempotency key launched a read-only smoke child in the isolated project, using Codex. Both the native tool item and the child assistant item completed with the expected nonce. No worktree or external resource was created. |
| New focused regressions (v1.2) | 38/38 tests pass, including competing ACP processes, restart across two consecutive compactions, superseded-conversation preflight, idle token reset, tool recovery ledger, telemetry redaction, transport EOF, remapped cursor, confirmed undelivered opening, and streamable HTTP MCP image results. |
| Read-only live ACP resume (v1.2.0) | Fresh ACP stdio process resumed a copy of a real session mapping with two underlying chats and a committed compaction. Received real `compaction_update` and estimated `usage_update` (385,483 / 533,333; auto threshold 400,000); logical mapping retained. No input POST or change to the original state. |

v1.2.1 adds focused real-ACP-stdio regressions against isolated fake CoS endpoints: buffered response continuity with a boundaryless compaction successor, and Stop targeting the resumed generation rather than a superseded turn. The idle reset test now deliberately supplies a stale pre-compaction API snapshot, and the recovery ledger test exercises repeated reconnects and explicit acknowledgement. All 40 tests passed in the installation; the earlier native T3 live evidence above remains unchanged. A fresh v1.2.1 ACP process also resumed an isolated copy of the actual compacted session mapping, emitting the completed compaction and estimated usage of 68,275 / 533,333 with threshold 400,000. No input was submitted and the original mapping was byte-for-byte unchanged.

### v1.2.2: Stop during initial browser delivery

The actual failure involved Stop while CoS was still opening a new chat. The public API explicitly refuses cancellation during that interval, and T3's finite cancellation deadline expires before slow browser pickup can finish. The adapter now retains a durable explicit Stop intent and drains the exact pending input after the ACP prompt returns. Focused regression tests delay delivery beyond the old cancellation timeout and verify Stop recovery after an adapter restart without submitting another prompt. The full installation suite passed 42/42.

A separate actual T3 smoke thread was interrupted approximately 90 ms after CoS admission, while the input was queued, unoffered and unauthorized. The adapter continued tracking it after the T3 interruption. Browser delivery occurred approximately 15.9 seconds after admission; CoS recorded the matching generation as stopped approximately 1.4 seconds after delivery. After 17.3 seconds from the interrupt, the pending input was cleared, both live and stored active generation IDs were null, and T3 recorded the run as interrupted. A subsequent prompt completed with its expected verification marker in the same T3 thread and logical CoS session; the journal contains one stopped and one completed turn, with no pending input. These are actual single-run observations, not latency guarantees. No active user thread or CoS application was restarted for this test.

The temporary T3 clients used only orchestration read/operate scopes and were revoked after each switch. No credentials, session IDs, prompts, local journals, or user-specific configuration are included in this repository.

## Timing

Two real inputs were measured from CoS admission to browser delivery:

| Stage | New conversation | Existing conversation / provider-return |
| --- | ---: | ---: |
| Admitted to offered | 5.574 s | 6.315 s |
| Admitted to send authorized | 8.615 s | 8.178 s |
| Admitted to delivered | 19.115 s | 10.707 s |

These are individual observations, not benchmarks or latency guarantees. The adapter now avoids repeatedly scanning the entire journal; it uses SSE and revision cursors, with full replay only for stale/missing matches. `COS_ACP_TIMING=1` records API admission and browser pickup intervals without message contents. CoS browser delivery remains asynchronous, with browser startup, selection, extension delivery and authorization handled upstream. There is no documented faster direct browser-send API; changing this requires CoS-side work, not a shorter adapter poll.

Additional v1.2 live observations (existing logical conversation): the render turn took 13.922 s from admission to delivery (6.988 s offered, 10.796 s authorized); the immediately following preview/delegation turn took 3.365 s (0.885 s offered, 1.730 s authorized). These establish variable warm-browser pickup, not a guaranteed speedup caused by the adapter. The adapter now requests a 32-entry recent outbox page before the 500-entry fallback and reuses the admission receipt; subsequent prompts reuse the preflight session detail for usage telemetry. The installed CoS source confirms `startAcceptedInput` waits for connector readiness, browser bridge startup and browser wake/delivery, while the control API only accepts a direct input and optional interruption consent. The running CoS app and browser extension were not patched.

## Repeat an actual provider switch (Windows)

Use a **new dedicated T3 project and thread** titled `CoS ACP smoke handoff`. Use models actually available to your account. The following commands consume real provider turns.

1. Start the thread through the CoS ACP provider, asking it to return a unique nonce. Wait for completion. Record the thread ID.
2. In PowerShell, set the thread ID and the provider/model identifiers for your installation. Issue a scoped, short-lived client token without printing it:

```powershell
$t3 = Join-Path $HOME '.t3\bin\t3.cmd'
$thread = '<isolated smoke thread ID>'
$title = 'CoS ACP smoke handoff'
$cos = 'acpRegistry_chat_on_steroids'
$other = 'codex'
$otherModel = '<available Codex model>'
$issued = (& $t3 auth session issue --scope orchestration:read --scope orchestration:operate --ttl 5m --label 'CoS ACP smoke' --json | Out-String | ConvertFrom-Json)
try {
  $env:COS_TEST_T3_TOKEN = $issued.token
  node scripts/live-t3-switch.mjs $thread $title $cos $other $otherModel
  if ($LASTEXITCODE -ne 0) { throw 'Switch failed' }
} finally {
  Remove-Item Env:COS_TEST_T3_TOKEN -ErrorAction SilentlyContinue
  & $t3 auth session revoke $issued.sessionId | Out-Null
}
& $t3 thread send $thread --wait --json 'Return the earlier assistant nonce, then a new nonce from this prompt: REPLACE_WITH_NEW_NONCE.'
```

3. Repeat the scoped switch with the current/target providers reversed, your CoS model and optionally its reasoning effort. Ask CoS to return both markers without putting their values in the new prompt. Inspect T3's context handoff and provider-thread records, and verify that the original CoS ACP session is reused.
4. For a native MCP test in the same isolated thread, ask ChatGPT to use the injected relay to list T3 tools, inspect the schema and call read-only `orchestrator_capabilities`, and read an available local skill. Verify the native T3 tool item and completed ACP turn.

The RPC helper targets the installed T3 orchestration protocol v2. It rejects a nonmatching thread title, unexpected current provider or busy thread. If T3 changes that contract, use its normal UI provider switch instead.

## Capability distinctions

- **Verified native access:** orchestration capability discovery/invocation, thread read, preview status, native HTML rendering and screenshot preview, cross-provider child delegation, native tool item presentation, actual provider-switch handoffs, context usage, and direct session recovery including Stop/resume.
- **Native execution path available:** tools declared in the session's MCP catalog, including thread/project, delegation, agent, worktree, linked environment, secret-request, PR/issue, preview and HTML tools when enabled. Their own schemas, runtime context and authorizations govern execution. Not every individual operation or confirmation workflow was exercised.
- **CoS equivalents:** local shell, file editing, skills, image reading, and CoS workers. Their independent permissions are not a T3 sandbox.
- **Fallback access:** large handoffs/attachments via private local files; polling if SSE fails; stdio/HTTP where the client declares those transports. Modern ACP-native MCP compatibility is implemented, with the older installed T3 draft verified directly.
- **Platform boundaries:** browser ChatGPT has no dynamic MCP registration or T3-native system-prompt override; direct CoS lacks a guaranteed cancel-compaction endpoint, native conversation fork/rollback and full transcript import/replay; stock control API truncates projected individual messages, and native audio/legacy SSE MCP are not supported. Idle context resets are sent while the adapter remains connected; otherwise they reconcile on resume. A 400K live compaction was not forced; prior actual journal replay and new chained-compaction/idle-reset tests validate the adapter behavior without consuming a large live token budget or changing global CoS settings. The adapter does not make a sandbox guarantee for CoS shell calls or invent missing tool capabilities.
