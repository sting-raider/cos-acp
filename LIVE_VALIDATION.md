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
| Real Stop | The visual smoke stalled upstream in CoS `native-busy` recovery before HTML rendering. Stopped only that isolated run through T3's normal interrupt path. Verified T3 interrupted, CoS `lastTurnOutcome=stopped`, no active turn, no pending input, and the original logical session mapping retained. HTML rendering itself remains unverified. |

The temporary T3 clients used only orchestration read/operate scopes and were revoked after each switch. No credentials, session IDs, prompts, local journals, or user-specific configuration are included in this repository.

## Timing

Two real inputs were measured from CoS admission to browser delivery:

| Stage | New conversation | Existing conversation / provider-return |
| --- | ---: | ---: |
| Admitted to offered | 5.574 s | 6.315 s |
| Admitted to send authorized | 8.615 s | 8.178 s |
| Admitted to delivered | 19.115 s | 10.707 s |

These are individual observations, not benchmarks or latency guarantees. The adapter now avoids repeatedly scanning the entire journal; it uses SSE and revision cursors, with full replay only for stale/missing matches. `COS_ACP_TIMING=1` records API admission and browser pickup intervals without message contents. CoS browser delivery remains asynchronous, with browser startup, selection, extension delivery and authorization handled upstream. There is no documented faster direct browser-send API; changing this requires CoS-side work, not a shorter adapter poll.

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

- **Verified native access:** orchestration capability discovery/invocation, native tool item presentation, actual provider-switch handoffs, context usage, and direct session recovery.
- **Native execution path available:** tools declared in the session's MCP catalog, including thread/project, delegation, agent, worktree, linked environment, secret-request, PR/issue, preview and HTML tools when enabled. Their own schemas, runtime context and authorizations govern execution. Not every individual operation or confirmation workflow was exercised.
- **CoS equivalents:** local shell, file editing, skills, image reading, and CoS workers. Their independent permissions are not a T3 sandbox.
- **Fallback access:** large handoffs/attachments via private local files; polling if SSE fails; stdio/HTTP where the client declares those transports. Modern ACP-native MCP compatibility is implemented, with the older installed T3 draft verified directly.
- **Platform boundaries:** browser ChatGPT has no dynamic MCP registration or T3-native system-prompt override; direct CoS lacks a guaranteed cancel-compaction endpoint, native conversation fork/rollback and full transcript import/replay; stock control API truncates projected individual messages, and native audio/legacy SSE MCP are not supported. An idle compaction becomes visible on the next adapter interaction. The adapter does not make a sandbox guarantee for CoS shell calls or invent missing tool capabilities.
