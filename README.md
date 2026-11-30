# Chat On Steroids ACP for T3 Code

Use Chat On Steroids (CoS) as a local ACP provider in T3 Code. Each T3 session opens one ChatGPT worker through CoS. Follow-up prompts go to that same worker, and its reports appear in T3. CoS keeps the worker chat and tool activity in its own history.

## Requirements

- [T3 Code](https://github.com/pingdotgg/t3code) with **Local ACP command** support.
- [Chat On Steroids](https://github.com/totec448-spec/chat-on-steroids/releases) with the local worker API. Use **2.1.56 or later** for the [worker model and reasoning fix](https://github.com/totec448-spec/chat-on-steroids/pull/2289).
- [Node.js](https://nodejs.org/) 22 or later and Git. Run Node, the T3 Code server, and CoS on the same machine under the same OS account. The bridge has data-directory defaults for Windows, macOS, and Linux. The optional capacity patch is Windows-only.

## Set up Chat On Steroids

1. In CoS, open **Settings → Setup**. Install and pair its browser extension, sign in to ChatGPT, and complete the tunnel and Core app steps. Press **Connect**. Follow the [CoS setup guide](https://github.com/totec448-spec/chat-on-steroids/blob/main/docs/setup.md#quick-start) for the credentials and ChatGPT settings this requires.
2. In **Settings → General → For developers**, enable **Local control API** and **Allow actions**. Enable workers in CoS's multi-agent settings.
3. Choose the default worker model and reasoning level in CoS. The bridge uses those defaults. Select a model your ChatGPT account offers.
4. For coding tasks, add the relevant folder to CoS and set its workspace permissions. Give the worker an absolute path when referring to a local folder. The bridge creates workers without a CoS project ID, so sharing a folder in CoS is a separate step from opening it in T3.

The bridge reads the rotating local control API token from CoS's user data directory. T3's provider settings only need the Node command and script path. Keep the control API on loopback and keep its token, tunnel credentials, and CoS user data private. See the [CoS control API documentation](https://github.com/totec448-spec/chat-on-steroids/blob/main/docs/setup.md#local-control-api) for the permissions granted by those switches.

## Install and register the provider

```sh
git clone https://github.com/sting-raider/cos-acp.git
cd cos-acp
npm ci
node -p "require('node:path').resolve('cos-acp.mjs')"
```

Open T3 Code's **Settings → Providers → Add provider → Show more → Local ACP command** and fill in:

| Field | Value |
| --- | --- |
| Display name | `Chat On Steroids` |
| Executable | `node`, or the absolute path to Node if T3 does not find it |
| Arguments | The absolute path printed above, as a single argument row |

Enter paths literally, without surrounding quotes or shell variables. Run `(Get-Command node).Source` in PowerShell or `command -v node` on macOS/Linux to find the executable. See the [T3 ACP provider guide](https://github.com/pingdotgg/t3code/blob/main/docs/user/providers-acp.md#add-an-agent).

Start a new T3 thread using **Chat On Steroids** and its **Default** model. Send `Reply with exactly: COS-ACP-OK. Do not use tools.` CoS should open a worker and T3 should show `COS-ACP-OK`. Send a second short prompt to check that the same worker replies.

To use it as a subagent from another T3 thread, ask T3 to delegate to the **Chat On Steroids** provider instance with model `default`. Give the worker a self-contained brief. It receives the delegated prompt and has its own chat history. T3 shows the worker's reports. Use separate folders or worktrees for workers editing overlapping files.

## Run up to 16 workers

The bridge defaults to **16 active tasks across its processes** on one machine. A new T3 session is a separate CoS worker. Additional tasks wait in T3 until a slot is free. Keep the same state directory and worker limit across your provider instances so they share the queue.

For 16 parallel tasks, check any CoS **global worker cap** and **Chats working at once** setting. The global cap must allow the full batch alongside any other CoS work. Disable the optional working-chat cap for a 16-worker batch since its supported range tops out at 10. The per-family worker count is separate, as each T3 session creates its own family.

Stock CoS allows 600 local reads and 30 local actions per minute across callers. Sixteen active bridge sessions poll about 384 times per minute in total. A burst of starts, replies, or report acknowledgements can still hit the action or pending-request caps. The bridge retries local rate limits with backoff. If you want a smaller batch on a stock install, set `COS_ACP_MAX_WORKERS=4` in the provider's environment settings.

### Optional Windows capacity patch

The patch edits the default Windows CoS installation under `%LOCALAPPDATA%\Programs\Chat On Steroids`. It raises the local API thresholds to **6,000,000 reads/min**, **1,000,000 actions/min**, **64 pending actions**, and **64 unfinished reads**. The underlying rate limiter and ChatGPT account limits still apply.

1. In the cloned repository, check whether the installed archive matches the patch:

   ```powershell
   node patch-cos-app.mjs --check
   ```
2. Quit CoS from its tray menu. Once it has fully exited, apply the patch:

   ```powershell
   node patch-cos-app.mjs
   ```
3. Reopen CoS. If the tunnel is disconnected, press **Connect**. Restart T3's provider processes if you changed their environment.

The script refuses writes while CoS is running and keeps a copy of the original archive in the git-ignored `cos-patch-backup/` directory. Quit CoS and run `node patch-cos-app.mjs --undo` to restore the stock values. CoS updates can replace the archive. Check again after updating and apply only if the script recognizes that build. If CoS fails to start after patching, restore the original archive for that build from the backup or reinstall CoS.

## Configuration

Set overrides in T3's provider environment settings and restart the provider after editing them.

| Variable | Default and purpose |
| --- | --- |
| `COS_DATA_DIR` | CoS user data directory. Defaults to `%APPDATA%\chat-on-steroids` on Windows, `~/Library/Application Support/chat-on-steroids` on macOS, or `${XDG_CONFIG_HOME:-~/.config}/chat-on-steroids` on Linux. Override with the directory containing `control-api/`. |
| `COS_ACP_MAX_WORKERS` | `16`. Maximum active bridge tasks sharing the same slot directory. |
| `COS_ACP_POLL_MS` | `5000`. Approximate interval between checks for reports and worker status. |
| `COS_ACP_STATE_DIR` | `~/.cos-acp/sessions`. Local mapping from ACP sessions to CoS workers. Its parent directory contains `slots/` and `bridge.log`. |

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| T3 cannot launch the provider | Check `node --version`, run `npm ci` in the clone, and use absolute paths in T3. Running the bridge by itself waits for ACP messages on stdin. |
| `CoS control API is off`, `actions_disabled`, or `workers_disabled` | Open CoS and check Local control API, Allow actions, and worker settings. Verify that both processes run under the same account. |
| `[worker-N failed]` or model/reasoning could not be confirmed | Check the CoS worker's chat and connection. Update CoS and its browser extension, then check the saved worker defaults. |
| `rate_limited` or `busy` from the loopback API | The bridge retries. Check CoS's concurrency settings and whether an app update replaced your optional capacity patch. |
| ChatGPT shows a usage limit in the worker tab | Follow the limit shown in ChatGPT. The Windows patch applies only to CoS's loopback control API. |
| Cancelled in T3 but still working in CoS | The worker may continue after T3 cancels its turn. Observe or stop it in CoS. The bridge holds its slot while draining and discards the cancelled report. |

The bridge accepts text and embedded text files. Keep the first prompt within **8,000 characters** (the bridge keeps the final 8,000 if the combined prompt is longer) and each follow-up within **4,000**. For large briefs, point the worker to a file in an approved CoS folder.

Check `~/.cos-acp/bridge.log` for bridge errors and CoS's Activity view for browser, connection, or worker errors. Remove private paths and chat text before sharing logs.

## Tests and credits

`npm test` exercises the ACP process over stdio against a local fake CoS API. It needs no CoS account or tunnel.

[MIT](LICENSE). The bridge's credential discovery and worker routes follow [cos-bridge](https://github.com/abdulsalamgs/cos-bridge). This is an independent integration for [Chat On Steroids](https://github.com/totec448-spec/chat-on-steroids) and [T3 Code](https://github.com/pingdotgg/t3code).
