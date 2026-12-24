# TUI Auto Resume

Orca 1.4.259 or later can run this trusted worker. It can read terminal output, switch the workspace that Orca shows, open agent sessions and submit a continuation prompt with Enter. The default prompt is “Continue from where you left off.”

Click **Auto Resume** to see scheduled sessions. **Cancel Pending Resumes** clears the queue. **Toggle TUI Auto Resume** turns the worker's scheduling on or off. Turning it off cancels pending work.

## When a session resumes

The worker matches a stopped Codex, Claude Code or Antigravity session to its workspace and terminal. It reads up to 120 lines and requires the last message above the empty composer to be a limit error. The error must follow your prompt or a tool call. If it follows assistant text, the worker requires quota data that confirms the limit. The same rule applies to an Antigravity error when an earlier answer is still on the screen. Limit messages quoted in an answer, a prompt or tool output do not count. Before sending, the worker checks that the same error still follows the same prompt. If the prompt has scrolled out of the 120 lines, the worker compares the latest tool call instead. Text after the prompt marker prevents delivery. The only exceptions are the Codex placeholders `Ask Codex to do anything` and `Ask a follow-up question`. A placeholder with extra spaces counts as typed text. An empty screen gets a second read after 300 milliseconds.

For local workspaces, the worker runs `orca account list --json` with a 15-second timeout. It checks `ORCA_CLI_COMMAND`, absolute directories on `PATH`, then the macOS app bundle. If the CLI reports available quota despite a standalone provider limit, the worker checks once more. When the second reading still shows available quota, the worker requires an explicit reset time in the banner. It ignores quota readings older than two minutes. The latest known reset among exhausted windows determines the wait. A model name in an Antigravity error selects Gemini or third-party buckets. Remote workspaces and unavailable quota data require a provider-specific error.

The worker uses the time zone in the banner or the local clock when the banner omits it. The default wait for an unknown reset is ten minutes. The worker adds a 20-second buffer. Changes to either setting affect future schedules, including unfinished lookups. Existing schedules keep their due times. Changes to the prompt, retry limit and six-hour maximum take effect on pending jobs. The maximum starts at the stop event and includes sleep and restarts.

The worker checks for a unique idle agent with the expected session and provider before and after reading the screen. It recognizes an empty input prompt and a matching footer. Codex can have one blank row between them. Claude Code can have one status line between the input frame and the footer. A status line that looks like a shell prompt or an approval question prevents delivery. Other custom layouts can cause skipped resumes. The agent's idle timestamp can shift by up to two seconds without dropping the job. Subagents can keep a session working after its main agent stops, so the first check also accepts a session that became idle between that stop and the status event. If Orca changes a terminal ID, the worker follows a single matching provider and session in the same workspace. It skips ambiguous matches. A missing terminal can reopen only if both agent and terminal lists confirm its absence. A newly started session has up to 12 readiness checks, 500 milliseconds apart.

Orca 1.4.320 accepts plugin input only for terminals in the active workspace. When a resume is due in another workspace, the worker first checks the session and screen. It then writes a log line, switches Orca to that workspace and waits up to ten seconds for the switch. Before sending, it checks the session and screen again. Resumes that are due together take turns. Orca stays on the last workspace that the worker activated. If Orca does not switch or refuses the input, the resume waits for focus.

To keep the worker from switching workspaces, turn on **Wait for workspace focus before resuming** (`requireFocus`). Each resume then waits until you focus its workspace. Turning the setting off again releases the waiting sessions.

When a resume starts to wait, the worker writes one log line and shows one notification. The status bar shows how many sessions are waiting. After you focus the workspace, the worker checks the session and screen again. Waiting costs no retries and counts toward the original deadline. Resuming manually or cancelling the job stops the wait.

Orca exposes separate read and send operations. A pane can change after the last check. The worker cannot retract a send already submitted to Orca.

The queue and retry counts persist in plugin storage. Each workspace, provider and session shares a budget across reopened terminals. The default is two attempts. A matching success event or 24 hours since the last attempt clears the count. Definite rejections cost nothing. If Orca rate limits the input, the worker tries again after the delay Orca requests, or after the wait for an unknown reset if Orca gives no delay. The original deadline still applies. The worker records the attempt before sending. An unknown delivery result counts once, even across shutdown. The most recent consumed stop timestamp stays in storage for each workspace, provider and session to prevent duplicate sends after a restart or budget reset. Older queued jobs without a limit message fingerprint are discarded.

## Development

Run `orca plugin types .` first. Install the development dependencies with `npm install --no-bin-links` and run `node node_modules/typescript/bin/tsc -p .`. Keep dependencies outside the plugin directory for packaging. There are no runtime npm dependencies.

Run `orca plugin test . --json`, `orca plugin validate . --json`, `orca plugin check . --json` and `orca plugin inspect . --json`. Tests use Orca's mock host and a simulated clock. They never type in a live terminal.
