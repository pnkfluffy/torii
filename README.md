# Torii

Torii runs local agents for one Telegram owner. Each project topic has a
persistent coordinator and its own work. The coordinator can answer, start
workers, check their results, and report back in that topic.

Torii is independent of Anthropic, OpenAI, and Telegram. The core service uses
Python's standard library. The source is shared as-is; outside pull requests are
not accepted. Send feedback through issues. Report vulnerabilities through
GitHub private vulnerability reporting, without credentials or transcripts.

## Install Torii

You need macOS 13 or newer, or Linux with a systemd user session, Git, Python
3.9 or newer, and a supported provider CLI. Install
[Claude Code](https://code.claude.com/docs/en/setup) or the
[Codex CLI](https://developers.openai.com/codex/cli), and use an account with
access to the selected model. The machine must stay awake and online. Voice
transcription is optional, macOS-only, and requires macOS 14 or newer on Apple
silicon. It downloads a separate environment and model on first use.

Create a dedicated bot with `/newbot` in [BotFather](https://t.me/BotFather).
Use the repository URL supplied for your installation:

```sh
git clone https://github.com/example/torii.git ~/torii
cd ~/torii
python3 scripts/setup.py
```

Run setup in your own terminal. Enter the bot token only at its hidden prompt.
Never put the token in a command, agent chat, or issue. If it appears in a chat,
revoke it in BotFather and use the replacement at the terminal prompt. The
installer saves the path of the Python interpreter that runs it. Keep that
interpreter installed. Use its absolute path instead of `python3` if needed.

In Telegram, select a group you own and add the bot as an administrator. Keep
**Manage topics** and **Delete messages** enabled. Turn on **Topics** if asked,
then tap **Check again**. In the **Torii** topic, select **Connect Claude** or
**Add ChatGPT** and follow the sign-in card. Send the first request and choose
its project name. Torii holds work until a provider is connected. Use **New
project** in `/projects` for another project.

### Agent-assisted setup

Follow this section only when the owner asks you to install Torii. Never ask
for, read, print, or store the bot token, account credential files, or sign-in
codes. Do not sign in for the owner or run nested agents. Preserve native
account homes and history. Check Git, Python, and the selected provider CLI
with their `--version` commands. A version check does not prove sign-in or
native protocol support.

Use the repository URL the owner supplied. Use `~/torii` unless the owner names
another folder. If the destination is an existing Torii checkout, use
`git pull --ff-only`. If it contains something else, choose a separate folder.
Do not replace it. Guide the owner through BotFather without receiving the
resulting token.

On a Mac with a GUI session, open the setup launcher in the owner's Terminal:

```sh
open -a Terminal ~/torii/scripts/setup.command
```

Use the actual clone path. Do not attach to or inspect that Terminal window.
On Linux, over SSH, or if opening Terminal fails, give the owner the setup
command above to run in their own terminal. Do not run `scripts/setup.py`
through an agent terminal or pseudo-terminal. After the owner says setup is
complete, run `python3 scripts/setup.py --status` with the selected interpreter.
Report its output and leave further interaction to the owner.

### Linux

Run setup as a normal user with Linux-native provider sign-ins. Do not copy
credentials, service state, or native history from another machine. The
installer uses a systemd user unit. `scripts/install-service.py --write-only`
writes the unit without changing systemd or linger. A manual install can use
`python3 scripts/install-service.py`; it enables the user unit and linger.
If local authorization blocks linger, an administrator must enable it for the
user. Setup uses `xdg-open` only when a display is present.

## Daily use

| Action | Control |
| --- | --- |
| Give or steer work | Send a message in an enabled project topic. |
| Answer a question | Reply to the coordinator's message. |
| Set a long goal | `/goal CONDITION` |
| Create or manage projects | `/projects` |
| Add or remove accounts, set models | `/accounts` |
| Manage saved credentials | `/secrets` |
| See system load and agents | `/health` |
| Catch up on a topic | `/tldr` |
| Start a new conversation in a topic | `/new` |
| Check the connection | `/ping` |
| List commands | `/help` |

Images and files can carry instructions in a caption. Telegram limits each
bot download to 20 MB. The bot's private chat handles credentials and sign-in
codes, not work requests. You can also reply to an Envelope card in its topic
with the value; Torii deletes your reply at once. Owner settings and usage policy determine provider,
model, effort, delegation, review, and shipping choices.

On the machine, list and inspect controls with:

```sh
python3 -m coordinator --help
python3 -m coordinator ctl list
python3 -m coordinator ctl describe tasks.create
python3 -m coordinator ctl call tasks.list
```

`ctl call` accepts `key=value` arguments. Use `--topic` with a topic ID or a
unique project name when needed. The CLI returns JSON. Exit codes 0, 1, 2,
and 3 mean done or queued, handler failure, usage error, and refusal.

A PR merge can close a job when the PR head is the job's branch or its
coordinator recorded that PR as the job's own with `tasks.update pr=<url>`.
Other jobs waiting on the PR resume when it merges. Confirm older PR links
for jobs on ordinary branches if they should close on merge.

A wait trigger wakes the coordinator. A worker start or an owner answer
opens the next round. Use `open.list` to review follow-ups from closed jobs,
`tasks.create item=N title=TITLE` to make a job, or
`open.dismiss item=N why=REASON` to dismiss a follow-up.

`pending.signal` is local CLI only, refused over MCP and from worker sources.
Telegram sources are also refused. Any process with local CLI access can call
it.

The loadout supplies model and effort defaults for coordinators and workers.
`loadout.show` shows the effective defaults. Coordinators can use
`loadout.swap` and `loadout.unswap` for owner-requested temporary changes.
Swap creation requires the owner message ID and an end time within 30 days.
Coordinators can create, end or show swaps only for their own chat. Only the
home chat can create or end all-chat swaps by omitting `topic` on creation.
`loadout.show` without `topic` uses the calling chat. Values have no control
characters and appear quoted in prompts. Reasons appear only in
`loadout.show`. Set worker effort with the local CLI `effort.worker` control.
Codex service tier stays in the shared Codex configuration.

Finished agent session cleanup is off by default. Use
`python3 -m coordinator ctl call cleanup.sessions enabled=true` to delete
native transcripts and their session folders once a day, 14 days after their
job is done or dropped. Set `enabled=false` to stop the sweep. Open, waiting
and interrupted jobs, sessions referenced by their handoffs, and each chat's
two most recent native sessions stay. OpenCode keeps sessions in one database,
which goes only when every session in it belongs to the finished work.
OpenCode worker home cleanup runs independently. After its three-day grace
period, it saves usage and moves eligible homes from cleared jobs to the Trash.

Every hour, the one cleanup rule deletes a job folder when its owner is gone and
no recorded reference of another live job names it. `scratch/task-N` goes when
the job has no queued or running worker and no armed wait, unless it holds a Git
clone with commits that no remote has. Torii clears bulk data from `results/task-N`
24 hours after the job closes. Top-level regular `.md` files up to 1 MiB stay
indefinitely. The extension is case-insensitive. A job work tree goes when its
round ends or after 48 hours without a live worker. Torii first saves it as a
commit on `refs/torii/saved/task-N/<round>/wip`,
and the next worker's rebuilt tree gets that saved work back if the branch head
matches. A tree saved on a branch other than the job branch is rebuilt on that
branch while the branch still points at the saved head. If the head moves, a job
note names the saved ref. A Git clone with commits that no remote has, in
scratch or nested in a work tree, keeps its folder while the job is live and
for 48 hours after the job closes. Then Torii saves the unpushed commits as a Git
bundle in `results/task-N/unpushed/`, verifies the bundle, reads it back, and
deletes the folder. A bundle stays at least 48 hours after Torii writes it.
After the grace period, tags count as remote history. A repository with no
remote, uncommitted files in a clone, and a clone that Git cannot read go
with the folder. A job note names the unreadable clone. For a linked Git
worktree, the bundle holds the commits that its HEAD reaches and no ref of its
repository reaches, so fetch them back into that repository.

To recover commits, open a clone of the remote. Replace `<bundle>` with the
path to the bundle. Run `git bundle list-heads <bundle>` to list the saved refs.
Run `git fetch <bundle> 'refs/*:refs/recovered/*'` to restore the named refs.
If the list includes `HEAD`, also run `git fetch <bundle> HEAD:refs/recovered/HEAD`.
This restores a detached commit that the wildcard skips.

Git-ignored files are not saved. The rule
pauses while an update is watched. `cleanup-report.json` lists what the last pass did.

Channel continuity includes UTC dates for recent messages and reply status
for owner messages. A reply not linked status does not prove that a message was unanswered.

To message another Torii chat or agent, follow "Messaging another chat or
agent" in [AGENTS.md](AGENTS.md). The recipient treats the event as a note, not
an owner instruction.

## How Torii works

The service accepts work only from the paired numeric Telegram owner in the
paired group. Names and usernames are display text. Other users, bots, edited
messages, and anonymous administrators cannot submit work. Forwarded messages
from others are content, not owner instructions. New topics need a project
binding before they accept work.

The service saves an incoming update and its cursor before acknowledging it.
It feeds saved messages to the topic coordinator in order, including during an
active turn. A message does not itself create a task. The coordinator creates a
task for committed work, delegates, and verifies results. Tasks use worktrees.
The service persists worker results and an outbox for replies. Retrying a
Telegram delivery never repeats agent execution.

A new job worktree without a `base` starts from the remote's current default
branch. Torii reads it with `git ls-remote --symref` and keeps the answer for
five minutes. Set `git config torii.defaultBase <branch>` in the project clone
to choose another branch. When the remote cannot be read, Torii uses the
upstream of the clone's checked-out branch, then its `HEAD`.

Claude and Codex research workers without a worktree start in job scratch and
receive the project path for reading. Dev and OpenCode workers create a
worktree when needed. The operating system does not enforce read-only access
to the project for research workers.

Provider hosts are detached from the service and hold native session locks.
On restart Torii reattaches to live hosts or resumes the saved native session.
It does not blindly replay uncertain work. Inspect actual effects before
continuing an interrupted task. A provider receipt proves delivery to a session,
not that the agent applied the instruction. A process exit does not prove a
deployment worked; verify the target.

On Linux with a systemd user session, each provider host runs in a transient
scope. A worker scope is named `torii-w<worker id>-j<task id>-<8 hex>`; other
hosts use `torii-host-<folder hash>-<8 hex>`. A worker host appends one JSON
line to `<state>/usage/worker-cgroup.jsonl` every 10 minutes. It reads its scope's
`cpu.stat` and `memory.peak`:

```json
{"ts":1795600000.123,"worker":7,"task":42,"topic":"home","provider":"codex","scope":"torii-w7-j42-0a1b2c3d","final":false,"cpu_usec":900,"user_usec":600,"system_usec":300,"memory_peak_bytes":4096}
```

`ts` is Unix seconds. Counters are cumulative for the scope. A normal host
exit records `"final":true`. A host that receives SIGTERM records
`"final":"terminated"` before it exits. If the journal lock is busy, the host
saves the sample and the coordinator appends it in the background. When a
host ends without a final sample, the coordinator appends `"final":"killed"`.
That marker copies the last periodic counters for the same scope, or uses
`null` when there is no sample. A missing counter is `null`.

The journal rotates at 5 MiB. On append, Torii removes rotated files whose
modification time is more than 30 days old. Hosts without a worker scope
produce no usage samples.

Torii reports Claude and Codex worker processes that survive the provider and
are reaped at turn end. The worker result retains its success and text and
reports process details. Existing failures are preserved.

Each worker receives the job's `results/task-<id>/HANDOFF.md` as it existed
when queued. Before it ends, it should update the file in at most 60 lines with
its goal, current state, completed work and proof paths, work in flight, next
step, work not to repeat, and open questions. `workers.get` and `tasks.get` show
`no_handoff` when the file was missing or older than the worker start. Older
workers without a recorded start have an unknown value.

`coordinator/policy.py` is the source of coordinator instructions.
`coordinator/control_api.py` defines operations and their access rules.
`coordinator/store.py` owns durable state, and `coordinator/mcp.py` exposes
coordinator tools. Discover current arguments with `ctl describe` or MCP tool
schemas rather than relying on a copied operation list.

## Accounts and credentials

Claude profiles retain their native sign-ins. Torii does not read or pass
Claude sign-in tokens. The owner can pick an eligible Claude account; otherwise
Torii selects an eligible account by weekly reset time and alias. Claude
accounts switch at 99% usage or at a configured reserve. A running parent waits
for active work to settle, then resumes its native conversation under the next
account. Workers can switch when Claude rejects them for usage. When no Claude
account is available, new parents can use the active ChatGPT account.
When ChatGPT auto-switch is on, a parent paused for usage continues when any
ChatGPT account becomes available. Any connected agent can run any chat,
including the home chat, and `model.parent` without topic can make any of them
the default. When the agent of a chat or a worker is out of usage, Torii moves
the work to the next agent that has capacity: the other of Claude and ChatGPT
at the same tier. A chat moves when it next starts, and it returns after its
current work settles once its own agent can run again. A worker that has not
started moves at launch. A running worker that hits its limit continues on the
new agent from a handoff: its brief and the `HANDOFF.md` of its job. Each move
sends one short note. When no agent has capacity, the work waits for the first
reset. A picked agent that does not start counts as out for 15 minutes when
another agent takes the chat; the wait doubles with each failure in a row, up
to a day, and a new pick clears it. OpenCode work moves out the same way.
No work moves to OpenCode. A short OpenCode rate limit is not an outage.
A ChatGPT worker moves only while Codex account switching is on.
Codex account switching is off unless
the owner enables it. With it on, workers and ChatGPT chat agents use accounts
with included allowance first, in weekly reset order. Both move at 99% usage.
They then use prepaid credits, largest balance first, down to zero. With
auto-switch off, workers and parents stay on the active account and can use its
credits after its included allowance runs out. An ordinary-meter usage-limit
rejection blocks a funded account until a fresh status shows usable included
allowance or permits credits with a positive balance. A separate model-meter
rejection holds the account until that meter resets.
Torii sends one home notice when work starts using credits during an outage.
`/health` shows each ChatGPT account's credit balance. Account enablement, selection,
models, and delegation are owner controls.

Use `/secrets` to request or manage credentials. The owner fills a private card
in the bot DM. Declared secrets reach authorized workers through their process
environment; the coordinator receives names and metadata. Output scrubbing
has limits. Native transcripts, files, encoded values, and provider requests can
retain secrets. Telegram also retains its own records. If Telegram message
deletion fails, delete the message and rotate the credential.

The bot token, state, vault, and logs are private local data. A worker running
as the same operating-system user can still access files available to that user.
Do not upload logs or transcripts to public issues. Never read or copy account
credential files or provider history during setup or maintenance.

## Operate and recover

Run exactly one service poller for a bot. The installer configures a macOS
LaunchAgent or Linux systemd user unit. `scripts/run-service.sh` runs the
service in the foreground. `--pair-only` still contacts Telegram but does not
run agents. Pairing uses a single-use code and checks the group creator. Never
share that code. Re-pairing disables old topics and retires undelivered reports;
project folders and native sessions remain local.

Use `/accounts` to see usage, add or remove accounts and set models. Ask the
coordinator in text for an account pick or a banked reset. ChatGPT auto-switch
(`accounts.codex_auto`) and Codex on or off (`delegation.codex`) are local
controls. Reset priming (`accounts.reset_prime`, off by default, also a button in
`/accounts`) sends one short throwaway message on an idle Claude or ChatGPT account
right after its weekly window resets, so its next weekly clock starts at once.
Antigravity accounts are not primed, because `agy` saves every conversation.
Use `ctl list` and `ctl describe` for local controls. The owner's rules live in rule files; see
Rule files below.

## Job record recovery

Torii keeps job records in the state directory's `records/` folder. Each close of a job writes one record,
once: `chat-<hash>/0123.md` for the first round and `0123.1.md` for round 1. Facts that arrive after a close
stay in the state database and `tasks.get` shows them. Open jobs have no record and are not in Git: their
state is only in the state database on the host that runs Torii, with the local restart backups.
The ledger also holds an allowlist of durable, non-secret settings, including chat tags, and plain copies
of the personal, tag and chat rule files. It does not back up the vault, account credentials,
worker sessions, or chat memory. A setting with a secret-shaped value is omitted.
A rule file with a secret-shaped value blocks the configuration snapshot until the
value is removed. Check the records problems before relying on the backup.

To restore records and the saved configuration into a fresh state directory, run:

```sh
python3 -m coordinator --state-dir /path/to/new-state records restore --source /path/to/records
```

Torii commits the changed records in one commit when the service starts and then once each hour, and
pushes when the remote is behind. A pass without a change makes no commit and no push. The commit body has
one line for each job, so `git log --grep='job 123 '` finds a job.

Each job's journal is in the state database, so `tasks.get` shows it for open and closed jobs alike.
A job closed before the journal moved there keeps its record's `log:`, the commit that holds its journal,
and `tasks.get` prints the `git show` command.

Torii upgrades only a state database that a Torii from 2 December 2026 or later wrote. An older database
stops the start with an error that names the missing parts and makes no change. Start Torii with a new
state directory and restore it from the old `records/` folder with the command above.

Restore reads the closed records only and skips the others. The source can be a records folder or a clone.
Restore brings back the saved
`records.sync` choice and remote. When the service starts, an enabled sync can
push later commits to that remote. Pair the bot and reconnect accounts separately;
the vault has no backup in the ledger.

## Rule files

Torii loads `coordinator/defaults/Torii.md`, then `<state>/personal.md`, then
`<state>/tags/<tag>.md` for each of the chat's tags in order, then `<state>/chats/<topic>/chat.md`.
Missing tag files are skipped. The chat agent and its workers see the chat's MCP
server names in their fixed rules. Coordinators load updated rules with the next message.
New workers receive the rules without coordinator-only sections.

New chats start with no tags.

Use `chat.tags topic=<topic>` to show the tags. Set them in order with
`chat.tags topic=<topic> tags=dev_agent,project_torii`, or clear them with `chat.tags topic=<topic> tags=`.
The `dev_agent` tag turns on pstack. Claude and Codex load the plugin. Antigravity gets a read-only pointer
to the pinned pstack skills in a registered Claude or Codex account.
Project tags include `project_torii`, `project_notes`, and `project_webapp`. Tag names start with
a lowercase letter or digit and can contain up to 64 lowercase letters, digits, underscores or hyphens.
`policy.show topic=<topic>` shows each file and its byte count. `policy.set text=...` replaces
`personal.md`. `policy.chat topic=<topic> message=<owner-message-id> append=...` adds a rule to
`chat.md`.

## Chat MCP servers

Each chat can select HTTP MCP server names from the Torii home's
`~/.claude.json`. Torii passes valid HTTP entries and records a problem for
unsupported or invalid entries. For example, run:

```sh
python3 -m coordinator ctl call chat.mcp topic=TOPIC 'names=["example-mcp"]'
```

A tag can name default servers for its chats:

```sh
python3 -m coordinator ctl call tag.mcp tag=TAG 'names=["example-mcp"]'
```

A chat without its own selection uses the union of its tags' defaults, in tag
order. A chat's own selection overrides them; `names=[]` selects no servers and
`names=null` returns the chat to its tag defaults. New chats use their tag defaults.
Claude, OpenCode, and Codex coordinators and workers use their chat's selection
on new launches. The server entries and headers stay in `~/.claude.json`.
A server on `127.0.0.1`, `::1`, or `localhost` also gets `X-Torii-Topic` with the
calling chat and, from a worker, `X-Torii-Task` with its job. Other servers never get them.
The selection applies at the next coordinator or worker launch.
A failed connection leaves that server's tools unavailable.

The chat's selection only adds servers. Claude and Codex still load the MCP
servers from their own configuration: Claude's user, local and project servers
(including `.mcp.json`) and Codex's `config.toml` servers, stdio servers
included. For Claude, a selected server replaces a native server of the same
name. Codex cannot replace a server it already has, so its own server keeps the
name and Torii records a `codex-name-taken` problem.

Telegram updates are off by default. Ask the coordinator to turn them on
(`service.updates enabled=true`) if wanted. `/update` shows a card before applying the displayed versions. The
updater refuses tracked changes and non-fast-forward checkouts. It runs no tests.
It follows `main` or `verified`, whichever the checkout is on, when that branch
tracks the origin branch of the same name. It refuses any other branch.
A successful first Telegram poll at the intended commit is its health signal;
failed updates can roll back. Do not infer live success from a process exit.
When the tracked origin branch moves before the tap, Torii still updates to the
commit shown on the card if that branch contains it.

Before a manual update or uninstall, stop new work and let active turns,
background tasks, and workers settle. Inspect the installed checkout and service
configuration. Stopping the poller alone does not stop detached hosts. Preserve
state, the vault and its key, projects, worktrees, and native history. To
uninstall, unload the service and move only inspected, owner-selected files to
Trash. Verify that the service is absent before moving its checkout.

For a pinned macOS release, `scripts/pin-release.py COMMIT` creates or reuses a
detached release worktree and prints the values and commands to apply. It does
not change or restart the service. Only the owner applies the release. After
activation, check the service start log for the intended commit, release path,
and home path. Preserve the previous release while its hosts still run.

To transfer a native session, inspect its live state first. Wait for active work
and bridge checks to settle. Transfer ownership rather than forking, preserving
the working directory and native session ID. Never run two writers against one
native session. Do not restart the old writer while the service owns it.
Never delete, move, copy, or truncate native account history or authentication.

## Change and verify Torii

Each coordinator chat has its own memory folder at `<state>/chats/<chat>/memory`.
Keep `MEMORY.md` at or below 40 lines. Claude loads it through its native memory feature.
At launch, Codex, Antigravity and OpenCode receive the folder path and up to 40 lines
from the index. Torii skips linked indexes and indexes larger than 16 KiB for these
launches. An index edit does not restart a running coordinator.
Nightly maintenance removes dead file links from chat indexes when their
coordinators are idle. It does not remove memory notes.

Use Python 3.9-compatible standard-library code. Persist each request before
acknowledging it. Never rerun agent execution because delivery failed. Code has
no comments; docstrings and a first-line shebang are allowed. Preserve the
owner, routing, recovery, and one-writer boundaries when changing behavior.
Add meaningful regression coverage for changed behavior.

Run the offline baseline:

```sh
python3 scripts/verify-local.py
```

Set `TORII_PYTHON` to the service interpreter if it differs. The verifier uses
fresh scratch state, fake Telegram transport, and fake providers. It runs the
unittest suite, compilation, comment check, CLI checks, and `git diff --check`.
Read its `result.json`; a proof directory alone is not a pass. Offline checks do
not verify live Telegram, provider sign-in, or deployment.

To check real transcription, use Apple silicon with macOS 26 or newer and
`ffmpeg`. The check uses synthetic speech and downloads the pinned model to a
temporary store. Select the check by its full name.

```sh
python3 -m unittest -v tests.test_media.MediaTests.check_real_transcription
```

Live Telegram checks need task-specific authorization and an isolated bot,
topic, state directory, and native session. Confirm one poller owns the test
bot. Check the group picker, administrator rights, topic migration, sign-in,
and message delivery on the selected test client. Do not restart the running
service, change accounts, or send test messages without authorization.

The public snapshot builder `scripts/public_snapshot.py` exports files from a
committed revision using `scripts/public_snapshot_files.json`. It requires a
private denylist and successful secret scanners, and does not push. Review the
output and its report before any separately authorized publication. Update the
manifest when tracked files change. Public files must not contain private names,
credentials, or private operational details.

For a local export, install Git, gitleaks, and trufflehog. Use a new output
folder and a private, nonempty denylist outside the repository:

```sh
/usr/bin/python3 scripts/public_snapshot.py --commit HEAD \
  --output /absolute/new-snapshot-folder \
  --denylist /absolute/private-identifiers.txt \
  --author-name 'Public Author' --author-email 'public@example.invalid'
```

The builder scans before it initializes the output repository. If a scan fails,
inspect and move the partial output to Trash. Use a fresh output path for a
retry. Publication is a separate owner action. Never force-push a snapshot.

## Security

Agents run with the local user's permissions and can read or change accessible
files and accounts. A Git worktree is not a sandbox. Trust the machine, its
users, and the selected agent configurations.

## License

MIT. See [LICENSE](LICENSE).
