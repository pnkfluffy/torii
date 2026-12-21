"""Owner control operations shared by Telegram, the CLI, and MCP.

Ids dispatch. Kinds gate. A `params` value is a type name. A trailing `?` marks the
parameter optional.
Handlers named `module.function` load on demand.
Handlers take `(store, ctx, **params)` and return owner-facing text or a `Result`.
"""

from dataclasses import dataclass, replace
from datetime import datetime, timezone
import asyncio
import importlib
import json
import logging
import math
from pathlib import Path
import shutil
import sqlite3
import tempfile
import time
from typing import Optional

from .telegram import MIB, document_limit
from . import albums, stream_stops
from .attachment_paths import attachment_paths
from .buttons import REFUSED as BUTTONS_REFUSED, check as buttons_check, parse as buttons_parse, shown as buttons_shown
from .adapters import CAPS, EFFORTS, PERSISTENT_MODELS, default_model, effort_refusal, safe_effort
from .extension import active, available, local_ops
from .rich_reports import reply_quote
from .host_os import service_running

logger = logging.getLogger(__name__)

READ, WRITE = 'read', 'write'
SERVICE = 'service'
STAGES = ('ready', 'reviewed', 'ci', 'merged', 'live')
FINISHES = ('merged', 'live', 'answered', 'delivered')
WAIT_KINDS = ('owner', 'time', 'job', 'pr', 'torii_update', 'signal')


@dataclass(frozen=True)
class Op:
    id: str
    kind: str
    params: dict
    description: str
    transport: str = 'store'
    handler: str = ''
    cli_only: bool = False


@dataclass(frozen=True)
class Context:
    source: str = 'cli'
    topic: object = None
    message: object = None
    from_name: object = None
    source_worker: object = None
    caller: object = None
    turn: object = None


@dataclass
class Result:
    ok: bool
    text: str
    data: object = None
    state: str = 'done'
    op: str = ''
    upload: Optional[tuple] = None


class Refused(Exception):
    """A handler refuses with owner-facing text. No mutation happened."""


def spawn_guard(store, task):
    """Refuse a worker spawn while cleanup judges or moves a folder of the job."""
    from .workspaces import job_lock
    with job_lock(store.directory, task, Refused('This job is being cleaned up. Retry the worker spawn shortly.')):
        pass


LAND = dict(request_id='text', receipt='int', job='int', repo='text', pr='int', target='text', head='text')
OPS = (
    Op('land.register', WRITE, LAND, 'Bind a request to a coordinator GO.', handler='land_requests.register', cli_only=True),
    Op('land.commit', WRITE, dict(LAND, holder='str?'), 'Permit one send only when allowed is true.', handler='land_requests.commit', cli_only=True),
    Op('land.resolve', WRITE, dict(LAND, outcome='text', proof='text'), 'Record a definitive landing outcome.',
       handler='land_requests.resolve', cli_only=True),
    Op('land.status', READ, {'request_id': 'text'}, 'Read a landing request.', handler='land_requests.status', cli_only=True),
    Op('chat.mcp', WRITE, {'topic': 'topic', 'names': 'text?'},
       'Show or set chat MCP server names as a JSON array; this overrides the tag defaults. names=null inherits them. Names must exist in ~/.claude.json. Local CLI only.',
       handler='chat_mcp.op_chat_mcp', cli_only=True),
    Op('tag.mcp', WRITE, {'tag': 'str', 'names': 'text?'},
       'Show or set default MCP server names for chats with this tag as a JSON array. Local CLI only.',
       handler='chat_mcp.op_tag_mcp', cli_only=True),
    Op('chat.tags', WRITE, {'topic': 'topic', 'tags': 'tag_list?'},
       'Show or replace the ordered chat tags. Use tags=dev_agent,project_torii to set or tags= to clear. Local CLI only.',
       handler='policy.op_chat_tags', cli_only=True),
    Op('keep.save', WRITE, {'path': 'image', 'reason': 'text', 'to': 'image?', 'large': 'bool?', 'task': 'int?'},
       'Save one file for a reason. Supply task as the global job id unless the chat has one open job.', handler='records_keep.op_keep_save'),
    Op('keep.destination', WRITE, {'to': 'image?'}, 'Show or set the owner\'s destination for this chat.', handler='records_keep.op_keep_destination'),
    Op('keep.drop', WRITE, {'id': 'text'}, 'Drop a queued keep entry.', handler='records_keep.op_keep_drop'),
    Op('trash.move', WRITE, {'path': 'text'},
       'Move an absolute path to Trash.',
       handler='trash_move.op_move'),
    Op('setup.topics_check', WRITE, {}, 'Check whether group Topics are on.', handler='setup_flow.op_setup_topics_check'),
    Op('setup.claude', WRITE, {}, 'Sign in to a dedicated Claude profile.', handler='setup_flow.op_setup_claude'),
    Op('setup.chatgpt', WRITE, {}, 'Sign in to ChatGPT.', handler='setup_flow.op_setup_chatgpt'),
    Op('events.post', WRITE, {'topic': 'topic', 'text': 'text'},
       "Message another chat's coordinator. Coordinators use the events_post MCP tool, which Torii signs with "
       "the chat's name; when event_notes is on, the owner sees a 🤖 note. Torii workers, lanes and scripts omit --from: "
       "delivery is silent. Programs outside Torii put --from with their own name right after call. Local CLI only.",
       handler='control_api.op_events_post'),
    Op('events.notes', WRITE, {'enabled': 'bool'},
       'Turn Telegram 🤖 event preview notes on or off. Off by default. events.post still delivers silently to the target coordinator.',
       handler='controls.op_events_notes'),
    Op('delegation.acks', WRITE, {'enabled': 'bool'},
       'Turn brief replies when the coordinator delegates work on or off. On by default. Explicit reports still arrive.',
       handler='controls.op_delegation_acks'),
    Op('telegram.send', WRITE, {'topic': 'topic', 'text': 'text', 'reply_to': 'int?', 'task': 'int?',
                                'buttons': 'buttons?', 'image': 'image?', 'as_document': 'bool?', 'images': 'media?', 'quote': 'text?'},
       'Report with task=global job ID or chat job number; global ID wins on collision. reply_to overrides task and takes the message=N number from a message tag in the same channel. '
       'as_document=true sends image as a file with its original bytes and name.',
       handler='control_api.op_telegram_send'),
    Op('outbox.resolve', WRITE, {'outbox': 'int', 'ids': 'str?', 'retry': 'bool?'},
       'Settle an album held because Telegram may show it. Check the topic first. ids is the JSON list of its Telegram '
       'message IDs in order; retry=true allows one new send.',
       handler='albums.op_outbox_resolve', cli_only=True),
    Op('tasks.create', WRITE, {'title': 'str', 'message': 'int?', 'item': 'int?', 'topic': 'topic?', 'cross_topic': 'bool?',
                               'notes': 'text?', 'secrets': 'secret_names?', 'finish': 'finish?', 'parent': 'int?', 'blocked_by': 'int?'},
       'Create a job from message=N, or promote open item=N to a job of its own job. A different chat needs cross_topic=true. secrets lists NAME or ENV_NAME=VAULT_NAME. finish chooses merged, live, answered or delivered. parent is the global job ID.',
       handler='control_api.op_tasks_create'),
    Op('tasks.update', WRITE, {'task': 'int', 'title': 'str?', 'status': 'status?',
                               'notes': 'text?', 'note': 'text?', 'secrets': 'secret_names?', 'stage': 'stage?', 'pr': 'str?', 'finish': 'finish?',
                               'delivered': 'text?', 'decisions': 'decisions?', 'open': 'open_items?'},
       'Update a job. Empty secrets clears names. note appends one line to notes. stage stamps progress. '
       'finish can change while open. Close as done with delivered (outcome and proof, 4,000 chars), '
       'decisions ({decision, why}) and open (remaining items). Use [] if empty. '
       'To drop, send note.', handler='control_api.op_tasks_update'),
    Op('tasks.note', WRITE, {'task': 'int', 'text': 'text'},
       'Add one silent note to a job journal: a fact, a PR, a proof path. No message goes out. '
       'At most 2,000 characters; put longer text in results/ and note the path.', handler='control_api.op_tasks_note'),
    Op('tasks.link', WRITE, {'task': 'int', 'kind': 'str', 'to': 'int', 'remove': 'bool?'},
       'Link jobs or remove a link.', handler='control_api.op_tasks_link'),
    Op('open.list', READ, {'topic': 'topic?'},
       "List the open items of this chat's closed jobs: item, job, age and text. Promote one with tasks.create item=N, "
       'or dismiss it with open.dismiss.', handler='records_journal.op_open_list'),
    Op('open.dismiss', WRITE, {'item': 'int', 'why': 'text'},
       'Dismiss one open item with the reason.', handler='records_journal.op_open_dismiss'),
    Op('tasks.get', READ, {'task': 'int', 'topic': 'topic?', 'full': 'bool?'},
       'Read one job and its rounds. Preview recent complete note lines and up to 30 journal entries. '
       'Each preview has an 8 KiB limit and they share 14 KiB. Use full=true for all notes and the last 30 entries in full. '
       'Labels use N.k after round 0. A channel filter refuses jobs from another channel.',
       handler='control_api.op_tasks_get'),
    Op('decisions.search', READ, {'query': 'str?', 'topic': 'topic?', 'project': 'str?'},
       'Search the decisions recorded at job closes, newest first, 30 lines: decision, why, job and date. '
       'All chats unless topic is given. query matches each word in the decision, the reason or the job title.', handler='records_journal.op_decisions_search'),
    Op('tasks.list', READ, {'topic': 'topic?', 'status': 'job_status?'},
       'List jobs with their rounds. Labels use N.k after round 0. A channel filter returns only jobs from that channel.', handler='control_api.op_tasks_list'),
    Op('tasks.wait', WRITE, {'task': 'int?', 'topic': 'topic?', 'kind': 'wait_kind', 'ask': 'text',
                            'job': 'int?', 'on': 'str?', 'at': 'str?', 'every': 'str?', 'key': 'str?', 'buttons': 'buttons?',
                            'force_reply': 'bool?', 'pr': 'str?', 'until': 'str?', 'commit': 'str?', 'signal': 'str?', 'next': 'wait_next?',
                            'watch': 'bool?', 'poll': 'poll?'},
       'Arm a wait. owner is silent (ask in reply); buttons/poll posts ask. PR: URL, checks|merged. Torii: commit. at: tz. Chat: topic, no task. key joins; watch: done. Workers: own job, no owner. every: repeat a chat-level time wait, such as 1h or 1d (5 min to 30 days); pending.cancel ends the series.',
       handler='waits.op_tasks_wait'),
    Op('pending.list', READ, {'topic': 'topic?', 'owner': 'bool?'},
       'List armed waits. owner=true shows owner decisions and held copies. Omit topic to show every chat.',
       handler='waits.op_pending_list'),
    Op('pending.fire', WRITE, {'wait': 'int', 'message': 'int', 'choice': 'str?'},
       'Resolve a wait using an owner message or firing callback and open its next round. An owner wait needs an owner '
       'message from its chat sent after its ask card, or after the wait if it has no buttons. choice must be one of the wait buttons. Not for workers.', handler='waits.op_pending_fire'),
    Op('pending.cancel', WRITE, {'wait': 'int', 'reason': 'text'},
       'Cancel an armed wait with a reason.', handler='waits.op_pending_cancel'),
    Op('pending.signal', WRITE, {'name': 'str'},
       'Fire armed waits for a named signal. Local CLI only.', handler='waits.op_pending_signal', cli_only=True),
    Op('tasks.stale', READ, {'hours': 'int?'},
       'List open jobs with no active worker and no job or worker change for hours (default 6).',
       handler='control_api.op_tasks_stale'),
    Op('worktree.create', WRITE, {'task': 'int', 'base': 'str?'},
       'Create or return a job worktree; base selects a remote branch.',
       handler='control_api.op_worktree_create'),
    Op('workers.spawn', WRITE, {'task': 'int', 'provider': 'worker_provider?', 'kind': 'route_kind', 'prompt': 'brief',
                                'model': 'model?', 'goal': 'text?', 'effort': 'effort?', 'work': 'work?', 'message': 'int?',
                                'reason': 'text?'},
       'Queue a job worker. kind is required. judgment and design need reason, the policy trigger. An explicit '
       'provider or model needs a same-chat owner request cited with message=N or a chat pin from a chat-scoped '
       'routes.<kind> loadout swap. work=dev writes code. An exact repeat returns the active worker.',
       handler='control_api.op_workers_spawn'),
    Op('workers.steer', WRITE, {'worker': 'int', 'prompt': 'brief'}, 'Steer a worker.',
       transport=SERVICE),
    Op('workers.stop', WRITE, {'worker': 'int'}, 'Stop a worker.', transport=SERVICE),
    Op('workers.list', READ, {'task': 'int?', 'status': 'str?', 'limit': 'int?', 'before': 'int?'},
       'List service workers with their job rounds, newest first, as a page of summaries. Pass next_before as before for the next page.',
       handler='control_api.op_workers_list'),
    Op('workers.get', READ, {'worker': 'int'}, 'Read one service worker with its job round, full prompt and result.',
       handler='control_api.op_workers_get'),
    Op('workers.goal', WRITE, {'worker': 'int', 'condition': 'text'},
       'Set or clear a worker goal.', transport=SERVICE),
    Op('service.restart', WRITE, {'reason': 'text'}, 'Request service restart after outbox delivery.',
       transport=SERVICE),
    Op('cleanup.cow_worktrees', WRITE, {'enabled': 'bool'},
       'Clone new job trees from a base checkout on the copy-on-write root at <state>/cow-worktrees. '
       'Linux only. Off by default. Local CLI only.', handler='controls.op_cleanup_cow_worktrees', cli_only=True),
    Op('records.sync', WRITE, {'enabled': 'bool', 'remote': 'text?', 'install': 'str?'},
       'Push the local records Git history to branch install/<install> of a private remote with a provider '
       '(GitHub). install is required with remote and fixed after the first push. Push needs gitleaks. '
       'Local commits are always on. Push is off by default. Local CLI only.',
       handler='controls.op_records_sync', cli_only=True),
    Op('cleanup.sessions', WRITE, {'enabled': 'bool'},
        'Delete finished native sessions 14 days after their job closes, daily. Off by default. Local CLI only.',
        handler='controls.op_cleanup_sessions', cli_only=True),
    Op('service.updates', WRITE, {'enabled': 'bool'}, 'Enable Telegram updates. Off by default.',
       handler='controls.op_service_updates'),
    Op('service.update_freeze', WRITE, {'enabled': 'bool', 'url': 'str?', 'repo': 'str?', 'secret': 'str?'},
       'Configure signed updater status. secret is a vault name. Off by default.',
       handler='update_freeze.op_setup'),
    Op('settings.show', READ, {'topic': 'topic?'}, 'Show channel settings.',
       handler='controls.op_settings_show'),
    Op('health.show', READ, {}, 'Show running workers, host pressure, and cached subscription availability.',
       handler='health.op_health_show'),
    Op('health.pstack', READ, {}, 'Check the pinned pstack version for every registered Claude and Codex account.',
       handler='health.op_pstack', cli_only=True),
    Op('settings.get', READ, {}, 'Read owner settings.', handler='controls.op_settings_get'),
    Op('topics.list', READ, {}, 'List linked channels.', handler='controls.op_topics_list'),
    Op('topic.show', READ, {'topic': 'topic?'}, 'Show one channel.', handler='controls.op_topic_show'),
    Op('projects.list', READ, {}, 'List projects.', handler='onboarding.op_projects_list'),
    Op('accounts.list', READ, {}, 'List local accounts.', handler='controls.op_accounts_list'),
    Op('account.show', READ, {'alias': 'alias'}, 'Show one account.', handler='controls.op_account_show'),
    Op('account.current', READ, {}, 'Show the next automatically selected account.', handler='controls.op_account_current'),
    Op('policy.show', READ, {'topic': 'topic?'},
       "Show the rules a chat agent gets and the byte count of each layer. Without topic, show the home chat's.",
       handler='controls.op_policy_show'),
    Op('topic.setup_new', WRITE, {'topic': 'topic?', 'name': 'str'}, 'Create a project and link this channel.',
       handler='onboarding.op_setup_new'),
    Op('topic.setup_use', WRITE, {'topic': 'topic?', 'project': 'project'}, 'Link this channel to an existing project.',
       handler='onboarding.op_setup_use'),
    Op('topic.setup_cancel', WRITE, {'topic': 'topic?'}, 'Cancel setup.',
       handler='onboarding.op_setup_cancel'),
    Op('topic.bind', WRITE, {'topic': 'topic', 'cwd': 'path', 'name': 'str',
                             'provider': 'provider?', 'session': 'str?', 'enable': 'bool?',
                             'source_pid': 'int?'}, 'Link a channel.', handler='controls.op_topic_bind'),
    Op('topic.home', WRITE, {'topic': 'topic', 'clear': 'bool?'}, 'Set or clear the linked home channel.',
       handler='controls.op_topic_home'),
    Op('topic.folder', WRITE, {'topic': 'topic?', 'project': 'project'}, 'Change project folder.',
       handler='controls.op_topic_folder'),
    Op('topic.rename', WRITE, {'topic': 'topic?', 'name': 'str'}, 'Rename a Telegram topic and its channel label.',
       handler='controls.op_topic_rename'),
    Op('topic.enable', WRITE, {'topic': 'topic?'}, 'Enable a channel.', handler='controls.op_topic_enable'),
    Op('topic.disable', WRITE, {'topic': 'topic?'}, 'Disable a channel.', handler='controls.op_topic_disable'),
    Op('chat.new', WRITE, {'topic': 'topic?'}, 'Start a new native conversation in a chat after its active turns and '
       'native background tasks finish. Earlier transcripts stay on disk. The pick stays.', handler='controls.op_chat_new'),
    Op('topic.create', WRITE, {'name': 'str', 'cwd': 'path?', 'message': 'int?',
                              'provider': 'parent_provider?', 'model': 'model?', 'effort': 'effort?', 'rules': 'text?'},
       'Create a chat and link its project. Pick provider=claude, codex or opencode; all but OpenCode accept model and effort, OpenCode uses its account model. Pass message=N for the owner request. Optional rules sets the chat rules.',
       transport=SERVICE),
    Op('topic.close', WRITE, {'topic': 'topic', 'message': 'int?', 'folder': 'close_folder?'},
       'Close a chat and delete its Telegram topic and messages. Pass message=N for the owner request. folder=trash or keep confirms the folder action; otherwise Torii asks for confirmation. The CLI also requires message for folder actions.',
       transport=SERVICE),
    Op('delegation.codex', WRITE, {'enabled': 'bool'}, 'Set Codex delegation.',
       handler='controls.op_delegation_codex'),
    Op('delegation.opencode', WRITE, {'enabled': 'bool'}, 'Set OpenCode delegation. Off by default.',
       handler='controls.op_delegation_opencode'),
    Op('delegation.antigravity', WRITE, {'enabled': 'bool'},
       'Set Antigravity workers. Off by default.',
       handler='antigravity_accounts.op_delegation'),
    Op('routing.show', READ, {}, 'Show the route list of each work kind.', handler='routing.op_show'),
    Op('routing.set', WRITE, {'kind': 'str', 'order': 'text?'},
       'Set the route list of one kind, or kind=all for every text kind, as comma-separated provider/model@effort '
       'entries; end with stop for no fallback. Omit order for the default. Local CLI only.',
       handler='routing.op_set', cli_only=True),
    Op('antigravity.account', WRITE, {'alias': 'alias', 'label': 'str?'},
       'Register an Antigravity profile folder that is signed in with the official CLI. Local CLI only.',
       handler='antigravity_accounts.op_account', cli_only=True),
    Op('antigravity.use', WRITE, {'alias': 'alias'}, 'Select an Antigravity account for new work.',
       handler='antigravity_accounts.op_use'),
    Op('antigravity.signin', WRITE, {'topic': 'topic?', 'alias': 'alias?'},
       'Start an Antigravity sign-in. Torii posts the link; the owner opens it on any device.',
       handler='antigravity_signin.op_signin'),
    Op('opencode.binary', WRITE, {'path': 'str'}, 'Set the pinned OpenCode binary path.',
       handler='opencode_accounts.op_binary'),
    Op('opencode.account', WRITE, {'alias': 'alias', 'base_url': 'str?', 'model': 'str', 'small_model': 'str?',
                                   'context': 'int?', 'output': 'int?', 'price_in': 'number?',
                                   'price_cached': 'number?', 'price_out': 'number?', 'provider': 'str?'},
       'Create an OpenCode host or one provider=opencode-go account. The owner writes its key locally.',
       handler='opencode_accounts.op_account'),
    Op('opencode.use', WRITE, {'alias': 'alias'}, 'Select an OpenCode account for new work.',
       handler='opencode_accounts.op_use'),
    Op('model.worker', WRITE, {'model': 'model?'}, 'Set worker model.', handler='controls.op_model_worker'),
    Op('model.codex', WRITE, {'model': 'model?'}, 'Set Codex model.', handler='controls.op_model_codex'),
    Op('model.coordinator', WRITE, {'model': 'model?'}, 'Set coordinator model for the next coordinator launch.',
       handler='controls.op_model_coordinator'),
    Op('model.parent', WRITE, {'provider': 'parent_provider?', 'model': 'model?', 'topic': 'topic?',
                              'effort': 'effort?', 'message': 'int?'},
       'Pick or clear chat agents. MCP requires topic and owner message=N. Any agent runs any chat or home: claude, codex or opencode; OpenCode uses its account model. Omit all to clear. A chat moves to the next agent while its own is out. Changes wait for active work. Workers are unchanged.',
       handler='controls.op_model_parent'),
    Op('effort.parent', WRITE, {'provider': 'provider', 'effort': 'effort?'},
       'Set parent thinking for claude or codex: low, medium, high, xhigh, max, or persistent (Codex gpt-6.3-astra only). '
       'Omit effort to restore medium. Applies at the next parent launch; '
       'a changed launch fingerprint resumes the same native session after active work settles.',
       handler='controls.op_effort_parent'),
    Op('policy.chat', WRITE, {'message': 'int?', 'topic': 'topic', 'append': 'text?'},
       'Append a chat rule with append and owner message=N. The next message loads it.',
       handler='controls.op_policy_chat'),
    Op('policy.set', WRITE, {'text': 'text'}, 'Replace the personal rules in personal.md.',
       handler='controls.op_policy_set'),
    Op('projects.root', WRITE, {'path': 'path'}, 'Set project parent folder.',
       handler='onboarding.op_projects_root'),
    Op('account.add', WRITE, {'topic': 'topic?', 'provider': 'account_provider?', 'alias': 'alias?'},
       'Start Claude sign-in for a new account. The card is posted in the topic and the owner pastes the code there '
       'as one message. Or start a Codex '
       'device-code sign-in with provider codex. Pass alias to sign in again to a registered signed-out account; '
       'its registry determines the provider.',
       handler='signin.op_account_add'),
    Op('account.remove', WRITE, {'alias': 'alias'},
       'Remove an account and clear its picks unless a worker or OpenCode parent uses it. Torii keeps Claude and Codex '
       'folders out of discovery and moves Antigravity and OpenCode profile folders to the Trash.',
       handler='account_removal.op_account_remove'),
    Op('account.signin_cancel', WRITE, {}, 'Cancel the open account sign-in.',
       handler='signin.op_account_signin_cancel'),
    Op('account.enable', WRITE, {'alias': 'alias'}, 'Enable an account.',
       handler='controls.op_account_enable'),
    Op('account.disable', WRITE, {'alias': 'alias'}, 'Disable an account.',
       handler='controls.op_account_disable'),
    Op('account.reset', WRITE, {'alias': 'alias'}, 'Reset account quota cache.',
       handler='controls.op_account_reset'),
    Op('account.codex_reset', WRITE, {'alias': 'alias'}, 'Redeem one banked reset for a named Codex account. '
       'Torii refuses unless it is limited, ordinary usage is refused, or a resettable meter is at least 99% used.',
       handler='controls.op_account_codex_reset'),
    Op('account.redeem', WRITE, {'message': 'int?'}, 'Redeem one banked reset on the active Codex account. '
       'Over MCP, message=N for the owner message that asked is required. '
       'Torii refuses unless that account is limited or at least 99% used on a resettable Codex meter.', handler='controls.op_account_redeem'),
    Op('accounts.codex_auto_redeem', WRITE, {'accounts': 'text?'},
       'Show or set the Codex accounts, as a JSON list of emails or aliases, on which Torii redeems one banked reset '
       'when the account reaches its usage limit. At most one try an hour per account. Local CLI only.',
       handler='controls.op_accounts_codex_auto_redeem', cli_only=True),
    Op('account.use', WRITE, {'alias': 'alias', 'topic': 'topic?', 'models': 'model_group?', 'message': 'int?'},
       'Use a signed-in enabled account the owner picked. MCP requires owner message=N. Claude checks usage first and moves chats after work settles. Codex sets the account for new and resumed work. Pass the originating topic for a Claude fresh-check reply.',
       handler='controls.op_account_use'),
    Op('accounts.claude_auto', WRITE, {'models': 'model_group?', 'message': 'int?'}, 'Clear the owner Claude pick. '
       'Over MCP, message=N for the owner message that asked is required. '
       'Select by soonest weekly reset; eligible running chats stay put. models=fable or models=other clears one group only.', handler='controls.op_accounts_claude_auto'),
    Op('accounts.codex_auto', WRITE, {'enabled': 'bool'}, 'Turn automatic Codex account switching on or off.',
       handler='controls.op_accounts_codex_auto'),
    Op('accounts.reset_prime', WRITE, {'enabled': 'bool'}, 'Turn reset priming on or off: one short throwaway '
       'message starts the weekly clock of an idle Claude or ChatGPT account right after its window resets.',
       handler='controls.op_accounts_reset_prime'),
    Op('secret.ask', WRITE, {'topic': 'topic', 'name': 'secret_name', 'reason': 'str', 'consumer': 'str',
                             'task': 'int?', 'confirm': 'bool?'},
       'Post an Envelope card that asks the owner for a credential by name. Declare a matching stored name with '
       'tasks.update secrets=ENV_NAME=VAULT_NAME. For a different value, confirm=true bypasses a near match. '
       'An exact match still requires secret.rotate to replace the value.',
       handler='envelopes.op_secret_ask'),
    Op('secret.list', READ, {'name': 'secret_name?'},
       'List secret names with state, length, fingerprint, consumer, and last use. Never values.',
       handler='envelopes.op_secret_list'),
    Op('secret.rotate', WRITE, {'name': 'secret_name', 'topic': 'topic?'},
       'Ask again for a secret with its previous reason and consumer.', handler='envelopes.op_secret_rotate'),
    Op('secret.revoke', WRITE, {'name': 'secret_name'}, 'Remove a secret from the vault and close its envelopes.',
       transport=SERVICE),
    Op('secret.rename', WRITE, {'name': 'secret_name', 'new_name': 'secret_name'},
       'Rename a saved key inside the service and preserve job environment names. Local CLI only.',
       transport=SERVICE, cli_only=True),
    Op('problems.list', READ, {'since': 'str?', 'area': 'str?', 'code': 'str?', 'limit': 'int?'},
       'List recorded problems, newest first. since is an ISO time; limit is 1 to 500, default 50.',
       handler='problems.op_problems_list'),
    Op('problems.summary', READ, {'since': 'str?'},
       'Count recorded problems by area and code since an ISO time, default the last 24 hours.',
       handler='problems.op_problems_summary'),
    Op('effort.worker', WRITE, {'provider': 'provider', 'effort': 'effort?'}, 'Set or clear the default worker effort for a provider. Local CLI only.', handler='loadout.op_effort_worker', cli_only=True),
    Op('loadout.show', READ, {'topic': 'topic?'}, 'Show effective model and effort defaults and active swaps for your own chat. Omit topic to use the calling chat.', handler='loadout.op_show'),
    Op('loadout.swap', WRITE, {'key': 'str', 'value': 'str', 'until': 'str', 'reason': 'text', 'message': 'int', 'topic': 'topic?'},
       'Set an owner-requested swap for your own topic. Only home may omit topic for all chats. key is a loadout path or routes.<kind>. value is at most 80 characters, with no controls. Supply message=N, reason and until as an ISO time with timezone or a duration such as 3d, at most 30 days.', handler='loadout.op_swap'),
    Op('loadout.unswap', WRITE, {'id': 'int'}, 'End an active swap for your own chat. Only home may end an all-chat swap.', handler='loadout.op_unswap'),
)

OPS += local_ops()

if not available('update_freeze'):
    OPS = tuple(op for op in OPS if op.id != 'service.update_freeze')

if not available('tree_maker'):
    OPS = tuple(op for op in OPS if op.id != 'cleanup.cow_worktrees')

if not available('trash_move'):
    OPS = tuple(op for op in OPS if op.id != 'trash.move')

BY_ID = {op.id: op for op in OPS}

TEXT_LIMIT = 16000
BRIEF_LIMIT = 50000
LIMITS = {'text': TEXT_LIMIT, 'brief': BRIEF_LIMIT}
def route_kinds():
    from .routing import KINDS
    return dict(KINDS)


def route_kinds_text():
    return ' '.join('%s: %s' % item for item in route_kinds().items())


WORKER_PROVIDERS = ('claude', 'codex', 'opencode', 'antigravity')

TYPES = ('str', 'text', 'brief', 'int', 'number', 'bool', 'path', 'image', 'topic', 'alias', 'model', 'provider', 'parent_provider', 'account_provider', 'worker_provider', 'route_kind', 'effort', 'work', 'project', 'status', 'stage',
         'buttons', 'secret_name', 'secret_names', 'close_folder', 'finish', 'job_status', 'wait_kind', 'wait_next', 'model_group', 'tag_list',
         'decisions', 'open_items', 'media', 'poll')


ITEM_LIMIT = 20
ITEM_TEXT_LIMIT = 1000
CLOSE_FORM = ('tasks.update task=N status=done delivered=\'what was delivered, with the PR, commit or proof paths\' '
              'decisions=\'[{"decision": "...", "why": "..."}]\' open=\'["..."]\'. Use decisions=none and open=none '
              'when there are none. Each list has at most 20 items; each text is one line of at most 1,000 characters. '
              'Put longer text in results/ and name the path.')


def close_list(kind, value):
    """A decision list ({decision, why} items) or an open-item list (texts), from JSON, a list, or none."""
    form = ('a list of {"decision": ..., "why": ...} items, [] or none' if kind == 'decisions'
            else 'a list of one-line texts, [] or none')
    if isinstance(value, str):
        if value.strip().casefold() in ('none', ''):
            return [], None
        try:
            value = json.loads(value)
        except ValueError:
            return None, form
    if not isinstance(value, list) or len(value) > ITEM_LIMIT:
        return None, form + ' (at most %d items)' % ITEM_LIMIT
    def line(text):
        return isinstance(text, str) and text.strip() and '\n' not in text.strip() and len(text.strip()) <= ITEM_TEXT_LIMIT
    if kind == 'open_items':
        return ([text.strip() for text in value], None) if all(map(line, value)) else (
            None, form + '; each text one line of at most %d characters' % ITEM_TEXT_LIMIT)
    if not all(isinstance(item, dict) and set(item) == {'decision', 'why'} and line(item['decision']) and line(item['why'])
               for item in value):
        return None, form + '; each item needs both decision and why, one line of at most %d characters each' % ITEM_TEXT_LIMIT
    return [{'decision': item['decision'].strip(), 'why': item['why'].strip()} for item in value], None


def find(op_id):
    return BY_ID.get(op_id) if isinstance(op_id, str) else None


def resolve_topic(store, value):
    if not isinstance(value, str) or not value:
        return None
    return value if store.topic(value) else None


def _coerce(store, kind, value):
    """Return (value, error). Ranges and existence beyond the type belong to handlers."""
    from .controls import _ALIAS, _MODEL
    if kind == 'wait_next':
        try:
            value = json.loads(value) if isinstance(value, str) and len(value) <= 1000 else value
        except ValueError:
            return None, 'a follow-up trigger object'
        return (value, None) if isinstance(value, dict) else (None, 'a follow-up trigger object')
    if kind in ('decisions', 'open_items'):
        return close_list(kind, value)
    if kind == 'media':
        return albums.parse(value)
    if kind == 'poll':
        from .polls import parse
        return parse(value)
    if kind == 'secret_names':
        from .envelopes import parse_declarations
        try:
            return parse_declarations(value), None
        except ValueError:
            return None, ('secret names such as GITHUB_TOKEN or GH_TOKEN=GITHUB_TOKEN_ORG, separated by commas; '
                          'runtime-control and Codex-stripped names are refused')
    if kind == 'int':
        if type(value) is int:
            return value, None
        if isinstance(value, str) and value.lstrip('-').isascii() and value.lstrip('-').isdigit() and len(value) <= 19:
            return int(value), None
        return None, 'whole number'
    if kind == 'number':
        try:
            number = float(value) if isinstance(value, str) else value
            if type(number) in (int, float) and math.isfinite(number):
                return number, None
        except (ValueError, OverflowError):
            pass
        return None, 'a finite number'
    if kind == 'bool':
        if type(value) is bool:
            return value, None
        if isinstance(value, str) and value.casefold() in ('true', 'false', 'on', 'off', '1', '0', 'yes', 'no'):
            return value.casefold() in ('true', 'on', '1', 'yes'), None
        return None, 'true or false'
    if not isinstance(value, str):
        return None, 'text'
    if kind == 'tag_list':
        from .policy import valid_tags
        names = [name.strip() for name in value.split(',')] if value.strip() else []
        if len(value) <= 4000 and valid_tags(names):
            return names, None
        return None, 'distinct comma-separated tags of 1 to 64 lowercase letters, digits, underscores or hyphens, starting with a letter or digit'
    if kind == 'secret_name':
        from .envelopes import valid_name
        return (value, None) if valid_name(value) else (None, 'a secret name such as GITHUB_TOKEN (not reserved)')
    if kind in LIMITS:
        limit = LIMITS[kind]
        if not value.strip():
            return None, 'text of 1 to %d characters' % limit
        if len(value) > limit:
            return None, 'text of at most %d characters (this one has %d)' % (limit, len(value))
        return value, None
    if kind == 'image':
        return (value, None) if value else (None, 'an absolute image path')
    if kind == 'str':
        value = value.strip()
        return (value, None) if 0 < len(value) <= 200 else (None, 'text of 1 to 200 characters')
    if kind == 'alias':
        return (value, None) if _ALIAS.fullmatch(value) else (None, 'an account name')
    if kind == 'model':
        return (value, None) if _MODEL.fullmatch(value) else (None, 'a model id')
    if kind == 'parent_provider':
        if value == 'antigravity':
            return value, None
        return (value, None) if value in ('claude', 'codex', 'opencode') else (None, 'claude, codex or opencode')
    if kind == 'provider':
        return (value, None) if value in ('claude', 'codex') else (None, 'claude or codex')
    if kind == 'account_provider':
        if value == 'antigravity':
            return value, None
        return (value, None) if value in ('claude', 'codex') else (None, 'claude or codex')
    if kind == 'route_kind':
        kinds = route_kinds()
        return (value, None) if value in kinds else (None, ', '.join(kinds) or 'a provider instead')
    if kind == 'worker_provider':
        return (value, None) if value in WORKER_PROVIDERS else (None, ', '.join(WORKER_PROVIDERS[:-1]) + ' or ' + WORKER_PROVIDERS[-1])
    if kind == 'work':
        return (value, None) if value in ('dev', 'research') else (None, 'dev or research')
    if kind == 'effort':
        return (value, None) if value in EFFORTS else (None, 'low, medium, high, xhigh, max, or persistent')
    if kind == 'close_folder':
        return (value, None) if value in ('trash', 'keep') else (None, 'trash or keep')
    if kind == 'model_group':
        return (value, None) if value in ('fable', 'other') else (None, 'fable or other')
    if kind == 'status':
        return (value, None) if value in ('open', 'done', 'dropped') else (None, 'open, done, or dropped')
    if kind == 'job_status':
        statuses = ('open', 'interrupted', 'waiting', 'done', 'dropped')
        return (value, None) if value in statuses else (None, ', '.join(statuses))
    if kind == 'wait_kind':
        return (value, None) if value in WAIT_KINDS else (None, ', '.join(WAIT_KINDS))
    if kind == 'stage':
        return (value, None) if value in STAGES else (None, 'ready, reviewed, ci, merged, or live')
    if kind == 'finish':
        return (value, None) if value in FINISHES else (None, 'merged, live, answered, or delivered')
    if kind == 'project':
        return (value.strip(), None) if value.strip() else (None, 'a project name or absolute path')
    if kind == 'path':
        try:
            candidate = Path(value).expanduser()
        except (OSError, ValueError, RuntimeError):
            return None, 'an absolute path to an existing folder'
        if not candidate.is_absolute() or not candidate.is_dir():
            return None, 'an absolute path to an existing folder'
        return str(candidate.resolve()), None
    if kind == 'topic':
        resolved = resolve_topic(store, value)
        return (resolved, None) if resolved else (None, 'a known channel ID')
    return None, 'a supported value'


def validate(store, op, params, ctx):
    """Return (clean, error). Missing or invalid values never reach a handler."""
    if not isinstance(params, dict):
        return None, 'Send parameters as name and value pairs.'
    clean = {}
    for name, value in params.items():
        if op.id == 'tasks.update' and name == 'summary':
            return None, 'A close takes delivered=, decisions= and open= in place of summary=: ' + CLOSE_FORM
        if name not in op.params:
            return None, '%s does not take a parameter named %s.' % (op.id, name)
        if value is None:
            continue
        kind = 'text' if op.id == 'land.commit' and name == 'holder' else op.params[name].rstrip('?')
        coerced, problem = buttons_parse(value, op.id) if kind == 'buttons' else _coerce(store, kind, value)
        if problem:
            return None, 'Send %s for %s.' % (problem, name)
        clean[name] = coerced
    if (op.id not in ('model.parent', 'policy.chat', 'pending.list', 'loadout.swap', 'loadout.show', 'decisions.search') and not (op.id == 'tasks.wait' and 'task' in clean)
            and 'topic' in op.params and 'topic' not in clean and ctx.topic):
        resolved = resolve_topic(store, ctx.topic)
        if resolved:
            clean['topic'] = resolved
    for name, kind in op.params.items():
        if not kind.endswith('?') and name not in clean:
            return None, '%s needs %s.' % (op.id, name)
    if (op.id == 'topic.create' or op.id == 'model.parent' and 'topic' in clean) and 'provider' not in clean:
        if 'model' in clean or 'effort' in clean:
            return None, 'Supply provider with model or effort, or supply topic alone to clear the chat pick.'
    if op.id in ('model.parent', 'topic.create') and clean.get('provider') == 'opencode':
        from . import opencode_accounts
        if 'effort' in clean:
            return None, 'OpenCode chat agents have no thinking setting.'
        account = opencode_accounts.accounts(store).get(opencode_accounts.active(store)) or {}
        if 'model' in clean and account and clean['model'] != account.get('model'):
            return None, 'The OpenCode model comes from the account that opencode.use selects: %s.' % account.get('model')
    if op.id in ('model.parent', 'topic.create') and clean.get('provider') == 'antigravity' and 'model' in clean:
        from .antigravity_accounts import model_refusal
        refusal = model_refusal(store, clean['model'])
        if refusal:
            return None, refusal
    if op.id in ('model.parent', 'topic.create') and clean.get('provider') in ('claude', 'codex') and 'model' in clean:
        claude_model = clean['model'].startswith('claude-') or clean['model'] in ('opus', 'sonnet', 'haiku', 'fable')
        if clean['provider'] == 'claude' and not claude_model:
            return None, 'Send a Claude model with provider=claude, for example claude-opus-5-5.'
        if clean['provider'] == 'codex' and claude_model:
            return None, 'Send a ChatGPT model with provider=codex, for example gpt-6.3-astra.'
    if op.id in ('model.parent', 'topic.create') and clean.get('provider') and 'effort' in clean:
        provider, model = clean['provider'], clean.get('model')
        if model is None and provider in PERSISTENT_MODELS:
            from . import loadout
            base = {'coordinators.' + provider + '.model': default_model(store, provider)}
            model = loadout.effective(store, clean.get('topic'), base=base)[0]['coordinators'][provider]['model']
        if (problem := effort_refusal(provider, model, clean['effort'])):
            return None, problem
    if op.id == 'account.add' and clean.get('alias') in (store.get('opencode_accounts', {}) or {}):
        return None, 'That alias belongs to an OpenCode account. OpenCode keys are configured locally.'
    return clean, None


def _handler(op):
    module, _, function = op.handler.partition('.')
    return getattr(importlib.import_module('.' + module, __package__), function)


def call(store, op, params=None, topic=None, source='cli', message=None, from_name=None, source_worker=None,
         caller=None, turn=None):
    """Run one owner operation and return its result synchronously. An MCP call carries the parent `turn` its
    server captured as the call arrived."""
    return _call(store, op, params, topic, source, message, from_name, source_worker=source_worker, caller=caller,
                 turn=turn)


def _call(store, op, params, topic, source, message, from_name, source_worker=None, caller=None, turn=None):
    ctx = Context(source, resolve_topic(store, topic), message, from_name if source == 'cli' else None,
                  source_worker if source == 'cli' else None, caller if source == 'mcp' else None,
                  turn if source == 'mcp' else None)
    params = {} if params is None else params
    found = find(op)
    op_id = op if isinstance(op, str) else str(op)
    if from_name is not None and source != 'cli':
        return _record(ctx, op_id, Result(False, 'Only the local CLI can set a program name.', state='refused'))
    if topic and ctx.topic is None:
        return _record(ctx, op_id, Result(False, 'Unknown channel: %s. Use topics.list.' % topic, state='refused'))
    if found is None:
        return _record(ctx, op_id, Result(False, 'Unknown operation: ' + op_id + '. Use ctl list.', state='refused'))
    if found.cli_only and source != 'cli':
        return _record(ctx, op_id, Result(False, op_id + ' is available only from the local CLI.', state='refused'))
    if op_id == 'cleanup.sessions' and (not isinstance(params, dict) or type(params.get('enabled')) is not bool):
        return _record(ctx, op_id, Result(False, 'Native session cleanup needs enabled=true or enabled=false.', state='refused'))
    clean, problem = validate(store, found, params, ctx)
    if problem:
        return _record(ctx, op_id, Result(False, problem, state='refused'))
    if ctx.caller is not None and found.kind == WRITE and _foreign(store, op_id, clean, ctx.caller):
        return _record(ctx, op_id, Result(False, 'That job, wait or worker belongs to another chat. Use IDs from this '
                                          'chat. Create the job in your own chat from your event message.', state='refused'))
    if op_id == 'events.post' and source == 'mcp':
        origin = store.topic(ctx.topic) if ctx.topic else None
        if not origin or not origin['enabled'] or origin['chat'] != store.chat():
            return _record(ctx, op_id, Result(False, 'An enabled calling chat is required.', state='refused'))
        ctx = Context(ctx.source, ctx.topic, ctx.message, origin['name'] + ' coordinator', turn=ctx.turn)
    if source == 'mcp' and op_id in ('model.parent', 'policy.chat'):
        from .topics import _asking
        try:
            if 'topic' not in clean:
                raise Refused('The default for all chats is the owner\'s to set. Supply topic for one chat.')
            _asking(store, ctx, clean.get('message'))
            if store.topic(clean['topic'])['chat'] != store.chat():
                raise Refused('Choose a linked channel in the current Telegram group.')
        except Refused as refusal:
            return _record(ctx, op_id, Result(False, str(refusal), state='refused'))
    if found.transport == SERVICE:
        try:
            queued = clean if ctx.from_name is None else dict(clean, _from=ctx.from_name)
            result = _service_call(store, op_id, queued, ctx)
        except Refused as refusal:
            result = Result(False, str(refusal), state='refused')
        return _record(ctx, op_id, result)
    if clean.get('topic') and op_id not in ('topic.rename', 'loadout.swap', 'loadout.show') and (op_id != 'policy.chat' or source != 'mcp'):
        ctx = Context(ctx.source, clean['topic'], ctx.message, ctx.from_name, ctx.source_worker, ctx.caller, ctx.turn)
    try:
        outcome = _handler(found)(store, ctx, **clean)
    except Refused as refusal:
        return _record(ctx, op_id, Result(False, str(refusal), state='refused'))
    except Exception as error:
        from . import failures, problems
        problems.record(store, 'control', 'handler-failed', found.id + ': ' + failures.internal_detail(error), level=logging.ERROR, every=3600)
        return _record(ctx, op_id,
                       Result(False, found.id + ' could not finish.',
                              {'error': type(error).__name__}, state='failed'))
    result = outcome if isinstance(outcome, Result) else Result(True, str(outcome))
    return _record(ctx, op_id, result)


def _record(ctx, op_id, result):
    result.op = op_id
    logger.info('control op=%s state=%s ok=%s source=%s topic=%s',
                op_id, result.state, result.ok, ctx.source, ctx.topic)
    return result


OWNED = {'task': 'tasks', 'wait': 'waits', 'worker': 'workers'}


def _foreign(store, op_id, clean, caller):
    """Whether a job, wait or worker that an MCP write names belongs to a chat other than the caller.
    telegram.send resolves task inside its topic argument, so its task is not a global ID."""
    for name, table in OWNED.items():
        if name in clean and not (op_id == 'telegram.send' and name == 'task'):
            row = store.db.execute('SELECT topic FROM ' + table + ' WHERE id=?', (clean[name],)).fetchone()
            if row and row['topic'] != caller:
                return True
    return False


def _service_call(store, op, params, ctx=None):
    if op in ('topic.create', 'topic.close'):
        from .topics import queue
        return queue(store, ctx or Context(), op, params)
    if op.startswith('workers.'):
        worker = store.db.execute('SELECT id,provider,status,topic,task,session,fresh,host,iteration FROM workers WHERE id=?',
                                  (params['worker'],)).fetchone()
        if not worker:
            raise Refused('Unknown worker.')
        active = worker['status'] in ('queued', 'running', 'waiting_for_secret', 'waiting_for_quota')
        if op == 'workers.stop':
            if not active:
                raise Refused('Worker is not running. Status: %s.' % worker['status'])
            if ctx and ctx.source in ('mcp', 'cli'):
                params = dict(params, _actor='coordinator')
        if op == 'workers.steer':
            if worker['provider'] not in WORKER_PROVIDERS:
                raise Refused('Worker provider is not supported.')
            from .workers import can_resume_finished
            if (CAPS[worker['provider']].switched and not active
                    and store.get(worker['provider'] + '_enabled', False) is not True):
                raise Refused('%s workers are off.' % CAPS[worker['provider']].label)
            if worker['task'] is None or (not active and not can_resume_finished(store, worker)):
                raise Refused('Worker cannot receive input. Status: %s.' % worker['status'])
            params = dict(params, _topic=worker['topic'])
        if op == 'workers.goal':
            if CAPS.get(worker['provider']) is None or CAPS[worker['provider']].goals is None:
                raise Refused('Worker goals require Claude or Codex.')
            if not active:
                raise Refused('This worker cannot receive a goal.')
            condition = params['condition']
            if condition != 'clear' and not condition.strip():
                raise Refused('A goal condition is required.')
            store.db.execute('UPDATE workers SET goal=?,updated=? WHERE id=?',
                             (None if condition == 'clear' else condition, time.time(), worker['id']))
    if op == 'secret.rename':
        if store.get('pair_only'):
            raise Refused('The service runs in pair-only mode and does not open the vault. Start it normally, then rename.')
        for pending in store.service_requests_pending():
            values = json.loads(pending['params'])
            if (pending['op'] == op and values.get('name') == params['name']
                    and values.get('new_name') == params['new_name']):
                return Result(True, 'Saved key rename is queued for the service.',
                              {'request': pending['id']}, state='queued')
    if op == 'secret.revoke':
        from .envelopes import rename_reserved
        if rename_reserved(store, params['name']):
            raise Refused('A saved key rename is unfinished for this name. Run the same rename again first.')
        if store.get('pair_only'):
            raise Refused('The service runs in pair-only mode and does not open the vault. '
                          'Start it normally, then revoke.')
        if not store.db.execute('SELECT 1 FROM envelopes WHERE name=?', (params['name'],)).fetchone():
            raise Refused('No envelope was asked for ' + params['name'] + '.')
    if op == 'service.restart' and ctx is not None and ctx.source_worker is not None:
        raise Refused('Workers do not restart the service. Report the need; the coordinator restarts it.')
    if op == 'service.restart':
        from .updates import watch
        update = store.get('telegram_update_v1') or {}
        if update.get('phase') not in watch.TERMINAL and watch.watchdog_alive(update):
            raise Refused('An update is already in progress. It owns the next restart.')
        request = store.service_request(op, dict(params, reason=params['reason'].strip()))
        return Result(True, 'Restart requested after queued Telegram messages are sent.',
                      {'request': request}, state='queued')
    request = store.service_request(op, params)
    if op == 'workers.steer' and worker['provider'] == 'claude' and worker['status'] == 'running':
        return Result(True, "Steer queued; delivered at the worker's next input point.",
                      {'request': request}, state='queued')
    return Result(True, 'Queued for the running service.', {'request': request}, state='queued')


def _under(path, root):
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def resolve_image(store, image):
    try:
        supplied = Path(image)
        if not supplied.is_absolute():
            raise Refused('Image must be an absolute file path.')
        path = supplied.resolve(strict=True)
        if not path.is_file():
            raise Refused('Image must be a regular file.')
        if attachment_paths(store).protected(path):
            raise Refused('Image is a protected credential or launch file.')
        roots = [topic['cwd'] for topic in store.topics() if topic['cwd']]
        roots += [task['worktree'] for task in store.tasks_list() if task['worktree']]
        roots.append(store.directory)
        if not any(_under(path, Path(root).resolve()) for root in roots):
            raise Refused('Image must be under a linked project folder, job worktree, or service state directory.')
        size = path.stat().st_size
        documents = document_limit(store)
        if size > documents:
            raise Refused('Image is too large. Photos may be 10 MB and documents %d MB at most.' % (documents // MIB))
    except FileNotFoundError:
        raise Refused('Image file does not exist.') from None
    except (OSError, RuntimeError, ValueError):
        raise Refused('Image file cannot be read.') from None
    return str(path)


def op_events_post(store, ctx, topic, text):
    if ctx.source not in ('cli', 'mcp'):
        raise Refused('events.post is available only from the local CLI or coordinator MCP.')
    configured = store.topic(topic)
    if not configured['enabled'] or configured['chat'] != store.chat():
        raise Refused('Event topic is not enabled in the current Telegram binding.')
    event = store.message_event(topic, text, from_name=ctx.from_name, source_worker=ctx.source_worker)
    return Result(True, 'Event stored for the channel coordinator.', {'message': event['id']})


def op_telegram_send(store, ctx, topic, text, reply_to=None, buttons=None, image=None, task=None, as_document=False,
                     images=None, quote=None):
    """Queue a message for the owner. Its write waits up to 55 s for another process's lock:
    past the 30 s busy timeout, so a held lock does not cost the owner a reply the agent never resends, and
    under Codex's default 60 s MCP tool timeout, so a call the provider gave up on never lands later."""
    if ctx.source_worker is not None:
        raise Refused('Workers do not message the owner. Report in your final result, or use events.post '
                      "to reach this or another chat's coordinator.")
    if store.get('owner') is None or store.topic(topic)['chat'] != store.chat():
        raise Refused('Report topic is outside the current Telegram binding.')
    from .topics import lifecycle
    if lifecycle(store, topic):
        raise Refused('This chat is closing or closed.')
    text = text.replace('\x00', '')
    if not text.strip() and not image and not images:
        raise Refused('Supply text or an image.')
    try:
        buttons_check(store, buttons or [])
    except ValueError as error:
        raise Refused(str(error)) from None
    if quote is not None and reply_to is None:
        raise Refused('quote needs reply_to, the message=N number of the message it comes from.')
    if quote is not None and 'reply_quote' not in store._columns('outbox'):
        raise Refused('quote needs the updated Torii database. Send without quote, or retry after Torii restarts.')
    if quote is not None and images:
        raise Refused('quote cannot go with images, because an album carries no quote. '
                      'Send the quote as its own reply.')
    if images and (refusal := albums.refusal(store, text, image, as_document, buttons)):
        raise Refused(refusal)
    job_id = None
    if reply_to is not None:
        job = store.db.execute("""SELECT t.id FROM tasks t LEFT JOIN task_iterations i
            ON i.task=t.id AND i.k=t.iteration WHERE t.topic=? AND (t.origin=? OR i.origin=?)
            ORDER BY t.id DESC LIMIT 1""", (topic, reply_to, reply_to)).fetchone()
        job_id = job['id'] if job else None
    quoted = False
    quote_requested = reply_to is not None or task is not None
    if reply_to is None and task is not None:
        job = store.db.execute('''SELECT t.id AS id,COALESCE(i.origin,t.origin) AS origin,t.origin AS line_origin
            FROM tasks t LEFT JOIN task_iterations i ON i.task=t.id AND i.k=t.iteration
            WHERE t.topic=? AND (t.id=? OR t.number=?) ORDER BY t.id=? DESC LIMIT 1''',
                               (topic, task, task, task)).fetchone()
        if not job:
            raise Refused('Unknown job ID or number in this channel.')
        job_id = job['id']
        from .reactions import reaction_target
        origin = reaction_target(store, job['origin'])
        if not origin or origin['topic'] != topic:
            origin = reaction_target(store, job['line_origin'])
        if origin and origin['topic'] == topic:
            reply_to = origin['telegram_message']
            quoted = True
    if reply_to is not None and not quoted:
        message = store.db.execute('SELECT topic,telegram_message,text FROM messages WHERE id=?', (reply_to,)).fetchone()
        if not message or message['topic'] != topic:
            raise Refused('reply_to must be the message=N number of a Telegram message in this channel; '
                          'send without reply_to or use another number.')
        reply_to = message['telegram_message']
        quoted = reply_to is not None
        try:
            quote = reply_quote(store, quote, message['text']) if quote is not None and quoted else None
        except ValueError as error:
            raise Refused(str(error)) from None
    if as_document and not image:
        raise Refused('as_document needs image.')
    source = resolve_image(store, image) if image else None
    target = upload = media = None
    root = store.directory / 'outbox-attachments'
    timeout = store.db.execute('PRAGMA busy_timeout').fetchone()[0]
    try:
        if images:
            directory, media, size = albums.stage(store, images, root)
            image = str(target := directory / media[0]['path'])
        elif source:
            root.mkdir(mode=0o700, exist_ok=True)
            directory = Path(tempfile.mkdtemp(dir=root))
            target = directory / Path(source).name
            shutil.copyfile(source, target)
            target.chmod(0o600)
            image = str(target)
        markup = {'inline_keyboard': buttons} if buttons else None
        store.db.execute('PRAGMA busy_timeout=%d' % max(timeout, 55000))
        if not store.db.in_transaction:
            store.db.execute('BEGIN IMMEDIATE')
        with store.transaction():
            if ctx and (refusal := stream_stops.arbitrate(store, ctx.turn, topic)):
                raise Refused(refusal)
            row_id = store.enqueue_report(topic, text, reply_to=reply_to, reply_markup=markup, image=image,
                                          as_document=bool(as_document), image_source=image if media else source,
                                          task=job_id, sender=ctx.caller if ctx else None, media=media,
                                          reply_quote=quote)
            if buttons and not buttons_shown(buttons, store.db.execute('SELECT text FROM outbox WHERE id=?',
                                                                       (row_id,)).fetchone()[0]):
                raise Refused(BUTTONS_REFUSED)
            if target:
                store.db.track_outbox_file(target, root)
                if active().telegram_upload_timeout() is not None:
                    receipt = store.db.execute('SELECT id FROM outbox WHERE id<=? AND image=? ORDER BY id DESC LIMIT 1',
                                               (row_id, image)).fetchone()['id']
                    store.db.execute("INSERT INTO outbox_uploads(outbox,error) VALUES (?, '')", (receipt,))
                    upload = (receipt, size if media else target.stat().st_size)
            if job_id is not None:
                from .records_journal import system_entry
                system_entry(store, store.task_get(job_id), 'report', text, outbox=row_id)
    except BaseException as error:
        if target:
            from .outbox_files import remove
            remove(target, root, store)
        if isinstance(error, FileNotFoundError):
            raise Refused('Image file does not exist.') from None
        raise
    finally:
        store.db.execute('PRAGMA busy_timeout=%d' % timeout)
    return Result(True, 'Telegram message queued.' + (' Sent without a quote.' if quote_requested and not quoted else ''),
                  {'outbox': row_id, 'quoted': quoted}, upload=upload)


def settle_telegram_upload(store, result):
    """Wait after commit so the running service can deliver the staged attachment."""
    if result.upload is None:
        return result
    row_id, size = result.upload
    deadline = time.monotonic() + 120 + size // MIB
    while True:
        row = store.db.execute('SELECT o.delivered,o.retired,u.error FROM outbox o LEFT JOIN outbox_uploads u '
                               'ON u.outbox=o.id WHERE o.id=?', (row_id,)).fetchone()
        if row is None or row['retired']:
            return replace(result, ok=False, state='refused',
                           text=(row and row['error']) or 'Telegram upload was retired before delivery.')
        if row['delivered']:
            return replace(result, text=result.text.replace('Telegram message queued.', 'Telegram attachment sent.', 1))
        if time.monotonic() >= deadline or not service_running(store.directory):
            with store.db:
                pending = store.db.execute("UPDATE outbox_uploads SET error='pending' WHERE outbox=? AND EXISTS "
                                           '(SELECT 1 FROM outbox WHERE id=outbox_uploads.outbox AND retired=0 AND delivered=0)',
                                           (row_id,)).rowcount
            if pending:
                return replace(result, state='queued', text=result.text + ' Attachment delivery is pending.')
            continue
        time.sleep(0.2)


def op_tasks_create(store, ctx, title, message=None, item=None, topic=None, cross_topic=False, notes=None, secrets=None,
                    finish=None, parent=None, blocked_by=None):
    if ctx.source_worker is not None:
        raise Refused('Workers do not close jobs. Report the result; the coordinator verifies and closes.')
    from .records_journal import open_count, open_item
    promoted = open_item(store, ctx, item) if item is not None else None
    if promoted:
        if message is not None or parent not in (None, promoted['task']) or topic not in (None, promoted['topic']):
            raise Refused('item= sets the chat and the parent; pass no message, other parent or other topic.')
        topic, parent = promoted['topic'], promoted['task']
    elif message is not None:
        row = store.db.execute('SELECT topic,kind FROM messages WHERE id=?', (message,)).fetchone()
        if not row:
            raise Refused('Unknown message %d. Pass the ID of the message that asked for the job.' % message)
        if row['kind'] == 'forwarded':
            raise Refused("This message was forwarded from someone else. Pass the owner's own message that asked for the job.")
        if topic is not None and topic != row['topic'] and not cross_topic:
            raise Refused('Message %d came from channel %s, not %s. Pass cross_topic=true only when the owner asked '
                          'for a job in another channel.' % (message, row['topic'], topic))
        topic = topic or row['topic']
    elif ctx.source == 'mcp':
        raise Refused('Pass the ID of the owner message that asked for the job.')
    elif topic is None:
        raise Refused('tasks.create needs topic (a channel ID) or message.')
    from .topics import lifecycle
    if lifecycle(store, topic):
        raise Refused('This chat is closing or closed.')
    try:
        task = store.task_create(topic, title, secrets=secrets, origin=message, finish=finish, parent=parent,
                                 blocked_by=() if blocked_by is None else (blocked_by,))
    except ValueError as error:
        raise Refused(str(error)) from error
    if promoted:
        with store.transaction():
            store.db.execute("UPDATE close_items SET state='promoted',job=?,settled=? WHERE id=?", (task['id'], time.time(), item))
        store.task_note(task['id'], 'From open item %d of job %d: %s' % (item, parent, promoted['text']), author(store, ctx))
    if notes and notes.strip():
        store.task_note(task['id'], notes, author(store, ctx))
    task = store.task_get(task['id'])
    from .workspaces import scratch
    task['scratch'] = str(scratch(store, task['id'], create=True))
    text = 'Job %s created.' % job_number(task['number'], task['iteration'])
    waiting = open_count(store, topic)
    if waiting:
        text += '\n%d open items in this chat: open.list' % waiting
    return Result(True, text, task)


def job_number(number, iteration):
    return '%s.%d' % (number, iteration) if iteration else str(number)


def worker_job_label(task, number, iteration):
    return '%d (%s)' % (task, job_number(number, iteration)) if iteration else str(task)


def author(store, ctx):
    if ctx.source == 'mcp':
        return 'coordinator:' + ((store.topic(ctx.caller or ctx.topic) or {}).get('name') or str(ctx.caller or ctx.topic))
    if ctx.source_worker is not None:
        return 'worker:%d' % ctx.source_worker
    if ctx.from_name:
        return 'program:' + ctx.from_name
    return ctx.source


def note_result(text, data):
    if any(stop['state'] == 'stop_pending' for stop in data.get('land_stops', ())):
        text += ' Stop pending. A committed attempt may still land.'
    return Result(True, text, data)


def op_tasks_note(store, ctx, task, text):
    try:
        entry = store.task_note(task, text, author(store, ctx), blob=False)
    except ValueError as error:
        raise Refused(str(error)) from None
    text = 'Note added to the journal of job %d.' % task
    if entry['redacted']:
        text += ' %d secret-like values were redacted.' % entry['redacted']
    return note_result(text, entry)


def op_tasks_link(store, ctx, task, kind, to, remove=False):
    try:
        store.task_link(task, to, kind, remove=remove)
    except ValueError as error:
        raise Refused(str(error)) from error
    return Result(True, 'Job link updated.', {'task': task, 'to': to, 'kind': kind, 'removed': remove})


def op_tasks_update(store, ctx, task, **fields):
    if ctx.source_worker is not None and 'secrets' in fields:
        raise Refused('Workers do not declare secrets. Ask the coordinator to declare a stored name on your job.')
    if ctx.source_worker is not None and set(fields) & {'title', 'status', 'stage', 'finish', 'pr'}:
        raise Refused('Workers do not close jobs. Report the result; the coordinator verifies and closes.')
    if fields.get('status') == 'dropped' and not (fields.get('note') or '').strip():
        raise Refused('A reason is required to drop a job; pass note=.')
    if fields.get('status') in ('done', 'dropped') and ctx.source != 'telegram':
        close_check(store, task, fields)
    if 'delivered' in fields:
        fields['summary'] = fields.pop('delivered')
    try:
        updated = store.task_update(task, author(store, ctx), **fields)
    except ValueError as error:
        raise Refused(str(error)) from error
    return note_result('Job %s updated.' % job_number(updated['number'], updated['iteration']), updated)


CLOSE_PROOF = ('A %s job needs proof of the change to close. Put one of these in delivered=: the PR URL, the full 40-hex commit, '
               'or a line "No PR: <reason>" (for example: the owner decided no PR in message N; it landed in another job\'s PR; '
               'a live-file-only change; already on main). Or close with finish=answered or delivered, or with status=dropped.')


def close_check(store, task, fields):
    """A done close needs delivered, decisions and open; a merged or live close also needs a PR, a commit or a reason for neither."""
    from .records_journal import NO_PR, PROOF, refs_in
    delivered = fields.get('delivered') or ''
    if fields['status'] != 'done':
        return
    missing = [name for name in ('delivered', 'decisions', 'open') if name not in fields or name == 'delivered' and not delivered.strip()]
    if missing:
        raise Refused('A close needs %s. Read your notes and the results, then send: %s' % (
            ', '.join(name + '=' for name in missing), CLOSE_FORM))
    job = store.task_get(task)
    if not job:
        return
    finish = fields.get('finish', job['finish'])
    if finish not in ('merged', 'live'):
        return
    refs = refs_in(delivered) + [job['pr'], fields.get('pr')] + [row[0] for row in store.db.execute(
        'SELECT ref FROM task_refs WHERE task=?', (task,))]
    if not any(ref and PROOF.fullmatch(ref) for ref in refs) and not NO_PR.search(delivered):
        raise Refused(CLOSE_PROOF % finish)


def stamp(created):
    return datetime.fromtimestamp(created, timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


TASK_PREVIEW_SECTION_BYTES = 8 * 1024
TASK_PREVIEW_TOTAL_BYTES = 14 * 1024
TASK_JOURNAL_ENTRIES = 30


def _task_notes_preview(notes):
    if not notes:
        return notes, 0
    raw = notes.encode('utf-8')
    if len(raw) <= TASK_PREVIEW_SECTION_BYTES:
        return notes, len(raw)
    boundary = raw.find(b'\n', len(raw) - TASK_PREVIEW_SECTION_BYTES - 1)
    start = boundary + 1 if boundary != -1 else len(raw)
    return f'[{start} bytes of notes omitted. Use full=true for all notes.]\n' + raw[start:].decode('utf-8'), len(raw) - start


def _task_entries_size(value):
    """Compact JSON uses ASCII escaping on both read transports."""
    return len(json.dumps(value, separators=(',', ':')))


def _clip_task_entry(entry, limit):
    marker = '\n[Entry truncated]'
    clipped = dict(entry, text=marker)
    if _task_entries_size([clipped]) > limit:
        clipped = {key: entry[key] for key in ('at', 'by', 'kind') if key in entry}
        clipped['text'] = marker
        if _task_entries_size([clipped]) > limit:
            clipped = dict(kind=entry['kind'], text=marker)
    allowance = limit - _task_entries_size([clipped])
    text = entry['text']
    low, high = 0, min(len(text), allowance)
    while low < high:
        middle = (low + high + 1) // 2
        if _task_entries_size(text[:middle]) - 2 <= allowance:
            low = middle
        else:
            high = middle - 1
    clipped['text'] = text[:low]
    kept_bytes = _task_entries_size([clipped])
    clipped['text'] += marker
    return [clipped], kept_bytes


def _task_entries_preview(entries, limit):
    """Count the compact JSON bytes left out before adding any marker."""
    if not entries:
        return entries, 0
    sizes = [_task_entries_size(entry) + 1 for entry in entries]
    start, kept_bytes = len(entries), 1
    while start and kept_bytes + sizes[start - 1] <= limit:
        start -= 1
        kept_bytes += sizes[start]
    if start == len(entries):
        preview, kept_bytes = _clip_task_entry(entries[-1], limit)
    else:
        preview = entries[start:]
    return preview, sum(sizes) + 1 - kept_bytes


def op_tasks_get(store, ctx, task, topic=None, full=False):
    row = store.task_get(task)
    if not row:
        raise Refused('Unknown job.')
    if topic is not None and row['topic'] != topic:
        raise Refused('Job id %d belongs to channel %s, not %s.' % (task, row['topic'], topic))
    from .worker_storage import results_directory
    row['results'] = results_directory(store, task)
    from .workspaces import scratch
    row['scratch'] = str(scratch(store, task))
    row['links'] = [dict(item) for item in store.db.execute(
        'SELECT task,target,kind FROM task_links WHERE task=? OR target=? ORDER BY kind,task,target', (task, task))]
    row['children'] = [item[0] for item in store.db.execute('SELECT id FROM tasks WHERE parent=? ORDER BY id', (task,))]
    row['stamps'] = [dict(item) for item in store.db.execute(
        'SELECT * FROM task_stamps WHERE task=? ORDER BY id', (task,))]
    row['iterations'] = store.task_iterations(task)
    row['close_items'] = [dict(item) for item in store.db.execute(
        'SELECT id,k,kind,text,why,state,job FROM close_items WHERE task=? ORDER BY id', (task,))]
    row['workers'] = [dict(item) for item in store.db.execute(
        'SELECT id,status,started_at,no_handoff FROM workers WHERE task=? ORDER BY id', (task,))]
    row['waits'] = [item for item in store.waits_list() if any(job['task'] == task for job in item['jobs'])]
    from .records_journal import journal, log_command
    row['entries'] = journal(store, task, TASK_JOURNAL_ENTRIES)
    if not full:
        row['notes'], notes_bytes = _task_notes_preview(row['notes'])
        limit = min(TASK_PREVIEW_SECTION_BYTES, TASK_PREVIEW_TOTAL_BYTES - notes_bytes)
        row['entries'], omitted_bytes = _task_entries_preview(row['entries'], limit)
        if omitted_bytes:
            row['entries_notice'] = (f'[{omitted_bytes} bytes of journal entries omitted. '
                                     'Use full=true for the last 30 entries in full.]')
    row['log_command'] = log_command(store, row)
    row['results_size'] = results_size(store, row)
    lines = ['Job %s: %s' % (job_number(row['number'], row['iteration']), row['title'])]
    if row['results_size']:
        lines.append('Results: %.1f GB%s.' % (row['results_size']['gb'], ', over 2 GB' if row['results_size']['over_2gb'] else ''))
    lines.extend('%s: %s' % (item['stage'], stamp(item['created'])) for item in row['stamps'])
    lines.extend('Waiting for %s: %s' % (item['kind'], item['ask']) for item in row['waits'])
    if row['iteration']:
        lines.extend('Job %s: opened %s%s%s' % (
            job_number(row['number'], item['k']), stamp(item['opened']),
            ', closed ' + stamp(item['closed']) if item['closed'] is not None else '',
            ', ' + item['outcome'] if item['outcome'] else '') for item in row['iterations'])
    if row['log_command']:
        lines.append('Full journal: ' + row['log_command'])
    return Result(True, '\n'.join(lines), row)


def op_tasks_list(store, ctx, topic=None, status=None):
    rows = store.tasks_list(topic, status)
    waits = store.waits_list(topic)
    for row in rows:
        row['iterations'] = store.task_iterations(row['id'])
        row['waits'] = [item for item in waits if any(job['task'] == row['id'] for job in item['jobs'])]
    return Result(True, '\n'.join('%s job %s: %s (%s)' %
                                  (row['topic'], job_number(row['number'], row['iteration']), row['title'],
                                   row['status'])
                                  for row in rows) or 'No jobs.', rows)


STALE_HOURS = 6
RESULTS_FLAG_BYTES = 2 * 1024 ** 3


def results_size(store, task):
    """The last daily results size of an open job, flagged over RESULTS_FLAG_BYTES. A note only: nothing acts on it."""
    if task['status'] not in ('open', 'waiting', 'interrupted'):
        return None
    row = store.db.execute('SELECT bytes FROM job_results_sizes WHERE task=?', (task['id'],)).fetchone()
    return None if row is None else {'gb': round(row['bytes'] / 1024 ** 3, 1), 'over_2gb': row['bytes'] > RESULTS_FLAG_BYTES}


def stale_tasks(store, hours, statuses=('open',)):
    placeholders = ','.join('?' for _ in statuses)
    return [dict(row) for row in store.db.execute(
        '''SELECT t.id,t.topic,t.number,t.iteration,t.title,t.worktree,
                  MAX(t.updated,COALESCE(MAX(w.updated),0)) AS idle_since, COUNT(w.id) AS workers
           FROM tasks t LEFT JOIN workers w ON w.task=t.id
           WHERE t.status IN (''' + placeholders + ''') AND NOT EXISTS (SELECT 1 FROM workers a WHERE a.task=t.id
                 AND a.status IN ('queued','waiting_for_secret','waiting_for_quota','running'))
           GROUP BY t.id HAVING idle_since < ? ORDER BY idle_since''',
        (*statuses, time.time() - hours * 3600))]


def op_tasks_stale(store, ctx, hours=None):
    hours = STALE_HOURS if hours is None else hours
    if hours < 1:
        raise Refused('Send hours of 1 or more.')
    rows = stale_tasks(store, hours)
    lines = ['%s job %s: %s, idle %dh, %d workers' % (
        row['topic'], job_number(row['number'], row['iteration']), row['title'], (time.time() - row['idle_since']) // 3600, row['workers'])
        for row in rows]
    return Result(True, '\n'.join(lines) or 'No open job has been idle for %d hours.' % hours, {'tasks': rows})


def op_worktree_create(store, ctx, task, base=None):
    row = store.task_get(task)
    if not row:
        raise Refused('Unknown job.')
    from .worker_storage import results_directory
    results = results_directory(store, task, create=True)
    from .workspaces import prepare_task_workspace
    ignored = f'\nRequested base {base} was not applied to the existing worktree.' if base is not None else ''
    topic = store.topic(row['topic'])
    restore = {'saved_cwd': row['worktree']} if row['worktree'] else {}
    restore['store'] = store
    if store.get('cow_worktrees', False) is True:
        restore['cow'] = True
    try:
        workspace = asyncio.run(prepare_task_workspace(Path(topic['cwd']), store.directory, row['id'],
                                                       base=base, **restore))
    except (OSError, RuntimeError, ValueError, asyncio.TimeoutError) as error:
        raise Refused(str(error)) from error
    try:
        updated = store.task_update(task, worktree=workspace['cwd'])
    except sqlite3.OperationalError as error:
        raise Refused('The worktree was created, but the job record could not be saved (%s). '
                      'Run worktree.create again to record it.' % error) from error
    text = updated['worktree'] + (ignored if workspace.get('base_ref') == 'HEAD' else '')
    from .workspaces import scratch
    data = dict(workspace, results=results)
    data['scratch'] = str(scratch(store, task, create=True))
    return Result(True, text, data)


def op_workers_spawn(store, ctx, task, kind, provider=None, prompt=None, model=None, goal=None, effort=None,
                     work='research', message=None, reason=None):
    from .workers import spawn_refusal
    row = store.task_get(task)
    if not row:
        raise Refused('Unknown job.')
    from . import routing
    reason = (reason or '').strip() or None
    if kind in routing.REASONED and reason is None:
        raise Refused('kind=%s needs reason=... naming its policy trigger: %s' % (kind, routing.KINDS[kind]))
    if provider is None and model is not None:
        raise Refused('Give model only with provider.')
    origin = store.db.execute('SELECT id,topic,kind FROM messages WHERE id=?', (message,)).fetchone() if message is not None else None
    override_source, override_message = routing.authority(store, row['topic'], kind, provider, model, origin)
    requested_effort = effort
    if provider is None:
        route = routing.pick(store, kind, row, goal)
        provider, model, effort = route['provider'], route['model'], effort or route['effort']
    if provider in ('claude', 'codex'):
        from .loadout import effective
        defaults = effective(store, row['topic'])[0]['workers'][provider]
        model = model if model is not None else defaults['model']
        effort = effort if effort is not None else defaults['effort']
    if requested_effort is not None and (problem := effort_refusal(provider, model, requested_effort)):
        raise Refused(problem)
    effort = safe_effort(provider, model, effort)
    from .topics import lifecycle
    if lifecycle(store, row['topic']):
        raise Refused('This chat is closing or closed.')
    if row['status'] != 'open' and message is None:
        raise Refused('Workers require an open job.')
    if row['status'] != 'open':
        if (not origin or origin['topic'] != row['topic'] or origin['kind'] not in ('owner', 'callback')
                or row['status'] == 'dropped' and origin['kind'] != 'owner'):
            raise Refused('Reopening needs an owner message or firing callback from this chat.')
    needs_worktree = work == 'dev' or provider in ('opencode', 'antigravity')
    pending_worktree = False
    if needs_worktree and (not row['worktree'] or not Path(row['worktree']).is_dir()):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            pending_worktree = True
    if not pending_worktree and ((row['worktree'] and not Path(row['worktree']).is_dir()) or
                                 (needs_worktree and not row['worktree'])):
        try:
            op_worktree_create(store, ctx, task)
        except Refused as error:
            raise Refused('Create the job worktree first.') from error
        row = store.task_get(task)
    scratch_worker = not needs_worktree and not row['worktree']
    if not scratch_worker and not pending_worktree and (not row['worktree'] or not Path(row['worktree']).is_dir()):
        raise Refused('Create the job worktree first.')
    if provider == 'claude' and not store.get('accounts'):
        raise Refused('No Claude account is connected. Use provider codex.')
    refusal = spawn_refusal(store, provider, row, goal, model)
    if refusal:
        raise Refused(refusal)
    from .worker_storage import results_directory
    results = results_directory(store, task, create=True)
    now = time.time()
    from .workspaces import scratch
    cwd = str(scratch(store, task, create=True)) if scratch_worker else row['worktree']
    workspace = json.dumps({'cwd': cwd, 'isolated': True, **({'scratch': True} if scratch_worker else {}),
                            **({'pending_worktree': True} if pending_worktree else {})})
    with store.transaction():
        spawn_guard(store, task)
        if lifecycle(store, row['topic']):
            raise Refused('This chat is closing or closed.')
        current = store.task_get(task)
        pending_steer = work == 'dev' and store.db.execute('''SELECT 1
                FROM service_requests r JOIN workers w ON w.id=json_extract(r.params,'$.worker')
                WHERE r.op='workers.steer' AND r.state IN ('queued','sending') AND w.task=? AND w.work='dev' LIMIT 1''',
                (task,)).fetchone()
        if pending_steer and current['status'] != 'open':
            raise Refused('A steer is still queued for this job. Wait for it to settle before spawning a worker.')
        if current['status'] != 'open':
            if message is None:
                raise Refused('Workers require an open job.')
            if (not origin or origin['topic'] != current['topic'] or origin['kind'] not in ('owner', 'callback')
                    or current['status'] == 'dropped' and origin['kind'] != 'owner'):
                raise Refused('Reopening needs an owner message or firing callback from this chat.')
            store.wait_hook('spawn-resolve-failed', store.wait_resolve_task, task, message)
            if store.task_get(task)['status'] != 'open':
                store.wait_open_round(task, message, opened_by='owner' if origin['kind'] == 'owner' else 'coordinator')
        twin = store.db.execute("""SELECT id,status FROM workers
            WHERE task=? AND provider=? AND prompt=? AND work=? AND model IS ? AND goal IS ? AND effort=?
            AND status IN ('queued','waiting_for_secret','waiting_for_quota','running')
            AND NOT EXISTS (SELECT 1 FROM service_requests
                WHERE op='workers.stop' AND state IN ('queued','sending')
                AND json_extract(params,'$.worker')=workers.id)
            AND NOT EXISTS (SELECT 1 FROM messages
                WHERE kind='worker_result' AND source_worker=workers.id)
            ORDER BY id LIMIT 1""",
                                (task, provider, prompt, work, model, goal, effort or 'medium')).fetchone()
        if twin:
            return Result(True, 'Worker %d is already %s for this request.' % (twin['id'], twin['status']),
                          {'worker': twin['id'], 'existing': True, 'results': results})
        if pending_steer:
            raise Refused('A steer is still queued for this job. Wait for it to settle before spawning a worker.')
        from .moves import text as route_text
        cursor = store.db.execute('''INSERT INTO workers
            (task,topic,provider,prompt,cwd,workspace,goal,model,effort,work,created,updated,iteration,kind,
             launch_source,route_reason,resolved_route,override_source,override_message)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,(SELECT iteration FROM tasks WHERE id=?),?,?,?,?,?,?)''',
                                  (task, row['topic'], provider, prompt, cwd,
                                   workspace, goal, model, effort or 'medium', work, now, now, task, kind,
                                   author(store, ctx), reason,
                                   route_text({'provider': provider, 'model': model, 'effort': effort or 'medium'}),
                                   override_source, override_message))
        from .records_journal import add_refs, folder_refs
        add_refs(store, task, folder_refs(prompt), renew=True)
        from .worker_storage import handoff_brief
        store.db.execute('UPDATE workers SET handoff=? WHERE id=?',
                         (handoff_brief(store, task), cursor.lastrowid))
        holder = None
        if work == 'dev':
            holder = store.db.execute("SELECT id FROM workers WHERE task=? AND work='dev' AND status='running' ORDER BY id LIMIT 1",
                                      (task,)).fetchone()
    text = 'Worker %d queued.' % cursor.lastrowid
    if holder:
        text += ' It waits for worker %d to release the shared worktree.' % holder['id']
    return Result(True, text, {'worker': cursor.lastrowid, 'results': results})


WORKER_PAGE = 20
WORKER_PAGE_LIMIT = 100
HEAD = 200
WORKER_STATUSES = ('queued', 'waiting_for_secret', 'waiting_for_quota', 'running', 'done', 'interrupted')
OVERRIDES = ('owner_message', 'chat_pin')


def _head(text):
    text = text or ''
    return text if len(text) <= HEAD else text[:HEAD] + '…'


def _result(saved):
    try:
        return json.loads(saved) if saved else None
    except ValueError:
        return saved


def _result_text(saved):
    result = _result(saved)
    if isinstance(result, dict):
        return result.get('text') or result.get('error') or ''
    return result or ''


def op_workers_list(store, ctx, task=None, status=None, limit=None, before=None):
    limit = WORKER_PAGE if limit is None else limit
    if not 1 <= limit <= WORKER_PAGE_LIMIT:
        raise Refused('Send a limit from 1 to %d.' % WORKER_PAGE_LIMIT)
    if status is not None and status not in WORKER_STATUSES:
        raise Refused('Send a status of ' + ', '.join(WORKER_STATUSES) + '.')
    rows = store.db.execute(
        '''SELECT w.id,w.task,w.topic,w.provider,w.model,w.effort,w.work,w.status,w.pid,w.created,w.updated,
                  w.prompt,w.result,w.iteration,w.kind,w.override_source,t.number FROM workers w JOIN tasks t ON t.id=w.task
        WHERE (? IS NULL OR w.task=?) AND (? IS NULL OR w.status=?) AND (? IS NULL OR w.id<?)
        ORDER BY w.id DESC LIMIT ?''', (task, task, status, status, before, before, limit + 1)).fetchall()
    page = rows[:limit]
    queued_jobs = {row['task'] for row in page if row['status'] == 'queued' and row['work'] == 'dev'}
    writing_workers = {}
    if queued_jobs:
        writing_workers = {row['task']: row['worker'] for row in store.db.execute(
            "SELECT task,MIN(id) AS worker FROM workers WHERE task IN (%s) "
            "AND work='dev' AND status='running' GROUP BY task" % ','.join('?' for _ in queued_jobs),
            tuple(queued_jobs))}
    workers = [{'id': row['id'], 'task': row['task'], 'topic': row['topic'], 'provider': row['provider'],
                'model': row['model'], 'effort': row['effort'], 'work': row['work'], 'kind': row['kind'],
                'override_source': row['override_source'], 'status': row['status'], 'pid': row['pid'],
                'created': row['created'], 'updated': row['updated'], 'iteration': row['iteration'],
                'prompt_head': _head(row['prompt']), 'result_head': _head(_result_text(row['result']))}
               for row in page]
    for worker in workers:
        if worker['status'] == 'queued' and worker['work'] == 'dev' and worker['task'] in writing_workers:
            worker['waits_for'] = writing_workers[worker['task']]
    next_before = page[-1]['id'] if len(rows) > limit else None
    lines = ['Worker %d: %s, job %s, kind %s, effort %s' % (
        row['id'], row['status'], worker_job_label(row['task'], saved['number'], row['iteration']), row['kind'],
        row['effort']) + (', by %s' % row['override_source'] if row['override_source'] in OVERRIDES else '') +
        (', waits for worker %d' % row['waits_for'] if 'waits_for' in row else '') for row, saved in zip(workers, page)]
    if next_before is not None:
        lines.append('More workers: pass before=%d.' % next_before)
    return Result(True, '\n'.join(lines) or 'No workers.', {'workers': workers, 'next_before': next_before})


def op_workers_get(store, ctx, worker):
    row = store.db.execute('''SELECT w.*,t.number FROM workers w LEFT JOIN tasks t ON t.id=w.task
        WHERE w.id=?''', (worker,)).fetchone()
    if not row:
        raise Refused('Unknown worker.')
    data = dict(row, result=_result(row['result']))
    number = data.pop('number')
    alias = data.pop('account_alias', None)
    if alias:
        from .accounts import account_label, authenticated
        profile = (store.get('accounts', {}) or {}).get(alias)
        data['account'] = account_label(store, alias)
        if not authenticated(store, alias, profile):
            data['account'] += ' · not signed in'
    return Result(True, 'Worker %d: %s, job %s, kind %s, effort %s' %
                  (row['id'], row['status'], worker_job_label(row['task'], number, row['iteration']), row['kind'],
                   row['effort']), data)
