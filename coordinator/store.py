"""Durable owner intake, tasks, messages, and reports."""

import hashlib
from collections import Counter
from contextlib import contextmanager
import json
import logging
import os
from pathlib import Path
import pwd
import secrets
import sqlite3
import stat
import time
import re

from . import extension, land_requests, problems, records_documents, records_format, records_journal, records_redact, restart_backup, sweeps
from .scrub import Scrubber, TOKEN
from .outbox_files import Connection
from .control_api import FINISHES, STAGES
from .formatting import FENCE, entities_to_markdown, protected_spans, rendered_length as _rendered_length
from .rich_reports import fit, note_text
from .telegram_updates import quote_text
from .waits import WaitStore


COMMAND = re.compile(r'/[A-Za-z0-9_]{1,32}\Z')
PSTACK_REPORT = re.compile(r'pstack: .+ \| principles: .+ \| verify: .+')
PR = re.compile(r'https://github\.com/([A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9_.-]+)/pull/([1-9][0-9]*)\Z')

SERVICE_EVENTS = ('forum_topic_edited', 'forum_topic_closed', 'forum_topic_reopened',
                  'general_forum_topic_hidden', 'general_forum_topic_unhidden',
                  'pinned_message', 'new_chat_members', 'left_chat_member', 'new_chat_title',
                  'new_chat_photo', 'delete_chat_photo', 'message_auto_delete_timer_changed')

logger = logging.getLogger(__name__)

SCHEMA_VERSION = 3
FLOOR = {
    'tasks': ('pr_claimed', 'uid', 'record_path', 'log'), 'task_iterations': ('summary', 'record'),
    'messages': ('prepare_failures', 'prepare_retry_at'), 'close_items': ('created',),
    'workers': ('started_at', 'no_handoff', 'handoff', 'kind', 'routed_from', 'pstack_at_pin'),
    'outbox': ('image_source', 'task', 'sender'), 'envelope_effects': ('retry',),
    'envelopes': ('prompt_effect', 'prompt_message', 'prompt_date'), 'waits': ('source_worker',),
}
WORKER_PROVENANCE = ('launch_source TEXT', 'route_reason TEXT', 'resolved_route TEXT', 'override_source TEXT',
                     'override_message INTEGER')
RETIRED_TRIGGERS = ('task_space_close', 'task_space_round', 'task_park_end')
RETIRED_TABLES = ('task_space_saves', 'task_parks', 'idle_trims', 'idle_trim_workers', 'results_fade_claims',
                  'results_blocked', 'results_shrunk', 'code_request_writes', 'code_requests', 'host_samples',
                  'record_compactions', 'active_questions', 'stale_records', 'restored_record_asks',
                  'session_cleanup_homes')
RETIRED_COLUMNS = {'tasks': {'copy', 'copy_reason'}, 'close_items': {'nudged'},
                   'wait_jobs': {'then_provider', 'then_prompt', 'then_model', 'then_effort', 'then_work'}}
RETIRED_SETTINGS = ('close_save_holds', 'close_clears_space', 'idle_trim',
                    'envelope_prompt_exit', 'envelope_prompt_date', 'plugin_chats',
                    'closed_worktree_cleanup_enabled', 'closed_worktree_cleanup_cursor', 'results_trim',
                    'job_limits_scratch_cursor', 'session_cleanup_cursor', 'session_cleanup_scan',
                    'cleanup_report_since', 'cleanup_report_cursor')
RETIRED_SETTING_PATTERNS = ('close_saves_*', 'closed_copy_*', 'stray_report_*')
RETIRED_SWEEPS = ('scratch-worktree', 'closed-copy-delete', 'idle-trim')


RETRY_LIMIT = 300


def retry_delay(attempts, retry_after=None):
    return retry_after if retry_after is not None else min(RETRY_LIMIT, 2 ** min(attempts + 1, 8))


def retry_due(alias):
    """SQL that holds when the retry of row alias is due; bind the current time to all three placeholders.

    A clock that stands further behind retry_scheduled than the wait was long has stepped back since the retry was
    scheduled, so the retry is due now instead of being held for the size of the step. A retry from before the
    column holds 0 and gets the old rule: due once more than RETRY_LIMIT ahead, the furthest an outbox retry went."""
    return ('({0}.next_attempt<=? OR {0}.retry_scheduled-?>{0}.next_attempt-{0}.retry_scheduled'
            ' OR ({0}.retry_scheduled=0 AND {0}.next_attempt-?>%d))' % RETRY_LIMIT).format(alias)


MESSAGE_LIMIT = 4096
CLI_CALL_LIMIT = 1000


def _secret_homes():
    home = Path.home()
    homes = {home}
    try:
        native = Path(pwd.getpwuid(os.getuid()).pw_dir)
        home.resolve().relative_to(native.resolve())
        homes.add(native)
    except (KeyError, ValueError, OSError):
        pass
    return homes


def _known_token_scrubber(vault=None, strict=False, min_length=16):
    """A scrubber for the vault values and token files. With `strict`, a vault that cannot load raises VaultError."""
    values = {}
    if vault is not None and hasattr(vault, 'scrub_values'):
        from .vault import VaultError
        try:
            for value in vault.scrub_values():
                if isinstance(value, str) and len(value) >= min_length:
                    values[str(len(values))] = value
        except VaultError:
            if strict:
                raise
    paths = (path for home in _secret_homes() for path in (home / '.config' / 'torii-secrets').glob('*.token'))
    for path in paths:
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(descriptor, 'rb') as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    continue
                value = stream.read().decode('utf-8').strip()
            if len(value) >= 16:
                values[str(len(values))] = value
        except (OSError, UnicodeError):
            continue
    forms = Scrubber(values).forms
    return Scrubber.of((form, '[token]') for form, _ in forms)


def _open_fence_at(text, cut):
    opening = None
    position = 0
    for line in text.splitlines(keepends=True):
        if position >= cut:
            break
        fence = FENCE.fullmatch(line.rstrip('\r\n'))
        if fence:
            if opening is None:
                opening = (position, fence.group(1), fence.group(2) or '')
            elif fence.group(1)[0] == opening[1][0] and len(fence.group(1)) >= len(opening[1]):
                opening = None
        position += len(line)
    return opening


def _cut_parts(text, cut):
    opening = _open_fence_at(text, cut)
    if opening:
        marker, language = opening[1:]
        separator = 1 if text[cut:cut + 1] == '\n' else 0
        left = text[:cut] + '\n' + marker
        right = marker + language + '\n' + text[cut + separator:]
        return left, right
    return text[:cut].rstrip(), text[cut:].lstrip()


def _take_rendered(text, limit, next_limit=None):
    length = _rendered_length(text)
    if length <= limit:
        return text, ''
    next_limit = limit if next_limit is None else next_limit
    remaining_capacity = ((max(0, length - limit) + next_limit - 1) // next_limit) * next_limit
    end = min(len(text), limit * 2)
    while True:
        spans = protected_spans(text, end)
        end = max([end] + [finish for _, finish in spans])
        window = text[:end]
        if end == len(text) or _rendered_length(window) > limit:
            break
        end = min(len(text), end * 2)
    boundaries = []
    span = 0
    for match in re.finditer(r'\s+', window):
        cut = match.start()
        while span < len(spans) and spans[span][1] <= cut:
            span += 1
        if cut and not (span < len(spans) and spans[span][0] < cut < spans[span][1]):
            boundaries.append((cut, match[0]))
    low, high = 0, len(boundaries)
    while low < high:
        middle = (low + high) // 2
        if _rendered_length(_cut_parts(window, boundaries[middle][0])[0]) <= limit:
            low = middle + 1
        else:
            high = middle
    if low:
        fitting = boundaries[:low]
        for marker in ('\n\n', '\n'):
            candidate = next((cut for cut, separator in reversed(fitting)
                              if marker in separator), None)
            if candidate is not None:
                left, right = _cut_parts(text, candidate)
                if (limit // 2 < _rendered_length(left) <= limit
                        and _rendered_length(right) <= remaining_capacity):
                    return left, right
        return _cut_parts(text, fitting[-1][0])
    low, high = 1, len(window) - 1
    while low < high:
        middle = (low + high + 1) // 2
        if _rendered_length(_cut_parts(window, middle)[0]) <= limit:
            low = middle
        else:
            high = middle - 1
    return _cut_parts(text, low)


def _split_rendered(text, limit, most=None):
    """Parts of at most `limit` rendered characters; past `most` parts the unsplit rest is one last item."""
    parts = []
    while text:
        if len(parts) == most:
            return parts + [text]
        part, text = _take_rendered(text, limit)
        parts.append(part)
    return parts


def finish_default(store, topic):
    return store.get('finish_default:' + topic)


class Store(WaitStore):
    def __init__(self, directory: Path, token_file=None, read_only=False, existing=False):
        self.directory = directory.resolve()
        self.record_pending = set()
        self.consumed = {}
        self.consumed_changes = 0
        self.vault = None
        self.token_file = Path(token_file or Path.home() / '.config/telegram-agent-coordinator/bot-token').resolve()
        if read_only:
            self.db = sqlite3.connect((self.directory / 'state.sqlite').as_uri() + '?mode=ro', uri=True)
            self.db.row_factory = sqlite3.Row
            return
        if existing:
            self.db = sqlite3.connect((self.directory / 'state.sqlite').as_uri() + '?mode=rw', uri=True, timeout=30, factory=Connection)
            self.db.row_factory = sqlite3.Row
            self.db._outbox_owner = self
            self.db.execute('PRAGMA secure_delete=ON')
            self.db.execute('PRAGMA foreign_keys=ON')
            return
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        directory.chmod(0o700)
        path = directory / "state.sqlite"
        self.db = sqlite3.connect(path, factory=Connection)
        self.db._outbox_owner = self
        self.db.execute('PRAGMA busy_timeout=30000')
        path.chmod(0o600)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA secure_delete=ON')
        self.db.execute('PRAGMA foreign_keys=OFF')
        started = None
        try:
            self.db.execute('BEGIN IMMEDIATE')
            started = time.monotonic()
            schema = """
                CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS job_size_alarms (task INTEGER PRIMARY KEY, base INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS job_results_sizes (task INTEGER PRIMARY KEY, bytes INTEGER NOT NULL, measured REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS storage_samples (root TEXT NOT NULL, taken REAL NOT NULL, bytes INTEGER NOT NULL, PRIMARY KEY(root,taken));
                CREATE TABLE IF NOT EXISTS topics (
                    id TEXT PRIMARY KEY, chat INTEGER NOT NULL, thread INTEGER NOT NULL,
                    name TEXT NOT NULL, telegram_title TEXT, cwd TEXT NOT NULL, provider TEXT,
                    session TEXT, enabled INTEGER NOT NULL DEFAULT 0,
                    waiting_job INTEGER, source_pid INTEGER);
                CREATE TABLE IF NOT EXISTS updates (id INTEGER PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS tasks (
                    id INTEGER PRIMARY KEY, topic TEXT NOT NULL REFERENCES topics(id),
                    number INTEGER NOT NULL, title TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'open'
                        CHECK(status IN ('open','interrupted','waiting','done','dropped')),
                    worktree TEXT, notes TEXT, created REAL NOT NULL, updated REAL NOT NULL,
                    secrets TEXT, origin INTEGER REFERENCES messages(id), pr TEXT,
                    pr_claimed INTEGER NOT NULL DEFAULT 0 CHECK(pr_claimed IN (0,1)),
                    iteration INTEGER NOT NULL DEFAULT 0 CHECK(iteration>=0),
                    finish TEXT CHECK(finish IN ('merged','live','answered','delivered')), reason TEXT,
                    parent INTEGER REFERENCES tasks(id), uid TEXT, record_path TEXT, log TEXT,
                    UNIQUE(topic,number));
                CREATE UNIQUE INDEX IF NOT EXISTS tasks_uid ON tasks(uid);
                CREATE TABLE IF NOT EXISTS task_refs (task INTEGER NOT NULL REFERENCES tasks(id),
                    ref TEXT NOT NULL, added REAL NOT NULL, PRIMARY KEY(task,ref));
                CREATE TABLE IF NOT EXISTS task_iterations (
                    id INTEGER PRIMARY KEY, task INTEGER NOT NULL REFERENCES tasks(id),
                    k INTEGER NOT NULL CHECK(k>=0), opened REAL NOT NULL, closed REAL,
                    opened_by TEXT NOT NULL CHECK(opened_by IN ('create','owner','wait','coordinator','resume','migration')),
                    origin INTEGER REFERENCES messages(id),
                    outcome TEXT CHECK(outcome IN ('done','waiting','interrupted','dropped')), reason TEXT,
                    cause TEXT CHECK(cause IN ('crash','unfinished','quota','account','offline','config')),
                    attempts INTEGER NOT NULL DEFAULT 0, resume_at REAL, progress_head TEXT,
                    nudged INTEGER NOT NULL DEFAULT 0, last_worker INTEGER REFERENCES workers(id),
                    head TEXT, saved TEXT, rebuild_seconds REAL, bytes_freed INTEGER,
                    space_outbox_after INTEGER NOT NULL DEFAULT 0, summary TEXT, wait INTEGER REFERENCES waits(id), record TEXT,
                    UNIQUE(task,k));
                CREATE TABLE IF NOT EXISTS task_links (
                    task INTEGER NOT NULL REFERENCES tasks(id), target INTEGER NOT NULL REFERENCES tasks(id),
                    kind TEXT NOT NULL CHECK(kind IN ('blocked_by','related','discovered_from','replaces')),
                    PRIMARY KEY(task,target,kind), CHECK(task != target));
                CREATE TABLE IF NOT EXISTS workers (
                    id INTEGER PRIMARY KEY, task INTEGER REFERENCES tasks(id),
                    topic TEXT NOT NULL REFERENCES topics(id), provider TEXT NOT NULL,
                    prompt TEXT NOT NULL, session TEXT, cwd TEXT, workspace TEXT,
                    fresh INTEGER NOT NULL DEFAULT 1, status TEXT NOT NULL DEFAULT 'queued',
                    pid INTEGER, result TEXT, goal TEXT, model TEXT, effort TEXT NOT NULL DEFAULT 'medium', account_alias TEXT,
                    last_seq INTEGER NOT NULL DEFAULT 0,
                    created REAL NOT NULL, updated REAL NOT NULL,
                    host TEXT, work TEXT NOT NULL DEFAULT 'research', started_at REAL, no_handoff INTEGER,
                    handoff TEXT, kind TEXT, routed_from TEXT,
                    iteration INTEGER NOT NULL DEFAULT 0 CHECK(iteration>=0),
                    resume_of INTEGER REFERENCES workers(id), pstack_at_pin INTEGER, launch_source TEXT,
                    route_reason TEXT, resolved_route TEXT, override_source TEXT, override_message INTEGER);
                CREATE UNIQUE INDEX IF NOT EXISTS workers_resume_of ON workers(resume_of) WHERE resume_of IS NOT NULL;
                CREATE TABLE IF NOT EXISTS worker_briefs (
                    worker INTEGER PRIMARY KEY REFERENCES workers(id) ON DELETE CASCADE,
                    original TEXT NOT NULL, steers TEXT NOT NULL DEFAULT '[]',
                    elided INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS worker_temp_state (
                    worker INTEGER PRIMARY KEY REFERENCES workers(id), path TEXT,
                    finished INTEGER NOT NULL DEFAULT 0, pending INTEGER NOT NULL DEFAULT 0,
                    epoch INTEGER NOT NULL DEFAULT 0, staged TEXT NOT NULL DEFAULT '[]',
                    retry_at REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0);
                CREATE INDEX IF NOT EXISTS worker_temp_pending ON worker_temp_state(pending,retry_at,worker);
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY, topic TEXT NOT NULL REFERENCES topics(id),
                    kind TEXT NOT NULL CHECK(kind IN ('owner','forwarded','worker_result','restarted','callback','secret_filled','event')),
                    telegram_message INTEGER, text TEXT NOT NULL,
                    source_worker INTEGER REFERENCES workers(id), images TEXT,
                    source_envelope INTEGER REFERENCES envelopes(id),
                    delivered TEXT NOT NULL DEFAULT 'pending'
                        CHECK(delivered IN ('pending','sent','received','uncertain')),
                    receipt TEXT, reaction_state TEXT NOT NULL DEFAULT 'sent',
                    reaction_desired TEXT, reaction_sent TEXT, turn_started REAL,
                    turn_outbox INTEGER, turn_eyes INTEGER NOT NULL DEFAULT 0,
                    turn_tools INTEGER NOT NULL DEFAULT 0, reacted_to INTEGER,
                    reaction_retry REAL NOT NULL DEFAULT 0,
                    reaction_attempts INTEGER NOT NULL DEFAULT 0,
                    created REAL NOT NULL, updated REAL NOT NULL, from_name TEXT,
                    reaction_first_failed REAL, batch_id INTEGER, prepare_failures INTEGER NOT NULL DEFAULT 0,
                    prepare_retry_at REAL);
                CREATE TABLE IF NOT EXISTS outbox (
                    id INTEGER PRIMARY KEY, topic TEXT NOT NULL REFERENCES topics(id),
                    kind TEXT NOT NULL, text TEXT NOT NULL, reply_to INTEGER,
                    delivered INTEGER NOT NULL DEFAULT 0, telegram_message INTEGER,
                    attempts INTEGER NOT NULL DEFAULT 0, next_attempt REAL NOT NULL DEFAULT 0,
                    reply_markup TEXT, image TEXT, edit_message INTEGER,
                    retired INTEGER NOT NULL DEFAULT 0, reaction_desired TEXT, reaction_sent TEXT,
                    reaction_state TEXT NOT NULL DEFAULT 'sent', reaction_retry REAL NOT NULL DEFAULT 0,
                    reaction_attempts INTEGER NOT NULL DEFAULT 0, reaction_first_failed REAL,
                    as_document INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL DEFAULT 0,
                    image_source TEXT, task INTEGER, sender TEXT, retry_scheduled REAL NOT NULL DEFAULT 0,
                    reply_quote TEXT, album_parent INTEGER, stream TEXT);
                CREATE TABLE IF NOT EXISTS outbox_uploads (
                    outbox INTEGER PRIMARY KEY REFERENCES outbox(id) ON DELETE CASCADE, error TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS outbox_media (
                    outbox INTEGER NOT NULL REFERENCES outbox(id) ON DELETE CASCADE, position INTEGER NOT NULL,
                    kind TEXT NOT NULL CHECK(kind IN ('photo','video')), path TEXT NOT NULL, cover TEXT,
                    start_timestamp INTEGER, telegram_message INTEGER, PRIMARY KEY(outbox,position));
                CREATE INDEX IF NOT EXISTS outbox_media_messages ON outbox_media(telegram_message)
                    WHERE telegram_message IS NOT NULL;
                CREATE TABLE IF NOT EXISTS attachments (
                    id INTEGER PRIMARY KEY, topic TEXT NOT NULL REFERENCES topics(id),
                    message INTEGER NOT NULL, file_id TEXT NOT NULL, mime TEXT NOT NULL,
                    size INTEGER, group_id TEXT, path TEXT, created REAL NOT NULL,
                    name TEXT, error TEXT, kind TEXT, duration INTEGER, UNIQUE(topic,message));
                CREATE TABLE IF NOT EXISTS service_requests (
                    id INTEGER PRIMARY KEY, op TEXT NOT NULL, params TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'queued', result TEXT,
                    created REAL NOT NULL, updated REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS cli_calls (
                    id INTEGER PRIMARY KEY, created REAL NOT NULL, op TEXT NOT NULL,
                    from_name TEXT, topic TEXT, state TEXT NOT NULL, process TEXT);
                CREATE TABLE IF NOT EXISTS envelopes (
                    id INTEGER PRIMARY KEY, name TEXT NOT NULL, reason TEXT NOT NULL, consumer TEXT NOT NULL,
                    task INTEGER REFERENCES tasks(id), topic TEXT NOT NULL REFERENCES topics(id),
                    token_hash TEXT, chat INTEGER, card_outbox INTEGER,
                    state TEXT NOT NULL CHECK(state IN ('open','armed','filled','superseded','cancelled','expired','revoked')),
                    created REAL NOT NULL, expires REAL NOT NULL, armed_at REAL, filled_at REAL,
                    length INTEGER, fingerprint TEXT, updated REAL NOT NULL, arm_thread INTEGER,
                    prompt_effect INTEGER, prompt_message INTEGER, prompt_date INTEGER);
                CREATE TABLE IF NOT EXISTS envelope_cards (
                    outbox INTEGER PRIMARY KEY REFERENCES outbox(id), envelope INTEGER NOT NULL REFERENCES envelopes(id));
                CREATE TABLE IF NOT EXISTS envelope_events (
                    id INTEGER PRIMARY KEY, envelope INTEGER REFERENCES envelopes(id), name TEXT,
                    event TEXT NOT NULL CHECK(event IN ('ask','arm','fill','reject','use','cancel','expire','revoke','delete_failed')),
                    reason TEXT, worker INTEGER REFERENCES workers(id), source TEXT, created REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS envelope_effects (
                    id INTEGER PRIMARY KEY, envelope INTEGER REFERENCES envelopes(id),
                    kind TEXT NOT NULL CHECK(kind IN ('delete','reply')), chat INTEGER NOT NULL,
                    message INTEGER, text TEXT, attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt REAL NOT NULL DEFAULT 0,
                    state TEXT NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','done','failed')),
                    created REAL NOT NULL, thread INTEGER, retry INTEGER NOT NULL DEFAULT 0,
                    retry_scheduled REAL NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS problems (
                    id INTEGER PRIMARY KEY, created REAL NOT NULL, area TEXT NOT NULL, code TEXT NOT NULL,
                    detail TEXT, topic TEXT, task INTEGER, worker INTEGER, message INTEGER, attachment INTEGER);
                CREATE TABLE IF NOT EXISTS sweep_failures (
                    sweep TEXT NOT NULL, item TEXT NOT NULL, failures INTEGER NOT NULL, since REAL NOT NULL,
                    failed REAL NOT NULL, retry REAL NOT NULL, detail TEXT, PRIMARY KEY(sweep, item));
                CREATE TABLE IF NOT EXISTS host_log_hosts (
                    name TEXT PRIMARY KEY, worker INTEGER NOT NULL REFERENCES workers(id));
                CREATE INDEX IF NOT EXISTS host_log_hosts_worker ON host_log_hosts(worker);
                CREATE INDEX IF NOT EXISTS host_log_receipts ON service_requests(json_extract(params,'$.worker'),op)
                    WHERE op IN ('workers.steer','workers.goal');
                CREATE INDEX IF NOT EXISTS settings_host_refs ON settings(key) WHERE substr(key,-5)='_host';
                CREATE TABLE IF NOT EXISTS task_stamps (
                    id INTEGER PRIMARY KEY, task INTEGER NOT NULL REFERENCES tasks(id),
                    stage TEXT NOT NULL CHECK(stage IN ('ready','reviewed','ci','merged','live')),
                    created REAL NOT NULL, iteration INTEGER NOT NULL DEFAULT 0 CHECK(iteration>=0));
                CREATE INDEX IF NOT EXISTS task_stamps_task ON task_stamps(task,id);
                CREATE INDEX IF NOT EXISTS task_stamps_created ON task_stamps(created);
                CREATE TABLE IF NOT EXISTS close_items (
                    id INTEGER PRIMARY KEY, task INTEGER NOT NULL REFERENCES tasks(id), k INTEGER NOT NULL,
                    kind TEXT NOT NULL CHECK(kind IN ('decision','open')), text TEXT NOT NULL, why TEXT,
                    state TEXT CHECK(state IN ('open','promoted','dismissed')), job INTEGER REFERENCES tasks(id), settled REAL,
                    created REAL);
                CREATE INDEX IF NOT EXISTS close_items_task ON close_items(task,k);
                CREATE TABLE IF NOT EXISTS task_journal (
                    id INTEGER PRIMARY KEY, task INTEGER NOT NULL REFERENCES tasks(id), at TEXT, "by" TEXT,
                    kind TEXT NOT NULL, text TEXT NOT NULL, extra TEXT);
                CREATE INDEX IF NOT EXISTS task_journal_task ON task_journal(task,kind,id);
                CREATE TABLE IF NOT EXISTS worker_ledger_pending (
                    message INTEGER PRIMARY KEY REFERENCES messages(id), worker INTEGER NOT NULL REFERENCES workers(id),
                    attempted REAL NOT NULL DEFAULT 0);
            """ + land_requests.SCHEMA
            version = self.db.execute('PRAGMA user_version').fetchone()[0]
            upgrade = version < SCHEMA_VERSION and self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tasks'").fetchone() is not None
            if upgrade:
                self._require_floor()
            for statement in schema.split(';'):
                if statement.strip():
                    self.db.execute(statement)
            for table in ('outbox', 'envelope_effects'):
                if 'retry_scheduled' not in self._columns(table):
                    self.db.execute('ALTER TABLE %s ADD COLUMN retry_scheduled REAL NOT NULL DEFAULT 0' % table)
            if 'reply_quote' not in self._columns('outbox'):
                self.db.execute('ALTER TABLE outbox ADD COLUMN reply_quote TEXT')
            if 'album_parent' not in self._columns('outbox'):
                self.db.execute('ALTER TABLE outbox ADD COLUMN album_parent INTEGER')
            if 'holder' not in self._columns('land_requests'):
                self.db.execute('ALTER TABLE land_requests ADD COLUMN ' + land_requests.HOLDER_COLUMN)
            for column in WORKER_PROVENANCE:
                if column.split()[0] not in self._columns('workers'):
                    self.db.execute('ALTER TABLE workers ADD COLUMN ' + column)
            for event in ('INSERT', 'UPDATE OF status'):
                self.db.execute('''CREATE TRIGGER IF NOT EXISTS worker_temp_%s AFTER %s ON workers
                    WHEN NEW.status IN ('done','interrupted') BEGIN
                    INSERT INTO worker_temp_state(worker,finished,pending,epoch) VALUES (NEW.id,1,1,1)
                    ON CONFLICT(worker) DO UPDATE SET finished=1,pending=1,retry_at=0,attempts=0,
                        epoch=worker_temp_state.epoch+1;
                    END''' % ('insert' if event == 'INSERT' else 'finish', event))
            self.db.execute('UPDATE worker_temp_state SET pending=1 WHERE pending=2')
            usage_events = extension.optional('usage_events')
            if usage_events is not None:
                usage_events.install(self)
            from .session_storage import install as install_session_storage
            install_session_storage(self)
            from .records_keep import install_keep
            install_keep(self)
            from .waits import install_schema as install_waits
            install_waits(self)
            from .lifecycle import install_schema as install_job_lifecycle
            install_job_lifecycle(self)
            self.db.execute('''CREATE TABLE IF NOT EXISTS parent_reply_turns (
                host TEXT NOT NULL, turn TEXT NOT NULL, provider TEXT NOT NULL,
                topic TEXT NOT NULL REFERENCES topics(id) ON UPDATE CASCADE, outbox_start INTEGER NOT NULL,
                messages TEXT NOT NULL, checked INTEGER NOT NULL DEFAULT 0 CHECK(checked IN (0,1)),
                outbox INTEGER REFERENCES outbox(id), PRIMARY KEY(host,turn))''')
            self.db.execute('CREATE INDEX IF NOT EXISTS parent_reply_outbox ON parent_reply_turns(outbox)')
            self.db.execute('''CREATE TABLE IF NOT EXISTS parent_reply_owners (
                message INTEGER PRIMARY KEY REFERENCES messages(id), host TEXT NOT NULL, turn TEXT NOT NULL,
                FOREIGN KEY(host,turn) REFERENCES parent_reply_turns(host,turn))''')
            self.db.execute('CREATE INDEX IF NOT EXISTS parent_reply_owner_turn ON parent_reply_owners(host,turn)')
            from .parent_streams import install as install_streams
            install_streams(self)
            for statement in (
                'CREATE UNIQUE INDEX IF NOT EXISTS messages_telegram ON messages(topic,telegram_message) WHERE telegram_message IS NOT NULL',
                'CREATE INDEX IF NOT EXISTS messages_workers ON messages(source_worker)',
                'CREATE INDEX IF NOT EXISTS messages_batches ON messages(batch_id) WHERE batch_id IS NOT NULL',
                "CREATE INDEX IF NOT EXISTS messages_pending ON messages(id) WHERE delivered='pending'",
                'CREATE UNIQUE INDEX IF NOT EXISTS messages_envelopes ON messages(source_envelope) WHERE source_envelope IS NOT NULL',
                'CREATE INDEX IF NOT EXISTS workers_tasks ON workers(task,id)',
                'CREATE INDEX IF NOT EXISTS workers_states ON workers(status,id)',
                'CREATE INDEX IF NOT EXISTS workers_task_status ON workers(task,status)',
                'CREATE INDEX IF NOT EXISTS service_requests_states ON service_requests(state,id)',
                'CREATE INDEX IF NOT EXISTS attachment_groups ON attachments(topic,group_id)',
                'CREATE INDEX IF NOT EXISTS outbox_messages ON outbox(telegram_message,topic) WHERE delivered=1',
                "CREATE INDEX IF NOT EXISTS outbox_pending_envelope_edits ON outbox(edit_message) WHERE delivered=0 AND kind='envelope' AND edit_message IS NOT NULL",
                'CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(id) WHERE delivered=0',
                'CREATE INDEX IF NOT EXISTS outbox_topic_pending ON outbox(topic,id) WHERE delivered=0',
                "CREATE UNIQUE INDEX IF NOT EXISTS envelopes_live_name ON envelopes(name) WHERE state IN ('open','armed')",
                "CREATE UNIQUE INDEX IF NOT EXISTS envelopes_filled_name ON envelopes(name) WHERE state='filled'",
                'CREATE UNIQUE INDEX IF NOT EXISTS envelopes_token ON envelopes(token_hash) WHERE token_hash IS NOT NULL',
                "CREATE INDEX IF NOT EXISTS envelope_retry_messages ON envelope_effects(chat,message) WHERE kind='reply' AND retry=1 AND message IS NOT NULL",
                'CREATE INDEX IF NOT EXISTS problems_created ON problems(created)',
            ):
                self.db.execute(statement)
            if upgrade:
                self._retire()
            if version < SCHEMA_VERSION:
                self.db.execute('PRAGMA user_version=%d' % SCHEMA_VERSION)
            problems = self.db.execute('PRAGMA foreign_key_check').fetchall()
            if problems:
                raise sqlite3.IntegrityError('Migration left invalid foreign keys')
            self.db.commit()
        except Exception:
            self.db.rollback()
            self.db.execute('PRAGMA foreign_keys=ON')
            self.db.close()
            raise
        finally:
            elapsed = time.monotonic() - started if started is not None else 0
            if elapsed >= 5:
                logger.warning('slow store initialization seconds=%.3f pid=%s', elapsed, os.getpid())
        self.db.execute('PRAGMA foreign_keys=ON')

    def _new_task_uid(self):
        while True:
            uid = secrets.token_hex(4)
            if not self.db.execute('SELECT 1 FROM tasks WHERE uid=?', (uid,)).fetchone():
                return uid

    def _require_floor(self):
        """Refuse a schema older than the upgrade floor: its one-time migrations no longer ship."""
        missing = [table + '.' + column for table, columns in FLOOR.items() for column in columns
                   if column not in self._columns(table)]
        if missing or self.db.execute("""SELECT 1 FROM tasks WHERE uid IS NULL OR record_path IS NULL
                OR status NOT IN ('open','interrupted','waiting','done','dropped') LIMIT 1""").fetchone():
            raise RuntimeError(
                'state.sqlite in %s is older than this Torii can upgrade (%s). Start Torii with a new state directory and '
                'rebuild it from the old records: python3 -m coordinator --state-dir <new state> records restore '
                '--source %s' % (self.directory, ', '.join(missing) or 'jobs without an id or with a retired status',
                                 self.directory / 'records'))

    def _retire(self):
        """Drop the tables, triggers, columns, settings and sweep failures of retired features, once."""
        for name in RETIRED_TRIGGERS:
            self.db.execute('DROP TRIGGER IF EXISTS ' + name)
        for name in RETIRED_TABLES:
            self.db.execute('DROP TABLE IF EXISTS ' + name)
        if sqlite3.sqlite_version_info >= (3, 35, 0):
            for table, columns in RETIRED_COLUMNS.items():
                for column in columns & self._columns(table):
                    self.db.execute('ALTER TABLE %s DROP COLUMN %s' % (table, column))
        self.db.execute('DELETE FROM settings WHERE key IN (%s) OR %s' % (
            ','.join('?' * len(RETIRED_SETTINGS)), ' OR '.join(['key GLOB ?'] * len(RETIRED_SETTING_PATTERNS))),
            RETIRED_SETTINGS + RETIRED_SETTING_PATTERNS)
        self.db.execute('DELETE FROM sweep_failures WHERE sweep IN (%s)' % ','.join('?' * len(RETIRED_SWEEPS)), RETIRED_SWEEPS)

    def chat(self):
        return self.get('group')

    def _columns(self, table):
        return {row['name'] for row in self.db.execute('PRAGMA table_info(' + table + ')')}

    def close(self):
        storage = getattr(self, '_worker_storage', None)
        if storage is not None:
            storage.close()
        self.db.close()

    def backup_for_restart(self):
        return restart_backup.save(self.db, self.directory / 'backups')

    def get(self, key, default=None):
        row = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def put(self, key, value):
        previous = self.get(key) if key.endswith('_host') else None
        self.db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (key, json.dumps(value)))
        if isinstance(previous, dict) and previous.get('id') != (value or {}).get('id'):
            self.host_logs_changed(host=previous['id'])

    def host_log_register(self, name, worker):
        self.host_log_register_many(((name, worker),))

    def host_log_register_many(self, hosts):
        with self.db:
            self.db.executemany('''INSERT OR IGNORE INTO host_log_hosts(name,worker)
                SELECT ?,id FROM workers WHERE id=?''', hosts)

    def host_logs_changed(self, **target):
        from .host_logs import REQUEST
        params = json.dumps(target, sort_keys=True)
        if not self.db.execute("SELECT 1 FROM service_requests WHERE op=? AND params=? AND state='queued'",
                               (REQUEST, params)).fetchone():
            now = time.time()
            self.db.execute('INSERT INTO service_requests(op,params,created,updated) VALUES (?,?,?,?)',
                            (REQUEST, params, now, now))

    def pairing_code(self):
        code = secrets.token_urlsafe(18)
        with self.db:
            self.put("pairing", {"hash": hashlib.sha256(code.encode()).hexdigest(),
                                 "expires": time.time() + 1800})
        return code

    def envelope_event(self, envelope, name, event, reason=None, worker=None, source=None):
        """Insert one audit row. The caller owns the transaction."""
        self.db.execute('''INSERT INTO envelope_events(envelope,name,event,reason,worker,source,created)
            VALUES (?,?,?,?,?,?,?)''', (envelope, name, event, reason, worker, source, time.time()))

    def topic(self, topic_id):
        row = self.db.execute("SELECT * FROM topics WHERE id=?", (topic_id,)).fetchone()
        return dict(row) if row else None

    @contextmanager
    def transaction(self):
        nested = self.db.in_transaction
        self.db.open_change('BEGIN IMMEDIATE')
        started = time.monotonic()
        try:
            yield
        except BaseException:
            self.db.close_change(False)
            raise
        else:
            self.db.close_change(True)
        finally:
            elapsed = time.monotonic() - started
            if not nested and elapsed >= 5:
                import sys
                caller = sys._getframe(2)
                logger.warning('slow transaction seconds=%.3f caller=%s:%s function=%s pid=%s',
                               elapsed, Path(caller.f_code.co_filename).name, caller.f_lineno,
                               caller.f_code.co_name, os.getpid())

    def committed(self):
        """Write the records of jobs closed by the transaction that just committed."""
        pending, self.record_pending = self.record_pending, set()
        if pending:
            from .records_documents import write_closes
            write_closes(self, task_ids=pending)

    def topics(self):
        return [dict(r) for r in self.db.execute("SELECT * FROM topics ORDER BY id")]

    def wait_hook(self, code, action, *args, **kwargs):
        try:
            with self.transaction():
                return action(*args, **kwargs)
        except Exception as error:
            problems.record(self, 'waits', code, sweeps.describe(error), limit=sweeps.DETAIL)
            return None

    def task_create(self, topic, title, worktree=None, notes=None, secrets=None, origin=None, finish=None, parent=None, blocked_by=()):
        if not self.topic(topic):
            raise ValueError('Unknown channel')
        if not isinstance(title, str) or not title.strip():
            raise ValueError('Job title is required')
        if finish is None:
            finish = finish_default(self, topic)
        if finish is not None and finish not in FINISHES:
            raise ValueError('Job finish must be merged, live, answered, or delivered')
        if parent is not None and (type(parent) is not int or not self.task_get(parent)):
            raise ValueError('Unknown parent job')
        now = time.time()
        with self.transaction():
            if self.get('topic_lifecycle:' + topic):
                raise ValueError('This chat is closing or closed')
            for blocker in blocked_by:
                if type(blocker) is not int or not self.task_get(blocker):
                    raise ValueError('Unknown blocking job')
            task_id = self.db.execute('SELECT COALESCE(MAX(id),0)+1 FROM tasks').fetchone()[0]
            number = self.db.execute('SELECT COALESCE(MAX(number),0)+1 FROM tasks WHERE topic=?', (topic,)).fetchone()[0]
            task = dict(id=task_id, topic=topic, number=number, title=title.strip(), status='open',
                        notes=notes, origin=origin, created=now, updated=now, finish=finish, parent=parent,
                        uid=self._new_task_uid(), pr=None)
            record_path = str(records_journal.path(self.directory, task).relative_to(self.directory))
            row = self.db.execute('''INSERT INTO tasks(id,topic,number,title,worktree,notes,secrets,origin,created,updated,finish,parent,uid,record_path)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                                  (task_id, topic, number, title.strip(), worktree, notes,
                                   json.dumps(secrets) if secrets else None, origin, now, now, finish, parent,
                                   task['uid'], record_path))
            self.db.executemany("INSERT INTO task_links(task,target,kind) VALUES (?,?,'blocked_by')",
                                [(task_id, blocker) for blocker in set(blocked_by)])
            records_journal.add_refs(self, task_id, records_journal.folder_refs(title + '\n' + (notes or '')))
            self.db.execute('''INSERT INTO task_iterations(task,k,opened,opened_by,origin)
                VALUES (?,0,?,'create',?)''', (row.lastrowid, now, origin))
            from .reactions import set_desired
            set_desired(self, origin, '👀')
        from .workspaces import scratch
        scratch(self, row.lastrowid, create=True)
        return self.task_get(row.lastrowid)

    @staticmethod
    def validate_task_pr(pr):
        if (not isinstance(pr, str) or not PR.fullmatch(pr) or len(pr) > 200
                or PR.fullmatch(pr).group(1).split('/')[-1] in ('.', '..')):
            raise ValueError('pr must be a GitHub pull request URL.')

    def task_update(self, task_id, by='torii', **fields):
        with self.transaction():
            return self._task_update(task_id, by, **fields)

    def task_note(self, task_id, text, by='torii', blob=True):
        """Record one note in the job journal, in the same transaction. With blob, also append it to tasks.notes.
        Without blob, the note is the caller's only copy, so a long note raises.
        A note by Torii itself is housekeeping: it goes to tasks.notes and the log, never to the journal."""
        text = text.strip() if isinstance(text, str) else ''
        if not text:
            raise ValueError('Job note must not be empty')
        if not blob and len(text) > records_journal.NOTE_LIMIT:
            raise ValueError('A note has at most %d characters (this one has %d). Put the text in results/ and note the path.'
                             % (records_journal.NOTE_LIMIT, len(text)))
        with self.transaction():
            task = self.task_get(task_id)
            if not task:
                raise ValueError('Unknown job')
            now = time.time()
            records_journal.add_refs(self, task_id, records_journal.folder_refs(text))
            if blob:
                self.task_row_write(task_id, {'notes': (task['notes'] + '\n' if task['notes'] else '') + text})
            else:
                self.db.execute('UPDATE tasks SET updated=? WHERE id=?', (now, task_id))
            if by == 'torii' and blob:
                logger.info('Job %s note: %s', task_id, records_journal.clip(text, 300))
                return dict(at=records_format.timestamp(now), by=by, kind='note', text=text, task=task_id, redacted=0)
            clean, count = records_journal.scrub(self, records_journal.clip(text))
            entry = dict(at=records_format.timestamp(now), by=by, kind='note', text=clean)
            row = records_journal.journal_add(self, task_id, [entry])
        return dict(entry, task=task_id, id=row, redacted=count)

    def task_row_write(self, task_id, fields):
        if not self.db.in_transaction:
            self.db.execute('BEGIN IMMEDIATE')
        assignments = ','.join(name + '=?' for name in fields)
        self.db.execute('UPDATE tasks SET ' + assignments + ' WHERE id=?', (*fields.values(), task_id))
        if fields.get('status') in records_documents.CLOSED:
            self.record_pending.add(task_id)

    def _task_update(self, task_id, by, **fields):
        allowed = {'title', 'status', 'worktree', 'notes', 'note', 'secrets', 'stage', 'pr', 'finish', 'summary', 'decisions', 'open'}
        if not fields or set(fields) - allowed:
            raise ValueError('Unknown job field')
        if 'note' in fields and 'notes' in fields:
            raise ValueError('Use either note or notes, not both')
        if 'note' in fields and not fields['note'].strip():
            raise ValueError('Job note must not be empty')
        stage = fields.pop('stage', None)
        if stage is not None and stage not in STAGES:
            raise ValueError('Job stage must be ready, reviewed, ci, merged, or live')
        if 'status' in fields and fields['status'] not in ('open', 'done', 'dropped'):
            raise ValueError('Job status must be open, done, or dropped')
        if 'title' in fields and (not isinstance(fields['title'], str) or not fields['title'].strip()):
            raise ValueError('Job title is required')
        task = self.task_get(task_id)
        if not task:
            raise ValueError('Unknown job')
        if task['status'] == 'waiting' and fields.get('status') == 'open':
            raise ValueError('Use workers.spawn or pending.fire to reopen a waiting job.')
        if 'finish' in fields:
            if task['status'] != 'open':
                raise ValueError('Job finish can change only while the job is open')
            if fields['finish'] is not None and fields['finish'] not in FINISHES:
                raise ValueError('Job finish must be merged, live, answered, or delivered')
        if 'pr' in fields:
            self.validate_task_pr(fields['pr'])
            fields['pr_claimed'] = 1
        reason = fields.pop('note', None)
        summary = fields.pop('summary', None)
        structured = 'decisions' in fields or 'open' in fields
        items = [('decision', item['decision'], item['why']) for item in fields.pop('decisions', None) or ()] + [
            ('open', text, None) for text in fields.pop('open', None) or ()]
        if (summary is not None or structured) and fields.get('status') not in ('done', 'dropped'):
            raise ValueError('delivered, decisions and open go with status=done or dropped.')
        current = self.task_get(task_id) if summary is not None or structured else None
        if current and current['status'] == fields['status'] and summary != self.task_iterations(task_id)[-1]['summary']:
            raise ValueError('This job is already %s, so the close was not saved. To change it, reopen the job with '
                             'tasks.update status=open, then close it again.' % fields['status'])
        if summary is not None and len(summary) > records_documents.SUMMARY_LIMIT:
            raise ValueError('delivered has at most %d characters (this one has %d). Put the rest in results/ and name the path.'
                             % (records_documents.SUMMARY_LIMIT, len(summary)))
        if 'title' in fields:
            fields['title'] = fields['title'].strip()
        if 'secrets' in fields:
            fields['secrets'] = json.dumps(fields['secrets']) if fields['secrets'] else None
        fields['updated'] = time.time()
        with self.transaction():
            entry = self.task_note(task_id, reason, by) if reason is not None else {}
            if fields.get('notes'):
                records_journal.add_refs(self, task_id, records_journal.folder_refs(fields['notes']))
            self.task_row_write(task_id, fields)
            if stage is not None:
                self.db.execute('INSERT INTO task_stamps(task,stage,created,iteration) VALUES (?,?,?,?)',
                                (task_id, stage, fields['updated'], task['iteration']))
            if 'status' in fields and fields['status'] != task['status']:
                closed = fields['status'] in ('done', 'dropped')
                if task['status'] in records_documents.CLOSED and not closed:
                    self.db.execute('''INSERT INTO task_iterations(task,k,opened,opened_by) VALUES (?,?,?,'coordinator')''',
                                    (task_id, task['iteration'] + 1, fields['updated']))
                    self.db.execute('UPDATE tasks SET iteration=?,reason=NULL WHERE id=?', (task['iteration'] + 1, task_id))
                else:
                    self.db.execute('''UPDATE task_iterations SET closed=?,outcome=?,reason=?,summary=COALESCE(?,summary)
                        WHERE task=? AND k=?''', (fields['updated'] if closed else None, fields['status'] if closed else None,
                                                 reason if closed else None, summary, task_id, task['iteration']))
                if summary:
                    records_journal.add_refs(self, task_id, records_journal.refs_in(summary))
                if closed and items:
                    self.db.executemany('INSERT INTO close_items(task,k,kind,text,why,state) VALUES (?,?,?,?,?,?)',
                                        ((task_id, task['iteration'], kind, text, why, 'open' if kind == 'open' else None)
                                         for kind, text, why in items))
                from .reactions import set_desired
                set_desired(self, task['origin'], {'open': '👀', 'done': '👌', 'dropped': None}[fields['status']])
                current = self.task_iterations(task_id)[-1]
                if current['origin'] != task['origin']:
                    set_desired(self, current['origin'], {'open': '👀', 'done': '👌', 'dropped': None}[fields['status']])
            if fields.get('status') == 'done' and task['status'] != 'done':
                replaced = self.db.execute("""SELECT t.id,t.topic FROM task_links l JOIN tasks t ON t.id=l.target
                    WHERE l.task=? AND l.kind='replaces' ORDER BY t.id""", (task_id,)).fetchall()
                if replaced:
                    text = 'Job %d is done. Close the replaced jobs: %s.' % (
                        task_id, ', '.join(str(row['id']) for row in replaced))
                    for topic in {task['topic']} | {row['topic'] for row in replaced}:
                        self.message_event(topic, text)
            if fields.get('status') in ('done', 'dropped'):
                cancelled = self.db.execute("""SELECT * FROM workers WHERE task=?
                    AND status IN ('queued','waiting_for_secret','waiting_for_quota')""", (task_id,)).fetchall()
                self.db.execute("""UPDATE workers SET status='interrupted',updated=?
                    WHERE task=? AND status IN ('queued','waiting_for_secret','waiting_for_quota')""",
                    (time.time(), task_id))
                if self.get('session_delete', False) is True:
                    for worker in cancelled:
                        if worker['result'] is not None:
                            continue
                        result = {}
                        result.update(success=False, session_id=worker['session'], failure_code='owner_stopped',
                                      error='The job closed before this worker completed.')
                        self.worker_complete(worker['id'], result, 'interrupted')
                self.host_logs_changed(task=task_id)
                self.wait_hook('round-end-failed', self.wait_end_blocking, task_id, fields['status'])
                self.wait_hook('job-trigger-failed', self.wait_task_changed, task_id, fields['status'])
            self.wait_hook('card-refresh-failed', self.refresh_owner_waiting)
        updated = self.task_get(task_id)
        return dict(updated, land_stops=entry['land_stops']) if 'land_stops' in entry else updated

    def _task(self, row):
        task = dict(row)
        task['blocked_by'] = [item[0] for item in self.db.execute(
            "SELECT target FROM task_links WHERE task=? AND kind='blocked_by' ORDER BY target", (task['id'],))]
        task['secrets'] = json.loads(task['secrets']) if task.get('secrets') else []
        return task

    def task_link(self, task_id, target, kind, remove=False):
        if kind not in ('blocked_by', 'related', 'discovered_from', 'replaces'):
            raise ValueError('Unknown link kind')
        with self.transaction():
            if not self.task_get(task_id) or not self.task_get(target):
                raise ValueError('Unknown job')
            if task_id == target:
                raise ValueError('A job cannot link to itself')
            if not remove and kind == 'blocked_by':
                cycle = self.db.execute("""WITH RECURSIVE ancestors(id) AS (
                    SELECT ? UNION SELECT l.target FROM task_links l JOIN ancestors a ON l.task=a.id
                    WHERE l.kind='blocked_by') SELECT 1 FROM ancestors WHERE id=?""", (target, task_id)).fetchone()
                if cycle:
                    raise ValueError('A blocking link cannot create a cycle')
            if remove:
                self.db.execute('DELETE FROM task_links WHERE task=? AND target=? AND kind=?', (task_id, target, kind))
            else:
                self.db.execute('INSERT OR IGNORE INTO task_links VALUES (?,?,?)', (task_id, target, kind))

    def task_get(self, task_id):
        row = self.db.execute('SELECT * FROM tasks WHERE id=?', (task_id,)).fetchone()
        return self._task(row) if row else None

    def task_iterations(self, task_id):
        return [dict(row) for row in self.db.execute(
            'SELECT * FROM task_iterations WHERE task=? ORDER BY k', (task_id,))]

    def tasks_list(self, topic=None, status=None):
        if status is not None and status not in ('open', 'interrupted', 'waiting', 'done', 'dropped'):
            raise ValueError('Unknown job status')
        return [self._task(row) for row in self.db.execute(
            'SELECT * FROM tasks WHERE (? IS NULL OR topic=?) AND (? IS NULL OR status=?) ORDER BY topic,number',
            (topic, topic, status, status))]

    def message_save(self, topic, kind, text, telegram_message=None, images=None, reacted_to=None, *, notice_rows=()):
        if kind not in ('owner', 'forwarded', 'worker_result', 'restarted', 'callback', 'secret_filled', 'event'):
            raise ValueError('Unknown message kind')
        if not self.topic(topic):
            raise ValueError('Unknown channel')
        now = time.time()
        encoded = json.dumps(images) if images is not None else None
        with self.db:
            self.db.execute('''INSERT OR IGNORE INTO messages
                (topic,kind,telegram_message,text,images,reacted_to,reaction_state,created,updated) VALUES (?,?,?,?,?,?,'sent',?,?)''',
                            (topic, kind, telegram_message, text, encoded, reacted_to, now, now))
            row = self.db.execute('''SELECT * FROM messages WHERE topic=? AND telegram_message=?''',
                                  (topic, telegram_message)).fetchone() if telegram_message is not None else None
            if row is None:
                row = self.db.execute('SELECT * FROM messages WHERE id=last_insert_rowid()').fetchone()
            if notice_rows:
                self.put('restart_notice:' + topic, {'id': row['id'], 'rows': notice_rows})
        return dict(row)

    def messages_pending(self):
        return [dict(row) for row in self.db.execute(
            "SELECT * FROM messages WHERE delivered='pending' ORDER BY id")]

    def message_secret_filled(self, topic, envelope, text):
        now = time.time()
        self.db.execute('''INSERT OR IGNORE INTO messages
            (topic,kind,text,source_envelope,created,updated) VALUES (?,'secret_filled',?,?,?,?)''',
                        (topic, text, envelope, now, now))
        row = self.db.execute('SELECT * FROM messages WHERE source_envelope=?', (envelope,)).fetchone()
        self.wait_hook('secret-trigger-failed', self.wait_secret_filled, topic, row['id'])
        return dict(row)

    def message_event(self, topic, text, from_name=None, preview=True, source_worker=None):
        """Post an event to a topic, and echo a Telegram note when from_name and event_notes are set."""
        if not self.db.in_transaction:
            with self.db:
                self.db.execute('BEGIN IMMEDIATE')
                return self.message_event(topic, text, from_name, preview, source_worker)
        if not self.topic(topic):
            raise ValueError('Unknown channel')
        now = time.time()
        self.db.execute("INSERT INTO messages(topic,kind,text,created,updated,from_name,source_worker) VALUES (?,'event',?,?,?,?,?)",
                        (topic, text, now, now, from_name, source_worker))
        event = dict(self.db.execute('SELECT * FROM messages WHERE id=last_insert_rowid()').fetchone())
        if preview and from_name is not None and self.get('event_notes', False) is True and not self.get('topic_lifecycle:' + topic):
            note = note_text(self, from_name, text)
            if note is not None:
                self.db.execute("INSERT INTO outbox(topic,kind,text) VALUES (?,'local-note',?)", (topic, note))
        return event

    def record_cli_call(self, op, from_name, topic, state, process):
        with self.db:
            if not self.db.in_transaction:
                self.db.execute('BEGIN IMMEDIATE')
            self.db.execute('INSERT INTO cli_calls(created,op,from_name,topic,state,process) VALUES (?,?,?,?,?,?)',
                            (time.time(), op, from_name, topic, state, process))
            self.db.execute('DELETE FROM cli_calls WHERE id NOT IN (SELECT id FROM cli_calls ORDER BY id DESC LIMIT ?)',
                            (CLI_CALL_LIMIT,))

    def message_sending(self, message_id):
        with self.db:
            cursor = self.db.execute("UPDATE messages SET delivered='sent',updated=? WHERE id=? AND delivered='pending'",
                                     (time.time(), message_id))
        return bool(cursor.rowcount)

    def message_batch_ids(self, message_ids):
        return {row['id']: row['batch_id'] or row['id'] for message_id in message_ids
                for row in self.db.execute('SELECT id,batch_id FROM messages WHERE id=?', (message_id,))}

    def message_batch_rows(self, message_id):
        saved = self.db.execute('SELECT batch_id FROM messages WHERE id=?', (message_id,)).fetchone()
        if saved is None or saved['batch_id'] is None:
            return {message_id}
        anchor = saved['batch_id']
        return {row[0] for row in self.db.execute(
            'SELECT id FROM messages WHERE batch_id=? OR id=?', (anchor, anchor))}

    def reconcile_message_batches(self):
        pending = self.messages_pending()
        if all(row['batch_id'] is None for row in pending):
            return pending
        with self.transaction():
            pending = self.messages_pending()
            batches = {}
            for row in pending:
                if row['batch_id'] is not None:
                    batches.setdefault(row['batch_id'], set()).add(row['id'])
            partial = {anchor for anchor, members in batches.items() if members != self.message_batch_rows(anchor)}
            self.db.executemany("UPDATE messages SET batch_id=NULL WHERE batch_id=? AND delivered='pending'",
                                [(anchor,) for anchor in partial])
            for row in pending:
                if row['batch_id'] in partial:
                    row['batch_id'] = None
        return pending

    def message_batch_sending(self, message_ids):
        if not message_ids:
            return False
        anchor = message_ids[0]
        with self.transaction():
            rows = [self.db.execute('SELECT id,delivered,batch_id FROM messages WHERE id=?', (message_id,)).fetchone()
                    for message_id in message_ids]
            if len(set(message_ids)) != len(rows) or any(row is None or row['delivered'] != 'pending' for row in rows):
                return False
            assigned = {row['batch_id'] for row in rows if row['batch_id'] is not None}
            if assigned and (assigned != {anchor} or self.message_batch_rows(anchor) != set(message_ids)):
                return False
            if not assigned:
                self.db.execute('UPDATE messages SET batch_id=NULL WHERE batch_id=?', (anchor,))
            self.db.executemany("UPDATE messages SET delivered='sent',batch_id=?,updated=? WHERE id=?",
                                [(anchor, time.time(), message_id) for message_id in message_ids])
        return True

    def messages_delivered(self, message_ids, receipt, *, settle_notices=True, sent_only=False):
        message_ids = tuple(message_ids)
        state = ('uncertain' if receipt == 'uncertain' or
                 isinstance(receipt, dict) and receipt.get('status') == 'uncertain' else 'received')
        saved = receipt if isinstance(receipt, str) else json.dumps(receipt)
        with self.db:
            if state == 'uncertain':
                self.uncover_lapsed_notice_rows()
            self.db.executemany('''UPDATE messages SET delivered=?,receipt=?,updated=?
                WHERE id=? AND (delivered='sent' OR (? AND delivered='pending'))''',
                                [(state, saved, time.time(), message_id, not sent_only) for message_id in message_ids])
            if receipt == 'written' and settle_notices:
                self.settle_restart_notices(message_ids)

    def requeue_messages(self, message_ids):
        if not message_ids:
            return
        with self.transaction():
            self.db.executemany("""UPDATE messages SET delivered='pending',receipt=NULL,updated=?
                WHERE id=? AND delivered IN ('sent','received','uncertain') AND receipt IS NOT 'prepare_failed'""",
                                [(time.time(), message_id) for message_id in message_ids])

    def messages_uncertain(self):
        with self.db:
            self.uncover_lapsed_notice_rows()
            self.db.execute("""UPDATE messages SET delivered='uncertain',updated=?,receipt=CASE delivered
                WHEN 'sent' THEN 'restarted_unwritten' ELSE 'service_restarted' END WHERE delivered='sent' OR delivered='received' AND receipt='written'""",
                            (time.time(),))

    def messages_confirm(self, message_ids, receipt, *, settle_notices=True):
        """Mark messages received once the native session shows them, including ones left uncertain."""
        message_ids = tuple(message_ids)
        with self.db:
            self.db.executemany('''UPDATE messages SET delivered='received',receipt=?,updated=?
                WHERE id=? AND delivered IN ('sent','received','uncertain')''',
                                [(receipt, time.time(), message_id) for message_id in message_ids])
            if settle_notices:
                self.settle_restart_notices(message_ids)

    def uncover_lapsed_notice_rows(self):
        """Before rows can turn uncertain again, uncover the ones that left uncertain since a restart notice named them.

        A notice settles only the uncertainty it named, whatever the wall clock does; a later uncertainty waits for a
        later notice. An [id, updated] pair saved before this rule covers its row only while that uncertainty lasts."""
        for key, value in self.db.execute("SELECT key,value FROM settings WHERE key GLOB 'restart_notice:*'").fetchall():
            notice = json.loads(value)
            rows = [row for row, updated in (item if isinstance(item, list) else (item, None) for item in notice['rows'])
                    if self.db.execute("SELECT 1 FROM messages WHERE id=? AND delivered='uncertain' "
                                       'AND updated=coalesce(?,updated)', (row, updated)).fetchone()]
            if rows != notice['rows']:
                self.put(key, dict(notice, rows=rows))

    def settle_restart_notices(self, message_ids):
        """Settle the uncertain rows confirmed notices still cover."""
        if not message_ids:
            return
        self.uncover_lapsed_notice_rows()
        notices = self.db.execute("""SELECT s.key,s.value FROM messages m
            JOIN settings s ON s.key='restart_notice:' || m.topic
            WHERE m.id IN (SELECT value FROM json_each(?)) AND m.kind='restarted'
            AND m.delivered IN ('sent','received','uncertain')
            AND m.receipt IS NOT 'superseded' AND json_extract(s.value,'$.id')=m.id""",
                                  (json.dumps(tuple(message_ids)),)).fetchall()
        for notice in notices:
            now = time.time()
            self.db.executemany("""UPDATE messages SET delivered='received',updated=?,
                receipt=CASE WHEN receipt='prepare_failed' THEN receipt ELSE 'restart_notice' END
                WHERE id=? AND delivered='uncertain'""", [(now, row) for row in json.loads(notice['value'])['rows']])
            self.db.execute('DELETE FROM settings WHERE key=?', (notice['key'],))

    def messages_unconfirmed(self, message_ids, receipt):
        """A written message the session never replayed before it closed may not be in the conversation."""
        with self.db:
            self.uncover_lapsed_notice_rows()
            self.db.executemany("""UPDATE messages SET delivered='uncertain',receipt=?,updated=?
                WHERE id=? AND delivered='received'""",
                                [(receipt, time.time(), message_id) for message_id in message_ids])

    def message_delivered(self, message_id, receipt):
        self.messages_delivered([message_id], receipt)
        row = self.db.execute('SELECT * FROM messages WHERE id=?', (message_id,)).fetchone()
        return dict(row) if row else None

    def worker_complete(self, worker_id, result, status='done'):
        with self.transaction():
            worker = self.db.execute('SELECT * FROM workers WHERE id=?', (worker_id,)).fetchone()
            if not worker:
                raise ValueError('Unknown worker')
            saved = self.db.execute("SELECT * FROM messages WHERE source_worker=? AND kind='worker_result' ORDER BY id DESC LIMIT 1",
                                    (worker_id,)).fetchone()
            if saved and worker['status'] in ('done', 'interrupted'):
                return dict(saved)
            now = time.time()
            from .worker_storage import handoff_missing
            missing = handoff_missing(self, worker['task'], worker['started_at'])
            self.db.execute('UPDATE workers SET no_handoff=? WHERE id=?', (missing, worker_id))
            payload = dict(result)
            payload.update(worker=worker_id, task=worker['task'], topic=worker['topic'],
                           provider=worker['provider'], status=status, cwd=worker['cwd'])
            if worker['work'] == 'dev' and isinstance(payload.get('text'), str):
                lines = []
                for line in payload['text'].splitlines(keepends=True):
                    if PSTACK_REPORT.fullmatch(line.strip()):
                        payload['pstack'] = line.strip()
                    else:
                        lines.append(line)
                payload['text'] = ''.join(lines)
            self.db.execute('UPDATE workers SET status=?,pid=NULL,session=?,fresh=?,result=?,updated=? WHERE id=?',
                            (status, payload.get('session_id') or worker['session'],
                             int(bool(worker['fresh']) and not payload.get('success') and not payload.get('transcript_path')),
                             json.dumps(payload), now, worker_id))
            payload.pop('rate_limit_info', None)
            payload.pop('pstack', None)
            payload['no_handoff'] = missing
            cursor = self.db.execute('''INSERT INTO messages
                (topic,kind,text,source_worker,created,updated) VALUES (?,?,?,?,?,?)''',
                (worker['topic'], 'worker_result', json.dumps(payload, default=str), worker_id, now, now))
            if not payload.get('success') and payload.get('failure_code') not in ('blocked', 'partial'):
                problems.record(self, 'worker', payload.get('failure_code') or 'unsuccessful',
                                payload.get('failure_detail') or payload.get('error'),
                                every=60 if payload.get('failure_code') == 'cleanup_failed' else None,
                                topic=worker['topic'], task=worker['task'], worker=worker_id)
            job = self.task_get(worker['task'])
            if job:
                self.db.execute('INSERT INTO worker_ledger_pending(message,worker) VALUES (?,?)', (cursor.lastrowid, worker_id))
            self.host_logs_changed(**({'task': worker['task']} if job and job['status'] in ('done', 'dropped')
                                      else {'worker': worker_id}))
            return dict(self.db.execute('SELECT * FROM messages WHERE id=?', (cursor.lastrowid,)).fetchone())

    def consumer(self, owner):
        """Return the callback that remembers the last stream event a worker (its id) or a coordinator
        session (its settings key) consumed. consumed_flush saves the sequences together, at the latest
        a few seconds later. An event is saved at once when the database changed since the previous
        save, so an event that had a saved effect is not replayed after a crash; that save waits for a
        locked database like any other write. The host client calls the callback's flush before it writes
        to the provider."""
        def consumed(seq):
            self.consumed[owner] = seq
            if self.db.total_changes != self.consumed_changes:
                self.consumed_flush(wait=True)
        consumed.flush = lambda: self.consumed_flush(wait=True)
        return consumed

    def consumed_flush(self, wait=False):
        """Save the buffered sequences in one transaction. Without wait, a locked database is not waited
        for. A failed save keeps the sequences buffered for the next call."""
        if not self.consumed or self.db.in_transaction:
            return
        timeout = self.db.execute('PRAGMA busy_timeout').fetchone()[0]
        if not wait:
            self.db.execute('PRAGMA busy_timeout=0')
        try:
            with self.db:
                for owner, seq in self.consumed.items():
                    if isinstance(owner, int):
                        self.db.execute('UPDATE workers SET last_seq=MAX(last_seq,?),updated=? WHERE id=?',
                                        (seq, time.time(), owner))
                    else:
                        self.put(owner, seq)
        except sqlite3.OperationalError as error:
            if 'locked' not in str(error).lower():
                raise
            return
        finally:
            self.db.execute('PRAGMA busy_timeout=%d' % timeout)
        self.consumed.clear()
        self.consumed_changes = self.db.total_changes

    def requests_uncertain(self):
        with self.db:
            self.db.execute("DELETE FROM settings WHERE key LIKE 'wait_sending:%'")
            self.db.execute("UPDATE service_requests SET state='queued',updated=? WHERE state='sending' AND op IN ('tldr','topic.rename')",
                            (time.time(),))
            self.db.execute("UPDATE service_requests SET state='uncertain',updated=? WHERE state='sending'",
                            (time.time(),))

    def service_request(self, op, params):
        now = time.time()
        with self.db:
            row = self.db.execute('INSERT INTO service_requests(op,params,created,updated) VALUES (?,?,?,?)',
                                  (op, json.dumps(params), now, now))
            if op == 'workers.stop':
                self.wait_cancel_worker(params['worker'])
        return row.lastrowid

    def service_requests_pending(self):
        return [dict(row) for row in self.db.execute(
            "SELECT * FROM service_requests WHERE state='queued' ORDER BY id")]

    def service_request_settle(self, request_id, state, result=None):
        with self.db:
            self.db.execute('UPDATE service_requests SET state=?,result=?,updated=? WHERE id=?',
                            (state, json.dumps(result) if result is not None else None, time.time(), request_id))
            row = self.db.execute('SELECT op,params FROM service_requests WHERE id=?', (request_id,)).fetchone()
            if row and row['op'] in ('workers.steer', 'workers.goal'):
                self.host_logs_changed(worker=json.loads(row['params'])['worker'])

    def link_created_topic(self, request, topic, chat, thread, name, cwd, settings, progress):
        with self.db:
            self.db.execute('INSERT INTO topics(id,chat,thread,name,telegram_title,cwd,enabled) VALUES (?,?,?,?,?,?,1)',
                            (topic, chat, thread, name, name, cwd))
            for key, value in settings.items():
                self.put(key, value)
            self.db.execute('UPDATE service_requests SET result=?,updated=? WHERE id=?',
                            (json.dumps(progress), time.time(), request))

    def bind(self, topic_id, cwd, name, provider=None, session=None, enabled=False, source_pid=None):
        if self.get('topic_lifecycle:' + topic_id):
            raise ValueError('This chat is closing or closed')
        cwd = Path(cwd).resolve()
        if not cwd.is_dir():
            raise ValueError("Project directory does not exist")
        if provider not in (None, "claude", "codex"):
            raise ValueError("Unknown provider")
        if session and not provider:
            raise ValueError("An existing session requires its provider")
        if not self.topic(topic_id):
            raise ValueError("Pair or link this channel first")
        busy = self.db.execute("SELECT 1 FROM tasks WHERE topic=? AND status='open'",
                               (topic_id,)).fetchone()
        busy = busy or self.db.execute("SELECT 1 FROM workers WHERE topic=? AND status IN ('queued','running')",
                                       (topic_id,)).fetchone()
        if self.topic(topic_id)['cwd'] and self.topic(topic_id)['cwd'] != str(cwd):
            busy = busy or self.db.execute("SELECT 1 FROM messages WHERE topic=? AND delivered='pending'",
                                           (topic_id,)).fetchone()
        if busy:
            raise ValueError("Cannot change a channel with active or waiting work")
        title = self.topic(topic_id).get('telegram_title')
        with self.db:
            if not self.db.in_transaction:
                self.db.execute('BEGIN IMMEDIATE')
            if self.get('topic_lifecycle:' + topic_id):
                raise ValueError('This chat is closing or closed')
            self.db.execute("UPDATE topics SET cwd=?,name=?,provider=?,session=?,enabled=?,source_pid=? WHERE id=?",
                            (str(cwd), title or name, provider, session, int(enabled), source_pid, topic_id))
            if enabled and not self.get('coordinator_home_topic'):
                self.put('coordinator_home_topic', topic_id)
            logger.info("topic bound topic=%s cwd=%s", topic_id, cwd)

    def _redact_report(self, text, known=None):
        clean = (known or _known_token_scrubber(self.vault))(text)
        labels = Counter()
        if clean != text:
            labels['known'] += 1
        text, _ = records_redact.redact(clean, counts=labels, replacement='[token]', assignments=False, outbound=True)
        text, shapes = TOKEN.subn('[token]', text)
        if shapes:
            labels['shape'] += 1
        if not labels:
            return text, ''
        problems.record(self, 'secrets', 'outbound-token', 'labels=' + ','.join(sorted(labels)))
        rotation = '\n\nA credential was redacted. Rotate it.'
        return text + rotation, rotation

    def enqueue_report(self, topic, text, kind="report", reply_to=None, reply_markup=None, edit=None,
                       image=None, as_document=False, image_source=None, task=None, sender=None, reply_quote=None,
                       media=None, rows=None):
        """Queue text for a topic. `edit` names a delivered card to replace in place when the text fits one message.
        Only a call with `reply_quote` touches that column, so older databases still take ordinary reports.

        `media` is the staged album manifest beside `image`. The album row never carries a keyboard, so a
        keyboard whose text fits the caption moves with that text to one companion row. Companions name
        the album row in album_parent. A `rows` list gains every inserted ID in order; the last one is returned."""
        text = text.replace('\x00', '').strip()
        if not text and not image:
            text = "Finished with no text result."
        text, rotation = self._redact_report(text)
        text = fit(text, MESSAGE_LIMIT)
        first, remaining = _take_rendered(text, 1024 if image else MESSAGE_LIMIT, next_limit=MESSAGE_LIMIT)
        parts = [first, *_split_rendered(remaining, MESSAGE_LIMIT, 3 if kind == 'parent-reply' else None)]
        if kind == 'parent-reply' and len(parts) > 4:
            notice = "\n\n(Cut here. The rest is in this chat's own history.)" + rotation
            parts = parts[:3] + [_split_rendered(parts[3], MESSAGE_LIMIT - len(notice))[0] + notice]
        edit = edit if len(parts) == 1 and not image else None
        if media and reply_markup and len(parts) == 1:
            parts = ['', *parts]
        album = None
        for index, part in enumerate(parts):
            markup = json.dumps(reply_markup) if reply_markup and index == len(parts) - 1 else None
            cursor = self.db.execute("""INSERT INTO outbox
                (topic,kind,text,reply_to,reply_markup,edit_message,image,as_document,created,retired,image_source,task,
                sender) VALUES (?,?,?,?,?,?,?,?,?,
                ?!='poll-stop' AND EXISTS(SELECT 1 FROM settings WHERE key=? AND json_extract(value,'$.state') IS NOT NULL),
                ?,?,?)""",
                                     (topic, kind, part, None if edit else reply_to, markup, edit,
                                      image if index == 0 else None, int(bool(as_document and image and index == 0)),
                                      time.time(), kind, 'topic_lifecycle:' + topic, image_source if index == 0 else None,
                                      task, sender))
            if rows is not None:
                rows.append(cursor.lastrowid)
            if reply_quote and index == 0 and not edit:
                self.db.execute('UPDATE outbox SET reply_quote=? WHERE id=?', (reply_quote, cursor.lastrowid))
            if album:
                self.db.execute('UPDATE outbox SET album_parent=? WHERE id=?', (album, cursor.lastrowid))
            if media and index == 0:
                album = cursor.lastrowid
                self.db.executemany('INSERT INTO outbox_media(outbox,position,kind,path,cover,start_timestamp) '
                                    'VALUES (?,?,?,?,?,?)', [(album, item['position'], item['kind'], item['path'],
                                                              item['cover'], item['start_timestamp']) for item in media])
        return cursor.lastrowid

    def _forwarded_from(self, message):
        if not any(key in message for key in (
                'forward_origin', 'forward_from', 'forward_from_chat', 'forward_sender_name', 'forward_date')):
            return None
        origin = message.get('forward_origin')
        origin = origin if isinstance(origin, dict) else {}
        sender = origin.get('sender_user') if origin.get('type') == 'user' else None
        legacy_sender = message.get('forward_from')
        owner = self.get('owner')
        if owner is not None and any(isinstance(user, dict) and user.get('id') == owner
                                     for user in (sender, legacy_sender)):
            return None
        sender = sender if isinstance(sender, dict) else legacy_sender
        if isinstance(sender, dict):
            from .pairing import describe_sender
            return describe_sender(sender)
        chat = origin.get('chat') or origin.get('sender_chat') or message.get('forward_from_chat')
        if isinstance(chat, dict) and chat.get('title'):
            return str(chat['title'])
        return str(origin.get('sender_user_name') or message.get('forward_sender_name') or 'Unknown sender')

    def accept(self, update, *, creator=False):
        """Store update and cursor atomically. Return an admission outcome."""
        if not isinstance(update, dict):
            return 'invalid'
        uid = update.get("update_id")
        if type(uid) is not int:
            return "invalid"
        with self.db:
            if self.db.execute("SELECT 1 FROM updates WHERE id=?", (uid,)).fetchone():
                return "duplicate"
            from .telegram_updates import update_problem
            problem = update_problem(update)
            if problem:
                self.db.execute('INSERT INTO updates VALUES (?)', (uid,))
                self.put('offset', max(self.get('offset', 0), uid + 1))
                problems.record(self, 'telegram', 'invalid-update' if problem != 'unknown-update-type'
                                else 'unknown-update', 'update=%s shape=%s' % (uid, problem))
                return 'ignored' if problem == 'unknown-update-type' else 'invalid'
            private = update.get("message")
            private = (private if not isinstance(update.get('callback_query'), dict) and isinstance(private, dict)
                       and isinstance(private.get("chat"), dict) and private["chat"].get("type") == "private" else None)
            if private is not None:
                from .envelopes import accept_private, prepare_private
                intake = (prepare_private(self, private) if self.get('owner') is not None
                          else None)
            self.db.execute("INSERT INTO updates VALUES (?)", (uid,))
            self.put("offset", max(self.get("offset", 0), uid + 1))
            if private is not None:
                if self.get('owner') is None:
                    return 'ignored'
                return accept_private(self, private, intake)
            if isinstance(update.get('callback_query'), dict):
                from .control_ui import accept_callback
                return accept_callback(self, update['callback_query'])
            if isinstance(update.get('message_reaction'), dict):
                from .reactions import accept_reaction
                return accept_reaction(self, update['message_reaction'])
            if 'my_chat_member' in update:
                from .setup_flow import membership
                return membership(self, update['my_chat_member'])
            if ('poll_answer' in update or 'poll' in update) and 'message' not in update:
                from . import polls
                handler = polls.accept_answer if 'poll_answer' in update else polls.accept_poll
                return self.wait_hook('poll-update-failed', handler, self, update.get('poll_answer', update.get('poll'))) or 'invalid'
            if 'message' not in update:
                return 'ignored'
            message = update['message']
            sender = message.get("from", {})
            chat = message.get("chat", {})
            thread = message.get("message_thread_id")
            text = message.get("text", "")
            edited = message.get('forum_topic_edited')
            if (isinstance(edited, dict) and isinstance(edited.get('name'), str) and edited['name'].strip()
                    and chat.get('id') == self.chat() and chat.get('type') == 'supergroup'
                    and type(thread) is int and type(message.get('message_id')) is int):
                topic = f"{chat['id']}:{thread}"
                row = self.topic(topic)
                if row:
                    name = edited['name'].strip()[:128]
                    if row['name'] != name or row['telegram_title'] != name:
                        self.db.execute("UPDATE topics SET name=?,telegram_title=? WHERE id=?", (name, name, topic))
                        logger.info("topic renamed topic=%s", topic)
                    return 'service_event'
            forwarded_from = self._forwarded_from(message)
            parts = text.split(maxsplit=1) if forwarded_from is None else []
            command = parts[0].split('@')[0] if parts else ''
            from .setup_flow import ANONYMOUS, GENERAL, describe_sender, general_topic, migrate, notice, owner_event
            if chat.get('type') not in ('group', 'supergroup') or type(chat.get('id')) is not int:
                return 'ignored'
            from .envelopes import intercept_card_reply
            outcome = intercept_card_reply(self, message)
            if outcome:
                return outcome
            if type(message.get('migrate_to_chat_id')) is int:
                return 'service_event' if migrate(self, chat['id'], message['migrate_to_chat_id']) else 'ignored'
            if type(message.get('migrate_from_chat_id')) is int:
                return 'service_event' if migrate(self, message['migrate_from_chat_id'], chat['id']) else 'ignored'
            if owner_event(self, message):
                return 'service_event'
            if command in ('/pair', '/start') and len(parts) == 2:
                if parts[1] == 'fix':
                    return 'ignored'
                if message.get('sender_chat'):
                    notice(self, chat['id'], ANONYMOUS, every=600)
                    return 'unauthorized'
                if sender.get('is_bot') or type(sender.get('id')) is not int or type(message.get('message_id')) is not int:
                    return 'unauthorized'
                if self.get('owner') not in (None, sender['id']) or self.chat() not in (None, chat['id']):
                    return 'unauthorized'
                from .pairing import valid_code
                if not valid_code(self, parts[1]):
                    notice(self, chat['id'], 'That setup link has expired. Run setup again on your Mac.', every=600)
                    return 'unauthorized'
                if not creator:
                    return 'unauthorized'
                if self.get('owner') is None and self.get('execution') is None:
                    self.put('execution', 'pairing')
                self.put('owner', sender['id'])
                self.put('owner_name', describe_sender(sender))
                self.put('group', chat['id'])
                self.put('group_name', chat.get('title', 'Telegram group'))
                self.put('mode', 'group')
                self.put('group_type', chat['type'])
                self.put('pairing', None)
                self.put('group_check_requested', True)
                self.put('pair_delete', {'chat': chat['id'], 'message': message['message_id']})
                if type(thread) is int and thread > 1:
                    topic = f"{chat['id']}:{thread}"
                    self.db.execute('INSERT OR IGNORE INTO topics(id,chat,thread,name,cwd) VALUES (?,?,?,?,?)',
                                    (topic, chat['id'], thread, 'Unbound project', ''))
                    from .onboarding import setup_guide
                    from .control_ui import setup_report
                    setup_report(self, topic, setup_guide(self, topic), reply_to=message['message_id'])
                logger.info('owner paired chat=%s', chat['id'])
                return 'paired'
            if (sender.get('is_bot') or message.get('sender_chat') or type(sender.get('id')) is not int
                    or type(message.get('message_id')) is not int):
                return 'ignored'
            if sender['id'] != self.get('owner') or chat['id'] != self.chat():
                return 'unauthorized'
            if type(thread) is not int or thread <= 1:
                if command == '/project' and parts[1:]:
                    from .controls import handle_control
                    if handle_control(self, general_topic(self, chat['id']), message['message_id'], text):
                        return 'control'
                if self.get('control_topic'):
                    notice(self, chat['id'], GENERAL, every=3600)
                return 'ignored'
            topic = f"{chat['id']}:{thread}"
            from .updates import accept_reply
            outcome = accept_reply(self, topic, message)
            if outcome:
                return outcome
            if topic == self.get('control_topic'):
                from .signin import intercept_topic_code, setup_signin
                if intercept_topic_code(self, topic, message):
                    return 'envelope_intercept'
                if command in ('/setup', '/start') and len(parts) == 1:
                    from .setup_flow import account_check, setup_status
                    if self.get('accounts') and not (self.get('setup_requests', {}) or {}).get('check_accounts'):
                        account_check(self)
                    if not setup_signin(self, topic):
                        setup_status(self, force=True, in_place=False)
                    return 'control'
            from .topics import hold_message
            held = hold_message(self, topic, message)
            if held:
                return held
            from .onboarding import first_project
            outcome = first_project(self, topic, message) if self.topic(topic) and forwarded_from is None else None
            if outcome:
                return outcome
            return self._accept_topic_message(message, topic, thread, text, command)

    def _accept_topic_message(self, message, topic, thread, text, command):
        forwarded_from = self._forwarded_from(message)
        if forwarded_from is not None:
            command = ''
        config = self.topic(topic)
        if not config:
            title = message.get('forum_topic_created', {}).get('name') or 'Unbound project'
            self.db.execute("INSERT INTO topics(id,chat,thread,name,telegram_title,cwd) VALUES (?,?,?,?,?,?)",
                            (topic, message["chat"]["id"], thread, str(title)[:128],
                             str(title)[:128] if title != 'Unbound project' else None, ""))
            config = self.topic(topic)
        if message.get('forum_topic_created'):
            title = message.get('forum_topic_created', {}).get('name')
            if isinstance(title, str) and title.strip():
                title = title.strip()[:128]
                self.db.execute('UPDATE topics SET name=?,telegram_title=? WHERE id=?', (title, title, topic))
            from .onboarding import setup_guide
            from .control_ui import setup_report
            setup_report(self, topic, setup_guide(self, topic), reply_to=message['message_id'])
            return 'setup'
        if any(key in message for key in SERVICE_EVENTS):
            return 'service_event'
        from .signin import intercept_topic_code
        if intercept_topic_code(self, topic, message):
            return 'envelope_intercept'
        from .controls import handle_control
        if forwarded_from is None and handle_control(self, topic, message["message_id"], text):
            return "control"
        if command == "/ping":
            self.enqueue_report(topic, "Bridge received your message. No agent was started.", reply_to=message["message_id"])
            return "ping"
        from .control_ui import accept_text, setup_report
        if forwarded_from is None and accept_text(
                self, topic, text, message['message_id'], message.get('reply_to_message', {}).get('message_id')):
            return 'control'
        if not config["enabled"] and command != '/goal':
            from .signin import topic_code_pointer
            if not text.startswith('/') and topic_code_pointer(self, topic, message):
                return 'envelope_intercept'
            from .onboarding import setup_guide, setup_reply
            reply = (setup_guide(self, topic) if forwarded_from is not None else
                     setup_reply(self, topic, text) if not text.startswith('/') else 'Unknown command. Send /help.')
            setup_report(self, topic, reply, reply_to=message["message_id"])
            return "disabled"
        if COMMAND.fullmatch(command) and command != '/goal':
            self.enqueue_report(topic, 'Unknown command. Send /help.',
                                reply_to=message['message_id'])
            return 'unknown_command'
        from .media import attachment_metadata, is_image, MediaError
        try:
            media = attachment_metadata(message)
        except MediaError as error:
            problems.record(self, 'attachment', 'unsupported', str(error), topic=topic)
            self.enqueue_report(topic, str(error), reply_to=message["message_id"])
            return "unsupported"
        if media:
            text = message.get("caption") or text or (
                "Inspect the attached image." if is_image(media) else "Read the attached file.")
            self.db.execute("""INSERT INTO attachments
                (topic,message,file_id,mime,size,group_id,name,kind,duration,created) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (topic, message["message_id"], media['file_id'], media['mime'], media['size'],
                 media['group_id'], media['name'], media['kind'], media['duration'], time.time()))
        if not text:
            self.enqueue_report(topic, "Send text, a photo, or a file.",
                                reply_to=message["message_id"])
            return "unsupported"
        reply = message.get("reply_to_message", {}).get("message_id")
        if reply == thread:
            reply = None
        if media and message.get('caption'):
            text = entities_to_markdown(text, message.get('caption_entities'))
        elif message.get('text'):
            text = entities_to_markdown(text, message.get('entities'))
        row = self._save_owner_message(topic, message["message_id"], text, reply,
                                       [media] if media else None, forwarded_from=forwarded_from, quote=quote_text(message))
        if forwarded_from is None and reply is not None and not text.lstrip().startswith('/'):
            from .waits import accept_reply
            self.wait_hook('reply-trigger-failed', accept_reply, self, topic, reply, row['id'], text)
        if self.get('execution') == 'pairing':
            sent = self.get('setup_pointer_sent', {}) or {}
            now = time.time()
            if now - sent.get(topic, 0) >= 3600:
                control = self.get('control_topic')
                pointer = 'Saved. No agent is connected yet, so nothing can answer. '
                if topic == control:
                    pointer += 'Use the buttons on the setup card below.'
                else:
                    card_topic = self.topic(control) if control else None
                    pointer += ('Connect Claude or ChatGPT on the setup card in the %s topic, '
                                "and I'll answer this then.") % (card_topic['name'] if card_topic else 'Torii')
                self.enqueue_report(topic, pointer, reply_to=message['message_id'])
                self.put('setup_pointer_sent', dict(sent, **{topic: now}))
                if topic == control:
                    from .setup_flow import setup_status
                    setup_status(self, force=True, in_place=False)
        date = message.get('date')
        logger.info('%s message saved message=%s telegram_age=%s', row['kind'], row['id'],
                    '%.1f' % (time.time() - date) if type(date) is int else 'unknown')
        return "queued"

    def _save_owner_message(self, topic, message, text, reply=None, images=None, reacted_to=None, forwarded_from=None,
                            quote=None):
        """Save an owner message. A reply names its same-topic parent: the exact selected line as one JSON
        string when Telegram sent a valid quote, otherwise the parent's first 300 characters."""
        if images is None:
            images = [dict(row) for row in self.db.execute(
                'SELECT file_id,mime,size,group_id,name,path FROM attachments WHERE topic=? AND message=?',
                (topic, message))] or None
        if reply is not None:
            row = self.db.execute('''SELECT o.text,m.position,(SELECT COUNT(*) FROM outbox_media c WHERE c.outbox=o.id)
                AS items FROM outbox_media m JOIN outbox o ON o.id=m.outbox WHERE m.telegram_message=? AND o.topic=?
                ORDER BY o.id DESC LIMIT 1''', (reply, topic)).fetchone()
            if row is not None:
                row = {'text': 'Album item %d of %d. %s' % (row['position'] + 1, row['items'], row['text'])}
            if row is None:
                row = self.db.execute('''SELECT text FROM outbox WHERE topic=? AND telegram_message=?''',
                                      (topic, reply)).fetchone()
            if row is None:
                row = self.db.execute('SELECT text FROM messages WHERE topic=? AND telegram_message=?',
                                      (topic, reply)).fetchone()
            if row:
                preview = json.dumps(quote, ensure_ascii=False) if quote else ' '.join(row['text'].split())[:300]
                text = 'Replying to: ' + preview + '\n' + text
        kind = 'owner'
        if forwarded_from is not None:
            kind = 'forwarded'
            text = 'Forwarded from ' + json.dumps(forwarded_from, ensure_ascii=False) + ':\n' + text
        return self.message_save(topic, kind, text, telegram_message=message, images=images, reacted_to=reacted_to)

    def pending_delivery(self, media=None, busy=()):
        """Return the oldest ready row of a topic not in busy, text before images; media picks one lane."""
        if self.get('setup_problem') == 'removed':
            return None
        now = time.time()
        row = self.db.execute("""SELECT o.*,t.chat,t.thread,u.error AS upload_error
            FROM outbox o JOIN topics t ON t.id=o.topic LEFT JOIN outbox_uploads u ON u.outbox=o.id
            WHERE o.delivered=0 AND o.retired=0 AND (t.chat=? OR o.kind='group-setup')
            AND """ + retry_due('o') + """
            AND (o.kind!='local-note' OR NOT EXISTS
                (SELECT 1 FROM settings WHERE key='topic_lifecycle:'||o.topic AND json_extract(value,'$.state') IS NOT NULL))
            AND (? != 'topics_off' OR t.thread=0) AND NOT EXISTS
            (SELECT 1 FROM outbox p WHERE p.topic=o.topic AND p.delivered=0 AND p.retired=0 AND p.id<o.id)
            AND (? IS NULL OR (o.image IS NOT NULL)=?) AND o.topic NOT IN (SELECT value FROM json_each(?))
            ORDER BY o.image IS NOT NULL, o.id LIMIT 1""", (self.chat(), now, now, now,
                                                          self.get('setup_problem') or '', media, media,
                                                          json.dumps(list(busy)))).fetchone()
        return dict(row, text=row['text'].replace('\x00', '')) if row else None

    def outbox_has_pending(self):
        """Whether a queued row can still go out. A topic whose oldest open row is a held album waits for the
        owner, not a restart, and so does every row queued behind it in that topic."""
        if self.get('owner') is None or self.chat() is None:
            return False
        return self.db.execute('''SELECT 1 FROM outbox o JOIN topics t ON t.id=o.topic
            WHERE o.delivered=0 AND o.retired=0 AND t.chat=? AND NOT EXISTS (SELECT 1 FROM settings
            WHERE key='album_attempt:'||(SELECT MIN(h.id) FROM outbox h WHERE h.topic=o.topic AND h.delivered=0 AND h.retired=0)
            AND json_extract(value,'$.held') IS NOT NULL) LIMIT 1''', (self.chat(),)).fetchone() is not None

    def delivered(self, row_id, telegram_message):
        """Mark a row delivered. An album passes its ordered message IDs; the row keeps the first.
        A poll prompt passes its message ID with the poll identity, bound in the same transaction."""
        from .polls import bind, receipt
        poll = receipt(telegram_message)
        ids = telegram_message if isinstance(telegram_message, list) and poll is None else None
        telegram_message = ids[0] if ids else poll['message_id'] if poll else telegram_message
        with self.db:
            previous = self.db.execute("""SELECT reaction_desired,reaction_sent,reaction_state,
                reaction_retry,reaction_attempts,reaction_first_failed FROM outbox WHERE telegram_message=? AND id!=?
                AND topic=(SELECT topic FROM outbox WHERE id=?) ORDER BY id DESC LIMIT 1""",
                                       (telegram_message, row_id, row_id)).fetchone()
            if previous:
                self.db.execute("""UPDATE outbox SET reaction_desired=?,reaction_sent=?,reaction_state=?,
                    reaction_retry=?,reaction_attempts=?,reaction_first_failed=? WHERE id=?""", (*previous, row_id))
            self.db.execute("""UPDATE outbox SET telegram_message=NULL WHERE telegram_message=? AND id!=?
                               AND topic=(SELECT topic FROM outbox WHERE id=?)""", (telegram_message, row_id, row_id))
            self.db.execute("UPDATE outbox SET delivered=1,telegram_message=? WHERE id=?", (telegram_message, row_id))
            self.db.execute('DELETE FROM outbox_uploads WHERE outbox=?', (row_id,))
            if ids:
                self.db.executemany('UPDATE outbox_media SET telegram_message=? WHERE outbox=? AND position=?',
                                    [(value, row_id, position) for position, value in enumerate(ids)])
            self.db.execute('DELETE FROM settings WHERE key=?', ('album_attempt:%d' % row_id,))
            if poll:
                bind(self, row_id, poll)
            image = self.db.execute('SELECT image FROM outbox WHERE id=?', (row_id,)).fetchone()
            if image and image['image']:
                self.db.cleanup_outbox_file(image['image'], self.directory / 'outbox-attachments')
            logger.info("outbox delivered id=%s", row_id)

    def effect_failed(self, effect, retry_after=None):
        """Schedule an envelope effect again. The caller owns the transaction."""
        now = time.time()
        self.db.execute('UPDATE envelope_effects SET attempts=attempts+1,next_attempt=?,retry_scheduled=? WHERE id=?',
                        (now + retry_delay(effect['attempts'], retry_after), now, effect['id']))

    def edit_failed(self, row_id):
        """The card cannot be edited any more; send the page as a new message instead."""
        with self.db:
            self.db.execute("UPDATE outbox SET edit_message=NULL WHERE id=?", (row_id,))

    def image_unavailable(self, row_id):
        with self.db:
            image = self.db.execute('SELECT image FROM outbox WHERE id=?', (row_id,)).fetchone()
            self.db.execute("""UPDATE outbox SET image=NULL,edit_message=NULL,
                text='The image could not be sent because the file is unavailable.' || char(10,10) || text
                WHERE id=? AND image IS NOT NULL""", (row_id,))
            if image and image['image']:
                self.db.cleanup_outbox_file(image['image'], self.directory / 'outbox-attachments')

    def refuse_upload(self, row, text):
        """Record the refusal before releasing the row, its unsent album companions, and its staged files."""
        with self.transaction():
            status = self.db.execute('SELECT error FROM outbox_uploads WHERE outbox=?', (row['id'],)).fetchone()
            self.db.execute('UPDATE outbox SET retired=1 WHERE id=? OR album_parent=? AND delivered=0',
                            (row['id'], row['id']))
            self.db.execute('DELETE FROM settings WHERE key=?', ('album_attempt:%d' % row['id'],))
            self.db.execute('INSERT INTO outbox_uploads(outbox,error) VALUES (?,?) '
                            'ON CONFLICT(outbox) DO UPDATE SET error=excluded.error', (row['id'], text))
            self.db.cleanup_outbox_file(row['image'], self.directory / 'outbox-attachments')
            if (status is None or status['error'] == 'pending') and row['sender'] and self.topic(row['sender']):
                self.message_event(row['sender'], 'Telegram refused the queued attachment (outbox %d). %s' %
                                   (row['id'], text), from_name='Telegram', preview=False)

    def retire_text(self, row, reason):
        with self.db:
            self.db.execute('UPDATE outbox SET retired=1 WHERE id=?', (row['id'],))
            if row['kind'] == 'owner-waiting' and reason == 'telegram=400':
                self.put('owner_waiting_rejected', row['id'])
            problems.record(self, 'outbox', 'text-retired', 'outbox=%s kind=%s %s' % (row['id'], row['kind'], reason),
                            topic=row['topic'])

    def delivery_failed(self, row, retry_after=None):
        delay = retry_delay(row["attempts"], retry_after)
        now = time.time()
        with self.db:
            self.db.execute("UPDATE outbox SET attempts=attempts+1,next_attempt=?,retry_scheduled=? WHERE id=?",
                            (now + delay, now, row["id"]))
            logger.info("outbox retry id=%s delay=%s", row["id"], delay)
