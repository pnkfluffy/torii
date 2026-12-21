"""Deliver a parent turn's final on the Telegram message its preview bound, or replace that message once.

A preview's Telegram state lives in `parent_streams` beside the turn's decision: `none -> creating -> bound ->
edited`, or `bound -> cleanup_due -> gone`, with the operation in flight, the uncertainty a lost create or edit
leaves, the exact final rows and the action pinned for them. No preview text is stored.

When the turn closes, `plan` reads the rows `_close` queued, after redaction, fitting and splitting, in the same
transaction. One ordinary text row with the reply target the preview was created with, a known preview ID and no
output after the preview becomes an edit of that ID (`stream='edit'`). Anything else is a replacement: each new
text row is guarded like an album and exposes one format at a time (`rich`, then `html`, then `plain`), and the
preview is deleted, or neutralized in place, once, outside the delivery lanes, before the first final row goes out.

A final edit commits `operation='edit'` before it goes out, so a crash leaves it uncertain. While an earlier edit
may have landed, the edit keeps its identity: a refusal holds it for the owner, never a cleanup or a new send.
Every terminal call first checks that the preview's chat, thread and owner are still the paired route."""

import json
import logging
import time

from .rich_reports import RICH_KINDS, rich_message


logger = logging.getLogger(__name__)

COLUMNS = (('operation', "TEXT CHECK(operation IN ('create','edit','cleanup'))"),
           ('uncertain', "TEXT CHECK(uncertain IN ('create','edit'))"),
           ('action', "TEXT CHECK(action IN ('edit','replace','report','close','stop'))"),
           ('finals', 'TEXT'), ('outbox_mark', 'INTEGER'), ('released', 'INTEGER NOT NULL DEFAULT 0'),
           ('attempts', 'INTEGER NOT NULL DEFAULT 0'), ('retry_at', 'REAL NOT NULL DEFAULT 0'),
           ('preview_reply_to', 'INTEGER'), ('refusals', 'INTEGER NOT NULL DEFAULT 0'))
FORMATS = ('rich', 'html', 'plain')
FOLLOWS = 'Answer follows.'
CLOSED = 'Preview closed.'
EMPTY = {'inline_keyboard': []}
SHOWN = ('bound', 'edited')
IDLE = 0.5
GIVE_UP = 3


def install(store):
    """Add the Telegram delivery columns to `parent_streams` and the pinned action column to `outbox`."""
    columns = _columns(store.db, 'parent_streams')
    for name, kind in COLUMNS:
        if name not in columns:
            store.db.execute('ALTER TABLE parent_streams ADD COLUMN %s %s' % (name, kind))
    if 'stream' not in _columns(store.db, 'outbox'):
        store.db.execute('ALTER TABLE outbox ADD COLUMN stream TEXT')


def _columns(db, table):
    return {row[1] for row in db.execute('PRAGMA table_info(%s)' % table)}


def ready(store):
    """Whether this database has the delivery columns. One opened without the migration settles turns as before."""
    if not store.__dict__.get('_stream_delivery'):
        store.__dict__['_stream_delivery'] = ({name for name, _ in COLUMNS} <= _columns(store.db, 'parent_streams')
                                              and 'stream' in _columns(store.db, 'outbox'))
    return store.__dict__['_stream_delivery']


def _stream(store, turn_id):
    return store.db.execute('SELECT * FROM parent_streams WHERE turn_id=?', (turn_id,)).fetchone()


def creating(store, turn_id):
    """Commit the dispatch marker of the preview's first send, before it goes out, with the reply target that send
    quotes in `preview_reply_to`. Return its sequence, or None when the turn is no longer active or already has a
    preview."""
    with store.transaction():
        changed = store.db.execute("""UPDATE parent_streams SET telegram='creating',operation='create',
            preview_reply_to=reply_to,sequence=sequence+1,
            outbox_mark=(SELECT COALESCE(MAX(id),0) FROM outbox o WHERE o.topic=parent_streams.topic),updated=? WHERE turn_id=? AND decision='active' AND telegram='none' AND operation IS NULL""",
                                   (time.time(), turn_id)).rowcount
        return _stream(store, turn_id)['sequence'] if changed else None


def bind(store, turn_id, sequence, message_id):
    """Bind the ID Telegram returned for the preview's first send. A turn already decided keeps the ID for cleanup
    only. Return whether the ID was bound."""
    if type(message_id) is not int or message_id <= 0:
        return False
    with store.transaction():
        return store.db.execute("""UPDATE parent_streams SET telegram_message=?,operation=NULL,uncertain=NULL,
            telegram=CASE WHEN decision='active' THEN 'bound' ELSE 'cleanup_due' END,released=0,updated=?
            WHERE turn_id=? AND sequence=? AND telegram IN ('creating','unknown') AND telegram_message IS NULL""",
                                (message_id, time.time(), turn_id, sequence)).rowcount == 1


def create_lost(store, turn_id, sequence):
    """The first send's outcome is unknown: no preview send follows, and only a recovered receipt can bind it."""
    with store.transaction():
        store.db.execute("""UPDATE parent_streams SET telegram='unknown',uncertain='create',operation=NULL,updated=?
            WHERE turn_id=? AND sequence=? AND operation='create'""", (time.time(), turn_id, sequence))


def editing(store, turn_id):
    """Commit the marker of a preview edit before it goes out. Return its sequence, or None."""
    with store.transaction():
        changed = store.db.execute("""UPDATE parent_streams SET operation='edit',sequence=sequence+1,updated=?
            WHERE turn_id=? AND decision='active' AND telegram IN ('bound','edited') AND operation IS NULL
            AND uncertain IS NULL""", (time.time(), turn_id)).rowcount
        return _stream(store, turn_id)['sequence'] if changed else None


def edited(store, turn_id, sequence, outcome):
    """Record a preview edit's outcome: `ok`, `failed`, or `unknown` after a lost response or deadline. An unknown
    edit makes the ID a cleanup target only."""
    with store.transaction():
        store.db.execute("""UPDATE parent_streams SET operation=NULL,updated=?,
            telegram=CASE WHEN ?='ok' AND telegram='bound' THEN 'edited' ELSE telegram END,
            uncertain=CASE WHEN ?='unknown' THEN 'edit' ELSE uncertain END
            WHERE turn_id=? AND sequence=? AND operation='edit'""", (time.time(), outcome, outcome, turn_id, sequence))


def recover(store):
    """At start, a preview send that was in flight when the service died is uncertain; a cleanup runs again."""
    if not ready(store):
        return
    with store.transaction():
        store.db.execute("""UPDATE parent_streams SET telegram='unknown',uncertain='create',operation=NULL
            WHERE operation='create'""")
        store.db.execute("UPDATE parent_streams SET uncertain='edit',operation=NULL WHERE operation='edit'")
        store.db.execute("UPDATE parent_streams SET operation=NULL WHERE operation='cleanup'")


def local(store):
    from .telegram import local_server
    return local_server(store) is not None


def rich(store, row):
    """Whether a new send of this row takes `sendRichMessage`: the builder accepts it and the server allows it."""
    markup = json.loads(row['reply_markup']) if row['reply_markup'] else None
    return row['kind'] in RICH_KINDS and rich_message(row['text'], markup) is not None and not local(store)


def plan(store, host, turn, rows, reported=False):
    """Pin the final delivery of a closing turn inside its close transaction. `rows` are the exact outbox IDs the
    close queued, in order; `reported` says an agent report already answered."""
    if not ready(store):
        return
    stream = store.db.execute('SELECT * FROM parent_streams WHERE host=? AND turn=?', (host, str(turn))).fetchone()
    if stream is None or stream['action'] is not None or stream['telegram'] == 'none':
        return
    finals = [dict(row) for row in store.db.execute(
        'SELECT * FROM outbox WHERE id IN (SELECT value FROM json_each(?)) ORDER BY id', (json.dumps(rows),))]
    known = stream['telegram'] in SHOWN and stream['uncertain'] is None and stream['operation'] is None
    later = store.db.execute('''SELECT 1 FROM outbox WHERE topic=? AND id>? AND (delivered=1 OR retired=0)
        AND id NOT IN (SELECT value FROM json_each(?)) LIMIT 1''',
                             (stream['topic'], stream['outbox_mark'] or 0, json.dumps(rows))).fetchone()
    only = finals[0] if len(finals) == 1 else None
    if (known and only and not later and stream['outbox_mark'] is not None and not only['image']
            and not only['retired'] and only['kind'] == 'parent-reply' and only['reply_to'] == stream['preview_reply_to']
            and not rich(store, only)):
        store.db.execute("UPDATE outbox SET edit_message=?,stream='edit' WHERE id=?",
                         (stream['telegram_message'], only['id']))
        return _pin(store, stream, 'edit', [only['id']], stream['telegram'])
    _guard(store, finals)
    action = 'replace' if finals else 'report' if reported else 'close'
    return _pin(store, stream, action, [row['id'] for row in finals], _due(stream))


def _guard(store, finals):
    for row in finals:
        if not row['image']:
            store.db.execute('UPDATE outbox SET stream=? WHERE id=?', ('rich' if rich(store, row) else 'html', row['id']))


def _due(stream):
    return 'cleanup_due' if stream['telegram'] in SHOWN + ('cleanup_due',) else stream['telegram']


def _pin(store, stream, action, finals, telegram):
    store.db.execute('''UPDATE parent_streams SET action=?,finals=?,telegram=?,released=0,attempts=0,retry_at=0,
        updated=? WHERE turn_id=?''', (action, json.dumps(finals), telegram, time.time(), stream['turn_id']))


def reported(store, turn_id):
    """An agent report decided the turn inside its own transaction: keep the report untouched, clean the preview."""
    if not ready(store):
        return
    stream = _stream(store, turn_id)
    if stream is not None and stream['action'] is None and stream['telegram'] != 'none':
        _pin(store, stream, 'report', [], _due(stream))


def stopped(store, turn_id, row_id):
    """The stopped turn's receipt `row_id` edits a known preview to **Stopped.** with no keyboard. Without a
    known ID it is one guarded new message, and an uncertain preview is cleaned up."""
    if not ready(store):
        return
    stream = _stream(store, turn_id)
    if stream is None or stream['action'] is not None:
        return
    if stream['telegram'] in SHOWN and stream['uncertain'] is None and stream['operation'] is None:
        store.db.execute("UPDATE outbox SET edit_message=?,stream='edit' WHERE id=?", (stream['telegram_message'], row_id))
        return _pin(store, stream, 'stop', [row_id], stream['telegram'])
    store.db.execute("UPDATE outbox SET stream='html' WHERE id=?", (row_id,))
    _pin(store, stream, 'stop', [row_id], _due(stream))


def guarded(row):
    """Whether a new send of this row may create a message Torii cannot see: it holds instead of resending."""
    return row.get('stream') in FORMATS


def message_id(result, row, forum):
    """The message ID a guarded send's success names. An answer that proves no message, or names another chat or
    thread than the row asked for, holds the row with the ID it named."""
    from .albums import Malformed, _threads_match, valid_id
    if not isinstance(result, dict) or not valid_id(result.get('message_id')):
        raise Malformed(None)
    chat = result.get('chat', {'id': row['chat']})
    if not (isinstance(chat, dict) and chat.get('id') == row['chat'] and _threads_match([result], row, forum)):
        raise Malformed([result['message_id']])
    return result['message_id']


def _owner(store, row_id):
    return store.db.execute("""SELECT s.* FROM parent_streams s, json_each(s.finals) j WHERE j.value=?""",
                            (row_id,)).fetchone()


def _bound(store, stream, row=None):
    """Whether the preview still belongs to the paired owner, chat and topic route it was created in, and the row
    goes to that route."""
    route = (stream['chat'], stream['thread'])
    topic = store.db.execute('SELECT chat,thread FROM topics WHERE id=?', (stream['topic'],)).fetchone()
    return (topic is not None and tuple(topic) == route and (row is None or (row['chat'], row['thread']) == route)
            and store.chat() == stream['chat'] and store.get('owner') == stream['owner'])


def dispatching(store, row):
    """Before a final edit goes out, commit its in-flight marker; an earlier marker no outcome cleared is uncertain.
    Return False when the preview no longer belongs to the row's route: the row became a new send instead."""
    stream = _owner(store, row['id']) if row.get('stream') == 'edit' else None
    if stream is None:
        return True
    with store.transaction():
        if not _bound(store, stream, row):
            _replace(store, row, stream, 'gone')
            return False
        store.db.execute("""UPDATE parent_streams SET uncertain=CASE WHEN operation='edit' THEN 'edit'
            ELSE uncertain END,operation='edit',updated=? WHERE turn_id=?""", (time.time(), stream['turn_id']))
    return True


def landed(store, row):
    """A final edit's success clears its in-flight marker."""
    if row.get('stream') == 'edit':
        with store.transaction():
            store.db.execute("""UPDATE parent_streams SET operation=NULL WHERE operation='edit' AND turn_id IN
                (SELECT s.turn_id FROM parent_streams s, json_each(s.finals) j WHERE j.value=?)""", (row['id'],))


def resolved(store, row):
    """The owner found no answer on the preview of a held final edit: earlier outcomes no longer block it."""
    if row.get('stream') == 'edit':
        store.db.execute("""UPDATE parent_streams SET uncertain=NULL,refusals=0 WHERE turn_id IN
            (SELECT s.turn_id FROM parent_streams s, json_each(s.finals) j WHERE j.value=?)""", (row['id'],))


def failed(store, row, error):
    """Settle a stream row's Telegram error before the generic paths. A format rejection of a new send pins the next
    format. An edit retries on its own message, and a lost answer or deadline makes it uncertain. It becomes a new
    send only once its target is gone, refuses edits, or refused the edit, HTML and plain, `GIVE_UP` times, counted
    apart from lost answers. While an earlier edit may have landed, a refusal holds the edit unchanged for a receipt
    or the owner's check, and a target gone holds the new send. Return True if handled."""
    from .telegram import ROUTING
    if row.get('stream') in FORMATS[:-1] and error.message_rejected and error.reason not in ROUTING:
        from .albums import MARKER
        with store.transaction():
            store.db.execute('DELETE FROM settings WHERE key=?', (MARKER + str(row['id']),))
            store.db.execute('UPDATE outbox SET stream=? WHERE id=? AND stream=?',
                             (FORMATS[FORMATS.index(row['stream']) + 1], row['id'], row['stream']))
        return True
    stream = _owner(store, row['id']) if row.get('stream') == 'edit' else None
    if stream is None:
        return False
    lost = not error.message_rejected and (type(error.code) is not int or error.code >= 500 or error.code == 408)
    with store.transaction():
        store.db.execute("""UPDATE parent_streams SET operation=NULL,refusals=refusals+?,
            uncertain=CASE WHEN ? THEN 'edit' ELSE uncertain END WHERE turn_id=?""",
                         (int(error.message_rejected), lost, stream['turn_id']))
    if not error.message_rejected:
        return False
    gone = error.reason == 'message_not_found'
    receipt = store.directory / 'outbox-receipts' / ('%d.json' % row['id'])
    if not (gone or error.reason == 'message_locked' or stream['refusals'] + 1 >= GIVE_UP) or receipt.exists():
        store.delivery_failed(row)
        return True
    if gone and row['kind'] == 'stream-stop':
        with store.transaction():
            store.retire_text(row, 'stopped-card-gone')
            _settle(store, stream, 'gone')
        return True
    from .albums import hold
    if stream['uncertain'] and not gone:
        hold(store, row)
        return True
    with store.transaction():
        _replace(store, row, stream, 'gone' if gone else 'cleanup_due')
    return True


def _replace(store, row, stream, telegram):
    """Turn a final edit into one guarded new send; one the earlier edit may already show waits for the owner."""
    new = dict(row, edit_message=None, stream='rich' if rich(store, row) else 'html')
    store.db.execute('UPDATE outbox SET edit_message=NULL,stream=? WHERE id=? AND edit_message=?',
                     (new['stream'], row['id'], row['edit_message']))
    store.db.execute("""UPDATE parent_streams SET telegram=?,released=0,operation=NULL,
        action=CASE WHEN action='edit' THEN 'replace' ELSE action END WHERE turn_id=?""", (telegram, stream['turn_id']))
    if telegram == 'gone' and stream['uncertain']:
        from .albums import hold
        hold(store, new)


def _settle(store, stream, telegram, retry_after=None):
    if stream is None:
        return
    if telegram == 'gone':
        store.db.execute("UPDATE parent_streams SET telegram='gone',operation=NULL,released=1,updated=? "
                         'WHERE turn_id=?', (time.time(), stream['turn_id']))
        return
    from .store import retry_delay
    now = time.time()
    store.db.execute('''UPDATE parent_streams SET operation=NULL,released=CASE WHEN ? THEN released ELSE 1 END,
        attempts=?,retry_at=?,updated=? WHERE turn_id=?''', (retry_after is not None, stream['attempts'] + 1,
                                                            now + retry_delay(stream['attempts'], retry_after), now,
                                                            stream['turn_id']))


def _head(store, topic):
    return store.db.execute('SELECT MIN(id) FROM outbox WHERE topic=? AND delivered=0 AND retired=0',
                            (topic,)).fetchone()[0]


def _holds(store, stream):
    """Whether this stream's first final row heads its topic while the preview waits for its first cleanup."""
    return (stream['telegram'] == 'cleanup_due' and not stream['released']
            and _head(store, stream['topic']) in json.loads(stream['finals'] or '[]'))


def busy(service):
    """Topics neither lane may send for: one a lane sends for, one a cleanup runs for, and one whose head is a
    final row still waiting for its preview's first cleanup."""
    topics = set(service.delivering.values()) | set(getattr(service, 'stream_cleaning', ()))
    if ready(service.store):
        topics |= {stream['topic'] for stream in service.store.db.execute(
            "SELECT * FROM parent_streams WHERE telegram='cleanup_due' AND released=0")
            if _holds(service.store, stream)}
    return topics


def _due_streams(store):
    now = time.time()
    found = []
    for stream in store.db.execute("""SELECT * FROM parent_streams WHERE telegram='cleanup_due' AND operation IS NULL
            AND (retry_at<=? OR updated-?>retry_at-updated) ORDER BY updated""", (now, now)):
        finals = json.loads(stream['finals'] or '[]')
        open_finals = finals and store.db.execute(
            'SELECT 1 FROM outbox WHERE id IN (SELECT value FROM json_each(?)) AND delivered=0 AND retired=0 LIMIT 1',
            (json.dumps(finals),)).fetchone()
        if stream['released'] or not open_finals or _head(store, stream['topic']) in finals:
            found.append(stream)
    return found


async def _remove(telegram, stream):
    """Delete the preview, or neutralize it in place: return None once it no longer shows a live preview, or the
    error that left it."""
    from .telegram import TelegramError
    target = {'chat_id': stream['chat'], 'message_id': stream['telegram_message']}
    label = FOLLOWS if stream['action'] in ('replace', 'report') else CLOSED
    steps = (('deleteMessage', {}), ('editMessageText', {'text': label, 'reply_markup': EMPTY}),
             ('editMessageReplyMarkup', {'reply_markup': EMPTY}))
    for method, extra in steps:
        try:
            await telegram.call(method, **target, **extra)
            return None
        except TelegramError as error:
            if error.reason in ('message_not_found', 'message_not_modified'):
                return None
            if not error.message_rejected or method == steps[-1][0]:
                return error


async def clean_once(service):
    """Run one due preview cleanup outside the delivery lanes. Return whether one ran. A preview whose owner, chat
    or topic route changed is dropped without a call; while the bot is removed from the chat, cleanups wait. A
    flood wait does not count as the first cleanup, so the final waits for it too."""
    store = service.store
    if not ready(store) or store.get('setup_problem') == 'removed':
        return False
    for stream in _due_streams(store):
        if stream['topic'] in set(service.delivering.values()) | service.stream_cleaning:
            continue
        service.stream_cleaning.add(stream['topic'])
        try:
            with store.transaction():
                if not _bound(store, stream):
                    _settle(store, stream, 'gone')
                    continue
                if store.db.execute("""UPDATE parent_streams SET operation='cleanup' WHERE turn_id=?
                        AND telegram='cleanup_due' AND operation IS NULL""", (stream['turn_id'],)).rowcount != 1:
                    continue
            error = await _remove(service.telegram, stream)
            if getattr(error, 'code', None) == 403:
                stream = dict(stream, attempts=max(stream['attempts'], GIVE_UP - 1))
            with store.transaction():
                _settle(store, stream, 'gone' if error is None else 'due', getattr(error, 'retry_after', None))
            if error is not None and stream['attempts'] + 1 == GIVE_UP:
                from . import problems
                problems.record(store, 'outbox', 'stream-cleanup-failed', 'telegram=%s reason=%s' % (
                    error.code, error.reason), topic=stream['topic'])
        finally:
            service.stream_cleaning.discard(stream['topic'])
            service.wake('deliver').set()
        return True
    return False


async def run(service):
    """The cleanup loop. No cleanup runs as it starts, so a marker a failed pass left is cleared first."""
    from .service import pause
    if ready(service.store):
        with service.store.transaction():
            service.store.db.execute("UPDATE parent_streams SET operation=NULL WHERE operation='cleanup'")
    while True:
        if not await clean_once(service):
            await pause(service.wake('stream_cleanup'), IDLE)
