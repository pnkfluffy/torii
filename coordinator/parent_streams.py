"""Live answer text and activity of a parent turn, for a preview that never decides the turn.

A provider session feeds its live events to its Stream. The Stream opens a turn only on the native confirmation
that the turn holds an owner message, records the confirmed members in `parent_streams`, and hands each newer answer
snapshot or activity marker to a synchronous observer. A failing observer or an event that does not extend what it
saw before turns the preview off for that turn; the turn itself completes as before. No answer text is stored."""

import asyncio
import enum
import json
import logging
import secrets
import time
from dataclasses import dataclass

from . import stream_delivery, stream_stops


logger = logging.getLogger(__name__)

SNAPSHOT_BYTES = 16 * 1024
CODEX_TOOLS = frozenset(('mcpToolCall', 'commandExecution', 'fileChange', 'webSearch', 'collabAgentToolCall'))


class Activity(enum.Enum):
    WRITING = 'writing'
    THINKING = 'thinking'
    TOOL = 'tool'


CLAUDE_BLOCKS = {'text': Activity.WRITING, 'text_delta': Activity.WRITING,
                 'thinking': Activity.THINKING, 'redacted_thinking': Activity.THINKING,
                 'thinking_delta': Activity.THINKING, 'signature_delta': Activity.THINKING,
                 'tool_use': Activity.TOOL, 'server_tool_use': Activity.TOOL, 'input_json_delta': Activity.TOOL}
ACP_ACTIVITY = {'agent_thought_chunk': Activity.THINKING, 'tool_call': Activity.TOOL, 'tool_call_update': Activity.TOOL}


@dataclass(frozen=True)
class TurnRef:
    host: str
    turn: str


@dataclass(frozen=True)
class Answer:
    item_id: str
    snapshot: str


@dataclass(frozen=True)
class Progress:
    kind: Activity


def install(store):
    store.db.execute('''CREATE TABLE IF NOT EXISTS parent_streams (
        turn_id TEXT PRIMARY KEY CHECK(length(turn_id)=32 AND turn_id NOT GLOB '*[^0-9a-f]*'),
        host TEXT NOT NULL, turn TEXT NOT NULL, session_key TEXT NOT NULL, provider TEXT NOT NULL, native TEXT,
        topic TEXT NOT NULL REFERENCES topics(id) ON UPDATE CASCADE, chat INTEGER NOT NULL, thread INTEGER NOT NULL,
        owner INTEGER, reply_to INTEGER, members TEXT NOT NULL,
        decision TEXT NOT NULL DEFAULT 'active' CHECK(decision IN ('active','stopping','stopped','sealed')),
        telegram TEXT NOT NULL DEFAULT 'none'
            CHECK(telegram IN ('none','creating','unknown','bound','edited','cleanup_due','gone')),
        telegram_message INTEGER CHECK(telegram_message>0), sequence INTEGER NOT NULL DEFAULT 0,
        created REAL NOT NULL, updated REAL NOT NULL, stop_cause TEXT, stop_update INTEGER, interrupt TEXT,
        dispatch TEXT CHECK(dispatch IN ('pending','claimed','terminal')), owners TEXT, '''
        + ''.join('%s %s, ' % column for column in stream_delivery.COLUMNS) + '''UNIQUE(host,turn),
        FOREIGN KEY(host,turn) REFERENCES parent_reply_turns(host,turn) ON DELETE CASCADE)''')
    stream_stops.install(store.db)
    stream_delivery.install(store)


def register(session, turn, rows, opens):
    """Record the confirmed rows of an open turn. Only the confirmation that starts a turn with an owner message
    opens it; a later confirmation of the same turn adds its rows, also while a Stop of it waits for its end, so
    its settlement holds every row the turn took. Return whether the turn is open for previews."""
    store = session.store
    with store.transaction():
        saved = store.db.execute('''SELECT r.topic,t.chat,t.thread FROM parent_reply_turns r JOIN topics t ON t.id=r.topic
            WHERE r.host=? AND r.turn=? AND r.checked=0''', (session.host_id, turn)).fetchone()
        if saved is None:
            return False
        stream = store.db.execute('SELECT members,decision,reply_to FROM parent_streams WHERE host=? AND turn=?',
                                  (session.host_id, turn)).fetchone()
        members = set(rows) | (set(json.loads(stream['members'])) if stream is not None else set())
        owners = store.db.execute("SELECT telegram_message FROM messages WHERE kind='owner' AND id IN (%s) ORDER BY id"
                                  % ','.join('?' * len(members)), sorted(members)).fetchall()
        now = time.time()
        if stream is None:
            if not (opens and owners):
                return False
            store.db.execute('''INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,native,topic,chat,
                thread,owner,reply_to,members,created,updated) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (secrets.token_hex(16), session.host_id, turn, session.key, session.provider, session.session_id,
                 saved['topic'], saved['chat'], saved['thread'], store.get('owner'), owners[-1][0],
                 json.dumps(sorted(rows)), now, now))
            return True
        if stream['decision'] not in ('active', 'stopping'):
            return False
        store.db.execute('UPDATE parent_streams SET members=?,reply_to=?,updated=? WHERE host=? AND turn=?',
                         (json.dumps(sorted(members)), owners[-1][0] if owners else stream['reply_to'],
                          now, session.host_id, turn))
        return stream['decision'] == 'active'


def reconcile(session, turn, rows):
    """Record confirmed rows that joined a stopping turn, also after a reattach, without reopening previews."""
    if not rows or turn is None or not stream_stops.present(session.store.db):
        return
    if stream_stops.stopping(session.store, session.host_id, turn) is None:
        return
    try:
        register(session, str(turn), set(rows), False)
    except Exception as error:
        logger.warning('stream membership failed host=%s type=%s', session.host_id, type(error).__name__)


def drop(session, turn=None):
    """This session stops following `turn`, or every turn: neither an open nor a pending binding reaches the
    observer again. The turn may still run on its host."""
    stream = getattr(session, 'stream', None)
    if stream is None:
        return
    if turn is None or stream.turn == str(turn):
        stream.close()
    if turn is None or stream.bound == str(turn):
        stream.bound = None
    if turn is None:
        stream.pending_requests.clear()


def mute(session, turn):
    """The owner stopped `turn`: no preview of it reaches the observer again, while the stream still adds the rows
    the turn's native receipts confirm to it."""
    stream = getattr(session, 'stream', None)
    if stream is not None and stream.turn == str(turn):
        stream.enabled = False


def seal(session, turn=None, proved=False):
    """`turn`, or every turn of the host, reached its final decision or was abandoned: no preview may follow it.
    Only a `proved` normal result also settles a turn being stopped, before its interrupt took effect.
    A database from before the table existed has nothing to seal."""
    store = session.store
    if stream_stops.present(store.db):
        store.db.execute("UPDATE parent_streams SET decision='sealed',updated=? WHERE host=? AND decision='active'"
                         + ('' if turn is None else ' AND turn=?'),
                         (time.time(), session.host_id) + (() if turn is None else (str(turn),)))
        if proved and (stop := stream_stops.stopping(store, session.host_id, turn)) is not None:
            stream_stops.settle(store, stop, (), 'sealed')
    drop(session, turn)


class Stream:
    """The live preview feed of one provider session. It follows at most one turn at a time."""

    def __init__(self, session, observer=None):
        self.session = session
        self.observer = observer
        self.bound = None
        self.pending_requests = set()
        self.stop_lock = None
        self.close()

    @property
    def written(self):
        return next(iter(self.pending_requests), None)

    def close(self):
        self.turn = None
        self.enabled = False
        self.snapshots, self.phases, self.buffers = {}, {}, {}
        self.activity = None
        self.segment = 0

    def bind(self, turn):
        """This session handed the provider the prompt that started `turn`, live. Only the first confirmation of
        a bound turn may open it."""
        self.bound = str(turn)

    def wrote(self, request):
        """This session wrote a request whose response will name the turn it starts. Until every unresolved
        request settles its turn's members and reply target, no event reaches the observer."""
        self.pending_requests.add(str(request))

    def answered(self, request):
        self.pending_requests.discard(str(request))

    def confirm(self, turn, rows):
        """A native confirmation, read live from the provider, that `rows` belong to `turn`. Only a turn this
        session bound opens; a later confirmation of the open turn adds its rows."""
        if self.observer is None or not rows or turn is None:
            return
        turn = str(turn)
        fresh = turn == self.bound and turn != self.turn
        if not fresh and turn != self.turn:
            return
        if fresh:
            self.close()
            self.bound = None
        try:
            joined = register(self.session, turn, set(rows), fresh)
        except Exception as error:
            logger.warning('stream membership failed host=%s type=%s', self.session.host_id, type(error).__name__)
            joined = False
        if fresh and joined:
            self.turn, self.enabled = turn, True
        elif not joined:
            self.enabled = False

    def emit(self, event):
        if not self.enabled or self.observer is None or self.pending_requests:
            return
        if isinstance(event, Answer):
            previous = self.snapshots.get(event.item_id, '')
            if not event.snapshot.startswith(previous):
                self.enabled = False
                return
            if event.snapshot == previous or len(event.snapshot.encode('utf-8', 'surrogatepass')) > SNAPSHOT_BYTES:
                return
            self.snapshots[event.item_id] = event.snapshot
            self.activity = None
        elif event.kind == self.activity:
            return
        else:
            self.activity = event.kind
        try:
            self.observer(TurnRef(self.session.host_id, self.turn), event)
        except (Exception, asyncio.CancelledError) as error:
            logger.warning('stream observer failed host=%s type=%s', self.session.host_id, type(error).__name__)
            self.enabled = False

    def _guarded(self, read, *args):
        if not self.enabled:
            return
        try:
            read(*args)
        except Exception as error:
            logger.warning('stream event failed host=%s type=%s', self.session.host_id, type(error).__name__)
            self.enabled = False

    def claude(self, event):
        """A live Claude stream-json event. Its text shows only as activity until a final answer is proven."""
        self._guarded(self._claude, event)

    def _claude(self, event):
        if event.get('parent_tool_use_id') is not None:
            return
        if event.get('type') == 'stream_event':
            inner = event.get('event')
            if isinstance(inner, dict) and inner.get('type') in ('content_block_start', 'content_block_delta'):
                block = inner.get('content_block') or inner.get('delta')
                kinds = [CLAUDE_BLOCKS.get(block.get('type'))] if isinstance(block, dict) else []
            else:
                kinds = []
        elif event.get('type') == 'assistant' and isinstance(event.get('message'), dict):
            content = event['message'].get('content')
            kinds = [CLAUDE_BLOCKS.get(block.get('type')) for block in content
                     if isinstance(block, dict)] if isinstance(content, list) else []
        else:
            kinds = []
        for kind in kinds:
            if kind is not None:
                self.emit(Progress(kind))

    def codex(self, raw):
        """A live Codex app-server notification. Only an agent message in the final answer phase shows text."""
        self._guarded(self._codex, raw)

    def _codex(self, raw):
        params = raw.get('params')
        if (not isinstance(params, dict) or params.get('threadId') != self.session.session_id
                or str(params.get('turnId')) != self.turn):
            return
        method, item = raw.get('method'), params.get('item')
        item = item if isinstance(item, dict) else {}
        if method == 'item/started' and item.get('type') == 'agentMessage':
            self.phases[item.get('id')] = item.get('phase')
            self.buffers[item.get('id')] = ''
        elif method == 'item/started' and item.get('type') == 'reasoning':
            self.emit(Progress(Activity.THINKING))
        elif method == 'item/started' and item.get('type') in CODEX_TOOLS:
            self.emit(Progress(Activity.TOOL))
        elif method == 'item/agentMessage/delta' and params.get('itemId') in self.buffers:
            item_id, delta = params['itemId'], params.get('delta')
            if not isinstance(delta, str):
                self.enabled = False
            elif self.phases[item_id] != 'final_answer':
                self.emit(Progress(Activity.WRITING))
            elif len(self.buffers[item_id]) <= SNAPSHOT_BYTES:
                self.buffers[item_id] += delta
                self.emit(Answer(str(item_id), self.buffers[item_id]))
        elif method == 'item/completed' and item.get('type') == 'agentMessage':
            phase = item.get('phase') or self.phases.get(item.get('id'))
            self.phases.pop(item.get('id'), None)
            self.buffers.pop(item.get('id'), None)
            if phase == 'final_answer' and isinstance(item.get('text'), str):
                self.emit(Answer(str(item.get('id')), item['text']))

    def acp(self, protocol, raw):
        """Handle one live ACP event through the protocol and return its result. Each agent message segment shows
        its cumulative text; a thought, user or tool update ends the segment."""
        opened = protocol._message_open
        event = protocol.handle(raw)
        self._guarded(self._acp, protocol, raw, event, opened)
        return event

    def _acp(self, protocol, raw, event, opened):
        if isinstance(event, dict) and event.get('type') == 'item.completed':
            if not opened:
                self.segment += 1
            self.emit(Answer(str(self.segment), event['item']['text']))
            return
        params = raw.get('params') if raw.get('method') == 'session/update' else None
        if isinstance(params, dict) and params.get('sessionId') == protocol.session_id:
            kind = ACP_ACTIVITY.get((params.get('update') or {}).get('sessionUpdate'))
            if kind is not None:
                self.emit(Progress(kind))
