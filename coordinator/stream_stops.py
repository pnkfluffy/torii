"""The owner's Stop for one parent turn: a durable intent, one claimed interrupt write, and its settlement.

A stop moves a stream from `active` to `stopping` in one commit and records a fresh interrupt request ID with the
dispatch status `pending`. The writer of the owning session claims it once (`claimed`) and writes the provider's
scoped interrupt. Only the provider's terminal event for that turn settles it (`terminal`): `stopped` when the
provider confirms the cancellation, or `sealed` when a normal result was proved first. A stopped turn never runs
again, and no answer, retry, fallback or continuity notice follows it."""

import asyncio
import json
import logging
import secrets
import time
from dataclasses import dataclass
from pathlib import Path


logger = logging.getLogger(__name__)

COLUMNS = (('stop_cause', 'TEXT'), ('stop_update', 'INTEGER'), ('interrupt', 'TEXT'),
           ('dispatch', "TEXT CHECK(dispatch IN ('pending','claimed','terminal'))"), ('owners', 'TEXT'))
REFUSED = 'The owner stopped this turn, so it can no longer message the owner.'
RECEIPT = 'Stopped.'
ENDED = 'Stopped. The chat session ended before it confirmed the stop.'
SEND_WAIT = 0.05


@dataclass(frozen=True)
class Stop:
    turn_id: str
    host: str
    turn: str
    interrupt: str
    dispatch: str
    session_key: str
    provider: str
    topic: str
    members: tuple


def install(db):
    """Add the stop columns to a stream table from before them; a fresh table gets the same columns."""
    columns = {row[1] for row in db.execute('PRAGMA table_info(parent_streams)')}
    for name, kind in COLUMNS:
        if name not in columns:
            db.execute('ALTER TABLE parent_streams ADD COLUMN %s %s' % (name, kind))


def present(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='parent_streams'").fetchone() is not None


def _stop(row):
    return None if row is None else Stop(row['turn_id'], row['host'], row['turn'], row['interrupt'], row['dispatch'],
                                         row['session_key'], row['provider'], row['topic'],
                                         tuple(json.loads(row['members'])))


def request(store, turn_id, cause, update=None):
    """The owner asked to stop the turn behind `turn_id`. Only an active, unchecked turn with confirmed members on
    its chat's current host becomes `stopping`; return that stop, or None when a result, a report or an earlier
    stop already decided the turn."""
    if not (isinstance(turn_id, str) and isinstance(cause, str) and cause):
        return None
    with store.transaction():
        row = store.db.execute('''SELECT s.* FROM parent_streams s JOIN parent_reply_turns r ON r.host=s.host
            AND r.turn=s.turn WHERE s.turn_id=? AND s.decision='active' AND r.checked=0''', (turn_id,)).fetchone()
        if row is None or not json.loads(row['members']):
            return None
        if (store.get(row['session_key'] + '_host') or {}).get('id') != row['host']:
            return None
        interrupt = secrets.token_hex(16)
        store.db.execute('''UPDATE parent_streams SET decision='stopping',dispatch='pending',interrupt=?,stop_cause=?,
            stop_update=?,updated=? WHERE turn_id=? AND decision='active' ''',
                         (interrupt, cause, update, time.time(), turn_id))
        return _stop(store.db.execute('SELECT * FROM parent_streams WHERE turn_id=?', (turn_id,)).fetchone())


def stopping(store, host, turn=None):
    """The unsettled stop of `turn`, or of any turn of the host."""
    if host is None or not present(store.db):
        return None
    return _stop(store.db.execute("SELECT * FROM parent_streams WHERE host=? AND decision='stopping'"
                                  + ('' if turn is None else ' AND turn=?') + ' ORDER BY created LIMIT 1',
                                  (host,) + (() if turn is None else (str(turn),))).fetchone())


def claim(store, stop):
    """Take the one right to write this stop's interrupt. A second claimer finds it taken, and so does the writer
    of a host its chat has since replaced."""
    with store.transaction():
        if (store.get(stop.session_key + '_host') or {}).get('id') != stop.host:
            return False
        return store.db.execute("""UPDATE parent_streams SET dispatch='claimed',updated=? WHERE turn_id=?
            AND decision='stopping' AND dispatch='pending'""", (time.time(), stop.turn_id)).rowcount == 1


def settle(store, stop, owners, decision='stopped'):
    """Record the terminal outcome of `stop` inside the caller's settlement transaction: the confirmed cancellation,
    or `sealed` when the turn was already decided."""
    store.db.execute("""UPDATE parent_streams SET decision=?,dispatch='terminal',owners=?,updated=?
        WHERE turn_id=? AND decision='stopping'""", (decision, json.dumps(sorted(owners)), time.time(), stop.turn_id))


def fenced(store, rows):
    """The rows a stop holds: members of a turn being stopped, or of a stopped turn. Recovery, retries, fallback
    and continuity skip them; a stopped turn's settlement is their only close."""
    rows = sorted({int(row) for row in rows})
    if not rows or not present(store.db):
        return set()
    return {row[0] for row in store.db.execute(
        "SELECT DISTINCT j.value FROM parent_streams s, json_each(s.members) j WHERE s.decision IN ('stopping','stopped')"
        " AND j.value IN (%s)" % ','.join('?' * len(rows)), rows)}


def stopped_turn(store, host, turn):
    """Whether the owner stopped `turn` of this host, settled or not."""
    return present(store.db) and store.db.execute(
        "SELECT 1 FROM parent_streams WHERE host=? AND turn=? AND decision IN ('stopping','stopped')",
        (host, str(turn))).fetchone() is not None


def holding(store, host):
    """Whether a stop on this host holds new prompt writes until its turn settles."""
    return stopping(store, host) is not None


def ingress(store, host):
    """The handle of the one turn this host runs as a tool call arrives, outside any model argument."""
    if not host or not present(store.db):
        return None
    found = store.db.execute("SELECT turn_id FROM parent_streams WHERE host=? AND decision IN ('active','stopping')",
                             (host,)).fetchall()
    return {'host': host, 'turn': found[0][0] if len(found) == 1 else None}


def arbitrate(store, handle, topic):
    """Inside a parent send's write transaction, decide it against a Stop. A send from a turn being stopped, or an
    ambiguous send while one is, is refused, and so is a late send of a stopped turn. A send that names no turn
    is late too while the host's last turn is a stopped one, as a retry on a fresh connection is. A send of the
    active turn to its own topic is the turn's report: it wins, and no Stop can follow. Return the refusal, or
    None."""
    if not isinstance(handle, dict) or not present(store.db):
        return None
    mine = handle.get('turn')
    for row in store.db.execute("""SELECT s.turn_id,s.decision,NOT EXISTS (SELECT 1 FROM parent_reply_turns n
            WHERE n.host=r.host AND n.rowid>r.rowid) AS last FROM parent_streams s JOIN parent_reply_turns r
            ON r.host=s.host AND r.turn=s.turn WHERE s.host=? AND s.decision IN ('active','stopping','stopped')""",
                                (handle.get('host'),)):
        if row['decision'] == 'stopping' and mine in (None, row['turn_id']) or row['decision'] == 'stopped' and (
                mine == row['turn_id'] or mine is None and row['last']):
            return REFUSED
    if mine is not None and store.db.execute("UPDATE parent_streams SET decision='sealed',updated=? WHERE turn_id=? "
                                             "AND host=? AND topic=? AND decision='active'",
                                             (time.time(), mine, handle.get('host'), topic)).rowcount:
        from .stream_delivery import reported
        reported(store, mine)
    return None


def journaled(process, match):
    """Whether the host journal shows a write that `match` accepts. None when the journal cannot prove it either way.
    A journal entry precedes the child write, so its absence proves the write never went out. Reading the journal
    is what finds a damaged record, so its health counts only after the read."""
    if process is None:
        return None
    lines = process.written_lines()
    if getattr(process, 'history_damaged', False) or getattr(process, 'logs_deleted', False):
        return None
    for line in lines:
        try:
            event = json.loads(line)
        except ValueError:
            return None
        if isinstance(event, dict) and match(event):
            return True
    return False


def gone(store, stop):
    """Whether the host that ran `stop` has ended or was replaced, so no terminal event can still come."""
    if (store.get(stop.session_key + '_host') or {}).get('id') != stop.host:
        return True
    directory = Path(store.directory) / 'hosts' / stop.host
    return not directory.is_dir() or (directory / 'exit.json').exists()


def reconcile(store, key=None):
    """Close each stop whose host ended or was replaced, without a replay. Run before a parent is chosen and again
    once one attached, when a host that died without an exit record has been replaced."""
    from .parent_replies import ended
    if not present(store.db):
        return
    rows = store.db.execute("SELECT * FROM parent_streams WHERE decision='stopping'"
                            + ('' if key is None else ' AND session_key=?'), () if key is None else (key,)).fetchall()
    for stop in map(_stop, rows):
        if gone(store, stop):
            ended(store, stop.host, stop.turn)


def stop(service, turn_id, cause, update=None):
    """Record the owner's Stop and wake the owning writer. Return the stop, or None if nothing can stop."""
    found = request(service.store, turn_id, cause, update)
    if found is not None:
        wake(service, found.host)
    return found


def wake(service, host):
    """Stop the previews of the live session on `host` and start its writer. A writer that is already running
    claims nothing twice."""
    from .parent_streams import mute
    for session in list(service.sessions.values()):
        if getattr(session, 'host_id', None) == host and not getattr(session, 'closed', True):
            if getattr(session, 'stream', None) is not None and (found := stopping(service.store, host)) is not None:
                mute(session, found.turn)
            task = asyncio.create_task(dispatch(session))
            service.turn_stops.add(task)
            task.add_done_callback(service.turn_stops.discard)


async def dispatch(session):
    """Write the session's pending interrupt once. A write still underway gets its native receipt first, and the
    stream keeps adding the rows those receipts confirm to the turn. A claim a crash left behind is written again
    only when the host journal proves it never went out."""
    from . import problems
    from .parent_streams import mute
    stream = session.stream
    if stream.stop_lock is None:
        stream.stop_lock = asyncio.Lock()
    async with stream.stop_lock:
        found = stopping(session.store, session.host_id)
        if found is None or session.closed or found.dispatch not in ('pending', 'claimed'):
            return False
        mute(session, found.turn)
        if found.dispatch == 'claimed':
            written = session.interrupt_written(found)
            if written is not False:
                if written is None:
                    problems.record(session.store, 'coordinator', 'stop-uncertain',
                                    'provider=%s' % session.provider, level=logging.ERROR, every=300,
                                    topic=found.topic)
                return False
            with session.store.transaction():
                session.store.db.execute("UPDATE parent_streams SET dispatch='pending' WHERE turn_id=? "
                                         "AND dispatch='claimed'", (found.turn_id,))
        while session._sending and not session.closed:
            await asyncio.sleep(SEND_WAIT)
        if session.closed or not session.interruptible(found) or not claim(session.store, found):
            return False
        try:
            return await session.interrupt(found)
        except ConnectionError:
            return False
        except Exception as error:
            problems.record(session.store, 'coordinator', 'stop-write-failed', '%s %s' % (
                session.provider, type(error).__name__), level=logging.ERROR, every=300, topic=found.topic)
            return False
