"""Durable direct replies and failure notices for parent turns."""

import asyncio
import json
import logging
import sqlite3

from . import parent_state, parent_streams, problems, reactions, stream_delivery, stream_stops
from .usage_notice import clear_unknown_limit_notice


logger = logging.getLogger(__name__)


FORWARD_RULES = {'opencode': 'all', 'claude': 'owner', 'codex': 'owner', 'antigravity': 'owner'}
NAMES = {'opencode': 'OpenCode', 'codex': 'Codex'}
RETRY_MEMORY = 64
NOTICES = {
    'overloaded': '%s is out of capacity for this model right now. Resend your message shortly or switch models.',
    'context_overflow': 'The %s chat is too long to continue. Start a fresh chat or send a shorter message.',
    'model_unavailable': '%s could not start. Its selected model is unavailable. '
                         'Choose another model and resend your message.',
    'auth_failed': '%s rejected the sign-in for this chat. Sign in again, then resend your message.',
    'empty_reply': '%s returned an empty answer. Resend your message or rephrase it.',
    'max_tokens': '%s stopped at its answer length limit. Ask for a shorter answer or split the request.',
    'refusal': '%s declined to answer this message. Rephrase it or switch models.',
    'reply_failed': '%s could not send its reply to this message. Resend your message.',
}


def started(session, turn, messages, outbox=None, initial=None):
    store = session.store
    topic = (session.key.split(':', 1)[1] if session.key != 'coordinator' else
             store.get('coordinator_session_topic') or store.get('coordinator_home_topic'))
    if outbox is None:
        outbox = outbox_cursor(store, topic)
    with store.transaction():
        carried = set(messages) | set(initial or ())
        carried |= parent_state.notice_rows(store, session.key, carried)
        owner = max((row['id'] for message in carried for row in store.db.execute(
            "SELECT id FROM messages WHERE id=? AND kind='owner'", (message,))), default=0)
        if owner:
            owner_key = session.key + '_pause_owner'
            store.put(owner_key, max(owner, store.get(owner_key) or 0))
        store.db.execute('''INSERT OR IGNORE INTO parent_reply_turns
            (host,turn,provider,topic,outbox_start,messages) VALUES (?,?,?,?,?,?)
            ON CONFLICT(host,turn) DO UPDATE SET outbox_start=MIN(outbox_start,excluded.outbox_start)
            WHERE checked=0''',
                         (session.host_id, str(turn), session.provider, topic, outbox, json.dumps(sorted(messages))))
        initial_key = 'parent_reply_initial:%s:%s' % (session.host_id, turn)
        if initial and not store.get(initial_key):
            store.put(initial_key, sorted(initial))


def abandoned(session, turn=None, *, proved=False):
    """The host no longer runs `turn`, or any turn: its preview generation ends for good. The end of one `turn` is
    its terminal event, so a stop of it settles as stopped unless a proved non-stop result ended it first. A stop
    survives an abandon of every turn, as at the start of a shutdown, until the turn's own end or the host's proved
    exit settles it."""
    if turn is not None and not proved:
        stopped(session.store, session.host_id, turn)
    parent_streams.seal(session, turn, proved=proved)
    _forget(session, turn)


def _forget(session, turn=None):
    parent_streams.drop(session, turn)
    prefix = 'parent_reply_initial:%s:' % session.host_id
    if turn is None:
        session.store.db.execute('DELETE FROM settings WHERE substr(key,1,?)=?', (len(prefix), prefix))
    else:
        session.store.db.execute('DELETE FROM settings WHERE key=?', (prefix + str(turn),))


def wait_until(db, deadline):
    """Let the next writes on `db` wait for another process's lock only until `deadline`, in loop time."""
    left = max(0.0, deadline - asyncio.get_running_loop().time())
    db.execute('PRAGMA busy_timeout=%d' % (left * 1000))


def detached(session, deadline=None):
    """Forget the host's started turns as a detach does, unless another process holds the database
    lock past `deadline`, the end of the wait a shutdown allows. The host runs on, and its next stop
    clears them."""
    if deadline is not None:
        wait_until(session.store.db, deadline)
    try:
        with session.store.db:
            _forget(session)
    except sqlite3.OperationalError as error:
        if 'locked' not in str(error).lower():
            raise
        logger.warning('started turns kept at detach host=%s', session.host_id)


def completed(session, turn, messages, text, *, used_tools=False, replied=()):
    store = session.store
    with store.transaction():
        clear_unknown_limit_notice(store, session.provider.title(), session.account_alias)
        pause_key = session.key + '_selection' if store.get(session.key + '_selection') else 'coordinator_account'
        notice = store.get(pause_key + '_notice')
        if (isinstance(notice, dict) and
                (notice.get('key') or [])[:2] == [session.provider, session.account_alias]):
            store.put(pause_key + '_notice', None)
        _close(session, turn, messages, text, used_tools=used_tools, replied=replied)
        parent_state.forget_notices(store, session.key, messages)


def failed(session, turn, messages, code, detail=None, *, retryable=False, replied=()):
    """Settle a parent turn that ended without a reply.

    A retryable failure requeues the turn's messages once on parents that can resend a message
    to the same live session. Otherwise the owner gets one plain
    notice, unless the turn already answered with telegram_send or carried no owner message.
    The owner messages a lost-turn notice names count as carried by the notice's turn. A turn the owner is
    stopping settles as stopped instead."""
    if stopped(session.store, session.host_id, turn):
        parent_streams.drop(session, turn)
        return
    with session.store.transaction():
        _close(session, turn, messages, None, code, detail, retryable, replied=replied)
        parent_state.forget_notices(session.store, session.key, messages)


def _delegated(store, topic, waiting, jobs):
    """A new dispatch must follow the last waiting message without its own job."""
    starts = [owner['turn_started'] for owner in waiting if owner not in jobs]
    if not starts:
        return True
    if None in starts:
        return False
    return store.db.execute("""
        SELECT 1 FROM workers WHERE topic=:topic AND created>=:start AND resume_of IS NULL
            AND (launch_source IS NULL OR launch_source='cli' OR launch_source LIKE 'coordinator:%')
        UNION ALL
        SELECT 1 FROM service_requests r JOIN workers w ON w.id=json_extract(r.params,'$.worker')
            WHERE r.op='workers.steer' AND r.created>=:start AND w.topic=:topic
            AND r.state IN ('queued','sending','done')
        LIMIT 1""", {'topic': topic, 'start': max(starts)}).fetchone() is not None


def _close(session, turn, messages, text, code=None, detail=None, retryable=False, *, used_tools=False, replied=()):
    """Settle the turn's owner messages. An owner message the agent's telegram_send tried to quote, with no
    reply quoting it in the turn, gets a notice quoting it: a reply to another message of the turn does
    not answer it."""
    store = session.store
    parent_streams.seal(session, turn, proved=True)
    saved = store.db.execute('SELECT * FROM parent_reply_turns WHERE host=? AND turn=?',
                             (session.host_id, str(turn))).fetchone()
    if saved is None:
        owners = [dict(row) for message in messages for row in store.db.execute(
            "SELECT * FROM messages WHERE id=? AND kind='owner' AND turn_started IS NOT NULL "
            "AND delivered IN ('received','sent')", (message,))]
        if not owners and not parent_state.notice_rows(store, session.key, messages):
            if code:
                _problem(session, code, detail)
            return
        started(session, turn, messages, min((owner['turn_outbox'] for owner in owners), default=None))
        saved = store.db.execute('SELECT * FROM parent_reply_turns WHERE host=? AND turn=?',
                                 (session.host_id, str(turn))).fetchone()
    if saved['checked']:
        return
    initial_key = 'parent_reply_initial:%s:%s' % (session.host_id, turn)
    initial = store.get(initial_key) or []
    store.db.execute('DELETE FROM settings WHERE key=?', (initial_key,))
    carried = sorted(set(json.loads(saved['messages'])) | set(messages))
    named = parent_state.notice_rows(store, session.key, carried)
    turn_rows = sorted(named | set(carried))
    owners = [dict(row) for message in turn_rows for row in store.db.execute(
        "SELECT * FROM messages WHERE id=? AND kind='owner' AND delivered IN ('received','sent')", (message,))]
    initial_kinds = [row['kind'] for message in initial for row in
                     store.db.execute('SELECT kind FROM messages WHERE id=?', (message,))]
    event_turn = (owners and initial_kinds and
                  'owner' not in initial_kinds and any(kind in ('event', 'worker_result') for kind in initial_kinds))
    cursor = max((owner['turn_outbox'] for owner in owners if owner['turn_outbox'] is not None),
                 default=saved['outbox_start']) if event_turn else saved['outbox_start']
    predicate = "kind='report'" if event_turn else "kind NOT IN ('local-note','owner-waiting','status','wait-ask')"
    sent = store.db.execute("SELECT 1 FROM outbox WHERE topic=? AND sender=? AND id>? "
                            "AND (retired=0 OR id NOT IN (SELECT outbox FROM outbox_uploads)) AND " + predicate + " LIMIT 1",
                            (saved['topic'], saved['topic'], cursor)).fetchone()
    jobs = [owner for owner in owners if store.db.execute('SELECT 1 FROM tasks WHERE origin=?', (owner['id'],)).fetchone()]
    answered = {owner['id'] for owner in owners if owner['id'] in named and store.db.execute(
        "SELECT 1 FROM outbox WHERE topic=? AND sender=? AND reply_to=? AND kind='report' AND retired=0 "
        "AND id>? AND id<=? LIMIT 1",
        (saved['topic'], saved['topic'], owner['telegram_message'], owner['turn_outbox'] or 0,
         saved['outbox_start'])).fetchone()}
    waiting = [owner for owner in owners if owner['reacted_to'] is None and owner['id'] not in answered]
    text = text.replace('\x00', '').strip() if text is not None else None
    if (not sent and not code and waiting and store.get('delegation_acks', True) is False
            and _delegated(store, saved['topic'], waiting, jobs)):
        text = None
    if text == '' and waiting and not (sent or jobs or used_tools or any(owner['turn_tools'] for owner in owners)):
        code, retryable = 'empty_reply', True
    if code:
        _problem(session, code, detail)
    store.db.execute('UPDATE parent_reply_turns SET checked=1,messages=? WHERE host=? AND turn=?',
                     (json.dumps([owner['id'] for owner in owners]), session.host_id, str(turn)))
    if code and retryable and not sent and not answered and _retry(session, set(messages) | set(carried)):
        return stream_delivery.plan(store, session.host_id, turn, [])
    store.db.executemany('''INSERT INTO parent_reply_owners(message,host,turn) VALUES (?,?,?)
        ON CONFLICT(message) DO UPDATE SET host=excluded.host,turn=excluded.turn''',
                         [(owner['id'], session.host_id, str(turn)) for owner in owners])
    rows = []
    if not sent:
        if answered:
            remaining = [owner for owner in waiting if owner['id'] not in replied]
            if remaining:
                _answer(session, turn, saved, remaining, remaining, jobs, text, code, rows)
        else:
            _answer(session, turn, saved, owners, waiting, jobs, text, code, rows)
    for owner in waiting:
        if owner['id'] in replied and not store.db.execute(
                'SELECT 1 FROM outbox WHERE topic=? AND id>? AND reply_to=? LIMIT 1',
                (saved['topic'], saved['outbox_start'], owner['telegram_message'])).fetchone():
            store.enqueue_report(saved['topic'], notice(session.provider, 'reply_failed'), kind='parent-reply',
                                 sender=saved['topic'], reply_to=owner['telegram_message'], rows=rows)
    stream_delivery.plan(store, session.host_id, turn, rows, bool(sent or answered))


def _answer(session, turn, saved, owners, waiting, jobs, text, code, rows):
    """Answer a turn that sent nothing: the failure notice, or the final text as a reply. `rows` gains the IDs."""
    store = session.store
    for owner in owners:
        if owner not in jobs:
            reactions.set_desired(store, owner['id'], None)
    if code:
        if waiting:
            store.enqueue_report(saved['topic'], notice(session.provider, code), kind='parent-reply',
                                 sender=saved['topic'], reply_to=waiting[-1]['telegram_message'], rows=rows)
        return
    if not text or owners and not waiting or FORWARD_RULES[session.provider] == 'owner' and not owners:
        return
    newest = owners[-1] if owners else None
    outbox = store.enqueue_report(saved['topic'], text, kind='parent-reply', sender=saved['topic'],
        reply_to=(newest['telegram_message'] or newest['reacted_to']) if newest else None, rows=rows)
    store.db.execute('UPDATE parent_reply_turns SET outbox=? WHERE host=? AND turn=?',
                     (outbox, session.host_id, str(turn)))


def stopped(store, host, turn, ended=False):
    """The provider ended `turn` on the owner's Stop, or its host `ended` after one. In one change the turn is
    checked, and each confirmed owner message of it is linked to it once and loses its notices, turn tracking,
    retry entry and reaction; a job keeps its own. The topic gets one receipt that is no reply and no report. No
    answer, retry or replay follows. Return whether this call settled the stop."""
    with store.transaction():
        stop = stream_stops.stopping(store, host, turn)
        if stop is None:
            return False
        saved = store.db.execute('SELECT checked FROM parent_reply_turns WHERE host=? AND turn=?',
                                 (host, str(turn))).fetchone()
        if not saved or saved['checked']:
            stream_stops.settle(store, stop, (), 'sealed')
            return False
        owners = [row['id'] for row in store.db.execute(
            "SELECT id FROM messages WHERE kind='owner' AND id IN (SELECT value FROM json_each(?)) ORDER BY id",
            (json.dumps(stop.members),))]
        stream_stops.settle(store, stop, owners)
        store.db.execute('UPDATE parent_reply_turns SET checked=1,messages=? WHERE host=? AND turn=?',
                         (json.dumps(owners), host, str(turn)))
        store.db.executemany('INSERT INTO parent_reply_owners(message,host,turn) VALUES (?,?,?) '
                             'ON CONFLICT(message) DO UPDATE SET host=excluded.host,turn=excluded.turn',
                             [(owner, host, str(turn)) for owner in owners])
        for owner in owners:
            if not store.db.execute('SELECT 1 FROM tasks WHERE origin=?', (owner,)).fetchone():
                reactions.set_desired(store, owner, None)
        reactions.finish_turn(store, owners)
        parent_state.unname(store, stop.session_key, owners)
        for suffix in ('_turn', '_lost', '_reply_retry'):
            kept = [row for row in store.get(stop.session_key + suffix) or () if row not in owners]
            store.put(stop.session_key + suffix, kept or None)
        store.db.execute('DELETE FROM settings WHERE key=?', ('parent_reply_initial:%s:%s' % (host, turn),))
        if ended:
            problems.record(store, 'coordinator', 'stopped-session-ended', 'provider=%s' % stop.provider,
                            topic=stop.topic, every=300)
        stream_delivery.stopped(store, stop.turn_id, store.enqueue_report(
            stop.topic, stream_stops.ENDED if ended else stream_stops.RECEIPT, kind='stream-stop'))
    return True


def ended(store, host, turn):
    """The host of a turn being stopped ended before its terminal event: close the owner's request unanswered."""
    return stopped(store, host, turn, ended=True)


def _retry(session, rows):
    store = session.store
    key = session.key + '_reply_retry'
    retried = store.get(key) or []
    if not (session.retries_in_place and rows) or rows & set(retried):
        return False
    store.put(key, (retried + sorted(rows))[-RETRY_MEMORY:])
    store.requeue_messages(rows)
    for wire, members in session._rows.items():
        if members & rows:
            session.control.forget_receipt(wire)
    return True


def _problem(session, code, detail):
    problems.record(session.store, 'coordinator', 'parent-turn-failed',
                    'provider=%s code=%s%s' % (session.provider, code, ' ' + detail if detail else ''),
                    every=300, topic=parent_state.key_topic(session.store, session.key), scope=(session.key, code))


def notice(provider, code):
    """The plain owner notice for a parent turn that failed with `code`."""
    name = NAMES.get(provider, provider.title())
    return NOTICES.get(code, 'The %s chat agent failed before it could answer. Resend your message.') % name


def outbox_cursor(store, topic):
    return store.db.execute("SELECT COALESCE(MAX(id),0) FROM outbox WHERE topic=? AND kind!='local-note'",
                            (topic,)).fetchone()[0]
