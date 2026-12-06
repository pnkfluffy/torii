"""Durable direct replies and failure notices for parent turns."""

import json

from . import parent_state, problems, reactions
from .usage_notice import clear_unknown_limit_notice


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
}


def started(session, turn, messages, outbox=None, initial=None):
    store = session.store
    topic = (session.key.split(':', 1)[1] if session.key != 'coordinator' else
             store.get('coordinator_session_topic') or store.get('coordinator_home_topic'))
    if outbox is None:
        outbox = outbox_cursor(store, topic)
    with store.transaction():
        owner = max((row['id'] for message in messages for row in store.db.execute(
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


def abandoned(session, turn=None):
    prefix = 'parent_reply_initial:%s:' % session.host_id
    if turn is None:
        session.store.db.execute('DELETE FROM settings WHERE substr(key,1,?)=?', (len(prefix), prefix))
    else:
        session.store.db.execute('DELETE FROM settings WHERE key=?', (prefix + str(turn),))


def completed(session, turn, messages, text, *, used_tools=False):
    store = session.store
    with store.transaction():
        clear_unknown_limit_notice(store, session.provider.title(), session.account_alias)
        pause_key = session.key + '_selection' if store.get(session.key + '_selection') else 'coordinator_account'
        notice = store.get(pause_key + '_notice')
        if (isinstance(notice, dict) and
                (notice.get('key') or [])[:2] == [session.provider, session.account_alias]):
            store.put(pause_key + '_notice', None)
        _close(session, turn, messages, text, used_tools=used_tools)


def failed(session, turn, messages, code, detail=None, *, retryable=False):
    """Settle a parent turn that ended without a reply.

    A retryable failure requeues the turn's messages once on parents that can resend a message
    to the same live session. Otherwise the owner gets one plain
    notice, unless the turn already answered with telegram_send or carried no owner message."""
    with session.store.transaction():
        _close(session, turn, messages, None, code, detail, retryable)


def _close(session, turn, messages, text, code=None, detail=None, retryable=False, *, used_tools=False):
    store = session.store
    saved = store.db.execute('SELECT * FROM parent_reply_turns WHERE host=? AND turn=?',
                             (session.host_id, str(turn))).fetchone()
    if saved is None:
        owners = [dict(row) for message in messages for row in store.db.execute(
            "SELECT * FROM messages WHERE id=? AND kind='owner' AND turn_started IS NOT NULL "
            "AND delivered IN ('received','sent')", (message,))]
        if not owners:
            if code:
                _problem(session, code, detail)
            return
        started(session, turn, messages, min(owner['turn_outbox'] for owner in owners))
        saved = store.db.execute('SELECT * FROM parent_reply_turns WHERE host=? AND turn=?',
                                 (session.host_id, str(turn))).fetchone()
    if saved['checked']:
        return
    initial_key = 'parent_reply_initial:%s:%s' % (session.host_id, turn)
    initial = store.get(initial_key) or []
    store.db.execute('DELETE FROM settings WHERE key=?', (initial_key,))
    carried = sorted(set(json.loads(saved['messages'])) | set(messages))
    owners = [dict(row) for message in carried for row in store.db.execute(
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
    waiting = [owner for owner in owners if owner['reacted_to'] is None]
    if (text is not None and not text.strip() and waiting and not (sent or jobs or used_tools) and
            not any(owner['turn_tools'] for owner in owners)):
        code, retryable = 'empty_reply', True
    if code:
        _problem(session, code, detail)
    store.db.execute('UPDATE parent_reply_turns SET checked=1,messages=? WHERE host=? AND turn=?',
                     (json.dumps([owner['id'] for owner in owners]), session.host_id, str(turn)))
    if code and retryable and not sent and _retry(session, set(messages) | set(carried)):
        return
    store.db.executemany('''INSERT INTO parent_reply_owners(message,host,turn) VALUES (?,?,?)
        ON CONFLICT(message) DO UPDATE SET host=excluded.host,turn=excluded.turn''',
                         [(owner['id'], session.host_id, str(turn)) for owner in owners])
    if sent:
        return
    for owner in owners:
        if owner not in jobs:
            reactions.set_desired(store, owner['id'], None)
    if code:
        if waiting:
            store.enqueue_report(saved['topic'], notice(session.provider, code), kind='parent-reply',
                                 sender=saved['topic'], reply_to=waiting[-1]['telegram_message'])
        return
    if not text.strip() or owners and not waiting or FORWARD_RULES[session.provider] == 'owner' and not owners:
        return
    newest = owners[-1] if owners else None
    outbox = store.enqueue_report(saved['topic'], text, kind='parent-reply', sender=saved['topic'],
        reply_to=(newest['telegram_message'] or newest['reacted_to']) if newest else None)
    store.db.execute('UPDATE parent_reply_turns SET outbox=? WHERE host=? AND turn=?',
                     (outbox, session.host_id, str(turn)))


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
