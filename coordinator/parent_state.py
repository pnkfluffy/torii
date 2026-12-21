"""Detached parent lifecycle and message recovery shared by parent providers."""

import asyncio
import json
import logging
import shutil
import sqlite3
import time
from typing import NamedTuple
import uuid

from . import adapters, mcp_authority, problems, stream_stops
from .accounts import AccountBroker
from .host import HostClient
from .policy import COORDINATOR_MODEL, PARENT_EFFORT
from .reactions import finish_turn


logger = logging.getLogger(__name__)
FAILED_START_SECONDS = 900
FAILED_START_MAX_SECONDS = 24 * 3600
RESTART_TASKS = 50
RESTART_TASK_TITLE = 200
RESTART_WORKERS = 30
RESTART_MESSAGES = 10
RESTART_MESSAGE_CHARS = 4000
RESTART_MESSAGE_HEAD = 500
RESTART_NOTICE_CHARS = 2 * RESTART_MESSAGE_CHARS
_active_clients = set()
REFUSED = 'refused'
LOST_TURN = ('Your last turn stopped before it finished. These messages are already in this conversation '
             'and have no reply: %s. Check what you already did for them, then answer them.')
UNSEEN = 'Your last turn stopped before it finished. These messages are missing from this conversation'
UNSEEN_TURN = UNSEEN + (' and have no reply: %s. You may already have acted on them. Inspect actual state first so '
                        'you do not repeat completed work, then answer them.')
ATTACHMENTS_LEFT_OUT = ' (its attachments are not repeated here; ask the owner for them if you need them)'


def key_topic(store, key):
    """The chat topic of a parent session key."""
    return (store.get('coordinator_session_topic') or store.get('coordinator_home_topic')
            if key == 'coordinator' else key.split(':', 1)[1])


def topic_enabled(store, key):
    topic = key_topic(store, key)
    config = store.topic(topic) if topic else None
    return topic is None or topic == store.get('coordinator_home_topic') or bool(config and config['enabled'])


def opencode_pick_problem(store):
    from . import opencode_accounts
    if store.get('opencode_enabled') is not True:
        return 'OpenCode is off. Turn on delegation.opencode first.'
    if opencode_accounts.active(store) is None:
        return 'Select an OpenCode account with opencode.use first.'
    return None


def effective_agent(store, key='coordinator', provider=None, model=None):
    pick = store.get(key + '_selection')
    selection = pick or store.get('parent_selection') or {}
    provider = provider or selection.get('provider') or ('claude' if AccountBroker(store).select(model=effective_agent(store, key, 'claude', model)['model']) else 'codex')
    matched = selection if selection.get('provider') == provider else {}
    setting, default = (('coordinator_model', COORDINATOR_MODEL) if provider == 'claude'
                        else ('codex_model', 'gpt-6.3-astra'))
    selected_model = matched.get('model') or model or store.get(setting) or default
    if provider == 'antigravity':
        from .antigravity_accounts import DEFAULT_MODEL
        selected_model = matched.get('model') or DEFAULT_MODEL
    effort = matched.get('effort') or store.get(provider + '_parent_effort') or PARENT_EFFORT
    if provider in ('claude', 'codex'):
        from .loadout import effective, topic_for_key
        defaults = effective(store, topic_for_key(store, key), base={
            'coordinators.' + provider + '.model': selected_model,
            'coordinators.' + provider + '.effort': effort})[0]['coordinators'][provider]
        selected_model = defaults['model']
        effort = defaults['effort']
    if provider == 'opencode':
        from . import opencode_accounts
        selected_model = (opencode_accounts.accounts(store).get(opencode_accounts.active(store)) or {}).get('model')
        effort = None
    effort = adapters.safe_effort(provider, selected_model, effort)
    return {'provider': provider, 'model': selected_model, 'effort': effort,
            'revision': pick['revision'] if pick else store.get('parent_selection_revision', 0),
            'picked': bool(pick), 'selection': selection}


def failed_start(store, key, provider):
    """Count this chat's picked agent as out for a while after it did not start.

    The wait doubles with each failure in a row, up to a day.
    """
    with store.db:
        failed = store.get(key + '_start_failed') or {}
        count = failed.get('count', 1) + 1 if failed.get('provider') == provider and not failed.get('missing') else 1
        store.put(key + '_start_failed', {'provider': provider, 'count': count, 'until': time.time() + min(
            FAILED_START_SECONDS * 2 ** (count - 1), FAILED_START_MAX_SECONDS)})


def missing_cli(store, key, provider, binary):
    """Count this chat's picked agent as out while its CLI is missing."""
    failed = {'provider': provider, 'until': 0, 'missing': binary}
    if store.get(key + '_start_failed') != failed:
        with store.db:
            store.put(key + '_start_failed', failed)


def provider_out(store, key, provider, accounts=None, model=None):
    """Whether a provider cannot run this chat now. A ChatGPT pick that is signed out is not out:
    the chat waits for the owner."""
    failed = store.get(key + '_start_failed') or {}
    if failed.get('provider') == provider and (failed.get('until', 0) > time.time() or
                                               failed.get('missing') and not shutil.which(failed['missing'])):
        return True
    if provider == 'claude':
        return (accounts or AccountBroker(store)).select(
            model=effective_agent(store, key, 'claude', model)['model']) is None
    if provider == 'antigravity':
        from .antigravity_parent import out
        return out(store, key)
    if provider == 'opencode':
        from . import opencode_runtime
        from .session import AccountsUnavailable
        try:
            opencode_runtime.parent_ready(store)
        except AccountsUnavailable:
            return True
        return False
    if provider == 'codex':
        from .codex_accounts import CodexBroker
        codex = CodexBroker(store)
        return ((codex.signed_in(codex.active()) or key == 'coordinator')
                and codex.parent_account(effective_agent(store, key, 'codex')['model']) is None)
    return False


def providers(store, key):
    """The providers that may run this chat, in order: its selection, then the general route list.

    A chat moves to the next of them while its own provider is out. On each provider it runs
    that provider's chat-agent model and thinking.
    """
    from . import moves
    own = effective_agent(store, key)['selection'].get('provider') or 'claude'
    topic = key_topic(store, key)
    order = [own]
    for entry in moves.chain(store, {'provider': own, 'model': None, 'topic': topic}):
        name = entry['provider']
        if name not in order:
            order.append(name)
    return order


def selection_changed(session):
    if session.store.get(session.key + '_new'):
        return True
    agent = effective_agent(session.store, session.key, model=session.model)
    selected = agent['selection']
    host = session.store.get(session.key + '_host') or {}
    if host.get('picked', False) != agent['picked']:
        return True
    provider = host.get('provider', 'claude')
    if not selected:
        return provider != 'claude' and not provider_out(session.store, session.key, 'claude')
    if provider == 'opencode':
        from . import opencode_accounts
        if host.get('account') != opencode_accounts.active(session.store):
            return True
    if (provider != selected['provider'] and provider_out(session.store, session.key, selected['provider'])
            and provider in providers(session.store, session.key)):
        backup = effective_agent(session.store, session.key, provider, session.model)
        if not agent['picked']:
            return backup['model'] != session.model
        return (backup['model'] != session.model or backup['effort'] != host.get('effort') or
                agent['revision'] != session.store.get(session.key + '_selection_revision'))
    if agent['picked']:
        return (agent['provider'] != provider or agent['model'] != session.model or
                agent['effort'] != host.get('effort') or
                agent['revision'] != session.store.get(session.key + '_selection_revision'))
    return agent['provider'] != provider or agent['model'] != session.model


async def retire(session):
    """Close idle native input and let the host record its exit without sending a signal."""
    try:
        await session.process.request('close_stdin')
    except Exception as error:
        problems.record(session.store, 'coordinator', 'parent-selection-pending',
                        'Native input close failed: ' + type(error).__name__, level=logging.ERROR, every=3600)


async def monitor(self):
    try:
        await self.process.wait()
        await asyncio.gather(self.tasks[0], return_exceptions=True)
    finally:
        self.closed = True
        self.busy = False
        self.protocol.disconnect()
        self.tasks[0].cancel()
        await asyncio.gather(self.tasks[0], return_exceptions=True)
        self.tasks[1].cancel()
        await asyncio.gather(self.tasks[1], return_exceptions=True)
        try:
            await self.control.wait_closed()
        finally:
            self.process.detach()
            if self.process.returncode is not None and (self.store.get(self.key + '_host') or {}).get('id') == self.host_id:
                with self.store.db:
                    self.store.put(self.key + '_host', None)
            _active_clients.discard((str((self.runner.state_dir / 'hosts').resolve()), self.key))
            if self.process.returncode is not None:
                from .parent_replies import ended
                try:
                    while (stop := stream_stops.stopping(self.store, self.host_id)) is not None:
                        ended(self.store, stop.host, stop.turn)
                except sqlite3.Error as error:
                    logger.warning('stopped turn not settled session=%s type=%s', self.session_id, type(error).__name__)
            if self.rejected and self.process.returncode is not None:
                try:
                    self._settle(self._relaunch_rows)
                except sqlite3.Error as error:
                    logger.warning('relaunched messages not settled session=%s type=%s',
                                   self.session_id, type(error).__name__)
            if self._unreplayed and not self.rejected and self.process.returncode is not None:
                try:
                    self.store.messages_unconfirmed(self._unreplayed - stream_stops.fenced(self.store, self._unreplayed),
                                                    'session_closed')
                except sqlite3.Error as error:
                    logger.warning('unreplayed messages not marked uncertain session=%s type=%s',
                                   self.session_id, type(error).__name__)
            if getattr(self, 'provider', None) == 'opencode':
                logger.info('coordinator session closed session=%s exit=%s failure=%s detail=%s',
                            self.session_id, self.process.returncode, self._failure or 'none',
                            getattr(self, '_failure_detail', None))
            else:
                logger.info('coordinator session closed session=%s exit=%s', self.session_id, self.process.returncode)
            if not self._stopping and not self.rejected:
                detail = 'exit=%s failure=%s' % (self.process.returncode, self._failure or 'none')
                if getattr(self, '_failure_detail', None):
                    detail += ' ' + self._failure_detail
                problems.record(self.store, 'coordinator', 'session-closed', detail, level=logging.ERROR, every=300)


def track(self, rows):
    """Save the running turn so a reattached parent can recover its messages if it fails."""
    self._turn_rows = rows
    with self.store.db:
        self.store.put(self.key + '_turn', sorted(rows))


def restart_notices(store, key):
    """The messages each restart notice of this parent named, by notice, for every notice whose turn may still be
    lost. A later restart notice keeps the earlier ones, so losing an earlier notice's turn still names its messages."""
    saved = store.get(key + '_restart_rows') or {}
    return {int(notice): rows for notice, rows in ({saved['id']: saved['rows']} if 'id' in saved else saved).items()}


def save_restart_notice(store, key, notice, rows):
    """Record the messages a new restart notice names, next to earlier notices whose turn is still open or lost."""
    unfinished = set(store.get(key + '_turn') or ()) | set(store.get(key + '_lost') or ())
    kept = {item: named for item, named in restart_notices(store, key).items() if item in unfinished}
    kept[notice] = list(rows)
    store.put(key + '_restart_rows', {str(item): named for item, named in sorted(kept.items())})


class Send(NamedTuple):
    call: str
    arguments: object

    def target(self):
        if not isinstance(self.arguments, dict):
            return None
        topic, reply = self.arguments.get('topic'), self.arguments.get('reply_to')
        if (topic is None or isinstance(topic, str)) and (reply is None or type(reply) is int):
            return topic, reply
        return None


class ToolResult(NamedTuple):
    call: str
    content: object

    def queued(self):
        blocks = self.content if isinstance(self.content, list) else [self.content]
        for block in blocks:
            text = block.get('text') if isinstance(block, dict) else block
            if isinstance(text, str) and ('Telegram message queued.' in text or 'Telegram attachment sent.' in text):
                return True
        return False


def followups(entries):
    """Index the last showing of each row, model output and confirmed send by transcript position."""
    shown, pending, replies = {}, {}, {}
    output = 0
    for position, entry in enumerate(entries, 1):
        if isinstance(entry, set):
            shown.update(dict.fromkeys(entry, position))
        elif isinstance(entry, ToolResult):
            send = pending.pop(entry.call, None) if isinstance(entry.call, str) else None
            if send and entry.queued():
                sent, target = send
                replies[target] = max(sent, replies.get(target, 0))
        else:
            output = position
            if isinstance(entry, Send) and isinstance(entry.call, str) and entry.call:
                target = entry.target()
                if target is not None:
                    pending[entry.call] = position, target
    return shown, output, replies


def settle(store, key, rows, recorded=None, followed=None, kept=True):
    """A message whose turn closed is done, and so is one the transcript shows answered after its last showing. A
    lost-turn notice names any other: one the transcript shows by its number, one it lacks with its text. Only a
    message the agent cannot have started is sent again. When the next agent does not keep the conversation, the
    notice gives the text of every message it names."""
    rows = set(rows)
    notices = restart_notices(store, key)
    named = sorted({row for notice, items in notices.items() if notice in rows for row in items})
    if named:
        rows |= {row[0] for row in store.db.execute(
            "SELECT id FROM messages WHERE delivered='received' AND receipt='restart_notice' AND id IN (%s)" %
            ','.join('?' * len(named)), named)}
    rows -= stream_stops.fenced(store, rows)
    open_rows = rows - {row[0] for row in store.db.execute(
        'SELECT message FROM parent_reply_owners WHERE message IN (%s)' % ','.join('?' * len(rows)), sorted(rows))}
    shown, output, replies = followed(open_rows) if followed else followups([set(recorded(open_rows))])
    default = key_topic(store, key)
    for (topic, reply), sent in list(replies.items()):
        if topic is None:
            replies[default, reply] = max(sent, replies.get((default, reply), 0))
    recovery = store.get(key + '_lost_turns') or {}
    positions = {}
    for row in open_rows & shown.keys():
        for item in (*recovery.get(str(row), [row]), *notices.get(row, ())):
            positions[item] = max(shown[row], positions.get(item, 0))
    answered = {message for message, topic, kind in store.db.execute(
        'SELECT id,topic,kind FROM messages WHERE id IN (%s)' % ','.join('?' * len(positions)), sorted(positions))
        if positions[message] < (output if kind == 'event' else
                                 max(replies.get((topic, None), 0), replies.get((topic, message), 0)))}
    seen = open_rows & shown.keys() if kept else set()
    again = unstarted(store, open_rows - seen - answered)
    unseen = open_rows - seen - answered - again
    with store.db:
        for found, notice in ((seen, LOST_TURN), (unseen, UNSEEN_TURN)):
            topics = {}
            for row in store.db.execute('SELECT id,topic,receipt,text,images FROM messages WHERE id IN (%s) ORDER BY id' %
                                        ','.join('?' * len(found)), sorted(found)).fetchall():
                topics.setdefault(row['topic'], []).append(row)
                if row['receipt'] != REFUSED:
                    store.db.executemany("UPDATE messages SET receipt='replayed' WHERE id=? AND receipt=?",
                                         [(item, REFUSED) for item in recovery.get(str(row['id']), ())])
            for topic, members in topics.items():
                for group in notice_groups(members) if found is unseen else [members]:
                    names = sorted({item for row in group for item in recovery.get(str(row['id']), [row['id']])} - answered)
                    if not names:
                        continue
                    text = notice % ', '.join('message=%d' % item for item in names)
                    if found is unseen:
                        text += ''.join(map(unseen_line, group))
                    recovery[str(store.message_save(topic, 'callback', text)['id'])] = names
        store.put(key + '_lost_turns', recovery or None)
        store.db.executemany("UPDATE messages SET delivered='received',receipt='turn_lost',updated=? WHERE id=?",
                             [(time.time(), row) for row in sorted(unseen)])
        store.requeue_messages(again)
        finish_turn(store, rows)
        turn = set(store.get(key + '_turn') or [])
        if turn & rows:
            store.put(key + '_turn', sorted(turn - rows))
        store.put(key + '_lost', None)


def unseen_line(row):
    return '\nMessage %d: %s%s' % (row['id'], row['text'], ATTACHMENTS_LEFT_OUT if json.loads(row['images'] or '[]') else '')


def notice_groups(members):
    """Split the messages a notice repeats in full, so no notice outgrows a restart notice. Every message keeps
    its number and its whole text; one longer than the limit goes alone."""
    groups, size = [[]], len(UNSEEN_TURN)
    for row in members:
        cost = len(unseen_line(row)) + len('message=%d, ' % row['id'])
        if groups[-1] and size + cost > RESTART_NOTICE_CHARS:
            groups.append([])
            size = len(UNSEEN_TURN)
        groups[-1].append(row)
        size += cost
    return groups


def unstarted(store, rows):
    """The messages an agent cannot have started: the provider refused them, they wait to be sent, or they
    are no owner message."""
    rows = sorted(rows)
    return {row[0] for row in store.db.execute(
        "SELECT id FROM messages WHERE (kind!='owner' OR delivered='pending' OR receipt IS ?) AND id IN (%s)" %
        ','.join('?' * len(rows)), [REFUSED] + rows)}


def refused(store, rows):
    """Record that the provider refused to run these messages, so another agent may run them."""
    store.messages_confirm(rows, REFUSED, settle_notices=False)


def refuse_turn(session, rows):
    """Record the provider's refusal of these messages of the running turn. In the same change they leave the
    running turn and count as lost, so a restart that finds this parent still running settles them once it stops,
    instead of closing them with the parent's next turn. A stopped turn's messages are no refusal."""
    rows = set(rows) - stream_stops.fenced(session.store, rows)
    if not rows:
        return
    store = session.store
    with store.db:
        refused(store, rows)
        session._lost |= rows
        store.put(session.key + '_lost', sorted(set(store.get(session.key + '_lost') or []) | session._lost))
        session._track(session._turn_rows - rows)


def lose_turn(store, key):
    """Count the unfinished messages of a turn whose parent is gone as lost."""
    turn = store.get(key + '_turn') or []
    unfinished = {row[0] for row in store.db.execute(
        "SELECT id FROM messages WHERE delivered IN ('received','uncertain') AND id IN (%s)" % ','.join('?' * len(turn)), turn)}
    unfinished -= stream_stops.fenced(store, unfinished)
    if unfinished:
        store.put(key + '_lost', sorted(set(store.get(key + '_lost') or []) | unfinished))
    store.put(key + '_turn', None)


def hand_over(store, key, followed=None):
    """Before another agent takes this chat, settle what the old agent leaves, in one change that is on disk before
    the new agent starts. A notice names each owner message the old agent had or may have had, with its full text.
    A notice that points into the old conversation is retired, and so is a restart notice the old agent did not
    finish; their messages are named the same way. Only what no agent can have started is sent again. A message the
    old transcript shows answered is done."""
    saved = store.get(key + '_lost_turns') or {}
    asked = {row for rows in (store.get(key + '_turn'), store.get(key + '_lost'), map(int, saved), *saved.values(),
                              *restart_notices(store, key).values()) for row in rows or ()}
    asked.update(row[0] for row in store.db.execute(
        "SELECT id FROM messages WHERE topic=? AND kind='owner' AND delivered='uncertain'", (key_topic(store, key),)))
    asked -= stream_stops.fenced(store, asked)
    shown, output, replies = followed(asked) if followed and asked else ({}, 0, {})
    with store.db:
        lose_turn(store, key)
        lost = set(store.get(key + '_lost') or [])
        saved = store.get(key + '_lost_turns') or {}
        waiting = lost | {row['id'] for row in store.messages_pending()}
        kept = {callback: rows for callback, rows in saved.items()
                if int(callback) in waiting and int(callback) not in shown and store.db.execute(
                    'SELECT 1 FROM messages WHERE id=? AND instr(text,?)=1', (int(callback), UNSEEN)).fetchone()}
        retired = {int(callback): rows for callback, rows in saved.items() if callback not in kept}
        for callback in lost & set(retired):
            store.db.executemany(
                "UPDATE messages SET receipt='replayed' WHERE id=? AND receipt=? AND EXISTS (SELECT 1 FROM messages "
                "WHERE id=? AND delivered!='pending' AND receipt IS NOT ?)",
                [(row, REFUSED, callback, REFUSED) for row in retired[callback]])
        store.db.executemany("UPDATE messages SET delivered='received',receipt='superseded' WHERE id=?",
                             [(callback,) for callback in retired])
        store.put(key + '_lost_turns', kept or None)
        named = {row for callback, rows in retired.items() if callback in waiting for row in rows}
        open_notices = waiting | named
        named.update(row for notice, rows in restart_notices(store, key).items() if notice in open_notices for row in rows)
        named.update(row[0] for row in store.db.execute(
            "SELECT id FROM messages WHERE topic=? AND kind='owner' AND delivered='uncertain'", (key_topic(store, key),)))
        named -= {row for rows in kept.values() for row in rows}
        for callback in shown.keys() & retired.keys():
            for row in retired[callback]:
                shown[row] = max(shown[callback], shown.get(row, 0))
        settle(store, key, (lost | named) - set(retired), followed=lambda rows: (shown, output, replies), kept=False)


def notice_rows(store, key, rows):
    """The messages that the lost-turn notices among these rows name. They belong to the notice's turn."""
    saved = store.get(key + '_lost_turns') or {}
    return {row for notice in rows for row in saved.get(str(notice), ())}


def unname(store, key, rows):
    """The owner stopped these messages, so no lost-turn notice names them again. A pending notice is rebuilt from
    its surviving members, or retired when none remain."""
    saved = store.get(key + '_lost_turns') or {}
    kept, now = {}, time.time()
    for notice, named in saved.items():
        surviving = sorted(row for row in named if row not in rows)
        if surviving:
            kept[notice] = surviving
        if surviving == named:
            continue
        pending = store.db.execute("SELECT text FROM messages WHERE id=? AND delivered IN ('pending','sent')",
                                   (int(notice),)).fetchone()
        if pending is None:
            continue
        if not surviving:
            store.db.execute("UPDATE messages SET delivered='received',receipt='superseded',updated=? "
                             "WHERE id=? AND delivered IN ('pending','sent')", (now, int(notice)))
            continue
        names = ', '.join('message=%d' % item for item in surviving)
        if pending['text'].startswith(UNSEEN):
            members = store.db.execute('SELECT id,text,images FROM messages WHERE id IN (%s) ORDER BY id' %
                                       ','.join('?' * len(surviving)), surviving).fetchall()
            text = UNSEEN_TURN % names + ''.join(map(unseen_line, members))
        else:
            text = LOST_TURN % names
        store.db.execute("UPDATE messages SET text=?,updated=? WHERE id=? AND delivered IN ('pending','sent')",
                         (text, now, int(notice)))
    if kept != saved:
        store.put(key + '_lost_turns', kept or None)


def forget_notices(store, key, rows):
    """A lost-turn notice whose turn closed cannot be lost again, so stop remembering which messages it names.
    A notice sent again after an empty reply still waits, and stays."""
    saved = store.get(key + '_lost_turns') or {}
    rows = sorted(set(rows) & set(map(int, saved)))
    closed = {str(row[0]) for row in store.db.execute(
        "SELECT id FROM messages WHERE delivered!='pending' AND id IN (%s)" % ','.join('?' * len(rows)), rows)}
    if closed:
        store.put(key + '_lost_turns', {callback: named for callback, named in saved.items() if callback not in closed} or None)


async def attach(session, saved_host, fingerprint):
    if not saved_host:
        return None
    directory = session.runner.state_dir / 'hosts' / saved_host['id']
    state = await HostClient(directory).recover_state()
    if state == 'running':
        try:
            await HostClient(directory).connect()
        except RuntimeError:
            state = 'dead'
    if state == 'dead' or HostClient(directory).logs_deleted:
        with session.store.db:
            session.store.put(session.key + '_host', None)
        return None
    session.host_id = saved_host['id']
    session.account_alias = saved_host['account']
    session.model = saved_host['model']
    session.outdated = saved_host.get('fingerprint') != fingerprint or 'mcp' not in saved_host
    key = session.key + '_host_seq'
    seq = max(session.store.get(key, 0), session.store.consumed.get(key, 0))
    session.process = HostClient.attach(directory, last_seq=seq, on_seq=session.store.consumer(key))
    past, later = [], []
    try:
        past = list(session.process.history(seq))
        later = list(session.process.history_after(seq))
        session._unread_reattach_events = len(later)
    except (OSError, ValueError, KeyError, TypeError):
        session._recovery_uncertain = True
    spec = json.loads((directory / 'spec.json').read_text())
    env = spec.get('env')
    if spec.get('provider') in ('claude', 'codex', 'opencode'):
        from .session_storage import launch_parent
        if 'fresh' not in spec:
            spec['fresh'] = ('--session-id' in spec.get('argv', []) if spec['provider'] == 'claude' else
                             not any(name.startswith(spec['provider'] + '-') for name in spec.get('locks', [])))
        launch_parent(session, spec)
    return {'state': state, 'past': past, 'later': later, 'env': env}


async def launch(session, spec, fingerprint, private=None):
    """Launch a parent host. Returns its MCP authority token, or None when the chat is off."""
    if not topic_enabled(session.store, session.key):
        return None
    session.host_id = 'coordinator-' + str(uuid.uuid4())
    agent = effective_agent(session.store, session.key, spec['provider'], session.model)
    token, digest = mcp_authority.mint(session.host_id, key_topic(session.store, session.key))
    host = {'id': session.host_id, 'account': session.account_alias, 'model': session.model,
            'provider': spec['provider'], 'fingerprint': fingerprint, 'mcp': digest}
    if agent['picked']:
        host.update(picked=True, effort=agent['effort'])
    with session.store.db:
        lose_turn(session.store, session.key)
        session.store.put(session.key + '_host', host)
        session.store.put(session.key + '_selection_revision', agent['revision'])
        session.store.put(session.key + '_host_seq', 0)
        session.store.consumed.pop(session.key + '_host_seq', None)
    from .session_storage import launch_parent
    from .extension import active
    spec = dict(spec, env=active().topic_environment(session.store, key_topic(session.store, session.key), spec['env']))
    launch_parent(session, spec)
    directory = session.runner.state_dir / 'hosts' / session.host_id
    session.process = await HostClient.launch(
        directory, spec, on_seq=session.store.consumer(session.key + '_host_seq'),
        private=mcp_authority.private(private, token), record_failure=True)
    return token

def uncertain_summary(rows):
    """Bound the uncertain messages a restart prompt repeats: the newest few, each cut short."""
    shown = []
    size = 0
    for row in sorted(rows, key=lambda item: item['id'], reverse=True)[:RESTART_MESSAGES]:
        text = row['text']
        text = text if len(text) <= RESTART_MESSAGE_HEAD else text[:RESTART_MESSAGE_HEAD] + '…'
        if size + len(text) > RESTART_MESSAGE_CHARS:
            break
        shown.append(dict(row, text=text))
        size += len(text)
    return {'count': len(rows), 'shown': shown, 'not_shown': len(rows) - len(shown)}


def jobs_summary(store, open_tasks, limit=RESTART_NOTICE_CHARS):
    task_ids = {row['id'] for row in open_tasks}
    live = [dict(worker) for worker in store.db.execute(
        "SELECT id,task,provider,status,work FROM workers "
        "WHERE status IN ('queued','waiting_for_secret','waiting_for_quota','running') ORDER BY id DESC")
        if worker['task'] in task_ids] if task_ids else []
    live_tasks = {worker['task'] for worker in live}
    summary = {'live_workers': live[:RESTART_WORKERS], 'live_workers_not_shown': max(0, len(live) - RESTART_WORKERS),
               'count': len(open_tasks), 'shown': [], 'not_shown': len(open_tasks)}
    while len(json.dumps(summary, separators=(',', ':'), sort_keys=True)) > limit and summary['live_workers']:
        summary['live_workers'].pop()
        summary['live_workers_not_shown'] += 1
    ordered = sorted(open_tasks, key=lambda item: (item['id'] in live_tasks, item['updated'], item['id']), reverse=True)
    for row in ordered[:RESTART_TASKS]:
        stage = store.db.execute('SELECT stage FROM task_stamps WHERE task=? ORDER BY id DESC LIMIT 1',
                                 (row['id'],)).fetchone()
        finished = store.db.execute(
            "SELECT id,result FROM workers WHERE task=? AND status='done' ORDER BY updated DESC,id DESC LIMIT 1",
            (row['id'],)).fetchone()
        result = json.loads(finished['result'] or '{}') if finished else {}
        title = row['title']
        job = {'id': row['id'], 'topic': row['topic'], 'number': row['number'],
               'title': title if len(title) <= RESTART_TASK_TITLE else title[:RESTART_TASK_TITLE] + '…',
               'stage': stage['stage'] if stage else None, 'notes': (row['notes'] or '')[:500],
               'finished': {
                   'id': finished['id'], 'success': result.get('success'), 'failure_code': result.get('failure_code'),
                   'text': (result.get('text') or '')[:200]} if finished else None}
        summary['shown'].append(job)
        summary['not_shown'] -= 1
        encoded = json.dumps(summary, separators=(',', ':'), sort_keys=True)
        fields = [(job, 'notes')]
        if job['finished']:
            fields.append((job['finished'], 'text'))
        fields.append((job, 'title'))
        for item, field in fields:
            if len(encoded) <= limit:
                break
            text = item[field]
            item[field] = ''
            encoded = json.dumps(summary, separators=(',', ':'), sort_keys=True)
            if len(encoded) <= limit:
                low, high = -1, len(text)
                while low < high:
                    middle = (low + high + 1) // 2
                    item[field] = text[:middle] + '…'
                    candidate = json.dumps(summary, separators=(',', ':'), sort_keys=True)
                    if len(candidate) <= limit:
                        low = middle
                    else:
                        high = middle - 1
                item[field] = text[:low] + '…' if low >= 0 else ''
                encoded = json.dumps(summary, separators=(',', ':'), sort_keys=True)
        if len(encoded) > limit:
            summary['shown'].pop()
            summary['not_shown'] += 1
            break
    return json.dumps(summary, separators=(',', ':'), sort_keys=True)


def restarted_prompt(open_tasks, uncertain_messages=None, store=None):
    summary = json.loads(jobs_summary(store, open_tasks))
    jobs = {row['id']: row for row in open_tasks}
    def label(job):
        topic = store.topic(job['topic'])
        return 'Job %s (#%s, %s [%s])' % (job['id'], job['number'], topic['name'], job['topic'])
    lines = ['The service restarted. Open jobs:']
    for worker in summary['live_workers']:
        lines.append('Worker %s: %s, %s, %s' % (worker['id'], label(jobs[worker['task']]), worker['provider'], worker['status']))
    if summary['live_workers_not_shown']:
        lines.append('%d live workers not shown.' % summary['live_workers_not_shown'])
    for job in summary['shown']:
        line = '%s: %s' % (label(job), job['title'])
        if job['finished']:
            result = job['finished']
            line += ' | Worker %s: %s %s' % (result['id'], result['failure_code'] or ('succeeded' if result['success'] else 'failed'), result['text'].replace('\n', ' '))
        lines.append(line)
    if summary['not_shown']:
        lines.append('%d open jobs not shown.' % summary['not_shown'])
    guidance = 'Inspect current state before acting. Do not repeat completed work. Use tasks.get for job notes, and tasks.list and workers.list for the rest.'
    messages = []
    for row in uncertain_messages or []:
        row = dict(row)
        if row['kind'] == 'worker_result':
            try:
                result = json.loads(row['text'])
                row['text'] = 'Worker %s: %s %s' % (result.get('worker'), result.get('status'), result.get('text', ''))
            except (ValueError, AttributeError):
                pass
        messages.append(row)
    uncertain = uncertain_summary(messages)
    shown = ['Uncertain message %s (%s): %s' % (row['id'], row['kind'], row['text'].replace('\n', ' '))
             for row in uncertain['shown']]
    while True:
        omitted = uncertain['count'] - len(shown)
        count_line = '%d uncertain messages not shown.' % omitted if omitted else ''
        suffix = '\n'.join(shown + ([count_line] if count_line else []) + [guidance])
        if len(suffix) <= RESTART_NOTICE_CHARS:
            break
        if not shown:
            return count_line if len(count_line) <= RESTART_NOTICE_CHARS else ''
        shown.pop()
    job_limit = RESTART_NOTICE_CHARS - len(suffix) - 1
    omission = ['Some entries omitted.']
    kept = []
    for line in lines:
        if len('\n'.join(kept + [line] + omission)) > job_limit:
            if len('\n'.join(kept + omission)) <= job_limit:
                kept.extend(omission)
            break
        kept.append(line)
    return '\n'.join(kept + [suffix])


def owner_replied(store, topic, row):
    """Whether the owner row is answered: its turn closed with an answer, or a delivered send quotes it. A turn the
    owner stopped settled the row without answering it."""
    unstopped = (" AND NOT EXISTS (SELECT 1 FROM parent_streams s WHERE s.host=o.host AND s.turn=o.turn "
                 "AND s.decision='stopped')" if stream_stops.present(store.db) else '')
    return store.db.execute("SELECT 1 FROM parent_reply_owners o WHERE message=?" + unstopped + """ UNION ALL
        SELECT 1 FROM outbox WHERE topic=? AND delivered=1 AND reply_to=? LIMIT 1""",
                            (row['id'], topic, row['telegram_message'])).fetchone() is not None
