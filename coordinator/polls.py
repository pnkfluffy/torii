"""Native multi-select polls for owner waits.

This module owns the `poll` input and its secret checks, the numbered text prompt with Done, the
sendPoll request and its reply check, the binding of a delivered poll to its wait, the owner's votes,
the Done tap, and the stopPoll that closes the poll when the wait ends. The poll identity rides the
same receipt and attempt marker as an album, so a lost commit never sends a second poll. A client
that cannot show the poll still has the numbered text, and a typed reply answers the wait."""

import json
import re
import time

from . import albums
from .buttons import CONTROL, _leaks, _scrubber, completion, fallback

MIN_OPTIONS = 2
MAX_OPTIONS = 12
LABEL_LIMIT = 100
QUESTION_LIMIT = 300
ID_LIMIT = 256
KEY = 'poll:'
STOP = 'poll_stop:'
EARLY = 'poll_vote:'
EARLY_SECONDS = 3600
EARLY_LIMIT = 16
DONE = re.compile(r'wait:([0-9]{1,18}):done\Z')
SHAPE = 'a list of 2 to 12 distinct option labels, each 1 to 100 characters on one line'
QUESTION = 'A poll ask is one line of 1 to 300 characters.'
REFUSED = 'The poll was refused. Use a plain question and plain option labels.'
VAULT = 'The poll was not sent because Torii could not read the vault to check it for secrets.'
TELEGRAM = 'Telegram refused the poll (%s). Ask again with buttons or a plain question.'
FOOTER = 'Choose in the poll, then tap Done. Or reply to this message with the numbers.'


def parse(value):
    """Return (labels, None) or (None, problem) for poll options sent as a list or a JSON string."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None, SHAPE
    if type(value) is not list or not MIN_OPTIONS <= len(value) <= MAX_OPTIONS:
        return None, SHAPE
    labels = [label.strip() if type(label) is str else '' for label in value]
    if (not all(1 <= len(label) <= LABEL_LIMIT and not CONTROL.search(label) for label in labels)
            or len(set(labels)) != len(labels)):
        return None, SHAPE
    return labels, None


def problem(store, question, options, live=False):
    """The reason to refuse a question and options, or None when the strict scrubber finds them clean.

    An unreadable vault always refuses. The live service owns the vault, so at delivery a missing vault refuses too;
    the CLI and MCP run without one and still check token files, token shapes and assignments."""
    scrub, vault = _scrubber(store)
    if vault == 'unreadable' or live and vault != 'ok':
        return VAULT
    return REFUSED if any(_leaks(scrub, text) for text in [question, *options]) else None


def check(store, question, options):
    """Raise ValueError before persistence for a question Telegram cannot show or text that could carry a secret."""
    if len(question) > QUESTION_LIMIT or CONTROL.search(question):
        raise ValueError(QUESTION)
    reason = problem(store, question, options)
    if reason:
        raise ValueError(reason)


def text(ask, options):
    return '\n'.join([ask, ''] + ['%d. %s' % (number, label) for number, label in enumerate(options, 1)] + ['', FOOTER])


def prompt(store, wait, topic, ask, options):
    """Queue the wait's prompt row: the numbered text with Done. Delivery turns it into a poll."""
    markup = {'inline_keyboard': [[{'text': 'Done', 'callback_data': 'wait:%d:done' % wait, 'style': 'success'}]]}
    outbox = store.enqueue_report(topic, text(ask, options), kind='wait-ask', reply_markup=markup)
    detail = json.loads(store.db.execute('SELECT detail FROM waits WHERE id=?', (wait,)).fetchone()['detail'])
    detail = {key: value for key, value in detail.items() if key not in ('poll_id', 'poll_plain')}
    store.db.execute('UPDATE waits SET ask_outbox=?,detail=? WHERE id=?', (outbox, json.dumps(detail), wait))
    return outbox


def refuse(store, row, reason, area='secrets'):
    """Retire a prompt that must not be sent: unsafe text, an unusable vault or a permanent Telegram refusal.
    End its wait with the reason so the job does not wait for a question the owner never saw."""
    from . import problems
    with store.transaction():
        albums.clear(store, row['id'])
        store.db.execute('UPDATE outbox SET retired=1 WHERE id=?', (row['id'],))
        problems.record(store, area, 'poll-refused', 'outbox=%d' % row['id'], topic=row['topic'])
        found = store.db.execute("SELECT id FROM waits WHERE ask_outbox=? AND state='armed'", (row['id'],)).fetchone()
        if found:
            store.wait_cancel(found['id'], reason)


def intent(store, row):
    """The question and options of an undelivered poll prompt row, or None for any other row."""
    if row['kind'] != 'wait-ask' or row.get('edit_message'):
        return None
    found = store.db.execute("SELECT ask,detail FROM waits WHERE ask_outbox=? AND kind='owner'", (row['id'],)).fetchone()
    options = json.loads(found['detail']).get('poll') if found else None
    return {'question': found['ask'], 'options': options} if options else None


async def send(telegram, row):
    """Send the poll once and return Telegram's result as it came.

    A refused keyboard retries once with the compatible one. Every other error raises; the caller sends the
    numbered text only after a poll format rejection."""
    from .telegram import TelegramError

    poll = row['poll']
    parameters = {'chat_id': row['chat'], 'question': poll['question'],
                  'options': [{'text': label} for label in poll['options']], 'type': 'regular',
                  'is_anonymous': False, 'allows_multiple_answers': True, 'allows_revoting': True,
                  'shuffle_options': False, 'allow_adding_options': False}
    if row['thread']:
        parameters['message_thread_id'] = row['thread']
    if row.get('reply_markup'):
        parameters['reply_markup'] = json.loads(row['reply_markup'])
    compatible = fallback(parameters)
    try:
        return await telegram.call('sendPoll', **parameters)
    except TelegramError as error:
        if error.code != 400 or error.reason != 'reply_markup_invalid' or compatible is None:
            raise
    return await telegram.call('sendPoll', **compatible)


def _valid_id(value):
    return (type(value) is str and 1 <= len(value) <= ID_LIMIT and value.strip() != ''
            and value.encode('utf-8', 'ignore').decode('utf-8') == value)


def accepted(result, row, forum=False):
    """The receipt value for a sent prompt: [message ID, 'poll', poll ID, persistent option IDs...], or
    [message ID, 'plain'] after the text fallback. A release that knows only albums reads the first item as
    the message ID, so a rollback never fails on this receipt.

    Raise albums.Malformed with the message ID it named when the reply names another chat or topic, or a poll
    reply cannot be bound."""
    message = result if isinstance(result, dict) else {}
    named = [message['message_id']] if albums.valid_id(message.get('message_id')) else []
    chat = message.get('chat')
    if (not named or not isinstance(chat, dict) or chat.get('id') != row['chat']
            or not albums._threads_match([message], row, forum)):
        raise albums.Malformed(named)
    if row['poll'] is None:
        return [named[0], 'plain']
    poll = message.get('poll')
    options = poll.get('options') if isinstance(poll, dict) else None
    if (not isinstance(poll, dict) or not _valid_id(poll.get('id')) or not isinstance(options, list)
            or len(options) != len(row['poll']['options']) or not all(isinstance(option, dict) for option in options)):
        raise albums.Malformed(named)
    persistent = [option.get('persistent_id') for option in options]
    if all(value is None for value in persistent):
        persistent = None
    elif not all(map(_valid_id, persistent)) or len(set(persistent)) != len(persistent):
        raise albums.Malformed(named)
    return [named[0], 'poll', poll['id'], *(persistent or [])]


def receipt(value):
    """The poll receipt in a delivered value as a dict, or None for a message ID or an album's ID list."""
    if not isinstance(value, list) or len(value) < 2 or value[1] not in ('poll', 'plain'):
        return None
    return {'message_id': value[0], 'poll': value[2], 'options': value[3:] or None} if value[1] == 'poll' else {
        'message_id': value[0]}


def _save(store, item):
    store.db.execute('UPDATE waits SET detail=? WHERE id=?', (json.dumps(item['detail']), item['id']))


def bind(store, row_id, value):
    """Bind a delivered prompt in its delivery transaction: the poll identity, owner, chat, topic, message and
    wait, or plain text mode. Votes that arrived before the commit apply now. A poll whose wait already
    ended or moved closes at once."""
    found = store.db.execute("SELECT id FROM waits WHERE ask_outbox=? AND kind='owner'", (row_id,)).fetchone()
    item = store.wait_get(found['id']) if found else None
    if 'poll' not in value:
        from . import problems
        problems.record(store, 'telegram', 'poll-refused', 'outbox=%d' % row_id, every=3600)
        if item:
            item['detail']['poll_plain'] = True
            _save(store, item)
        return
    row = store.db.execute('SELECT o.*,t.chat FROM outbox o JOIN topics t ON t.id=o.topic WHERE o.id=?',
                           (row_id,)).fetchone()
    binding = {'wait': item['id'] if item else None, 'outbox': row_id, 'owner': store.get('owner'), 'chat': row['chat'],
               'topic': row['topic'], 'message': value['message_id'], 'options': value['options'],
               'count': len(item['detail']['poll']) if item else len(value['options'] or ())}
    cutoff = time.time() - EARLY_SECONDS
    for early in _early_votes(store, value['poll']):
        if early.get('at', 0) < cutoff:
            continue
        selected = _selection(binding, early)
        if selected is not None:
            binding['selected'] = selected
            break
    store.db.execute('DELETE FROM settings WHERE key=?', (EARLY + value['poll'],))
    store.put(KEY + value['poll'], binding)
    if item:
        item['detail']['poll_id'] = value['poll']
        _save(store, item)
    if not item or item['state'] != 'armed':
        close(store, item, row)


def close(store, item, row):
    """Queue one stopPoll for a delivered prompt row when its wait fires, is cancelled or moves, with the
    finished keyboard: Done chosen, Answered after a typed reply, or none. A poll that outbox.resolve settled
    without its identity closes the same way."""
    if store.get(STOP + str(row['id'])) is not None:
        return
    markup = {'inline_keyboard': []}
    if item and item['state'] == 'fired':
        markup = completion([['Done']], 0) if item['detail'].get('poll_chosen') is not None else completion([])
    store.put(STOP + str(row['id']), store.enqueue_report(row['topic'], row['text'], kind='poll-stop',
                                                          edit=row['telegram_message'], reply_markup=markup))


def settle(store, row_id):
    """Queue the stopPoll for a held poll that outbox.resolve recorded after its wait ended or moved."""
    row = store.db.execute('SELECT * FROM outbox WHERE id=?', (row_id,)).fetchone()
    found = store.db.execute("SELECT id FROM waits WHERE ask_outbox=? AND kind='owner'", (row_id,)).fetchone()
    close(store, store.wait_get(found['id']) if found else None, dict(row))


async def stop(telegram, row):
    """Close a delivered poll. Drop the finished keyboard only after a definite keyboard rejection."""
    from .telegram import TelegramError

    markup = json.loads(row['reply_markup']) if row.get('reply_markup') else {'inline_keyboard': []}
    parameters = {'chat_id': row['chat'], 'message_id': row['edit_message'], 'reply_markup': markup}
    try:
        await telegram.call('stopPoll', **parameters)
    except TelegramError as error:
        if error.code != 400 or error.reason != 'reply_markup_invalid' or not markup.get('inline_keyboard'):
            raise
        await telegram.call('stopPoll', **dict(parameters, reply_markup={'inline_keyboard': []}))
    return {'message_id': row['edit_message']}


def _valid_sets(indices, persistent):
    if indices is None and persistent is None:
        return False
    if indices is not None and (not all(type(i) is int and i >= 0 for i in indices) or len(set(indices)) != len(indices)):
        return False
    return persistent is None or (all(map(_valid_id, persistent)) and len(set(persistent)) == len(persistent))


def _selection(binding, answer):
    """The chosen option indices in original order, or None when the answer names an unknown or repeated option.

    Persistent option IDs win; indices must still name options of the fixed list. An empty set retracts."""
    indices = answer.get('option_ids')
    persistent = answer.get('option_persistent_ids')
    if persistent == []:
        return []
    if not _valid_sets(indices, persistent) or indices and max(indices) >= binding['count']:
        return None
    if persistent is not None and binding['options']:
        if not set(persistent) <= set(binding['options']):
            return None
        return sorted(binding['options'].index(value) for value in persistent)
    return None if indices is None else sorted(indices)


def _early_votes(store, poll_id):
    """Return candidates newest first. A single vote from an earlier release has no older entries."""
    latest = store.get(EARLY + poll_id)
    if not isinstance(latest, dict):
        return []
    older = latest.pop('older', [])
    return [latest, *older]


def _buffer(store, poll_id, answer):
    """Keep recent votes until the receipt identifies the poll's options."""
    now = time.time()
    store.db.execute("DELETE FROM settings WHERE key GLOB 'poll_vote:*' AND json_extract(value,'$.at')<?",
                     (now - EARLY_SECONDS,))
    sending = store.db.execute("""SELECT 1 FROM settings s JOIN outbox o ON s.key=?||o.id
        WHERE o.kind='wait-ask' AND o.delivered=0 AND o.retired=0 AND json_extract(s.value,'$.held') IS NULL
        LIMIT 1""", (albums.MARKER,)).fetchone()
    count = store.db.execute("SELECT COUNT(*) FROM settings WHERE key GLOB 'poll_vote:*'").fetchone()[0]
    previous = _early_votes(store, poll_id)
    if not sending or count >= EARLY_LIMIT and not previous:
        return 'stale_poll'
    persistent = answer.get('option_persistent_ids')
    indices = None if persistent == [] else answer.get('option_ids')
    if not _valid_sets(indices, persistent):
        return 'invalid'
    store.put(EARLY + poll_id, {'at': now, 'option_ids': indices, 'option_persistent_ids': persistent,
                                'older': previous[:EARLY_LIMIT - 1]})
    return 'poll_buffered'


def accept_answer(store, answer):
    """Save the owner's latest complete selection for the current poll of an armed wait. An empty set retracts.

    The caller commits it with the update cursor. Anonymous, chat, bot and foreign voters never count."""
    user = answer.get('user')
    if 'voter_chat' in answer or not isinstance(user, dict):
        return 'poll_anonymous'
    if user.get('is_bot') is not False or type(user.get('id')) is not int or user['id'] != store.get('owner'):
        return 'unauthorized'
    poll_id = answer['poll_id']
    binding = store.get(KEY + poll_id)
    if binding is None:
        return _buffer(store, poll_id, answer)
    item = store.wait_get(binding['wait']) if binding['wait'] is not None else None
    if (not item or item['state'] != 'armed' or item['detail'].get('poll_id') != poll_id or binding.get('closed')
            or item['detail'].get('poll_chosen') is not None):
        return 'stale_poll'
    selected = _selection(binding, answer)
    if selected is None:
        from . import problems
        problems.record(store, 'telegram', 'invalid-poll-answer', 'wait=%d' % item['id'], every=60)
        return 'invalid'
    store.put(KEY + poll_id, dict(binding, selected=selected))
    return 'poll_vote'


def accept_poll(store, poll):
    """Record that a bound poll closed. Vote counts in a poll update never answer a wait."""
    binding = store.get(KEY + poll['id'])
    if binding is None or poll['is_closed'] is not True:
        return 'ignored'
    store.put(KEY + poll['id'], dict(binding, closed=True))
    return 'poll_closed'


def accept_done(store, topic, message, wait):
    """Answer the wait with the owner's nonempty selection when Done is tapped on its delivered prompt.

    A tap before the poll is bound, or with no option chosen, keeps the wait armed and asks again."""
    from .waits import _callback

    item = store.wait_get(wait)
    if not item or item['kind'] != 'owner' or item['topic'] != topic or 'poll' not in item['detail']:
        return 'stale_callback'
    outbox = store.db.execute('SELECT * FROM outbox WHERE id=?', (item['ask_outbox'],)).fetchone()
    if not outbox or outbox['telegram_message'] not in (None, message):
        return 'stale_callback'
    if item['state'] != 'armed' or store.db.execute('SELECT 1 FROM wait_pending_fires WHERE wait=?', (wait,)).fetchone():
        return 'wait_already_answered'
    if not outbox['delivered']:
        return 'poll_not_ready'
    if item['detail'].get('poll_id') is None:
        return 'poll_reply_needed'
    selected = (store.get(KEY + item['detail']['poll_id']) or {}).get('selected')
    if not selected:
        return 'poll_empty'
    item['detail']['poll_chosen'] = selected
    _save(store, item)
    choice = json.dumps([item['detail']['poll'][index] for index in selected], ensure_ascii=False)
    store.wait_fire(wait, _callback(store, topic, 'Owner chose %s.' % choice), choice, reuse_callback=True)
    return 'wait_choice_received'
