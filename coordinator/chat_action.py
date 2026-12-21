"""Ephemeral Telegram chat actions: the upload type while a file uploads, else typing during a coordinator turn.

Nothing here writes to the database or the outbox, and a failed call is never
retried, so it cannot affect delivery state or rerun execution.
"""

import asyncio
import logging
import time

from .telegram import TelegramError

logger = logging.getLogger(__name__)
INTERVAL = 4.5
TURN_CAP = 1800


def typing_targets(store, now):
    return [(row['topic'], row['chat'], row['thread']) for row in store.db.execute(
        "SELECT DISTINCT m.topic,t.chat,t.thread FROM messages m JOIN topics t ON t.id=m.topic "
        "WHERE m.turn_started IS NOT NULL AND m.turn_started>? ORDER BY m.topic", (now - TURN_CAP,))]


async def keep_typing(store, telegram, clock=None, sleep=asyncio.sleep):
    """Each tick, show the live upload action of a topic, or typing while its turn is active."""
    clock = clock or time.time
    failing = {}
    while True:
        due = clock() + INTERVAL
        typing = {(chat, thread): topic for topic, chat, thread in typing_targets(store, clock())}
        uploads = getattr(telegram, 'uploads', {})
        for target in list(typing) + [target for target in list(uploads) if target not in typing]:
            entry = uploads.get(target)
            action = entry[0] if entry else 'typing' if target in typing else None
            if action is None:
                continue
            topic = typing.get(target) or '%s:%s' % target
            params = {'chat_id': target[0], 'action': action}
            if target[1]:
                params['message_thread_id'] = target[1]
            try:
                await telegram.call('sendChatAction', **params)
                failing.pop(target, None)
            except TelegramError as error:
                if failing.get(target) != error.code:
                    logger.info('chat action failed topic=%s action=%s code=%s retry_after=%s',
                                topic, action, error.code, error.retry_after)
                failing[target] = error.code
                if error.retry_after:
                    due = clock() + error.retry_after
                    break
        await sleep(max(0, due - clock()))
