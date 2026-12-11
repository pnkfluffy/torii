"""Ephemeral Telegram typing indicator for topics with an active coordinator turn.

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


async def keep_typing(store, telegram, clock=time.time, sleep=asyncio.sleep):
    failing = {}
    while True:
        due = clock() + INTERVAL
        for topic, chat, thread in typing_targets(store, clock()):
            params = {'chat_id': chat, 'action': 'typing'}
            if thread:
                params['message_thread_id'] = thread
            try:
                await telegram.call('sendChatAction', **params)
                failing.pop(topic, None)
            except TelegramError as error:
                if failing.get(topic) != error.code:
                    logger.info('typing failed topic=%s code=%s retry_after=%s', topic, error.code, error.retry_after)
                failing[topic] = error.code
                if error.retry_after:
                    due = clock() + error.retry_after
                    break
        await sleep(max(0, due - clock()))
