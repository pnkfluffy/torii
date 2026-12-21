from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from coordinator import chat_action
from coordinator.reactions import finish_turn, handed_off
from coordinator.store import Store
from coordinator.telegram import TelegramError


TOPIC = '-10042:4'
GENERAL = '-10042:0'
OTHER = '-10042:5'


class Stop(Exception):
    pass


class FakeTelegram:
    def __init__(self, errors=None):
        self.calls = []
        self.errors = errors or {}

    async def call(self, method, **params):
        self.calls.append((method, params))
        error = self.errors.get(params.get('message_thread_id', 0))
        if error is not None:
            raise error
        return True


class TypingIndicatorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(Path(self.tmp.name))
        self.addCleanup(self.store.close)
        with self.store.db:
            for topic, thread in ((TOPIC, 4), (GENERAL, 0), (OTHER, 5)):
                self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                      (topic, -10042, thread, topic, self.tmp.name))
        self.now = 1000.0
        self.sleeps = []

    def start_turn(self, topic, telegram=501, at=None):
        message = self.store.message_save(topic, 'owner', 'Build it', telegram_message=telegram)['id']
        with patch('coordinator.reactions.time.time', return_value=self.now if at is None else at), self.store.db:
            handed_off(self.store, message)
        return message

    async def run_ticks(self, telegram, ticks, between=lambda tick: None):
        async def sleep(delay):
            self.sleeps.append(delay)
            self.now += delay
            if len(self.sleeps) == ticks:
                raise Stop()
            between(len(self.sleeps))

        with self.assertRaises(Stop):
            await chat_action.keep_typing(self.store, telegram, clock=lambda: self.now, sleep=sleep)

    async def test_active_turns_send_typing_and_general_omits_thread(self):
        self.start_turn(TOPIC)
        self.start_turn(GENERAL, telegram=502)
        telegram = FakeTelegram()
        await self.run_ticks(telegram, 2)
        expected = [('sendChatAction', {'chat_id': -10042, 'action': 'typing'}),
                    ('sendChatAction', {'chat_id': -10042, 'action': 'typing', 'message_thread_id': 4})]
        self.assertEqual(telegram.calls, expected * 2)
        self.assertEqual(self.sleeps, [chat_action.INTERVAL] * 2)

    async def test_typing_stops_when_the_turn_finishes(self):
        message = self.start_turn(TOPIC)
        telegram = FakeTelegram()

        def finish(tick):
            with self.store.db:
                finish_turn(self.store, [message])

        await self.run_ticks(telegram, 3, finish)
        self.assertEqual(len(telegram.calls), 1)

    async def test_typing_stops_at_the_thirty_minute_cap(self):
        self.start_turn(TOPIC, at=self.now - chat_action.TURN_CAP + 2 * chat_action.INTERVAL - 1)
        telegram = FakeTelegram()
        await self.run_ticks(telegram, 4)
        self.assertEqual(len(telegram.calls), 2)

    async def test_flood_limit_pauses_the_whole_loop_for_retry_after(self):
        self.start_turn(TOPIC)
        self.start_turn(OTHER, telegram=502)
        telegram = FakeTelegram({4: TelegramError(429, retry_after=17)})
        with self.assertLogs('coordinator.chat_action', 'INFO') as logs:
            await self.run_ticks(telegram, 2)
        self.assertEqual(self.sleeps, [17, 17])
        self.assertEqual([params.get('message_thread_id') for _, params in telegram.calls], [4, 4])
        self.assertEqual(len(logs.records), 1)

    async def test_errors_are_dropped_without_retry_or_state_changes(self):
        message = self.start_turn(TOPIC)
        self.start_turn(OTHER, telegram=502)
        before = dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (message,)).fetchone())
        changes = self.store.db.total_changes
        telegram = FakeTelegram({4: TelegramError(400, description='Bad Request: not enough rights')})
        with self.assertLogs('coordinator.chat_action', 'INFO') as logs:
            await self.run_ticks(telegram, 3)
        self.assertEqual([params.get('message_thread_id') for _, params in telegram.calls], [4, 5] * 3)
        self.assertEqual(self.sleeps, [chat_action.INTERVAL] * 3)
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(self.store.db.total_changes, changes)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        self.assertEqual(dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (message,)).fetchone()), before)

    async def test_a_live_upload_replaces_typing_and_outlasts_the_turn(self):
        message = self.start_turn(TOPIC)
        self.start_turn(OTHER, telegram=502)
        telegram = FakeTelegram()
        telegram.uploads = {(-10042, 4): ['upload_video']}
        changes = self.store.db.total_changes

        def step(tick):
            if tick == 1:
                with self.store.db:
                    finish_turn(self.store, [message])
                changes_after_finish.append(self.store.db.total_changes)
            if tick == 2:
                telegram.uploads.clear()

        changes_after_finish = []
        await self.run_ticks(telegram, 3, step)
        self.assertEqual([(params.get('message_thread_id'), params['action']) for _, params in telegram.calls],
                         [(4, 'upload_video'), (5, 'typing'), (5, 'typing'), (4, 'upload_video'), (5, 'typing')])
        self.assertEqual(self.store.db.total_changes, changes_after_finish[0])
        self.assertGreater(changes_after_finish[0], changes)

    async def test_an_upload_without_a_turn_is_shown_and_backs_off_on_a_flood_limit(self):
        telegram = FakeTelegram({0: TelegramError(429, retry_after=9)})
        telegram.uploads = {(-10042, 0): ['upload_photo'], (-10042, 5): ['upload_document']}
        changes = self.store.db.total_changes
        with self.assertLogs('coordinator.chat_action', 'INFO'):
            await self.run_ticks(telegram, 2)
        self.assertEqual(telegram.calls, [('sendChatAction', {'chat_id': -10042, 'action': 'upload_photo'})] * 2)
        self.assertEqual(self.sleeps, [9, 9])
        self.assertEqual(self.store.db.total_changes, changes)

    async def test_idle_topics_get_no_typing(self):
        telegram = FakeTelegram()
        await self.run_ticks(telegram, 2)
        self.assertEqual(telegram.calls, [])


if __name__ == '__main__':
    unittest.main()
