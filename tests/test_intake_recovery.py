import asyncio
from collections import Counter
import json
import re
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import opencode_recovery, parent_state
from coordinator.policy import chat_policy
from coordinator.service import Service
from coordinator.session import CoordinatorSession, message_uuid
from coordinator.store import Store
from tests.test_service import FakeSession, ServiceTestsSupport, TOPIC


class RecoveryParent(FakeSession):
    provider = 'claude'

    def __init__(self):
        super().__init__('saved-batch-parent')
        self.receipt = 'received'

    def idle(self):
        return True

    async def send(self, message_id, text, row_id=None):
        self.sent.append((message_id, text))
        return self.receipt


class IntakeRecoveryTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def parent(self, topic=TOPIC):
        if topic != TOPIC:
            with self.store.db:
                self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                      (topic, 1, 9, 'Other', str(self.root)))
        session = RecoveryParent()
        session.key = self.service.session_key(topic)
        session.usage_policy = chat_policy(self.store, session.key)
        self.service.sessions[topic] = session
        self.service.last_turn[topic] = time.monotonic()
        self.sessions.append(session)
        return session

    def result(self, topic=TOPIC):
        return self.store.message_save(topic, 'worker_result', json.dumps(
            {'worker': 1, 'task': 1, 'success': True, 'text': 'Saved worker result.'}))

    def saved(self, row):
        return dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (row['id'],)).fetchone())

    async def flush(self):
        started = await self.service.feed_once()
        if self.service.feed_tasks:
            await asyncio.gather(*set(self.service.feed_tasks.values()))
        return started

    async def drain(self):
        started = [await self.flush() for _ in range(5)]
        self.assertEqual(started[-2:], [False, False])
        self.assertEqual(self.store.messages_pending(), [])

    def assert_received_once(self, session, rows):
        ids = [int(value) for _, text in session.sent
               for value in re.findall(r'\[topic=[^\n]*? message=(\d+) kind=', text)]
        self.assertEqual(Counter(ids), Counter(row['id'] for row in rows))
        for row in rows:
            saved = self.saved(row)
            self.assertEqual((saved['delivered'], saved['receipt']), ('received', 'written'))
            self.assertEqual(sum(row['text'] in text for _, text in session.sent), 1)

    async def native_tracking(self, row, prompt):
        native = CoordinatorSession(self.store, self.runner, 'recovered-parent', None, 30)
        native.process = SimpleNamespace(returncode=None)
        native.control.steer = AsyncMock(return_value='received')
        wire = message_uuid(row['id'])
        with patch.object(native, 'movable', return_value=False):
            self.assertEqual(await native.send(wire, prompt, row_id=row['id']), 'received')
        return native._rows[wire], native._turn_rows

    async def test_short_preparation_outage_holds_attachment_order(self):
        session = await self.parent()
        other_topic = '-10042:9'
        other = await self.parent(other_topic)
        first = self.store.message_save(TOPIC, 'owner', 'First attachment.', images=['photo'])
        second = self.store.message_save(TOPIC, 'owner', 'Second message.')
        self.assertTrue(self.store.message_batch_sending([first['id'], second['id']]))
        self.store.requeue_messages([first['id'], second['id']])
        with self.fail_preparation(first, 3):
            await self.service.feed_once()
            batch = self.service.feed_tasks[first['id']]
            later = self.store.message_save(TOPIC, 'owner', 'Later message.')
            elsewhere = self.store.message_save(other_topic, 'owner', 'Other topic.')
            await self.service.feed_once()
            await self.service.feed_tasks[elsewhere['id']]
            await asyncio.wait({batch}, timeout=0.8)
            await self.service.feed_once()
            self.assertEqual(self.saved(first)['delivered'], 'pending')
            self.assertEqual(session.sent, [])
            self.assertEqual(self.saved(later)['delivered'], 'pending')
            self.assert_received_once(other, [elsewhere])
            self.assertFalse(await self.service.deliver_once())

    async def test_repeated_preparation_failure_survives_restart_and_feed_keeps_running(self):
        session = await self.parent()
        other_topic = '-10042:9'
        other = await self.parent(other_topic)
        bad = self.store.message_save(TOPIC, 'owner', 'Broken attachment.', telegram_message=501, images=['bad'])
        later = self.store.message_save(TOPIC, 'owner', 'Later in this chat.')
        self.assertTrue(self.store.message_batch_sending([bad['id'], later['id']]))
        self.store.requeue_messages([bad['id'], later['id']])
        with self.store.db:
            self.store.db.execute('UPDATE messages SET prepare_failures=2 WHERE id=?', (bad['id'],))
        attempted = asyncio.Event()
        attempts = []
        start = now = time.time()
        prepare = self.service._prepare_message

        async def broken(row, *args, **kwargs):
            if row['id'] == bad['id']:
                attempts.append(now)
                attempted.set()
                raise ValueError('private fixture text')
            return await prepare(row, *args, **kwargs)

        with patch('coordinator.service.time.time', lambda: now), patch.object(
                self.service, '_prepare_message', side_effect=broken):
            await self.service.feed_once()
            await asyncio.wait_for(attempted.wait(), 5)
            await self.service.shutdown([])
        self.store.close()
        self.store = Store(self.root / 'state')
        self.service = Service(self.store, self.telegram, self.runner, self.root,
                               session_factory=self.service.session_factory)
        self.service.sessions.update({TOPIC: session, other_topic: other})
        self.service.last_turn.update({TOPIC: time.monotonic(), other_topic: time.monotonic()})
        elsewhere = self.store.message_save(other_topic, 'owner', 'In another chat.')
        last = self.store.message_save(TOPIC, 'owner', 'Last in this chat.')
        self.service.task_restart_limit = 1
        self.service.task_restart_backoff = 0
        prepare = self.service._prepare_message

        async def wait_for_delivery(feed):
            while self.store.messages_pending():
                if feed.done():
                    await feed
                await asyncio.sleep(0.01)

        sleep = asyncio.sleep

        async def advance_retry(delay):
            nonlocal now
            if delay >= 1:
                now += delay
                delay = 0
            await sleep(delay)

        with patch('coordinator.service.time.time', lambda: now), patch(
                'coordinator.service.asyncio.sleep', advance_retry), patch.object(
                self.service, '_prepare_message', side_effect=broken):
            feed = asyncio.create_task(self.service.supervise('feed', self.service.feed))
            try:
                await asyncio.wait_for(wait_for_delivery(feed), 5)
                self.assertFalse(feed.done())
            finally:
                feed.cancel()
                await asyncio.gather(feed, return_exceptions=True)

        self.assertEqual(attempts, [start, start + 15, start + 30])
        self.assert_received_once(session, [later, last])
        received = '\n'.join(text for _, text in session.sent)
        self.assertLess(received.index(later['text']), received.index(last['text']))
        self.assert_received_once(other, [elsewhere])
        self.store.requeue_messages([bad['id']])
        self.assertEqual(opencode_recovery.unanswered(self.store, session.key, [bad['id']]), [])
        self.assertEqual((self.saved(bad)['delivered'], self.saved(bad)['receipt']), ('uncertain', 'prepare_failed'))
        problem, = self.store.db.execute('SELECT code,detail,topic,message FROM problems').fetchall()
        self.assertEqual((problem['code'], problem['topic'], problem['message']), ('prepare-failed', TOPIC, bad['id']))
        self.assertIn('ValueError', problem['detail'])
        self.assertNotIn('private fixture text', problem['detail'])
        self.assertTrue(await self.service.deliver_once())
        self.assertFalse(await self.service.deliver_once())
        notice, = self.telegram.sent
        self.assertEqual((notice['topic'], notice['reply_to']), (TOPIC, 501))
        self.assertIn('could not deliver', notice['text'])

    async def test_restart_notice_retry_yields_to_other_topics(self):
        session = await self.parent()
        other_topic = '-10042:9'
        other = await self.parent(other_topic)
        notice = self.store.message_save(TOPIC, 'restarted', 'Restart notice.')
        self.service.restart_messages[TOPIC] = notice['id']
        later = self.store.message_save(TOPIC, 'owner', 'After restart notice.')
        elsewhere = self.store.message_save(other_topic, 'owner', 'Other topic.')
        now = time.time()
        with patch('coordinator.service.time.time', lambda: now), self.fail_preparation(notice, 1):
            await self.flush()
            self.assertEqual(session.sent, [])
            self.assert_received_once(other, [elsewhere])
            now += 15
            await self.drain()
        self.assert_received_once(session, [notice, later])
        self.assertIn(notice['text'], session.sent[0][1])

    async def test_single_preparation_failure_retries_in_order(self):
        session = await self.parent()
        first = self.store.message_save(TOPIC, 'owner', 'First message.')
        second = self.store.message_save(TOPIC, 'owner', 'Second message.')
        prepare = self.service._prepare_message
        attempts = 0

        async def fails_once(row, *args, **kwargs):
            nonlocal attempts
            if row['id'] == first['id']:
                attempts += 1
                if attempts == 1:
                    raise OSError('try again')
            return await prepare(row, *args, **kwargs)

        with patch('coordinator.service.PREPARE_RETRY_INTERVAL', 0), patch.object(
                self.service, '_prepare_message', side_effect=fails_once):
            await self.drain()
        self.assert_received_once(session, [first, second])
        self.assertLess(session.sent[0][1].index(first['text']), session.sent[0][1].index(second['text']))
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM problems').fetchone()[0], 0)
        self.assertFalse(await self.service.deliver_once())

    def fail_preparation(self, row, failures):
        prepare = self.service._prepare_message

        async def fail(item, *args, **kwargs):
            nonlocal failures
            if item['id'] == row['id'] and failures:
                failures -= 1
                raise OSError('try again')
            return await prepare(item, *args, **kwargs)

        return patch.object(self.service, '_prepare_message', side_effect=fail)

    async def prepare_then_close(self):
        session = await self.parent()
        row = self.store.message_save(TOPIC, 'owner', 'Recovered then closed.')
        session.receipt = 'closed'
        with patch('coordinator.service.PREPARE_RETRY_INTERVAL', 0), self.fail_preparation(row, 2):
            await self.flush()
        return row, session

    async def test_r3a_success_resets_failure_count(self):
        row, _ = await self.prepare_then_close()
        self.assertEqual(self.saved(row)['delivered'], 'pending')
        self.assertEqual(self.saved(row)['prepare_failures'], 0)

    async def test_r3a_consequence_single_failure_after_success_quarantines(self):
        row, session = await self.prepare_then_close()
        session.receipt = 'received'
        session.sent.clear()
        with patch('coordinator.service.PREPARE_RETRY_INTERVAL', 0), self.fail_preparation(row, 1):
            await self.drain()
        self.assertEqual(self.saved(row)['receipt'], 'written')
        self.assert_received_once(session, [row])
        self.assertFalse(await self.service.deliver_once())

    async def test_preparation_failure_notice_for_disabled_topic_goes_home(self):
        await self.parent()
        disabled = '-10042:9'
        await self.parent(disabled)
        with self.store.db:
            self.store.db.execute('UPDATE topics SET enabled=0 WHERE id=?', (disabled,))
        row = self.store.message_save(disabled, 'worker_result', 'Invalid worker result.', telegram_message=502)
        with patch('coordinator.service.PREPARE_RETRY_INTERVAL', 0):
            await self.drain()
        self.assertEqual(self.saved(row)['receipt'], 'prepare_failed')
        self.assertTrue(await self.service.deliver_once())
        notice, = self.telegram.sent
        self.assertEqual((notice['topic'], notice['reply_to']), (TOPIC, None))

    async def test_start_session_delivers_secret_requeued_from_uncertain_batch(self):
        session = await self.parent()
        worker = self.result()
        secret = self.store.message_save(TOPIC, 'secret_filled', 'Secret SAMPLE_KEY is filled.')
        self.assertTrue(self.store.message_batch_sending([worker['id'], secret['id']]))
        self.store.requeue_messages([worker['id'], secret['id']])
        session.receipt = 'uncertain'
        await self.flush()
        self.assertEqual([self.saved(row)['delivered'] for row in (worker, secret)], ['uncertain', 'uncertain'])
        self.assertEqual(self.saved(secret)['batch_id'], worker['id'])
        await session.stop()
        self.service.sessions.pop(TOPIC)
        resumed = await self.service.start_session(TOPIC)
        self.assertIsNotNone(resumed)
        self.assertEqual(self.saved(secret)['delivered'], 'pending')
        await self.drain()
        self.assert_received_once(resumed, [secret])
        self.assertEqual((self.saved(worker)['delivered'], self.saved(worker)['receipt']), ('uncertain', 'uncertain'))

    async def test_requeued_secret_anchor_does_not_track_uncertain_worker(self):
        session = await self.parent()
        secret = self.store.message_save(TOPIC, 'secret_filled', 'Secret OTHER_KEY is filled.')
        worker = self.result()
        session.receipt = 'uncertain'
        await self.flush()
        self.assertEqual(self.saved(worker)['batch_id'], secret['id'])
        await session.stop()
        self.service.sessions.pop(TOPIC)
        resumed = await self.service.start_session(TOPIC)
        self.assertIsNotNone(resumed)
        await self.drain()
        self.assert_received_once(resumed, [secret])
        self.assertEqual(await self.native_tracking(secret, resumed.sent[0][1]), ({secret['id']}, {secret['id']}))
        self.assertEqual((self.saved(worker)['delivered'], self.saved(worker)['receipt']), ('uncertain', 'uncertain'))

    async def test_replace_notice_delivers_remaining_member_after_closed_batch(self):
        session = await self.parent()
        worker = self.result()
        notice = self.store.message_save(TOPIC, 'restarted', 'Old restart notice.')
        session.receipt = 'closed'
        await self.flush()
        self.assertEqual(self.saved(notice)['batch_id'], worker['id'])
        self.service.replace_notice(TOPIC, 'Current restart notice.')
        current = dict(self.store.db.execute('SELECT * FROM messages WHERE id=?',
                                             (self.service.restart_messages[TOPIC],)).fetchone())
        session.sent.clear()
        session.receipt = 'received'
        await self.drain()
        self.assert_received_once(session, [current, worker])
        self.assertEqual((self.saved(notice)['delivered'], self.saved(notice)['receipt']), ('received', 'superseded'))

    async def test_provider_switch_delivers_original_and_worker_after_callback_superseded(self):
        session = await self.parent()
        owner = self.store.message_save(TOPIC, 'owner', 'Original request from a lost turn.')
        self.store.message_delivered(owner['id'], 'written')
        parent_state.refused(self.store, [owner['id']])
        parent_state.settle(self.store, session.key, [owner['id']], lambda rows: set(rows))
        callback = dict(self.store.db.execute("SELECT * FROM messages WHERE kind='callback'").fetchone())
        worker = self.result()
        session.receipt = 'closed'
        await self.flush()
        self.assertEqual(self.saved(worker)['batch_id'], callback['id'])
        parent_state.hand_over(self.store, session.key)
        session.sent.clear()
        session.receipt = 'received'
        await self.drain()
        self.assert_received_once(session, [owner, worker])
        self.assertEqual((self.saved(callback)['delivered'], self.saved(callback)['receipt']), ('received', 'superseded'))

    async def test_switch_names_the_owner_behind_a_lost_turn_callback_the_parent_only_acted_on(self):
        session = await self.parent()
        owner = self.store.message_save(TOPIC, 'owner', 'Request from a lost turn.')
        self.store.message_delivered(owner['id'], 'written')
        parent_state.settle(self.store, session.key, [owner['id']], lambda rows: set(rows))
        first = self.store.db.execute("SELECT id FROM messages WHERE kind='callback'").fetchone()['id']
        self.store.message_delivered(first, 'written')
        parent_state.settle(self.store, session.key, [first], followed=lambda rows: parent_state.followups([rows, None]))
        second = self.store.db.execute("SELECT MAX(id) FROM messages WHERE kind='callback'").fetchone()[0]
        self.assertNotEqual(second, first)
        parent_state.hand_over(self.store, session.key)
        self.assertEqual((self.saved(owner)['delivered'], self.saved(owner)['receipt']), ('received', 'turn_lost'))
        self.assertEqual(self.saved({'id': second})['receipt'], 'superseded')
        notice, = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertEqual(notice['text'], parent_state.UNSEEN_TURN % ('message=%d' % owner['id']) +
                         '\nMessage %d: Request from a lost turn.' % owner['id'])

    def reply(self, **target):
        return [parent_state.Send('call', dict(target, text='answer')), parent_state.ToolResult('call', 'Telegram message queued.')]

    async def test_switch_names_only_the_unanswered_member_of_an_unseen_notice_the_old_agent_received(self):
        session = await self.parent()
        first, second = [self.store.message_save(TOPIC, 'owner', text)['id'] for text in ('First request.', 'Second request.')]
        self.store.messages_delivered([first, second], 'written')
        parent_state.settle(self.store, session.key, [first, second], lambda rows: set())
        notice = self.store.db.execute("SELECT MAX(id) FROM messages WHERE kind='callback'").fetchone()[0]
        self.store.message_delivered(notice, 'written')
        self.store.put(session.key + '_lost', [notice])
        parent_state.hand_over(self.store, session.key, lambda rows: parent_state.followups(
            [{notice}, *self.reply(topic=TOPIC, reply_to=first)]))
        self.assertEqual(self.saved({'id': notice})['receipt'], 'superseded')
        self.assertEqual([row['text'] for row in self.store.messages_pending()], [
            parent_state.UNSEEN_TURN % ('message=%d' % second) + '\nMessage %d: Second request.' % second])

    def restart_notice(self, key, row):
        self.store.messages_unconfirmed([row], 'session_closed')
        notice = self.store.message_save(TOPIC, 'restarted', 'An owner message has no reply.', notice_rows=[row])['id']
        parent_state.save_restart_notice(self.store, key, notice, [row])
        self.store.message_sending(notice)
        self.store.message_delivered(notice, 'written')
        return notice

    async def test_reply_after_a_restart_notice_finishes_the_message_the_notice_named(self):
        session = await self.parent()
        owner = self.store.message_save(TOPIC, 'owner', 'Request before the restart.')['id']
        self.store.message_delivered(owner, 'written')
        notice = self.restart_notice(session.key, owner)
        parent_state.settle(self.store, session.key, [notice], followed=lambda rows: parent_state.followups(
            [{notice}, *self.reply(topic=None)]))
        self.assertEqual(self.store.messages_pending(), [])

    async def test_switch_finishes_a_message_whose_restart_notice_the_old_agent_answered(self):
        session = await self.parent()
        owner = self.store.message_save(TOPIC, 'owner', 'Request before the restart.')['id']
        self.store.message_delivered(owner, 'written')
        notice = self.restart_notice(session.key, owner)
        self.store.put(session.key + '_turn', [notice])
        parent_state.hand_over(self.store, session.key, lambda rows: parent_state.followups(
            [{notice}, *self.reply(topic=None)]))
        self.assertEqual(self.store.messages_pending(), [])

    async def test_reclaimed_anchor_tracks_only_new_batch_members(self):
        session = await self.parent()
        worker = self.result()
        notice = self.store.message_save(TOPIC, 'restarted', 'Retired restart notice.')
        session.receipt = 'closed'
        await self.flush()
        self.service.replace_notice(TOPIC, None)
        session.sent.clear()
        session.receipt = 'received'
        await self.drain()
        self.assert_received_once(session, [worker])
        self.assertEqual(await self.native_tracking(worker, session.sent[0][1]), ({worker['id']}, {worker['id']}))
        self.assertEqual((self.saved(notice)['delivered'], self.saved(notice)['receipt']), ('received', 'superseded'))

    async def test_opencode_unanswered_delivers_worker_after_restart_member_superseded(self):
        topic = 'other'
        session = await self.parent(topic)
        session.provider = 'opencode'
        notice = self.store.message_save(topic, 'restarted', 'Old provider restart notice.')
        worker = self.result(topic)
        session.receipt = 'closed'
        await self.flush()
        self.assertEqual(self.saved(worker)['batch_id'], notice['id'])
        self.assertEqual(opencode_recovery.unanswered(self.store, session.key, [notice['id'], worker['id']]),
                         [worker['id']])
        session.sent.clear()
        session.receipt = 'received'
        await self.drain()
        self.assert_received_once(session, [worker])
        self.assertEqual((self.saved(notice)['delivered'], self.saved(notice)['receipt']), ('received', 'superseded'))

    async def test_missing_anchor_delivery_returns_and_feed_delivers_survivor(self):
        session = await self.parent()
        anchor = self.store.message_save(TOPIC, 'owner', 'Already received request.')
        worker = self.result()
        self.assertTrue(self.store.message_batch_sending([anchor['id'], worker['id']]))
        self.store.messages_delivered([anchor['id'], worker['id']], 'written')
        self.store.requeue_messages([worker['id']])
        await self.service._deliver_batch([self.saved(worker)], session, TOPIC)
        await self.drain()
        self.assert_received_once(session, [worker])
        self.assertEqual((self.saved(anchor)['delivered'], self.saved(anchor)['receipt']), ('received', 'written'))
