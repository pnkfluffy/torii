import asyncio
import os
import sqlite3
import threading
import time
import unittest
from unittest.mock import Mock, patch

from coordinator.service import _Restart, Service
from tests.test_service import TOPIC, ServiceTestsSupport

OTHER = '-10042:9'
THIRD = '-10042:11'


class DeliveryLaneTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        with self.store.db:
            for topic, thread in ((OTHER, 9), (THIRD, 11)):
                self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                      (topic, -10042, thread, topic, str(self.root)))
        self.image = self.root / 'chart.png'
        self.image.write_bytes(b'png')
        self.gates = {}
        self.started = []
        self.active = set()
        self.overlaps = []
        self.telegram.send = self.send

    async def send(self, row):
        if row['topic'] in self.active:
            self.overlaps.append(row['topic'])
        self.active.add(row['topic'])
        self.started.append(row['text'])
        try:
            if row['text'] in self.gates:
                await self.gates[row['text']].wait()
            else:
                await asyncio.sleep(0.005 if row['image'] else 0)
        finally:
            self.active.discard(row['topic'])
        self.telegram.sent.append(dict(row))
        return {'message_id': 1000 + len(self.telegram.sent)}

    async def test_a_preview_cleanup_holds_only_its_topic(self):
        with self.store.db:
            self.store.enqueue_report(TOPIC, 'held behind the cleanup')
            self.store.enqueue_report(OTHER, 'free to go')
        self.service.stream_cleaning.add(TOPIC)
        self.assertTrue(await self.service.deliver_once(False))
        self.assertEqual(self.started, ['free to go'])
        self.assertFalse(await self.service.deliver_once(False))
        self.service.stream_cleaning.discard(TOPIC)
        self.assertTrue(await self.service.deliver_once(False))
        self.assertEqual(self.started, ['free to go', 'held behind the cleanup'])

    def gate(self, text):
        self.gates[text] = asyncio.Event()
        return self.gates[text]

    async def until(self, condition):
        async def wait():
            while not condition():
                await asyncio.sleep(0.001)
        await asyncio.wait_for(wait(), 2)

    def sent(self):
        return [row['text'] for row in self.telegram.sent]

    def queue(self, topic, text, image=False):
        with self.store.db:
            self.store.enqueue_report(topic, text, image=str(self.image) if image else None)

    async def test_poll_reads_next_updates_while_a_callback_answer_is_slow(self):
        answer = asyncio.Event()
        reads = []
        answered = []

        async def updates(offset):
            reads.append(offset)
            await asyncio.sleep(0)
            if len(reads) == 1:
                return [{'update_id': 1, 'callback_query': {
                    'id': 'tap', 'data': 'torii:x:0', 'from': {'id': 7},
                    'message': {'message_id': 5, 'message_thread_id': 4, 'chat': {'id': -10042}}}}]
            return []

        async def call(method, **params):
            if method == 'answerCallbackQuery':
                await answer.wait()
                answered.append(params['callback_query_id'])
            return True

        self.telegram.updates = updates
        self.telegram.call = call
        poll = asyncio.create_task(self.service.poll())
        try:
            await self.until(lambda: len(reads) >= 3)
            self.assertEqual(answered, [])
            self.assertEqual(len(self.service.callback_tasks), 1)
            answer.set()
            await self.until(lambda: answered == ['tap'] and not self.service.callback_tasks)
        finally:
            poll.cancel()
            await asyncio.gather(poll, return_exceptions=True)

    async def test_failed_callback_answer_is_recorded_and_released(self):
        async def call(method, **params):
            raise RuntimeError('socket closed')

        self.telegram.call = call
        task = asyncio.create_task(self.service.answer_callback('tap', 'duplicate'))
        self.service.callback_tasks.add(task)
        task.add_done_callback(self.service.callback_answered)
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)
        self.assertEqual(self.service.callback_tasks, set())
        self.assertEqual(self.store.db.execute(
            "SELECT COUNT(*) FROM problems WHERE code='callback-failed'").fetchone()[0], 1)

    async def test_other_topic_text_is_sent_while_an_upload_is_in_flight(self):
        upload = self.gate('chart')
        self.queue(TOPIC, 'chart', image=True)
        self.queue(OTHER, '/accounts reply')
        uploading = asyncio.create_task(self.service.deliver_once(True))
        await self.until(lambda: self.started == ['chart'])
        self.assertTrue(await asyncio.wait_for(self.service.deliver_once(False), 1))
        self.assertEqual(self.sent(), ['/accounts reply'])
        upload.set()
        self.assertTrue(await uploading)
        self.assertEqual(self.sent(), ['/accounts reply', 'chart'])

    async def test_same_topic_text_waits_for_its_upload(self):
        upload = self.gate('chart')
        self.queue(TOPIC, 'chart', image=True)
        self.queue(TOPIC, 'after the chart')
        uploading = asyncio.create_task(self.service.deliver_once(True))
        await self.until(lambda: self.started == ['chart'])
        self.assertFalse(await self.service.deliver_once(False))
        self.assertEqual(self.started, ['chart'])
        upload.set()
        await uploading
        self.assertTrue(await self.service.deliver_once(False))
        self.assertEqual(self.sent(), ['chart', 'after the chart'])

    async def test_concurrent_lanes_send_each_row_once_in_topic_order(self):
        expected = {}
        for index in range(30):
            topic = (TOPIC, OTHER, THIRD)[index % 3]
            text = 'row %d' % index
            self.queue(topic, text, image=index % 4 == 0)
            expected.setdefault(topic, []).append(text)
        lanes = [asyncio.create_task(self.service.deliver(False)), asyncio.create_task(self.service.deliver(True))]
        try:
            extra = [self.service.deliver_once() for _ in range(6)] + [self.service.deliver_once(True) for _ in range(3)]
            await asyncio.gather(*extra)
            await self.until(lambda: len(self.telegram.sent) >= 30 and not self.store.outbox_has_pending())
            await asyncio.sleep(0.05)
        finally:
            for lane in lanes:
                lane.cancel()
            await asyncio.gather(*lanes, return_exceptions=True)
        ids = [row['id'] for row in self.telegram.sent]
        self.assertEqual(len(ids), 30)
        self.assertEqual(len(set(ids)), 30)
        self.assertEqual(self.overlaps, [])
        for topic, texts in expected.items():
            self.assertEqual([row['text'] for row in self.telegram.sent if row['topic'] == topic], texts)

    async def test_ready_text_rows_come_before_queued_uploads(self):
        self.queue(TOPIC, 'chart', image=True)
        self.queue(TOPIC, 'after the chart')
        self.queue(OTHER, 'reply')
        self.assertEqual(self.store.pending_delivery()['text'], 'reply')
        self.assertEqual(self.store.pending_delivery(True)['text'], 'chart')
        self.assertEqual(self.store.pending_delivery(False, [OTHER]), None)
        self.assertEqual(self.store.pending_delivery(True, [TOPIC]), None)
        with self.store.db:
            self.store.db.execute("UPDATE outbox SET delivered=1 WHERE text='reply'")
        self.assertEqual(self.store.pending_delivery()['text'], 'chart')

    async def test_restart_waits_for_both_lanes(self):
        from coordinator import updates
        upload = self.gate('chart')
        reply = self.gate('reply')
        self.queue(TOPIC, 'chart', image=True)
        self.queue(OTHER, 'reply')
        uploading = asyncio.create_task(self.service.deliver_once(True))
        replying = asyncio.create_task(self.service.deliver_once(False))
        await self.until(lambda: sorted(self.started) == ['chart', 'reply'])
        self.store.put(updates.KEY, dict(id='update', phase='restart', old_pid=os.getpid(), old_process='service'))
        self.store.put('restart_requested_v2', dict(update_id='update', reason='Telegram update',
                                                    created=time.time() - 120))
        self.service.on_restart = Mock(side_effect=lambda: self.assertEqual(sorted(self.sent()), ['chart', 'reply']))
        with patch.object(updates.watch, 'process_identity', return_value='service'):
            restart = asyncio.create_task(self.service.restart_once())
            await asyncio.sleep(0.02)
            self.assertFalse(restart.done())
            reply.set()
            await replying
            await asyncio.sleep(0.02)
            self.assertFalse(restart.done())
            upload.set()
            await uploading
            with self.assertRaises(_Restart):
                await restart
        self.service.on_restart.assert_called_once_with()
        self.assertFalse(await self.service.deliver_once())

    async def lock_after_send(self, text='reply', kind='report'):
        with self.store.db:
            row_id = self.store.enqueue_report(TOPIC, text, kind=kind)
        self.store.db.execute('PRAGMA busy_timeout=0')
        other = sqlite3.connect(str(self.store.directory / 'state.sqlite'), isolation_level=None)
        self.addCleanup(other.close)

        async def locked(row):
            result = await self.send(row)
            other.execute('BEGIN IMMEDIATE')
            return result

        with patch.object(self.telegram, 'send', locked):
            with self.assertRaisesRegex(sqlite3.OperationalError, 'locked'):
                await self.service.deliver_once(False)
        other.execute('COMMIT')
        return row_id

    async def test_a_reply_telegram_accepted_is_not_sent_again_when_its_mark_hits_a_locked_database(self):
        await self.lock_after_send()
        await self.service.deliver_once(False)
        self.assertEqual(self.sent(), ['reply'])
        self.assertFalse(self.store.outbox_has_pending())

    async def test_retrying_an_accepted_wait_card_clears_the_sending_marker(self):
        row_id = await self.lock_after_send('question', 'wait-ask')
        await self.service.deliver_once(False)
        self.assertEqual(self.sent(), ['question'])
        self.assertIsNone(self.store.get('wait_sending:' + str(row_id)))

    async def test_restart_keeps_the_edit_target_of_an_accepted_card_retired_during_send(self):
        row_id = await self.lock_after_send('question', 'wait-ask')
        with self.store.db:
            self.store.db.execute('UPDATE outbox SET retired=1 WHERE id=?', (row_id,))
        service = Service(self.store, self.telegram, self.runner, self.root)
        service.record_start()
        row = self.store.db.execute('SELECT retired,delivered,telegram_message FROM outbox WHERE id=?', (row_id,))
        self.assertEqual(row.fetchone()[:], (1, 1, 1001))

    async def test_a_reply_whose_mark_hit_a_locked_database_is_recorded_when_the_service_stops(self):
        await self.lock_after_send()
        await self.service.shutdown([])
        self.assertEqual(self.sent(), ['reply'])
        self.assertFalse(self.store.outbox_has_pending())

    async def stop_with_locked_receipts(self):
        self.queue(TOPIC, 'reply')
        self.queue(OTHER, 'chart', image=True)
        self.store.db.execute('PRAGMA busy_timeout=0')
        with sqlite3.connect(str(self.store.directory / 'state.sqlite'), isolation_level=None) as other:
            self.addCleanup(other.close)
            other.execute('BEGIN IMMEDIATE')
            for media in (False, True):
                with self.assertRaisesRegex(sqlite3.OperationalError, 'locked'):
                    await self.service.deliver_once(media)
            with patch('coordinator.service.SHUTDOWN_SECONDS', 5):
                await self.service.shutdown([])
            self.assertEqual(self.sent(), ['reply', 'chart'])
        self.service = Service(self.store, self.telegram, self.runner, self.root)

    async def test_a_lock_that_outlasts_shutdown_does_not_resend_either_accepted_reply(self):
        await self.stop_with_locked_receipts()
        self.service.record_start()
        self.assertFalse(await self.service.deliver_once())
        self.assertEqual(self.sent(), ['reply', 'chart'])
        rows = self.store.db.execute('SELECT delivered,telegram_message FROM outbox ORDER BY id')
        self.assertEqual([row[:] for row in rows], [(1, 1001), (1, 1002)])

    async def test_a_receipt_cannot_suppress_a_replacement_row_with_the_same_id(self):
        await self.stop_with_locked_receipts()
        with self.store.db:
            self.store.db.execute("UPDATE outbox SET text='replacement' WHERE text='reply'")
        self.service.record_start()
        self.assertTrue(await self.service.deliver_once())
        self.assertFalse(await self.service.deliver_once())
        self.assertEqual(self.sent(), ['reply', 'chart', 'replacement'])

    async def test_a_second_stop_signal_still_records_the_reply_telegram_accepted(self):
        self.queue(TOPIC, 'reply')
        gate, sending, looping = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def send(row):
            sending.set()
            await gate.wait()
            self.telegram.sent.append(dict(row))
            return {'message_id': 555}

        async def loop():
            looping.set()
            await asyncio.Event().wait()

        async def slow():
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(3)

        self.telegram.send = send
        with patch.object(self.service, 'supervised', lambda: [('loop', loop)]):
            run = asyncio.create_task(self.service.run())
            await asyncio.wait_for(looping.wait(), 30)
        self.service.feed_tasks['slow'] = asyncio.create_task(slow())
        sender = asyncio.create_task(self.service.send_row(self.store.pending_delivery()))
        await asyncio.wait_for(sending.wait(), 5)
        other = sqlite3.connect(str(self.store.directory / 'state.sqlite'), isolation_level=None,
                                check_same_thread=False)
        self.addCleanup(other.close)
        other.execute('BEGIN IMMEDIATE')
        threading.Timer(1.0, other.execute, ('COMMIT',)).start()
        self.service.stop(run)
        gate.set()
        await asyncio.sleep(1.5)
        self.service.stop(run)
        await asyncio.gather(run, sender, return_exceptions=True)
        self.assertEqual(self.store.db.execute('SELECT delivered,telegram_message FROM outbox').fetchone()[:], (1, 555))

    async def test_a_stop_during_a_send_records_the_message_telegram_accepted(self):
        self.queue(TOPIC, 'reply')
        posting = threading.Event()

        def post(row):
            posting.set()
            time.sleep(0.05)
            self.telegram.sent.append(dict(row))
            return {'message_id': 1000 + len(self.telegram.sent)}

        self.telegram.send = lambda row: asyncio.to_thread(post, row)
        delivering = asyncio.create_task(self.service.deliver_once(False))
        await self.until(posting.is_set)
        delivering.cancel()
        await asyncio.gather(delivering, return_exceptions=True)
        await asyncio.sleep(0.1)
        await self.service.deliver_once(False)
        self.assertEqual(self.sent(), ['reply'])
        self.assertFalse(self.store.outbox_has_pending())

    async def test_pause_propagates_cancel_on_the_same_tick_as_wake(self):
        from coordinator.service import pause
        wake = asyncio.Event()

        async def loop():
            while True:
                await pause(wake, 10)

        task = asyncio.create_task(loop())
        await asyncio.sleep(0.01)
        wake.set()
        task.cancel()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 1)
        self.assertTrue(task.cancelled())


if __name__ == '__main__':
    unittest.main()
