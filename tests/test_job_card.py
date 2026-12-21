import asyncio
import json
import time
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_ui
from coordinator.service import Service
from coordinator.store import Store
from coordinator.telegram import Telegram, TelegramError
from tests.test_service import ServiceTestsSupport, TOPIC


OTHER = '-10042:5'


class JobCardTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.start = time.time()
        self.call = AsyncMock(return_value={'message_id': 77})
        self.telegram.call = self.call
        self.telegram.send = Telegram.send.__get__(self.telegram)
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  (OTHER, -10042, 5, 'Second', str(self.root)))

    def show(self, topic=TOPIC, name='jobs'):
        with self.store.transaction():
            self.assertTrue(control_ui.view(self.store, topic, name))
        return self.store.pending_delivery()

    async def open_card(self, topic=TOPIC, message=77):
        self.call.return_value = {'message_id': message}
        row = self.show(topic)
        self.assertTrue(await self.service.deliver_once())
        self.call.reset_mock()
        return row

    def tap(self, row, label='Refresh', message=77, thread=4, chat=-10042):
        buttons = json.loads(row['reply_markup'])['inline_keyboard']
        data = next(b['callback_data'] for line in buttons for b in line if b['text'] == label)
        return self.store.accept({'update_id': self.store.get('offset', 1), 'callback_query': {
            'from': {'id': 7}, 'data': data,
            'message': {'message_id': message, 'message_thread_id': thread,
                        'chat': {'id': chat, 'type': 'supergroup'}}}})

    async def tick(self, seconds=31):
        with patch('coordinator.job_card.time.time', return_value=self.start + seconds):
            await self.service.waits_once()

    async def test_projection_only_counts_active_workers_and_current_stamps(self):
        first = self.store.task_create(TOPIC, 'Ship\n**safely**')['id']
        for state in ('waiting', 'interrupted', 'done', 'dropped'):
            task = self.store.task_create(TOPIC, state.title())
            with self.store.db:
                self.store.db.execute('UPDATE tasks SET status=? WHERE id=?', (state, task['id']))
        self.store.task_create(OTHER, 'Foreign')
        with self.store.db:
            self.store.db.execute('UPDATE tasks SET iteration=2 WHERE id=?', (first,))
            self.store.db.executemany('INSERT INTO task_stamps(task,stage,iteration,created) VALUES (?,?,?,0)',
                                      [(first, 'ready', 2), (first, 'ci', 2), (first, 'merged', 1)])
            self.store.db.executemany("""INSERT INTO workers(task,topic,status,provider,prompt,created,updated)
                VALUES (?,?,?,'fixture','',0,0)""", [(first, TOPIC, status) for status in (
                    'queued', 'running', 'waiting_for_secret', 'waiting_for_quota', 'done', 'interrupted')])
        row = await self.open_card()
        self.assertEqual(row['text'].splitlines(), [
            'Jobs · 1 open · 1 waiting · 1 interrupted', r'#1  Open · CI · 4 workers · Ship \*\*safely\*\*',
            '#2  Waiting · Waiting', '#3  Interrupted · Interrupted'])

    async def test_overflow_and_hidden_changes_make_no_calls(self):
        for number in range(26):
            self.store.task_create(TOPIC, '🌐' * 200)
        row = await self.open_card()
        self.assertIn('26 open', row['text'])
        self.assertEqual(len(row['text'].splitlines()), 27)
        self.assertTrue(row['text'].endswith('…and 1 more job.'))
        with self.store.db:
            self.store.db.execute("UPDATE tasks SET title=title||'hidden',updated=updated+1")
            self.store.db.execute("UPDATE tasks SET title='Off page' WHERE number=26")
        self.assertEqual(self.tap(row), 'control_callback')
        await self.tick()
        self.assertFalse(await self.service.deliver_once())
        self.call.assert_not_awaited()

    async def test_exact_taps_refresh_immediately_and_back_stops_updates(self):
        project = self.show(name='project')
        self.assertEqual(self.tap(project, 'Open jobs'), 'stale_callback')
        await self.service.deliver_once()
        self.assertEqual(self.tap(project, 'Open jobs', message=88), 'stale_callback')
        self.assertEqual(self.tap(project, 'Open jobs'), 'control_callback')
        jobs = self.store.pending_delivery()
        self.assertEqual(self.tap(jobs), 'stale_callback')
        await self.service.deliver_once()
        self.store.task_create(TOPIC, 'New work')
        self.assertEqual(self.tap(jobs, chat=-10043), 'unauthorized')
        self.assertEqual(self.tap(jobs, thread=5), 'stale_callback')
        self.assertEqual(self.tap(jobs, message=88), 'stale_callback')
        self.assertEqual(self.tap(jobs), 'control_callback')
        edit = self.store.pending_delivery()
        self.assertIn('New work', edit['text'])
        self.assertEqual(self.tap(jobs), 'stale_callback')
        await self.service.deliver_once()
        self.assertEqual(self.tap(edit, 'Back'), 'control_callback')
        await self.service.deliver_once()
        self.assertIn('This topic', self.call.await_args.kwargs['text'])
        self.assertEqual([c.kwargs['message_id'] for c in self.call.await_args_list[1:]], [77, 77, 77])
        self.store.task_create(TOPIC, 'Later')
        await self.tick()
        self.assertFalse(await self.service.deliver_once())

    async def test_pending_send_and_edit_coalesce_then_recompute_after_delivery(self):
        row = self.show()
        self.store.task_create(TOPIC, 'First')
        await self.tick()
        self.assertEqual(self.store.pending_delivery(), row)
        await self.service.deliver_once()
        await self.tick(29)
        self.assertIsNone(self.store.pending_delivery())
        await self.tick()
        edit = self.store.pending_delivery()
        started, release = asyncio.Event(), asyncio.Event()

        async def delay(*args, **kwargs):
            started.set()
            await release.wait()

        self.call.side_effect = delay
        sending = asyncio.create_task(self.service.deliver_once())
        try:
            await asyncio.wait_for(started.wait(), 2)
            self.store.task_create(TOPIC, 'Second')
            await self.tick(65)
            self.assertEqual(self.store.pending_delivery(), edit)
        finally:
            release.set()
            await sending
        self.assertIsNone(self.store.pending_delivery())
        await self.tick(66)
        self.assertIn('Second', self.store.pending_delivery()['text'])
        self.assertEqual(self.store.pending_delivery()['edit_message'], 77)
        await self.service.deliver_once()
        await self.tick(100)
        self.assertIsNone(self.store.pending_delivery())

    async def test_restart_keeps_topics_separate_and_throttles_each_edit(self):
        await self.open_card()
        await self.open_card(OTHER, 88)
        self.store.task_create(TOPIC, 'First')
        self.store.task_create(OTHER, 'Other')
        await self.service.shutdown([])
        self.store.close()
        self.store = Store(self.root / 'state')
        self.service = Service(self.store, self.telegram, self.runner, self.root)
        await self.tick()
        await self.tick(32)
        for _ in range(2):
            self.assertTrue(await self.service.deliver_once())
        self.assertFalse(await self.service.deliver_once())
        calls = {c.kwargs['message_id']: c.kwargs['text'] for c in self.call.await_args_list}
        self.assertIn('First', calls[77])
        self.assertNotIn('Other', calls[77])
        self.assertIn('Other', calls[88])
        self.assertNotIn('First', calls[88])
        self.store.task_create(TOPIC, 'Later')
        await self.tick(60)
        self.assertIsNone(self.store.pending_delivery())
        await self.tick(61)
        self.assertIn('Later', self.store.pending_delivery()['text'])

    async def test_skip_retired_pending_and_closed_cards(self):
        card = await self.open_card()
        self.store.task_create(TOPIC, 'New')
        key = 'control_ui:' + TOPIC
        state = self.store.get(key)
        with self.store.db:
            self.store.put(key, dict(state, pending='folder'))
        await self.tick()
        self.assertIsNone(self.store.pending_delivery())
        with self.store.db:
            self.store.put(key, state)
            self.store.db.execute('UPDATE outbox SET retired=1 WHERE id=?', (card['id'],))
        await self.tick()
        self.assertIsNone(self.store.pending_delivery())
        with self.store.db:
            self.store.db.execute('UPDATE outbox SET retired=0 WHERE id=?', (card['id'],))
            self.store.put('topic_lifecycle:' + TOPIC, {'state': 'closed'})
        await self.tick()
        self.assertEqual(self.tap(card), 'stale_callback')
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)

    async def test_missing_edit_expires_only_its_own_card_and_never_posts(self):
        await self.open_card()
        self.store.task_create(TOPIC, 'New')
        await self.tick()
        edit = self.store.pending_delivery()
        self.call.side_effect = TelegramError(400, description='message to edit not found')
        await self.service.deliver_once()
        self.call.assert_awaited()
        self.assertTrue(all(c.args == ('editMessageText',) for c in self.call.await_args_list))
        self.assertIsNone(self.store.get('control_ui:' + TOPIC))
        self.assertEqual(self.tap(edit), 'stale_callback')
        await self.tick(90)
        self.assertFalse(await self.service.deliver_once())
        self.assertEqual(tuple(self.store.db.execute('SELECT retired,edit_message FROM outbox WHERE id=?',
                                                     (edit['id'],)).fetchone()), (1, 77))

    async def test_new_menu_survives_failure_of_previous_edit(self):
        await self.open_card()
        self.store.task_create(TOPIC, 'New')
        await self.tick()

        async def replace(*args, **kwargs):
            self.show(name='project')
            raise TelegramError(403)

        self.call.side_effect = replace
        await self.service.deliver_once()
        state = self.store.get('control_ui:' + TOPIC)
        self.assertEqual(state['where'], 'project')
        self.assertEqual(self.store.pending_delivery()['id'], state['outbox'])

    async def test_replaced_menu_cancels_a_queued_retry(self):
        await self.open_card()
        self.store.task_create(TOPIC, 'New')
        await self.tick()
        self.call.side_effect = TelegramError(429, retry_after=60)
        await self.service.deliver_once()
        self.show(name='project')
        self.call.reset_mock()
        with patch('time.time', return_value=self.start + 90):
            self.assertTrue(await self.service.deliver_once())
        self.call.assert_not_awaited()
        self.assertIn('This topic', self.store.pending_delivery()['text'])

    async def test_429_keeps_one_edit_and_retries_same_target(self):
        await self.open_card()
        self.store.task_create(TOPIC, 'New')
        await self.tick()
        edit = self.store.pending_delivery()
        self.call.side_effect = TelegramError(429, retry_after=120)
        await self.service.deliver_once()
        await self.tick(65)
        self.assertFalse(await self.service.deliver_once())
        self.call.side_effect = None
        with patch('time.time', return_value=self.start + 121):
            self.assertEqual(self.store.pending_delivery()['id'], edit['id'])
            await self.service.deliver_once()
        self.assertEqual([c.args for c in self.call.await_args_list], [('editMessageText',)] * 2)
        self.assertEqual([c.kwargs['message_id'] for c in self.call.await_args_list], [77, 77])
        self.assertIsNone(self.store.pending_delivery())
