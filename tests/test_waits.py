import asyncio
import json
from pathlib import Path
import subprocess
import sqlite3
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_api, mcp, topics, workspaces
from coordinator.service import Service
from coordinator.providers import RunResult
from coordinator.store import Store
from tests.support import plain, owner_request
from tests.test_service import ServiceTestsSupport, TOPIC, owner_update


BUTTONS = [[{'text': 'A', 'callback_data': 'A'}, {'text': 'B', 'callback_data': 'B'}]]


def owner_answer(store, wait, text, telegram_message=None):
    """Deliver the wait's ask card if it has one, then save a plain owner message sent after it."""
    ask = store.db.execute('SELECT * FROM outbox WHERE id=?', (wait['ask_outbox'],)).fetchone()
    if ask and not ask['delivered']:
        store.delivered(ask['id'], 500 + wait['id'])
    return store.message_save(wait['topic'], 'owner', text, telegram_message=telegram_message or 7000 + wait['id'])


class WaitTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.origin = self.store.message_save(TOPIC, 'owner', 'Build the job', telegram_message=405)

    def call(self, op, context_topic=TOPIC, **params):
        if op == 'tasks.update' and params.get('status') == 'dropped':
            params.setdefault('note', 'No longer needed')
        if op == 'tasks.update' and params.get('status') == 'done':
            job = self.store.task_get(params['task'])
            if not self.store.db.execute('SELECT 1 FROM outbox WHERE task=?', (job['id'],)).fetchone():
                with self.store.db:
                    self.store.enqueue_report(job['topic'], 'Result', task=job['id'])
        result = control_api.call(self.store, op, params, topic=context_topic)
        self.assertTrue(result.ok, result.text)
        return result

    def job(self, title='Build', topic=TOPIC):
        origin = self.origin if topic == TOPIC else self.store.message_save(topic, 'owner', title)
        return self.store.task_create(topic, title, worktree=str(self.root), origin=origin['id'])

    def wait(self, task=None, kind='owner', ask='Pick A or B', **params):
        arguments = dict(kind=kind, ask=ask, **params)
        if task is not None:
            arguments['task'] = task['id']
        return self.call('tasks.wait', **arguments).data

    def outbox(self, identifier):
        return dict(self.store.db.execute('SELECT * FROM outbox WHERE id=?', (identifier,)).fetchone())

    async def deliver_ask(self, wait):
        for unused in range(20):
            row = self.outbox(wait['ask_outbox'])
            if row['delivered']:
                return row
            self.assertTrue(await self.service.deliver_once())
        self.fail('The wait ask was not delivered after 20 deterministic passes.')

    def other_topic(self):
        topic = '-10042:9'
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES (?,?,?,?,?,1)''', (topic, -10042, 9, 'Other', str(self.root)))
        return topic

    def callback(self, wait, telegram_message, update_id=902, user=7, topic=TOPIC, index=0):
        target = self.store.topic(topic)
        return {'update_id': update_id, 'callback_query': {
            'id': str(update_id), 'from': {'id': user},
            'data': 'wait:%d:%d' % (wait['id'], index),
            'message': {'message_id': telegram_message, 'message_thread_id': target['thread'],
                        'chat': {'id': target['chat'], 'type': 'supergroup'}}}}

    async def test_reply_to_ask_fires_owner_wait_once(self):
        task = self.job()
        wait = self.wait(task, buttons=BUTTONS)
        self.assertEqual((wait['kind'], wait['state'], self.store.task_get(task['id'])['status']),
                         ('owner', 'armed', 'waiting'))
        ask = await self.deliver_ask(wait)
        self.assertEqual(ask['text'], 'Pick A or B')
        update = owner_update(901, 'Use A', reply=ask['telegram_message'])
        self.assertEqual(self.store.accept(update), 'queued')
        reply = dict(self.store.db.execute('SELECT * FROM messages WHERE telegram_message=901').fetchone())
        fired = self.store.wait_get(wait['id'])
        self.assertEqual((fired['state'], fired['outcome']), ('fired', 'answered'))
        self.assertEqual((self.store.task_get(task['id'])['status'], self.store.task_get(task['id'])['iteration']),
                         ('open', 1))
        current = self.store.task_iterations(task['id'])[-1]
        self.assertEqual((current['opened_by'], current['wait'], current['origin']),
                         ('wait', wait['id'], reply['id']))
        self.assertEqual(self.store.accept(update), 'duplicate')
        self.assertEqual(len(self.store.task_iterations(task['id'])), 2)

    async def test_photo_reply_to_wait_reaches_coordinator(self):
        task = self.job()
        wait = self.wait(task, buttons=BUTTONS)
        ask = await self.deliver_ask(wait)
        update = owner_update(901, '', reply=ask['telegram_message'])
        update['message']['photo'] = [{'file_id': 'photo-1', 'width': 100, 'height': 100}]
        self.telegram.download_file = AsyncMock(return_value=b'\x89PNG\r\n\x1a\nphoto contents')
        self.assertEqual(self.store.accept(update), 'queued')
        await self.drain_feed()
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers').fetchone()[0], 0)
        attachment = self.store.db.execute('SELECT path FROM attachments WHERE message=901').fetchone()
        self.assertTrue(attachment['path'])
        self.assertEqual(Path(attachment['path']).read_bytes(), b'\x89PNG\r\n\x1a\nphoto contents')
        self.assertTrue(any(attachment['path'] in prompt for _, prompt in self.service.sessions[TOPIC].sent))

    async def test_button_fires_owner_wait_with_choice_and_rejects_other_users(self):
        task = self.job()
        wait = self.wait(task, buttons=[[{'text': 'A', 'callback_data': 'A'},
                                        {'text': 'B', 'callback_data': 'B'}]])
        ask = await self.deliver_ask(wait)
        keyboard = json.loads(ask['reply_markup'])['inline_keyboard']
        self.assertEqual([button for row in keyboard for button in row], [
            {'text': 'A', 'callback_data': 'wait:%d:0' % wait['id']},
            {'text': 'B', 'callback_data': 'wait:%d:1' % wait['id']}])
        self.assertEqual(self.store.accept(self.callback(wait, ask['telegram_message'], user=8)), 'unauthorized')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.assertEqual(self.store.accept(self.callback(wait, ask['telegram_message'], update_id=905,
                                                        topic=self.other_topic())), 'stale_callback')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.store.accept(self.callback(wait, ask['telegram_message'], update_id=903, index=1))
        fired = self.store.wait_get(wait['id'])
        self.assertEqual((fired['state'], fired['outcome']), ('fired', 'choice:B'))
        current = self.store.task_iterations(task['id'])[-1]
        origin = dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (current['origin'],)).fetchone())
        self.assertEqual((current['opened_by'], current['wait'], origin['kind']), ('wait', wait['id'], 'callback'))
        self.assertIn('B', origin['text'])
        self.store.accept(self.callback(wait, ask['telegram_message'], update_id=904))
        self.assertEqual(len(self.store.task_iterations(task['id'])), 2)

    async def test_shared_key_joins_jobs_across_chats_without_another_ask(self):
        first = self.job()
        second = self.job('Other job', self.other_topic())
        wait = self.wait(first, key='owner:account:codex', buttons=BUTTONS)
        joined = self.wait(second, key='owner:account:codex')
        self.assertEqual((joined['id'], joined['ask_outbox']), (wait['id'], wait['ask_outbox']))
        self.assertEqual(sorted((job['task'], job['topic'], job['blocking']) for job in joined['jobs']),
                         [(first['id'], TOPIC, 1), (second['id'], '-10042:9', 1)])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM waits').fetchone()[0], 1)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE text='Pick A or B'").fetchone()[0], 1)
        answer = owner_answer(self.store, wait, 'Codex is available', telegram_message=906)
        self.call('pending.fire', wait=wait['id'], message=answer['id'])
        self.assertEqual([(self.store.task_get(job['id'])['status'],
                           self.store.task_get(job['id'])['iteration']) for job in (first, second)],
                         [('open', 1), ('open', 1)])
        callbacks = [row['topic'] for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertEqual(sorted(callbacks), sorted([TOPIC, '-10042:9']))
        self.assertEqual([self.store.task_iterations(job['id'])[-1]['origin'] for job in (first, second)],
                         [answer['id'], answer['id']])

    async def test_reply_with_an_owner_command_keeps_wait_armed_and_runs_command(self):
        task = self.job()
        wait = self.wait(task, buttons=BUTTONS)
        ask = await self.deliver_ask(wait)
        self.assertEqual(self.store.accept(owner_update(921, '/waiting', reply=ask['telegram_message'])), 'control')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.assertEqual(self.store.task_get(task['id'])['status'], 'waiting')
        self.assertEqual(len(self.store.task_iterations(task['id'])), 1)
        reply = self.store.db.execute('SELECT text FROM outbox WHERE reply_to=921').fetchone()[0]
        self.assertEqual(reply, 'Waiting on you\nTorii · Build: Pick A or B')

    async def test_forwarded_reply_does_not_resolve_owner_wait(self):
        wait = self.wait(self.job(), buttons=BUTTONS)
        ask = await self.deliver_ask(wait)
        update = owner_update(922, 'Forwarded answer', reply=ask['telegram_message'])
        update['message']['forward_origin'] = {'type': 'hidden_user', 'sender_user_name': 'Someone else', 'date': 1}
        self.assertEqual(self.store.accept(update), 'queued')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')

    async def test_time_insert_wakes_sleeping_loop_through_durable_service_request(self):
        self.wait(self.job(), kind='time', at='2030-01-01T00:00:00Z')
        self.assertFalse(self.service.wake('waits').is_set())
        self.assertTrue(await self.service.controls_once())
        self.assertTrue(self.service.wake('waits').is_set())
        request = self.store.db.execute("SELECT state FROM service_requests WHERE op='waits.changed'").fetchone()
        self.assertEqual(request['state'], 'done')

    async def test_closed_dependency_fires_when_target_enters_waiting(self):
        target = self.job('Dependency')
        task = self.job('Dependent')
        wait = self.wait(task, kind='job', ask='Target round closes', job=target['id'], on='closed')
        self.wait(target, kind='time', at='2030-01-01T00:00:00Z')
        self.assertEqual((self.store.wait_get(wait['id'])['state'], self.store.wait_get(wait['id'])['outcome']),
                         ('fired', 'waiting'))
        self.assertEqual(self.store.task_get(task['id'])['status'], 'open')

    async def test_one_job_close_sends_one_callback_per_chat_for_all_its_waits(self):
        dependency = self.job('Dependency', self.other_topic())
        first, second = self.job('First'), self.job('Second')
        self.wait(first, kind='job', ask='Re-enqueue PR 1', job=dependency['id'])
        self.wait(second, kind='job', ask='Re-enqueue PR 2', job=dependency['id'])
        self.wait(kind='job', ask='Start the next wave', job=dependency['id'])
        self.call('tasks.update', task=dependency['id'], status='done', delivered='Closed in test.',
                  decisions='none', open='none')
        callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback' and row['topic'] == TOPIC]
        self.assertEqual(len(callbacks), 1)
        self.assertEqual(callbacks[0]['text'], 'The dependency is done. Re-enqueue PR 1\nFirst is open. Decide the next step.'
                         '\nRe-enqueue PR 2\nSecond is open. Decide the next step.\nStart the next wave')
        self.assertEqual({row['fired_by'] for row in self.store.db.execute('SELECT fired_by FROM waits')},
                         {str(callbacks[0]['id'])})
        self.assertEqual([self.store.task_get(job['id'])['status'] for job in (first, second)], ['open', 'open'])

    async def test_cross_chat_job_wait_wakes_coordinator_while_other_worker_runs(self):
        dependency = self.job('Dependency', self.other_topic())
        task = self.job('Waiter')
        spawned = self.call('workers.spawn', task=task['id'], provider='codex', prompt='First',
                            kind='general', message=owner_request(self.store, task['id']))
        worker = spawned.data['worker']
        with self.store.db:
            self.store.db.execute("UPDATE workers SET status='done',session='saved-session',fresh=0 WHERE id=?", (worker,))
        wait = self.wait(task, kind='job', ask='Dependency is ready', job=dependency['id'])
        self.assertEqual(self.store.task_get(task['id'])['status'], 'open')
        self.call('workers.steer', worker=worker, prompt='Continue')
        other = self.call('workers.spawn', task=task['id'], provider='codex', prompt='Other work',
                          kind='general', message=owner_request(self.store, task['id'])).data['worker']
        self.call('tasks.update', task=dependency['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT id FROM workers WHERE task=? ORDER BY id',
                                                                 (task['id'],))], [worker, other])
        callbacks = [row['text'] for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertTrue(any('Dependency is ready' in text for text in callbacks))

    async def test_cross_chat_dependency_respects_closed_and_interrupted_jobs(self):
        other = self.other_topic()
        for status in ('dropped', 'done', 'interrupted'):
            with self.subTest(status=status):
                dependency = self.job('Dependency', other)
                task = self.job('Waiter')
                wait = self.wait(task, kind='job', ask='Dependency is ready', job=dependency['id'])
                if status == 'interrupted':
                    with self.store.db:
                        self.store.db.execute("UPDATE tasks SET status='interrupted' WHERE id=?", (task['id'],))
                else:
                    self.call('tasks.update', task=task['id'], status=status, **({'delivered': 'Closed in test.', 'decisions': [], 'open': []} if status in ('done', 'dropped') else {}))
                self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
                self.call('tasks.update', task=dependency['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
                self.assertEqual(self.store.task_get(task['id'])['status'], status)
                self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers WHERE task=?',
                                                       (task['id'],)).fetchone()[0], 0)
                if status == 'interrupted':
                    self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
                    self.call('tasks.update', task=task['id'], status='open')
                    with patch('coordinator.waits.time.time', return_value=time.time() + 6):
                        await self.service.waits_once()
                    self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
                    self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers WHERE task=?',
                                                           (task['id'],)).fetchone()[0], 0)
                else:
                    self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
                    callbacks = [row['text'] for row in self.store.messages_pending() if row['kind'] == 'callback']
                    self.assertIn('The dependency is done. Dependency is ready\nJob %s (%s). Decide the next step.'
                                  % (task['number'], status), callbacks)

    async def test_closed_job_signal_watch_notifies_without_reopening_or_starting_worker(self):
        for status in ('done', 'dropped'):
            with self.subTest(status=status):
                task = self.job('Closed ' + status)
                self.call('tasks.update', task=task['id'], status=status, **({'delivered': 'Closed in test.', 'decisions': [], 'open': []} if status in ('done', 'dropped') else {}))
                wait = self.wait(task, kind='signal', ask='Check the result', signal='ready', watch=True)
                self.call('pending.signal', name='ready')
                self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
                self.assertEqual(self.store.task_get(task['id'])['status'], status)
                self.assertEqual(len(self.store.task_iterations(task['id'])), 1)
                self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers WHERE task=?',
                                                       (task['id'],)).fetchone()[0], 0)
                callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
                expected = 'Job %s (%s): Signal ready received. Check the result. Decide the next step.' % (task['number'], status)
                callback = next(row for row in callbacks if row['text'] == expected)
                self.assertEqual(self.store.wait_get(wait['id'])['fired_by'], str(callback['id']))

    async def test_signal_watch_armed_before_close_notifies_without_reopening(self):
        for status in ('done', 'dropped'):
            with self.subTest(status=status):
                task = self.job('Watch ' + status)
                self.call('tasks.update', task=task['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
                wait = self.wait(task, kind='signal', ask='Check the result', signal='ready', watch=True)
                self.call('tasks.update', task=task['id'], status='open')
                self.call('tasks.update', task=task['id'], status=status, **({'delivered': 'Closed in test.', 'decisions': [], 'open': []} if status in ('done', 'dropped') else {}))
                self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
                before = len([row for row in self.store.messages_pending() if row['kind'] == 'callback'])
                self.call('pending.signal', name='ready')
                self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
                self.assertEqual(self.store.task_get(task['id'])['status'], status)
                self.assertEqual(len(self.store.task_iterations(task['id'])), 2)
                self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers WHERE task=?',
                                                       (task['id'],)).fetchone()[0], 0)
                callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback'][before:]
                expected = 'Job %s.1 (%s): Signal ready received. Check the result. Decide the next step.' % (task['number'], status)
                self.assertEqual([row['text'] for row in callbacks], [expected])
                self.assertEqual(self.store.wait_get(wait['id'])['fired_by'], str(callbacks[0]['id']))

    async def test_cross_chat_dependency_does_not_override_owner_wait(self):
        dependency = self.job('Dependency', self.other_topic())
        task = self.job('Waiter')
        job_wait = self.wait(task, kind='job', ask='Dependency is ready', job=dependency['id'])
        owner_wait = self.wait(task, ask='Choose the next step')
        self.call('tasks.update', task=dependency['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
        self.assertEqual(self.store.wait_get(job_wait['id'])['state'], 'fired')
        self.assertEqual(self.store.wait_get(owner_wait['id'])['state'], 'armed')
        self.assertEqual(self.store.task_get(task['id'])['status'], 'waiting')

    async def test_wait_failures_record_the_sanitized_cause_and_source(self):
        def database_locked(*args, **kwargs):
            raise sqlite3.OperationalError('database is locked\napi_key=synthetic-wait-secret')

        signal = self.wait(self.job('Signal waiter'), kind='signal', signal='ready')
        with patch.object(self.store, 'wait_fire', side_effect=database_locked):
            self.assertEqual(self.call('pending.signal', name='ready').data['fired'], [])
        self.assertEqual(self.store.wait_get(signal['id'])['state'], 'armed')

        row = self.store.db.execute("SELECT code,detail FROM problems WHERE area='waits'").fetchone()
        self.assertEqual(row['code'], 'signal-trigger-failed')
        self.assertRegex(row['detail'], r'^OperationalError: database is locked api_key=\[token\]'
                         r' at test_waits\.py:\d+ database_locked\b')

    async def test_due_wait_retries_after_cleanup_of_the_job(self):
        task = self.job()
        wait = self.wait(task, kind='time', at='1970-01-01T00:00:01Z')
        with workspaces.job_lock(self.store.directory, task['id'], RuntimeError('cleanup fixture')):
            await self.service.waits_once()
            self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
            self.assertEqual(self.store.task_get(task['id'])['status'], 'waiting')
        with self.store.db:
            self.store.db.execute('UPDATE waits SET next_check=0 WHERE id=?', (wait['id'],))
        await self.service.waits_once()
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')

    async def test_job_wait_retries_after_cleanup_of_the_job(self):
        dependency = self.job('Dependency')
        task = self.job('Waiter')
        wait = self.wait(task, kind='job', job=dependency['id'], on='done')
        with workspaces.job_lock(self.store.directory, task['id'], RuntimeError('cleanup fixture')):
            self.call('tasks.update', task=dependency['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
            self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        with patch('coordinator.waits.time.time', return_value=time.time() + 6):
            for unused in range(3):
                await self.service.waits_once()
                await self.service.controls_once()
        self.assertEqual((self.store.wait_get(wait['id'])['state'], self.store.wait_get(wait['id'])['outcome']),
                         ('fired', 'done'))
        self.assertEqual(self.store.task_get(task['id'])['status'], 'open')
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers WHERE task=?', (task['id'],)).fetchone()[0], 0)

    async def test_owner_reply_retries_after_cleanup_of_the_job(self):
        task = self.job()
        wait = self.wait(task, buttons=BUTTONS)
        ask = await self.deliver_ask(wait)
        with workspaces.job_lock(self.store.directory, task['id'], RuntimeError('cleanup fixture')):
            self.assertEqual(self.store.accept(owner_update(901, 'Use A', reply=ask['telegram_message'])), 'queued')
            reply = self.store.db.execute('SELECT id FROM messages WHERE telegram_message=901').fetchone()[0]
            self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        with patch('coordinator.waits.time.time', return_value=time.time() + 6):
            for unused in range(3):
                await self.service.waits_once()
                await self.service.controls_once()
        self.assertEqual((self.store.wait_get(wait['id'])['state'], self.store.wait_get(wait['id'])['outcome']),
                         ('fired', 'answered'))
        self.assertEqual(self.store.task_iterations(task['id'])[-1]['origin'], reply)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers WHERE task=?', (task['id'],)).fetchone()[0], 0)

    async def test_failed_round_creation_rolls_back_firing_and_callback(self):
        task = self.job()
        wait = self.wait(task)
        answer = self.store.message_save(TOPIC, 'owner', 'A')
        with patch.object(self.store, 'wait_open_round', side_effect=RuntimeError('round write failed')):
            with self.assertRaisesRegex(RuntimeError, 'round write failed'):
                self.store.wait_fire(wait['id'], message=answer['id'])
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.assertEqual(self.store.task_get(task['id'])['status'], 'waiting')
        self.assertEqual(len(self.store.task_iterations(task['id'])), 1)
        self.assertEqual([row for row in self.store.messages_pending() if row['kind'] == 'callback'], [])

    async def test_time_wait_survives_store_and_service_restart(self):
        task = self.job()
        wait = self.wait(task, kind='time', ask='Try again later', at='1970-01-01T00:33:20+00:00')
        with patch('coordinator.store.time.time', return_value=1999):
            await self.service.waits_once()
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.store.close()
        self.store = Store(self.root / 'state')
        self.service = Service(self.store, self.telegram, self.runner, self.root,
                               session_factory=self.service.session_factory)
        with patch('coordinator.store.time.time', return_value=2000):
            await self.service.waits_once()
            await self.service.waits_once()
        self.assertEqual((self.store.wait_get(wait['id'])['state'], self.store.wait_get(wait['id'])['outcome']),
                         ('fired', 'due'))
        self.assertEqual((self.store.task_get(task['id'])['status'], self.store.task_get(task['id'])['iteration']),
                         ('open', 0))
        self.assertEqual(len(self.store.task_iterations(task['id'])), 1)
        fired = self.store.wait_get(wait['id'])
        self.store.close()
        self.store = Store(self.root / 'state')
        self.service = Service(self.store, self.telegram, self.runner, self.root,
                               session_factory=self.service.session_factory)
        spawned = self.call('workers.spawn', task=task['id'], provider='codex', prompt='Continue',
                            kind='general', message=owner_request(self.store, task['id']))
        worker = self.store.db.execute(
            'SELECT iteration FROM workers WHERE id=?', (spawned.data['worker'],)).fetchone()
        self.assertEqual(worker['iteration'], 1)
        current = self.store.task_iterations(task['id'])[-1]
        self.assertEqual((current['k'], current['wait'], str(current['origin'])), (1, wait['id'], fired['fired_by']))

    async def test_done_dependency_fires_waiters_and_dropped_dependency_wakes_them(self):
        for status in ('done', 'dropped'):
            with self.subTest(status=status):
                dependency = self.job('Dependency ' + status)
                task = self.job('Waiter ' + status)
                wait = self.wait(task, kind='job', ask='Wait for the dependency',
                                 job=dependency['id'], on='done')
                self.call('tasks.update', task=dependency['id'], status=status, **({'delivered': 'Closed in test.', 'decisions': [], 'open': []} if status in ('done', 'dropped') else {}), note='Dependency ' + status)
                fired = self.store.wait_get(wait['id'])
                self.assertEqual((fired['state'], fired['outcome']), ('fired', status))
                self.assertEqual((self.store.task_get(task['id'])['status'],
                                  self.store.task_get(task['id'])['iteration']), ('open', 0))
                callback = dict(self.store.db.execute('SELECT * FROM messages WHERE id=?',
                                                      (fired['fired_by'],)).fetchone())
                self.assertEqual((callback['topic'], callback['kind']), (TOPIC, 'callback'))
                self.assertIn(status, callback['text'])

    async def test_closing_chat_cancels_armed_job_and_chat_waits_only_in_that_chat(self):
        task = self.job()
        owner = self.wait(task)
        chat = self.wait(kind='time', topic=TOPIC, ask='Chat reminder', at='1970-01-01T00:33:20+00:00')
        other = self.wait(self.job('Other job', self.other_topic()), key='owner:other')
        request = self.store.service_request('topic.close', {'topic': TOPIC})
        row = dict(self.store.db.execute('SELECT * FROM service_requests WHERE id=?', (request,)).fetchone())
        await topics._close(SimpleNamespace(store=self.store), row, {'topic': TOPIC}, {'phase': 'stopped'})
        self.assertEqual([self.store.wait_get(wait['id'])['state'] for wait in (owner, chat, other)],
                         ['cancelled', 'cancelled', 'armed'])
        self.assertEqual(self.store.task_get(task['id'])['status'], 'dropped')
        with patch('coordinator.store.time.time', return_value=3000):
            await self.service.waits_once()
        self.assertEqual(self.store.wait_get(chat['id'])['state'], 'cancelled')
        self.assertEqual(len(self.store.task_iterations(task['id'])), 1)

    async def test_spawn_on_waiting_job_resolves_owner_wait_and_queues_next_round(self):
        task = self.job()
        wait = self.wait(task)
        answer = self.store.message_save(TOPIC, 'owner', 'Continue with A', telegram_message=907)
        spawned = self.call('workers.spawn', task=task['id'], provider='codex', prompt='Implement A',
                            message=answer['id'], kind='general')
        worker = dict(self.store.db.execute('SELECT * FROM workers WHERE id=?',
                                            (spawned.data['worker'],)).fetchone())
        self.assertEqual((worker['task'], worker['status'], worker['iteration']), (task['id'], 'queued', 1))
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
        current = self.store.task_iterations(task['id'])[-1]
        self.assertEqual((current['opened_by'], current['wait'], current['origin']),
                         ('wait', wait['id'], answer['id']))
        self.assertEqual((self.store.task_get(task['id'])['status'], self.store.task_get(task['id'])['iteration']),
                         ('open', 1))

    async def test_pending_fire_opens_round_with_owner_origin_and_is_idempotent(self):
        task = self.job()
        wait = self.wait(task)
        closed = self.store.task_iterations(task['id'])[0]
        self.assertEqual((closed['outcome'], closed['reason']), ('waiting', 'Pick A or B'))
        self.assertIsNotNone(closed['closed'])
        answer = owner_answer(self.store, wait, 'A', telegram_message=908)
        result = self.call('pending.fire', wait=wait['id'], message=answer['id'])
        self.assertEqual((result.data['id'], result.data['state']), (wait['id'], 'fired'))
        current = self.store.task_iterations(task['id'])[-1]
        self.assertEqual((current['k'], current['opened_by'], current['wait'], current['origin'], current['closed']),
                         (1, 'wait', wait['id'], answer['id'], None))
        self.call('pending.fire', wait=wait['id'], message=answer['id'])
        self.assertEqual(self.store.task_iterations(task['id'])[0], closed)
        self.assertEqual(len(self.store.task_iterations(task['id'])), 2)
        callback = dict(self.store.db.execute("SELECT * FROM messages WHERE kind='callback'").fetchone())
        self.store.message_delivered(callback['id'], 'read')
        next_wait = self.wait(task, kind='time', ask='Check later', at='2999-01-01T00:00:00Z')
        self.call('pending.fire', wait=next_wait['id'], message=callback['id'])
        original = dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (callback['id'],)).fetchone())
        self.assertEqual((original['text'], original['delivered']), (callback['text'], 'received'))
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM messages WHERE kind='callback' AND delivered='pending'").fetchone()[0], 1)
        current = self.store.task_iterations(task['id'])[-1]
        self.assertEqual((current['k'], current['origin']), (1, answer['id']))
        self.call('workers.spawn', task=task['id'], provider='codex', prompt='After the callback',
                  kind='general', message=owner_request(self.store, task['id']))
        current = self.store.task_iterations(task['id'])[-1]
        self.assertEqual((current['k'], current['origin']), (2, callback['id']))

    async def test_waiting_command_and_owner_header_show_armed_wait(self):
        task = self.job()
        wait = self.wait(task)
        listed = self.call('pending.list', owner=True)
        expected = 'Waiting on you\nTorii · Build: Pick A or B'
        self.assertEqual(listed.text, expected)
        self.assertEqual([row['id'] for row in listed.data['waits']], [wait['id']])
        self.assertEqual(self.store.accept(owner_update(909, '/waiting')), 'control')
        reply = dict(self.store.db.execute('SELECT * FROM outbox WHERE reply_to=909 ORDER BY id DESC').fetchone())
        self.assertEqual(reply['text'], expected)
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM messages WHERE telegram_message=909').fetchone())
        self.assertEqual(self.store.accept(owner_update(910, 'What is next?')), 'queued')
        message = dict(self.store.db.execute('SELECT * FROM messages WHERE telegram_message=910').fetchone())
        prepared = await self.service._prepare_message(message)
        self.assertIn('waiting="Build: Pick A or B"', prepared.split('] ', 1)[0])
        self.call('pending.fire', wait=wait['id'], message=owner_answer(self.store, wait, 'A')['id'])
        self.assertEqual(self.call('pending.list', owner=True).text, 'Nothing is waiting on you.')
        prepared = await self.service._prepare_message(message)
        self.assertNotIn('waiting=', prepared.split('] ', 1)[0])

    async def test_chat_wait_fires_without_creating_a_job(self):
        wait = self.wait(topic=TOPIC, ask='Choose the chat schedule')
        self.assertEqual(wait['jobs'], [])
        answer = owner_answer(self.store, wait, 'Use Tuesdays', telegram_message=911)
        self.call('pending.fire', wait=wait['id'], message=answer['id'])
        fired = self.store.wait_get(wait['id'])
        self.assertEqual((fired['state'], fired['outcome'], fired['jobs']), ('fired', 'answered', []))
        callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertEqual([(row['topic'], row['kind']) for row in callbacks], [(TOPIC, 'callback')])
        self.assertIn('Choose the chat schedule', callbacks[0]['text'])
        self.assertEqual(self.store.tasks_list(), [])
        secret = self.wait(topic=TOPIC, key='secret:SAMPLE_TOKEN', ask='Fill the sample card')
        with self.store.transaction():
            envelope = self.store.db.execute('''INSERT INTO envelopes
                (name,reason,consumer,topic,state,created,expires,updated)
                VALUES ('SAMPLE_TOKEN','Test card','test',?,'filled',1,2,1)''', (TOPIC,)).lastrowid
            filled = self.store.message_secret_filled(TOPIC, envelope, 'The sample card is filled.')
        fired = self.store.wait_get(secret['id'])
        self.assertEqual((fired['state'], fired['fired_by']), ('fired', str(filled['id'])))

    async def test_owner_wait_replacement_stays_waiting_and_cancel_wakes_without_new_round(self):
        task = self.job()
        original = self.wait(task)
        replacement = self.wait(task, ask='Pick C or D')
        self.assertNotEqual(original['id'], replacement['id'])
        self.assertEqual(self.store.wait_get(original['id'])['state'], 'cancelled')
        self.assertEqual([row['id'] for row in self.store.waits_list(owner=True)], [replacement['id']])
        self.assertEqual(len(self.store.task_iterations(task['id'])), 1)
        self.assertEqual(self.store.task_get(task['id'])['status'], 'waiting')
        rejected = control_api.call(self.store, 'tasks.update', {'task': task['id'], 'status': 'open'}, topic=TOPIC)
        self.assertFalse(rejected.ok)
        self.assertIn('workers.spawn or pending.fire', rejected.text)
        result = self.call('pending.cancel', wait=replacement['id'], reason='No decision is needed')
        self.assertEqual((result.data['state'], result.data['reason']), ('cancelled', 'No decision is needed'))
        self.call('pending.cancel', wait=replacement['id'], reason='No decision is needed')
        self.assertEqual(len(self.store.task_iterations(task['id'])), 1)
        self.assertEqual(self.store.task_get(task['id'])['status'], 'open')
        callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertEqual(len(callbacks), 1)
        self.assertIn('No decision is needed', callbacks[0]['text'])

    async def test_time_trigger_wakes_coordinator_once(self):
        task = self.job()
        wait = self.wait(task, kind='time', ask='Run the planned check', at='1970-01-01T00:33:20+00:00')
        with patch('coordinator.store.time.time', return_value=2000):
            await self.service.waits_once()
            await self.service.waits_once()
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers').fetchone()[0], 0)
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
        origin, = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertIn('Run the planned check', origin['text'])
        self.assertIn('Decide the next step.', origin['text'])
        self.assertEqual(len(self.store.task_iterations(task['id'])), 1)

    async def test_close_after_time_trigger_records_the_current_round(self):
        task = self.job()
        self.wait(task, kind='time', at='1970-01-01T00:00:01Z')
        await self.service.waits_once()
        self.call('tasks.update', task=task['id'], status='done', delivered='Check complete', decisions=[], open=[])
        current, = self.store.task_iterations(task['id'])
        self.assertEqual((current['k'], current['outcome'], current['summary']), (0, 'done', 'Check complete'))
        self.assertTrue((self.store.directory / current['record']).is_file())
        self.assertFalse(self.store.db.execute('SELECT 1 FROM task_wait_wakes WHERE task=?', (task['id'],)).fetchone())

    async def test_joined_time_wait_preserves_each_chats_wake_for_the_next_worker(self):
        other = self.other_topic()
        jobs = [self.job(), self.job(topic=other)]
        waits = [self.wait(job, kind='time', key='check-together', at='1970-01-01T00:00:01Z',
                           context_topic=job['topic']) for job in jobs]
        self.assertEqual(waits[0]['id'], waits[1]['id'])
        await self.service.waits_once()
        callbacks = {row['topic']: row['id'] for row in self.store.messages_pending() if row['kind'] == 'callback'}
        self.assertEqual(set(callbacks), {TOPIC, other})
        for job in jobs:
            self.assertEqual(self.store.task_get(job['id'])['iteration'], 0)
            self.call('workers.spawn', task=job['id'], provider='codex', prompt='Continue',
                      context_topic=job['topic'], kind='general', message=owner_request(self.store, job['id']))
            current = self.store.task_iterations(job['id'])[-1]
            self.assertEqual((current['k'], current['wait'], current['origin']),
                             (1, waits[0]['id'], callbacks[job['topic']]))

    async def test_legacy_worker_insert_also_opens_the_deferred_round(self):
        task = self.job()
        wait = self.wait(task, kind='time', at='1970-01-01T00:00:01Z')
        await self.service.waits_once()
        self.assertEqual(self.store.task_get(task['id'])['iteration'], 0)
        now = time.time()
        with self.store.transaction():
            worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated,iteration)
                SELECT id,topic,'codex','Continue',?,?,iteration FROM tasks WHERE id=?''',
                                           (now, now, task['id'])).lastrowid
        row = self.store.db.execute('SELECT iteration FROM workers WHERE id=?', (worker,)).fetchone()
        self.assertEqual(row['iteration'], 1)
        current = self.store.task_iterations(task['id'])[-1]
        self.assertEqual((current['k'], current['wait'], current['closed']), (1, wait['id'], None))

    async def test_coordinator_starts_dev_worker_after_time_wait(self):
        project = self.root / 'project'
        project.mkdir()
        for args in (('init', '-q'), ('config', 'user.name', 'Test'), ('config', 'user.email', 'test@example.invalid')):
            subprocess.run(('git', '-C', str(project), *args), check=True)
        (project / 'file').write_text('base')
        subprocess.run(('git', '-C', str(project), 'add', 'file'), check=True)
        subprocess.run(('git', '-C', str(project), 'commit', '-qm', 'base'), check=True)
        self.store.db.execute('UPDATE topics SET cwd=? WHERE id=?', (str(project), TOPIC))
        task = self.store.task_create(TOPIC, 'Dev', origin=self.origin['id'])
        wait = self.wait(task, kind='time', at='1970-01-01T00:00:01Z')
        await self.service.waits_once()
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
        message = int(self.store.wait_get(wait['id'])['fired_by'])
        spawned = self.call('workers.spawn', task=task['id'], prompt='Build it', work='dev', message=message,
                            kind='general')
        worker = self.service.workers.get(spawned.data['worker'])
        self.assertTrue(json.loads(worker['workspace'])['pending_worktree'])
        self.service.workers.runner.run = AsyncMock(return_value=RunResult(
            '00000000-0000-4000-8000-000000000001', text='done', success=True))
        done = await self.service.workers.run(worker, self.store.topic(TOPIC))
        await asyncio.gather(*self.service.workers.storage.tasks.values())
        self.assertTrue(json.loads(done['result'])['success'])
        self.assertEqual(done['cwd'], self.store.task_get(task['id'])['worktree'])
        self.assertTrue(Path(done['cwd']).is_dir())
        self.assertEqual(self.service.workers.runner.run.call_args.args[2], Path(done['cwd']))

    async def test_owner_list_filters_time_waits(self):
        owner = self.wait(self.job())
        timer = self.wait(self.job('Timer'), kind='time', ask='Later', at='1970-01-01T00:33:20+00:00')
        listed = self.call('pending.list', owner=True)
        self.assertEqual([row['id'] for row in listed.data['waits']], [owner['id']])
        all_waits = self.call('pending.list')
        self.assertEqual(sorted(row['id'] for row in all_waits.data['waits']), sorted([owner['id'], timer['id']]))

    async def test_home_waiting_message_is_updated_in_place(self):
        task = self.job()
        wait = self.wait(task)
        for unused in range(20):
            if not await self.service.deliver_once():
                break
        home = [dict(row) for row in self.store.db.execute(
            "SELECT * FROM outbox WHERE topic=? AND text LIKE 'Waiting on you%'", (TOPIC,))]
        self.assertEqual(len(home), 1)
        self.assertEqual((home[0]['delivered'], home[0]['text']),
                         (1, 'Waiting on you\nTorii · Build: Pick A or B'))
        replacement = self.wait(task, ask='Pick C or D')
        edits = [dict(row) for row in self.store.db.execute('SELECT * FROM outbox WHERE edit_message=?',
                                                         (home[0]['telegram_message'],))]
        self.assertEqual([(row['topic'], row['text']) for row in edits],
                         [(TOPIC, 'Waiting on you\nTorii · Build: Pick C or D')])
        answer = owner_answer(self.store, replacement, 'C', telegram_message=912)
        self.call('pending.fire', wait=replacement['id'], message=answer['id'])
        self.store.refresh_owner_waiting()
        edits = [dict(row) for row in self.store.db.execute('SELECT * FROM outbox WHERE edit_message=?',
                                                         (home[0]['telegram_message'],))]
        self.assertEqual([(row['topic'], row['text']) for row in edits], [(TOPIC, 'Nothing is waiting on you.')])

    async def test_home_waiting_command_lists_all_chats_and_other_chats_list_their_own(self):
        home = self.wait(self.job())
        other_topic = self.other_topic()
        other = self.wait(self.job('Other job', other_topic), ask='Choose the other job')
        listed = self.call('pending.list', owner=True, context_topic=other_topic)
        self.assertEqual([row['id'] for row in listed.data['waits']], [home['id'], other['id']])
        scoped = self.call('pending.list', owner=True, topic=other_topic)
        self.assertEqual([row['id'] for row in scoped.data['waits']], [other['id']])
        self.assertEqual(self.store.accept(owner_update(913, '/waiting')), 'control')
        all_text = self.store.db.execute('SELECT text FROM outbox WHERE reply_to=913').fetchone()[0]
        self.assertEqual(all_text, 'Waiting on you\nTorii · Build: Pick A or B\n'
                         'Other · Other job: Choose the other job')
        update = owner_update(914, '/waiting')
        update['message']['message_thread_id'] = 9
        self.assertEqual(self.store.accept(update), 'control')
        other_text = self.store.db.execute('SELECT text FROM outbox WHERE reply_to=914').fetchone()[0]
        self.assertEqual(other_text, 'Waiting on you\nOther · Other job: Choose the other job')

    async def test_time_watch_does_not_reopen_done_job(self):
        task = self.job()
        self.call('tasks.update', task=task['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
        previous = self.store.task_iterations(task['id'])[0]
        wait = self.wait(task, kind='time', ask='Check the delivered result',
                         at='1970-01-01T00:33:20+00:00', watch=True)
        self.assertEqual((self.store.task_get(task['id'])['status'], wait['jobs'][0]['blocking']), ('done', 0))
        with patch('coordinator.store.time.time', return_value=2000):
            await self.service.waits_once()
        self.assertEqual((self.store.task_get(task['id'])['status'], self.store.task_get(task['id'])['iteration']),
                         ('done', 0))
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
        self.assertEqual(self.store.task_iterations(task['id'])[0], previous)

    async def test_invalid_waits_and_unrelated_fire_messages_are_refused_without_mutation(self):
        task = self.job()
        wait = self.wait(task)
        invalid = [
            {'kind': 'signal', 'ask': 'P4 trigger'},
            {'kind': 'owner', 'ask': 'Wrong fields', 'at': '1970-01-01T00:33:20+00:00'},
            {'kind': 'time', 'ask': 'Missing timezone', 'at': '2026-10-20T12:00:00'},
            {'kind': 'job', 'ask': 'Self dependency', 'job': task['id']},
        ]
        for params in invalid:
            with self.subTest(params=params):
                result = control_api.call(self.store, 'tasks.wait', dict(params, task=task['id']), topic=TOPIC)
                self.assertFalse(result.ok, result.text)
                self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        unrelated = self.store.message_save(self.other_topic(), 'owner', 'Answer for a different chat')
        result = control_api.call(self.store, 'pending.fire', {'wait': wait['id'], 'message': unrelated['id']}, topic=TOPIC)
        self.assertFalse(result.ok, result.text)
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.assertEqual(len(self.store.waits_list()), 1)
        self.assertEqual(len(self.store.task_iterations(task['id'])), 1)

    async def test_wait_operations_are_available_through_mcp(self):
        task = self.job()
        result = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'tasks_wait', 'arguments': {'task': task['id'], 'kind': 'owner', 'ask': 'Pick A or B'}}}, topic=TOPIC)
        self.assertFalse(result.get('isError', False), result)
        wait = self.store.wait_get(json.loads(result['content'][0]['text'].splitlines()[-1])['id'])
        self.assertEqual((wait['kind'], wait['state']), ('owner', 'armed'))
        other = self.wait(self.job('Other job', self.other_topic()))
        listed = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'pending_list', 'arguments': {'owner': True}}}, topic=TOPIC)
        self.assertFalse(listed.get('isError', False), listed)
        self.assertEqual([row['id'] for row in json.loads(listed['content'][0]['text'].splitlines()[-1])['waits']],
                         [wait['id'], other['id']])
        scoped = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'pending_list', 'arguments': {'owner': True, 'topic': TOPIC}}}, topic=TOPIC)
        self.assertFalse(scoped.get('isError', False), scoped)
        self.assertEqual([row['id'] for row in json.loads(scoped['content'][0]['text'].splitlines()[-1])['waits']],
                         [wait['id']])

    def events(self):
        return [dict(row) for row in self.store.db.execute("SELECT * FROM messages WHERE kind='event' ORDER BY id")]

    async def test_firing_owner_wait_posts_lost_timer_notice_for_cancelled_future_time_wait(self):
        with self.store.db:
            self.store.put('coordinator_home_topic', None)
            self.store.put('event_notes', True)
        task = self.job()
        owner_wait = self.wait(task, ask='Approve next step')
        long_ask = 'Check Gmail for a PrintPot reply and spawn one follow-up call ' + 'x' * 200
        timer = self.wait(task, kind='time', ask=long_ask, at='2999-01-01T00:05:00Z')
        self.store.wait_fire(owner_wait['id'])
        self.assertEqual(self.store.wait_get(timer['id'])['state'], 'cancelled')
        events = self.events()
        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual((event['topic'], event['kind'], event['from_name']), (TOPIC, 'event', 'Torii'))
        self.assertIn('Job %d reopened.' % task['number'], event['text'])
        self.assertIn('1 timer that was still due', event['text'])
        self.assertIn('wait %d, 2999-01-01T00:05:00+00:00:' % timer['id'], event['text'])
        self.assertIn(long_ask[:199] + '…', event['text'])
        self.assertNotIn(long_ask[:200], event['text'])
        self.assertIn('Re-arm it on its own job if it is still needed.', event['text'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)

    async def test_reopening_round_with_future_time_wait_posts_one_notice(self):
        with self.store.db:
            self.store.put('event_notes', True)
        task = self.job()
        timer = self.wait(task, kind='time', ask='Follow up with vendor', at='2999-01-02T09:05:00Z')
        message = self.store.message_save(TOPIC, 'owner', 'Start next round now', telegram_message=930)
        self.store.wait_open_round(task['id'], message['id'], opened_by='owner')
        self.assertEqual(self.store.wait_get(timer['id'])['state'], 'cancelled')
        events = self.events()
        self.assertEqual(len(events), 1)
        self.assertEqual((events[0]['topic'], events[0]['from_name']), (TOPIC, 'Torii'))
        self.assertIn('wait %d, 2999-01-02T09:05:00+00:00: "Follow up with vendor"' % timer['id'], events[0]['text'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)

    async def test_more_than_five_cancelled_future_timers_cap_at_five_with_overflow_line(self):
        task = self.job()
        timers = [self.wait(task, kind='time', ask='Timer %d' % index,
                            at='2999-01-0%dT00:00:00Z' % (index + 1)) for index in range(7)]
        message = self.store.message_save(TOPIC, 'owner', 'Reopen now', telegram_message=931)
        self.store.wait_open_round(task['id'], message['id'], opened_by='owner')
        self.assertTrue(all(self.store.wait_get(item['id'])['state'] == 'cancelled' for item in timers))
        events = self.events()
        self.assertEqual(len(events), 1)
        text = events[0]['text']
        self.assertIn('7 timers that were still due', text)
        for index in range(5):
            self.assertIn('wait %d, 2999-01-0%dT00:00:00+00:00: "Timer %d"' % (
                timers[index]['id'], index + 1, index), text)
        for index in (5, 6):
            self.assertNotIn('wait %d,' % timers[index]['id'], text)
        self.assertIn('and 2 more: pending.list', text)

    async def test_no_lost_timer_notice_for_non_time_past_due_closed_shared_or_closing_topic(self):
        non_time_job = self.job('Non-time only')
        owner_wait = self.wait(non_time_job, ask='Answer me')
        signal_wait = self.wait(non_time_job, kind='signal', ask='Wait signal', signal='sibling.ready')
        self.store.wait_fire(owner_wait['id'])
        self.assertEqual(self.store.wait_get(signal_wait['id'])['state'], 'cancelled')
        self.assertEqual(self.events(), [])

        for due_at, now in (('1970-01-01T00:33:20+00:00', 2001), ('1970-01-01T00:33:20+00:00', 2000)):
            with self.subTest(due_at=due_at, now=now):
                past_job = self.job('Past due %d' % now)
                past_timer = self.wait(past_job, kind='time', ask='Already due', at=due_at)
                message = self.store.message_save(TOPIC, 'owner', 'Reopen %d' % now)
                with patch('coordinator.waits.time.time', return_value=now):
                    self.store.wait_open_round(past_job['id'], message['id'], opened_by='owner')
                self.assertEqual(self.store.wait_get(past_timer['id'])['state'], 'cancelled')
                self.assertEqual(self.events(), [])

        for status in ('done', 'dropped'):
            with self.subTest(close_status=status):
                closing_job = self.job('Close ' + status)
                timer = self.wait(closing_job, kind='time', ask='Future on close', at='2999-01-01T00:00:00Z')
                self.call('tasks.update', task=closing_job['id'], status=status,
                          delivered='Closed in test.', decisions='none', open='none')
                self.assertEqual(self.store.wait_get(timer['id'])['state'], 'cancelled')
                self.assertEqual(self.events(), [])

        first = self.job('Shared first')
        second = self.job('Shared second')
        shared_timer = self.wait(first, kind='time', key='shared-future-timer', ask='Shared check',
                                 at='2999-01-01T00:00:00Z')
        self.wait(second, kind='time', key='shared-future-timer', ask='Shared check',
                  at='2999-01-01T00:00:00Z')
        message = self.store.message_save(TOPIC, 'owner', 'Reopen first only')
        self.store.wait_open_round(first['id'], message['id'], opened_by='owner')
        reloaded = self.store.wait_get(shared_timer['id'])
        self.assertEqual(reloaded['state'], 'armed')
        self.assertEqual([link['task'] for link in reloaded['jobs']], [second['id']])
        self.assertEqual(self.events(), [])

        closing_topic = self.other_topic()
        closing_topic_job = self.job('Closing topic job', topic=closing_topic)
        closing_timer = self.wait(closing_topic_job, kind='time', ask='Still due in closing chat',
                                  at='2999-01-01T00:00:00Z', context_topic=closing_topic)
        with self.store.db:
            self.store.put('topic_lifecycle:' + closing_topic, {'state': 'closing'})
        closing_message = self.store.message_save(closing_topic, 'owner', 'Reopen while closing')
        self.store.wait_open_round(closing_topic_job['id'], closing_message['id'], opened_by='owner')
        self.assertEqual(self.store.wait_get(closing_timer['id'])['state'], 'cancelled')
        self.assertEqual(self.events(), [])

    async def test_recurring_time_wait_rearms_aligned_to_anchor_and_preserves_series(self):
        from coordinator import waits as waits_mod
        anchor = '1970-01-01T01:00:00+00:00'
        first = self.wait(topic=TOPIC, kind='time', ask='Daily audit', at=anchor, every='1d')
        self.assertEqual(first['detail'], {'at': anchor, 'every': 86400, 'anchor': anchor, 'series': first['id']})
        self.assertEqual(first['next_check'], 3600.0)
        self.assertIn(':every:86400:' + anchor + ':', first['key'])
        self.assertEqual(waits_mod._wait_status(self.store, first), 'Torii: Waiting.')

        with patch('coordinator.store.time.time', return_value=3605):
            await self.service.waits_once()
            await self.service.waits_once()
        fired_first = self.store.wait_get(first['id'])
        self.assertEqual((fired_first['state'], fired_first['outcome']), ('fired', 'due'))
        armed = self.store.waits_list(TOPIC)
        self.assertEqual(len(armed), 1)
        second = armed[0]
        self.assertNotEqual(second['id'], first['id'])
        self.assertEqual((second['kind'], second['key'], second['topic'], second['ask'], second['source_worker']),
                         ('time', first['key'], TOPIC, 'Daily audit', None))
        self.assertEqual(second['detail'], {
            'at': '1970-01-02T01:00:00+00:00', 'every': 86400, 'anchor': anchor, 'series': first['id']})
        self.assertEqual(second['next_check'], 3600.0 + 86400.0)
        callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertEqual(len(callbacks), 1)
        self.assertEqual(callbacks[0]['text'], 'The scheduled time arrived. Daily audit')

        with patch('coordinator.store.time.time', return_value=3600 + 86400 + 42):
            await self.service.waits_once()
        self.assertEqual(self.store.wait_get(second['id'])['state'], 'fired')
        third, = self.store.waits_list(TOPIC)
        self.assertEqual(third['detail'], {
            'at': '1970-01-03T01:00:00+00:00', 'every': 86400, 'anchor': anchor, 'series': first['id']})
        self.assertEqual(third['next_check'], 3600.0 + 2 * 86400.0)
        self.assertEqual(third['key'], first['key'])
        callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertEqual(len(callbacks), 2)

    async def test_recurring_time_wait_skips_missed_periods_after_downtime(self):
        anchor = '1970-01-01T00:05:00+00:00'
        for offset, expected_step in ((0, 4), (120, 4)):
            with self.subTest(offset=offset):
                wait = self.wait(topic=TOPIC, kind='time', ask='Downtime check %d' % offset,
                                 at=anchor, every='1d')
                now = 300 + 3 * 86400 + offset
                with patch('coordinator.store.time.time', return_value=now):
                    await self.service.waits_once()
                    await self.service.waits_once()
                self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
                armed = [item for item in self.store.waits_list(TOPIC) if item['key'] == wait['key']]
                self.assertEqual(len(armed), 1)
                expected_ts = 300.0 + expected_step * 86400.0
                self.assertGreater(armed[0]['next_check'], now)
                self.assertEqual(armed[0]['next_check'], expected_ts)
                self.assertEqual(armed[0]['detail']['at'], '1970-01-05T00:05:00+00:00')
                self.assertEqual(armed[0]['detail']['anchor'], anchor)
                self.assertEqual(armed[0]['detail']['series'], wait['id'])
                self.call('pending.cancel', wait=armed[0]['id'], reason='Cleanup subtest')

    async def test_recurring_time_wait_repeat_is_idempotent_and_rejects_mismatched_key(self):
        anchor = '1970-01-01T01:00:00+00:00'
        first = self.wait(topic=TOPIC, kind='time', ask='Hourly pulse', at=anchor, every='1h')
        again = self.wait(topic=TOPIC, kind='time', ask='Hourly pulse', at=anchor, every='3600')
        self.assertEqual(again['id'], first['id'])
        self.assertEqual(len(self.store.waits_list(TOPIC)), 1)

        with patch('coordinator.store.time.time', return_value=3600):
            await self.service.waits_once()
        second, = self.store.waits_list(TOPIC)
        self.assertNotEqual(second['id'], first['id'])
        repeated_after_fire = self.wait(topic=TOPIC, kind='time', ask='Hourly pulse', at=anchor, every='1h')
        self.assertEqual(repeated_after_fire['id'], second['id'])
        self.assertEqual(len(self.store.waits_list(TOPIC)), 1)

        keyed = self.wait(topic=TOPIC, kind='time', ask='Keyed pulse', key='series:pulse', at=anchor, every='1h')
        self.assertEqual(self.wait(topic=TOPIC, kind='time', ask='Keyed pulse', key='series:pulse',
                                   at=anchor, every='1h')['id'], keyed['id'])
        for bad in (
            {'at': anchor, 'every': '2h'},
            {'at': '1970-01-01T02:00:00+00:00', 'every': '1h'},
            {'at': anchor},
        ):
            with self.subTest(bad=bad):
                refused = control_api.call(self.store, 'tasks.wait', dict(
                    topic=TOPIC, kind='time', ask='Keyed pulse', key='series:pulse', **bad), topic=TOPIC)
                self.assertFalse(refused.ok, refused.text)
                self.assertIn('different trigger', refused.text)

    async def test_recurring_time_wait_ends_on_cancel_and_closing_chat(self):
        anchor = '1970-01-01T01:00:00+00:00'
        series = self.wait(topic=TOPIC, kind='time', ask='Cancelable check', at=anchor, every='5m')
        with patch('coordinator.store.time.time', return_value=3600):
            await self.service.waits_once()
        second, = self.store.waits_list(TOPIC)
        self.call('pending.cancel', wait=second['id'], reason='Series no longer needed')
        self.assertEqual(self.store.wait_get(second['id'])['state'], 'cancelled')
        self.assertEqual(self.store.waits_list(TOPIC), [])
        with patch('coordinator.store.time.time', return_value=7200):
            await self.service.waits_once()
        self.assertEqual(self.store.waits_list(TOPIC), [])

        closing = self.other_topic()
        closing_wait = self.wait(topic=closing, kind='time', ask='Closing chat timer',
                                 at=anchor, every='1h', context_topic=closing)
        request = self.store.service_request('topic.close', {'topic': closing})
        row = dict(self.store.db.execute('SELECT * FROM service_requests WHERE id=?', (request,)).fetchone())
        await topics._close(SimpleNamespace(store=self.store), row, {'topic': closing}, {'phase': 'stopped'})
        self.assertEqual(self.store.wait_get(closing_wait['id'])['state'], 'cancelled')
        self.assertEqual(self.store.waits_list(closing), [])

        lifecycle_topic = '-10042:12'
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  (lifecycle_topic, -10042, 12, 'Lifecycle', str(self.root)))
        lifecycle_wait = self.wait(topic=lifecycle_topic, kind='time', ask='Lifecycle check',
                                   at=anchor, every='1h', context_topic=lifecycle_topic)
        with self.store.db:
            self.store.put('topic_lifecycle:' + lifecycle_topic, {'state': 'closing'})
        with patch('coordinator.store.time.time', return_value=3600):
            self.store.wait_fire(lifecycle_wait['id'])
        self.assertEqual(self.store.wait_get(lifecycle_wait['id'])['state'], 'fired')
        self.assertEqual(self.store.waits_list(lifecycle_topic), [])

    async def test_recurring_time_wait_refuses_invalid_inputs_task_and_non_time_kinds(self):
        task = self.job()
        anchor = '2030-01-01T00:00:00Z'
        with_task = control_api.call(self.store, 'tasks.wait', {
            'task': task['id'], 'kind': 'time', 'ask': 'Job repeat', 'at': anchor, 'every': '1d'}, topic=TOPIC)
        self.assertFalse(with_task.ok, with_task.text)
        self.assertEqual(with_task.text, 'A recurring wait is chat-level: give topic, not task.')

        for bad_every in ('4m', '299s', '299', '31d', '721h', '2592001', '0m', '-5m', '1w', '1.5h', 'daily', ''):
            with self.subTest(every=bad_every):
                result = control_api.call(self.store, 'tasks.wait', {
                    'topic': TOPIC, 'kind': 'time', 'ask': 'Bad period', 'at': anchor, 'every': bad_every}, topic=TOPIC)
                self.assertFalse(result.ok, result.text)

        non_time = [
            {'kind': 'owner', 'ask': 'Owner repeat'},
            {'kind': 'job', 'ask': 'Job repeat', 'job': task['id']},
            {'kind': 'pr', 'ask': 'PR repeat', 'pr': 'https://github.com/example/repo/pull/1'},
            {'kind': 'torii_update', 'ask': 'Update repeat', 'commit': 'a' * 40},
            {'kind': 'signal', 'ask': 'Signal repeat', 'signal': 'build.ready'},
        ]
        for params in non_time:
            with self.subTest(kind=params['kind']):
                result = control_api.call(self.store, 'tasks.wait', dict(params, topic=TOPIC, every='1h'), topic=TOPIC)
                self.assertFalse(result.ok, result.text)
                self.assertIn('Unexpected fields', result.text)

        self.assertEqual(self.store.waits_list(), [])

    async def test_recurring_time_wait_survives_store_and_service_restart(self):
        anchor = '1970-01-01T00:33:20+00:00'
        first = self.wait(topic=TOPIC, kind='time', ask='Periodic check', at=anchor, every='1h')
        with patch('coordinator.store.time.time', return_value=1999):
            await self.service.waits_once()
        self.assertEqual(self.store.wait_get(first['id'])['state'], 'armed')

        self.store.close()
        self.store = Store(self.root / 'state')
        self.service = Service(self.store, self.telegram, self.runner, self.root,
                               session_factory=self.service.session_factory)
        with patch('coordinator.store.time.time', return_value=2000):
            await self.service.waits_once()
            await self.service.waits_once()
        self.assertEqual((self.store.wait_get(first['id'])['state'], self.store.wait_get(first['id'])['outcome']),
                         ('fired', 'due'))
        second, = self.store.waits_list(TOPIC)
        self.assertEqual((second['detail']['series'], second['next_check']), (first['id'], 5600.0))

        self.store.close()
        self.store = Store(self.root / 'state')
        self.service = Service(self.store, self.telegram, self.runner, self.root,
                               session_factory=self.service.session_factory)
        with patch('coordinator.store.time.time', return_value=5600):
            await self.service.waits_once()
        self.assertEqual(self.store.wait_get(second['id'])['state'], 'fired')
        third, = self.store.waits_list(TOPIC)
        self.assertEqual((third['detail']['series'], third['next_check']), (first['id'], 9200.0))

    async def test_pending_list_and_pending_text_display_repeat_period_and_next_time(self):
        from coordinator.waits import pending_data, pending_text
        at = '2026-12-22T00:05:00+00:00'
        self.wait(topic=TOPIC, kind='time', ask='Daily audit', at=at, every='1d')
        self.wait(topic=TOPIC, kind='time', ask='Five min check', at=at, every='5m')
        self.wait(topic=TOPIC, kind='time', ask='Ninety min check', at=at, every='90m')
        self.wait(topic=TOPIC, kind='time', ask='Hourly check', at=at, every='1h')
        self.wait(topic=TOPIC, kind='time', ask='Odd check', at=at, every='305s')
        self.wait(topic=TOPIC, kind='time', ask='One shot', at=at)

        listed = self.call('pending.list', topic=TOPIC)
        lines = listed.text.splitlines()
        self.assertIn('Torii: Waiting. Daily audit Repeats every 1d, next %s.' % at, lines)
        self.assertIn('Torii: Waiting. Five min check Repeats every 5m, next %s.' % at, lines)
        self.assertIn('Torii: Waiting. Ninety min check Repeats every 90m, next %s.' % at, lines)
        self.assertIn('Torii: Waiting. Hourly check Repeats every 1h, next %s.' % at, lines)
        self.assertIn('Torii: Waiting. Odd check Repeats every 305s, next %s.' % at, lines)
        self.assertIn('Torii: Waiting. One shot', lines)

        rendered = pending_text(self.store, pending_data(self.store, topic=TOPIC, owner=False))
        self.assertIn('Torii: Daily audit Repeats every 1d, next %s.' % at, rendered.splitlines())
        self.assertIn('Torii: One shot', rendered.splitlines())

    async def test_failed_rearm_rolls_back_recurring_fire(self):
        first = self.wait(topic=TOPIC, kind='time', ask='Atomic repeat',
                          at='1970-01-01T01:00:00+00:00', every='1h')
        with self.store.db:
            self.store.db.execute('''CREATE TRIGGER fail_rearm BEFORE INSERT ON waits
                BEGIN SELECT RAISE(ABORT,'rearm failed'); END''')
        try:
            with self.assertRaisesRegex(sqlite3.IntegrityError, 'rearm failed'):
                with patch('coordinator.store.time.time', return_value=3600):
                    self.store.wait_fire(first['id'])
        finally:
            with self.store.db:
                self.store.db.execute('DROP TRIGGER fail_rearm')
        self.assertEqual(self.store.wait_get(first['id'])['state'], 'armed')
        self.assertEqual([row for row in self.store.messages_pending() if row['kind'] == 'callback'], [])


class IdleReminderTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    def add_topic(self, thread, enabled=True):
        topic = '-10042:%d' % thread
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,?)',
                                  (topic, -10042, thread, 'Project %d' % thread, str(self.root), enabled))
        return topic

    def events(self):
        return self.store.db.execute("SELECT * FROM messages WHERE kind='event' ORDER BY id").fetchall()

    def spawn(self, task, prompt='Next round'):
        result = control_api.call(self.store, 'workers.spawn',
                                  {'task': task['id'], 'provider': 'codex', 'prompt': prompt,
                                   'kind': 'general', 'message': owner_request(self.store, task['id'])}, topic=task['topic'])
        self.assertTrue(result.ok, result.text)
        return result.data['worker']

    def finish(self, worker, text):
        self.store.worker_complete(worker, {'success': True, 'text': text})

    async def test_one_event_per_chat_lists_idle_jobs_and_reaches_the_coordinator(self):
        other = self.add_topic(9)
        now = int(time.time())
        with patch('time.time', return_value=now - 7201):
            closed = self.store.task_create(TOPIC, 'Finished work')
            self.store.task_update(closed['id'], status='done', summary='Shipped', open=['Check the follow-up'])
        with patch('time.time', return_value=now - 1860):
            first = self.store.task_create(TOPIC, 'First idle job')
            self.finish(self.spawn(first, 'First try'), 'RESULT: done')
            self.finish(self.spawn(first, 'Second try'), 'Details on the first line.\n**RESULT: partial needs a proof**')
            second = self.store.task_create(TOPIC, 'Second idle job')
            third = self.store.task_create(other, 'Other chat job')
        with patch('time.time', return_value=now - 1799):
            self.store.task_create(TOPIC, 'Still within 30 minutes')
        with patch('time.time', return_value=now):
            await self.service.waits_once()
        events = {row['topic']: row['text'] for row in self.events()}
        self.assertEqual(len(self.events()), 2)
        self.assertEqual(set(events), {TOPIC, other})
        text = events[TOPIC]
        self.assertIn('Start the next round, arm a wait, or close the job.', text)
        self.assertIn('Arm a wait for each job that is parked on purpose.', text)
        self.assertIn('Job %d · First idle job · idle 31 min · RESULT: partial needs a proof' % first['number'], text)
        self.assertIn('Job %d · Second idle job · idle 31 min · No worker result' % second['number'], text)
        self.assertNotIn('Check the follow-up', text)
        self.assertNotIn('Details on the first line.', text)
        self.assertNotIn('Still within 30 minutes', text)
        self.assertNotIn('Other chat job', text)
        self.assertIn('Job %d · Other chat job' % third['number'], events[other])
        await self.drain_feed()
        for topic, expected in events.items():
            received = [plain(text) for _, text in self.service.sessions[topic].sent if 'kind=event' in text]
            self.assertEqual(len(received), 1)
            self.assertIn(expected, received[0])
        self.assertEqual(self.telegram.sent, [])

    async def test_event_lists_overflow_jobs_on_the_next_pass(self):
        now = int(time.time())
        with patch('time.time', return_value=now - 7201):
            for n in range(22):
                self.store.task_create(TOPIC, 'Idle job %d' % n)
        with patch('time.time', return_value=now):
            await self.service.waits_once()
        event, = self.events()
        lines = event['text'].splitlines()
        self.assertEqual([line.split(' · ')[1] for line in lines if line.startswith('Job ')],
                         ['Idle job %d' % n for n in range(20)])
        self.assertEqual(lines[-1], 'and 2 more: tasks.list')
        with patch('time.time', return_value=now + 60):
            await self.service.waits_once()
        self.assertEqual(len(self.events()), 2, 'The two overflow jobs need a second event.')
        lines = self.events()[-1]['text'].splitlines()
        self.assertEqual([line.split(' · ')[1] for line in lines if line.startswith('Job ')],
                         ['Idle job 20', 'Idle job 21'])
        self.assertNotIn('and ', lines[-1])
        with patch('time.time', return_value=now + 120):
            await self.service.waits_once()
        self.assertEqual(len(self.events()), 2)

    async def test_reopened_job_after_idle_nudge_is_reminded_again(self):
        now = int(time.time())
        with patch('time.time', return_value=now - 7200):
            job = self.store.task_create(TOPIC, 'Reopen me')
        with patch('time.time', return_value=now - 5400):
            await self.service.waits_once()
        self.assertEqual(len(self.events()), 1)
        with patch('time.time', return_value=now - 5000):
            self.store.task_update(job['id'], status='done', summary='Done')
            self.store.task_update(job['id'], status='open')
        with patch('time.time', return_value=now):
            await self.service.waits_once()
        self.assertEqual(len(self.events()), 2, 'reopened round got no reminder')
        self.assertIn('Job %d.1 · Reopen me' % job['number'], self.events()[-1]['text'])

    async def test_legacy_report_nudge_bit_does_not_suppress_reopened_job(self):
        now = int(time.time())
        with patch('time.time', return_value=now - 7200):
            job = self.store.task_create(TOPIC, 'Old report nudge')
            self.store.task_update(job['id'], status='done', summary='Done')
        with self.store.db:
            self.store.db.execute('UPDATE task_iterations SET nudged=nudged|4 WHERE task=?', (job['id'],))
        with patch('time.time', return_value=now - 3600):
            self.store.task_update(job['id'], status='open')
        with patch('time.time', return_value=now):
            await self.service.waits_once()
        self.assertEqual(len(self.events()), 1, 'legacy REPORT_NUDGE=4 blocked the reminder')
        self.assertIn('Job %d.1 · Old report nudge' % job['number'], self.events()[0]['text'])

    async def test_active_workers_waits_blockers_and_inactive_chats_are_excluded(self):
        other = self.add_topic(9)
        disabled = self.add_topic(10, enabled=False)
        closed = self.add_topic(11)
        now = int(time.time())
        with patch('time.time', return_value=now - 7500):
            running = self.store.task_create(TOPIC, 'Running')
            queued = self.store.task_create(TOPIC, 'Queued')
            worker = self.spawn(running)
            self.spawn(queued)
            with self.store.db:
                self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (worker,))
            target = self.store.task_create(other, 'Wait target')
            self.spawn(target)
            armed = self.store.task_create(TOPIC, 'Open with a non-blocking wait')
            self.store.task_wait(TOPIC, 'job', 'Wait for other chat', task=armed['id'], job=target['id'])
            self.assertEqual(self.store.task_get(armed['id'])['status'], 'open')
            waiting = self.store.task_create(TOPIC, 'Waiting')
            self.store.task_wait(TOPIC, 'signal', 'Wait for signal', task=waiting['id'], signal='idle-test')
            self.store.task_create(TOPIC, 'Blocked', blocked_by=(running['id'],))
            for topic in (disabled, closed):
                self.store.task_create(topic, 'In an inactive chat')
                job = self.store.task_create(topic, 'Close with an item')
                self.store.task_update(job['id'], status='done', summary='Done', open=['Ignore this item'])
            with self.store.db:
                self.store.put('topic_lifecycle:' + closed, {'state': 'closed'})
        with patch('time.time', return_value=now):
            await self.service.waits_once()
        self.assertEqual(self.events(), [])

    async def test_worker_and_wait_between_sweeps_both_start_new_idle_episodes(self):
        now = int(time.time())
        with patch('time.time', return_value=now - 1800):
            job = self.store.task_create(TOPIC, 'Continue after activity')
        with self.store.db:
            self.store.db.execute('UPDATE task_iterations SET nudged=1 WHERE task=?', (job['id'],))
        with patch('time.time', return_value=now):
            await self.service.waits_once()
            self.assertEqual(len(self.events()), 1)
        with patch('time.time', return_value=now + 1800):
            await self.service.waits_once()
            self.assertEqual(len(self.events()), 1)
            self.store.task_note(job['id'], 'Still the same episode')
            await self.service.waits_once()
            self.assertEqual(len(self.events()), 1)
            self.finish(self.spawn(job), 'RESULT: done')
        with patch('time.time', return_value=now + 3599):
            await self.service.waits_once()
            self.assertEqual(len(self.events()), 1)
        with patch('time.time', return_value=now + 3600):
            await self.service.waits_once()
            self.assertEqual(len(self.events()), 2)
            self.assertIn('RESULT: done', self.events()[-1]['text'])
            self.store.task_wait(TOPIC, 'signal', 'Wait for signal', task=job['id'], signal='idle-test')
            self.store.wait_signal('idle-test')
        with patch('time.time', return_value=now + 5399):
            await self.service.waits_once()
            self.assertEqual(len(self.events()), 2)
        with patch('time.time', return_value=now + 5400):
            await self.service.waits_once()
            await self.service.waits_once()
        self.assertEqual(len(self.events()), 3)
        self.assertIn('Job %d · Continue after activity · idle 30 min' % job['number'], self.events()[-1]['text'])

    async def test_old_open_items_remain_available_without_an_event(self):
        now = int(time.time())
        with patch('time.time', return_value=now - 8 * 86400):
            job = self.store.task_create(TOPIC, 'Close with items')
            self.store.task_update(job['id'], status='done', summary='Done',
                                   open=['Unresolved item', 'Dismissed item', 'Promoted item'])
        with patch('time.time', return_value=now):
            await self.service.waits_once()
        self.assertEqual(self.events(), [])
        listed = control_api.call(self.store, 'open.list', {'topic': TOPIC})
        self.assertTrue(listed.ok, listed.text)
        unresolved, dismissed, promoted = listed.data
        result = control_api.call(self.store, 'open.dismiss', {'item': dismissed['id'], 'why': 'Resolved'}, topic=TOPIC)
        self.assertTrue(result.ok, result.text)
        result = control_api.call(self.store, 'tasks.create', {'title': 'Promoted job', 'item': promoted['id']}, topic=TOPIC)
        self.assertTrue(result.ok, result.text)
        self.assertEqual(control_api.call(self.store, 'open.list', {'topic': TOPIC}).data, [unresolved])

    async def test_failed_batch_retries_and_does_not_hold_another_chat(self):
        other = self.add_topic(9)
        now = int(time.time())
        with patch('time.time', return_value=now - 7500):
            job = self.store.task_create(TOPIC, 'Idle job')
            self.store.task_create(other, 'Other idle job')
        with self.store.db:
            self.store.db.execute(f'''CREATE TRIGGER fail_idle_nudge BEFORE UPDATE OF nudged ON task_iterations
                WHEN NEW.task={job['id']} BEGIN SELECT RAISE(ABORT,'Fail this batch'); END''')
        with patch('time.time', return_value=now), self.assertLogs('coordinator.problems', 'WARNING'):
            await self.service.waits_once()
        self.assertEqual([row['topic'] for row in self.events()], [other])
        with self.store.db:
            self.store.db.execute('DROP TRIGGER fail_idle_nudge')
        with patch('time.time', return_value=now + 60):
            await self.service.waits_once()
        self.assertEqual([row['topic'] for row in self.events()], [other, TOPIC])
        text = self.events()[-1]['text']
        self.assertIn('Idle job', text)


if __name__ == '__main__':
    unittest.main()
