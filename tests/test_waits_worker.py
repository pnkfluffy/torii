import time
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_api
from tests.test_service import ServiceTestsSupport, TOPIC
from tests.support import owner_request


class WorkerArmedWaitTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        origin = self.store.message_save(TOPIC, 'owner', 'Build the job', telegram_message=405)
        self.task = self.store.task_create(TOPIC, 'Build', worktree=str(self.root), origin=origin['id'])

    def spawn(self, prompt):
        result = control_api.call(self.store, 'workers.spawn', {'task': self.task['id'], 'provider': 'codex',
                                                                'prompt': prompt,
                                                                    'kind': 'general', 'message': owner_request(self.store, self.task['id'])}, topic=TOPIC)
        self.assertTrue(result.ok, result.text)
        with self.store.db:
            self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (result.data['worker'],))
        return result.data['worker']

    def arm(self, worker, **params):
        params = dict({'task': self.task['id'], 'ask': 'Resume after the dependency'}, **params)
        return control_api.call(self.store, 'tasks.wait', params, topic=TOPIC, source_worker=worker)

    def exit(self, worker):
        self.store.worker_complete(worker, {'success': True, 'text': 'Armed the wait.'})

    def workers(self):
        return [row['id'] for row in self.store.db.execute('SELECT id FROM workers WHERE task=? ORDER BY id',
                                                          (self.task['id'],))]

    async def test_arm_then_exit_wakes_coordinator_once(self):
        worker = self.spawn('Build')
        armed = self.arm(worker, kind='time', at='1970-01-01T00:00:01Z')
        self.assertTrue(armed.ok, armed.text)
        self.assertEqual(self.store.task_get(self.task['id'])['status'], 'waiting')
        self.exit(worker)
        for unused in range(3):
            await self.service.waits_once()
        self.assertEqual(self.store.wait_get(armed.data['id'])['state'], 'fired')
        self.assertEqual(self.store.task_get(self.task['id'])['status'], 'open')
        self.assertEqual(self.workers(), [worker])
        self.assertEqual(len(self.store.task_iterations(self.task['id'])), 1)

    async def test_worker_can_only_arm_waits_on_its_job(self):
        worker = self.spawn('Build')
        other = self.store.task_create(TOPIC, 'Other job')
        for task in (other['id'], None):
            with self.subTest(task=task):
                result = self.arm(worker, task=task, topic=TOPIC, kind='signal', signal='build.ready')
                self.assertFalse(result.ok, result.text)
                self.assertIn('own job', result.text)
        self.assertEqual(self.store.waits_list(), [])
        result = self.arm(worker, kind='signal', signal='build.ready')
        self.assertTrue(result.ok, result.text)
        self.assertEqual(result.data['jobs'][0]['task'], self.task['id'])

    async def test_coordinator_stop_cancels_worker_wait_and_keeps_coordinator_wait(self):
        other = self.store.task_create(TOPIC, 'Other job')
        args = {'task': other['id'], 'kind': 'signal', 'signal': 'build.ready', 'key': 'build',
                'ask': 'Coordinator wait'}
        coordinator = control_api.call(self.store, 'tasks.wait', args, topic=TOPIC)
        self.assertTrue(coordinator.ok, coordinator.text)
        worker = self.spawn('Build')
        armed = self.arm(worker, kind='signal', signal='build.ready', key='build')
        self.assertTrue(armed.ok, armed.text)
        self.assertEqual(self.store.wait_fire(armed.data['id'])['state'], 'armed')
        stopped = control_api.call(self.store, 'workers.stop', {'worker': worker}, source='mcp', topic=TOPIC)
        self.assertTrue(stopped.ok, stopped.text)

        rearm = self.arm(worker, kind='signal', signal='build.later')
        def finish_stop(wid, actor):
            self.assertEqual(actor, 'coordinator')
            self.store.worker_complete(wid, {'success': False, 'failure_code': 'owner_stopped'}, 'interrupted')

        with patch.object(self.service.workers, 'stop', AsyncMock(side_effect=finish_stop)):
            await self.service.controls_once()
        cancelled = self.store.wait_get(armed.data['id'])
        self.assertEqual(cancelled['state'], 'cancelled')
        self.assertIn('stopped', cancelled['reason'])
        self.assertFalse(rearm.ok, rearm.text)
        self.assertEqual(self.store.wait_get(coordinator.data['id'])['state'], 'armed')
        self.store.wait_signal('build.ready')
        with patch('coordinator.waits.time.time', return_value=time.time() + 6):
            await self.service.waits_once()
        self.assertEqual(self.store.wait_get(armed.data['id'])['state'], 'cancelled')
        self.assertEqual(self.store.wait_get(coordinator.data['id'])['state'], 'fired')
        self.assertEqual(self.workers(), [worker])

    async def test_fire_during_exit_wakes_coordinator_once_after_exit(self):
        worker = self.spawn('Build')
        armed = self.arm(worker, kind='signal', signal='build.ready')
        self.assertTrue(armed.ok, armed.text)
        self.assertEqual(self.store.wait_signal('build.ready'), [])
        await self.service.waits_once()
        self.assertEqual(self.store.wait_get(armed.data['id'])['state'], 'armed')
        self.assertEqual((self.store.task_get(self.task['id'])['status'], self.workers()), ('waiting', [worker]))
        self.assertTrue(self.store.db.execute('SELECT 1 FROM wait_pending_fires WHERE wait=?', (armed.data['id'],)).fetchone())
        self.exit(worker)
        with patch('coordinator.waits.time.time', return_value=time.time() + 6):
            for unused in range(3):
                await self.service.waits_once()
        self.assertEqual(self.store.wait_get(armed.data['id'])['state'], 'fired')
        self.assertEqual(self.workers(), [worker])
        self.assertEqual(len(self.store.task_iterations(self.task['id'])), 1)

    @unittest.expectedFailure
    async def test_owner_cancel_during_worker_turn_wakes_job_after_exit(self):
        """A job whose last blocking wait ends without
        firing is woken only after its worker exits. Shortest trace: worker 1 arms a signal wait on its job; the
        owner cancels that wait with pending.cancel while worker 1 still runs; wait_cancel calls
        wait_resume_unblocked, which opens the job and records its wake beside the running worker."""
        worker = self.spawn('Build')
        armed = self.arm(worker, kind='signal', signal='build.ready')
        self.assertTrue(armed.ok, armed.text)
        cancelled = control_api.call(self.store, 'pending.cancel', {'wait': armed.data['id'], 'reason': 'Not needed.'},
                                     topic=TOPIC)
        self.assertTrue(cancelled.ok, cancelled.text)
        self.assertEqual(self.store.task_get(self.task['id'])['status'], 'waiting')
        self.exit(worker)
        await self.service.waits_once()
        self.assertEqual(self.store.task_get(self.task['id'])['status'], 'open')

    async def test_nonblocking_cross_chat_job_wait_does_not_start_second_worker(self):
        other_topic = '-10042:9'
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES (?,?,?,?,?,1)''', (other_topic, -10042, 9, 'Other', str(self.root)))
        target = self.store.task_create(other_topic, 'Dependency', worktree=str(self.root))
        worker = self.spawn('Build')
        armed = self.arm(worker, kind='job', job=target['id'])
        self.assertTrue(armed.ok, armed.text)
        self.assertEqual(self.store.task_get(self.task['id'])['status'], 'open')
        self.store.task_update(target['id'], status='done', note='Finished')
        live = self.store.db.execute('''SELECT id FROM workers WHERE task=?
            AND status IN ('queued','running','waiting_for_secret','waiting_for_quota') ORDER BY id''',
                                     (self.task['id'],))
        self.assertEqual([row['id'] for row in live], [worker])
        self.assertEqual(self.store.wait_get(armed.data['id'])['state'], 'fired')
        self.assertEqual(self.workers(), [worker])
        self.assertEqual(len(self.store.task_iterations(self.task['id'])), 1)

    async def test_second_running_worker_coordinator_and_owner_waits_are_refused(self):
        worker = self.spawn('Build')
        refusals = {'coordinator': self.arm(None, kind='time', at='1970-01-01T00:00:01Z'),
                    'owner': self.arm(worker, kind='owner')}
        self.spawn('Other')
        refusals['second worker'] = self.arm(worker, kind='time', at='1970-01-01T00:00:01Z')
        for name, result in refusals.items():
            with self.subTest(name):
                self.assertFalse(result.ok, result.text)
        self.assertIn('Finish or stop the job worker', refusals['second worker'].text)
        self.assertIn('Owner waits belong to the coordinator', refusals['owner'].text)
        self.assertEqual((self.store.waits_list(), self.store.task_get(self.task['id'])['status']), ([], 'open'))

    async def test_worker_cannot_arm_recurring_time_wait(self):
        worker = self.spawn('Build')
        for params in (
            {'task': self.task['id'], 'kind': 'time', 'at': '2030-01-01T00:00:00Z', 'every': '1h'},
            {'task': None, 'topic': TOPIC, 'kind': 'time', 'at': '2030-01-01T00:00:00Z', 'every': '1d'},
        ):
            with self.subTest(task=params['task']):
                result = self.arm(worker, **params)
                self.assertFalse(result.ok, result.text)
                self.assertIn('recurring waits', result.text)
        self.assertEqual(self.store.waits_list(), [])
        self.assertEqual(self.store.task_get(self.task['id'])['status'], 'open')


if __name__ == '__main__':
    unittest.main()
