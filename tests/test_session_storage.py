"""Native session lifetime follows durable Torii ownership, using fake homes only."""

import asyncio
from contextlib import nullcontext
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_api, session_storage
from coordinator.store import Store
from tests.test_worker_storage import StorageSupport


SID = '00000000-0000-4000-8000-000000000001'
OTHER = '00000000-0000-4000-8000-000000000002'
THIRD = '00000000-0000-4000-8000-000000000003'
OPENCODE = 'ses_' + 'a' * 26


class SimulatedCrash(BaseException):
    """A process crash: not an error the sweep runner catches."""


class SessionStorageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.store = Store(self.root / 'state')
        self.addCleanup(lambda: self.store.close())
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'Test',?,1)",
                              (str(self.root),))
        self.job = self.store.task_create('1:2', 'Research')
        self.store.put('session_delete', True)
        self.home = self.root / 'profile'
        self.trash = self.root / 'trash'
        for fixture in (patch('coordinator.host_os.trash_directory', return_value=self.trash),
                        patch('coordinator.host_os.user_lsof_paths', return_value=[])):
            fixture.start()
            self.addCleanup(fixture.stop)

    def worker(self, provider='claude', status='done', result=True, sid=SID, job=None):
        job = job or self.job
        cursor = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,session,cwd,
            status,result,created,updated,iteration) VALUES (?,'1:2',?,'test',?,?,?, ?,1,1,?)''',
            (job['id'], provider, sid, str(self.root), status,
             json.dumps({'success': True, 'session_id': sid}) if result else None, job['iteration']))
        worker = cursor.lastrowid
        if result:
            self.store.db.execute('''INSERT INTO messages(topic,kind,text,source_worker,created,updated)
                VALUES ('1:2','worker_result','result',?,1,1)''', (worker,))
        self.store.db.commit()
        return worker

    def close_round(self, outcome='done'):
        with self.store.db:
            self.store.db.execute('UPDATE tasks SET status=?,updated=2 WHERE id=?', (outcome, self.job['id']))
            self.store.db.execute('UPDATE task_iterations SET closed=2,outcome=? WHERE task=? AND k=0',
                                  (outcome, self.job['id']))

    def file(self, provider='claude', sid=SID, home=None):
        home = home or self.home
        relative = ('projects/-fixture/' + sid + '.jsonl' if provider == 'claude' else
                    'sessions/2026/01/01/rollout-2026-01-01T00-00-00-' + sid + '.jsonl')
        path = home / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'fixture session data')
        old = time.time() - 15 * 86400
        os.utime(path, (old, old))
        return path

    def remember(self, worker=None, provider='claude', sid=SID, home=None, parent=None, created=True, host=None):
        from coordinator.session_storage import remember
        return remember(self.store, provider, sid, str(home or self.home), str(self.root),
                        worker=worker, parent=parent, created=created, host=host)

    async def sweep(self):
        from coordinator.session_storage import storage_for
        return await storage_for(self.store).sweep()

    def test_switch_is_off_by_default_strict_and_local(self):
        self.store.db.execute("DELETE FROM settings WHERE key='session_delete'")
        result = control_api.call(self.store, 'settings.get', source='cli')
        self.assertIs(result.data.get('session_delete'), False)
        result = control_api.call(self.store, 'cleanup.sessions', {'enabled': 'yes'}, source='cli')
        self.assertFalse(result.ok)
        result = control_api.call(self.store, 'cleanup.sessions', {'enabled': True}, source='mcp')
        self.assertFalse(result.ok)
        result = control_api.call(self.store, 'cleanup.sessions', {'enabled': True}, source='cli')
        self.assertTrue(result.ok, result)
        self.assertIs(self.store.get('session_delete'), True)

    async def test_closed_worker_files_deleted_for_claude_and_codex(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                path = self.file(provider)
                worker = self.worker(provider)
                self.remember(worker, provider)
                self.close_round()
                await self.sweep()
                self.assertFalse(path.exists())
                self.assertFalse(self.trash.exists())
                self.assertEqual(self.store.db.execute('SELECT state FROM session_deletions WHERE provider=?',
                                                       (provider,)).fetchone()[0], 'deleted')
                self.assertTrue(self.store.db.execute('SELECT result FROM workers WHERE id=?', (worker,)).fetchone()[0])

    async def test_closed_job_whose_round_ended_waiting_is_deleted_after_retention(self):
        path = self.file()
        self.remember(self.worker())
        with self.store.db:
            self.store.db.execute("UPDATE task_iterations SET closed=2,outcome='waiting' WHERE task=?", (self.job['id'],))
        for status in ('open', 'waiting', 'interrupted'):
            with self.store.db:
                self.store.db.execute('UPDATE tasks SET status=?,updated=2 WHERE id=?', (status, self.job['id']))
            await self.sweep()
            self.assertTrue(path.exists(), status)
        with self.store.db:
            self.store.db.execute("UPDATE tasks SET status='done',updated=? WHERE id=?", (time.time(), self.job['id']))
        await self.sweep()
        self.assertTrue(path.exists(), 'a job closed inside retention keeps its session')
        with self.store.db:
            self.store.db.execute('UPDATE tasks SET updated=2 WHERE id=?', (self.job['id'],))
        await self.sweep()
        self.assertFalse(path.exists())

    def session_folder(self, path):
        folder = path.with_name(path.name[:-len('.jsonl')])
        for name in ('subagents/agent-1.jsonl', 'tool-results/result.txt'):
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
            (folder / name).write_text('fixture')
        return folder

    async def test_session_folder_is_deleted_with_its_transcript(self):
        path = self.file()
        folder = self.session_folder(path)
        outside = self.root / 'outside.txt'
        outside.write_text('kept')
        (folder / 'subagents' / 'link').symlink_to(outside)
        (folder / 'tool-results' / 'linked-folder').symlink_to(self.root, target_is_directory=True)
        self.remember(self.worker())
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())
        self.assertFalse(os.path.lexists(folder))
        self.assertEqual(outside.read_text(), 'kept')
        self.assertFalse(self.trash.exists())
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT state FROM session_deletions')], ['deleted'])

    async def test_linked_or_mismatched_session_folder_is_left_alone(self):
        linked, mismatched = self.file(), self.file(sid=OTHER)
        target = self.session_folder(self.root / 'elsewhere' / (SID + '.jsonl'))
        linked.with_name(SID).symlink_to(target, target_is_directory=True)
        other = self.session_folder(mismatched.with_name(OTHER + '-copy.jsonl'))
        self.remember(self.worker())
        self.remember(self.worker(sid=OTHER), sid=OTHER)
        self.close_round()
        await self.sweep()
        self.assertFalse(linked.exists())
        self.assertFalse(mismatched.exists())
        self.assertTrue(linked.with_name(SID).is_symlink())
        self.assertTrue((target / 'subagents/agent-1.jsonl').exists())
        self.assertTrue((other / 'tool-results/result.txt').exists())

    async def test_open_session_folder_keeps_the_session(self):
        path = self.file()
        folder = self.session_folder(path)
        self.remember(self.worker())
        self.close_round()
        with patch('coordinator.host_os.user_lsof_paths', return_value=[folder / 'subagents/agent-1.jsonl']):
            await self.sweep()
        self.assertTrue(path.exists())
        self.assertTrue(folder.is_dir())

    async def test_compressed_codex_rollout_is_deleted_and_a_double_match_kept(self):
        compressed = self.file('codex')
        compressed = compressed.rename(compressed.with_name(compressed.name + '.zst'))
        both = self.file('codex', sid=OTHER)
        both.with_name(both.name + '.zst').write_bytes(b'compressed copy')
        self.remember(self.worker('codex'), 'codex')
        self.remember(self.worker('codex', sid=OTHER), 'codex', sid=OTHER)
        self.close_round()
        await self.sweep()
        self.assertFalse(compressed.exists())
        self.assertTrue(both.exists())
        self.assertTrue(both.with_name(both.name + '.zst').exists())

    async def test_change_between_inspection_and_unlink_keeps_the_session(self):
        path = self.file()
        folder = self.session_folder(path)
        self.remember(self.worker())
        self.close_round()
        real_eligible = session_storage.SessionStorage.eligible
        calls = []

        def eligible(storage, record, cutoff):
            calls.append(record['session'])
            if len(calls) == 2:
                with path.open('ab') as stream:
                    stream.write(b'late write')
            return real_eligible(storage, record, cutoff)
        with patch.object(session_storage.SessionStorage, 'eligible', eligible):
            await self.sweep()
        self.assertEqual(calls, [SID, SID])
        self.assertTrue(path.read_bytes().endswith(b'late write'))
        self.assertTrue((folder / 'subagents/agent-1.jsonl').exists())
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM session_deletions').fetchone())
        self.assertIsNotNone(self.store.db.execute("SELECT 1 FROM sweep_failures WHERE sweep='session-trash'").fetchone())

    async def test_crash_after_unlink_settles_the_plan_as_deleted(self):
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        real_delete = session_storage.delete_file

        def delete_then_crash(root, plan):
            real_delete(root, plan)
            raise SimulatedCrash('simulated crash')
        with patch.object(session_storage, 'delete_file', delete_then_crash):
            with self.assertRaisesRegex(SimulatedCrash, 'simulated crash'):
                await self.sweep()
        self.assertFalse(path.exists())
        self.store.close()
        self.store = Store(self.root / 'state')
        self.assertEqual(self.store.db.execute('SELECT state FROM session_deletions').fetchone()[0], 'pending')
        await self.sweep()
        self.assertEqual(self.store.db.execute('SELECT state FROM session_deletions').fetchone()[0], 'deleted')

    async def test_old_trash_plan_for_an_unchanged_file_is_dropped_then_deleted(self):
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        with patch.object(session_storage, 'delete_file', side_effect=SimulatedCrash('simulated crash')):
            with self.assertRaisesRegex(SimulatedCrash, 'simulated crash'):
                await self.sweep()
        with self.store.db:
            self.store.db.execute("UPDATE session_deletions SET state='trash_pending'")
        await self.sweep()
        self.assertFalse(path.exists())
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT state FROM session_deletions')], ['deleted'])

    def second_closed_job(self):
        job = self.store.task_create('1:2', 'Other')
        worker = self.worker(sid=OTHER, job=job)
        self.remember(worker, sid=OTHER)
        with self.store.db:
            self.store.db.execute("UPDATE tasks SET status='done' WHERE id=?", (job['id'],))
            self.store.db.execute("UPDATE tasks SET updated=2 WHERE id=?", (job['id'],))
            self.store.db.execute("UPDATE task_iterations SET closed=2,outcome='done' WHERE task=?", (job['id'],))
        return job, worker, self.file(sid=OTHER)

    async def test_session_file_is_not_deleted_after_its_job_reopens(self):
        path = self.file()
        worker = self.worker()
        self.remember(worker)
        self.close_round()
        _, _, other_path = self.second_closed_job()
        real_settled = session_storage.SessionStorage.settled

        async def settled(storage, record):
            result = await real_settled(storage, record)
            if record['worker'] == worker:
                with self.store.db:
                    self.store.db.execute("UPDATE tasks SET status='open' WHERE id=?", (self.job['id'],))
            return result
        with patch.object(session_storage.SessionStorage, 'settled', settled):
            await self.sweep()
        self.assertTrue(path.exists(), 'a session was deleted after its job reopened')
        self.assertFalse(other_path.exists())

    async def test_one_refused_unlink_backs_off_and_the_next_session_goes(self):
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        _, _, other_path = self.second_closed_job()
        real_unlink = os.unlink

        def unlink(name, *, dir_fd=None):
            if name == path.name:
                raise PermissionError('fixture unlink refusal')
            return real_unlink(name, dir_fd=dir_fd)
        with patch.object(session_storage.os, 'unlink', unlink):
            await self.sweep()
        self.assertTrue(path.exists())
        self.assertFalse(other_path.exists())
        [detail] = [row[0] for row in self.store.db.execute(
            "SELECT detail FROM problems WHERE area='cleanup' AND code='session-trash-failed'")]
        self.assertRegex(detail, r'^item=claude:%s failures=1 PermissionError: fixture unlink refusal at '
                                 r'test_session_storage\.py:\d+ unlink' % SID)
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM session_deletions WHERE path LIKE ?',
                                                ('%' + path.name,)).fetchone())
        with patch('coordinator.sweeps.time.time', return_value=time.time() + 61):
            await self.sweep()
        self.assertFalse(path.exists())
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM sweep_failures WHERE sweep='session-trash'").fetchone())

    async def test_open_waiting_and_active_rounds_keep_all_sessions(self):
        path = self.file()
        worker = self.worker()
        self.remember(worker)
        for status in ('open', 'waiting', 'interrupted'):
            with self.subTest(status=status):
                self.store.db.execute('UPDATE tasks SET status=? WHERE id=?', (status, self.job['id']))
                await self.sweep()
                self.assertTrue(path.exists())
        self.close_round()
        for status in ('queued', 'running', 'waiting_for_quota', 'waiting_for_secret'):
            other = self.worker(status=status, sid=OTHER, result=False)
            await self.sweep()
            self.assertTrue(path.exists(), status)
            self.store.db.execute("UPDATE workers SET status='interrupted',result='{}' WHERE id=?", (other,))
            self.store.db.execute('''INSERT INTO messages(topic,kind,text,source_worker,created,updated)
                VALUES ('1:2','worker_result','saved',?,1,1)''', (other,))

    async def test_result_and_durable_result_message_required(self):
        path = self.file()
        worker = self.worker(result=False)
        self.remember(worker)
        self.close_round('dropped')
        await self.sweep()
        self.assertTrue(path.exists())
        self.store.db.execute("UPDATE workers SET result='{}' WHERE id=?", (worker,))
        await self.sweep()
        self.assertTrue(path.exists())
        self.store.db.execute('''INSERT INTO messages(topic,kind,text,source_worker,created,updated)
            VALUES ('1:2','worker_result','saved',?,1,1)''', (worker,))
        await self.sweep()
        self.assertFalse(path.exists())

    async def test_closing_job_stores_results_for_cancelled_workers_before_cleanup(self):
        path = self.file()
        worker = self.worker()
        self.remember(worker)
        cancelled = [self.worker(status=status, result=False, sid=OTHER)
                     for status in ('queued', 'waiting_for_secret', 'waiting_for_quota')]
        self.store.task_update(self.job['id'], status='dropped', note='Owner stopped the job')
        for identifier in cancelled:
            row = self.store.db.execute('SELECT * FROM workers WHERE id=?', (identifier,)).fetchone()
            self.assertEqual(row['status'], 'interrupted')
            self.assertEqual(json.loads(row['result'])['failure_code'], 'owner_stopped')
            self.assertIsNotNone(self.store.db.execute('SELECT 1 FROM messages WHERE source_worker=?', (identifier,)).fetchone())
        await self.sweep()
        self.assertTrue(path.exists())

    async def test_closing_job_with_switch_off_keeps_existing_result_behavior(self):
        worker = self.worker(status='waiting_for_quota', result=False)
        self.store.put('session_delete', False)
        self.store.task_update(self.job['id'], status='dropped', note='Owner stopped the job')
        row = self.store.db.execute('SELECT * FROM workers WHERE id=?', (worker,)).fetchone()
        self.assertEqual(row['status'], 'interrupted')
        self.assertIsNone(row['result'])

    async def test_closing_job_preserves_result_of_steer_requeued_worker(self):
        from coordinator.service import Service
        worker = self.worker()
        self.store.db.execute('UPDATE workers SET fresh=0 WHERE id=?', (worker,))
        original = self.store.db.execute('SELECT result FROM workers WHERE id=?', (worker,)).fetchone()[0]
        result = control_api.call(self.store, 'workers.steer', {'worker': worker, 'prompt': 'Continue'}, source='cli')
        self.assertTrue(result.ok, result)
        service = Service(self.store, None, SimpleNamespace(), self.root)
        await service.controls_once()
        self.assertEqual(self.store.db.execute('SELECT status FROM workers WHERE id=?', (worker,)).fetchone()[0], 'queued')
        self.store.task_update(self.job['id'], status='dropped', note='Owner stopped the job')
        row = self.store.db.execute('SELECT status,result FROM workers WHERE id=?', (worker,)).fetchone()
        self.assertEqual(row['status'], 'interrupted')
        self.assertEqual(row['result'], original)
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM messages WHERE source_worker=? AND kind='worker_result'",
                                               (worker,)).fetchone()[0], 1)

    async def test_unreadable_home_does_not_stop_cleanup_of_other_homes(self):
        from coordinator import session_storage
        first = self.file()
        other_home = self.root / 'other-profile'
        second = self.file(sid=OTHER, home=other_home)
        self.remember(self.worker())
        self.remember(self.worker(sid=OTHER), sid=OTHER, home=other_home)
        self.close_round()
        scan = session_storage.file_catalog

        def list_sessions(provider, root, archived):
            if root == str(self.home / 'projects'):
                raise PermissionError('fixture')
            return scan(provider, root, archived)

        with patch.object(session_storage, 'file_catalog', side_effect=list_sessions):
            await self.sweep()
        self.assertTrue(first.exists())
        self.assertFalse(second.exists())
        await self.sweep()
        self.assertTrue(first.exists(), 'a failed session waits for its backoff')
        with patch('coordinator.sweeps.time.time', return_value=time.time() + 61):
            await self.sweep()
        self.assertFalse(first.exists())

    async def test_unknown_interactive_memory_and_config_untouched(self):
        path = self.file()
        interactive = self.file(sid=OTHER)
        imported = self.file(sid=THIRD)
        for name in ('memory/notes.md', 'settings.json', 'auth.json'):
            saved = self.home / name
            saved.parent.mkdir(parents=True, exist_ok=True)
            saved.write_text('made-up fixture')
        worker = self.worker()
        self.remember(worker)
        self.remember(self.worker(sid=THIRD), sid=THIRD, created=False)
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())
        for saved in (interactive, imported, self.home / 'memory/notes.md', self.home / 'settings.json', self.home / 'auth.json'):
            self.assertTrue(saved.exists())

    async def test_switch_off_has_no_deletion_or_backlog_scan(self):
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        self.store.put('session_delete', False)
        await self.sweep()
        self.assertTrue(path.exists())
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM session_deletions').fetchone()[0], 0)
        self.assertFalse(self.trash.exists())

    async def test_parent_current_and_previous_retained_after_confirmation(self):
        old, previous, current = (self.file(sid=sid) for sid in (SID, OTHER, THIRD))
        self.remember(parent='coordinator', sid=SID)
        self.remember(parent='coordinator', sid=OTHER)
        await self.sweep()
        self.assertTrue(old.exists())
        self.remember(parent='coordinator', sid=THIRD)
        self.store.put('coordinator_session', THIRD)
        await self.sweep()
        self.assertFalse(old.exists())
        self.assertTrue(previous.exists())
        self.assertTrue(current.exists())

    async def test_shared_active_session_is_retained(self):
        path = self.file()
        self.remember(self.worker())
        other_job = self.store.task_create('1:2', 'Other')
        self.worker(status='running', result=False, job=other_job)
        self.close_round()
        await self.sweep()
        self.assertTrue(path.exists())

    async def test_symlink_outside_root_and_parent_swap_are_refused(self):
        from coordinator import session_storage
        outside = self.root / 'outside'
        target = self.file(home=outside)
        self.home.mkdir()
        (self.home / 'projects').symlink_to(outside / 'projects', target_is_directory=True)
        self.remember(self.worker())
        self.close_round()
        await self.sweep()
        self.assertTrue(target.exists())
        with self.assertRaises((ValueError, OSError)):
            session_storage.delete_file(self.home / 'projects', {'path': '../outside'})

    async def test_crash_after_record_before_delete_resumes_and_does_not_delete_replacement(self):
        from coordinator import session_storage
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        with patch.object(session_storage, 'delete_file', side_effect=SimulatedCrash('simulated crash')):
            with self.assertRaisesRegex(SimulatedCrash, 'simulated crash'):
                await self.sweep()
        planned = self.store.db.execute('SELECT * FROM session_deletions').fetchone()
        self.assertIsNotNone(planned)
        self.assertTrue(path.exists())
        self.store.close()
        self.store = Store(self.root / 'state')
        await self.sweep()
        self.assertFalse(path.exists())
        path.write_text('new occupant')
        await self.sweep()
        self.assertEqual(path.read_text(), 'new occupant')

    async def test_replaced_file_kept_after_a_pending_plan(self):
        from coordinator import session_storage
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        with patch.object(session_storage, 'delete_file', side_effect=SimulatedCrash('simulated crash')):
            with self.assertRaisesRegex(SimulatedCrash, 'simulated crash'):
                await self.sweep()
        saved = path.with_suffix('.saved')
        path.rename(saved)
        path.write_text('replacement')
        await self.sweep()
        self.assertEqual(path.read_text(), 'replacement')
        self.assertTrue(saved.exists())

    async def test_directory_swap_after_plan_cannot_escape_the_session_root(self):
        from coordinator import session_storage
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        with patch.object(session_storage, 'delete_file', side_effect=SimulatedCrash('simulated crash')):
            with self.assertRaisesRegex(SimulatedCrash, 'simulated crash'):
                await self.sweep()
        outside = self.root / 'outside'
        outside.mkdir()
        target = outside / path.name
        target.write_text('unknown session')
        saved = path.parent.with_name('saved-project')
        path.parent.rename(saved)
        path.parent.symlink_to(outside, target_is_directory=True)
        await self.sweep()
        self.assertEqual(target.read_text(), 'unknown session')
        self.assertTrue((saved / path.name).exists())

    async def test_native_writer_lock_blocks_deletion_until_released(self):
        from coordinator import session_storage
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        with session_storage.session_lease(self.store, {'provider': 'claude', 'session': SID}):
            await self.sweep()
        self.assertTrue(path.exists())
        await self.sweep()
        self.assertFalse(path.exists())

    async def test_backlog_recovers_closed_worker_after_host_log_removal(self):
        path = self.file()
        worker = self.worker()
        self.store.put('accounts', {'fixture': {'config_dir': str(self.home)}})
        self.store.db.execute("UPDATE workers SET account_alias='fixture' WHERE id=?", (worker,))
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())

    async def test_account_reconfiguration_cannot_redirect_a_recorded_deletion(self):
        path = self.file()
        other_home = self.root / 'other-account'
        unrelated = self.file(home=other_home)
        worker = self.worker()
        self.remember(worker)
        self.store.put('accounts', {'fixture': {'config_dir': str(other_home)}})
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())
        self.assertTrue(unrelated.exists())

    async def test_parent_account_switch_keeps_the_same_generation(self):
        original = self.file()
        self.remember(parent='coordinator')
        other_home = self.root / 'second-account'
        self.file(home=other_home)
        self.remember(parent='coordinator', home=other_home, created=False)
        self.remember(parent='coordinator', sid=OTHER)
        await self.sweep()
        self.assertTrue(original.exists())
        generations = [row[0] for row in self.store.db.execute('SELECT generation FROM native_sessions ORDER BY id')]
        self.assertEqual(generations, [1, 1, 2])

    async def test_running_host_keeps_final_worker_session(self):
        path = self.file()
        worker = self.worker()
        host = 'worker-' + str(worker)
        directory = self.store.directory / 'hosts' / host
        directory.mkdir(parents=True)
        (directory / 'spec.json').write_text('{}')
        (directory / 'pid').write_text(str(os.getpid()))
        self.remember(worker, host=host)
        self.close_round()
        await self.sweep()
        self.assertTrue(path.exists())

    async def test_shared_codex_session_root_is_pinned_and_other_session_kept(self):
        shared = self.root / 'shared'
        path = self.file('codex', home=shared)
        interactive = self.file('codex', sid=OTHER, home=shared)
        self.home.mkdir()
        (self.home / 'sessions').symlink_to(shared / 'sessions', target_is_directory=True)
        self.remember(self.worker('codex'), 'codex')
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())
        self.assertTrue(interactive.exists())

    async def test_coordinator_launch_is_not_confirmed_until_native_acknowledgment(self):
        from coordinator import session_storage
        session = SimpleNamespace(store=self.store, key='coordinator', provider='claude',
                                  host_id='coordinator-fixture', session_id=SID)
        session_storage.launch_parent(session, {'provider': 'claude', 'env': {'CLAUDE_CONFIG_DIR': str(self.home)},
                                               'cwd': str(self.root), 'fresh': True})
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM native_sessions').fetchone()[0], 0)
        session_storage.confirm_parent(session)
        session_storage.confirm_parent(session)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM native_sessions').fetchone()[0], 1)

    async def test_deletion_plan_cannot_resume_in_a_reopened_round(self):
        from coordinator.workers import can_resume_finished
        worker = self.worker()
        self.store.db.execute('UPDATE workers SET fresh=0 WHERE id=?', (worker,))
        path = self.file()
        self.remember(worker)
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())
        message = self.store.message_save('1:2', 'owner', 'Reopen')
        self.store.wait_open_round(self.job['id'], message['id'], opened_by='owner')
        row = dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (worker,)).fetchone())
        self.assertFalse(can_resume_finished(self.store, row))

    async def test_parent_home_is_recorded_before_the_host_can_start(self):
        from coordinator import parent_state
        home = self.root / 'parent-profile'
        session = SimpleNamespace(store=self.store, key='coordinator', account_alias='fixture', model='fixture',
                                  runner=SimpleNamespace(state_dir=self.store.directory), _event_consumed=None)

        async def start_host(*args, **kwargs):
            saved = self.store.get('coordinator_native_launch')
            self.assertEqual(saved['home'], str(home))
            self.assertEqual(saved['host'], session.host_id)
            return SimpleNamespace()

        spec = {'provider': 'opencode', 'env': {'XDG_DATA_HOME': str(home / 'data')},
                'cwd': str(self.root), 'fresh': True}
        with patch.object(parent_state.HostClient, 'launch', side_effect=start_host):
            self.assertTrue(await parent_state.launch(session, spec, 'fixture'))

    async def test_recent_file_and_recent_finish_stay(self):
        recent_file = self.file()
        old_file = self.file(sid=OTHER)
        self.remember(self.worker())
        self.remember(self.worker(sid=OTHER), sid=OTHER)
        self.close_round()
        recent = time.time()
        os.utime(recent_file, (recent, recent))
        self.store.db.execute('UPDATE workers SET updated=? WHERE session=?', (recent, OTHER))
        await self.sweep()
        self.assertTrue(recent_file.exists())
        self.assertTrue(old_file.exists())
        self.assertFalse(self.trash.exists())

    async def test_open_jobs_handoff_protects_a_session(self):
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        active = self.store.task_create('1:2', 'Continue work')
        handoff = self.store.directory / 'results' / ('task-' + str(active['id'])) / 'HANDOFF.md'
        handoff.parent.mkdir(parents=True, exist_ok=True)
        handoff.write_text('Resume session ' + SID)
        await self.sweep()
        self.assertTrue(path.exists())

    async def test_unreadable_handoff_keeps_the_pass_safe(self):
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        active = self.store.task_create('1:2', 'Continue work')
        handoff = self.store.directory / 'results' / ('task-' + str(active['id'])) / 'HANDOFF.md'
        handoff.parent.mkdir(parents=True, exist_ok=True)
        handoff.symlink_to(path)
        await self.sweep()
        self.assertTrue(path.exists())
        handoff.unlink()
        handoff.write_bytes(b'x' * (1024 * 1024 + 1))
        await self.sweep()
        self.assertTrue(path.exists())
        handoff.write_text('No native session referenced')
        await self.sweep()
        self.assertFalse(path.exists())

    async def test_failed_process_listing_keeps_the_pass_safe(self):
        path = self.file()
        self.remember(self.worker())
        self.close_round()
        for error in (OSError('Listing failed'), subprocess.TimeoutExpired('lsof', 30)):
            with patch('coordinator.host_os.user_lsof_paths', side_effect=error):
                await self.sweep()
            self.assertTrue(path.exists())
        await self.sweep()
        self.assertFalse(path.exists())

    async def test_archived_codex_rollout_is_deleted(self):
        path = self.file('codex')
        archived = self.home / 'archived_sessions' / path.name
        archived.parent.mkdir()
        path.rename(archived)
        self.remember(self.worker('codex'), 'codex')
        self.close_round()
        await self.sweep()
        self.assertFalse(archived.exists())
        self.assertFalse(self.trash.exists())

    async def test_antigravity_deletes_conversation_and_keeps_the_profile(self):
        root = self.home / 'provider-data'
        path = root / 'conversations' / (SID + '.db')
        path.parent.mkdir(parents=True)
        path.write_bytes(b'fixture conversation')
        old = time.time() - 15 * 86400
        os.utime(path, (old, old))
        setting = self.home / 'settings.json'
        setting.write_text('{}')
        self.remember(self.worker('antigravity'), 'antigravity', home=root)
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())
        self.assertTrue(setting.exists())
        self.assertFalse(self.trash.exists())

    async def test_claude_ignores_an_archived_copy_and_codex_treats_it_as_ambiguous(self):
        claude = self.file()
        codex = self.file('codex', sid=OTHER)
        for copy in (self.home / 'archived_sessions/-fixture' / claude.name, self.home / 'archived_sessions' / codex.name):
            copy.parent.mkdir(parents=True, exist_ok=True)
            copy.write_bytes(b'archived copy')
        self.remember(self.worker())
        self.remember(self.worker('codex', sid=OTHER), 'codex', sid=OTHER)
        self.close_round()
        await self.sweep()
        self.assertFalse(claude.exists())
        self.assertTrue(codex.exists())

    async def test_unknown_provider_record_is_skipped_and_the_pass_continues(self):
        path = self.file()
        self.remember(self.worker())
        unknown = self.worker('retired', sid=OTHER)
        self.store.db.execute('''INSERT INTO native_sessions(provider,session,home,root,cwd,worker)
            VALUES ('retired',?,?,?,?,?)''', (OTHER, str(self.home), str(self.home), str(self.root), unknown))
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())
        self.assertEqual([tuple(row) for row in self.store.db.execute('SELECT provider,state FROM session_deletions')],
                         [('claude', 'deleted')])

    async def test_live_parent_launch_on_the_home_does_not_keep_a_conversation_file(self):
        root = self.home / 'provider-data'
        path = root / 'conversations' / (SID + '.db')
        path.parent.mkdir(parents=True)
        path.write_bytes(b'fixture conversation')
        old = time.time() - 15 * 86400
        os.utime(path, (old, old))
        self.remember(self.worker('antigravity'), 'antigravity', home=root)
        self.store.put('coordinator_native_launch', {'provider': 'antigravity', 'home': str(root), 'host': 'live'})
        self.store.put('coordinator_host', {'id': 'live'})
        self.close_round()
        await self.sweep()
        self.assertFalse(path.exists())

    def test_backfill_finds_each_provider_worker_home(self):
        from coordinator.antigravity_runtime import account_sessions
        first, second, third, fourth = (self.root / name for name in ('first', 'second', 'third', 'fourth'))
        (self.root / 'linked').mkdir()
        third.mkdir()
        (third / 'sessions').symlink_to(self.root / 'linked', target_is_directory=True)
        self.store.put('accounts', {'a': {'config_dir': str(first), 'previous_config_dirs': [str(second), 'relative']}})
        self.store.put('codex_accounts', {'a': {'config_dir': str(third), 'previous_config_dirs': [str(fourth)]}})
        workers = {}
        for provider, sid, transcript in (('claude', SID, None), ('claude', OTHER, second / 'projects/-x' / (OTHER + '.jsonl')),
                                          ('codex', THIRD, fourth / 'projects/-x' / (THIRD + '.jsonl')),
                                          ('antigravity', SID, None), ('opencode', OPENCODE, None), ('retired', SID, None)):
            worker = self.worker(provider, sid=sid)
            result = {'success': True, 'session_id': sid, 'transcript_path': transcript and str(transcript)}
            self.store.db.execute("UPDATE workers SET account_alias='a',result=? WHERE id=?", (json.dumps(result), worker))
            workers[provider, sid] = worker
        agy = self.root / 'user' / '.local/share/agy'
        folder = agy / 'jobs/a' / ('worker-%d.1' % workers['antigravity', SID])
        folder.mkdir(parents=True)
        (agy / 'jobs/a' / ('worker-%d9' % workers['antigravity', SID])).mkdir()
        opencode = self.store.directory / 'opencode/workers' / str(workers['opencode', OPENCODE])
        self.close_round()
        with patch('pathlib.Path.home', return_value=self.root / 'user'):
            found = [(row['provider'], row['session'], row['home'], row['root'])
                     for row in session_storage.backfill_records(self.store)]
        sessions = account_sessions(agy / 'accounts/a')
        self.assertEqual(found, [
            ('claude', SID, str(first), str(first / 'projects')),
            ('claude', SID, str(second), str(second / 'projects')),
            ('claude', OTHER, str(second), str(second / 'projects')),
            ('codex', THIRD, str(third), str(self.root / 'linked')),
            ('codex', THIRD, str(fourth), str(fourth / 'sessions')),
            ('antigravity', SID, str(sessions), str(sessions)),
            ('antigravity', SID, str(folder), str(folder)),
            ('opencode', OPENCODE, str(opencode), str(opencode / 'data/opencode'))])

    async def test_conversation_write_after_the_scan_keeps_the_conversation(self):
        path = self.home / 'conversations' / (SID + '.db')
        path.parent.mkdir(parents=True)
        path.write_bytes(b'fixture conversation')
        old = time.time() - 15 * 86400
        os.utime(path, (old, old))
        self.remember(self.worker('antigravity'), 'antigravity')
        self.close_round()
        real_settled = session_storage.SessionStorage.settled

        async def settled(storage, record):
            path.with_name(path.name + '-wal').write_bytes(b'pending write')
            return await real_settled(storage, record)
        with patch.object(session_storage.SessionStorage, 'settled', settled):
            await self.sweep()
        self.assertTrue(path.exists())

    async def test_daily_loop_saves_clock_and_sleeps_until_due(self):
        from coordinator import session_storage
        storage = session_storage.storage_for(self.store)
        with patch.object(storage, 'sweep', new=AsyncMock()) as sweep, \
                patch.object(asyncio, 'wait_for', side_effect=self.stop_timer) as timer:
            with self.assertRaises(asyncio.CancelledError):
                await storage.run()
        sweep.assert_awaited_once()
        self.assertGreater(self.store.get('session_cleanup_last_sweep'), time.time() - 60)
        self.assertGreater(timer.call_args.args[1], session_storage.DAY - 60)

    async def stop_timer(self, waiter, delay):
        waiter.close()
        raise asyncio.CancelledError()


class SessionLaunchTests(StorageSupport, unittest.IsolatedAsyncioTestCase):
    async def test_optional_recording_failure_cannot_stop_a_live_worker(self):
        for failure in ('database', 'commit', 'home'):
            with self.subTest(failure=failure):
                worker, _ = self.spawn()
                if failure == 'database':
                    self.store.db.execute('''CREATE TRIGGER reject_host BEFORE INSERT ON native_session_hosts
                        BEGIN SELECT RAISE(ABORT, 'fixture database error'); END''')
                    context = nullcontext()
                elif failure == 'commit':
                    self.store.db.execute('DROP TRIGGER reject_host')
                    self.store.db.execute('''CREATE TABLE deferred_guard(worker INTEGER
                        REFERENCES workers(id) DEFERRABLE INITIALLY DEFERRED)''')
                    self.store.db.execute('''CREATE TRIGGER reject_commit AFTER INSERT ON native_session_hosts
                        BEGIN INSERT INTO deferred_guard VALUES (999); END''')
                    self.store.db.commit()
                    context = nullcontext()
                else:
                    self.store.db.execute('DROP TRIGGER reject_commit')
                    context = patch('coordinator.session_storage.home_for', return_value='relative-home')
                with context, self.temp_scope():
                    done = await self.pool().run(worker, self.store.topic('1:2'))
                self.assertEqual(done['status'], 'done')
                self.assertTrue(json.loads(done['result'])['success'])
                self.assertIsNotNone(done['session'])
                self.assertEqual(self.store.db.execute('SELECT count(*) FROM native_sessions WHERE worker=?',
                                                       (worker['id'],)).fetchone()[0], 0)
                self.assertIsNotNone(self.store.db.execute("SELECT 1 FROM problems WHERE code='session-record-failed'").fetchone())

    def test_missing_worker_recording_is_ignored(self):
        from coordinator.session_storage import remember
        self.assertIsNone(remember(self.store, 'claude', SID, str(self.root / 'profile'), str(self.root),
                                   worker=999, created=True))
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM native_sessions').fetchone()[0], 0)

    async def test_worker_observation_records_the_actual_launch_home(self):
        worker, _ = self.spawn()
        pool = self.pool()
        with self.temp_scope():
            done = await pool.run(worker, self.store.topic('1:2'))
        self.assertEqual(done['status'], 'done')
        row = self.store.db.execute('SELECT * FROM native_sessions WHERE worker=?', (worker['id'],)).fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(row['home'], str(self.root / 'profile'))
        self.assertEqual(row['session'], done['session'])


class SessionLayoutTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()

    def test_home_for_reads_each_provider_launch_env(self):
        from coordinator.antigravity_runtime import account_sessions
        env = {'CLAUDE_CONFIG_DIR': '/c', 'CODEX_HOME': '/x', 'HOME': '/h', 'XDG_DATA_HOME': '/o/data'}
        expected = {'claude': '/c', 'codex': '/x', 'antigravity': str(account_sessions('/h')), 'opencode': '/o',
                    'retired': None, None: None}
        for provider, home in expected.items():
            with self.subTest(provider=provider):
                self.assertEqual(session_storage.home_for(provider, env), home)
                given = '/given' if provider == 'antigravity' else home
                self.assertEqual(session_storage.home_for(provider, env, '/given'), given)
        self.assertIsNone(session_storage.home_for('antigravity', {}))
        self.assertIsNone(session_storage.home_for('opencode', {'XDG_DATA_HOME': '/o/share'}))
        self.assertIsNone(session_storage.home_for('opencode', {}))

    def test_session_root_suffix_and_resolution(self):
        real, home = self.root / 'real', self.root / 'linked'
        real.mkdir()
        home.symlink_to(real, target_is_directory=True)
        expected = {'claude': home / 'projects', 'codex': real / 'sessions', 'antigravity': home,
                    'opencode': home / 'data/opencode'}
        for provider, root in expected.items():
            with self.subTest(provider=provider):
                self.assertEqual(session_storage.session_root(provider, str(home)), root)
        with self.assertRaises(KeyError):
            session_storage.session_root('retired', str(home))

    def test_file_catalog_layout_per_provider(self):
        ids = ['00000000-0000-4000-8000-0000000000%02d' % number for number in range(11)]
        first, second = ('ses_' + key * 26 for key in 'ab')
        files = ['%s.jsonl' % ids[1], 'rollout-2026-%s.jsonl' % ids[2], '%s.jsonl' % second,
                 'proj/%s.jsonl' % ids[3], 'proj/rollout-x-%s.jsonl' % ids[4],
                 '2026/01/02/rollout-x-%s.jsonl' % ids[5], '2026/01/02/%s.jsonl' % ids[6], '2026/01/02/notes.txt',
                 'year/01/02/rollout-x-%s.jsonl' % ids[7], '2026/1/02/rollout-x-%s.jsonl' % ids[8],
                 '2026/01/2/rollout-x-%s.jsonl' % ids[9], 'a/b/c/%s.jsonl' % ids[10], 'a/b/c/%s.jsonl' % first]
        for name in files:
            (self.root / name).parent.mkdir(parents=True, exist_ok=True)
            (self.root / name).write_text('fixture')

        def catalog(provider, archived):
            return {sid: sorted(paths) for sid, paths in session_storage.file_catalog(provider, str(self.root), archived).items()}
        expected = {
            ('claude', False): {ids[3]: ['proj/%s.jsonl' % ids[3]]},
            ('claude', True): {ids[3]: ['proj/%s.jsonl' % ids[3]]},
            ('codex', False): {ids[5]: ['2026/01/02/rollout-x-%s.jsonl' % ids[5]]},
            ('codex', True): {ids[2]: ['rollout-2026-%s.jsonl' % ids[2]]},
            ('antigravity', False): {ids[6]: ['2026/01/02/%s.jsonl' % ids[6]], ids[10]: ['a/b/c/%s.jsonl' % ids[10]]},
            ('antigravity', True): {ids[1]: ['%s.jsonl' % ids[1]]},
            ('opencode', False): {first: ['a/b/c/%s.jsonl' % first]},
            ('opencode', True): {second: ['%s.jsonl' % second]},
        }
        for (provider, archived), found in expected.items():
            with self.subTest(provider=provider, archived=archived):
                self.assertEqual(catalog(provider, archived), found)
        self.assertEqual(session_storage.file_catalog('codex', str(self.root / 'missing')), {})
