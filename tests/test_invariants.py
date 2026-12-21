import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from coordinator import invariants, records_journal
from coordinator.store import Store


class InvariantTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Store(Path(self.temp.name))
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('1:2',1,2,'Home','')")
            self.store.put('coordinator_home_topic', '1:2')

    def test_budget_and_daily_throttle(self):
        now = time.time()
        job = self.store.task_create('1:2', 'Work')
        with self.store.db:
            self.store.db.execute("UPDATE task_iterations SET closed=?,outcome='done',record=NULL WHERE task=?", (now - 599, job['id']))
        checks = (next(item for item in invariants.CHECKS if item[0] == 'record-missing'),)
        with patch.object(invariants, 'CHECKS', checks):
            invariants.check_pending(self.store, now)
            self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
            invariants.check_pending(self.store, now + 2)
            invariants.check_pending(self.store, now + 3)
            self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 1)
            with self.store.db:
                self.store.db.execute('UPDATE task_iterations SET closed=? WHERE task=?', (now - 600, job['id']))
            with patch('coordinator.problems.time.time', return_value=now + invariants.DAY + 3):
                invariants.check_pending(self.store, now + invariants.DAY + 3)
            self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 2)

    def test_missing_file_alert_names_the_job_even_after_it_reopens(self):
        now = time.time()
        job = self.store.task_create('1:2', 'Work')
        self.store.task_update(job['id'], status='done')
        self.store.task_update(job['id'], status='open')
        target = records_journal.path(self.store.directory, job)
        self.assertTrue(target.is_file())
        with self.store.db:
            self.store.db.execute('UPDATE task_iterations SET closed=? WHERE task=? AND k=0', (now - 601, job['id']))
        checks = tuple(check for check in invariants.CHECKS if check[0] == 'record-missing')
        with patch.object(invariants, 'CHECKS', checks), patch.object(invariants, 'notice') as notice:
            invariants.check_pending(self.store, now)
            notice.assert_not_called()
            target.unlink()
            invariants.check_pending(self.store, now)
            notice.assert_called_once_with(self.store, 'record-missing',
                                           'Closed jobs without a record after 10 min: #1 (Home)', now)

    def test_each_pending_check_obeys_its_budget(self):
        now = 1000000
        for check in (item for item in invariants.CHECKS if item[2] is not None):
            code, budget, _ = check
            with self.subTest(code=code):
                store = Mock()
                store.db.execute.return_value.fetchall.return_value = []
                with patch.object(invariants, 'CHECKS', (check,)), patch.object(invariants, 'notice') as notice:
                    store.db.execute.return_value.fetchone.return_value = (now - budget + 1,)
                    invariants.check_pending(store, now)
                    notice.assert_not_called()
                    store.db.execute.return_value.fetchone.return_value = (now - budget,)
                    invariants.check_pending(store, now)
                    self.assertEqual(notice.call_count, 1)

    def test_each_pending_query_detects_an_old_row(self):
        now = time.time()
        for check in invariants.CHECKS:
            code, budget, _ = check
            with self.subTest(code=code), tempfile.TemporaryDirectory() as directory:
                store = Store(Path(directory))
                try:
                    with store.db:
                        store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('1:2',1,2,'Home','')")
                        store.put('coordinator_home_topic', '1:2')
                    job = store.task_create('1:2', code)
                    recent = now - budget + 1
                    with store.db:
                        if code == 'record-missing':
                            store.db.execute("UPDATE task_iterations SET closed=?,outcome='done' WHERE task=?", (recent, job['id']))
                        elif code == 'outbox':
                            store.enqueue_report('1:2', 'Queued')
                            store.db.execute('UPDATE outbox SET created=?', (recent,))
                        elif code == 'worker-temp':
                            store.db.execute("""INSERT INTO workers(task,topic,provider,prompt,status,created,updated)
                                VALUES (?,'1:2','codex','Work','done',?,?)""", (job['id'], recent, recent))
                        elif code == 'sweep':
                            store.db.execute("INSERT INTO sweep_failures(sweep,item,failures,since,failed,retry) "
                                             "VALUES ('cleanup',?,2,?,?,?)", (job['id'], recent, now, now + 60))
                        elif code == 'finish':
                            store.db.execute("UPDATE tasks SET finish='live' WHERE id=?", (job['id'],))
                            store.db.execute("INSERT INTO task_stamps(task,stage,created,iteration) VALUES (?,'live',?,0)", (job['id'], recent))
                        elif code == 'parent-orphan':
                            row = store.message_save('1:2', 'owner', 'Deploy', telegram_message=1)
                            store.db.execute("UPDATE messages SET delivered='received',turn_started=? WHERE id=?", (recent, row['id']))
                    existing = store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0]
                    with patch.object(invariants, 'CHECKS', (check,)):
                        invariants.check_pending(store, now)
                        self.assertEqual(store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], existing)
                        invariants.check_pending(store, now + 2)
                        self.assertEqual(store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], existing + 1)
                finally:
                    store.close()

    def test_parent_orphan_ignores_answered_finished_and_old_turns(self):
        now = time.time()
        started = now - 1801
        answered, finished, old = (self.store.message_save('1:2', 'owner', text, telegram_message=index)
                                   for index, text in enumerate(('Answered', 'Finished', 'Old'), 1))
        with self.store.db:
            self.store.db.execute("UPDATE messages SET delivered='received',turn_started=? WHERE id IN (?,?)",
                                  (started, answered['id'], finished['id']))
            self.store.db.execute("UPDATE messages SET delivered='received',turn_started=? WHERE id=?",
                                  (invariants.recent(now) - 1, old['id']))
            self.store.db.execute("INSERT INTO parent_reply_turns(host,turn,provider,topic,outbox_start,messages,checked) "
                                  "VALUES ('h','1','claude','1:2',0,'[]',1)")
            self.store.db.execute("INSERT INTO parent_reply_owners(message,host,turn) VALUES (?,'h','1')", (answered['id'],))
        from coordinator.reactions import finish_turn
        with self.store.db:
            finish_turn(self.store, [finished['id']])
        checks = tuple(check for check in invariants.CHECKS if check[0] == 'parent-orphan')
        with patch.object(invariants, 'CHECKS', checks), patch.object(invariants, 'notice') as notice:
            invariants.check_pending(self.store, now)
        notice.assert_not_called()

    def test_failed_query_does_not_stop_other_checks(self):
        now = time.time()
        checks = (('broken', 1, 'SELECT no_such_column FROM tasks'),
                  ('old', 1, 'SELECT 1'))
        with patch.object(invariants, 'CHECKS', checks):
            invariants.check_pending(self.store, now)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM problems WHERE area='invariants' AND code='check-failed'").fetchone()[0], 1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 1)

    def test_alerts_name_oldest_jobs_and_count_the_rest(self):
        now = time.time()
        jobs = [self.store.task_create('1:2', 'Work') for _ in range(4)]
        with self.store.db:
            for index, job in enumerate(jobs):
                self.store.db.execute("UPDATE tasks SET updated=?, finish='live' WHERE id=?",
                                      (now - invariants.DAY - 10 + index, job['id']))
                self.store.db.execute("INSERT INTO task_stamps(task,stage,created,iteration) VALUES (?,'live',?,0)",
                                      (job['id'], now - invariants.DAY - 10 + index))
        checks = tuple(check for check in invariants.CHECKS if check[0] == 'finish')
        with patch.object(invariants, 'CHECKS', checks), patch.object(invariants, 'notice') as notice:
            invariants.check_pending(self.store, now)
        texts = {call.args[1]: call.args[2] for call in notice.call_args_list}
        names = '#1 (Home), #2 (Home), #3 (Home), and 1 more'
        self.assertEqual(texts['finish'], 'Jobs reached their finish stage but are still open after 6 h: ' + names)

    def test_sweep_alert_names_failing_sweeps_and_ignores_gone_items(self):
        now = time.time()
        with self.store.db:
            self.store.db.executemany('INSERT INTO sweep_failures(sweep,item,failures,since,failed,retry) VALUES (?,?,9,?,?,?)', [
                ('cleanup', '1', now - invariants.DAY - 10, now - 60, now + 60),
                ('job-size', 'stage', now - invariants.DAY - 10, now - 60, now + 60),
                ('host-logs', '2', now - 9 * invariants.DAY, now - 3 * invariants.DAY, now - 2 * invariants.DAY),
                ('scratch-git-discard', '3', now - 60, now - 60, now + 60)])
        checks = tuple(check for check in invariants.CHECKS if check[0] == 'sweep')
        with patch.object(invariants, 'CHECKS', checks), patch.object(invariants, 'notice') as notice:
            invariants.check_pending(self.store, now)
        self.assertEqual(notice.call_args.args[2],
                         'Periodic cleanup has failed for over a day: cleanup (1 item: 1), job-size (1 item: stage).')
        with self.store.db:
            self.store.db.execute("DELETE FROM sweep_failures WHERE sweep IN ('cleanup','job-size')")
        with patch.object(invariants, 'CHECKS', checks), patch.object(invariants, 'notice') as notice:
            invariants.check_pending(self.store, now)
        notice.assert_not_called()

    def test_idle_large_names_jobs_and_sizes(self):
        now = time.time()
        jobs = [self.store.task_create('1:2', 'Work') for _ in range(4)]
        with self.store.db:
            for index, job in enumerate(jobs):
                self.store.db.execute('UPDATE tasks SET updated=? WHERE id=?', (now - invariants.DAY - 10 + index, job['id']))
        with patch.object(records_journal, 'storage_bytes', return_value=2 * invariants.GIB), \
             patch.object(invariants.os.path, 'lexists', return_value=True), \
             patch.object(invariants, 'large_tree', return_value=False), patch.object(invariants, 'notice') as notice:
            invariants.check_storage(self.store, now)
        calls = [call.args[2] for call in notice.call_args_list if call.args[1] == 'idle-large']
        self.assertEqual(calls, ['Idle open jobs over 5 GiB: #1 (Home, 6.0 GiB), #2 (Home, 6.0 GiB), #3 (Home, 6.0 GiB), and 1 more'])

    def test_idle_size_counts_absent_folders_as_empty_and_names_a_failed_path(self):
        now = time.time()
        job = self.store.task_create('1:2', 'Work')
        with self.store.db:
            self.store.db.execute('UPDATE tasks SET updated=? WHERE id=?', (now - invariants.DAY - 10, job['id']))
        scratch = self.store.directory / 'scratch' / ('task-%d' % job['id'])
        locked = scratch / 'locked'
        locked.mkdir(parents=True)
        (locked / 'file').write_text('x')
        rows = "SELECT detail FROM problems WHERE code='idle-size-failed'"
        with patch.object(invariants, 'large_tree', return_value=False):
            invariants.check_storage(self.store, now)
            self.assertEqual(self.store.db.execute(rows).fetchall(), [])
            locked.chmod(0)
            self.addCleanup(locked.chmod, 0o700)
            if os.access(locked, os.R_OK):
                self.skipTest('permissions are not enforced')
            with self.store.db:
                self.store.put('invariant_storage_checked', 0)
            invariants.check_storage(self.store, now)
        [row] = self.store.db.execute(rows).fetchall()
        self.assertEqual(row['detail'], 'Job storage could not be measured: %s (EACCES)' % locked)

    def test_root_growth_alarms_over_ten_gib_a_day_between_the_last_two_samples(self):
        now, day, gib = time.time(), invariants.DAY, invariants.GIB

        def growth(*samples):
            with self.store.db:
                self.store.db.execute('DELETE FROM storage_samples')
                self.store.db.executemany('INSERT INTO storage_samples(root,taken,bytes) VALUES (?,?,?)', samples)
                self.store.put('invariant_storage_checked', 0)
            with patch.object(invariants, 'large_tree', return_value=False), patch.object(invariants, 'notice') as notice:
                invariants.check_storage(self.store, now)
            return [call.args[2] for call in notice.call_args_list if call.args[1] == 'root-growth']

        self.assertEqual(growth(('scratch', now - 60, 50 * gib)), [])
        self.assertEqual(growth(('scratch', now - day - 60, 45 * gib), ('scratch', now - 60, 50 * gib)), [])
        self.assertEqual(growth(('results', now - 3 * day, 0), ('results', now - 2 * day, 30 * gib)), [])
        self.assertEqual(growth(('results', now - 2 * day - 60, 0), ('results', now - day - 60, 11 * gib),
                                ('results', now - 60, 26 * gib), ('scratch', now - 60, 50 * gib)),
                         ['Storage roots grew over 10 GiB a day: results (+15.0 GiB/day to 26.0 GiB).'])

    def test_root_growth_combines_multiple_growing_roots_into_one_throttled_notice(self):
        now, day, gib = time.time(), invariants.DAY, invariants.GIB
        with self.store.db:
            self.store.db.executemany('INSERT INTO storage_samples(root,taken,bytes) VALUES (?,?,?)', [
                ('results', now - day - 10, 0), ('results', now - 10, 15 * gib),
                ('scratch', now - day - 10, 0), ('scratch', now - 10, 80 * gib),
                ('worktrees', now - day - 10, 0), ('worktrees', now - 10, 5 * gib),
            ])
        invariants.check_growth(self.store, now)
        invariants.check_growth(self.store, now + 3600)
        expected = 'Storage roots grew over 10 GiB a day: scratch (+80.0 GiB/day to 80.0 GiB), results (+15.0 GiB/day to 15.0 GiB).'
        problems = self.store.db.execute("SELECT detail FROM problems WHERE area='invariants' AND code='root-growth'").fetchall()
        outbox = self.store.db.execute('SELECT text FROM outbox').fetchall()
        self.assertEqual([row['detail'] for row in problems], [expected])
        self.assertEqual([row['text'] for row in outbox], ['Torii alert: ' + expected])
        self.assertLess(expected.index('scratch'), expected.index('results'))

    def test_uncommitted_counts_only_record_files(self):
        import subprocess
        root = self.store.directory / 'records'
        (root / 'chat-1').mkdir(parents=True)
        subprocess.run(['git', 'init', '-q', str(root)], check=True)
        (root / 'chat-1' / '0001').mkdir()
        (root / 'chat-1' / '0001' / 'notes.log').write_text('legacy\n')
        with patch.object(invariants, 'pending_since', return_value=None) as pending:
            invariants.check_git(self.store, time.time())
            (root / 'chat-1' / '0001.md').write_text('record\n')
            invariants.check_git(self.store, time.time())
        self.assertEqual([call.args[2] for call in pending.call_args_list if call.args[1] == 'uncommitted'], [False, True])

    def test_sweep_alert_summarizes_item_counts_and_relative_paths(self):
        now = time.time()
        old = now - invariants.DAY - 10
        cases = [
            ([str(self.store.directory / 'scratch' / 'task-14059')],
             'Periodic cleanup has failed for over a day: cleanup (1 item: scratch/task-14059).'),
            ([str(self.store.directory / 'scratch' / 'task-14059'),
              str(self.store.directory / 'scratch' / 'task-14640')],
             'Periodic cleanup has failed for over a day: cleanup (2 items: scratch/task-14059, scratch/task-14640).'),
            ([str(self.store.directory / 'scratch' / 'task-14059'),
              str(self.store.directory / 'scratch' / 'task-14640'),
              '/Users/secret-owner/private/store/task-99',
              str(self.store.directory / 'worktrees' / 'task-14999')],
             'Periodic cleanup has failed for over a day: cleanup (4 items: scratch/task-14059, scratch/task-14640, task-99, and 1 more).'),
        ]
        for items, expected in cases:
            with self.subTest(count=len(items)):
                with self.store.db:
                    self.store.db.execute('DELETE FROM sweep_failures')
                    self.store.db.executemany(
                        'INSERT INTO sweep_failures(sweep,item,failures,since,failed,retry) VALUES (?,?,9,?,?,?)',
                        [('cleanup', item, old + index, now - 60, now + 60) for index, item in enumerate(items)])
                text = invariants.pending_text(self.store, 'sweep', invariants.DAY, now)
                self.assertEqual(text, expected)
                self.assertNotIn(str(self.store.directory), text)
                self.assertNotIn('/Users/secret-owner', text)
        self.assertEqual(invariants.sweep_item(Mock(directory=str(self.store.directory)),
                                               str(self.store.directory / 'scratch' / 'task-1')), 'scratch/task-1')
