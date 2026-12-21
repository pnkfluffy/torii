import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from coordinator import cleanup, host_os, job_limits, workspaces
from tests import test_worktree_cleanup as fixtures

GB = 1024 ** 3


class JobLimitsTests(unittest.TestCase):
    setUp = fixtures.WorktreeCleanupTests.setUp
    tearDown = fixtures.WorktreeCleanupTests.tearDown
    git = fixtures.WorktreeCleanupTests.git
    call = fixtures.WorktreeCleanupTests.call
    target = fixtures.WorktreeCleanupTests.target
    job = fixtures.WorktreeCleanupTests.job

    def test_worker_idle_alerts_and_progress(self):
        task = self.job(closed=False)
        with self.store.db:
            self.store.db.execute('UPDATE topics SET enabled=1 WHERE id=?', (fixtures.TOPIC,))
            self.store.put('coordinator_home_topic', fixtures.TOPIC)
            self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,status,pid,created,updated)
                VALUES (?,?, 'claude','work','running',999999,?,?)''',
                (task['id'], fixtures.TOPIC, 1000, 1000))
        with patch.object(job_limits, 'child_commands', return_value=['eval loop']):
            self.assertEqual(job_limits.idle_workers(self.store, 8199), 0)
            self.assertEqual(job_limits.idle_workers(self.store, 8200), 1)
            self.assertEqual(job_limits.idle_workers(self.store, 15399), 0)
            self.assertEqual(job_limits.idle_workers(self.store, 15400), 1)
            with self.store.db:
                self.store.db.execute('UPDATE workers SET last_seq=1,updated=15500')
            self.assertEqual(job_limits.idle_workers(self.store, 15500), 0)
            self.assertEqual(job_limits.idle_workers(self.store, 22699), 0)
            self.assertEqual(job_limits.idle_workers(self.store, 22700), 1)
        events, reports = self.notices()
        self.assertEqual(len(events), 3)
        self.assertFalse(reports)
        self.assertIn('job %s' % task['number'], events[0])
        self.assertIn('eval loop', events[0])
        self.assertIn('If it waits on a loop that cannot end, steer it or stop that loop.', events[0])

    def test_worker_idle_survives_reattach_and_old_record(self):
        task = self.job(closed=False)
        with self.store.db:
            self.store.db.execute('UPDATE topics SET enabled=1 WHERE id=?', (fixtures.TOPIC,))
            worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,status,created,updated,last_seq)
                VALUES (?,?,'claude','work','running',1000,2000,3)''', (task['id'], fixtures.TOPIC)).lastrowid
            self.store.put('worker_idle_alerts', {str(worker): {'progress': [3, 2000], 'since': 2000, 'alert': 0}})
            self.store.db.execute('UPDATE workers SET updated=8000 WHERE id=?', (worker,))
        with patch.object(job_limits, 'child_commands', return_value=[]):
            self.assertEqual(job_limits.idle_workers(self.store, 9199), 0)
            self.assertEqual(job_limits.idle_workers(self.store, 9200), 1)
        self.assertEqual(self.store.get('worker_idle_alerts', {})[str(worker)]['since'], 2000)

    def test_worker_idle_skips_waits(self):
        task = self.job(closed=False)
        with self.store.db:
            self.store.db.execute('UPDATE topics SET enabled=1 WHERE id=?', (fixtures.TOPIC,))
            self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,status,created,updated)
                VALUES (?,?,'claude','work','running',1000,1000)''', (task['id'], fixtures.TOPIC))
            self.store.db.execute("INSERT INTO waits(kind,key,topic,ask,created,updated) VALUES ('owner','idle-test',?,'ask',1000,1000)", (fixtures.TOPIC,))
            self.store.db.execute('INSERT INTO wait_jobs(wait,task,created) VALUES (last_insert_rowid(),?,1000)', (task['id'],))
        self.assertEqual(job_limits.idle_workers(self.store, 9000), 0)
        with self.store.db:
            self.store.db.execute("UPDATE waits SET state='cancelled'")
        self.assertEqual(job_limits.idle_workers(self.store, 16199), 0)
        with patch.object(job_limits, 'child_commands', return_value=[]):
            self.assertEqual(job_limits.idle_workers(self.store, 16200), 1)
        for status in ('waiting_for_secret', 'waiting_for_quota', 'waiting_for_owner'):
            with self.store.db:
                self.store.db.execute('UPDATE workers SET status=?', (status,))
            self.assertEqual(job_limits.idle_workers(self.store, 30000), 0)

    def test_child_commands_trim_and_missing_pid(self):
        output = "7 /bin/sh -c . /x/shell-snapshot; eval '" + 'x' * 200 + "'\n" + "7 second\n7 third\n7 fourth\n8 other\n"
        with patch('coordinator.job_limits.subprocess.run') as run:
            run.return_value.stdout = output
            commands = job_limits.child_commands(7)
        self.assertEqual(len(commands), 3)
        self.assertTrue(commands[0].startswith("eval '"))
        self.assertEqual(len(commands[0]), 150)
        with patch('coordinator.job_limits.subprocess.run', side_effect=OSError):
            self.assertEqual(job_limits.child_commands(999999), [])

    def notices(self):
        events = [row['text'] for row in self.store.db.execute("SELECT text FROM messages WHERE kind='event' ORDER BY id")]
        reports = [row['text'] for row in self.store.db.execute("SELECT text FROM outbox WHERE text LIKE 'Storage alarm%' ORDER BY id")]
        return events, reports

    def sampled(self, task, sizes):
        """Each root walk reports sizes[area] for the job's entry and for one part of it."""
        for area in ('scratch', 'results'):
            (self.state / area).mkdir(exist_ok=True)
        name = 'task-%d' % task['id']

        def run(function, root, detail, timeout):
            size = sizes.get(Path(root).name, 0)
            if isinstance(size, Exception):
                raise size
            return {name: size, name + '/big': size}
        return patch.object(job_limits.scan_process, 'run', side_effect=run)

    def test_size_alarm_once_per_ten_gb_of_growth(self):
        with self.store.db:
            self.store.put('coordinator_home_topic', fixtures.TOPIC)
        task = self.job(closed=False)
        sizes = {}
        expected = []
        with self.sampled(task, sizes):
            for day, (scratch, worktree, alarm) in enumerate((
                    (9 * GB, GB - 1, False), (6 * GB, 4.5 * GB, True), (10 * GB, 5 * GB, False),
                    (10 * GB, 10.4 * GB, False), (10 * GB, 10.6 * GB, True),
                    (3 * GB, 2 * GB, False), (9 * GB, 5.9 * GB, False), (9 * GB, 6.1 * GB, True))):
                sizes.update(scratch=scratch, worktrees=worktree)
                self.assertEqual(job_limits.sweep(self.state, now=self.now + day * 86401), int(alarm), (scratch, worktree))
                expected += [alarm]
        events, reports = self.notices()
        self.assertEqual(len(events), expected.count(True))
        self.assertEqual(events, reports)
        self.assertIn('job %s' % task['number'], events[0])
        self.assertIn('"Keep job code"', events[0])
        self.assertIn('project', events[0])
        self.assertIn('10.5 GB in scratch, worktree and results', events[0])
        self.assertIn('scratch/big 6.0 GB, worktrees/big 4.5 GB', events[0])

    def test_results_size_is_noted_and_counts_toward_the_size_alarm(self):
        with self.store.db:
            self.store.put('coordinator_home_topic', fixtures.TOPIC)
        task = self.job(closed=False)
        sizes = {'results': 2 * GB + 1}
        days = iter(range(10))

        def sweep(alarms=0):
            with self.sampled(task, sizes):
                self.assertEqual(job_limits.sweep(self.state, now=self.now + next(days) * 86401), alarms)
            return self.call('tasks.get', task=task['id'])

        result = sweep()
        self.assertEqual(result.data['results_size'], {'gb': 2.0, 'over_2gb': True})
        self.assertIn('Results: 2.0 GB, over 2 GB', result.text)
        sizes['results'] = GB
        result = sweep()
        self.assertEqual(result.data['results_size'], {'gb': 1.0, 'over_2gb': False})
        self.assertIn('Results: 1.0 GB.', result.text)
        self.assertEqual(self.notices(), ([], []))
        sizes['results'] = 11 * GB
        sweep(alarms=1)
        self.assertIn('results/big 11.0 GB', self.notices()[0][0])
        self.call('tasks.update', task=task['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
        self.assertIsNone(sweep().data['results_size'])

    def test_daily_sample_walks_each_root_and_feeds_the_size_alarm(self):
        task = self.job(closed=False)
        scratch = workspaces.scratch(self.store, task['id'], create=True)
        (scratch / 'out').mkdir()
        (scratch / 'out' / 'data.bin').write_bytes(os.urandom(100000))
        rows = 'SELECT root FROM storage_samples ORDER BY root'
        with patch.object(job_limits, 'LIMIT', 50000):
            self.assertEqual(job_limits.sweep(self.state, now=self.now), 1)
            roots = [row[0] for row in self.store.db.execute(rows)]
            self.assertEqual(roots, sorted(area for area, _ in cleanup.roots(self.state)))
            self.assertIn('scratch', roots)
            self.assertIn('scratch/out', self.notices()[0][0])
            self.assertEqual(job_limits.sweep(self.state, now=self.now + 86399), 0)
            self.assertEqual(len(self.store.db.execute(rows).fetchall()), len(roots))
            self.assertEqual(job_limits.sweep(self.state, now=self.now + 86401), 0)
            self.assertEqual(len(self.store.db.execute(rows).fetchall()), 2 * len(roots))
        self.call('tasks.update', task=task['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
        job_limits.sweep(self.state, now=self.now + 86402)
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM job_size_alarms WHERE task=?', (task['id'],)).fetchone())

    def trash_here(self):
        trash = patch('coordinator.host_os.trash_directory', return_value=self.trash)
        trash.start()
        self.addCleanup(trash.stop)

    def test_a_failed_root_records_its_cause_and_skips_job_sizes(self):
        task = self.job(closed=False)
        with self.sampled(task, {'scratch': OSError('fixture size failure'), 'worktrees': 11 * GB}), \
                self.assertLogs('coordinator.problems', 'WARNING'):
            self.assertEqual(job_limits.sweep(self.state), 0)
        [detail] = [row[0] for row in self.store.db.execute("SELECT detail FROM problems WHERE code='storage-sample-failed'")]
        self.assertRegex(detail, r'^item=scratch failures=1 OSError: fixture size failure at test_job_limits\.py:\d+ run')
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT root FROM storage_samples ORDER BY root')],
                         ['results', 'worktrees'])
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM job_results_sizes').fetchone())

    def test_walk_counts_hardlinks_once_and_sparse_files_by_allocation(self):
        root = self.root / 'walk'
        (root / 'job').mkdir(parents=True)
        (root / 'job' / 'out').write_bytes(os.urandom(100000))
        (root / 'data').write_bytes(os.urandom(100000))
        os.link(root / 'data', root / 'link')
        with open(root / 'sparse', 'wb') as handle:
            handle.write(b'x')
            handle.truncate(100 * 1024 ** 2)
        (root / 'job' / 'locked').mkdir()
        (root / 'job' / 'locked' / 'hidden').write_bytes(os.urandom(100000))
        (root / 'job' / 'listed').mkdir()
        (root / 'job' / 'listed' / 'hidden').write_bytes(os.urandom(100000))
        (root / 'job' / 'locked').chmod(0)
        (root / 'job' / 'listed').chmod(0o400)
        sizes = job_limits.walk(str(root), {'job'})
        (root / 'job' / 'locked').chmod(0o700)
        (root / 'job' / 'listed').chmod(0o700)
        self.assertLess(sizes['job/listed'], 100000)
        self.assertGreaterEqual(sizes['job/out'], 100000)
        self.assertLess(sizes['job/locked'], 100000)
        self.assertGreaterEqual(sizes['job'], sizes['job/out'])
        self.assertGreaterEqual(sizes.get('data', 0) + sizes.get('link', 0), 100000)
        self.assertLess(sizes.get('data', 0) + sizes.get('link', 0), 150000)
        self.assertLess(sizes['sparse'], 1024 ** 2)

    @unittest.skipUnless(host_os.linux(), 'reflinks and FS_IOC_FIEMAP are Linux only')
    def test_walk_counts_reflinked_copies_about_once(self):
        root = self.root / 'walk'
        root.mkdir()
        (root / 'a').write_bytes(os.urandom(1024 ** 2))
        if subprocess.run(['cp', '--reflink=always', str(root / 'a'), str(root / 'b')], capture_output=True).returncode:
            self.skipTest('the file system under %s cannot make reflinks' % self.root)
        sizes = job_limits.walk(str(root))
        self.assertGreaterEqual(sizes['a'] + sizes['b'], 1024 ** 2)
        self.assertLess(sizes['a'] + sizes['b'], 1.25 * 1024 ** 2)

    def test_walk_counts_allocated_blocks_off_linux(self):
        root = self.root / 'walk'
        root.mkdir()
        with open(root / 'sparse', 'wb') as handle:
            handle.write(os.urandom(100000))
            handle.truncate(100 * 1024 ** 2)
        with patch.object(host_os, 'SYSTEM', 'darwin'):
            self.assertEqual(job_limits.walk(str(root)), {'sparse': os.stat(root / 'sparse').st_blocks * 512})

    def test_open_paths_lists_open_files(self):
        task = self.job(closed=False)
        scratch = workspaces.scratch(self.store, task['id'], create=True)
        path = scratch / 'held.bin'
        with open(path, 'wb'):
            self.assertIn(str(path.resolve()), job_limits.open_paths(self.state.resolve()))

    def test_path_users_recovers_or_keeps_jobs_after_a_proc_permission_denial(self):
        process = self.root / 'proc-fixture' / '123'
        fd = process / 'fd'
        fd.mkdir(parents=True)
        cmdline = process / 'cmdline'
        cwd = process / 'cwd'
        jobs = {1: [self.state / 'cwd-held'], 2: [self.state / 'fd-held'], 3: [self.state / 'unused']}
        cwd.symlink_to(jobs[1][0])
        (fd / '7').symlink_to(jobs[2][0] / 'open.bin')
        orig_scandir = os.scandir
        orig_stat = Path.stat

        def scandir(path):
            return orig_scandir(process.parent if path == '/proc' else path)

        found = {1: 'process pid 123', 2: 'process pid 123'}
        reason = 'process path use scan failed (PermissionError)'
        keep_all = dict.fromkeys(jobs, reason)
        denied = PermissionError
        for operation, denied_path, remaining in (
            (os.readlink, cwd, {2: found[2]}), (os.listdir, fd, {}),
        ):
            for case, errors, expected, expected_failures, delays in (
                ('immediate retry', (denied,), found, [], []),
                ('delayed retry', (denied,) * 3, found, [], [0.01, 0.02]),
                ('still live', (denied,) * 4, keep_all, [reason], [0.01, 0.02]),
                ('owner changed', (denied,) * 4, {}, [], []),
                ('manager', (denied,) * 4, {}, [], []),
                ('group exited', (denied,) * 4, {}, [], []),
                ('file vanished', (denied, FileNotFoundError), remaining, [], []),
                ('process vanished', (denied, ProcessLookupError), remaining, [], []),
            ):
                with self.subTest(operation=operation.__name__, case=case):
                    cmdline.write_bytes(b'/lib/systemd/systemd\0--user\0' if case == 'manager' else b'/bin/true\0')
                    pending = iter(errors)
                    attempted = False

                    def stat(path, **kwargs):
                        if path == fd and case == 'owner changed' and attempted:
                            return SimpleNamespace(st_uid=os.getuid() + 1)
                        return orig_stat(path, **kwargs)

                    def read(path):
                        nonlocal attempted
                        if path == denied_path:
                            attempted = True
                            error = next(pending, None)
                            if error:
                                raise error(path)
                        return operation(path)

                    failures = []
                    with patch.object(host_os, 'SYSTEM', 'linux'), patch.object(os, 'scandir', side_effect=scandir), \
                            patch.object(Path, 'stat', autospec=True, side_effect=stat), \
                            patch.object(os, operation.__name__, side_effect=read), \
                            patch.object(host_os, '_proc_group_exited', return_value=case == 'group exited'), \
                            patch.object(job_limits, 'systemd_references', return_value=()), \
                            patch.object(host_os.time, 'sleep') as sleep:
                        used = job_limits.path_users(self.state, jobs, failures=failures)
                    self.assertEqual(used, expected)
                    self.assertEqual(failures, expected_failures)
                    self.assertEqual([call.args[0] for call in sleep.call_args_list], delays)

    def test_systemd_keeps_active_or_triggered_units_and_ignores_stale_transients(self):
        transient = self.root / 'transient'
        transient.mkdir()
        for name in ('failed-transient.service', 'unloaded-transient.service', 'running-transient.service'):
            (transient / name).write_text('[Service]\nExecStart=/bin/sh /scratch/watchdog.sh\n')

        def unit(name, active, substate, **fields):
            state = dict(Id=name, Names=name, LoadState='loaded', ActiveState=active, SubState=substate, **fields)
            return '\n'.join('%s=%s' % (key, value) for key, value in state.items())

        def show(systemctl, operation, *args):
            if operation == 'list-unit-files':
                return 'enabled.socket enabled enabled\n'
            return '\n\n'.join((
                unit('failed.service', 'failed', 'failed', ExecStart='/scratch/failed.sh'),
                unit('inactive.service', 'inactive', 'dead', ExecStart='/scratch/inactive.sh'),
                unit('failed-transient.service', 'failed', 'failed', Transient='yes',
                     FragmentPath=transient / 'failed-transient.service'),
                unit('running-transient.service', 'active', 'running', Transient='yes',
                     FragmentPath=transient / 'running-transient.service'),
                unit('active.timer', 'active', 'waiting', Triggers='triggered.service'),
                unit('triggered.service', 'failed', 'failed', ExecStart='/scratch/triggered.sh'),
                unit('watch.path', 'active', 'waiting', Triggers='watch.service failed-transient.service'),
                unit('watch.service', 'inactive', 'dead', WorkingDirectory='/scratch/watch'),
                unit('enabled.socket', 'inactive', 'dead', Triggers='socket.service'),
                unit('socket.service', 'inactive', 'dead', ExecStart='/scratch/socket.sh'),
                unit('disabled.timer', 'inactive', 'dead', Triggers='inactive.service'),
            ))

        with patch.object(host_os, 'systemctl_output', side_effect=show):
            refs = dict(host_os.systemd_live_references('systemctl', (self.root,), transient))
        self.assertEqual(set(refs), {'active.timer', 'triggered.service', 'enabled.socket', 'socket.service',
                                     'watch.path', 'watch.service', 'running-transient.service'})
        self.assertIn('ExecStart=/bin/sh /scratch/watchdog.sh', refs['running-transient.service'])
        self.assertIn('/scratch/triggered.sh', refs['triggered.service'])


    @unittest.skipUnless(host_os.linux(), 'uses Linux procfs')
    def test_open_paths_finds_a_relative_script_argument_under_scratch(self):
        task = self.job(closed=False)
        scratch = workspaces.scratch(self.store, task['id'], create=True)
        script = scratch / 'watch dog.py'
        script.write_text('import time\ntime.sleep(60)\n')
        with subprocess.Popen([sys.executable, str(script.relative_to(self.state))], cwd=self.state) as process:
            try:
                paths = job_limits.open_paths(self.state, owners=True)
                self.assertEqual(paths[str(script)], str(process.pid))
            finally:
                process.terminate()

    def test_sweep_leaves_the_trash_alone(self):
        self.trash_here()
        self.trash.mkdir(exist_ok=True)
        (self.trash / 'torii-trim-task-1-scratch-old').mkdir()
        (self.trash / 'torii-trim-task-1-scratch-old' / 'a.bin').write_bytes(b'x')
        job_limits.sweep(self.state, now=time.time() + 2 * 86400)
        self.assertTrue((self.trash / 'torii-trim-task-1-scratch-old' / 'a.bin').exists())


if __name__ == '__main__':
    unittest.main()
