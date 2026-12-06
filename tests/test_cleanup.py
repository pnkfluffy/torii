import asyncio
from contextlib import contextmanager
import json
import subprocess
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from coordinator import cleanup, sweeps, workspaces
from coordinator.service import Service
from coordinator.updates import KEY as UPDATE_KEY
from coordinator.worker_storage import WorkerStorage
from tests import test_worktree_cleanup as fixtures


class WorkerEndSaveTests(unittest.TestCase):
    setUp = fixtures.WorktreeCleanupTests.setUp
    tearDown = fixtures.WorktreeCleanupTests.tearDown
    git = fixtures.WorktreeCleanupTests.git
    call = fixtures.WorktreeCleanupTests.call
    target = fixtures.WorktreeCleanupTests.target
    commit = fixtures.WorktreeCleanupTests.commit

    def job(self):
        return fixtures.WorktreeCleanupTests.job(self, closed=False)

    def worker(self, task, workspace=None):
        with self.store.db:
            worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,cwd,workspace,status,created,updated)
                VALUES (?,?,?,?,?,?,?,?,?)''', (task['id'], fixtures.TOPIC, 'codex', 'Work', str(self.target(task)),
                                                json.dumps(workspace or {}), 'done', self.now, self.now)).lastrowid
        return dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (worker,)).fetchone())

    def save(self, task, workspace=None):
        return asyncio.run(cleanup.save(self.store, self.worker(self.store.task_get(task['id']), workspace)))

    def ref(self, task):
        task = self.store.task_get(task['id'])
        return self.git('rev-parse', '--verify', '--quiet', cleanup.saved_ref(task), check=False).stdout.strip()

    def files(self, commit):
        return self.git('ls-tree', '-r', '--name-only', commit).stdout.split()

    def test_a_save_holds_changed_and_untracked_files_and_chains_every_earlier_save(self):
        task = self.job()
        target = self.target(task)
        (target / 'README.md').write_text('changed\n')
        (target / 'new.txt').write_text('new\n')
        (target / '.env').write_text('SECRET=1\n')
        (target / 'cert.pem').write_text('pem\n')
        first = self.save(task)
        self.assertEqual(first, self.ref(task))
        self.assertEqual(sorted(self.files(first)), ['.gitignore', 'README.md', 'nested/keep.txt', 'new.txt'])
        self.assertEqual(self.git('show', first + ':README.md').stdout, 'changed\n')
        self.assertIn('Left out: cert.pem', self.git('log', '-1', '--format=%B', first).stdout)
        self.assertEqual(self.save(task), first)
        dropped = self.commit(target, 'dropped later\n')
        second = self.save(task)
        self.git('reset', '-q', '--hard', self.base, cwd=target)
        (target / 'other.txt').write_text('other\n')
        third = self.save(task)
        self.assertEqual(self.git('rev-parse', third + '^1', third + '^2').stdout.split(), [self.base, second])
        self.assertEqual(self.git('rev-parse', second + '^1', second + '^2').stdout.split(), [dropped, first])
        self.git('reflog', 'expire', '--expire=now', '--all')
        self.git('gc', '-q', '--prune=now')
        self.assertEqual(self.git('merge-base', '--is-ancestor', dropped, third, check=False).returncode, 0)

    def test_a_clean_tree_pins_head_and_a_scratch_worker_saves_nothing(self):
        task = self.job()
        self.assertIsNone(self.save(task, {'scratch': True}))
        self.assertEqual(self.ref(task), '')
        saved = self.save(task)
        self.assertEqual(self.git('rev-parse', saved + '^1', saved + '^{tree}').stdout.split(),
                         [self.base, self.git('rev-parse', self.base + '^{tree}').stdout.strip()])

    def test_worker_end_records_script_refs_before_the_git_save(self):
        task = self.job()
        target = self.target(task)
        scratch = self.state / 'scratch' / target.name
        (scratch / 'run.sh').write_text('cat /tmp/results/task-90/trace.txt results/%s/own.txt' % target.name)
        (scratch / 'README.md').write_text('results/task-91/ignored.md')
        cache = scratch / 'node_modules'
        cache.mkdir()
        (cache / 'dependency.js').write_text('results/task-92/ignored.txt')
        (target / 'build.py').write_text('source = "scratch/task-93/data.json"')
        (target / 'symlink.sh').symlink_to(scratch / 'README.md')
        twin = self.state / workspaces.COW_FOLDER / target.name
        twin.mkdir(parents=True)
        (twin / 'stale.sh').write_text('results/task-94/stale.txt')

        with patch.object(cleanup, 'save_task', AsyncMock(side_effect=ValueError('broken'))):
            with self.assertRaisesRegex(ValueError, 'broken'):
                self.save(task)
        statement = 'SELECT ref FROM task_refs WHERE task=? ORDER BY ref'
        refs = [row[0] for row in self.store.db.execute(statement, (task['id'],))]
        self.assertEqual(refs, ['results/task-90/trace.txt', 'scratch/task-93/data.json'])
        self.assertEqual(self.save(task), self.ref(task))
        self.assertEqual([row[0] for row in self.store.db.execute(statement, (task['id'],))], refs)

    def test_scratch_worker_records_script_refs_without_a_git_save(self):
        task = self.call('tasks.create', title='Work in scratch').data
        scratch = self.state / 'scratch' / ('task-%d' % task['id'])
        (scratch / 'run').write_text('#!/bin/sh\ncat results/task-90/trace.txt')
        (scratch / 'run').chmod(0o755)
        self.assertIsNone(self.save(task, {'scratch': True}))
        self.assertEqual(self.ref(task), '')
        self.assertEqual(self.store.db.execute('SELECT ref FROM task_refs WHERE task=?', (task['id'],)).fetchone()[0],
                         'results/task-90/trace.txt')
        self.call('tasks.update', task=task['id'], status='done', delivered='Closed in test.', decisions='none', open='none')
        (scratch / 'closed.py').write_text('path = "results/task-91/not-held.txt"')
        self.save(task, {'scratch': True})
        refs = self.store.db.execute('SELECT ref FROM task_refs WHERE task=?', (task['id'],))
        self.assertEqual([row[0] for row in refs], ['results/task-90/trace.txt'])

    def test_worker_storage_retries_a_busy_repository(self):
        task = self.job()
        worker = self.worker(task)
        (self.target(task) / 'retry.txt').write_text('saved after the lock cleared')
        lock = cleanup.repository_lock
        attempted = []

        @contextmanager
        def busy_once(directory, repository):
            if attempted:
                with lock(directory, repository):
                    yield
                return
            attempted.append(repository)
            with lock(directory, repository), lock(directory, repository, wait=0):
                yield

        with patch.object(cleanup, 'repository_lock', side_effect=busy_once):
            asyncio.run(WorkerStorage(self.store).save(worker))
        self.assertTrue(self.ref(task), 'worker-end checkpoint is missing')
        self.assertIsNone(self.store.db.execute(
            "SELECT 1 FROM problems WHERE code='save-failed' AND worker=?", (worker['id'],)).fetchone())

    def test_worker_storage_retries_a_git_add_timeout(self):
        task = self.job()
        worker = self.worker(task)
        (self.target(task) / 'retry.txt').write_text('saved after git add recovered')
        run = subprocess.run
        attempts = []

        def run_with_timeout(argv, *args, **options):
            if argv[:4] == ['git', '-C', str(self.target(task)), 'add']:
                attempts.append(argv[3])
                if len(attempts) == 1:
                    raise subprocess.TimeoutExpired(argv, options['timeout'])
            return run(argv, *args, **options)

        with patch.object(cleanup.subprocess, 'run', side_effect=run_with_timeout):
            asyncio.run(WorkerStorage(self.store).save(worker))
        saved = self.ref(task)
        self.assertTrue(saved, 'worker-end checkpoint is missing')
        self.assertEqual(self.git('show', saved + ':retry.txt').stdout, 'saved after git add recovered')
        self.assertEqual(len(attempts), 2)
        self.assertIsNone(self.store.db.execute(
            "SELECT 1 FROM problems WHERE code='save-failed' AND worker=?", (worker['id'],)).fetchone())

    def test_worker_storage_save_reports_a_failure(self):
        task = self.job()
        worker = self.worker(task)
        storage = WorkerStorage(self.store)
        with patch.object(cleanup, 'save', AsyncMock(side_effect=ValueError('broken'))) as save:
            asyncio.run(storage.save(worker))
            save.assert_awaited_once()
        row = self.store.db.execute("SELECT task,worker FROM problems WHERE area='worker' AND code='save-failed'").fetchone()
        self.assertEqual(tuple(row), (task['id'], worker['id']))


class RuleTests(unittest.TestCase):
    setUp = fixtures.WorktreeCleanupTests.setUp
    tearDown = fixtures.WorktreeCleanupTests.tearDown
    git = fixtures.WorktreeCleanupTests.git
    call = fixtures.WorktreeCleanupTests.call
    target = fixtures.WorktreeCleanupTests.target
    registrations = fixtures.WorktreeCleanupTests.registrations

    def job(self, closed=False, days=0, status='done'):
        task = fixtures.WorktreeCleanupTests.job(self, closed=False)
        with self.store.db:
            if closed:
                self.store.db.execute('UPDATE tasks SET status=?,updated=? WHERE id=?', (status, self.now - days * 86400, task['id']))
                self.store.db.execute('UPDATE task_iterations SET closed=? WHERE task=?', (self.now - days * 86400, task['id']))
            else:
                self.store.db.execute('UPDATE tasks SET updated=? WHERE id=?', (self.now - days * 86400, task['id']))
        return self.store.task_get(task['id'])

    def folder(self, area, name):
        path = self.state / area / name
        path.mkdir(parents=True, exist_ok=True)
        (path / 'file.txt').write_text('x' * 10)
        return path

    def worker(self, task, status, days=0):
        with self.store.db:
            self.store.db.execute("""INSERT INTO workers(task,topic,provider,prompt,cwd,status,created,updated)
                VALUES (?,?,?,?,?,?,?,?)""", (task['id'], fixtures.TOPIC, 'codex', 'Work', str(self.target(task)), status,
                                              self.now - days * 86400, self.now - days * 86400))

    def refer(self, holder, ref):
        with self.store.db:
            self.store.db.execute('INSERT INTO task_refs(task,ref,added) VALUES (?,?,?)', (holder['id'], ref, self.now))

    def verdicts(self, now=None):
        report = asyncio.run(cleanup.sweep(self.store, now=now or self.now))
        self.assertEqual(json.loads(cleanup.report_path(self.store).read_text()), json.loads(json.dumps(report)))
        return {row['path']: row for row in report['rows']}

    def test_the_rule_deletes_folders_whose_owner_is_gone_and_keeps_the_rest(self):
        busy = self.job()
        self.worker(busy, 'running')
        idle = self.job(days=3)
        self.worker(idle, 'done', days=3)
        recent = self.job()
        self.worker(recent, 'done')
        closed = self.job(closed=True, days=20)
        named = self.job(closed=True, days=20)
        parts = self.job(closed=True, days=20)
        young = self.job(closed=True, days=2)
        (self.target(closed) / 'work.txt').write_text('unsaved\n')
        for task in (busy, idle, closed, named, parts, young):
            self.folder('results', 'task-%d' % task['id'])
            self.folder('scratch', 'task-%d' % task['id'])
        self.folder('scratch', 'topic-' + fixtures.TOPIC)
        self.folder('scratch', 'topic-gone')
        self.folder('worktrees', 'task-%d-sibling' % idle['id'])
        self.folder('results', 'notes')
        self.refer(busy, 'results/task-%d/' % named['id'])
        self.refer(busy, 'results/task-%d/proof' % parts['id'])
        self.refer(closed, 'results/task-%d' % young['id'])
        rows = self.verdicts()
        def verdict(path):
            return rows[path]['verdict'], rows[path]['reason']
        r = lambda task: 'results/task-%d' % task['id']
        s = lambda task: 'scratch/task-%d' % task['id']
        w = lambda task: 'worktrees/task-%d' % task['id']
        self.assertEqual(verdict(s(busy)), ('keep', 'worker %d is running' % self.store.db.execute(
            "SELECT id FROM workers WHERE task=? AND status='running'", (busy['id'],)).fetchone()[0]))
        self.assertEqual(verdict(s(idle)), ('delete', 'the job has no live work'))
        self.assertEqual(verdict('worktrees/task-%d-sibling' % idle['id'])[0], 'delete')
        self.assertEqual(verdict('scratch/topic-' + fixtures.TOPIC), ('keep', 'job %d of the chat is open' % busy['id']))
        self.assertEqual(verdict('scratch/topic-gone'), ('delete', 'the chat has no open job'))
        self.assertEqual(verdict(r(busy)), ('keep', 'the job is open'))
        self.assertEqual(verdict(r(closed)), ('delete', 'closed 20 days ago'))
        self.assertEqual(verdict(r(named)), ('keep', 'job %d references results/task-%d' % (busy['id'], named['id'])))
        self.assertEqual(verdict(r(parts)), ('keep', 'job %d references results/task-%d/proof' % (busy['id'], parts['id'])))
        self.assertEqual(verdict(r(young)), ('keep', 'closed 2 days ago'))
        self.assertEqual(verdict('results/notes'), ('keep', 'no owner record names this folder'))
        self.assertEqual(verdict(w(busy))[0], 'keep')
        self.assertEqual(verdict(w(recent)), ('keep', 'work 0 h ago'))
        self.assertEqual(verdict(w(idle)), ('delete', 'no live worker for 72 h'))
        self.assertEqual(verdict(w(closed)), ('delete', 'the round is done'))
        self.assertEqual(self.git('show', rows[w(closed)]['saved'] + ':work.txt').stdout, 'unsaved\n')
        self.assertEqual(rows[r(closed)]['bytes'], 10)
        for path, row in rows.items():
            self.assertEqual((self.state / path).exists(), row['verdict'] == 'keep', path)
            self.assertEqual(bool(row.get('deleted')), row['verdict'] == 'delete', path)
        self.assertNotIn(str(self.target(closed)), self.registrations())
        self.assertIn(str(self.target(busy)), self.registrations())
        self.assertEqual(cleanup.stages(self.state), [])
        self.assertIn('Cleanup deleted results/task-%d (10 bytes): closed 20 days ago.' % closed['id'],
                      self.store.task_get(closed['id'])['notes'])

    def test_old_results_keep_small_top_level_markdown_and_delete_bulk_once(self):
        task = self.job(closed=True, days=20)
        path = self.state / 'results' / ('task-%d' % task['id'])
        path.mkdir(parents=True, exist_ok=True)
        kept = {'REPORT.md': b'report\r\n', 'notes.MD': b'x' * (1024 * 1024)}
        for name, contents in kept.items():
            (path / name).write_bytes(contents)
        (path / 'huge.md').write_bytes(b'x' * (1024 * 1024 + 1))
        (path / 'link.md').symlink_to('REPORT.md')
        (path / 'shot.png').write_bytes(b'image')
        round_path = path / 'rounds' / '0'
        round_path.mkdir(parents=True)
        (round_path / 'data.bin').write_bytes(b'bulk')
        (round_path / 'report.md').write_text('nested report')
        relative = str(path.relative_to(self.state))

        first = self.verdicts()[relative]
        self.assertTrue(first['deleted'])
        self.assertTrue(path.is_dir(), 'the folder must stay with its Markdown reports')
        self.assertEqual({entry.name: entry.read_bytes() for entry in path.iterdir()}, kept)
        self.assertEqual(first['bytes'], 1024 * 1024 + 1 + len(b'imagebulknested report'))
        notes = self.store.task_get(task['id'])['notes']
        self.assertEqual(notes.count('Cleanup deleted bulk from ' + relative + ' ('), 1)
        with patch.object(workspaces, 'delete_tree', new_callable=AsyncMock) as delete:
            second = self.verdicts(now=self.now + cleanup.INTERVAL)[relative]
        self.assertEqual(second['verdict'], 'keep')
        self.assertNotIn('deleted', second)
        delete.assert_not_awaited()
        self.assertEqual(cleanup.stages(self.state), [])
        self.assertEqual(self.store.task_get(task['id'])['notes'], notes)

    def test_old_results_without_small_top_level_markdown_delete_the_whole_folder(self):
        paths = [self.state / 'results' / ('task-%d' % self.job(closed=True, days=20)['id']) for _ in range(2)]
        bulk, empty = paths
        (bulk / 'nested.md').mkdir(parents=True)
        (bulk / 'nested.md' / 'report.md').write_text('nested report')
        (bulk / 'huge.md').write_bytes(b'x' * (1024 * 1024 + 1))
        (bulk / 'link.md').symlink_to('missing')
        empty.mkdir(exist_ok=True)
        rows = self.verdicts()
        for path in paths:
            self.assertTrue(rows[str(path.relative_to(self.state))]['deleted'])
            self.assertFalse(path.exists())

    def test_old_results_referenced_by_a_live_job_keep_the_report_and_bulk(self):
        task = self.job(closed=True, days=20)
        holder = self.job()
        path = self.folder('results', 'task-%d' % task['id'])
        (path / 'REPORT.md').write_text('report')
        relative = str(path.relative_to(self.state))
        self.refer(holder, relative + '/file.txt')
        row = self.verdicts()[relative]
        self.assertEqual(row['verdict'], 'keep')
        self.assertIn('references', row['reason'])
        self.assertEqual((path / 'REPORT.md').read_text(), 'report')
        self.assertEqual((path / 'file.txt').read_text(), 'x' * 10)

    def test_old_results_a_process_uses_keep_the_report_and_bulk(self):
        task = self.job(closed=True, days=20)
        path = self.folder('results', 'task-%d' % task['id'])
        (path / 'REPORT.md').write_text('report')
        with (path / 'file.txt').open():
            row = self.verdicts()[str(path.relative_to(self.state))]
        self.assertEqual(row['verdict'], 'keep')
        self.assertEqual((path / 'REPORT.md').read_text(), 'report')
        self.assertEqual((path / 'file.txt').read_text(), 'x' * 10)

    def test_an_interrupted_results_bulk_delete_finishes_on_the_next_pass(self):
        task = self.job(closed=True, days=20)
        path = self.folder('results', 'task-%d' % task['id'])
        (path / 'REPORT.md').write_text('report')
        with patch.object(workspaces, 'delete_tree', new=AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                self.verdicts()
        stage, = cleanup.stages(self.state)
        self.assertEqual([entry.name for entry in stage.iterdir()], ['file.txt'])
        row = self.verdicts()[str(path.relative_to(self.state))]
        self.assertEqual(row['verdict'], 'keep')
        self.assertFalse(stage.exists())
        self.assertEqual((path / 'REPORT.md').read_text(), 'report')

    def test_a_scratch_folder_another_live_job_references_stays(self):
        holder = self.job()
        self.worker(holder, 'running')
        idle = self.job(days=3)
        self.folder('scratch', 'task-%d' % idle['id'])
        self.refer(holder, 'scratch/task-%d/clone' % idle['id'])
        self.refer(idle, 'scratch/task-%d' % idle['id'])
        row = self.verdicts()['scratch/task-%d' % idle['id']]
        self.assertEqual((row['verdict'], row['reason']), ('keep', 'job %d references scratch/task-%d/clone' % (holder['id'], idle['id'])))
        self.assertTrue((self.state / row['path']).is_dir())

    def test_a_scratch_clone_with_commits_on_no_remote_stays(self):
        idle = self.job(days=3)
        scratch = self.folder('scratch', 'task-%d' % idle['id'])
        self.git('clone', '-q', self.project, scratch / 'clone')
        self.git('init', '-q', scratch / 'local')
        self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-q', '--allow-empty', '-m', 'fixture', cwd=scratch / 'local')
        row = self.verdicts()['scratch/task-%d' % idle['id']]
        self.assertEqual(row['verdict'], 'delete')
        self.assertFalse(scratch.exists())
        scratch = self.folder('scratch', 'task-%d' % idle['id'])
        self.git('clone', '-q', self.project, scratch / 'clone')
        self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-q', '--allow-empty', '-m', 'only here', cwd=scratch / 'clone')
        row = self.verdicts()['scratch/task-%d' % idle['id']]
        self.assertEqual((row['verdict'], row['reason']), ('keep', 'task-%d/clone has commits on no remote' % idle['id']))
        self.assertTrue((scratch / 'clone').is_dir())

    def test_a_spawn_in_progress_defers_the_delete(self):
        idle = self.job(days=3)
        scratch = self.folder('scratch', 'task-%d' % idle['id'])
        with workspaces.job_lock(self.state, idle['id'], RuntimeError('spawn fixture')):
            row = self.verdicts()['scratch/task-%d' % idle['id']]
        self.assertEqual(row['verdict'], 'keep')
        self.assertIn('SaveDeferred', row['reason'])
        self.assertTrue(scratch.is_dir())

    def test_a_work_tree_with_a_nested_git_repo_is_kept(self):
        for separate in (False, True):
            with self.subTest(separate_git_dir=separate):
                task = self.job(days=3)
                target = self.target(task)
                nested = target / 'nested' / 'vendor-clone'
                git_dir = self.state / 'vendor-git'
                options = ('--separate-git-dir', git_dir) if separate else ()
                self.git('init', '-q', *options, nested)
                (nested / 'only.txt').write_text('nested work\n')
                self.git('add', 'only.txt', cwd=nested)
                self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-q', '-m', 'local only', cwd=nested)
                head = self.git('rev-parse', 'HEAD', cwd=nested).stdout.strip()

                row = self.verdicts()[str(target.relative_to(self.state))]
                self.assertEqual(row['verdict'], 'keep')
                self.assertIn('nested Git repository', row['reason'])
                self.assertNotIn('saved', row)
                self.assertIn(str(target), self.registrations())
                self.assertEqual((nested / '.git').is_file(), separate)
                self.assertEqual(self.git('rev-parse', 'HEAD', cwd=nested).stdout.strip(), head)
                self.assertEqual(self.git('show', head + ':only.txt', cwd=nested).stdout, 'nested work\n')
                self.assertEqual((nested / 'only.txt').read_text(), 'nested work\n')

    def test_a_work_tree_is_kept_when_its_save_would_leave_out_untracked_files(self):
        for name, content in (('service.key', b'not a real key\n'), ('dataset.bin', b'x' * 4096)):
            with self.subTest(name=name):
                task = self.job(days=3)
                target = self.target(task)
                path = target / name
                path.write_bytes(content)
                (target / 'notes.txt').write_text('untracked work\n')
                with patch.object(cleanup, 'UNTRACKED_LIMIT', 1024):
                    row = self.verdicts()[str(target.relative_to(self.state))]

                self.assertEqual(row['verdict'], 'keep')
                self.assertFalse(row.get('deleted'))
                self.assertIn('untracked files', row['reason'])
                self.assertIn(name, row['reason'])
                self.assertIn(str(target), self.registrations())
                self.assertEqual(path.read_bytes(), content)
                self.assertEqual((target / 'notes.txt').read_text(), 'untracked work\n')
                ref = self.git('rev-parse', '--verify', '--quiet', cleanup.saved_ref(task), check=False)
                self.assertEqual(ref.stdout, '')
                problem = self.store.db.execute("SELECT detail FROM problems WHERE area='cleanup' AND code='cleanup-failed' "
                                                "AND instr(detail, ?) > 0", (str(target),)).fetchone()
                self.assertIsNotNone(problem)
                self.assertIn(name, problem[0])

    def test_an_evicted_tree_comes_back_with_its_saved_work_on_the_next_rebuild(self):
        task = self.job(days=3)
        target = self.target(task)
        (target / 'README.md').write_text('edited\n')
        (target / 'new.txt').write_text('untracked\n')
        (target / 'nested' / 'keep.txt').unlink()
        row = self.verdicts()['worktrees/task-%d' % task['id']]
        self.assertTrue(row['deleted'])
        self.assertFalse(target.exists())
        asyncio.run(workspaces.prepare_task_workspace(self.project, self.state, task['id'], saved_cwd=task['worktree'],
                                                      store=self.store))
        self.assertEqual((target / 'README.md').read_text(), 'edited\n')
        self.assertEqual((target / 'new.txt').read_text(), 'untracked\n')
        self.assertFalse((target / 'nested' / 'keep.txt').exists())
        self.assertEqual(self.git('rev-parse', 'HEAD', cwd=target).stdout.strip(), self.base)
        self.assertIn('?? new.txt', self.git('status', '--porcelain', cwd=target).stdout)
        self.assertIn('Restored the saved work tree %s.' % row['saved'], self.store.task_get(task['id'])['notes'])

    def test_an_evicted_tree_on_another_branch_comes_back_on_that_branch(self):
        for commits in (0, 1):
            with self.subTest(commits=commits):
                task = self.job(days=3)
                target = self.target(task)
                branch = 'topic-%d' % task['id']
                self.git('switch', '-qc', branch, cwd=target)
                for index in range(commits):
                    (target / 'topic.txt').write_text('commit %d\n' % index)
                    self.git('add', 'topic.txt', cwd=target)
                    self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-qm', 'topic', cwd=target)
                head = self.git('rev-parse', 'HEAD', cwd=target).stdout.strip()
                (target / 'new.txt').write_text('untracked\n')
                self.assertTrue(self.verdicts()['worktrees/task-%d' % task['id']]['deleted'])
                asyncio.run(workspaces.prepare_task_workspace(self.project, self.state, task['id'],
                                                              saved_cwd=task['worktree'], store=self.store))
                self.assertEqual(self.git('branch', '--show-current', cwd=target).stdout.strip(), branch)
                self.assertEqual(self.git('rev-parse', 'HEAD', cwd=target).stdout.strip(), head)
                self.assertEqual((target / 'new.txt').read_text(), 'untracked\n')

    def test_a_save_from_before_the_rule_rebuilds_on_the_one_branch_at_its_head(self):
        task = self.job(days=3)
        target = self.target(task)
        self.git('switch', '-qc', 'legacy-topic', cwd=target)
        (target / 'topic.txt').write_text('legacy\n')
        self.git('add', 'topic.txt', cwd=target)
        self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-qm', 'legacy', cwd=target)
        head = self.git('rev-parse', 'HEAD', cwd=target).stdout.strip()
        self.git('update-ref', 'refs/torii/saved/task-%d/0/head' % task['id'], head)
        self.git('worktree', 'remove', '--force', target)
        self.assertEqual(cleanup.saved_branch(task['id'], self.project), 'legacy-topic')
        asyncio.run(workspaces.prepare_task_workspace(self.project, self.state, task['id'], saved_cwd=task['worktree'],
                                                      store=self.store))
        self.assertEqual(self.git('branch', '--show-current', cwd=target).stdout.strip(), 'legacy-topic')
        self.git('branch', 'other-at-head', head)
        self.assertIsNone(cleanup.saved_branch(task['id'], self.project))

    def test_a_legacy_save_at_the_job_branch_head_rebuilds_on_the_job_branch(self):
        task = self.job(days=3)
        target = self.target(task)
        head = self.git('rev-parse', 'HEAD', cwd=target).stdout.strip()
        self.assertEqual(self.git('branch', '--show-current', cwd=target).stdout.strip(),
                         'torii/task-%d' % task['id'])
        base_branch = self.git('branch', '--show-current').stdout.strip()
        self.assertEqual(self.git('rev-parse', base_branch).stdout.strip(), head)
        self.git('update-ref', 'refs/torii/saved/task-%d/0/head' % task['id'], head)
        self.assertTrue(self.verdicts()['worktrees/task-%d' % task['id']]['deleted'])

        self.assertIsNone(cleanup.saved_branch(task['id'], self.project))
        asyncio.run(workspaces.prepare_task_workspace(self.project, self.state, task['id'], saved_cwd=task['worktree'],
                                                      store=self.store))

        self.assertEqual(self.git('branch', '--show-current', cwd=target).stdout.strip(),
                         'torii/task-%d' % task['id'])

    def test_a_moved_branch_head_records_the_saved_work_it_skipped(self):
        task = self.job(days=3)
        target = self.target(task)
        (target / 'new.txt').write_text('untracked\n')
        row = self.verdicts()[str(target.relative_to(self.state))]
        self.assertTrue(row['deleted'])
        branch = 'refs/heads/torii/task-%d' % task['id']
        moved = self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit-tree', branch + '^{tree}',
                         '-p', branch, '-m', 'moved').stdout.strip()
        self.git('update-ref', branch, moved)

        asyncio.run(workspaces.prepare_task_workspace(self.project, self.state, task['id'], saved_cwd=task['worktree'],
                                                      store=self.store))

        ref = cleanup.saved_ref(task)
        note = self.store.task_get(task['id'])['notes'].splitlines()[-1]
        self.assertIn(ref, note)
        self.assertIn('branch head moved', note)
        problem = self.store.db.execute("SELECT code,detail FROM problems WHERE area='cleanup' AND task=?",
                                        (task['id'],)).fetchone()
        self.assertEqual(tuple(problem), ('restore-skipped', note))
        self.assertEqual(self.git('rev-parse', 'HEAD', cwd=target).stdout.strip(), moved)
        self.assertFalse((target / 'new.txt').exists())
        self.assertEqual(self.git('rev-parse', ref).stdout.strip(), row['saved'])
        self.assertEqual(self.git('show', ref + ':new.txt').stdout, 'untracked\n')

    def test_the_report_first_records_results_text_written_just_before_it(self):
        holder = self.job()
        old = self.job(closed=True, days=20)
        self.folder('results', 'task-%d' % old['id'])
        (self.folder('results', 'task-%d' % holder['id']) / 'look-back.md').write_text(
            'Evidence: results/task-%d/file.txt' % old['id'])
        row = self.verdicts()['results/task-%d' % old['id']]
        self.assertEqual((row['verdict'], row['reason']),
                         ('keep', 'job %d references results/task-%d/file.txt' % (holder['id'], old['id'])))

    def test_a_twin_tree_stays_even_when_the_recorded_tree_is_evicted(self):
        task = self.job(closed=True)
        target = self.target(task)
        twin = self.state / workspaces.COW_FOLDER / target.name
        twin.parent.mkdir()
        self.git('worktree', 'add', '--detach', twin, self.base)
        (twin / 'only-in-cow.txt').write_text('unsaved twin content')
        rows = self.verdicts()
        twin_row = rows[str(twin.relative_to(self.state))]
        self.assertEqual(twin_row['verdict'], 'keep')
        self.assertEqual(twin_row['reason'], "not the job's recorded tree")
        self.assertNotIn('saved', twin_row)
        recorded = rows[str(target.relative_to(self.state))]
        self.assertTrue(recorded['deleted'])
        self.assertNotIn('only-in-cow.txt', self.git('ls-tree', '-r', '--name-only', recorded['saved']).stdout)
        self.assertTrue((twin / 'only-in-cow.txt').is_file())

    def test_a_timed_out_pass_counts_due_items_and_resumes_with_them(self):
        self.folder('results', 'first')
        self.folder('results', 'second')
        deferred = self.folder('results', 'third')
        clock = SimpleNamespace(time=lambda: self.now, monotonic=lambda: 0)
        judge = cleanup.judge

        async def slow(*args):
            clock.monotonic = lambda: cleanup.BUDGET
            return await judge(*args)

        sweeps.failed(self.store, 'cleanup', deferred, ValueError('try later'), 'cleanup', {})
        with patch.object(cleanup, 'time', clock), patch.object(sweeps, 'time', clock):
            with patch.object(cleanup, 'judge', slow):
                first = asyncio.run(cleanup.sweep(self.store, now=self.now))
            self.assertEqual([row['path'] for row in first['rows']], ['results/first'])
            self.assertEqual((first['skipped_for_time'], first['skipped_for_limit']), (1, 0))
            clock.monotonic = lambda: 0
            clock.time = lambda: self.now + cleanup.INTERVAL
            with patch.object(cleanup, 'LIMIT', 1):
                second = asyncio.run(cleanup.sweep(self.store, now=self.now + cleanup.INTERVAL))
            self.assertEqual([row['path'] for row in second['rows']], ['results/second'])
            self.assertEqual((second['skipped_for_time'], second['skipped_for_limit']), (0, 1))
            third = asyncio.run(cleanup.sweep(self.store, now=self.now + 2 * cleanup.INTERVAL))
            self.assertEqual([row['path'] for row in third['rows']], ['results/third'])
            self.assertEqual((third['skipped_for_time'], third['skipped_for_limit']), (0, 0))
            fourth = asyncio.run(cleanup.sweep(self.store, now=self.now + 3 * cleanup.INTERVAL))
            self.assertEqual([row['path'] for row in fourth['rows']], ['results/first', 'results/second', 'results/third'])

    def test_a_tree_that_cannot_be_saved_is_kept(self):
        task = self.job(closed=True, days=1)
        with patch.object(cleanup, 'save_locked', side_effect=ValueError('locked')):
            rows = self.verdicts()
        row = rows['worktrees/task-%d' % task['id']]
        self.assertEqual((row['verdict'], row['reason']), ('keep', 'the delete failed: ValueError: locked'))
        self.assertTrue(self.target(task).is_dir())
        self.assertIn(str(self.target(task)), self.registrations())

    def test_the_service_applies_the_rule_only_outside_an_update_watch(self):
        service = Service.__new__(Service)
        service.store = self.store
        storage = SimpleNamespace(reconcile=AsyncMock(side_effect=asyncio.CancelledError()))
        update = {'phase': 'tools', 'old': 'before', 'target': 'after'}
        with self.store.db:
            self.store.put(UPDATE_KEY, update)
        with patch('coordinator.worker_storage.storage_for', return_value=storage), \
                patch.object(workspaces, 'CLEANUP_INTERVAL', 0), \
                patch('coordinator.job_limits.sweep', return_value=False), \
                patch.object(cleanup, 'sweep', new=AsyncMock()) as rule:
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(service.worktree_cleanup_loop())
            rule.assert_not_awaited()
            with self.store.db:
                self.store.put(UPDATE_KEY, {**update, 'phase': 'updated'})
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(service.worktree_cleanup_loop())
            rule.assert_awaited_once_with(self.store)

    def test_a_crashed_delete_is_finished_by_the_next_pass(self):
        stage = self.folder('scratch', cleanup.STAGE + 'task-1-abcd')
        self.verdicts()
        self.assertFalse(stage.exists())


if __name__ == '__main__':
    unittest.main()
