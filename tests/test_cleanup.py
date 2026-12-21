import asyncio
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import tempfile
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

    def refer(self, holder, ref, added=None):
        with self.store.db:
            self.store.db.execute('INSERT INTO task_refs(task,ref,added) VALUES (?,?,?)',
                                  (holder['id'], ref, self.now if added is None else added))

    def verdicts(self, now=None):
        report = asyncio.run(cleanup.sweep(self.store, now=now or self.now))
        self.assertEqual(json.loads(cleanup.report_path(self.store).read_text()), json.loads(json.dumps(report)))
        return {row['path']: row for row in report['rows']}

    def local(self, clone, message='only here'):
        self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-q', '--allow-empty', '-m', message, cwd=clone)
        return self.git('rev-parse', 'HEAD', cwd=clone).stdout.strip()

    def unpushed(self, scratch):
        self.git('clone', '-q', self.project, scratch / 'clone')
        return self.local(scratch / 'clone')

    def bundles(self, task):
        folder = self.state / 'results' / ('task-%d' % task['id']) / 'unpushed'
        return sorted(folder.iterdir()) if folder.is_dir() else []

    def recovered(self, bundle, remote=None):
        copy = Path(tempfile.mkdtemp(dir=self.root)) / 'copy'
        self.git('clone', '-q', remote or self.project, copy)
        heads = self.git('bundle', 'list-heads', bundle, cwd=copy).stdout.split()
        if self.git('fetch', bundle, 'refs/*:refs/recovered/*', cwd=copy, check=False).returncode:
            return []
        if 'HEAD' in heads:
            self.git('fetch', bundle, 'HEAD:refs/recovered/HEAD', cwd=copy)
        return self.git('for-each-ref', '--format=%(objectname)', 'refs/recovered/', cwd=copy).stdout.split()

    def settled_scratch(self):
        task = self.job(closed=True, days=3)
        scratch = self.folder('scratch', 'task-%d' % task['id'])
        return task, scratch, self.unpushed(scratch)

    LATER = 30 * 86400

    def age(self, path, days):
        """Date path and everything under it days before the sweep at now + LATER. Their ctime stays at now."""
        stamp = self.now + self.LATER - days * 86400
        for current, folders, files in os.walk(path, topdown=False):
            for name in folders + files:
                os.utime(os.path.join(current, name), (stamp, stamp), follow_symlinks=False)
        os.utime(path, (stamp, stamp), follow_symlinks=False)
        return path

    def test_another_tree_of_a_job_goes_48_hours_after_the_job_closes(self):
        settled = self.job(closed=True, days=3)
        recent = self.job(closed=True, days=1)
        running = self.job()
        trees = {task['id']: self.folder(area, 'task-%d-x' % task['id']) for task, area in (
            (settled, workspaces.COW_FOLDER), (recent, workspaces.COW_FOLDER), (running, 'worktrees'))}
        rows = self.verdicts()
        reasons = {task: (rows[str(path.relative_to(self.state))]['verdict'], rows[str(path.relative_to(self.state))]['reason'])
                   for task, path in trees.items()}
        self.assertEqual(reasons, {settled['id']: ('delete', 'closed 72 h ago'), recent['id']: ('keep', 'closed 24 h ago'),
                                   running['id']: ('keep', 'the job is open')})
        self.assertFalse(trees[settled['id']].exists())
        self.assertTrue(trees[recent['id']].is_dir())
        self.assertTrue(trees[running['id']].is_dir())

    def test_a_settled_other_tree_bundles_its_nested_clone(self):
        task = self.job(closed=True, days=3)
        tree = self.folder(workspaces.COW_FOLDER, 'task-%d-review' % task['id'])
        commit = self.unpushed(tree)
        self.assertTrue(self.verdicts()[str(tree.relative_to(self.state))]['deleted'])
        self.assertFalse(tree.exists())
        bundle, = self.bundles(task)
        self.assertIn(commit, self.recovered(bundle))
        self.assertIn('Saved unpushed commits in results/task-%d/unpushed: %s.' % (task['id'], bundle.name),
                      self.store.task_get(task['id'])['notes'])

    def detached(self, tree):
        """Add tree as a linked worktree of the project and commit on its detached HEAD, which no ref reaches."""
        tree.parent.mkdir(parents=True, exist_ok=True)
        self.git('worktree', 'add', '-q', '--detach', tree, self.base)
        return self.local(tree, 'detached work')

    def verdicts_with_store(self, store):
        maker = SimpleNamespace(trees_root=lambda: store)
        optional = cleanup.extension.optional
        with patch.object(cleanup.extension, 'optional', side_effect=lambda name: maker if name == 'tree_maker' else optional(name)):
            return self.verdicts()

    def test_a_settled_linked_tree_bundles_its_detached_commit_that_no_ref_reaches(self):
        task = self.job(closed=True, days=3)
        store = self.root / 'store'
        other, stored = self.state / workspaces.COW_FOLDER / ('task-%d-review' % task['id']), store / ('task-%d-x' % task['id'])
        commits = {self.detached(other), self.detached(stored)}
        with patch.object(cleanup.host_os, 'open_paths', return_value={}):
            rows = self.verdicts_with_store(store)
        self.assertTrue(rows[str(other.relative_to(self.state))]['deleted'], rows[str(other.relative_to(self.state))])
        self.assertTrue(rows[str(stored)]['deleted'], rows[str(stored)])
        self.git('worktree', 'prune')
        self.git('gc', '-q', '--prune=now')
        self.assertEqual([commit for commit in commits if not self.git('cat-file', '-e', commit, check=False).returncode], [])
        for bundle in self.bundles(task):
            self.git('bundle', 'verify', '-q', bundle)
            self.git('fetch', '-q', bundle, 'HEAD:refs/recovered/' + bundle.stem)
        self.assertEqual(set(self.git('for-each-ref', '--format=%(objectname)', 'refs/recovered/').stdout.split()), commits)

    def test_a_settled_linked_tree_whose_head_a_ref_reaches_or_names_no_commit_writes_no_bundle(self):
        task = self.job(closed=True, days=3)
        trees = [self.state / workspaces.COW_FOLDER / ('task-%d-%s' % (task['id'], name)) for name in ('branch', 'ref', 'unborn')]
        self.git('worktree', 'add', '-q', '-b', 'side', trees[0], self.base)
        self.local(trees[0], 'on a branch')
        self.git('update-ref', 'refs/torii/kept', self.detached(trees[1]))
        self.git('worktree', 'add', '-q', '--detach', trees[2], self.base)
        self.git('symbolic-ref', 'HEAD', 'refs/heads/unborn', cwd=trees[2])
        rows = self.verdicts()
        self.assertTrue(all(rows[str(tree.relative_to(self.state))]['deleted'] for tree in trees))
        self.assertEqual(self.bundles(task), [])

    def test_a_scratch_linked_tree_with_a_detached_commit_on_no_ref_stays_until_the_job_settles(self):
        task = self.job(closed=True, days=1)
        self.detached(self.state / 'scratch' / ('task-%d' % task['id']) / 'tree')
        row = self.verdicts()['scratch/task-%d' % task['id']]
        self.assertEqual((row['verdict'], row['reason']), ('keep', 'task-%d/tree has commits on no remote' % task['id']))

    def test_a_twin_tree_of_a_settled_job_goes_and_the_save_records_the_recorded_tree(self):
        task = self.job(closed=True, days=3)
        target = self.target(task)
        (target / 'only-in-recorded.txt').write_text('recorded work')
        twin = self.state / workspaces.COW_FOLDER / target.name
        twin.parent.mkdir()
        self.git('worktree', 'add', '--detach', twin, self.base)
        (twin / 'only-in-cow.txt').write_text('twin content')
        rows = self.verdicts()
        self.assertTrue(rows[str(twin.relative_to(self.state))]['deleted'])
        self.assertFalse(twin.exists())
        recorded = rows[str(target.relative_to(self.state))]
        self.assertTrue(recorded['deleted'])
        self.assertEqual(self.git('rev-parse', cleanup.saved_ref(task)).stdout.strip(), recorded['saved'])
        files = self.git('ls-tree', '-r', '--name-only', recorded['saved']).stdout.split()
        self.assertIn('only-in-recorded.txt', files)
        self.assertNotIn('only-in-cow.txt', files)

    def test_an_entry_nobody_owns_goes_7_days_after_its_last_change(self):
        old = self.age(self.folder('scratch', 'notes-old'), 8)
        young = self.age(self.folder('scratch', 'notes-young'), 6)
        touched = self.age(self.folder('scratch', 'notes-touched'), 8)
        self.age(touched / 'file.txt', 1)
        orphan_job = self.age(self.folder('scratch', 'task-99999'), 8)
        topic = self.age(self.folder('worktrees', 'topic-gone'), 8)
        loose = self.state / 'worktrees' / 'stray.log'
        loose.write_text('stray')
        self.age(loose, 8)
        fresh_loose = self.state / 'scratch' / 'fresh.log'
        fresh_loose.write_text('fresh')
        self.age(fresh_loose, 6)
        report = self.state / 'worktrees' / 'HANDOFF.md'
        report.write_text('handoff')
        self.age(report, 30)
        rows = self.verdicts(now=self.now + self.LATER)
        self.assertEqual(rows['worktrees/HANDOFF.md']['reason'], 'a loose Markdown report stays')
        self.assertEqual(report.read_text(), 'handoff')
        expected = {old: ('delete', 8), young: ('keep', 6), touched: ('keep', 1), orphan_job: ('delete', 8),
                    topic: ('delete', 8), loose: ('delete', 8), fresh_loose: ('keep', 6)}
        for path, (verdict, days) in expected.items():
            row = rows[str(path.relative_to(self.state))]
            self.assertEqual((row['owner'], row['verdict'], row['reason']), (None, verdict, 'no owner, changed %d days ago' % days))
            self.assertEqual(os.path.lexists(path), verdict == 'keep', path)
        self.assertEqual(cleanup.stages(self.state), [])

    def test_old_results_nobody_owns_keep_top_level_markdown_and_lose_bulk(self):
        path = self.folder('results', 'notes')
        (path / 'REPORT.md').write_text('report')
        (path / 'rounds').mkdir()
        (path / 'rounds' / 'data.bin').write_bytes(b'bulk')
        self.age(path, 8)
        row = self.verdicts(now=self.now + self.LATER)[str(path.relative_to(self.state))]
        self.assertTrue(row['deleted'])
        self.assertEqual([entry.name for entry in path.iterdir()], ['REPORT.md'])

    def test_an_entry_moved_in_with_old_times_counts_from_its_arrival(self):
        path = self.folder('scratch', 'moved-in')
        stamp = self.now - 30 * 86400
        for entry in (path / 'file.txt', path):
            os.utime(entry, (stamp, stamp))
        row = self.verdicts()['scratch/moved-in']
        self.assertEqual((row['verdict'], row['reason']), ('keep', 'no owner, changed 0 days ago'))
        self.assertTrue(self.verdicts(now=self.now + 8 * 86400)['scratch/moved-in'].get('deleted'))

    def test_a_loose_file_named_for_a_job_follows_the_job(self):
        live = self.job()
        self.worker(live, 'running')
        recent = self.job(closed=True, days=1)
        settled = self.job(closed=True, days=3)
        files = {}
        for task in (live, recent, settled):
            files[task['id']] = self.state / 'scratch' / ('task-%d-unit.log' % task['id'])
            files[task['id']].write_text('log')
        rows = self.verdicts()
        for task, (verdict, reason) in ((live, ('keep', 'worker')), (recent, ('keep', 'closed 24 h ago')),
                                        (settled, ('delete', 'closed 72 h ago'))):
            row = rows['scratch/task-%d-unit.log' % task['id']]
            self.assertEqual((row['owner'], row['verdict']), ('job %d' % task['id'], verdict), row)
            self.assertTrue(row['reason'].startswith(reason), row['reason'])
            self.assertEqual(files[task['id']].exists(), verdict == 'keep')

    def test_an_entry_a_live_process_uses_stays(self):
        orphan = self.age(self.folder('scratch', 'notes'), 8)
        task = self.job(closed=True, days=3)
        scratch = self.folder('scratch', 'task-%d' % task['id'])
        with (orphan / 'file.txt').open(), (scratch / 'file.txt').open():
            rows = self.verdicts(now=self.now + self.LATER)
        for path in (orphan, scratch):
            row = rows[str(path.relative_to(self.state))]
            self.assertEqual((row['verdict'], row['reason']), ('keep', 'a live process uses it'))
            self.assertEqual((path / 'file.txt').read_text(), 'x' * 10)

    def test_a_settled_recorded_tree_is_evicted_without_files_the_strict_save_refuses(self):
        settled = self.job(closed=True, days=3)
        waiting = self.job(days=3)
        with self.store.db:
            self.store.db.execute("UPDATE tasks SET status='waiting' WHERE id=?", (waiting['id'],))
        for task in (settled, waiting):
            (self.target(task) / 'dataset.bin').write_bytes(b'x' * 4096)
            (self.target(task) / 'notes.txt').write_text('untracked work\n')
        with patch.object(cleanup, 'UNTRACKED_LIMIT', 1024):
            rows = self.verdicts()
        evicted = rows['worktrees/task-%d' % settled['id']]
        self.assertTrue(evicted['deleted'])
        self.assertFalse(self.target(settled).exists())
        self.assertEqual(self.git('ls-tree', '-r', '--name-only', evicted['saved']).stdout.split(),
                         ['.gitignore', 'README.md', 'nested/keep.txt', 'notes.txt'])
        self.assertIn('Left out: dataset.bin.', self.store.task_get(settled['id'])['notes'])
        refused = rows['worktrees/task-%d' % waiting['id']]
        self.assertEqual(refused['verdict'], 'keep')
        self.assertIn('untracked files', refused['reason'])
        self.assertEqual((self.target(waiting) / 'dataset.bin').read_bytes(), b'x' * 4096)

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
        young = self.job(closed=True, days=0.5)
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
        self.assertEqual(verdict('worktrees/task-%d-sibling' % idle['id']), ('keep', 'the job is open'))
        self.assertEqual(verdict('scratch/topic-' + fixtures.TOPIC), ('keep', 'job %d of the chat is open' % busy['id']))
        self.assertEqual(verdict('scratch/topic-gone'), ('delete', 'the chat has no open job'))
        self.assertEqual(verdict(r(busy)), ('keep', 'the job is open'))
        self.assertEqual(verdict(r(closed)), ('delete', 'closed 20 days ago'))
        self.assertEqual(verdict(r(named)), ('keep', 'job %d references results/task-%d' % (busy['id'], named['id'])))
        self.assertEqual(verdict(r(parts)), ('keep', 'job %d references results/task-%d/proof' % (busy['id'], parts['id'])))
        self.assertEqual(verdict(r(young)), ('keep', 'closed 0 days ago'))
        self.assertEqual(verdict('results/notes'), ('keep', 'no owner, changed 0 days ago'))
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

    def test_results_bulk_goes_24_hours_after_the_job_closes_and_only_then(self):
        def results(task):
            path = self.folder('results', 'task-%d' % task['id'])
            (path / 'REPORT.md').write_text('report')
            return path
        old = results(self.job(closed=True, days=25 / 24))
        young = results(self.job(closed=True, days=23 / 24))
        running = results(self.job(days=3))
        waiting = self.job(days=3)
        with self.store.db:
            self.store.db.execute("UPDATE tasks SET status='waiting' WHERE id=?", (waiting['id'],))
        parked = results(waiting)
        self.verdicts()
        self.assertEqual(sorted(entry.name for entry in old.iterdir()), ['REPORT.md'])
        for path in (young, running, parked):
            self.assertEqual(sorted(entry.name for entry in path.iterdir()), ['REPORT.md', 'file.txt'])

    def test_a_chat_close_starts_the_24_hours_at_the_drop_not_at_an_older_wait(self):
        task = self.job(closed=True, days=5, status='dropped')
        with self.store.db:
            self.store.db.execute('UPDATE tasks SET updated=? WHERE id=?', (self.now - 3600, task['id']))
        path = self.folder('results', 'task-%d' % task['id'])
        (path / 'REPORT.md').write_text('report')
        self.verdicts()
        self.assertEqual(sorted(entry.name for entry in path.iterdir()), ['REPORT.md', 'file.txt'])
        self.verdicts(now=self.now + 86400)
        self.assertEqual(sorted(entry.name for entry in path.iterdir()), ['REPORT.md'])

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

    def referenced_results(self, ref, age):
        task = self.job(closed=True, days=20)
        holder = self.job()
        path = self.folder('results', 'task-%d' % task['id'])
        (path / 'REPORT.md').write_text('report')
        self.refer(holder, 'results/task-%d/%s' % (task['id'], ref), added=self.now - age)
        return holder, path

    def listing(self, path):
        return sorted(entry.name for entry in path.iterdir())

    def test_a_ref_recorded_over_48_hours_ago_to_long_closed_results_keeps_nothing(self):
        _, path = self.referenced_results('file.txt', 3 * 86400)
        self.assertTrue(self.verdicts()[str(path.relative_to(self.state))].get('deleted'))
        self.assertEqual(self.listing(path), ['REPORT.md'])
        self.assertEqual((path / 'REPORT.md').read_text(), 'report')

    def test_a_fresh_ref_keeps_long_closed_results_for_48_hours(self):
        holder, path = self.referenced_results('file.txt', 3600)
        relative = str(path.relative_to(self.state))
        row = self.verdicts()[relative]
        self.assertEqual((row['verdict'], row['reason']), ('keep', 'job %d references %s/file.txt' % (holder['id'], relative)))
        self.assertEqual(self.listing(path), ['REPORT.md', 'file.txt'])
        self.assertTrue(self.verdicts(now=self.now + 49 * 3600)[relative].get('deleted'))
        self.assertEqual(self.listing(path), ['REPORT.md'])

    def test_a_fresh_ref_to_a_retained_report_keeps_no_bulk_and_one_to_the_bulk_does(self):
        _, report = self.referenced_results('REPORT.md', 3600)
        _, bulk = self.referenced_results('file.txt', 3600)
        rows = self.verdicts()
        self.assertTrue(rows[str(report.relative_to(self.state))].get('deleted'))
        self.assertEqual(self.listing(report), ['REPORT.md'])
        self.assertEqual(rows[str(bulk.relative_to(self.state))]['verdict'], 'keep')
        self.assertEqual(self.listing(bulk), ['REPORT.md', 'file.txt'])

    def test_an_old_ref_holds_scratch_until_48_hours_after_the_job_closes(self):
        holder = self.job()
        settled = self.job(closed=True, days=3)
        recent = self.job(closed=True, days=1)
        for task in (settled, recent):
            self.folder('scratch', 'task-%d' % task['id'])
            self.refer(holder, 'scratch/task-%d/file.txt' % task['id'], added=self.now - 10 * 86400)
        rows = self.verdicts()
        self.assertEqual(rows['scratch/task-%d' % settled['id']]['verdict'], 'delete')
        self.assertFalse((self.state / 'scratch' / ('task-%d' % settled['id'])).exists())
        recent_path = 'scratch/task-%d' % recent['id']
        self.assertEqual((rows[recent_path]['verdict'], rows[recent_path]['reason']),
                         ('keep', 'job %d references %s/file.txt' % (holder['id'], recent_path)))
        self.assertTrue((self.state / recent_path).is_dir())
        self.assertTrue(self.verdicts(now=self.now + 25 * 3600)[recent_path].get('deleted'))
        self.assertFalse((self.state / recent_path).exists())

    def test_an_old_ref_to_the_scratch_of_an_unclosed_job_never_expires(self):
        holder = self.job()
        idle = self.job(days=3)
        self.folder('scratch', 'task-%d' % idle['id'])
        self.refer(holder, 'scratch/task-%d/file.txt' % idle['id'], added=self.now - 30 * 86400)
        for now in (self.now, self.now + 30 * 86400):
            row = self.verdicts(now=now)['scratch/task-%d' % idle['id']]
            self.assertEqual((row['verdict'], row['reason']),
                             ('keep', 'job %d references scratch/task-%d/file.txt' % (holder['id'], idle['id'])))
        self.assertTrue((self.state / 'scratch' / ('task-%d' % idle['id'])).is_dir())

    def test_a_scratch_clone_with_commits_on_no_remote_stays_while_the_job_is_live_or_closed_under_48_hours(self):
        idle = self.job(days=3)
        scratch = self.folder('scratch', 'task-%d' % idle['id'])
        self.git('clone', '-q', self.project, scratch / 'clone')
        self.git('init', '-q', scratch / 'local')
        self.local(scratch / 'local', 'fixture')
        row = self.verdicts()['scratch/task-%d' % idle['id']]
        self.assertEqual(row['verdict'], 'delete')
        self.assertFalse(scratch.exists())
        waiting = self.job(days=3)
        with self.store.db:
            self.store.db.execute("UPDATE tasks SET status='waiting' WHERE id=?", (waiting['id'],))
        recent = self.job(closed=True, days=1)
        for task in (idle, waiting, recent):
            self.unpushed(self.folder('scratch', 'task-%d' % task['id']))
        rows = self.verdicts()
        for task in (idle, waiting, recent):
            row = rows['scratch/task-%d' % task['id']]
            self.assertEqual((row['verdict'], row['reason']), ('keep', 'task-%d/clone has commits on no remote' % task['id']))
            self.assertTrue((self.state / row['path'] / 'clone').is_dir())
            self.assertEqual(self.bundles(task), [])

    def test_a_scratch_clone_is_bundled_48_hours_after_the_job_closes_and_the_folder_goes(self):
        task, scratch, commit = self.settled_scratch()
        row = self.verdicts()['scratch/task-%d' % task['id']]
        self.assertTrue(row['deleted'])
        self.assertFalse(scratch.exists())
        bundle, = self.bundles(task)
        self.git('bundle', 'verify', '-q', bundle)
        self.assertIn(commit, self.recovered(bundle))
        self.assertIn('Saved unpushed commits in results/task-%d/unpushed: %s.' % (task['id'], bundle.name),
                      self.store.task_get(task['id'])['notes'])

    def test_the_recovery_commands_fetch_a_detached_head(self):
        task = self.job(closed=True, days=3)
        scratch = self.folder('scratch', 'task-%d' % task['id'])
        self.git('clone', '-q', self.project, scratch / 'clone')
        self.git('checkout', '-q', '--detach', cwd=scratch / 'clone')
        commit = self.local(scratch / 'clone')
        self.assertTrue(self.verdicts()['scratch/task-%d' % task['id']]['deleted'])
        bundle, = self.bundles(task)
        self.assertIn(commit, self.recovered(bundle))

    def test_a_clone_whose_only_local_history_is_a_tag_waits_48_hours_and_goes_without_a_bundle(self):
        tree = self.git('rev-parse', self.base + '^{tree}').stdout.strip()
        tagged = self.git('commit-tree', tree, '-p', self.base, '-m', 'tagged').stdout.strip()
        self.git('tag', 'v1', tagged)
        for days, kept in ((1, True), (3, False)):
            with self.subTest(days=days):
                task = self.job(closed=True, days=days)
                scratch = self.folder('scratch', 'task-%d' % task['id'])
                self.git('clone', '-q', self.project, scratch / 'clone')
                self.assertEqual(self.git('rev-parse', 'v1^{commit}', cwd=scratch / 'clone').stdout.strip(), tagged)
                row = self.verdicts()['scratch/task-%d' % task['id']]
                self.assertEqual(scratch.exists(), kept)
                self.assertEqual(row['verdict'], 'keep' if kept else 'delete')
                self.assertEqual(self.bundles(task), [])

    def test_a_bundle_that_fails_any_check_keeps_the_scratch_folder(self):
        real = cleanup.git

        def broken(step):
            def run(cwd, *args, **options):
                if args[:2] == ('bundle', 'unbundle') == ('bundle', step):
                    draft = Path(args[2])
                    draft.write_bytes(draft.read_bytes()[:draft.stat().st_size // 2])
                elif args[:2] == ('bundle', step):
                    raise RuntimeError('%s fixture' % step)
                return real(cwd, *args, **options)
            return run

        for step in ('create', 'verify', 'unbundle'):
            with self.subTest(step=step):
                task, scratch, commit = self.settled_scratch()
                with patch.object(cleanup, 'git', broken(step)):
                    row = self.verdicts()['scratch/task-%d' % task['id']]
                self.assertEqual(row['verdict'], 'keep')
                self.assertIn('the delete failed', row['reason'])
                self.assertEqual(self.git('rev-parse', 'HEAD', cwd=scratch / 'clone').stdout.strip(), commit)
                self.assertEqual(self.bundles(task), [])

    def test_a_clone_git_cannot_read_is_kept_in_the_grace_and_named_when_it_goes(self):
        for days, kept in ((1, True), (3, False)):
            with self.subTest(days=days):
                task = self.job(closed=True, days=days)
                scratch = self.folder('scratch', 'task-%d' % task['id'])
                (scratch / 'broken' / '.git').mkdir(parents=True)
                (scratch / 'broken' / '.git' / 'HEAD').write_text('ref: refs/heads/main\n')
                (scratch / 'junk').mkdir()
                (scratch / 'junk' / '.git').write_bytes(b'gitdir: /nonexistent\0\xff garbage')
                row = self.verdicts()['scratch/task-%d' % task['id']]
                self.assertEqual(scratch.exists(), kept)
                self.assertEqual(self.bundles(task), [])
                if kept:
                    self.assertEqual(row['reason'], 'task-%d/broken has commits on no remote' % task['id'])
                else:
                    self.assertIn('Git could not read scratch/task-%d/broken.' % task['id'],
                                  self.store.task_get(task['id'])['notes'])

    def test_a_git_failure_that_is_not_a_broken_repository_keeps_the_scratch_folder(self):
        run = subprocess.run

        def failing(code, stderr, retry):
            def fixture(argv, *args, **options):
                if 'rev-list' in argv and ('--ignore-missing' in argv) == retry:
                    if code is None:
                        raise subprocess.TimeoutExpired(argv, options['timeout'])
                    return subprocess.CompletedProcess(argv, code, b'', stderr)
                return run(argv, *args, **options)
            return fixture

        faults = [(-9, b''), (-9, b'fatal: bad object HEAD\n'), (None, b''), (128, b'fatal: Out of memory, malloc failed\n'),
                  (128, b"fatal: unable to access '.git/config': Permission denied\n"),
                  (128, b'fatal: Input/output error\n'), (128, b'fatal: Too many open files\n')]
        for retry in (False, True):
            for code, stderr in faults:
                with self.subTest(retry=retry, code=code, stderr=stderr):
                    task, scratch, commit = self.settled_scratch()
                    if retry:
                        (scratch / 'clone' / '.git' / 'refs' / 'broken').write_text('1' * 40 + '\n')
                    with patch.object(cleanup.subprocess, 'run', failing(code, stderr, retry)):
                        row = self.verdicts()['scratch/task-%d' % task['id']]
                    self.assertEqual(row['verdict'], 'keep')
                    self.assertIn('the delete failed', row['reason'])
                    self.assertEqual(self.git('rev-parse', 'HEAD', cwd=scratch / 'clone').stdout.strip(), commit)
                    self.assertEqual(self.bundles(task), [])
                    self.assertNotIn('Git could not read', self.store.task_get(task['id'])['notes'] or '')

    def test_a_broken_config_included_from_outside_the_clone_keeps_the_folder(self):
        task, scratch, commit = self.settled_scratch()
        config = self.root / 'outside config'
        config.write_text('[broken\n')
        self.git('config', 'include.path', config, cwd=scratch / 'clone')
        row = self.verdicts()['scratch/task-%d' % task['id']]
        self.assertEqual(row['verdict'], 'keep')
        self.assertNotIn('Git could not read', self.store.task_get(task['id'])['notes'] or '')
        config.write_text('')
        self.assertEqual(self.git('rev-parse', 'HEAD', cwd=scratch / 'clone').stdout.strip(), commit)

    def test_a_part_of_a_clone_this_user_cannot_read_keeps_the_scratch_folder(self):
        for name in ('object', 'refs', 'config'):
            with self.subTest(denied=name):
                task, scratch, commit = self.settled_scratch()
                store = scratch / 'clone' / '.git'
                denied = {'object': store / 'objects' / commit[:2] / commit[2:], 'refs': store / 'refs' / 'heads',
                          'config': store / 'config'}[name]
                mode = denied.stat().st_mode
                denied.chmod(0)
                try:
                    with patch.object(cleanup.os, 'geteuid', return_value=os.geteuid() + 1):
                        row = self.verdicts()['scratch/task-%d' % task['id']]
                finally:
                    denied.chmod(mode)
                self.assertEqual(row['verdict'], 'keep')
                self.assertIn('the delete failed', row['reason'])
                self.assertEqual(self.git('rev-parse', 'HEAD', cwd=scratch / 'clone').stdout.strip(), commit)
                self.assertEqual(self.bundles(task), [])
                self.assertNotIn('Git could not read', self.store.task_get(task['id'])['notes'] or '')

    def test_a_broken_user_git_config_does_not_make_a_clone_unreadable(self):
        task, scratch, commit = self.settled_scratch()
        config = self.root / 'broken-gitconfig'
        config.write_text('[broken\n')
        with patch.dict(cleanup.os.environ, GIT_CONFIG_GLOBAL=str(config)):
            self.assertTrue(self.verdicts()['scratch/task-%d' % task['id']]['deleted'])
        bundle, = self.bundles(task)
        self.assertIn(commit, self.recovered(bundle))
        self.assertNotIn('Git could not read', self.store.task_get(task['id'])['notes'])

    def test_inherited_git_directories_do_not_redirect_the_bundle(self):
        empty = self.root / 'empty'
        empty.mkdir()
        for name, path in [('GIT_OBJECT_DIRECTORY', empty), ('GIT_COMMON_DIR', self.project / '.git')]:
            with self.subTest(name=name):
                task, scratch, commit = self.settled_scratch()
                with patch.dict(os.environ, {name: str(path)}):
                    self.assertTrue(self.verdicts()['scratch/task-%d' % task['id']]['deleted'])
                bundles = self.bundles(task)
                self.assertEqual(len(bundles), 1)
                self.assertIn(commit, self.recovered(bundles[0]))

    def test_a_clone_that_borrows_objects_is_unreadable_only_when_their_store_went_with_the_folder(self):
        cases = ('healthy', 'denied', 'pack folder', 'pack file', 'loose folder', 'loose file', 'gone outside', 'gone inside')
        for name in cases:
            with self.subTest(store=name):
                task = self.job(closed=True, days=3)
                scratch = self.folder('scratch', 'task-%d' % task['id'])
                source = (scratch if name == 'gone inside' else self.root) / ('library-%d' % task['id'])
                self.git('init', '-q', source)
                base = self.local(source, 'library base')
                objects = source / '.git' / 'objects'
                if name.startswith('pack'):
                    self.git('repack', '-adq', cwd=source)
                self.git('clone', '-q', '--shared', source, scratch / 'borrower')
                commit = self.local(scratch / 'borrower', 'only in the borrower')
                if name == 'healthy':
                    self.assertTrue(self.verdicts()['scratch/task-%d' % task['id']]['deleted'])
                    bundle, = self.bundles(task)
                    self.assertIn(commit, self.recovered(bundle, source))
                    continue
                if name.startswith('gone'):
                    shutil.rmtree(source)
                    row = self.verdicts()['scratch/task-%d' % task['id']]
                else:
                    denied = {'denied': objects, 'pack folder': objects / 'pack',
                              'pack file': next((objects / 'pack').glob('*.pack'), None),
                              'loose folder': objects / base[:2], 'loose file': objects / base[:2] / base[2:]}[name]
                    mode = denied.stat().st_mode
                    denied.chmod(0)
                    try:
                        row = self.verdicts()['scratch/task-%d' % task['id']]
                    finally:
                        denied.chmod(mode)
                if name == 'gone inside':
                    self.assertTrue(row['deleted'])
                    self.assertIn('Git could not read scratch/task-%d/borrower.' % task['id'],
                                  self.store.task_get(task['id'])['notes'])
                else:
                    self.assertEqual(row['verdict'], 'keep')
                    self.assertIn('the delete failed', row['reason'])
                    self.assertEqual(self.git('rev-parse', 'HEAD', cwd=scratch / 'borrower').stdout.strip(), commit)
                    self.assertNotIn('Git could not read', self.store.task_get(task['id'])['notes'] or '')

    def test_a_link_in_a_git_directory_keeps_the_scratch_folder(self):
        task, scratch, commit = self.settled_scratch()
        refs = scratch / 'clone' / '.git' / 'refs'
        (refs / 'heads').rename(self.root / 'heads')
        (refs / 'heads').symlink_to(self.root / 'heads', target_is_directory=True)
        row = self.verdicts()['scratch/task-%d' % task['id']]
        self.assertEqual(row['verdict'], 'keep')
        self.assertIn('the delete failed', row['reason'])
        self.assertTrue((scratch / 'clone' / '.git' / 'objects' / commit[:2] / commit[2:]).is_file())
        self.assertEqual(self.bundles(task), [])

    def test_a_pipe_in_a_git_directory_does_not_hang_the_pass_and_the_commit_is_saved(self):
        task, scratch, commit = self.settled_scratch()
        os.mkfifo(scratch / 'clone' / '.git' / 'refs' / 'pipe')
        with patch.object(workspaces, 'GIT_TIMEOUT', 5):
            self.assertTrue(self.verdicts()['scratch/task-%d' % task['id']]['deleted'])
        bundle, = self.bundles(task)
        self.assertIn(commit, self.recovered(bundle))

    def test_a_chat_close_starts_the_48_hours_at_the_drop_not_at_an_older_wait(self):
        task = self.job(closed=True, days=5, status='dropped')
        with self.store.db:
            self.store.db.execute('UPDATE tasks SET updated=? WHERE id=?', (self.now - 86400, task['id']))
        scratch = self.folder('scratch', 'task-%d' % task['id'])
        self.unpushed(scratch)
        row = self.verdicts()['scratch/task-%d' % task['id']]
        self.assertEqual((row['verdict'], row['reason']), ('keep', 'task-%d/clone has commits on no remote' % task['id']))
        self.assertEqual(self.bundles(task), [])
        self.assertTrue(self.verdicts(now=self.now + 86400 + cleanup.INTERVAL)['scratch/task-%d' % task['id']]['deleted'])
        self.assertEqual(len(self.bundles(task)), 1)

    def test_a_submodule_with_an_unpushed_commit_is_bundled_from_its_own_git_directory(self):
        task, scratch, _ = self.settled_scratch()
        source = self.root / 'library'
        self.git('init', '-q', source)
        self.local(source, 'library base')
        self.git('-c', 'protocol.file.allow=always', 'submodule', 'add', '-q', source, 'sub', cwd=scratch / 'clone')
        self.assertTrue((scratch / 'clone' / 'sub' / '.git').is_file())
        commit = self.local(scratch / 'clone' / 'sub', 'library work')
        self.assertTrue(self.verdicts()['scratch/task-%d' % task['id']]['deleted'])
        self.assertFalse(scratch.exists())
        found = [bundle for bundle in self.bundles(task) if commit in self.recovered(bundle, source)]
        self.assertEqual(len(found), 1)
        self.assertEqual(len(self.bundles(task)), 2)

    def test_a_clone_with_a_dangling_ref_bundles_its_intact_commit(self):
        task, scratch, commit = self.settled_scratch()
        (scratch / 'clone' / '.git' / 'refs' / 'broken').mkdir()
        (scratch / 'clone' / '.git' / 'refs' / 'broken' / 'x').write_text('1' * 40 + '\n')
        row = self.verdicts()['scratch/task-%d' % task['id']]
        self.assertTrue(row.get('deleted'), row)
        self.assertFalse(scratch.exists())
        bundle, = self.bundles(task)
        self.assertIn(commit, self.recovered(bundle))

    def test_a_folder_the_walk_cannot_list_keeps_the_scratch_folder_and_writes_no_bundle(self):
        task, scratch, commit = self.settled_scratch()
        locked = scratch / 'locked'
        hidden = self.unpushed(locked)
        locked.chmod(0)
        try:
            with patch.object(cleanup.os, 'geteuid', return_value=os.geteuid() + 1):
                row = self.verdicts()['scratch/task-%d' % task['id']]
        finally:
            locked.chmod(0o700)
        self.assertEqual(row['verdict'], 'keep')
        self.assertIn('the delete failed: PermissionError', row['reason'])
        self.assertEqual(self.git('rev-parse', 'HEAD', cwd=scratch / 'clone').stdout.strip(), commit)
        self.assertEqual(self.git('rev-parse', 'HEAD', cwd=locked / 'clone').stdout.strip(), hidden)
        self.assertEqual(self.bundles(task), [])

    def test_a_clone_the_host_denies_access_to_keeps_the_scratch_folder(self):
        task, scratch, commit = self.settled_scratch()
        store = scratch / 'clone' / '.git'
        store.chmod(0)
        try:
            with patch.object(cleanup.os, 'geteuid', return_value=os.geteuid() + 1):
                row = self.verdicts()['scratch/task-%d' % task['id']]
        finally:
            store.chmod(0o700)
        self.assertEqual(row['verdict'], 'keep')
        self.assertIn('the delete failed: PermissionError', row['reason'])
        self.assertEqual(self.git('rev-parse', 'HEAD', cwd=scratch / 'clone').stdout.strip(), commit)
        self.assertNotIn('Git could not read', self.store.task_get(task['id'])['notes'] or '')

    def test_a_symlink_on_the_way_to_the_bundle_folder_keeps_the_scratch_folder_and_writes_nothing_through_it(self):
        holder = self.job()
        for name in ('results', 'unpushed'):
            with self.subTest(link=name):
                task, scratch, _ = self.settled_scratch()
                outside = self.root / ('outside-' + name)
                outside.mkdir()
                results = self.state / 'results' / ('task-%d' % task['id'])
                results.mkdir(parents=True, exist_ok=True)
                if name == 'results':
                    shutil.rmtree(results)
                    results.symlink_to(outside, target_is_directory=True)
                else:
                    (results / 'unpushed').symlink_to(outside, target_is_directory=True)
                    self.refer(holder, 'results/task-%d' % task['id'])
                row = self.verdicts()['scratch/task-%d' % task['id']]
                self.assertEqual(row['verdict'], 'keep')
                self.assertIn('the delete failed: ValueError', row['reason'])
                self.assertTrue((scratch / 'clone').is_dir())
                self.assertEqual(list(outside.iterdir()), [])

    def test_a_fresh_bundle_stays_48_hours_whatever_the_results_retention(self):
        for report in (True, False):
            with self.subTest(report=report):
                task = self.job(closed=True, days=20)
                scratch = self.folder('scratch', 'task-%d' % task['id'])
                commit = self.unpushed(scratch)
                self.assertTrue(self.verdicts()['scratch/task-%d' % task['id']]['deleted'])
                results = self.state / 'results' / ('task-%d' % task['id'])
                (results / 'file.txt').write_text('bulk')
                if report:
                    (results / 'REPORT.md').write_text('report')
                self.verdicts(now=self.now + cleanup.INTERVAL)
                bundle, = self.bundles(task)
                self.assertIn(commit, self.recovered(bundle))
                self.assertEqual(sorted(entry.name for entry in results.iterdir()), ['REPORT.md', 'unpushed'][not report:])
                self.verdicts(now=self.now + cleanup.IDLE_SECONDS + cleanup.INTERVAL)
                self.assertEqual(results.exists(), report)
                if report:
                    self.assertEqual([entry.name for entry in results.iterdir()], ['REPORT.md'])

    def test_each_clone_state_gets_its_own_bundle_and_a_retry_replaces_the_same_one(self):
        task, scratch, _ = self.settled_scratch()
        copy = self.root / 'clone-copy'
        shutil.copytree(scratch / 'clone', copy, symlinks=True)
        self.verdicts()
        first, = self.bundles(task)
        shutil.copytree(copy, scratch / 'clone', symlinks=True)
        self.verdicts(now=self.now + cleanup.INTERVAL)
        self.assertEqual(self.bundles(task), [first])
        shutil.copytree(copy, scratch / 'clone', symlinks=True)
        later = self.local(scratch / 'clone', 'later')
        self.verdicts(now=self.now + 2 * cleanup.INTERVAL)
        bundles = self.bundles(task)
        self.assertEqual(len(bundles), 2)
        self.assertIn(first, bundles)
        self.assertIn(later, self.recovered(next(bundle for bundle in bundles if bundle != first)))

    def test_a_spawn_in_progress_defers_the_delete(self):
        idle = self.job(days=3)
        scratch = self.folder('scratch', 'task-%d' % idle['id'])
        with workspaces.job_lock(self.state, idle['id'], RuntimeError('spawn fixture')):
            row = self.verdicts()['scratch/task-%d' % idle['id']]
        self.assertEqual(row['verdict'], 'keep')
        self.assertIn('SaveDeferred', row['reason'])
        self.assertTrue(scratch.is_dir())

    def test_a_live_or_recent_work_tree_with_a_nested_git_repo_is_kept(self):
        for status, separate in (('open', False), ('open', True), ('waiting', False), ('done', False)):
            with self.subTest(status=status, separate_git_dir=separate):
                task = self.job(closed=status == 'done', days=1 if status == 'done' else 3)
                with self.store.db:
                    self.store.db.execute('UPDATE tasks SET status=? WHERE id=?', (status, task['id']))
                target = self.target(task)
                nested = target / 'nested' / 'vendor-clone'
                git_dir = self.state / 'vendor-git'
                options = ('--separate-git-dir', git_dir) if separate else ()
                self.git('init', '-q', *options, nested)
                if status != 'open':
                    self.git('remote', 'add', 'origin', self.project, cwd=nested)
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
                self.assertEqual(self.bundles(task), [])

    def test_a_settled_work_tree_bundles_its_nested_clone_and_is_evicted(self):
        task = self.job(closed=True, days=3)
        target = self.target(task)
        self.git('clone', '-q', self.project, target / 'vendor')
        commit = self.local(target / 'vendor', 'vendor work')
        row = self.verdicts()['worktrees/task-%d' % task['id']]
        self.assertTrue(row['deleted'])
        self.assertTrue(row['saved'])
        self.assertFalse(target.exists())
        self.assertNotIn(str(target), self.registrations())
        bundle, = self.bundles(task)
        self.assertIn(commit, self.recovered(bundle))
        self.assertIn(bundle.name, self.store.task_get(task['id'])['notes'])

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
        self.assertEqual(twin_row['reason'], 'closed 0 h ago')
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
            self.assertEqual(first['skipped_for_time'], 1)
            clock.monotonic = lambda: 0
            clock.time = lambda: self.now + cleanup.INTERVAL
            second = asyncio.run(cleanup.sweep(self.store, now=self.now + cleanup.INTERVAL))
            self.assertEqual([row['path'] for row in second['rows']], ['results/second', 'results/third'])
            self.assertEqual(second['skipped_for_time'], 0)
            third = asyncio.run(cleanup.sweep(self.store, now=self.now + 2 * cleanup.INTERVAL))
            self.assertEqual([row['path'] for row in third['rows']], ['results/first', 'results/second', 'results/third'])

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

    def test_alternate_paths_with_non_lf_line_breaks_keep_unreadable_borrower(self):
        for mark in ('_', '\f', '\r', '\v', '\x85', '\u2028', None):
            with self.subTest(mark=mark):
                task = self.job(closed=True, days=3)
                root = self.folder('scratch', 'task-%d' % task['id'])
                sibling = root.with_name(root.name + mark + 'x') if mark else root / 'a\fb'
                source, clone = sibling / 'library', root / 'borrower'
                sibling.mkdir()
                self.git('init', '-q', source)
                self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-q', '--allow-empty', '-m', 'base',
                         cwd=source)
                self.git('repack', '-adq', cwd=source)
                self.git('clone', '-q', '--shared', source, clone)
                self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-q', '--allow-empty', '-m', 'only',
                         cwd=clone)
                commit = self.git('rev-parse', 'HEAD', cwd=clone).stdout.strip()
                pack = source / '.git' / 'objects' / 'pack'
                target = pack if mark else next(pack.glob('*.pack'))
                mode = target.stat().st_mode
                target.chmod(0)
                try:
                    with patch.object(cleanup.os, 'geteuid', return_value=os.geteuid() + 1):
                        row = self.verdicts()['scratch/' + root.name]
                finally:
                    if target.exists():
                        target.chmod(mode)
                self.assertEqual(row['verdict'], 'keep')
                self.assertEqual(0, self.git('cat-file', '-e', commit, cwd=clone, check=False).returncode)

    def test_owned_mode_000_nested_directories_and_files_in_closed_scratch_are_cleaned_up(self):
        task = self.job(closed=True, days=3)
        scratch = self.folder('scratch', 'task-%d' % task['id'])
        store = scratch / 'review' / 'store'
        proofs = store / 'proofs'
        proofs.mkdir(parents=True)
        proof_file = proofs / 'data.json'
        proof_file.write_text('proof data')
        locked_file = scratch / 'review' / 'locked.json'
        locked_file.write_text('locked data')
        for target, mode in ((proof_file, 0o600), (proofs, 0o700), (store, 0o700), (locked_file, 0o600)):
            target.chmod(0)
            self.addCleanup(lambda p=target, m=mode: p.chmod(m) if os.path.lexists(p) else None)
        row = self.verdicts()['scratch/task-%d' % task['id']]
        self.assertTrue(row.get('deleted'), row)
        self.assertFalse(scratch.exists())
        self.assertGreater(row['bytes'] or 0, 0)

    def test_owned_mode_000_git_entries_in_closed_scratch_are_unlocked_and_bundled(self):
        for name in ('object', 'refs', 'config', 'git_dir', 'locked_parent'):
            with self.subTest(case=name):
                task, scratch, commit = self.settled_scratch()
                store = scratch / 'clone' / '.git'
                hidden = None
                if name == 'locked_parent':
                    denied = scratch / 'locked'
                    hidden = self.unpushed(denied)
                else:
                    denied = {'object': store / 'objects' / commit[:2] / commit[2:], 'refs': store / 'refs' / 'heads',
                              'config': store / 'config', 'git_dir': store}[name]
                mode = stat.S_IMODE(denied.stat().st_mode)
                denied.chmod(0)
                self.addCleanup(lambda p=denied, m=mode: p.chmod(m) if os.path.lexists(p) else None)
                expected = RuntimeError if name == 'config' else PermissionError
                with self.assertRaises(expected):
                    cleanup.save_unpushed(self.state, task['id'], scratch)
                row = self.verdicts()['scratch/task-%d' % task['id']]
                self.assertTrue(row.get('deleted'), row)
                self.assertFalse(scratch.exists())
                recovered = {sha for bundle in self.bundles(task) for sha in self.recovered(bundle)}
                self.assertIn(commit, recovered)
                if hidden:
                    self.assertIn(hidden, recovered)
                self.assertNotIn('Git could not read', self.store.task_get(task['id'])['notes'] or '')

    def test_unlock_owned_never_follows_or_chmods_symlinks_outside_scratch(self):
        task = self.job(closed=True, days=3)
        scratch = self.folder('scratch', 'task-%d' % task['id'])
        outside_dir = self.root / 'outside-locked-dir'
        outside_dir.mkdir()
        outside_file = self.root / 'outside-locked-file'
        outside_file.write_text('outside')
        outside_dir.chmod(0)
        outside_file.chmod(0)
        self.addCleanup(lambda: outside_dir.chmod(0o700) if outside_dir.exists() else None)
        self.addCleanup(lambda: outside_file.chmod(0o600) if outside_file.exists() else None)
        (scratch / 'dir-link').symlink_to(outside_dir, target_is_directory=True)
        (scratch / 'file-link').symlink_to(outside_file)
        row = self.verdicts()['scratch/task-%d' % task['id']]
        self.assertTrue(row.get('deleted'), row)
        self.assertFalse(scratch.exists())
        self.assertEqual(stat.S_IMODE(outside_dir.lstat().st_mode), 0)
        self.assertEqual(stat.S_IMODE(outside_file.lstat().st_mode), 0)

    @unittest.skipUnless(hasattr(os, 'O_PATH'), 'O_PATH fallback is Linux-only')
    def test_unlock_owned_falls_back_when_chmod_follow_symlinks_is_unavailable(self):
        task = self.job(closed=True, days=3)
        scratch = self.folder('scratch', 'task-%d' % task['id'])
        nested = scratch / 'locked'
        nested.mkdir()
        locked_file = nested / 'secret.txt'
        locked_file.write_text('data')
        locked_file.chmod(0)
        nested.chmod(0)
        self.addCleanup(lambda: nested.chmod(0o700) if nested.exists() else None)
        self.addCleanup(lambda: locked_file.chmod(0o600) if os.path.lexists(locked_file) else None)
        real_chmod = cleanup.host_os.os.chmod

        def no_follow_unsupported(path, mode, *args, **kwargs):
            if kwargs.get('follow_symlinks') is False:
                raise NotImplementedError('follow_symlinks unavailable')
            return real_chmod(path, mode, *args, **kwargs)

        with patch.object(cleanup.host_os.os, 'chmod', side_effect=no_follow_unsupported):
            cleanup.unlock_owned(scratch)
        self.assertEqual(stat.S_IMODE(nested.lstat().st_mode) & 0o700, 0o700)
        self.assertEqual(stat.S_IMODE(locked_file.lstat().st_mode) & 0o400, 0o400)

    def test_unsettled_scratch_with_mode_000_dir_is_not_mutated_by_judge(self):
        task = self.job(closed=True, days=1)
        scratch = self.folder('scratch', 'task-%d' % task['id'])
        locked = scratch / 'locked'
        locked.mkdir()
        locked.chmod(0)
        self.addCleanup(lambda: locked.chmod(0o700) if locked.exists() else None)
        with self.assertRaises(PermissionError):
            asyncio.run(cleanup.judge(self.store, 'scratch', scratch, self.now))
        self.assertEqual(stat.S_IMODE(locked.lstat().st_mode), 0)

    def test_disconnected_prerequisite_in_shallow_or_dangling_clone_still_bundles_and_recovers(self):
        for kind in ('dangling', 'shallow', 'linked'):
            with self.subTest(kind=kind):
                task = self.job(closed=True, days=3)
                if kind == 'linked':
                    tree = self.state / workspaces.COW_FOLDER / ('task-%d-dangling' % task['id'])
                    commit = self.detached(tree)
                    broken = self.project / '.git' / 'refs' / 'broken'
                    broken.mkdir(exist_ok=True)
                    dangling = broken / ('x-%d' % task['id'])
                    dangling.write_text('1' * 40 + '\n')
                    self.addCleanup(lambda p=dangling: p.unlink() if p.exists() else None)
                    row = self.verdicts()[str(tree.relative_to(self.state))]
                    self.assertTrue(row.get('deleted'), row)
                    self.assertFalse(tree.exists())
                    dangling.unlink()
                    bundle, = self.bundles(task)
                    self.git('bundle', 'verify', '-q', bundle)
                    self.git('fetch', '-q', bundle, 'HEAD:refs/recovered/linked-' + str(task['id']))
                    self.assertEqual(self.git('rev-parse', 'refs/recovered/linked-' + str(task['id'])).stdout.strip(), commit)
                    continue
                scratch = self.folder('scratch', 'task-%d' % task['id'])
                clone = scratch / 'clone'
                if kind == 'shallow':
                    self.git('-c', 'user.name=T', '-c', 'user.email=t@e', 'commit', '-q', '--allow-empty', '-m', 'second')
                    self.git('clone', '-q', '--depth=1', 'file://' + str(self.project), clone)
                else:
                    self.git('clone', '-q', self.project, clone)
                commit = self.local(clone, 'unpushed ' + kind)
                (clone / '.git' / 'refs' / 'broken').mkdir()
                (clone / '.git' / 'refs' / 'broken' / 'x').write_text('1' * 40 + '\n')
                row = self.verdicts()['scratch/task-%d' % task['id']]
                self.assertTrue(row.get('deleted'), row)
                self.assertFalse(scratch.exists())
                bundle, = self.bundles(task)
                self.assertIn(commit, self.recovered(bundle))


if __name__ == '__main__':
    unittest.main()
