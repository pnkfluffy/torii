"""The one cleanup rule. A work tree is a cache of a commit on the round's saved ref; a folder goes when its owner is gone
and no recorded reference names it.

Git runs in a thread with subprocess, as the other worker storage work does: cancelling an asyncio subprocess
while it starts can hang the event loop at shutdown."""

import asyncio
from contextlib import contextmanager, nullcontext
import fcntl
import fnmatch
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import time
import uuid

from . import host_os, workspaces as ws

SECRETS = ('.env*', '*.pem', '*.key', '*.p12')
BRANCH = 'Branch: '
UNTRACKED_LIMIT = 200 * 1024 * 1024
LOCK_WAIT = 60
IDLE_SECONDS = 48 * 60 * 60
RESULTS_SECONDS = 14 * 24 * 60 * 60
REPORT_LIMIT = 1024 * 1024
INTERVAL = 60 * 60
BUDGET = 5 * 60
LIMIT = 1000
SWEEP_LOCK = 'cleanup-sweep'
STAGE = '.cleanup-'
HOLDERS = "('open','waiting','interrupted')"
LIVE = "('queued','running','waiting_for_secret','waiting_for_quota')"
CLOSED = ('done', 'dropped')
NAME = re.compile(r'(task)-([0-9]+)(-.+)?|(topic)-(.+)()')
AUTHOR = dict(GIT_AUTHOR_NAME='Torii', GIT_AUTHOR_EMAIL='torii@localhost',
              GIT_COMMITTER_NAME='Torii', GIT_COMMITTER_EMAIL='torii@localhost')


class SaveDeferred(ValueError):
    """A lock or staging timeout before the saved ref changed."""


def git(cwd, *args, check=True, env=None, strip=True):
    """(exit code, output) of one git command; a failure raises RuntimeError when check is set."""
    try:
        result = subprocess.run(['git', '-C', str(cwd), *map(str, args)], capture_output=True, env=env,
                                timeout=ws.GIT_TIMEOUT)
    except subprocess.TimeoutExpired as error:
        failure = SaveDeferred if args[0] == 'add' else ValueError
        raise failure('git %s timed out after %gs' % (args[0], ws.GIT_TIMEOUT)) from error
    text = result.stdout.decode(errors='surrogateescape')
    if check and result.returncode:
        raise RuntimeError(result.stderr.decode(errors='replace').strip() or text or 'git %s failed' % args[0])
    return result.returncode, text.strip() if strip else text


@contextmanager
def repository_lock(state_dir, repository, wait=LOCK_WAIT):
    """The repository lock of workspaces._repository_lock, taken from a thread."""
    fd = os.open(str(ws.repository_lock_path(state_dir, repository)), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        deadline = time.monotonic() + wait
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise SaveDeferred('repository lock is busy')
                time.sleep(0.05)
        yield
    finally:
        os.close(fd)


def saved_ref(task):
    return 'refs/torii/saved/task-%s/%s/wip' % (task['id'], task['iteration'])


def left_out(target, loose):
    """List the untracked files a loose save omits by name or size. A strict save refuses excess size.
    Neither save includes ignored files."""
    _, names = git(target, 'ls-files', '--others', '--exclude-standard', '-z', strip=False)
    sizes = {}
    groups = {}
    excluded = []
    for name in names.split('\0'):
        if not name:
            continue
        if loose and any(fnmatch.fnmatch(part, pattern) for part in Path(name).parts for pattern in SECRETS):
            excluded.append(name)
            continue
        info = (target / name).lstat()
        if stat.S_ISLNK(info.st_mode):
            continue
        top = Path(name).parts[0]
        sizes[top] = sizes.get(top, 0) + info.st_size
        groups.setdefault(top, []).append((info.st_size, name))
    total = sum(sizes.values())
    if total > UNTRACKED_LIMIT and not loose:
        raise ValueError('untracked files exceed 200 MB: %s (%d total)' % (max(sizes, key=sizes.get), total))
    for top in sorted(sizes, key=lambda name: (-sizes[name], name)):
        if total <= UNTRACKED_LIMIT:
            break
        _, tracked = git(target, 'ls-files', '-z', '--', ':(literal)' + top, strip=False)
        if not tracked:
            excluded.append(top)
            total -= sizes[top]
            continue
        for size, name in sorted(groups[top], key=lambda item: (-item[0], item[1])):
            if total <= UNTRACKED_LIMIT:
                break
            excluded.append(name)
            total -= size
    return excluded


def write_tree(target, folder, exclude, git_env=None, base='HEAD'):
    """Write the tree of target with a temporary index in folder: base, then every change except the paths in exclude."""
    index = folder / 'snapshot-index'
    pathspecs = folder / 'snapshot-pathspecs'
    for temporary in (index, index.with_name(index.name + '.lock'), pathspecs):
        if temporary.exists() or temporary.is_symlink():
            temporary.unlink()
    env = dict(os.environ, **(git_env or {}), GIT_INDEX_FILE=str(index), GIT_OPTIONAL_LOCKS='0')
    git(target, 'read-tree', base, env=env)
    pathspecs.write_bytes(b'\0'.join(os.fsencode(name) for name in ['.', *(':(exclude,literal)' + name for name in exclude)]))
    git(target, 'add', '-A', '--pathspec-from-file=' + str(pathspecs), '--pathspec-file-nul', env=env)
    _, result = git(target, 'write-tree', env=env)
    index.unlink()
    pathspecs.unlink()
    return result


def recorded_branch(cwd, commit):
    """The branch that a saved commit names in its Branch trailer, or None."""
    _, body = git(cwd, 'log', '-1', '--format=%B', commit)
    names = [line[len(BRANCH):] for line in body.splitlines() if line.startswith(BRANCH)]
    return names[-1] if names else None


def commit(repository, task, tree, head, message, left=(), branch=None):
    """Commit tree on the round's saved ref. Its parents are HEAD and the round's earlier saved commit,
    so no earlier save becomes unreachable. An earlier commit of the same tree, HEAD and branch is reused."""
    ref = saved_ref(task)
    code, previous = git(repository, 'rev-parse', '--verify', '--quiet', ref, check=False)
    parents = ['-p', head]
    if not code:
        _, same = git(repository, 'rev-parse', previous + '^{tree}', previous + '^1')
        if same.split() == [tree, head] and recorded_branch(repository, previous) == branch:
            return previous
        parents += ['-p', previous]
    if left:
        message += '\n\nLeft out: ' + ', '.join(left)
    if branch:
        message += '\n\n' + BRANCH + branch
    _, wip = git(repository, 'commit-tree', tree, *parents, '-m', message, env=dict(os.environ, **AUTHOR))
    git(repository, 'update-ref', ref, wip, previous if not code else '0' * 40)
    return wip


def tree_repository(directory, task, project):
    """(work tree, repository) of task, or None when the job has no work tree."""
    target = ws._workspace_target(directory, task['id'], task['worktree'] or None)
    if not (target / '.git').is_file():
        return None
    _, common = git(project, 'rev-parse', '--git-common-dir')
    return target, ws._resolved_git_dir(project, common)


def save_locked(target, repository, task, message, *, require_complete=False):
    """Save target under the repository lock. Refuse a partial save for eviction. Return None if the tree is gone."""
    if not (target / '.git').is_file():
        return None
    _, common = git(target, 'rev-parse', '--git-common-dir')
    if ws._resolved_git_dir(target, common) != repository:
        raise ValueError('job work tree belongs to another repository')
    left = left_out(target, loose=True)
    if require_complete and left:
        raise ValueError('the save would leave out untracked files, including %r' % left[0])
    with tempfile.TemporaryDirectory(prefix='torii-save-') as folder:
        tree = write_tree(target, Path(folder), left)
    _, head = git(target, 'rev-parse', 'HEAD')
    code, branch = git(target, 'symbolic-ref', '-q', 'HEAD', check=False)
    return commit(repository, task, tree, head, message, left, None if code else branch)


def save_tree(directory, task, project, message):
    """Save the job work tree of task under the repository lock and return the commit, or None when there is no tree.
    A clean tree also gets a commit, so HEAD stays reachable from the saved ref."""
    found = tree_repository(directory, task, project)
    if not found:
        return None
    target, repository = found
    with repository_lock(directory, repository):
        return save_locked(target, repository, task, message)


def evict_tree(directory, task, project, message):
    """Save and stage the job work tree under one repository lock. Return (saved commit, stage) or None."""
    found = tree_repository(directory, task, project)
    if not found:
        return None
    target, repository = found
    with repository_lock(directory, repository):
        saved = save_locked(target, repository, task, message, require_complete=True)
        if not saved:
            return None
        _, admin = git(target, 'rev-parse', '--absolute-git-dir')
        admin = Path(admin)
        if admin.parent != repository / 'worktrees':
            raise ValueError('job work tree is not a linked worktree')
        stage = stage_for(target)
        os.rename(target, stage)
        shutil.rmtree(admin)
    return saved, stage


def project_of(store, task):
    return Path(store.topic(task['topic'])['cwd']).expanduser().resolve()


async def save_task(store, task, message):
    return await asyncio.to_thread(save_tree, store.directory, task, project_of(store, task), message)


def worker_script_refs(directory, task):
    """Scan the job's own scratch and recorded work tree, including scripts from earlier workers."""
    from .records_journal import text_refs

    task_id = task['id']
    roots = [directory / 'scratch' / ('task-%d' % task_id)]
    if task['worktree']:
        target = ws._workspace_target(directory, task_id, task['worktree'])
        if Path(task['worktree']).is_relative_to(target):
            roots.append(target)
    return [ref for root in roots if not root.parent.is_symlink()
            for ref in text_refs(root, 0, task_id, markdown=False)]


async def save(store, worker):
    """Record a finished worker's script references and save its job work tree."""
    from .records_journal import add_refs

    task = store.task_get(worker['task']) if worker['task'] else None
    if not task:
        return None
    if task['status'] not in CLOSED:
        refs = await asyncio.to_thread(worker_script_refs, store.directory, task)
        if refs:
            with store.transaction():
                current = store.task_get(task['id'])
                if current and current['status'] not in CLOSED and current['iteration'] == task['iteration']:
                    add_refs(store, task['id'], refs)
    if json.loads(worker['workspace'] or '{}').get('scratch'):
        return None
    message = 'torii save job %s.%s worker %s' % (task['number'], task['iteration'], worker['id'])
    try:
        return await save_task(store, task, message)
    except SaveDeferred:
        current = store.task_get(task['id'])
        if current and current['iteration'] == task['iteration'] and current['worktree'] == task['worktree']:
            return await save_task(store, current, message)
        raise


def report_path(store):
    return store.directory / 'cleanup-report.json'


def stage_for(path):
    """A hidden sibling of path that the sweep finishes deleting after a crash."""
    return path.parent / ('%s%s-%s' % (STAGE, path.name, uuid.uuid4().hex[:8]))


def roots(directory):
    return [Path(directory) / area for area in ('scratch', 'worktrees', ws.COW_FOLDER, 'results')]


def folders(directory):
    """(area, path) for each folder the one rule judges."""
    found = []
    for root in roots(directory):
        if root.is_dir() and not root.is_symlink():
            found.extend((root.name, path) for path in sorted(root.iterdir())
                         if not path.name.startswith('.') and path.is_dir() and not path.is_symlink())
    return found


def stages(directory):
    return [path for root in roots(directory) if root.is_dir() and not root.is_symlink()
            for path in sorted(root.iterdir()) if path.name.startswith(STAGE) and not path.is_symlink()]


def live_work(store, task_id):
    """Why the job's work is live, or None."""
    row = store.db.execute('SELECT id,status FROM workers WHERE task=? AND status IN ' + LIVE + ' ORDER BY id LIMIT 1',
                           (task_id,)).fetchone()
    if row:
        return 'worker %d is %s' % (row['id'], row['status'])
    row = store.db.execute("""SELECT w.id FROM wait_jobs j JOIN waits w ON w.id=j.wait
        WHERE j.task=? AND w.state='armed' ORDER BY w.id LIMIT 1""", (task_id,)).fetchone()
    return 'wait %d is armed' % row['id'] if row else None


def holders(store, task_id, folder):
    """The refs of live jobs other than task_id that name folder or a path inside it."""
    return [(row['task'], row['ref']) for row in store.db.execute(
        "SELECT DISTINCT r.task,rtrim(r.ref,'/') AS ref FROM task_refs r JOIN tasks t ON t.id=r.task WHERE t.status IN " + HOLDERS +
        " AND r.task!=? AND (rtrim(r.ref,'/')=? OR substr(r.ref,1,?)=?) ORDER BY r.task,ref",
        (task_id, folder, len(folder) + 1, folder + '/'))]


def unpushed_clone(root):
    """The first Git clone under root that has a remote and a commit no remote holds, or that Git cannot read.
    A linked worktree keeps its commits in its main repository, and a repository with no remote is local scratch data."""
    for current, directories, _ in os.walk(root):
        current = Path(current)
        directories[:] = sorted(name for name in directories
                                if name not in ('.git', 'node_modules') and not (current / name).is_symlink())
        if not (current / '.git').is_dir() or (current / '.git').is_symlink():
            continue
        code, remotes = git(current, 'remote', check=False)
        if not code and not remotes:
            continue
        code, local = git(current, 'rev-list', '-1', '--all', '--not', '--remotes', check=False) if not code else (code, '')
        if code or local:
            return str(current.relative_to(root.parent))
    return None


def nested_git(root):
    """Find a nested Git directory or gitfile, including in ignored content."""
    pending = [root]
    while pending:
        current = pending.pop()
        with os.scandir(current) as entries:
            for entry in entries:
                if entry.name == '.git':
                    if current != root:
                        return current.relative_to(root)
                elif entry.is_dir(follow_symlinks=False):
                    pending.append(Path(entry.path))
    return None


def results_bulk(path):
    """Return the entries to stage, or None when the whole folder can go."""
    kept, bulk = False, []
    for entry in path.iterdir():
        if entry.name.lower().endswith('.md'):
            info = entry.lstat()
            if stat.S_ISREG(info.st_mode) and info.st_size <= REPORT_LIMIT:
                kept = True
                continue
        bulk.append(entry)
    return bulk if kept else None


async def judge(store, area, path, now):
    """One row of the report: the folder, its owner, `delete` or `keep`, and the reason."""
    match = NAME.fullmatch(path.name)
    relative = str(path.relative_to(store.directory))
    row = dict(path=relative, owner=None, verdict='keep')
    if not match:
        return dict(row, reason='no owner record names this folder')
    kind, number, suffix = (match.group(1), match.group(2), match.group(3)) if match.group(1) else (match.group(4), match.group(5), None)
    if kind == 'topic':
        row['owner'] = 'chat ' + number
        if area != 'scratch':
            return dict(row, reason='no owner record names this folder')
        open_job = store.db.execute('SELECT id FROM tasks WHERE topic=? AND status IN ' + HOLDERS + ' LIMIT 1',
                                    (number,)).fetchone()
        if open_job:
            return dict(row, reason='job %d of the chat is open' % open_job['id'])
        return dict(row, verdict='delete', reason='the chat has no open job')
    task = store.task_get(int(number))
    row['owner'] = 'job %s' % number
    if not task:
        return dict(row, reason='no job record')
    if area == 'scratch' or area == 'worktrees' and suffix:
        live = live_work(store, task['id'])
        if live:
            return dict(row, reason=live)
        named = holders(store, task['id'], relative)
        if named:
            return dict(row, reason='job %d references %s' % named[0])
        clone = await asyncio.to_thread(unpushed_clone, path)
        if clone:
            return dict(row, reason='%s has commits on no remote' % clone)
        return dict(row, verdict='delete', reason='the job has no live work')
    if area == 'results':
        if task['status'] not in CLOSED:
            return dict(row, reason='the job is ' + task['status'])
        closed = store.db.execute('SELECT MAX(closed) FROM task_iterations WHERE task=?', (task['id'],)).fetchone()[0]
        closed = closed or task['updated']
        if now - closed < RESULTS_SECONDS:
            return dict(row, reason='closed %d days ago' % ((now - closed) // 86400))
        if results_bulk(path) == []:
            return dict(row, reason='only retained Markdown reports remain')
        named = holders(store, task['id'], relative)
        if named:
            return dict(row, reason='job %d references %s' % named[0])
        live = live_work(store, task['id'])
        if live:
            return dict(row, reason=live)
        return dict(row, verdict='delete', reason='closed %d days ago' % ((now - closed) // 86400))
    if suffix:
        return dict(row, reason='no owner record names this folder')
    if not task['worktree'] or not Path(task['worktree']).is_relative_to(path):
        return dict(row, reason="not the job's recorded tree")
    if task['status'] == 'open':
        live = live_work(store, task['id'])
        if live:
            return dict(row, reason=live)
        last = store.db.execute('SELECT MAX(updated) FROM workers WHERE task=?', (task['id'],)).fetchone()[0]
        last = max(last or 0, task['updated'])
        if now - last < IDLE_SECONDS:
            return dict(row, reason='work %d h ago' % ((now - last) // 3600))
        return dict(row, verdict='delete', reason='no live worker for %d h' % ((now - last) // 3600))
    return dict(row, verdict='delete', reason='the round is ' + task['status'])


async def remove(store, area, path, row, now):
    """Judge the folder again under the job's spawn lock, then move it to a stage and delete it.
    A job work tree is saved and moved under the repository lock."""
    from .records_journal import storage_bytes
    match = NAME.fullmatch(path.name)
    task_id = int(match.group(2)) if match and match.group(1) else None
    bulk = None
    busy = SaveDeferred('the job is being spawned')
    with ws.job_lock(store.directory, task_id, busy) if task_id is not None else nullcontext():
        again = await judge(store, area, path, now)
        if again['verdict'] != 'delete':
            row.update(again)
            return False
        if area == 'results':
            if await asyncio.to_thread(host_os.open_paths, path):
                row.update(verdict='keep', reason='a live process uses the results')
                return False
            bulk = results_bulk(path)
            if bulk == []:
                row.update(verdict='keep', reason='only retained Markdown reports remain')
                return False
        if area in ('worktrees', ws.COW_FOLDER):
            nested = await asyncio.to_thread(nested_git, path)
            if nested is not None:
                row.update(verdict='keep', reason='nested Git repository at %s' % nested)
                return False
        if area in ('worktrees', ws.COW_FOLDER) and not match.group(3):
            task = store.task_get(task_id)
            moved = await asyncio.to_thread(evict_tree, store.directory, task, project_of(store, task),
                                            'torii save job %s.%s before eviction' % (task['number'], task['iteration']))
            if not moved:
                row.update(verdict='keep', reason='not a job work tree')
                return False
            row['saved'], stage = moved
        else:
            stage = stage_for(path)
            if bulk is None:
                os.rename(path, stage)
            else:
                stage.mkdir(mode=0o700)
                for entry in bulk:
                    os.rename(entry, stage / entry.name)
    row['bytes'] = await asyncio.to_thread(storage_bytes, stage)
    await ws.delete_tree(stage, paced=True)
    if task_id is not None:
        subject = ('bulk from ' if bulk is not None else '') + row['path']
        with store.transaction():
            store.task_note(task_id, 'Cleanup deleted %s (%d bytes): %s.' % (subject, row['bytes'] or 0, row['reason'])
                            + (' Saved at %s.' % row['saved'] if row.get('saved') else ''))
    return True


async def restore(store, task_id, target):
    """Apply the newest saved work tree of the job to a work tree that spawn has just rebuilt at its saved HEAD."""
    from . import problems
    wip, skipped = await asyncio.to_thread(restore_tree, task_id, target)
    if wip or skipped:
        with store.transaction():
            store.task_note(task_id, skipped or 'Restored the saved work tree %s.' % wip)
            if skipped:
                problems.record(store, 'cleanup', 'restore-skipped', skipped, task=task_id)
    return bool(wip)


def latest_save(cwd, task_id):
    """(ref, commit) of the job's newest round save: its WIP commit, or the HEAD that a save before this rule pinned."""
    _, listing = git(cwd, 'for-each-ref', '--format=%(objectname) %(refname)', 'refs/torii/saved/task-%d/' % task_id)
    saves = []
    for line in listing.splitlines():
        commit, ref = line.split()
        round_, kind = ref.split('/')[-2:]
        if round_.isdigit() and kind in ('wip', 'head'):
            saves.append((int(round_), kind == 'wip', ref, commit))
    return max(saves)[2:] if saves else None


def saved_branch(task_id, repository):
    """The local branch of the job's newest save when it is not the job branch, so a rebuilt work tree checks it out.
    A save names its branch. For a save that does not, the one other local branch still at the saved HEAD counts."""
    found = latest_save(repository, task_id)
    if not found:
        return None
    ref, commit = found
    job = 'refs/heads/torii/task-%d' % task_id
    wip = ref.endswith('/wip')
    named = recorded_branch(repository, commit) if wip else None
    if named:
        names = [named] if not git(repository, 'show-ref', '--verify', '--quiet', named, check=False)[0] else []
    else:
        _, names = git(repository, 'for-each-ref', '--points-at', commit + '^1' if wip else commit,
                       '--format=%(refname)', 'refs/heads/')
        names = names.split()
        if job in names:
            return None
    if len(names) != 1 or names[0] == job:
        return None
    return names[0].removeprefix('refs/heads/')


def restore_tree(task_id, target):
    found = latest_save(target, task_id)
    if not found or not found[0].endswith('/wip'):
        return None, None
    ref, wip = found
    _, head = git(target, 'rev-parse', 'HEAD')
    _, parent = git(target, 'rev-parse', wip + '^1')
    _, status = git(target, 'status', '--porcelain', '--untracked-files=all')
    if parent != head or status:
        reason = 'the branch head moved' if parent != head else 'the rebuilt work tree has changes'
        return None, 'Cleanup skipped restoring %s (%s) because %s.' % (ref, wip, reason)
    with tempfile.TemporaryDirectory(prefix='torii-restore-') as folder:
        patch = Path(folder) / 'restore.patch'
        git(target, 'diff', '--binary', '--full-index', '--output=' + str(patch), head, wip)
        if not patch.stat().st_size:
            return None, None
        git(target, 'apply', '--whitespace=nowarn', str(patch))
    return wip, None


async def sweep(store, now=None):
    """Run cleanup while the update merge lock is free."""
    async with ws._repository_lock(store.directory, SWEEP_LOCK, wait=False) as acquired:
        if acquired:
            return await sweep_locked(store, now)
    return None


async def sweep_locked(store, now):
    """Record live results text refs, apply the one rule to each job folder and write what the pass did to
    cleanup-report.json. A pass stops starting folders after BUDGET or LIMIT and resumes after the last one."""
    from . import sweeps
    from .records_journal import result_entries_in_thread
    for stage in await asyncio.to_thread(stages, store.directory):
        await ws.delete_tree(stage, paced=True)
    await asyncio.to_thread(result_entries_in_thread, store.directory, store.vault, text=True)
    deadline = time.monotonic() + BUDGET
    now = time.time() if now is None else now
    rows = []

    async def one(item):
        row = await judge(store, item[0], item[1], now)
        rows.append(row)
        if row['verdict'] == 'delete':
            try:
                row['deleted'] = await remove(store, item[0], item[1], row, now)
            except Exception as error:
                row.update(verdict='keep', reason='the delete failed: %s: %s' % (type(error).__name__, str(error)[:200]))
                raise

    def key(item):
        return str(item[1])

    cursor = store.get('cleanup_cursor', '')
    items = await asyncio.to_thread(folders, store.directory)
    items = sorted((item for item in items if key(item) > cursor), key=key)
    started = time.time()
    ran = await sweeps.arun(store, 'cleanup', items, one, key=key, deadline=deadline, limit=LIMIT)
    remaining = items[items.index(ran[-1]) + 1:] if ran else items
    skipped = sum(not sweeps.waiting(store, 'cleanup', key(item), started) for item in remaining)
    hit_limit = len(ran) == LIMIT
    next_cursor = (key(ran[-1]) if ran else cursor) if skipped else ''
    totals = {}
    for row in rows:
        total = totals.setdefault('deleted' if row.get('deleted') else row['verdict'], {'folders': 0, 'bytes': 0})
        total['folders'] += 1
        total['bytes'] += row.get('bytes') or 0
    report = dict(generated=now, cursor=cursor, totals=totals,
                  skipped_for_time=0 if hit_limit else skipped, skipped_for_limit=skipped if hit_limit else 0,
                  rows=sorted(rows, key=lambda row: (row['verdict'], -(row.get('bytes') or 0), row['path'])))
    temporary = report_path(store).with_name('cleanup-report.json.tmp')
    temporary.write_text(json.dumps(report, indent=1))
    temporary.replace(report_path(store))
    if next_cursor != cursor:
        with store.db:
            store.put('cleanup_cursor', next_cursor)
    return report
