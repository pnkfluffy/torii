"""The one cleanup rule. A work tree is a cache of a commit on the round's saved ref. Each entry belongs to one job, one
chat or nobody, and its owner sets when it goes; an entry nobody owns goes ORPHAN_SECONDS after its last change.

Git runs in a thread with subprocess, as the other worker storage work does: cancelling an asyncio subprocess
while it starts can hang the event loop at shutdown."""

import asyncio
from contextlib import contextmanager, nullcontext
import fcntl
import fnmatch
import hashlib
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

from . import extension, host_os, workspaces as ws

SECRETS = ('.env*', '*.pem', '*.key', '*.p12')
BRANCH = 'Branch: '
UNTRACKED_LIMIT = 200 * 1024 * 1024
LOCK_WAIT = 60
IDLE_SECONDS = 48 * 60 * 60
RESULTS_SECONDS = 24 * 60 * 60
ORPHAN_SECONDS = 7 * 24 * 60 * 60
REPORT_LIMIT = 1024 * 1024
INTERVAL = 60 * 60
BUDGET = 5 * 60
SWEEP_LOCK = 'cleanup-sweep'
STAGE = '.cleanup-'
UNPUSHED = 'unpushed'
STORE = 'store'
BROKEN = re.compile(r'fatal: (?:not a git repository\b|bad object\b|Failed to traverse parents\b|'
                    r'bad config line \d+ in file (.+)$)')
DISCONNECTED = 'error: some prerequisite commits exist in the object store, but are not connected'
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
    if check and result.returncode < 0:
        raise RuntimeError('git %s killed by signal %d' % (args[0], -result.returncode))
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
    """Save target under the repository lock and return (commit, names left out). With require_complete, refuse a
    partial save. Return None if the tree is gone."""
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
    return commit(repository, task, tree, head, message, left, None if code else branch), left


def save_tree(directory, task, project, message):
    """Save the job work tree of task under the repository lock and return the commit, or None when there is no tree.
    A clean tree also gets a commit, so HEAD stays reachable from the saved ref."""
    found = tree_repository(directory, task, project)
    if not found:
        return None
    target, repository = found
    with repository_lock(directory, repository):
        saved = save_locked(target, repository, task, message)
    return saved and saved[0]


def evict_tree(directory, task, project, message, require_complete):
    """Save and stage the job work tree under one repository lock. Return (saved commit, stage, names left out) or None."""
    found = tree_repository(directory, task, project)
    if not found:
        return None
    target, repository = found
    with repository_lock(directory, repository):
        saved = save_locked(target, repository, task, message, require_complete=require_complete)
        if not saved:
            return None
        _, admin = git(target, 'rev-parse', '--absolute-git-dir')
        admin = Path(admin)
        if admin.parent != repository / 'worktrees':
            raise ValueError('job work tree is not a linked worktree')
        stage = stage_for(target)
        os.rename(target, stage)
        shutil.rmtree(admin)
    return saved[0], stage, saved[1]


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
    """(area, folder) for the four job roots, and for the private tree maker's store when it has one apart from them."""
    found = [(area, Path(directory) / area) for area in ('scratch', 'worktrees', ws.COW_FOLDER, 'results')]
    maker = extension.optional('tree_maker')
    store = maker and maker.trees_root()
    if store and store.resolve() not in {root.resolve() for _, root in found}:
        found.append((STORE, store.resolve()))
    return [(area, root) for area, root in found if root.is_dir() and not root.is_symlink()]


def listed_in(area, path):
    """Whether the one rule judges path. In the store only job trees count: its other entries have other owners."""
    if path.name.startswith('.') or path.is_symlink():
        return False
    if area == STORE:
        return path.is_dir() and re.fullmatch(r'task-[0-9]+(-.+)?', path.name) is not None
    return path.is_dir() or path.is_file()


def entries(directory):
    """(area, path) for each entry the one rule judges."""
    return [(area, path) for area, root in roots(directory) for path in sorted(root.iterdir()) if listed_in(area, path)]


def stages(directory):
    return [path for _, root in roots(directory)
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


def holder(store, task, folder, now):
    """Why a live job other than task keeps folder, or None. A ref expires IDLE_SECONDS after both its record and task's close."""
    since = now - IDLE_SECONDS if settled(store, task, now) else 0
    for row in store.db.execute(
            "SELECT DISTINCT r.task,rtrim(r.ref,'/') AS ref FROM task_refs r JOIN tasks t ON t.id=r.task WHERE t.status IN "
            + HOLDERS + " AND r.task!=? AND r.added>=? AND (rtrim(r.ref,'/')=? OR substr(r.ref,1,?)=?) ORDER BY r.task,ref",
            (task['id'], since, folder, len(folder) + 1, folder + '/')):
        if not (Path(row['ref']).parent.parent == Path('results') and retained_report(store.directory / row['ref'])):
            return 'job %d references %s' % (row['task'], row['ref'])


def closed_at(store, task):
    """When the job closed, never earlier than its last change: a chat close keeps an older stamp."""
    closed = store.db.execute('SELECT MAX(closed) FROM task_iterations WHERE task=?', (task['id'],)).fetchone()[0]
    return max(closed or 0, task['updated'])


def settled(store, task, now):
    """Whether the job closed IDLE_SECONDS or more before now, so its unpushed commits go to a bundle."""
    return task['status'] in CLOSED and now - closed_at(store, task) >= IDLE_SECONDS


def owner_of(store, area, path):
    """(kind, job row) of an entry. kind is 'chat' for a chat's scratch folder, 'job' for a job's scratch or results
    folder, 'recorded' for the tree tasks.worktree points into, 'other' for any other tree or loose file named for the
    job, and None when nothing owns the entry."""
    match = NAME.fullmatch(path.name)
    if not match or match.group(4):
        return ('chat' if match and area == 'scratch' and path.is_dir() else None), None
    task = store.task_get(int(match.group(2)))
    if not task:
        return None, None
    if area in ('scratch', 'results') and path.is_dir():
        return 'job', task
    recorded = area != STORE and task['worktree'] and Path(task['worktree']).is_relative_to(path)
    return ('recorded' if recorded else 'other'), task


def newest(path):
    """The newest lstat change of path and everything under it: content (mtime) or arrival by a move or copy (ctime).
    The walk does not follow symbolic links."""
    info = path.lstat()
    latest = max(info.st_mtime, info.st_ctime)
    for current, folders, files in os.walk(path, onerror=walk_error) if path.is_dir() else ():
        for name in folders + files:
            info = os.lstat(os.path.join(current, name))
            latest = max(latest, info.st_mtime, info.st_ctime)
    return latest


def walk_error(error):
    raise error


def readable(folder):
    """Raise OSError unless this user can list each folder and open each file under folder. A symbolic link raises
    too, because this check cannot follow it."""
    for current, folders, files in os.walk(folder, onerror=walk_error):
        for name in folders + files:
            os.close(os.open(os.path.join(current, name), os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW))


def _open_owned_dir(parent_fd, name, flags, uid, device=None, info=None):
    info = info if info is not None else os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    if not stat.S_ISDIR(info.st_mode) or (device is not None and info.st_dev != device):
        return None
    if info.st_uid == uid and info.st_mode & 0o700 != 0o700:
        host_os.chmod_nofollow(name, stat.S_IMODE(info.st_mode) | 0o700, parent_fd, stat.S_ISDIR,
                               (info.st_dev, info.st_ino, uid))
    fd = os.open(name, flags, dir_fd=parent_fd)
    try:
        current = os.fstat(fd)
        if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino):
            raise OSError('Directory changed during permission restore')
        with os.scandir(fd) as items:
            names = iter([entry.name for entry in items])
        return fd, names, current.st_dev
    except BaseException:
        os.close(fd)
        raise


def unlock_owned(root):
    """Restore owner read/write/search on owned folders and owner read on owned regular files under root.
    Walks through no-follow directory descriptors on one device, never crosses symbolic links, and leaves
    entries owned by other users untouched."""
    root = Path(root)
    uid = os.geteuid()
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    parent = os.open(str(root.parent), flags)
    stack = []
    try:
        opened = _open_owned_dir(parent, root.name, flags, uid)
        if opened is None:
            return
        stack.append(opened[:2])
        device = opened[2]
        while stack:
            fd, names = stack[-1]
            name = next(names, None)
            if name is None:
                stack.pop()
                os.close(fd)
                continue
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if stat.S_ISLNK(info.st_mode) or info.st_dev != device:
                continue
            if stat.S_ISDIR(info.st_mode):
                child = _open_owned_dir(fd, name, flags, uid, device, info)
                if child is not None:
                    stack.append(child[:2])
            elif stat.S_ISREG(info.st_mode) and info.st_uid == uid and info.st_mode & 0o400 != 0o400:
                host_os.chmod_nofollow(name, stat.S_IMODE(info.st_mode) | 0o400, fd, stat.S_ISREG,
                                       (info.st_dev, info.st_ino, uid))
    finally:
        while stack:
            fd, _ = stack.pop()
            try:
                os.close(fd)
            except OSError:
                pass
        os.close(parent)


def clone_env(store):
    """The environment for Git in one clone: its own Git directory, no host or user configuration, plain messages."""
    host = {name: value for name, value in os.environ.items() if not name.startswith('GIT_')}
    return dict(host, GIT_DIR=str(store), GIT_OPTIONAL_LOCKS='0', GIT_CONFIG_GLOBAL=os.devnull,
                GIT_CONFIG_NOSYSTEM='1', LC_ALL='C')


def borrowed(store, root):
    """Check each borrowed store inside root once. After a Git failure an outside store could be temporarily
    unavailable. Keep the clone instead of opening files outside the job to diagnose the failure."""
    root = root.resolve()
    pending = [(store / 'objects').resolve()]
    seen = set(pending)
    while pending:
        objects = pending.pop()
        try:
            lines = [os.fsdecode(raw) for raw in (objects / 'info' / 'alternates').read_bytes().split(b'\n')]
        except FileNotFoundError:
            continue
        for line in lines:
            if not line or line.startswith('#'):
                continue
            source = (objects / line).resolve()
            if line.startswith('"') or not source.is_relative_to(root):
                raise ValueError('%s borrows objects outside the job or uses a quoted path' % objects)
            if source in seen:
                continue
            seen.add(source)
            try:
                source.stat()
            except FileNotFoundError:
                continue
            readable(source)
            pending.append(source)


def broken(error, store):
    """Only a fault in this Git directory can mark a clone unreadable."""
    fault = BROKEN.match(str(error).rpartition('\n')[2])
    return fault is not None and (not fault[1] or Path(fault[1]).resolve(strict=True).is_relative_to(store.resolve()))


def git_store(clone):
    """The Git directory of clone, or None. A linked worktree's is its folder in the main repository."""
    store = clone / '.git'
    if store.is_symlink():
        return None
    if store.is_file():
        text = store.read_text(errors='replace')
        if not text.startswith('gitdir: ') or '\0' in text:
            return None
        store = (clone / text[len('gitdir: '):].strip()).resolve()
    return store if store.is_dir() else None


def at_risk(store, tags):
    """rev-list arguments for the commits that go with the clone of store: those no remote holds, and without tags none
    that a tag reaches. A linked worktree's repository stays, so for it only the commits its HEAD reaches and no ref does."""
    if (store / 'commondir').is_file():
        return '--ignore-missing', 'HEAD', '--not', '--glob=refs/*'
    return (*(() if tags else ('--exclude=refs/tags/*',)), '--all', '--not', '--remotes')


def clones(root, tags):
    """Yield (clone, Git directory, readable) for each Git repository under root that has a remote and holds a commit
    no remote holds, or that Git cannot read, and for each linked worktree with commits at_risk. With tags, a commit
    that only a tag reaches counts; without, tags are remote history. A repository with no remote is local scratch
    data. Unreadable means one of the BROKEN faults in a Git directory this user can read in full, with all borrowed
    stores inside root. Any other Git failure raises, and so does any failure in a linked worktree or an unlistable folder."""
    found = []
    for current, directories, _ in os.walk(root, onerror=walk_error):
        current = Path(current)
        directories[:] = sorted(name for name in directories
                                if name not in ('.git', 'node_modules') and not (current / name).is_symlink())
        store = git_store(current)
        if store:
            found.append((current, store))
    for clone, store in found:
        env = clone_env(store)
        linked = (store / 'commondir').is_file()
        if (store / 'refs').is_dir():
            readable(store / 'refs')
        try:
            if not (linked or git(clone, 'remote', env=env)[1]):
                continue
            commit = git(clone, 'rev-list', '-1', *at_risk(store, tags), env=env)[1]
        except RuntimeError as error:
            if linked or not broken(error, store):
                raise
            readable(store)
            borrowed(store, root)
            try:
                commit = git(clone, 'rev-list', '-1', '--ignore-missing', *at_risk(store, tags), env=env)[1]
            except RuntimeError as retry:
                if not broken(retry, store):
                    raise
                commit = ''
            if not commit:
                yield clone, store, False
                continue
        if commit:
            yield clone, store, True


def fsync(path):
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def bundle(clone, store, folder, label):
    """Write the commits of clone at_risk to a bundle in folder and return its name. Git verifies the draft and reads
    its pack back against the repository's objects before the draft gets its name, so a named bundle is complete."""
    env = clone_env(store)
    _, shared = git(clone, 'rev-parse', '--git-path', 'objects', env=env)
    with tempfile.TemporaryDirectory(prefix='.draft-', dir=folder) as temporary:
        draft = Path(temporary) / 'draft.bundle'
        git(clone, 'bundle', 'create', '-q', draft, '--ignore-missing', *at_risk(store, True), env=env)
        try:
            git(clone, 'bundle', 'verify', '-q', draft, env=env)
        except RuntimeError as error:
            if DISCONNECTED not in str(error):
                raise
            draft.unlink()
            fallback = ('HEAD',) if (store / 'commondir').is_file() else ('--exclude=refs/remotes/*', '--all')
            git(clone, 'bundle', 'create', '-q', draft, '--ignore-missing', *fallback, env=env)
            git(clone, 'bundle', 'verify', '-q', draft, env=env)
        objects = Path(temporary) / 'objects'
        objects.mkdir()
        _, heads = git(clone, 'bundle', 'unbundle', draft, env=dict(
            env, GIT_OBJECT_DIRECTORY=str(objects), GIT_ALTERNATE_OBJECT_DIRECTORIES=shared))
        fsync(draft)
        digest = hashlib.sha256((label + '\0' + heads).encode(errors='surrogateescape')).hexdigest()[:12]
        name = '%s-%s.bundle' % (re.sub(r'[^A-Za-z0-9._-]+', '-', label)[-80:], digest)
        os.replace(draft, folder / name)
    fsync(folder)
    return name


def save_unpushed(directory, task_id, path):
    """Bundle the unpushed commits of each clone under path into the job's results.
    Return (bundle names, unreadable clones)."""
    target = Path(directory) / 'results' / ('task-%d' % task_id) / UNPUSHED
    names, unreadable = [], []
    for clone, store, readable_clone in clones(path, tags=False):
        label = str(clone.relative_to(path.parent.parent))
        if not readable_clone:
            unreadable.append(label)
            continue
        if target.resolve() != Path(directory).resolve() / 'results' / ('task-%d' % task_id) / UNPUSHED:
            raise ValueError('%s does not resolve inside the job results' % target)
        target.mkdir(mode=0o700, parents=True, exist_ok=True)
        names.append(bundle(clone, store, target, label))
    return names, unreadable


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


def retained_report(entry):
    """Whether entry is a report that stays: a regular Markdown file of at most REPORT_LIMIT."""
    return entry.name.lower().endswith('.md') and not os.path.islink(entry) and os.path.isfile(entry) and os.path.getsize(entry) <= REPORT_LIMIT


def results_bulk(path, now):
    """Return the entries to stage, or None when the whole folder can go. Retained reports stay,
    and so do bundles of unpushed commits for IDLE_SECONDS after Torii last wrote one."""
    bundles = path / UNPUSHED
    fresh = not bundles.is_symlink() and bundles.is_dir() and now - bundles.stat().st_mtime < IDLE_SECONDS
    entries = list(path.iterdir())
    bulk = [entry for entry in entries if not (retained_report(entry) or fresh and entry == bundles)]
    return bulk if len(bulk) < len(entries) else None


async def judge(store, area, path, now):
    """One row of the report: the entry, its owner, `delete` or `keep`, and the reason."""
    kind, task = owner_of(store, area, path)
    relative = str(path.relative_to(store.directory)) if path.is_relative_to(store.directory) else str(path)
    row = dict(path=relative, owner=None, verdict='keep')
    if retained_report(path):
        return dict(row, reason='a loose Markdown report stays')
    if kind is None:
        age = max(0, now - await asyncio.to_thread(newest, path))
        return dict(row, verdict='delete' if age >= ORPHAN_SECONDS else 'keep',
                    reason='no owner, changed %d days ago' % (age // 86400))
    if kind == 'chat':
        chat = path.name.partition('-')[2]
        row['owner'] = 'chat ' + chat
        open_job = store.db.execute('SELECT id FROM tasks WHERE topic=? AND status IN ' + HOLDERS + ' LIMIT 1',
                                    (chat,)).fetchone()
        if open_job:
            return dict(row, reason='job %d of the chat is open' % open_job['id'])
        return dict(row, verdict='delete', reason='the chat has no open job')
    row['owner'] = 'job %d' % task['id']
    if area == 'scratch' and kind == 'job':
        live = live_work(store, task['id'])
        if live:
            return dict(row, reason=live)
        named = holder(store, task, relative, now)
        if named:
            return dict(row, reason=named)
        if not settled(store, task, now):
            found = await asyncio.to_thread(lambda: next(clones(path, tags=True), None))
            if found:
                return dict(row, reason='%s has commits on no remote' % found[0].relative_to(path.parent))
        return dict(row, verdict='delete', reason='the job has no live work')
    if area == 'results' and kind == 'job':
        if task['status'] not in CLOSED:
            return dict(row, reason='the job is ' + task['status'])
        closed = closed_at(store, task)
        if now - closed < RESULTS_SECONDS:
            return dict(row, reason='closed %d days ago' % ((now - closed) // 86400))
        if results_bulk(path, now) == []:
            return dict(row, reason='only retained Markdown reports remain')
        held = holder(store, task, relative, now) or live_work(store, task['id'])
        if held:
            return dict(row, reason=held)
        return dict(row, verdict='delete', reason='closed %d days ago' % ((now - closed) // 86400))
    if kind == 'other':
        live = live_work(store, task['id'])
        if live:
            return dict(row, reason=live)
        if task['status'] not in CLOSED:
            return dict(row, reason='the job is ' + task['status'])
        return dict(row, verdict='delete' if settled(store, task, now) else 'keep',
                    reason='closed %d h ago' % ((now - closed_at(store, task)) // 3600))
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
    """Judge the entry again under the job's spawn lock, then move it to a stage and delete it.
    A job's recorded tree is saved and moved under the repository lock."""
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
        if await asyncio.to_thread(host_os.open_paths, path):
            row.update(verdict='keep', reason='a live process uses it')
            return False
        kind, task = owner_of(store, area, path)
        if not path.is_dir():
            bulk = [path]
        elif area == 'results':
            bulk = results_bulk(path, now)
            if bulk == []:
                row.update(verdict='keep', reason='only retained Markdown reports remain')
                return False
        done = task is not None and settled(store, task, now)
        if done and area != 'results' and path.is_dir():
            await asyncio.to_thread(unlock_owned, path)
            row['bundles'], row['unreadable'] = await asyncio.to_thread(save_unpushed, store.directory, task['id'], path)
        elif kind == 'recorded':
            nested = await asyncio.to_thread(nested_git, path)
            if nested is not None:
                row.update(verdict='keep', reason='nested Git repository at %s' % nested)
                return False
        if kind == 'recorded':
            moved = await asyncio.to_thread(evict_tree, store.directory, task, project_of(store, task),
                                            'torii save job %s.%s before eviction' % (task['number'], task['iteration']),
                                            not done)
            if not moved:
                row.update(verdict='keep', reason='not a job work tree')
                return False
            row['saved'], stage, row['left_out'] = moved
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
    if task is not None:
        subject = ('bulk from ' if bulk is not None else '') + row['path']
        with store.transaction():
            store.task_note(task['id'], 'Cleanup deleted %s (%d bytes): %s.' % (subject, row['bytes'] or 0, row['reason'])
                            + (' Saved at %s.' % row['saved'] if row.get('saved') else '')
                            + (' Left out: %s.' % listed(row['left_out']) if row.get('left_out') else '')
                            + (' Saved unpushed commits in results/task-%d/%s: %s.' % (task['id'], UNPUSHED, listed(row['bundles']))
                               if row.get('bundles') else '')
                            + (' Git could not read %s.' % listed(row['unreadable']) if row.get('unreadable') else ''))
    return True


def listed(names):
    return ', '.join(names[:5]) + (' and %d more' % (len(names) - 5) if len(names) > 5 else '')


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
    """Record live results text refs, apply the one rule to each entry and write what the pass did to
    cleanup-report.json. A pass stops starting entries after BUDGET and resumes after the last one."""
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
    items = await asyncio.to_thread(entries, store.directory)
    items = sorted((item for item in items if key(item) > cursor), key=key)
    started = time.time()
    ran = await sweeps.arun(store, 'cleanup', items, one, key=key, deadline=deadline)
    remaining = items[items.index(ran[-1]) + 1:] if ran else items
    skipped = sum(not sweeps.waiting(store, 'cleanup', key(item), started) for item in remaining)
    next_cursor = (key(ran[-1]) if ran else cursor) if skipped else ''
    totals = {}
    for row in rows:
        total = totals.setdefault('deleted' if row.get('deleted') else row['verdict'], {'folders': 0, 'bytes': 0})
        total['folders'] += 1
        total['bytes'] += row.get('bytes') or 0
    report = dict(generated=now, cursor=cursor, totals=totals, skipped_for_time=skipped,
                  rows=sorted(rows, key=lambda row: (row['verdict'], -(row.get('bytes') or 0), row['path'])))
    temporary = report_path(store).with_name('cleanup-report.json.tmp')
    temporary.write_text(json.dumps(report, indent=1))
    temporary.replace(report_path(store))
    if next_cursor != cursor:
        with store.db:
            store.put('cleanup_cursor', next_cursor)
    return report
