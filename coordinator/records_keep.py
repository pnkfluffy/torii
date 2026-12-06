"""Queue and deliver files saved with KEEP."""

import fcntl
import hashlib
import os
import re
from pathlib import Path
import shutil
import time
import uuid
from datetime import datetime, timezone

from . import sweeps
from . import records_journal


def install_keep(store):
    store.db.execute('''CREATE TABLE IF NOT EXISTS keep_queue (
        id TEXT PRIMARY KEY, task INTEGER NOT NULL, source TEXT NOT NULL, name TEXT NOT NULL,
        reason TEXT NOT NULL, destination TEXT NOT NULL, created REAL NOT NULL,
        next_attempt REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, notified INTEGER NOT NULL DEFAULT 0)''')
    store.db.execute('''CREATE TABLE IF NOT EXISTS keep_links (
        id TEXT PRIMARY KEY, task INTEGER NOT NULL, locator TEXT NOT NULL, reason TEXT NOT NULL)''')


def keep_destination(store, topic):
    cwd = (store.topic(topic) or {}).get('cwd')
    return store.get('keep_destination:' + topic) or 'dir:' + str(Path(cwd) / 'KEEP' if cwd else store.directory / 'keep' / records_journal.slug(topic))


def validate_destination(value):
    if not value.startswith('dir:') or not Path(value[4:]).is_absolute():
        raise ValueError('Destination must be an absolute dir: path.')
    return value


def keep_job(store, ctx, task_id):
    if task_id is not None:
        job = store.task_get(task_id)
        if job and (not ctx.topic or job['topic'] == ctx.topic):
            return job
    elif ctx.topic:
        opened = store.tasks_list(topic=ctx.topic, status='open')
        if len(opened) == 1:
            return opened[0]
    raise ValueError('Cannot identify one job. Supply task= with its global id.')


def op_keep_destination(store, ctx, to=None):
    from .control_api import Refused, Result
    if not ctx.topic:
        raise Refused('Choose a chat first.')
    if to is not None:
        if ctx.source not in ('telegram', 'cli'):
            raise Refused('Only the owner can change a chat destination.')
        try:
            to = validate_destination(to)
            target = Path(to[4:])
            if not target.is_dir() or not os.access(target, os.W_OK):
                raise ValueError('Destination directory must exist and be writable.')
        except ValueError as error:
            raise Refused(str(error)) from None
        with store.transaction():
            store.put('keep_destination:' + ctx.topic, to)
    destination = keep_destination(store, ctx.topic)
    return Result(True, 'Keep destination: ' + destination, {'destination': destination})


QUEUE_COUNT_LIMIT = 100
QUEUE_BYTES_LIMIT = 1_000_000_000


def clean_keep_queue(store, folder):
    rows = store.db.execute('SELECT task,id FROM keep_queue').fetchall()
    live = {}
    for row in rows:
        name = '%s-%s' % (row['task'], row['id'])
        snapshot = folder / name
        if not snapshot.exists():
            with store.transaction():
                store.db.execute('DELETE FROM keep_queue WHERE id=?', (row['id'],))
            records_journal.logger.warning('Dropped keep queue entry %s because its snapshot is missing', row['id'])
        else:
            live[name] = snapshot.stat().st_size
    for item in folder.iterdir():
        if item.name not in live and re.fullmatch(r'(?:\.[0-9a-f]{32}|[0-9]+-[0-9a-f]{32})', item.name) and item.is_file():
            item.unlink()
    return live


def _digest(path):
    found = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            found.update(block)
    return found.hexdigest()


def earlier_save(store, job, name, destination, size, digest):
    """The locator or queue id of an earlier save of the same bytes and name by this job to the same folder."""
    folder = Path((destination or keep_destination(store, job['topic']))[4:])
    saved = re.compile(r'[0-9a-f]{32}-' + re.escape(name))
    for row in store.db.execute('SELECT locator FROM keep_links WHERE task=? ORDER BY rowid DESC', (job['id'],)):
        path = Path(row['locator'][4:])
        if (row['locator'].startswith('dir:') and path.parent == folder and saved.fullmatch(path.name)
                and not path.is_symlink() and path.is_file() and path.stat().st_size == size and _digest(path) == digest):
            return {'locator': row['locator']}
    for row in store.db.execute('SELECT id FROM keep_queue WHERE task=? AND name=? AND destination=? ORDER BY created DESC',
                                (job['id'], name, destination)):
        snapshot = store.directory / 'keep' / 'queue' / ('%s-%s' % (job['id'], row['id']))
        if snapshot.is_file() and snapshot.stat().st_size == size and _digest(snapshot) == digest:
            return {'queued': row['id']}
    return None


def op_keep_save(store, ctx, path, reason, to=None, large=False, task=None):
    from .control_api import Refused, Result
    try:
        source = Path(path).expanduser().absolute()
        if not source.is_file() or source.is_symlink():
            raise ValueError('Supply a regular file, not a symbolic link.')
        if not reason.strip():
            raise ValueError('A reason is required.')
        job = keep_job(store, ctx, task)
        destination = validate_destination(to) if to else ''
        from .workspaces import directory
        folder = directory(store.directory / 'keep' / 'queue', store.directory)
        token = uuid.uuid4().hex
        snapshot = folder / ('%s-%s' % (job['id'], token))
        temporary = folder / ('.' + token)
        with (folder.parent / '.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            live = clean_keep_queue(store, folder)
            total = sum(live.values())
            descriptor = os.open(str(source), os.O_RDONLY | os.O_NOFOLLOW)
            with os.fdopen(descriptor, 'rb') as incoming:
                before = os.fstat(incoming.fileno())
                if before.st_size > 10_000_000 and not large:
                    raise ValueError('Files over 10 MB need large=true and a reason explaining why the large file is needed.')
                if len(live) >= QUEUE_COUNT_LIMIT or total + before.st_size > QUEUE_BYTES_LIMIT:
                    raise ValueError('Keep queue is full (100 entries or 1 GB). Drop an entry with keep.drop.')
                digest = hashlib.sha256()
                with temporary.open('xb') as outgoing:
                    for block in iter(lambda: incoming.read(1 << 20), b''):
                        digest.update(block)
                        outgoing.write(block)
                    outgoing.flush()
                    os.fsync(outgoing.fileno())
                after = os.fstat(incoming.fileno())
                if (before.st_size, before.st_mtime_ns, before.st_ino) != (after.st_size, after.st_mtime_ns, after.st_ino):
                    raise ValueError('Source changed during save; retry with a stable file.')
            earlier = earlier_save(store, job, source.name, destination, before.st_size, digest.hexdigest())
            if earlier is not None:
                temporary.unlink()
                if 'locator' in earlier:
                    return Result(True, 'Already saved ' + earlier['locator'], dict(earlier, duplicate=True))
                return Result(True, 'Same save already queued for retry.', dict(earlier, duplicate=True), state='queued')
            now = time.time()
            with store.transaction():
                store.db.execute('INSERT INTO keep_queue VALUES (?,?,?,?,?,?,?,?,0,0)',
                                 (token, job['id'], str(source), source.name, reason.strip(), destination, now, now))
                temporary.rename(snapshot)
        locator = keep_now(store, token)
        if locator:
            return Result(True, 'Saved ' + locator, {'locator': locator})
        return Result(True, 'Save queued for retry.', {'queued': token}, state='queued')
    except (ValueError, OSError) as error:
        if 'temporary' in locals() and temporary.exists():
            temporary.unlink()
        raise Refused(str(error)) from None


def move_snapshot(store, row):
    snapshot = store.directory / 'keep' / 'queue' / ('%s-%s' % (row['task'], row['id']))
    snapshot.unlink(missing_ok=True)


def op_keep_drop(store, ctx, id):
    from .control_api import Refused, Result
    folder = store.directory / 'keep'
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / '.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        row = store.db.execute('SELECT q.*,t.topic FROM keep_queue q JOIN tasks t ON t.id=q.task WHERE q.id=?', (id,)).fetchone()
        if not row or ctx.topic and row['topic'] != ctx.topic:
            raise Refused('Unknown queued keep entry in this chat.')
        with store.transaction():
            store.db.execute('DELETE FROM keep_queue WHERE id=?', (id,))
        try:
            move_snapshot(store, row)
        except OSError as error:
            raise Refused(str(error)) from None
    return Result(True, 'Dropped keep entry ' + id + '.')


def deliver_keep(store, token):
    folder = store.directory / 'keep'
    with (folder / '.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        row = store.db.execute('SELECT q.*,t.topic FROM keep_queue q JOIN tasks t ON t.id=q.task WHERE q.id=?', (token,)).fetchone()
        if not row:
            return None
        snapshot = folder / 'queue' / ('%s-%s' % (row['task'], token))
        if not snapshot.exists():
            with store.transaction():
                store.db.execute('DELETE FROM keep_queue WHERE id=?', (token,))
            records_journal.logger.warning('Dropped keep queue entry %s because its snapshot is missing', token)
            return None
        target = Path((row['destination'] or keep_destination(store, row['topic']))[4:])
        if row['destination'] and not target.parent.exists():
            target = Path(keep_destination(store, row['topic'])[4:])
        if not target.exists() and not target.is_symlink() and target.parent.is_dir():
            target.mkdir(exist_ok=True)
        if not target.is_dir():
            raise OSError('Destination directory is unavailable')
        destination = target / (token + '-' + row['name'])
        temporary = target / ('.' + token + '.tmp')
        with snapshot.open('rb') as incoming, temporary.open('wb') as outgoing:
            shutil.copyfileobj(incoming, outgoing)
            outgoing.flush()
            os.fsync(outgoing.fileno())
        os.replace(temporary, destination)
        cwd = (store.topic(row['topic']) or {}).get('cwd')
        if cwd and target.resolve() == (Path(cwd) / 'KEEP').resolve():
            manifest = target / 'MANIFEST.md'
            line = '- %s | %s | job %s, %s | %s\n' % (
                destination.name.replace('\n', ' '), ' '.join(row['reason'].splitlines()),
                row['task'], ' '.join(row['source'].splitlines()), datetime.now(timezone.utc).date().isoformat())
            existing = manifest.read_text(encoding='utf-8') if manifest.exists() else ''
            if not any(entry.startswith('- ' + destination.name + ' | ') for entry in existing.splitlines()):
                with manifest.open('a', encoding='utf-8') as stream:
                    if existing and not existing.endswith('\n'):
                        stream.write('\n')
                    stream.write(line)
                    stream.flush()
                    os.fsync(stream.fileno())
        locator = 'dir:' + str(destination)
        with store.transaction():
            store.db.execute('INSERT OR IGNORE INTO keep_links VALUES (?,?,?,?)', (token, row['task'], locator, row['reason']))
            store.db.execute('DELETE FROM keep_queue WHERE id=?', (token,))
        try:
            move_snapshot(store, row)
        except OSError:
            records_journal.logger.warning('Saved keep snapshot could not be deleted')
        return locator


def keep_now(store, token):
    """Deliver one queued keep save. A failure is a sweep failure, so its retries back off."""
    delivered = []
    sweeps.run(store, 'keep-delivery', [token], lambda token: delivered.append(deliver_keep(store, token)),
               area='records')
    return delivered[0] if delivered else None


def retry_keep(store):
    folder = store.directory / 'keep' / 'queue'
    if folder.is_dir():
        with (folder.parent / '.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            clean_keep_queue(store, folder)
    sweeps.run(store, 'keep-delivery', [row['id'] for row in store.db.execute('SELECT id FROM keep_queue ORDER BY created')],
               lambda token: deliver_keep(store, token), area='records', limit=1)
    for row in store.db.execute('''SELECT q.id,t.topic,t.number FROM keep_queue q JOIN tasks t ON t.id=q.task
        WHERE q.notified=0 AND q.created<=?''', (time.time() - 7 * 86400,)).fetchall():
        with store.transaction():
            updated = store.db.execute('UPDATE keep_queue SET notified=1 WHERE id=? AND notified=0', (row['id'],))
            if updated.rowcount:
                store.enqueue_report(row['topic'], 'A keep save for job %s has waited 7 days. Use keep.drop id=%s to drop it.' % (row['number'], row['id']))


def retry_keep_in_thread(directory):
    from .store import Store
    store = Store(directory, existing=True)
    try:
        store.db.execute('PRAGMA foreign_keys=ON')
        retry_keep(store)
    finally:
        store.close()
