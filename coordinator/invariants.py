"""Check pending work and notify the home chat when it exceeds a budget."""

import errno
import os
from pathlib import Path
import shutil
import subprocess
import time

from . import host_os, problems, records, records_journal, sweeps, workspaces
from .store import Store


DAY = 86400
GIB = 1024 ** 3
CHECKS = (
    ('record-missing', 600, None),
    ('outbox', 900, 'SELECT MIN(created) FROM outbox WHERE delivered=0 AND retired=0'),
    ('worker-temp', 3600, "SELECT MIN(w.updated) FROM worker_temp_state s JOIN workers w ON w.id=s.worker WHERE s.pending!=0 AND w.status IN ('done','interrupted')"),
    ('sweep', DAY, 'SELECT MIN(since) FROM sweep_failures WHERE failed>?'),
    ('finish', 21600, "SELECT MIN(s.created) FROM tasks t JOIN task_stamps s ON s.task=t.id AND s.iteration=t.iteration AND s.stage=t.finish WHERE t.status='open'"),
    ('parent-orphan', 1800, "SELECT MIN(m.turn_started) FROM messages m WHERE m.kind='owner' AND m.delivered='received' "
                            "AND m.turn_started>? AND NOT EXISTS (SELECT 1 FROM parent_reply_owners p WHERE p.message=m.id)"),
)
PENDING_TEXT = {
    'record-missing': 'Closed jobs without a record after 10 min',
    'outbox': 'Messages not delivered after 15 min',
    'worker-temp': 'Finished workers with temporary files not cleared after 1 h',
    'sweep': 'Periodic cleanup has failed for over a day',
    'finish': 'Jobs reached their finish stage but are still open after 6 h',
    'parent-orphan': 'Owner messages started a chat agent turn but got no reply or notice after 30 min',
}
PENDING_JOBS = {
    'outbox': 'SELECT task AS id, MIN(created) AS since FROM outbox WHERE delivered=0 AND retired=0 AND task IS NOT NULL GROUP BY task',
    'worker-temp': "SELECT w.task AS id, MIN(w.updated) AS since FROM worker_temp_state s JOIN workers w ON w.id=s.worker WHERE s.pending!=0 AND w.status IN ('done','interrupted') AND w.task IS NOT NULL GROUP BY w.task",
    'finish': "SELECT t.id, MIN(s.created) AS since FROM tasks t JOIN task_stamps s ON s.task=t.id AND s.iteration=t.iteration AND s.stage=t.finish WHERE t.status='open' GROUP BY t.id",
}


def recent(now):
    """A failing sweep item tries again at least once per sweeps.LIMIT; an older row belongs to a gone item."""
    return now - sweeps.LIMIT - 3600


def summary(labels):
    return ', '.join([*labels[:3], *(['and %d more' % (len(labels) - 3)] if len(labels) > 3 else [])])


def job_list(rows):
    return summary(['#%s (%s)' % (row['number'], row['name']) for row in rows])


def sweep_item(store, item):
    path, directory = Path(item), Path(store.directory)
    if not path.is_absolute():
        return item
    base = next((root for root in (directory, directory.resolve()) if path != root and path.is_relative_to(root)), None)
    return str(path.relative_to(base)) if base else (path.name or item)


def pending_text(store, code, budget, now):
    text = PENDING_TEXT.get(code, code + ' has exceeded its time budget')
    if code == 'sweep':
        grouped = {}
        for sweep, item in store.db.execute(
                'SELECT sweep, item FROM sweep_failures WHERE failed>? AND since<=? ORDER BY sweep, since, item',
                (recent(now), now - budget)).fetchall():
            grouped.setdefault(sweep, []).append(sweep_item(store, item))
        parts = ['%s (%d %s: %s)' % (name, len(items), 'item' if len(items) == 1 else 'items', summary(items))
                 for name, items in grouped.items()]
        return text + (': ' + ', '.join(parts) if parts else '') + '.'
    if query := PENDING_JOBS.get(code):
        rows = store.db.execute(
            'SELECT t.number, p.name FROM (' + query + ') pending JOIN tasks t ON t.id=pending.id '
            'JOIN topics p ON p.id=t.topic WHERE pending.since<=? ORDER BY pending.since, t.id',
            (now - budget,)).fetchall()
        if rows:
            return text + ': ' + job_list(rows)
    return text + '.'


def notice(store, code, text, now):
    topic = store.get('coordinator_home_topic')
    if not topic or not store.topic(topic):
        return False
    key = 'invariant_alarm:' + code
    with store.transaction():
        previous = store.get(key)
        if previous is not None and now - previous < DAY or problems.record(store, 'invariants', code, text, every=DAY) is None:
            return False
        store.enqueue_report(topic, 'Torii alert: ' + text)
        store.put(key, now)
    return True


def pending_since(store, key, active, now):
    setting = 'invariant_pending:' + key
    previous = store.get(setting)
    value = None if not active else (now if previous is None else previous)
    if value != previous:
        with store.transaction():
            store.put(setting, value)
    return value


def large_tree(path, limit):
    total = 0
    if path.is_symlink():
        return False
    def failed(error):
        raise error
    for root, directories, files in os.walk(path, followlinks=False, onerror=failed):
        directories[:] = [name for name in directories if not (Path(root) / name).is_symlink()]
        for name in files:
            item = Path(root) / name
            if not item.is_symlink():
                total += item.stat().st_size
            if total > limit:
                return True
    return False


def check_pending(store, now):
    sweeps.run(store, 'check', CHECKS, lambda check: pending_check(store, now, *check), area='invariants',
               key=lambda check: check[0])


def pending_check(store, now, code, budget, query):
    if code == 'record-missing':
        check_missing_records(store, now, budget)
        return
    oldest = store.db.execute(query, (recent(now),) if code in ('sweep', 'parent-orphan') else ()).fetchone()[0]
    if oldest is not None and oldest <= now - budget:
        notice(store, code, pending_text(store, code, budget, now), now)


def check_missing_records(store, now, budget):
    rows = store.db.execute("""SELECT t.id,t.number,COALESCE(p.name,t.topic) AS name,i.record
        FROM task_iterations i JOIN tasks t ON t.id=i.task LEFT JOIN topics p ON p.id=t.topic
        WHERE i.closed<=? AND i.outcome IN ('done','dropped')
        GROUP BY t.id,i.record ORDER BY MIN(i.closed),t.id""", (now - budget,))
    missing = {}
    for row in rows:
        if row['id'] not in missing and (row['record'] is None or not (store.directory / row['record']).is_file()):
            missing[row['id']] = row
    if missing:
        notice(store, 'record-missing', PENDING_TEXT['record-missing'] + ': ' + job_list(list(missing.values())), now)


def check_git(store, now):
    root = store.directory / 'records'
    if not (root / '.git').is_dir():
        return
    result = subprocess.run(['git', '-C', str(root), 'status', '--porcelain', '--untracked-files=all', '--', *records.TRACKED],
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=30, check=True)
    since = pending_since(store, 'uncommitted', bool(result.stdout), now)
    if since is not None and since <= now - 3 * 3600:
        notice(store, 'uncommitted', 'Job records have remained uncommitted for over three hours.', now)
    status = store.get('records_sync_status', {}) or {}
    since = pending_since(store, 'unpushed', bool(store.get('records_sync', False) and status.get('ahead')), now)
    if since is not None and since <= now - DAY:
        notice(store, 'unpushed', 'Job records have remained unpushed for over one day.', now)


def check_disk(store, now):
    usage = shutil.disk_usage(store.directory)
    if usage.free / usage.total < 0.15:
        notice(store, 'disk', 'Free disk space is below 15 percent.', now)
    if workspaces.volume_available(store.directory) and (root := workspaces.cow_root(store.directory)).stat().st_dev != store.directory.stat().st_dev:
        usage = shutil.disk_usage(root)
        if usage.free / usage.total < 0.15:
            notice(store, 'cow-disk', 'Free space on the copy-on-write worktree volume is below 15 percent.', now)


def check_trash(store, now):
    if large_tree(host_os.trash_directory(), 100 * GIB):
        notice(store, 'trash', 'Trash exceeds 100 GiB.', now)


def check_idle(store, now):
    rows = store.db.execute("""SELECT t.* FROM tasks t WHERE t.status IN ('open','waiting','interrupted')
        AND t.updated<=? AND NOT EXISTS (SELECT 1 FROM workers w WHERE w.task=t.id AND w.updated>?)
        AND NOT EXISTS (SELECT 1 FROM workers w WHERE w.task=t.id AND w.status IN
        ('queued','running','waiting_for_secret','waiting_for_quota')) ORDER BY t.updated, t.id""", (now - DAY, now - DAY)).fetchall()
    large = []
    for row in rows:
        name = 'task-' + str(row['id'])
        paths = [store.directory / 'scratch' / name, store.directory / 'results' / name,
                 Path(row['worktree'] or store.directory / 'worktrees' / name)]
        errors = []
        sizes = [records_journal.storage_bytes(path, errors) if os.path.lexists(path) else 0 for path in paths]
        if any(size is None for size in sizes):
            detail = '; '.join('%s (%s)' % (error.filename, errno.errorcode.get(error.errno, type(error).__name__))
                               for error in errors)
            problems.record(store, 'invariants', 'idle-size-failed', 'Job storage could not be measured: ' + detail,
                            task=row['id'], every=3600)
            continue
        if sum(sizes) > 5 * GIB:
            large.append({'number': row['number'], 'name': '%s, %.1f GiB' % (store.topic(row['topic'])['name'], sum(sizes) / GIB)})
    if large:
        notice(store, 'idle-large', 'Idle open jobs over 5 GiB: ' + job_list(large), now)


def check_growth(store, now):
    """Alarm when storage roots' last two daily samples, the newer one under a day old, show over 10 GiB a day."""
    rows = store.db.execute("""SELECT n.root,n.taken,n.bytes,o.taken,o.bytes FROM storage_samples n
        JOIN storage_samples o ON o.root=n.root AND o.taken=(SELECT MAX(taken) FROM storage_samples WHERE root=n.root AND taken<n.taken)
        WHERE n.taken>? AND n.taken=(SELECT MAX(taken) FROM storage_samples WHERE root=n.root)""", (now - DAY,))
    growing = sorted(((rate, root, size) for root, taken, size, before, old in rows
                      if (rate := (size - old) * DAY / (taken - before)) > 10 * GIB), key=lambda item: (-item[0], item[1]))
    if growing:
        detail = ', '.join('%s (+%.1f GiB/day to %.1f GiB)' % (root, rate / GIB, size / GIB) for rate, root, size in growing)
        notice(store, 'root-growth', 'Storage roots grew over 10 GiB a day: ' + detail + '.', now)


def check_storage(store, now):
    """Disk space each run; Trash size, idle job sizes and storage root growth at most once an hour."""
    hourly = now - (store.get('invariant_storage_checked', 0) or 0) >= 3600
    sweeps.run(store, 'check', [('disk', check_disk)] + ([('trash', check_trash), ('idle', check_idle), ('growth', check_growth)] if hourly else []),
               lambda check: check[1](store, now), area='invariants', key=lambda check: check[0])
    if hourly:
        with store.transaction():
            store.put('invariant_storage_checked', now)


def run(directory):
    store = Store(Path(directory), existing=True)
    try:
        now = time.time()
        check_pending(store, now)
        sweeps.run(store, 'check', ['git'], lambda name: check_git(store, now), area='invariants')
        check_storage(store, now)
    finally:
        store.close()
