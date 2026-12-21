"""Warn about idle workers and large open jobs, and keep a daily sample of real bytes per storage root."""

import fcntl
from itertools import chain
import logging
import os
from pathlib import Path
import re
import stat
import struct
import subprocess
import time

from . import cleanup, host_os, scan_process, sweeps, workspaces
from .control_api import job_number
from .host_os import installed_systemd_references, open_paths, path_case_key, systemd_references
from .store import Store

logger = logging.getLogger(__name__)
LIMIT = 10 * 1024 ** 3
OPEN = ('open', 'waiting', 'interrupted')
WORKER_IDLE = 2 * 3600
DAY = 86400
SAMPLE_TIMEOUT = 1800
JOB_AREAS = ('scratch', 'worktrees', workspaces.COW_FOLDER, 'results')
FIEMAP = 0xC020660B
SHARED_EXTENT, LAST_EXTENT = 0x2000, 0x1
HEADER = struct.Struct('=QQLLLL')
EXTENT = struct.Struct('=QQQQQLLLL')


def child_commands(pid):
    if not pid:
        return []
    try:
        result = subprocess.run(['ps', '-A', '-o', 'ppid=,command='], capture_output=True,
                                text=True, timeout=5, check=True)
    except (OSError, subprocess.SubprocessError):
        return []
    commands = []
    for line in result.stdout.splitlines():
        fields = line.strip().split(None, 1)
        if len(fields) != 2 or fields[0] != str(pid):
            continue
        command = ' '.join(fields[1].split())
        match = re.search(r'\beval\s+[\'\"]', command)
        if match and ('shell-snapshot' in command or 'shell_snapshot' in command):
            command = command[match.start():]
        commands.append(command if len(command) <= 150 else command[:149] + '…')
        if len(commands) == 3:
            break
    return commands


def idle_workers(store, now):
    count = 0
    with store.transaction():
        previous = store.get('worker_idle_alerts', {})
        current = {}
        rows = store.db.execute('''SELECT w.*,t.number,t.iteration,t.title,t.status AS task_status
            FROM workers w JOIN tasks t ON t.id=w.task WHERE w.status='running' ''').fetchall()
        for row in rows:
            key = str(row['id'])
            progress = row['last_seq']
            prior = previous.get(key, {})
            old_progress = prior.get('progress')
            if isinstance(old_progress, list):
                old_progress = old_progress[0] if old_progress else None
            waiting = row['task_status'] == 'waiting' or store.db.execute('''SELECT 1 FROM wait_jobs j
                JOIN waits w ON w.id=j.wait WHERE j.task=? AND w.state='armed' LIMIT 1''',
                (row['task'],)).fetchone()
            since = (prior.get('since', now) if old_progress == progress else
                     row['created'] if old_progress is None and progress == 0 else now)
            if waiting:
                since = now
            last_alert = prior.get('alert', 0) if old_progress == progress else 0
            current[key] = {'progress': progress, 'since': since, 'alert': last_alert}
            topic = store.topic(row['topic'])
            if (waiting or now - since < WORKER_IDLE or now - last_alert < WORKER_IDLE or
                    not topic or not topic['enabled'] or store.get('topic_lifecycle:' + row['topic'])):
                continue
            minutes = int((now - since) // 60)
            text = 'Worker %s, job %s "%s", has had no progress for %dh %dm.' % (
                row['id'], job_number(row['number'], row['iteration']), row['title'], minutes // 60, minutes % 60)
            commands = child_commands(row['pid'])
            if commands:
                text += '\nChild processes:\n' + '\n'.join('- ' + command for command in commands)
            text += '\nIf it waits on a loop that cannot end, steer it or stop that loop.'
            store.message_event(row['topic'], text)
            current[key]['alert'] = now
            count += 1
        store.put('worker_idle_alerts', current)
    return count


def file_bytes(path, info, shared):
    """Bytes a regular file holds on disk. On Linux a shared extent counts once per walk, keyed by its device and
    physical address; elsewhere, or when the extent map cannot be read, allocated blocks count."""
    if not host_os.linux():
        return info.st_blocks * 512
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return info.st_blocks * 512
    total, offset, buffer = 0, 0, bytearray(HEADER.size + 256 * EXTENT.size)
    try:
        while True:
            HEADER.pack_into(buffer, 0, offset, 2 ** 64 - 1, 0, 0, 256, 0)
            fcntl.ioctl(fd, FIEMAP, buffer)
            mapped = HEADER.unpack_from(buffer)[3]
            for index in range(mapped):
                logical, physical, length, _, _, flags, _, _, _ = EXTENT.unpack_from(buffer, HEADER.size + index * EXTENT.size)
                offset = logical + length
                if not flags & SHARED_EXTENT:
                    total += length
                elif (info.st_dev, physical) not in shared:
                    shared.add((info.st_dev, physical))
                    total += length
            if not mapped or flags & LAST_EXTENT:
                return total
    except OSError:
        return info.st_blocks * 512
    finally:
        os.close(fd)


def walk(root, detail=()):
    """Real bytes under root for each top-level entry, and for each 'entry/child' when the entry is in detail.
    Symbolic links are not followed, an inode with several links counts once, and an unreadable folder counts empty."""
    sizes, linked, shared = {}, set(), set()
    stack = [(root, ())]
    while stack:
        folder, labels = stack.pop()
        try:
            entries = list(os.scandir(folder))
        except OSError:
            continue
        for entry in entries:
            try:
                info = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            names = labels or (entry.name,)
            if len(labels) == 1 and labels[0] in detail:
                names = labels + (labels[0] + '/' + entry.name,)
            if stat.S_ISREG(info.st_mode):
                if info.st_nlink > 1 and (info.st_dev, info.st_ino) in linked:
                    continue
                if info.st_nlink > 1:
                    linked.add((info.st_dev, info.st_ino))
                size = file_bytes(entry.path, info, shared)
            else:
                size = info.st_blocks * 512
            for name in names:
                sizes[name] = sizes.get(name, 0) + size
            if stat.S_ISDIR(info.st_mode):
                stack.append((entry.path, names))
    return sizes


def gigabytes(size):
    return '%.1f GB' % (size / 1024 ** 3)


def alarm(store, task, size, parts):
    row = store.db.execute('SELECT base FROM job_size_alarms WHERE task=?', (task['id'],)).fetchone()
    if row and size < row['base']:
        with store.transaction():
            store.db.execute('UPDATE job_size_alarms SET base=? WHERE task=?', (size, task['id']))
        return False
    if size < (row['base'] + LIMIT if row else LIMIT):
        return False
    topic = store.topic(task['topic']) or {}
    biggest = ', '.join('%s %s' % (name, gigabytes(part)) for name, part in
                        sorted(parts.items(), key=lambda item: (-item[1], item[0]))[:3])
    text = 'Storage alarm: job %s "%s" in %s uses %s in scratch, worktree and results. Biggest: %s.' % (
        job_number(task['number'], task['iteration']), task['title'], topic.get('name') or task['topic'],
        gigabytes(size), biggest)
    home = store.get('coordinator_home_topic')
    with store.transaction():
        store.db.execute('INSERT INTO job_size_alarms(task,base) VALUES (?,?) ON CONFLICT(task) DO UPDATE SET base=excluded.base',
                         (task['id'], size))
        if not store.get('topic_lifecycle:' + task['topic']):
            store.message_event(task['topic'], text)
        if home and store.topic(home):
            store.enqueue_report(home, text)
    logger.info('job size alarm job=%s bytes=%s', task['id'], size)
    return True


def mention_pattern(paths):
    alternatives = '|'.join(re.escape(str(path)) for path in paths)
    boundary = r'(?:(?<![\w./-])|(?<=[\s=+!:@|]-))'
    return re.compile(boundary + r'''(?:%s)(?=$|[/\s'";,):])''' % alternatives)


def caller_pids(commands):
    parents = {pid: ppid for _, pid, ppid, _ in commands}
    callers, pid = set(), str(os.getpid())
    while pid != '0' and pid not in callers:
        callers.add(pid)
        pid = parents.get(pid, '0')
    return callers


def path_users(root, jobs, *, per_entry=False, failures=None, installed_units=False, launch_agents=(),
               skip_caller_commands=False):
    """Return one reason to keep each job whose folders are in use."""
    used = {}
    probe = 'process'
    try:
        folders = {str(path): task for task, paths in jobs.items() for path in paths}
        commands = host_os.process_commands(include_linux=skip_caller_commands)
        skip_commands = caller_pids(commands) if skip_caller_commands else ()
        if not per_entry:
            open_folders = {path_case_key(path): task for path, task in folders.items()}
            for path, pid in open_paths(root, owners=True, skip_commands=skip_commands).items():
                opened = Path(path_case_key(path))
                for parent in (opened, *opened.parents):
                    if str(parent) in open_folders:
                        used.setdefault(open_folders[str(parent)], 'process pid ' + str(pid))
        pattern = mention_pattern(folders)
        for uid, pid, _, command in host_os.process_command_references(commands):
            if uid == str(os.getuid()) and pid not in skip_commands:
                for match in pattern.finditer(command):
                    used.setdefault(folders[match[0]], 'process pid ' + pid)
        probe = 'systemd'
        units = systemd_references(fallback_on_error=installed_units)
        if installed_units:
            units = chain(units, installed_systemd_references())
        for unit, content in units:
            for match in pattern.finditer(content.replace(r'\x20', ' ').replace(r'\ ', ' ')):
                used.setdefault(folders[match[0]], 'systemd user unit ' + unit)
        probe = 'LaunchAgent'
        for plist, values in host_os.launch_agent_references(launch_agents):
            for value in values:
                for match in pattern.finditer(value):
                    used.setdefault(folders[match[0]], 'LaunchAgent ' + plist.name)
        return used
    except Exception as error:
        reason = path_scan_reason(probe, error)
        if failures is not None:
            failures.append(reason)
        return {task: used.get(task, reason) for task in jobs}


def path_scan_reason(probe, error):
    return '%s path use scan failed (%s)' % (probe, type(error).__name__)


def sample(store, now):
    """Keep each storage root's real bytes, then check each open job's size and note its results size."""
    marks = ','.join('?' for _ in OPEN)
    tasks = [dict(row) for row in store.db.execute('SELECT * FROM tasks WHERE status IN (%s) ORDER BY id' % marks, OPEN)]
    names = {'task-%d' % task['id'] for task in tasks}
    found = cleanup.roots(store.directory)
    sizes = {}

    def take(item):
        area, root = item
        sizes[area] = scan_process.run(walk, str(root), names, timeout=SAMPLE_TIMEOUT)
        with store.transaction():
            store.db.execute('INSERT OR REPLACE INTO storage_samples(root,taken,bytes) VALUES (?,?,?)',
                             (area, now, sum(size for name, size in sizes[area].items() if '/' not in name)))
    sweeps.run(store, 'storage-sample', found, take, key=lambda item: item[0])
    if any(area in JOB_AREAS and area not in sizes for area, _ in found):
        return 0
    alarms = 0
    for task in tasks:
        name = 'task-%d' % task['id']
        parts = {area + key[len(name):]: size for area in JOB_AREAS for key, size in sizes.get(area, {}).items()
                 if key.startswith(name + '/')}
        alarms += alarm(store, task, sum(sizes.get(area, {}).get(name, 0) for area in JOB_AREAS), parts)
        with store.transaction():
            store.db.execute('''INSERT INTO job_results_sizes(task,bytes,measured) VALUES (?,?,?)
                ON CONFLICT(task) DO UPDATE SET bytes=excluded.bytes,measured=excluded.measured''',
                (task['id'], sizes.get('results', {}).get(name, 0), now))
    return alarms


def sweep(directory, now=None):
    now = time.time() if now is None else now
    store = Store(Path(directory), token_file=Path(directory) / 'job-limits-no-token', existing=True)
    alarms = 0
    try:
        alarms += idle_workers(store, now)
        if not store.db.execute('SELECT 1 FROM storage_samples WHERE taken>?', (now - DAY,)).fetchone():
            alarms += sample(store, now)
        marks = ','.join('?' for _ in OPEN)
        for table in ('job_size_alarms', 'job_results_sizes'):
            stale = 'FROM %s WHERE task NOT IN (SELECT id FROM tasks WHERE status IN (%s))' % (table, marks)
            if store.db.execute('SELECT 1 ' + stale + ' LIMIT 1', OPEN).fetchone():
                with store.transaction():
                    store.db.execute('DELETE ' + stale, OPEN)
    finally:
        store.close()
    return alarms
