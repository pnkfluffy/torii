"""Warn about idle workers and large open jobs, and expire old Trash when the disk is low."""

from itertools import chain
import logging
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import time

from . import host_os, problems, scan_process, sweeps, workspaces
from .control_api import job_number
from .host_os import installed_systemd_references, open_paths, path_case_key, systemd_references
from .store import Store

logger = logging.getLogger(__name__)
LIMIT = 10 * 1024 ** 3
OPEN = ('open', 'waiting', 'interrupted')
WORKER_IDLE = 2 * 3600
LOW_DISK = 0.10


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


def usage(label, root):
    total, newest, parts, seen = 0, None, {}, set()
    try:
        info = root.lstat()
    except FileNotFoundError:
        return total, newest, parts
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError('Job folder is not a directory')
    newest = info.st_mtime
    stack = [(root, None)]
    while stack:
        folder, part = stack.pop()
        try:
            entries = list(os.scandir(folder))
        except FileNotFoundError:
            continue
        for entry in entries:
            try:
                info = entry.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue
            name = part or label + '/' + entry.name
            newest = max(newest, info.st_mtime)
            if (info.st_dev, info.st_ino) not in seen:
                seen.add((info.st_dev, info.st_ino))
                total += info.st_blocks * 512
                parts[name] = parts.get(name, 0) + info.st_blocks * 512
            if stat.S_ISDIR(info.st_mode):
                stack.append((entry.path, name))
    return total, newest, parts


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
    text = 'Storage alarm: job %s "%s" in %s uses %s in scratch and worktree. Biggest: %s.' % (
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


def scan_usage(scratch, worktree, results):
    return usage('scratch', scratch), usage('worktree', worktree), usage('results', results)


def note_results(store, task, size, now):
    with store.transaction():
        store.db.execute('''INSERT INTO job_results_sizes(task,bytes,measured) VALUES (?,?,?)
            ON CONFLICT(task) DO UPDATE SET bytes=excluded.bytes,measured=excluded.measured''', (task['id'], size, now))


def bounded_scan(store, function, *args):
    try:
        return scan_process.run(function, *args)
    except Exception as error:
        try:
            problems.record(store, 'cleanup', 'scan-failed', type(error).__name__, every=300)
        except Exception:
            logger.warning('cleanup scan failure could not be recorded', exc_info=True)
        raise scan_process.ScanError('cleanup scan failed') from error


def low_disk(store):
    usage = shutil.disk_usage(store.directory)
    return usage.free / usage.total < LOW_DISK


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


def measure(store, task, now):
    (size, _, parts), (more, _, other), (results, _, _) = bounded_scan(
        store, scan_usage, workspaces.scratch(store, task['id']),
        workspaces._workspace_target(store.directory, task['id']),
        store.directory / 'results' / ('task-' + str(task['id'])))
    alarms = alarm(store, task, size + more, dict(parts, **other))
    note_results(store, task, results, now)
    return alarms


def sweep(directory, now=None):
    now = time.time() if now is None else now
    store = Store(Path(directory), token_file=Path(directory) / 'job-limits-no-token', existing=True)
    alarms = 0
    try:
        alarms += idle_workers(store, now)
        marks = ','.join('?' for _ in OPEN)
        counted = []
        sweeps.run(store, 'job-size', [dict(row) for row in store.db.execute(
            'SELECT * FROM tasks WHERE status IN (%s) ORDER BY id' % marks, OPEN)],
            lambda task: counted.append(measure(store, task, now)),
            key=lambda task: task['id'], refs=lambda task: {'task': task['id']})
        alarms += sum(counted)
        low = low_disk(store)
        if low:
            problems.record(store, 'cleanup', 'low-disk', 'Free space on the state volume is below %d percent: Torii '
                            'Trash entries older than %d hours expire.' % (LOW_DISK * 100, host_os.TRASH_SECONDS // 3600),
                            every=3600)
            try:
                logger.info('low disk Trash expiry freed bytes=%d', host_os.expire_trash(now))
                volume_trash = workspaces.trash_for(store.directory, workspaces.cow_root(store.directory))
                if workspaces.volume_available(store.directory) and volume_trash.is_dir():
                    logger.info('low disk volume Trash expiry freed bytes=%d', host_os.expire_trash(now, volume_trash))
            except OSError as error:
                problems.record(store, 'cleanup', 'trash-expiry-failed', '%s: %s' % (type(error).__name__, error), every=3600)
        for table in ('job_size_alarms', 'job_results_sizes'):
            stale = 'FROM %s WHERE task NOT IN (SELECT id FROM tasks WHERE status IN (%s))' % (table, marks)
            if store.db.execute('SELECT 1 ' + stale + ' LIMIT 1', OPEN).fetchone():
                with store.transaction():
                    store.db.execute('DELETE ' + stale, OPEN)
    finally:
        store.close()
    return alarms
