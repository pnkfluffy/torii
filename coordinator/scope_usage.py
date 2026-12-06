"""CPU and memory samples of a worker's systemd scope in one local journal."""

import fcntl
import json
import os
from pathlib import Path
import threading
import time

from . import host_os, log


INTERVAL = 600
RETENTION = 30 * 24 * 60 * 60
PROC_CGROUP = Path('/proc/self/cgroup')
CGROUP_ROOT = Path('/sys/fs/cgroup')
PENDING_FINAL = 'usage-terminated.json'
CPU_FIELDS = {'usage_usec': 'cpu_usec', 'user_usec': 'user_usec', 'system_usec': 'system_usec'}
COUNTERS = (*CPU_FIELDS.values(), 'memory_peak_bytes')


def scope_cgroup(scope, proc=None):
    try:
        lines = (proc or PROC_CGROUP).read_text().splitlines()
    except OSError:
        return None
    for line in lines:
        if line.startswith('0::') and Path(line[3:]).name == scope + '.scope':
            return CGROUP_ROOT / line[3:].lstrip('/')
    return None


def identity_for(spec):
    usage, scope = spec.get('usage'), spec.get('scope')
    if usage and scope:
        return {'worker': usage['worker'], 'task': usage['task'], 'topic': usage.get('topic'),
                'provider': spec.get('provider'), 'scope': scope}
    return None


def journal_for(directory):
    return Path(directory).parent.parent / 'usage' / 'worker-cgroup.jsonl'


def rotated_files(path):
    numbered = {}
    for candidate in path.parent.glob(path.name + '.[0-9]*'):
        suffix = candidate.suffix[1:]
        if suffix.isdecimal():
            index = int(suffix)
            if index and str(index) == suffix:
                numbered[index] = candidate
    return numbered


def latest_sample(paths, scope):
    key = ('"scope":' + json.dumps(scope)).encode()
    for path in paths:
        if not path.is_file():
            continue
        for line in reversed(path.read_bytes().splitlines()):
            if key not in line:
                continue
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if isinstance(record, dict) and record.get('scope') == scope:
                return record
    return {}


def append(path, record, *, reconcile=False, skip=None):
    path.parent.mkdir(mode=0o700, exist_ok=True)
    with open(path.with_name(path.name + '.lock'), 'a') as lock:
        flags = fcntl.LOCK_EX
        if record.get('final') == 'terminated' and not reconcile:
            flags |= fcntl.LOCK_NB
        fcntl.flock(lock, flags)
        if skip is not None and skip():
            return
        cutoff = time.time() - RETENTION
        archives = rotated_files(path)
        for index, archive in sorted(archives.items(), reverse=True):
            if archive.stat().st_mtime < cutoff:
                archive.unlink()
                del archives[index]
        if reconcile:
            previous = latest_sample([path, *(archives[i] for i in sorted(archives))], record['scope'])
            if previous.get('final'):
                return
            if record['final'] == 'killed':
                record = {**record, **{name: previous.get(name) for name in COUNTERS}}
        line = (json.dumps(record, separators=(',', ':')) + '\n').encode()
        if path.exists() and path.stat().st_size + len(line) > log.MAX_BYTES:
            for index, archive in sorted(archives.items(), reverse=True):
                os.replace(archive, path.with_name('%s.%d' % (path.name, index + 1)))
            os.replace(path, path.with_name(path.name + '.1'))
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            os.write(fd, line)
        finally:
            os.close(fd)


def record_end(directory):
    from .session_storage import launch_spec

    try:
        identity = identity_for(launch_spec(directory / 'spec.json'))
        if identity is None:
            return
        if (directory / 'exit.json').exists():
            proc = Path('/proc') / str(int((directory / 'pid').read_text()))
            while (proc / 'exe').exists() and scope_cgroup(identity['scope'], proc / 'cgroup'):
                time.sleep(.05)
        pending = directory / PENDING_FINAL
        try:
            record = json.loads(pending.read_text())
        except (FileNotFoundError, ValueError):
            record = {'ts': round(time.time(), 3), **identity, 'final': 'killed'}
        append(journal_for(directory), record, reconcile=True)
        pending.unlink(missing_ok=True)
    except (OSError, ValueError, KeyError, TypeError):
        pass


def record_end_later(directory):
    if host_os.linux():
        try:
            threading.Thread(target=record_end, args=(directory,), daemon=True).start()
        except RuntimeError:
            pass


class Recorder:
    def __init__(self, path, cgroup, identity):
        self.path, self.cgroup, self.identity = path, cgroup, identity
        self.stopped = threading.Event()
        self.ending = False
        self.thread = threading.Thread(target=self.tick, daemon=True)

    @classmethod
    def start(cls, spec, directory):
        identity = identity_for(spec)
        if not identity or not (cgroup := scope_cgroup(identity['scope'])):
            return None
        recorder = cls(journal_for(directory), cgroup, identity)
        recorder.thread.start()
        return recorder

    def tick(self):
        while not self.stopped.wait(INTERVAL):
            self.write(False)

    def stop(self):
        self.ending = True
        self.stopped.set()
        self.thread.join()
        self.write(True)

    def terminate(self, directory):
        finishing = self.ending
        self.ending = True
        record = self.sample('terminated')
        try:
            if not finishing:
                try:
                    append(self.path, record)
                    return
                except OSError:
                    pass
            (directory / PENDING_FINAL).write_text(json.dumps(record) + '\n')
        except OSError:
            pass

    def sample(self, final):
        try:
            stat = dict(line.split() for line in (self.cgroup / 'cpu.stat').read_text().splitlines())
            cpu = {name: int(stat[key]) if key in stat else None for key, name in CPU_FIELDS.items()}
        except (OSError, ValueError):
            if not final:
                return
            cpu = dict.fromkeys(CPU_FIELDS.values())
        record = {'ts': round(time.time(), 3), **self.identity, 'final': final, **cpu}
        try:
            record['memory_peak_bytes'] = int((self.cgroup / 'memory.peak').read_text())
        except (OSError, ValueError):
            record['memory_peak_bytes'] = None
        return record

    def write(self, final):
        record = self.sample(final)
        if record is not None:
            try:
                append(self.path, record, skip=(lambda: self.ending) if final is False else None)
            except OSError:
                pass
