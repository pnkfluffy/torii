import fcntl
import json
import os
from pathlib import Path
from select import select
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from coordinator import log, scope_usage


SCOPE = 'torii-w7-j42-0a1b2c3d'
SPEC = {'provider': 'codex', 'scope': SCOPE, 'usage': {'worker': 7, 'task': 42, 'topic': 'home'}}


class WorkerUsageTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.host = self.root / 'state' / 'hosts' / 'worker-7'
        self.journal = self.root / 'state' / 'usage' / 'worker-cgroup.jsonl'
        self.host.mkdir(parents=True)
        self.proc = self.root / 'cgroup'
        cgroup = self.root / 'sys' / 'user.slice' / (SCOPE + '.scope')
        cgroup.mkdir(parents=True)
        (cgroup / 'cpu.stat').write_text('usage_usec 900\nuser_usec 600\nsystem_usec 300\nnr_periods 0\n')
        (cgroup / 'memory.peak').write_text('4096\n')
        self.cgroup = cgroup
        for override in (patch.object(scope_usage, 'PROC_CGROUP', self.proc),
                         patch.object(scope_usage, 'CGROUP_ROOT', self.root / 'sys')):
            override.start()
            self.addCleanup(override.stop)

    def records(self):
        return [json.loads(line) for line in self.journal.read_text().splitlines()]

    def test_tick_and_exit_append_samples_of_the_scope(self):
        self.proc.write_text('0::/user.slice/%s.scope\n' % SCOPE)
        with patch.object(scope_usage, 'INTERVAL', .05):
            recorder = scope_usage.Recorder.start(SPEC, self.host)
            deadline = time.monotonic() + 5
            while not self.journal.exists() and time.monotonic() < deadline:
                time.sleep(.01)
            (self.cgroup / 'memory.peak').unlink()
            recorder.stop()
        records = self.records()
        self.assertGreaterEqual(len(records), 2)
        expected = {'worker': 7, 'task': 42, 'topic': 'home', 'provider': 'codex', 'scope': SCOPE,
                    'cpu_usec': 900, 'user_usec': 600, 'system_usec': 300}
        for record in records:
            self.assertIsInstance(record.pop('ts'), float)
        self.assertEqual(records[0], {**expected, 'final': False, 'memory_peak_bytes': 4096})
        self.assertEqual(records[-1], {**expected, 'final': True, 'memory_peak_bytes': None})
        self.assertEqual([record['final'] for record in records].count(True), 1)
        self.assertEqual(self.journal.stat().st_mode & 0o777, 0o600)

    def test_no_sample_outside_the_worker_scope(self):
        for cgroup, spec in (('0::/user.slice/torii.service\n', SPEC),
                             ('0::/user.slice/%s.scope\n' % SCOPE, {**SPEC, 'usage': None}),
                             ('0::/user.slice/%s.scope\n' % SCOPE, {**SPEC, 'scope': None}),
                             (None, SPEC)):
            with self.subTest(cgroup=cgroup, spec=spec):
                if cgroup is None:
                    self.proc.unlink(missing_ok=True)
                else:
                    self.proc.write_text(cgroup)
                self.assertIsNone(scope_usage.Recorder.start(spec, self.host))
        self.assertFalse(self.journal.parent.exists())

    def test_size_rotation_keeps_recent_archives_and_prunes_by_mtime(self):
        with patch.object(log, 'MAX_BYTES', 300):
            for index in range(50):
                scope_usage.append(self.journal, {'index': index, 'pad': 'x' * 40})
        archives = {path for path in self.journal.parent.glob(self.journal.name + '.[0-9]*')}
        self.assertGreater(len(archives), 5)
        for path in archives | {self.journal}:
            self.assertLessEqual(path.stat().st_size, 300)
        day = 24 * 60 * 60
        now = int(time.time())
        old, boundary = sorted(archives)[:2]
        old_indices = {json.loads(line)['index'] for line in old.read_text().splitlines()}
        os.utime(old, (now - 31 * day,) * 2)
        os.utime(boundary, (now - 30 * day,) * 2)
        stray = self.journal.with_suffix('.jsonl.1.tmp')
        stray.touch()
        os.utime(stray, (now - 31 * day,) * 2)
        with patch.object(scope_usage.time, 'time', return_value=now):
            scope_usage.append(self.journal, {'index': 50})
        self.assertFalse(old.exists())
        self.assertTrue(stray.exists())
        self.assertTrue(all(archive.exists() for archive in archives - {old}))
        kept = {record['index'] for record in self.records()}
        kept.update(json.loads(line)['index'] for archive in archives - {old}
                    for line in archive.read_text().splitlines())
        self.assertEqual(kept, set(range(51)) - old_indices)

    def test_coordinator_preserves_existing_final_samples(self):
        for final in (True, 'terminated', 'killed'):
            with self.subTest(final=final), tempfile.TemporaryDirectory(dir=self.root) as root:
                directory = Path(root) / 'hosts' / 'worker'
                directory.mkdir(parents=True)
                (directory / 'spec.json').write_text(json.dumps(SPEC))
                journal = scope_usage.journal_for(directory)
                record = {'scope': SCOPE, 'final': final, 'cpu_usec': 900}
                journal.parent.mkdir()
                journal.write_text(json.dumps(record, separators=(',', ':')) + '\n')
                scope_usage.record_end(directory)
                self.assertEqual([json.loads(line) for line in journal.read_text().splitlines()], [record])

    def terminate_host(self):
        self.proc.write_text('0::/user.slice/%s.scope\n' % SCOPE)
        (self.host / 'spec.json').write_text(json.dumps(SPEC))
        code = '''import asyncio, sys
from pathlib import Path
from coordinator import host, scope_usage
scope_usage.PROC_CGROUP = Path(sys.argv[2])
scope_usage.CGROUP_ROOT = Path(sys.argv[3])
async def serve(directory, private):
    print('ready', flush=True)
    await asyncio.Event().wait()
host._serve = serve
host.main(sys.argv[1])
'''
        with subprocess.Popen([sys.executable, '-c', code, str(self.host), str(self.proc),
                               str(self.root / 'sys')], stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE) as process:
            try:
                self.assertTrue(select([process.stdout], [], [], 10)[0])
                self.assertEqual(process.stdout.readline(), b'ready\n')
                process.terminate()
                self.assertEqual(process.wait(timeout=10), -signal.SIGTERM)
            finally:
                if process.poll() is None:
                    process.kill()

    def test_host_writes_terminated_sample_on_sigterm(self):
        self.terminate_host()
        self.assert_terminated_sample()

    def test_host_terminates_while_journal_lock_is_held(self):
        self.journal.parent.mkdir()
        with self.journal.with_suffix('.jsonl.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.terminate_host()
            self.assertFalse(self.journal.exists())
        scope_usage.record_end(self.host)
        scope_usage.record_end(self.host)
        self.assert_terminated_sample()

    def assert_terminated_sample(self):
        [record] = self.records()
        self.assertEqual(record['final'], 'terminated')
        self.assertEqual(record['scope'], SCOPE)
        self.assertEqual(record['cpu_usec'], 900)
        self.assertEqual(record['memory_peak_bytes'], 4096)


class BadCpuStatTests(unittest.TestCase):
    def test_bad_cpu_stat_skips_tick_and_final_keeps_null_counters(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cgroup = root / 'cg'
            cgroup.mkdir()
            (cgroup / 'cpu.stat').write_text('usage_usec abc\nuser_usec 1\nsystem_usec 2\n')
            journal = root / 'usage' / 'worker-cgroup.jsonl'
            recorder = scope_usage.Recorder(journal, cgroup, {'worker': 1, 'task': 2, 'topic': None,
                                                              'provider': 'codex', 'scope': 'torii-w1-j2-x'})
            recorder.write(False)
            self.assertFalse(journal.exists())
            recorder.write(True)
            record = json.loads(journal.read_text())
            self.assertIs(record['final'], True)
            self.assertIsNone(record['cpu_usec'])


if __name__ == '__main__':
    unittest.main()
