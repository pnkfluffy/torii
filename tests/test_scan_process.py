import asyncio
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import unittest

from coordinator import scan_process
from tests.support import real_scans


def setUpModule():
    real_scans()


def write_after_delay(path, started, release):
    started.write_text('started')
    while not release.exists():
        time.sleep(0.01)
    path.write_text('completed')


def oversized_scan_result():
    return b'x' * scan_process.MAX_OUTPUT_BYTES


def parent_death_scan(started, finished):
    started.write_text('started')
    time.sleep(3)
    finished.write_text('finished')


def blocked_parent_death_scan(started):
    started.write_text(str(os.getpid()))
    re.search('(a+)+$', 'a' * 35 + '!')


class ScanProcessTests(unittest.TestCase):
    def test_timed_out_scan_is_killed(self):
        started = time.monotonic()
        with self.assertRaises(scan_process.ScanError):
            scan_process.run(time.sleep, 60, timeout=0.2)
        self.assertLess(time.monotonic() - started, 10)

    def test_failed_scans_back_off_until_a_scan_succeeds(self):
        scan_process._scan_succeeded()
        with self.assertRaises(scan_process.ScanError):
            scan_process.run(time.sleep, 60, timeout=0.5)
        first = scan_process.backoff_delay()
        self.assertGreater(first, 0.3)
        started = time.monotonic()
        with self.assertRaises(scan_process.ScanError):
            scan_process.run(time.sleep, 60, timeout=0.2)
        self.assertGreater(time.monotonic() - started, first)
        second = scan_process.backoff_delay()
        self.assertGreater(second, 1.5 * first)
        started = time.monotonic()
        self.assertEqual(asyncio.run(scan_process.run_async(len, 'ab', timeout=5)), 2)
        self.assertGreater(time.monotonic() - started, second - 0.1)
        self.assertEqual(scan_process.backoff_delay(), 0)
        started = time.monotonic()
        self.assertEqual(scan_process.run(len, 'abc', timeout=5), 3)
        self.assertLess(time.monotonic() - started, 5)

    def test_cancel_waits_for_mutating_scan_to_finish(self):
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / 'marker'
            started = Path(temporary) / 'started'
            release = Path(temporary) / 'release'

            async def cancel_scan():
                operation = asyncio.create_task(scan_process.run_async(
                    write_after_delay, marker, started, release, timeout=30))

                async def wait_started():
                    while not started.exists():
                        await asyncio.sleep(0.01)

                try:
                    await asyncio.wait_for(wait_started(), 20)
                    operation.cancel()
                    await asyncio.sleep(0.1)
                    self.assertFalse(operation.done())
                finally:
                    release.touch()
                with self.assertRaises(asyncio.CancelledError):
                    await operation
                self.assertEqual(marker.read_text(), 'completed')

            asyncio.run(cancel_scan())

    def test_oversized_scan_result_fails_closed(self):
        with self.assertRaises(scan_process.ScanError):
            scan_process.run(oversized_scan_result, timeout=5)

    def test_scan_stops_when_parent_is_killed(self):
        with tempfile.TemporaryDirectory() as temporary:
            started, finished = Path(temporary) / 'started', Path(temporary) / 'finished'
            code = ('from pathlib import Path; from coordinator import scan_process; '
                    'from tests.test_scan_process import parent_death_scan; '
                    'scan_process.run(parent_death_scan, Path(%r), Path(%r), timeout=10)' % (str(started), str(finished)))
            parent = subprocess.Popen((sys.executable, '-c', code))
            try:
                deadline = time.monotonic() + 10
                while not started.exists() and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertTrue(started.exists())
                parent.kill()
                parent.wait(timeout=5)
                time.sleep(3.5)
                self.assertFalse(finished.exists())
            finally:
                if parent.poll() is None:
                    parent.kill()
                    parent.wait(timeout=5)

    def test_scan_stops_when_parent_dies_during_blocked_regex(self):
        with tempfile.TemporaryDirectory() as temporary:
            started = Path(temporary) / 'started'
            code = ('from pathlib import Path; from coordinator import scan_process; '
                    'from tests.test_scan_process import blocked_parent_death_scan; '
                    'scan_process.run(blocked_parent_death_scan, Path(%r), timeout=30)' % str(started))
            parent = subprocess.Popen((sys.executable, '-c', code))
            child = None
            try:
                deadline = time.monotonic() + 10
                while not started.exists() and time.monotonic() < deadline:
                    time.sleep(0.05)
                self.assertTrue(started.exists())
                child = int(started.read_text())
                time.sleep(0.2)
                parent.kill()
                parent.wait(timeout=5)
                deadline = time.monotonic() + 5
                while time.monotonic() < deadline:
                    result = subprocess.run(('ps', '-o', 'stat=', '-p', str(child)), capture_output=True, text=True)
                    if result.returncode or result.stdout.strip().startswith('Z'):
                        break
                    time.sleep(0.05)
                else:
                    self.fail('scan survived its parent during a blocked regex')
            finally:
                if parent.poll() is None:
                    parent.kill()
                    parent.wait(timeout=5)
                if child is not None:
                    try:
                        command = subprocess.run(('ps', '-o', 'command=', '-p', str(child)),
                                                 capture_output=True, text=True).stdout
                        if 'coordinator.scan_process' in command and os.getpgid(child) == child:
                            os.killpg(child, 9)
                    except ProcessLookupError:
                        pass
