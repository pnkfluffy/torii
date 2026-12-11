import asyncio
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

from coordinator import antigravity_accounts, host, host_os, opencode_runtime
from coordinator.providers import ProviderRunner
from coordinator.service import Service
from coordinator.store import Store


BUS_VARIABLES = {'XDG_RUNTIME_DIR', 'DBUS_SESSION_BUS_ADDRESS'}
CAPS = ['--slice=torii-workers.slice', '-p', 'CPUWeight=20', '-p', 'CPUQuota=800%', '-p', 'MemoryHigh=6G',
        '-p', 'MemoryMax=8G']


class ProcTests(unittest.TestCase):
    @unittest.skipUnless(host_os.linux() and hasattr(os, 'pidfd_open'), 'requires Linux pidfds')
    def test_proc_group_exit_requires_the_child_to_exit(self):
        with subprocess.Popen([sys.executable, '-c', 'import sys\nsys.stdin.read()'],
                              stdin=subprocess.PIPE) as child:
            self.assertFalse(host_os._proc_group_exited(child.pid))
            child.stdin.close()
            os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
            self.assertTrue(host_os._proc_group_exited(child.pid))


class HostScopeTests(unittest.IsolatedAsyncioTestCase):
    async def assert_launch(self, directory, prefix, spec=None):
        launcher = Mock(pid=1234)
        launcher.poll.return_value = 1
        with patch.object(host.subprocess, 'Popen', return_value=launcher) as popen:
            with self.assertRaisesRegex(RuntimeError, 'exited before becoming ready'):
                await host.HostClient.launch(directory, spec or {'env': {}}, private={'test': 1})
        popen.assert_called_once()
        argv = popen.call_args.args[0].copy()
        unit = argv.pop(5) if prefix else None
        self.assertEqual(argv,
                         prefix + [sys.executable, '-m', 'coordinator', 'host', str(directory)])
        self.assertTrue(popen.call_args.kwargs['start_new_session'])
        self.assertEqual(popen.call_args.kwargs['stdin'], subprocess.PIPE)
        launcher.stdin.write.assert_called_once_with(b'{"test": 1}')
        launcher.stdin.close.assert_called_once()
        launcher.poll.assert_called()
        return popen.call_args.kwargs['env'], unit

    async def test_linux_scope_requires_systemd_and_a_runner(self):
        for linux, invocation, runner in ((True, 'test', '/usr/bin/systemd-run'), (True, '', '/usr/bin/systemd-run'),
                                          (True, 'test', None), (False, 'test', '/usr/bin/systemd-run')):
            with self.subTest(linux=linux, invocation=invocation, runner=runner), \
                    tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, INVOCATION_ID=invocation), \
                    patch.object(host, '_systemd_run', None), patch.object(host, '_worker_caps', ()), \
                    patch.object(host.host_os, 'linux', return_value=linux), \
                    patch.object(host.shutil, 'which', return_value=runner), \
                    patch.object(host.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, '', '')) as run:
                directory = Path(temporary).resolve() / 'host'
                self.assertIsNone(await host.probe_systemd_scope())
                prefix = []
                prefix = worker_prefix = []
                if linux and invocation and runner:
                    run.assert_called_once()
                    self.assertEqual(run.call_args.args[0], [runner, '--user', '--scope', *CAPS, 'true'])
                    prefix = [runner, '--user', '--scope', '--collect', '--quiet', '--']
                    worker_prefix = [*prefix[:-1], *CAPS, '--']
                else:
                    run.assert_not_called()
                env, unit = await self.assert_launch(directory, prefix)
                self.assertNotIn('PYTHON_CPU_COUNT', env)
                self.assertEqual(json.loads((directory / 'spec.json').read_text())['env'], {})
                if prefix:
                    folder_hash = hashlib.sha256(os.fsencode(directory)).hexdigest()[:16]
                    self.assertRegex(unit, r'^--unit=torii-host-' + folder_hash + r'-[0-9a-f]{8}$')
                worker = {'env': {}, 'usage': {'worker': 7, 'task': 42, 'topic': 'home'}}
                env, unit = await self.assert_launch(directory.with_name('worker'), worker_prefix, worker)
                spec = json.loads((directory.with_name('worker') / 'spec.json').read_text())
                self.assertEqual(spec['env'], {'PYTHON_CPU_COUNT': '4'} if prefix else {})
                self.assertEqual(env.get('PYTHON_CPU_COUNT'), '4' if prefix else None)
                if prefix:
                    self.assertRegex(unit, r'^--unit=torii-w7-j42-[0-9a-f]{8}$')
                    self.assertEqual('--unit=' + spec['scope'], unit)

    async def test_uncapped_systemd_falls_back_to_plain_worker_scope(self):
        runner = '/usr/bin/systemd-run'
        refused = subprocess.CompletedProcess([], 1, '', 'Failed to set unit properties: CPUQuota')
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, INVOCATION_ID='test'), \
                patch.object(host, '_systemd_run', None), patch.object(host, '_worker_caps', ()), \
                patch.object(host.host_os, 'linux', return_value=True), \
                patch.object(host.shutil, 'which', return_value=runner), \
                patch.object(host.subprocess, 'run',
                             side_effect=[refused, subprocess.CompletedProcess([], 0, '', '')]) as run:
            self.assertIsNone(await host.probe_systemd_scope())
            self.assertEqual([call.args[0] for call in run.call_args_list],
                             [[runner, '--user', '--scope', *CAPS, 'true'], [runner, '--user', '--scope', 'true']])
            directory = Path(temporary).resolve() / 'worker'
            worker = {'env': {'KEEP': '1'}, 'usage': {'worker': 7, 'task': 42, 'topic': 'home'}}
            env, unit = await self.assert_launch(directory, [runner, '--user', '--scope', '--collect', '--quiet', '--'],
                                                 worker)
            self.assertRegex(unit, r'^--unit=torii-w7-j42-[0-9a-f]{8}$')
            self.assertNotIn('PYTHON_CPU_COUNT', env)
            self.assertEqual(json.loads((directory / 'spec.json').read_text())['env'], {'KEEP': '1'})

    async def test_worker_keeps_its_own_python_cpu_count(self):
        runner = '/usr/bin/systemd-run'
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(host, '_systemd_run', runner), patch.object(host, '_worker_caps', host.WORKER_CAPS):
            directory = Path(temporary).resolve() / 'worker'
            worker = {'env': {'PYTHON_CPU_COUNT': '2'}, 'usage': {'worker': 7, 'task': 42, 'topic': 'home'}}
            env, _ = await self.assert_launch(
                directory, [runner, '--user', '--scope', '--collect', '--quiet', *CAPS, '--'], worker)
            self.assertEqual(env['PYTHON_CPU_COUNT'], '2')

    async def test_scope_launcher_gets_service_bus_variables(self):
        bus = {'XDG_RUNTIME_DIR': '/run/user/test', 'DBUS_SESSION_BUS_ADDRESS': 'unix:path=/run/user/test/bus'}
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, bus):
            root = Path(temporary).resolve()
            for runner in (None, '/usr/bin/systemd-run'):
                with self.subTest(runner=runner), patch.object(host, '_systemd_run', runner):
                    prefix = [runner, '--user', '--scope', '--collect', '--quiet', '--'] if runner else []
                    directory = root / ('scope' if runner else 'plain')
                    env, _ = await self.assert_launch(directory, prefix)
                    self.assertEqual({key: env[key] for key in bus if key in env}, bus if runner else {})
                    self.assertEqual(json.loads((directory / 'spec.json').read_text())['env'], {})

    async def test_failed_probe_records_one_problem_and_uses_plain_launch(self):
        with tempfile.TemporaryDirectory() as temporary, patch.dict(os.environ, INVOCATION_ID='test'), \
                patch.object(host, '_systemd_run', None), patch.object(host, '_worker_caps', ()), \
                patch.object(host.host_os, 'linux', return_value=True), \
                patch.object(host.shutil, 'which', return_value='/usr/bin/systemd-run'):
            root = Path(temporary).resolve()
            store = Store(root / 'state')
            self.addCleanup(store.close)
            service = Service(store, Mock(), ProviderRunner(store.directory), root)
            with patch.object(host.subprocess, 'run',
                              return_value=subprocess.CompletedProcess([], 1, '', 'No user bus')) as run, \
                    patch.object(service.extension, 'start', AsyncMock(side_effect=RuntimeError('end startup'))):
                with self.assertRaisesRegex(RuntimeError, 'end startup'):
                    await service.run()
                await self.assert_launch(root / 'host-a', [])
                await self.assert_launch(root / 'host-b', [])
                self.assertEqual(run.call_count, 2)
            rows = store.db.execute("SELECT detail FROM problems WHERE code='scope-probe-failed'").fetchall()
            self.assertEqual([row['detail'] for row in rows], ['No user bus'])


@unittest.skipUnless(host_os.linux(), 'requires Linux systemd scopes')
class RealHostScopeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        runner = shutil.which('systemd-run')
        if runner is None:
            self.skipTest('requires systemd-run')
        probe = await asyncio.to_thread(subprocess.run, [runner, '--user', '--scope', '--quiet', '/bin/true'],
                                        stderr=subprocess.DEVNULL, timeout=5)
        if probe.returncode:
            self.skipTest('requires a reachable systemd user manager')
        for override in (patch.dict(os.environ, INVOCATION_ID='test'), patch.object(host, '_systemd_run', None),
                         patch.object(host, '_worker_caps', ())):
            override.start()
            self.addCleanup(override.stop)
        self.assertIsNone(await host.probe_systemd_scope())
        self.assertIsNotNone(host._systemd_run)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.bus = {key: os.environ[key] for key in BUS_VARIABLES if key in os.environ}

    async def assert_scope_launch(self, directory, env):
        script = 'import json,os,sys; print(json.dumps(sorted(os.environ.keys() & set(sys.argv[1:])))); sys.stdin.read()'
        spec = {'argv': [sys.executable, '-u', '-c', script, *sorted(BUS_VARIABLES)], 'cwd': str(self.root),
                'env': env, 'provider': 'claude', 'locks': []}
        client = await host.HostClient.launch(directory, spec)
        try:
            host_pid = int((directory / 'pid').read_text())
            cgroup = Path('/proc/%d/cgroup' % host_pid).read_text()
            self.assertEqual(Path('/proc/%d/cgroup' % client.child_pid).read_text(), cgroup)
            self.assertRegex(cgroup, r'/torii-host-[^/\n]+\.scope')
            client.detach()
            client = host.HostClient.attach(directory)
            self.assertEqual(client.state, 'running')
            event = await asyncio.wait_for(client.next_event(), 5)
            self.assertEqual(json.loads(event), sorted(env.keys() & BUS_VARIABLES))
        finally:
            try:
                await client.stop()
            finally:
                client.detach()

    async def test_launch_in_scope_and_reattach(self):
        await self.assert_scope_launch(self.root / 'hosts' / 'with-bus', {'PATH': os.environ['PATH'], **self.bus})

    async def test_allowlisted_providers_launch_without_bus_variables(self):
        with patch.dict(os.environ, HOME=str(self.root)):
            environments = {
                'opencode': opencode_runtime.parent_environment(self.root / 'oc', os.environ),
                'antigravity': antigravity_accounts.environment(self.root / 'agy'),
            }
        for name, env in environments.items():
            with self.subTest(provider=name):
                self.assertFalse(env.keys() & BUS_VARIABLES)
                await self.assert_scope_launch(self.root / 'hosts' / name, env)

    async def test_finishing_worker_stops_its_scope_and_detached_process(self):
        async def systemctl(*args):
            return await asyncio.to_thread(subprocess.run, ['systemctl', '--user', *args],
                                           capture_output=True, text=True, timeout=10)

        async def launch(worker, script, **options):
            directory = self.root / 'hosts' / ('worker-%d' % worker)
            spec = {'argv': [sys.executable, '-u', '-c', script], 'cwd': str(self.root),
                    'env': {'PATH': os.environ['PATH']}, 'provider': 'claude', 'locks': [],
                    'usage': {'worker': worker, 'task': 42, 'topic': 'home'}, **options}
            client = await host.HostClient.launch(directory, spec)
            unit = json.loads((directory / 'spec.json').read_text())['scope'] + '.scope'
            self.addAsyncCleanup(systemctl, 'stop', unit)
            self.addCleanup(client.detach)
            return client, unit

        script = ('import subprocess, sys; '
                  'child = subprocess.Popen(["/bin/sleep", "60"], start_new_session=True, '
                  'stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); '
                  'print(child.pid); sys.exit(int(sys.stdin.read() or 0))')
        sibling, sibling_unit = await launch(8, 'import sys; print(sys.stdin.readline().strip()); sys.stdin.read()')
        self.assertTrue(sibling_unit.startswith('torii-w8-j42-'))
        sibling.detach()
        sibling = host.HostClient.attach(sibling.directory)
        self.addCleanup(sibling.detach)
        for index, outcome in enumerate(('done', 'failed', 'stopped', 'interrupted'), 9):
            with self.subTest(outcome=outcome):
                worker, unit = await launch(index, script, report_background_killed=True)
                pid = int(await asyncio.wait_for(worker.next_event(), 5))
                proc = Path('/proc/%d' % pid)
                self.assertIn('/' + unit, (proc / 'cgroup').read_text())
                self.assertNotEqual(os.getpgid(pid), os.getpgid(worker.child_pid))
                self.assertTrue(unit.startswith('torii-w%d-j42-' % index))
                if outcome in ('done', 'failed'):
                    expected = int(outcome == 'failed')
                    await worker.request('write', line=str(expected))
                    await worker.request('close_stdin')
                    self.assertEqual(await asyncio.wait_for(worker.wait(stop_scope=True), 10), expected)
                else:
                    if outcome == 'interrupted':
                        os.kill(int((worker.directory / 'pid').read_text()), signal.SIGKILL)
                        with self.assertRaises(host.HostDied):
                            await asyncio.wait_for(worker.wait(), 5)
                    await worker.stop()
                state = await systemctl('show', '--property=ActiveState', '--value', unit)
                self.assertEqual(state.stdout.strip(), 'inactive', 'finished worker left its systemd scope active')
                try:
                    status = (proc / 'stat').read_text()
                except FileNotFoundError:
                    pass
                else:
                    self.assertRegex(status, r'\) Z ', 'finished worker left its detached process alive')
                self.assertEqual((await systemctl('is-active', sibling_unit)).stdout.strip(), 'active')
        await sibling.request('write', line='still running')
        self.assertEqual(await asyncio.wait_for(sibling.next_event(), 5), 'still running')

    async def test_worker_scope_records_final_usage(self):
        directory = self.root / 'hosts' / 'worker'
        spec = {'argv': [sys.executable, '-c', 'sum(range(10 ** 6))'], 'cwd': str(self.root),
                'env': {'PATH': os.environ['PATH'], **self.bus}, 'provider': 'claude', 'locks': [],
                'usage': {'worker': 7, 'task': 42, 'topic': 'home'}}
        journal = self.root / 'usage' / 'worker-cgroup.jsonl'
        journal.parent.mkdir(mode=0o700)
        with journal.with_suffix('.jsonl.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            client = await host.HostClient.launch(directory, spec)
            try:
                self.assertEqual(await asyncio.wait_for(client.wait(), 10), 0)
                self.assertTrue((directory / 'exit.json').is_file())
                self.assertFalse(journal.exists())
            finally:
                client.detach()
        scope = json.loads((directory / 'spec.json').read_text())['scope']
        self.assertRegex(scope, r'^torii-w7-j42-[0-9a-f]{8}$')
        for _ in range(100):
            if journal.exists():
                break
            await asyncio.sleep(.05)
        [record] = [json.loads(line) for line in journal.read_text().splitlines()]
        self.assertEqual({key: record[key] for key in ('worker', 'task', 'topic', 'provider', 'scope', 'final')},
                         {'worker': 7, 'task': 42, 'topic': 'home', 'provider': 'claude', 'scope': scope,
                          'final': True})
        self.assertGreater(record['cpu_usec'], 0)
        self.assertGreaterEqual(record['cpu_usec'], record['user_usec'])

    async def test_crashing_worker_scope_records_final_usage(self):
        directory = self.root / 'hosts' / 'worker'
        spec = {'argv': [str(self.root / 'missing-provider')], 'cwd': str(self.root),
                'env': {'PATH': os.environ['PATH'], **self.bus}, 'provider': 'claude', 'locks': [],
                'usage': {'worker': 7, 'task': 42, 'topic': 'home'}}
        with self.assertRaisesRegex(RuntimeError, 'Provider host exited before becoming ready'):
            await host.HostClient.launch(directory, spec)
        journal = self.root / 'usage' / 'worker-cgroup.jsonl'
        self.assertTrue(journal.is_file(), 'crashed host left no usage journal')
        [record] = [json.loads(line) for line in journal.read_text().splitlines()]
        self.assertIs(record['final'], True)
        self.assertGreater(record['cpu_usec'], 0)

    async def test_capped_worker_scope_is_measured_under_the_worker_slice(self):
        if not host._worker_caps:
            self.skipTest('requires delegated cpu and memory controllers')
        directory = self.root / 'hosts' / 'capped'
        script = ('import json, os, pathlib, sys; '
                  'group = pathlib.Path("/sys/fs/cgroup" + open("/proc/self/cgroup").read().split("::")[1].strip()); '
                  'print(json.dumps([str(group), *(group.joinpath(name).read_text().strip() for name in '
                  '("cpu.weight", "cpu.max", "memory.high", "memory.max")), os.environ.get("PYTHON_CPU_COUNT"), '
                  'os.process_cpu_count() if hasattr(os, "process_cpu_count") else 4])); '
                  'sys.stdin.read()')
        spec = {'argv': [sys.executable, '-u', '-c', script], 'cwd': str(self.root),
                'env': {'PATH': os.environ['PATH'], **self.bus}, 'provider': 'claude', 'locks': [],
                'usage': {'worker': 7, 'task': 43, 'topic': 'home'}}
        client = await host.HostClient.launch(directory, spec)
        self.addCleanup(client.detach)
        scope = json.loads((directory / 'spec.json').read_text())['scope']
        group, weight, quota, high, limit, count, cpus = json.loads(await asyncio.wait_for(client.next_event(), 5))
        self.assertEqual(Path(group).parent.name, 'torii-workers.slice')
        self.assertEqual(Path(group).name, scope + '.scope')
        self.assertEqual([weight, quota, high, limit, count, cpus],
                         ['20', '800000 100000', str(6 << 30), str(8 << 30), '4', 4])
        self.assertEqual(host.scope_usage.scope_cgroup(scope, Path('/proc/%d/cgroup' % client.child_pid)),
                         Path(group))
        await client.stop()
        records = [json.loads(line) for line in
                   (self.root / 'usage' / 'worker-cgroup.jsonl').read_text().splitlines()]
        self.assertEqual([record['scope'] for record in records], [scope])
        self.assertGreater(records[0]['cpu_usec'], 0)
        unit = await asyncio.to_thread(subprocess.run, ['systemctl', '--user', 'show', scope + '.scope',
                                                        '-p', 'ActiveState', '--value'],
                                       capture_output=True, text=True, timeout=10)
        self.assertIn(unit.stdout.strip(), ('inactive', ''))

    async def test_reused_folder_launches_while_old_scope_lives(self):
        directory = self.root / 'hosts' / 'reused'
        unit = '--unit=torii-host-' + hashlib.sha256(os.fsencode(directory)).hexdigest()[:16]
        holder = await asyncio.create_subprocess_exec(host._systemd_run, '--user', '--scope', '--collect', '--quiet',
            unit, sys.executable, '-u', '-c', 'import time; print("ready"); time.sleep(120)',
            stdout=asyncio.subprocess.PIPE)
        try:
            self.assertEqual(await asyncio.wait_for(holder.stdout.readline(), 5), b'ready\n')
            await self.assert_scope_launch(directory, {'PATH': os.environ['PATH'], **self.bus})
        finally:
            if holder.returncode is None:
                holder.terminate()
            await holder.wait()
