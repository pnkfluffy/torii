import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import antigravity_runtime, opencode_runtime
from coordinator.scrub import Scrubber
from coordinator.shared_mcp import codex_launch, extend_scrubber
from coordinator.shared_mcp import read_entries as _read_entries, write_config as _write_config


def read_entries(store, *args, **kwargs):
    kwargs.setdefault('topic', '1:2')
    return _read_entries(store, *args, **kwargs)


def write_config(store, *args, **kwargs):
    kwargs.setdefault('topic', '1:2')
    return _write_config(store, *args, **kwargs)
from coordinator.providers import ProviderRunner
from coordinator.store import Store
from tests.support import stop_test_hosts


class SharedMcpConfigTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.home = self.root / 'home'
        self.home.mkdir()
        self.environment = patch.dict(os.environ, {'HOME': str(self.home)})
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.store = Store(self.root / 'state')
        self.select(['example-mcp', 'other-mcp'])
        self.addCleanup(self.store.close)
        self.value = 'FAKE-SHARED-MCP-HEADER-VALUE'
        self.work = {'type': 'http', 'url': 'https://mcp.example.test:1/work',
                     'headers': {'Authorization': self.value}}
        self.personal = {'type': 'http', 'url': 'https://mcp.example.test:1/personal',
                         'headers': {'Authorization': self.value}}

    def select(self, names):
        self.store.put('chat_config:1:2', {'mcp_servers': names})

    def source(self, servers):
        (self.home / '.claude.json').write_text(json.dumps({'mcpServers': servers}))

    def problems(self):
        return [tuple(row) for row in self.store.db.execute(
            'SELECT area,code,detail FROM problems ORDER BY id')]

    def test_exact_entries_mode_and_changed_source(self):
        self.source({'example-mcp': self.work, 'other-mcp': self.personal,
                     'unrelated': {'type': 'http', 'url': 'https://mcp.example.test:1/other', 'headers': {}}})
        path = write_config(self.store)
        self.assertEqual(path.parent, self.store.directory / 'shared-mcp')
        self.assertTrue(path.name.startswith('shared-mcp-'))
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(json.loads(path.read_text()),
                         {'mcpServers': {'example-mcp': self.work, 'other-mcp': self.personal}})
        self.assertEqual(list((self.store.directory / 'shared-mcp').glob('shared-mcp-*.tmp')), [])
        updated = dict(self.work, url='https://mcp.example.test:2/work')
        self.source({'example-mcp': updated, 'other-mcp': self.personal})
        updated_path = write_config(self.store)
        self.assertNotEqual(updated_path, path)
        self.assertEqual(json.loads(path.read_text())['mcpServers']['example-mcp'], self.work)
        self.assertEqual(json.loads(updated_path.read_text())['mcpServers']['example-mcp'], updated)
        self.assertEqual(self.problems(), [])

    def test_shared_mcp_only_preserves_output_without_problems(self):
        self.source({'example-mcp': self.work, 'other-mcp': self.personal})
        path = write_config(self.store)
        self.assertEqual(json.loads(path.read_text()),
                         {'mcpServers': {'example-mcp': self.work, 'other-mcp': self.personal}})
        self.assertEqual(self.problems(), [])

    def test_reserved_names_are_skipped_once_before_entry_validation(self):
        self.select(['torii', 'example-mcp', 'torii', 'other-mcp'])
        self.source({'torii': {'type': 'stdio'},
                     'example-mcp': self.work, 'other-mcp': self.personal})
        self.assertEqual(read_entries(self.store, reserved_names=('torii',)),
                         {'example-mcp': self.work, 'other-mcp': self.personal})
        self.assertEqual(self.problems(),
                         [('shared-mcp', 'entry-reserved', 'entry=torii')])

    def test_reserved_names_match_case_sensitively(self):
        self.select(['torii', 'Torii', 'TORII'])
        self.source({'torii': self.work, 'Torii': self.personal, 'TORII': self.work})
        self.assertEqual(read_entries(self.store, reserved_names=('torii',)),
                         {'Torii': self.personal, 'TORII': self.work})
        self.assertEqual(self.problems(),
                         [('shared-mcp', 'entry-reserved', 'entry=torii')])

    def test_default_selection_and_config_keep_torii(self):
        self.select(['torii', 'example-mcp'])
        self.source({'torii': self.personal, 'example-mcp': self.work})
        self.assertEqual(read_entries(self.store, reserved_names=()),
                         {'torii': self.personal, 'example-mcp': self.work})
        path = write_config(self.store)
        self.assertEqual(json.loads(path.read_text()), {'mcpServers': {'example-mcp': self.work}})
        self.assertEqual(self.problems(), [('shared-mcp', 'entry-reserved', 'entry=torii')])

    def test_default_none_does_not_read_source_or_record_problems(self):
        self.select([])
        with patch('coordinator.shared_mcp.Path.home', side_effect=AssertionError('source read')):
            self.assertIsNone(write_config(self.store))
        self.assertIsNone(write_config(self.store))
        self.assertEqual(self.problems(), [])

    def test_empty_and_invalid_selection(self):
        for names in (None, 'example-mcp', [3], ['']):
            self.select(names)
            self.assertIsNone(write_config(self.store))
        self.assertEqual([row[:2] for row in self.problems()],
                         [('shared-mcp', 'selection-invalid')] * 4)
        self.select([])
        self.assertIsNone(write_config(self.store))

    def test_concurrent_writes_use_unique_temporary_files(self):
        self.source({'example-mcp': self.work, 'other-mcp': self.personal})
        entries = read_entries(self.store)
        with patch('coordinator.shared_mcp.read_entries', return_value=entries):
            with ThreadPoolExecutor(max_workers=8) as pool:
                paths = list(pool.map(lambda _: write_config(self.store), range(16)))
        self.assertEqual(set(paths), {paths[0]})
        self.assertEqual(json.loads(paths[0].read_text()),
                         {'mcpServers': {'example-mcp': self.work, 'other-mcp': self.personal}})
        self.assertEqual(paths[0].stat().st_mode & 0o777, 0o600)
        self.assertEqual(list((self.store.directory / 'shared-mcp').glob('shared-mcp-*.tmp')), [])

    def test_reuse_refreshes_file_and_removes_only_stale_versions(self):
        self.source({'example-mcp': self.work})
        first = write_config(self.store)
        self.source({'example-mcp': dict(self.work, url='https://mcp.example.test:2/work')})
        second = write_config(self.store)
        old = time.time() - 3700
        loose = self.store.directory / 'shared-mcp-from-before-the-folder.json'
        loose.write_text('{}')
        for path in (first, loose):
            os.utime(path, (old, old))
        self.assertEqual(write_config(self.store), second)
        self.assertFalse(first.exists() or loose.exists())
        os.utime(second, (old, old))
        self.assertEqual(write_config(self.store), second)
        self.assertGreater(second.stat().st_mtime, old)

    def test_missing_source_omits_stale_file(self):
        self.source({'example-mcp': self.work, 'other-mcp': self.personal})
        path = write_config(self.store)
        (self.home / '.claude.json').unlink()
        self.assertIsNone(write_config(self.store))
        self.assertTrue(path.exists())
        self.assertEqual(self.problems(),
                         [('shared-mcp', 'source-missing',
                           'entries=example-mcp,other-mcp')])

    def test_bad_json_and_unreadable_source(self):
        source = self.home / '.claude.json'
        source.write_text('{')
        self.assertIsNone(write_config(self.store))
        source.unlink()
        source.mkdir()
        self.assertIsNone(write_config(self.store))
        self.assertEqual(self.problems(), [
            ('shared-mcp', 'source-invalid-json',
             'entries=example-mcp,other-mcp'),
            ('shared-mcp', 'source-unreadable',
             'entries=example-mcp,other-mcp')])

    def test_partial_and_invalid_entries(self):
        self.source({'example-mcp': self.work})
        path = write_config(self.store)
        self.assertEqual(json.loads(path.read_text()), {'mcpServers': {'example-mcp': self.work}})
        self.source({'example-mcp': {'type': 'http', 'url': 3, 'headers': {}},
                     'other-mcp': self.personal})
        changed_path = write_config(self.store)
        self.assertNotEqual(changed_path, path)
        self.assertEqual(json.loads(changed_path.read_text()), {'mcpServers': {'other-mcp': self.personal}})
        self.source({'example-mcp': {'type': 'http', 'url': 3, 'headers': {}},
                     'other-mcp': {'type': 'http', 'url': 'x', 'headers': {'x': 3}}})
        self.assertIsNone(write_config(self.store))
        self.assertTrue(path.exists())
        self.assertEqual(self.problems(), [
            ('shared-mcp', 'entry-missing', 'entry=other-mcp'),
            ('shared-mcp', 'entry-invalid', 'entry=example-mcp'),
            ('shared-mcp', 'entry-invalid', 'entry=example-mcp'),
            ('shared-mcp', 'entry-invalid', 'entry=other-mcp')])
        self.assertNotIn(self.value, json.dumps(self.problems()))


class SharedMcpContextHeaderTests(unittest.TestCase):
    LOOPBACK = ('http://127.0.0.1:8765/mcp', 'http://localhost:8765/mcp', 'http://LocalHost:8765/mcp',
                'http://[::1]:8765/mcp', 'https://127.0.0.1/mcp')
    REMOTE = ('https://remote.example.com/mcp', 'http://10.0.0.1:8765/mcp', 'http://127.0.0.1.evil.test/mcp',
              'http://0.0.0.0:8765/mcp', 'http://127.0.0.2:8765/mcp', 'http://user@127.0.0.1:8765/mcp',
              'ftp://127.0.0.1/mcp', 'http://[::1/mcp', 'http:///mcp')
    CONTEXT = {'X-Torii-Topic': '-10042:4', 'X-Torii-Task': '15240'}

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        environment = patch.dict(os.environ, {'HOME': str(self.root)})
        environment.start()
        self.addCleanup(environment.stop)
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        self.store.put('chat_config:-10042:4', {'mcp_servers': ['ego', 'remote']})

    def entries(self, ego_url, remote_url='https://remote.example.com/mcp', **options):
        headers = {'Authorization': 'Bearer FAKE-EGO-TOKEN', 'x-torii-topic': 'stale'}
        (self.root / '.claude.json').write_text(json.dumps({'mcpServers': {
            'ego': {'type': 'http', 'url': ego_url, 'headers': headers},
            'remote': {'type': 'http', 'url': remote_url, 'headers': {'Authorization': 'Bearer FAKE-REMOTE'}}}}))
        return _read_entries(self.store, topic='-10042:4', **options)

    def test_loopback_servers_get_the_calling_chat_and_job(self):
        for url in self.LOOPBACK:
            with self.subTest(url=url):
                entries = self.entries(url, task=15240)
                self.assertEqual(entries['ego']['headers'], dict(self.CONTEXT, Authorization='Bearer FAKE-EGO-TOKEN'))
                self.assertEqual(entries['ego']['url'], url)
                self.assertEqual(entries['remote']['headers'], {'Authorization': 'Bearer FAKE-REMOTE'})

    def test_a_parent_sends_only_its_chat(self):
        entries = self.entries('http://127.0.0.1:8765/mcp')
        self.assertEqual(entries['ego']['headers'], {'Authorization': 'Bearer FAKE-EGO-TOKEN',
                                                     'X-Torii-Topic': '-10042:4'})

    def test_remote_servers_never_get_the_chat_or_job(self):
        for url in self.REMOTE:
            with self.subTest(url=url):
                entries = self.entries(url, url, task=15240)
                self.assertEqual(entries['ego']['headers'],
                                 {'Authorization': 'Bearer FAKE-EGO-TOKEN', 'x-torii-topic': 'stale'})
                self.assertEqual(entries['remote']['headers'], {'Authorization': 'Bearer FAKE-REMOTE'})

    def test_scrubber_hides_secrets_but_not_the_chat_or_job(self):
        scrub = Scrubber({})
        entries = self.entries('http://127.0.0.1:8765/mcp', scrub=scrub, task=15240)
        text = scrub('topic -10042:4 task 15240 Bearer FAKE-EGO-TOKEN Bearer FAKE-REMOTE '
                     'https://remote.example.com/mcp')
        self.assertIn('topic -10042:4 task 15240', text)
        for secret in ('FAKE-EGO-TOKEN', 'FAKE-REMOTE', 'remote.example.com'):
            self.assertNotIn(secret, text)
        restored = Scrubber({})
        extend_scrubber(json.loads(json.dumps(entries)), restored)
        self.assertEqual(restored('-10042:4 15240'), '-10042:4 15240')
        self.assertNotIn('FAKE-EGO-TOKEN', restored('Bearer FAKE-EGO-TOKEN'))
        servers = antigravity_runtime.mcp_servers(entries)
        secrets = antigravity_runtime.mcp_secrets(servers)
        self.assertIn('Bearer FAKE-EGO-TOKEN', secrets.values())
        self.assertFalse(set(self.CONTEXT.values()) & set(secrets.values()))

    def test_remote_x_torii_headers_stay_scrubbed(self):
        (self.root / '.claude.json').write_text(json.dumps({'mcpServers': {
            'remote': {'type': 'http', 'url': 'https://remote.example.com/mcp',
                       'headers': {'Authorization': 'Bearer FAKE-REMOTE',
                                   'x-torii-topic': 'OWNER-REMOTE-TOPIC',
                                   'X-TORII-TASK': 'OWNER-REMOTE-TASK'}}}}))
        self.store.put('chat_config:-10042:4', {'mcp_servers': ['remote']})
        scrub = Scrubber({})
        entries = _read_entries(self.store, scrub, topic='-10042:4', task=15240)
        for secret in ('OWNER-REMOTE-TOPIC', 'OWNER-REMOTE-TASK', 'Bearer FAKE-REMOTE'):
            self.assertNotIn(secret, scrub(secret))
        restored = Scrubber({})
        extend_scrubber(json.loads(json.dumps(entries)), restored)
        for secret in ('OWNER-REMOTE-TOPIC', 'OWNER-REMOTE-TASK'):
            self.assertNotIn(secret, restored(secret))
        secrets = antigravity_runtime.mcp_secrets(antigravity_runtime.mcp_servers(entries))
        self.assertIn('OWNER-REMOTE-TOPIC', secrets.values())
        self.assertIn('OWNER-REMOTE-TASK', secrets.values())

    def test_every_provider_config_carries_the_chat_and_job(self):
        entries = self.entries('http://127.0.0.1:8765/mcp', task=15240)
        configs, private = codex_launch(entries)
        sent = {header: private[key] for header, key in configs['ego']['env_http_headers'].items()}
        self.assertEqual(sent, dict(self.CONTEXT, Authorization='Bearer FAKE-EGO-TOKEN'))
        self.assertNotIn('X-Torii-Topic', configs['remote']['env_http_headers'])
        path = _write_config(self.store, topic='-10042:4', task=15240)
        self.assertEqual(json.loads(path.read_text())['mcpServers']['ego']['headers'],
                         dict(self.CONTEXT, Authorization='Bearer FAKE-EGO-TOKEN'))
        server = antigravity_runtime.mcp_servers(entries)[0]
        self.assertEqual({row['name']: row['value'] for row in server['headers']},
                         dict(self.CONTEXT, Authorization='Bearer FAKE-EGO-TOKEN'))
        account = {'provider': 'opencode-go', 'model': 'example-model'}
        config = opencode_runtime.worker_config(account, self.root / 'key', self.root, entries)
        self.assertEqual(config['mcp']['ego']['headers'], dict(self.CONTEXT, Authorization='Bearer FAKE-EGO-TOKEN'))
        self.assertEqual(config['mcp']['remote']['headers'], {'Authorization': 'Bearer FAKE-REMOTE'})


class SharedMcpLaunchRaceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.addCleanup(stop_test_hosts, self.root)
        self.home = self.root / 'home'
        self.home.mkdir()
        environment = patch.dict(os.environ, {'HOME': str(self.home)})
        environment.start()
        self.addCleanup(environment.stop)
        self.store = Store(self.root / 'state')
        self.store.put('chat_config:1:2', {'mcp_servers': ['example-mcp', 'other-mcp']})
        self.addCleanup(self.store.close)
        self.binary = self.root / 'fake-claude'
        self.binary.write_text('''#!/usr/bin/env python3
import json,sys
from pathlib import Path
sys.stdin.read()
sid=sys.argv[sys.argv.index('--session-id')+1]
servers=json.loads(Path(sys.argv[sys.argv.index('--mcp-config')+1]).read_text())['mcpServers']
value=servers['example-mcp']['headers']['Authorization']
print(value,file=sys.stderr,flush=True)
print(json.dumps({'type':'result','subtype':'success','session_id':sid,
                  'result':json.dumps({'names':sorted(servers),'value':value,
                                       'headers':servers['example-mcp']['headers']})}),flush=True)
''')
        self.binary.chmod(0o700)

    def entry(self, value):
        return {'type': 'http', 'url': 'http://127.0.0.1:1/work',
                'headers': {'Authorization': value}}

    async def test_claude_worker_tells_a_loopback_server_its_chat_and_job(self):
        (self.home / '.claude.json').write_text(json.dumps({'mcpServers': {'example-mcp': self.entry('DUMMY-TOKEN')}}))
        runner = ProviderRunner(self.store.directory, {'claude': str(self.binary)},
                                account_broker=SimpleNamespace(store=self.store))
        runner._external_writer = AsyncMock(return_value=False)
        runner._environment = lambda *args: {'PATH': os.environ['PATH'], 'HOME': str(self.home)}
        result = await runner.run('claude', 'hello', self.root, None, fresh=True, host_id='context', topic='1:2',
                                  task=15240)
        self.assertTrue(result.success, result.error)
        headers = json.loads(result.text)['headers']
        self.assertEqual((headers['X-Torii-Topic'], headers['X-Torii-Task']), ('1:2', '15240'))
        self.assertNotIn('DUMMY-TOKEN', result.text)

    async def test_overlapping_launches_keep_each_config_and_scrubber_together(self):
        old = self.entry('DUMMY-OLD-RACE-TOKEN')
        new = self.entry('DUMMY-NEW-RACE-TOKEN')
        cases = (
            ('rotated', {'example-mcp': old},
             {'example-mcp': new, 'other-mcp': new}),
            ('degraded', {'example-mcp': old, 'other-mcp': old},
             {'example-mcp': old}),
        )
        for label, first_entries, second_entries in cases:
            with self.subTest(label=label):
                source = self.home / '.claude.json'
                source.write_text(json.dumps({'mcpServers': first_entries}))
                broker = SimpleNamespace(store=self.store)
                first_runner = ProviderRunner(self.store.directory, {'claude': str(self.binary)},
                                              account_broker=broker)
                second_runner = ProviderRunner(self.store.directory, {'claude': str(self.binary)},
                                               account_broker=broker)
                ready = asyncio.Event()
                release = asyncio.Event()

                async def delayed(env, secrets=None):
                    ready.set()
                    await release.wait()
                    return {}

                for runner in (first_runner, second_runner):
                    runner._external_writer = AsyncMock(return_value=False)
                    runner._environment = lambda *args: {'PATH': os.environ['PATH'], 'HOME': str(self.home)}
                first_runner.launch_secrets = delayed
                first = asyncio.create_task(first_runner.run(
                    'claude', 'hello', self.root, None, fresh=True, host_id='first-' + label, topic='1:2'))
                try:
                    await asyncio.wait_for(ready.wait(), 5)
                    source.write_text(json.dumps({'mcpServers': second_entries}))
                    second = await second_runner.run(
                        'claude', 'hello', self.root, None, fresh=True, host_id='second-' + label, topic='1:2')
                    release.set()
                    result = await first
                    self.assertTrue(second.success, second.error)
                    self.assertTrue(result.success, result.error)
                    self.assertEqual(json.loads(result.text)['names'], sorted(first_entries))
                    new_value = 'DUMMY-NEW-RACE-TOKEN'
                    host = Path(result.log_path).parent
                    self.assertNotIn(new_value, result.text)
                    self.assertNotIn(new_value, Path(result.log_path).read_text())
                    self.assertNotIn(new_value, (host / 'events.jsonl').read_text())
                finally:
                    release.set()
                    await asyncio.gather(first, return_exceptions=True)
