"""Offline OpenCode parent lifecycle, readiness, and recovery contracts."""

import asyncio
from dataclasses import replace
import fnmatch
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from coordinator import mcp, opencode_parent, opencode_recovery, opencode_runtime, parent, parent_replies, parent_state, stream_stops
from coordinator.host import HostClient
from coordinator.opencode_parent import OpenCodeParentSession
from coordinator.parent_streams import Activity, Answer, Progress
from coordinator.policy import chat_policy
from coordinator.providers import ProviderRunner, RunResult
from coordinator.service import Service
from coordinator.session import message_uuid
from coordinator.store import Store
from tests.fake_opencode import install_fake_opencode, install_versioned_opencode
from tests.mcp_authority_support import check_parent_authority
from tests.support import read_jsonl, settle, stop_test_hosts, until, owner_request
from tests.test_opencode_runtime import ACCOUNT
from tests.test_service import FakeTelegram


class Observed:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def __call__(self, ref, event):
        self.calls.append((ref, event))
        if self.fail:
            raise RuntimeError('observer failed')

    def events(self, turn=None):
        return [event for ref, event in self.calls if turn is None or ref.turn == turn]


class StopChecks:
    """What the owner, the outbox and the provider host show after one owner Stop on an ACP parent."""

    def stream_of(self, row):
        return next((saved for saved in self.store.db.execute('SELECT * FROM parent_streams ORDER BY created, rowid')
                     if row['id'] in json.loads(saved['members'])), None)

    def stop_receipts(self):
        return [tuple(item) for item in self.store.db.execute(
            "SELECT text,sender,reply_to FROM outbox WHERE topic='chat' AND kind='stream-stop' ORDER BY id")]

    def answers(self):
        return [item['text'] for item in self.store.db.execute(
            "SELECT text FROM outbox WHERE topic='chat' AND kind='parent-reply' ORDER BY id")]

    def cancels(self):
        return [call['message'] for call in self.calls('session/cancel')]

    def owner_row(self, row):
        return self.store.db.execute('SELECT * FROM messages WHERE id=?', (row['id'],)).fetchone()

    async def opened(self, row):
        await until(lambda: self.stream_of(row) is not None, 'the written prompt to open its stream')
        return self.stream_of(row)

    async def stop(self, session, row):
        found = stream_stops.request(self.store, (await self.opened(row))['turn_id'], 'owner')
        self.assertIsNotNone(found)
        self.assertTrue(await settle(stream_stops.dispatch(session)))
        await until(lambda: self.stream_of(row)['decision'] == 'stopped', 'the stop to settle')
        return found

    def assert_cancelled_once(self, session, found):
        self.assertEqual(self.cancels(), [{'jsonrpc': '2.0', 'method': 'session/cancel', 'params': {
            'sessionId': session.session_id, '_meta': {'toriiStop': found.interrupt}}}])

    def assert_stopped(self, session, row, receipt=stream_stops.RECEIPT):
        saved = self.stream_of(row)
        self.assertEqual((saved['decision'], saved['dispatch'], json.loads(saved['owners'])),
                         ('stopped', 'terminal', [row['id']]))
        self.assertEqual(self.store.db.execute('SELECT checked FROM parent_reply_turns WHERE host=? AND turn=?',
                                               (saved['host'], saved['turn'])).fetchone()[0], 1)
        self.assertEqual([tuple(link) for link in self.store.db.execute(
            'SELECT host,turn FROM parent_reply_owners WHERE message=?', (row['id'],))], [(saved['host'], saved['turn'])])
        self.assertEqual(self.stop_receipts(), [(receipt, None, None)])
        self.assertEqual(self.answers(), [])
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM problems WHERE code='parent-turn-failed'").fetchone())
        self.assertEqual(self.store.messages_pending(), [])
        owner = self.owner_row(row)
        self.assertEqual((owner['delivered'], owner['turn_started'], owner['turn_eyes'], owner['reaction_desired']),
                         ('received', None, 0, None))
        self.assertFalse(parent_state.owner_replied(self.store, 'chat', owner))
        for suffix in ('_turn', '_lost', '_reply_retry'):
            self.assertNotIn(row['id'], self.store.get(session.key + suffix) or [])


class OpenCodeParentTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.addCleanup(stop_test_hosts, self.root)
        self.home = self.root / 'home'
        self.home.mkdir()
        environment = patch.dict(os.environ, {'HOME': str(self.home)})
        environment.start()
        self.addCleanup(environment.stop)
        self.account = self.root / 'test-account'
        self.account.mkdir()
        self.key = self.account / 'key'
        self.key.write_text('synthetic-parent-key-only\n')
        self.key.chmod(0o600)
        homes = patch('coordinator.opencode_accounts.account_home', return_value=self.account)
        homes.start()
        self.addCleanup(homes.stop)
        self.binary = install_fake_opencode(self.root / 'fake')
        self.cwd = self.root / 'project'
        self.cwd.mkdir()
        (self.cwd / 'AGENTS.md').write_text('Project instructions.\n')
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.put('coordinator_home_topic', 'home')
            self.store.put('opencode_accounts', {'one': dict(ACCOUNT), 'two': dict(ACCOUNT, model='other')})
            self.store.put('opencode_active_account', 'one')
            self.store.put('opencode_binary', str(self.binary))
            self.store.put('opencode_enabled', True)
            self.store.put('coordinator:chat_selection', {'provider': 'opencode', 'model': None, 'effort': None, 'revision': 1})
            for topic in ('home', 'chat'):
                self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                      (topic, 1, 1 if topic == 'home' else 2, topic, str(self.cwd)))
        self.runner = ProviderRunner(self.store.directory)
        self.parents = []
        self.session_key = 'coordinator:chat'
        self.data = opencode_runtime.parent_root(self.store, self.session_key)

    async def asyncTearDown(self):
        for session in self.parents:
            if not session._stopping or session.process.returncode is not None:
                await session.stop()

    def scenario(self, **options):
        (self.binary.parent / 'scenario.json').write_text(json.dumps(options))

    def calls(self, method=None):
        calls = read_jsonl(self.binary.parent / 'calls.jsonl')
        return [row for row in calls if method is None or row['message'].get('method') == method]

    async def start(self, instructions='COORDINATOR_TEST_POLICY', topic='chat'):
        session = await parent.start(self.store, self.runner, self.cwd, 'ignored', instructions, topic=topic)
        self.parents.append(session)
        return session

    def row(self, text='Hello', kind='owner'):
        row = self.store.message_save('chat', kind, text)
        self.store.db.execute('UPDATE messages SET telegram_message=? WHERE id=?', (row['id'] + 100, row['id']))
        self.store.db.commit()
        return row

    async def send(self, session, row):
        service = Service(self.store, None, self.runner, self.cwd)
        prompt = await service._prepare_message(row, session)
        self.store.message_sending(row['id'])
        receipt = await session.send(message_uuid(row['id']), prompt, row_id=row['id'])
        self.store.message_delivered(row['id'], receipt)
        self.assertEqual(receipt, 'received')
        return prompt

    def persisted(self, row):
        return dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (row['id'],)).fetchone())

    async def test_idle_host_becomes_movable_when_worker_records_credit_hold(self):
        self.scenario()
        session = await self.start()
        self.assertTrue(session.idle())
        self.assertFalse(session.movable())

        opencode_runtime.OpenCodeBroker(self.store).record_result(
            'one', RunResult(None, quota_limited=True, failure_code='out_of_credit'))

        self.assertTrue(session.movable())

    async def test_reattach_delivers_changed_rules_with_next_message(self):
        from unittest.mock import AsyncMock
        from coordinator.policy import personal_path
        session = await self.start()
        host = session.host_id
        await session.detach()
        personal_path(self.store).write_text('- Updated rule\n')
        session = await self.start()
        self.assertEqual(session.host_id, host)
        with patch.object(session, 'send', new_callable=AsyncMock, return_value='received') as send:
            await Service(self.store, None, self.runner, self.cwd)._send_message(self.row(), 'next', session)
        self.assertIn('Updated rule', send.await_args.args[1])

    async def test_parent_uses_only_its_chat_mcp_and_scrubs_output(self):
        value = 'DUMMY-OPENCODE-PARENT-HEADER'
        entry = {'type': 'http', 'url': 'https://example.invalid/personal',
                 'headers': {'Authorization': value}}
        other = {'type': 'http', 'url': 'https://example.invalid/work', 'headers': {}}
        (self.home / '.claude.json').write_text(json.dumps({'mcpServers': {'personal': entry, 'work': other}}))
        self.store.put('chat_config:chat', {'mcp_servers': ['personal']})
        self.store.put('chat_config:home', {'mcp_servers': ['work']})
        session = await self.start()
        config = json.loads((self.data / 'config/opencode/opencode.json').read_text())
        self.assertEqual(config['mcp'], {'personal': {'type': 'remote', 'url': entry['url'],
                                                    'headers': entry['headers'], 'oauth': False}})
        self.assertEqual(config['permission']['personal_*'], 'allow')
        host = session.process.directory
        for path in host.iterdir():
            if path.is_file():
                self.assertNotIn(value, path.read_text(errors='replace'))

    async def test_launch_writes_config_without_builtins_or_key(self):
        session = await self.start()
        path = self.data / 'config/opencode/opencode.json'
        config = json.loads(path.read_text())
        builtins = {'bash', 'edit', 'write', 'apply_patch', 'read', 'grep', 'glob', 'list', 'webfetch',
                    'task', 'todowrite', 'todoread', 'skill'}
        tools = {'torii_' + tool['name'] for tool in mcp.tools_list()}
        def allowed(name):
            result = None
            for pattern, decision in config['permission'].items():
                if fnmatch.fnmatchcase(name, pattern):
                    result = decision
            return result == 'allow'
        self.assertEqual({name for name in builtins | tools if allowed(name)}, tools)
        self.assertEqual(config['mcp'], {})
        self.assertEqual(config['enabled_providers'], ['torii-host'])
        self.assertEqual((config['share'], config['autoupdate'], config['lsp'], config['formatter']),
                         ('disabled', False, False, False))
        self.assertEqual(config['provider']['torii-host']['options']['apiKey'], '{file:' + str(self.key) + '}')
        self.assertNotIn('options', config['provider']['torii-host']['models'][ACCOUNT['model']])
        spec = json.loads((session.process.directory / 'spec.json').read_text())
        self.assertEqual(spec['provider'], 'opencode')
        self.assertEqual(spec['account'], 'one')
        self.assertEqual(spec['locks'], ['coordinator-coordinator:chat'])
        self.assertNotIn('ownership', spec)
        self.assertEqual(spec['argv'], [str(self.binary), 'acp', '--cwd', str(self.cwd)])
        for name in ('HOME', 'XDG_DATA_HOME', 'XDG_CONFIG_HOME', 'TMPDIR'):
            self.assertEqual(Path(spec['env'][name]).parent, self.data)
            self.assertEqual(Path(spec['env'][name]).stat().st_mode & 0o777, 0o700)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual((self.data / 'instructions.md').stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.data.stat().st_mode & 0o777, 0o700)
        for folder in (self.store.directory, self.binary.parent):
            for written in folder.rglob('*'):
                if written.is_file():
                    self.assertNotIn(b'synthetic-parent-key-only', written.read_bytes(), str(written))
        host = self.store.get(self.session_key + '_host')
        self.assertEqual((host['picked'], host['effort'], host['model']), (True, None, ACCOUNT['model']))

    async def test_chat_memory_reaches_launch_and_edits_keep_host(self):
        index = self.store.directory / 'chats' / 'chat' / 'memory' / 'MEMORY.md'
        index.parent.mkdir(parents=True, exist_ok=True)
        index.write_text('[Notes](notes.md)\n')
        session = await self.start()
        prompt = (self.data / 'instructions.md').read_text()
        self.assertIn(f'Chat memory: {index.parent}\n', prompt)
        self.assertIn('Keep MEMORY.md at or below 40 lines.\nMEMORY.md:\n[Notes](notes.md)', prompt)
        await session.detach()
        self.parents.remove(session)
        index.write_text('[Edited](edited.md)\n')
        attached = await self.start()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertFalse(attached.outdated)

    async def test_prompt_is_in_instructions_file_not_first_message(self):
        self.scenario(compaction=True, tool_calls=[{'sessionUpdate': 'tool_call', 'toolCallId': 'tool',
                                                   'title': 'torii_tasks_list', 'status': 'pending'}])
        session = await self.start()
        messages = ('first', 'with a tool', 'after fake compaction')
        for text in messages:
            await self.send(session, self.row(text))
            await until(session.idle)
        config = json.loads((self.data / 'config/opencode/opencode.json').read_text())
        self.assertEqual(config['instructions'], [str(self.data / 'instructions.md'), str(self.cwd / 'AGENTS.md')])
        self.assertEqual((self.data / 'instructions.md').read_text(),
                         'COORDINATOR_TEST_POLICY\nCurrent usage policy:\n' + chat_policy(self.store, self.session_key)
                         + f'\nChat memory: {self.store.directory}/chats/chat/memory\nKeep MEMORY.md at or below 40 lines.')
        prompts = self.calls('session/prompt')
        self.assertEqual(len(prompts), 3)
        self.assertEqual([row['message']['params']['prompt'][0]['text'] for row in prompts],
                         ['[topic=chat name="chat" message=%d kind=owner] %s' % (number, text)
                          for number, text in enumerate(messages, 1)])
        self.assertTrue(all('COORDINATOR_TEST_POLICY' not in json.dumps(row['message']) for row in prompts))

    async def test_torii_mcp_sent_on_new_and_load_with_topic(self):
        self.scenario(mcp_real=True)
        session = await self.start()
        await session.stop()
        loaded = await self.start()
        calls = self.calls('session/new') + self.calls('session/load')
        self.assertEqual(len(calls), 2)
        for call in calls:
            server = call['message']['params']['mcpServers'][0]
            self.assertEqual((server['name'], server['command']), ('torii', sys.executable))
            self.assertEqual(server['args'], [str(Path(__file__).resolve().parents[1] / 'scripts' / 'torii-cli.py'), '--state-dir', str(self.store.directory), 'mcp', '--topic=chat'])
            env = {item['name']: item['value'] for item in server['env']}
            self.assertEqual(env['PYTHONPATH'], str(Path(__file__).resolve().parents[1]))
            marker = Path(env['TORII_MCP_READY'])
            self.assertEqual((marker.read_text(), marker.stat().st_mode & 0o777), ('{}', 0o600))
        self.assertEqual(loaded.session_id, session.session_id)
        await self.send(loaded, self.row())
        await until(loaded.idle)

    async def test_torii_mcp_queues_opencode_worker_with_service_home(self):
        account = self.home / '.opencode-accounts' / 'one'
        account.mkdir(parents=True, mode=0o700)
        key = account / 'key'
        key.write_text('synthetic-mcp-worker-key-only\n')
        key.chmod(0o600)
        task = self.store.task_create('chat', 'Queue an OpenCode worker', worktree=str(self.cwd))
        session = await self.start()
        spec = json.loads((session.process.directory / 'spec.json').read_text())
        server = session.protocol.mcp_servers[0]
        environment = dict(spec['env'], **{item['name']: item['value'] for item in server['env']})
        requests = [
            {'jsonrpc': '2.0', 'id': 1, 'method': 'initialize', 'params': {}},
            {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/list'},
            {'jsonrpc': '2.0', 'id': 3, 'method': 'tools/call', 'params': {'name': 'workers_spawn',
                'arguments': {'task': task['id'],
                              'kind': 'general', 'provider': 'opencode', 'prompt': 'Check the queue.',
                              'message': owner_request(self.store, task['id'])}}},
        ]
        process = await asyncio.create_subprocess_exec(server['command'], *server['args'], cwd=self.cwd,
            env=environment, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE)
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(
                ''.join(json.dumps(request) + '\n' for request in requests).encode()), 30)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        self.assertEqual(process.returncode, 0, stderr.decode())
        responses = {item['id']: item for item in map(json.loads, stdout.decode().splitlines())}
        self.assertIn('result', responses[2])
        result = responses[3]['result']
        self.assertFalse(result['isError'], result)
        self.assertEqual([tuple(row) for row in self.store.db.execute(
            'SELECT task,provider,status FROM workers ORDER BY id')], [(task['id'], 'opencode', 'queued')])

    async def test_torii_mcp_service_folders_stay_outside_parent_root(self):
        defaults = {'HOME': str(self.home), 'XDG_CONFIG_HOME': str(self.home / '.config'),
                    'XDG_DATA_HOME': str(self.home / '.local/share'), 'XDG_CACHE_HOME': str(self.home / '.cache'),
                    'XDG_STATE_HOME': str(self.home / '.local/state'), 'TMPDIR': str(self.root / 'service-tmp')}
        configured = dict(defaults, **{name: str(self.root / ('service-' + name.lower()))
                                      for name in defaults if name != 'HOME'})
        for explicit in (False, True):
            with self.subTest(explicit=explicit):
                service = dict(configured if explicit else {'HOME': str(self.home)}, PATH=os.environ['PATH'])
                with patch.dict(os.environ, service, clear=True), patch.object(tempfile, 'tempdir', defaults['TMPDIR']):
                    server = opencode_parent.mcp_servers(self.store, 'chat', self.data / 'mcp-ready-folders')[0]
                    environment = dict(opencode_runtime.parent_environment(self.data, os.environ),
                                       **{item['name']: item['value'] for item in server['env']})
                for name, value in (configured if explicit else defaults).items():
                    self.assertEqual(environment[name], value, name)
                for name, value in environment.items():
                    if name not in ('TORII_MCP_READY', 'OPENCODE_TEST_MANAGED_CONFIG_DIR'):
                        self.assertNotIn(str(self.data), value, name)

    async def test_missing_mcp_ready_fails_launch(self):
        self.scenario(mcp_missing=True)
        with patch.object(opencode_parent, 'MCP_READY_SECONDS', 0.05):
            with self.assertRaisesRegex(RuntimeError, 'MCP is unavailable'):
                await self.start()
        self.assertEqual(len(self.calls('session/new')), 1)
        self.assertEqual(len(self.calls('session/load')), 1)
        self.assertEqual(self.calls('session/prompt'), [])
        self.assertIsNone(self.store.get(self.session_key + '_host'))

    def failing_mcp(self):
        script = self.root / 'list-failure.py'
        script.write_text('import sys\nfrom pathlib import Path\nfrom coordinator import mcp\nfrom coordinator.store import Store\n'
                          'def fail():\n    raise RuntimeError("scripted tools/list failure")\n'
                          'mcp.tools_list = fail\n'
                          'store = Store(Path(sys.argv[1]))\nmcp.serve(store, None)\nstore.close()\n')
        original = opencode_parent.mcp_servers
        def servers(store, topic, ready, authority=None):
            result = original(store, topic, ready, authority)
            result[0]['args'] = [str(script), str(self.store.directory)]
            return result
        return patch.object(opencode_parent, 'mcp_servers', servers)

    async def test_parent_mcp_authority_on_home_and_project_reattach(self):
        with self.store.db:
            self.store.put('coordinator_selection', self.store.get('coordinator:chat_selection'))
        self.scenario(mcp_real=True)
        for topic in ('home', 'chat'):
            with self.subTest(topic=topic):
                await check_parent_authority(self, 'opencode', topic)

    async def test_mcp_ready_needs_tools_list_not_initialize(self):
        self.scenario(mcp_real=True)
        with self.failing_mcp(), patch.object(opencode_parent, 'MCP_READY_SECONDS', 0.05):
            with self.assertRaisesRegex(RuntimeError, 'MCP is unavailable'):
                await self.start()
        sessions = self.calls('session/new') + self.calls('session/load')
        self.assertEqual(len({row['pid'] for row in sessions}), 2)
        for row in sessions:
            self.assertFalse(opencode_parent.ready_path(row['message']['params']['mcpServers']).exists())
        self.assertEqual(self.calls('session/prompt'), [])
        self.assertIsNone(self.store.get(self.session_key + '_host'))

    async def test_failed_registration_relaunches_fresh_host_not_identical_load(self):
        waiting = self.row('still queued')
        self.scenario(mcp_missing=True)
        with patch.object(opencode_parent, 'MCP_READY_SECONDS', 0.05):
            with self.assertRaisesRegex(RuntimeError, 'MCP is unavailable'):
                await self.start()
        attempts = [row for row in self.calls() if row['message'].get('method') in ('session/new', 'session/load')]
        self.assertEqual([row['message']['method'] for row in attempts], ['session/new', 'session/load'])
        self.assertEqual(len({row['pid'] for row in attempts}), 2)
        self.assertEqual(len({str(opencode_parent.ready_path(row['message']['params']['mcpServers'])) for row in attempts}), 2)
        self.assertEqual(self.persisted(waiting)['delivered'], 'pending')
        self.assertEqual(self.calls('session/prompt'), [])
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM problems WHERE area='coordinator' AND code='mcp-unavailable'").fetchone()[0], 1)

    async def test_parent_start_uses_own_pin_during_setting_switch(self):
        paths = {v: install_versioned_opencode(self.root / 'versions', v) for v in ('1.19.3', '1.19.6')}
        for pin, selected in (('1.19.3', '1.19.6'), ('1.19.6', '1.19.3')):
            with self.subTest(pin=pin), patch('coordinator.opencode_accounts.PINNED_VERSION', pin):
                self.binary = paths[pin]
                self.store.put('opencode_binary', str(paths[selected]))
                session = await self.start()
                await self.send(session, self.row('work in the switch window'))
                await until(session.idle)
                spec = json.loads((session.process.directory / 'spec.json').read_text())
                self.assertEqual(spec['argv'][0], str(paths[pin]))
                self.assertIsNone(session.protocol.failure)
                self.assertIsNone(self.store.get('opencode_account_blocks'))
                self.assertEqual(self.store.get('opencode_binary'), str(paths[selected]))
                await session.stop()

    async def test_setting_switch_keeps_resolved_parent_fingerprint(self):
        old = install_versioned_opencode(self.root / 'versions', '1.19.3')
        new = install_versioned_opencode(self.root / 'versions', '1.19.6')
        self.store.put('opencode_binary', str(old))
        session = await self.start()
        await session.detach()
        self.parents.remove(session)
        self.store.put('opencode_binary', str(new))
        attached = await self.start()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertFalse(attached.outdated)
        await self.send(attached, self.row('still usable'))
        await until(attached.idle)
        self.assertIsNone(attached.protocol.failure)

    async def test_pin_change_reattaches_busy_parent_then_loads_same_session(self):
        old = install_versioned_opencode(self.root / 'versions', '1.19.3')
        new = install_versioned_opencode(self.root / 'versions', '1.19.6')
        self.binary = old
        self.store.put('opencode_binary', str(old))
        release = self.root / 'release'
        self.scenario(version='1.19.3', release=str(release))
        with patch('coordinator.opencode_accounts.PINNED_VERSION', '1.19.3'):
            session = await self.start()
            row = self.row('finish this turn')
            await self.send(session, row)
            await until(lambda: len(self.calls('session/prompt')) == 1)
            await session.detach()
            self.parents.remove(session)
        with patch('coordinator.opencode_accounts.PINNED_VERSION', '1.19.6'):
            attached = await self.start()
            self.assertEqual(attached.host_id, session.host_id)
            self.assertTrue(attached.outdated)
            self.assertFalse(attached.rejected)
            self.assertIsNone(attached.protocol.failure)
            release.touch()
            await attached.wait_closed()
            self.assertEqual(self.store.get(self.session_key + '_turn'), [])
            self.assertEqual(len(self.calls('session/prompt')), 1)
            self.binary = new
            loaded = await self.start()
            self.assertNotEqual(loaded.host_id, session.host_id)
            self.assertEqual(loaded.session_id, session.session_id)
            await self.send(loaded, self.row('next turn'))
            await until(loaded.idle)
            self.assertEqual(len(self.calls('session/load')), 1)
            self.assertIsNone(loaded.protocol.failure)

    async def test_pin_change_retires_idle_parent_and_loads_same_session(self):
        old = install_versioned_opencode(self.root / 'versions', '1.19.3')
        new = install_versioned_opencode(self.root / 'versions', '1.19.6')
        self.store.put('opencode_binary', str(old))
        with patch('coordinator.opencode_accounts.PINNED_VERSION', '1.19.3'):
            session = await self.start()
            await session.detach()
            self.parents.remove(session)
        with patch('coordinator.opencode_accounts.PINNED_VERSION', '1.19.6'):
            attached = await self.start()
            self.assertEqual(attached.host_id, session.host_id)
            await attached.wait_closed()
            self.assertTrue(attached.rejected)
            self.binary = new
            loaded = await self.start()
            self.assertEqual(loaded.session_id, session.session_id)
            await self.send(loaded, self.row('after idle restart'))
            await until(loaded.idle)
            self.assertEqual(len(self.calls('session/load')), 1)
            self.assertIsNone(loaded.protocol.failure)

    async def test_two_messages_one_host(self):
        session = await self.start()
        for text in ('one', 'two'):
            await self.send(session, self.row(text))
            await until(session.idle)
        self.assertEqual(len(self.calls('initialize')), 1)
        self.assertEqual(len(self.calls('session/prompt')), 2)
        self.assertIsNone(session.process.returncode)
        self.assertEqual(self.store.get(self.session_key + '_opencode'),
                         {'account': 'one', 'session': session.session_id, 'usd': 0.12})

    async def test_batch_reattach_preserves_each_owner_and_completes_one_prompt(self):
        release = self.root / 'release'
        self.scenario(release=str(release), tool_calls=[
            {'sessionUpdate': 'tool_call', 'toolCallId': 'batch-call',
             'title': 'torii_workers_spawn', 'status': 'pending'}])
        session = await self.start()
        rows = [self.row('first ask'), self.row('second ask')]
        ids = {row['id'] for row in rows}
        anchor = rows[-1]['id']
        self.assertTrue(self.store.message_batch_sending([anchor, rows[0]['id']]))
        service = Service(self.store, None, self.runner, self.cwd)
        prompts = [await service._prepare_message(row, session) for row in reversed(rows)]
        self.assertEqual(await session.send(message_uuid(anchor), '\n\n'.join(prompts), row_id=anchor), 'received')
        self.store.messages_delivered(ids, 'written')
        await until(lambda: all(self.persisted(row)['reaction_desired'] == '👀' for row in rows))
        self.assertEqual(opencode_runtime.parent_receipts(self.data, session.session_id, ids), ids)
        await session.detach()
        self.parents.remove(session)
        attached = await self.start()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertEqual(self.store.get(self.session_key + '_turn'), sorted(ids))
        release.touch()
        await until(attached.idle)
        self.assertEqual([(self.persisted(row)['reaction_desired'], self.persisted(row)['turn_started'])
                          for row in rows], [(None, None), (None, None)])
        self.assertEqual({self.persisted(row)['delivered'] for row in rows}, {'received'})
        self.assertEqual(len(self.calls('session/prompt')), 1)

    async def test_batch_queued_before_restart_requeues_every_unwritten_member(self):
        release = self.root / 'release'
        self.scenario(release=str(release))
        session = await self.start()
        held = self.row('held')
        await self.send(session, held)
        await until(lambda: len(self.calls('session/prompt')) == 1)
        rows = [self.row('queued first'), self.row('queued second')]
        ids = {row['id'] for row in rows}
        anchor = rows[-1]['id']
        self.assertTrue(self.store.message_batch_sending([anchor, rows[0]['id']]))
        service = Service(self.store, None, self.runner, self.cwd)
        prompts = [await service._prepare_message(row, session) for row in reversed(rows)]
        self.assertEqual(await session.send(message_uuid(anchor), '\n\n'.join(prompts), row_id=anchor), 'received')
        self.store.messages_delivered(ids, 'written')
        await session.detach()
        self.parents.remove(session)
        attached = await self.start()
        self.assertEqual({self.persisted(row)['delivered'] for row in rows}, {'pending'})
        self.assertEqual(self.store.message_batch_rows(anchor), ids)
        self.assertEqual(self.store.get(self.session_key + '_turn'), [held['id']])
        release.touch()
        await until(attached.idle)
        self.assertEqual(len(self.calls('session/prompt')), 1)

    async def test_reattach_after_service_restart_keeps_host_and_sends_nothing_twice(self):
        release = self.root / 'release'
        self.scenario(release=str(release))
        session = await self.start()
        first, queued = self.row('first held'), self.row('queued')
        await self.send(session, first)
        await until(lambda: len(self.calls('session/prompt')) == 1)
        await self.send(session, queued)
        self.assertEqual(self.store.get(self.session_key + '_turn'), [first['id'], queued['id']])
        await session.detach()
        self.parents.remove(session)
        attached = await self.start()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertEqual(self.persisted(first)['delivered'], 'received')
        self.assertEqual(self.persisted(queued)['delivered'], 'pending')
        self.assertEqual(len(self.calls('session/prompt')), 1)
        release.touch()
        await until(attached.idle)
        await self.send(attached, queued)
        await until(attached.idle)
        prompts = [row['message']['params']['prompt'][0]['text'] for row in self.calls('session/prompt')]
        self.assertEqual(len(prompts), 2)
        self.assertEqual(sum('first held' in text for text in prompts), 1)
        self.assertEqual(sum('queued' in text for text in prompts), 1)
        self.assertEqual(len(self.calls('initialize')), 1)

    async def test_host_death_settles_seen_rows_as_lost_turn_and_requeues_others(self):
        self.scenario(release=str(self.root / 'release'))
        session = await self.start()
        first, queued = self.row('stored before model'), self.row('never stored')
        await self.send(session, first)
        await until(lambda: opencode_runtime.parent_receipts(self.data, session.session_id, [first['id']]) == {first['id']})
        await self.send(session, queued)
        await session.process.stop()
        await session.wait_closed()
        callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertEqual(len(callbacks), 1)
        self.assertIn('message=%d' % first['id'], callbacks[0]['text'])
        self.assertNotIn('message=%d' % queued['id'], callbacks[0]['text'])
        self.assertEqual(self.persisted(first)['delivered'], 'received')
        self.assertEqual(self.persisted(queued)['delivered'], 'pending')
        self.assertEqual(self.store.get(self.session_key + '_turn'), [])

    async def test_an_owner_message_the_agent_read_before_its_host_died_is_not_sent_again(self):
        self.scenario(release=str(self.root / 'release'))
        service = Service(self.store, None, self.runner, self.cwd)
        session = await service.start_session('chat')
        self.parents.append(session)
        protocol = session.protocol
        original = protocol.write

        async def write(event, *rest):
            await original(event, *rest)
            if event.get('method') == 'session/prompt' and 'read-then-crash' in json.dumps(event):
                await until(lambda: opencode_runtime.parent_receipts(self.data, session.session_id, [row['id']]))
                protocol.disconnect()
                asyncio.ensure_future(session.process.stop())

        protocol.write = write
        row = self.row('read-then-crash')
        await service.feed_once()
        await session.wait_closed()
        (self.root / 'release').touch()
        for _ in range(10):
            await service.feed_once()
            await asyncio.sleep(.1)
        self.parents.extend(service.sessions.values())
        prompts = [call for call in self.calls('session/prompt') if 'read-then-crash' in json.dumps(call)]
        self.assertEqual(len(prompts), 1)
        self.assertEqual(self.persisted(row)['delivered'], 'received')
        callback, = [item for item in self.store.messages_pending() if item['kind'] == 'callback']
        self.assertIn('message=%d' % row['id'], callback['text'])

    async def test_idle_wind_down_then_load_same_session(self):
        session = await self.start()
        await self.send(session, self.row('before idle'))
        await until(session.idle)
        await session.stop()
        self.assertEqual(session.process.returncode, 0)
        self.scenario(no_cost=True)
        loaded = await self.start()
        self.assertEqual(loaded.session_id, session.session_id)
        self.assertNotEqual(loaded.host_id, session.host_id)
        self.assertEqual(len(self.calls('session/load')), 1)
        self.assertEqual(self.store.get(self.session_key + '_opencode')['usd'], 0.12)
        await self.send(loaded, self.row('after idle'))
        await until(loaded.idle)
        self.assertEqual(self.store.get(self.session_key + '_opencode')['usd'], 0.12)
        spec = json.loads((loaded.process.directory / 'spec.json').read_text())
        self.assertIn('opencode-' + session.session_id, spec['locks'])

    async def test_stdin_close_during_turn_exits_and_settles(self):
        self.scenario(release=str(self.root / 'release'))
        session = await self.start()
        row = self.row('held')
        await self.send(session, row)
        await until(lambda: opencode_runtime.parent_receipts(self.data, session.session_id, [row['id']]) == {row['id']})
        await session.stop()
        self.assertEqual(session.process.returncode, 0)
        self.assertTrue(session.closed)
        callbacks = [row for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertEqual(len(callbacks), 1)
        self.assertIn('message=%d' % row['id'], callbacks[0]['text'])

    async def test_account_change_starts_new_session_with_switch_notice(self):
        self.scenario(unique_sessions=True)
        session = await self.start()
        await self.send(session, self.row('one'))
        await until(session.idle)
        self.store.put('opencode_active_account', 'two')
        self.assertTrue(parent_state.selection_changed(session))
        self.assertEqual(await session.send('next', '[topic=chat] next'), 'closed')
        await session.wait_closed()
        changed = await self.start()
        self.assertNotEqual(changed.session_id, session.session_id)
        self.assertEqual((changed.account_alias, changed.model), ('two', 'other'))
        self.assertEqual(changed.switch, {'from': 'opencode', 'to': 'opencode',
                                         'reason': 'the OpenCode account changed to two'})
        self.assertTrue(changed.switched)
        self.assertEqual(self.calls('session/load'), [])
        self.assertEqual(self.store.get(self.session_key + '_opencode')['account'], 'two')

    async def test_outdated_fingerprint_relaunches_when_idle(self):
        release = self.root / 'release'
        self.scenario(release=str(release))
        session = await self.start()
        row = self.row('held')
        await self.send(session, row)
        await until(lambda: len(self.calls('session/prompt')) == 1)
        await session.detach()
        self.parents.remove(session)
        changed = await self.start(instructions='NEW_COORDINATOR_POLICY')
        self.assertEqual(changed.host_id, session.host_id)
        self.assertTrue(changed.outdated)
        self.assertFalse(changed.rejected)
        release.touch()
        await changed.wait_closed()
        self.assertTrue(changed.rejected)
        loaded = await self.start(instructions='NEW_COORDINATOR_POLICY')
        self.assertNotEqual(loaded.host_id, session.host_id)
        self.assertEqual(loaded.session_id, session.session_id)
        self.assertIn('NEW_COORDINATOR_POLICY', (self.data / 'instructions.md').read_text())
        self.assertFalse(loaded.outdated)

    async def test_prompt_never_starts_with_slash(self):
        session = await self.start()
        for row in (self.row('/compact'), self.row('The service restarted.', 'restarted')):
            prompt = await self.send(session, row)
            self.assertTrue(prompt.startswith('[topic='))
            await until(session.idle)
        with self.assertRaises(ValueError):
            await session.send('raw', '  /x')
        self.assertEqual(len(self.calls('session/prompt')), 2)
        self.assertTrue(all(row['message']['params']['prompt'][0]['text'].startswith('[topic=')
                            for row in self.calls('session/prompt')))

    async def test_tool_calls_set_reactions(self):
        for kind, status in (('tool_call', 'pending'), ('tool_call_update', 'in_progress')):
            with self.subTest(update=kind):
                release = self.root / ('release-' + kind)
                self.scenario(release=str(release), tool_calls=[
                    {'sessionUpdate': kind, 'toolCallId': 'call', 'title': 'torii_workers_spawn', 'status': status},
                    {'sessionUpdate': 'tool_call_update', 'toolCallId': 'call', 'status': 'completed'}])
                session = await self.start()
                row = self.row()
                await self.send(session, row)
                await until(lambda: self.persisted(row)['reaction_desired'] == '👀')
                self.assertEqual(self.persisted(row)['turn_eyes'], 1)
                release.touch()
                await until(session.idle)
                self.assertIsNone(self.persisted(row)['reaction_desired'])
                self.assertIsNone(self.persisted(row)['turn_started'])
                await session.stop()

    async def test_classified_reply_failure_sends_a_plain_notice_instead_of_the_reply(self):
        self.scenario()
        session = await self.start()
        session.protocol.adapter = replace(session.protocol.adapter,
                                           classify_reply=lambda text, result, worked: 'context_overflow')
        row = self.row()
        await self.send(session, row)
        await until(session.idle)
        replies = [item['text'] for item in self.store.db.execute(
            "SELECT text FROM outbox WHERE topic='chat' AND kind='parent-reply'")]
        self.assertEqual(replies, [parent_replies.notice('opencode', 'context_overflow')])
        self.assertEqual(self.store.messages_pending(), [])
        failed = self.store.db.execute("SELECT detail FROM problems WHERE code='parent-turn-failed'").fetchone()
        self.assertEqual(failed[0], 'provider=opencode code=context_overflow')

    async def test_answer_cut_at_the_output_limit_sends_a_notice_instead_of_the_reply(self):
        for usage in ({'inputTokens': 9, 'outputTokens': ACCOUNT['output']},
                      {'inputTokens': 9, 'outputTokens': 96, 'thoughtTokens': ACCOUNT['output'] - 96}):
            with self.subTest(usage=usage):
                self.store.db.execute('DELETE FROM outbox')
                self.scenario(finish='length', chunks=['a truncated ans'], usage=usage)
                session = await self.start()
                row = self.row()
                await self.send(session, row)
                await until(session.idle)
                replies = [item['text'] for item in self.store.db.execute(
                    "SELECT text FROM outbox WHERE topic='chat' AND kind='parent-reply'")]
                self.assertEqual(replies, [parent_replies.notice('opencode', 'max_tokens')])
                self.assertEqual(self.store.messages_pending(), [])
                await session.stop()

    async def test_answer_below_the_output_limit_is_sent(self):
        self.scenario(finish='stop', chunks=['complete answer'],
                      usage={'inputTokens': 9, 'outputTokens': ACCOUNT['output']})
        session = await self.start()
        await self.send(session, self.row())
        await until(session.idle)
        replies = [item['text'] for item in self.store.db.execute(
            "SELECT text FROM outbox WHERE topic='chat' AND kind='parent-reply'")]
        self.assertEqual(replies, ['complete answer'])

    async def test_receipts_filter_session_role_and_part_type(self):
        session = await self.start()
        wanted = [self.row(str(index)) for index in range(5)]
        database = self.data / 'data/opencode/opencode.db'
        database.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(database) as db:
            db.execute('CREATE TABLE message (id TEXT, session_id TEXT, time_created INTEGER, data TEXT)')
            db.execute('CREATE TABLE part (id TEXT, message_id TEXT, session_id TEXT, data TEXT)')
            for index, (sid, role, kind, joined) in enumerate((
                    (session.session_id, 'user', 'text', True), ('ses_' + 'z' * 26, 'user', 'text', True),
                    (session.session_id, 'assistant', 'text', True), (session.session_id, 'user', 'tool', True),
                    (session.session_id, 'user', 'text', False))):
                mid = str(index)
                db.execute('INSERT INTO message VALUES (?,?,1,?)', (mid, sid, json.dumps({'role': role})))
                db.execute('INSERT INTO part VALUES (?,?,?,?)', (mid, mid if joined else 'missing', sid,
                    json.dumps({'type': kind, 'text': 'message=%d kind=owner' % wanted[index]['id']})))
        self.assertEqual(opencode_runtime.parent_receipts(self.data, session.session_id, [row['id'] for row in wanted]),
                         {wanted[0]['id']})

    async def test_home_chat_runs_on_opencode_and_invalid_native_id_refused(self):
        self.store.put('coordinator_selection', {'provider': 'opencode', 'model': None, 'effort': None, 'revision': 1})
        home = await parent.start(self.store, self.runner, self.cwd, 'ignored', 'policy', topic='home')
        self.parents.append(home)
        self.assertEqual((home.provider, home.key), ('opencode', 'coordinator'))
        await home.stop()
        calls = len(self.calls())
        self.store.put(self.session_key + '_session', 'invalid')
        with self.assertRaisesRegex(ValueError, 'session ID'):
            await OpenCodeParentSession.start(self.store, self.runner, self.cwd, None, 'policy', topic='chat')
        self.assertEqual(len(self.calls()), calls)

    async def test_reattach_missing_marker_uses_fresh_host_without_waiting_again(self):
        release = self.root / 'release'
        self.scenario(release=str(release))
        session = await self.start()
        row, queued = self.row('stored'), self.row('queued')
        await self.send(session, row)
        await until(lambda: opencode_runtime.parent_receipts(self.data, session.session_id, [row['id']]) == {row['id']})
        await self.send(session, queued)
        servers = self.calls('session/new')[0]['message']['params']['mcpServers']
        marker = opencode_parent.ready_path(servers)
        marker.rename(marker.with_suffix('.previous'))
        await session.detach()
        self.parents.remove(session)
        loaded = await self.start()
        self.assertNotEqual(loaded.host_id, session.host_id)
        self.assertEqual(loaded.session_id, session.session_id)
        self.assertEqual(self.persisted(queued)['delivered'], 'pending')
        self.assertEqual(len([item for item in self.store.messages_pending() if item['kind'] == 'callback']), 1)
        self.assertEqual(len(self.calls('session/prompt')), 1)
        self.assertEqual(len(self.calls('session/load')), 1)

    async def test_saved_cost_survives_load_and_zero_update_replaces_it(self):
        session = await self.start()
        await self.send(session, self.row())
        await until(session.idle)
        await session.stop()
        self.scenario(cost=0)
        loaded = await self.start()
        self.assertEqual(self.store.get(self.session_key + '_opencode')['usd'], 0.12)
        await self.send(loaded, self.row())
        await until(loaded.idle)
        self.assertEqual(self.store.get(self.session_key + '_opencode')['usd'], 0)

    async def test_unknown_cost_stays_unknown_across_load(self):
        self.scenario(no_cost=True)
        session = await self.start()
        self.assertEqual(self.store.get(self.session_key + '_opencode'),
                         {'account': 'one', 'session': session.session_id, 'usd': None})
        await self.send(session, self.row())
        await until(session.idle)
        await session.stop()
        loaded = await self.start()
        self.assertEqual(loaded.session_id, session.session_id)
        self.assertEqual(self.store.get(self.session_key + '_opencode'),
                         {'account': 'one', 'session': session.session_id, 'usd': None})

    async def test_guard_and_permission_requests_fail_closed(self):
        self.scenario(guard_unavailable=True)
        with self.assertRaisesRegex(RuntimeError, 'provider_guard_unavailable'):
            await self.start()
        self.assertEqual(self.calls('session/new'), [])
        self.scenario(permission=True)
        session = await self.start()
        await self.send(session, self.row())
        await until(session.idle)
        reply = next(row['message'] for row in self.calls() if row['message'].get('id') == 'permission-1')
        self.assertEqual(reply['result'], {'outcome': {'outcome': 'selected', 'optionId': 'deny-this'}})
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM problems WHERE code='opencode-permission-rejected'").fetchone()[0], 1)

    async def test_fingerprint_stable_across_launch_nonce_and_disabled_topic_reattach(self):
        session = await self.start()
        digest = self.store.get(self.session_key + '_host')['fingerprint']
        await session.stop()
        loaded = await self.start()
        self.assertEqual(self.store.get(self.session_key + '_host')['fingerprint'], digest)
        await loaded.detach()
        self.parents.remove(loaded)
        self.store.db.execute("UPDATE topics SET enabled=0 WHERE id='chat'")
        self.store.db.commit()
        attached = await self.start()
        self.assertEqual(attached.host_id, loaded.host_id)
        self.assertEqual(len(self.calls('initialize')), 2)
        self.assertIsNone(attached.protocol.background)

    async def test_a_switch_away_from_opencode_names_the_lost_message_and_clears_cost(self):
        from types import SimpleNamespace
        from unittest.mock import AsyncMock
        session = await self.start()
        row = self.row('settle')
        await self.send(session, row)
        await until(session.idle)
        await session.stop()
        self.store.put(self.session_key + '_lost', [row['id']])
        self.store.put(self.session_key + '_selection', {'provider': 'codex', 'model': 'test', 'effort': None, 'revision': 2})
        with patch('coordinator.parent.choose_parent', AsyncMock(return_value=('codex', 'test'))), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start', AsyncMock(return_value=SimpleNamespace(host_id='new'))):
            switched = await parent.start(self.store, self.runner, self.cwd, None, 'policy', topic='chat')
        self.assertTrue(switched.switched)
        self.assertIsNone(self.store.get(self.session_key + '_opencode'))
        self.assertIsNone(self.store.get(self.session_key + '_session'))
        self.assertEqual(self.persisted(row)['delivered'], 'received')
        self.assertIsNone(self.store.get(self.session_key + '_lost'))


    async def start_observed(self, observer):
        session = await parent.start(self.store, self.runner, self.cwd, 'ignored', 'COORDINATOR_TEST_POLICY',
                                     topic='chat', observer=observer)
        self.parents.append(session)
        return session

    def streams(self):
        return [(saved['turn'], json.loads(saved['members']), saved['reply_to'], saved['decision'])
                for saved in self.store.db.execute('SELECT * FROM parent_streams ORDER BY created, rowid')]

    def parent_replies(self):
        return [item['text'] for item in self.store.db.execute(
            "SELECT text FROM outbox WHERE topic='chat' AND kind='parent-reply' ORDER BY id")]

    def feed(self, session, kind, text=None, **fields):
        update = {'sessionUpdate': kind, **fields}
        if text is not None:
            update['content'] = {'type': 'text', 'text': text}
        raw = {'jsonrpc': '2.0', 'method': 'session/update',
               'params': {'sessionId': session.session_id, 'update': update}}
        event = session.stream.acp(session.protocol, raw)
        if event is not None:
            session._apply_event(event)

    async def held_turn(self, observer, **options):
        release = self.root / 'release'
        self.scenario(release=str(release), **options)
        session = await self.start_observed(observer)
        row = self.row()
        await self.send(session, row)
        await until(self.streams, 'the written prompt to open its stream')
        return session, row, release

    async def test_stream_opens_on_the_written_prompt_and_cumulative_chunks_grow_one_snapshot(self):
        observed = Observed()
        release = self.root / 'release'
        self.scenario(release=str(release))
        session = await self.start_observed(observed)
        self.assertEqual((observed.calls, self.streams()), ([], []))
        row = self.row('Hello')
        await self.send(session, row)
        turn = str(self.calls('session/prompt')[-1]['message']['id'])
        self.assertEqual(self.streams(), [(turn, [row['id']], row['id'] + 100, 'active')])
        self.assertEqual(observed.calls, [])
        release.touch()
        await until(session.idle)
        self.assertEqual([ref.host for ref, event in observed.calls], [session.host_id] * 2)
        self.assertEqual([(ref.turn, event) for ref, event in observed.calls],
                         [(turn, Answer('1', 'fresh ')), (turn, Answer('1', 'fresh answer'))])
        self.assertEqual(self.parent_replies(), ['fresh answer'])
        self.assertEqual(self.streams(), [(turn, [row['id']], row['id'] + 100, 'sealed')])

    async def test_a_tool_call_or_thought_starts_a_new_answer_segment_that_is_not_appended_to_the_old_one(self):
        observed = Observed()
        session, row, release = await self.held_turn(observed)
        self.feed(session, 'agent_message_chunk', 'Let me ')
        self.feed(session, 'agent_message_chunk', 'check.')
        self.feed(session, 'tool_call', toolCallId='call', title='lookup', status='pending')
        self.feed(session, 'agent_message_chunk', 'Found ')
        self.feed(session, 'agent_message_chunk', 'it.')
        self.feed(session, 'agent_thought_chunk', 'hmm')
        self.feed(session, 'agent_message_chunk', 'Done')
        self.feed(session, 'tool_call_update', toolCallId='call', status='completed')
        self.assertEqual(observed.events(), [
            Answer('1', 'Let me '), Answer('1', 'Let me check.'), Progress(Activity.TOOL),
            Answer('2', 'Found '), Answer('2', 'Found it.'), Progress(Activity.THINKING),
            Answer('3', 'Done'), Progress(Activity.TOOL)])
        release.touch()
        await until(session.idle)
        self.assertEqual(observed.events()[-2:], [Answer('4', 'fresh '), Answer('4', 'fresh answer')])
        self.assertEqual(self.parent_replies(), ['fresh answer'])

    async def test_thoughts_and_tool_calls_show_only_progress_never_their_text_or_title(self):
        observed = Observed()
        session, row, release = await self.held_turn(observed)
        self.feed(session, 'agent_thought_chunk', 'PRIVATE-THOUGHT')
        self.feed(session, 'agent_thought_chunk', 'MORE-PRIVATE-THOUGHT')
        self.feed(session, 'tool_call', toolCallId='call', title='PRIVATE-TOOL-TITLE', status='pending',
                  rawInput={'path': 'PRIVATE-INPUT'})
        self.feed(session, 'tool_call_update', toolCallId='call', status='completed', title='PRIVATE-UPDATE-TITLE',
                  rawOutput={'output': 'PRIVATE-OUTPUT'})
        self.assertEqual(observed.events(), [Progress(Activity.THINKING), Progress(Activity.TOOL)])
        self.assertNotIn('PRIVATE', repr(observed.calls))
        release.touch()
        await until(session.idle)
        self.assertNotIn('PRIVATE', repr(observed.calls))

    async def test_a_queued_steer_registers_nothing_until_its_own_prompt_is_written(self):
        observed = Observed()
        session, first, release = await self.held_turn(observed)
        first_turn = self.streams()[0][0]
        self.feed(session, 'tool_call', toolCallId='call', title='lookup', status='pending')
        second = self.row('second ask')
        await self.send(session, second)
        self.assertEqual([wire for wire, text in session.protocol.queued], [str(second['id'])])
        self.assertEqual(self.streams(), [(first_turn, [first['id']], first['id'] + 100, 'active')])
        self.assertEqual({ref.turn for ref, event in observed.calls}, {first_turn})
        release.touch()
        await until(lambda: len(self.streams()) == 2 and session.idle())
        (turn_one, members_one, _, sealed_one), (turn_two, members_two, reply_to, sealed_two) = self.streams()
        self.assertEqual((turn_one, members_one, sealed_one), (first_turn, [first['id']], 'sealed'))
        self.assertNotEqual(turn_two, first_turn)
        self.assertEqual((members_two, reply_to, sealed_two), ([second['id']], second['id'] + 100, 'sealed'))
        refs = [ref.turn for ref, event in observed.calls]
        self.assertEqual(refs, sorted(refs, key=[first_turn, turn_two].index))
        self.assertEqual(observed.events(turn_two), [Answer('1', 'fresh '), Answer('1', 'fresh answer')])

    async def test_replayed_history_after_a_reattach_reaches_no_observer_and_registers_nothing(self):
        release = self.root / 'release'
        self.scenario(release=str(release), tool_calls=[
            {'sessionUpdate': 'tool_call', 'toolCallId': 'call', 'title': 'lookup', 'status': 'pending'}])
        session = await self.start()
        row = self.row()
        await self.send(session, row)
        await until(lambda: self.calls('session/prompt'))
        await session.detach()
        self.parents.remove(session)
        observed = Observed()
        attached = await self.start_observed(observed)
        self.assertEqual(attached.host_id, session.host_id)
        self.assertEqual((observed.calls, self.streams()), ([], []))
        release.touch()
        await until(attached.idle)
        self.assertEqual((observed.calls, self.streams()), ([], []))
        self.assertEqual(self.parent_replies(), ['fresh answer'])

    async def test_an_observer_that_raises_turns_the_preview_off_and_leaves_the_reply_unchanged(self):
        observed = Observed(fail=True)
        session, row, release = await self.held_turn(observed, tool_calls=[
            {'sessionUpdate': 'tool_call', 'toolCallId': 'call', 'title': 'lookup', 'status': 'pending'}])
        self.feed(session, 'agent_thought_chunk', 'hmm')
        self.feed(session, 'tool_call', toolCallId='call', title='lookup', status='pending')
        self.assertEqual(len(observed.calls), 1)
        release.touch()
        await until(session.idle)
        self.assertEqual(len(observed.calls), 1)
        self.assertEqual(self.parent_replies(), ['fresh answer'])
        self.assertEqual(self.store.messages_pending(), [])
        self.assertEqual(self.streams()[0][3], 'sealed')
        self.assertIsNone(self.persisted(row)['turn_started'])

    async def test_the_reply_with_an_observer_equals_the_reply_without_one(self):
        replies = {}
        for name, observer in (('without', None), ('with', Observed())):
            with self.subTest(observer=name):
                earlier = len(self.parent_replies())
                self.scenario(chunks=['partial ', 'answer ', 'text'], tool_calls=[
                    {'sessionUpdate': 'tool_call', 'toolCallId': 'call', 'title': 'lookup', 'status': 'pending'}])
                session = await self.start_observed(observer)
                await self.send(session, self.row())
                await until(session.idle)
                replies[name] = self.parent_replies()[earlier:]
                await session.stop()
        self.assertEqual(replies['with'], replies['without'])
        self.assertEqual(replies['with'], ['partial answer text'])

    async def test_a_sealed_turn_sends_later_events_to_no_observer(self):
        observed = Observed()
        session, row, release = await self.held_turn(observed)
        release.touch()
        await until(session.idle)
        self.assertEqual(self.streams()[0][3], 'sealed')
        before = list(observed.calls)
        self.feed(session, 'agent_message_chunk', 'late text')
        self.feed(session, 'tool_call', toolCallId='call', title='late', status='pending')
        self.assertEqual(observed.calls, before)
        self.assertEqual(len(self.streams()), 1)


class OpenCodeStopTests(StopChecks, unittest.IsolatedAsyncioTestCase):
    asyncTearDown = OpenCodeParentTests.asyncTearDown
    scenario, calls, row, send = (OpenCodeParentTests.scenario, OpenCodeParentTests.calls, OpenCodeParentTests.row,
                                  OpenCodeParentTests.send)
    start_observed = OpenCodeParentTests.start_observed

    def setUp(self):
        OpenCodeParentTests.setUp(self)
        self.release = self.root / 'release'
        self.results = None
        read = HostClient.next_event

        async def next_event(client):
            event = await read(client)
            if self.results is not None and event is not None:
                parsed = json.loads(event)
                if 'error' in parsed or 'stopReason' in (parsed.get('result') or {}):
                    await self.results.wait()
            return event

        patched = patch.object(HostClient, 'next_event', next_event)
        patched.start()
        self.addCleanup(patched.stop)

    async def held(self, text='Hello', **options):
        self.scenario(release=str(self.release), **options)
        session = await self.start_observed(Observed())
        row = self.row(text)
        await self.send(session, row)
        await self.opened(row)
        return session, row

    async def assert_answers_next(self, session, row, answers=1):
        self.assertFalse(session.closed)
        self.assertIsNone(session.process.returncode)
        self.release.touch()
        await until(lambda: self.stream_of(row) is not None and session.idle(), 'the next prompt to finish')
        self.assertEqual(self.answers(), ['fresh answer'] * answers)
        self.assertEqual(self.stream_of(row)['decision'], 'sealed')
        self.assertTrue(parent_state.owner_replied(self.store, 'chat', self.owner_row(row)))

    async def test_a_stopped_text_turn_settles_once_and_the_queued_owner_message_gets_its_answer(self):
        session, first = await self.held('first ask')
        second = self.row('second ask')
        await self.send(session, second)
        self.assertIsNone(self.stream_of(second))
        found = await self.stop(session, first)
        self.assert_cancelled_once(session, found)
        self.assert_stopped(session, first)
        await self.assert_answers_next(session, second)
        self.assertEqual(len(self.cancels()), 1)
        self.assertEqual(len(self.stop_receipts()), 1)
        self.assertFalse(parent_state.owner_replied(self.store, 'chat', self.owner_row(first)))

    async def test_a_stopped_tool_turn_clears_its_reaction_and_the_next_owner_message_gets_its_answer(self):
        session, first = await self.held(tool_calls=[
            {'sessionUpdate': 'tool_call', 'toolCallId': 'call', 'title': 'torii_workers_spawn', 'status': 'pending'}])
        await until(lambda: self.owner_row(first)['reaction_desired'] == '👀', 'the tool reaction')
        found = await self.stop(session, first)
        self.assert_cancelled_once(session, found)
        self.assert_stopped(session, first)
        self.assertEqual(opencode_recovery.unanswered(self.store, session.key, [first['id']]), [])
        self.assertEqual(self.owner_row(first)['delivered'], 'received')
        second = self.row('next ask')
        await self.send(session, second)
        await self.assert_answers_next(session, second)

    async def test_a_prompt_that_ends_before_the_cancel_is_answered_and_its_successor_gets_no_cancel(self):
        session, first = await self.held('first ask')
        found = stream_stops.request(self.store, self.stream_of(first)['turn_id'], 'owner')
        self.assertIsNotNone(found)
        second = self.row('second ask')
        await self.send(session, second)
        self.release.touch()
        await until(lambda: self.stream_of(second) is not None and session.idle(), 'both prompts to finish')
        self.assertFalse(await settle(stream_stops.dispatch(session)))
        self.assertIsNone(stream_stops.request(self.store, found.turn_id, 'owner'))
        self.assertEqual(self.answers(), ['fresh answer', 'fresh answer'])
        self.assertEqual([self.stream_of(row)['decision'] for row in (first, second)], ['sealed', 'sealed'])
        self.assertEqual((self.cancels(), self.stop_receipts()), ([], []))
        self.assertTrue(parent_state.owner_replied(self.store, 'chat', self.owner_row(first)))

    async def test_a_stopping_turn_cut_at_the_output_limit_settles_stopped_without_a_max_tokens_notice(self):
        usage = {'inputTokens': 9, 'outputTokens': ACCOUNT['output']}
        for reason in ('end_turn', 'cancelled'):
            with self.subTest(reason=reason):
                self.store.db.execute('DELETE FROM outbox')
                self.store.db.commit()
                self.release.unlink(missing_ok=True)
                session, row = await self.held(finish='length', chunks=['a truncated ans'], usage=usage,
                                               stop_reason=reason, cancel_mode='ignore')
                found = await self.stop_after_release(session, row)
                self.assert_cancelled_once(session, found)
                self.assert_stopped(session, row)
                self.assertTrue(opencode_runtime.truncated(self.data, session.session_id, {
                    'output_tokens': ACCOUNT['output']}, ACCOUNT['output']))
                await session.stop()
                self.parents.remove(session)
                (self.binary.parent / 'calls.jsonl').unlink()

    async def stop_after_release(self, session, row):
        found = stream_stops.request(self.store, self.stream_of(row)['turn_id'], 'owner')
        self.assertTrue(await settle(stream_stops.dispatch(session)))
        self.release.touch()
        await until(lambda: self.stream_of(row)['decision'] == 'stopped', 'the stop to settle')
        await until(session.idle)
        return found

    async def test_a_stopping_turn_whose_prompt_fails_on_the_account_settles_stopped_and_is_not_recovered(self):
        self.results = asyncio.Event()
        self.scenario(http_error=429)
        session = await self.start_observed(Observed())
        row = self.row()
        await self.send(session, row)
        found = stream_stops.request(self.store, (await self.opened(row))['turn_id'], 'owner')
        self.assertTrue(await settle(stream_stops.dispatch(session)))
        self.results.set()
        await settle(session.wait_closed())
        self.assert_cancelled_once(session, found)
        self.assert_stopped(session, row, stream_stops.ENDED)
        self.assertEqual(self.store.get('opencode_account_blocks')['one']['reason'], 'rate_limited')
        self.assertFalse(self.store.get(session.key + '_opencode_recovery'))

    async def test_two_dispatches_of_one_stop_write_one_cancel(self):
        session, row = await self.held()
        found = stream_stops.request(self.store, self.stream_of(row)['turn_id'], 'owner')
        self.assertIsNone(stream_stops.request(self.store, found.turn_id, 'owner'))
        written = await settle(asyncio.gather(stream_stops.dispatch(session), stream_stops.dispatch(session)))
        self.assertEqual(sorted(written), [False, True])
        await until(lambda: self.stream_of(row)['decision'] == 'stopped', 'the stop to settle')
        self.assertFalse(await settle(stream_stops.dispatch(session)))
        self.assert_cancelled_once(session, found)
        self.assert_stopped(session, row)

    async def reattached(self, session):
        await session.detach()
        self.parents.remove(session)
        attached = await self.start_observed(Observed())
        self.assertEqual(attached.host_id, session.host_id)
        return attached

    async def test_a_restart_after_the_cancel_was_journaled_does_not_write_it_again(self):
        response = self.root / 'response.json'
        response.write_text('{}')
        session, row = await self.held(cancel_mode='ignore', response_file=str(response))
        found = stream_stops.request(self.store, self.stream_of(row)['turn_id'], 'owner')
        self.assertTrue(await settle(stream_stops.dispatch(session)))
        attached = await self.reattached(session)
        self.assertEqual(self.stream_of(row)['dispatch'], 'claimed')
        self.assertFalse(await settle(stream_stops.dispatch(attached)))
        self.assert_cancelled_once(attached, found)
        response.write_text(json.dumps({'stop_reason': 'cancelled'}))
        self.release.touch()
        await until(lambda: self.stream_of(row)['decision'] == 'stopped', 'the stop to settle')
        self.assert_stopped(attached, row)
        response.write_text(json.dumps({'stop_reason': 'end_turn'}))
        second = self.row('next ask')
        await self.send(attached, second)
        await self.assert_answers_next(attached, second)
        self.assert_cancelled_once(attached, found)

    async def test_a_restart_after_a_claim_whose_cancel_never_left_writes_it_once(self):
        session, row = await self.held()
        found = stream_stops.request(self.store, self.stream_of(row)['turn_id'], 'owner')
        self.assertTrue(stream_stops.claim(self.store, found))
        attached = await self.reattached(session)
        self.assertEqual(self.cancels(), [])
        self.assertTrue(await settle(stream_stops.dispatch(attached)))
        await until(lambda: self.stream_of(row)['decision'] == 'stopped', 'the stop to settle')
        self.assertFalse(await settle(stream_stops.dispatch(attached)))
        self.assert_cancelled_once(attached, found)
        self.assert_stopped(attached, row)


    async def test_a_reattach_after_the_stop_settled_keeps_the_session_without_a_second_receipt(self):
        session, row = await self.held()
        await self.stop(session, row)
        self.assert_stopped(session, row)
        attached = await self.reattached(session)
        self.assertIsNone(attached.protocol.failure)
        second = self.row('next ask')
        await self.send(attached, second)
        await self.assert_answers_next(attached, second)
        self.assertEqual(self.stop_receipts(), [(stream_stops.RECEIPT, None, None)])

    async def test_a_final_failure_recovers_only_the_message_the_owner_did_not_stop(self):
        session, first = await self.held()
        second = self.row('second')
        await self.send(session, second)
        self.assertIsNone(self.stream_of(second))
        stop = stream_stops.request(self.store, self.stream_of(first)['turn_id'], 'owner')
        rows = set(session._turn_rows)
        self.assertEqual(rows, {first['id'], second['id']})
        self.assertTrue(parent_replies.ended(self.store, session.host_id, stop.turn))
        opencode_recovery.failed(session, 'auth_failed', 'fixture', rows)
        self.assertEqual([tuple(link) for link in self.store.db.execute(
            'SELECT message,turn FROM parent_reply_owners ORDER BY message')], [(first['id'], stop.turn), (second['id'], 'recovery')])
        self.assertFalse(parent_state.owner_replied(self.store, 'chat', self.owner_row(first)))

    async def test_a_stopped_prompt_that_fails_on_the_account_with_a_waiting_neighbour_recovers_only_the_neighbour(self):
        self.results = asyncio.Event()
        self.scenario(http_error=401)
        session = await self.start_observed(Observed())
        first = self.row('first')
        await self.send(session, first)
        await self.opened(first)
        second = self.row('other')
        await self.send(session, second)
        self.assertIsNone(self.stream_of(second))
        stream_stops.request(self.store, self.stream_of(first)['turn_id'], 'owner')
        self.assertTrue(await settle(stream_stops.dispatch(session)))
        self.results.set()
        await settle(session.wait_closed())
        self.assertEqual(self.stream_of(first)['decision'], 'stopped')
        self.assertFalse(parent_state.owner_replied(self.store, 'chat', self.owner_row(first)))
        self.assertTrue(parent_state.owner_replied(self.store, 'chat', self.owner_row(second)))


class OpenCodeRestartReceiptTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.chat = OpenCodeParentTests()
        self.chat.addCleanup = self.addCleanup
        self.chat.setUp()
        self.service = Service(self.chat.store, FakeTelegram(), self.chat.runner, self.chat.cwd)

    async def asyncTearDown(self):
        await self.chat.asyncTearDown()

    async def start(self):
        session = await self.service.start_session('chat')
        self.assertIsNotNone(session)
        self.chat.parents.append(session)
        return session

    async def assert_busy_native_batch_boundaries(self, through_service):
        from collections import Counter
        from coordinator import opencode_recovery
        import re
        release = self.chat.root / 'batch-boundaries-release'
        self.chat.scenario(release=str(release))
        with self.chat.store.db:
            self.chat.store.put('owner', 1)
            self.chat.store.put('group', 1)
            self.chat.store.put('mode', 'group')
        session = await self.start()
        held = self.chat.row('held request')
        await self.service.feed_once()
        await asyncio.gather(*set(self.service.feed_tasks.values()))
        await until(lambda: session.busy and len(self.chat.calls('session/prompt')) == 1)
        workers = [self.chat.store.message_save('chat', 'worker_result', json.dumps(
                   {'worker': number + 1, 'task': number + 1, 'success': number not in (4, 12),
                    'text': 'result-%d' % number})) for number in range(30)]
        owner = self.chat.row('Answer this request.')
        urgent = [workers[number]['id'] for number in (4, 12)]
        expected = [owner['id']] + urgent + [row['id'] for row in workers if row['id'] not in urgent]
        try:
            if through_service:
                self.assertFalse(await self.service.feed_once())
                self.assertEqual(len(self.chat.store.messages_pending()), 31)
            else:
                by_id = {row['id']: row for row in workers + [owner]}
                for message_ids in (expected[:20], expected[20:]):
                    self.assertTrue(self.chat.store.message_batch_sending(message_ids))
                for message_ids in (expected[:20], expected[20:]):
                    prompts = [await self.service._prepare_message(by_id[message], session, batch=True)
                               for message in message_ids]
                    receipt = await session.send(message_uuid(message_ids[0]), '\n\n'.join(prompts),
                                                 row_id=message_ids[0])
                    self.assertEqual(receipt, 'received')
                    self.chat.store.messages_delivered(message_ids, 'written')
            self.assertEqual(len(self.chat.calls('session/prompt')), 1)
        finally:
            release.touch()
        await until(session.idle)
        if through_service:
            for pending in (11, 0):
                self.assertTrue(await self.service.feed_once())
                await asyncio.gather(*set(self.service.feed_tasks.values()))
                self.assertEqual(len(self.chat.store.messages_pending()), pending)
                await until(session.idle)
        self.assertEqual(self.chat.store.message_batch_rows(owner['id']), set(expected[:20]))
        self.assertEqual(self.chat.store.message_batch_rows(expected[20]), set(expected[20:]))
        calls = [row['message'] for row in self.chat.calls('session/prompt')]
        self.assertEqual(len(calls), 3)
        prompts = [row['params']['prompt'][0]['text'] for row in calls[1:]]
        batches = [[int(row) for row in re.findall(r'\bmessage=(\d+) kind=', text)] for text in prompts]
        self.assertEqual(batches, [expected[:20], expected[20:]])
        self.assertEqual(Counter(message for batch in batches for message in batch), Counter(expected))
        self.assertTrue(all(len(text) <= 8000 for text in prompts))
        self.assertEqual([row['params']['_meta']['toriiSteers'] for row in calls[1:]],
                         [[str(owner['id'])], [str(expected[20])]])
        reply = self.chat.store.db.execute('''SELECT r.turn,o.reply_to FROM parent_reply_owners p
            JOIN parent_reply_turns r ON r.host=p.host AND r.turn=p.turn
            JOIN outbox o ON o.id=r.outbox WHERE p.message=?''', (owner['id'],)).fetchall()
        self.assertEqual([tuple(row) for row in reply], [(str(calls[1]['id']), owner['id'] + 100)])
        self.assertEqual([tuple(row) for row in self.chat.store.db.execute(
            'SELECT checked,outbox IS NOT NULL FROM parent_reply_turns WHERE host=?', (session.host_id,))],
                         [(1, 1)] * 3)
        while await self.service.deliver_once():
            pass
        self.assertEqual(sum(row['reply_to'] == owner['id'] + 100 for row in self.service.telegram.sent), 1)
        self.assertEqual(opencode_runtime.parent_receipts(self.chat.data, session.session_id, expected), set(expected))
        opencode_recovery.confirm(session)
        self.assertEqual({tuple(row) for row in self.chat.store.db.execute(
            'SELECT delivered,receipt FROM messages')}, {('received', 'transcript')})
        self.assertEqual(self.chat.store.messages_pending(), [])
        self.assertIsNone(self.chat.persisted(held)['turn_started'])
        print('busy native OpenCode: capped prompts=20,11; owner answered next; 31 receipts once')

    async def test_busy_native_batches_keep_each_capped_input_in_its_own_prompt(self):
        await self.assert_busy_native_batch_boundaries(True)

    async def test_saved_batches_stay_separate_when_queued_directly_on_busy_parent(self):
        await self.assert_busy_native_batch_boundaries(False)

    async def test_native_flood_answers_owner_next_prompt_and_receipts_every_row_once(self):
        from coordinator import opencode_recovery
        import re
        release = self.chat.root / 'flood-release'
        self.chat.scenario(release=str(release))
        with self.chat.store.db:
            self.chat.store.put('owner', 1)
            self.chat.store.put('group', 1)
            self.chat.store.put('mode', 'group')
        session = await self.start()
        held = self.chat.row('held request')
        await self.service.feed_once()
        await asyncio.gather(*set(self.service.feed_tasks.values()))
        await until(lambda: session.busy and len(self.chat.calls('session/prompt')) == 1)
        workers = [self.chat.store.message_save('chat', 'worker_result' if number % 2 == 0 else 'event',
                   json.dumps({'worker': number + 1, 'task': number + 1, 'success': number not in (4, 12),
                               'text': 'result-%d' % number})) for number in range(30)]
        owner = self.chat.row('Answer this request.')
        urgent = [workers[number]['id'] for number in (4, 12)]
        expected = [owner['id']] + urgent + [row['id'] for row in workers if row['id'] not in urgent]
        try:
            self.assertFalse(await self.service.feed_once())
            self.assertEqual(len(self.chat.calls('session/prompt')), 1)
            self.assertEqual(len(self.chat.store.messages_pending()), 31)
        finally:
            release.touch()
        await until(session.idle)
        self.assertTrue(await self.service.feed_once())
        await asyncio.gather(*set(self.service.feed_tasks.values()))
        await until(lambda: session.idle() and len(self.chat.calls('session/prompt')) == 2)
        self.assertEqual(self.chat.store.message_batch_rows(owner['id']), set(expected[:20]))
        first = self.chat.calls('session/prompt')[1]['message']
        first_text = first['params']['prompt'][0]['text']
        self.assertEqual([int(row) for row in re.findall(r'\bmessage=(\d+) kind=', first_text)], expected[:20])
        self.assertEqual(first['params']['_meta']['toriiSteers'], [str(owner['id'])])
        reply = self.chat.store.db.execute('''SELECT r.turn,o.reply_to FROM parent_reply_owners p
            JOIN parent_reply_turns r ON r.host=p.host AND r.turn=p.turn
            JOIN outbox o ON o.id=r.outbox WHERE p.message=?''', (owner['id'],)).fetchone()
        self.assertEqual(tuple(reply), (str(first['id']), owner['id'] + 100))
        while await self.service.deliver_once():
            pass
        self.assertTrue(any(row['reply_to'] == owner['id'] + 100 for row in self.service.telegram.sent))
        state = self.chat.persisted(owner)
        self.assertEqual((state['reaction_desired'], state['turn_started'], state['turn_eyes']), (None, None, 0))
        self.assertEqual(len(self.chat.store.messages_pending()), 11)
        self.assertTrue(await self.service.feed_once())
        await asyncio.gather(*set(self.service.feed_tasks.values()))
        await until(lambda: session.idle() and len(self.chat.calls('session/prompt')) == 3)
        prompts = [row['message']['params']['prompt'][0]['text'] for row in self.chat.calls('session/prompt')[1:]]
        batches = [[int(row) for row in re.findall(r'\bmessage=(\d+) kind=', text)] for text in prompts]
        self.assertEqual(batches, [expected[:20], expected[20:]])
        self.assertEqual(sorted(row for batch in batches for row in batch), sorted(expected))
        self.assertTrue(all(len(text) <= 8000 for text in prompts))
        self.assertEqual(opencode_runtime.parent_receipts(self.chat.data, session.session_id, expected), set(expected))
        opencode_recovery.confirm(session)
        self.assertEqual({tuple(row) for row in self.chat.store.db.execute(
            'SELECT delivered,receipt FROM messages')}, {('received', 'transcript')})
        self.assertEqual(self.chat.store.messages_pending(), [])
        self.assertIsNone(self.chat.persisted(held)['turn_started'])
        for row in workers + [owner]:
            prompt = next(text for text in prompts if 'message=%d kind=' % row['id'] in text)
            self.assertIn(row['text'], prompt)
        print('native opencode flood: owner answered in next prompt; batches=20,11; 31 row bodies received once')

    async def completed_message(self):
        session = await self.start()
        row = self.chat.row('Owner request already answered')
        prompt = await self.service._prepare_message(row, session)
        self.assertEqual(await self.service._send_message(row, prompt, session), 'received')
        await until(session.idle)
        self.assertEqual((self.chat.persisted(row)['delivered'], self.chat.persisted(row)['receipt']),
                         ('received', 'written'))
        return session, row

    async def restart(self, session, reattach):
        if reattach:
            await session.detach()
        else:
            await session.stop()
        self.chat.parents.remove(session)
        self.chat.store.close()
        self.chat.store = Store(self.chat.root / 'state')
        self.addCleanup(self.chat.store.close)
        self.chat.runner = ProviderRunner(self.chat.store.directory)
        self.chat.store.messages_uncertain()
        self.service = Service(self.chat.store, FakeTelegram(), self.chat.runner, self.chat.cwd)

    def restart_prompt(self):
        row = self.chat.store.db.execute('SELECT text FROM messages WHERE id=?',
                                         (self.service.restart_messages['chat'],)).fetchone()
        return row['text']

    async def completed_message_after_restart(self, reattach):
        session, row = await self.completed_message()
        self.assertEqual(opencode_runtime.parent_receipts(self.chat.data, session.session_id, [row['id']]),
                         {row['id']})
        await self.restart(session, reattach)
        self.assertEqual((self.chat.persisted(row)['delivered'], self.chat.persisted(row)['receipt']),
                         ('uncertain', 'service_restarted'))
        resumed = await self.start()
        self.assertEqual(resumed.session_id, session.session_id)
        self.assertEqual(resumed.host_id == session.host_id, reattach)
        self.assertEqual(len(self.chat.calls('session/load')), 0 if reattach else 1)
        self.assertEqual(self.chat.persisted(row)['delivered'], 'received')
        self.assertEqual(self.chat.persisted(row)['receipt'], 'transcript')
        self.assertNotIn('Uncertain message', self.restart_prompt())
        self.assertNotIn(row['text'], self.restart_prompt())
        self.assertEqual(len(self.chat.calls('session/prompt')), 1)

    async def test_completed_message_is_confirmed_after_reattach(self):
        await self.completed_message_after_restart(True)

    async def test_completed_message_is_confirmed_after_relaunch(self):
        await self.completed_message_after_restart(False)

    async def unrecorded_message_after_restart(self, reattach):
        session, _ = await self.completed_message()
        missing = self.chat.row('Owner request never sent to OpenCode')
        self.chat.store.message_sending(missing['id'])
        self.chat.store.message_delivered(missing['id'], 'written')
        await self.restart(session, reattach)
        resumed = await self.start()
        self.assertEqual(resumed.host_id == session.host_id, reattach)
        self.assertEqual(self.chat.persisted(missing)['delivered'], 'uncertain')
        self.assertEqual(self.chat.persisted(missing)['receipt'], 'service_restarted')
        self.assertIn(missing['text'], self.restart_prompt())
        self.assertEqual(len(self.chat.calls('session/prompt')), 1)

    async def test_unrecorded_message_stays_uncertain_after_reattach(self):
        await self.unrecorded_message_after_restart(True)

    async def test_unrecorded_message_stays_uncertain_after_relaunch(self):
        await self.unrecorded_message_after_restart(False)

    async def test_message_left_uncertain_by_an_earlier_restart_heals(self):
        session, row = await self.completed_message()
        self.chat.store.messages_uncertain()
        self.assertEqual(self.chat.persisted(row)['receipt'], 'service_restarted')
        await self.restart(session, True)
        await self.start()
        self.assertEqual((self.chat.persisted(row)['delivered'], self.chat.persisted(row)['receipt']),
                         ('received', 'transcript'))
        self.assertNotIn(row['text'], self.restart_prompt())

    async def test_account_change_does_not_confirm_the_previous_sessions_messages(self):
        self.chat.scenario(unique_sessions=True)
        session, row = await self.completed_message()
        await self.restart(session, False)
        self.chat.store.put('opencode_active_account', 'two')
        changed = await self.start()
        self.assertTrue(changed.switched)
        self.assertNotEqual(changed.session_id, session.session_id)
        self.assertEqual(opencode_runtime.parent_receipts(self.chat.data, changed.session_id, [row['id']]), set())
        self.assertEqual(opencode_runtime.parent_receipts(self.chat.data, session.session_id, [row['id']]), {row['id']})
        self.assertEqual(self.chat.persisted(row)['delivered'], 'uncertain')
        self.assertEqual(self.chat.persisted(row)['receipt'], 'service_restarted')
        self.assertIn('This chat moved from OpenCode to OpenCode', self.restart_prompt())
        self.assertIn(row['text'], self.restart_prompt())

    async def test_reattach_after_an_account_change_keeps_an_unsent_row_the_new_session_lacks(self):
        self.chat.scenario(unique_sessions=True)
        session, row = await self.completed_message()
        await self.restart(session, False)
        self.chat.store.put('opencode_active_account', 'two')
        changed = await self.start()
        self.assertTrue(changed.switched)
        self.chat.store.requeue_messages([row['id']])
        self.assertTrue(self.chat.store.message_batch_sending([row['id']]))
        await self.restart(changed, True)
        resumed = await self.start()
        self.assertEqual((resumed.host_id, resumed.session_id), (changed.host_id, changed.session_id))
        self.assertEqual(self.chat.persisted(row)['delivered'], 'uncertain')
        self.assertIn(row['text'], self.restart_prompt())
