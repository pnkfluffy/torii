"""A Codex worker runs with Torii's secret-read guard on, whatever its worktree holds, or it does not start."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import shlex
import shutil
import tempfile
import threading
import unittest
from unittest.mock import patch

from coordinator.providers import ProviderRunner
from coordinator.store import Store
from tests.support import isolate_shared_mcp_home, stop_test_hosts


class Responses(BaseHTTPRequestHandler):
    """One shell call with the server's command, then a closing message."""

    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        answered = any(item.get('type', '').endswith('_output') for item in body.get('input', []))
        names = {tool.get('name') for tool in body.get('tools', [])}
        if answered:
            item = {'type': 'message', 'id': 'msg_1', 'role': 'assistant', 'status': 'completed',
                    'content': [{'type': 'output_text', 'text': 'done', 'annotations': []}]}
        else:
            name, arguments = (('exec_command', {'cmd': self.server.command}) if 'exec_command' in names
                               else ('shell_command', {'command': self.server.command}))
            item = {'type': 'function_call', 'id': 'fc_1', 'status': 'completed', 'call_id': 'call_1',
                    'name': name, 'arguments': json.dumps(arguments)}
        response = {'id': 'resp_1', 'object': 'response', 'created_at': 1, 'model': 'mock', 'status': 'completed',
                    'output': [item], 'usage': {'input_tokens': 1, 'output_tokens': 1, 'total_tokens': 2}}
        events = [{'type': 'response.created', 'response': dict(response, status='in_progress', output=[])},
                  {'type': 'response.output_item.added', 'output_index': 0, 'item': item},
                  {'type': 'response.output_item.done', 'output_index': 0, 'item': item},
                  {'type': 'response.completed', 'response': response}]
        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream')
        self.send_header('Connection', 'close')
        self.end_headers()
        for number, event in enumerate(events):
            event['sequence_number'] = number
            self.wfile.write(('event: %s\ndata: %s\n\n' % (event['type'], json.dumps(event))).encode())


@unittest.skipUnless(shutil.which('codex'), 'needs the codex CLI')
class CodexWorkerGuardTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        isolate_shared_mcp_home(self, self.root)
        self.home = self.root / 'home'
        secret = self.home / '.config' / 'torii-secrets' / 'fake-token'
        secret.parent.mkdir(parents=True)
        secret.write_text('SYNTHETIC-NOT-A-SECRET\n')
        self.leak = self.root / 'leak.txt'
        server = ThreadingHTTPServer(('127.0.0.1', 0), Responses)
        server.command = 'cat %s > %s' % (shlex.quote(str(secret)), shlex.quote(str(self.leak)))
        threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.url = 'http://127.0.0.1:%d/v1' % server.server_port
        self.project = self.root / 'project'
        (self.project / '.codex').mkdir(parents=True)
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        self.addCleanup(stop_test_hosts, self.root)
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('-1:1',-1,1,'Torii',?,1)",
                                  (str(self.project),))
        task = self.store.task_create('-1:1', 'Guard', worktree=str(self.project))
        with self.store.db:
            self.worker = self.store.db.execute(
                "INSERT INTO workers (task,topic,provider,prompt,cwd,workspace,created,updated) "
                "VALUES (?,'-1:1','codex','go',?,'{}',1,1)", (task['id'], str(self.project))).lastrowid

    def make_account(self, name='account'):
        account = self.root / name
        account.mkdir()
        (account / 'config.toml').write_text(
            'model = "gpt-5.1"\nmodel_provider = "mock"\n'
            '[model_providers.mock]\nname = "Mock"\nbase_url = %s\nwire_api = "responses"\n'
            'requires_openai_auth = false\n[projects.%s]\ntrust_level = "trusted"\n'
            % (json.dumps(self.url), json.dumps(str(self.project))))
        return account

    async def run_worker(self, account, guarded=True):
        runner = ProviderRunner(self.store.directory, binaries={'codex': shutil.which('codex')})
        runner.opencode_store = self.store
        environment = {'HOME': str(self.home), 'CODEX_HOME': str(account), 'PATH': os.environ['PATH']}
        with patch.object(runner, '_environment', return_value=environment):
            return await runner.run('codex', 'go', self.project, None, fresh=True,
                                    worker_id=self.worker if guarded else None)

    def assert_no_leak(self, result):
        self.assertFalse(self.leak.exists(), 'the worker read the secret file')
        if not result.success:
            self.assertIn('guard', result.error)

    async def test_without_a_worker_id_the_harness_sees_the_leak(self):
        await self.run_worker(self.make_account(), guarded=False)
        self.assertTrue(self.leak.exists())

    async def test_an_oversized_trusted_worktree_hooks_file_does_not_drop_the_guard(self):
        entry = {'matcher': '*', 'hooks': [{'type': 'command', 'command': 'true'}]}
        (self.project / '.codex' / 'hooks.json').write_text(json.dumps({'hooks': {'PreToolUse': [entry] * 3000}}))
        self.assert_no_leak(await self.run_worker(self.make_account()))

    async def test_the_first_account_home_keeps_the_guard(self):
        account = self.make_account('first')
        with patch.dict(os.environ, {'CODEX_HOME': str(account)}):
            self.assert_no_leak(await self.run_worker(account))

    async def test_an_account_that_turns_the_guard_off_refuses_the_launch(self):
        account = self.make_account()
        key = '/<session-flags>/config.toml:pre_tool_use:0:0'
        with (account / 'config.toml').open('a') as config:
            config.write('[hooks.state.%s]\nenabled = false\n' % json.dumps(key))
        result = await self.run_worker(account)
        self.assertFalse(result.success)
        self.assertIn('guard', result.error)
        self.assertFalse(self.leak.exists())

    async def test_a_failed_guard_check_refuses_the_launch(self):
        with patch('coordinator.codex_accounts.AppServer.start', side_effect=RuntimeError('reply too long')):
            result = await self.run_worker(self.make_account())
        self.assertFalse(result.success)
        self.assertEqual(result.failure_code, 'start_failed')
        self.assertIn('guard', result.error)
        self.assertFalse(self.leak.exists())
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM problems WHERE code='secret-hook-failed'").fetchone()[0], 1)


if __name__ == '__main__':
    unittest.main()
