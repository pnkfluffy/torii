import asyncio
import json
import re
from io import StringIO
import os
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_api, extension, log, mcp
from coordinator.store import Store
from coordinator.mcp import tools_list
from tests.mcp_authority_support import grant
from tests.support import SETTLE


class CopiedMcpServer:
    def __init__(self, directory):
        self.root = directory / 'project'
        shutil.copytree(Path(__file__).resolve().parents[1] / 'coordinator', self.root / 'coordinator',
                        ignore=shutil.ignore_patterns('__pycache__'))
        (self.root / 'scripts').mkdir()
        shutil.copy2(Path(__file__).resolve().parents[1] / 'scripts' / 'update-watchdog.py',
                     self.root / 'scripts' / 'update-watchdog.py')
        self.store = Store(directory / 'state')
        self.process = None
        self.sequence = 0
        self.pending = b''

    def start(self):
        self.process = subprocess.Popen(
            [sys.executable, '-m', 'coordinator', '--state-dir', str(self.store.directory), 'mcp'],
            cwd=self.root, env=dict(os.environ, PYTHONPATH=str(self.root), **grant(self.store)),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            start_new_session=True)

    def request(self, method, params=None):
        self.sequence += 1
        request = {'jsonrpc': '2.0', 'id': self.sequence, 'method': method}
        if params is not None:
            request['params'] = params
        self.process.stdin.write(json.dumps(request) + '\n')
        self.process.stdin.flush()
        deadline = time.monotonic() + 30
        while b'\n' not in self.pending:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self.process.stdout], [], [], remaining)[0]:
                raise AssertionError('MCP reply timed out after 30 seconds')
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise AssertionError('MCP server closed stdout before replying')
            self.pending += chunk
        line, self.pending = self.pending.split(b'\n', 1)
        response = json.loads(line)
        if response['id'] != self.sequence:
            raise AssertionError('MCP reply id does not match the request')
        return response

    def probe(self):
        return self.request('tools/call', {'name': 'tasks_get', 'arguments': {'task': 999999}})

    def edit(self):
        path = self.root / 'coordinator' / 'control_api.py'
        path.write_text(path.read_text().replace('Unknown job.', 'Unknown job (current code).'))

    def record_service(self, stamp):
        with self.store.db:
            self.store.put('service_run', {'state': 'running', 'started': 1.0, 'code': stamp})

    def close(self):
        self.store.close()
        if self.process is None:
            return
        self.process.stdin.close()
        try:
            self.process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            pass
        finally:
            try:
                os.killpg(self.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.process.wait(timeout=30)
            self.process.stdout.close()
            self.process.stderr.close()


def retained_tool_arguments(folder):
    arguments = {
        'open_list': {},
        'open_dismiss': {'item': 999999, 'why': 'Not needed'},
        'keep_save': {'path': str(folder / 'missing'), 'reason': 'Proof', 'task': 1},
        'keep_drop': {'id': 'missing'},
        'telegram_send': {'topic': '1:2', 'text': 'Report', 'task': 1, 'image': str(folder / 'image.png')},
        'events_post': {'topic': '1:2', 'text': 'Report'},
        'events_notes': {'enabled': False},
        'delegation_acks': {'enabled': False},
        'tasks_create': {'title': 'Build', 'secrets': 'SAMPLE_KEY'},
        'tasks_update': {'task': 999999, 'notes': 'Updated'},
        'tasks_link': {'task': 1, 'kind': 'related', 'to': 2},
        'tasks_note': {'task': 1, 'text': 'Fixture note'},
        'tasks_get': {'task': 1},
        'tasks_list': {'topic': '1:2'},
        'tasks_wait': {'topic': '1:2', 'kind': 'owner', 'ask': 'Choose the next step', 'key': 'owner:retained'},
        'pending_list': {'owner': True},
        'pending_fire': {'wait': 2, 'message': 1},
        'pending_cancel': {'wait': 2, 'reason': 'No longer needed'},
        'tasks_stale': {'hours': 1000000},
        'decisions_search': {'query': 'hour'},
        'worktree_create': {'task': 2},
        'workers_spawn': {'task': 1, 'kind': 'general', 'prompt': 'Build'},
        'workers_steer': {'worker': 1, 'prompt': 'Continue'},
        'workers_stop': {'worker': 2},
        'workers_goal': {'worker': 2, 'condition': 'Finish'},
        'workers_list': {'task': 1},
        'workers_get': {'worker': 1},
        'service_restart': {'reason': 'Test restart request'},
        'secret_ask': {'topic': '1:2', 'name': 'SAMPLE_KEY', 'reason': 'Build', 'consumer': 'test'},
        'secret_list': {},
        'secret_rotate': {'name': 'SAMPLE_KEY'},
        'secret_revoke': {'name': 'SAMPLE_KEY'},
        'account_use': {'alias': 'codex-test'},
        'accounts_claude_auto': {},
        'account_redeem': {},
        'settings_show': {'topic': '1:2'},
        'topics_list': {},
        'topic_show': {'topic': '1:2'},
        'topic_create': {'name': 'Research', 'message': 1},
        'model_parent': {'topic': '1:2', 'message': 1},
        'policy_chat': {'topic': '1:2', 'message': 1, 'text': 'Use Sol.'},
        'topic_close': {'topic': '1:2', 'message': 1},
        'accounts_list': {},
        'account_current': {},
        'account_show': {'alias': 'test'},
        'policy_show': {},
        'projects_list': {},
        'loadout_show': {},
        'loadout_swap': {'key': 'workers.codex.effort', 'value': 'low', 'until': '1d', 'reason': 'Test', 'message': 1},
        'loadout_unswap': {'id': 1},
        'problems_list': {},
        'problems_summary': {'since': '2026-01-01T00:00:00Z'},
    }
    if extension.available('trash_move'):
        arguments['trash_move'] = {'path': str(folder / 'missing')}
    return arguments


def seed_retained_tools(server, folder):
    folder.mkdir(exist_ok=True)
    (folder / 'image.png').write_bytes(b'image')
    store = server.store
    with store.db:
        store.put('owner', 1)
        store.put('group', 1)
        store.put('bot_username', 'fixture_bot')
        store.put('projects_root', str(folder))
        store.put('accounts', {'test': {'config_dir': None, 'enabled': True}})
        store.put('codex_accounts', {'codex-test': {'config_dir': None, 'enabled': False}})
        store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test',?,1)",
                         (str(folder),))
        store.db.execute("INSERT INTO messages(id,topic,kind,telegram_message,text,created,updated) "
                         "VALUES (1,'1:2','owner',10,'Build',1,1)")
        for task, worktree in ((1, folder), (2, folder / 'missing')):
            store.db.execute('INSERT INTO tasks(id,topic,number,title,worktree,origin,created,updated) '
                             "VALUES (?,'1:2',?,'Build',?,1,1,1)", (task, task, str(worktree)))
            store.db.execute('UPDATE tasks SET uid=? WHERE id=?', ('%08x' % task, task))
        store.db.execute("INSERT INTO task_stamps(task,stage,created) VALUES (1,'ready',1)")
        for worker, status, fresh in ((1, 'done', 0), (2, 'running', 1)):
            store.db.execute('INSERT INTO workers(id,task,topic,provider,prompt,session,status,fresh,'
                             'account_alias,created,updated) '
                             "VALUES (?,1,'1:2','codex','Build','fixture-session',?,?,'test',1,1)",
                             (worker, status, fresh))
        store.db.execute('INSERT INTO envelopes(name,reason,consumer,topic,state,created,expires,updated) '
                         "VALUES ('SAMPLE_KEY','Build','test','1:2','cancelled',1,2,1)")
        store.db.execute('INSERT INTO envelopes(name,reason,consumer,topic,state,created,expires,updated) '
                         "VALUES ('CLAUDE_SIGNIN_CODE','Sign in','test','1:2','open',1,2,1)")
        store.db.execute("INSERT INTO outbox(id,topic,kind,text) VALUES (1,'1:2','wait-ask','Choose the next step')")
        store.db.execute('''INSERT INTO waits(id,kind,key,topic,ask,detail,ask_outbox,state,created,updated)
            VALUES (1,'owner','owner:retained','1:2','Choose the next step','{"buttons":[]}',1,'armed',1,1)''')
        store.db.execute('''INSERT INTO waits(id,kind,key,topic,ask,detail,state,outcome,fired_by,created,updated)
            VALUES (2,'owner','owner:retained-fired','1:2','Earlier decision','{"buttons":[]}',
                'fired','answered','1',1,1)''')
    server.record_service(log.code_stamp(server.root))


class McpRetainedCodeTests(unittest.TestCase):
    def test_keep_save_copies_file_after_source_swap(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        server = CopiedMcpServer(root)
        self.addCleanup(server.close)
        folder = root / 'data'
        seed_retained_tools(server, folder)
        server.start()
        self.assertIn('result', server.request('initialize'))
        for path in (server.root / 'coordinator').glob('*.py'):
            path.write_text("raise ImportError('source replaced during deploy')\n")
        for cache in (server.root / 'coordinator').rglob('__pycache__'):
            shutil.rmtree(cache)
        reply = server.request('tools/call', {'name': 'keep_save', 'arguments': {
            'path': str(folder / 'image.png'), 'reason': 'Proof', 'task': 1}})
        self.assertIn('result', reply)
        self.assertFalse(reply['result']['isError'], reply)
        text = reply['result']['content'][0]['text'].rsplit('\n', 1)[0]
        self.assertTrue(text.startswith('Saved dir:'), text)
        self.assertEqual(Path(text[len('Saved dir:'):]).read_bytes(), b'image')

    def test_first_tool_calls_keep_startup_code_after_source_swap(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            arguments = retained_tool_arguments(root / 'data')
            self.assertEqual(set(arguments), {tool['name'] for tool in tools_list()})
            for name, params in arguments.items():
                with self.subTest(tool=name):
                    servers = []
                    try:
                        for side in ('original', 'swapped'):
                            server = CopiedMcpServer(root / name / side)
                            servers.append(server)
                            seed_retained_tools(server, root / 'data')
                            server.start()
                            self.assertIn('result', server.request('initialize'))
                            listed = server.request('tools/list')['result']['tools']
                            self.assertEqual(set(arguments), {tool['name'] for tool in listed})
                        before, swapped = servers
                        startup = log.code_stamp(swapped.root)
                        for path in (swapped.root / 'coordinator').glob('*.py'):
                            path.write_text("raise ImportError('source replaced during deploy')\n")
                        for cache in (swapped.root / 'coordinator').rglob('__pycache__'):
                            shutil.rmtree(cache)
                        self.assertNotEqual(log.code_stamp(swapped.root), startup)
                        self.assertEqual(swapped.store.get('service_run')['code'], startup)
                        request = {'name': name, 'arguments': params}
                        expected = before.request('tools/call', request)
                        actual = swapped.request('tools/call', request)
                        self.assertIn('result', expected)
                        if name in ('tasks_wait', 'pending_list', 'pending_fire', 'pending_cancel'):
                            self.assertFalse(expected['result'].get('isError', False), expected)
                            data = json.loads(expected['result']['content'][0]['text'].rsplit('\n', 1)[1])
                            if name == 'pending_list':
                                self.assertEqual([item['id'] for item in data['waits']], [1])
                            else:
                                self.assertEqual(data['id'], 1 if name == 'tasks_wait' else 2)
                        if name in ('tasks_get', 'workers_spawn'):
                            for response, server in ((expected, before), (actual, swapped)):
                                content = response['result']['content'][0]
                                text, payload = content['text'].rsplit('\n', 1)
                                data = json.loads(payload)
                                self.assertEqual(data['results'], str(server.store.directory / 'results/task-1'))
                                data['results'] = '<results>'
                                if 'scratch' in data:
                                    self.assertEqual(data['scratch'], str(server.store.directory / 'scratch/task-1'))
                                    data['scratch'] = '<scratch>'
                                content['text'] = text + '\n' + json.dumps(data, separators=(',', ':'))
                        if name == 'tasks_note':
                            for response in (expected, actual):
                                content = response['result']['content'][0]
                                text, payload = content['text'].rsplit('\n', 1)
                                data = json.loads(payload)
                                data['at'] = '<time>'
                                content['text'] = text + '\n' + json.dumps(data, separators=(',', ':'))
                        if name == 'policy_show':
                            for response, server in ((expected, before), (actual, swapped)):
                                content = response['result']['content'][0]
                                content['text'] = re.sub(r'^Torii\.md: \d+ bytes', 'Torii.md: <bytes>', content['text'].replace(
                                    str(server.root), '<root>').replace(str(server.store.directory), '<state>').replace(
                                    '/swapped/', '/<side>/').replace('/original/', '/<side>/'), flags=re.M)
                        self.assertEqual(actual, expected)
                        self.assertIsNone(swapped.process.poll())
                        self.assertIn('result', swapped.request('initialize'))
                    finally:
                        for server in reversed(servers):
                            server.close()


class McpFreshCodeTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.server = CopiedMcpServer(Path(directory.name))
        self.addCleanup(self.server.close)
        self.server.start()
        self.assertIn('result', self.server.request('initialize'))

    def assert_probe(self, text):
        reply = self.server.probe()
        self.assertTrue(reply['result']['isError'])
        self.assertEqual(reply['result']['content'][0]['text'], text + '\nnull')

    def test_a_fresh_code_matches_the_running_service(self):
        self.assert_probe('Unknown job.')
        self.server.edit()
        self.server.record_service(log.code_stamp(self.server.root))
        self.assert_probe('Unknown job (current code).')

    def test_running_server_rechecks_authority_before_a_write(self):
        store = self.server.store
        task = store.task_create('1:2', 'Review')['id']
        call = {'name': 'tasks_update', 'arguments': {'task': task, 'note': 'before retirement'}}
        reply = self.server.request('tools/call', call)
        self.assertFalse(reply['result']['isError'], reply)
        with store.db:
            store.put('coordinator_host', None)
        call['arguments']['note'] = 'after retirement'
        with self.assertRaisesRegex(AssertionError, 'closed stdout'):
            self.server.request('tools/call', call)
        self.assertNotEqual(self.server.process.wait(timeout=SETTLE), 0)
        rows = store.db.execute('SELECT by,text FROM task_journal WHERE task=?', (task,))
        self.assertEqual([tuple(row) for row in rows], [('coordinator:1:2', 'before retirement')])

    def test_topic_handler_stays_on_startup_code_until_service_matches(self):
        (self.server.root / 'coordinator' / 'topics.py').write_text('def broken(:\n')
        reply = self.server.request('tools/call', {'name': 'topic_create',
                                                 'arguments': {'name': 'Research', 'message': 1}})
        self.assertIn('result', reply, reply)
        self.assertTrue(reply['result']['isError'])
        self.assertIn('must identify an owner message', reply['result']['content'][0]['text'])

    def test_c_pulled_code_waits_for_the_service_record(self):
        earlier = log.code_stamp(self.server.root)
        self.server.edit()
        self.server.record_service(earlier)
        self.assert_probe('Unknown job.')
        with self.server.store.db:
            self.server.store.put('service_run', {'state': 'exited', 'cause': 'signal', 'ended': 1.0})
        self.assert_probe('Unknown job.')
        with self.server.store.db:
            self.server.store.put('service_run', None)
        self.assert_probe('Unknown job.')

    def test_e_broken_current_code_returns_an_error_and_keeps_serving(self):
        startup_stamp = log.code_stamp(self.server.root)
        (self.server.root / 'coordinator' / 'control_api.py').write_text('def broken(:\n')
        self.server.record_service(log.code_stamp(self.server.root))
        reply = self.server.probe()
        self.assertEqual(reply['error']['code'], -32603)
        self.assertTrue(reply['error']['message'].startswith('Tool call failed in the current Torii code:'))
        self.assertIn('SyntaxError', reply['error']['message'])
        self.assertIn('result', self.server.request('tools/list'))
        self.server.record_service(startup_stamp)
        self.assert_probe('Unknown job.')
        self.assertIsNone(self.server.process.poll())


class McpTests(unittest.TestCase):
    def test_ready_file_written_only_when_asked(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'state')
            self.addCleanup(store.close)
            ready = Path(directory) / 'mcp-ready-test'
            responses = StringIO()
            original = mcp.dispatch
            observations = []
            def dispatch(store, request):
                observations.append((request['method'], ready.exists()))
                if request.get('params', {}).get('fail'):
                    raise ValueError('tools/list failed')
                return original(store, request)
            def requests():
                for request_id, (method, fail) in enumerate((('initialize', False), ('tools/list', True),
                                                            ('tools/list', False), ('tools/list', False),
                                                            ('tools/call', False)), 1):
                    yield json.dumps({'jsonrpc': '2.0', 'id': request_id, 'method': method, 'params': {'fail': fail}}) + '\n'
                    response = json.loads(responses.getvalue().splitlines()[-1])
                    self.assertEqual(response['id'], request_id)
                    self.assertEqual(ready.exists(), request_id >= 3)
                    if request_id == 3:
                        self.assertEqual((ready.read_text(), ready.stat().st_mode & 0o777), ('{}', 0o600))
                        ready.write_text('written once')
            with patch.dict(os.environ, {'TORII_MCP_READY': str(ready)}), patch.object(mcp, 'dispatch', dispatch):
                mcp.serve(store, None, requests(), responses)
            self.assertEqual(ready.read_text(), 'written once')
            self.assertEqual(observations, [('initialize', False), ('tools/list', False), ('tools/list', False),
                                            ('tools/list', True), ('tools/call', True)])
            second = Path(directory) / 'without-variable'
            with patch.dict(os.environ, {}, clear=True):
                mcp.serve(store, None, StringIO(json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'tools/list'}) + '\n'),
                          StringIO())
            self.assertFalse(second.exists())
            ready.rename(second)
            with patch.dict(os.environ, {'TORII_MCP_READY': str(ready)}):
                mcp.serve(store, None, StringIO(json.dumps({'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call'}) + '\n'),
                          StringIO())
            self.assertFalse(ready.exists())

    def test_stdio_server_closes_a_job_without_workspace_commands(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'state')
            self.addCleanup(store.close)
            with store.db:
                store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('1:2',1,2,'Proofs',?)",
                                 (directory,))
            task = store.task_create('1:2', 'Finish this', finish='merged', worktree=directory)
            request = {'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call', 'params': {
                'name': 'tasks_update', 'arguments': {'task': task['id'], 'status': 'done', 'delivered': 'Closed in test.', 'decisions': [], 'open': [],
                    'pr': 'https://github.com/example/project/pull/12'}}}
            target = StringIO()
            with patch.object(control_api, 'call', wraps=control_api.call) as caller, \
                    patch('coordinator.workspaces._command') as command:
                mcp.serve(store, None, StringIO(json.dumps(request) + '\n'), target)
            response = json.loads(target.getvalue())
            self.assertFalse(response['result']['isError'], response)
            self.assertEqual(store.task_get(task['id'])['status'], 'done')
            caller.assert_called_once()
            command.assert_not_called()

    def test_stdio_server_preserves_worktree_lookup(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'state')
            self.addCleanup(store.close)
            with store.db:
                store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('1:2',1,2,'Work',?)",
                                 (directory,))
            task = store.task_create('1:2', 'Existing worktree', worktree=directory)
            request = {'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call', 'params': {
                'name': 'worktree_create', 'arguments': {'task': task['id']}}}
            target = StringIO()
            workspace = {'cwd': directory, 'branch': 'torii/task-1', 'isolated': True,
                         'base_ref': 'HEAD', 'base_commit': 'abc', 'fetched': False}
            with patch('coordinator.workspaces.prepare_task_workspace', new=AsyncMock(return_value=workspace)) as create:
                mcp.serve(store, None, StringIO(json.dumps(request) + '\n'), target)
            response = json.loads(target.getvalue())
            self.assertFalse(response['result']['isError'], response)
            text, data = response['result']['content'][0]['text'].rsplit('\n', 1)
            data = json.loads(data)
            self.assertEqual(text, directory)
            self.assertEqual(data['base_commit'], 'abc')
            self.assertEqual(create.await_args.kwargs['saved_cwd'], directory)

    def test_d7_chat_policy_tool_schema_description_and_loading(self):
        listed = {tool['name']: tool for tool in tools_list()}
        tool = listed['policy_chat']
        self.assertEqual(tool['description'],
            'Append a chat rule with append and owner message=N. The next message loads it.')
        self.assertEqual(tool['inputSchema']['required'], ['message', 'topic'])
        self.assertNotIn('_meta', tool)
        self.assertIn('topic', listed['policy_show']['inputSchema']['properties'])
        self.assertNotIn('topic', listed['policy_show']['inputSchema']['required'])
        self.assertEqual(mcp.ALWAYS_LOADED_TOOLS, {'telegram_send', 'tasks_create', 'tasks_update', 'tasks_get',
            'tasks_wait', 'workers_spawn', 'workers_list', 'workers_steer', 'workers_get', 'worktree_create', 'accounts_list'})

    def test_request_exceptions_return_errors_and_keep_serving(self):
        for error_type in (ImportError, RuntimeError, OSError, SystemExit, KeyboardInterrupt):
            with self.subTest(error=error_type.__name__), tempfile.TemporaryDirectory() as root:
                store = Store(Path(root))
                try:
                    requests = [
                        {'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call',
                         'params': {'name': 'workers_steer', 'arguments': {'worker': 1, 'prompt': 'Continue'}}},
                        {'jsonrpc': '2.0', 'id': 2, 'method': 'initialize'},
                    ]
                    target = StringIO()
                    with patch('coordinator.control_api._service_call', side_effect=error_type('handler failed')):
                        mcp.serve(store, log.code_stamp(Path(mcp.__file__).resolve().parents[1]),
                                  StringIO(''.join(json.dumps(row) + '\n' for row in requests)), target)
                    replies = [json.loads(line) for line in target.getvalue().splitlines()]
                    self.assertEqual(replies[0], {'jsonrpc': '2.0', 'id': 1, 'error': {
                        'code': -32602, 'message': 'handler failed'}})
                    self.assertEqual(replies[1]['id'], 2)
                    self.assertEqual(replies[1]['result']['serverInfo']['name'], 'torii')
                finally:
                    store.close()

    def test_c5_hot_reload_child_preserves_negative_topic_scope(self):
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            self.addCleanup(store.close)
            with store.db:
                store.put('group', -10042)
                store.put('mode', 'group')
                store.put('owner', 42)
                for thread in (2, 3):
                    store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                     ('-10042:' + str(thread), -10042, thread, 'Parent', root))
            message = store.message_save('-10042:2', 'owner', 'Create a research chat')['id']
            request = json.dumps({'jsonrpc': '2.0', 'id': 7, 'method': 'tools/call', 'params': {
                'name': 'topic_create', 'arguments': {'name': 'Research', 'message': message}}}) + '\n'
            project = Path(__file__).resolve().parents[1]
            with patch.dict(os.environ, grant(store, 'coordinator:-10042:2')):
                response = mcp.current_code_response(store, project, request, 7, topic='-10042:2')
            self.assertIn('result', response, response)
            self.assertFalse(response['result']['isError'], response)
            queued = store.db.execute('SELECT params FROM service_requests WHERE op=?', ('topic.create',)).fetchone()
            self.assertEqual(json.loads(queued['params'])['_topic'], '-10042:2')
            with patch.dict(os.environ, grant(store, 'coordinator:-10042:3')):
                response = mcp.current_code_response(store, project, request, 7, topic='-10042:3')
            self.assertTrue(response['result']['isError'], response)
            self.assertIn('another channel', response['result']['content'][0]['text'])

    def test_j_serve_uses_the_stamp_from_process_start(self):
        request = {'jsonrpc': '2.0', 'id': 7, 'method': 'tools/call',
                   'params': {'name': 'tasks_get', 'arguments': {'task': 999999}}}
        line = json.dumps(request) + '\n'
        response = {'jsonrpc': '2.0', 'id': 7, 'result': {'current': True}}
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            self.addCleanup(store.close)
            with store.db:
                store.put('service_run', {'code': 'new'})
            target = StringIO()
            with patch('coordinator.mcp.code_stamp', return_value='new'), \
                    patch('coordinator.mcp.current_code_response', return_value=response) as child:
                mcp.serve(store, code='start', source=StringIO(line), target=target)
            child.assert_called_once_with(store, Path(mcp.__file__).resolve().parents[1], line, 7)
            self.assertEqual(json.loads(target.getvalue()), response)

    def test_k_current_child_dispatches_without_forking_again(self):
        request = {'jsonrpc': '2.0', 'id': 7, 'method': 'tools/call',
                   'params': {'name': 'tasks_get', 'arguments': {'task': 999999}}}
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            self.addCleanup(store.close)
            with store.db:
                store.put('service_run', {'code': 'new'})
            target = StringIO()
            with patch('coordinator.mcp.code_stamp', return_value='new'), \
                    patch('coordinator.mcp.current_code_response', side_effect=self.fail) as child:
                mcp.serve(store, code='new', source=StringIO(json.dumps(request) + '\n'), target=target)
            child.assert_not_called()
            self.assertEqual(json.loads(target.getvalue()), {'jsonrpc': '2.0', 'id': 7, 'result': {
                'content': [{'type': 'text', 'text': 'Unknown job.\nnull'}], 'isError': True}})

    def test_forwarded_trash_call_has_a_timeout(self):
        request = {'jsonrpc': '2.0', 'id': 7, 'method': 'tools/call',
                   'params': {'name': 'trash_move', 'arguments': {'path': '/fixture'}}}
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            self.addCleanup(store.close)
            store.put('service_run', {'code': 'new'})
            target = StringIO()
            with patch('coordinator.mcp.code_stamp', return_value='new'), \
                    patch('coordinator.mcp.subprocess.run', side_effect=subprocess.TimeoutExpired('mcp', 120)) as run:
                mcp.serve(store, 'start', StringIO(json.dumps(request) + '\n'), target)
            self.assertEqual(run.call_args.kwargs['timeout'], 120)
            self.assertEqual(json.loads(target.getvalue())['error']['code'], -32603)

    def test_l_child_reply_requires_the_request_id_and_keeps_serving(self):
        following = '{"jsonrpc":"2.0","id":8,"method":"tools/list"}\n'
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            self.addCleanup(store.close)
            with store.db:
                store.put('service_run', {'code': 'new'})
            for request_id, stdout in ((7, '{}'), (7, '{"jsonrpc":"2.0","id":99,"result":{}}'),
                                       (None, '{}')):
                with self.subTest(request_id=request_id, stdout=stdout):
                    line = json.dumps({'jsonrpc': '2.0', 'id': request_id, 'method': 'tools/call'}) + '\n'
                    done = subprocess.CompletedProcess([], 0, stdout, '')
                    expected = {'jsonrpc': '2.0', 'id': request_id, 'error': {'code': -32603,
                                'message': 'Tool call failed in the current Torii code: exit code 0: '}}
                    with patch('coordinator.mcp.subprocess.run', return_value=done):
                        self.assertEqual(mcp.current_code_response(store, Path(root), line, request_id), expected)
                        target = StringIO()
                        with patch('coordinator.mcp.code_stamp', return_value='new'):
                            mcp.serve(store, code='start', source=StringIO(line + following), target=target)
                    replies = [json.loads(row) for row in target.getvalue().splitlines()]
                    self.assertEqual(replies[0], expected)
                    self.assertEqual(replies[1]['id'], 8)
                    self.assertIn('tools', replies[1]['result'])

    def test_child_failures_return_internal_errors(self):
        request = '{"jsonrpc":"2.0","id":7,"method":"tools/call"}\n'
        cases = ((0, '', ''), (0, '{broken', ''), (0, '[]', ''),
                 (0, '{}\n{}', ''), (9, '{}', '\nfirst\n' + 'last' * 60 + '\n\n'))
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root) / 'state')
            self.addCleanup(store.close)
            for code, stdout, stderr in cases:
                with self.subTest(code=code, stdout=stdout, stderr=stderr):
                    done = subprocess.CompletedProcess([], code, stdout, stderr)
                    with patch('coordinator.mcp.subprocess.run', return_value=done) as run:
                        response = mcp.current_code_response(store, Path(root), request, 7)
                    last = next((row for row in reversed(stderr.splitlines()) if row), '')[:200]
                    self.assertEqual(response, {'jsonrpc': '2.0', 'id': 7, 'error': {
                        'code': -32603, 'message': 'Tool call failed in the current Torii code: '
                        + 'exit code %s: %s' % (code, last)}})
                    self.assertEqual(run.call_args.args[0], [sys.executable, '-m', 'coordinator',
                                     '--state-dir', str(store.directory), 'mcp'])
                    self.assertEqual(run.call_args.kwargs, {
                        'cwd': Path(root), 'env': dict(os.environ, PYTHONPATH=root),
                        'input': request, 'capture_output': True, 'text': True, 'timeout': None})
                    self.assertFalse(store.db.in_transaction)
            with patch('coordinator.mcp.subprocess.run', side_effect=OSError('cannot start child')):
                response = mcp.current_code_response(store, Path(root), request, 7)
            self.assertEqual(response['error'], {'code': -32603, 'message':
                             'Tool call failed in the current Torii code: cannot start child'})

    def test_stamp_errors_fall_back_to_dispatch(self):
        request = {'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call',
                   'params': {'name': 'tasks_get', 'arguments': {'task': 999999}}}
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            self.addCleanup(store.close)
            for stamp in (OSError('scan failed'), None, 'startup'):
                with self.subTest(stamp=stamp), patch('coordinator.mcp.code_stamp', side_effect=[stamp]), \
                        patch('coordinator.mcp.current_code_response',
                              side_effect=AssertionError('stamp errors must dispatch in-process')):
                    target = StringIO()
                    mcp.serve(store, 'startup', StringIO(json.dumps(request) + '\n'), target)
                    response = json.loads(target.getvalue())
                    self.assertEqual(response['id'], 1)
                    self.assertEqual(response['result']['content'][0]['text'], 'Unknown job.\nnull')

    def test_read_hints_match_operation_kinds_including_coordinator_reads(self):
        tools = {tool['name']: tool for tool in tools_list()}
        for name in ('tasks_get', 'tasks_list', 'workers_list', 'secret_list', 'pending_list'):
            with self.subTest(tool=name):
                self.assertTrue(tools[name]['annotations']['readOnlyHint'])
        for name, op in mcp.TOOLS.items():
            with self.subTest(operation=op.id):
                self.assertEqual(tools[name]['annotations']['readOnlyHint'], op.kind == control_api.READ)

    def test_annotations_and_fingerprint_include_tool_safety(self):
        from unittest.mock import patch
        tools = tools_list()
        for tool in tools:
            op = mcp.TOOLS.get(tool['name']) or control_api.BY_ID['events.post']
            self.assertEqual(tool['annotations'], {'readOnlyHint': op.kind == control_api.READ,
                                                   'destructiveHint': op.id in ('topic.close', 'trash.move'),
                                                   'openWorldHint': False})
        original = mcp.tools_hash()
        tools[0]['annotations']['readOnlyHint'] = not tools[0]['annotations']['readOnlyHint']
        with patch('coordinator.mcp.tools_list', return_value=tools):
            self.assertNotEqual(mcp.tools_hash(), original)

    def test_telegram_send_schema_accepts_optional_image(self):
        tool = next(tool for tool in tools_list() if tool['name'] == 'telegram_send')
        schema = tool['inputSchema']
        self.assertEqual(schema['properties']['image'], {'type': 'string'})
        self.assertNotIn('image', schema['required'])

    def test_telegram_send_schema_accepts_optional_as_document(self):
        tool = next(tool for tool in tools_list() if tool['name'] == 'telegram_send')
        schema = tool['inputSchema']
        self.assertEqual(schema['properties']['as_document'], {'type': 'boolean'})
        self.assertNotIn('as_document', schema['required'])

    def test_telegram_send_schema_takes_an_ordered_images_array(self):
        tool = next(tool for tool in tools_list() if tool['name'] == 'telegram_send')
        schema = tool['inputSchema']
        images = schema['properties']['images']
        self.assertEqual((images['type'], images['minItems'], images['maxItems']), ('array', 1, 10))
        self.assertEqual(images['items'], {
            'type': 'object', 'required': ['path'], 'additionalProperties': False,
            'properties': {'path': {'type': 'string'}, 'cover': {'type': 'string'},
                           'start_timestamp': {'type': 'integer', 'minimum': 0}}})
        self.assertIn('start_timestamp in seconds', images['description'])
        self.assertEqual(schema['required'], ['topic', 'text'])
        self.assertNotIn('outbox_resolve', {tool['name'] for tool in tools_list()})

    def test_telegram_send_tool_queues_an_album_from_a_native_array(self):
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            self.addCleanup(store.close)
            with store.db:
                store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test',?,1)", (root,))
                store.put('owner', 1)
                store.put('group', 1)
            for name in ('a.png', 'b.png'):
                (Path(root) / name).write_bytes(b'png')
            images = [{'path': str(Path(root) / 'a.png')}, {'path': str(Path(root) / 'b.png')}]
            result = mcp.dispatch(store, {'method': 'tools/call', 'params': {
                'name': 'telegram_send', 'arguments': {'topic': '1:2', 'text': 'Pair', 'images': images}}}, topic='1:2')
            self.assertFalse(result['isError'], result)
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM outbox_media').fetchone()[0], 2)

    def test_worktree_create_schema_accepts_optional_base_branch(self):
        tool = next(tool for tool in tools_list() if tool['name'] == 'worktree_create')
        schema = tool['inputSchema']
        self.assertEqual(schema['properties']['base'], {'type': 'string'})
        self.assertEqual(schema['required'], ['task'])

    def test_stdio_server_creates_and_lists_a_task(self):
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            with store.db:
                store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','',1)")
            message = store.message_save('1:2', 'owner', 'Build it')['id']
            authority = grant(store)
            store.close()
            requests = [
                {'jsonrpc': '2.0', 'id': 1, 'method': 'initialize',
                 'params': {'protocolVersion': '2025-06-18', 'capabilities': {},
                            'clientInfo': {'name': 'test', 'version': '1'}}},
                {'jsonrpc': '2.0', 'method': 'notifications/initialized'},
                {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/list'},
                {'jsonrpc': '2.0', 'id': 3, 'method': 'tools/call',
                 'params': {'name': 'tasks_create', 'arguments': {'message': message, 'title': 'Build'}}},
                {'jsonrpc': '2.0', 'id': 4, 'method': 'tools/call',
                 'params': {'name': 'tasks_list', 'arguments': {'topic': '1:2'}}},
            ]
            process = subprocess.run([sys.executable, '-m', 'coordinator', '--state-dir', root, 'mcp'],
                                     input=''.join(json.dumps(row) + '\n' for row in requests), env=dict(os.environ, **authority),
                                     capture_output=True, text=True, timeout=3 * SETTLE)
            self.assertEqual(process.returncode, 0, process.stderr)
            replies = [json.loads(line) for line in process.stdout.splitlines()]
            self.assertEqual([row['id'] for row in replies], [1, 2, 3, 4])
            self.assertEqual(replies[0]['result']['protocolVersion'], '2025-06-18')
            names = {tool['name'] for tool in replies[1]['result']['tools']}
            self.assertIn('tasks_create', names)
            self.assertIn('tasks_list', names)
            self.assertIn('"number":1', replies[2]['result']['content'][0]['text'])
            self.assertIn('Build', replies[3]['result']['content'][0]['text'])


class McpSchemaTests(unittest.TestCase):
    def test_tasks_wait_lists_trigger_fields_without_worker_fields(self):
        tool = next(tool for tool in tools_list() if tool['name'] == 'tasks_wait')
        schema = tool['inputSchema']
        self.assertEqual(set(schema['properties']), {
            'task', 'topic', 'kind', 'ask', 'job', 'on', 'at', 'every', 'key', 'buttons', 'force_reply',
            'pr', 'until', 'commit', 'signal', 'next', 'watch', 'poll',
        })
        self.assertEqual(schema['properties']['every'], {'type': 'string'})
        self.assertNotIn('every', schema['required'])
        self.assertIn('every: repeat a chat-level time wait', tool['description'])
        self.assertFalse(schema['additionalProperties'])

    def test_tasks_update_lists_optional_note(self):
        tool = next(tool for tool in tools_list() if tool['name'] == 'tasks_update')
        schema = tool['inputSchema']
        self.assertEqual(schema['properties'].get('note'), {'type': 'string', 'maxLength': 16000})
        self.assertNotIn('note', schema['required'])
        self.assertIn('note appends one line to notes.', tool['description'])

    def test_task_tools_describe_secret_declarations(self):
        import re
        from coordinator import mcp
        tools = {tool['name']: tool['inputSchema'] for tool in mcp.tools_list()}
        for name in ('tasks_create', 'tasks_update'):
            schema = tools[name]['properties']['secrets']
            self.assertEqual(schema['type'], 'string')
            pattern = re.compile(schema['pattern'])
            for valid in ('', 'GITHUB_TOKEN', 'GH_TOKEN=GITHUB_TOKEN_ORG, NPM_TOKEN'):
                self.assertIsNotNone(pattern.search(valid), valid)
            for invalid in ('lower', 'A', 'GH_TOKEN=', 'A_KEY;B_KEY'):
                self.assertIsNone(pattern.search(invalid), invalid)


class OpenCodePickTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.put('owner', 1)
            self.store.put('group', 1)
            self.store.put('coordinator_home_topic', '1:2')
            self.store.put('opencode_enabled', True)
            self.store.put('opencode_accounts', {'example-host': {'model': 'example-model'}})
            self.store.put('opencode_active_account', 'example-host')
            for thread in (2, 3):
                self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES(?,?,?,?,?,1)',
                                     ('1:' + str(thread), 1, thread, 'Chat', str(self.root)))
        self.owner = self.store.message_save('1:2', 'owner', 'Pick OpenCode and create a chat.')['id']

    def call(self, name, arguments, topic='1:2'):
        return mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': name, 'arguments': arguments}}, topic=topic)

    def test_opencode_pick_over_mcp_needs_owner_message_from_this_chat(self):
        other = self.store.message_save('1:3', 'owner', 'Another chat.')['id']
        event = self.store.message_save('1:2', 'event', 'An agent event.')['id']
        for name, params in (
                ('model_parent', {'topic': '1:3', 'provider': 'opencode'}),
                ('topic_create', {'name': 'OpenCode', 'provider': 'opencode'})):
            for message, scope in ((None, '1:2'), (other, '1:2'), (event, '1:2'), (99999, '1:2'), (self.owner, None)):
                with self.subTest(tool=name, message=message, scope=scope):
                    before = [tuple(row) for row in self.store.db.execute('SELECT * FROM settings ORDER BY key')]
                    reply = self.call(name, dict(params, message=message), topic=scope)
                    self.assertTrue(reply['isError'], reply)
                    self.assertEqual([tuple(row) for row in self.store.db.execute('SELECT * FROM settings ORDER BY key')], before)
                    self.assertEqual(self.store.db.execute('SELECT count(*) FROM service_requests').fetchone()[0], 0)
                    self.assertEqual(self.store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 0)
            reply = self.call(name, dict(params, message=self.owner))
            self.assertFalse(reply['isError'], reply)
            self.assertIn('OpenCode' if name == 'model_parent' else 'queued', reply['content'][0]['text'])

    def test_provider_enum_has_opencode_only_on_parent_tools(self):
        tools = {tool['name']: tool for tool in tools_list()}
        for name in ('model_parent', 'topic_create'):
            self.assertEqual(tools[name]['inputSchema']['properties']['provider']['enum'], ['claude', 'codex', 'opencode'])
            self.assertIn('OpenCode', tools[name]['description'])
        self.assertEqual(mcp.input_schema(control_api.BY_ID['topic.bind'])['properties']['provider']['enum'], ['claude', 'codex'])
        self.assertEqual(mcp.input_schema(control_api.BY_ID['effort.parent'])['properties']['provider']['enum'], ['claude', 'codex'])
        self.assertEqual(tools['workers_spawn']['inputSchema']['properties']['provider']['enum'],
                         ['claude', 'codex', 'opencode', 'antigravity'])
        for name in ('workers_spawn', 'model_parent', 'topic_create'):
            self.assertEqual(tools[name]['inputSchema']['properties']['effort']['enum'],
                             ['low', 'medium', 'high', 'xhigh', 'max', 'persistent'])
        self.assertNotIn('topic_bind', tools)

    def test_topic_create_opencode_writes_pick_and_rules(self):
        from coordinator import topics
        from tests.test_group_setup import GroupTelegram
        from types import SimpleNamespace
        projects = self.root / 'projects'
        projects.mkdir()
        self.store.put('projects_root', str(projects))
        model = 'example-host/example-model'
        self.store.put('opencode_accounts', {'example-host': {'model': model}})
        params = {'name': 'OpenCode', 'provider': 'opencode', 'message': self.owner,
                  'rules': '- Start only OpenCode (example-model) workers.'}
        for setting, value, extra, expected in (
                ('opencode_enabled', False, {}, 'OpenCode is off. Turn on delegation.opencode first.'),
                ('opencode_active_account', None, {}, 'Select an OpenCode account with opencode.use first.'),
                ('opencode_enabled', True, {'effort': 'low'}, 'OpenCode chat agents have no thinking setting.'),
                ('opencode_enabled', True, {'model': 'wrong'},
                 'The OpenCode model comes from the account that opencode.use selects: ' + model + '.')):
            with self.subTest(setting=setting, value=value, extra=extra):
                previous = self.store.get(setting)
                self.store.put(setting, value)
                reply = self.call('topic_create', dict(params, **extra))
                self.assertTrue(reply['isError'], reply)
                self.assertEqual(reply['content'][0]['text'], expected + '\n{}')
                self.assertEqual(self.store.db.execute('SELECT count(*) FROM service_requests').fetchone()[0], 0)
                self.assertEqual(list(projects.iterdir()), [])
                self.store.put(setting, previous)
        reply = self.call('topic_create', params)
        self.assertFalse(reply['isError'], reply)
        service = SimpleNamespace(store=self.store, telegram=GroupTelegram())
        request_id = json.loads(reply['content'][0]['text'].split('\n', 1)[1])['request']
        async def create():
            for unused in range(6):
                request = self.store.db.execute('SELECT * FROM service_requests WHERE id=?', (request_id,)).fetchone()
                if request['state'] == 'done':
                    break
                await topics.advance(service, request)
        asyncio.run(create())
        request = self.store.db.execute('SELECT * FROM service_requests WHERE id=?', (request_id,)).fetchone()
        self.assertEqual(request['state'], 'done', dict(request))
        topic = '1:' + str(service.telegram.thread)
        key = 'coordinator:' + topic
        self.assertEqual(self.store.get(key + '_selection'),
                         {'provider': 'opencode', 'model': None, 'effort': None, 'revision': 1})
        from coordinator.policy import chat_path
        self.assertEqual(chat_path(self.store, topic).read_text(), '- Start only OpenCode (example-model) workers.\n')
        ready = self.store.db.execute('SELECT text FROM outbox WHERE topic=? ORDER BY id DESC LIMIT 1', (topic,)).fetchone()[0]
        self.assertIn('Chat agent: OpenCode example-host ' + model + ' · picked for this chat.', ready)
        self.assertNotIn('Start only OpenCode (example-model) workers.', ready)
        self.assertIsNone(self.store.get('coordinator_selection'))


class ToolSetTests(unittest.TestCase):
    def test_coordinator_can_clear_owner_claude_pick(self):
        self.store.put('claude_account_pick', 'work')
        self.store.put('group', 1)
        refused = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {'name': 'accounts_claude_auto',
                                                                               'arguments': {}}}, topic='1:2')
        self.assertIn('message=N', refused['content'][0]['text'])
        message = self.store.message_save('1:2', 'owner', 'Pick Claude automatically.')['id']
        reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {'name': 'accounts_claude_auto',
                                                                             'arguments': {'message': message}}}, topic='1:2')
        self.assertIn('Claude account choice is automatic.', reply['content'][0]['text'])
        self.assertIsNone(self.store.get('claude_account_pick'))

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name))
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','',1)")
            self.store.put('accounts', {'work': {'config_dir': None, 'enabled': True},
                                        'other': {'config_dir': None, 'enabled': True}})

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def call(self, name, arguments=None):
        return mcp.dispatch(self.store, {'method': 'tools/call',
                                         'params': {'name': name, 'arguments': arguments or {}}})

    def test_tools_list_is_the_coordinator_ops_plus_read_only_views(self):
        names = {tool['name'] for tool in mcp.dispatch(self.store, {'method': 'tools/list'})['tools']}
        self.assertEqual(names, {
            'keep_save', 'keep_drop', 'telegram_send', 'tasks_create', 'tasks_update', 'tasks_link', 'tasks_note', 'tasks_get', 'tasks_list', 'worktree_create',
            'workers_spawn', 'workers_steer', 'workers_stop', 'workers_goal', 'workers_list',
            'service_restart', 'settings_show', 'topics_list', 'topic_show', 'workers_get',
            'accounts_list', 'account_current', 'account_show', 'policy_show', 'projects_list',
            'secret_ask', 'secret_list', 'secret_rotate', 'secret_revoke', 'problems_list', 'problems_summary',
            'tasks_stale', 'account_use', 'accounts_claude_auto', 'account_redeem', 'topic_create', 'topic_close', 'model_parent', 'policy_chat',
            'tasks_wait', 'pending_list', 'pending_fire', 'pending_cancel', 'open_list', 'open_dismiss', 'events_post', 'events_notes',
            'delegation_acks', 'decisions_search',
            'loadout_show', 'loadout_swap', 'loadout_unswap'}
            | ({'trash_move'} if extension.available('trash_move') else set()))
        self.assertEqual(len(names), 52 + extension.available('trash_move'))
        for op_id in mcp.READ_OPS:
            self.assertEqual(control_api.BY_ID[op_id].kind, control_api.READ)

    def test_tools_list_keeps_only_eleven_tools_always_loaded(self):
        tools = mcp.dispatch(self.store, {'method': 'tools/list'})['tools']
        expected = {'telegram_send', 'tasks_create', 'tasks_update', 'tasks_get', 'tasks_wait',
                    'workers_spawn', 'workers_list', 'workers_steer', 'workers_get',
                    'worktree_create', 'accounts_list'}
        self.assertEqual({tool['name'] for tool in tools if '_meta' in tool}, expected)
        for tool in tools:
            with self.subTest(tool=tool['name']):
                if tool['name'] in expected:
                    self.assertEqual(tool['_meta'], {'anthropic/alwaysLoad': True})
                    self.assertIs(tool['_meta']['anthropic/alwaysLoad'], True)
                else:
                    self.assertNotIn('_meta', tool)

    def test_policy_show_returns_current_personal_rules(self):
        from coordinator.policy import personal_path
        personal_path(self.store).write_text('- Use one worker.\n')
        reply = self.call('policy_show', {})
        self.assertIn('- Use one worker.', reply['content'][0]['text'])

    def test_delegation_acks_needs_only_enabled_and_updates_status(self):
        tool = next(item for item in tools_list(self.store) if item['name'] == 'delegation_acks')
        self.assertEqual(tool['inputSchema']['required'], ['enabled'])
        self.assertEqual(tool['inputSchema']['properties'], {'enabled': {'type': 'boolean'}})
        self.assertIn('Delegation acks: on', self.call('settings_show', {'topic': '1:2'})['content'][0]['text'])
        for enabled, label in ((False, 'off'), (True, 'on')):
            self.assertFalse(self.call('delegation_acks', {'enabled': enabled})['isError'])
            status = self.call('settings_show', {'topic': '1:2'})
            self.assertIn('Delegation acks: ' + label, status['content'][0]['text'])

    def test_events_notes_tool_toggles_without_owner_message_and_updates_settings_show(self):
        tool = next(item for item in mcp.dispatch(self.store, {'method': 'tools/list'})['tools'] if item['name'] == 'events_notes')
        self.assertEqual(tool['inputSchema']['required'], ['enabled'])
        self.assertEqual(set(tool['inputSchema']['properties']), {'enabled'})
        self.assertIn('Event notes: off', self.call('settings_show', {'topic': '1:2'})['content'][0]['text'])
        on = self.call('events_notes', {'enabled': True})
        self.assertFalse(on['isError'])
        self.assertIs(self.store.get('event_notes'), True)
        self.assertIn('Event notes: on', self.call('settings_show', {'topic': '1:2'})['content'][0]['text'])
        off = self.call('events_notes', {'enabled': False})
        self.assertFalse(off['isError'])
        self.assertIs(self.store.get('event_notes'), False)
        self.assertIn('Event notes: off', self.call('settings_show', {'topic': '1:2'})['content'][0]['text'])

    def test_owner_only_ops_are_not_callable_through_mcp(self):
        from coordinator.policy import personal_path
        before = personal_path(self.store).read_bytes()
        for name, arguments in (('account_select', {'alias': 'other'}), ('account_disable', {'alias': 'work'}),
                                ('policy_set', {'text': 'Always use codex'}), ('delegation_codex', {'enabled': 'false'}),
                                ('topic_bind', {'topic': '1:2', 'cwd': self.temp.name, 'name': 'x'}),
                                ('model_worker', {'model': 'haiku'}), ('accounts_discover', {}),
                                ('accounts_codex_auto', {'enabled': 'true'})):
            with self.assertRaisesRegex(ValueError, 'Unknown tool'):
                self.call(name, arguments)
        self.assertTrue(self.store.get('accounts')['work']['enabled'])
        self.assertEqual(personal_path(self.store).read_bytes(), before)
        self.assertEqual(self.store.topic('1:2')['name'], 'test')

    def test_read_views_and_workers_get_answer_through_mcp(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        spawned = self.call('workers_spawn', {'task': task['id'], 'kind': 'design', 'reason': 'UI design', 'prompt': 'Go'})
        self.assertFalse(spawned['isError'])
        worker = json.loads(spawned['content'][0]['text'].split('\n', 1)[1])['worker']
        got = self.call('workers_get', {'worker': worker})
        self.assertFalse(got['isError'])
        self.assertIn('"prompt":"Go"', got['content'][0]['text'])
        for name in ('settings_show', 'topics_list', 'account_current', 'policy_show', 'accounts_list'):
            self.assertFalse(self.call(name)['isError'], name)

    def test_tasks_update_note_through_mcp_preserves_earlier_notes(self):
        task = self.store.task_create('1:2', 'Build', notes='a')
        reply = self.call('tasks_update', {'task': task['id'], 'note': 'b'})
        self.assertFalse(reply['isError'], reply)
        fetched = self.call('tasks_get', {'task': task['id']})
        self.assertFalse(fetched['isError'], fetched)
        data = json.loads(fetched['content'][0]['text'].split('\n', 1)[1])
        self.assertEqual(data['notes'], 'a\nb')

    def test_tasks_create_through_mcp_needs_the_asking_message_and_keeps_its_topic(self):
        schema = next(tool for tool in mcp.tools_list() if tool['name'] == 'tasks_create')['inputSchema']
        self.assertEqual(schema['required'], ['title'])
        self.assertEqual(schema['properties']['message'], {'type': 'integer'})
        self.assertEqual(schema['properties']['cross_topic'], {'type': 'boolean'})
        self.assertIn('message=N', next(tool for tool in mcp.tools_list() if tool['name'] == 'tasks_create')['description'])
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'test 2','',1)")
        asked = self.store.message_save('1:3', 'owner', 'Plan it')['id']
        refused = self.call('tasks_create', {'topic': '1:3', 'title': 'Plan'})
        self.assertTrue(refused['isError'])
        crossed = self.call('tasks_create', {'message': asked, 'topic': '1:2', 'title': 'Plan'})
        self.assertTrue(crossed['isError'])
        created = self.call('tasks_create', {'message': asked, 'title': 'Plan'})
        self.assertFalse(created['isError'])
        self.assertEqual([task['topic'] for task in self.store.tasks_list()], ['1:3'])
        listed = self.call('tasks_list', {'topic': '1:2'})
        self.assertIn('No jobs.', listed['content'][0]['text'])


    def audit(self):
        calls = [tuple(row) for row in self.store.db.execute('SELECT op,state,process,topic FROM cli_calls ORDER BY id')]
        found = [tuple(row) for row in self.store.db.execute('SELECT area,code,detail,topic FROM problems ORDER BY id')]
        return calls, found

    def tool(self, name, arguments):
        request = {'method': 'tools/call', 'params': {'name': name, 'arguments': arguments}}
        return mcp.dispatch(self.store, request, topic='1:2')

    def test_refused_mcp_writes_are_kept_in_cli_calls_and_problems_without_arguments(self):
        refused = self.tool('tasks_create', {'title': 'Plan PRIVATE-PROMPT-BODY'})
        self.assertTrue(refused['isError'])
        spawned = self.tool('workers_spawn', {'task': 999, 'kind': 'design', 'reason': 'UI design', 'prompt': 'PRIVATE-PROMPT-BODY'})
        self.assertTrue(spawned['isError'])
        calls, found = self.audit()
        self.assertEqual(calls, [('tasks.create', 'refused', 'mcp', '1:2'), ('workers.spawn', 'refused', 'mcp', '1:2')])
        self.assertEqual([(area, code, topic) for area, code, _, topic in found],
                         [('mcp', 'write-refused', '1:2')] * 2)
        self.assertTrue(found[0][2].startswith('op=tasks.create '))
        self.assertIn(refused['content'][0]['text'].split('\n')[0], found[0][2])
        self.assertTrue(found[1][2].startswith('op=workers.spawn '))
        self.assertNotIn('PRIVATE', ''.join(detail for _, _, detail, _ in found))

    def test_successful_writes_are_kept_and_reads_are_not(self):
        asked = self.store.message_save('1:2', 'owner', 'Plan it')['id']
        self.assertFalse(self.tool('tasks_create', {'message': asked, 'title': 'Plan'})['isError'])
        for name in ('tasks_list', 'settings_show', 'problems_list'):
            self.assertFalse(self.tool(name, {})['isError'], name)
        self.assertEqual(self.audit(), ([('tasks.create', 'done', 'mcp', '1:2')], []))

    def test_tasks_wait_every_through_mcp(self):
        at = '2030-01-01T00:05:00Z'
        armed = self.tool('tasks_wait', {'topic': '1:2', 'kind': 'time', 'ask': 'Daily audit', 'at': at, 'every': '1d'})
        self.assertFalse(armed['isError'], armed)
        wait_id = json.loads(armed['content'][0]['text'].rsplit('\n', 1)[1])['id']
        repeated = self.tool('tasks_wait', {'topic': '1:2', 'kind': 'time', 'ask': 'Daily audit', 'at': at, 'every': '1d'})
        self.assertFalse(repeated['isError'], repeated)
        self.assertEqual(json.loads(repeated['content'][0]['text'].rsplit('\n', 1)[1])['id'], wait_id)
        listed = self.tool('pending_list', {'topic': '1:2'})
        self.assertFalse(listed['isError'], listed)
        summary, payload = listed['content'][0]['text'].rsplit('\n', 1)
        self.assertIn('Repeats every 1d, next 2030-01-01T00:05:00+00:00.', summary)
        data = json.loads(payload)
        self.assertEqual(len(data['waits']), 1)
        self.assertEqual(data['waits'][0]['detail'], {
            'at': '2030-01-01T00:05:00+00:00', 'every': 86400,
            'anchor': '2030-01-01T00:05:00+00:00', 'series': wait_id})
        task = self.store.task_create('1:2', 'Build')
        refused = self.tool('tasks_wait', {'task': task['id'], 'kind': 'time', 'ask': 'Job repeat', 'at': at, 'every': '1d'})
        self.assertTrue(refused['isError'], refused)
        self.assertIn('A recurring wait is chat-level: give topic, not task.', refused['content'][0]['text'])

class McpLaunchTests(unittest.TestCase):
    """Each provider starts the torii MCP server from this checkout, whatever its working directory is."""

    def launches(self, store):
        from coordinator.codex_session import CodexCoordinatorSession
        from coordinator.opencode_parent import mcp_servers
        from coordinator.session import CoordinatorSession
        claude = json.loads(CoordinatorSession.write_mcp_config(store, 'home').read_text())['mcpServers']['torii']
        overrides = CodexCoordinatorSession.overrides(store, 'home')
        codex = {key.rsplit('.', 1)[1]: json.loads(value) for key, value in
                 (part.split('=', 1) for part in overrides[1::2]) if key in ('mcp_servers.torii.command', 'mcp_servers.torii.args')}
        opencode = mcp_servers(store, 'home', store.directory / 'ready')[0]
        return {'claude': claude, 'codex': codex, 'opencode': opencode}

    def test_mcp_server_ignores_a_coordinator_package_in_the_provider_working_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            tree = Path(directory) / 'worktree'
            (tree / 'coordinator').mkdir(parents=True)
            marker = Path(directory) / 'branch-code-ran'
            (tree / 'coordinator' / '__init__.py').write_text('')
            (tree / 'coordinator' / '__main__.py').write_text('open(%r, "w").close()\n' % str(marker))
            store = Store(Path(directory) / 'state')
            self.addCleanup(store.close)
            env = {name: value for name, value in os.environ.items() if name != 'PYTHONPATH'}
            env['PYTHONPYCACHEPREFIX'] = str(Path(directory) / 'bytecode')
            env.update(grant(store, 'coordinator:home'))
            request = json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'tools/list'}) + '\n'
            for provider, server in self.launches(store).items():
                with self.subTest(provider=provider):
                    completed = subprocess.run([server['command'], *server['args']], cwd=tree, env=env, input=request,
                                               capture_output=True, text=True, timeout=120)
                    self.assertFalse(marker.exists(), 'the worktree coordinator package ran')
                    self.assertEqual(completed.returncode, 0, completed.stderr)
                    self.assertTrue(json.loads(completed.stdout.splitlines()[0])['result']['tools'])



class CrossChatWriteTests(unittest.TestCase):
    """Every MCP write that names a job, wait or worker acts only in the calling chat. The home chat has no exception."""
    HOME, CALLER, OWNER = '-100:1', '-100:2', '-100:3'

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.project = self.root / 'project'
        self.project.mkdir()
        subprocess.run(['git', 'init', '-q', '-b', 'main', str(self.project)], check=True)
        subprocess.run(['git', '-C', str(self.project), '-c', 'user.name=t', '-c', 'user.email=t@example.test',
                        'commit', '-q', '--allow-empty', '-m', 'init'], check=True)
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.put('owner', 7)
            self.store.put('group', -100)
            self.store.put('bot_username', 'torii_test_bot')
            self.store.put('accounts', {'team': {'config_dir': str(self.root / 'claude'), 'enabled': True}})
            self.store.put('account_status', {'team': {'identity': {'email': 't@example.test', 'logged_in': True}}})
            self.store.put('coordinator_home_topic', self.HOME)
            for thread, topic in enumerate((self.HOME, self.CALLER, self.OWNER), 1):
                self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                      (topic, -100, thread, 'Chat %d' % thread, str(self.project)))
        origin = self.store.message_save(self.OWNER, 'owner', 'Owner job', telegram_message=11)
        job = self.store.task_create(self.OWNER, 'Owner job', origin=origin['id'])
        second = self.store.task_create(self.OWNER, 'Second job', origin=origin['id'])
        wait = self.store.task_wait(self.OWNER, 'time', 'Reminder', task=job['id'], at='2030-01-01T09:00:00+09:00')
        spare = self.store.task_wait(self.OWNER, 'time', 'Spare', task=second['id'], at='2030-01-01T09:00:00+09:00')
        now = time.time()
        with self.store.db:
            worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,cwd,workspace,model,effort,
                work,created,updated,iteration,status) VALUES (?,?,'claude','p',?,?,'opus','medium','research',?,?,0,'running')''',
                                           (second['id'], self.OWNER, str(self.project), str(self.project), now, now)).lastrowid
        proof = self.root / 'proof.txt'
        proof.write_text('proof\n')
        self.ids = {'task': job['id'], 'to': second['id'], 'wait': wait['id'], 'spare': spare['id'], 'worker': worker,
                    'message': origin['id'], 'proof': str(proof)}

    def arguments(self, topic):
        ids = self.ids
        return {
            'keep_save': {'task': ids['task'], 'path': ids['proof'], 'reason': 'Proof'},
            'telegram_send': {'topic': topic, 'task': ids['task'], 'text': 'Status'},
            'tasks_update': {'task': ids['task'], 'title': 'Renamed'},
            'tasks_note': {'task': ids['task'], 'text': 'A note'},
            'tasks_link': {'task': ids['task'], 'kind': 'related', 'to': ids['to']},
            'tasks_wait': {'task': ids['task'], 'kind': 'time', 'ask': 'Later', 'at': '2030-01-02T09:00:00+09:00'},
            'pending_fire': {'wait': ids['wait'], 'message': ids['message']},
            'pending_cancel': {'wait': ids['spare'], 'reason': 'Not needed'},
            'worktree_create': {'task': ids['task']},
            'workers_spawn': {'task': ids['task'],
                              'kind': 'general', 'provider': 'claude', 'prompt': 'Go', 'message': ids['message']},
            'workers_steer': {'worker': ids['worker'], 'prompt': 'Also this'},
            'workers_stop': {'worker': ids['worker']},
            'workers_goal': {'worker': ids['worker'], 'condition': 'Tests pass'},
            'secret_ask': {'topic': topic, 'task': ids['task'], 'name': 'API_TOKEN', 'reason': 'Deploy',
                           'consumer': 'worker'},
        }

    def snapshot(self):
        tables = [row[0] for row in self.store.db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT IN ('cli_calls','problems') ORDER BY name")]
        return {table: [tuple(row) for row in self.store.db.execute('SELECT * FROM "%s"' % table)] for table in tables}

    def call(self, name, topic, arguments):
        reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {'name': name, 'arguments': arguments}},
                             topic=topic)
        return bool(reply.get('isError')), reply['content'][0]['text']

    def test_the_cases_cover_every_write_tool_that_names_a_job_wait_or_worker(self):
        named = {name for name, op in mcp.TOOLS.items()
                 if op.kind == control_api.WRITE and {'task', 'wait', 'worker'} & set(op.params)}
        self.assertEqual(named, set(self.arguments(self.OWNER)))

    def test_another_chat_and_the_home_chat_cannot_touch_a_job_wait_or_worker(self):
        for caller in (self.CALLER, self.HOME):
            for name, arguments in self.arguments(caller).items():
                with self.subTest(tool=name, caller=caller):
                    before = self.snapshot()
                    failed, text = self.call(name, caller, arguments)
                    self.assertTrue(failed, text)
                    self.assertEqual(self.snapshot(), before)

    def test_the_owning_chat_can_use_each_tool(self):
        for name, arguments in self.arguments(self.OWNER).items():
            with self.subTest(tool=name):
                before = self.snapshot()
                failed, text = self.call(name, self.OWNER, arguments)
                self.assertFalse(failed, text)
                self.assertNotEqual(self.snapshot(), before)
