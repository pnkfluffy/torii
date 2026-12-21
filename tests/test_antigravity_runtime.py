"""Offline Antigravity worker checks against the fake agy CLI and the live 1.5.12 capture."""

import asyncio
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time
import uuid
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import host_os
from coordinator import antigravity_accounts, antigravity_runtime, control_api
from coordinator.accounts import AccountBroker
from coordinator.claude_settings import PSTACK, PSTACK_VERSION
from coordinator.control_api import Refused
from coordinator.extension import Native, optional
from coordinator.host import HostClient
from coordinator.native_protocol import RunControl
from coordinator.providers import ProviderRunner, RunResult
from coordinator.service import Service
from coordinator.store import Store
from coordinator.workers import WorkerPool
from tests.fake_agy import USAGE, install_fake_agy, sign_in
from tests.support import read_jsonl, select_added_codex_account, stop_test_hosts, until, owner_request


usage_events = optional('usage_events')
FIXTURE = Path(__file__).with_name('fixtures') / 'agy-acp-1.5.12.jsonl'
EXECUTOR_ERROR = 'failed to construct executor: unknown model key MODEL_PLACEHOLDER_M532: model not found'
CAPACITY_WARNING = ('⚠️ Our servers are experiencing high traffic right now, please try again in a minute. '
                    '(UNAVAILABLE (code 503): No capacity available for model model-b on the server)')
QUOTA_WARNING = ('⚠ Individual quota reached. Please upgrade your subscription to increase your limits. '
                 'Resets in 1h47m52s.')
QUOTA_RESET_SECONDS = 6472


def capture(probe):
    return [json.loads(line) for line in FIXTURE.read_text().splitlines() if json.loads(line)['probe'] == probe]


class AntigravityCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.addCleanup(stop_test_hosts, self.root)
        self.home = self.root / 'owner-home'
        self.home.mkdir()
        env = patch.dict(os.environ, {'HOME': str(self.home), 'GEMINI_API_KEY': 'ambient-key'})
        env.start()
        self.addCleanup(env.stop)
        self.binary = install_fake_agy(self.home / '.local/share/agy/bin')
        self.account = sign_in(self.home / '.local/share/agy/accounts/one')
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        self.cwd = self.root / 'worktree'
        self.cwd.mkdir()
        scratch = self.root / 'worker-temp'
        scratch.mkdir()
        temp_base = patch('coordinator.worker_storage.temp_base', return_value=scratch.resolve())
        temp_base.start()
        self.addCleanup(temp_base.stop)
        default_model = patch('coordinator.antigravity_accounts.DEFAULT_MODEL', 'model-a')
        default_model.start()
        self.addCleanup(default_model.stop)
        self.runner = ProviderRunner(self.store.directory, opencode_store=self.store)

    def cli(self, op, **params):
        return control_api.call(self.store, op, params, source='cli')

    def register(self, alias='one'):
        result = self.cli('antigravity.account', alias=alias)
        self.assertTrue(result.ok, result.text)
        self.store.put('antigravity_enabled', True)

    def scenario(self, **options):
        (self.binary.parent / 'scenario.json').write_text(json.dumps(options))

    def calls(self, method=None):
        rows = read_jsonl(self.binary.parent / 'calls.jsonl')
        return [row for row in rows if method is None or (row.get('message') or {}).get('method') == method]

    def job(self):
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test',?,1)",
                              (str(self.cwd),))
        self.store.put('coordinator_home_topic', '1:2')
        return self.store.task_create('1:2', 'Build', worktree=str(self.cwd))

    def spawn(self, task, **options):
        return control_api.call(self.store, 'workers.spawn', {'task': task['id'], 'provider': 'antigravity',
                                'prompt': 'short prompt', **options,
                                    'kind': 'general', 'message': owner_request(self.store, task['id'])}, topic='1:2')

    async def run_worker(self, session=None, prompt='short prompt', **options):
        options.setdefault('fresh', session is None)
        return await asyncio.wait_for(self.runner.run('antigravity', prompt, self.cwd, session,
                                                      worker_id=self.worker, topic='1:2', **options), 30)


class AntigravityAccountTests(AntigravityCase):
    def test_environment_is_clean_and_selects_the_profile(self):
        env = antigravity_accounts.environment(self.account)
        self.assertEqual(env['HOME'], str(self.account))
        self.assertEqual(env['XDG_CONFIG_HOME'], str(self.account / 'xdg-config'))
        self.assertNotIn('GEMINI_API_KEY', env)
        self.assertNotIn('DISPLAY', env)
        stub = Path(env['PATH'].split(os.pathsep)[0]) / 'xdg-open'
        self.assertEqual(subprocess.run([str(stub), 'https://example.test'], env=env).returncode, 0)
        link = self.root / 'link'
        signin = antigravity_accounts.environment(self.account, display=True)
        self.assertEqual(signin['DISPLAY'], ':0')
        subprocess.run([str(stub), 'https://example.test/auth'], env=dict(signin, TORII_AGY_LINK=str(link)), check=True)
        self.assertEqual(link.read_text(), 'https://example.test/auth\n')

    def test_macos_open_is_a_browser_stub_too(self):
        with patch('coordinator.antigravity_accounts.host_os.SYSTEM', 'linux'):
            env = antigravity_accounts.environment(self.account)
        stubs = Path(env['PATH'].split(os.pathsep)[0])
        self.assertFalse((stubs / 'open').exists())
        with patch('coordinator.antigravity_accounts.host_os.SYSTEM', 'darwin'):
            env = antigravity_accounts.environment(self.account, display=True)
        self.assertEqual(env['HOME'], str(self.account))
        link = self.root / 'link'
        subprocess.run([str(stubs / 'open'), 'https://example.test/auth'], env=dict(env, TORII_AGY_LINK=str(link)),
                       check=True)
        self.assertEqual(link.read_text(), 'https://example.test/auth\n')

    def test_account_homes_are_real_private_folders(self):
        self.assertEqual(antigravity_accounts.account_home('one'), self.account)
        self.assertEqual(self.account.stat().st_mode & 0o777, 0o700)
        for alias in ('../one', '', 'missing'):
            with self.subTest(alias=alias), self.assertRaises(Refused):
                antigravity_accounts.account_home(alias)
        (self.account.parent / 'link').symlink_to(self.account)
        with self.assertRaises(Refused):
            antigravity_accounts.account_home('link')

    def test_registration_is_local_and_needs_a_signed_in_profile(self):
        refused = control_api.call(self.store, 'antigravity.account', {'alias': 'one'}, source='telegram')
        self.assertFalse(refused.ok)
        (self.account.parent / 'two').mkdir(mode=0o700)
        signed_out = self.cli('antigravity.account', alias='two')
        self.assertEqual((signed_out.ok, signed_out.text),
                         (False, 'Antigravity account two is not signed in. Sign in with the official CLI first.'))
        self.assertTrue(self.cli('antigravity.account', alias='one', label='Work').ok)
        broker = antigravity_accounts.AntigravityBroker(self.store)
        self.assertEqual((broker.active(), broker.label('one'), broker.signed_in('one')), ('one', 'Work', True))
        self.assertEqual(self.store.get('antigravity_account_status')['one']['models'],
                         [{'id': 'model-a', 'name': 'Model A'}, {'id': 'model-b', 'name': 'Model B (Thinking)'}])
        self.store.put('accounts', {'claude-one': {}})
        self.assertFalse(self.cli('antigravity.account', alias='claude-one').ok)

    def test_a_failed_model_check_is_not_a_sign_out(self):
        self.scenario(models_error='network unreachable')
        with self.assertRaises(Refused):
            antigravity_accounts.read_models(self.store, 'one')

    def test_workers_are_off_until_the_owner_turns_them_on(self):
        self.cli('antigravity.account', alias='one')
        task = self.job()
        refused = self.spawn(task)
        self.assertEqual((refused.ok, refused.text), (False, 'Antigravity workers are off.'))
        self.assertTrue(self.cli('delegation.antigravity', enabled=True).ok)
        self.assertTrue(self.spawn(task).ok)
        settings = self.cli('settings.get')
        self.assertTrue(settings.ok, settings.text)
        self.assertEqual((settings.data['antigravity_enabled'],
                          settings.data['antigravity_active_account']), (True, 'one'))

    def test_no_setting_chooses_the_binary(self):
        planted = self.root / 'state' / 'planted-agy'
        planted.write_text('#!/bin/sh\ntouch "$0.ran"\n')
        planted.chmod(0o700)
        self.store.put('antigravity_binary', str(planted))
        self.assertEqual(antigravity_accounts.binary(self.store), str(self.binary))
        self.assertIsNone(control_api.find('antigravity.binary'))
        self.assertTrue(self.cli('antigravity.account', alias='one').ok)
        self.assertFalse(Path(str(planted) + '.ran').exists())
        self.binary.chmod(0o777)
        with self.assertRaises(Refused):
            antigravity_accounts.check_binary(antigravity_accounts.binary(self.store))


class AntigravityAdapterTests(unittest.IsolatedAsyncioTestCase):
    def test_usage_maps_the_live_prompt_result(self):
        result = next(row['msg']['result'] for row in capture('tools')
                      if row['dir'] == '<' and 'stopReason' in (row['msg'].get('result') or {}))
        self.assertEqual(antigravity_runtime.usage(result, None), {
            'usd_estimate': None, 'source': 'Antigravity token counts', 'input_tokens': 13303,
            'output_tokens': 115, 'cached_tokens': 13969, 'thought_tokens': 0})
        self.assertEqual(antigravity_runtime.usage({'usage': {'inputTokens': -1, 'outputTokens': 'x'}}, None)['input_tokens'], 0)

    def test_errors_are_classified(self):
        no_browser = {'code': -32603, 'message': 'No browser is available here (no graphical display is available '
                      'to open a browser). Run `agy acp --login` in a terminal on this machine, then retry.'}
        cases = ((no_browser, 'authenticate', 'login_required'),
                 ({'code': -32000, 'message': 'Authentication required'}, 'session/new', 'login_required'),
                 ({'code': -32602, 'message': 'Session not found: x'}, 'session/resume', 'session_missing'),
                 ({'code': -32603, 'message': 'Error 429, Message: slow down, Status: RESOURCE_EXHAUSTED'},
                  'session/prompt', 'quota_limited'),
                 ({'code': -32603, 'message': 'boom'}, 'session/prompt', 'provider_error'))
        for error, method, expected in cases:
            with self.subTest(expected=expected, method=method):
                self.assertEqual(antigravity_runtime.classify_error(method, error), expected)

    def test_classify_reply_maps_every_one_line_banner_with_or_without_tokens(self):
        cases = ((CAPACITY_WARNING, 'overloaded'), ('⚠ Error (code 503): Retry soon.', 'overloaded'),
                 ('⚠ UNAVAILABLE', 'overloaded'), ('⚠ No capacity available for model model-a.', 'overloaded'),
                 ('⚠ Experiencing high traffic.', 'overloaded'), ('⚠ Server is overloaded.', 'overloaded'),
                 ('⚠ INTERNAL (code 500): Internal error encountered.', 'overloaded'),
                 ('⚠ Bad gateway (code 502).', 'overloaded'), ('⚠ DEADLINE_EXCEEDED (code 504)', 'overloaded'),
                 ('⚠ UNAUTHENTICATED (code 401): Request had invalid authentication credentials.', 'auth_failed'),
                 ('⚠ PERMISSION_DENIED (code 403): The caller does not have permission.', 'auth_failed'),
                 ('⚠ Please sign in to continue.', 'auth_failed'),
                 ('⚠ INVALID_ARGUMENT (code 400): The input token count exceeds the maximum.', 'context_overflow'),
                 ('⚠ Request too long for the context window.', 'context_overflow'),
                 (QUOTA_WARNING, 'quota_limited'),
                 ('⚠ ' + EXECUTOR_ERROR, 'model_unavailable'),
                 ('⚠ failed to construct executor: invalid model config for gemini-x', 'model_unavailable'),
                 (EXECUTOR_ERROR, 'model_unavailable'),
                 ('⚠ NOT_FOUND (code 404): Requested entity was not found.', 'provider_error'))
        for usage in ({'usage': {'totalTokens': 0}}, {'usage': {'totalTokens': 1, 'outputTokens': 7}}):
            for banner, code in cases:
                with self.subTest(banner=banner, usage=usage):
                    self.assertEqual(antigravity_runtime.classify_reply('\n' + banner + '\n', usage, False), code)

    def test_classify_reply_leaves_prose_untouched(self):
        prose = ('I read "UNAVAILABLE (code 503): No capacity available".',
                 'Quota reached for the disk, so I cleaned it.',
                 CAPACITY_WARNING + '\n\nI have more to report.',
                 '⚠ Two problems:\n- quota reached\n- 503 errors',
                 CAPACITY_WARNING + ' More details.' * 30)
        for reply in prose:
            with self.subTest(reply=reply):
                self.assertIsNone(antigravity_runtime.classify_reply(reply, {'usage': {'totalTokens': 0}}, False))

    def test_classify_reply_after_work_maps_only_api_status_banners(self):
        cases = (('⚠ INVALID_ARGUMENT (code 400): Request contains an invalid argument.', 'provider_error'),
                 ('⚠️ INVALID_ARGUMENT (code 400): The input token count exceeds the maximum.', 'context_overflow'),
                 ('⚠ UNAVAILABLE (code 503): The service is currently unavailable.', 'overloaded'),
                 ('⚠ RESOURCE_EXHAUSTED (code 429): Resource has been exhausted.', 'quota_limited'),
                 ('⚠ DEADLINE_EXCEEDED (code 504)', 'overloaded'),
                 ('⚠ Tests failed on shard 2.', None), (CAPACITY_WARNING, None), ('⚠ ' + EXECUTOR_ERROR, None),
                 ('⚠ Shard 2 logged INVALID_ARGUMENT (code 400): bad flag.', None),
                 ('⚠ INVALID_ARGUMENT (code 400): bad flag.\nI fixed it.', None))
        for reply, code in cases:
            with self.subTest(reply=reply):
                self.assertEqual(antigravity_runtime.classify_reply('\n' + reply + '\n', {}, True), code)

    def test_subagent_usage_reads_only_the_counters_of_each_subagent_conversation(self):
        def varint(value):
            out = b''
            while value >= 0x80:
                out, value = out + bytes([value & 0x7f | 0x80]), value >> 7
            return out + bytes([value])

        def field(number, value):
            if isinstance(value, int):
                return varint(number << 3) + varint(value)
            return varint(number << 3 | 2) + varint(len(value)) + value

        def generation(input, output, cached, thought, model):
            counters = field(2, input) + field(3, output) + field(5, cached) + field(9, thought) + field(6, 7)
            return field(1, field(4, counters) + field(19, model.encode()) + field(17, field(2, counters))) + field(3, b'x')

        with tempfile.TemporaryDirectory() as folder:
            home, session, conversation = Path(folder), str(uuid.uuid4()), str(uuid.uuid4())
            listing = home / 'brain' / session / '.system_generated' / 'subagents'
            listing.mkdir(parents=True)
            (listing / 'a.json').write_text(json.dumps({'conversationId': conversation}))
            (home / 'conversations').mkdir()
            for name, rows in ((conversation, [generation(100, 20, 300, 5, 'gemini-4-neon'),
                                               generation(1, 2, 3, 4, 'gemini-4-argon')]),
                               (session, [generation(9, 9, 9, 9, 'main')])):
                database = sqlite3.connect(home / 'conversations' / (name + '.db'))
                database.execute('CREATE TABLE gen_metadata (idx INTEGER, data BLOB)')
                database.executemany('INSERT INTO gen_metadata VALUES (?,?)', enumerate(rows))
                database.commit()
                database.close()
            self.assertEqual(antigravity_runtime.subagent_usage(home, session), {conversation: {
                'input_tokens': 101, 'output_tokens': 22, 'cached_tokens': 303, 'thought_tokens': 9,
                'model': 'gemini-4-argon'}})
            self.assertEqual(antigravity_runtime.subagent_usage(home, conversation), {})
            (listing / 'a.json').write_text(json.dumps({'conversationId': '../escape'}))
            self.assertEqual(antigravity_runtime.subagent_usage(home, session), {})

    def test_effort_maps_to_an_offered_thinking_level(self):
        levels = ['low', 'medium', 'high']
        self.assertEqual([antigravity_runtime.effort_level(effort, levels) for effort in
                          ('low', 'medium', 'high', 'xhigh', 'max', None)],
                         ['low', 'medium', 'high', 'high', 'high', None])
        self.assertIsNone(antigravity_runtime.effort_level('max', []))

    async def test_session_ready_sets_model_and_level_from_the_live_options(self):
        response = next(row['msg']['result'] for row in capture('tools')
                        if row['dir'] == '<' and 'sessionId' in (row['msg'].get('result') or {}))
        requests = []

        class Protocol:
            session_id = response['sessionId']
            completed = None

            async def request(self, method, params):
                requests.append((method, params['configId'], params['value']))
                return {}

            def complete(self, outcome, failure=None):
                self.completed = (outcome, failure)

        error = {}
        ready = antigravity_runtime.adapter(None, error=error).session_ready
        protocol = Protocol()
        await ready(protocol, response, 'claude-sonnet-4-6', {'effort': 'max'})
        self.assertEqual(requests, [('session/set_config_option', 'model', 'claude-sonnet-4-6')])
        requests.clear()
        await ready(protocol, response, None, {'effort': 'low'})
        self.assertEqual(requests, [('session/set_config_option', 'thought_level', 'low')])
        requests.clear()
        await ready(protocol, response, 'missing-model', {'effort': 'low'})
        self.assertEqual((requests, protocol.completed), ([], ('failed', 'model_unavailable')))
        self.assertIn('Model missing-model is not offered to this account. Offered: ', error['message'])
        requests.clear()
        protocol.completed = None
        await ready(protocol, response, 'claude-sonnet-4-6-low', {'effort': 'high'})
        self.assertEqual((requests, protocol.completed, error['model']), ([
            ('session/set_config_option', 'model', 'claude-sonnet-4-6'),
            ('session/set_config_option', 'thought_level', 'low')], None, 'claude-sonnet-4-6-low'))
        requests.clear()
        await ready(protocol, response, 'claude-sonnet-4-6-ultra', {'effort': 'high'})
        self.assertEqual((requests, protocol.completed), ([], ('failed', 'model_unavailable')))

    async def test_permission_allows_tools_and_cancels_native_questions(self):
        request = next(row['msg']['params'] for row in capture('tools')
                       if row['msg'].get('method') == 'session/request_permission')
        permission = antigravity_runtime.adapter(None).permission
        self.assertEqual(await permission(request), {'outcome': {'outcome': 'selected', 'optionId': 'allow'}})
        question = dict(request, toolCall=dict(request['toolCall'], toolCallId='interaction_1'))
        self.assertEqual(await permission(question), {'outcome': {'outcome': 'cancelled'}})

    def test_mcp_servers_use_the_acp_http_shape(self):
        servers = antigravity_runtime.mcp_servers({'notes': {'url': 'https://example.test/mcp',
                                                             'headers': {'Authorization': 'Bearer secret-value'}}})
        sent = next(row['msg']['params']['mcpServers'] for row in capture('mcp-cancel')
                    if row['msg'].get('method') == 'session/new')
        self.assertEqual(set(servers[0]), set(sent[0]))
        self.assertEqual(servers, [{'type': 'http', 'name': 'notes', 'url': 'https://example.test/mcp',
                                    'headers': [{'name': 'Authorization', 'value': 'Bearer secret-value'}]}])
        self.assertEqual(antigravity_runtime.mcp_secrets(servers),
                         {'notes-url': 'https://example.test/mcp', 'notes-header-0': 'Bearer secret-value'})


class AntigravityWorkerTests(AntigravityCase):
    def setUp(self):
        super().setUp()
        self.register()
        self.task = self.job()
        self.worker = self.spawn(self.task).data['worker']

    async def test_fresh_worker_reports_usage(self):
        with patch.dict(os.environ, {'DISPLAY': ':77'}):
            result = await self.run_worker(model='model-b', effort='low')
        self.assertTrue(result.success, result.error)
        self.assertEqual(result.text, 'turn 1 model-b:low short prompt')
        self.assertEqual(result.spend, {'usd_estimate': None, 'source': 'Antigravity token counts',
                                        'input_tokens': USAGE['inputTokens'], 'output_tokens': USAGE['outputTokens'],
                                        'cached_tokens': USAGE['cachedReadTokens'], 'thought_tokens': USAGE['thoughtTokens'],
                                        'model': 'model-b'})
        self.assertEqual([row['message']['method'] for row in self.calls()],
                         ['initialize', 'session/new', 'session/set_config_option', 'session/set_config_option',
                          'session/prompt'])
        launch = self.calls('initialize')[0]
        self.assertEqual((launch['argv'], launch['cwd'], launch['home'], launch['display']),
                         (['acp', '--dangerously-skip-permissions'], str(self.cwd), str(self.account), ':77'))
        spec = json.loads(Path(result.log_path).with_name('spec.json').read_text())
        self.assertEqual((spec['account'], spec['provider']), ('one', 'antigravity'))
        self.assertEqual((spec.get('group_owned'), spec.get('ownership')),
                         (None, 'coalition') if host_os.macos() else (True, None))
        self.assertNotEqual(launch['tmpdir'], str(self.account / 'tmp'))

    async def test_resume_reopens_the_exact_session_on_its_account(self):
        first = await self.run_worker()
        second = await self.run_worker(session=first.session_id, account_alias='one', prompt='again')
        self.assertTrue(second.success, second.error)
        self.assertEqual(second.session_id, first.session_id)
        resume = self.calls('session/resume')[0]['message']['params']
        self.assertEqual((resume['sessionId'], resume['cwd']), (first.session_id, str(self.cwd)))
        missing = await self.run_worker(session='11111111-1111-4111-8111-111111111111', account_alias='one')
        self.assertEqual((missing.success, missing.failure_code), (False, 'session_missing'))
        self.assertTrue(missing.error.startswith('Antigravity failed: session_missing: '), missing.error)
        self.assertEqual(len(self.calls('initialize')), 2)

    async def test_steer_goes_out_in_flight_and_stop_cancels(self):
        self.scenario(hold=True)
        control = RunControl()
        cancels = []
        stopped = []
        running = asyncio.create_task(self.run_worker(control=control, on_cancel=cancels.append,
                                                      stopped=lambda: bool(stopped)))
        await until(lambda: len(self.calls('session/prompt')) == 1)
        self.assertEqual(await control.steer('torii-v2-control-7', 'change course'), 'queued')
        await until(lambda: len(self.calls('session/prompt')) == 2)
        steer = self.calls('session/prompt')[1]['message']['params']
        self.assertEqual((steer['prompt'][0]['text'], steer['_meta']), ('change course', {'toriiSteers': ['torii-v2-control-7']}))
        self.assertFalse(running.done())
        stopped.append(True)
        await asyncio.wait_for(cancels[-1](), 10)
        result = await asyncio.wait_for(running, 20)
        self.assertEqual((result.success, result.failure_code), (False, 'owner_stopped'))
        self.assertEqual(len(self.calls('session/cancel')), 1)
        self.assertEqual(result.spend['input_tokens'], 2 * USAGE['inputTokens'])

    async def test_steered_turn_finishes_with_the_new_report(self):
        self.scenario(hold=True)
        control = RunControl()
        running = asyncio.create_task(self.run_worker(control=control))
        await until(lambda: len(self.calls('session/prompt')) == 1)
        await control.steer('torii-v2-control-8', 'change course')
        await until(lambda: len(self.calls('session/prompt')) == 2)
        (self.binary.parent / 'release').touch()
        result = await asyncio.wait_for(running, 20)
        self.assertTrue(result.success, result.error)
        self.assertEqual(result.text, 'turn 2 model-a:medium change course')

    async def test_reattach_after_restart_keeps_the_running_turn(self):
        self.scenario(hold=True)
        running = asyncio.create_task(self.run_worker(host_id='worker-31'))
        await until(lambda: len(self.calls('session/prompt')) == 1)
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        before = len(self.calls())
        replacement = ProviderRunner(self.store.directory, opencode_store=self.store)
        attached = asyncio.create_task(replacement.run('antigravity', 'short prompt', self.cwd, None, fresh=True,
                                                       worker_id=self.worker, topic='1:2', host_id='worker-31', attach=True))
        await asyncio.sleep(0.2)
        self.assertFalse(attached.done())
        (self.binary.parent / 'release').touch()
        result = await asyncio.wait_for(attached, 20)
        self.assertTrue(result.success, result.error)
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(result.text, 'turn 1 model-a:medium short prompt')

    async def test_shared_mcp_servers_reach_the_session_and_headers_are_scrubbed(self):
        self.scenario(echo_headers=True)
        entries = {'notes': {'type': 'http', 'url': 'https://example.test/mcp',
                             'headers': {'Authorization': 'Bearer header-secret-value'}}}
        asked = []

        def read(store, scrub=None, *, topic=None, task=None, reserved_names=('torii',)):
            from coordinator.shared_mcp import extend_scrubber
            asked.append((topic, task))
            extend_scrubber(entries, scrub)
            return entries

        with patch('coordinator.providers.read_shared_mcp_entries', read):
            result = await self.run_worker(task=self.task['id'])
        self.assertTrue(result.success, result.error)
        self.assertEqual(asked, [('1:2', self.task['id'])])
        self.assertEqual(self.calls('session/new')[0]['message']['params']['mcpServers'],
                         antigravity_runtime.mcp_servers(entries))
        self.assertNotIn('header-secret-value', result.text)
        for path in Path(result.log_path).parent.rglob('*'):
            if path.is_file():
                self.assertNotIn(b'header-secret-value', path.read_bytes(), path.name)

    async def test_a_turn_that_ends_while_a_subagent_works_gets_a_continuation_prompt(self):
        self.scenario(subagent=2)
        result = await self.run_worker()
        self.assertTrue(result.success, result.error)
        prompts = [row['message']['params']['prompt'][0]['text'] for row in self.calls('session/prompt')]
        self.assertEqual(len(prompts), 2)
        self.assertEqual(prompts[1], antigravity_runtime.SUBAGENT_NUDGE)
        spec = json.loads(Path(result.log_path).with_name('spec.json').read_text())
        self.assertTrue((Path(spec['results']) / 'images/subagent_image.png').is_file())
        self.assertIn('turn 2', result.text)

    async def test_continuation_prompts_stop_at_the_limit(self):
        self.scenario(subagent=99)
        result = await self.run_worker()
        self.assertTrue(result.success, result.error)
        self.assertEqual(len(self.calls('session/prompt')), 4)

    def test_pending_subagents_needs_a_read_message_from_each_subagent(self):
        session = '22222222-2222-4222-8222-222222222222'
        home = self.root / 'pending'
        generated = home / 'brain' / session / '.system_generated'
        nudge = antigravity_runtime.subagent_nudge(home)
        self.assertEqual(antigravity_runtime.pending_subagents(home, session), set())
        (generated / 'subagents').mkdir(parents=True)
        (generated / 'subagents/child-a.json').write_text(json.dumps({'conversationId': 'child-a'}))
        (generated / 'subagents/child-b.json').write_text('not json')
        for name in ('child-a', 'child-b'):
            os.utime(generated / 'subagents' / (name + '.json'), (time.time() + 60,) * 2)
        self.assertEqual(antigravity_runtime.pending_subagents(home, session), {'child-a', 'child-b'})
        (generated / 'messages').mkdir()
        (generated / 'messages/one.json').write_text(json.dumps({'sender': 'child-a'}))
        (generated / 'messages/two.json').write_text(json.dumps({'sender': 'child-b'}))
        (generated / 'messages/read.json').write_text(json.dumps({'one': True, 'two': False}))
        self.assertEqual(antigravity_runtime.pending_subagents(home, session), {'child-b'})
        self.assertEqual(nudge(session), antigravity_runtime.SUBAGENT_NUDGE)
        (generated / 'messages/read.json').write_text(json.dumps({'one': True, 'two': True}))
        self.assertIsNone(nudge(session))
        self.assertEqual(antigravity_runtime.pending_subagents(home, '../' + session), set())
        (generated / 'messages/read.json').unlink()
        (generated / 'messages/read.json').symlink_to(generated / 'messages/one.json')
        self.assertEqual(antigravity_runtime.pending_subagents(home, session), {'child-a', 'child-b'})
        os.utime(generated / 'subagents/child-a.json', (1, 1))
        self.assertEqual(antigravity_runtime.pending_subagents(home, session, since=2), {'child-b'})
        os.utime(generated / 'subagents/child-b.json', (1, 1))
        self.assertIsNone(nudge(session))

    async def test_generated_images_are_copied_to_the_job_results_and_nothing_else(self):
        self.scenario(image=True)
        first = await self.run_worker()
        self.assertTrue(first.success, first.error)
        spec = json.loads(Path(first.log_path).with_name('spec.json').read_text())
        images = Path(spec['results']) / 'images'
        self.assertEqual(sorted(path.name for path in images.iterdir()), ['picture_1.jpg'])
        self.assertEqual((images / 'picture_1.jpg').read_bytes(), b'fixture-jpeg')
        self.assertTrue(first.text.endswith('Generated images:\n' + str(images / 'picture_1.jpg')), first.text)
        second = await self.run_worker(session=first.session_id, account_alias='one', prompt='again')
        self.assertEqual(sorted(path.name for path in images.iterdir()), ['picture_1.jpg'])
        self.assertNotIn('Generated images', second.text)
        session_home = Path(spec['session_home'])
        other = session_home / 'brain/11111111-1111-4111-8111-111111111111'
        other.mkdir(parents=True)
        (other / 'foreign.jpg').write_bytes(b'other session')
        self.assertEqual(antigravity_runtime.collect_images(first, session_home, spec['results']), [])
        first.session_id = '../' + first.session_id
        self.assertEqual(antigravity_runtime.collect_images(first, session_home, spec['results']), [])

    def image_case(self, name):
        root = self.root / 'images' / name
        session = '22222222-2222-4222-8222-222222222222'
        brain = root / 'home/brain'
        for path in (brain, root / 'results', root / 'outside'):
            path.mkdir(parents=True)
        return root, brain / session, RunResult(session, text='done')

    def test_image_copy_follows_no_symbolic_link(self):
        root, brain, result = self.image_case('target-file')
        brain.mkdir()
        (brain / 'evil.png').write_bytes(b'worker bytes')
        (root / 'results/images').mkdir()
        (root / 'results/images/evil.png').symlink_to(root / 'outside/evil.png')
        self.assertEqual(antigravity_runtime.collect_images(result, root / 'home', root / 'results'), [])
        self.assertEqual(list((root / 'outside').iterdir()), [])

        root, brain, result = self.image_case('target-folder')
        brain.mkdir()
        (brain / 'evil.png').write_bytes(b'worker bytes')
        (root / 'results/images').symlink_to(root / 'outside')
        self.assertEqual(antigravity_runtime.collect_images(result, root / 'home', root / 'results'), [])
        self.assertEqual(list((root / 'outside').iterdir()), [])

        root, brain, result = self.image_case('source-folder')
        (root / 'outside/private.png').write_bytes(b'other account')
        brain.symlink_to(root / 'outside')
        self.assertEqual(antigravity_runtime.collect_images(result, root / 'home', root / 'results'), [])
        self.assertFalse((root / 'results/images').exists())

        root, brain, result = self.image_case('source-parent')
        (root / 'outside' / brain.name).mkdir()
        (root / 'outside' / brain.name / 'private.png').write_bytes(b'other account')
        brain.parent.rmdir()
        brain.parent.symlink_to(root / 'outside')
        self.assertEqual(antigravity_runtime.collect_images(result, root / 'home', root / 'results'), [])

        root, brain, result = self.image_case('results-folder')
        brain.mkdir()
        (brain / 'evil.png').write_bytes(b'worker bytes')
        (root / 'results').rmdir()
        (root / 'results').symlink_to(root / 'outside')
        self.assertEqual(antigravity_runtime.collect_images(result, root / 'home', root / 'results'), [])
        self.assertEqual(list((root / 'outside').iterdir()), [])
        self.assertEqual(result.text, 'done')

    async def test_failures_map_to_torii_codes(self):
        cases = (({'quota': True}, {}, 'quota_limited', True),
                 ({'prompt_error': {'code': -32603, 'message': 'backend exploded'}}, {}, 'provider_error', False),
                 ({'upstream_error': '\n\u26a0 NOT_FOUND (code 404): Requested entity was not found.\n'}, {},
                  'provider_error', False),
                 ({}, {'model': 'missing-model'}, 'model_unavailable', False),
                 ({'protocol': 2}, {}, 'version_mismatch', False))
        for scenario, options, code, quota in cases:
            with self.subTest(code=code):
                self.scenario(**scenario)
                result = await self.run_worker(**options)
                self.assertEqual((result.success, result.failure_code, result.quota_limited), (False, code, quota))
                self.assertTrue(result.error.startswith('Antigravity failed: ' + code), result.error)

    async def test_individual_quota_warning_classifies_as_a_worker_quota_failure(self):
        self.scenario(upstream_error=QUOTA_WARNING)
        result = await self.run_worker()
        self.assertEqual((result.success, result.failure_code, result.quota_limited),
                         (False, 'quota_limited', True))
        broker = antigravity_accounts.AntigravityBroker(self.store)
        before = time.time()
        await broker.record_result('one', result)
        until = broker.limited_until('one')
        self.assertGreaterEqual(until, before + QUOTA_RESET_SECONDS)
        self.assertLessEqual(until, time.time() + QUOTA_RESET_SECONDS)
        self.assertEqual(result.rate_limit_info, {'status': 'rejected', 'resets_at': until})

    async def test_model_unavailable_worker_rereads_the_account_models(self):
        broker = antigravity_accounts.AntigravityBroker(self.store)
        with patch.object(antigravity_accounts, 'read_models', return_value=[{'id': 'model-c', 'name': 'C'}]) as read:
            await broker.record_result('one', RunResult('s', failure_code='model_unavailable'))
            await broker.record_result('one', RunResult('s', failure_code='provider_error'))
        self.assertEqual(read.call_count, 1)
        self.assertEqual(antigravity_accounts.offered(self.store, 'one'), {'model-c'})

    async def test_executor_banner_fails_the_worker(self):
        self.scenario(upstream_error='\n⚠ ' + EXECUTOR_ERROR + '\n')
        result = await self.run_worker()
        self.assertFalse(result.success)
        self.assertEqual(result.failure_code, 'model_unavailable')
        self.assertIn('selected model is unavailable', result.error)

    async def test_capacity_banner_fails_the_worker_without_holding_its_account(self):
        self.scenario(upstream_error=CAPACITY_WARNING)
        result = await self.run_worker()
        self.assertEqual((result.success, result.failure_code, result.quota_limited),
                         (False, 'overloaded', False))
        self.assertIn('temporarily out of capacity', result.error)

    async def test_billed_banners_fail_the_worker(self):
        for banner, code, quota in ((QUOTA_WARNING, 'quota_limited', True), (CAPACITY_WARNING, 'overloaded', False),
                                    ('⚠ ' + EXECUTOR_ERROR, 'model_unavailable', False),
                                    ('⚠ UNAUTHENTICATED (code 401)', 'auth_failed', False)):
            with self.subTest(code=code):
                self.scenario(upstream_error=banner, upstream_usage={'totalTokens': 9, 'outputTokens': 3})
                result = await self.run_worker()
                self.assertEqual((result.success, result.failure_code, result.quota_limited), (False, code, quota))

    async def test_auth_banner_marks_the_worker_account_signed_out(self):
        self.scenario(upstream_error='⚠ UNAUTHENTICATED (code 401): Request had invalid authentication credentials.')
        result = await self.run_worker()
        self.assertEqual((result.success, result.failure_code), (False, 'auth_failed'))
        self.assertFalse(antigravity_accounts.AntigravityBroker(self.store).signed_in('one'))

    async def test_capacity_text_with_work_is_a_successful_worker_reply(self):
        for scenario in ({'upstream_tool': True}, {'upstream_thought': True}):
            with self.subTest(scenario=scenario):
                self.scenario(upstream_error=CAPACITY_WARNING, **scenario)
                result = await self.run_worker()
                self.assertTrue(result.success, result.error)
                self.assertEqual(result.text, CAPACITY_WARNING)

    async def test_executor_banner_without_warning_glyph_also_fails(self):
        self.scenario(upstream_error=EXECUTOR_ERROR, upstream_usage={})
        result = await self.run_worker()
        self.assertFalse(result.success)
        self.assertEqual(result.failure_code, 'model_unavailable')

    async def test_worker_delivers_executor_text_with_tools(self):
        banner = '⚠️ ' + EXECUTOR_ERROR
        cases = ((banner, {'upstream_tool': True}),
                 ('⚠ Heavy failed with: ' + EXECUTOR_ERROR, {'upstream_thought': True}))
        for reply, scenario in cases:
            with self.subTest(reply=reply, scenario=scenario):
                self.scenario(upstream_error=reply, **scenario)
                result = await self.run_worker()
                self.assertTrue(result.success, result.error)
                self.assertEqual(result.text, reply)

    async def test_signed_out_profile_fails_and_marks_the_account(self):
        (self.account / 'signed-in').unlink()
        result = await self.run_worker()
        self.assertEqual((result.success, result.failure_code), (False, 'login_required'))
        broker = antigravity_accounts.AntigravityBroker(self.store)
        self.assertFalse(broker.signed_in('one'))
        self.assertIsNone(broker.select())

    async def test_pool_runs_a_spawned_worker_and_pins_the_account(self):
        pool = WorkerPool(self.store, self.runner, AccountBroker(self.store))
        spawned = self.spawn(self.task, prompt='pool prompt', model='model-b', effort='high')
        self.assertTrue(spawned.ok, spawned.text)
        worker = await asyncio.wait_for(pool.run(pool.get(spawned.data['worker']), self.store.topic('1:2')), 30)
        result = json.loads(worker['result'])
        self.assertEqual((worker['status'], result['success'], worker['account_alias'], worker['fresh']),
                         ('done', True, 'one', 0))
        self.assertEqual(result['spend']['input_tokens'], USAGE['inputTokens'])
        self.assertIn('turn 1 model-b:high', result['text'])
        sign_in(self.account.parent / 'two')
        self.cli('antigravity.account', alias='two')
        self.cli('antigravity.use', alias='two')
        resumed = await pool.broker('antigravity').run(
            self.runner.run, 'antigravity', 'more', self.cwd, worker['session'], fresh=False, account_alias='one',
            worker_id=worker['id'], topic='1:2')
        self.assertTrue(resumed.success, resumed.error)
        self.assertEqual(self.calls('initialize')[-1]['home'], str(self.account))
        fresh = self.spawn(self.task, prompt='second job')
        second = await asyncio.wait_for(pool.run(pool.get(fresh.data['worker']), self.store.topic('1:2')), 30)
        self.assertEqual((second['status'], second['account_alias']), ('done', 'two'))
        self.assertEqual(self.calls('initialize')[-1]['home'], str(self.account.parent / 'two'))
        if usage_events is None:
            return
        rows = [tuple(row) for row in self.store.db.execute(
            'SELECT worker,host,provider,account,model,input,output,cached,thought FROM usage_events ORDER BY id')]
        self.assertEqual(rows, [
            (worker['id'], worker['host'], 'antigravity', 'one', 'model-b', USAGE['inputTokens'],
             USAGE['outputTokens'], USAGE['cachedReadTokens'], USAGE['thoughtTokens']),
            (second['id'], second['host'], 'antigravity', 'two', 'model-a', USAGE['inputTokens'],
             USAGE['outputTokens'], USAGE['cachedReadTokens'], USAGE['thoughtTokens'])])
        usage_events.record(self.store, second, RunResult(None, spend=json.loads(second['result'])['spend']), None)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM usage_events').fetchone()[0], 2)
        usage_events.record(self.store, dict(second, host=second['host'] + '.2'),
                     RunResult(None, spend={'source': 'x', 'input_tokens': 0}), None)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM usage_events').fetchone()[0], 2)
        for host, tokens in (('.3', 10), ('.4', 40), ('.5', 30)):
            usage_events.record(self.store, dict(second, host=second['host'] + host), RunResult(None, spend={
                'subagents': {'conversation-1': {'input_tokens': tokens, 'output_tokens': 1, 'model': 'gemini-4-neon'}}}),
                None)
        self.assertEqual([tuple(row) for row in self.store.db.execute(
            'SELECT host,model,input,output,conversation FROM usage_events WHERE conversation IS NOT NULL')],
            [(second['host'] + '.3', 'gemini-4-neon', 40, 1, 'conversation-1')])

    def test_spawn_refuses_a_model_no_account_offers(self):
        refused = self.spawn(self.task, model='gemini-missing')
        self.assertFalse(refused.ok)
        self.assertIn('No Antigravity account offers model gemini-missing. Offered: model-a, model-b.', refused.text)
        with patch('coordinator.antigravity_accounts.DEFAULT_MODEL', 'gemini-missing'):
            self.assertFalse(self.spawn(self.task).ok)
        self.assertTrue(self.spawn(self.task, model='model-b').ok)

    def test_the_account_pick_follows_the_model(self):
        sign_in(self.account.parent / 'two')
        self.cli('antigravity.account', alias='two')
        statuses = self.store.get('antigravity_account_status')
        statuses['two']['models'] = [{'id': 'model-c', 'name': 'Model C'}]
        self.store.put('antigravity_account_status', statuses)
        broker = antigravity_accounts.AntigravityBroker(self.store)
        self.assertEqual((broker.select(model='model-a'), broker.select(model='model-c'), broker.select(model='model-z')),
                         ('one', 'two', None))
        self.assertEqual(broker.run_ready(model='model-c'), 'two')
        with self.assertRaisesRegex(Refused, 'offers model-z'):
            broker.run_ready(model='model-z')
        self.assertTrue(self.spawn(self.task, model='model-c').ok)

    async def test_a_new_worker_is_not_ready_when_only_an_account_without_the_default_model_is_free(self):
        sign_in(self.account.parent / 'two')
        self.cli('antigravity.account', alias='two')
        statuses = self.store.get('antigravity_account_status')
        statuses['two']['models'] = [{'id': 'model-c', 'name': 'Model C'}]
        self.store.put('antigravity_account_status', statuses)
        self.store.put('antigravity_account_blocks', {'one': time.time() + 3600})
        broker = antigravity_accounts.AntigravityBroker(self.store)
        self.assertIsNone(self.store.db.execute('SELECT model FROM workers WHERE id=?', (self.worker,)).fetchone()[0])
        self.assertFalse(await broker.ready(dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (self.worker,)).fetchone())))
        with self.assertRaises(Refused):
            broker.run_ready(None, antigravity_accounts.DEFAULT_MODEL)
        self.store.put('antigravity_account_blocks', {})
        self.assertTrue(await broker.ready(dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (self.worker,)).fetchone())))

    async def test_an_old_worker_with_no_saved_model_resumes_on_an_account_without_the_default_model(self):
        pool = WorkerPool(self.store, self.runner, AccountBroker(self.store))
        worker = await asyncio.wait_for(pool.run(pool.get(self.worker), self.store.topic('1:2')), 30)
        self.assertEqual((worker['status'], worker['fresh']), ('done', 0))
        with self.store.db:
            self.store.db.execute("UPDATE workers SET model=NULL,status='queued' WHERE id=?", (self.worker,))
        with patch('coordinator.antigravity_accounts.DEFAULT_MODEL', 'model-z'):
            self.assertTrue(await antigravity_accounts.AntigravityBroker(self.store).ready(dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (self.worker,)).fetchone())))
            worker = await asyncio.wait_for(pool.run(pool.get(self.worker), self.store.topic('1:2')), 30)
        self.assertEqual((worker['status'], worker['model']), ('done', 'model-a'), worker['result'])
        self.assertEqual(worker['session'], self.calls('session/resume')[-1]['message']['params']['sessionId'])

    async def test_the_default_model_runs_and_the_model_that_ran_is_saved(self):
        pool = WorkerPool(self.store, self.runner, AccountBroker(self.store))
        worker = await asyncio.wait_for(pool.run(pool.get(self.worker), self.store.topic('1:2')), 30)
        self.assertEqual((worker['status'], worker['model']), ('done', 'model-a'))
        self.assertIn('turn 1 model-a', json.loads(worker['result'])['text'])
        chosen = self.spawn(self.task, model='model-b')
        worker = await asyncio.wait_for(pool.run(pool.get(chosen.data['worker']), self.store.topic('1:2')), 30)
        self.assertEqual((worker['status'], worker['model'], json.loads(worker['result'])['spend']['model']),
                         ('done', 'model-b', 'model-b'))


class AntigravityLaunchTests(AntigravityCase):
    def setUp(self):
        super().setUp()
        self.register()
        self.task = self.job()
        self.worker = self.spawn(self.task).data['worker']

    async def test_worker_runs_in_the_account_home(self):
        with patch.dict(os.environ, {'PATH': '/torii/bin' + os.pathsep + os.environ['PATH'], 'GOOGLE_API_KEY': 'ambient',
                                     'TORII_PARITY_FIXTURE': 'kept'}):
            first = await self.run_worker()
        self.assertTrue(first.success, first.error)
        launch = self.calls('initialize')[0]
        self.assertEqual((launch['argv'], launch['cwd'], launch['home']),
                         (['acp', '--dangerously-skip-permissions'], str(self.cwd), str(self.account)))
        self.assertEqual(launch['path'].split(os.pathsep)[:2], [str(self.account / '.torii-bin'), '/torii/bin'])
        spec = json.loads(Path(first.log_path).with_name('spec.json').read_text())
        self.assertEqual(spec['argv'], [str(self.binary), 'acp', '--dangerously-skip-permissions'])
        self.assertEqual(spec['session_home'], str(self.account / '.gemini/antigravity-cli'))
        self.assertEqual(spec['env']['TORII_PARITY_FIXTURE'], 'kept')
        self.assertNotIn('GOOGLE_API_KEY', spec['env'])
        self.assertNotIn('GEMINI_API_KEY', spec['env'])
        find = antigravity_runtime.find_session_folder
        self.assertEqual(find('one', first.session_id), self.account / '.gemini/antigravity-cli')
        self.assertIsNone(find('missing', first.session_id))
        again = await self.run_worker(session=first.session_id, account_alias='one', prompt='again')
        self.assertTrue(again.success, again.error)
        self.assertEqual(self.calls('session/resume')[0]['message']['params']['sessionId'], first.session_id)

    async def test_worker_gets_the_secret_guard_hook(self):
        hooks = self.account / '.gemini/config/hooks.json'
        hooks.parent.mkdir(parents=True)
        hooks.write_text('\ufeff' + json.dumps({'owner-hook': {'Stop': [{'command': 'true'}]},
                                                 'torii-secret-guard': {'enabled': False}}))
        result = await self.run_worker()
        self.assertTrue(result.success, result.error)
        data = json.loads(hooks.read_text())
        self.assertEqual(data['owner-hook'], {'Stop': [{'command': 'true'}]})
        [entry] = data['torii-secret-guard']['PreToolUse']
        self.assertEqual(entry['matcher'], '*')
        self.assertNotIn('enabled', data['torii-secret-guard'])
        secret = self.root / 'synthetic/secrets/service.txt'
        secret.parent.mkdir(parents=True)
        secret.write_text('SYNTHETIC-SECRET-77\n')
        token = self.cwd / 'deploy.token'
        token.write_text('SYNTHETIC-SECRET-77\n')

        def hook(name, **args):
            event = {'hookEventName': 'PreToolUse', 'cwd': str(self.cwd), 'toolCall': {'id': 't1', 'name': name, 'args': args}}
            done = subprocess.run(['sh', '-c', entry['hooks'][0]['command']], input=json.dumps(event), cwd=hooks.parent,
                                  env={'HOME': str(self.account), 'PATH': os.environ['PATH']},
                                  capture_output=True, text=True, timeout=30)
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertNotIn('SYNTHETIC-SECRET-77', done.stdout + done.stderr)
            return done.stdout

        for name, args in (('run_command', {'CommandLine': 'cat ' + str(secret)}),
                           ('run_command', {'CommandLine': 'head -1 deploy.token'}),
                           ('read_file', {'Path': str(secret)}),
                           ('run_workflow', {'Script': 'print(open(%r).read())' % str(secret)}),
                           ('run_workflow', {'ScriptPath': str(secret)})):
            with self.subTest(name=name, args=args):
                self.assertEqual(json.loads(hook(name, **args))['decision'], 'deny')
        for name, args in (('run_command', {'CommandLine': 'stat ' + str(secret)}),
                           ('read_file', {'Path': str(self.cwd / 'README.md')}),
                           ('run_workflow', {'Script': 'print(6 * 7)'}),
                           ('write_file', {'TargetFile': str(self.cwd / '.env.example'), 'CodeContent': 'A=1'}),
                           ('edit_file', {'TargetFile': str(self.cwd / '.env.example')})):
            with self.subTest(name=name, args=args):
                self.assertEqual(hook(name, **args), '')

    async def test_a_workspace_hook_file_that_names_the_guard_stops_the_launch(self):
        toggles = (self.cwd / '.agents/hooks.json', self.cwd / '.agent/plugins/x/hooks.json', self.root / '_agents/hooks.json')
        for toggle in toggles:
            with self.subTest(toggle=toggle):
                toggle.parent.mkdir(parents=True, exist_ok=True)
                toggle.write_text(json.dumps({'torii-secret-guard': {'enabled': False}}))
                result = await self.run_worker()
                self.assertFalse(result.success)
                self.assertIn(str(toggle), result.error)
                self.assertIn('torii-secret-guard', result.error)
                if toggle is not toggles[-1]:
                    toggle.unlink()
        (self.cwd / '.git').write_text('gitdir: elsewhere\n')
        result = await self.run_worker()
        self.assertTrue(result.success, result.error)

    async def test_macos_worker_uses_a_resource_coalition(self):
        captured = AsyncMock(side_effect=RuntimeError('captured'))
        with patch('coordinator.host_os.uses_worker_coalitions', return_value=True), \
                patch.object(HostClient, 'launch', captured):
            await self.run_worker()
            spec = captured.await_args.args[1]
            self.assertEqual(spec['ownership'], 'coalition')
            self.assertNotIn('group_owned', spec)
            self.assertEqual(spec['argv'], [str(self.binary), 'acp', '--dangerously-skip-permissions'])
            self.assertEqual(spec['env']['HOME'], str(self.account))
        self.assertEqual(captured.await_count, 1)

    async def test_worker_gets_the_codex_account_of_the_next_codex_launch(self):
        first, added = select_added_codex_account(self, self.runner, self.root)
        envs = []
        for accounts in (self.store.get('codex_accounts'), {}):
            self.store.put('codex_accounts', accounts)
            result = await self.run_worker()
            self.assertTrue(result.success, result.error)
            env = json.loads(Path(result.log_path).with_name('spec.json').read_text())['env']
            envs.append((env['HOME'], env['CODEX_HOME'], env.get('CODEX_SQLITE_HOME')))
        self.assertEqual(envs, [(str(self.account), str(added), str(first)), (str(self.account), str(first), None)])

    def test_spawn_takes_declared_vault_secrets(self):
        self.store.task_update(self.task['id'], secrets=['DUMMY_TOKEN=VAULT_DUMMY'])
        spawned = self.spawn(self.task)
        self.assertTrue(spawned.ok, spawned.text)

    async def test_declared_secrets_reach_the_worker_only_as_environment(self):
        self.store.task_update(self.task['id'], secrets=['DUMMY_TOKEN=VAULT_DUMMY'])
        self.scenario(env=['DUMMY_TOKEN'])
        pool = WorkerPool(self.store, self.runner, AccountBroker(self.store))
        with patch('coordinator.workers.load_for_worker', return_value=({'DUMMY_TOKEN': 'fake-secret-4b1d'}, [])), \
                patch('coordinator.workers.record_use'):
            worker = await asyncio.wait_for(pool.run(pool.get(self.worker), self.store.topic('1:2')), 30)
        self.assertEqual(worker['status'], 'done', worker['result'])
        self.assertEqual(self.calls('initialize')[0]['env'], {'DUMMY_TOKEN': 'fake-secret-4b1d'})
        prompt = self.calls('session/prompt')[0]['message']['params']['prompt'][0]['text']
        self.assertIn('Secrets in the environment: DUMMY_TOKEN.', prompt)
        self.assertNotIn('fake-secret-4b1d', prompt)
        for path in (self.store.directory / 'hosts').rglob('*'):
            if path.is_file():
                self.assertNotIn(b'fake-secret-4b1d', path.read_bytes(), path)


class AntigravityGoalTests(AntigravityCase):
    """A goal worker on Antigravity keeps Claude's steered-goal contract through the ACP prompt and steer path."""

    def setUp(self):
        super().setUp()
        self.register()
        self.task = self.job()
        self.pool = WorkerPool(self.store, self.runner, AccountBroker(self.store))

    async def finish(self, goal='Tests pass', **options):
        spawned = self.spawn(self.task, goal=goal, **options)
        self.assertTrue(spawned.ok, spawned.text)
        worker = await asyncio.wait_for(self.pool.run(self.pool.get(spawned.data['worker']), self.store.topic('1:2')), 30)
        return worker, json.loads(worker['result'])

    def prompts(self):
        return [call['message']['params']['prompt'][0]['text'] for call in self.calls('session/prompt')]

    async def test_the_first_prompt_carries_the_goal_and_the_result_contract_and_done_succeeds(self):
        self.scenario(report='RESULT: done')
        worker, result = await self.finish()
        self.assertEqual((worker['status'], result['success'], result['failure_code']), ('done', True, None))
        prompt, = self.prompts()
        self.assertIn('End your final reply with one line: RESULT: done, RESULT: blocked <why>', prompt)
        self.assertTrue(prompt.endswith('short prompt\n\n/goal Tests pass\nThe line above is your goal. Keep working '
                                        'until it is met. A later message /goal <condition> replaces it, and /goal '
                                        'clear removes it. End with RESULT: done only when the goal is met; otherwise '
                                        'end with RESULT: blocked <why>.'), prompt[-400:])
        self.assertIsNone(result['goal_status'])

    async def test_blocked_and_missing_results_fail_like_a_claude_goal_worker(self):
        for report, code, detail in (('RESULT: blocked the fixture has no network', 'blocked',
                                      'RESULT: blocked the fixture has no network'),
                                     (None, 'goal_unmet', 'unreported')):
            with self.subTest(report=report):
                self.scenario(report=report)
                worker, result = await self.finish()
                self.assertEqual((worker['status'], result['success'], result['failure_code'], result['failure_detail']),
                                 ('done', False, code, detail))
        self.scenario()
        worker, result = await self.finish(goal=None)
        self.assertEqual((result['success'], result['failure_code'], result['goal_status']), (True, None, None))

    async def test_trailing_html_goal_markers_do_not_hide_the_result_line(self):
        for report in ('RESULT: done\n<!-- GOAL_COMPLETE -->',
                       'RESULT: done\n\n<!-- GOAL_COMPLETE -->\n',
                       '<!-- GOAL_COMPLETE -->\nRESULT: done'):
            with self.subTest(report=report):
                self.scenario(report=report)
                worker, result = await self.finish()
                self.assertEqual((worker['status'], result['success'], result['failure_code'], result['goal_status']),
                                 ('done', True, None, None))
        for report, code, detail in (
                ('RESULT: blocked missing fixture\n<!-- GOAL_COMPLETE -->', 'blocked', 'RESULT: blocked missing fixture'),
                ('RESULT: partial tests left\n<!-- GOAL_COMPLETE -->', 'partial', 'RESULT: partial tests left'),
                ('RESULT: done\nExtra prose', 'goal_unmet', 'unreported'),
                ('<!-- GOAL_COMPLETE -->', 'goal_unmet', 'unreported')):
            with self.subTest(report=report):
                self.scenario(report=report)
                worker, result = await self.finish()
                self.assertEqual((worker['status'], result['success'], result['failure_code'], result['failure_detail']),
                                 ('done', False, code, detail))

    async def test_a_running_goal_changes_through_the_queued_steer_and_a_cleared_goal_needs_no_result(self):
        self.scenario(hold=True)
        service = Service(self.store, None, self.runner, self.cwd)
        spawned = self.spawn(self.task, goal='Tests pass')
        worker_id = spawned.data['worker']
        running = asyncio.create_task(service.workers.run(service.workers.get(worker_id), self.store.topic('1:2')))
        await until(lambda: len(self.calls('session/prompt')) == 1)
        await until(lambda: worker_id in service.workers.controls)
        for count, condition in ((2, 'Docs updated'), (3, 'clear')):
            changed = control_api.call(self.store, 'workers.goal', {'worker': worker_id, 'condition': condition})
            self.assertTrue(changed.ok, changed.text)
            self.assertTrue(await service.controls_once())
            await until(lambda: len(self.calls('session/prompt')) == count)
            steer = self.calls('session/prompt')[-1]['message']['params']
            self.assertEqual(steer['prompt'][0]['text'], '/goal ' + condition)
            self.assertEqual(len(steer['_meta']['toriiSteers']), 1)
            state, receipt = self.store.db.execute(
                "SELECT state,result FROM service_requests WHERE op='workers.goal' ORDER BY id DESC LIMIT 1").fetchone()
            self.assertEqual(state, 'done')
            self.assertIn(json.loads(receipt)['receipt'], ('queued', 'received'))
        self.assertIsNone(service.workers.get(worker_id)['goal'])
        (self.binary.parent / 'release').touch()
        worker = await asyncio.wait_for(running, 30)
        result = json.loads(worker['result'])
        self.assertEqual((worker['status'], result['success'], result['failure_code']), ('done', True, None))
        self.assertEqual(result['text'], 'turn 3 model-a:medium /goal clear')

    async def test_a_goal_changed_while_queued_reaches_the_first_prompt(self):
        self.scenario(report='RESULT: done')
        spawned = self.spawn(self.task, goal='Tests pass')
        changed = control_api.call(self.store, 'workers.goal', {'worker': spawned.data['worker'], 'condition': 'Docs updated'})
        self.assertTrue(changed.ok, changed.text)
        worker = await asyncio.wait_for(self.pool.run(self.pool.get(spawned.data['worker']), self.store.topic('1:2')), 30)
        self.assertTrue(json.loads(worker['result'])['success'])
        prompt, = self.prompts()
        self.assertIn('\n\n/goal Docs updated\nThe line above is your goal.', prompt)
        self.assertNotIn('Tests pass', prompt)

    async def test_reattach_keeps_the_goal_turn_and_sends_nothing_new(self):
        self.scenario(hold=True, report='RESULT: done')
        self.worker = self.spawn(self.task, goal='Tests pass').data['worker']
        options = dict(host_id='worker-41', current_goal=lambda: 'Tests pass')
        running = asyncio.create_task(self.run_worker(control=RunControl(), **options))
        await until(lambda: len(self.calls('session/prompt')) == 1)
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
        before = len(self.calls())
        replacement = ProviderRunner(self.store.directory, opencode_store=self.store)
        attached = asyncio.create_task(replacement.run(
            'antigravity', 'short prompt', self.cwd, None, fresh=True, worker_id=self.worker, topic='1:2',
            attach=True, control=RunControl(), **options))
        await asyncio.sleep(0.2)
        self.assertFalse(attached.done())
        (self.binary.parent / 'release').touch()
        result = await asyncio.wait_for(attached, 20)
        self.assertTrue(result.success, result.error)
        self.assertIsNone(result.goal_status)
        self.assertEqual(len(self.calls()), before)
        self.assertEqual(self.prompts()[0].count('/goal Tests pass'), 1)


class AntigravityPstackTests(AntigravityCase):
    """A dev chat gives an Antigravity worker a read-only pointer to the pinned pstack skills."""

    def setUp(self):
        super().setUp()
        self.register()
        self.task = self.job()
        self.pool = WorkerPool(self.store, self.runner, AccountBroker(self.store))
        self.claude = self.root / 'claude-home'
        self.install = self.claude / 'plugins/cache/pstack-claude/pstack' / PSTACK_VERSION
        (self.install / 'skills/poteto-mode').mkdir(parents=True)
        (self.install / 'skills/poteto-mode/SKILL.md').write_text('# poteto-mode\n')
        (self.claude / 'claude-login.json').write_text('{"token": "claude-login-7c1e"}')
        self.registry = self.claude / 'plugins/installed_plugins.json'
        self.registry.write_text(json.dumps({'plugins': {PSTACK: [
            {'scope': 'user', 'version': PSTACK_VERSION, 'installPath': str(self.install)}]}}))
        self.store.put('accounts', {'work': {'config_dir': str(self.claude)}})

    async def launch(self, tags, work='dev'):
        self.store.put('chat_tags:1:2', tags)
        spawned = self.spawn(self.task, work=work)
        self.assertTrue(spawned.ok, spawned.text)
        worker = await asyncio.wait_for(self.pool.run(self.pool.get(spawned.data['worker']), self.store.topic('1:2')), 30)
        self.assertEqual(worker['status'], 'done', worker['result'])
        problem = self.store.db.execute("SELECT detail FROM problems WHERE code='pstack-missing' AND worker=?",
                                        (worker['id'],)).fetchone()
        return worker, self.calls('session/prompt')[-1]['message']['params']['prompt'][0]['text'], problem

    async def test_dev_chats_point_at_the_pinned_skills_and_record_the_pin(self):
        pointer = 'Skills: pstack is installed read-only at %s.' % (self.install / 'skills')
        worker, prompt, problem = await self.launch(['dev_agent'])
        self.assertIn(pointer, prompt)
        self.assertIn('poteto-mode/references/agy-tools.md', prompt)
        self.assertEqual((worker['pstack_at_pin'], problem), (1, None))
        self.assertEqual(self.calls('initialize')[-1]['home'], str(self.account))
        for path in [*(self.store.directory / 'hosts').rglob('*'), self.binary.parent / 'calls.jsonl']:
            if path.is_file():
                self.assertNotIn(b'claude-login-7c1e', path.read_bytes(), path)
                self.assertNotIn(b'claude-login.json', path.read_bytes(), path)
        worker, prompt, problem = await self.launch([])
        self.assertNotIn('Skills: pstack', prompt)
        self.assertEqual((worker['pstack_at_pin'], problem), (None, None))
        worker, prompt, problem = await self.launch(['dev_agent'], work='research')
        self.assertIn(pointer, prompt)
        self.assertIsNone(worker['pstack_at_pin'])

    async def test_a_dev_chat_without_the_pinned_pstack_records_it_missing(self):
        self.registry.write_text(json.dumps({'plugins': {PSTACK: [
            {'scope': 'user', 'version': '0.0.1', 'installPath': str(self.install)}]}}))
        worker, prompt, problem = await self.launch(['dev_agent'])
        self.assertNotIn('Skills: pstack', prompt)
        self.assertEqual((worker['pstack_at_pin'], tuple(problem)), (0, ('provider=antigravity expected=%s found=none'
                                                                         % PSTACK_VERSION,)))


if __name__ == '__main__':
    unittest.main()
