import asyncio
from argparse import Namespace
from contextlib import redirect_stdout
from io import StringIO
import itertools
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_api, mcp, policy, records_journal
from coordinator.controls import handle_control
from coordinator.extension import available
from coordinator.service import Service
from coordinator.store import Store
from tests.mcp_authority_support import grant
from tests.support import owner_request


CLOSING_CHAT_REFUSAL = 'This chat is closing or closed.'
class ControlApiTests(unittest.TestCase):
    def test_spawn_refuses_pending_steer(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        first = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'First', 'work': 'dev',
                                            'kind': 'general', 'message': owner_request(self.store, task['id'])})
        steer = self.call('workers.steer', {'worker': first.data['worker'], 'prompt': 'Continue'})
        self.assertTrue(steer.ok, steer.text)
        duplicate = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'First', 'work': 'dev',
                                                'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertTrue(duplicate.ok, duplicate.text)
        self.assertTrue(duplicate.data['existing'])
        result = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Second', 'work': 'dev',
                                             'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertFalse(result.ok)
        self.assertIn('steer', result.text.lower())
        other = self.store.task_create('1:2', 'Other', worktree=self.temp.name)
        self.assertTrue(self.call('workers.spawn', {'task': other['id'], 'provider': 'codex', 'prompt': 'Other',
                                                    'kind': 'general', 'message': owner_request(self.store, other['id'])}).ok)
        self.store.service_request_settle(steer.data['request'], 'done', {})
        self.assertTrue(self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'After',
                                                    'kind': 'general', 'message': owner_request(self.store, task['id'])}).ok)

    def test_pending_steer_only_blocks_dev_spawn_for_dev_worker(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        research = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Research',
                                               'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.call('workers.steer', {'worker': research.data['worker'], 'prompt': 'Continue'})
        dev = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Build', 'work': 'dev',
                                          'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertTrue(dev.ok, dev.text)
        self.call('workers.steer', {'worker': dev.data['worker'], 'prompt': 'Continue'})
        result = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'More research',
                                             'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertTrue(result.ok, result.text)

    def test_spawn_reports_shared_worktree_queue(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        first = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'First', 'work': 'dev',
                                            'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (first.data['worker'],))
        result = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Second', 'work': 'dev',
                                             'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertTrue(result.ok, result.text)
        self.assertIn(str(first.data['worker']), result.text)
        self.assertIn('worktree', result.text.lower())

    def test_records_push_needs_a_provider_and_a_fixed_install_name(self):
        self.assertFalse(self.call('records.sync', {'enabled': True, 'remote': '/private/one', 'install': 'alpha'}).ok)
        refused = self.call('records.sync', {'enabled': True, 'remote': 'https://gitlab.com/o/ledger.git', 'install': 'alpha'})
        self.assertIn('provider', refused.text)
        self.assertFalse(self.call('records.sync', {'enabled': True, 'remote': 'git@github.com:o/ledger.git'}).ok)
        self.assertFalse(self.call('records.sync', {'enabled': True, 'remote': 'git@github.com:o/ledger.git',
                                                    'install': 'Bad_Name'}).ok)
        result = self.call('records.sync', {'enabled': True, 'remote': 'git@github.com:o/ledger.git', 'install': 'alpha'})
        self.assertTrue(result.ok, result.text)
        data = self.call('settings.get').data
        self.assertEqual((data['records_sync'], data['records_sync_install']), (True, 'alpha'))
        self.assertTrue(self.call('records.sync', {'enabled': True, 'install': 'beta'}).ok)
        with self.store.db:
            self.store.put('records_sync_status', {'last_push': '2026-11-12T00:00:00Z'})
        refused = self.call('records.sync', {'enabled': True, 'install': 'gamma'})
        self.assertFalse(refused.ok)
        self.assertIn('fixed after the first push', refused.text)
        self.assertTrue(self.call('records.sync', {'enabled': True, 'install': 'beta'}).ok)
        from coordinator.controls import _status_card
        with self.store.db:
            self.store.put('records_sync_status', {'last_push': 'x', 'sha': 'a' * 40, 'ahead': 2, 'error': 'push failed: diverged'})
        card = _status_card(self.store, '1:2')
        self.assertIn('push to GitHub install/beta, ahead 2', card)
        self.assertIn('push failed: diverged', card)
        self.assertTrue(self.call('records.sync', {'enabled': False}).ok)
        self.assertFalse(self.call('settings.get').data['records_sync'])

    def test_invalid_parent_provider_names_all_accepted_providers(self):
        result = self.call('model.parent', {'topic': '1:2', 'provider': 'invalid', 'model': 'test-model'})
        self.assertFalse(result.ok, result.text)
        self.assertEqual(result.text, 'Send claude, codex or opencode for provider.')

    def test_parent_provider_kind_accepts_opencode_topic_bind_does_not(self):
        self.store.put('opencode_enabled', True)
        self.store.put('opencode_accounts', {'example-host': {'model': 'example-model'}})
        self.store.put('opencode_active_account', 'example-host')
        ctx = control_api.Context('cli', '1:2')
        for op, params in (
                ('model.parent', {'topic': '1:2', 'provider': 'opencode'}),
                ('topic.create', {'name': 'OpenCode', 'provider': 'opencode'})):
            with self.subTest(op=op):
                clean, problem = control_api.validate(self.store, control_api.BY_ID[op], params, ctx)
                self.assertIsNone(problem)
                self.assertEqual(clean['provider'], 'opencode')
        before = list(self.store.db.execute('SELECT * FROM topics'))
        result = self.call('topic.bind', {'topic': '1:2', 'cwd': self.temp.name, 'name': 'OpenCode',
                                         'provider': 'opencode', 'session': 'ses_imported'})
        self.assertFalse(result.ok, result.text)
        self.assertEqual(result.text, 'Send claude or codex for provider.')
        self.assertEqual(list(self.store.db.execute('SELECT * FROM topics')), before)

    def test_moved_home_chat_accepts_opencode(self):
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES('1:3',1,3,'new home',?,1)",
                                  (self.temp.name,))
            self.store.put('coordinator_session_topic', '1:2')
            self.store.put('coordinator_home_topic', '1:3')
            self.store.put('opencode_enabled', True)
            self.store.put('opencode_accounts', {'example-host': {'model': 'example-model'}})
            self.store.put('opencode_active_account', 'example-host')
        key = 'coordinator:1:3'
        queued_before = self.store.db.execute('SELECT count(*) FROM service_requests').fetchone()[0]
        result = self.call('model.parent', {'topic': '1:3', 'provider': 'opencode'})
        self.assertTrue(result.ok, result.text)
        self.assertEqual(self.store.get(key + '_selection')['provider'], 'opencode')
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM service_requests').fetchone()[0], queued_before)

    def test_c1_chat_picks_and_instructions_refuse_closing_or_closed_targets(self):
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'target',?,0)",
                              (self.temp.name,))
        message = self.store.message_save('1:2', 'owner', 'Change the target chat setting.')['id']
        for lifecycle_state in ('closing', 'closed'):
            for op in ('policy.chat', 'model.parent'):
                for action in ('set', 'clear'):
                    for source in ('cli', 'mcp'):
                        with self.subTest(lifecycle=lifecycle_state, op=op, action=action, source=source):
                            params = {'topic': '1:3'}
                            if action == 'set' and op == 'policy.chat':
                                params['append'] = 'Use Codex for research.'
                            elif action == 'set':
                                params.update(provider='codex', model='gpt-6-luna')
                            self._reset_chat_control(op, action, queue_existing=True)
                            self.store.put('topic_lifecycle:1:3', {'state': lifecycle_state, 'request': 1})
                            changes = self.store.db.total_changes
                            settings = [tuple(row) for row in self.store.db.execute(
                                'SELECT * FROM settings ORDER BY key')]
                            outbox = [dict(row) for row in self.store.db.execute('SELECT * FROM outbox ORDER BY id')]
                            result = self._chat_control_call(source, op, params, message)
                            if source == 'cli':
                                status, payload = result
                                self.assertEqual(status, 3)
                                self.assertEqual((payload['ok'], payload['op'], payload['kind'], payload['state'],
                                                  payload['text'], payload['data']),
                                                 (False, op, 'write', 'refused', CLOSING_CHAT_REFUSAL, None))
                            else:
                                self.assertTrue(result['isError'], result)
                                self.assertEqual(result['content'][0]['text'], CLOSING_CHAT_REFUSAL + '\n{}')
                            self.assertEqual(self.store.db.total_changes, changes + (1 if source == 'cli' else 2))
                            self.assertEqual(tuple(self.store.db.execute(
                                'SELECT op,state FROM cli_calls ORDER BY id DESC LIMIT 1').fetchone()),
                                             (op, 'refused'))
                            self.assertEqual([tuple(row) for row in self.store.db.execute(
                                'SELECT * FROM settings ORDER BY key')], settings)
                            self.assertEqual([dict(row) for row in self.store.db.execute(
                                'SELECT * FROM outbox ORDER BY id')], outbox)

    def test_mcp_chat_policy_appends_to_target_from_home_or_project(self):
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'target',?,1)",
                              (self.temp.name,))
        message = self.store.message_save('1:2', 'owner', 'Add a rule to the target chat.')['id']
        target = policy.chat_path(self.store, '1:3')
        target.parent.mkdir(parents=True)
        for home in ('1:2', '1:3'):
            with self.subTest(home=home):
                self.store.put('coordinator_home_topic', home)
                target.write_text('- Existing rule\n')
                result = self._chat_control_call('mcp', 'policy.chat', {'topic': '1:3', 'append': '- New rule'}, message)
                self.assertFalse(result['isError'], result)
                self.assertEqual(target.read_text(), '- Existing rule\n- New rule\n')
                self.assertFalse(policy.chat_path(self.store, '1:2').exists())

    def test_mcp_chat_policy_bullets_plain_rules_and_warns_near_the_cap(self):
        message = self.store.message_save('1:2', 'owner', 'Add rules to this chat.')['id']
        target = policy.chat_path(self.store, '1:2')
        target.parent.mkdir(parents=True)
        target.write_text('# Chat\n')
        for append in ('Plain rule', '* Starred rule', '## Heading', 'First line\nsecond line'):
            result = self._chat_control_call('mcp', 'policy.chat', {'topic': '1:2', 'append': append}, message)
            self.assertFalse(result['isError'], result)
            self.assertNotIn('Warning', result['content'][0]['text'])
        self.assertEqual(target.read_text(),
                         '# Chat\n- Plain rule\n* Starred rule\n## Heading\nFirst line\nsecond line\n')
        target.write_text('- ' + 'x' * 3190 + '\n')
        result = self._chat_control_call('mcp', 'policy.chat', {'topic': '1:2', 'append': 'Near cap'}, message)
        self.assertFalse(result['isError'], result)
        size = len(target.read_text())
        self.assertEqual(size, 3204)
        self.assertIn('Warning: chat rules are at 3204/4000 characters; trim superseded lines before appending more.',
                      result['content'][0]['text'])
        result = self._chat_control_call('mcp', 'policy.chat', {'topic': '1:2', 'append': 'y' * 800}, message)
        self.assertTrue(result['isError'], result)
        self.assertIn('Keep chat rules to 4000 characters.', result['content'][0]['text'])
        self.assertEqual(len(target.read_text()), size)

    def test_mcp_chat_policy_refuses_owner_message_from_target_chat(self):
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'target',?,1)",
                              (self.temp.name,))
        message = self.store.message_save('1:3', 'owner', 'Add a rule to this chat.')['id']
        result = self._chat_control_call('mcp', 'policy.chat', {'topic': '1:3', 'append': '- New rule'}, message)
        self.assertTrue(result['isError'], result)
        self.assertEqual(result['content'][0]['text'], 'The owner message came from another channel.\n{}')
        self.assertFalse(policy.chat_path(self.store, '1:3').exists())

    def test_mcp_chat_policy_refuses_disabled_unlinked_and_foreign_targets(self):
        self.store.db.executemany('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,?)', (
            ('1:3', 1, 3, 'disabled', self.temp.name, 0),
            ('1:4', 1, 4, 'unlinked', '', 1),
            ('2:3', 2, 3, 'foreign', self.temp.name, 1),
        ))
        message = self.store.message_save('1:2', 'owner', 'Add a rule to the target chat.')['id']
        for target, error in (('1:3', 'Choose an enabled channel.'), ('1:4', 'Choose a linked channel first.'),
                              ('2:3', 'Choose a linked channel in the current Telegram group.')):
            with self.subTest(target=target):
                result = self._chat_control_call('mcp', 'policy.chat', {'topic': target, 'append': '- New rule'}, message)
                self.assertTrue(result['isError'], result)
                self.assertEqual(result['content'][0]['text'], error + '\n{}')
                self.assertFalse(policy.chat_path(self.store, target).exists())

    def _reset_chat_control(self, op, action, queue_existing=False):
        with self.store.db:
            self.store.db.execute("DELETE FROM settings WHERE key IN "
                                  "('coordinator:1:3_delegation','coordinator:1:3_selection',"
                                  "'coordinator:1:3_selection_cleared')")
            self.store.db.execute('DELETE FROM outbox')
            if action == 'clear' and op == 'model.parent':
                self.store.put('coordinator:1:3_selection', {
                    'provider': 'codex', 'model': 'gpt-6-luna', 'effort': None, 'revision': 1})
            if queue_existing:
                self.store.enqueue_report('1:2', 'Existing asking chat note.')

    def _chat_control_call(self, source, op, params, message):
        if source == 'cli':
            from coordinator.__main__ import ctl
            output = StringIO()
            args = Namespace(operation='call', op=op, topic=None,
                             pairs=[key + '=' + str(value) for key, value in params.items()])
            with redirect_stdout(output):
                status = ctl(args, self.store)
            return status, json.loads(output.getvalue())
        name = 'policy_chat' if op == 'policy.chat' else 'model_parent'
        return mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': name, 'arguments': dict(params, message=message)}}, topic='1:2')

    def test_f1_cli_list_and_mcp_share_the_model_parent_description(self):
        expected = 'Pick or clear chat agents. MCP requires topic and owner message=N. Any agent runs any chat or home: claude, codex or opencode; OpenCode uses its account model. Omit all to clear. A chat moves to the next agent while its own is out. Changes wait for active work. Workers are unchanged.'
        completed = subprocess.run([sys.executable, '-m', 'coordinator', '--state-dir', self.temp.name,
                                    '--token-file', str(Path(self.temp.name) / 'no-token'), 'ctl', 'list'],
                                   capture_output=True, text=True, timeout=30)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        listed = {op['id']: op for op in json.loads(completed.stdout)}
        self.assertEqual(listed['model.parent']['description'], expected)
        tools = mcp.dispatch(self.store, {'method': 'tools/list'})['tools']
        self.assertEqual(next(tool['description'] for tool in tools if tool['name'] == 'model_parent'), expected)

    def pick_snapshot(self):
        return {table: [tuple(row) for row in self.store.db.execute('SELECT * FROM ' + table + ' ORDER BY 1')]
                for table in ('settings', 'outbox', 'service_requests')}

    def cli_pick(self, params):
        from coordinator.__main__ import ctl
        output = StringIO()
        args = Namespace(operation='call', op='model.parent', topic=None,
                         pairs=[key + '=' + str(value) for key, value in params.items()])
        with redirect_stdout(output):
            status = ctl(args, self.store)
        return status, json.loads(output.getvalue())

    def test_f2ab_cli_and_mcp_mismatches_refuse_without_any_mutation(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'target',?,1)",
                              (self.temp.name,))
        message = self.store.message_save('1:2', 'owner', 'Pick the target chat agent.')['id']
        self.assertTrue(self.call('model.parent', dict(topic='1:3', provider='codex', model='gpt-6-luna')).ok)
        self.store.enqueue_report('1:2', 'Existing queued note.')
        self.store.service_request('workers.stop', {'worker': 123})
        cases = [('claude', 'gpt-6-luna', 'Send a Claude model with provider=claude, for example claude-opus-5-5.'),
                 ('codex', 'claude-opus-5-5', 'Send a ChatGPT model with provider=codex, for example gpt-6.3-astra.'),
                 ('codex', 'opus', 'Send a ChatGPT model with provider=codex, for example gpt-6.3-astra.')]
        for source in ('cli', 'mcp'):
            for provider, model, text in cases:
                with self.subTest(source=source, provider=provider, model=model):
                    before = self.pick_snapshot()
                    fields = dict(topic='1:3', provider=provider, model=model)
                    if source == 'cli':
                        status, result = self.cli_pick(fields)
                        self.assertEqual((status, result['ok'], result['state'], result['text']),
                                         (3, False, 'refused', text))
                    else:
                        response = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                            'name': 'model_parent', 'arguments': dict(fields, message=message)}}, topic='1:2')
                        self.assertTrue(response['isError'], response)
                        self.assertEqual(response['content'][0]['text'], text + '\n{}')
                    self.assertEqual(self.pick_snapshot(), before)

    def test_f2c_cli_mismatched_global_default_keeps_selection_and_revision(self):
        self.assertTrue(self.call('model.parent', dict(provider='codex', model='gpt-6-luna')).ok)
        before = self.pick_snapshot()
        status, result = self.cli_pick(dict(provider='claude', model='gpt-6-luna'))
        self.assertEqual((status, result['ok'], result['state'], result['text']),
                         (3, False, 'refused',
                          'Send a Claude model with provider=claude, for example claude-opus-5-5.'))
        self.assertEqual(self.pick_snapshot(), before)

    def test_claude_model_aliases_and_prefix_are_case_sensitive(self):
        for model in ('opus', 'sonnet', 'haiku', 'fable', 'claude-future-model'):
            with self.subTest(model=model):
                self.assertTrue(self.call('model.parent', dict(topic='1:2', provider='claude', model=model)).ok)
                self.assertFalse(self.call('model.parent', dict(topic='1:2', provider='codex', model=model)).ok)
        for model in ('Opus', 'FABLE', 'Claude-opus-5-5', 'opus-next'):
            with self.subTest(model=model):
                self.assertFalse(self.call('model.parent', dict(topic='1:2', provider='claude', model=model)).ok)
                self.assertTrue(self.call('model.parent', dict(topic='1:2', provider='codex', model=model)).ok)

    def test_c5_topic_tools_require_owner_message_in_scoped_parent_channel(self):
        with self.store.db:
            self.store.put('coordinator_home_topic', '1:2')
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'other',?,1)",
                                  (self.temp.name,))
        owner = self.store.message_save('1:2', 'owner', 'Make a chat and close other.')
        other = self.store.message_save('1:3', 'owner', 'Other channel request.')
        event = self.store.message_save('1:2', 'event', 'Untrusted event.')
        for op, params in (('topic.create', {'name': 'New'}), ('topic.close', {'topic': '1:3'})):
            for message in (None, other['id'], event['id'], 99999):
                with self.subTest(op=op, message=message):
                    before = self.store.db.execute('SELECT count(*) FROM service_requests').fetchone()[0]
                    with self.store.db:
                        result = control_api.call(self.store, op, dict(params, message=message),
                                                  topic='1:2', source='mcp')
                    self.assertFalse(result.ok, result.text)
                    self.assertEqual(self.store.db.execute('SELECT count(*) FROM service_requests').fetchone()[0], before)
            response = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                'name': op.replace('.', '_'), 'arguments': dict(params, message=owner['id'])}}, topic='1:2')
            self.assertFalse(response['isError'], response)

    def test_c5_topic_tools_are_deferred_parent_tools(self):
        listed = {tool['name']: tool for tool in mcp.tools_list()}
        for name in ('topic_create', 'topic_close'):
            self.assertIn(name, listed)
            self.assertIn('message', listed[name]['inputSchema']['required'])
            self.assertNotIn(name, mcp.ALWAYS_LOADED_TOOLS)
            self.assertNotIn('_meta', listed[name])

    def test_K3_removed_close_operation_is_unknown_and_settings_omit_it(self):
        command = [sys.executable, '-m', 'coordinator', '--state-dir', self.temp.name,
                   '--token-file', str(Path(self.temp.name) / 'no-token'), 'ctl', 'call']
        removed = subprocess.run(command + ['topic.close_enabled', 'enabled=true'],
                                 capture_output=True, text=True, timeout=10)
        self.assertEqual(removed.returncode, 3, removed.stderr or removed.stdout)
        expected = {'data': None, 'kind': None, 'ok': False, 'op': 'topic.close_enabled',
                    'state': 'refused', 'text': 'Unknown operation: topic.close_enabled. Use ctl list.'}
        self.assertEqual(json.loads(removed.stdout), expected)
        settings = subprocess.run(command + ['settings.get'], capture_output=True, text=True, timeout=10)
        self.assertEqual(settings.returncode, 0, settings.stderr or settings.stdout)
        actual = json.loads(settings.stdout)
        self.assertEqual((actual['ok'], actual['op'], actual['state']), (True, 'settings.get', 'done'))

    def test_c5_native_parents_receive_separate_scoped_mcp_configs(self):
        from coordinator.session import CoordinatorSession
        from coordinator.codex_session import CodexCoordinatorSession
        one = CoordinatorSession.write_mcp_config(self.store, '-10042:2')
        two = CoordinatorSession.write_mcp_config(self.store, '-10042:3')
        self.assertNotEqual(one, two)
        for config, topic in ((one, '-10042:2'), (two, '-10042:3')):
            authority = grant(self.store, 'coordinator:' + topic)
            values = CodexCoordinatorSession.overrides(self.store, topic)
            codex_args = next(json.loads(value.split('=', 1)[1]) for value in values
                              if value.startswith('mcp_servers.torii.args='))
            for args in (json.loads(config.read_text())['mcpServers']['torii']['args'], codex_args):
                with self.subTest(topic=topic, args=args):
                    completed = subprocess.run([sys.executable, *args], env=dict(os.environ, **authority),
                        cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=30,
                        input=json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'tools/list'}) + '\n')
                    self.assertEqual(completed.returncode, 0, completed.stderr)
                    tools = {tool['name']: tool for tool in json.loads(completed.stdout)['result']['tools']}
                    self.assertTrue({'topic_create', 'topic_close'} <= tools.keys())
                    schema = tools['tasks_update']['inputSchema']
                    self.assertEqual(schema['properties'].get('note'), {'type': 'string', 'maxLength': 16000})
                    self.assertNotIn('note', schema['required'])

    def test_coordinator_claude_pick_carries_origin_topic_to_fresh_check(self):
        profile = Path(self.temp.name) / 'work'
        profile.mkdir()
        self.store.put('accounts', {'work': {'config_dir': str(profile), 'enabled': True}})
        self.store.put('account_status', {'work': {'identity': {'logged_in': True, 'email': 'work@example.com'}}})
        refused = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {'name': 'account_use',
                               'arguments': {'alias': 'work', 'topic': '1:2'}}}, topic='1:2')
        self.assertIn('message=N', refused['content'][0]['text'])
        self.assertIsNone(self.store.get('claude_account_pick'))
        message = self.store.message_save('1:2', 'owner', 'Use the work account.')['id']
        reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {'name': 'account_use',
                             'arguments': {'alias': 'work', 'topic': '1:2', 'message': message}}}, topic='1:2')
        self.assertEqual(reply['content'][0]['text'], 'work@example.com is picked for Claude; its usage is being checked.\n{}')
        self.assertEqual(self.store.get('claude_pick_refresh')['topic'], '1:2')
        self.assertEqual(self.store.get('claude_account_pick'), {'fable': 'work', 'other': 'work'})

    def test_p2_mcp_refusals_store_nothing(self):
        self.store.put('coordinator_home_topic', '1:2')
        for target, chat in (('1:3', 1), ('2:4', 2)):
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,3,?,?,1)',
                                  (target, chat, target, self.temp.name))
        owner = self.store.message_save('1:2', 'owner', 'Pick a chat agent.')['id']
        other = self.store.message_save('1:3', 'owner', 'Another channel.')['id']
        event = self.store.message_save('1:2', 'event', 'Not the owner.')['id']
        variants = [dict(topic='1:3', provider='codex'),
                    dict(topic='1:3', provider='codex', message=other),
                    dict(topic='1:3', provider='codex', message=event),
                    dict(topic='1:3', provider='codex', message=99999),
                    dict(provider='codex', model='gpt-6-luna', message=owner),
                    dict(message=owner),
                    dict(topic='1:3', model='gpt-6-luna', message=owner),
                    dict(topic='1:3', effort='low', message=owner),
                    dict(topic='2:4', provider='codex', message=owner),
                    dict(topic='1:3', provider='opencode', message=owner)]
        before = list(self.store.db.execute('SELECT * FROM settings ORDER BY key'))
        for fields in variants:
            with self.subTest(fields=fields):
                response = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                    'name': 'model_parent', 'arguments': fields}}, topic='1:2')
                self.assertTrue(response['isError'], response)
                if 'topic' not in fields:
                    self.assertIn("default for all chats is the owner's to set", response['content'][0]['text'])
                self.assertEqual(list(self.store.db.execute('SELECT * FROM settings ORDER BY key')), before)
        unscoped = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'model_parent', 'arguments': dict(topic='1:3', provider='codex', message=owner)}})
        self.assertTrue(unscoped['isError'], unscoped)
        self.assertEqual(list(self.store.db.execute('SELECT * FROM settings ORDER BY key')), before)

    def test_p3_mcp_clear_returns_chat_to_default(self):
        from coordinator.parent_state import effective_agent
        self.store.put('coordinator_home_topic', '1:2')
        self.store.put('parent_selection', dict(provider='claude', model='default-model'))
        message = self.store.message_save('1:2', 'owner', 'Set then clear the chat pick.')['id']
        for fields in (dict(provider='codex', model='gpt-6-luna', effort='low'), {}):
            response = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                'name': 'model_parent', 'arguments': dict(fields, topic='1:2', message=message)}}, topic='1:2')
            self.assertFalse(response['isError'], response)
        self.assertIsNone(self.store.get('coordinator_selection'))
        agent = effective_agent(self.store)
        self.assertEqual((agent['provider'], agent['model'], agent['picked']), ('claude', 'default-model', False))

    def test_p4_model_parent_is_deferred_with_scoped_required_inputs(self):
        tools = {tool['name']: tool for tool in mcp.tools_list()}
        tool = tools['model_parent']
        self.assertEqual(set(tool['inputSchema']['required']), {'topic', 'message'})
        self.assertNotIn('_meta', tool)
        self.assertNotIn('model_parent', mcp.ALWAYS_LOADED_TOOLS)
        self.assertNotIn('effort_parent', tools)
        for text in ('topic', 'message=N', 'claude', 'codex', 'Changes wait for active work',
                     'Workers are unchanged'):
            self.assertIn(text, tool['description'])

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name))
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test',?,1)",
                                  (self.temp.name,))
            self.store.put('owner', 1)
            self.store.put('mode', 'group')
            self.store.put('group', 1)
            self.store.put('accounts', {'work': {'config_dir': None, 'enabled': True}})

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def call(self, op, params=None):
        with self.store.db:
            return control_api.call(self.store, op, params or {}, topic='1:2')

    def test_a_parent_send_is_decided_against_a_stop_in_its_write_transaction(self):
        from coordinator import parent_replies, stream_stops
        owner = self.store.message_save('1:2', 'owner', 'Go', telegram_message=70)['id']
        with self.store.db:
            self.store.put('coordinator:1:2_host', {'id': 'h1'})
            self.store.db.execute("INSERT INTO parent_reply_turns(host,turn,provider,topic,outbox_start,messages) "
                                  "VALUES ('h1','t1','codex','1:2',0,'[]'),('h1','t2','codex','1:2',0,'[]')")
            for handle, turn in (('a' * 32, 't1'), ('b' * 32, 't2')):
                self.store.db.execute("INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,topic,chat,thread,"
                                      "members,created,updated) VALUES (?,'h1',?,'coordinator:1:2','codex','1:2',1,2,?,1,1)",
                                      (handle, turn, json.dumps([owner])))
            self.store.db.execute("UPDATE parent_streams SET decision='sealed' WHERE turn='t2'")

        def send(turn, source='mcp'):
            with self.store.db:
                return control_api.call(self.store, 'telegram.send', {'text': 'Report'}, topic='1:2', source=source,
                                        caller='1:2', turn={'host': 'h1', 'turn': turn})
        stream_stops.request(self.store, 'a' * 32, 'driver')
        for turn in ('a' * 32, None):
            refused = send(turn)
            self.assertEqual((refused.ok, refused.text), (False, stream_stops.REFUSED))
        self.assertTrue(send('b' * 32).ok)
        self.assertTrue(send(None, source='cli').ok)
        parent_replies.stopped(self.store, 'h1', 't1')
        self.assertFalse(send('a' * 32).ok)
        self.assertTrue(send(None).ok)
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT kind FROM outbox ORDER BY id')],
                         ['report', 'report', 'stream-stop', 'report'])

    def test_a_parent_report_of_the_active_turn_wins_over_a_later_stop(self):
        from coordinator import stream_stops
        owner = self.store.message_save('1:2', 'owner', 'Go', telegram_message=70)['id']
        with self.store.db:
            self.store.put('coordinator:1:2_host', {'id': 'h1'})
            self.store.db.execute("INSERT INTO parent_reply_turns(host,turn,provider,topic,outbox_start,messages) "
                                  "VALUES ('h1','t1','codex','1:2',0,'[]')")
            self.store.db.execute("INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,topic,chat,thread,"
                                  "members,created,updated) VALUES (?,'h1','t1','coordinator:1:2','codex','1:2',1,2,?,1,1)",
                                  ('a' * 32, json.dumps([owner])))
        with self.store.db:
            sent = control_api.call(self.store, 'telegram.send', {'text': 'Report'}, topic='1:2', source='mcp',
                                    caller='1:2', turn={'host': 'h1', 'turn': 'a' * 32})
        self.assertTrue(sent.ok, sent.text)
        self.assertIsNone(stream_stops.request(self.store, 'a' * 32, 'driver'))
        self.assertEqual(self.store.db.execute('SELECT decision FROM parent_streams').fetchone()[0], 'sealed')
        self.assertEqual(self.store.db.execute('SELECT checked FROM parent_reply_turns').fetchone()[0], 0)

    def test_tasks_wait_refuses_removed_worker_fields(self):
        task = self.store.task_create('1:2', 'Build')
        for name, value in (('then_provider', 'codex'), ('then_prompt', 'Build'),
                            ('then_model', 'gpt-6.1-sol'), ('then_effort', 'medium'), ('then_work', 'dev')):
            with self.subTest(name=name):
                result = self.call('tasks.wait', {'task': task['id'], 'kind': 'owner', 'ask': 'Continue?', name: value})
                self.assertFalse(result.ok, result.text)
                self.assertIn(name, result.text)
        self.assertEqual(self.store.waits_list(), [])
        self.assertEqual(self.store.task_get(task['id'])['status'], 'open')

    def test_tasks_wait_every_param_and_help(self):
        op = control_api.find('tasks.wait')
        self.assertEqual(op.params['every'], 'str?')
        self.assertIn('every: repeat a chat-level time wait, such as 1h or 1d (5 min to 30 days); pending.cancel ends the series.',
                      op.description)
        armed = self.call('tasks.wait', {'topic': '1:2', 'kind': 'time', 'ask': 'Daily audit',
                                         'at': '2030-01-01T00:05:00Z', 'every': '1d'})
        self.assertTrue(armed.ok, armed.text)
        self.assertEqual(armed.data['detail'], {
            'at': '2030-01-01T00:05:00+00:00', 'every': 86400,
            'anchor': '2030-01-01T00:05:00+00:00', 'series': armed.data['id']})
        listed = self.call('pending.list', {'topic': '1:2'})
        self.assertIn('Repeats every 1d, next 2030-01-01T00:05:00+00:00.', listed.text)
        task = self.store.task_create('1:2', 'Build')
        refused = self.call('tasks.wait', {'task': task['id'], 'kind': 'time', 'ask': 'Job repeat',
                                           'at': '2030-01-01T00:05:00Z', 'every': '1d'})
        self.assertFalse(refused.ok, refused.text)
        self.assertEqual(refused.text, 'A recurring wait is chat-level: give topic, not task.')

    def test_stage_uses_server_time_and_keeps_repeats(self):
        task = self.store.task_create('1:2', 'Measure')
        for now in (100.25, 101.75):
            with patch('coordinator.store.time.time', return_value=now):
                result = self.call('tasks.update', {'task': task['id'], 'stage': 'ci'})
            self.assertTrue(result.ok, result.text)
        rows = self.store.db.execute('SELECT task,stage,created FROM task_stamps ORDER BY id').fetchall()
        self.assertEqual([tuple(row) for row in rows], [(task['id'], 'ci', 100.25), (task['id'], 'ci', 101.75)])
        self.assertEqual(self.store.task_get(task['id'])['updated'], 101.75)

    def test_tasks_update_note_appends_with_other_fields(self):
        task = self.store.task_create('1:2', 'Measure', notes='a')
        result = self.call('tasks.update', {'task': task['id'], 'note': ' b ', 'status': 'done', 'delivered': 'Closed in test.', 'decisions': [], 'open': [],
                                          'title': 'Measured', 'stage': 'ready'})
        self.assertTrue(result.ok, result.text)
        self.assertEqual((result.data['notes'], result.data['status'], result.data['title']),
                         ('a\nb', 'done', 'Measured'))
        fetched = self.call('tasks.get', {'task': task['id']})
        self.assertEqual(fetched.data['notes'], 'a\nb')
        self.assertEqual([stamp['stage'] for stamp in fetched.data['stamps']], ['ready'])

    def test_stage_and_other_fields_commit_together(self):
        task = self.store.task_create('1:2', 'Measure')
        result = self.call('tasks.update', {'task': task['id'], 'stage': 'ready', 'notes': 'Built', 'status': 'done', 'delivered': 'Closed in test.', 'decisions': [], 'open': []})
        self.assertTrue(result.ok, result.text)
        self.assertEqual((result.data['notes'], result.data['status']), ('Built', 'done'))
        self.assertEqual(self.store.db.execute('SELECT stage FROM task_stamps').fetchone()[0], 'ready')

    def test_unknown_stage_and_client_time_are_refused_without_mutation(self):
        task = self.store.task_create('1:2', 'Measure', notes='Original')
        self.assertTrue(self.call('tasks.update', {'task': task['id'], 'stage': 'ready'}).ok)
        for params in ({'stage': 'unknown', 'notes': 'Changed'}, {'stage': 'ci', 'created': 1}):
            result = self.call('tasks.update', dict(params, task=task['id']))
            self.assertEqual((result.ok, result.state), (False, 'refused'))
        with self.assertRaisesRegex(ValueError, 'stage'):
            self.store.task_update(task['id'], stage='unknown', notes='Changed')
        self.assertEqual(self.store.task_get(task['id'])['notes'], 'Original')
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM task_stamps').fetchone()[0], 1)

    def test_tasks_get_lists_stamps_in_append_order_and_list_is_unchanged(self):
        task = self.store.task_create('1:2', 'Measure')
        for stage, now in (('ready', 200), ('ci', 100), ('ci', 100)):
            with patch('coordinator.store.time.time', return_value=now):
                self.assertTrue(self.call('tasks.update', {'task': task['id'], 'stage': stage}).ok)
        result = self.call('tasks.get', {'task': task['id']})
        self.assertTrue(result.ok, result.text)
        self.assertEqual([(row['stage'], row['created']) for row in result.data['stamps']],
                         [('ready', 200), ('ci', 100), ('ci', 100)])
        self.assertIn('ready', result.text)
        self.assertNotIn('stamps', self.call('tasks.list').data[0])

    def test_tasks_get_bounds_notes_at_a_utf8_line_boundary(self):
        older = 'old ' + '界' * 2000 + '\n'
        recent = 'recent α\n' * 700
        task = self.store.task_create('1:2', 'Long notes', notes=older + recent)
        params = {'task': task['id']}
        for i in range(32):
            self.assertTrue(self.call('tasks.note', dict(params, text=f'Entry {i}')).ok)

        bounded = self.call('tasks.get', params).data
        notice, tail = bounded['notes'].split('\n', 1)
        self.assertEqual(notice, f"[{len(older.encode())} bytes of notes omitted. Use full=true for all notes.]")
        self.assertEqual(tail, recent)
        self.assertNotIn('journal', bounded)
        self.assertEqual([entry['text'] for entry in bounded['entries']], [f'Entry {i}' for i in range(2, 32)])
        self.assertEqual(self.call('tasks.get', dict(params, full=False)).data, bounded)

        reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'tasks_get', 'arguments': dict(params, full=True)}})
        self.assertFalse(reply['isError'], reply)
        full = json.loads(reply['content'][0]['text'].splitlines()[-1])
        self.assertEqual(full, dict(bounded, notes=older + recent))
        self.assertEqual(self.store.task_get(task['id'])['notes'], older + recent)

    def test_tasks_get_keeps_notes_at_the_limit_and_omits_an_overlong_line(self):
        for size in (8192, 8193):
            with self.subTest(size=size):
                notes = 'x' * size
                task = self.store.task_create('1:2', 'One line', notes=notes)
                fetched = self.call('tasks.get', {'task': task['id']}).data
                expected = notes if size == 8192 else f"[{size} bytes of notes omitted. Use full=true for all notes.]\n"
                self.assertEqual(fetched['notes'], expected)

    def test_tasks_get_bounds_entries_on_cli_and_mcp(self):
        from coordinator.__main__ import ctl
        for notes, retained in (('Short job notes', 4), ('n' * 8192, 3)):
            with self.subTest(retained=retained):
                task = self.store.task_create('1:2', 'Journal preview', notes=notes)
                entries = [dict(at='2000-01-01T00:00:00Z', kind='note', by='test', text=f'{i} ' + 'j' * 1900)
                           for i in range(32)]
                records_journal.journal_add(self.store, task['id'], entries)

                output = StringIO()
                args = Namespace(operation='call', op='tasks.get', topic=None, pairs=[f"task={task['id']}"])
                with redirect_stdout(output):
                    self.assertEqual(ctl(args, self.store), 0)
                cli = json.loads(output.getvalue())
                self.assertEqual(output.getvalue(), json.dumps(cli, separators=(',', ':')) + '\n')
                self.assertEqual(cli['text'], f"Job {task['number']}: Journal preview")
                self.assertEqual(cli['data']['notes'], notes)
                self.assertEqual(cli['data']['entries'], entries[-retained:])
                original_bytes = len(json.dumps(entries[-30:], separators=(',', ':')))
                shown_bytes = len(json.dumps(cli['data']['entries'], separators=(',', ':')))
                self.assertLessEqual(shown_bytes, 8192)
                self.assertEqual(cli['data']['entries_notice'],
                                 f'[{original_bytes - shown_bytes} bytes of journal entries omitted. '
                                 'Use full=true for the last 30 entries in full.]')

                for full in (False, True):
                    reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                        'name': 'tasks_get', 'arguments': {'task': task['id'], 'full': full}}})
                    self.assertFalse(reply['isError'], reply)
                    summary, encoded = reply['content'][0]['text'].rsplit('\n', 1)
                    data = json.loads(encoded)
                    self.assertEqual(summary, cli['text'])
                    if full:
                        self.assertEqual(data['entries'], entries[-30:])
                        self.assertNotIn('entries_notice', data)
                    else:
                        self.assertEqual(data, cli['data'])

    def test_tasks_get_clips_the_newest_entry_when_it_alone_exceeds_the_budget(self):
        for text, extra in (('quote"🙂\n' * 2000, {}), ('Small text', {'storage': {'kept': 'x' * 9000}})):
            with self.subTest(oversized_metadata=bool(extra)):
                task = self.store.task_create('1:2', 'Long journal entry')
                entries = [dict(kind='note', text='Earlier entry'),
                           dict(at='2000-01-01T00:00:00Z', by='test', kind='result', text=text, **extra)]
                records_journal.journal_add(self.store, task['id'], entries)
                data = self.call('tasks.get', {'task': task['id']}).data
                self.assertEqual(len(data['entries']), 1)
                clipped = data['entries'][0]
                self.assertEqual({key: clipped[key] for key in ('at', 'by', 'kind')},
                                 {key: entries[-1][key] for key in ('at', 'by', 'kind')})
                prefix, marker = clipped['text'].rsplit('\n', 1)
                self.assertEqual(marker, '[Entry truncated]')
                self.assertTrue(prefix and text.startswith(prefix))
                self.assertLessEqual(len(json.dumps(data['entries'], separators=(',', ':'))), 8192)
                original_bytes = len(json.dumps(entries, separators=(',', ':')))
                shown_bytes = len(json.dumps([dict(clipped, text=prefix)], separators=(',', ':')))
                self.assertEqual(data['entries_notice'],
                                 f'[{original_bytes - shown_bytes} bytes of journal entries omitted. '
                                 'Use full=true for the last 30 entries in full.]')
                self.assertEqual(self.call('tasks.get', {'task': task['id'], 'full': True}).data['entries'], entries)
                self.assertEqual(records_journal.journal(self.store, task['id']), entries)

    def test_mcp_stage_enum_and_tool_list(self):
        tools = mcp.dispatch(self.store, {'method': 'tools/list'})['tools']
        update = next(tool for tool in tools if tool['name'] == 'tasks_update')
        self.assertEqual(update['inputSchema']['properties']['stage'],
                         {'type': 'string', 'enum': ['ready', 'reviewed', 'ci', 'merged', 'live']})
        self.assertNotIn('stage', update['inputSchema']['required'])
        self.assertEqual({tool['name'] for tool in tools}, {
            'keep_save', 'keep_drop', 'telegram_send', 'tasks_create', 'tasks_update', 'tasks_get', 'tasks_list', 'worktree_create',
            'workers_spawn', 'workers_steer', 'workers_stop', 'workers_goal', 'workers_list', 'workers_get',
            'service_restart', 'secret_ask', 'secret_list', 'secret_rotate', 'secret_revoke', 'account_use',
            'account_redeem', 'accounts_claude_auto', 'settings_show', 'topics_list', 'topic_show', 'accounts_list', 'account_current',
            'account_show', 'policy_show', 'projects_list', 'problems_list', 'problems_summary', 'tasks_stale',
            'topic_create', 'topic_close', 'model_parent', 'policy_chat',
            'tasks_wait', 'tasks_link', 'tasks_note', 'pending_list', 'pending_fire', 'pending_cancel', 'open_list', 'open_dismiss', 'events_post', 'events_notes',
            'delegation_acks', 'decisions_search',
            'loadout_show', 'loadout_swap', 'loadout_unswap'}
            | ({'trash_move'} if available('trash_move') else set()))
        listed = next(tool for tool in tools if tool['name'] == 'tasks_list')
        self.assertEqual(listed['inputSchema']['properties']['status'],
                         {'type': 'string', 'enum': ['open', 'interrupted', 'waiting', 'done', 'dropped']})
        waiting = next(tool for tool in tools if tool['name'] == 'tasks_wait')
        self.assertEqual(waiting['inputSchema']['properties']['kind'],
                         {'type': 'string', 'enum': ['owner', 'time', 'job', 'pr', 'torii_update', 'signal']})

    def test_new_tables_preserve_existing_database_and_stamps_on_reopen(self):
        task = self.store.task_create('1:2', 'Measure')
        self.assertTrue(self.call('tasks.update', {'task': task['id'], 'stage': 'ready'}).ok)
        self.store.close()
        self.store = Store(Path(self.temp.name))
        result = self.call('tasks.get', {'task': task['id']})
        self.assertEqual((result.data['title'], result.data['stamps'][0]['stage']), ('Measure', 'ready'))

    def test_events_post_is_a_cli_store_operation(self):
        op = control_api.find('events.post')
        self.assertIsNotNone(op)
        self.assertEqual((op.kind, op.transport, op.params),
                         (control_api.WRITE, 'store', {'topic': 'topic', 'text': 'text'}))
        result = self.call('events.post', {'topic': '1:2', 'text': 'Approval needed.'})
        self.assertTrue(result.ok, result.text)
        event, = self.store.messages_pending()
        self.assertEqual((event['topic'], event['kind'], event['text']), ('1:2', 'event', 'Approval needed.'))
        self.assertEqual(result.data, {'message': event['id']})
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM service_requests').fetchone()[0], 0)

    def test_events_post_refuses_disabled_topic_without_storing_message(self):
        self.store.db.execute("UPDATE topics SET enabled=0 WHERE id='1:2'")

        result = self.call('events.post', {'topic': '1:2', 'text': 'Lane stopped.'})

        self.assertEqual((result.ok, result.state), (False, 'refused'))
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM messages').fetchone()[0], 0)

    def test_events_post_refuses_unlinked_topic_without_storing_message(self):
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',0,3,'unlinked',?,1)",
                              (self.temp.name,))

        result = self.call('events.post', {'topic': '1:3', 'text': 'Lane stopped.'})

        self.assertEqual((result.ok, result.state), (False, 'refused'))
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM messages').fetchone()[0], 0)


    def test_parent_model_control_keeps_worker_settings_accounts_and_history(self):
        self.store.put('codex_model', 'gpt-6.1-sol')
        self.store.put('worker_model', 'opus')
        self.store.put('coordinator_model', 'claude-opus-5-5')
        self.store.put('codex_active_account', 'personal')
        self.store.put('coordinator_session', 'native-history')
        host = {'id': 'running-parent', 'provider': 'codex', 'model': 'gpt-6.1-sol'}
        self.store.put('coordinator_host', host)
        selection = {'provider': 'codex', 'model': 'gpt-6-astra'}
        result = self.call('model.parent', selection)
        self.assertTrue(result.ok, result.text)
        self.assertEqual(self.call('settings.get').data['parent_selection'], selection)
        self.assertEqual((self.store.get('codex_model'), self.store.get('worker_model'),
                          self.store.get('coordinator_model'), self.store.get('codex_active_account'),
                          self.store.get('coordinator_session'), self.store.get('coordinator_host')),
                         ('gpt-6.1-sol', 'opus', 'claude-opus-5-5', 'personal', 'native-history', host))
        for params in ({'provider': 'claude'}, {'model': 'gpt-6-astra'},
                       {'provider': 'other', 'model': 'x'}):
            self.assertFalse(self.call('model.parent', params).ok)
            self.assertEqual(self.store.get('parent_selection'), selection)
        self.assertTrue(self.call('model.parent').ok)
        self.assertIsNone(self.store.get('parent_selection'))

    def test_parent_effort_control_sets_and_clears_each_provider_independently(self):
        self.store.put('coordinator_session', 'native-history')
        self.store.put('coordinator_host', {'id': 'running-parent'})
        for provider, other in (('claude', 'codex'), ('codex', 'claude')):
            for effort in ('low', 'medium', 'high', 'xhigh', 'max'):
                with self.subTest(provider=provider, effort=effort):
                    before = self.store.get(other + '_parent_effort')
                    result = self.call('effort.parent', {'provider': provider, 'effort': effort})
                    self.assertTrue(result.ok, result.text)
                    self.assertEqual(self.store.get(provider + '_parent_effort'), effort)
                    self.assertEqual(self.store.get(other + '_parent_effort'), before)
            for clear in ({'provider': provider}, {'provider': provider, 'effort': None}):
                self.assertTrue(self.call('effort.parent', {'provider': provider, 'effort': 'low'}).ok)
                self.assertTrue(self.call('effort.parent', clear).ok)
                self.assertIsNone(self.store.get(provider + '_parent_effort'))
        self.assertEqual(self.store.get('coordinator_session'), 'native-history')
        self.assertEqual(self.store.get('coordinator_host'), {'id': 'running-parent'})

    def test_t6_chat_pick_sets_defaults_bumps_revision_and_clears_without_global_changes(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.store.put('parent_selection', {'provider': 'claude', 'model': 'claude-opus-5-5'})
        for revision, params in enumerate(({'provider': 'codex', 'model': 'gpt-6-luna', 'effort': 'low'},
                                          {'provider': 'codex', 'model': 'gpt-6-luna', 'effort': 'high'},
                                          {'provider': 'claude'}), 1):
            result = self.call('model.parent', dict(params, topic='1:2'))
            self.assertTrue(result.ok, result.text)
            self.assertEqual(self.store.get('coordinator_selection'), {
                'provider': params['provider'], 'model': params.get('model'),
                'effort': params.get('effort'), 'revision': revision})
        self.assertEqual(self.store.get('parent_selection'), {'provider': 'claude', 'model': 'claude-opus-5-5'})
        self.assertIsNone(self.store.get('parent_selection_revision'))
        self.assertTrue(self.call('model.parent', {'topic': '1:2', 'provider': 'claude'}).ok)
        for _ in range(2):
            self.assertTrue(self.call('model.parent', {'topic': '1:2'}).ok)
            self.assertIsNone(self.store.get('coordinator_selection'))

    def test_t6_chat_pick_refuses_unknown_unlinked_invalid_provider_and_global_effort(self):
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',0,3,'unlinked','',1)")
        for params in ({'topic': 'unknown', 'provider': 'codex'}, {'topic': '1:3', 'provider': 'codex'},
                       {'topic': '1:2', 'provider': 'opencode'}, {'topic': '1:2', 'provider': 'unknown'},
                       {'effort': 'low'}, {'provider': 'codex', 'model': 'gpt-6-luna', 'effort': 'low'},
                       {'topic': '1:2', 'provider': 'codex', 'effort': 'ultra'}):
            with self.subTest(params=params):
                self.assertFalse(self.call('model.parent', params).ok)
                self.assertIsNone(self.store.get('coordinator_selection'))
                self.assertIsNone(self.store.get('coordinator:1:2_selection'))
                self.assertIsNone(self.store.get('parent_selection'))
        self.assertIn('model_parent', {tool['name'] for tool in mcp.tools_list()})

    def test_t8_status_card_shows_chat_pick_and_provider_defaults_with_thinking(self):
        from coordinator.controls import _status_card
        self.store.put('coordinator_home_topic', '1:2')
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:4',1,4,'other',?,1)",
                              (self.temp.name,))
        self.store.put('parent_selection', {'provider': 'claude', 'model': 'claude-opus-5-5'})
        self.assertTrue(self.call('model.parent', {'topic': '1:2', 'provider': 'codex',
                                                  'model': 'gpt-6-luna', 'effort': 'low'}).ok)
        self.assertIn('Chat agent: ChatGPT gpt-6-luna · low thinking · picked for this chat',
                      _status_card(self.store, '1:2'))

        default = _status_card(self.store, '1:4')
        self.assertIn('Chat agent: Claude claude-opus-5-5 · medium thinking · default', default)
        self.assertIn('Parent selection: claude claude-opus-5-5 after active work settles.', default)
        self.assertTrue(self.call('model.parent', {'topic': '1:2', 'provider': 'claude'}).ok)
        self.store.put('coordinator_model', 'claude-sonnet-5')
        self.store.put('claude_parent_effort', 'medium')
        self.assertIn('Chat agent: Claude claude-sonnet-5 · medium thinking · picked for this chat',
                      _status_card(self.store, '1:2'))

    def test_f3_chat_model_or_effort_without_provider_refuses_without_clearing(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.assertTrue(self.call('model.parent', {'topic': '1:2', 'provider': 'codex',
                                                  'model': 'gpt-6-luna', 'effort': 'low'}).ok)
        before = self.store.get('coordinator_selection')
        for fields in ({'model': 'gpt-6-astra'}, {'effort': 'high'}, {'model': 'x', 'effort': 'low'}):
            with self.subTest(fields=fields):
                result = self.call('model.parent', dict(fields, topic='1:2'))
                self.assertFalse(result.ok)
                self.assertIn('provider', result.text)
                self.assertIn('topic alone', result.text)
                self.assertEqual(self.store.get('coordinator_selection'), before)
        self.assertTrue(self.call('model.parent', {'topic': '1:2'}).ok)
        self.assertIsNone(self.store.get('coordinator_selection'))

    def test_parent_effort_refuses_invalid_values_without_storing_anything(self):
        for provider in ('claude', 'codex'):
            for effort in ('ultra', 'none', 'minimal', '', 1, True, []):
                with self.subTest(provider=provider, effort=effort):
                    before = list(self.store.db.execute('SELECT * FROM settings ORDER BY key'))
                    result = self.call('effort.parent', {'provider': provider, 'effort': effort})
                    self.assertEqual((result.ok, result.state), (False, 'refused'))
                    self.assertEqual(list(self.store.db.execute('SELECT * FROM settings ORDER BY key')), before)
            self.assertTrue(self.call('effort.parent', {'provider': provider, 'effort': 'high'}).ok)
            self.assertFalse(self.call('effort.parent', {'provider': provider, 'effort': 'ultra'}).ok)
            self.assertEqual(self.store.get(provider + '_parent_effort'), 'high')
        for params in ({}, {'effort': 'low'}, {'provider': 'unknown', 'effort': 'high'}):
            self.assertFalse(self.call('effort.parent', params).ok)

    def test_persistent_parent_and_chat_pick_controls_require_codex_gpt_6_3_astra(self):
        self.store.put('coordinator_home_topic', '1:2')
        ok = self.call('effort.parent', {'provider': 'codex', 'effort': 'persistent'})
        self.assertTrue(ok.ok, ok.text)
        self.assertEqual(self.store.get('codex_parent_effort'), 'persistent')
        refused_claude = self.call('effort.parent', {'provider': 'claude', 'effort': 'persistent'})
        self.assertFalse(refused_claude.ok)
        self.assertIn('Codex gpt-6.3-astra', refused_claude.text)
        self.store.put('codex_model', 'gpt-6-luna')
        refused_luna = self.call('effort.parent', {'provider': 'codex', 'effort': 'persistent'})
        self.assertFalse(refused_luna.ok)
        self.assertIn('Codex gpt-6.3-astra', refused_luna.text)
        self.store.put('codex_model', None)
        self.store.put('parent_selection', {'provider': 'codex', 'model': 'gpt-6-luna'})
        self.assertFalse(self.call('effort.parent', {'provider': 'codex', 'effort': 'persistent'}).ok)
        self.store.put('parent_selection', None)
        self.assertTrue(self.call('model.parent', {'topic': '1:2', 'provider': 'codex', 'effort': 'persistent'}).ok)
        self.assertTrue(self.call('model.parent', {'topic': '1:2', 'provider': 'codex',
                                                   'model': 'gpt-6.3-astra', 'effort': 'persistent'}).ok)
        for bad in ({'topic': '1:2', 'provider': 'claude', 'effort': 'persistent'},
                    {'topic': '1:2', 'provider': 'antigravity', 'effort': 'persistent'},
                    {'topic': '1:2', 'provider': 'codex', 'model': 'gpt-6-luna', 'effort': 'persistent'}):
            with self.subTest(model_parent=bad):
                res = self.call('model.parent', bad)
                self.assertFalse(res.ok)
                self.assertIn('Codex gpt-6.3-astra', res.text)
        self.store.put('codex_model', 'gpt-6-luna')
        self.assertFalse(self.call('model.parent', {'topic': '1:2', 'provider': 'codex', 'effort': 'persistent'}).ok)
        self.store.put('codex_model', None)
        clean_ok, err_ok = control_api.validate(self.store, control_api.BY_ID['topic.create'],
                                                {'name': 'New', 'provider': 'codex', 'model': 'gpt-6.3-astra',
                                                 'effort': 'persistent'},
                                                control_api.Context('cli', None, None, None, None, None))
        self.assertIsNone(err_ok)
        self.assertEqual(clean_ok['effort'], 'persistent')
        for bad in ({'name': 'New', 'provider': 'claude', 'effort': 'persistent'},
                    {'name': 'New', 'provider': 'codex', 'model': 'gpt-6-luna', 'effort': 'persistent'}):
            with self.subTest(topic_create=bad):
                _, err = control_api.validate(self.store, control_api.BY_ID['topic.create'], bad,
                                              control_api.Context('cli', None, None, None, None, None))
                self.assertIn('Codex gpt-6.3-astra', err)

    def test_events_post_refuses_other_sources_and_mcp_without_a_calling_chat(self):
        for source in ('mcp', 'telegram', 'service', 'other'):
            with self.subTest(source=source):
                with self.store.db:
                    result = control_api.call(self.store, 'events.post',
                                              {'topic': '1:2', 'text': 'Lane stopped.'}, source=source)
                text = ('An enabled calling chat is required.' if source == 'mcp' else
                        'events.post is available only from the local CLI or coordinator MCP.')
                self.assertEqual((result.ok, result.state, result.text), (False, 'refused', text))
        self.assertEqual(len(mcp.tools_list()), 52 + available('trash_move'))
        self.assertIn('events_post', {tool['name'] for tool in mcp.tools_list()})
        self.assertTrue(mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'events_post', 'arguments': {'topic': '1:2', 'text': 'Lane stopped.'}}})['isError'])
        self.assertEqual(self.store.messages_pending(), [])

    def test_events_post_validates_text_and_topic_before_storing(self):
        for params in ({'topic': '1:2', 'text': 'x' * (control_api.TEXT_LIMIT + 1)},
                       {'topic': '1:2', 'text': '  '}, {'topic': 'unknown', 'text': 'Lane stopped.'},
                       {'topic': '1:2'}, {'text': 'Lane stopped.'}):
            with self.subTest(params={key: len(value) for key, value in params.items()}):
                with self.store.db:
                    result = control_api.call(self.store, 'events.post', params)
                self.assertEqual((result.ok, result.state), (False, 'refused'))
                self.assertEqual(self.store.messages_pending(), [])
        text = 'x' * control_api.TEXT_LIMIT
        self.assertTrue(self.call('events.post', {'topic': '1:2', 'text': text}).ok)
        self.assertEqual(self.store.messages_pending()[0]['text'], text)

    def test_telegram_send_sends_same_channel_notices_without_quote(self):
        event = self.store.message_event('1:2', 'Lane stopped.')
        worker_result = self.store.message_save('1:2', 'worker_result', 'Build finished.')
        for message in (event, worker_result):
            with self.subTest(kind=message['kind']):
                result = self.call('telegram.send', {'text': 'Acknowledged.', 'reply_to': message['id']})
                self.assertTrue(result.ok, result.text)
                row = self.store.db.execute('SELECT reply_to FROM outbox WHERE id=?',
                                            (result.data['outbox'],)).fetchone()
                self.assertEqual(result.text, 'Telegram message queued. Sent without a quote.')
                self.assertFalse(result.data['quoted'])
                self.assertIsNone(row['reply_to'])

    def test_home_control_preserves_native_session_ownership(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.store.put('coordinator_session', 'original-native-session')
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'other',?,1)",
                              (self.temp.name,))
        self.assertTrue(self.call('topic.home', {'topic': '1:3'}).ok)
        self.assertEqual(self.store.get('coordinator_home_topic'), '1:3')
        self.assertEqual(self.store.get('coordinator_session_topic'), '1:2')
        self.assertEqual(self.store.get('coordinator_session'), 'original-native-session')
        service = Service(self.store, None, None, Path(self.temp.name))
        self.assertEqual(service.home_topic(), '1:3')
        self.assertEqual(service.session_key('1:2'), 'coordinator')
        self.assertEqual(service.session_key('1:3'), 'coordinator:1:3')
        self.assertTrue(self.call('topic.home', {'topic': '1:2'}).ok)
        self.assertEqual(self.store.get('coordinator_session_topic'), '1:2')
        self.assertFalse(self.call('topic.home', {'topic': '1:9'}).ok)
        self.store.db.execute("UPDATE topics SET enabled=0 WHERE id='1:3'")
        self.assertFalse(self.call('topic.home', {'topic': '1:3'}).ok)

    def test_claude_worker_is_refused_when_no_claude_account_is_configured(self):
        self.store.put('accounts', {})
        task = self.store.task_create('1:2', 'Work', worktree=self.temp.name)
        result = self.call('workers.spawn', {'task': task['id'], 'provider': 'claude', 'prompt': 'Go',
                                             'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertFalse(result.ok)
        self.assertIn('No Claude account is connected. Use provider codex.', result.text)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers').fetchone()[0], 0)

    def test_first_bind_selects_home_and_later_bind_preserves_it(self):
        self.assertIsNone(Service(self.store, None, None, Path(self.temp.name)).home_topic())
        self.store.bind('1:2', self.temp.name, 'test', enabled=True)
        self.assertEqual(self.store.get('coordinator_home_topic'), '1:2')
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('1:3',1,3,'other','')")
        self.store.bind('1:3', self.temp.name, 'other', enabled=True)
        self.assertEqual(self.store.get('coordinator_home_topic'), '1:2')

    def test_disabled_home_can_be_cleared_without_changing_session_ownership(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.store.put('coordinator_session', 'native-session')
        self.store.put('coordinator_host', {'id': 'original'})
        self.assertTrue(self.call('topic.disable').ok)
        self.assertTrue(self.call('topic.home', {'topic': '1:2', 'clear': True}).ok)
        self.assertIsNone(self.store.get('coordinator_home_topic'))
        self.assertEqual(self.store.get('coordinator_session_topic'), '1:2')
        self.assertEqual(self.store.get('coordinator_session'), 'native-session')
        self.assertEqual(self.store.get('coordinator_host'), {'id': 'original'})
        self.assertEqual(Service(self.store, None, None, Path(self.temp.name)).session_key('1:2'), 'coordinator')
        self.assertFalse(self.call('topic.home', {'topic': '1:2', 'clear': True}).ok)

    def test_clearing_another_channel_refuses_and_preserves_home(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'other',?,1)",
                              (self.temp.name,))
        self.assertFalse(self.call('topic.home', {'topic': '1:3', 'clear': True}).ok)
        self.assertEqual(self.store.get('coordinator_home_topic'), '1:2')

    def test_disabled_bind_does_not_select_home(self):
        self.assertTrue(self.call('topic.bind', {'topic': '1:2', 'cwd': self.temp.name,
                                               'name': 'test', 'enable': False}).ok)
        self.assertIsNone(self.store.get('coordinator_home_topic'))
        self.assertTrue(self.call('topic.bind', {'topic': '1:2', 'cwd': self.temp.name,
                                               'name': 'test', 'enable': True}).ok)
        self.assertEqual(self.store.get('coordinator_home_topic'), '1:2')

    def test_only_land_commit_accepts_a_holder(self):
        self.assertEqual(control_api.find('land.commit').params['holder'], 'str?')
        for op in ('land.register', 'land.resolve', 'land.status'):
            with self.subTest(op=op):
                result = self.call(op, {'holder': 'example'})
                self.assertEqual(result.state, 'refused')
                self.assertIn('does not take a parameter named holder', result.text)

    def test_manifest_exposes_v2_and_menu_ops_without_removed_ops(self):
        ids = [op.id for op in control_api.OPS]
        self.assertEqual(len(ids), len(set(ids)))
        for required in ('telegram.send', 'tasks.create', 'tasks.update', 'tasks.get', 'tasks.list', 'tasks.wait',
                         'pending.list', 'pending.fire', 'pending.cancel',
                         'worktree.create', 'workers.spawn', 'workers.steer', 'workers.stop',
                         'workers.list', 'workers.goal', 'service.restart', 'settings.show',
                         'account.enable', 'account.disable', 'topic.setup_new'):
            self.assertIn(required, ids)
        for removed in ('audit.list', 'held.list', 'topic.resume', 'service.restart_request',
                        'telegram.token', 'worker.stop', 'worker.steer', 'ops.list', 'workers.limit',
                        'model.planning', 'topic.provider', 'account.select', 'account.rename',
                        'account.selection_auto', 'account.access', 'account.threshold'):
            self.assertNotIn(removed, ids)
        for op in control_api.OPS:
            self.assertIn(op.kind, (control_api.READ, control_api.WRITE))
            self.assertIn(op.transport, ('store', control_api.SERVICE))
            for kind in op.params.values():
                self.assertIn(kind.rstrip('?'), control_api.TYPES)
            if op.transport == 'store':
                self.assertTrue(callable(control_api._handler(op)))

    def test_account_remove_and_targeted_add_are_in_control_manifest(self):
        remove = control_api.find('account.remove')
        self.assertEqual((remove.kind, remove.transport, remove.params),
                         (control_api.WRITE, 'store', {'alias': 'alias'}))
        self.assertEqual(mcp.input_schema(remove)['required'], ['alias'])
        schema = mcp.input_schema(control_api.find('account.add'))
        self.assertEqual(schema['properties']['alias'], {'type': 'string'})
        self.assertNotIn('alias', schema['required'])
        self.assertNotIn('account_remove', {tool['name'] for tool in mcp.tools_list()})
        self.assertIn('99%', control_api.find('account.codex_reset').description)

    def account_fixture(self, provider, logged_in=False):
        directory = Path(self.temp.name) / provider
        previous = Path(self.temp.name) / (provider + '-previous')
        directory.mkdir()
        previous.mkdir()
        for folder in (directory, previous):
            (folder / 'history.jsonl').write_text('native history\n')
        key, status_key, blocks_key = (('codex_accounts', 'codex_account_status', 'codex_account_blocks')
                                        if provider == 'codex' else ('accounts', 'account_status', 'account_blocks'))
        self.store.put(key, {'work': {'config_dir': str(directory), 'enabled': False,
                                     'previous_config_dirs': [str(previous), str(directory)]},
                             'other': {'config_dir': None, 'enabled': False}})
        self.store.put(status_key, {'work': {'identity': {'email': 'work@example.com', 'logged_in': logged_in}},
                                    'other': {'identity': {'logged_in': False}}})
        self.store.put(blocks_key, {'work': {'reason': 'quota', 'until': None},
                                    'other': {'reason': 'quota', 'until': None}})
        return directory, previous, key, status_key, blocks_key

    def test_targeted_account_add_infers_provider_and_uses_fresh_folder(self):
        self.store.put('bot_username', 'torii_test_bot')
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                self.store.put('accounts', {})
                self.store.put('codex_accounts', {})
                directory, _, _, _, _ = self.account_fixture(provider)
                self.store.put('account_signin', None)
                with patch('coordinator.signin.accounts_root', return_value=Path(self.temp.name) / 'claude-new'), \
                     patch('coordinator.codex_accounts.accounts_root', return_value=Path(self.temp.name) / 'codex-new'):
                    result = self.call('account.add', {'alias': 'work',
                                                       'provider': 'claude' if provider == 'codex' else 'codex'})
                self.assertTrue(result.ok, result.text)
                record = self.store.get('account_signin')
                self.assertEqual(record['target'], 'work')
                self.assertEqual(record.get('provider', 'claude'), provider)
                new = Path(record['config_dir'])
                self.assertEqual(new.parent, Path(self.temp.name) / (provider + '-new'))
                self.assertTrue(new.name.startswith('.torii-'))
                self.assertFalse(new.exists())
                self.assertEqual((directory / 'history.jsonl').read_text(), 'native history\n')

    def test_signed_in_accounts_are_removed_unless_a_worker_runs_on_them(self):
        self.store.put('bot_username', 'torii_test_bot')
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('9:9',9,9,'t','',1)")
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                self.store.put('accounts', {})
                self.store.put('codex_accounts', {})
                directory, _, key, _, _ = self.account_fixture(provider, logged_in=True)
                before = list(self.store.db.execute('SELECT key,value FROM settings ORDER BY key'))
                added = self.call('account.add', {'alias': 'work'})
                self.assertEqual((added.state, added.text), ('refused', 'work@example.com is already signed in.'))
                with self.store.db:
                    worker = self.store.db.execute(
                        "INSERT INTO workers(topic,provider,prompt,status,account_alias,created,updated) "
                        "VALUES ('9:9',?,'x','running','work',0,0)", (provider,)).lastrowid
                removed = self.call('account.remove', {'alias': 'work'})
                self.assertEqual((removed.state, removed.text),
                                 ('refused', 'A worker is running on work@example.com. Remove it after that worker ends.'))
                self.assertEqual(list(self.store.db.execute('SELECT key,value FROM settings ORDER BY key')), before)
                with self.store.db:
                    self.store.db.execute("UPDATE workers SET status='done' WHERE id=?", (worker,))
                removed = self.call('account.remove', {'alias': 'work'})
                self.assertEqual((removed.ok, removed.text), (True, 'Removed work@example.com.'))
                self.assertNotIn('work', self.store.get(key))
                self.assertEqual((directory / 'history.jsonl').read_text(), 'native history\n')

    def test_account_remove_refuses_pending_target_without_mutation(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                self.store.put('accounts', {})
                self.store.put('codex_accounts', {})
                self.account_fixture(provider)
                self.store.put('account_signin', {'target': 'work', 'provider': provider, 'state': 'cancelled'})
                before = list(self.store.db.execute('SELECT key,value FROM settings ORDER BY key'))
                result = self.call('account.remove', {'alias': 'work'})
                self.assertEqual((result.state, result.text),
                                 ('refused', 'A sign-in for this account is open. Finish or cancel it first.'))
                self.assertEqual(list(self.store.db.execute('SELECT key,value FROM settings ORDER BY key')), before)

    def test_account_remove_clears_provider_records_and_keeps_all_folders(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                self.store.put('accounts', {})
                self.store.put('codex_accounts', {})
                directory, previous, key, status_key, blocks_key = self.account_fixture(provider)
                self.store.put('account_dirs_removed', [str(previous / '..' / previous.name)])
                self.store.put('codex_active_account', 'work')
                self.store.put('account_signin', {'target': 'other', 'state': 'starting'})
                result = self.call('account.remove', {'alias': 'work'})
                self.assertEqual((result.ok, result.text), (True, 'Removed work@example.com.'))
                self.assertEqual(self.store.get(key), {'other': {'config_dir': None, 'enabled': False}})
                self.assertEqual(self.store.get(status_key), {'other': {'identity': {'logged_in': False}}})
                self.assertEqual(self.store.get(blocks_key), {'other': {'reason': 'quota', 'until': None}})
                self.assertEqual(self.store.get('account_dirs_removed'), [str(previous.resolve()),
                                                                          str(directory.resolve())])
                self.assertEqual(self.store.get('codex_active_account'), None if provider == 'codex' else 'work')
                for folder in (directory, previous):
                    self.assertEqual((folder / 'history.jsonl').read_text(), 'native history\n')
                self.assertEqual(self.store.db.execute('SELECT count(*) FROM service_requests').fetchone()[0], 0)

    def test_unknown_account_target_and_remove_refuse_without_mutation(self):
        before = list(self.store.db.execute('SELECT key,value FROM settings ORDER BY key'))
        for op in ('account.add', 'account.remove'):
            with self.subTest(op=op):
                result = self.call(op, {'alias': 'missing'})
                self.assertEqual((result.state, result.text),
                                 ('refused', 'Account is not registered. Use /accounts to list registered aliases.'))
                self.assertEqual(list(self.store.db.execute('SELECT key,value FROM settings ORDER BY key')), before)

    def test_local_task_create_without_a_channel_names_the_topic_parameter(self):
        result = control_api.call(self.store, 'tasks.create', {'title': 'Ship unit 2'})
        self.assertEqual((result.state, result.text), ('refused', 'tasks.create needs topic (a channel ID) or message.'))

    def test_reports_require_current_binding_even_for_disabled_topics(self):
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('8:0',8,0,'stale','')")
        for mode, chat in (('group', -10042),):
            with self.subTest(mode=mode):
                self.store.put('mode', mode)
                self.store.put('group', -10042)
                self.store.db.execute("UPDATE topics SET chat=?,enabled=0 WHERE id='1:2'", (chat,))
                stale = self.call('telegram.send', {'topic': '8:0', 'text': 'Private report'})
                self.assertFalse(stale.ok)
                self.assertIn('current Telegram binding', stale.text)
                self.assertTrue(self.call('telegram.send', {'text': 'Status'}).ok)
                row = self.store.pending_delivery()
                self.assertEqual(row['chat'], chat)
                self.store.delivered(row['id'], 100)
        self.store.put('owner', None)
        self.assertFalse(self.call('telegram.send', {'text': 'Unpaired'}).ok)
        self.assertIsNone(self.store.pending_delivery())

    def test_tasks_and_telegram_send_use_store(self):
        created = self.call('tasks.create', {'title': 'Ship unit 2', 'notes': 'Test it'})
        self.assertTrue(created.ok)
        task = created.data
        self.assertEqual((task['topic'], task['number'], task['status']), ('1:2', 1, 'open'))
        updated = self.call('tasks.update', {'task': task['id'], 'status': 'done', 'delivered': 'Closed in test.', 'decisions': [], 'open': []})
        self.assertEqual(updated.data['status'], 'done')
        self.assertEqual(self.call('tasks.get', {'task': task['id']}).data['title'], 'Ship unit 2')
        self.assertEqual(len(self.call('tasks.list', {'status': 'done'}).data), 1)
        self.assertFalse(self.call('tasks.update', {'task': task['id'], 'status': 'waiting'}).ok)
        sent = self.call('telegram.send', {'text': 'Done', 'buttons': [[{'text': 'Open', 'callback_data': 'open'}]]})
        row = self.store.db.execute('SELECT * FROM outbox WHERE id=?', (sent.data['outbox'],)).fetchone()
        self.assertEqual(row['text'], 'Done')
        self.assertEqual(json.loads(row['reply_markup'])['inline_keyboard'][0][0]['text'], 'Open')

    def test_owner_job_closes_as_done_without_an_owner_report(self):
        owner = self.store.message_save('1:2', 'owner', 'Do it', telegram_message=50)['id']
        job = self.store.task_create('1:2', 'Owner job', origin=owner)
        result = self.call('tasks.update', {'task': job['id'], 'status': 'done', 'delivered': 'Closed in test.', 'decisions': [], 'open': []})
        self.assertTrue(result.ok, result.text)
        self.assertEqual(self.store.task_get(job['id'])['status'], 'done')
        self.assertEqual(self.store.task_iterations(job['id'])[-1]['outcome'], 'done')
        self.assertIsNone(self.store.pending_delivery())

    def test_dropped_and_non_owner_jobs_close_without_report(self):
        owner = self.store.message_save('1:2', 'owner', 'Do it', telegram_message=51)['id']
        job = self.store.task_create('1:2', 'Owner job', origin=owner)
        self.assertFalse(self.call('tasks.update', {'task': job['id'], 'status': 'dropped', 'delivered': 'Closed in test.', 'decisions': [], 'open': []}).ok)
        self.assertTrue(self.call('tasks.update', {'task': job['id'], 'status': 'dropped', 'delivered': 'Closed in test.', 'decisions': [], 'open': [], 'note': 'No longer needed'}).ok)
        internal = self.store.task_create('1:2', 'Internal')
        self.assertTrue(self.call('tasks.update', {'task': internal['id'], 'status': 'done', 'delivered': 'Closed in test.', 'decisions': [], 'open': []}).ok)

    def test_ledger_report_and_worker_permissions(self):
        from coordinator import records_format, records_journal
        owner = self.store.message_save('1:2', 'owner', 'A' * 5000, telegram_message=55)['id']
        job = self.store.task_create('1:2', 'Ledger', origin=owner)
        self.store.task_update(job['id'], worktree=self.temp.name)
        worker = self.call('workers.spawn', {'task': job['id'], 'provider': 'claude', 'prompt': 'Work',
                                             'kind': 'general', 'message': owner_request(self.store, job['id'])}).data['worker']
        refused = control_api.call(self.store, 'tasks.update', {'task': job['id'], 'status': 'done', 'delivered': 'Closed in test.', 'decisions': [], 'open': []}, source_worker=worker)
        self.assertFalse(refused.ok)
        self.assertIn('Workers do not close jobs', refused.text)
        refused = control_api.call(self.store, 'tasks.update', {'task': job['id'], 'secrets': 'API_KEY'}, source_worker=worker)
        self.assertFalse(refused.ok)
        self.assertIn('Workers do not declare secrets', refused.text)
        self.assertTrue(control_api.call(self.store, 'tasks.note', {'task': job['id'], 'text': 'Evidence'}, source_worker=worker).ok)
        outbox = self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0]
        refused = control_api.call(self.store, 'telegram.send', {'topic': '1:2', 'task': job['id'], 'text': 'Hi owner'},
                                   source_worker=worker)
        self.assertFalse(refused.ok)
        self.assertEqual(refused.state, 'refused')
        self.assertIn('events.post', refused.text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], outbox)
        self.store.worker_complete(worker, {'success': True, 'text': 'Worker result'})
        records_journal.result_entries_in_thread(self.store.directory)
        sent = self.call('telegram.send', {'task': job['id'], 'text': 'Owner report'})
        self.assertTrue(sent.ok, sent.text)
        entries = records_journal.journal(self.store, job['id'])
        self.assertEqual([entry['kind'] for entry in entries], ['note', 'result', 'report'])
        self.assertIn('storage', entries[1])
        self.store.task_update(job['id'], status='done')
        data, body = records_format.read(records_journal.path(self.store.directory, job))
        self.assertEqual(body['outcome'], 'Owner report')
        self.assertTrue(body['ask'].endswith('…[+1000 chars]'))

    def test_workers_cannot_restart_the_service_or_message_the_owner(self):
        owner = self.store.message_save('1:2', 'owner', 'Do it', telegram_message=56)['id']
        job = self.store.task_create('1:2', 'Refusals', origin=owner)
        self.store.task_update(job['id'], worktree=self.temp.name)
        worker = self.call('workers.spawn', {'task': job['id'], 'provider': 'claude', 'prompt': 'Work',
                                             'kind': 'general', 'message': owner_request(self.store, job['id'])}).data['worker']
        requests = self.store.db.execute('SELECT COUNT(*) FROM service_requests').fetchone()[0]
        outbox = self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0]
        for op, params, refusal in (
                ('service.restart', {'reason': 'Load new code'}, 'Workers do not restart the service'),
                ('telegram.send', {'topic': '1:2', 'text': 'Hi owner'}, 'Workers do not message the owner')):
            with self.subTest(op=op):
                refused = control_api.call(self.store, op, params, source_worker=worker)
                self.assertFalse(refused.ok)
                self.assertEqual(refused.state, 'refused')
                self.assertIn(refusal, refused.text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM service_requests').fetchone()[0], requests)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], outbox)
        restart = self.call('service.restart', {'reason': 'Load new code'})
        self.assertTrue(restart.ok, restart.text)
        self.assertEqual(restart.state, 'queued')

    def test_events_post_description_carries_the_messaging_rules(self):
        description = control_api.BY_ID['events.post'].description
        for text in ('events_post MCP tool', '🤖', 'omit --from', 'put --from with their own name right after call'):
            self.assertIn(text, description)

    def test_delegation_acks_cli_and_settings(self):
        from coordinator.__main__ import ctl
        self.assertIs(self.call('settings.get').data['delegation_acks'], True)
        self.assertFalse(self.call('delegation.acks', {'enabled': 'maybe'}).ok)
        for enabled in (False, True):
            args = Namespace(operation='call', op='delegation.acks', topic=None,
                             pairs=['enabled=' + str(enabled).lower()])
            with redirect_stdout(StringIO()) as output:
                self.assertEqual(ctl(args, self.store), 0)
            self.assertTrue(json.loads(output.getvalue())['ok'])
            self.assertIs(self.call('settings.get').data['delegation_acks'], enabled)

    def test_events_notes_toggles_setting_via_control_api(self):
        op = control_api.find('events.notes')
        self.assertEqual((op.kind, op.transport, op.params),
                         (control_api.WRITE, 'store', {'enabled': 'bool'}))
        self.assertIs(self.call('settings.get').data['event_notes'], False)
        bad = self.call('events.notes', {'enabled': 'maybe'})
        self.assertEqual((bad.ok, bad.state), (False, 'refused'))
        self.assertIs(self.call('events.notes', {'enabled': True}).ok, True)
        self.assertIs(self.call('settings.get').data['event_notes'], True)
        self.assertIs(self.call('events.notes', {'enabled': False}).ok, True)
        self.assertIs(self.call('settings.get').data['event_notes'], False)

    def test_failed_result_journal_does_not_fail_completion(self):
        job = self.store.task_create('1:2', 'Ledger')
        self.store.task_update(job['id'], worktree=self.temp.name)
        worker = self.call('workers.spawn', {'task': job['id'], 'provider': 'claude', 'prompt': 'Work',
                                             'kind': 'general', 'message': owner_request(self.store, job['id'])}).data['worker']
        from coordinator import records_journal
        completed = self.store.worker_complete(worker, {'success': True, 'text': 'Done'})
        with patch('coordinator.records_journal.journal_add', side_effect=OSError('unavailable')):
            records_journal.result_entries_in_thread(self.store.directory)
        self.assertEqual(completed['kind'], 'worker_result')
        self.assertTrue(self.store.db.execute("SELECT 1 FROM problems WHERE area='records' AND code='journal-failed' AND task=?", (job['id'],)).fetchone())
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM worker_ledger_pending').fetchone()[0], 1)
        with self.store.db:
            self.store.db.execute('UPDATE worker_ledger_pending SET attempted=0')
        records_journal.result_entries_in_thread(self.store.directory)
        records_journal.result_entries_in_thread(self.store.directory)
        entries = records_journal.journal(self.store, job['id'])
        self.assertEqual([entry['kind'] for entry in entries], ['result'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM worker_ledger_pending').fetchone()[0], 0)

    def test_system_entry_refuses_an_unavailable_vault(self):
        from coordinator import records_journal
        from coordinator.vault import VaultError
        job = self.store.task_create('1:2', 'Ledger')
        with patch('coordinator.store._known_token_scrubber', side_effect=VaultError('unavailable')):
            self.assertFalse(records_journal.system_entry(self.store, job, 'result', 'sensitive', worker=1))
        self.assertEqual(records_journal.journal(self.store, job['id']), [])
        self.assertTrue(self.store.db.execute("SELECT 1 FROM problems WHERE area='records' AND code='journal-failed' AND task=?", (job['id'],)).fetchone())

    def test_telegram_send_refuses_invalid_buttons_without_queueing(self):
        for text, callback in (('ok', ''), ('ok', 'x' * 65), ('ok', 'é' * 33), ('', 'ok')):
            for encode in (lambda value: value, json.dumps):
                with self.subTest(text=text, callback=callback, encode=encode):
                    result = self.call('telegram.send', {'text': 'Report', 'buttons': encode([
                        [{'text': text, 'callback_data': callback}]])})
                    self.assertFalse(result.ok)
                    self.assertIn('buttons', result.text)
                    self.assertEqual(self.store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 0)

    def test_telegram_send_accepts_callback_byte_limits(self):
        for callback in ('x', 'x' * 64, 'é' * 32):
            with self.subTest(callback=callback):
                result = self.call('telegram.send', {'text': 'Report', 'buttons': [
                    [{'text': 'ok', 'callback_data': callback}]]})
                self.assertTrue(result.ok, result.text)
                row = self.store.db.execute('SELECT reply_markup FROM outbox WHERE id=?',
                                            (result.data['outbox'],)).fetchone()
                self.assertEqual(json.loads(row['reply_markup'])['inline_keyboard'][0][0]['callback_data'], callback)

    def test_completion_evidence_remains_readable_after_job_closes(self):
        created = self.call('tasks.create', {'title': 'Completion evidence'})
        self.assertTrue(created.ok, created.text)
        task = created.data
        self.store.task_update(task['id'], worktree=self.temp.name)
        ready = self.call('tasks.update', {'task': task['id'], 'stage': 'ready'})
        self.assertTrue(ready.ok, ready.text)
        ci = self.call('tasks.update', {'task': task['id'], 'stage': 'ci', 'notes': 'PR 12 sha abc run 34'})
        self.assertTrue(ci.ok, ci.text)
        worker = self.call('workers.spawn', {'task': task['id'], 'provider': 'claude', 'prompt': 'Run checks',
                                             'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertTrue(worker.ok, worker.text)
        result_text = 'Ran ./scripts/verify-local.py: 812 tests OK'
        completed = self.store.worker_complete(worker.data['worker'], {'success': True, 'text': result_text})
        self.assertEqual(completed['kind'], 'worker_result')
        closed = self.call('tasks.update', {'task': task['id'], 'status': 'done', 'delivered': 'Closed in test.', 'decisions': [], 'open': []})
        self.assertTrue(closed.ok, closed.text)
        fetched = self.call('tasks.get', {'task': task['id']})
        self.assertTrue(fetched.ok, fetched.text)
        self.assertEqual([stamp['stage'] for stamp in fetched.data['stamps']], ['ready', 'ci'])
        self.assertEqual([line.split(':', 1)[0] for line in fetched.text.splitlines()[1:]], ['ready', 'ci'])
        self.assertEqual(fetched.data['notes'], 'PR 12 sha abc run 34')
        full_worker = self.call('workers.get', {'worker': worker.data['worker']})
        self.assertTrue(full_worker.ok, full_worker.text)
        self.assertEqual(full_worker.data['result']['text'], result_text)

    def test_telegram_send_translates_same_channel_message_number(self):
        message = self.store.message_save('1:2', 'owner', 'Question', telegram_message=5006)
        sent = self.call('telegram.send', {'text': 'Answer', 'reply_to': message['id']})
        row = self.store.db.execute('SELECT reply_to FROM outbox WHERE id=?', (sent.data['outbox'],)).fetchone()
        self.assertTrue(sent.ok)
        self.assertEqual(row['reply_to'], 5006)

    def test_telegram_send_reply_to_notice_overrides_task_origin(self):
        origin = self.store.message_save('1:2', 'owner', 'Build this', telegram_message=5006)
        task = self.call('tasks.create', {'message': origin['id'], 'title': 'Build'})
        event = self.store.message_event('1:2', 'Lane stopped.')
        sent = self.call('telegram.send', {'text': 'Acknowledged.', 'reply_to': event['id'],
                                           'task': task.data['number']})
        self.assertTrue(sent.ok, sent.text)
        row = self.store.db.execute('SELECT reply_to FROM outbox WHERE id=?', (sent.data['outbox'],)).fetchone()
        self.assertEqual(sent.text, 'Telegram message queued. Sent without a quote.')
        self.assertFalse(sent.data['quoted'])
        self.assertIsNone(row['reply_to'])

    def test_telegram_send_refuses_invalid_reply_targets(self):
        self.two_topics()
        cross_channel = self.store.message_save('1:3', 'owner', 'Other channel', telegram_message=7001)
        for message in (cross_channel['id'], 999999):
            result = self.call('telegram.send', {'text': 'Answer', 'reply_to': message})
            self.assertEqual((result.state, result.text), (
                'refused', 'reply_to must be the message=N number of a Telegram message in this channel; '
                'send without reply_to or use another number.'))

    def test_telegram_send_without_reply_target_keeps_none(self):
        sent = self.call('telegram.send', {'text': 'Broadcast'})
        row = self.store.db.execute('SELECT reply_to FROM outbox WHERE id=?', (sent.data['outbox'],)).fetchone()
        self.assertTrue(sent.ok)
        self.assertIsNone(row['reply_to'])

    def test_telegram_send_attachment_survives_source_move_and_is_cleaned_after_delivery(self):
        source = Path(self.store.directory) / 'source.pdf'
        source.write_bytes(b'attachment contents')
        sent = self.call('telegram.send', {'text': 'Attached', 'image': str(source)})
        self.assertTrue(sent.ok, sent.text)
        row = self.store.db.execute('SELECT image FROM outbox WHERE id=?', (sent.data['outbox'],)).fetchone()
        queued = Path(row['image'])
        self.assertNotEqual(queued, source)
        source.rename(source.with_name('moved.pdf'))
        self.assertEqual(queued.read_bytes(), b'attachment contents')
        trash = Path(self.temp.name) / 'trash'
        with patch('coordinator.host_os.trash_directory', return_value=trash):
            self.store.delivered(sent.data['outbox'], 12345)
        self.assertFalse(queued.exists())
        self.assertFalse(trash.exists())

    def test_telegram_send_missing_during_copy_is_refused_without_orphans(self):
        source = Path(self.store.directory) / 'source.png'
        source.write_bytes(b'proof')
        with patch('coordinator.control_api.shutil.copyfile', side_effect=FileNotFoundError('gone')):
            sent = self.call('telegram.send', {'text': 'Proof', 'image': str(source)})
        self.assertFalse(sent.ok)
        self.assertEqual(sent.state, 'refused')
        root = Path(self.store.directory) / 'outbox-attachments'
        self.assertFalse(root.exists() and list(root.iterdir()))

    def test_telegram_send_enqueue_failure_leaves_no_copy(self):
        source = Path(self.store.directory) / 'source.png'
        source.write_bytes(b'proof')
        with patch.object(self.store, 'enqueue_report', side_effect=RuntimeError('enqueue failed')):
            self.call('telegram.send', {'text': 'Proof', 'image': str(source)})
        root = Path(self.store.directory) / 'outbox-attachments'
        self.assertFalse(root.exists() and list(root.iterdir()))

    def test_failed_handler_problem_names_the_error_message(self):
        with patch.object(self.store, 'enqueue_report', side_effect=sqlite3.OperationalError('database is locked')):
            sent = self.call('telegram.send', {'text': 'Proof'})
        self.assertEqual(sent.state, 'failed')
        detail = self.store.db.execute("SELECT detail FROM problems WHERE area='control' AND code='handler-failed'").fetchone()[0]
        self.assertIn('telegram.send: OperationalError: database is locked', detail)

    def test_telegram_send_waits_out_another_process_holding_the_lock_past_the_busy_timeout(self):
        self.store.db.execute('PRAGMA busy_timeout=100')
        holder = sqlite3.connect(str(Path(self.store.directory) / 'state.sqlite'), isolation_level=None,
                                 check_same_thread=False)
        holder.execute('BEGIN IMMEDIATE')
        release = threading.Timer(0.5, holder.execute, ('COMMIT',))
        release.start()
        try:
            sent = self.call('telegram.send', {'text': 'Proof'})
        finally:
            release.join()
            holder.close()
        self.assertTrue(sent.ok, sent.text)
        self.assertEqual(self.store.db.execute('SELECT text FROM outbox WHERE id=?',
                                               (sent.data['outbox'],)).fetchone()[0], 'Proof')

    def test_telegram_send_transaction_rollback_leaves_no_copy(self):
        source = Path(self.store.directory) / 'source.png'
        source.write_bytes(b'proof')
        with self.assertRaises(RuntimeError):
            with self.store.db:
                sent = control_api.call(self.store, 'telegram.send', {'text': 'Proof', 'image': str(source)}, topic='1:2')
                self.assertTrue(sent.ok)
                raise RuntimeError('rollback')
        root = Path(self.store.directory) / 'outbox-attachments'
        self.assertFalse(root.exists() and list(root.iterdir()))

    def test_unavailable_attachment_deletes_copy(self):
        source = Path(self.store.directory) / 'source.png'
        source.write_bytes(b'proof')
        sent = self.call('telegram.send', {'text': 'Proof', 'image': str(source)})
        staged = Path(self.store.db.execute('SELECT image FROM outbox WHERE id=?', (sent.data['outbox'],)).fetchone()[0])
        self.store.image_unavailable(sent.data['outbox'])
        self.assertFalse(staged.parent.exists())

    def test_retired_attachment_is_deleted_after_transaction_commits(self):
        from coordinator import setup_flow
        source = Path(self.store.directory) / 'source.png'
        source.write_bytes(b'proof')
        sent = self.call('telegram.send', {'text': 'Proof', 'image': str(source)})
        staged = Path(self.store.db.execute('SELECT image FROM outbox WHERE id=?', (sent.data['outbox'],)).fetchone()[0])
        with self.assertRaises(RuntimeError):
            with self.store.db:
                setup_flow.topic_unreachable(self.store, {'topic': '1:2', 'thread': 2}, 'thread_not_found')
                self.assertTrue(staged.exists())
                raise RuntimeError('rollback')
        self.assertTrue(staged.exists())
        with self.store.db:
            setup_flow.topic_unreachable(self.store, {'topic': '1:2', 'thread': 2}, 'thread_not_found')
            self.assertTrue(staged.exists())
        self.assertFalse(staged.parent.exists())

    def test_telegram_send_image_and_multipart_replies_use_telegram_id(self):
        message = self.store.message_save('1:2', 'owner', 'Question', telegram_message=5006)
        image = Path(self.store.directory) / 'reply.png'
        image.write_bytes(b'image')
        sent = self.call('telegram.send', {'text': 'A' * 5000, 'reply_to': message['id'], 'image': str(image)})
        self.assertTrue(sent.ok, sent.text)
        rows = self.store.db.execute('SELECT reply_to,image FROM outbox WHERE topic=? ORDER BY id',
                                     ('1:2',)).fetchall()
        self.assertGreater(len(rows), 1)
        self.assertEqual([row['reply_to'] for row in rows], [5006] * len(rows))
        self.assertEqual(Path(rows[0]['image']).read_bytes(), image.read_bytes())
        self.assertTrue(all(row['image'] is None for row in rows[1:]))

    def test_telegram_send_as_document_persists_on_image_part_only(self):
        image = Path(self.store.directory) / 'original.jpg'
        image.write_bytes(b'jpeg')
        sent = self.call('telegram.send', {'text': 'A' * 5000, 'image': str(image), 'as_document': True})
        self.assertTrue(sent.ok, sent.text)
        rows = self.store.db.execute('SELECT image,as_document FROM outbox WHERE topic=? ORDER BY id',
                                     ('1:2',)).fetchall()
        self.assertGreater(len(rows), 1)
        self.assertEqual(rows[0]['as_document'], 1)
        self.assertTrue(all(row['as_document'] == 0 for row in rows[1:]))
        plain = self.call('telegram.send', {'text': 'Photo', 'image': str(image)})
        row = self.store.db.execute('SELECT as_document FROM outbox WHERE id=?', (plain.data['outbox'],)).fetchone()
        self.assertEqual(row['as_document'], 0)
        refused = self.call('telegram.send', {'text': 'No file', 'as_document': True})
        self.assertFalse(refused.ok)
        self.assertIn('as_document needs image', refused.text)

    def test_telegram_send_description_documents_message_tag_reply_to(self):
        description = control_api.BY_ID['telegram.send'].description
        self.assertIn('message=N number from a message tag in the same channel', description)

    def two_topics(self):
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'other',?,1)",
                                  (self.temp.name,))
        return (self.store.message_save('1:2', 'owner', 'build it')['id'],
                self.store.message_save('1:3', 'owner', 'think')['id'])

    def mcp(self, op, params):
        with self.store.db:
            return control_api.call(self.store, op, params, source='mcp')

    def test_coordinator_task_is_bound_to_the_topic_of_the_message_that_asked(self):
        asked, other = self.two_topics()
        missing = self.mcp('tasks.create', {'topic': '1:3', 'title': 'Guess'})
        self.assertEqual(missing.state, 'refused')
        self.assertIn('Pass the ID of the owner message', missing.text)
        self.assertEqual(self.mcp('tasks.create', {'message': 999, 'title': 'Lost'}).state, 'refused')
        created = self.mcp('tasks.create', {'message': other, 'title': 'Brainstorm'})
        self.assertTrue(created.ok, created.text)
        self.assertEqual((created.data['topic'], created.data['number']), ('1:3', 1))
        crossed = self.mcp('tasks.create', {'message': other, 'topic': '1:2', 'title': 'Wrong list'})
        self.assertEqual(crossed.state, 'refused')
        self.assertIn('came from channel 1:3, not 1:2', crossed.text)
        self.assertEqual(self.store.tasks_list('1:2'), [])
        allowed = self.mcp('tasks.create', {'message': other, 'topic': '1:2', 'cross_topic': True, 'title': 'Asked'})
        self.assertEqual(allowed.data['topic'], '1:2')
        same = self.mcp('tasks.create', {'message': asked, 'topic': '1:2', 'title': 'Build'})
        self.assertEqual((same.data['topic'], same.data['number']), ('1:2', 2))

    def test_stale_tasks_are_open_tasks_idle_past_the_hours_with_no_active_worker(self):
        now = time.time()
        titles = ('Idle', 'Recent', 'Running', 'Done', 'Idle worker', 'Waiting for quota')
        tasks = {title: self.store.task_create('1:2', title) for title in titles}
        with self.store.db:
            for title, updated in (('Idle', now - 7 * 3600), ('Recent', now - 3600), ('Running', now - 9 * 3600),
                                   ('Done', now - 9 * 3600), ('Idle worker', now - 10 * 3600),
                                   ('Waiting for quota', now - 9 * 3600)):
                self.store.db.execute('UPDATE tasks SET updated=?,status=? WHERE id=?',
                                      (updated, 'done' if title == 'Done' else 'open', tasks[title]['id']))
            for title, status, updated in (('Running', 'running', now - 9 * 3600),
                                           ('Idle worker', 'done', now - 8 * 3600),
                                           ('Waiting for quota', 'waiting_for_quota', now - 9 * 3600)):
                self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,status,created,updated)
                    VALUES (?,'1:2','claude','p',?,?,?)''', (tasks[title]['id'], status, updated, updated))
        stale = self.call('tasks.stale')
        self.assertEqual([row['title'] for row in stale.data['tasks']], ['Idle worker', 'Idle'])
        self.assertEqual(stale.data['tasks'][0]['workers'], 1)
        self.assertEqual([row['title'] for row in self.call('tasks.stale', {'hours': 1}).data['tasks']],
                         ['Idle worker', 'Idle', 'Recent'])
        self.assertIn('stale', {name.split('_')[1] for name in mcp.TOOLS if name.startswith('tasks_')})

    def test_task_reads_for_a_topic_show_only_that_topic(self):
        self.two_topics()
        mine = self.store.task_create('1:2', 'Mine')
        theirs = self.store.task_create('1:3', 'Theirs')
        self.assertEqual([row['title'] for row in self.mcp('tasks.list', {'topic': '1:3'}).data], ['Theirs'])
        self.assertEqual([row['title'] for row in self.call('tasks.list').data], ['Mine'])
        refused = self.mcp('tasks.get', {'task': mine['id'], 'topic': '1:3'})
        self.assertEqual(refused.state, 'refused')
        self.assertIsNone(refused.data)
        self.assertEqual(self.mcp('tasks.get', {'task': theirs['id'], 'topic': '1:3'}).data['title'], 'Theirs')
        self.assertEqual(self.mcp('tasks.get', {'task': mine['id']}).data['title'], 'Mine')

    def test_topic_names_are_display_only_and_ids_resolve_even_when_labels_repeat(self):
        self.two_topics()
        self.assertIsNone(control_api.resolve_topic(self.store, 'other'))
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:4',1,4,'Other',?,1)",
                                  (self.temp.name,))
        self.assertIsNone(control_api.resolve_topic(self.store, 'OTHER'))
        self.assertEqual(self.mcp('tasks.list', {'topic': 'other'}).state, 'refused')
        self.assertEqual(control_api.resolve_topic(self.store, '1:4'), '1:4')

    def test_topic_rename_queues_duplicate_labels_and_telegram_title_wins_later(self):
        self.two_topics()
        self.store.put('owner', 7)
        self.store.put('group', 1)
        result = self.call('topic.rename', {'name': 'other'})
        self.assertEqual((result.ok, result.state), (True, 'queued'))
        self.assertEqual(self.store.topic('1:2')['name'], 'test')
        request = self.store.db.execute('SELECT op,params FROM service_requests WHERE id=?',
                                        (result.data['request'],)).fetchone()
        self.assertEqual(request['op'], 'topic.rename')
        self.assertEqual(json.loads(request['params'])['name'], 'other')
        edited = {'update_id': 8, 'message': {'message_id': 8, 'from': {'id': 7}, 'message_thread_id': 2,
                                              'chat': {'id': 1, 'type': 'supergroup'},
                                              'forum_topic_edited': {'name': 'Telegram title'}}}
        self.assertEqual(self.store.accept(edited), 'service_event')
        self.assertEqual(self.store.topic('1:2')['name'], 'Telegram title')

    def test_task_secret_declarations_are_sorted_mapped_and_validated(self):
        created = self.call('tasks.create', {'title': 'Release', 'secrets': 'B_TOKEN,A_KEY,A_KEY'})
        self.assertTrue(created.ok, created.text)
        self.assertEqual(created.data['secrets'], ['A_KEY', 'B_TOKEN'])
        task = created.data['id']
        updated = self.call('tasks.update', {'task': task, 'secrets': ' GH_TOKEN=GITHUB_TOKEN_ORG , A_KEY=A_KEY'})
        self.assertEqual(updated.data['secrets'], ['A_KEY', 'GH_TOKEN=GITHUB_TOKEN_ORG'])
        self.assertEqual(self.call('tasks.update', {'task': task, 'secrets': ['NPM_TOKEN']}).data['secrets'],
                         ['NPM_TOKEN'])
        for invalid in ('PATH', 'NODE_REPL_AUTH_TOKEN', 'RUST_LOG', 'GIT_TOKEN=GITHUB_TOKEN', 'GH_TOKEN=lower', 'A_KEY=B_KEY,A_KEY=C_KEY', 'A_KEY,,B_KEY',
                        'GH_TOKEN=', ['A_KEY', 3]):
            refused = self.call('tasks.update', {'task': task, 'secrets': invalid})
            self.assertEqual(refused.state, 'refused', invalid)
            self.assertIn('secret names', refused.text)
        self.assertEqual(self.store.task_get(task)['secrets'], ['NPM_TOKEN'])
        cleared = self.call('tasks.update', {'task': task, 'secrets': ''})
        self.assertEqual(cleared.data['secrets'], [])
        self.assertIsNone(self.store.db.execute('SELECT secrets FROM tasks WHERE id=?', (task,)).fetchone()[0])
        self.assertEqual(self.call('tasks.get', {'task': task}).data['secrets'], [])

    def test_both_providers_accept_tasks_with_secrets(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name, secrets=['GITHUB_TOKEN'])
        spawned = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                                              'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertTrue(spawned.ok, spawned.text)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers').fetchone()[0], 1)
        self.assertTrue(self.call('workers.spawn', {'task': task['id'], 'provider': 'claude',
                                                    'prompt': 'Build it',
                                                        'kind': 'general', 'message': owner_request(self.store, task['id'])}).ok)

    def test_telegram_image_path_roots_and_refusals(self):
        root = Path(self.temp.name)
        project = root / 'project'
        project.mkdir()
        with self.store.db:
            self.store.db.execute("UPDATE topics SET cwd=? WHERE id='1:2'", (str(project),))
        topic_file = project / 'topic.png'
        topic_file.write_bytes(b'photo')
        task_root = root.parent / (root.name + '-task')
        outside = root.parent / (root.name + '-outside.png')
        task_root.mkdir()
        try:
            worktree_file = task_root / 'worktree.pdf'
            worktree_file.write_bytes(b'document')
            state_file = self.store.directory / 'state-image.png'
            state_file.write_bytes(b'state')
            task = self.store.task_create('1:2', 'Image task', worktree=str(task_root))
            for path in (topic_file, worktree_file, state_file):
                result = self.call('telegram.send', {'text': 'Attached', 'image': str(path)})
                self.assertTrue(result.ok, result.text)
                row = self.store.db.execute('SELECT image FROM outbox WHERE id=?',
                                            (result.data['outbox'],)).fetchone()
                self.assertEqual(Path(row['image']).read_bytes(), path.read_bytes())
            outside.write_bytes(b'outside')
            link = root / 'escape.png'
            link.symlink_to(outside)
            missing = root / 'missing.png'
            too_large = root / 'large.pdf'
            with too_large.open('wb') as output:
                output.truncate(50 * 1024 * 1024 + 1)
            refusals = ((outside, 'under'), (link, 'under'), (missing, 'does not exist'),
                        (too_large, 'too large'))
            for path, phrase in refusals:
                result = self.call('telegram.send', {'text': 'Attached', 'image': str(path)})
                self.assertFalse(result.ok)
                self.assertIn(phrase, result.text)
            relative = self.call('telegram.send', {'text': 'Attached', 'image': 'topic.png'})
            self.assertFalse(relative.ok)
            self.assertIn('absolute', relative.text)
            self.store.task_update(task['id'], status='done')
        finally:
            outside.unlink(missing_ok=True)
            worktree_file.unlink(missing_ok=True)
            task_root.rmdir()

    def test_telegram_image_refuses_token_and_agent_history(self):
        root = Path(self.temp.name)
        token = root / 'bot-token'
        token.write_text('dummy')
        self.store.token_file = token.resolve()
        history = root / '.claude' / 'history.txt'
        history.parent.mkdir()
        history.write_text('dummy')
        codex_history = root / '.codex' / 'history.txt'
        codex_history.parent.mkdir()
        codex_history.write_text('dummy')
        with patch('coordinator.control_api.Path.home', return_value=root):
            for path in (token, history, codex_history):
                result = self.call('telegram.send', {'text': 'Attached', 'image': str(path)})
                self.assertFalse(result.ok)

    def test_workers_require_worktree_and_both_providers_accept_goals(self):
        task = self.store.task_create('1:2', 'Build')
        self.assertFalse(self.call('workers.spawn', {'task': task['id'], 'provider': 'claude',
                                                       'prompt': 'Build it', 'work': 'dev',
                                                           'kind': 'general', 'message': owner_request(self.store, task['id'])}).ok)
        self.store.task_update(task['id'], worktree=self.temp.name)
        codex = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex',
                                           'prompt': 'Build it', 'goal': 'Tests pass',
                                               'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertTrue(codex.ok, codex.text)
        self.assertTrue(self.call('workers.goal', {'worker': codex.data['worker'], 'condition': 'New goal'}).ok)
        claude = self.call('workers.spawn', {'task': task['id'], 'provider': 'claude',
                                            'prompt': 'Build it', 'goal': 'Tests pass',
                                                'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertTrue(claude.ok)
        worker = claude.data['worker']
        self.assertEqual(self.store.db.execute('SELECT task,goal FROM workers WHERE id=?',
                                               (worker,)).fetchone()[:], (task['id'], 'Tests pass'))
        self.assertFalse(self.call('workers.goal', {'worker': worker, 'condition': 'x' * (control_api.TEXT_LIMIT + 1)}).ok)
        self.assertTrue(self.call('workers.goal', {'worker': worker, 'condition': 'clear'}).ok)
        self.assertIsNone(self.store.db.execute('SELECT goal FROM workers WHERE id=?', (worker,)).fetchone()[0])
        self.assertEqual(self.store.db.execute('SELECT op FROM service_requests').fetchone()[0], 'workers.goal')
        self.assertEqual(len(self.call('workers.list', {'task': task['id']}).data['workers']), 2)

    def test_workers_list_pages_short_summaries_and_workers_get_returns_the_full_record(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        ids = [self.call('workers.spawn', {'task': task['id'], 'provider': 'claude',
                                           'prompt': 'P%d ' % number + 'x' * 30000,
                                               'kind': 'general', 'message': owner_request(self.store, task['id'])}).data['worker']
               for number in range(5)]
        self.store.worker_complete(ids[0], {'success': True, 'text': 'R' * 30000})
        first = self.call('workers.list', {'limit': 2})
        self.assertEqual([row['id'] for row in first.data['workers']], [ids[4], ids[3]])
        self.assertEqual(first.data['next_before'], ids[3])
        self.assertLess(len(json.dumps(first.data)), 2000)
        self.assertEqual(set(first.data['workers'][0]), {
            'id', 'task', 'topic', 'provider', 'model', 'effort', 'work', 'kind', 'override_source', 'status', 'pid',
            'created', 'updated', 'prompt_head', 'result_head', 'iteration'})
        self.assertTrue(first.data['workers'][0]['prompt_head'].startswith('P4 xxx'))
        rest = self.call('workers.list', {'limit': 2, 'before': ids[1] + 1})
        self.assertEqual([row['id'] for row in rest.data['workers']], [ids[1], ids[0]])
        self.assertIsNone(rest.data['next_before'])
        self.assertEqual(rest.data['workers'][1]['result_head'], 'R' * control_api.HEAD + '…')
        done = self.call('workers.list', {'status': 'done'})
        self.assertEqual([row['id'] for row in done.data['workers']], [ids[0]])
        self.assertFalse(self.call('workers.list', {'limit': 0}).ok)
        self.assertFalse(self.call('workers.list', {'limit': control_api.WORKER_PAGE_LIMIT + 1}).ok)
        self.assertFalse(self.call('workers.list', {'status': 'lost'}).ok)
        full = self.call('workers.get', {'worker': ids[0]})
        self.assertEqual(len(full.data['prompt']), 30003)
        self.assertEqual(full.data['result']['text'], 'R' * 30000)
        self.assertFalse(self.call('workers.get', {'worker': 999}).ok)

    def workers_list_lease_fixture(self):
        job = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        other = self.store.task_create('1:2', 'Other', worktree=self.temp.name)
        third = self.store.task_create('1:2', 'Third', worktree=self.temp.name)
        numbers = itertools.count()

        def worker(task, work='dev', status='queued'):
            result = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex',
                                               'prompt': 'Build it %d' % next(numbers), 'work': work,
                                                   'kind': 'general', 'message': owner_request(self.store, task['id'])})
            self.assertTrue(result.ok, result.text)
            worker_id = result.data['worker']
            self.store.db.execute('UPDATE workers SET status=? WHERE id=?', (status, worker_id))
            return worker_id

        holder = worker(job, status='running')
        worker(job, status='running')
        held = [worker(job), worker(job)]
        research = worker(job, work='research')
        for status in ('waiting_for_secret', 'waiting_for_quota', 'done', 'interrupted'):
            worker(job, status=status)
        worker(other, work='research', status='running')
        worker(other)
        other_holder = worker(third, status='running')
        other_held = worker(third)
        return {held[0]: holder, held[1]: holder, other_held: other_holder}, research

    def test_workers_list_write_lease_names_running_holder(self):
        waits, research = self.workers_list_lease_fixture()
        full = self.call('workers.get', {'worker': min(waits)})
        statements = []
        self.store.db.set_trace_callback(statements.append)
        try:
            result = self.call('workers.list')
        finally:
            self.store.db.set_trace_callback(None)
        self.assertTrue(result.ok, result.text)
        for row in result.data['workers']:
            if row['id'] in waits:
                self.assertEqual(row.get('waits_for'), waits[row['id']])
            else:
                self.assertNotIn('waits_for', row)
        self.assertEqual(result.text, '\n'.join(
            'Worker %d: %s, job %s, kind general, effort %s, by owner_message' % (
                row['id'], row['status'], row['task'], row['effort']) +
            (', waits for worker %d' % waits[row['id']] if row['id'] in waits else '')
            for row in result.data['workers']))
        self.assertEqual(len(statements), 3, statements)
        for params, expected_ids in (({'limit': 1}, [max(waits)]),
                                     ({'before': research, 'limit': 2}, sorted(waits)[:2][::-1])):
            with self.subTest(params=params):
                statements = []
                self.store.db.set_trace_callback(statements.append)
                try:
                    page = self.call('workers.list', params)
                finally:
                    self.store.db.set_trace_callback(None)
                self.assertEqual([row['id'] for row in page.data['workers']], expected_ids)
                self.assertEqual([row['waits_for'] for row in page.data['workers']],
                                 [waits[worker] for worker in expected_ids])
                self.assertEqual(len(statements), 3, statements)
        for params in ([{'status': status} for status in control_api.WORKER_STATUSES if status != 'queued'] +
                       [{'before': research + 1, 'limit': 1}, {'before': 1}]):
            with self.subTest(params=params):
                statements = []
                self.store.db.set_trace_callback(statements.append)
                try:
                    page = self.call('workers.list', params)
                finally:
                    self.store.db.set_trace_callback(None)
                self.assertTrue(all('waits_for' not in row for row in page.data['workers']))
                self.assertNotIn('waits for worker', page.text)
                self.assertEqual(len(statements), 2, statements)
        self.assertEqual(self.call('workers.get', {'worker': min(waits)}), full)

    def test_spawning_worker_preserves_finished_workers_on_the_task(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        older = self.call('workers.spawn', {'task': task['id'], 'provider': 'claude',
                                           'prompt': 'Question',
                                               'kind': 'general', 'message': owner_request(self.store, task['id'])}).data['worker']
        self.store.db.execute("UPDATE workers SET status='done' WHERE id=?", (older,))
        newer = self.call('workers.spawn', {'task': task['id'], 'provider': 'claude', 'prompt': 'Continue',
                                            'kind': 'general', 'message': owner_request(self.store, task['id'])}).data['worker']
        self.assertEqual(self.store.db.execute('SELECT status FROM workers WHERE id=?', (older,)).fetchone()[0],
                         'done')
        self.assertEqual([row['id'] for row in self.call(
            'workers.list', {'task': task['id'], 'status': 'done'}).data['workers']], [older])
        self.assertEqual(self.call('workers.get', {'worker': older}).data['id'], older)
        self.assertEqual(self.store.db.execute('SELECT status FROM workers WHERE id=?', (newer,)).fetchone()[0],
                         'queued')

    def expected_spawn(self, worker, existing=False):
        task = self.store.db.execute('SELECT task FROM workers WHERE id=?', (worker,)).fetchone()[0]
        data = {'worker': worker, 'results': str(Path(self.temp.name).resolve() / 'results' / ('task-' + str(task)))}
        if existing:
            data['existing'] = True
        return data

    def test_spawn_dedupe_reuses_queued_worker(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                  'kind': 'general', 'message': owner_request(self.store, task['id'])}
        first = self.call('workers.spawn', params)
        before = [dict(row) for row in self.store.db.execute('SELECT * FROM workers')]
        second = self.call('workers.spawn', params)
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers').fetchone()[0], 1)
        self.assertEqual((first.ok, first.text, first.data),
                         (True, 'Worker %d queued.' % first.data['worker'], self.expected_spawn(first.data['worker'])))
        self.assertEqual((second.ok, second.text, second.data),
                         (True, 'Worker %d is already queued for this request.' % first.data['worker'],
                          self.expected_spawn(first.data['worker'], existing=True)))
        self.assertEqual([dict(row) for row in self.store.db.execute('SELECT * FROM workers')], before)

    def test_spawn_records_the_job_folders_its_brief_names(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Read results/task-77/PLAN.md',
                                    'kind': 'general', 'message': owner_request(self.store, task['id'])})
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT ref FROM task_refs WHERE task=?', (task['id'],))],
                         ['results/task-77/PLAN.md'])

    def test_a_brief_that_names_a_job_folder_again_renews_the_reference(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        with self.store.db:
            self.store.db.execute("INSERT INTO task_refs(task,ref,added) VALUES (?,'results/task-77/PLAN.md',1)", (task['id'],))
        before = time.time()
        self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Read results/task-77/PLAN.md',
                                    'kind': 'general', 'message': owner_request(self.store, task['id'])})
        added, = self.store.db.execute('SELECT added FROM task_refs WHERE task=?', (task['id'],)).fetchone()
        self.assertGreaterEqual(added, before)

    def test_spawn_dedupe_matches_only_active_statuses(self):
        for status in ('queued', 'waiting_for_secret', 'waiting_for_quota', 'running', 'done', 'interrupted'):
            with self.subTest(status=status):
                task = self.store.task_create('1:2', status, worktree=self.temp.name)
                params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                          'kind': 'general', 'message': owner_request(self.store, task['id'])}
                first = self.call('workers.spawn', params).data['worker']
                self.store.db.execute('UPDATE workers SET status=? WHERE id=?', (status, first))
                second = self.call('workers.spawn', params)
                rows = self.store.db.execute('SELECT id,status FROM workers WHERE task=? ORDER BY id',
                                             (task['id'],)).fetchall()
                if status in ('done', 'interrupted'):
                    self.assertEqual(len(rows), 2)
                    self.assertEqual([tuple(row) for row in rows], [(first, status), (second.data['worker'], 'queued')])
                    self.assertNotEqual(second.data['worker'], first)
                    self.assertEqual((second.ok, second.text, second.data),
                                     (True, 'Worker %d queued.' % second.data['worker'],
                                      self.expected_spawn(second.data['worker'])))
                else:
                    self.assertEqual([tuple(row) for row in rows], [(first, status)])
                    self.assertEqual((second.ok, second.text, second.data),
                                     (True, 'Worker %d is already %s for this request.' % (first, status),
                                      self.expected_spawn(first, existing=True)))

    def test_spawn_dedupe_excludes_worker_with_pending_stop(self):
        for state in ('queued', 'sending'):
            with self.subTest(stop_state=state):
                task = self.store.task_create('1:2', state, worktree=self.temp.name)
                params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                          'kind': 'general', 'message': owner_request(self.store, task['id'])}
                first = self.call('workers.spawn', params).data['worker']
                with self.store.db:
                    self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (first,))
                stop = self.call('workers.stop', {'worker': first})
                self.assertTrue(stop.ok, stop.text)
                self.assertEqual(stop.state, 'queued')
                if state == 'sending':
                    self.store.service_request_settle(stop.data['request'], 'sending')
                self.assertEqual(self.store.db.execute('SELECT state FROM service_requests WHERE id=?',
                    (stop.data['request'],)).fetchone()[0], state)

                second = self.call('workers.spawn', params)

                self.assertTrue(second.ok, second.text)
                self.assertNotEqual(second.data['worker'], first)
                self.assertEqual((second.text, second.data),
                                 ('Worker %d queued.' % second.data['worker'], self.expected_spawn(second.data['worker'])))
                self.assertEqual([tuple(row) for row in self.store.db.execute(
                    'SELECT id,status FROM workers WHERE task=? ORDER BY id', (task['id'],))],
                    [(first, 'running'), (second.data['worker'], 'queued')])

    def test_spawn_dedupe_excludes_interrupted_worker_after_settled_stop(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                  'kind': 'general', 'message': owner_request(self.store, task['id'])}
        first = self.call('workers.spawn', params).data['worker']
        with self.store.db:
            self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (first,))
        stop = self.call('workers.stop', {'worker': first})
        self.store.worker_complete(first, {'success': False, 'failure_code': 'owner_stopped'}, 'interrupted')
        self.store.service_request_settle(stop.data['request'], 'done', {'stop': 'stopped'})

        second = self.call('workers.spawn', params)

        self.assertTrue(second.ok, second.text)
        self.assertNotEqual(second.data['worker'], first)
        self.assertEqual((second.text, second.data),
                         ('Worker %d queued.' % second.data['worker'], self.expected_spawn(second.data['worker'])))
        self.assertEqual(self.store.db.execute('SELECT status FROM workers WHERE id=?', (first,)).fetchone()[0],
                         'interrupted')

    def test_spawn_dedupe_reuses_running_worker_after_settled_stop(self):
        for state in ('done', 'refused', 'uncertain'):
            with self.subTest(stop_state=state):
                task = self.store.task_create('1:2', state, worktree=self.temp.name)
                params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                          'kind': 'general', 'message': owner_request(self.store, task['id'])}
                first = self.call('workers.spawn', params).data['worker']
                with self.store.db:
                    self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (first,))
                stop = self.call('workers.stop', {'worker': first})
                self.store.service_request_settle(stop.data['request'], state)

                second = self.call('workers.spawn', params)

                self.assertEqual((second.ok, second.text, second.data),
                                 (True, 'Worker %d is already running for this request.' % first,
                                  self.expected_spawn(first, existing=True)))
                self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers WHERE task=?',
                                                       (task['id'],)).fetchone()[0], 1)

    def test_spawn_dedupe_excludes_worker_resumed_by_steer(self):
        for status in ('queued', 'waiting_for_secret', 'waiting_for_quota', 'running'):
            with self.subTest(status=status):
                task = self.store.task_create('1:2', status, worktree=self.temp.name)
                params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                          'kind': 'general', 'message': owner_request(self.store, task['id'])}
                first = self.call('workers.spawn', params).data['worker']
                completed = self.store.worker_complete(first, {'success': True, 'session_id': 'session-' + status})
                self.assertEqual((completed['kind'], completed['source_worker']), ('worker_result', first))
                steer = self.call('workers.steer', {'worker': first, 'prompt': 'Check the tests'})
                self.assertTrue(steer.ok, steer.text)
                service = Service(self.store, object(), object(), Path(self.temp.name))
                self.assertTrue(asyncio.run(service.controls_once()))
                resumed = service.workers.get(first)
                self.assertEqual((resumed['status'], resumed['prompt'], resumed['fresh'], resumed['session'],
                                  resumed['host']),
                                 ('queued', 'Check the tests', 0, 'session-' + status,
                                  'worker-%d-resume-%d' % (first, steer.data['request'])))
                with self.store.db:
                    self.store.db.execute('UPDATE workers SET status=? WHERE id=?', (status, first))

                second = self.call('workers.spawn', dict(params, prompt='Check the tests'))

                self.assertTrue(second.ok, second.text)
                self.assertNotEqual(second.data['worker'], first)
                self.assertEqual((second.text, second.data),
                                 ('Worker %d queued.' % second.data['worker'], self.expected_spawn(second.data['worker'])))
                fresh = service.workers.get(second.data['worker'])
                self.assertEqual((fresh['status'], fresh['prompt'], fresh['session'], fresh['fresh']),
                                 ('queued', 'Check the tests', None, 1))

    def test_spawn_dedupe_reuses_launched_worker_without_a_result(self):
        for status in ('running', 'waiting_for_quota'):
            with self.subTest(status=status):
                task = self.store.task_create('1:2', status, worktree=self.temp.name)
                params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                          'kind': 'general', 'message': owner_request(self.store, task['id'])}
                first = self.call('workers.spawn', params).data['worker']
                with self.store.db:
                    self.store.db.execute('UPDATE workers SET status=?,session=?,fresh=0 WHERE id=?',
                                          (status, 'session-1', first))

                second = self.call('workers.spawn', params)

                self.assertEqual((second.ok, second.text, second.data),
                                 (True, 'Worker %d is already %s for this request.' % (first, status),
                                  self.expected_spawn(first, existing=True)))
                self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers WHERE task=?',
                                                       (task['id'],)).fetchone()[0], 1)

    def test_spawn_dedupe_ignores_other_workers_stop_and_result(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                  'kind': 'general', 'message': owner_request(self.store, task['id'])}
        other = self.call('workers.spawn', dict(params, prompt='Other work')).data['worker']
        self.store.worker_complete(other, {'success': True, 'session_id': 'other-session'})
        with self.store.db:
            self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (other,))
        self.call('workers.stop', {'worker': other})
        first = self.call('workers.spawn', params).data['worker']
        self.call('workers.steer', {'worker': first, 'prompt': 'More input'})

        second = self.call('workers.spawn', params)

        self.assertEqual((second.ok, second.text, second.data),
                         (True, 'Worker %d is already queued for this request.' % first,
                          self.expected_spawn(first, existing=True)))
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers').fetchone()[0], 2)

    def test_spawn_dedupe_distinguishes_every_request_field(self):
        changes = {'provider': 'claude', 'prompt': 'Build something else', 'work': 'dev',
                   'model': 'gpt-6.1-sol', 'goal': 'Tests pass', 'effort': 'xhigh', 'task': None}
        for field, value in changes.items():
            with self.subTest(field=field):
                task = self.store.task_create('1:2', field, worktree=self.temp.name)
                params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                          'kind': 'general', 'message': owner_request(self.store, task['id'])}
                first = self.call('workers.spawn', params).data['worker']
                if field == 'task':
                    value = self.store.task_create('1:2', 'Other job', worktree=self.temp.name)['id']
                second = self.call('workers.spawn', dict(params, **{field: value}))
                self.assertTrue(second.ok, second.text)
                self.assertNotEqual(second.data['worker'], first)
                self.assertEqual(second.data, self.expected_spawn(second.data['worker']))
                self.assertEqual(second.text, 'Worker %d queued.' % second.data['worker'])
                self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers WHERE id IN (?,?)',
                                                       (first, second.data['worker'])).fetchone()[0], 2)

    def test_spawn_dedupe_normalizes_missing_effort_to_the_loadout_default(self):
        for first_effort, second_effort in (({}, {'effort': 'high'}), ({'effort': 'high'}, {})):
            with self.subTest(first=first_effort):
                task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
                params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                          'kind': 'general', 'message': owner_request(self.store, task['id'])}
                first = self.call('workers.spawn', dict(params, **first_effort)).data['worker']
                second = self.call('workers.spawn', dict(params, **second_effort))
                self.assertEqual(second.data, self.expected_spawn(first, existing=True))
                self.assertEqual(self.store.db.execute('SELECT effort FROM workers WHERE task=?',
                                                       (task['id'],)).fetchall()[0][0], 'high')
                self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers WHERE task=?',
                                                       (task['id'],)).fetchone()[0], 1)

    def test_spawn_writes_the_worker_row(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                  'kind': 'general', 'message': owner_request(self.store, task['id'])}
        with patch('coordinator.control_api.time.time', return_value=123.0):
            result = self.call('workers.spawn', params)
        rows = [dict(row) for row in self.store.db.execute('SELECT * FROM workers WHERE task=?', (task['id'],))]
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((result.ok, result.text, result.data),
                         (True, 'Worker %d queued.' % row['id'], self.expected_spawn(row['id'])))
        self.assertEqual((row['task'], row['topic'], row['provider'], row['prompt'], row['cwd'],
                          json.loads(row['workspace']), row['goal'], row['model'], row['effort'],
                          row['work'], row['status'], row['created'], row['updated']),
                         (task['id'], '1:2', 'codex', 'Build it', self.temp.name,
                          {'cwd': self.temp.name, 'isolated': True}, None, 'gpt-6.3-astra', 'high',
                          'research', 'queued', 123.0, 123.0))

    def test_spawn_dedupe_keeps_refusals_before_existing_worker(self):
        owner = self.store.message_save('1:2', 'owner', 'Use Claude for general work here.')['id']
        swap = self.call('loadout.swap', {'key': 'routes.general', 'value': 'claude', 'topic': '1:2',
                                         'until': '1d', 'reason': 'Owner pin', 'message': owner})
        self.assertTrue(swap.ok, swap.text)
        for reason in ('unknown', 'done', 'dropped', 'missing_worktree', 'accounts', 'spawn_refusal'):
            with self.subTest(reason=reason):
                task = self.store.task_create('1:2', reason, worktree=self.temp.name)
                params = {'task': task['id'], 'provider': 'claude', 'prompt': 'Build it', 'kind': 'general'}
                first = self.call('workers.spawn', params).data['worker']
                self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (first,))
                if reason == 'unknown':
                    params['task'] = 999999
                    expected = 'Unknown job.'
                elif reason in ('done', 'dropped'):
                    self.store.task_update(task['id'], status=reason)
                    expected = 'Workers require an open job.'
                elif reason == 'missing_worktree':
                    self.store.task_update(task['id'], worktree=str(Path(self.temp.name) / 'missing'))
                    expected = 'Create the job worktree first.'
                elif reason == 'accounts':
                    self.store.put('accounts', {})
                    expected = 'No Claude account is connected. Use provider codex.'
                else:
                    expected = 'Provider refuses this spawn.'
                with patch('coordinator.workers.spawn_refusal',
                           return_value=expected if reason == 'spawn_refusal' else None):
                    result = self.call('workers.spawn', params)
                self.assertEqual((result.ok, result.state, result.text), (False, 'refused', expected))
                self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers WHERE id>=?',
                                                       (first,)).fetchone()[0], 1)
                self.store.put('accounts', {'work': {'config_dir': None, 'enabled': True}})

    def test_spawn_dedupe_chooses_lowest_id(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        params = {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                  'kind': 'general', 'message': owner_request(self.store, task['id'])}
        first = self.call('workers.spawn', params).data['worker']
        self.store.db.execute('INSERT INTO workers (task,topic,provider,prompt,cwd,workspace,goal,model,effort,work,'
                              'created,updated) SELECT task,topic,provider,prompt,cwd,workspace,goal,model,effort,'
                              'work,created,updated FROM workers WHERE id=?', (first,))
        self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (first,))
        result = self.call('workers.spawn', params)
        self.assertEqual((result.ok, result.text, result.data),
                         (True, 'Worker %d is already running for this request.' % first,
                          self.expected_spawn(first, existing=True)))
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM workers').fetchone()[0], 2)

    def test_spawn_dedupe_locks_before_lookup(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        self.store.db.commit()
        statements = []
        self.store.db.set_trace_callback(statements.append)
        try:
            result = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Build it',
                                                 'kind': 'general', 'message': owner_request(self.store, task['id'])})
        finally:
            self.store.db.set_trace_callback(None)
        self.assertTrue(result.ok, result.text)
        normalized = [' '.join(sql.split()) for sql in statements]
        self.assertIn('BEGIN IMMEDIATE', normalized)
        begin = normalized.index('BEGIN IMMEDIATE')
        lookup = next(index for index, sql in enumerate(normalized) if sql.startswith('SELECT') and 'FROM workers' in sql)
        insert = next(index for index, sql in enumerate(normalized) if sql.startswith('INSERT INTO workers'))
        self.assertLess(begin, lookup)
        self.assertLess(lookup, insert)
        self.assertEqual(normalized[-1], 'COMMIT')

    def test_spawn_dedupe_reuses_worker_across_processes(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        owner = owner_request(self.store, task['id'])
        self.store.db.commit()
        code = """
import json
from pathlib import Path
import sys
from coordinator import control_api
from coordinator.store import Store
store = Store(Path(sys.argv[1]))
print('ready', flush=True)
sys.stdin.readline()
try:
    with store.db:
        result = control_api.call(store, 'workers.spawn',
                                  {'task': int(sys.argv[2]), 'provider': 'codex', 'prompt': 'Build it',
                                   'kind': 'general',
                                   'message': int(sys.argv[3])}, topic='1:2')
    print(json.dumps({'ok': result.ok, 'text': result.text, 'data': result.data}), flush=True)
finally:
    store.close()
"""
        children = []
        try:
            for _ in range(2):
                child = subprocess.Popen([sys.executable, '-c', code, self.temp.name, str(task['id']), str(owner)],
                                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                children.append(child)
                self.assertEqual(child.stdout.readline(), 'ready\n')
            for child in children:
                child.stdin.write('spawn\n')
                child.stdin.flush()
            replies = []
            for child in children:
                stdout, stderr = child.communicate(timeout=30)
                self.assertEqual(child.returncode, 0, stderr)
                replies.append(json.loads(stdout))
            rows = self.store.db.execute('SELECT id,status FROM workers').fetchall()
            self.assertEqual(len(rows), 1)
            worker_id = rows[0]['id']
            self.assertEqual(rows[0]['status'], 'queued')
            self.assertTrue(all(reply['ok'] for reply in replies), replies)
            self.assertCountEqual([reply['data'] for reply in replies],
                                  [self.expected_spawn(worker_id), self.expected_spawn(worker_id, existing=True)])
            self.assertCountEqual([reply['text'] for reply in replies],
                                  ['Worker %d queued.' % worker_id,
                                   'Worker %d is already queued for this request.' % worker_id])
        finally:
            for child in children:
                if child.poll() is None:
                    child.kill()
                child.communicate(timeout=30)

    def test_worker_briefs_have_their_own_limit_and_other_text_keeps_16000(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        spawn = {'task': task['id'], 'provider': 'claude',
                 'kind': 'general', 'message': owner_request(self.store, task['id'])}
        self.assertTrue(self.call('workers.spawn', dict(spawn, prompt='b' * 13634)).ok)
        worker = self.call('workers.spawn', dict(spawn, prompt='b' * control_api.BRIEF_LIMIT)).data['worker']
        refused = self.call('workers.spawn', dict(spawn, prompt='b' * (control_api.BRIEF_LIMIT + 1)))
        self.assertFalse(refused.ok)
        self.assertIn('at most %d characters' % control_api.BRIEF_LIMIT, refused.text)
        self.assertEqual(self.call('workers.steer', {'worker': worker, 'prompt': 's' * 20000}).state, 'queued')
        self.assertFalse(self.call('workers.spawn', dict(spawn, prompt='Go', goal='g' * 16001)).ok)
        self.assertFalse(self.call('telegram.send', {'text': 't' * 16001}).ok)
        self.assertFalse(self.call('tasks.update', {'task': task['id'], 'notes': 'n' * 16001}).ok)
        self.assertTrue(self.call('tasks.update', {'task': task['id'], 'notes': 'n' * 16000}).ok)
        sent = self.call('telegram.send', {'text': ('word ' * 3200).strip()})
        self.assertTrue(sent.ok)
        parts = [row['text'] for row in self.store.db.execute('SELECT text FROM outbox ORDER BY id')]
        self.assertEqual(len(parts), 4)
        self.assertTrue(all(len(part) <= 4096 for part in parts))

    def test_mcp_schema_advertises_the_brief_and_text_limits(self):
        from coordinator import mcp
        spawn = mcp.input_schema(control_api.BY_ID['workers.spawn'])['properties']
        self.assertEqual(spawn['prompt']['maxLength'], control_api.BRIEF_LIMIT)
        self.assertEqual(spawn['goal']['maxLength'], control_api.TEXT_LIMIT)
        send = mcp.input_schema(control_api.BY_ID['telegram.send'])['properties']
        self.assertEqual(send['text']['maxLength'], control_api.TEXT_LIMIT)

    def test_service_operations_are_durable_requests(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        worker = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Build',
                                             'kind': 'general', 'message': owner_request(self.store, task['id'])}).data['worker']
        self.assertEqual(self.call('workers.steer', {'worker': worker, 'prompt': 'Check tests'}).state, 'queued')
        self.assertEqual(self.call('workers.stop', {'worker': worker}).state, 'queued')
        self.assertEqual(self.call('service.restart', {'reason': 'New version'}).state, 'queued')
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT op FROM service_requests ORDER BY id')],
                     ['workers.steer', 'workers.stop', 'service.restart'])
        self.assertIsNone(self.store.get('restart_requested_v2'))

    def test_mcp_steer_to_done_worker_returns_error_without_queueing(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        worker = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Build',
                                             'kind': 'general', 'message': owner_request(self.store, task['id'])}).data['worker']
        for status in ('done', 'interrupted'):
            with self.subTest(status=status):
                with self.store.db:
                    self.store.db.execute('UPDATE workers SET status=?,session=?,fresh=? WHERE id=?',
                                          (status, 'saved-session' if status == 'interrupted' else None,
                                           0 if status == 'interrupted' else 1, worker))
                reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                    'name': 'workers_steer', 'arguments': {'worker': worker, 'prompt': 'Continue'}}})
                self.assertTrue(reply['isError'])
                self.assertIn('Worker cannot receive input.', reply['content'][0]['text'])
                self.assertIn(status, reply['content'][0]['text'])
                self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM service_requests').fetchone()[0], 0)

    def test_mcp_stop_to_inactive_worker_returns_error_without_queueing(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        worker = self.call('workers.spawn', {'task': task['id'], 'provider': 'codex', 'prompt': 'Build',
                                             'kind': 'general', 'message': owner_request(self.store, task['id'])}).data['worker']
        for status in ('done', 'interrupted'):
            with self.subTest(status=status):
                with self.store.db:
                    self.store.db.execute('UPDATE workers SET status=? WHERE id=?', (status, worker))
                reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                    'name': 'workers_stop', 'arguments': {'worker': worker}}})
                self.assertTrue(reply['isError'])
                self.assertIn('Worker is not running.', reply['content'][0]['text'])
                self.assertIn(status, reply['content'][0]['text'])
                self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM service_requests').fetchone()[0], 0)

    def test_worktree_handler_records_reused_path(self):
        task = self.store.task_create('1:2', 'Build')
        workspace = {'cwd': self.temp.name, 'branch': 'torii/task-1', 'isolated': True}
        with patch('coordinator.workspaces.prepare_task_workspace', new=AsyncMock(return_value=workspace)) as create:
            first = self.call('worktree.create', {'task': task['id']})
            second = self.call('worktree.create', {'task': task['id']})
        self.assertEqual(first.data['cwd'], self.temp.name)
        self.assertEqual(second.data['cwd'], self.temp.name)
        self.assertEqual(self.store.task_get(task['id'])['worktree'], self.temp.name)
        self.assertEqual(create.await_args_list[1].kwargs, {'base': None, 'saved_cwd': self.temp.name, 'store': self.store})

    def test_worktree_create_passes_base_and_returns_fetched_start(self):
        root = Path(self.temp.name)
        repository = root / 'repository'
        origin = root / 'origin.git'
        subprocess.run(('git', 'init', '-q', '--bare', str(origin)), check=True)
        subprocess.run(('git', 'init', '-q', str(repository)), check=True)

        def git(*args):
            return subprocess.run(('git', '-C', str(repository)) + args, check=True,
                                  text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout.strip()

        git('-c', 'user.email=t@example.com', '-c', 'user.name=T',
            'commit', '-q', '--allow-empty', '-m', 'base')
        git('remote', 'add', 'origin', str(origin))
        git('checkout', '-qb', 'other')
        git('-c', 'user.email=t@example.com', '-c', 'user.name=T',
            'commit', '-q', '--allow-empty', '-m', 'other')
        tip = git('rev-parse', 'HEAD')
        git('push', '-q', 'origin', 'other')
        git('checkout', '-q', '-')
        with self.store.db:
            self.store.db.execute("UPDATE topics SET cwd=? WHERE id='1:2'", (str(repository),))
        task = self.store.task_create('1:2', 'Build')
        result = self.call('worktree.create', {'task': task['id'], 'base': 'other'})
        self.assertTrue(result.ok, result.text)
        self.assertEqual((result.data['base_ref'], result.data['base_commit'], result.data['fetched']),
                         ('origin/other', tip, True))
        self.assertEqual(self.store.task_get(task['id'])['worktree'], result.data['cwd'])

    def test_saved_worktree_reports_that_base_was_not_applied_without_fetch(self):
        task = self.store.task_create('1:2', 'Build', worktree=self.temp.name)
        workspace = {'cwd': self.temp.name, 'branch': 'torii/task-1', 'isolated': True,
                     'base_ref': 'HEAD', 'base_commit': 'abc', 'fetched': False}
        with patch('coordinator.workspaces.prepare_task_workspace', new=AsyncMock(return_value=workspace)) as create:
            result = self.call('worktree.create', {'task': task['id'], 'base': 'missing'})
        self.assertTrue(result.ok, result.text)
        self.assertIn('not applied', result.text)
        self.assertEqual(result.data['cwd'], self.temp.name)
        self.assertEqual(result.data['base_ref'], 'HEAD')
        self.assertIs(result.data['fetched'], False)
        create.assert_awaited_once_with(Path(self.temp.name), self.store.directory, task['id'], base='missing',
                                        saved_cwd=self.temp.name, store=self.store)

    def test_worktree_create_reports_ignored_base_when_unsaved_worktree_exists(self):
        task = self.store.task_create('1:2', 'Build')
        workspace = {'cwd': self.temp.name, 'branch': 'torii/task-1', 'isolated': True,
                     'base_ref': 'HEAD', 'base_commit': 'abc', 'fetched': False}
        with patch('coordinator.workspaces.prepare_task_workspace', new=AsyncMock(return_value=workspace)) as create:
            result = self.call('worktree.create', {'task': task['id'], 'base': 'missing'})
        self.assertTrue(result.ok, result.text)
        self.assertIn('not applied', result.text)
        create.assert_awaited_once_with(Path(self.temp.name), self.store.directory, task['id'], base='missing',
                                        store=self.store)

    def test_two_topics_on_one_repository_create_worktrees_for_their_first_tasks(self):
        repository = Path(self.temp.name) / 'repository'
        repository.mkdir()
        for args in (('init', '-q'), ('-c', 'user.email=t@example.com', '-c', 'user.name=T',
                                      'commit', '-q', '--allow-empty', '-m', 'base')):
            subprocess.run(('git', '-C', str(repository)) + args, check=True)
        with self.store.db:
            self.store.db.execute("UPDATE topics SET cwd=? WHERE id='1:2'", (str(repository),))
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'twin',?,1)",
                                  (str(repository),))
        first = self.store.task_create('1:2', 'One')
        second = self.store.task_create('1:3', 'Two')
        self.assertEqual((first['number'], second['number']), (1, 1))
        made = [control_api.call(self.store, 'worktree.create', {'task': task['id']}) for task in (first, second)]
        self.assertTrue(all(result.ok for result in made), [result.text for result in made])
        self.assertEqual([result.data['branch'] for result in made],
                         ['torii/task-%d' % first['id'], 'torii/task-%d' % second['id']])

    def test_task_with_an_old_style_branch_keeps_its_saved_worktree(self):
        repository = Path(self.temp.name).resolve() / 'repository'
        repository.mkdir()
        subprocess.run(('git', '-C', str(repository), 'init', '-q'), check=True)
        subprocess.run(('git', '-C', str(repository), '-c', 'user.email=t@example.com', '-c', 'user.name=T',
                        'commit', '-q', '--allow-empty', '-m', 'base'), check=True)
        for number in range(4):
            task = self.store.task_create('1:2', 'Earlier %d' % number)
        legacy = Path(self.temp.name).resolve() / 'worktrees' / ('task-%d' % task['id'])
        subprocess.run(('git', '-C', str(repository), 'worktree', 'add', '-q', '-b',
                        'torii/task-%d' % task['number'], str(legacy)), check=True)
        self.store.task_update(task['id'], worktree=str(legacy))
        with self.store.db:
            self.store.db.execute("UPDATE topics SET cwd=? WHERE id='1:2'", (str(repository),))
        reused = self.call('worktree.create', {'task': task['id']})
        self.assertTrue(reused.ok, reused.text)
        self.assertEqual(reused.data['cwd'], str(legacy))
        self.assertTrue(self.call('workers.spawn', {'task': task['id'], 'provider': 'claude', 'prompt': 'Go',
                                                    'kind': 'general', 'message': owner_request(self.store, task['id'])}).ok)

    def test_workers_cannot_change_accounts_or_restart_the_service(self):
        job = self.store.task_create('1:2', 'Job')
        self.store.task_update(job['id'], worktree=self.temp.name)
        worker = self.call('workers.spawn', {'task': job['id'], 'provider': 'claude', 'prompt': 'Work',
                                             'kind': 'general', 'message': owner_request(self.store, job['id'])}).data['worker']
        for op, params in (('account.use', {'alias': 'work'}), ('accounts.claude_auto', {}), ('account.redeem', {}),
                           ('account.codex_reset', {'alias': 'work'}), ('accounts.codex_auto_redeem', {'accounts': '[]'}),
                           ('service.restart', {'reason': 'try'})):
            with self.subTest(op=op):
                result = control_api.call(self.store, op, params, source_worker=worker)
                self.assertEqual(result.state, 'refused', result.text)
        self.assertIsNone(self.store.get('claude_account_pick'))
        self.assertEqual(self.store.service_requests_pending(), [])
        self.assertEqual(self.call('service.restart', {'reason': 'owner asked'}).state, 'queued')

    def test_mcp_account_ops_need_an_owner_message_in_the_asking_channel(self):
        self.store.put('coordinator_home_topic', '1:2')
        event = self.store.message_event('1:2', 'note')['id']
        for name, arguments in (('accounts_claude_auto', {}), ('accounts_claude_auto', {'message': event}),
                                ('account_redeem', {}), ('account_use', {'alias': 'work'})):
            with self.subTest(name=name, arguments=arguments):
                reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {'name': name, 'arguments': arguments}},
                                     topic='1:2')
                self.assertTrue(reply['isError'], reply)
        message = self.store.message_save('1:2', 'owner', 'Back to automatic.')['id']
        reply = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {'name': 'accounts_claude_auto',
                             'arguments': {'message': message}}}, topic='1:2')
        self.assertFalse(reply['isError'], reply)

    def test_codex_auto_redeem_setting_queues_one_reset_an_hour_for_listed_accounts(self):
        from coordinator.codex_accounts import CodexBroker
        self.store.put('coordinator_home_topic', '1:2')
        self.assertEqual(self.call('accounts.codex_auto_redeem', {}).data['codex_auto_redeem'], [])
        self.assertFalse(self.call('accounts.codex_auto_redeem', {'accounts': '"x"'}).ok)
        self.assertFalse(control_api.call(self.store, 'accounts.codex_auto_redeem', {'accounts': '[]'}, source='mcp').ok)
        self.assertTrue(self.call('accounts.codex_auto_redeem', {'accounts': '["me@example.com"]'}).ok)
        self.store.put('codex_account_status', {'codex': {'identity': {'email': 'me@example.com'}, 'resets_available': 2},
                                                'other': {'identity': {'email': 'other@example.com'}}})
        broker = CodexBroker(self.store)
        broker.auto_redeem('other')
        self.assertEqual(self.store.service_requests_pending(), [])
        broker.auto_redeem('codex')
        broker.auto_redeem('codex')
        pending = self.store.service_requests_pending()
        self.assertEqual([(row['op'], json.loads(row['params'])) for row in pending],
                         [('account.codex_reset', {'alias': 'codex', '_topic': '1:2'})])
        self.store.put('codex_auto_redeem_at', {'codex': time.time() - 3601})
        self.store.put('codex_account_status', {'codex': {'identity': {'email': 'me@example.com'}, 'resets_available': 0}})
        broker.auto_redeem('codex')
        self.assertEqual(len(self.store.service_requests_pending()), 1)
        self.assertTrue(self.call('accounts.codex_auto_redeem', {'accounts': '[]'}).ok)
        self.assertIsNone(self.store.get('codex_auto_redeem'))

    def test_account_menu_still_uses_available_ops(self):
        with self.store.db:
            self.assertTrue(handle_control(self.store, '1:2', 20, '/accounts'))
            self.assertTrue(control_api.call(self.store, 'model.worker', {'model': 'opus'}, topic='1:2').ok)
            self.assertTrue(handle_control(self.store, '1:2', 22, '/accounts'))
        self.assertEqual(self.store.get('worker_model'), 'opus')
        self.assertGreater(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)


class RestartTests(unittest.IsolatedAsyncioTestCase):
    async def test_restart_waits_for_outbox_and_clears_durable_request(self):
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            try:
                with store.db:
                    store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','',1)")
                    store.put('owner', 1)
                    store.put('mode', 'group')
                    store.put('group', 1)
                    control_api.call(store, 'service.restart', {'reason': 'New build'})
                    outbox = store.enqueue_report('1:2', 'Last reply')
                service = Service(store, object(), object(), Path(root))
                await service.controls_once()
                with patch.object(service, 'exit_for_restart') as exit_service:
                    self.assertFalse(await service.restart_once())
                    exit_service.assert_not_called()
                    store.delivered(outbox, 10)
                    self.assertTrue(await service.restart_once())
                    exit_service.assert_called_once()
                self.assertIsNone(store.get('restart_requested_v2'))
            finally:
                store.close()

    async def test_service_runs_queued_worker_controls_and_steers_running_goal(self):
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            store.put('accounts', {'work': {'config_dir': None, 'enabled': True}})
            try:
                with store.db:
                    store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','',1)")
                task = store.task_create('1:2', 'Build', worktree=root)
                spawned = control_api.call(store, 'workers.spawn',
                                           {'task': task['id'], 'provider': 'claude', 'prompt': 'Build',
                                            'kind': 'general', 'message': owner_request(store, task['id'])})
                worker = spawned.data['worker']
                control_api.call(store, 'workers.steer', {'worker': worker, 'prompt': 'Check tests'})
                control_api.call(store, 'workers.goal', {'worker': worker, 'condition': 'All tests pass'})
                service = Service(store, object(), object(), Path(root))
                self.assertTrue(await service.controls_once())
                row = store.db.execute('SELECT prompt,goal FROM workers WHERE id=?', (worker,)).fetchone()
                self.assertIn('Check tests', row['prompt'])
                self.assertEqual(row['goal'], 'All tests pass')
                self.assertEqual([row[0] for row in store.db.execute(
                    "SELECT state FROM service_requests WHERE op IN ('workers.steer','workers.goal')")],
                                 ['done', 'done'])
                with store.db:
                    store.db.execute("UPDATE workers SET status='running' WHERE id=?", (worker,))
                control = AsyncMock()
                control.steer.return_value = 'received'
                service.workers.controls[worker] = control
                control_api.call(store, 'workers.goal', {'worker': worker, 'condition': 'clear'})
                self.assertTrue(await service.controls_once())
                self.assertEqual(control.steer.await_args.args[1], '/goal clear')
                self.assertEqual(store.db.execute("SELECT state FROM service_requests WHERE op='workers.goal' "
                                                  'ORDER BY id DESC LIMIT 1').fetchone()[0],
                                 'done')
            finally:
                store.close()


    async def test_running_codex_goals_use_the_native_control_and_wait_for_receipts(self):
        from coordinator.service import Service
        from tests.support import until
        from unittest.mock import AsyncMock
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            self.addCleanup(store.close)
            with store.db:
                store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','',1)")
            task = store.task_create('1:2', 'Build', worktree=root)
            worker = control_api.call(store, 'workers.spawn',
                {'task': task['id'], 'provider': 'codex', 'prompt': 'Build',
                 'kind': 'general', 'message': owner_request(store, task['id'])}).data['worker']
            store.db.execute("UPDATE workers SET status='running' WHERE id=?", (worker,))
            service = Service(store, object(), object(), Path(root))
            control = AsyncMock()
            control.goal.return_value = 'received'
            service.workers.controls[worker] = control
            for condition in ('Tests pass', 'clear'):
                result = control_api.call(store, 'workers.goal', {'worker': worker, 'condition': condition})
                self.assertTrue(result.ok, result.text)
                self.assertTrue(await service.controls_once())
                await until(lambda: store.db.execute("SELECT state FROM service_requests WHERE op='workers.goal' "
                                                     'ORDER BY id DESC LIMIT 1')
                            .fetchone()[0] == 'done')
                self.assertEqual(control.goal.await_args.args[1], condition)
                self.assertEqual(store.db.execute("SELECT state FROM service_requests WHERE op='workers.goal' "
                                                  'ORDER BY id DESC LIMIT 1')
                                 .fetchone()[0], 'done')
            control.steer.assert_not_awaited()

    async def test_steering_a_queued_worker_keeps_every_steer_after_a_long_brief(self):
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            store.put('accounts', {'work': {'config_dir': None, 'enabled': True}})
            try:
                with store.db:
                    store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','',1)")
                task = store.task_create('1:2', 'Build', worktree=root)
                brief = 'b' * (control_api.BRIEF_LIMIT - 100)
                worker = control_api.call(store, 'workers.spawn', {'task': task['id'], 'provider': 'claude',
                                                                   'prompt': brief,
                                                                       'kind': 'general', 'message': owner_request(store, task['id'])}).data['worker']
                control_api.call(store, 'workers.steer', {'worker': worker, 'prompt': 'short follow-up'})
                control_api.call(store, 'workers.steer', {'worker': worker, 'prompt': 'x' * 200})
                service = Service(store, object(), object(), Path(root))
                self.assertTrue(await service.controls_once())
                prompt = store.db.execute('SELECT prompt FROM workers WHERE id=?', (worker,)).fetchone()[0]
                self.assertEqual(prompt, brief + '\n\nFollow-up:\nshort follow-up\n\nFollow-up:\n' + 'x' * 200)
                states = [tuple(row) for row in store.db.execute(
                    "SELECT state,result FROM service_requests WHERE op='workers.steer' ORDER BY id")]
                self.assertEqual(states, [('done', None), ('done', None)])
            finally:
                store.close()

    async def test_steering_a_worker_handed_to_another_agent_keeps_the_takeover_preface(self):
        from coordinator import moves
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root))
            store.put('accounts', {'work': {'config_dir': None, 'enabled': True}})
            try:
                with store.db:
                    store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','',1)")
                task = store.task_create('1:2', 'Build', worktree=root)
                service = Service(store, object(), object(), Path(root))
                steered, plain = (control_api.call(store, 'workers.spawn', {
                    'task': task['id'], 'provider': 'claude', 'prompt': brief,
                        'kind': 'general', 'message': owner_request(store, task['id'])}).data['worker']
                    for brief in ('Build', 'Review'))
                control_api.call(store, 'workers.steer', {'worker': steered, 'prompt': 'Use blue.'})
                self.assertTrue(await service.controls_once())
                for worker, brief in ((steered, 'Build\n\nFollow-up:\nUse blue.'), (plain, 'Review')):
                    store.db.execute('UPDATE workers SET prompt=? WHERE id=?', (moves.HANDOFF + brief, worker))
                    control_api.call(store, 'workers.steer', {'worker': worker, 'prompt': 'Then push.'})
                    self.assertTrue(await service.controls_once())
                    prompt = store.db.execute('SELECT prompt FROM workers WHERE id=?', (worker,)).fetchone()[0]
                    self.assertEqual(prompt, moves.HANDOFF + brief + '\n\nFollow-up:\nThen push.')
            finally:
                store.close()

if __name__ == '__main__':
    unittest.main()
