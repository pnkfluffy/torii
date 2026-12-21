import asyncio
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch
import uuid

from coordinator import parent
from coordinator.accounts import AccountBroker
from coordinator.codex_accounts import CodexBroker
from coordinator.providers import ProviderRunner
from coordinator.session import AccountsUnavailable, message_uuid
from coordinator.store import Store
from tests.support import isolate_shared_mcp_home


class ParentProviderTests(unittest.IsolatedAsyncioTestCase):
    async def test_opencode_pick_moves_along_its_queue_and_pauses_when_no_other_agent_can_run(self):
        from coordinator import parent_state
        from coordinator.control_api import Refused
        self.claude()
        key = 'coordinator:other'
        self.store.put(key + '_selection', {'provider': 'opencode', 'model': None, 'effort': None, 'revision': 1})
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('other',1,2,'Other',?,1)",
                              (str(self.root),))
        self.store.db.commit()
        reset = time.time() + 3600
        self.store.put('opencode_accounts', {'one': {'model': 'test'}})
        self.store.put('opencode_active_account', 'one')
        order = parent_state.providers(self.store, key)
        self.assertEqual((order[0], sorted(order[1:])), ('opencode', ['claude', 'codex']))
        account = {'claude': 'team', 'codex': 'personal'}

        def others(out):
            later = time.time() + 7200
            self.store.put('account_blocks', {'team': {'until': later, 'reason': 'quota'}} if out else {})
            self.store.put('codex_account_blocks', {alias: {'until': later, 'reason': 'quota'}
                                                   for alias in ('personal', 'work')} if out else {})
        with patch('coordinator.session.CoordinatorSession.start', AsyncMock(side_effect=AssertionError('Claude start'))), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start', AsyncMock(side_effect=AssertionError('Codex start'))):
            for case in ('off', 'no-account', 'blocked', 'key', 'version', 'go'):
                with self.subTest(case=case):
                    self.store.put('opencode_enabled', case != 'off')
                    self.store.put('opencode_active_account', None if case == 'no-account' else 'one')
                    self.store.put('opencode_account_blocks', {'one': {'until': reset}} if case == 'blocked' else {})
                    self.store.put('opencode_accounts', {'one': {'model': 'test', 'provider': 'opencode-go'}
                                                       if case == 'go' else {'model': 'test'}})
                    with patch('coordinator.opencode_accounts._check_binary', side_effect=Refused('version') if case == 'version' else None), \
                            patch('coordinator.opencode_accounts.check_key', side_effect=Refused('key') if case == 'key' else None):
                        others(out=False)
                        self.assertTrue(parent.available(self.store, self.accounts, self.codex, self.runner, key))
                        self.assertEqual(
                            await parent.choose_parent(self.store, self.accounts, self.codex, key, self.runner),
                            (order[1], account[order[1]]))
                        others(out=True)
                        self.assertFalse(parent.available(self.store, self.accounts, self.codex, self.runner, key))
                        unavailable = parent.unavailable(self.store, self.accounts, self.codex, key)
                        self.assertEqual(unavailable.provider, 'opencode')
                        with self.assertRaises(AccountsUnavailable) as caught:
                            await parent.start(self.store, self.runner, self.root, None, 'policy', topic='other')
                        self.assertEqual(caught.exception.provider, 'opencode')
                        if case == 'blocked':
                            self.assertEqual(caught.exception.reset_at, reset)
            self.store.put('opencode_accounts', {'one': {'model': 'test'}})
            self.store.put('opencode_account_blocks', {})
            with patch('coordinator.opencode_accounts.check_ready'):
                others(out=False)
                self.assertEqual(await parent.choose_parent(self.store, self.accounts, self.codex, key, self.runner),
                                 ('opencode', 'one'))
                self.assertTrue(parent.available(self.store, self.accounts, self.codex, self.runner, key))
                others(out=True)
                with patch('coordinator.opencode_parent.OpenCodeParentSession.start',
                           AsyncMock(side_effect=AccountsUnavailable(reset, provider='opencode', alias='one'))):
                    with self.assertRaises(AccountsUnavailable) as caught:
                        await parent.start(self.store, self.runner, self.root, None, 'policy', topic='other')
                    self.assertEqual((caught.exception.provider, caught.exception.reset_at), ('opencode', reset))

    async def test_claude_and_codex_picks_never_choose_opencode(self):
        self.claude()
        self.store.put('opencode_accounts', {'one': {'model': 'test'}})
        self.store.put('opencode_active_account', 'one')
        self.store.put('opencode_enabled', True)
        with patch('coordinator.opencode_runtime.parent_ready', side_effect=AssertionError('Unpicked OpenCode'), create=True):
            for pick, expected in ((None, 'claude'), ('claude', 'claude'), ('codex', 'codex')):
                with self.subTest(pick=pick):
                    self.store.put('coordinator_selection', {'provider': pick, 'model': None, 'effort': None, 'revision': 1}
                                   if pick else None)
                    self.assertEqual((await self.choose())[0], expected)
            self.store.put('account_blocks', {'team': {'until': time.time() + 3600, 'reason': 'quota'}})
            self.store.put('codex_account_blocks', {alias: {'until': time.time() + 3600, 'reason': 'quota'}
                                                   for alias in ('personal', 'work')})
            with self.assertRaises(AccountsUnavailable) as caught:
                await self.choose()
            self.assertNotEqual(caught.exception.provider, 'opencode')

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.addCleanup(self.temp.cleanup)
        isolate_shared_mcp_home(self, self.root)
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        self.binary = self.root / 'codex'
        self.binary.touch()
        self.binary.chmod(0o700)
        self.runner = ProviderRunner(self.store.directory, {'codex': str(self.binary)})
        self.accounts, self.codex = AccountBroker(self.store), CodexBroker(self.store)
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('Atlas',1,1,'Atlas',?,1)",
                              (str(self.root),))
        self.store.put('coordinator_home_topic', 'Atlas')
        self.add_codex('personal')
        self.add_codex('work')
        self.store.put('codex_active_account', 'personal')
        self.store.put('codex_auto_switch', True)
        self.store.db.commit()

    def add_codex(self, alias):
        profile = self.root / alias
        profile.mkdir()
        self.store.put('codex_accounts', {**self.store.get('codex_accounts', {}), alias: {
            'config_dir': str(profile), 'enabled': True}})
        self.store.put('codex_account_status', {**self.store.get('codex_account_status', {}), alias: {
            'identity': {'email': alias + '@example.test', 'logged_in': True}}})

    def claude(self, limited=False):
        profile = self.root / 'claude'
        profile.mkdir()
        self.store.put('accounts', {'team': {'config_dir': str(profile), 'enabled': True}})
        self.store.put('account_status', {'team': {'identity': {'email': 'team@example.test', 'logged_in': True}}})
        if limited:
            self.store.put('account_blocks', {'team': {'until': time.time() + 1000, 'reason': 'quota'}})

    async def choose(self):
        return await parent.choose_parent(self.store, self.accounts, self.codex, runner=self.runner)

    async def test_home_chatgpt_pick_runs_on_claude_while_the_codex_cli_is_missing(self):
        from coordinator import parent_state
        self.claude()
        self.store.put('coordinator_selection', {'provider': 'codex', 'model': None, 'effort': None, 'revision': 1})
        self.assertEqual(await self.choose(), ('codex', 'personal'))
        self.binary.unlink()
        self.assertEqual(await self.choose(), ('claude', 'team'))
        self.assertTrue(parent_state.provider_out(self.store, 'coordinator', 'codex'))
        self.assertEqual(parent.switch_reason(self.store, 'codex', 'claude', self.accounts, self.codex),
                         'the codex CLI is missing')
        self.binary.touch()
        self.binary.chmod(0o700)
        self.assertFalse(parent_state.provider_out(self.store, 'coordinator', 'codex'))
        self.assertEqual(await self.choose(), ('codex', 'personal'))

    async def test_a_chat_pick_runs_on_claude_while_the_codex_cli_is_missing_and_waits_when_claude_is_out(self):
        self.claude()
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('other',1,2,'Other',?,1)",
                              (str(self.root),))
        key = 'coordinator:other'
        self.store.put(key + '_selection', {'provider': 'codex', 'model': None, 'effort': None, 'revision': 1})
        self.binary.unlink()
        self.assertEqual(await parent.choose_parent(self.store, self.accounts, self.codex, key, self.runner),
                         ('claude', 'team'))
        self.store.put('account_blocks', {'team': {'until': time.time() + 1000, 'reason': 'quota'}})
        with self.assertRaises(AccountsUnavailable):
            await parent.choose_parent(self.store, self.accounts, self.codex, key, self.runner)

    async def test_a_start_that_keeps_failing_backs_off(self):
        from coordinator import parent_state
        now = time.time()
        waits = []
        for _ in range(8):
            with patch('coordinator.parent_state.time.time', return_value=now):
                parent_state.failed_start(self.store, 'coordinator', 'codex')
            waits.append(round(self.store.get('coordinator_start_failed')['until'] - now))
        self.assertEqual(waits, [900, 1800, 3600, 7200, 14400, 28800, 57600, 86400])
        parent_state.failed_start(self.store, 'coordinator', 'antigravity')
        self.assertEqual(self.store.get('coordinator_start_failed')['count'], 1)

    def fail_for_a_day(self):
        from coordinator import parent_state
        for _ in range(8):
            parent_state.failed_start(self.store, 'coordinator', 'codex')

    async def test_setting_the_same_home_pick_again_retries_it(self):
        from coordinator.control_api import Context
        from coordinator.controls import op_model_parent
        self.claude()
        op_model_parent(self.store, Context(), provider='codex', model='gpt-6-luna', topic='Atlas')
        self.assertEqual(await self.choose(), ('codex', 'personal'))
        self.fail_for_a_day()
        self.assertEqual(await self.choose(), ('claude', 'team'))
        op_model_parent(self.store, Context(), provider='codex', model='gpt-6-luna', topic='Atlas')
        self.assertEqual(await self.choose(), ('codex', 'personal'))

    async def test_a_new_global_parent_pick_retries_the_home_chat(self):
        from coordinator.control_api import Context
        from coordinator.controls import op_model_parent
        self.claude()
        op_model_parent(self.store, Context(), provider='codex', model='gpt-6-luna')
        self.assertEqual(await self.choose(), ('codex', 'personal'))
        self.fail_for_a_day()
        self.assertEqual(await self.choose(), ('claude', 'team'))
        op_model_parent(self.store, Context(), provider='codex', model='gpt-6-luna')
        self.assertEqual(await self.choose(), ('codex', 'personal'))

    async def test_claude_precedes_chatgpt_without_activating_an_account(self):
        self.claude()
        with patch.object(self.accounts, 'activate', side_effect=AssertionError('Selection must not activate')):
            self.assertEqual(await self.choose(), ('claude', 'team'))

    async def test_explicit_codex_parent_keeps_owner_account_when_claude_is_available(self):
        self.claude()
        self.store.put('parent_selection', {'provider': 'codex', 'model': 'gpt-6-astra'})
        self.assertEqual(await self.choose(), ('codex', 'personal'))
        self.assertEqual(self.store.get('codex_active_account'), 'personal')
        self.store.put('codex_account_blocks', {'personal': {'reason': 'quota', 'until': time.time() + 3600}})
        self.store.put('codex_auto_switch', False)
        self.assertTrue(parent.available(self.store, self.accounts, self.codex, self.runner))
        self.assertEqual(await self.choose(), ('claude', 'team'))
        self.assertEqual(self.store.get('codex_active_account'), 'personal')

    async def test_explicit_claude_parent_uses_codex_fallback(self):
        self.claude(limited=True)
        self.store.put('parent_selection', {'provider': 'claude', 'model': 'claude-opus-5-5'})
        self.assertTrue(parent.available(self.store, self.accounts, self.codex, self.runner))
        self.assertEqual(await self.choose(), ('codex', self.codex.active()))
        fallback = SimpleNamespace(provider='codex')
        with patch('coordinator.session.CoordinatorSession.start', AsyncMock(side_effect=AccountsUnavailable(None))), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start', AsyncMock(return_value=fallback)) as codex_start, \
                patch.object(self.accounts, 'select', return_value=next(iter(self.store.get('accounts')))):
            self.assertIs(await parent.start(self.store, self.runner, self.root, 'model', 'policy'), fallback)
            codex_start.assert_awaited_once()

    async def test_chatgpt_parent_uses_the_same_automatic_selection_as_workers(self):
        self.store.put('codex_account_blocks', {'personal': {'reason': 'threshold', 'until': time.time() + 3600}})
        self.store.put('codex_account_status', {**self.store.get('codex_account_status'), 'personal': {
            'identity': {'email': 'personal@example.test', 'logged_in': True},
            'usage': {'five_hour': {'utilization': 99, 'resets_at': time.time() + 3600}}}})
        self.assertEqual(await self.choose(), ('codex', 'work'))
        self.assertEqual(self.codex.select(), 'work')

    async def test_a_chatgpt_chat_skips_a_free_account_without_its_model_and_runs_on_claude(self):
        from coordinator import parent_state
        self.claude()
        self.add_codex('free')
        status = self.store.get('codex_account_status')
        status['free']['models'] = ['gpt-6-luna']
        self.store.put('codex_account_status', status)
        self.store.put('codex_account_blocks', {alias: {'until': time.time() + 3600, 'reason': 'quota'}
                                               for alias in ('personal', 'work')})
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('Travel',1,2,'Travel',?,1)",
                              (str(self.root),))
        key = 'coordinator:Travel'
        self.store.put(key + '_selection', {'provider': 'codex', 'model': 'gpt-6.3-astra', 'effort': None, 'revision': 1})
        self.store.db.commit()
        self.assertEqual((self.codex.parent_account(), self.codex.parent_account('gpt-6.3-astra')), ('free', None))
        self.assertTrue(parent_state.provider_out(self.store, key, 'codex'))
        self.assertEqual(await parent.choose_parent(self.store, self.accounts, self.codex, key, self.runner),
                         ('claude', 'team'))
        self.assertEqual(parent.switch_reason(self.store, 'codex', 'claude', self.accounts, self.codex, key),
                         'ChatGPT is out of usage')
        for alias in ('personal', 'work'):
            status[alias]['models'] = ['gpt-6-luna']
        self.store.put('codex_account_status', status)
        self.assertEqual(parent.switch_reason(self.store, 'codex', 'claude', self.accounts, self.codex, key),
                         'no ChatGPT account offers gpt-6.3-astra')
        claude = SimpleNamespace(provider='claude', host_id='claude-host')
        with patch('coordinator.session.CoordinatorSession.start', AsyncMock(return_value=claude)), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start',
                      AsyncMock(side_effect=AssertionError('Codex start'))):
            self.assertIs(await parent.start(self.store, self.runner, self.root, 'model', 'policy', topic='Travel'), claude)
        self.store.put('account_blocks', {'team': {'until': time.time() + 1000, 'reason': 'quota'}})
        with self.assertRaises(AccountsUnavailable) as caught:
            await parent.choose_parent(self.store, self.accounts, self.codex, key, self.runner)
        self.assertEqual(caught.exception.provider, 'codex')

    async def test_exhausted_active_chatgpt_account_pauses_even_when_another_has_room(self):
        self.store.put('codex_auto_switch', False)
        reset = time.time() + 3600
        self.store.put('codex_account_blocks', {'personal': {'reason': 'quota', 'until': reset}})
        with self.assertRaises(AccountsUnavailable) as caught:
            await self.choose()
        self.assertEqual((caught.exception.provider, caught.exception.alias, caught.exception.reset_at),
                         ('codex', 'personal', reset))
        self.assertEqual(self.store.get('codex_active_account'), 'personal')

    async def test_running_host_keeps_its_provider_and_old_hosts_mean_claude(self):
        for provider in ('codex', None):
            host = {'id': 'owned', 'account': 'old'}
            if provider:
                host['provider'] = provider
            self.store.put('coordinator_host', host)
            with patch('coordinator.host.HostClient.recover_state', AsyncMock(return_value='running')), \
                    patch.object(self.accounts, 'select', side_effect=AssertionError('Running parent must stay')):
                self.assertEqual(await self.choose(), (provider or 'claude', 'old'))

    async def test_exited_hosts_keep_the_provider_for_history_replay(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                host = {'id': 'exited', 'account': 'old', 'provider': provider}
                self.store.put('coordinator_host', host)
                self.store.put('coordinator_turn', [123])
                with patch('coordinator.host.HostClient.recover_state', AsyncMock(return_value='exited')):
                    self.assertEqual(await self.choose(), (provider, 'old'))
                self.assertEqual(self.store.get('coordinator_host'), host)
                self.assertEqual(self.store.get('coordinator_turn'), [123])

    async def test_missing_claude_transcript_gives_chatgpt_the_message_in_a_notice(self):
        from coordinator import parent_state
        from coordinator.accounts import TaskFailure
        self.claude(limited=True)
        self.store.put('coordinator_session', str(uuid.uuid4()))
        self.store.put('coordinator_provider', 'claude')
        row = self.store.message_save('Atlas', 'owner', 'waiting')
        self.store.message_sending(row['id'])
        self.store.message_delivered(row['id'], 'uncertain')
        self.store.put('coordinator_lost', [row['id']])
        with patch('coordinator.accounts.AccountBroker.transcript', side_effect=TaskFailure('missing', 'requeue')), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start', AsyncMock(return_value=SimpleNamespace())):
            session = await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        self.assertTrue(session.switched)
        self.assertEqual(self.store.get('coordinator_provider'), 'codex')
        self.assertIsNone(self.store.get('coordinator_lost'))
        self.assertEqual([(item['kind'], item['text']) for item in self.store.messages_pending()], [
            ('callback', parent_state.UNSEEN_TURN % ('message=%d' % row['id']) + '\nMessage %d: waiting' % row['id'])])
        self.assertEqual(tuple(self.store.db.execute('SELECT delivered,receipt FROM messages WHERE id=?',
                                                     (row['id'],)).fetchone()), ('received', 'turn_lost'))

    async def switch_to_chatgpt(self, rows, refused=(), start=None):
        """Move the chat from a limited Claude, whose transcript shows these messages, to ChatGPT.
        The new parent settles the lost messages it finds against its own empty thread, as each real one does."""
        from coordinator import parent_state
        self.claude(limited=True)
        self.store.put('coordinator_session', str(uuid.uuid4()))
        self.store.put('coordinator_provider', 'claude')
        if refused:
            parent_state.refused(self.store, refused)
        transcript = self.root / 'old.jsonl'
        transcript.write_text(''.join(json.dumps({'type': 'user', 'uuid': message_uuid(row)}) + '\n' for row in rows))

        async def fresh(*args, **kwargs):
            self.assertIsNone(self.store.get('coordinator_session'))
            left = (self.store.get('coordinator_lost') or []) + (self.store.get('coordinator_turn') or [])
            parent_state.settle(self.store, 'coordinator', left, lambda rows: set())
            self.store.put('coordinator_session', str(uuid.uuid4()))
            return SimpleNamespace(provider='codex')

        with patch('coordinator.accounts.AccountBroker.transcript', return_value=transcript), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start', side_effect=start or fresh):
            session = await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        self.assertTrue(session.switched)
        self.assertEqual(session.switch['from'], 'claude')
        self.assertIsNone(self.store.get('coordinator_lost'))
        self.assertIsNone(self.store.get('coordinator_turn'))
        self.assertEqual(self.store.get('coordinator_provider'), 'codex')
        return self.waiting()

    def waiting(self):
        return [(item['kind'], item['text']) for item in self.store.messages_pending()]

    def named(self, *rows):
        """The notice that hands these owner messages to the agent by number and with their full text."""
        from coordinator import parent_state
        return ('callback', parent_state.UNSEEN_TURN % ', '.join('message=%d' % row for row in rows) + ''.join(
            '\nMessage %d: %s' % (row, self.store.db.execute('SELECT text FROM messages WHERE id=?', (row,)).fetchone()[0])
            for row in rows))

    def delivery(self, row):
        return tuple(self.store.db.execute('SELECT delivered,receipt FROM messages WHERE id=?', (row,)).fetchone())

    def in_flight(self, *texts, kind='owner'):
        """Messages the old agent had received in a turn that did not finish."""
        rows = [self.store.message_save('Atlas', kind, text)['id'] for text in texts]
        for row in rows:
            self.store.message_sending(row)
            self.store.messages_confirm([row], 'replayed')
        return rows

    async def test_a_dead_host_settles_its_stop_even_when_no_account_can_replace_it(self):
        from coordinator import stream_stops
        row, = self.in_flight('stop this')
        (self.store.directory / 'hosts' / 'gone').mkdir(parents=True)
        with self.store.db:
            self.store.put('coordinator_host', {'id': 'gone', 'provider': 'claude', 'account': 'test'})
            self.store.put('coordinator_turn', [row])
            self.store.db.execute("INSERT INTO parent_reply_turns(host,turn,provider,topic,outbox_start,messages) "
                                  "VALUES ('gone','t','claude','Atlas',0,'[]')")
            self.store.db.execute("INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,topic,chat,thread,"
                                  "members,created,updated) VALUES (?,'gone','t','coordinator','claude','Atlas',1,1,?,1,1)",
                                  ('a' * 32, json.dumps([row])))
        self.assertTrue(stream_stops.claim(self.store, stream_stops.request(self.store, 'a' * 32, 'owner')))
        with patch.object(parent.HostClient, 'recover_state', AsyncMock(return_value='dead')), \
                patch.object(parent, 'route', return_value=('claude', None)):
            with self.assertRaises(AccountsUnavailable):
                await parent.start(self.store, self.runner, self.root, 'model', 'rules')
        self.assertIsNone(self.store.get('coordinator_host'))
        self.assertEqual(self.store.db.execute('SELECT decision FROM parent_streams').fetchone()[0], 'stopped')
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT text FROM outbox')], [stream_stops.ENDED])

    async def test_a_switch_closes_a_stop_of_the_dead_host_and_never_hands_its_message_over(self):
        stopped, other = self.in_flight('stop this', 'keep this')
        self.store.put('coordinator_turn', [stopped, other])
        with self.store.db:
            self.store.db.execute("INSERT INTO parent_reply_turns(host,turn,provider,topic,outbox_start,messages) "
                                  "VALUES ('gone','t1','claude','Atlas',0,'[]')")
            self.store.db.execute("INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,topic,chat,thread,"
                                  "members,decision,dispatch,interrupt,created,updated) VALUES (?,'gone','t1','coordinator',"
                                  "'claude','Atlas',1,2,?,'stopping','claimed','x',1,1)", ('a' * 32, json.dumps([stopped])))
        self.assertEqual(await self.switch_to_chatgpt([stopped, other]), [self.named(other)])
        self.assertEqual(self.delivery(stopped), ('received', 'replayed'))
        self.assertEqual(self.store.db.execute('SELECT decision FROM parent_streams').fetchone()[0], 'stopped')
        self.assertEqual([tuple(row) for row in self.store.db.execute('SELECT kind,sender,reply_to FROM outbox')],
                         [('stream-stop', None, None)])

    async def test_provider_switch_names_an_uncertain_owner_message_instead_of_sending_it_again(self):
        row = self.store.message_save('Atlas', 'owner', 'waiting')['id']
        self.store.message_sending(row)
        self.store.message_delivered(row, 'uncertain')
        self.store.put('coordinator_lost', [row])
        self.assertEqual(await self.switch_to_chatgpt([row]), [self.named(row)])
        self.assertEqual(self.delivery(row), ('received', 'turn_lost'))

    async def test_provider_switch_never_reruns_an_owner_message_the_old_agent_had_started(self):
        row, = self.in_flight('in flight')
        result, = self.in_flight('worker finished', kind='worker_result')
        self.store.put('coordinator_turn', [row, result])
        self.assertEqual(await self.switch_to_chatgpt([row, result]), [('worker_result', 'worker finished'), self.named(row)])
        self.assertEqual(self.delivery(row), ('received', 'turn_lost'))

    async def test_provider_switch_gives_the_new_agent_every_in_flight_owner_message_in_full(self):
        rows = self.in_flight(*['owner request %d' % index for index in range(1, 7)],
                              'owner request 7 ' + 'detail ' * 120 + 'FINAL INSTRUCTION: leave production alone.')
        self.store.put('coordinator_turn', rows)
        self.assertEqual(await self.switch_to_chatgpt(rows), [self.named(*rows)])
        self.assertEqual({self.delivery(row) for row in rows}, {('received', 'turn_lost')})

    async def test_a_kill_while_the_new_provider_starts_finds_the_notice_already_on_disk(self):
        import sqlite3
        query = 'SELECT id,kind,delivered,receipt,text FROM messages ORDER BY id'
        on_disk = []

        async def start(*args, **kwargs):
            reader = sqlite3.connect(self.store.directory / 'state.sqlite')
            self.addCleanup(reader.close)
            on_disk.extend(reader.execute(query).fetchall())
            return SimpleNamespace(provider='codex')
        row, = self.in_flight('deploy the release')
        self.store.put('coordinator_turn', [row])
        self.store.db.commit()
        waiting = await self.switch_to_chatgpt([row], start=start)
        self.assertEqual(waiting, [self.named(row)])
        self.assertEqual(on_disk, [tuple(item) for item in self.store.db.execute(query)])
        self.assertEqual(on_disk[0][2:4], ('received', 'turn_lost'))

    async def test_provider_switch_names_every_uncertain_owner_message_no_turn_held(self):
        rows = [self.store.message_save('Atlas', 'owner', 'owner request %d' % index)['id'] for index in range(1, 8)]
        for row in rows:
            self.store.message_sending(row)
        self.store.messages_uncertain()
        self.assertEqual(await self.switch_to_chatgpt([]), [self.named(*rows)])
        self.assertEqual({self.delivery(row) for row in rows}, {('received', 'turn_lost')})

    async def test_provider_switch_moves_an_owner_message_the_old_provider_refused(self):
        row, = self.in_flight('refused for usage')
        self.store.put('coordinator_lost', [row])
        self.assertEqual(await self.switch_to_chatgpt([row], refused=[row]), [('owner', 'refused for usage')])

    async def test_provider_switch_holds_a_refused_message_a_later_agent_took_up(self):
        from coordinator import parent_state
        row, = self.in_flight('refused, then taken up')
        parent_state.refused(self.store, [row])
        parent_state.settle(self.store, 'coordinator', [row], set)
        notice = self.store.messages_pending()[0]['id']
        self.store.message_sending(notice)
        self.store.messages_confirm([notice], 'replayed')
        self.store.put('coordinator_turn', [notice])
        self.assertEqual(await self.switch_to_chatgpt([notice]), [self.named(row)])
        self.assertEqual(self.delivery(row), ('received', 'turn_lost'))
        self.assertEqual(self.delivery(notice), ('received', 'superseded'))

    async def test_provider_switch_does_not_run_again_a_lost_turn_the_old_agent_had(self):
        """A provider switch must not rerun a lost turn that the old agent already received (AGENTS.md: never rerun execution).

        Shortest trace: the service writes the owner message to the Claude parent; Claude runs out of
        usage; the service starts the parent on ChatGPT. The message is in the Claude transcript, so the
        Claude agent may have acted on it, and parent_state.recover_lost_turns(switched=True) queues it
        again for ChatGPT as a new message with no warning."""
        self.claude(limited=True)
        self.store.put('coordinator_session', str(uuid.uuid4()))
        self.store.put('coordinator_provider', 'claude')
        row = self.store.message_save('Atlas', 'owner', 'Deploy the site')
        self.store.message_sending(row['id'])
        self.store.message_delivered(row['id'], 'written')
        self.store.put('coordinator_lost', [row['id']])
        transcript = self.root / 'old.jsonl'
        transcript.write_text(json.dumps({'type': 'user', 'uuid': message_uuid(row['id'])}) + '\n')
        with patch('coordinator.accounts.AccountBroker.transcript', return_value=transcript), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start',
                      AsyncMock(return_value=SimpleNamespace(provider='codex'))):
            session = await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        self.assertTrue(session.switched)
        self.assertNotIn(row['id'], [item['id'] for item in self.store.messages_pending()])

    async def test_a_failed_fallback_start_keeps_the_previous_conversation(self):
        self.claude(limited=True)
        old = str(uuid.uuid4())
        saved = {'coordinator_session': old, 'coordinator_provider': 'claude', 'coordinator_fresh': True,
                 'coordinator_switch': None, 'coordinator_opencode': {'account': 'kept'},
                 'coordinator_antigravity': {'account': 'kept'}}
        for error in (RuntimeError('Provider host did not become ready'), AccountsUnavailable(None)):
            with self.subTest(error=type(error).__name__):
                with self.store.db:
                    for name, value in saved.items():
                        self.store.put(name, value)
                with patch('coordinator.codex_session.CodexCoordinatorSession.start', AsyncMock(side_effect=error)), \
                        self.assertRaises((RuntimeError, AccountsUnavailable)):
                    await parent.start(self.store, self.runner, self.root, 'model', 'policy')
                self.assertEqual({name: self.store.get(name) for name in saved}, saved)

    async def test_a_stop_during_a_switch_leaves_the_new_agent_its_own_conversation(self):
        self.claude(limited=True)
        with self.store.db:
            self.store.put('coordinator_session', str(uuid.uuid4()))
            self.store.put('coordinator_provider', 'claude')

        async def launched(*args, **kwargs):
            self.store.put('coordinator_host', {'id': 'codex-host', 'provider': 'codex', 'account': self.codex.active()})
            raise asyncio.CancelledError()

        with patch('coordinator.codex_session.CodexCoordinatorSession.start', side_effect=launched), \
                self.assertRaises(asyncio.CancelledError):
            await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        resumed = []

        async def reattached(*args, **kwargs):
            resumed.append(self.store.get('coordinator_session'))
            return SimpleNamespace(provider='codex', host_id='codex-host')

        with patch('coordinator.host.HostClient.recover_state', AsyncMock(return_value='running')), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start', side_effect=reattached):
            session = await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        self.assertEqual(resumed, [None])
        self.assertTrue(session.switched)
        self.assertEqual(session.switch['from'], 'claude')

    async def test_a_pick_that_fails_after_saving_its_host_falls_back_to_the_old_agent_and_its_conversation(self):
        self.claude()
        old = str(uuid.uuid4())
        with self.store.db:
            self.store.put('coordinator_session', old)
            self.store.put('coordinator_fresh', False)
            self.store.put('coordinator_provider', 'claude')
            self.store.put('coordinator_selection', {'provider': 'codex', 'model': None, 'effort': None, 'revision': 1})

        async def failed(*args, **kwargs):
            self.store.put('coordinator_host', {'id': 'codex-host', 'provider': 'codex', 'account': 'personal'})
            raise RuntimeError('Provider host did not become ready')

        resumed = []

        async def started(*args, **kwargs):
            resumed.append((self.store.get('coordinator_session'), self.store.get('coordinator_fresh')))
            return SimpleNamespace(provider='claude', host_id='claude-host')

        with patch('coordinator.codex_session.CodexCoordinatorSession.start', side_effect=failed), \
                patch('coordinator.session.CoordinatorSession.start', side_effect=started), \
                patch('coordinator.host.HostClient.stop', AsyncMock()):
            await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        self.assertEqual(resumed, [(old, False)])
        self.assertIsNone(self.store.get('coordinator_switch'))

    async def test_a_failed_switch_leaves_the_in_flight_message_in_a_notice_for_the_next_agent(self):
        self.claude(limited=True)
        row, = self.in_flight('in flight')
        with self.store.db:
            self.store.put('coordinator_session', str(uuid.uuid4()))
            self.store.put('coordinator_provider', 'claude')
            self.store.put('coordinator_turn', [row])
        for attempt in range(2):
            with patch('coordinator.codex_session.CodexCoordinatorSession.start',
                       AsyncMock(side_effect=RuntimeError('Provider host did not become ready'))), \
                    self.assertRaises(RuntimeError):
                await parent.start(self.store, self.runner, self.root, 'model', 'policy')
            self.assertEqual(self.waiting(), [self.named(row)])
            self.assertEqual(self.delivery(row), ('received', 'turn_lost'))
            self.assertEqual((self.store.get('coordinator_turn'), self.store.get('coordinator_lost')), (None, None))

    async def test_a_parent_start_keeps_which_message_a_delivered_notice_names(self):
        from coordinator import parent_state
        row, = self.in_flight('lost once')
        parent_state.settle(self.store, 'coordinator', [row], lambda rows: set())
        notice = self.store.messages_pending()[0]['id']
        self.store.message_sending(notice)
        self.store.messages_confirm([notice], 'written')
        with patch('coordinator.codex_session.CodexCoordinatorSession.start', AsyncMock(return_value=SimpleNamespace())):
            await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        parent_state.settle(self.store, 'coordinator', [notice], lambda rows: set(rows))
        self.assertEqual(self.waiting()[-1], ('callback', parent_state.LOST_TURN % ('message=%d' % row)))

    async def test_claude_activation_race_returns_to_the_saved_codex_thread(self):
        self.claude()
        old = str(uuid.uuid4())
        self.store.put('coordinator_session', old)
        self.store.put('coordinator_provider', 'codex')

        async def resumed(*args, **kwargs):
            self.assertEqual(self.store.get('coordinator_session'), old)
            return SimpleNamespace(provider='codex')

        with patch('coordinator.session.CoordinatorSession.start', AsyncMock(side_effect=AccountsUnavailable(None))), \
                patch('coordinator.codex_session.CodexCoordinatorSession.start', side_effect=resumed):
            session = await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        self.assertFalse(session.switched)
        self.assertEqual(self.store.get('coordinator_session'), old)

    async def test_first_chatgpt_launch_has_no_provider_switch_notice(self):
        with patch('coordinator.codex_session.CodexCoordinatorSession.start', AsyncMock(return_value=SimpleNamespace())):
            session = await parent.start(self.store, self.runner, self.root, 'model', 'policy')
        self.assertFalse(session.switched)

    def renew(self, topic, store=None):
        from coordinator import control_api
        store = store or self.store
        with store.db:
            result = control_api.call(store, 'chat.new', {'topic': topic})
        self.assertTrue(result.ok, result.text)

    async def launch(self, provider, topic, key, store=None):
        """Start the chat on provider and return the conversation keys its launch saw."""
        store = store or self.store
        targets = {'claude': 'coordinator.session.CoordinatorSession.start',
                   'codex': 'coordinator.codex_session.CodexCoordinatorSession.start',
                   'opencode': 'coordinator.opencode_parent.OpenCodeParentSession.start',
                   'antigravity': 'coordinator.antigravity_parent.AntigravityParentSession.start'}
        seen = {}

        async def started(*args, **kwargs):
            seen.update({suffix: store.get(key + suffix) for suffix in ('_session', '_fresh', '_opencode', '_antigravity')})
            if not seen['_session']:
                with store.db:
                    store.put(key + '_session', str(uuid.uuid4()))
            return SimpleNamespace(provider=provider, host_id='host')

        with patch('coordinator.parent.choose_parent', AsyncMock(return_value=(provider, 'one'))), \
                patch(targets[provider], side_effect=started):
            session = await parent.start(store, self.runner, self.root, None, 'policy', topic=topic)
        return session, seen

    async def test_new_starts_every_provider_fresh_in_home_and_project_chats_and_keeps_the_pick(self):
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('other',1,2,'Other',?,1)",
                              (str(self.root),))
        self.store.db.commit()
        self.store.put('opencode_accounts', {'one': {'model': 'test'}})
        self.store.put('opencode_active_account', 'one')
        empty = {'_session': None, '_fresh': None, '_opencode': None, '_antigravity': None}
        for topic, key in (('Atlas', 'coordinator'), ('other', 'coordinator:other')):
            for provider in ('claude', 'codex', 'opencode', 'antigravity'):
                with self.subTest(topic=topic, provider=provider):
                    old = str(uuid.uuid4())
                    selection = {'provider': provider, 'model': None, 'effort': 'high', 'revision': 3}
                    with self.store.db:
                        for suffix, value in (('_session', old), ('_fresh', False), ('_provider', provider),
                                              ('_selection', selection), ('_selection_revision', 3),
                                              ('_opencode', {'account': 'one', 'session': old}),
                                              ('_antigravity', {'account': 'one', 'host': 'old-host'})):
                            self.store.put(key + suffix, value)
                    self.renew(topic)
                    self.renew(topic)
                    session, seen = await self.launch(provider, topic, key)
                    self.assertEqual(seen, empty)
                    self.assertFalse(session.switched)
                    self.assertIsNone(self.store.get(key + '_new'))
                    self.assertEqual((self.store.get(key + '_selection'), self.store.get(key + '_provider')),
                                     (selection, provider))
                    fresh = self.store.get(key + '_session')
                    self.assertNotIn(fresh, (None, old))
                    unused, seen = await self.launch(provider, topic, key)
                    self.assertEqual(seen['_session'], fresh)

    async def test_new_on_a_chat_that_never_ran_starts_it_once(self):
        self.renew('Atlas')
        unused, seen = await self.launch('claude', 'Atlas', 'coordinator')
        self.assertIsNone(seen['_session'])
        first = self.store.get('coordinator_session')
        unused, seen = await self.launch('claude', 'Atlas', 'coordinator')
        self.assertEqual(seen['_session'], first)

    async def test_new_waits_for_a_live_host_and_keeps_its_conversation_until_it_exits(self):
        old = str(uuid.uuid4())
        with self.store.db:
            self.store.put('coordinator_session', old)
            self.store.put('coordinator_host', {'id': 'live', 'account': 'team', 'provider': 'claude', 'model': 'm'})
        self.renew('Atlas')
        session = SimpleNamespace(store=self.store, key='coordinator', model='m')
        from coordinator import parent_state
        self.assertTrue(parent_state.selection_changed(session))
        with patch('coordinator.host.HostClient.recover_state', AsyncMock(return_value='running')), \
                patch('coordinator.session.CoordinatorSession.start',
                      AsyncMock(return_value=SimpleNamespace(provider='claude', host_id='live'))) as start:
            await parent.start(self.store, self.runner, self.root, None, 'policy', topic='Atlas')
        start.assert_awaited_once()
        self.assertEqual(self.store.get('coordinator_session'), old)
        self.assertIs(self.store.get('coordinator_new'), True)
        with self.store.db:
            self.store.put('coordinator_host', None)
        unused, seen = await self.launch('claude', 'Atlas', 'coordinator')
        self.assertIsNone(seen['_session'])
        self.assertFalse(parent_state.selection_changed(session))

    async def test_new_survives_a_restart_and_a_failed_launch_until_a_fresh_launch_succeeds(self):
        old = str(uuid.uuid4())
        with self.store.db:
            self.store.put('coordinator_session', old)
            self.store.put('coordinator_fresh', False)
        self.renew('Atlas')
        with patch('coordinator.parent.choose_parent', AsyncMock(return_value=('claude', 'one'))), \
                patch('coordinator.session.CoordinatorSession.start', AsyncMock(side_effect=RuntimeError('host failed'))), \
                self.assertRaises(RuntimeError):
            await parent.start(self.store, self.runner, self.root, None, 'policy', topic='Atlas')
        self.assertEqual((self.store.get('coordinator_session'), self.store.get('coordinator_new')), (old, True))
        restarted = Store(self.root / 'state')
        self.addCleanup(restarted.close)
        unused, seen = await self.launch('claude', 'Atlas', 'coordinator', restarted)
        self.assertIsNone(seen['_session'])
        self.assertIsNone(restarted.get('coordinator_new'))

    async def test_new_sent_during_a_failed_resume_launch_still_starts_fresh_next(self):
        old = str(uuid.uuid4())
        with self.store.db:
            self.store.put('coordinator_session', old)

        async def failed(*args, **kwargs):
            self.renew('Atlas')
            raise RuntimeError('host failed')

        with patch('coordinator.parent.choose_parent', AsyncMock(return_value=('claude', 'one'))), \
                patch('coordinator.session.CoordinatorSession.start', side_effect=failed), \
                self.assertRaises(RuntimeError):
            await parent.start(self.store, self.runner, self.root, None, 'policy', topic='Atlas')
        unused, seen = await self.launch('claude', 'Atlas', 'coordinator')
        self.assertIsNone(seen['_session'])

    async def test_new_names_unfinished_turns_of_the_old_conversation_for_the_fresh_one(self):
        from coordinator import parent_state
        old = str(uuid.uuid4())
        row = self.store.message_save('Atlas', 'owner', 'waiting')
        self.store.message_sending(row['id'])
        self.store.message_delivered(row['id'], 'uncertain')
        transcript = self.root / 'old.jsonl'
        transcript.write_text(json.dumps({'type': 'user', 'uuid': message_uuid(row['id'])}) + '\n')
        with self.store.db:
            self.store.put('coordinator_session', old)
            self.store.put('coordinator_provider', 'claude')
            self.store.put('coordinator_lost', [row['id']])
        self.renew('Atlas')
        with patch('coordinator.accounts.AccountBroker.transcript', return_value=transcript):
            await self.launch('claude', 'Atlas', 'coordinator')
        self.assertIsNone(self.store.get('coordinator_lost'))
        self.assertEqual([(item['kind'], item['text']) for item in self.store.messages_pending()], [
            ('callback', parent_state.UNSEEN_TURN % ('message=%d' % row['id']) + '\nMessage %d: waiting' % row['id'])])
        self.assertEqual(self.delivery(row['id']), ('received', 'turn_lost'))
        self.assertEqual(transcript.read_text(), json.dumps({'type': 'user', 'uuid': message_uuid(row['id'])}) + '\n')

    async def test_new_drops_a_stale_opencode_catchup_so_the_fresh_session_is_not_paused(self):
        from coordinator import opencode_recovery
        with self.store.db:
            self.store.put('opencode_accounts', {'one': {'model': 'test'}})
            self.store.put('opencode_active_account', 'one')
            recovery = {'identity': opencode_recovery.identity(self.store), 'phase': 'catchup', 'rows': [],
                        'owner': 0, 'attempts': 1, 'retry_at': 0}
            self.store.put('coordinator_session', str(uuid.uuid4()))
            self.store.put('coordinator_provider', 'opencode')
            self.store.put('coordinator_opencode_recovery', recovery)
        self.renew('Atlas')
        target = 'coordinator.opencode_parent.OpenCodeParentSession.start'
        with patch('coordinator.parent.choose_parent', AsyncMock(return_value=('opencode', 'one'))):
            with patch(target, AsyncMock(side_effect=RuntimeError('host failed'))), self.assertRaises(RuntimeError):
                await parent.start(self.store, self.runner, self.root, None, 'policy', topic='Atlas')
            self.assertEqual(self.store.get('coordinator_opencode_recovery'), recovery)
            ready = SimpleNamespace(store=self.store, key='coordinator', session_id=None, host_id='host')

            async def started(*args, **kwargs):
                self.assertTrue(opencode_recovery.prepare(ready))
                return SimpleNamespace(provider='opencode', host_id='host')

            with patch(target, side_effect=started):
                await parent.start(self.store, self.runner, self.root, None, 'policy', topic='Atlas')
        self.assertIsNone(self.store.get('coordinator_opencode_recovery'))
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT text FROM outbox')], [])

    async def test_unmanaged_or_missing_codex_never_runs_a_parent(self):
        for managed, binary in ((False, str(self.binary)), (True, None)):
            with patch.object(self.codex, 'managed', return_value=managed), \
                    patch('coordinator.parent.codex_binary', return_value=binary):
                with self.assertRaises(AccountsUnavailable):
                    await self.choose()

    def test_rejection_keeps_the_actual_reset_when_worker_rotation_is_off(self):
        self.store.put('codex_auto_switch', False)
        reset = time.time() + 3600
        self.codex.record_rate_limit('personal', {'primary': {
            'usedPercent': 100, 'windowDurationMins': 300, 'resetsAt': reset}}, rejected=True)
        self.assertEqual(self.codex.account_state('personal', parent=True)['until'], reset)

    def test_connected_agents_ignores_opencode_account_when_workers_are_off(self):
        self.store.put('opencode_enabled', False)
        self.store.put('opencode_accounts', {'example-host': {'model': 'test'}})
        self.store.put('opencode_active_account', 'example-host')
        self.assertEqual(parent.connected_agents(self.store), ['ChatGPT'])

    def test_connected_agents_keeps_current_names_when_opencode_has_no_account(self):
        self.store.put('opencode_enabled', True)
        self.assertEqual(parent.connected_agents(self.store), ['ChatGPT'])

    def test_connected_agents_keeps_current_names_when_opencode_active_account_is_missing(self):
        self.store.put('opencode_enabled', True)
        self.store.put('opencode_active_account', 'missing')
        self.store.put('opencode_accounts', {})
        self.assertEqual(parent.connected_agents(self.store), ['ChatGPT'])

    def test_connected_agents_appends_opencode_after_existing_providers(self):
        self.store.put('opencode_enabled', True)
        self.store.put('opencode_active_account', 'example-host')
        self.store.put('opencode_accounts', {'example-host': {'model': 'test'}})
        profile = self.root / 'claude'
        profile.mkdir()
        claude_accounts = {'team': {'config_dir': str(profile), 'enabled': True}}
        claude_status = {'team': {'identity': {'email': 'team@example.test', 'logged_in': True}}}
        cases = (
            ('OpenCode alone', False, False, ['OpenCode workers (no goals or secrets; spend is an estimate)']),
            ('Claude only', True, False, ['Claude', 'OpenCode workers (no goals or secrets; spend is an estimate)']),
            ('ChatGPT only', False, True, ['ChatGPT', 'OpenCode workers (no goals or secrets; spend is an estimate)']),
            ('Claude and ChatGPT', True, True,
             ['Claude', 'ChatGPT', 'OpenCode workers (no goals or secrets; spend is an estimate)']),
        )
        for name, claude, chatgpt, expected in cases:
            with self.subTest(providers=name):
                self.store.put('accounts', claude_accounts if claude else {})
                self.store.put('account_status', claude_status if claude else {})
                with patch.object(CodexBroker, 'managed', return_value=chatgpt):
                    self.assertEqual(parent.connected_agents(self.store), expected)
