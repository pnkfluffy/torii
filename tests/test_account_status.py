import asyncio
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from coordinator import account_status
from coordinator.account_status import collect_status, normalize_usage, refresh_accounts, monitor_accounts, check_accounts
from coordinator.store import Store
from tests.support import settle, until, until_exists, until_text


class FileLoginAccountStatusTestsSupport:
    pass


class FileLoginAccountStatusTests(FileLoginAccountStatusTestsSupport, unittest.IsolatedAsyncioTestCase):
    pass


class AccountStatusTests(unittest.IsolatedAsyncioTestCase):
    async def test_account_problem_alias_and_login_recovery(self):
        from coordinator.codex_accounts import refresh_codex_accounts
        for setting, status, refresh, prefix in (
                ('accounts', 'account_status', refresh_accounts, 'status-'),
                ('codex_accounts', 'codex_account_status', refresh_codex_accounts, 'codex-status-')):
            with self.subTest(setting=setting), tempfile.TemporaryDirectory() as directory:
                store = Store(Path(directory))
                with store.db:
                    store.put(setting, {'fixture-3': {'config_dir': directory, 'enabled': True}})
                    store.put(status, {'fixture-3': {'identity': {'email': 'test@example.com', 'logged_in': True}}})
                result = {}
                async def collect(account):
                    return dict(result)
                for result in (
                        {'error': 'login_required'}, {'error': 'timeout'},
                        {'identity': {'email': 'test@example.com', 'logged_in': True}},
                        {'identity': {'email': 'test@example.com', 'logged_in': True}},
                        {'error': 'login_required'},
                        {'identity': {'email': 'test@example.com', 'logged_in': True}}):
                    await refresh(store, collect)
                rows = [tuple(row) for row in store.db.execute('SELECT code,detail FROM problems ORDER BY id')]
                self.assertEqual(rows, [(prefix + code, 'account=fixture-3') for code in (
                    'login-required', 'timeout', 'login-restored', 'login-required', 'login-restored')])
                store.close()

    def pick_store(self, directory):
        root = Path(directory)
        store = Store(root / 'state')
        accounts, status = {}, {}
        for alias in ('a', 'b'):
            profile = root / alias
            profile.mkdir()
            accounts[alias] = {'config_dir': str(profile), 'enabled': True}
            status[alias] = {'identity': {'email': alias + '@example.com', 'logged_in': True},
                             'observed_at': 1000, 'usage': {key: {'utilization': 99 if alias == 'b' else 1,
                                 'resets_at': 4600 if alias == 'a' else 8200}
                                 for key in ('seven_day', 'seven_day_fable')}}
        with store.db:
            store.put('accounts', accounts)
            store.put('account_status', status)
            store.put('account_blocks', {'b': {'until': 8200, 'reason': 'quota', 'observed_at': 1000}})
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('home',1,1,'Atlas','',1)")
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('pick',1,2,'Docs','',1)")
            store.put('coordinator_home_topic', 'home')
        self.addCleanup(store.close)
        return store

    async def test_pick_fresh_read_replaces_same_window_high_usage_clears_hold_and_reports_to_origin(self):
        from coordinator import control_api
        from coordinator.accounts import AccountBroker
        with tempfile.TemporaryDirectory() as directory, patch('time.time', return_value=1000):
            store = self.pick_store(directory)
            result = control_api.call(store, 'account.use', {'alias': 'b'}, topic='pick')
            self.assertTrue(result.ok, result.text)
            async def collect(account):
                return {'observed_at': 1000, 'usage': {key: {'utilization': 1, 'resets_at': 8200}
                        for key in ('seven_day', 'seven_day_fable')}}
            await refresh_accounts(store, collect, ['b'])
            self.assertEqual(store.get('account_status')['b']['usage']['seven_day']['utilization'], 1)
            self.assertEqual(store.get('account_blocks'), {})
            self.assertEqual(AccountBroker(store).select(model='native-default'), 'b')
            rows = [tuple(row) for row in store.db.execute('SELECT topic,text FROM outbox ORDER BY id')]
            self.assertEqual(rows, [('pick', 'b@example.com has room: Claude work now uses b@example.com; running Claude chats move after their current turn.')])
            await refresh_accounts(store, collect, ['b'])
            self.assertEqual(store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)
            AccountBroker(store).record_rate_limit('b', {'rateLimitType': 'seven_day', 'status': 'rejected',
                                                        'resetsAt': 8200}, rejected=True)
            self.assertEqual(AccountBroker(store).select(model='native-default'), 'a')
            self.assertIn('b', store.get('account_blocks'))
            store.close()

    async def test_pick_still_full_reports_fallback_once_without_duplicate_weekly_notice(self):
        from coordinator import control_api
        from coordinator.accounts import AccountBroker
        with tempfile.TemporaryDirectory() as directory, patch('time.time', return_value=1000):
            store = self.pick_store(directory)
            self.assertTrue(control_api.call(store, 'account.use', {'alias': 'b'}).ok)
            async def collect(account):
                return {'observed_at': 1000, 'usage': {key: {'utilization': 99, 'resets_at': 8200}
                        for key in ('seven_day', 'seven_day_fable')}}
            await refresh_accounts(store, collect, ['b'])
            rows = [tuple(row) for row in store.db.execute('SELECT topic,text FROM outbox ORDER BY id')]
            self.assertEqual(rows, [('home', 'b@example.com is still at 99% of its all-model weekly limit after a fresh check, back in 2h 0m; Claude work stays on a@example.com until then and moves to b@example.com after.')])
            await refresh_accounts(store, collect, ['b'])
            AccountBroker(store).activate(model='native-default')
            self.assertEqual(store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)
            self.assertIn('b', store.get('account_blocks'))
            store.close()

    async def test_failed_pick_read_keeps_trust_request_until_success_without_clearing_hold(self):
        from coordinator import control_api
        from coordinator.accounts import AccountBroker
        with tempfile.TemporaryDirectory() as directory, patch('time.time', return_value=1000):
            store = self.pick_store(directory)
            self.assertTrue(control_api.call(store, 'account.use', {'alias': 'b'}, topic='pick').ok)
            request = store.get('claude_pick_refresh')
            async def failed(account):
                return {'error': 'timeout', 'checked_at': 1000}
            self.assertTrue(await refresh_accounts(store, failed, ['b']))
            self.assertEqual(store.get('claude_pick_refresh'), request)
            self.assertEqual(AccountBroker(store).select(model='native-default'), 'a')
            self.assertIn('b', store.get('account_blocks'))
            self.assertEqual(store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 0)
            async def recovered(account):
                return {'observed_at': 1000, 'usage': {key: {'utilization': 1, 'resets_at': 8200}
                        for key in ('seven_day', 'seven_day_fable')}}
            await refresh_accounts(store, recovered, ['b'])
            self.assertEqual(AccountBroker(store).select(model='native-default'), 'b')
            self.assertIsNone(store.get('claude_pick_refresh'))
            self.assertEqual(store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)
            store.close()

    async def test_weekly_fresh_feedback_goes_to_origin_without_an_automatic_notice(self):
        from coordinator import control_api
        from coordinator.accounts import AccountBroker
        with tempfile.TemporaryDirectory() as directory, patch('time.time', return_value=1000):
            store = self.pick_store(directory)
            self.assertTrue(control_api.call(store, 'account.use', {'alias': 'b'}, topic='pick').ok)
            async def collect(account):
                return {'observed_at': 1000, 'usage': {'seven_day': {'utilization': 99, 'resets_at': 8200}}}
            await refresh_accounts(store, collect, ['b'])
            rows = [tuple(row) for row in store.db.execute('SELECT topic,text FROM outbox ORDER BY id')]
            self.assertEqual(rows, [
                ('pick', 'b@example.com is still at 99% of its all-model weekly limit after a fresh check, back in 2h 0m; Claude work stays on a@example.com until then and moves to b@example.com after.')])
            await refresh_accounts(store, collect, ['b'])
            AccountBroker(store).activate(model='native-default')
            self.assertEqual(store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)
            store.close()

    async def test_new_pick_during_read_keeps_new_request_and_prevents_old_pick_feedback(self):
        from coordinator import control_api
        with tempfile.TemporaryDirectory() as directory, patch('time.time', return_value=1000):
            store = self.pick_store(directory)
            self.assertTrue(control_api.call(store, 'account.use', {'alias': 'b'}, topic='pick').ok)
            async def collect(account):
                self.assertTrue(control_api.call(store, 'account.use', {'alias': 'a'}, topic='home').ok)
                return {'observed_at': 1000, 'usage': {'seven_day': {'utilization': 1, 'resets_at': 8200}}}
            await refresh_accounts(store, collect, ['b'])
            self.assertEqual(store.get('claude_account_pick'), {'fable': 'a', 'other': 'a'})
            self.assertEqual(store.get('claude_pick_refresh')['alias'], 'a')
            self.assertEqual(store.get('account_status')['b']['usage']['seven_day']['utilization'], 99)
            self.assertEqual(store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 0)
            store.close()

    async def test_unpicked_refresh_still_keeps_same_window_high_usage_and_hold(self):
        from coordinator import control_api
        with tempfile.TemporaryDirectory() as directory, patch('time.time', return_value=1000):
            store = self.pick_store(directory)
            self.assertTrue(control_api.call(store, 'account.use', {'alias': 'a'}).ok)
            async def collect(account):
                return {'observed_at': 1000, 'usage': {'seven_day': {'utilization': 1, 'resets_at': 8200}}}
            await refresh_accounts(store, collect, ['b'])
            self.assertEqual(store.get('account_status')['b']['usage']['seven_day']['utilization'], 99)
            self.assertTrue(store.get('account_status')['b']['usage']['seven_day']['blocked'])
            self.assertIn('b', store.get('account_blocks'))
            store.close()

    async def test_monitor_checks_pick_before_other_accounts_without_waiting_for_deadline(self):
        from coordinator import control_api
        with tempfile.TemporaryDirectory() as directory, patch('time.time', return_value=1000):
            store = self.pick_store(directory)
            probes = []
            async def refresh(current, aliases=None):
                probes.append(aliases)
            async def tick(seconds):
                if not probes:
                    self.assertTrue(control_api.call(store, 'account.use', {'alias': 'b'}).ok)
                else:
                    raise asyncio.CancelledError
            with patch('coordinator.account_status.refresh_accounts', refresh), \
                    patch('coordinator.account_status.asyncio.sleep', tick):
                with self.assertRaises(asyncio.CancelledError):
                    await monitor_accounts(store)
            self.assertEqual(probes, [['b']])
            store.close()

    async def test_refresh_started_before_pick_cannot_consume_its_trusted_read(self):
        from coordinator import control_api
        with tempfile.TemporaryDirectory() as directory, patch('time.time', return_value=1000):
            store = self.pick_store(directory)
            async def collect(account):
                self.assertTrue(control_api.call(store, 'account.use', {'alias': 'b'}, topic='pick').ok)
                return {'observed_at': 1000, 'usage': {'seven_day': {'utilization': 1, 'resets_at': 8200}}}
            await refresh_accounts(store, collect, ['b'])
            self.assertEqual(store.get('account_status')['b']['usage']['seven_day']['utilization'], 99)
            self.assertEqual(store.get('claude_pick_refresh')['alias'], 'b')
            self.assertEqual(store.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 0)
            store.close()

    async def test_legacy_placeholder_is_removed_without_touching_its_files(self):
        from coordinator.accounts import discover_accounts
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            home = root / 'home'
            home.mkdir()
            marker = home / 'history.jsonl'
            marker.write_text('{}\n')
            store = Store(root / 'state')
            with store.db:
                store.put('accounts', {'default': {'config_dir': str(home), 'enabled': True}})
                store.put('account_status', {'default': {'identity': {'logged_in': False}}})
            async def forbidden(account):
                self.fail('Unnamed home profile must not be checked')
            discover_accounts(store, root / 'missing')
            await refresh_accounts(store, forbidden)
            self.assertEqual(store.get('account_status', {}), {})
            self.assertEqual(store.get('accounts'), {})
            self.assertTrue(marker.is_file())
            store.close()

    async def test_half_added_account_enables_only_after_confirmed_login(self):
        from coordinator.accounts import AccountBroker, discover_accounts
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            profile = root / 'profiles' / 'work'
            profile.mkdir(parents=True)
            (profile / '.claude.json').write_text('{}')
            store = Store(root / 'state')
            accounts = discover_accounts(store, root / 'profiles')
            self.assertFalse(AccountBroker(store).available(accounts, 'work', set(), model='native-default'))
            self.assertTrue(accounts['work']['awaiting_login'])
            async def missing(account):
                return {'identity': {'logged_in': False}, 'error': 'login_required'}
            await refresh_accounts(store, missing)
            self.assertFalse(store.get('accounts')['work']['enabled'])
            async def signed_in(account):
                return {'identity': {'email': 'work@example.com', 'logged_in': True}, 'usage': {},
                        'observed_at': time.time()}
            await refresh_accounts(store, signed_in)
            self.assertTrue(store.get('accounts')['work']['enabled'])
            self.assertTrue(AccountBroker(store).available(store.get('accounts'), 'work', set(), model='native-default'))
            with store.db:
                accounts = store.get('accounts')
                accounts['work']['enabled'] = False
                store.put('accounts', accounts)
            await refresh_accounts(store, signed_in)
            self.assertFalse(store.get('accounts')['work']['enabled'])
            store.close()

    async def test_enabling_a_signed_out_account_asks_for_a_check_that_enables_it_after_login(self):
        from coordinator import control_api
        from coordinator.accounts import signed_in
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'work').mkdir()
            store = Store(root / 'state')
            with store.db:
                store.put('accounts', {'work': {'config_dir': str(root / 'work'), 'enabled': True}})
                store.put('account_status', {'work': {'identity': {'logged_in': False}, 'error': 'login_required'}})
                store.put('account_status_refresh_requested', 1.0)
                control_api.call(store, 'account.disable', {'alias': 'work'})
                result = control_api.call(store, 'account.enable', {'alias': 'work'})
            self.assertEqual(result.state, 'done')
            self.assertEqual(result.text, 'Checking sign-in for work. Torii enables it when the check passes.')
            self.assertEqual(store.get('accounts')['work'], {'config_dir': str(root / 'work'), 'enabled': False,
                                                             'awaiting_login': True})
            self.assertGreater(store.get('account_status_refresh_requested'), 1.0)
            async def logged_in(account):
                return {'identity': {'email': 'work@example.com', 'logged_in': True}, 'usage': {},
                        'observed_at': time.time()}
            await refresh_accounts(store, logged_in)
            self.assertTrue(signed_in(store, 'work', store.get('accounts')['work']))
            store.close()


    def test_normalize_native_windows_without_guessing_fable(self):
        data = {'five_hour': {'utilization': 12, 'resets_at': '2030-03-17T12:00:00Z'},
                'seven_day': {'utilization': 40},
                'model_scoped': [{'display_name': 'Fable', 'utilization': 25},
                                 {'display_name': 'Opus', 'utilization': 90}]}
        result = normalize_usage(data)
        self.assertNotIn('five_hour', result)
        self.assertEqual(result['seven_day']['utilization'], 40)
        self.assertEqual(result['seven_day_fable']['utilization'], 25)
        self.assertNotIn('seven_day_fable', normalize_usage({'model_scoped': [{'display_name': 'Opus', 'utilization': 90}]}))
        for value in (True, -1, 101, float('nan'), '90'):
            self.assertNotIn('five_hour', normalize_usage({'five_hour': {'utilization': value}}))

    async def test_control_only_fetch_keeps_stdin_open_and_sanitizes(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'claude'
            binary.write_text('''#!/usr/bin/env python3
import json, sys, time
if sys.argv[1:] == ['auth', 'status']:
 print(json.dumps({'loggedIn': True, 'email':'work@example.com', 'orgName':'Work', 'subscriptionType':'max', 'private':'do-not-store'}))
else:
 assert '--safe-mode' in sys.argv and '--no-session-persistence' in sys.argv
 request = json.loads(sys.stdin.readline())
 assert request['request'] == {'subtype':'get_usage','skip_behaviors':True}
 print(json.dumps({'type':'control_response','response':{'subtype':'success','request_id':request['request_id'],'response':{'rate_limits_available':True,'rate_limits':{'seven_day':{'utilization':12},'model_scoped':[{'display_name':'Fable','utilization':25}]},'private':'do-not-store'}}}), flush=True)
 sys.stdin.read()
''')
            binary.chmod(0o700)
            result = await collect_status({'config_dir': directory}, binary=str(binary), timeout=2)
            self.assertEqual(result['identity']['type'], 'Claude Max')
            self.assertEqual(result['identity']['name'], 'Work')
            self.assertEqual(result['usage']['seven_day']['utilization'], 12)
            self.assertNotIn('do-not-store', json.dumps(result))
            self.assertNotIn('error', result)

    async def test_an_empty_usage_read_is_an_error_so_the_last_usage_stays(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'claude'
            binary.write_text('''#!/usr/bin/env python3
import json, sys
if sys.argv[1:] == ['auth', 'status']:
 print(json.dumps({'loggedIn': True, 'email':'work@example.com', 'subscriptionType':'max'}))
else:
 request = json.loads(sys.stdin.readline())
 print(json.dumps({'type':'control_response','response':{'subtype':'success','request_id':request['request_id'],
                   'response':{'rate_limits_available':True,'rate_limits':None}}}), flush=True)
''')
            binary.chmod(0o700)
            result = await collect_status({'config_dir': directory}, binary=str(binary), timeout=5)
        self.assertEqual(result['error'], 'usage_unavailable')
        self.assertNotIn('usage', result)

    async def test_unavailable_native_cli_returns_safe_error(self):
        with tempfile.TemporaryDirectory() as directory:
            result = await collect_status({'config_dir': directory}, binary='/absent-claude')
        self.assertEqual(result['error'], 'cli_unavailable')
        self.assertNotIn('/absent', json.dumps(result))

    async def test_profile_without_a_folder_never_checks_the_home_login(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'claude'
            binary.write_text('#!/usr/bin/env python3\nfrom pathlib import Path\n'
                              'Path(__file__).with_name("ran").write_text("yes")\n')
            binary.chmod(0o700)
            result = await collect_status({'config_dir': None}, binary=str(binary))
            self.assertEqual(result['error'], 'login_required')
            self.assertFalse((Path(directory) / 'ran').exists())

    async def test_a_hung_probe_is_detached_and_stopped_at_the_cap(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'claude'
            binary.write_text('#!/usr/bin/env python3\nimport os,time\nfrom pathlib import Path\n'
                              'Path(__file__).with_name("pid").write_text(str(os.getpid()))\ntime.sleep(30)\n')
            binary.chmod(0o700)
            with patch('coordinator.account_status.SETTLE_SECONDS', .1), \
                 patch('coordinator.account_status.DETACHED_SECONDS', .5), \
                 self.assertLogs('coordinator.account_status', 'INFO') as logs:
                result = await asyncio.wait_for(
                    collect_status({'config_dir': directory}, binary=str(binary), timeout=.3), 4)
                self.assertEqual(result['error'], 'timeout')
                pid = int(await until_text(Path(directory) / 'pid'))
                os.kill(pid, 0)
                await asyncio.wait_for(asyncio.gather(*list(account_status._detached)), 4)
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        self.assertIn('native process detached pid=%d role=auth-status' % pid, logs.output[0])
        self.assertIn('native process stopped at cap pid=%d role=auth-status' % pid, logs.output[-1])

    async def test_a_slow_probe_still_saves_its_renewed_login(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'claude'
            binary.write_text('#!/usr/bin/env python3\nimport json,time\nfrom pathlib import Path\n'
                              'time.sleep(1)\nPath(__file__).with_name("saved").write_text("fake-new-login")\n'
                              'print(json.dumps({"loggedIn": True}))\n')
            binary.chmod(0o700)
            with patch('coordinator.account_status.SETTLE_SECONDS', .1), \
                 self.assertLogs('coordinator.account_status', 'INFO') as logs:
                result = await collect_status({'config_dir': directory}, binary=str(binary), timeout=.3)
                self.assertEqual(result['error'], 'timeout')
                self.assertFalse((Path(directory) / 'saved').exists())
                await asyncio.wait_for(asyncio.gather(*list(account_status._detached)), 10)
            self.assertEqual((Path(directory) / 'saved').read_text(), 'fake-new-login')
        self.assertIn('native process detached', logs.output[0])
        self.assertRegex(logs.output[-1], 'native process finished after detach pid=[0-9]+ role=auth-status exit=0 ')

    async def test_usage_probe_timeout_detaches_without_waiting_for_settle(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'claude'
            release = Path(directory) / 'release'
            binary.write_text('#!/usr/bin/env python3\nimport time\nfrom pathlib import Path\n'
                              'while not Path(__file__).with_name("release").exists(): time.sleep(.02)\n')
            binary.chmod(0o700)
            env = {'CLAUDE_CONFIG_DIR': directory, 'PATH': os.environ['PATH']}
            started = time.monotonic()
            with patch('coordinator.account_status.SETTLE_SECONDS', 10), \
                 self.assertLogs('coordinator.account_status', 'INFO') as logs:
                try:
                    with self.assertRaises(asyncio.TimeoutError):
                        await account_status.usage_probe(str(binary), env, .1)
                    self.assertLess(time.monotonic() - started, 2)
                    self.assertTrue(account_status.detached_profile(directory))
                finally:
                    release.touch()
                    await asyncio.wait_for(asyncio.gather(*list(account_status._detached)), 10)
            self.assertFalse(account_status.detached_profile(directory))
        self.assertIn('role=print', logs.output[0])

    def detach_fixture(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        binary = root / 'claude'
        binary.write_text('#!/usr/bin/env python3\nimport os,time\nfrom pathlib import Path\n'
                          'root = Path(__file__).parent\n'
                          'pid = str(os.getpid())\n'
                          'release = root / ("release-" + pid)\n'
                          'with (root / "starts").open("a") as f: f.write("x")\n'
                          '(root / ("started-" + pid)).touch()\n'
                          'while not release.exists(): time.sleep(.01)\n')
        binary.chmod(0o700)
        store = Store(root / 'state')
        self.addCleanup(store.close)
        starts = root / 'starts'
        processes = []
        accounts = {}
        for alias in ('a', 'b'):
            (root / alias).mkdir()
            accounts[alias] = {'config_dir': str(root / alias), 'enabled': True}
        profiles = {account['config_dir'] for account in accounts.values()}
        with store.db:
            store.put('accounts', accounts)

        extension = account_status.extension.active()
        launch = extension.launch_process

        async def launch_started(*args, **kwargs):
            process = await launch(*args, **kwargs)
            processes.append(process)
            await until_exists(root / ('started-%d' % process.pid))
            return process

        async def collect(account):
            with patch.object(extension, 'launch_process', launch_started), \
                    patch.object(account_status, 'SETTLE_SECONDS', 0):
                return await collect_status(account, binary=str(binary), timeout=.01)

        async def release():
            for process in processes:
                (root / ('release-%d' % process.pid)).touch()
            try:
                await settle(asyncio.gather(*(process.wait() for process in processes)))
                await settle(asyncio.gather(*(task for task, profile in account_status._detached.items()
                                               if profile in profiles)))
                await until(lambda: all(not account_status.detached_profile(profile) for profile in profiles),
                            'the detached probes to unregister')
            finally:
                for process in processes:
                    if process.returncode is None:
                        try:
                            process.kill()
                        except ProcessLookupError:
                            pass
                        await process.wait()
                processes.clear()

        self.addAsyncCleanup(release)
        return store, starts, collect, release

    async def test_a_profile_with_a_detached_process_is_not_probed_again(self):
        store, starts, collect, _ = self.detach_fixture()
        with self.assertLogs('coordinator.account_status', 'INFO') as logs:
            await refresh_accounts(store, collect, aliases=['a'])
            self.assertEqual(starts.read_text(), 'x')
            for _ in range(3):
                await refresh_accounts(store, collect, aliases=['a'])
            self.assertEqual(starts.read_text(), 'x')
            skips = [line for line in logs.output if 'native probe skipped alias=a' in line]
            self.assertEqual(len(skips), 3)
            self.assertEqual(store.get('account_status')['a']['error'], 'timeout')

    async def test_another_profile_is_still_probed(self):
        store, starts, collect, _ = self.detach_fixture()
        with self.assertLogs('coordinator.account_status', 'INFO'):
            await refresh_accounts(store, collect, aliases=['a'])
            await refresh_accounts(store, collect, aliases=['a', 'b'])
            self.assertEqual(starts.read_text(), 'xx')

    async def test_probes_resume_after_the_detached_process_ends(self):
        store, starts, collect, release = self.detach_fixture()
        with self.assertLogs('coordinator.account_status', 'INFO'):
            await refresh_accounts(store, collect, aliases=['a'])
            await refresh_accounts(store, collect, aliases=['a'])
            self.assertEqual(starts.read_text(), 'x')
            await release()
            await refresh_accounts(store, collect, aliases=['a'])
            self.assertEqual(starts.read_text(), 'xx')
            await release()

    async def test_refresh_keeps_old_usage_on_failure_and_clears_error_on_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            with store.db:
                store.put('accounts', {'work': {'config_dir': directory, 'enabled': True}})
                store.put('account_status', {'work': {'identity': {'logged_in': True}, 'usage': {'seven_day': {'utilization': 17}}, 'observed_at': 100}})
            async def failed(account):
                await asyncio.sleep(0)
                return {'checked_at': 200, 'error': 'timeout'}
            await refresh_accounts(store, failed)
            snapshot = store.get('account_status')['work']
            self.assertEqual(snapshot['observed_at'], 100)
            self.assertEqual(snapshot['usage']['seven_day']['utilization'], 17)
            self.assertEqual(snapshot['error'], 'timeout')
            async def recovered(account):
                return {'checked_at': 300, 'observed_at': 300, 'usage': {}}
            await refresh_accounts(store, recovered)
            self.assertNotIn('error', store.get('account_status')['work'])
            self.assertEqual(store.get('account_status')['work']['usage'], {})
            store.close()

    async def test_a_stale_usage_snapshot_does_not_lower_the_same_window(self):
        reset = time.time() + 3600
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            with store.db:
                store.put('accounts', {'work': {'config_dir': directory, 'enabled': True}})
                store.put('account_status', {'work': {'identity': {'logged_in': True}, 'observed_at': time.time(),
                                                      'usage': {'seven_day': {'utilization': 97.0, 'resets_at': reset}}}})

            async def cached(account):
                return {'checked_at': 200, 'observed_at': 200, 'identity': {'logged_in': True},
                        'usage': {'seven_day': {'utilization': 60, 'resets_at': reset + .4}}}
            await refresh_accounts(store, cached)
            self.assertEqual(store.get('account_status')['work']['usage']['seven_day']['utilization'], 97.0)

            async def next_window(account):
                return {'checked_at': 300, 'observed_at': 300, 'identity': {'logged_in': True},
                        'usage': {'seven_day': {'utilization': 5, 'resets_at': reset + 18000}}}
            await refresh_accounts(store, next_window)
            self.assertEqual(store.get('account_status')['work']['usage']['seven_day']['utilization'], 5)
            store.close()

    async def test_a_lower_read_of_the_same_window_after_an_hour_is_a_real_drop(self):
        reset = time.time() + 5 * 86400
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            with store.db:
                store.put('accounts', {'work': {'config_dir': directory, 'enabled': True}})
                store.put('account_status', {'work': {'identity': {'logged_in': True}, 'observed_at': time.time(),
                    'usage': {'seven_day': {'utilization': 96.0, 'resets_at': reset,
                                            'recorded_at': time.time() - 7200}}}})

            async def upgraded(account):
                return {'checked_at': 300, 'observed_at': 300, 'identity': {'logged_in': True},
                        'usage': {'seven_day': {'utilization': 24, 'resets_at': reset}}}
            await refresh_accounts(store, upgraded)
            self.assertEqual(store.get('account_status')['work']['usage']['seven_day']['utilization'], 24)
            store.close()

    async def test_a_cached_read_of_the_previous_window_keeps_the_current_window(self):
        now = time.time()
        current = {'utilization': 96.0, 'resets_at': now + 5 * 3600 - 1800, 'recorded_at': now}
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            with store.db:
                store.put('accounts', {'work': {'config_dir': directory, 'enabled': True}})
                store.put('account_status', {'work': {'identity': {'logged_in': True}, 'observed_at': now,
                                                      'usage': {'seven_day': current}}})

            async def cached(account):
                return {'checked_at': 300, 'observed_at': 300, 'identity': {'logged_in': True},
                        'usage': {'seven_day': {'utilization': 20, 'resets_at': now - 1800}}}
            await refresh_accounts(store, cached)
            self.assertEqual(store.get('account_status')['work']['usage']['seven_day'], current)
            store.close()

    async def test_a_refresh_during_a_block_shows_fresh_zero_and_allows_work(self):
        from coordinator.accounts import AccountBroker
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            now = time.time()
            identity = {'email': 'work@example.com', 'logged_in': True}
            with store.db:
                store.put('accounts', {'work': {'config_dir': directory, 'enabled': True}})
                store.put('account_status', {'work': {'identity': identity, 'observed_at': now, 'usage': {
                    'seven_day': {'utilization': 100, 'resets_at': now + 86400}}}})
                store.put('account_blocks', {'work': {'until': now + 86400, 'reason': 'quota'}})
            async def fresh_zero(account):
                return {'identity': identity, 'observed_at': time.time(),
                        'usage': {'seven_day': {'utilization': 0, 'resets_at': now + 86400}}}
            await refresh_accounts(store, fresh_zero)
            self.assertEqual(store.get('account_status')['work']['usage']['seven_day']['utilization'], 0)
            self.assertEqual(AccountBroker(store).select(model='native-default'), 'work')
            store.close()

    async def test_an_all_model_block_with_only_fable_full_holds_only_fable(self):
        from coordinator.accounts import AccountBroker
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            now = time.time()
            reset = now + 86400
            identity = {'email': 'jf@example.com', 'logged_in': True}
            usage = {'seven_day': {'utilization': 78, 'resets_at': reset},
                     'seven_day_fable': {'utilization': 100, 'resets_at': reset}}
            with store.db:
                store.put('accounts', {'jf': {'config_dir': directory, 'enabled': True}})
                store.put('account_status', {'jf': {'identity': identity, 'observed_at': now - 60, 'usage': usage}})
                store.put('account_blocks', {'jf': {'until': reset, 'reason': 'quota', 'observed_at': now - 60}})
            async def fresh(account):
                return {'identity': identity, 'observed_at': time.time(), 'usage': usage}
            await refresh_accounts(store, fresh)
            block = store.get('account_blocks')['jf']
            self.assertEqual((block['window'], block['until'], block.get('released')), ('seven_day_fable', reset, None))
            broker = AccountBroker(store)
            self.assertIsNone(broker.select(model='claude-fable-5-2'))
            self.assertEqual(broker.select(model='claude-opus-5-5'), 'jf')
            self.assertNotIn('blocked', store.get('account_status')['jf']['usage']['seven_day'])
            store.close()

    async def test_slow_refresh_does_not_block_controls_or_overwrite_profile_change(self):
        from coordinator import control_api
        from coordinator.controls import handle_control
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            with store.db:
                store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('1:2',1,2,'test','')")
                store.put('accounts', {'work': {'config_dir': directory, 'enabled': True}})
            started, finish = asyncio.Event(), asyncio.Event()
            async def blocked(account):
                started.set()
                await finish.wait()
                return {'usage': {'seven_day': {'utilization': 17}}}
            task = asyncio.create_task(refresh_accounts(store, blocked))
            await started.wait()
            with store.db:
                self.assertTrue(handle_control(store, '1:2', 42, '/accounts'))
                control_api.call(store, 'account.disable', {'alias': 'work'}, topic='1:2',
                                 source='telegram', message=43)
            finish.set()
            await task
            self.assertNotIn('work', store.get('account_status', {}))
            store.close()

    async def test_changed_login_never_inherits_previous_usage(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            with store.db:
                store.put('accounts', {'default': {'config_dir': None, 'enabled': True}})
                store.put('account_status', {'default': {'identity': {'email': 'old@example.com'},
                            'usage': {'seven_day': {'utilization': 99}}, 'observed_at': 100}})
            async def changed(account):
                return {'identity': {'email': 'new@example.com'}, 'error': 'usage_unavailable', 'checked_at': 200}
            await refresh_accounts(store, changed)
            snapshot = store.get('account_status')['default']
            self.assertNotIn('usage', snapshot)
            self.assertNotIn('observed_at', snapshot)
            self.assertEqual(snapshot['identity']['email'], 'new@example.com')
            store.close()

    async def test_signed_out_refresh_keeps_the_last_email_and_drops_usage(self):
        from coordinator.accounts import account_label, authenticated
        identity = {'email': 'Work@Example.com', 'type': 'Claude Max', 'name': 'Work', 'logged_in': True}
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'state')
            self.addCleanup(store.close)
            profile = {'config_dir': directory, 'enabled': True}
            with store.db:
                store.put('accounts', {'work': profile})
            for signed_out in ({'logged_in': False}, {'email': '', 'logged_in': False}, {}, None):
                with self.subTest(identity=signed_out):
                    with store.db:
                        store.put('account_status', {'work': {'identity': identity, 'observed_at': 100,
                            'usage': {'seven_day': {'utilization': 97}}}})

                    async def collect(account):
                        result = {'checked_at': 200, 'error': 'login_required'}
                        if signed_out is not None:
                            result['identity'] = signed_out
                        return result

                    await refresh_accounts(store, collect)
                    snapshot = store.get('account_status')['work']
                    self.assertEqual(snapshot['identity'], dict(identity, logged_in=False))
                    self.assertNotIn('usage', snapshot)
                    self.assertNotIn('observed_at', snapshot)
                    self.assertEqual(snapshot['error'], 'login_required')
                    self.assertFalse(authenticated(store, 'work', profile))
                    self.assertEqual(account_label(store, 'work'), 'Work@Example.com')

    async def test_cancelled_status_check_reaps_native_process_at_the_cap(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / 'claude'
            pidfile = Path(directory) / 'pid'
            binary.write_text('#!/usr/bin/env python3\nimport os,time\nfrom pathlib import Path\n'
                              'Path(__file__).with_name("pid").write_text(str(os.getpid()))\ntime.sleep(30)\n')
            binary.chmod(0o700)
            launched = asyncio.Event()
            extension = account_status.extension.active()
            launch = extension.launch_process

            async def launch_process(*args, **kwargs):
                process = await launch(*args, **kwargs)
                self.addAsyncCleanup(account_status._terminate, process)
                launched.set()
                return process

            with patch.object(extension, 'launch_process', launch_process), \
                 patch('coordinator.account_status.SETTLE_SECONDS', .1), \
                 patch('coordinator.account_status.DETACHED_SECONDS', .5), \
                 self.assertLogs('coordinator.account_status', 'INFO') as logs:
                task = asyncio.create_task(collect_status({'config_dir': directory}, binary=str(binary)))
                try:
                    await settle(launched.wait())
                    pid = int(await until_text(pidfile))
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                await settle(asyncio.gather(*account_status._detached))
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        self.assertIn('native process stopped at cap pid=%d' % pid, logs.output[-1])

    async def test_a_refresh_request_probes_every_account_once(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            refreshed = []
            async def refresh(current, aliases=None):
                refreshed.append(aliases)
            ticks = []
            async def tick(seconds):
                ticks.append(seconds)
                if len(ticks) == 1:
                    with store.db:
                        store.put('account_status_refresh_requested', time.time())
                elif len(ticks) > 3:
                    raise asyncio.CancelledError
            with patch('coordinator.account_status.refresh_accounts', refresh), \
                    patch('coordinator.account_status.asyncio.sleep', tick):
                with self.assertRaises(asyncio.CancelledError):
                    await monitor_accounts(store)
            self.assertEqual(refreshed, [None])
            store.close()

    async def test_stale_usage_refresh_failure_stays_visible_and_records_problem(self):
        from coordinator.accounts import AccountBroker
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            observed = time.time() - 600
            with store.db:
                store.put('accounts', {'work': {'config_dir': directory, 'enabled': True}})
                store.put('account_status_refresh_requested', 1)
                store.put('account_status', {'work': {'identity': {
                    'email': 'work@example.com', 'logged_in': True}, 'observed_at': observed,
                    'usage': {'seven_day': {'utilization': 12}}}})
            refresh_done = asyncio.Event()
            async def collect(account):
                return {'checked_at': time.time(), 'error': 'timeout'}
            async def tick(seconds):
                if refresh_done.is_set():
                    raise asyncio.CancelledError
                refresh_done.set()
            original_refresh = refresh_accounts
            async def refresh(current, aliases=None):
                await original_refresh(current, collect, aliases)
            with patch('coordinator.account_status.refresh_accounts', refresh), \
                    patch('coordinator.account_status.asyncio.sleep', tick):
                with self.assertRaises(asyncio.CancelledError):
                    await monitor_accounts(store)
            state = AccountBroker(store).account_state('work', 'native-default')
            self.assertEqual(state, {'state': 'stale', 'since': observed})
            self.assertEqual(store.get('account_status')['work']['error'], 'timeout')
            problem = store.db.execute('SELECT area,code,detail FROM problems ORDER BY id DESC LIMIT 1').fetchone()
            self.assertEqual(tuple(problem), ('accounts', 'status-timeout', 'account=work'))
            store.close()

    async def probes_in_fifteen_minutes(self, profiles, collect_result, snapshots=None, busy=(), before=None):
        import types
        from coordinator import account_status
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'state')
            accounts = {}
            for name, profile in profiles.items():
                (Path(directory) / name).mkdir()
                accounts[name] = dict(profile, config_dir=str(Path(directory) / name))
            clock = [time.time()]
            with store.db:
                store.put('accounts', accounts)
                store.put('account_status', snapshots(clock[0]) if snapshots else {})
                store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('1:2',1,2,'test','')")
                store.db.execute("INSERT INTO tasks(id,topic,number,title,created,updated) VALUES (1,'1:2',1,'busy',0,0)")
                for index, alias in enumerate(busy, 1):
                    store.db.execute("INSERT INTO workers(id,topic,task,provider,prompt,status,account_alias,created,"
                                     "updated) VALUES (?,'1:2',1,'claude','busy','running',?,0,0)", (index, alias))
            if before:
                before(store)
            end = clock[0] + 900
            probes = []

            async def collect(account):
                name = Path(account['config_dir']).name
                probes.append(name)
                clock[0] += 5
                return dict(collect_result(name, clock[0]), checked_at=clock[0])

            async def sleep(seconds):
                clock[0] += seconds
                if clock[0] > end:
                    raise asyncio.CancelledError

            original = account_status.refresh_accounts

            async def refresh(current, *args, aliases=None):
                return await original(current, collect, args[1] if len(args) > 1 else aliases)

            fake = types.SimpleNamespace(time=lambda: clock[0], monotonic=lambda: clock[0])
            with patch.object(account_status, 'time', fake), patch('coordinator.account_primer.time', fake), \
                    patch.object(account_status, 'refresh_accounts', refresh), \
                    patch.object(account_status.asyncio, 'sleep', sleep):
                with self.assertRaises(asyncio.CancelledError):
                    await monitor_accounts(store)
            self.store_after = {key: store.get(key) for key in ('account_status', 'account_reset_prime_state')}
            store.close()
            return probes

    @staticmethod
    def signed_in(names, utilization=1, resets=86400, observed=-60):
        def snapshots(now):
            return {name: {'identity': {'email': name + '@example.com', 'logged_in': True},
                           'observed_at': now + observed,
                           'usage': {'seven_day': {'utilization': utilization, 'resets_at': now + resets}}}
                    for name in names}
        return snapshots

    @staticmethod
    def fresh(name, now):
        return {'identity': {'email': name + '@example.com', 'logged_in': True},
                'usage': {'seven_day': {'utilization': 1, 'resets_at': now + 86400}}, 'observed_at': now}

    async def test_idle_and_full_accounts_are_never_probed_on_a_clock(self):
        def snapshots(now):
            idle = self.signed_in(['idle'])(now)
            full = self.signed_in(['full'], utilization=100)(now)
            return {**idle, **full}
        probes = await self.probes_in_fifteen_minutes(
            {'idle': {'enabled': True}, 'full': {'enabled': True}}, self.fresh, snapshots)
        self.assertEqual(probes, [])

    async def test_an_account_that_running_work_uses_is_probed_every_five_minutes(self):
        probes = await self.probes_in_fifteen_minutes(
            {'work': {'enabled': True}, 'spare': {'enabled': True}}, self.fresh,
            self.signed_in(['work', 'spare']), busy=['work'])
        self.assertIn(probes.count('work'), (3, 4))
        self.assertEqual(probes.count('spare'), 0)

    async def test_an_account_a_coordinator_host_uses_is_probed_and_idle_is_not(self):
        def host(store):
            with store.db:
                store.put('coordinator_host', {'id': 'h', 'account': 'work'})
        probes = await self.probes_in_fifteen_minutes(
            {'work': {'enabled': True}}, self.fresh, self.signed_in(['work']), before=host)
        self.assertIn(probes.count('work'), (3, 4))
        idle = await self.probes_in_fifteen_minutes(
            {'work': {'enabled': True}}, self.fresh, self.signed_in(['work']))
        self.assertEqual(idle, [])

    async def test_a_reset_window_is_probed_once_and_primes_the_idle_account(self):
        from unittest.mock import AsyncMock
        def reset(name, now):
            return {'identity': {'email': name + '@example.com', 'logged_in': True},
                    'usage': {'seven_day': {'utilization': 0}}, 'observed_at': now}
        send = AsyncMock(return_value=True)

        def prime(store):
            with store.db:
                store.put('account_reset_prime', True)
        with patch('coordinator.account_primer.send', send):
            probes = await self.probes_in_fifteen_minutes(
                {'work': {'enabled': True}, 'other': {'enabled': True}}, reset,
                lambda now: {**self.signed_in(['work'], utilization=40, resets=120, observed=-3600)(now),
                             **self.signed_in(['other'])(now)}, before=prime)
        self.assertEqual(probes, ['work', 'work'])
        send.assert_awaited_once()
        self.assertEqual(self.store_after['account_status']['work']['usage']['seven_day']['utilization'], 0)
        self.assertIn('claude:work', self.store_after['account_reset_prime_state'])

    async def test_a_failing_reset_probe_backs_off(self):
        probes = await self.probes_in_fifteen_minutes(
            {'work': {'enabled': True}}, lambda name, now: {'error': 'timeout'},
            self.signed_in(['work'], resets=1, observed=-3600))
        self.assertGreaterEqual(len(probes), 4)
        self.assertLessEqual(len(probes), 6)

    def failed_check(self, names):
        def snapshots(now):
            return {name: dict(snapshot, error='timeout') for name, snapshot in self.signed_in(names)(now).items()}
        return snapshots

    async def test_an_idle_account_whose_check_failed_is_checked_again(self):
        probes = await self.probes_in_fifteen_minutes(
            {'work': {'enabled': True}, 'spare': {'enabled': True}}, self.fresh,
            lambda now: {**self.failed_check(['work'])(now), **self.signed_in(['spare'])(now)})
        self.assertEqual(probes, ['work'])
        self.assertNotIn('error', self.store_after['account_status']['work'])

    async def test_an_idle_account_that_keeps_failing_backs_off(self):
        probes = await self.probes_in_fifteen_minutes(
            {'work': {'enabled': True}}, lambda name, now: {'error': 'timeout'}, self.failed_check(['work']))
        self.assertGreaterEqual(len(probes), 4)
        self.assertLessEqual(len(probes), 6)

    async def test_a_signed_out_idle_account_is_not_checked_again(self):
        def signed_out(now):
            return {'work': {'identity': {'logged_in': False}, 'error': 'login_required', 'observed_at': now - 60}}
        probes = await self.probes_in_fifteen_minutes({'work': {'enabled': True}}, self.fresh, signed_out)
        self.assertEqual(probes, [])

    async def test_a_cached_pre_reset_read_is_checked_again_with_backoff(self):
        start = []

        def snapshots(now):
            start.append(now)
            return self.signed_in(['work'], utilization=55, resets=-5, observed=-600)(now)

        def cached(name, now):
            return {'identity': {'email': name + '@example.com', 'logged_in': True}, 'observed_at': now,
                    'usage': {'seven_day': {'utilization': 55, 'resets_at': start[0] - 5}}}
        probes = await self.probes_in_fifteen_minutes({'work': {'enabled': True}}, cached, snapshots)
        self.assertGreaterEqual(len(probes), 4)
        self.assertLessEqual(len(probes), 6)

    async def test_checks_after_a_reset_stop_once_the_new_window_shows(self):
        start, reads = [], []

        def snapshots(now):
            start.append(now)
            return self.signed_in(['work'], utilization=55, resets=-5, observed=-600)(now)

        def read(name, now):
            reads.append(now)
            if len(reads) < 3:
                return {'identity': {'email': name + '@example.com', 'logged_in': True}, 'observed_at': now,
                        'usage': {'seven_day': {'utilization': 55, 'resets_at': start[0] - 5}}}
            return self.fresh(name, now)
        probes = await self.probes_in_fifteen_minutes({'work': {'enabled': True}}, read, snapshots)
        self.assertEqual(probes, ['work'] * 3)
        self.assertEqual(self.store_after['account_status']['work']['usage']['seven_day']['utilization'], 1)

    async def test_one_failing_probe_keeps_the_other_accounts_snapshots(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'state')
            self.addCleanup(store.close)
            with store.db:
                store.put('accounts', {name: {'config_dir': str(Path(directory) / name), 'enabled': True}
                                       for name in ('a', 'b')})

            async def collect(account):
                name = Path(account['config_dir']).name
                if name == 'a':
                    raise RuntimeError('boom')
                await asyncio.sleep(0.05)
                return self.fresh(name, time.time())
            with self.assertLogs('coordinator.account_status', 'WARNING'):
                self.assertEqual(await refresh_accounts(store, collect), {'a'})
            saved = store.get('account_status')
            self.assertEqual(saved['a']['error'], 'usage_unavailable')
            self.assertEqual(saved['b']['usage']['seven_day']['utilization'], 1)

    async def test_a_pick_does_not_complete_an_owner_refresh_request(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'state')
            self.addCleanup(store.close)
            now = time.time()
            with store.db:
                store.put('accounts', {name: {'config_dir': str(Path(directory) / name), 'enabled': True}
                                       for name in ('a', 'b')})
                store.put('account_status', {name: self.fresh(name, now) for name in ('a', 'b')})
                store.put('claude_pick_refresh', {'alias': 'a', 'id': 1})
                store.put('account_status_refresh_requested', 5)
            calls, ticks = [], []

            async def refresh(current, aliases=None):
                calls.append(aliases)
                return set()

            async def tick(seconds):
                ticks.append(seconds)
                if len(ticks) > 2:
                    raise asyncio.CancelledError
            with patch('coordinator.account_status.refresh_accounts', refresh), \
                    patch('coordinator.account_status.asyncio.sleep', tick):
                with self.assertRaises(asyncio.CancelledError):
                    await monitor_accounts(store)
            self.assertEqual(calls, [['a'], None])
            self.assertEqual(store.get('account_status_refresh_completed'), 5)

    async def test_a_new_account_and_one_awaiting_sign_in_are_probed_once_at_start(self):
        def result(name, now):
            if name == 'spare':
                return {'identity': {'logged_in': False}, 'error': 'login_required'}
            return self.fresh(name, now)
        probes = await self.probes_in_fifteen_minutes(
            {'work': {'enabled': True}, 'spare': {'enabled': False, 'awaiting_login': True}}, result)
        self.assertEqual(sorted(probes), ['spare', 'work'])

    async def test_due_accounts_are_probed_at_the_same_time(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory) / 'state')
            self.addCleanup(store.close)
            names = ['a', 'b', 'c', 'd', 'e']
            with store.db:
                store.put('accounts', {name: {'config_dir': str(Path(directory) / name), 'enabled': True}
                                       for name in names})
            running = []
            peak = []

            async def collect(account):
                running.append(account)
                peak.append(len(running))
                await asyncio.sleep(0.2)
                running.remove(account)
                return self.fresh(Path(account['config_dir']).name, time.time())
            started = time.monotonic()
            self.assertEqual(await refresh_accounts(store, collect), set())
            elapsed = time.monotonic() - started
            self.assertEqual(max(peak), len(names))
            self.assertLess(elapsed, 0.6)
            self.assertEqual(sorted(store.get('account_status')), names)

    async def test_monitor_refreshes_cards_after_each_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            store.put('account_status_refresh_requested', 5)
            calls = []
            notices = []

            async def refresh(current, aliases=None):
                calls.append(aliases)
                return set()

            async def notify():
                notices.append(len(calls))

            async def tick(seconds):
                raise asyncio.CancelledError

            with patch('coordinator.account_status.refresh_accounts', refresh), \
                    patch('coordinator.account_status.asyncio.sleep', tick):
                with self.assertRaises(asyncio.CancelledError):
                    await monitor_accounts(store, notify)
            self.assertEqual(calls, [None])
            self.assertEqual(notices, [1])
            self.assertEqual(store.get('account_status_refresh_completed'), 5)
            store.close()

    def test_only_a_limit_asks_for_a_usage_refresh(self):
        from coordinator.accounts import AccountBroker
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            broker = AccountBroker(store)
            with store.db:
                broker.record_rate_limit('work', {'status': 'allowed', 'rateLimitType': 'seven_day',
                                                  'utilization': .12})
                broker.record_rate_limit('work', None)
            self.assertIsNone(store.get('account_status_refresh_requested'))
            with store.db:
                broker.record_rate_limit('work', {'status': 'rejected', 'resetsAt': time.time() + 60}, True)
            self.assertIsNotNone(store.get('account_status_refresh_requested'))
            store.close()

    async def test_macos_monitor_refreshes_on_start(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            store.put('account_status_refresh_requested', 123)
            calls = []
            async def refresh(current, aliases=None):
                calls.append(current)
            async def tick(seconds):
                raise asyncio.CancelledError
            with patch('sys.platform', 'darwin'), patch('coordinator.account_status.refresh_accounts', refresh), patch('coordinator.account_status.asyncio.sleep', tick):
                with self.assertRaises(asyncio.CancelledError):
                    await monitor_accounts(store)
            self.assertEqual(calls, [store])
            store.close()

    async def test_setup_checks_enabled_accounts_with_approval_time(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            store.put('accounts', {'first': {'config_dir': 'first'},
                                   'disabled': {'config_dir': 'disabled', 'enabled': False},
                                   'second': {'config_dir': 'second'}})
            calls = []
            async def collect(account, timeout, binary='claude'):
                self.assertEqual(binary, 'claude')
                calls.append((account['config_dir'], timeout))
                return {'error': 'login_required'} if account['config_dir'] == 'second' else {}
            with patch('coordinator.account_status.collect_status', collect):
                result = await check_accounts(store)
            self.assertEqual(calls, [('first', 180), ('second', 180)])
            self.assertEqual(result, {'first': 'ready', 'second': 'login_required'})
            store.close()


class NativeLoginTests(unittest.IsolatedAsyncioTestCase):
    async def test_darwin_awaiting_login_needs_only_auth_status(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            profile = root / 'profile'
            profile.mkdir()
            store = Store(root / 'state')
            self.addCleanup(store.close)
            store.put('accounts', {'native': {'config_dir': str(profile), 'enabled': False, 'awaiting_login': True}})
            async def signed_in(account):
                return {'identity': {'logged_in': True, 'email': 'native@example.invalid'}, 'observed_at': time.time()}
            with patch('sys.platform', 'darwin'), patch('subprocess.run', side_effect=AssertionError('No security call')), \
                    patch('asyncio.create_subprocess_exec', side_effect=AssertionError('No security call')):
                self.assertFalse(await refresh_accounts(store, signed_in))
            self.assertTrue(store.get('accounts')['native']['enabled'])
            self.assertNotIn('awaiting_login', store.get('accounts')['native'])
