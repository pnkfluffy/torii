import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from coordinator import account_primer, control_api, mcp
from coordinator.account_primer import COOLDOWN_SECONDS, RETRY_SECONDS, STATE, due
from coordinator.account_status import refresh_accounts
from coordinator.codex_accounts import refresh_codex_accounts
from coordinator.records_documents import DURABLE_SETTINGS
from coordinator.store import Store


WEEK = 7 * 86400


def reading(used, reset, observed=1000, length=WEEK):
    return used, reset, observed, length


class DueTests(unittest.TestCase):
    def test_unstarted_window_rules(self):
        now = 1000
        sliding = now + WEEK - 5
        cases = (
            ('missing reset at zero use', None, reading(0, None), True),
            ('past reset at zero use', None, reading(0, now - 1), True),
            ('some use', reading(0, None), reading(1, None), False),
            ('locked future reset', reading(0, now + 3600), reading(0, now + 3600), False),
            ('full window with no history', None, reading(0, sliding), False),
            ('reset after use', reading(40, now - 10, now - 300), reading(0, sliding), True),
            ('reset after a past reset time', reading(0, now - 10, now - 300), reading(0, sliding), True),
            ('reset time moved with the clock', reading(0, sliding - 300, now - 300), reading(0, sliding), True),
            ('reset time held still', reading(0, sliding - 10, now - 300), reading(0, sliding - 10), False),
            ('reset time moved under 30 seconds', reading(0, sliding - 30, now - 300), reading(0, sliding - 10),
             False),
            ('a locked clock earlier on', reading(0, now + 3600, now - 300), reading(0, sliding), False),
        )
        for name, previous, current, expected in cases:
            with self.subTest(name):
                self.assertIs(due(previous, current, now), expected)

    def test_window_reads_codex_minutes_and_skips_blocked_meters(self):
        self.assertEqual(account_primer.window({'observed_at': 5, 'usage': {'seven_day': {
            'utilization': 0, 'resets_at': 9, 'window_minutes': 300 * 60}}}), (0, 9, 5, 300 * 3600))
        self.assertIsNone(account_primer.window({'usage': {'seven_day': {'utilization': 0, 'blocked': True}}}))
        self.assertIsNone(account_primer.window({}))

    def test_cooldown_and_retry_gate(self):
        now = 100000
        self.assertTrue(account_primer.allowed({}, now))
        self.assertFalse(account_primer.allowed({'retry_at': now + 1}, now))
        self.assertFalse(account_primer.allowed({'last_primed_at': now - COOLDOWN_SECONDS + 1}, now))
        self.assertTrue(account_primer.allowed({'last_primed_at': now - COOLDOWN_SECONDS}, now))
        self.assertTrue(account_primer.allowed({'last_primed_at': now - 60, 'primed_for_reset': now - 1}, now))
        self.assertFalse(account_primer.allowed({'last_primed_at': now - 60, 'primed_for_reset': now + 60}, now))


class PrimerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = Store(self.root / 'state')
        self.log = self.root / 'calls.jsonl'
        self.codex_home = self.root / 'codex-default'
        self.codex_home.mkdir()
        environment = patch.dict(os.environ, {'CODEX_HOME': str(self.codex_home)})
        environment.start()
        self.addCleanup(environment.stop)
        self.binary = self.fake('sys.exit(0)')
        self.reads = []

    async def asyncTearDown(self):
        self.store.close()
        self.temp.cleanup()

    def fake(self, ending):
        path = self.root / ('fake-%d' % len(list(self.root.glob('fake-*'))))
        path.write_text('#!%s\nimport json, os, sys, time\n'
                        'with open(%r, "a") as log:\n'
                        '    log.write(json.dumps({"argv": sys.argv[1:], "cwd": os.getcwd(), '
                        '"files": os.listdir("."), "pid": os.getpid(), "stdin": sys.stdin.read()}) + "\\n")\n'
                        '%s\n' % (sys.executable, str(self.log), ending))
        path.chmod(0o700)
        return str(path)

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

    def claude(self, alias='spare', **account):
        profile = self.root / alias
        profile.mkdir(exist_ok=True)
        with self.store.db:
            self.store.put('accounts', {alias: dict({'config_dir': str(profile), 'enabled': True}, **account)})

    def codex(self, alias='spare', plan='ChatGPT Plus'):
        profile = self.root / ('codex-' + alias)
        profile.mkdir(exist_ok=True)
        with self.store.db:
            self.store.put('codex_accounts', {alias: {'config_dir': str(profile), 'enabled': True}})
        self.plan = plan

    def turn_on(self, enabled=True):
        with self.store.db:
            self.assertTrue(control_api.call(self.store, 'accounts.reset_prime', {'enabled': enabled}).ok)

    def claude_reads(self, *windows):
        queue = list(windows)

        async def collect(account):
            window = queue.pop(0) if len(queue) > 1 else queue[0]
            self.reads.append(window)
            return {'checked_at': time.time(), 'observed_at': time.time(),
                    'identity': {'email': 'spare@example.com', 'logged_in': True, 'type': 'Claude Max'},
                    'usage': {'seven_day': window}}
        return collect

    def codex_reads(self, *windows):
        queue = list(windows)

        async def collect(account):
            window = queue.pop(0) if len(queue) > 1 else queue[0]
            self.reads.append(window)
            return {'checked_at': time.time(), 'observed_at': time.time(), 'usage_allowed': True,
                    'identity': {'email': 'spare@example.com', 'logged_in': True, 'type': self.plan},
                    'usage': {'seven_day': dict(window, window_minutes=window.get('window_minutes', WEEK // 60))}}
        return collect

    def state(self, key):
        return (self.store.get(STATE) or {}).get(key) or {}

    async def test_claude_primes_an_unstarted_week_once_and_rereads_it(self):
        self.claude()
        self.turn_on()
        locked = time.time() + WEEK - 60
        collect = self.claude_reads({'utilization': 0}, {'utilization': 0.1, 'resets_at': locked})
        await refresh_accounts(self.store, collect, binary=self.binary)
        calls = self.calls()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]['argv'], [
            '--safe-mode', '--print', '--model', 'haiku', '--effort', 'low', '--no-session-persistence',
            '--tools', '', '--strict-mcp-config', '--mcp-config', '{"mcpServers":{}}', '--setting-sources', '',
            '--disable-slash-commands', '.'])
        self.assertEqual((calls[0]['files'], calls[0]['stdin']), ([], ''))
        self.assertFalse(Path(calls[0]['cwd']).exists())
        self.assertEqual(len(self.reads), 2)
        self.assertEqual(self.store.get('account_status')['spare']['usage']['seven_day']['resets_at'], locked)
        entry = self.state('claude:spare')
        self.assertEqual((entry['failures'], entry['retry_at'], entry['primed_for_reset']), (0, None, locked))
        await refresh_accounts(self.store, self.claude_reads({'utilization': 0}), binary=self.binary)
        self.assertEqual(len(self.calls()), 1)

    async def test_nothing_runs_while_the_setting_is_off_or_the_account_is_not_free(self):
        self.claude()
        collect = self.claude_reads({'utilization': 0})
        await refresh_accounts(self.store, collect, binary=self.binary)
        self.assertIsNone(self.store.get('account_reset_prime'))
        self.turn_on()
        self.turn_on(False)
        await refresh_accounts(self.store, collect, binary=self.binary)
        self.turn_on()
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id, chat, thread, name, cwd, enabled) "
                                  "VALUES ('1:2', 1, 2, 'Chat', ?, 1)", (self.temp.name,))
            self.store.db.execute("INSERT INTO workers(topic, provider, prompt, status, created, updated, "
                                  "account_alias) VALUES ('1:2', 'claude', 'x', 'running', 0, 0, 'spare')")
        await refresh_accounts(self.store, collect, binary=self.binary)
        with self.store.db:
            self.store.db.execute("UPDATE workers SET status='done'")
            self.store.put('7_host', {'id': 'h', 'account': 'spare', 'provider': 'claude'})
        await refresh_accounts(self.store, collect, binary=self.binary)
        with self.store.db:
            self.store.put('7_host', None)
            self.store.put('account_blocks', {'spare': {'reason': 'account', 'until': time.time() + 3600}})
        await refresh_accounts(self.store, collect, binary=self.binary)
        with self.store.db:
            self.store.put('account_blocks', {})
        await refresh_accounts(self.store, self.claude_reads({'utilization': 0, 'resets_at': time.time() + 3600}),
                               binary=self.binary)
        self.assertEqual(self.calls(), [])
        await refresh_accounts(self.store, collect, binary=self.binary)
        self.assertEqual(len(self.calls()), 1)

    async def test_failure_backs_off_and_reports_once(self):
        self.claude()
        self.turn_on()
        failing = self.fake('sys.exit(3)')
        collect = self.claude_reads({'utilization': 0})
        before = time.time()
        await refresh_accounts(self.store, collect, binary=failing)
        entry = self.state('claude:spare')
        self.assertEqual(entry['failures'], 1)
        self.assertGreaterEqual(entry['retry_at'], before + RETRY_SECONDS)
        await refresh_accounts(self.store, collect, binary=failing)
        self.assertEqual(len(self.calls()), 1)
        with self.store.db:
            self.store.put(STATE, {'claude:spare': dict(entry, retry_at=time.time() - 1)})
        await refresh_accounts(self.store, collect, binary=failing)
        entry = self.state('claude:spare')
        self.assertEqual(entry['failures'], 2)
        self.assertGreaterEqual(entry['retry_at'], time.time() + 2 * RETRY_SECONDS - 5)
        problems = [tuple(row) for row in self.store.db.execute(
            "SELECT area, code FROM problems WHERE code='reset-prime-failed'")]
        self.assertEqual(problems, [('accounts', 'reset-prime-failed')])
        with self.store.db:
            self.store.put(STATE, {'claude:spare': dict(entry, retry_at=time.time() - 1)})
        await refresh_accounts(self.store, collect, binary=self.binary)
        self.assertEqual((self.state('claude:spare')['failures'], self.state('claude:spare')['retry_at']), (0, None))

    async def test_an_unexpected_launch_error_counts_as_a_failure_and_the_pass_goes_on(self):
        self.claude()
        self.turn_on()
        with patch.object(account_primer.AccountBroker, 'profile_environment', side_effect=AttributeError):
            self.assertFalse(await refresh_accounts(self.store, self.claude_reads({'utilization': 0}),
                                                    binary=self.binary))
        self.assertEqual(self.state('claude:spare')['failures'], 1)
        self.assertEqual(self.calls(), [])

    async def test_a_hung_prime_is_stopped_and_counts_as_a_failure(self):
        self.claude()
        self.turn_on()
        hanging = self.fake('time.sleep(60)')
        with patch.object(account_primer, 'PRIME_SECONDS', 0.5):
            await refresh_accounts(self.store, self.claude_reads({'utilization': 0}), binary=hanging)
        self.assertEqual(self.state('claude:spare')['failures'], 1)
        self.assertFalse(Path(self.calls()[0]['cwd']).exists())
        with self.assertRaises(ProcessLookupError):
            os.kill(self.calls()[0]['pid'], 0)

    async def test_codex_primes_a_sliding_reset_time_and_skips_free_and_monthly_plans(self):
        self.codex()
        self.turn_on()
        start = time.time()
        await refresh_codex_accounts(self.store, self.codex_reads({'utilization': 0, 'resets_at': start + WEEK}),
                                     self.binary)
        self.assertEqual(self.calls(), [])
        locked = start + WEEK + 60
        await refresh_codex_accounts(self.store, self.codex_reads(
            {'utilization': 0, 'resets_at': start + WEEK + 40}, {'utilization': 1, 'resets_at': locked}), self.binary)
        calls = self.calls()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]['argv'], [
            'exec', '--ephemeral', '--ignore-user-config', '--ignore-rules', '--skip-git-repo-check',
            '--disable', 'plugins', '--sandbox', 'read-only', '-m', 'gpt-6-luna', '-c', 'model_reasoning_effort=low',
            '-C', calls[0]['cwd'], '.'])
        self.assertEqual(self.state('codex:spare')['primed_for_reset'], locked)
        for plan, minutes in (('ChatGPT Free', WEEK // 60), ('ChatGPT Plus', 30 * 24 * 60)):
            with self.subTest(plan=plan, minutes=minutes):
                with self.store.db:
                    self.store.put(STATE, {})
                self.plan = plan
                await refresh_codex_accounts(self.store, self.codex_reads(
                    {'utilization': 0, 'window_minutes': minutes}), self.binary)
                self.assertEqual(len(self.calls()), 1)

    def test_setting_is_durable_owner_only_and_shown_in_settings(self):
        self.assertIn('account_reset_prime', DURABLE_SETTINGS)
        self.assertNotIn(STATE, DURABLE_SETTINGS)
        self.assertNotIn('accounts_reset_prime', mcp.TOOLS)
        with self.store.db:
            self.assertFalse(control_api.call(self.store, 'settings.get', {}).data['account_reset_prime'])
            result = control_api.call(self.store, 'accounts.reset_prime', {'enabled': 'on'})
            self.assertTrue(result.ok)
            self.assertIn('Reset priming is on', result.text)
            self.assertIs(control_api.call(self.store, 'settings.get', {}).data['account_reset_prime'], True)


if __name__ == '__main__':
    unittest.main()
