import json
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from coordinator import control_api, health, host_os
from coordinator.accounts import AccountBroker
from coordinator.codex_accounts import CodexBroker
from coordinator.health import _codex, _subscription, format_health, system_pressure
from coordinator.store import Store
from coordinator.controls import handle_control


class HealthTestsSupport:
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name))
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'Torii','',1)")
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:3',1,3,'Orbit','',1)")
            self.store.put('accounts', {'work': {'config_dir': self.temp.name, 'enabled': True}})
            self.store.put('account_status', {'work': {'identity': {'email': 'work', 'logged_in': True}, 'usage': {
                'five_hour': {'utilization': 22}, 'seven_day': {'utilization': 81}}}})

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()


class HealthTests(HealthTestsSupport, unittest.TestCase):
    def test_pstack_health_checks_registered_homes(self):
        from coordinator.claude_settings import PSTACK, PSTACK_VERSION

        claude = Path(self.temp.name)
        plugins = claude / 'plugins'
        install = plugins / 'pstack'
        skills = install / 'skills/poteto-mode'
        skills.mkdir(parents=True)
        (skills / 'SKILL.md').touch()
        (plugins / 'installed_plugins.json').write_text(json.dumps({'plugins': {PSTACK: [
            {'scope': 'user', 'version': PSTACK_VERSION, 'installPath': str(install)}]}}))
        codex = claude / 'codex'
        cache = codex / 'plugins/cache/pstack-claude/pstack/0.9.45'
        (cache / 'skills/poteto-mode').mkdir(parents=True)
        (cache / 'skills/poteto-mode/SKILL.md').touch()
        (cache / '.codex-plugin').mkdir()
        (cache / '.codex-plugin/plugin.json').write_text('{"version":"0.9.45"}')
        self.store.put('codex_accounts', {'drifted': {'config_dir': str(codex)}, 'absent': {'config_dir': str(codex / 'absent')}})
        result = control_api.call(self.store, 'health.pstack')
        self.assertTrue(result.ok, result.text)
        self.assertEqual(result.data['version'], PSTACK_VERSION)
        self.assertEqual(result.data['accounts'], [
            {'provider': 'claude', 'alias': 'work', 'versions': [PSTACK_VERSION], 'at_pin': True},
            {'provider': 'codex', 'alias': 'absent', 'versions': [], 'at_pin': False},
            {'provider': 'codex', 'alias': 'drifted', 'versions': ['0.9.45'], 'at_pin': False},
        ])

    def test_live_opencode_parent_label(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.store.put('coordinator:1:3_host', {
            'id': 'host', 'provider': 'opencode', 'account': 'example-host', 'model': 'provider/example-model'})
        with patch('coordinator.host.host_state', return_value='running'), \
                patch('coordinator.health.system_pressure', return_value=[]):
            text = control_api.call(self.store, 'health.show').text
        self.assertIn('**Orbit**: 1 running · parent live (example-model)', text)
        self.assertNotIn('example-host', text)
        self.assertIn('Agents running: 1', text)
        self.store.put('coordinator:1:3_host', {'id': 'host', 'provider': 'opencode', 'account': 'example-host'})
        with patch('coordinator.host.host_state', return_value='running'), \
                patch('coordinator.health.system_pressure', return_value=[]):
            text = control_api.call(self.store, 'health.show').text
        self.assertIn('parent live (OpenCode)', text)
        self.assertNotIn('example-host', text)

    def test_live_parent_model_labels(self):
        cases = (
            ('claude', 'claude-opus-5-5', 'Opus 5.5'),
            ('claude', 'claude-fable-5-2', 'Fable 5.2'),
            ('claude', 'claude-sonnet-4-5-20250929', 'Sonnet 4.5'),
            ('antigravity', 'claude-opus-5-5-low', 'Opus 5.5 low'),
            ('antigravity', 'custom-model-1', 'custom-model-1'),
            ('antigravity', 'custom-model-20250929', 'custom-model-20250929'),
            ('antigravity', 'custom_model-1', 'custom\\_model-1'),
            ('codex', 'gpt-6.2-sol', 'GPT-6.2 Sol'),
            ('codex', 'gpt-6-luna', 'GPT-6 Luna'),
            ('codex', 'gpt-6-astra', 'GPT-6 Astra'),
            ('codex', 'gpt-6.2-astra', 'GPT-6.2 Astra'),
            ('opencode', 'provider/vendor-model', 'vendor-model'),
        )
        for provider, model, expected in cases:
            with self.subTest(provider=provider, model=model):
                self.store.put('coordinator_home_topic', '1:2')
                self.store.put('coordinator_host', {'id': 'host', 'provider': provider, 'model': model})
                with patch('coordinator.host.host_state', return_value='running'), \
                        patch('coordinator.health.system_pressure', return_value=[]):
                    text = control_api.call(self.store, 'health.show').text
                self.assertIn('parent live (%s)' % expected, text)

    def test_a_live_parent_of_an_unknown_provider_is_labelled_like_claude(self):
        for model, expected in ((None, 'Claude'), ('claude-opus-5-5', 'Opus 5.5'), ('custom-model-1', 'custom-model-1')):
            with self.subTest(model=model):
                self.store.put('coordinator_home_topic', '1:2')
                host = {'id': 'host', 'provider': 'other'}
                if model is not None:
                    host['model'] = model
                self.store.put('coordinator_host', host)
                with patch('coordinator.host.host_state', return_value='running'), \
                        patch('coordinator.health.system_pressure', return_value=[]):
                    text = control_api.call(self.store, 'health.show').text
                self.assertIn('parent live (%s)' % expected, text)

    def test_live_parent_model_fallbacks(self):
        for provider, model, expected in (
                ('antigravity', None, 'Antigravity'),
                ('antigravity', 'native-default', 'Antigravity'),
                ('antigravity', '', 'Antigravity'),
                ('claude', None, 'Claude'),
                ('claude', 'native-default', 'Claude'),
                ('claude', '', 'Claude'),
                ('codex', None, 'ChatGPT'),
                ('codex', 'native-default', 'ChatGPT'),
                ('opencode', None, 'OpenCode'),
                ('opencode', 'native-default', 'OpenCode')):
            with self.subTest(provider=provider, model=model):
                self.store.put('coordinator_home_topic', '1:2')
                host = {'id': 'host', 'provider': provider}
                if model is not None:
                    host['model'] = model
                self.store.put('coordinator_host', host)
                with patch('coordinator.host.host_state', return_value='running'), \
                        patch('coordinator.health.system_pressure', return_value=[]):
                    text = control_api.call(self.store, 'health.show').text
                self.assertIn('parent live (%s)' % expected, text)

    def test_parent_provider_and_pause_are_visible_and_counted(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.store.put('coordinator_host', {
            'id': 'host', 'provider': 'codex', 'account': 'gpt', 'model': 'gpt-6.2-sol'})
        self.store.put('codex_account_status', {'gpt': {'identity': {'email': 'gpt@example.test'}}})
        with patch('coordinator.host.host_state', return_value='running'), \
                patch('coordinator.health.system_pressure', return_value=[]):
            text = control_api.call(self.store, 'health.show').text
        self.assertIn('parent live (GPT-6.2 Sol)', text)
        self.assertNotIn('gpt@example.test', text)
        self.assertNotIn('gpt)', text)
        self.assertIn('Agents running: 1', text)
        self.store.put('coordinator_account_retry_at', time.time() + 3600)
        with patch('coordinator.host.host_state', return_value='exited'), \
                patch('coordinator.health.system_pressure', return_value=[]):
            text = control_api.call(self.store, 'health.show').text
        self.assertIn('parent paused until', text)

    def test_formatter_groups_running_and_ignores_finished_workers(self):
        topics = [{'id': '1:2', 'name': 'Torii', 'enabled': 1}, {'id': '1:3', 'name': 'Orbit', 'enabled': 1}]
        workers = [{'topic': '1:2', 'status': 'running', 'number': 4, 'title': 'Build /health'},
                   {'topic': '1:2', 'status': 'done', 'number': 3, 'title': 'Waiting'},
                   {'topic': '1:3', 'status': 'running', 'number': 8, 'title': 'Check *UI*'},
                   {'topic': '1:3', 'status': 'done', 'number': 7, 'title': 'Done'}]
        text = format_health(topics, workers, ['CPU: 1.0 load / 8 cores'], '**Subscriptions left** (week · Fable, resets in)')
        self.assertIn('**Agents running: 2**', text)
        self.assertIn('**Torii**: 1 running\n- Job 4: Build /health', text)
        self.assertIn('**Orbit**: 1 running\n- Job 8: Check \\*UI\\*', text)
        self.assertNotIn('Waiting', text)
        self.assertNotIn('Done', text)

    def test_live_parent_counts_as_running_agent(self):
        topics = [{'id': '1:2', 'name': 'Torii', 'enabled': 1}, {'id': '1:3', 'name': 'Orbit', 'enabled': 1}]
        workers = [{'topic': '1:2', 'status': 'running', 'number': 4, 'title': 'Build'},
                   {'topic': '1:3', 'status': 'running', 'number': 8, 'title': 'Check'}]
        text = format_health(topics, workers, [], '', {'1:2': 'live', '1:3': 'wound down'})
        self.assertIn('**Agents running: 3**', text)
        self.assertIn('**Torii**: 2 running · parent live\n- Job 4: Build', text)
        self.assertIn('**Orbit**: 1 running · parent wound down\n- Job 8: Check', text)
        self.assertNotIn('Parent:', text)

    def test_formatter_sorts_by_count_then_activity_and_name(self):
        topics = [{'id': name, 'name': name, 'enabled': 1}
                  for name in ('Zed', 'Beta', 'Alpha', 'Recent', 'Busy')]
        workers = [{'topic': name, 'status': 'running', 'number': 1, 'title': name}
                   for name in ('Recent', 'Busy')]
        text = format_health(topics, workers, [], '', {'Busy': 'live'},
                             activity={'Recent': 100, 'Busy': 1, 'Zed': 50})
        names = [text.index('**' + name + '**:') for name in ('Busy', 'Recent', 'Zed', 'Alpha', 'Beta')]
        self.assertEqual(names, sorted(names))
        self.assertIn('**Agents running: 3**', text)

    def test_health_activity_uses_all_workers_and_message_creation_time(self):
        with self.store.db:
            self.store.db.execute("INSERT INTO workers(topic,provider,prompt,status,created,updated) "
                                  "VALUES ('1:2','claude','p','done',1,30)")
            self.store.db.execute("INSERT INTO workers(topic,provider,prompt,status,created,updated) "
                                  "VALUES ('1:3','claude','p','done',1,20)")
            self.store.db.execute("INSERT INTO messages(topic,kind,text,created,updated) "
                                  "VALUES ('1:3','owner','test',40,40)")
        with patch('coordinator.health.system_pressure', return_value=[]):
            text = control_api.call(self.store, 'health.show').text
        self.assertLess(text.index('**Orbit**:'), text.index('**Torii**:'))
        with self.store.db:
            self.store.db.execute("UPDATE messages SET created=10,updated=100 WHERE topic='1:3'")
        with patch('coordinator.health.system_pressure', return_value=[]):
            text = control_api.call(self.store, 'health.show').text
        self.assertLess(text.index('**Torii**:'), text.index('**Orbit**:'))

    def test_system_pressure_parses_bounded_mac_commands(self):
        outputs = {
            ('sysctl', '-n', 'hw.ncpu'): '8\n',
            ('sysctl', '-n', 'hw.memsize'): '17179869184\n',
            ('vm_stat',): 'Mach Virtual Memory Statistics: (page size of 4096 bytes)\nPages free: 1048576.\nPages inactive: 1048576.\nPages speculative: 0.\n',
            ('memory_pressure', '-Q'): 'System-wide memory free percentage: 36%\n',
            ('sysctl', '-n', 'vm.swapusage'): 'total = 1024.00M  used = 256.00M  free = 768.00M\n',
            ('df', '-kP', '/'): 'Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/disk 104857600 52428800 52428800 50% /\n',
            ('df', '-kP', self.temp.name): 'Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/disk 104857600 52428800 52428800 50% /\n',
        }

        def run(args, capture_output, text, timeout, check):
            self.assertEqual(timeout, 1)
            return type('Completed', (), {'stdout': outputs[tuple(args)]})()

        with patch('coordinator.host_os.SYSTEM', 'darwin'), patch('coordinator.host_os.subprocess.run', side_effect=run), patch('coordinator.host_os.os.getloadavg', return_value=(2.5, 1, 1)):
            lines = system_pressure(self.temp.name)
        self.assertEqual(lines, ['CPU: 2.5 load / 8 cores',
                                 'RAM: 8.0G used / 16.0G, 36% pressure free, swap 0.2G',
                                 'Disk /: 50.0G free / 100.0G', 'Disk state: 50.0G free / 100.0G'])

    def test_health_command_reads_workers_and_cached_remaining_usage(self):
        task = self.store.task_create('1:2', 'Report status')
        with self.store.db:
            self.store.db.execute("INSERT INTO workers(task,topic,provider,prompt,status,created,updated) VALUES (?,'1:2','claude','p','running',1,1)", (task['id'],))
            with patch('coordinator.health.system_pressure', return_value=['CPU: test']):
                self.assertTrue(handle_control(self.store, '1:2', 42, '/health'))
        row = self.store.db.execute('SELECT text,kind,reply_to FROM outbox ORDER BY id DESC LIMIT 1').fetchone()
        self.assertEqual((row['kind'], row['reply_to']), ('status', 42))
        self.assertIn('**Agents running: 1**\n**Torii**: 1 running · parent wound down\n- Job 1: Report status', row['text'])
        self.assertIn('**Subscriptions left** (week · Fable, resets in)\n🟡 work: 19% · ?, stale since unknown', row['text'])
        self.assertNotRegex(row['text'], r'/[A-Za-z]')
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM workers').fetchone()[0], 1)

    def test_health_leads_with_cached_update_only_for_the_checked_head(self):
        from coordinator import updates
        head = updates.git(updates.ROOT, 'rev-parse', 'HEAD')
        cases = ((dict(available=True, head=head, target='f' * 40, tag='v3.1.0'),
                  '**Torii update available:** v3.1.0 — run /update\n\n**Agents running'),
                 (dict(available=True, head=head, target='f' * 40, tag=None),
                  '**Torii update available** — run /update\n\n**Agents running'),
                 (dict(available=True, head='e' * 40, target='f' * 40, tag='v3.1.0'), '**Agents running'),
                 (dict(available=True, head=head, target=head, tag='v3.1.0'), '**Agents running'),
                 (dict(available=False, head=head, target='f' * 40, tag=None), '**Agents running'),
                 (None, '**Agents running'))
        for check, start in cases:
            with self.subTest(check=check), patch('coordinator.health.system_pressure', return_value=[]):
                with self.store.db:
                    self.store.put(updates.CHECK, check)
                self.assertTrue(control_api.call(self.store, 'health.show').text.startswith(start))

    def test_health_hides_closed_idle_chat_and_keeps_enabled_idle_chat(self):
        with self.store.db:
            self.store.db.execute("UPDATE topics SET enabled=0 WHERE id='1:3'")
        with patch('coordinator.health.system_pressure', return_value=[]):
            text = control_api.call(self.store, 'health.show').text
        self.assertIn('**Agents running: 0**\n**Torii**: 0 running · parent wound down', text)
        self.assertNotIn('**Orbit**', text)

    def test_health_keeps_closed_chat_with_running_worker(self):
        task = self.store.task_create('1:3', 'Finish closed chat job')
        with self.store.db:
            self.store.db.execute("UPDATE topics SET enabled=0 WHERE id='1:3'")
            self.store.db.execute("INSERT INTO workers(task,topic,provider,prompt,status,created,updated) "
                                  "VALUES (?,'1:3','claude','p','running',1,1)", (task['id'],))
        with patch('coordinator.health.system_pressure', return_value=[]):
            text = control_api.call(self.store, 'health.show').text
        self.assertIn('**Agents running: 1**', text)
        self.assertIn('**Orbit**: 1 running · parent wound down\n- Job 1: Finish closed chat job', text)

    def test_health_keeps_closed_chat_with_live_parent(self):
        with self.store.db:
            self.store.db.execute("UPDATE topics SET enabled=0 WHERE id='1:3'")
            self.store.put('coordinator:1:3_host', {'id': 'closed-parent'})
        with patch('coordinator.health.system_pressure', return_value=[]), \
                patch('coordinator.host.host_state', return_value='running'):
            text = control_api.call(self.store, 'health.show').text
        self.assertIn('**Agents running: 1**', text)
        self.assertIn('**Orbit**: 1 running · parent live (Claude)', text)

    def test_subscription_line_shows_readable_times_and_disabled_accounts(self):
        now = time.time()
        accounts = {}
        status = {}
        for alias, enabled, observed in (('old', True, now - 3600), ('reset', True, None),
                                         ('full', True, now), ('off', False, now)):
            home = Path(self.temp.name) / alias
            home.mkdir()
            accounts[alias] = {'config_dir': str(home), 'enabled': enabled}
            status[alias] = {'identity': {'email': alias + '@example.com', 'logged_in': True},
                             'observed_at': observed, 'usage': {'five_hour': {'utilization': 1}}}
        with self.store.db:
            self.store.put('accounts', accounts)
            self.store.put('account_status', status)
            self.store.put('account_blocks', {'full': {'until': now + 7200, 'reason': 'quota'}})
        text = _subscription(self.store)
        self.assertNotRegex(text, r'\d{9,}', text)
        self.assertNotIn('None', text)
        lines = text.split('\n')
        self.assertEqual(lines[0], '**Subscriptions left** (week · Fable, resets in)')
        self.assertEqual(len(lines), 5, text)
        self.assertRegex(text, r'\n🟡 old@example\.com: \? · \?, stale since 20\d\d-[^\n]*UTC\n', text)
        self.assertIn('\n🟡 reset@example.com: ? · ?, stale since unknown', text)
        self.assertRegex(text, r'\n🔴 full@example\.com: \? · \?, back in 1h 59m\n', text)
        self.assertIn('\n⚫ off@example.com: off', text)
        self.assertNotRegex(text, r'/[A-Za-z]')

    def test_subscription_stays_green_when_only_fable_is_full(self):
        now = time.time()
        home = Path(self.temp.name) / 'fable'
        home.mkdir()
        with self.store.db:
            self.store.put('accounts', {'fable': {'config_dir': str(home), 'enabled': True}})
            self.store.put('account_status', {'fable': {
                'identity': {'email': 'fable@example.com', 'logged_in': True}, 'observed_at': now,
                'usage': {'seven_day': {'utilization': 59, 'resets_at': now + 7200},
                          'seven_day_fable': {'utilization': 100, 'resets_at': now + 7200}}}})
        text = _subscription(self.store)
        self.assertIn('🟢 fable@example.com: 41% (1h 59m) · 0%', text.splitlines())

    def test_subscription_lists_the_opus_account_first_when_others_are_only_fable_full(self):
        now = time.time()
        accounts, status = {}, {}
        for alias, week, fable in (('a-full', 99, 50), ('b-open', 59, 100)):
            home = Path(self.temp.name) / alias
            home.mkdir()
            accounts[alias] = {'config_dir': str(home), 'enabled': True}
            status[alias] = {'identity': {'email': alias + '@example.com', 'logged_in': True}, 'observed_at': now,
                             'usage': {'seven_day': {'utilization': week, 'resets_at': now + 7200},
                                       'seven_day_fable': {'utilization': fable, 'resets_at': now + 7200}}}
        with self.store.db:
            self.store.put('accounts', accounts)
            self.store.put('account_status', status)
        lines = _subscription(self.store).split('\n')
        self.assertTrue(lines[1].startswith('🟢 b-open@example.com:'), lines)

    def test_subscription_uses_routing_order_then_limited_resets_then_inactive(self):
        now = time.time()
        accounts, status = {}, {}
        rows = (('a-later', 10, 6 * 86400), ('b-none', 10, None), ('c-full', 100, 86400),
                ('d-soon', 10, 2 * 86400), ('e-off', 100, 3600), ('f-none', 10, None),
                ('g-full', 100, 7200), ('h-full-unknown', 100, None), ('i-signed-out', 100, 1800))
        for alias, week, reset in rows:
            accounts[alias] = {'config_dir': self.temp.name, 'enabled': alias != 'e-off'}
            status[alias] = {'identity': {'email': alias + '@example.com', 'logged_in': alias != 'i-signed-out'},
                             'observed_at': None if alias == 'b-none' else now,
                             'usage': {'seven_day': {'utilization': week,
                                       **({'resets_at': now + reset} if reset else {})}}}
        with self.store.db:
            self.store.put('accounts', accounts)
            self.store.put('account_status', status)
        router = AccountBroker(self.store)
        expected = ['d-soon', 'a-later', 'b-none', 'f-none', 'g-full', 'c-full',
                    'h-full-unknown', 'e-off', 'i-signed-out']
        for pick in (None, {'fable': 'd-soon', 'other': 'a-later'}, 'g-full'):
            with self.subTest(pick=pick), patch('coordinator.health.time.time', return_value=now):
                self.store.put('claude_account_pick', pick)
                lines = _subscription(self.store).split('\n')[1:]
                names = [line.split(' ')[1].split('@')[0] for line in lines]
                ordered = (['a-later', 'd-soon'] + expected[2:]) if isinstance(pick, dict) else expected
                self.assertEqual(names, ordered, lines)
                self.assertEqual(router.select(model='opus'), ordered[0])
                self.assertEqual(router.selection_order(model='opus'), ordered[:4])
                self.assertEqual(router.select(attempted=ordered[:1], model='opus'), ordered[1])
                self.assertTrue(lines[ordered.index('b-none')].startswith('🟡 '))
                self.assertTrue(all(line.startswith('🔴 ') for line in lines[4:7]))
                self.assertTrue(lines[7].startswith('⚫ '))
                self.assertTrue(lines[8].startswith('⚪ '))

    def test_codex_uses_selected_then_routing_order_then_limited_resets_then_inactive(self):
        now = time.time()
        accounts, status = {}, {}
        rows = (('a-later', 10, 6 * 86400), ('b-none', 10, None), ('c-full', 100, 86400),
                ('d-soon', 10, 2 * 86400), ('e-off', 100, 3600), ('f-none', 10, None),
                ('g-full', 100, 7200), ('h-full-unknown', 100, None), ('i-signed-out', 100, 1800))
        for alias, week, reset in rows:
            accounts[alias] = {'config_dir': self.temp.name, 'enabled': alias != 'e-off'}
            status[alias] = {'identity': {'email': alias + '@example.com', 'logged_in': alias != 'i-signed-out'},
                             'observed_at': None if alias == 'b-none' else now,
                             'usage': {'seven_day': {'utilization': week,
                                       **({'resets_at': now + reset} if reset else {})}}}
        with self.store.db:
            self.store.put('codex_accounts', accounts)
            self.store.put('codex_account_status', status)
            self.store.put('codex_active_account', 'a-later')
        broker = CodexBroker(self.store)
        for automatic in (False, True):
            with self.subTest(automatic=automatic), patch('coordinator.health.time.time', return_value=now):
                self.store.put('codex_auto_switch', automatic)
                lines = _codex(self.store).split('\n')[1:]
                names = [line.split(' ')[1].split('@')[0] for line in lines]
                expected = (['d-soon', 'a-later'] if automatic else ['a-later', 'd-soon']) + [
                    'b-none', 'f-none', 'g-full', 'c-full', 'h-full-unknown', 'e-off', 'i-signed-out']
                self.assertEqual(names, expected, lines)
                self.assertEqual(broker.select(), expected[0])
                self.assertIn(' · active', lines[0])
                self.assertEqual(broker.selection_order(), ['d-soon', 'a-later', 'b-none', 'f-none'])
                self.assertEqual(broker.select(attempted=expected[:1]), 'a-later' if automatic else None)
                self.assertTrue(lines[2].startswith('🟡 '))
                self.assertTrue(all(line.startswith('🔴 ') for line in lines[4:7]))
                self.assertTrue(lines[7].startswith('⚫ '))
                self.assertTrue(lines[8].startswith('⚪ '))

    def test_subscription_and_claude_card_ignore_old_five_hour_usage(self):
        from coordinator.controls import _account_card
        now = time.time()
        with self.store.db:
            self.store.put('account_status', {'work': {'identity': {'email': 'work', 'logged_in': True},
                'observed_at': now, 'usage': {'five_hour': {'utilization': 100},
                'seven_day': {'utilization': 51, 'resets_at': now + 3600},
                'seven_day_fable': {'utilization': 7}}}})
        with patch('coordinator.health._until', return_value='1h 0m'):
            subscription = _subscription(self.store)
        card = _account_card(self.store, 'work')
        self.assertIn('🟢 work: 49% (1h 0m) · 93%', subscription)
        self.assertNotIn(', ,', subscription)
        for text in (subscription, card):
            self.assertNotIn('5h', text)
            self.assertNotIn('5-hour', text)
        self.assertIn('Weekly (all models):', card)
        self.assertIn('Fable weekly:', card)

    def test_subscription_weekly_reset_is_shown_only_for_available_accounts(self):
        now = time.time()
        usage = {'five_hour': {'utilization': 22}, 'seven_day': {'utilization': 81,
                                                                  'resets_at': now + 25 * 3600}}
        with self.store.db:
            self.store.put('account_status', {'work': {'identity': {'email': 'work', 'logged_in': True},
                                                       'usage': usage}})
        with patch('coordinator.health.time.time', return_value=now), patch(
                'coordinator.health._until', return_value='1d 1h'):
            text = _subscription(self.store)
        self.assertIn('🟡 work: 19% (1d 1h) · ?, stale since unknown', text)

        for reset in (None, now - 1):
            usage['seven_day'].pop('resets_at', None)
            if reset is not None:
                usage['seven_day']['resets_at'] = reset
            with self.store.db:
                self.store.put('account_status', {'work': {'identity': {'email': 'work', 'logged_in': True},
                                                           'usage': usage}})
            with patch('coordinator.health.time.time', return_value=now):
                self.assertIn('🟡 work: 19% · ?, stale since unknown', _subscription(self.store))

        with self.store.db:
            self.store.put('account_blocks', {'work': {'until': now + 7200, 'reason': 'quota'}})
        with patch('coordinator.health.time.time', return_value=now):
            self.assertIn('🔴 work: 19% · ?, back in 2h 0m', _subscription(self.store))
            self.assertNotIn('19% (', _subscription(self.store))

    def test_codex_block_shows_cached_weekly_left_active_account_and_banked_resets(self):
        self.assertIsNone(_codex(self.store))
        now = time.time()
        accounts = {}
        status = {}
        for alias, enabled, signed, observed, used, banked, reset in (
                ('orbit', True, True, now, 74, 3, 41 * 3600 + 30), ('full', True, True, now, 100, 2, 5 * 3600 + 30),
                ('old', True, True, now - 3600, 40, 0, 20 * 3600 + 30), ('off', False, True, now, 10, 1, 3600),
                ('new', True, False, None, None, None, 3600)):
            home = Path(self.temp.name) / ('codex-' + alias)
            home.mkdir()
            accounts[alias] = {'config_dir': str(home), 'enabled': enabled}
            status[alias] = {'identity': {'email': alias + '@example.com', 'logged_in': signed}, 'observed_at': observed,
                             'resets_available': banked, 'credits': {'has_credits': False, 'balance': '0'},
                             'usage': {'seven_day': {'utilization': used, 'resets_at': now + reset}}
                             if used is not None else {}}
        with self.store.db:
            self.store.put('codex_accounts', accounts)
            self.store.put('codex_account_status', status)
            self.store.put('codex_active_account', 'orbit')
        with patch('coordinator.health.time.time', return_value=now):
            text = _codex(self.store)
        self.assertEqual(text.split('\n'), [
            '**ChatGPT left** (resets in)',
            '🟢 orbit@example.com: 26% (1d 17h) · active · 3 resets banked · 0 credits',
            text.split('\n')[2],
            '🔴 full@example.com: 0%, back in 5h 0m · 2 resets banked · 0 credits',
            '⚫ off@example.com: off',
            '⚪ new@example.com: signed out'])
        self.assertRegex(text, r'\n🟡 old@example\.com: 60% \(20h 0m\), stale since 20\d\d-[^\n]*UTC · 0 credits\n')
        with patch('coordinator.health.system_pressure', return_value=['CPU: test']):
            shown = control_api.call(self.store, 'health.show').text
        self.assertIn('**ChatGPT left** (resets in)\n🟢 orbit@example.com: 26%', shown)
        self.assertIn('\n🟢 orbit@example.com: 26% (1d 17h) · active', shown)

    def test_health_keeps_original_host_owner_after_home_changes_and_clears(self):
        with self.store.db:
            self.store.db.execute('UPDATE topics SET cwd=?,enabled=1', (self.temp.name,))
            self.store.put('coordinator_home_topic', '1:2')
            self.store.put('coordinator_host', {'id': 'original'})
            self.store.put('coordinator:1:3_host', {'id': 'other'})
        for params in ({'topic': '1:3'}, {'topic': '1:3', 'clear': True}):
            with self.store.db:
                self.assertTrue(control_api.call(self.store, 'topic.home', params).ok)
            with patch('coordinator.health.system_pressure', return_value=[]), patch(
                    'coordinator.host.host_state', side_effect=lambda path: 'running' if path.name == 'original' else 'dead'):
                text = control_api.call(self.store, 'health.show').text
            self.assertIn('**Agents running: 1**\n**Torii**: 1 running · parent live', text)
            self.assertIn('**Orbit**: 0 running · parent wound down', text)

    def test_health_shows_live_and_wound_down_parents_by_topic(self):
        with self.store.db:
            self.store.put('coordinator_home_topic', '1:2')
            self.store.put('coordinator_host', {'id': 'coordinator-test'})
            self.store.put('coordinator:1:3_session', 'saved')
        with patch('coordinator.health.system_pressure', return_value=[]), patch(
                'coordinator.host.host_state', return_value='running'):
            self.assertTrue(handle_control(self.store, '1:2', 42, '/health'))
        row = self.store.db.execute('SELECT text FROM outbox ORDER BY id DESC LIMIT 1').fetchone()
        self.assertIn('**Agents running: 1**\n**Torii**: 1 running · parent live', row['text'])
        self.assertIn('**Orbit**: 0 running · parent wound down', row['text'])

    def test_health_shows_live_antigravity_parent_without_account_alias(self):
        self.store.put('coordinator_home_topic', '1:2')
        self.store.put('coordinator_host', {
            'id': 'host', 'provider': 'antigravity', 'account': 'antigravity-work'})
        with patch('coordinator.health.system_pressure', return_value=[]), patch(
                'coordinator.host.host_state', return_value='running'):
            self.assertTrue(handle_control(self.store, '1:2', 42, '/health'))
        text = self.store.db.execute('SELECT text FROM outbox ORDER BY id DESC LIMIT 1').fetchone()['text']
        self.assertIn('**Torii**: 1 running · parent live (Antigravity)', text.splitlines())
        self.assertNotIn('antigravity-work', text)
        self.assertIn('**Agents running: 1**', text.splitlines())


class PressureReaderTests(unittest.TestCase):
    def test_numeric_mac_reader(self):
        outputs = {
            ('sysctl', '-n', 'hw.ncpu'): '8\n',
            ('sysctl', '-n', 'hw.memsize'): '17179869184\n',
            ('vm_stat',): 'Mach Virtual Memory Statistics: (page size of 4096 bytes)\n'
                          'Pages free: 1048576.\nPages inactive: 1048576.\nPages speculative: 0.\n',
            ('memory_pressure', '-Q'): 'System-wide memory free percentage: 36%\n',
            ('sysctl', '-n', 'vm.swapusage'): 'total = 1024.00M  used = 256.00M  free = 768.00M\n'}
        with patch('coordinator.host_os.SYSTEM', 'darwin'), \
                patch.object(host_os, '_probe_output', side_effect=lambda *args: outputs[args]), \
                patch.object(host_os.os, 'getloadavg', return_value=(2.5, 1, 1)):
            result = host_os.read_pressure()
        self.assertEqual(result, {'load1': 2.5, 'cores': 8, 'memory_used': 8589934592,
                                  'memory_total': 17179869184, 'swap_used': 268435456, 'pressure': 36.0})

    def test_numeric_linux_reader(self):
        files = {'meminfo': 'MemTotal: 16777216 kB\nMemAvailable: 8388608 kB\n'
                            'SwapTotal: 1048576 kB\nSwapFree: 786432 kB\n',
                 'pressure/memory': 'some avg10=0.25 avg60=0.10 avg300=0.00 total=123\n'}
        with patch('coordinator.host_os.SYSTEM', 'linux'), \
                patch('coordinator.host_os.proc_text', side_effect=lambda name: files.get(name, '')), \
                patch.object(host_os.os, 'getloadavg', return_value=(2.5, 1, 1)), \
                patch.object(host_os.os, 'cpu_count', return_value=8):
            result = host_os.read_pressure()
        self.assertEqual(result, {'load1': 2.5, 'cores': 8, 'memory_used': 8589934592,
                                  'memory_total': 17179869184, 'swap_used': 268435456, 'pressure': 0.25})

    def test_garbage_and_unreadable_values_are_null(self):
        for system in ('darwin', 'linux'):
            with self.subTest(system=system), patch('coordinator.host_os.SYSTEM', system), \
                    patch.object(host_os, '_probe_output', return_value='garbage'), \
                    patch('coordinator.host_os.proc_text', return_value='some avg10=1.2.3\n'), \
                    patch.object(host_os.os, 'getloadavg', side_effect=OSError), \
                    patch.object(host_os.os, 'cpu_count', return_value=None):
                self.assertEqual(host_os.read_pressure(), {'load1': None, 'cores': None, 'memory_used': None,
                                                         'memory_total': None, 'swap_used': None, 'pressure': None})

    def test_partial_mac_pressure_survives_unreadable_memory(self):
        outputs = {('sysctl', '-n', 'hw.ncpu'): '4', ('memory_pressure', '-Q'):
                   'System-wide memory free percentage: 25%', ('sysctl', '-n', 'vm.swapusage'): 'used = 1.5G'}
        with patch('coordinator.host_os.SYSTEM', 'darwin'), \
                patch.object(host_os, '_probe_output', side_effect=lambda *args: outputs.get(args, 'garbage')), \
                patch.object(host_os.os, 'getloadavg', return_value=(0.5, 1, 1)):
            self.assertEqual(host_os.read_pressure(), {'load1': 0.5, 'cores': 4, 'memory_used': None,
                                                     'memory_total': None, 'swap_used': 1610612736, 'pressure': 25.0})

    def test_host_commands_keep_one_second_timeouts(self):
        with patch('coordinator.host_os.SYSTEM', 'darwin'), \
                patch.object(host_os.subprocess, 'run', side_effect=subprocess.TimeoutExpired('probe', 1)) as run, \
                patch.object(host_os.os, 'getloadavg', side_effect=OSError):
            self.assertEqual(host_os.read_pressure(), {'load1': None, 'cores': None, 'memory_used': None,
                                                     'memory_total': None, 'swap_used': None, 'pressure': None})
        self.assertTrue(run.call_args_list)
        self.assertTrue(all(call.kwargs['timeout'] == 1 for call in run.call_args_list))

    def test_linux_zero_pressure_health_output_is_unchanged(self):
        files = {'meminfo': 'MemTotal: 1048576 kB\nMemAvailable: 524288 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n',
                 'pressure/memory': 'some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n'}
        with patch('coordinator.host_os.SYSTEM', 'linux'), \
                patch('coordinator.host_os.proc_text', side_effect=lambda name: files.get(name, '')), \
                patch.object(host_os.os, 'getloadavg', return_value=(0, 0, 0)), \
                patch.object(host_os.os, 'cpu_count', return_value=4), patch.object(health, '_disk', return_value=None):
            self.assertEqual(health.system_pressure('/tmp/state'),
                             ['CPU: 0.0 load / 4 cores', 'RAM: 0.5G used / 1.0G, 0.00% pressure stall, swap 0.0G'])

    def test_unreadable_command_encoding_returns_null_pressure(self):
        with patch('coordinator.host_os.SYSTEM', 'darwin'), \
                patch.object(host_os.subprocess, 'run', side_effect=UnicodeDecodeError('utf-8', b'\xff', 0, 1, 'invalid')), \
                patch.object(host_os.os, 'getloadavg', side_effect=OSError):
            self.assertEqual(host_os.read_pressure(), {'load1': None, 'cores': None, 'memory_used': None,
                                                     'memory_total': None, 'swap_used': None, 'pressure': None})
