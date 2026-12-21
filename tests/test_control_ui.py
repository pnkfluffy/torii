import json
import time
import unittest
from unittest.mock import patch

from coordinator import control_api, routing
from coordinator.formatting import markdown_to_html
from coordinator.health import _plain
from coordinator.store import Store
from tests.test_onboarding import OnboardingFixture
from tests.test_service import ServiceTestsSupport, owner_update
from tests.test_store import update


TOPIC = '-10042:4'


class ControlUITests(OnboardingFixture):
    def test_accounts_buttons_only_add_or_remove_and_picks_show_as_words(self):
        self.account('personal', 'personal@example.com')
        self.account('work', 'work@example.com')
        self.account('team', 'team@example.com', enabled=False)
        self.account('signed-out', 'signed-out@example.com', signed_in=False)
        self.codex('chatgpt-work', 'work@example.com', resets_available=2)
        self.send(2, '/accounts')
        self.assertEqual(self.labels(), ['Remove personal (Claude)', 'Turn on team (Claude)', 'Remove work (Claude)',
                                         'Sign in signed-out (Claude)', 'Remove work (ChatGPT)',
                                         'Add Claude', 'Add ChatGPT', 'Turn reset priming on', 'Models ›'])
        self.assertEqual(self.action('Remove work (ChatGPT)'), {'view': 'remove:chatgpt-work'})
        self.assertEqual(self.action('Turn reset priming on'),
                         {'op': 'accounts.reset_prime', 'params': {'enabled': True}, 'page': 'accounts:0'})
        self.click(3, 'Turn reset priming on')
        self.assertIs(self.store.get('account_reset_prime'), True)
        self.assertIn('Turn reset priming off', self.labels())
        self.click(4, 'Turn reset priming off')
        self.assertIs(self.store.get('account_reset_prime'), False)
        self.assertIn('Turn reset priming on', self.labels())
        with self.store.db:
            self.assertTrue(control_api.call(self.store, 'account.use', {'alias': 'work', 'models': 'fable'}).ok)
            self.assertTrue(control_api.call(self.store, 'accounts.codex_auto', {'enabled': False}).ok)
        self.show('accounts:0')
        self.assertIn('Fable: work@example.com · Other models: automatic\n', self.latest()['text'])
        self.assertIn('ChatGPT** · auto-switch off', self.latest()['text'])
        self.assertIn('2 resets', self.latest()['text'])
        self.assertNotIn('Automatic', self.labels())
        self.assertFalse(any(label.startswith(('Use ', 'Fable', 'Others', 'Reset ', 'Turn on ChatGPT', 'Turn off'))
                             for label in self.labels()))
        with self.store.db:
            self.assertTrue(control_api.call(self.store, 'accounts.claude_auto', {}).ok)
        self.show('accounts:0')
        self.assertIn('(week · Fable, resets in)\nAutomatic\n', self.latest()['text'])

    def test_short_names_tell_shared_email_names_apart(self):
        from coordinator.control_ui import _short_names
        self.assertEqual(_short_names({'a': 'sam@alpha.example', 'b': 'sam@beta.test',
                                       'c': 'samuel@mail.example', 'd': 'robin@alpha.example', 'e': 'plain-alias'}),
                         {'a': 'sam · alpha', 'b': 'sam · beta', 'c': 'samuel', 'd': 'robin', 'e': 'plain-alias'})
        self.assertEqual(_short_names({'a': 'me@mail.example', 'b': 'me@mail.test', 'c': 'me@mail.test'}),
                         {'a': 'me · mail.example', 'b': 'me · mail.test (b)', 'c': 'me · mail.test (c)'})

    def test_remove_asks_first_and_removes_a_signed_in_account(self):
        self.account('personal', 'personal@example.com')
        self.account('work', 'work@example.com')
        with self.store.db:
            self.assertTrue(control_api.call(self.store, 'account.use', {'alias': 'work'}).ok)
        self.send(2, '/accounts')
        self.click(3, 'Remove work (Claude)')
        self.assertEqual(self.latest()['text'], 'Remove work@example.com from Torii? New work moves to your other '
                                                "accounts. Its folder stays on this Mac and Torii won't re-add it on "
                                                'its own.')
        self.assertEqual(self.labels(), ['Remove', 'Back'])
        self.click(4, 'Remove')
        self.assertTrue(self.latest()['text'].startswith('Removed work@example.com.\n\n**Accounts**'))
        self.assertNotIn('work', self.store.get('accounts'))
        self.assertIsNone(self.store.get('claude_account_pick'))
        self.assertTrue((self.root / 'work').is_dir())
        removed = self.deliver()
        self.assertEqual(self.labels(removed)[0], '✓ Remove')
        import asyncio
        from coordinator import control_ui
        with self.store.db:
            self.store.put('account_status_refresh_completed', self.store.get('account_status_refresh_requested'))
        asyncio.run(control_ui.refresh_cards(self.store))
        self.assertEqual(self.latest()['id'], removed['id'])

    def test_a_changed_account_refresh_keeps_the_finished_remove(self):
        import asyncio
        from coordinator import control_ui
        self.account('personal', 'personal@example.com')
        self.account('work', 'work@example.com')
        self.send(2, '/accounts')
        self.click(3, 'Remove work (Claude)', row=self.deliver())
        self.click(4, 'Remove', row=self.deliver())
        removed = self.deliver()
        self.assertEqual(self.labels(removed)[0], '✓ Remove')
        self.account('third', 'third@example.com')
        with self.store.db:
            self.store.put('account_status_refresh_completed', self.store.get('account_status_refresh_requested'))
        asyncio.run(control_ui.refresh_cards(self.store))
        refreshed = self.latest()
        self.assertNotEqual(refreshed['id'], removed['id'])
        self.assertEqual(refreshed['edit_message'], removed['telegram_message'])
        self.assertEqual(self.labels(refreshed)[:3], ['✓ Remove', 'Remove personal (Claude)', 'Remove third (Claude)'])

    def test_one_antigravity_add_button_uses_the_default_browser(self):
        with self.store.db:
            self.store.put('antigravity_enabled', True)
        self.show('accounts:0')
        self.assertEqual(self.labels(), ['Add Claude', 'Add ChatGPT', 'Add Antigravity', 'Models ›'])
        self.assertEqual(self.action('Add Antigravity')['params'], {'provider': 'antigravity'})

    def test_accounts_lines_match_health_with_week_reset_and_credits(self):
        from coordinator.health import _codex, _subscription
        now = time.time()
        self.account('personal', 'personal@example.com', usage={
            'seven_day': {'utilization': 64, 'resets_at': now + 3 * 86400 + 16 * 3600 + 30},
            'seven_day_fable': {'utilization': 41, 'resets_at': now + 86400}})
        self.codex('dave', usage={'seven_day': {'utilization': 100, 'resets_at': now + 25 * 3600 + 30}},
                   credits={'has_credits': True, 'balance': '23456'})
        with patch('time.time', return_value=now):
            self.send(2, '/accounts')
            text = self.latest()['text']
            claude, codex = _subscription(self.store).split('\n')[1], _codex(self.store).split('\n')[1]
        self.assertEqual(claude, '🟢 personal@example.com: 36% (3d 16h) · 59%')
        self.assertEqual(codex, '🟢 dave@example.com: 0% (1d 1h) · 23k credits')
        self.assertIn('\n' + claude + '\n', text)
        self.assertIn('\n' + codex, text)

    def test_codex_monthly_window_on_usage_cards(self):
        from coordinator.codex_accounts import CodexBroker
        from coordinator.controls import _codex_card
        from coordinator.health import _codex
        now = time.time()
        self.codex('free', 'free@example.com')
        broker = CodexBroker(self.store)
        with patch('time.time', return_value=now), self.store.db:
            broker.record_rate_limit('free', {'primary': {'usedPercent': 0, 'windowDurationMins': 43200,
                                                          'resetsAt': now + 30 * 86400 - 60}})
            self.send(2, '/accounts')
            row = '🟢 free@example.com: 100% (29d 23h)'
            self.assertIn(row, self.latest()['text'])
            self.assertIn(row, _codex(self.store))
            self.assertRegex(_codex_card(self.store, 'free'), r'Monthly: .*100% · resets in 29d 23h')
            self.assertIn('monthly 0% used', broker.headroom('free'))
        with patch('time.time', return_value=now + 30 * 86400):
            self.assertIn('\n🟡 free@example.com: 100%, stale since ', _codex(self.store))

    def test_fable_only_limit_keeps_account_available(self):
        now = time.time()
        self.account('personal', 'personal@example.com', usage={
            'seven_day': {'utilization': 91, 'resets_at': now + 7200},
            'seven_day_fable': {'utilization': 99, 'resets_at': now + 3600}})
        self.send(2, '/accounts')
        text = self.latest()['text']
        self.assertIn('🟢 personal@example.com: 9% (1h 59m) · 1%', text.splitlines())
        self.assertNotIn('· next', text)
        self.assertNotIn('No Claude account can take work now.', text)

    def test_active_marker_shows_only_when_a_provider_has_several_accounts(self):
        from coordinator import control_ui, health
        usage = {'seven_day': {'utilization': 10, 'resets_at': time.time() + 86400}}
        self.account('work', 'work@example.com', usage=usage)
        self.codex('dave', 'dave@example.com')
        text = control_ui._accounts_view(self.store, 0)[0]
        for marker in ('· active', '· next'):
            self.assertNotIn(marker, text)
        self.assertNotIn('· active', health._codex(self.store))
        self.account('home', 'home@example.com', usage=usage)
        self.codex('erin', 'erin@example.com')
        text = control_ui._accounts_view(self.store, 0)[0]
        self.assertEqual(text.count('· next'), 1, text)
        self.assertEqual(text.count('· active'), 1, text)
        self.assertEqual(health._codex(self.store).count('· active'), 1)

    def test_removing_claude_pick_does_not_pick_a_new_account_with_reused_alias(self):
        from coordinator.accounts import AccountBroker
        from coordinator.signin import register_claude_account
        now = time.time()
        self.account('fixture', 'fixture@a.example',
                     usage={'seven_day': {'utilization': 10, 'resets_at': now + 3600}})
        self.account('fixture-2', 'fixture@b.example',
                     usage={'seven_day': {'utilization': 10, 'resets_at': now + 5 * 86400}})
        with self.store.db:
            self.assertTrue(control_api.call(self.store, 'account.use', {'alias': 'fixture-2'}).ok)
        self.assertEqual(self.store.get('claude_account_pick'), {'fable': 'fixture-2', 'other': 'fixture-2'})
        self.assertEqual(AccountBroker(self.store).select(model='native-default'), 'fixture-2')
        status = self.store.get('account_status')
        status['fixture-2']['identity']['logged_in'] = False
        with self.store.db:
            self.store.put('account_status', status)
            removed = control_api.call(self.store, 'account.remove', {'alias': 'fixture-2'})
        self.assertTrue(removed.ok, removed.text)
        directory = self.root / '.torii-0a1b2c3d'
        directory.mkdir()
        with self.store.db:
            alias = register_claude_account(self.store, directory, {'email': 'fixture@c.example'})
        self.show('accounts:0')
        self.assertEqual(alias, 'fixture-2')
        self.assertEqual(AccountBroker(self.store).select(model='native-default'), 'fixture')
        self.assertIsNone(self.store.get('claude_account_pick'))
        self.assertIsNone(self.store.get('claude_pick_refresh'))
        self.assertIn('fixture@c.example', self.latest()['text'])
        self.assertIn('(week · Fable, resets in)\nAutomatic\n', self.latest()['text'])
        self.assertNotIn('Automatic', self.labels())

    def test_account_buttons_page_and_long_account_labels_fit(self):
        for number in range(20):
            self.account('a%02d' % number, ('a%02d' % number) + 'x' * 150 + '@example.com')
        self.show('accounts:0')
        first = [action['view'] for action in self.store.get('control_ui:' + TOPIC)['actions']
                 if action.get('view', '').startswith('remove:')]
        self.assertEqual(first, ['remove:a%02d' % number for number in range(0, 12)])
        self.assertLessEqual(len(self.latest()['text']), 4000)
        self.assertTrue(all(len(label) <= 40 for label in self.labels()))
        self.click(3, 'Next ›')
        second = [action['view'] for action in self.store.get('control_ui:' + TOPIC)['actions']
                  if action.get('view', '').startswith('remove:')]
        self.assertEqual(second, ['remove:a%02d' % number for number in range(12, 20)])

    def route_line(self):
        return routing.order_line(routing.Brokers(self.store))

    def latest(self):
        row = dict(self.store.db.execute('SELECT * FROM outbox ORDER BY id DESC LIMIT 1').fetchone())
        row['markup'] = json.loads(row['reply_markup']) if row['reply_markup'] else None
        return row

    def click(self, number, label, user=7, row=None, thread=4):
        row = row or self.latest()
        button = next(button for line in row['markup']['inline_keyboard'] for button in line
                      if button['text'] == label)
        return self.store.accept({'update_id': number, 'callback_query': {
            'id': str(number), 'from': {'id': user}, 'data': button['callback_data'],
            'message': {'message_id': row['telegram_message'] or row['edit_message'] or 1000 + row['id'],
                        'message_thread_id': thread,
                        'chat': {'id': -10042, 'type': 'supergroup'}}}})

    def bind_topic(self):
        with self.store.db:
            self.store.bind(TOPIC, self.projects, 'Test', enabled=True)

    def labels(self, row=None):
        row = row or self.latest()
        return [button['text'] for line in (row['markup'] or {'inline_keyboard': []})['inline_keyboard']
                for button in line]

    def action(self, label):
        row = self.latest()
        button = next(button for line in row['markup']['inline_keyboard'] for button in line
                      if button['text'] == label)
        index = int(button['callback_data'].rsplit(':', 1)[1])
        return self.store.get('control_ui:' + TOPIC)['actions'][index]

    def show(self, name, **kwargs):
        from coordinator.control_ui import view
        with self.store.db:
            return view(self.store, TOPIC, name, **kwargs)

    def deliver(self, row=None):
        row = row or self.latest()
        row = dict(row, telegram_message=row['edit_message'] or 1000 + row['id'])
        self.store.delivered(row['id'], row['telegram_message'])
        return dict(self.latest(), id=row['edit_message'] - 1000) if row['edit_message'] else row

    def account(self, alias='work', email='work@example.com', active=None, signed_in=True, enabled=True, usage=None):
        directory = self.root / alias
        directory.mkdir(exist_ok=True)
        with self.store.db:
            accounts = dict(self.store.get('accounts', {}) or {})
            accounts[alias] = {'config_dir': str(directory), 'enabled': enabled and signed_in and email is not None}
            self.store.put('accounts', accounts)
            status = dict(self.store.get('account_status', {}) or {})
            status[alias] = {'identity': {'email': email, 'logged_in': signed_in} if email else {},
                             'observed_at': time.time(),
                             'usage': usage or {'five_hour': {'utilization': 0, 'resets_at': None}}}
            self.store.put('account_status', status)

    def codex(self, alias='dave', email='dave@example.com', signed_in=True, enabled=True, usage=None, **snapshot):
        directory = self.root / ('codex-' + alias)
        directory.mkdir(exist_ok=True)
        with self.store.db:
            accounts = dict(self.store.get('codex_accounts', {}) or {})
            accounts[alias] = {'config_dir': str(directory), 'enabled': enabled}
            self.store.put('codex_accounts', accounts)
            status = dict(self.store.get('codex_account_status', {}) or {})
            status[alias] = dict({'identity': {'email': email, 'logged_in': True} if signed_in and email else {},
                                  'observed_at': time.time(),
                                  'usage': usage or {'five_hour': {'utilization': 20}, 'seven_day': {'utilization': 45}}},
                                 **snapshot)
            self.store.put('codex_account_status', status)

    def block(self, alias='work', until=None):
        with self.store.db:
            self.store.put('account_blocks',
                           {alias: {'until': until or time.time() + 3600, 'reason': 'quota'}})

    def owner_accounts(self):
        now = time.time()
        self.account('personal', 'personal@example.com', usage={'five_hour': {'utilization': 38},
                                                          'seven_day': {'utilization': 60},
                                                          'seven_day_fable': {'utilization': 12}})
        self.account('team', 'team@example.com', usage={'five_hour': {'utilization': 100},
                                                      'seven_day': {'utilization': 69},
                                                      'seven_day_fable': {'utilization': 30}})
        self.account('work', 'work@example.com', signed_in=False)
        self.block('team', now + 2 * 3600 + 10 * 60 + 30)
        self.codex('chatgpt-personal', 'chatgpt-personal@example.com', resets_available=2, reset_expires=now + 12 * 86400 + 30)
        self.codex('chatgpt-team', signed_in=False)
        with self.store.db:
            self.store.put('codex_auto_switch', True)

    def envelope(self, name, state, created=None, filled=None, task=None, topic=TOPIC, consumer='Codex workers'):
        created = created or time.time()
        with self.store.db:
            cursor = self.store.db.execute(
                '''INSERT INTO envelopes (name,reason,consumer,task,topic,state,created,expires,filled_at,length,
                   fingerprint,updated) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                (name, 'Deploy needs it', consumer, task, topic, state, created, created + 600, filled,
                 51 if filled else None, '3f9a' if filled else None, created))
        return cursor.lastrowid

    def secrets(self):
        day = 86400
        start = 1790000000
        stored = self.envelope('DEPLOY_KEY', 'filled', start, start + 60)
        with self.store.db:
            self.store.envelope_event(stored, 'DEPLOY_KEY', 'use', source='worker:88')
            self.store.db.execute("UPDATE envelope_events SET created=? WHERE event='use'", (start + 3 * day,))
        self.envelope('STRIPE_KEY', 'open', start + 3 * day)
        self.envelope('GH_TOKEN', 'expired', start + day)
        self.envelope('OLD_KEY', 'revoked', start, start + 60)
        self.envelope('NPM_TOKEN', 'filled', start, start + 60)
        self.envelope('NPM_TOKEN', 'cancelled', start + 2 * day)

    def test_setup_buttons_reject_other_owner_and_stale_clicks(self):
        self.send(2, '/setup')
        old = self.latest()
        self.assertEqual(self.click(3, 'New project', user=99), 'unauthorized')
        self.assertEqual(self.click(4, 'New project', thread=9), 'stale_callback')
        self.assertEqual(self.click(5, 'New project'), 'control_callback')
        self.assertEqual(self.click(6, 'Existing project', row=old), 'stale_callback')
        self.send(7, 'Button App')
        self.assertEqual(self.store.topic(TOPIC)['cwd'], str(self.projects / 'button-app'))

    def test_setup_root_row_links_accounts_and_projects(self):
        self.send(2, '/setup')
        self.assertEqual(self.labels(), ['New project', 'Existing project', 'Accounts', 'Projects'])
        self.assertEqual(self.click(3, 'Projects'), 'control_callback')
        self.assertEqual(self.labels(), ['New project', 'Projects folder', 'Link this topic'])
        self.send(4, '/setup')
        self.click(5, 'Accounts')
        self.assertTrue(self.latest()['text'].startswith('**Accounts**'))

    def test_settings_account_and_model_forms_survive_reopen(self):
        with self.store.db:
            self.store.put('bot_username', 'torii_test_bot')
        self.send(2, '/setup')
        self.click(3, 'Accounts')
        self.click(4, 'Add Claude')
        self.assertEqual(self.store.get('account_signin')['state'], 'starting')
        self.store.close()
        self.store = Store(self.root / 'state')
        self.click(6, 'Cancel sign-in')
        self.assertEqual(self.store.get('account_signin')['state'], 'cancelled')
        self.click(8, 'Models ›')
        self.click(9, 'Worker model')
        self.click(10, 'Custom model')
        card = self.deliver()
        self.send(11, 'my-worker-model', reply_to_message={'message_id': card['telegram_message']})
        self.assertEqual(self.store.get('worker_model'), 'my-worker-model')

    def test_buttons_for_retired_commands_answer_that_the_menu_expired(self):
        self.bind_topic()
        self.send(2, '/setup')
        card = self.latest()
        state = self.store.get('control_ui:' + TOPIC)
        retired = [{'command': '/settings'}, {'command': '/settings tasks'}, {'command': '/selection soonest_reset'},
                   {'command': '/account orbit'}, {'command': '/policy'}, {'view': 'model:planning'},
                   {'view': 'account:nobody'}, {'view': 'reset:nobody'}, {'view': 'secret:lower'},
                   {'view': 'revoke:NOPE_KEY'}, {'view': 'accounts:x'}]
        with self.store.db:
            self.store.put('account_selection', 'manual')
            self.store.put('control_ui:' + TOPIC, dict(state, actions=retired))
        before = self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0]
        for index in range(len(retired)):
            outcome = self.store.accept({'update_id': 3 + index, 'callback_query': {
                'id': str(3 + index), 'from': {'id': 7}, 'data': 'torii:%s:%d' % (state['token'], index),
                'message': {'message_id': 1000 + card['id'], 'message_thread_id': 4,
                            'chat': {'id': -10042, 'type': 'supergroup'}}}})
            self.assertEqual(outcome, 'stale_callback', retired[index])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], before)
        self.assertEqual(self.store.get('account_selection'), 'manual')

    def test_retired_command_button_on_its_own_card_answers_that_the_menu_expired(self):
        self.bind_topic()
        self.send(2, '/setup')
        card = self.latest()
        state = self.store.get('control_ui:' + TOPIC)
        with self.store.db:
            self.store.put('control_ui:' + TOPIC, dict(state, where='/account orbit',
                                                       actions=[{'command': '/account orbit'}]))
        outcome = self.store.accept({'update_id': 3, 'callback_query': {
            'id': '3', 'from': {'id': 7}, 'data': 'torii:%s:0' % state['token'],
            'message': {'message_id': 1000 + card['id'], 'message_thread_id': 4,
                        'chat': {'id': -10042, 'type': 'supergroup'}}}})
        self.assertEqual(outcome, 'stale_callback')

    def test_models_toggle_delegation_acks_and_status(self):
        self.bind_topic()
        self.send(2, '/accounts')
        self.click(3, 'Models ›')
        self.assertEqual(self.action('Turn delegation acks off'),
                         {'op': 'delegation.acks', 'params': {'enabled': False}, 'page': 'settings'})
        self.click(4, 'Turn delegation acks off')
        self.assertIn('Delegation acks: off', self.latest()['text'])
        self.assertIn('Turn delegation acks on', self.labels())
        self.assertIn('Delegation acks: off', self.send(5, '/status')[1])
        self.send(6, '/accounts')
        self.click(7, 'Models ›')
        self.click(8, 'Turn delegation acks on')
        self.assertIn('Delegation acks: on', self.latest()['text'])
        self.assertIn('Turn delegation acks off', self.labels())
        self.assertIs(self.store.get('delegation_acks'), True)

    def test_models_view_keeps_only_model_settings_and_policy(self):
        self.send(2, '/accounts')
        self.click(3, 'Models ›')
        self.assertEqual(self.latest()['text'], '\n'.join([
            '**Models**', 'Worker model: opus', 'Codex model: Codex CLI default',
            'Coordinator model: service default', 'Codex: on', *routing.table_lines(self.store),
            'Event notes: off', 'Delegation acks: on',
            'Worker and Codex changes apply to future dispatches. The coordinator change applies at its next launch.']))
        self.assertEqual(self.labels(), ['Worker model', 'Codex model', 'Coordinator model', 'Turn event notes on',
                                         'Turn delegation acks off', 'Usage policy', 'Back'])
        self.assertEqual(self.action('Turn event notes on'),
                         {'op': 'events.notes', 'params': {'enabled': True}, 'page': 'settings'})
        self.assertEqual(self.action('Back'), {'view': 'accounts:0'})
        self.click(4, 'Turn event notes on')
        self.assertIs(self.store.get('event_notes'), True)
        self.assertIn('Event notes: on', self.latest()['text'])
        self.assertIn('Turn event notes off', self.labels())
        self.click(5, 'Turn event notes off')
        self.assertIs(self.store.get('event_notes'), False)
        self.assertIn('Event notes: off', self.latest()['text'])
        self.assertIn('Turn event notes on', self.labels())
        with self.store.db:
            self.assertTrue(control_api.call(self.store, 'delegation.codex', {'enabled': False}).ok)
            self.assertTrue(control_api.call(self.store, 'service.updates', {'enabled': True}).ok)
        self.show('settings')
        self.assertIn('Codex: off', self.latest()['text'])
        self.assertEqual(self.labels(), ['Worker model', 'Codex model', 'Coordinator model', 'Turn event notes on',
                                         'Turn delegation acks off', 'Usage policy', 'Back'])
        self.click(6, 'Usage policy')
        self.assertEqual(self.labels(), ['Back'])
        self.assertEqual(self.action('Back'), {'view': 'settings'})
        self.click(7, 'Back')
        self.click(8, 'Worker model')
        self.assertEqual(self.action('Back'), {'view': 'settings'})
        self.click(9, 'Opus 5.5')
        self.assertEqual(self.store.get('worker_model'), 'claude-opus-5-5')
        self.assertIn('**Models**\nWorker model: claude-opus-5-5', self.latest()['text'])
        self.click(10, 'Back')
        self.assertTrue(self.latest()['text'].startswith('**Accounts**'))

    def test_old_models_and_delegation_views_render_settings(self):
        for name in ('models', 'delegation'):
            self.assertTrue(self.show(name))
            self.assertTrue(self.latest()['text'].startswith('**Models**'))
            self.assertEqual(self.store.get('control_ui:' + TOPIC)['where'], 'settings')

    def opencode_account(self, alias='host', model='example-host/example-model', use=True):
        params = dict(alias=alias, base_url='https://api.example.test/v1', model=model, context=200000,
                      output=32000, price_in=0.7, price_cached=0.1, price_out=2.5)
        with self.store.db:
            result = control_api.call(self.store, 'opencode.account', params)
            self.assertTrue(result.ok, result.text)
            if use:
                result = control_api.call(self.store, 'opencode.use', {'alias': alias})
                self.assertTrue(result.ok, result.text)

    def settings_card(self):
        self.show('settings')
        return self.latest()['text'], self.latest()['reply_markup']

    def test_settings_without_example_setup_stays_unchanged(self):
        def card():
            text, _ = self.settings_card()
            return text, self.labels(), self.store.get('control_ui:' + TOPIC)['actions']
        before = card()
        self.opencode_account(use=False)
        self.assertEqual(card(), before)
        self.assertNotIn('OpenCode', before[0])

    def test_settings_shows_example_workers_off_with_active_account(self):
        self.opencode_account()
        text, _ = self.settings_card()
        lines = text.split('\n')
        self.assertEqual(lines[lines.index('Codex: on') + 1],
                         'OpenCode workers: off · account host · model example-host/example-model · host api.example.test')
        self.assertEqual(self.labels(), ['Worker model', 'Codex model', 'Coordinator model', 'Turn event notes on',
                                         'Turn delegation acks off', 'Usage policy', 'Back'])

    def test_settings_shows_example_workers_on(self):
        with self.store.db:
            self.store.put('opencode_enabled', True)
        text, _ = self.settings_card()
        self.assertIn('\nCodex: on\nOpenCode workers: on\n', text)
        self.opencode_account()
        text, _ = self.settings_card()
        self.assertIn('\nOpenCode workers: on · account host · model example-host/example-model · host api.example.test\n', text)
        self.assertNotIn('None', text)

    def test_settings_opencode_line_never_shows_the_key(self):
        self.opencode_account()
        key = self.root / '.opencode-accounts' / 'host' / 'key'
        key.write_text('sk-example-offline-placeholder-7f3a\n')
        key.chmod(0o600)
        with self.store.db:
            self.store.put('opencode_enabled', True)
        text, markup = self.settings_card()
        self.assertIn('OpenCode workers: on', text)
        shown = text + markup + json.dumps(self.store.get('control_ui:' + TOPIC))
        for secret in ('sk-example-offline-placeholder-7f3a', str(key), '.opencode-accounts', str(self.root)):
            self.assertNotIn(secret, shown)

    def test_settings_opencode_line_escapes_markdown(self):
        self.opencode_account(alias='example_host', model='host/example_model*')
        text, _ = self.settings_card()
        self.assertIn('OpenCode workers: off · account %s · model %s · host api.example.test'
                      % (_plain('example_host'), _plain('host/example_model*')), text)
        self.assertIn('account example\\_host · model host/example\\_model\\*', text)

    def test_personal_rules_show_the_whole_policy_without_source_comments(self):
        self.bind_topic()
        from coordinator.policy import personal_path
        policy = personal_path(self.store)
        lines = ['- Rule %03d keeps this line readable for the owner. <!-- owner %d -->' % (number, number)
                 for number in range(120)]
        policy.write_text('# Rules\n\n<!-- source note -->\n\n\n' + '\n'.join(lines) + '\n')
        self.show('settings')
        self.click(4, 'Usage policy')
        parts = [dict(row) for row in self.store.db.execute(
            "SELECT text, reply_markup FROM outbox WHERE id>(SELECT MAX(id) FROM outbox WHERE text LIKE '**Models**%')"
            ' ORDER BY id')]
        self.assertGreater(len(parts), 1)
        self.assertTrue(all(len(part['text']) <= 4096 for part in parts))
        shown = '\n'.join(part['text'] for part in parts)
        self.assertTrue(shown.startswith('Personal rules\n# Rules\n\n- Rule 000'))
        self.assertNotIn('<!--', shown)
        self.assertNotIn('owner 5', shown)
        for number in range(120):
            self.assertIn('Rule %03d keeps this line readable for the owner.' % number, shown)
        self.assertIsNone(parts[0]['reply_markup'])
        self.assertIn('Back', parts[-1]['reply_markup'])

    def test_personal_rules_show_as_read_only_without_source_comments(self):
        self.bind_topic()
        (self.store.directory / 'personal.md').write_text('Use short sentences. <!-- source note -->\n')
        self.assertTrue(self.show('policy'))
        self.assertEqual(self.latest()['text'], 'Personal rules\nUse short sentences.')
        self.assertEqual(self.labels(), ['Back'])

    def test_model_form_passes_plain_messages_as_work(self):
        self.bind_topic()
        self.show('model:worker')
        self.click(3, 'Custom model')
        card = self.deliver()
        state = self.store.get('control_ui:' + TOPIC)
        replies = [{'reply_to_message': {'message_id': 4, 'forum_topic_created': {'name': 'test'}}}, {}]
        for number, extra in enumerate(replies, 5):
            with self.subTest(reply=extra):
                self.assertEqual(self.send(number, 'Please update the README.', **extra)[0], 'queued')
                self.assertIsNone(self.store.get('worker_model'))
                self.assertEqual(self.store.get('control_ui:' + TOPIC), state)
        self.assertEqual([message['text'] for message in self.store.messages_pending()],
                         ['Please update the README.'] * 2)
        self.assertEqual(self.send(7, 'my-model', reply_to_message={'message_id': card['telegram_message']})[0],
                         'control')
        self.assertEqual(self.store.get('worker_model'), 'my-model')
        self.assertIsNone(self.store.get('control_ui:' + TOPIC)['pending'])

    def test_retired_primary_button_is_refused_cleanly(self):
        self.bind_topic()
        self.show('settings')
        card = self.latest()
        state = self.store.get('control_ui:' + TOPIC)
        with self.store.db:
            self.store.put('control_ui:' + TOPIC, dict(state, actions=[{
                'op': 'delegation.primary', 'params': {'provider': 'codex'}, 'page': 'delegation'}]))
        outcome = self.store.accept({'update_id': 4, 'callback_query': {
            'id': '4', 'from': {'id': 7}, 'data': 'torii:%s:0' % state['token'],
            'message': {'message_id': 1000 + card['id'], 'message_thread_id': 4,
                        'chat': {'id': -10042, 'type': 'supergroup'}}}})
        self.assertEqual(outcome, 'control_callback')
        self.assertIn('Unknown operation', self.latest()['text'])
        self.assertIn('Codex: on', self.latest()['text'])

    def test_codex_model_presets_and_other_choices(self):
        self.show('settings')
        self.click(4, 'Codex model')
        self.assertEqual(self.labels(), ['GPT-6.3 Astra (default)', 'GPT-6 Luna', 'GPT-6 Astra', 'GPT-6.2 Astra',
                                         'Custom model', 'Codex CLI default', 'Back'])
        for number, (label, model) in enumerate((('GPT-6.3 Astra (default)', 'gpt-6.3-astra'),
                                                  ('GPT-6 Luna', 'gpt-6-luna'),
                                                  ('GPT-6 Astra', 'gpt-6-astra'),
                                                  ('GPT-6.2 Astra', 'gpt-6.2-astra')), 5):
            self.click(number, label)
            self.assertEqual(self.store.get('codex_model'), model)
            self.click(number + 10, 'Codex model')
        self.click(19, 'Codex CLI default')
        self.assertIsNone(self.store.get('codex_model'))

    def test_open_jobs_lists_the_open_jobs_of_this_topic(self):
        self.bind_topic()
        self.store.task_create(TOPIC, 'Ship the widget')
        finished = self.store.task_create(TOPIC, 'Old work')
        with self.store.db:
            self.store.db.execute("UPDATE tasks SET status='done' WHERE id=?", (finished['id'],))
        self.send(2, '/projects')
        menu = self.deliver()
        self.assertEqual(self.click(3, 'This topic ›'), 'control_callback')
        self.deliver()
        self.assertEqual(self.click(4, 'Open jobs'), 'control_callback')
        self.assertEqual(self.latest()['edit_message'], menu['telegram_message'])
        self.assertEqual(self.latest()['text'], 'Jobs · 1 open · 0 waiting · 0 interrupted\n#1  Open · Ship the widget')
        self.assertEqual(self.labels(), ['Refresh', 'Back'])
        refresh, back = self.latest()['markup']['inline_keyboard'][0]
        self.assertEqual(refresh['style'], 'primary')
        self.assertNotIn('style', back)
        self.deliver()
        with self.store.db:
            self.store.db.execute("UPDATE tasks SET status='done'")
        self.assertEqual(self.click(5, 'Back'), 'control_callback')
        self.deliver()
        self.assertEqual(self.click(6, 'Open jobs'), 'control_callback')
        self.assertEqual(self.latest()['text'], 'Jobs · 0 open · 0 waiting · 0 interrupted\nNo open jobs in this channel.')
        self.assertIn('\nChat agent: ', self.send(7, '/status')[1])

    def test_open_jobs_stays_one_message_when_a_topic_has_many_open_jobs(self):
        self.bind_topic()
        for number in range(1, 31):
            self.store.task_create(TOPIC, 'Job title ' + 'x' * 150)
        self.show('jobs')
        lines = self.latest()['text'].split('\n')
        self.assertEqual(len(lines), 27)
        self.assertTrue(lines[25].startswith('#25  Open · Job title '))
        self.assertEqual(lines[26], '…and 5 more jobs.')
        self.assertLess(len(self.latest()['text']), 4096)

    def test_setup_menu_has_no_worker_limit(self):
        self.send(2, '/setup')
        self.assertNotIn('Advanced settings', self.labels())
        self.assertNotIn('Worker limit', self.latest()['text'])
        self.assertIsNone(self.store.get('worker_limit'))

    def test_goal_bypasses_an_open_settings_form(self):
        self.bind_topic()
        self.show('model:worker')
        self.click(3, 'Custom model')
        card = self.deliver()
        state = self.store.get('control_ui:' + TOPIC)
        self.assertEqual(self.store.accept(update(5, '/goal finish checks')), 'queued')
        self.assertEqual(self.store.messages_pending()[0]['text'], '/goal finish checks')
        self.assertEqual(self.store.accept(update(6, '/goal finish checks',
                                                  reply_to_message={'message_id': card['telegram_message']})), 'queued')
        self.assertEqual(self.store.messages_pending()[1]['text'],
                         'Replying to: ' + card['text'] + '\n/goal finish checks')
        self.assertNotEqual(self.store.get('worker_model'), '/goal finish checks')
        self.assertEqual(self.store.get('control_ui:' + TOPIC), state)

    def test_form_navigation_edits_the_tapped_card_in_place(self):
        self.send(2, '/setup')
        card = self.latest()
        self.store.delivered(card['id'], 1000 + card['id'])
        self.click(3, 'Accounts')
        page = self.latest()
        self.assertEqual(page['edit_message'], 1000 + card['id'])
        self.assertIsNone(page['reply_to'])
        self.store.delivered(page['id'], 1000 + card['id'])
        self.assertIsNone(self.store.db.execute('SELECT telegram_message FROM outbox WHERE id=?',
                                                (card['id'],)).fetchone()[0])
        with self.store.db:
            self.store.put('bot_username', 'torii_test_bot')
        self.click(4, 'Add Claude', row=dict(page, id=card['id']))
        self.assertEqual(self.latest()['edit_message'], 1000 + card['id'])
        self.assertEqual(self.store.get('account_signin')['topic'], TOPIC)

    def test_new_command_still_sends_a_new_card(self):
        self.send(2, '/setup')
        card = self.latest()
        self.store.delivered(card['id'], 1000 + card['id'])
        self.send(3, '/setup')
        self.assertIsNone(self.latest()['edit_message'])

    def test_forum_reply_to_unknown_message_reaches_coordinator_during_open_form(self):
        self.bind_topic()
        self.show('model:worker')
        self.click(3, 'Custom model')
        root = {'message_id': 4, 'forum_topic_created': {'name': 'test'}}
        self.assertEqual(self.store.accept(update(5, 'analyse usage', reply_to_message=root)), 'queued')
        self.assertEqual(self.store.messages_pending()[0]['text'], 'analyse usage')

    def test_reply_to_non_card_message_reaches_coordinator_during_open_form(self):
        self.bind_topic()
        self.show('model:worker')
        self.click(3, 'Custom model')
        self.deliver()
        state = self.store.get('control_ui:' + TOPIC)
        with self.store.db:
            report = self.store.enqueue_report(TOPIC, 'Agent: done.')
        self.store.delivered(report, 900)
        for number, reply in ((5, 899), (6, 900)):
            with self.subTest(reply=reply):
                self.assertEqual(self.store.accept(update(number, 'analyse usage',
                                                          reply_to_message={'message_id': reply})), 'queued')
                self.assertEqual(self.store.get('control_ui:' + TOPIC), state)
        self.assertEqual([message['text'] for message in self.store.messages_pending()],
                         ['analyse usage', 'Replying to: Agent: done.\nanalyse usage'])

    def test_service_restart_queues_one_request_without_a_confirmation_card(self):
        self.bind_topic()
        outcome, text = self.send(2, '/service restart update code')
        self.assertEqual(outcome, 'control')
        self.assertIn('Restart requested', text)
        self.assertIsNone(self.store.get('restart_requested_v2'))
        self.assertIsNone(self.store.get('restart_card'))
        request = self.store.db.execute('SELECT op,params FROM service_requests').fetchone()
        self.assertEqual(request['op'], 'service.restart')
        self.assertEqual(json.loads(request['params'])['reason'], 'update code')

    def test_add_account_asks_for_no_name(self):
        self.bind_topic()
        with self.store.db:
            self.store.put('bot_username', 'torii_test_bot')
        self.send(2, '/accounts')
        self.click(3, 'Add Claude')
        self.assertTrue(self.latest()['text'].startswith('Starting Claude sign-in'))
        self.assertIsNone(self.store.get('control_ui:' + TOPIC)['pending'])
        self.assertEqual(self.store.accept(update(5, 'someone@example.com')), 'queued')
        self.assertIsNone(self.store.get('account_signin')['target'])
        self.assertEqual(self.store.get('accounts') or {}, {})

    def test_old_form_reply_cannot_change_new_form(self):
        self.bind_topic()
        self.show('model:worker')
        self.click(5, 'Custom model')
        old = self.latest()
        self.click(6, 'Cancel')
        self.click(7, 'Worker model')
        self.click(8, 'Custom model')
        self.store.delivered(old['id'], 900)
        outcome = self.store.accept(update(9, 'wrong', reply_to_message={'message_id': 900}))
        self.assertEqual(outcome, 'control')
        self.assertNotEqual(self.store.get('worker_model'), 'wrong')
        self.assertEqual(self.latest()['text'], 'This form has expired. Open the command again.')

    def test_reply_to_an_agent_report_with_buttons_reaches_the_agent(self):
        self.bind_topic()
        self.show('model:worker')
        self.click(5, 'Custom model')
        with self.store.db:
            report = self.store.enqueue_report(TOPIC, 'Pick one', reply_markup={'inline_keyboard': [
                [{'text': 'Later', 'callback_data': 'later'}]]})
        self.store.delivered(report, 901)
        self.assertEqual(self.store.accept(update(9, 'Use the first', reply_to_message={'message_id': 901})), 'queued')
        self.assertNotIn('This form has expired. Open the command again.',
                         [row[0] for row in self.store.db.execute('SELECT text FROM outbox')])

    def test_reply_to_cleared_or_update_status_card_does_not_say_form_expired(self):
        self.bind_topic()
        self.show('model:worker')
        self.click(5, 'Custom model')
        with self.store.db:
            cleared = self.store.enqueue_report(TOPIC, 'Superseded by a newer /update.', kind='status',
                                                reply_markup={'inline_keyboard': []})
            offer = self.store.enqueue_report(TOPIC, 'Update Torii?', kind='status', reply_markup={'inline_keyboard': [
                [{'text': 'Update', 'callback_data': 'update:abc:confirm'},
                 {'text': 'Cancel', 'callback_data': 'update:abc:cancel'}]]})
        self.store.delivered(cleared, 902)
        self.store.delivered(offer, 903)
        self.assertEqual(self.store.accept(update(9, 'yes', reply_to_message={'message_id': 902})), 'queued')
        self.assertEqual(self.store.accept(update(10, 'yes later', reply_to_message={'message_id': 903})), 'queued')
        self.assertNotIn('This form has expired. Open the command again.',
                         [row[0] for row in self.store.db.execute('SELECT text FROM outbox')])

    def test_reply_to_damaged_status_markup_advances_offset_without_form_expired(self):
        self.bind_topic()
        self.show('model:worker')
        self.click(5, 'Custom model')
        superseded = self.deliver()
        damaged = ('{', '[]', 'null', '"x"', '{"inline_keyboard": "bad"}', '{"inline_keyboard": null}',
                   '{"inline_keyboard": ["bad"]}', '{"inline_keyboard": [[123]]}', '{"inline_keyboard": [[null]]}',
                   '{"inline_keyboard": ["bad", [123]]}', '{"inline_keyboard": [[{"callback_data": 123}]]}',
                   '{"inline_keyboard": ["bad", [{"callback_data": "torii:abc:0"}]]}')
        for index, markup in enumerate(damaged):
            with self.subTest(markup=markup):
                with self.store.db:
                    row = self.store.enqueue_report(TOPIC, 'Old status', kind='status')
                self.store.delivered(row, 910 + index)
                with self.store.db:
                    self.store.db.execute('UPDATE outbox SET reply_markup=? WHERE id=?', (markup, row))
                update_id = 20 + index
                outcome = self.store.accept(update(update_id, 'ordinary reply',
                                                   reply_to_message={'message_id': 910 + index}))
                self.assertEqual(outcome, 'queued')
                self.assertEqual(self.store.get('offset'), update_id + 1)
        self.assertNotIn('This form has expired. Open the command again.',
                         [row[0] for row in self.store.db.execute('SELECT text FROM outbox')])
        self.show('model:worker')
        expired = self.store.accept(update(99, 'stale model',
                                           reply_to_message={'message_id': superseded['telegram_message']}))
        self.assertEqual(expired, 'control')
        self.assertEqual(self.latest()['text'], 'This form has expired. Open the command again.')

    def test_cards_render_copy_and_disabled_buttons_without_callback_indices(self):
        from coordinator.control_ui import emit
        with self.store.db:
            emit(self.store, TOPIC, 'Copy card', [[('Copy status', {'copy': 'git status --short'}),
                                                   ('Copy secret', {'copy': 'export TOKEN=$X'})],
                                                  [('✓ Done', {'disabled': True}), ('Back', {'view': 'settings'})]])
        self.assertEqual(self.latest()['markup']['inline_keyboard'], [
            [{'text': 'Copy status', 'copy_text': {'text': 'git status --short'}}],
            [{'text': '✓ Done', 'disabled': {}}, {'text': 'Back', 'callback_data': self.action_data('Back')}]])
        self.assertEqual(self.store.get('control_ui:' + TOPIC)['actions'], [{'view': 'settings'}])

    def test_current_token_from_another_message_is_stale(self):
        self.bind_topic()
        self.show('settings')
        card = self.deliver()
        self.assertEqual(self.click(5, 'Usage policy', row=dict(card, telegram_message=555)), 'stale_callback')
        self.assertEqual(self.click(6, 'Usage policy', row=card), 'control_callback')

    def action_data(self, label):
        return next(button['callback_data'] for line in self.latest()['markup']['inline_keyboard'] for button in line
                    if button['text'] == label)

    def test_every_tap_and_form_answer_edits_the_one_settings_message(self):
        self.send(2, '/accounts')
        card = self.deliver()
        message = 1000 + card['id']
        taps = [(3, 'Models ›'), (4, 'Coordinator model'), (5, 'Back'), (6, 'Back'), (7, 'Models ›')]
        for number, label in taps:
            self.assertEqual(self.click(number, label, row=card), 'control_callback')
            page = self.latest()
            self.assertEqual((page['edit_message'], page['reply_to']), (message, None), label)
            card = self.deliver(page)
        self.click(10, 'Worker model', row=card)
        card = self.deliver()
        self.click(11, 'Custom model', row=card)
        card = self.deliver()
        self.send(12, 'bad model id!', reply_to_message={'message_id': card['telegram_message']})
        self.assertEqual(self.latest()['edit_message'], message)
        card = self.deliver()
        self.send(13, 'my-worker-model', reply_to_message={'message_id': card['telegram_message']})
        self.assertEqual(self.store.get('worker_model'), 'my-worker-model')
        answer = self.latest()
        self.assertEqual((answer['edit_message'], answer['reply_to']), (message, None))
        self.assertIn('Worker model: my-worker-model', answer['text'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(DISTINCT COALESCE(edit_message, telegram_message)) '
                                               'FROM outbox WHERE delivered=1').fetchone()[0], 1)

    def test_add_account_and_cancel_sign_in_edit_the_accounts_message(self):
        with self.store.db:
            self.store.put('bot_username', 'torii_test_bot')
        self.send(2, '/accounts')
        card = self.deliver()
        message = 1000 + card['id']
        self.click(4, 'Add ChatGPT', row=card)
        page = self.latest()
        self.assertEqual((page['edit_message'], page['reply_to']), (message, None))
        self.assertTrue(page['text'].startswith('Starting Codex sign-in'))
        self.assertIn('Sign-in open: ChatGPT, starting.', page['text'])
        self.assertEqual(self.store.get('account_signin')['provider'], 'codex')
        self.assertIn('Cancel sign-in', self.labels(page))
        self.assertNotIn('Add Claude', self.labels(page))
        card = self.deliver(page)
        self.click(5, 'Cancel sign-in', row=card)
        page = self.latest()
        self.assertEqual((page['edit_message'], page['reply_to']), (message, None))
        self.assertEqual(self.store.get('account_signin')['state'], 'cancelled')

    def test_accounts_card_lists_every_account_with_marks_and_tags(self):
        self.owner_accounts()
        with self.store.db:
            self.store.put('account_signin', {'topic': TOPIC, 'state': 'approve', 'provider': 'codex',
                                              'target': None})
        with patch('coordinator.accounts.temporary_local_switch_thresholds', return_value={'team': 0.9}):
            self.send(2, '/accounts')
        self.assertEqual(self.latest()['text'], '\n'.join([
            '**Accounts** · Claude switches at 99% used; Codex switches at 99% used with auto-switch',
            '',
            '**Claude** (week · Fable, resets in)',
            'Automatic',
            '🟢 personal@example.com: 40% · 88% · next',
            '🔴 team@example.com: 31% · 70%, back in 2h 10m · reserve 10%',
            '⚪ work@example.com: signed out',
            '',
            '**ChatGPT** · auto-switch on (left, resets in)',
            '🟢 chatgpt-personal@example.com: 55% · active · 2 resets banked, first expires in 12d · ? credits',
            '⚪ chatgpt-team: signed out',
            '',
            self.route_line(),
            'Sign-in open: ChatGPT, waiting for the device code.']))
        self.assertEqual(self.labels(), ['Remove personal (Claude)', 'Remove team (Claude)', 'Sign in work (Claude)',
                                         'Remove chatgpt-personal (ChatGPT)', 'Sign in chatgpt-team (ChatGPT)',
                                         'Cancel sign-in', 'Turn reset priming on', 'Models ›'])
        self.assertEqual(self.action('Sign in work (Claude)'), {'view': 'account:work'})
        self.assertEqual(self.action('Remove chatgpt-personal (ChatGPT)'), {'view': 'remove:chatgpt-personal'})
        self.assertEqual(self.action('Cancel sign-in'),
                         {'op': 'account.signin_cancel', 'params': {}, 'page': 'accounts:0'})
        self.assertEqual(self.store.get('control_ui:' + TOPIC)['where'], 'accounts:0')

    def test_full_claude_account_has_no_reset_button(self):
        self.account('alice', 'alice@example.com', usage={'seven_day': {'utilization': 100}})
        self.send(2, '/accounts')
        self.assertIn('🔴 alice@example.com: 0%', self.latest()['text'])
        self.assertNotIn('Claude reset ↗', self.labels())

    def test_chatgpt_pick_and_auto_switch_work_by_text_only(self):
        self.codex('dave')
        self.codex('frank', 'frank@example.com')
        with self.store.db:
            self.store.put('codex_active_account', 'dave')
        self.show('accounts:0')
        self.assertIn('**ChatGPT** · auto-switch off (left, resets in)', self.latest()['text'])
        self.assertIn('🟢 dave@example.com: 55% · active', self.latest()['text'])
        self.assertEqual(self.labels(), ['Remove dave (ChatGPT)', 'Remove frank (ChatGPT)', 'Add Claude', 'Add ChatGPT',
                                         'Turn reset priming on', 'Models ›'])
        with self.store.db:
            self.assertTrue(control_api.call(self.store, 'account.use', {'alias': 'frank'}).ok)
            self.assertTrue(control_api.call(self.store, 'accounts.codex_auto', {'enabled': True}).ok)
        self.show('accounts:0')
        self.assertEqual(self.store.get('codex_active_account'), 'frank')
        self.assertIn('**ChatGPT** · auto-switch on', self.latest()['text'])

    def test_accounts_empty_state(self):
        self.send(2, '/accounts')
        self.assertEqual(self.latest()['text'], '**Accounts**\nNo accounts yet. Add one to start work. '
                                                'Project setup works before sign-in.\n\n' + self.route_line())
        self.assertEqual(self.labels(), ['Add Claude', 'Add ChatGPT', 'Models ›'])
        self.assertEqual(self.action('Add ChatGPT'),
                         {'op': 'account.add', 'params': {'provider': 'codex'}, 'page': 'accounts:0'})

    def test_no_claude_account_can_take_work_and_off_accounts(self):
        self.account('work', 'work@example.com')
        self.block('work', time.time() + 3600 + 30)
        self.account('spare', 'spare@example.com', enabled=False)
        self.show('accounts:0')
        text = self.latest()['text']
        self.assertIn('⚫ spare@example.com: off', text)
        self.assertIn('🔴 work@example.com: ? · ?, back in 1h 0m', text)
        self.assertTrue(text.endswith('\n\n' + self.route_line() + '\nNo Claude account can take work now.'))
        self.assertEqual(self.labels()[:2], ['Turn on spare (Claude)', 'Remove work (Claude)'])

    def test_shared_claude_login_is_tagged(self):
        self.account('work', 'same@example.com')
        self.account('copy', 'same@example.com', signed_in=False)
        self.show('accounts:0')
        self.assertIn('⚪ same@example.com: signed out · same login as same@example.com', self.latest()['text'])

    def test_accounts_paginate_account_rows_at_thirteen(self):
        for number in range(13):
            self.account('gone%d' % number, 'gone%d@example.com' % number, signed_in=False)
        self.send(2, '/accounts')
        order = sorted(range(13), key=lambda number: 'gone%d@example.com' % number)
        self.assertEqual(self.labels(), ['Sign in gone%d (Claude)' % number for number in order[:12]]
                         + ['Add Claude', 'Add ChatGPT', 'Turn reset priming on', 'Models ›', 'Next ›'])
        self.click(3, 'Next ›')
        self.assertEqual(self.labels(), ['Sign in gone%d (Claude)' % order[12], 'Add Claude', 'Add ChatGPT', 'Turn reset priming on', 'Models ›',
                                         '‹ Previous'])
        self.assertEqual(self.store.get('control_ui:' + TOPIC)['where'], 'accounts:1')
        self.click(4, 'Add Claude')
        self.assertEqual(self.store.get('control_ui:' + TOPIC)['where'], 'accounts:1')

    def test_long_button_labels_are_clipped(self):
        self.account('long', 'a-very-long-mailbox-name-for-testing-labels@example.com', signed_in=False)
        self.show('accounts:0')
        label = self.labels()[0]
        self.assertEqual(len(label), 40)
        self.assertTrue(label.startswith('Sign in a-very-long') and label.endswith('… (Claude)'))

    def test_sixty_accounts_clip_on_whole_lines(self):
        for number in range(60):
            self.account('acct%02d' % number, 'owner-%02d-%s@example.com' % (number, 'x' * 40))
        self.show('accounts:0')
        text = self.latest()['text']
        self.assertLessEqual(len(text), 4000)
        self.assertEqual(text.split('\n')[-2:], ['', self.route_line()])
        last = text.split('\n')[-3]
        self.assertRegex(last, r'\A…and \d+ more\.\Z')
        shown = sum(1 for line in text.split('\n') if line.startswith('🟢'))
        self.assertEqual(int(last.split()[1]), 60 - shown)

    def test_signed_out_account_card_signs_in_or_removes(self):
        self.account('work', 'work@example.com')
        self.account('carol', 'carol@example.com', signed_in=False)
        self.show('accounts:0')
        self.click(3, 'Sign in carol (Claude)')
        self.assertEqual(self.latest()['text'], 'carol@example.com (Claude) is signed out.\n'
                                                'Sign in with the same Claude account to bring it back. '
                                                'Its alias, history and settings stay.\n'
                                                'Remove takes it off this list. Its folder stays on this Mac.')
        self.assertEqual(self.labels(), ['Sign in', 'Remove', 'Back'])
        self.assertEqual(self.action('Sign in'),
                         {'op': 'account.add', 'params': {'alias': 'carol'}, 'page': 'accounts:0'})
        self.assertEqual(self.action('Back'), {'view': 'accounts:0'})
        self.click(4, 'Remove')
        self.assertEqual(self.latest()['text'], "Remove carol@example.com from Torii? It's signed out, so no work "
                                                "uses it. Its folder stays on this Mac and Torii won't re-add it on "
                                                'its own.')
        self.assertEqual(self.labels(), ['Remove', 'Back'])
        self.assertEqual(self.action('Back'), {'view': 'accounts:0'})
        self.assertEqual(self.click(5, 'Remove'), 'control_callback')
        self.assertTrue(self.latest()['text'].startswith('Removed carol@example.com.\n\n**Accounts**'))
        self.assertNotIn('carol', self.store.get('accounts'))
        self.assertIn(str((self.root / 'carol').resolve()), self.store.get('account_dirs_removed'))
        self.assertTrue((self.root / 'carol').is_dir())
        self.assertFalse(self.show('account:work'))

    def test_off_account_card_turns_it_on(self):
        self.codex('dave', enabled=False)
        self.show('accounts:0')
        self.assertIn('⚫ dave@example.com: off', self.latest()['text'])
        self.click(3, 'Turn on dave (ChatGPT)')
        self.assertEqual(self.latest()['text'],
                         "dave@example.com (ChatGPT) is signed in but turned off, so Torii doesn't use it.")
        self.assertEqual(self.labels(), ['Turn on', 'Back'])
        self.show('account:dave')
        self.click(4, 'Turn on')
        self.assertIs(self.store.get('codex_accounts')['dave']['enabled'], True)
        self.assertIn('🟢 dave@example.com', self.latest()['text'])

    def test_account_and_remove_cards_for_each_provider(self):
        from coordinator import antigravity_accounts
        from coordinator.control_ui import _account_view, _remove_view
        self.account('cl-on', 'cl-on@example.com')
        self.account('cl-out', 'cl-out@example.com', signed_in=False)
        self.account('cl-off', 'cl-off@example.com', enabled=False)
        self.codex('cx-on', 'cx-on@example.com')
        self.codex('cx-out', 'cx-out@example.com', signed_in=False)
        self.codex('cx-off', 'cx-off@example.com', enabled=False)
        with self.store.db:
            self.store.put('antigravity_accounts', {'ag-on': {}, 'ag-out': {}, 'ag-off': {'enabled': False}})
            self.store.put('antigravity_account_status', {'ag-on': {'logged_in': True}, 'ag-off': {'logged_in': True}})
        keep = "Its folder stays on this Mac and Torii won't re-add it on its own."
        trash = 'Its profile folder goes to the Trash.'
        signed_in = 'New work moves to your other accounts. '
        signed_out = "It's signed out, so no work uses it. "

        def out(label, name, ending):
            return (f'{label} ({name}) is signed out.\nSign in with the same {name} account to bring it back. '
                    f'Its alias, history and settings stay.\nRemove takes it off this list. {ending}')

        def off(label, name):
            return f"{label} ({name}) is signed in but turned off, so Torii doesn't use it."

        expected = {
            'cl-on': (None, 'Remove cl-on@example.com from Torii? ' + signed_in + keep),
            'cl-out': (out('cl-out@example.com', 'Claude', 'Its folder stays on this Mac.'),
                       'Remove cl-out@example.com from Torii? ' + signed_out + keep),
            'cl-off': (off('cl-off@example.com', 'Claude'), 'Remove cl-off@example.com from Torii? ' + signed_in + keep),
            'cx-on': (None, 'Remove cx-on@example.com from Torii? ' + signed_in + keep),
            'cx-out': (out('cx-out', 'ChatGPT', 'Its folder stays on this Mac.'), 'Remove cx-out from Torii? ' + signed_out + keep),
            'cx-off': (off('cx-off@example.com', 'ChatGPT'), 'Remove cx-off@example.com from Torii? ' + signed_in + keep),
            'ag-on': (None, antigravity_accounts.card(self.store, 'ag-on') + '\n\nRemove ag-on from Torii? ' + signed_in + trash),
            'ag-out': (out('ag-out', 'Antigravity', trash), 'Remove ag-out from Torii? ' + signed_out + trash),
            'ag-off': (None, antigravity_accounts.card(self.store, 'ag-off') + '\n\nRemove ag-off from Torii? ' + signed_in + trash),
        }
        self.assertEqual(antigravity_accounts.card(self.store, 'ag-on'), 'Antigravity ag-on\nUsage has not been checked yet.')
        for alias, (account, remove) in expected.items():
            with self.subTest(alias=alias):
                card = _account_view(self.store, alias)
                if account is None:
                    self.assertIsNone(card)
                elif 'signed out' in account:
                    self.assertEqual(card, (account, [[('Sign in', {'op': 'account.add', 'params': {'alias': alias},
                                                                    'page': 'accounts:0', 'style': 'primary'}),
                                                       ('Remove', {'view': 'remove:' + alias})]]))
                else:
                    self.assertEqual(card, (account, [[('Turn on', {'op': 'account.enable', 'params': {'alias': alias},
                                                                    'page': 'accounts:0', 'style': 'primary'})]]))
                self.assertEqual(_remove_view(self.store, alias), (remove, [[('Remove', {
                    'op': 'account.remove', 'params': {'alias': alias}, 'page': 'accounts:0', 'style': 'danger'})]]))

    def test_worker_and_coordinator_model_presets(self):
        from coordinator.control_ui import _model_view
        for role, title, value, unset in (('worker', 'Worker model', 'opus', 'Native default'),
                                          ('coordinator', 'Coordinator model', 'service default', 'Service default')):
            with self.subTest(role=role):
                self.assertEqual(_model_view(self.store, role), (
                    f'{title}: {value}\nChoose a model or enter its ID. Your provider checks model access.',
                    [[('Opus 5.5', {'op': 'model.' + role, 'params': {'model': 'claude-opus-5-5'}, 'page': 'settings'})],
                     [('Custom model', {'input': 'model:' + role})],
                     [(unset, {'op': 'model.' + role, 'params': {'model': None}, 'page': 'settings'})]]))
        codex = [[(label, {'op': 'model.codex', 'params': {'model': model}, 'page': 'settings'}) for label, model in row]
                 for row in ((('GPT-6.3 Astra (default)', 'gpt-6.3-astra'), ('GPT-6 Luna', 'gpt-6-luna')),
                             (('GPT-6 Astra', 'gpt-6-astra'), ('GPT-6.2 Astra', 'gpt-6.2-astra')))]
        self.assertEqual(_model_view(self.store, 'codex')[1][:2], codex)
        self.assertIsNone(_model_view(self.store, 'opencode'))
        self.assertIsNone(_model_view(self.store, 'antigravity'))

    def test_banked_resets_show_as_text_without_a_button(self):
        self.codex('dave', usage_allowed=False, resets_available=2)
        self.show('accounts:0')
        self.assertIn('· 2 resets', self.latest()['text'])
        self.assertFalse(any(label.startswith('Reset') for label in self.labels()))
        self.assertFalse(self.show('reset:dave'))

    def test_typed_commands_with_arguments_render_the_top_card_with_a_hint(self):
        from coordinator.control_ui import NO_ARGUMENTS
        self.account('work')
        self.send(2, '/accounts show work')
        self.assertTrue(self.latest()['text'].startswith(
            NO_ARGUMENTS + '\n\n**Accounts** · Claude switches at 99% used; Codex switches at 99% used with auto-switch'))
        self.send(3, '/secrets rotate DEPLOY_KEY')
        self.assertTrue(self.latest()['text'].startswith(NO_ARGUMENTS + '\n\n**Secrets**'))
        self.send(4, '/projects root /x')
        self.assertTrue(self.latest()['text'].startswith(NO_ARGUMENTS + '\n\n**Projects** in '))
        self.assertEqual(self.labels(), ['New project', 'Projects folder', 'Link this topic'])
        self.send(5, '/help me')
        self.assertTrue(self.latest()['text'].startswith(NO_ARGUMENTS + '\n\nTorii runs'))
        self.send(6, '/health now')
        self.assertTrue(self.latest()['text'].startswith(NO_ARGUMENTS + '\n\n'))
        self.assertEqual(self.labels(), ['Accounts'])

    def test_help_always_shows_both_balance_sections_without_blockquotes(self):
        from coordinator.health import _codex, _subscription
        number = 2
        for configured in (False, True):
            if configured:
                self.account('work', 'work@example.com', usage={'seven_day': {'utilization': 12}})
                self.store.put('codex_accounts', {'gpt': {'config_dir': str(self.root), 'enabled': True}})
                self.store.put('codex_account_status', {'gpt': {
                    'identity': {'email': 'gpt@example.com', 'logged_in': True},
                    'observed_at': time.time(), 'usage': {'seven_day': {'utilization': 23}}}})
            for command in ('/help', '/help me'):
                with self.subTest(configured=configured, command=command):
                    self.send(number, command)
                    number += 1
                    text = self.latest()['text']
                    self.assertIn(_subscription(self.store), text)
                    self.assertIn(_codex(self.store) or '**ChatGPT left**\nNo accounts', text)
                    self.assertEqual(text.count('**Subscriptions left**'), 1)
                    self.assertEqual(text.count('**ChatGPT left**'), 1)
                    self.assertIn('/waiting - ', text)
                    rendered = markdown_to_html(text)
                    self.assertNotIn('<blockquote', rendered)
                    self.assertNotIn('<details', rendered)
                    if configured:
                        self.assertIn('work@example.com: 88%', rendered)
                        self.assertIn('gpt@example.com: 77%', rendered)

    def test_health_card_links_accounts(self):
        self.send(2, '/health')
        self.assertEqual(self.labels(), ['Accounts'])
        self.click(3, 'Accounts')
        self.assertTrue(self.latest()['text'].startswith('**Accounts**'))

    def finish_refresh(self, percent, delivery=None):
        import asyncio
        from coordinator import control_ui
        status = dict(self.store.get('account_status'))
        reset = status['work']['usage']['seven_day']['resets_at']
        status['work'] = dict(status['work'], usage={'seven_day': {'utilization': percent, 'resets_at': reset}})
        with self.store.db:
            self.store.put('account_status', status)
            self.store.put('account_status_refresh_completed', self.store.get('account_status_refresh_requested'))
        with patch.object(control_ui, 'LIVE_DELIVERY_SECONDS', delivery if delivery is not None else 15):
            asyncio.run(control_ui.refresh_cards(self.store))

    def test_accounts_card_shows_cached_lines_then_edits_in_place_after_its_refresh(self):
        self.account('work', 'work@example.com', usage={'seven_day': {'utilization': 10, 'resets_at': time.time() + 86400}})
        self.send(2, '/accounts')
        card = self.deliver()
        self.assertIn('90%', card['text'])
        requested = self.store.get('account_status_refresh_requested')
        self.assertGreater(requested, self.store.get('account_status_refresh_completed', 0) or 0)
        self.finish_refresh(55)
        edit = self.latest()
        self.assertEqual(edit['edit_message'], card['telegram_message'])
        self.assertIn('45%', edit['text'])
        self.assertNotIn('90%', edit['text'])
        self.assertEqual(self.labels(edit), self.labels(card))
        self.assertEqual(self.store.get('account_live_cards'), {})
        self.deliver(edit)
        self.click(3, 'Models ›', row=edit)
        self.assertEqual(self.store.get('control_ui:' + TOPIC)['where'], 'settings')

    def test_accounts_refresh_is_debounced_and_an_unchanged_card_is_not_edited(self):
        self.account('work', 'work@example.com', usage={'seven_day': {'utilization': 10, 'resets_at': time.time() + 86400}})
        self.send(2, '/accounts')
        requested = self.store.get('account_status_refresh_requested')
        self.send(3, '/accounts')
        self.assertEqual(self.store.get('account_status_refresh_requested'), requested)
        card = self.deliver()
        count = self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0]
        self.finish_refresh(10)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], count)
        self.assertEqual(self.latest()['id'], card['id'])

    def test_accounts_card_is_not_edited_after_the_owner_moves_on(self):
        self.account('work', 'work@example.com', usage={'seven_day': {'utilization': 10, 'resets_at': time.time() + 86400}})
        self.send(2, '/accounts')
        self.deliver()
        self.show('settings')
        moved = self.deliver()
        self.finish_refresh(55)
        self.assertEqual(self.latest()['id'], moved['id'])
        self.assertNotIn('45%', self.latest()['text'])

    def test_an_undelivered_card_is_left_alone(self):
        self.account('work', 'work@example.com', usage={'seven_day': {'utilization': 10, 'resets_at': time.time() + 86400}})
        self.send(2, '/accounts')
        card = self.latest()
        self.finish_refresh(55, delivery=0)
        self.assertEqual(self.latest()['id'], card['id'])
        self.assertEqual(self.store.get('account_live_cards'), {})

    def test_health_card_edits_in_place_after_its_refresh(self):
        self.account('work', 'work@example.com', usage={'seven_day': {'utilization': 10, 'resets_at': time.time() + 86400}})
        self.send(2, '/health')
        card = self.deliver()
        self.assertIn('90%', card['text'])
        self.finish_refresh(55)
        edit = self.latest()
        self.assertEqual(edit['edit_message'], card['telegram_message'])
        self.assertIn('45%', edit['text'])
        self.assertEqual(self.labels(edit), ['Accounts'])

    def test_projects_card_buttons_depend_on_the_topic(self):
        self.send(2, '/projects')
        self.assertEqual(self.labels(), ['New project', 'Projects folder', 'Link this topic'])
        self.assertEqual(self.action('Link this topic'), {'command': '/setup'})
        self.bind_topic()
        self.send(3, '/projects')
        self.assertEqual(self.labels(), ['New project', 'Projects folder', 'This topic ›'])
        with self.store.db:
            self.store.put('control_topic', TOPIC)
        self.send(4, '/projects')
        self.assertEqual(self.labels(), ['New project', 'Projects folder'])

    def test_projects_shows_no_link_when_the_topic_cannot_bind(self):
        self.store.task_create(TOPIC, 'Unlinked work')
        self.send(2, '/projects')
        self.assertEqual(self.labels(), ['New project', 'Projects folder'])

    def test_projects_escapes_folder_and_topic_names(self):
        root = self.projects / 'root_*[folder]*'
        root.mkdir()
        (root / 'a*b*c').mkdir()
        project = root / 'my__lib__'
        project.mkdir()
        with self.store.db:
            self.store.put('projects_root', str(root))
            self.store.bind(TOPIC, project, '*Beta* site_v2 | R&D', enabled=True)
        self.send(2, '/projects')
        self.assertEqual(markdown_to_html(self.latest()['text']), '\n'.join([
            '<b>Projects</b> in ' + str(root),
            '• a*b*c', '• my__lib__ — linked to *Beta* site_v2 | R&amp;D', '',
            'This topic: *Beta* site_v2 | R&amp;D · ' + str(project) + ' · accepting work']))
        self.show('project')
        self.assertEqual(markdown_to_html(self.latest()['text']),
                         '<b>This topic</b> · *Beta* site_v2 | R&amp;D\n' + str(project)
                         + '\nThis channel accepts work.')

    def check_new_project_form_passes_work(self, **extra):
        self.bind_topic()
        self.send(2, '/projects')
        card = self.deliver()
        self.click(3, 'New project', row=card)
        card = self.deliver()
        state = self.store.get('control_ui:' + TOPIC)
        topics = self.store.topics()
        with self.store.db:
            self.store.enqueue_report(TOPIC, 'Agent: done with the fix.')
        text = 'Thanks, please also update the README'
        self.assertEqual(self.send(9, text, **extra)[0], 'queued')
        self.assertEqual(self.store.messages_pending()[0]['text'], text)
        self.assertEqual(list(self.projects.iterdir()), [])
        self.assertEqual(self.store.get('group_projects', []), [])
        self.assertEqual(self.store.topics(), topics)
        self.assertEqual(self.store.get('control_ui:' + TOPIC), state)
        self.assertEqual(self.send(10, 'My Website',
                                   reply_to_message={'message_id': card['telegram_message']})[0], 'control')
        self.assertEqual(self.store.get('group_projects'), [
            {'name': 'My Website', 'cwd': str(self.projects / 'my-website'), 'source': TOPIC, 'release_held': False}])
        self.assertTrue((self.projects / 'my-website' / '.git').is_dir())
        page = self.latest()
        self.assertTrue(page['text'].startswith('Creating the My Website topic.\n\n**Projects** in '))
        self.assertEqual(page['edit_message'], card['telegram_message'])
        self.assertEqual(self.labels(page), ['New project', 'Projects folder', 'This topic ›'])
        self.assertIsNone(self.store.get('control_ui:' + TOPIC)['pending'])

    def test_new_project_form_passes_topic_root_reply_as_work(self):
        self.check_new_project_form_passes_work(
            reply_to_message={'message_id': 4, 'forum_topic_created': {'name': 'test'}})

    def test_new_project_form_passes_message_without_reply_as_work(self):
        self.check_new_project_form_passes_work()

    def test_new_project_creates_a_topic_and_redraws_projects(self):
        self.send(2, '/projects')
        card = self.deliver()
        self.click(3, 'New project', row=card)
        self.assertEqual(self.latest()['text'],
                         "Reply to this message with the new project's name, for example My Website. Torii makes a folder in "
                         + _plain(str(self.projects)) + ', runs git init, and opens a topic for it.')
        self.assertEqual(self.action('Cancel'), {'command': '/projects'})
        card = self.deliver()
        before = self.store.get('project_setup:' + TOPIC)
        self.send(4, 'bad/name', reply_to_message={'message_id': card['telegram_message']})
        self.assertTrue(self.latest()['text'].startswith(
            'Send a project name of 1–80 characters, without slashes. Example: My Website.\n\nReply to this message with the new'))
        self.assertEqual(self.latest()['edit_message'], card['id'] + 1000)
        self.assertEqual(self.store.get('project_setup:' + TOPIC), before)
        self.assertEqual(self.store.get('group_projects', []), [])
        card = self.deliver()
        self.send(5, 'My Website', reply_to_message={'message_id': card['telegram_message']})
        self.assertEqual([entry['name'] for entry in self.store.get('group_projects')], ['My Website'])
        self.assertTrue((self.projects / 'my-website' / '.git').is_dir())
        page = self.latest()
        self.assertTrue(page['text'].startswith('Creating the My Website topic.\n\n**Projects** in '))
        self.assertEqual(page['edit_message'], card['id'] + 1000)
        self.assertEqual(self.labels(page), ['New project', 'Projects folder', 'Link this topic'])
        self.assertIsNone(self.store.get('control_ui:' + TOPIC)['pending'])

    def test_projects_folder_runs_the_projects_root_op(self):
        other = self.root / 'elsewhere'
        other.mkdir()
        self.send(2, '/projects')
        self.click(3, 'Projects folder')
        self.assertEqual(self.action('Cancel'), {'command': '/projects'})
        card = self.deliver()
        self.send(4, str(self.root / 'missing'), reply_to_message={'message_id': card['telegram_message']})
        self.assertTrue(self.latest()['text'].startswith('That folder is unavailable.'))
        card = self.deliver()
        self.send(5, str(other), reply_to_message={'message_id': card['telegram_message']})
        self.assertEqual(self.store.get('projects_root'), str(other))
        self.assertTrue(self.latest()['text'].startswith('New projects will be created under '))
        self.assertEqual(self.labels(), ['New project', 'Projects folder', 'Link this topic'])
        self.assertEqual(self.store.get('control_ui:' + TOPIC)['where'], '/projects')

    def test_this_topic_changes_folder_with_the_topic_folder_op(self):
        self.bind_topic()
        other = self.root / 'other'
        other.mkdir()
        self.send(2, '/projects')
        self.click(3, 'This topic ›')
        self.assertEqual(self.latest()['text'], '**This topic** · Test\n' + _plain(str(self.projects))
                         + '\nThis channel accepts work.')
        self.assertEqual(self.labels(), ['Change folder', 'Open jobs', 'Back'])
        self.assertEqual(self.action('Back'), {'command': '/projects'})
        self.click(4, 'Change folder')
        self.assertEqual(self.action('Cancel'), {'view': 'project'})
        card = self.deliver()
        with patch('coordinator.control_api.call', wraps=control_api.call) as call:
            self.send(5, str(other), reply_to_message={'message_id': card['telegram_message']})
        self.assertEqual([each.args[1:3] for each in call.call_args_list],
                         [('topic.folder', {'project': str(other)})])
        self.assertEqual(self.store.topic(TOPIC)['cwd'], str(other))
        self.assertTrue(self.latest()['text'].endswith('**This topic** · Test\n' + _plain(str(other))
                                                       + '\nThis channel accepts work.'))
        self.click(6, 'Back')
        self.assertEqual(self.labels(), ['New project', 'Projects folder', 'This topic ›'])

    def test_secrets_list_marks_every_state(self):
        self.secrets()
        self.send(2, '/secrets')
        self.assertEqual(self.latest()['text'], '\n'.join([
            '**Secrets** · 5',
            '🟢 DEPLOY_KEY — filled 2026-09-21, last used 2026-09-24 by worker 88 · no jobs yet',
            '⚪ GH_TOKEN — expired, nothing stored · no jobs yet',
            '⚪ NPM_TOKEN — cancelled, previous value still stored · no jobs yet',
            '🔴 OLD_KEY — revoked · no jobs yet',
            '🟡 STRIPE_KEY — waiting for you, asked 2026-09-24 · no jobs yet',
            'Tap a name to rotate, revoke or ask again.']))
        self.assertEqual([[button['text'] for button in line] for line in self.latest()['markup']['inline_keyboard']],
                         [['DEPLOY_KEY', 'GH_TOKEN'], ['NPM_TOKEN', 'OLD_KEY'], ['STRIPE_KEY']])
        self.assertEqual(self.action('DEPLOY_KEY'), {'view': 'secret:DEPLOY_KEY'})

    def test_secrets_empty_state(self):
        self.send(2, '/secrets')
        self.assertEqual(self.latest()['text'], '**Secrets**\nNo secrets yet. When a job needs a key, its agent asks '
                                                'with an envelope card and the name shows up here.')
        self.assertIsNone(self.latest()['markup'])

    def test_sharing_lists_distinct_used_jobs_on_short_lines(self):
        from coordinator.envelopes import record_use
        self.account('fixture', 'fixture@example.com')
        self.bind_topic()
        asked = self.store.task_create(TOPIC, 'Ask', worktree=str(self.root))
        envelope = self.envelope('DEPLOY_KEY', 'filled', 1790000000, 1790000060, task=asked['id'])
        jobs = []
        for index in range(8):
            job = self.store.task_create(TOPIC, 'Use %d' % index, worktree=str(self.root))
            jobs.append({'id': job['id'], 'topic': TOPIC, 'channel': 'Test', 'number': 102 + index})
            with self.store.db:
                self.store.db.execute('UPDATE tasks SET number=? WHERE id=?', (102 + index, job['id']))
                spawned = control_api.call(self.store, 'workers.spawn', {'task': job['id'], 'kind': 'design', 'reason': 'UI design',
                    'prompt': 'Use key'}, topic=TOPIC, source='mcp')
                self.assertTrue(spawned.ok, spawned.text)
                record_use(self.store, [(envelope, 'DEPLOY_KEY')], spawned.data['worker'])
                record_use(self.store, [(envelope, 'DEPLOY_KEY')], spawned.data['worker'])
                self.store.db.execute("UPDATE envelope_events SET created=? WHERE event='use' AND worker=?",
                                      (1790000100 + index, spawned.data['worker']))
        with self.store.db:
            self.store.envelope_event(envelope, 'DEPLOY_KEY', 'use', source='intake:readback')
        shared = control_api.call(self.store, 'secret.list', source='mcp')
        self.assertEqual(shared.data[0]['jobs'], list(reversed(jobs)))
        self.assertEqual(shared.data[0]['task'], asked['id'])
        summary = 'Test job 109, Test job 108, Test job 107 (+5 more)'
        self.assertIn(', ' + summary, shared.text)
        self.assertEqual(len(shared.text.splitlines()), 1)
        self.assertLess(len(shared.text), 250)
        self.show('secrets:0')
        line, = [line for line in self.latest()['text'].splitlines() if 'DEPLOY_KEY' in line]
        self.assertIn(' · ' + summary, line)
        self.assertLess(len(line), 170)
        self.show('secret:DEPLOY_KEY')
        self.assertIn('For: Codex workers · job %d' % asked['number'], self.latest()['text'])
        self.assertIn('Jobs: ' + summary, self.latest()['text'])

    def test_secrets_paginate_eight_names(self):
        for number in range(9):
            self.envelope('KEY_%d' % number, 'expired')
        self.show('secrets:0')
        self.assertEqual(self.labels(), ['KEY_%d' % number for number in range(8)] + ['Next ›'])
        self.click(3, 'Next ›')
        self.assertEqual(self.labels(), ['KEY_8', '‹ Previous'])
        self.assertNotIn('Back', self.labels())

    def test_eighty_secrets_clip_on_whole_lines(self):
        for number in range(80):
            self.envelope('SECRET_NUMBER_%02d_%s' % (number, 'X' * 30), 'filled', filled=time.time())
        self.show('secrets:0')
        text = self.latest()['text']
        self.assertLessEqual(len(text), 4000)
        lines = text.split('\n')
        self.assertEqual(lines[-1], 'Tap a name to rotate, revoke or ask again.')
        self.assertRegex(lines[-2], r'\A…and \d+ more\.\Z')

    def test_filled_secret_card_rotates_in_this_topic_and_confirms_revoke(self):
        self.bind_topic()
        task = self.store.task_create(TOPIC, 'Deploy')
        with self.store.db:
            self.store.put('bot_username', 'torii_test_bot')
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd) VALUES ('-10042:9',-10042,9,'Other','')")
        start = 1790000000
        stored = self.envelope('DEPLOY_KEY', 'filled', start, start + 60, task=task['id'], topic='-10042:9')
        with self.store.db:
            self.store.envelope_event(stored, 'DEPLOY_KEY', 'use', source='worker:88')
            self.store.db.execute("UPDATE envelope_events SET created=? WHERE event='use'", (start + 3 * 86400,))
        self.show('secret:DEPLOY_KEY')
        self.assertEqual(self.latest()['text'], '**DEPLOY_KEY** · filled\nLength 51 · fingerprint 3f9a · filled '
                                                '2026-09-21\nFor: Codex workers · job %d\nJobs: no jobs yet\nLast use: 2026-09-24 by '
                                                'worker 88' % task['number'])
        self.assertEqual(self.labels(), ['Rotate', 'Revoke', 'Back'])
        self.assertEqual(self.action('Rotate'), {'op': 'secret.rotate', 'params': {'name': 'DEPLOY_KEY', 'topic': TOPIC},
                                                 'page': 'secret:DEPLOY_KEY'})
        self.assertEqual(self.action('Back'), {'view': 'secrets:0'})
        self.click(3, 'Revoke')
        self.assertEqual(self.latest()['text'], 'Revoke DEPLOY_KEY? This deletes the stored value. Workers already '
                                                'running keep their copy until they exit.')
        self.assertEqual(self.labels(), ['Revoke', 'Back'])
        self.assertEqual(self.latest()['markup']['inline_keyboard'][0][0]['style'], 'danger')
        self.assertEqual(self.action('Back'), {'view': 'secret:DEPLOY_KEY'})
        self.assertEqual(self.click(4, 'Revoke'), 'control_callback')
        self.assertTrue(self.latest()['text'].startswith('Queued for the running service.\n\n**DEPLOY_KEY** · filled'))
        self.assertEqual(self.latest()['markup']['inline_keyboard'][0], [{'text': '✓ Revoke', 'disabled': {}}])
        self.assertEqual(self.labels(), ['✓ Revoke', 'Rotate', 'Revoke', 'Back'])
        request = self.store.db.execute('SELECT op,params FROM service_requests').fetchone()
        self.assertEqual((request['op'], json.loads(request['params'])), ('secret.revoke', {'name': 'DEPLOY_KEY'}))
        self.assertEqual(self.click(5, 'Rotate'), 'control_callback')
        latest = self.store.db.execute('SELECT topic,state FROM envelopes ORDER BY id DESC LIMIT 1').fetchone()
        self.assertEqual((latest['topic'], latest['state']), (TOPIC, 'armed'))
        self.assertTrue(self.latest()['text'].startswith('Envelope for DEPLOY_KEY posted again.'))
        self.assertIn('Its envelope card is waiting in Test.', self.latest()['text'])
        self.assertEqual(self.labels(), ['Back'])

    def test_closed_secret_cards_offer_ask_again(self):
        self.secrets()
        self.show('secret:NPM_TOKEN')
        self.assertEqual(self.labels(), ['Ask again', 'Revoke', 'Back'])
        self.assertEqual(self.latest()['text'], '**NPM_TOKEN** · cancelled\nFor: Codex workers · any job\nJobs: no jobs yet')
        self.show('secret:GH_TOKEN')
        self.assertEqual(self.labels(), ['Ask again', 'Back'])
        self.assertFalse(self.show('revoke:GH_TOKEN'))
        self.show('secret:OLD_KEY')
        self.assertEqual(self.labels(), ['Ask again', 'Back'])
        self.assertFalse(self.show('revoke:OLD_KEY'))
        self.show('secret:STRIPE_KEY')
        self.assertEqual(self.labels(), ['Back'])
        self.assertIn('Its envelope card is waiting in Unbound project.', self.latest()['text'])
        for name in ('secret:lower', 'secret:MISSING_KEY', 'secret:PATH'):
            self.assertFalse(self.show(name), name)

    def test_revoke_in_pair_only_mode_shows_the_refusal(self):
        self.secrets()
        with self.store.db:
            self.store.put('pair_only', True)
        self.show('revoke:DEPLOY_KEY')
        self.click(3, 'Revoke')
        self.assertTrue(self.latest()['text'].startswith('The service runs in pair-only mode'))
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM service_requests').fetchone())

    def test_signin_retry_keeps_the_target(self):
        from coordinator.signin import CODEX_RETRY_DATA, RETRY_DATA, RETRY_KEY
        self.bind_topic()
        self.account('carol', 'carol@example.com', signed_in=False)
        with self.store.db:
            self.store.put('bot_username', 'torii_test_bot')
            self.store.put(RETRY_KEY, {'provider': 'claude', 'target': 'carol'})
        outcome = self.store.accept({'update_id': 2, 'callback_query': {
            'id': '2', 'from': {'id': 7}, 'data': RETRY_DATA,
            'message': {'message_id': 50, 'message_thread_id': 4, 'chat': {'id': -10042, 'type': 'supergroup'}}}})
        self.assertEqual(outcome, 'control_callback')
        record = self.store.get('account_signin')
        self.assertEqual((record['target'], record.get('provider')), ('carol', None))
        self.assertTrue(self.latest()['text'].startswith('Starting Claude sign-in.'))
        with self.store.db:
            self.store.put('account_signin', None)
            self.store.put(RETRY_KEY, {'provider': 'claude', 'target': 'carol'})
        self.store.accept({'update_id': 3, 'callback_query': {
            'id': '3', 'from': {'id': 7}, 'data': CODEX_RETRY_DATA,
            'message': {'message_id': 51, 'message_thread_id': 4, 'chat': {'id': -10042, 'type': 'supergroup'}}}})
        record = self.store.get('account_signin')
        self.assertEqual((record['target'], record['provider']), (None, 'codex'))

    def test_every_callback_fits_telegram(self):
        self.owner_accounts()
        self.secrets()
        self.bind_topic()
        for number in range(12):
            self.account('gone%02d' % number, 'gone-%02d-%s@example.com' % (number, 'y' * 50), signed_in=False)
        with self.store.db:
            self.store.put('codex_auto_switch', False)
        names = ['accounts:0', 'accounts:1', 'account:work', 'remove:work', 'account:chatgpt-team', 'remove:chatgpt-personal',
                 'settings', 'model:worker', 'model:codex', 'model:coordinator', 'policy', 'project', 'jobs',
                 'secrets:0', 'secret:DEPLOY_KEY', 'secret:NPM_TOKEN', 'secret:STRIPE_KEY', 'revoke:DEPLOY_KEY']
        for name in names:
            self.assertTrue(self.show(name), name)
            buttons = [button for line in self.latest()['markup']['inline_keyboard'] for button in line]
            self.assertTrue(buttons, name)
            for button in buttons:
                self.assertLessEqual(len(button['text']), 40, (name, button))
                if 'callback_data' in button:
                    self.assertLessEqual(len(button['callback_data'].encode()), 64, (name, button))
                else:
                    self.assertTrue(button['url'].startswith('https://'), name)
        self.send(2, '/projects')
        self.assertTrue(all(len(button['callback_data'].encode()) <= 64
                            for line in self.latest()['markup']['inline_keyboard'] for button in line))

    def test_account_menu_has_no_selection_or_rename_controls(self):
        from coordinator.control_api import find
        self.account('work')
        self.send(2, '/setup')
        self.click(3, 'Accounts')
        self.assertNotIn('Choose accounts automatically', self.labels())
        self.assertIsNone(find('account.select'))
        self.assertIsNone(find('account.rename'))
        self.assertFalse(self.store.get('account_selection'))


class ControlUIPollTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def test_poll_batch_with_damaged_status_markup_advances_offset_and_runs_ping(self):
        class Drained(Exception):
            pass

        damaged = ('{', '[]', 'null', '{"inline_keyboard": "bad"}', '{"inline_keyboard": ["bad", [123]]}')
        for index, markup in enumerate(damaged):
            with self.subTest(markup=markup):
                message_id = 400 + index
                base = 700 + index * 2
                with self.store.db:
                    card = self.store.enqueue_report(TOPIC, 'Old status', kind='status',
                                                     reply_markup={'inline_keyboard': []})
                self.store.delivered(card, message_id)
                with self.store.db:
                    self.store.db.execute('UPDATE outbox SET reply_markup=? WHERE id=?', (markup, card))
                    self.store.put('offset', base)
                batch = [owner_update(base, 'ordinary reply', reply=message_id), owner_update(base + 1, '/ping')]

                async def poll(offset, current=batch):
                    pending = [item for item in current if item['update_id'] >= offset]
                    if not pending:
                        raise Drained
                    return pending

                self.telegram.updates = poll
                with self.assertRaises(Drained):
                    await self.service.poll()
                accepted = [row[0] for row in self.store.db.execute(
                    'SELECT id FROM updates WHERE id>=? ORDER BY id', (base,))]
                self.assertEqual((self.store.get('offset'), accepted), (base + 2, [base, base + 1]))
                ping_reply = self.store.db.execute(
                    'SELECT text FROM outbox WHERE reply_to=? ORDER BY id DESC LIMIT 1', (base + 1,)).fetchone()
                self.assertIsNotNone(ping_reply)
                self.assertEqual(ping_reply['text'], 'Bridge received your message. No agent was started.')
        self.assertNotIn('This form has expired. Open the command again.',
                         [row[0] for row in self.store.db.execute('SELECT text FROM outbox')])
