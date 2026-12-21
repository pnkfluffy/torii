import asyncio
import base64
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

from coordinator import control_api, envelopes, mcp
from coordinator.account_status import collect_status
from coordinator.service import Service
from coordinator.store import Store
from coordinator.telegram import TelegramError
from coordinator.vault import FileVault, vault_from_environment
from tests.support import (FakeVault, finish_background_tasks, isolate_shared_mcp_home, restart_backup_bytes,
                           stop_test_hosts)


TOPIC = '-10042:4'
OWNER = 7
GROUP = -10042
BOT = 'torii_test_bot'
VALUE = 'FAKE-ENVELOPE-VALUE-0123456789'


class FakeTelegram:
    def __init__(self):
        self.calls = []
        self.failures = {}
        self.date = 1800000000

    async def call(self, method, **params):
        self.calls.append((method, params))
        failure = self.failures.get(method)
        if failure:
            error = failure.pop(0)
            if not failure:
                del self.failures[method]
            raise error
        if method == 'getMe':
            return {'id': 1, 'username': BOT}
        if method == 'sendMessage':
            return {'message_id': 5000 + len(self.calls), 'date': self.date}
        return True

    async def send(self, row):
        self.calls.append(('send', dict(row)))
        return {'message_id': row.get('edit_message') or 5000 + row['id'], 'date': self.date}


class EnvelopeFixture(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(stop_test_hosts, self.root)
        self.store = Store(self.root / 'state')
        self.vault = FakeVault()
        self.store.vault = self.vault
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES (?,?,?,?,?,1)''', (TOPIC, GROUP, 4, 'Torii', str(self.root)))
            self.store.put('owner', OWNER)
            self.store.put('group', GROUP)
            self.store.put('bot_username', BOT)

    def tearDown(self):
        self.store.close()

    def call(self, op, **params):
        with self.store.db:
            return control_api.call(self.store, op, params, topic=TOPIC, source='mcp')

    def ask(self, name='GITHUB_TOKEN', **extra):
        params = dict(name=name, reason='Push the release branch', consumer='release worker')
        params.update(extra)
        return self.call('secret.ask', **params)

    def envelope(self, name='GITHUB_TOKEN'):
        return dict(self.store.db.execute('SELECT * FROM envelopes WHERE name=? ORDER BY id DESC LIMIT 1',
                                          (name,)).fetchone())

    def outbox(self, row_id):
        row = dict(self.store.db.execute('SELECT * FROM outbox WHERE id=?', (row_id,)).fetchone())
        row['markup'] = json.loads(row['reply_markup']) if row['reply_markup'] else None
        return row

    def count(self, table):
        return self.store.db.execute('SELECT count(*) FROM ' + table).fetchone()[0]

    def events(self):
        return [tuple(row) for row in self.store.db.execute('SELECT event,reason,source FROM envelope_events ORDER BY id')]

    def click_cancel(self, number, envelope, user=OWNER):
        return self.store.accept({'update_id': number, 'callback_query': {
            'id': str(number), 'from': {'id': user}, 'data': 'envelope:%d:cancel' % envelope['id'],
            'message': {'message_id': 900, 'message_thread_id': 4, 'chat': {'id': GROUP, 'type': 'supergroup'}}}})


class AskTests(EnvelopeFixture):

    def test_ask_posts_one_armed_card_without_a_token(self):
        result = self.ask()
        self.assertTrue(result.ok, result.text)
        envelope = self.envelope()
        self.assertEqual(result.data, {'envelope': envelope['id'], 'name': 'GITHUB_TOKEN'})
        self.assertEqual(self.count('outbox'), 1)
        card = self.outbox(envelope['card_outbox'])
        self.assertEqual(card['markup']['inline_keyboard'], [
            [{'text': 'Fill privately', 'url': 'https://t.me/' + BOT}],
            [{'text': 'Cancel', 'callback_data': 'envelope:%d:cancel' % envelope['id']}]])
        self.assertIsNone(envelope['token_hash'])
        self.assertEqual((envelope['state'], envelope['chat']), ('armed', OWNER))
        self.assertAlmostEqual(envelope['expires'] - envelope['armed_at'], 86400)
        self.assertEqual(self.events(), [('ask', None, 'mcp'), ('arm', None, 'direct_prompt')])
        self.assertEqual(card['text'], 'Envelope: GITHUB_TOKEN\nWhy: Push the release branch\n'
                         'Torii has never stored a value under this name.\n'
                         'Used by: release worker\nJob: any job\n'
                         'Reply to this message with the value. Torii deletes your reply at once.\n'
                         'Anyone in this group can see your reply before Torii deletes it.\n'
                         'Or tap Fill privately and reply to the prompt there. The ask closes in 24 hours.')
        self.assertEqual(self.vault.calls, [])

    def test_ask_names_its_task(self):
        task = self.store.task_create(TOPIC, 'Release')
        self.ask(task=task['id'])
        self.assertIn('Job: 1 Release', self.outbox(self.envelope()['card_outbox'])['text'])

    def test_second_live_ask_for_a_name_is_refused_without_changes(self):
        self.ask()
        before = [self.count(table) for table in ('envelopes', 'envelope_events', 'outbox')]
        result = self.ask()
        self.assertEqual(result.state, 'refused')
        self.assertIn('already open', result.text)
        self.assertEqual([self.count(table) for table in ('envelopes', 'envelope_events', 'outbox')], before)

    def test_invalid_and_reserved_names_are_refused_before_the_handler(self):
        for name in ('PATH', 'ANTHROPIC_API_KEY', 'lower', 'A', 'GIT_DIR', 'NODE_OPTIONS', 'SSL_CERT_DIR',
                     'TORII_VAULT_KEY_FILE', 'CLAUDE_CONFIG_DIR', 'BOT_TOKEN', 'X' * 65, 'HAS-DASH'):
            result = self.ask(name)
            self.assertEqual(result.state, 'refused', name)
            self.assertIn('secret name', result.text)
        self.assertEqual(self.count('envelopes'), 0)

    def test_a_name_set_in_the_service_environment_is_refused(self):
        with patch.dict(os.environ, {'DEPLOY_TOKEN': 'x'}):
            result = self.ask('DEPLOY_TOKEN')
        self.assertEqual(result.state, 'refused')
        self.assertIn('service environment', result.text)
        self.assertEqual(self.count('envelopes'), 0)

    def test_ask_before_bot_identity_or_for_unknown_task_is_refused(self):
        with self.store.db:
            self.store.put('bot_username', None)
        self.assertIn('bot identity', self.ask().text)
        with self.store.db:
            self.store.put('bot_username', BOT)
        self.assertEqual(self.ask(task=99).text, 'Unknown job.')
        self.assertEqual(self.count('envelopes'), 0)

    def test_mcp_schema_constrains_secret_names(self):
        tool = next(tool for tool in mcp.tools_list() if tool['name'] == 'secret_ask')
        self.assertEqual(tool['inputSchema']['properties']['name']['pattern'], '^[A-Z][A-Z0-9_]{1,63}$')
        self.assertEqual(tool['inputSchema']['properties']['confirm']['type'], 'boolean')
        self.assertEqual(set(tool['inputSchema']['required']), {'topic', 'name', 'reason', 'consumer'})


class CancelAndExpiryTests(EnvelopeFixture):
    def test_owner_cancel_closes_the_card_and_removes_its_buttons(self):
        self.ask()
        envelope = self.envelope()
        original = envelope['card_outbox']
        self.store.delivered(original, 900)
        self.assertEqual(self.click_cancel(1, envelope), 'envelope_cancel')
        closed = self.envelope()
        self.assertEqual(closed['state'], 'cancelled')
        self.assertEqual(closed['token_hash'], envelope['token_hash'])
        self.assertIsNone(self.outbox(original)['reply_markup'])
        edit = self.outbox(closed['card_outbox'])
        self.assertEqual((edit['edit_message'], edit['markup'], edit['text']),
                         (900, None, 'Envelope: GITHUB_TOKEN\nCancelled.'))
        self.assertEqual(self.events()[-1], ('cancel', None, 'button'))
        self.assertEqual(self.click_cancel(2, envelope), 'envelope_closed')

    def test_cancel_from_another_user_changes_nothing(self):
        self.ask()
        envelope = self.envelope()
        self.assertEqual(self.click_cancel(1, envelope, user=99), 'unauthorized')
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertEqual(self.count('outbox'), 1)

    def test_setup_menu_does_not_invalidate_the_card(self):
        from coordinator.controls import handle_control
        self.ask()
        envelope = self.envelope()
        with self.store.db:
            handle_control(self.store, TOPIC, 2, '/setup')
        self.assertEqual(self.click_cancel(3, envelope), 'envelope_cancel')
        self.assertEqual(self.envelope()['state'], 'cancelled')

    def test_sweep_expires_live_envelopes_and_clears_the_link(self):
        self.ask()
        envelope = self.envelope()
        with self.store.db:
            self.assertEqual(envelopes.sweep(self.store, envelope['expires'] - 1), 0)
            self.assertEqual(envelopes.sweep(self.store, envelope['expires'] + 1), 1)
        expired = self.envelope()
        self.assertEqual(expired['state'], 'expired')
        self.assertIsNone(self.outbox(envelope['card_outbox'])['reply_markup'])
        self.assertIn('Expired', self.outbox(expired['card_outbox'])['text'])
        self.assertEqual(self.events()[-1], ('expire', None, 'sweep'))

    def click_again(self, number, envelope, user=OWNER, bot=False, chat=GROUP):
        return self.store.accept({'update_id': number, 'callback_query': {
            'id': str(number), 'from': {'id': user, 'is_bot': bot},
            'data': 'envelope:%d:again' % envelope['id'],
            'message': {'message_id': 900, 'message_thread_id': 4,
                        'chat': {'id': chat, 'type': 'supergroup'}}}})

    def expire_card(self, name='GITHUB_TOKEN'):
        envelope = self.envelope(name)
        with self.store.db:
            self.store.db.execute('UPDATE envelopes SET expires=created-1 WHERE id=?', (envelope['id'],))
            envelopes.sweep(self.store)
        return self.envelope(name)

    def test_F4_expired_card_asks_once_with_the_same_metadata(self):
        task = self.store.task_create(TOPIC, 'Release')
        number = 1
        name = 'GITHUB_TOKEN'
        self.ask(name, task=task['id'])
        self.store.delivered(self.envelope(name)['card_outbox'], 900)
        old = self.expire_card(name)
        card = self.outbox(old['card_outbox'])
        self.assertEqual((card['text'], card['markup'], card['edit_message']),
                         ('Envelope: ' + name + '\nExpired. Tap Ask again to request it again.',
                          {'inline_keyboard': [[{'text': 'Ask again',
                                                'callback_data': 'envelope:%d:again' % old['id']}]]}, 900))
        before = self.count('envelopes')
        self.assertEqual(self.click_again(number * 10, old), 'envelope_again')
        self.assertEqual(self.count('envelopes'), before + 1)
        fresh = self.envelope(name)
        self.assertNotEqual(fresh['id'], old['id'])
        for key in ('name', 'reason', 'consumer', 'task', 'topic'):
            self.assertEqual(fresh[key], old[key], key)
        new_card = self.outbox(fresh['card_outbox'])
        self.assertIsNone(new_card['edit_message'])
        self.assertIn('Envelope: ' + name, new_card['text'])
        old = dict(self.store.db.execute('SELECT * FROM envelopes WHERE id=?', (old['id'],)).fetchone())
        edit = self.outbox(old['card_outbox'])
        self.assertEqual((edit['text'], edit['markup'], edit['edit_message']),
                         ('Envelope: ' + name + '\nExpired. Asked again.', None, 900))
        self.assertIn(('ask', None, 'button'), self.events())
        self.assert_inert_again(number * 10 + 1, old)
        self.assertEqual(self.count('envelopes'), before + 1)
        with self.store.db:
            envelopes.cancel(self.store, fresh['id'], 'button')

    def assert_inert_again(self, number, envelope, **sender):
        tables = ('envelopes', 'outbox', 'envelope_events', 'envelope_effects', 'settings')
        before = {t: [tuple(r) for r in self.store.db.execute('SELECT * FROM ' + t)] for t in tables}
        self.assertIn(self.click_again(number, envelope, **sender), ('envelope_closed', 'unauthorized'))
        after = {t: [tuple(r) for r in self.store.db.execute('SELECT * FROM ' + t)] for t in tables}
        before['settings'] = [r for r in before['settings'] if r[0] != 'offset']
        after['settings'] = [r for r in after['settings'] if r[0] != 'offset']
        self.assertEqual(after, before)

    def assert_stale_again(self, number, envelope):
        tables = ('envelopes', 'outbox', 'envelope_events', 'envelope_effects', 'settings')
        before = {t: [dict(r) for r in self.store.db.execute('SELECT * FROM ' + t)] for t in tables}
        self.assertEqual(self.click_again(number, envelope), 'envelope_closed')
        current = dict(self.store.db.execute('SELECT * FROM envelopes WHERE id=?', (envelope['id'],)).fetchone())
        edit = self.outbox(current['card_outbox'])
        self.assertEqual((edit['text'], edit['markup'], edit['edit_message']),
                         ('Envelope: ' + envelope['name'] + '\nExpired. Asked again.', None,
                          envelopes.card_message(self.store, envelope['card_outbox'])))
        for row in before['envelopes']:
            if row['id'] == envelope['id']:
                row['card_outbox'] = current['card_outbox']
        for row in before['outbox']:
            if row['id'] == envelope['card_outbox']:
                row['reply_markup'] = None
        after = {t: [dict(r) for r in self.store.db.execute('SELECT * FROM ' + t)] for t in tables}
        self.assertEqual(after['outbox'].pop()['id'], current['card_outbox'])
        for snapshot in (before, after):
            snapshot['settings'] = [r for r in snapshot['settings'] if r['key'] != 'offset']
        self.assertEqual(after, before)
        self.assert_inert_again(number + 1, current)

    def test_review_F3_stale_expired_cards_acknowledge_a_newer_ask(self):
        self.ask()
        first = self.expire_card()
        self.ask()
        latest = self.expire_card()
        self.assert_stale_again(1, first)
        self.ask()
        self.assert_stale_again(3, latest)

    def test_review_F3_agent_rotation_retires_the_expired_button(self):
        self.ask()
        self.store.delivered(self.envelope()['card_outbox'], 900)
        old = self.expire_card()
        self.assertTrue(self.call('secret.rotate', name=old['name']).ok)
        self.assert_stale_again(1, old)

    def test_F4_cancelled_and_live_cards_are_inert(self):
        self.ask()
        cancelled = self.envelope()
        with self.store.db:
            envelopes.cancel(self.store, cancelled['id'], 'button')
        self.assert_inert_again(2, cancelled)
        self.ask()
        self.assert_inert_again(3, self.envelope())

    def test_F4_live_name_guard_runs_before_ask_even_when_latest_is_expired(self):
        self.ask()
        old = self.expire_card()
        self.ask()
        latest = self.expire_card()
        with self.store.db:
            self.store.db.execute("UPDATE envelopes SET state='open',expires=? WHERE id=?",
                                  (time.time() + 600, old['id']))
        self.assert_stale_again(1, latest)

    def test_F4_other_users_bots_and_chats_send_nothing(self):
        self.ask()
        old = self.expire_card()
        for number, sender in enumerate(({'user': 99}, {'bot': True}, {'chat': GROUP - 1}), 1):
            with self.subTest(sender=sender):
                self.assert_inert_again(number, old, **sender)

    def test_F4_again_prompts_the_fresh_ask_beside_the_others(self):
        self.ask()
        self.ask('NPM_TOKEN')
        old = self.expire_card()
        self.assertEqual(self.click_again(1, old), 'envelope_again')
        self.assertEqual((self.envelope()['state'], self.envelope('NPM_TOKEN')['state']), ('armed', 'armed'))
        replies = [r[0] for r in self.store.db.execute("SELECT text FROM envelope_effects WHERE kind='reply' ORDER BY id")]
        self.assertTrue(replies[-1].startswith('Envelope: GITHUB_TOKEN\n'), replies[-1])
        self.assertEqual(sum(text.startswith('Envelope: NPM_TOKEN\n') for text in replies), 1)

    def test_review_B1_again_with_a_waiter_posts_only_the_tracked_card(self):
        self.ask()
        self.ask('NPM_TOKEN')
        for row in self.store.db.execute('SELECT id FROM outbox WHERE delivered=0').fetchall():
            self.store.delivered(row['id'], 5000 + row['id'])
        old = self.expire_card()
        for row in self.store.db.execute('SELECT id FROM outbox WHERE delivered=0').fetchall():
            self.store.delivered(row['id'], 5000 + row['id'])
        mark = self.store.db.execute('SELECT max(id) FROM outbox').fetchone()[0]
        self.assertEqual(self.click_again(1, old), 'envelope_again')
        fresh = self.envelope()
        posts = self.store.db.execute('''SELECT id FROM outbox WHERE id>? AND edit_message IS NULL
            AND text LIKE 'Envelope: GITHUB_TOKEN%' ORDER BY id''', (mark,)).fetchall()
        self.assertEqual([row['id'] for row in posts], [fresh['card_outbox']])
        card = self.outbox(fresh['card_outbox'])
        self.assertEqual(card['text'], 'Envelope: GITHUB_TOKEN\nWhy: Push the release branch\n'
                         'An earlier request for this name expired without a value.\n'
                         'Used by: release worker\nJob: any job\n'
                         'Reply to this message with the value. Torii deletes your reply at once.\n'
                         'Anyone in this group can see your reply before Torii deletes it.\n'
                         'Or tap Fill privately and reply to the prompt there. The ask closes in 24 hours.')
        self.assertEqual(card['markup'], {'inline_keyboard': [
            [{'text': 'Fill privately', 'url': 'https://t.me/' + BOT}],
            [{'text': 'Cancel', 'callback_data': 'envelope:%d:cancel' % fresh['id']}]]})

    def test_review_F1_refused_again_is_answered_recorded_and_does_not_stop_polling(self):
        self.ask()
        self.ask('NPM_TOKEN')
        old = self.expire_card()
        telegram = FakeTelegram()
        service = Service(self.store, telegram, object(), self.root, vault=self.vault)
        tables = ('envelopes', 'outbox', 'envelope_events', 'envelope_effects', 'settings')
        before = {t: [tuple(r) for r in self.store.db.execute('SELECT * FROM ' + t)] for t in tables}
        update = {'update_id': 41, 'callback_query': {
            'id': 'q41', 'from': {'id': OWNER, 'is_bot': False}, 'data': 'envelope:%d:again' % old['id'],
            'message': {'message_id': 900, 'message_thread_id': 4,
                        'chat': {'id': GROUP, 'type': 'supergroup'}}}}
        offsets = []

        async def updates(offset):
            offsets.append(offset)
            if len(offsets) == 3:
                raise asyncio.CancelledError()
            return [update] if offset <= update['update_id'] else []

        telegram.updates = updates
        service.task_restart_limit = 0
        with patch.dict(os.environ, {'GITHUB_TOKEN': 'synthetic-environment-fixture'}):
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(asyncio.wait_for(service.supervise('poll', service.poll), 5))
        self.assertEqual(offsets, [0, 42, 42])
        self.assertIsNotNone(self.store.db.execute('SELECT 1 FROM updates WHERE id=41').fetchone())
        self.assertEqual(self.store.get('offset'), 42)
        self.assertEqual(telegram.calls, [('answerCallbackQuery', {
            'callback_query_id': 'q41',
            'text': 'GITHUB_TOKEN is set in the service environment. Choose another name.'})])
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM problems WHERE code='loop-crashed'").fetchone()[0], 0)
        after = {t: [tuple(r) for r in self.store.db.execute('SELECT * FROM ' + t)] for t in tables}
        for snapshot in (before, after):
            snapshot['settings'] = [r for r in snapshot['settings'] if r[0] != 'offset']
        self.assertEqual(after, before)


class ServiceWiringTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.addCleanup(self.temp.cleanup)
        self.addCleanup(stop_test_hosts, self.root)
        self.store = Store(self.root / 'state')
        self.telegram = FakeTelegram()

    async def asyncTearDown(self):
        self.store.close()

    def service(self, vault=None):
        async def factory(*args, **kwargs):
            raise AssertionError('no session in this test')
        return Service(self.store, self.telegram, object(), self.root, session_factory=factory, vault=vault)

    async def test_envelopes_loop_confirms_bot_identity_and_retries_after_failure(self):
        service = self.service()
        self.telegram.failures['getMe'] = [TelegramError('network-or-invalid-response')]
        await service.envelopes_once()
        self.assertIsNone(self.store.get('bot_username'))
        self.assertFalse(self.store.db.in_transaction)
        await service.envelopes_once()
        self.assertEqual([call[0] for call in self.telegram.calls], ['getMe'])
        service.bot_identity_retry = 0
        await service.envelopes_once()
        self.assertEqual(self.store.get('bot_username'), BOT)
        await service.envelopes_once()
        self.assertEqual([call[0] for call in self.telegram.calls], ['getMe', 'getMe'])
        self.assertIn(('envelopes', service.envelopes), service.supervised())
        pair_only = Service(self.store, self.telegram, object(), self.root, pair_only=True)
        self.assertIn('envelopes', [name for name, _ in pair_only.supervised()])

    async def test_service_passes_its_vault_to_the_store_and_workers(self):
        vault = FakeVault()
        service = self.service(vault)
        self.assertIs(self.store.vault, vault)
        self.assertIs(service.workers.vault, vault)
        self.assertIsNone(Store(self.root / 'other').vault)

    async def test_vault_key_variables_leave_the_service_environment(self):
        key = self.root / 'master.key'
        key.write_text(bytes(range(32)).hex())
        key.chmod(0o600)
        binary = self.root / 'fake-claude'
        seen = self.root / 'environment.json'
        binary.write_text('#!/usr/bin/env python3\nimport json,os\n'
                          'open(%r,"w").write(json.dumps(sorted(os.environ)))\nprint("{}")\n' % str(seen))
        binary.chmod(0o700)
        with patch.dict(os.environ, {'TORII_VAULT_KEY_FILE': str(key), 'TORII_VAULT_KEY': 'ignored'}):
            vault = vault_from_environment(self.root / 'state')
            self.assertNotIn('TORII_VAULT_KEY_FILE', os.environ)
            self.assertNotIn('TORII_VAULT_KEY', os.environ)
            await collect_status({'config_dir': str(self.root)}, binary=str(binary), timeout=10)
        names = json.loads(seen.read_text())
        self.assertNotIn('TORII_VAULT_KEY_FILE', names)
        self.assertNotIn('TORII_VAULT_KEY', names)
        self.assertIsInstance(vault, FileVault)
        self.assertEqual(vault.master(), bytes(range(32)))
        self.assertFalse((self.root / 'state' / 'envelope').exists())


def private(update_id, text=None, user=OWNER, chat=None, **extra):
    message = {'message_id': 100 + update_id, 'from': {'id': user, 'is_bot': False},
               'chat': {'id': user if chat is None else chat, 'type': 'private'}, **extra}
    if text is not None:
        message['text'] = text
    return {'update_id': update_id, 'message': message}


class IntakeFixture(EnvelopeFixture):
    def setUp(self):
        super().setUp()
        self.telegram = FakeTelegram()

    def run_effects(self):
        asyncio.run(envelopes.run_effects(self.store, self.telegram))

    def effects(self):
        return [tuple(row) for row in self.store.db.execute(
            'SELECT kind,chat,message,text,state FROM envelope_effects ORDER BY id')]

    def replies(self):
        return [row[3] for row in self.effects() if row[0] == 'reply']

    def deletes(self):
        return [row[2] for row in self.effects() if row[0] == 'delete']

    def armed(self, name='GITHUB_TOKEN'):
        self.ask(name)
        self.run_effects()
        self.assertEqual(self.envelope(name)['state'], 'armed')

    def dated_private(self, number, text=None, **extra):
        return private(number, text, date=self.telegram.date + 1, **extra)

    def assert_value_absent(self, value=VALUE):
        for (table,) in self.store.db.execute("SELECT name FROM sqlite_master WHERE type='table'"):
            for row in self.store.db.execute('SELECT * FROM "' + table + '"'):
                self.assertNotIn(value, json.dumps(list(row), default=str), table)


class IntakeTests(IntakeFixture):
    def test_owner_fills_an_envelope_privately(self):
        value = 'FAKE-ENVELOPE-VALUE-0123456789-abcdefghi'
        self.assertEqual(len(value), 40)
        task = self.store.task_create(TOPIC, 'Release')
        self.ask(task=task['id'])
        self.run_effects()
        armed = self.envelope()
        self.assertEqual((armed['state'], armed['chat']), ('armed', OWNER))
        self.assertEqual(self.outbox(armed['card_outbox'])['markup']['inline_keyboard'][0][0],
                         {'text': 'Fill privately', 'url': 'https://t.me/' + BOT})
        self.assertEqual(self.store.accept(self.dated_private(2, value)), 'envelope_fill')
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': value})
        fingerprint = self.vault.fingerprint(value)
        filled = self.envelope()
        self.assertEqual((filled['state'], filled['length'], filled['fingerprint']), ('filled', 40, fingerprint))
        self.assertEqual(self.deletes(), [102])
        self.assertEqual(self.replies()[-1], 'GITHUB_TOKEN stored. Length 40, fingerprint %s.' % fingerprint)
        card = self.outbox(filled['card_outbox'])
        self.assertIn('Filled. Length 40, fingerprint ' + fingerprint, card['text'])
        self.assertIsNone(card['markup'])
        self.assertEqual([event for event, _, _ in self.events()], ['ask', 'arm', 'fill', 'use'])
        self.assertEqual(self.events()[-1], ('use', None, 'intake:readback'))
        notice, = self.store.db.execute("SELECT * FROM messages WHERE kind='secret_filled'").fetchall()
        self.assertEqual(notice['topic'], TOPIC)
        self.assertEqual(notice['source_envelope'], filled['id'])
        self.assertEqual(notice['text'], 'Secret GITHUB_TOKEN, declared on job 1, is filled.')
        self.assertNotIn(value, notice['text'])
        self.assertNotIn('Length', notice['text'])
        self.assertNotIn('fingerprint', notice['text'])
        self.assertEqual(self.store.accept(self.dated_private(2, value)), 'duplicate')
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM messages WHERE kind='secret_filled'").fetchone()[0], 1)
        self.assert_value_absent(value)
        self.run_effects()
        self.assertEqual([call[0] for call in self.telegram.calls], ['sendMessage', 'deleteMessage', 'sendMessage'])
        self.assertEqual(self.telegram.calls[1][1], {'chat_id': OWNER, 'message_id': 102})
        self.assertEqual({row[4] for row in self.effects()}, {'done'})
        self.assertFalse(self.store.db.in_transaction)

    def assert_short_value_stored(self, name, value):
        self.assertTrue(self.ask(name).ok)
        self.run_effects()
        self.assertEqual(self.store.accept(self.dated_private(2, value)), 'envelope_fill')
        self.assertEqual(self.vault.values[name], value)
        fingerprint = self.vault.fingerprint(value)
        filled = self.envelope(name)
        self.assertEqual((filled['state'], filled['length'], filled['fingerprint']),
                         ('filled', len(value), fingerprint))
        self.assertEqual(self.replies()[-1], '%s stored. Length %d, fingerprint %s.' %
                         (name, len(value), fingerprint))
        self.assertEqual(self.deletes(), [102])

    def test_eight_character_credential_is_stored(self):
        self.assert_short_value_stored('SHORT_EIGHT', 'Ab3dEf9h')

    def test_one_character_credential_is_stored(self):
        self.assert_short_value_stored('SHORT_ONE', 'x')

    def test_digit_only_credential_is_stored(self):
        self.assert_short_value_stored('NUMERIC_PASSWORD', '48213907')

    def test_filled_notification_survives_store_restart(self):
        self.armed()
        self.store.accept(self.dated_private(2, VALUE))
        self.store.close()
        self.store = Store(self.root / 'state')
        rows = self.store.messages_pending()
        self.assertEqual([(row['topic'], row['kind'], row['text']) for row in rows],
                         [(TOPIC, 'secret_filled', 'Secret GITHUB_TOKEN, declared on any job, is filled.')])

    def test_fill_notifies_only_the_envelope_channel_parent(self):
        other = '-10042:5'
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES (?,?,?,?,?,1)''', (other, GROUP, 5, 'Ideas', str(self.root)))
        task = self.store.task_create(other, 'Ideas work')
        with self.store.db:
            envelope = envelopes.ask(self.store, other, 'GITHUB_TOKEN', 'Read only', 'worker', task['id'])
        self.run_effects()
        self.store.accept(self.dated_private(2, VALUE))
        rows = self.store.db.execute("SELECT topic,kind,text FROM messages WHERE kind='secret_filled'").fetchall()
        self.assertEqual([tuple(row) for row in rows],
                         [(other, 'secret_filled', 'Secret GITHUB_TOKEN, declared on job 1, is filled.')])

    def test_one_accept_commits_once(self):
        self.armed()
        statements = []
        self.store.db.set_trace_callback(statements.append)
        self.store.accept(self.dated_private(2, VALUE))
        self.store.db.set_trace_callback(None)
        self.assertEqual([statement for statement in statements if statement.strip().upper() == 'COMMIT'], ['COMMIT'])
        self.assertFalse(self.store.db.in_transaction)

    def test_stranger_and_mismatched_chats_are_ignored_silently(self):
        self.ask()
        before = self.effects()
        self.assertEqual(self.store.accept(self.dated_private(1, '/start', user=99)), 'ignored')
        self.assertEqual(self.store.accept(self.dated_private(2, '/start', chat=55)), 'ignored')
        bot = private(3, '/start')
        bot['message']['from']['is_bot'] = True
        self.assertEqual(self.store.accept(bot), 'ignored')
        self.assertEqual(self.store.accept(self.dated_private(4, '/start', sender_chat={'id': 1})), 'ignored')
        self.assertEqual((self.effects(), self.envelope()['state'], self.vault.calls), (before, 'armed', []))
        self.assertEqual([event for event, _, _ in self.events()], ['ask', 'arm'])
        self.assertEqual(self.store.get('offset'), 5)
        self.assertEqual(self.store.accept(self.dated_private(5, '/start')), 'envelope_arm')

    def test_group_messages_never_arm_or_fill(self):
        self.ask()
        self.ask('NPM_TOKEN')
        before = self.envelope('NPM_TOKEN')
        group = {'update_id': 1, 'message': {'message_id': 1, 'message_thread_id': 4, 'text': '/start arbitrary',
                                         'from': {'id': OWNER}, 'chat': {'id': GROUP, 'type': 'supergroup'}}}
        self.store.accept(group)
        self.assertEqual(self.envelope('NPM_TOKEN'), before)
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertEqual(self.vault.calls, [])

    def test_rejected_values_are_deleted_and_keep_the_envelope_armed(self):
        self.armed()
        cases = ['x' * 4097, 'two\nlines-of-value', '/not-a-value-at-all', 'tab\there-is-a-value']
        for number, text in enumerate(cases, 2):
            self.assertEqual(self.store.accept(self.dated_private(number, text)), 'envelope_reject')
        self.store.accept(self.dated_private(20, photo=[{'file_id': 'x', 'width': 1, 'height': 1}]))
        reasons = [reason for event, reason, _ in self.events() if event == 'reject']
        self.assertEqual(reasons, ['too_long', 'multi_line', 'command', 'not_printable', 'not_text'])
        self.assertEqual(self.deletes(), [102, 103, 104, 105, 120])
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertEqual(self.vault.values, {})

    def test_value_without_an_armed_envelope_is_deleted(self):
        self.assertEqual(self.store.accept(self.dated_private(1, VALUE)), 'envelope_reject')
        self.assertEqual(self.deletes(), [101])
        self.assertEqual(self.vault.calls, [])
        self.assertIn('No credential ask is waiting', self.replies()[-1])

    def test_vault_failure_keeps_the_envelope_armed_until_a_retry_succeeds(self):
        self.armed()
        self.vault.fail_next = 'io'
        self.assertEqual(self.store.accept(self.dated_private(2, VALUE)), 'envelope_reject')
        self.assertEqual(self.events()[-1], ('reject', 'vault_failed:io', 'intake'))
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertEqual(self.replies()[-1], 'The vault write failed. Your message was deleted. Send the value again.')
        self.assertEqual(self.store.accept(self.dated_private(3, VALUE)), 'envelope_fill')
        self.assertEqual(self.deletes(), [102, 103])

    def test_missing_vault_is_a_vault_failure(self):
        self.armed()
        self.store.vault = None
        self.store.accept(self.dated_private(2, VALUE))
        self.assertEqual(self.events()[-1], ('reject', 'vault_failed:unavailable', 'intake'))

    def test_duplicate_update_writes_the_vault_once(self):
        self.armed()
        self.assertEqual(self.store.accept(self.dated_private(2, VALUE)), 'envelope_fill')
        self.assertEqual(self.store.accept(self.dated_private(2, VALUE)), 'duplicate')
        self.assertEqual(self.vault.calls, [('put', 'GITHUB_TOKEN')])

    def test_failure_after_the_vault_write_still_deletes_and_commits_the_cursor(self):
        self.armed()
        with patch('coordinator.envelopes._fill', side_effect=KeyError('boom')):
            self.assertEqual(self.store.accept(self.dated_private(2, VALUE)), 'envelope_failed')
        self.assertEqual(self.vault.calls, [('put', 'GITHUB_TOKEN')])
        self.assertEqual(self.deletes(), [102])
        self.assertEqual(self.events()[-1], ('reject', 'internal', 'intake'))
        self.assertEqual(self.store.get('offset'), 3)
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertFalse(self.store.db.in_transaction)

    def die_after_the_vault_write(self, update):
        with patch('coordinator.envelopes.accept_private', side_effect=SystemExit('service killed before the commit')):
            with self.assertRaises(SystemExit):
                self.store.accept(update)
        self.store.close()
        self.store = Store(self.root / 'state')
        self.store.vault = self.vault

    def redeliver_after_expiry(self, update):
        with patch('time.time', return_value=time.time() + envelopes.LIFETIME + 1):
            return self.store.accept(update)

    @unittest.expectedFailure
    def test_value_written_before_a_crash_does_not_outlive_an_expired_ask(self):
        """Vault contents must match the recorded envelope state.

        Shortest trace: the agent asks for GITHUB_TOKEN; the envelopes loop sends the prompt; the owner sends
        the value; Store.accept writes the vault and the service dies before the commit; the service restarts;
        a day passes; Telegram delivers the update again, _target finds no live ask, and Torii replies that it
        stored nothing. The vault keeps the value and no envelope records it.
        """
        self.armed()
        update = self.dated_private(2, VALUE)
        self.die_after_the_vault_write(update)
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.redeliver_after_expiry(update), 'envelope_reject')
        self.assertEqual(self.events()[-1], ('reject', 'no_armed', 'intake'))
        self.assertIsNone(self.envelope()['filled_at'])
        self.assertEqual(self.vault.values, {})

    @unittest.expectedFailure
    def test_rotated_value_written_before_a_crash_does_not_replace_the_recorded_value(self):
        """vault_matches_record, rotation form: workers would read a value the filled envelope does not record.

        Trace: GITHUB_TOKEN is filled with V1; the agent rotates it; the owner sends V2; Store.accept writes V2
        to the vault and the service dies before the commit; a day passes; Telegram delivers the update again
        and Torii stores nothing. The filled envelope still records V1's fingerprint, the vault
        holds V2, and load_for_worker hands V2 to every worker.
        """
        self.armed()
        self.assertEqual(self.store.accept(self.dated_private(2, VALUE)), 'envelope_fill')
        recorded = self.envelope()['fingerprint']
        self.call('secret.rotate', name='GITHUB_TOKEN')
        self.run_effects()
        update = self.dated_private(3, VALUE + '-rotated')
        self.die_after_the_vault_write(update)
        self.assertEqual(self.redeliver_after_expiry(update), 'envelope_reject')
        filled = self.store.db.execute("SELECT fingerprint FROM envelopes WHERE name='GITHUB_TOKEN' AND state='filled'").fetchone()
        self.assertEqual(filled['fingerprint'], recorded)
        self.assertEqual(self.vault.fingerprint(self.vault.values['GITHUB_TOKEN']), recorded)

    def test_integrity_error_is_handled_like_a_vault_error(self):
        self.ask()
        with patch('coordinator.envelopes._start', side_effect=sqlite3.IntegrityError('conflict')):
            self.assertEqual(self.store.accept(self.dated_private(1, '/start')), 'envelope_failed')
        self.assertEqual(self.deletes(), [])
        self.assertEqual(self.store.get('offset'), 2)

    def test_private_cancel_closes_the_armed_envelope(self):
        self.armed()
        self.assertEqual(self.store.accept(self.dated_private(2, '/cancel')), 'envelope_cancel')
        cancelled = self.envelope()
        self.assertEqual(cancelled['state'], 'cancelled')
        self.assertEqual(self.outbox(cancelled['card_outbox'])['text'], 'Envelope: GITHUB_TOKEN\nCancelled.')
        self.assertEqual(self.store.accept(self.dated_private(3, '/cancel')), 'envelope_reject')
        self.assertEqual(self.deletes(), [])

    def test_a_second_fill_supersedes_the_first(self):
        self.armed()
        self.store.accept(self.dated_private(2, VALUE))
        first = self.envelope()['id']
        self.call('secret.rotate', name='GITHUB_TOKEN')
        self.run_effects()
        self.assertEqual(self.store.accept(self.dated_private(4, VALUE + '-rotated')), 'envelope_fill')
        states = dict(self.store.db.execute('SELECT id,state FROM envelopes').fetchall())
        self.assertEqual(states[first], 'superseded')
        self.assertEqual(sorted(states.values()), ['filled', 'superseded'])
        self.assertEqual(self.vault.values['GITHUB_TOKEN'], VALUE + '-rotated')

    def test_fill_against_a_real_file_vault(self):
        self.store.vault = FileVault(self.root / 'state')
        self.armed()
        self.assertEqual(self.store.accept(self.dated_private(2, VALUE)), 'envelope_fill')
        data = (self.root / 'state' / 'envelope' / 'vault.enc').read_bytes()
        self.assertNotIn(VALUE.encode(), data)
        self.assertEqual(FileVault(self.root / 'state').get('GITHUB_TOKEN'), VALUE)
        self.assertEqual(self.envelope()['fingerprint'], self.store.vault.fingerprint(VALUE))


class ArmedCardTests(IntakeFixture):
    def test_armed_card_asks_for_a_reply_and_keeps_the_private_chat(self):
        self.armed()
        card = self.outbox(self.envelope()['card_outbox'])
        self.assertTrue(card['text'].endswith('\nReply to this message with the value. Torii deletes your reply at once.\n'
                                              'Anyone in this group can see your reply before Torii deletes it.\n'
                                              'Or tap Fill privately and reply to the prompt there. '
                                              'The ask closes in 24 hours.'), card['text'])


class EffectTests(IntakeFixture):
    def filled(self):
        self.armed()
        card = self.envelope()['card_outbox']
        self.store.delivered(self.store.db.execute(
            "SELECT id FROM outbox WHERE kind='envelope' ORDER BY id LIMIT 1").fetchone()[0], 900)
        self.store.delivered(card, 900)
        self.store.accept(self.dated_private(2, VALUE))

    def test_rate_limited_delete_runs_after_its_wait_when_the_clock_steps_back(self):
        self.filled()
        self.telegram.failures['deleteMessage'] = [TelegramError(429, retry_after=9)]
        self.run_effects()
        self.assertEqual(self.deletes(), [2 + 100])
        self.assertEqual([row[4] for row in self.effects() if row[0] == 'delete'], ['pending'])
        with patch('time.time', return_value=time.time() - 3600 + 10):
            self.run_effects()
        self.assertEqual([row[4] for row in self.effects() if row[0] == 'delete'], ['done'])

    def test_delete_scheduled_before_the_upgrade_runs_after_the_clock_steps_back_a_day(self):
        self.filled()
        self.telegram.failures['deleteMessage'] = [TelegramError(429, retry_after=9)]
        self.run_effects()
        with self.store.db:
            self.store.db.execute('UPDATE envelope_effects SET retry_scheduled=0')
        with patch('time.time', return_value=time.time() - 86400 + 10):
            self.run_effects()
        self.assertEqual([row[4] for row in self.effects() if row[0] == 'delete'], ['done'])

    def test_delete_refused_with_400_fails_once_and_notifies(self):
        self.filled()
        filled_card = self.envelope()['card_outbox']
        self.assertEqual(self.outbox(filled_card)['edit_message'], 900)
        self.store.delivered(filled_card, 900)
        self.telegram.failures['deleteMessage'] = [TelegramError(400)]
        self.run_effects()
        self.assertEqual([row[4] for row in self.effects() if row[0] == 'delete'], ['failed'])
        self.assertEqual(self.envelope()['state'], 'filled')
        self.assertEqual(self.events()[-1][0], 'delete_failed')
        self.assertEqual(self.replies()[-1],
                         'I could not delete your message. Delete it yourself and consider rotating GITHUB_TOKEN.')
        card = self.outbox(self.envelope()['card_outbox'])
        self.assertEqual(card['edit_message'], 900)
        self.assertIn('Filled.', card['text'])
        self.assertIn('consider rotating GITHUB_TOKEN', card['text'])
        self.run_effects()
        self.assertEqual([row[4] for row in self.effects()], ['done', 'failed', 'done', 'done'])

    def test_message_already_gone_counts_as_deleted(self):
        self.filled()
        self.telegram.failures['deleteMessage'] = [TelegramError(400, reason='message_not_found')]
        self.run_effects()
        self.assertEqual([row[4] for row in self.effects() if row[0] == 'delete'], ['done'])
        self.assertNotIn('delete_failed', [event for event, _, _ in self.events()])

    def test_transient_errors_retry_and_replies_fail_finally(self):
        self.filled()
        self.telegram.failures['deleteMessage'] = [TelegramError('network-or-invalid-response', reason='timeout')]
        self.telegram.failures['sendMessage'] = [TelegramError(500)] * 10
        started = time.time()
        self.run_effects()
        delete = self.store.db.execute("SELECT * FROM envelope_effects WHERE kind='delete'").fetchone()
        self.assertEqual((delete['state'], delete['attempts']), ('pending', 1))
        self.assertGreaterEqual(delete['next_attempt'], started + 2)
        self.assertLess(delete['next_attempt'], started + 3)
        self.assertNotIn('delete_failed', [event for event, _, _ in self.events()])
        for _ in range(5):
            with self.store.db:
                self.store.db.execute('UPDATE envelope_effects SET next_attempt=0')
            self.run_effects()
        states = {row['kind']: row['state'] for row in self.store.db.execute('SELECT kind,state FROM envelope_effects')}
        self.assertEqual(states, {'delete': 'done', 'reply': 'failed'})
        self.assertFalse(self.store.db.in_transaction)


class TelegramReasonTests(unittest.TestCase):
    def test_only_the_not_found_description_becomes_a_reason(self):
        from coordinator.telegram import _reason
        self.assertEqual(_reason({'description': 'Bad Request: message to delete not found'}), 'message_not_found')
        self.assertIsNone(_reason({'description': "Bad Request: message can't be deleted"}))
        self.assertIsNone(_reason(None))


def topic_reply(update_id, reply, text=VALUE, sender=OWNER, **extra):
    return {'update_id': update_id, 'message': {
        'message_id': 200 + update_id, 'message_thread_id': 4, 'text': text, 'from': {'id': sender},
        'chat': {'id': GROUP, 'type': 'supergroup'}, 'reply_to_message': {'message_id': reply}, **extra}}


class TopicReplyTests(IntakeFixture):
    def delivered_card(self):
        self.ask()
        self.store.delivered(self.envelope()['card_outbox'], 900)

    def topic_effects(self):
        return [tuple(row) for row in self.store.db.execute(
            'SELECT kind,chat,message,text,thread FROM envelope_effects WHERE chat=? ORDER BY id', (GROUP,))]

    def last_group_reply(self):
        return [(5000 + count, params) for count, (method, params) in enumerate(self.telegram.calls, 1)
                if method == 'sendMessage' and params['chat_id'] == GROUP][-1]

    def test_owner_reply_to_an_armed_card_fills_it_and_is_deleted(self):
        self.delivered_card()
        self.assertEqual(self.store.accept(topic_reply(1, 900)), 'envelope_fill')
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        fingerprint = self.vault.fingerprint(VALUE)
        self.assertEqual(self.topic_effects(), [
            ('delete', GROUP, 201, None, 4),
            ('reply', GROUP, None, 'GITHUB_TOKEN stored. Length 30, fingerprint %s.' % fingerprint, 4)])
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT kind FROM messages')], ['secret_filled'])
        filled = self.envelope()
        self.assertEqual((filled['state'], filled['length']), ('filled', 30))
        self.assertIn('Filled. Length 30', self.outbox(filled['card_outbox'])['text'])
        self.assertEqual(self.events()[-2:], [('fill', None, 'intake'), ('use', None, 'intake:readback')])
        self.assert_value_absent()
        self.run_effects()
        self.assertIn(('deleteMessage', {'chat_id': GROUP, 'message_id': 201}), self.telegram.calls)
        self.assertEqual(self.telegram.calls[-1][1]['message_thread_id'], 4)

    def test_reply_to_the_card_after_its_edit_fills_it(self):
        self.delivered_card()
        with self.store.db:
            edited = envelopes.update_card(self.store, self.envelope(), 'Updated card')
        self.store.delivered(edited, 900)
        self.assertEqual(self.store.accept(topic_reply(2, 900)), 'envelope_fill')
        self.assert_value_absent()

    def test_old_card_after_failed_edit_still_fills_its_ask(self):
        self.delivered_card()
        with self.store.db:
            envelopes.update_card(self.store, self.envelope(), 'Updated card')
        replacement = self.envelope()['card_outbox']
        self.store.edit_failed(replacement)
        self.store.delivered(replacement, 950)
        self.ask('NPM_TOKEN')
        self.assertEqual(self.store.accept(topic_reply(1, 900)), 'envelope_fill')
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.deletes(), [201])
        self.assert_value_absent()

    def test_reply_to_card_from_another_topic_fills_it(self):
        self.delivered_card()
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('%d:5' % GROUP, GROUP, 5, 'Other', str(self.root)))
        self.assertEqual(self.store.accept(topic_reply(1, 900, message_thread_id=5)), 'envelope_fill')
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.topic_effects()[0], ('delete', GROUP, 201, None, 5))
        self.assert_value_absent()

    def test_external_reply_uses_the_source_chat_and_message_id(self):
        self.delivered_card()
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('%d:5' % GROUP, GROUP, 5, 'Other', str(self.root)))
        for update_id, source, text, outcome in ((1, GROUP - 1, 'other group', 'queued'),
                                                 (2, GROUP, VALUE, 'envelope_fill')):
            update = topic_reply(update_id, 900, text, message_thread_id=5, external_reply={
                'origin': {'type': 'user', 'date': 1, 'sender_user': {'id': 1, 'is_bot': True}},
                'chat': {'id': source, 'type': 'supergroup'}, 'message_id': 900})
            del update['message']['reply_to_message']
            self.assertEqual(self.store.accept(update), outcome)
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.topic_effects()[0], ('delete', GROUP, 202, None, 5))
        self.assert_value_absent()

    def test_reply_to_the_delivered_retry_fills_its_ask(self):
        self.delivered_card()
        self.ask('NPM_TOKEN')
        self.assertEqual(self.store.accept(topic_reply(1, 900, VALUE + '\nmore')), 'envelope_reject')
        self.run_effects()
        retry, params = self.last_group_reply()
        self.assertEqual(self.store.accept(topic_reply(2, retry)), 'envelope_fill')
        self.assertIn('Reply to the card again', params['text'])
        self.assertNotIn('Send the value again', params['text'])
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.deletes(), [201, 202])
        self.assert_value_absent()

    def test_late_reply_to_a_retry_cannot_fill_a_new_ask(self):
        self.delivered_card()
        self.assertEqual(self.store.accept(topic_reply(1, 900, VALUE + '\nmore')), 'envelope_reject')
        self.run_effects()
        retry, _ = self.last_group_reply()
        self.click_cancel(2, self.envelope())
        self.ask()
        self.assertEqual(self.store.accept(topic_reply(3, retry)), 'envelope_reject')
        self.assertEqual(self.vault.values, {})
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertEqual(self.deletes(), [201, 203])
        self.assert_value_absent()

    def test_reply_to_a_retry_without_a_delivery_id_is_deleted(self):
        self.delivered_card()
        with self.store.db:
            self.store.put('bot_id', 1)
        self.assertEqual(self.store.accept(topic_reply(1, 900, VALUE + '\nmore')), 'envelope_reject')
        retry = {'message_id': 901, 'from': {'id': 1, 'is_bot': True}, 'text': self.replies()[-1]}
        self.assertEqual(self.store.accept(topic_reply(2, 901, reply_to_message=retry)), 'envelope_reject')
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertEqual(self.vault.values, {})
        self.assertEqual(self.deletes(), [201, 202])
        self.assert_value_absent()

    def test_failed_delete_of_an_untracked_reply_warns_in_its_topic(self):
        self.delivered_card()
        with self.store.db:
            self.store.put('bot_id', 1)
        retry = {'message_id': 901, 'from': {'id': 1, 'is_bot': True}, 'text': self.outbox(
            self.envelope()['card_outbox'])['text']}
        self.assertEqual(self.store.accept(topic_reply(1, 901, reply_to_message=retry)), 'envelope_reject')
        self.telegram.failures['deleteMessage'] = [TelegramError(400)]
        self.run_effects()
        self.run_effects()
        _, warning = self.last_group_reply()
        self.assertEqual(warning['message_thread_id'], 4)
        self.assertEqual(warning['text'], 'I could not delete your reply. Delete it yourself.')
        self.assertEqual(self.vault.values, {})
        self.assert_value_absent()

    def test_reply_to_the_confirmation_reaches_the_agent(self):
        self.delivered_card()
        self.assertEqual(self.store.accept(topic_reply(1, 900)), 'envelope_fill')
        self.run_effects()
        confirmation, _ = self.last_group_reply()
        self.assertEqual(self.store.accept(topic_reply(2, confirmation, 'thanks')), 'queued')
        self.assertEqual(self.deletes(), [201])
        self.assert_value_absent()

    def test_caption_and_vault_failure_do_not_record_a_value(self):
        self.delivered_card()
        caption = topic_reply(1, 900, caption=VALUE, photo=[{'file_id': 'x', 'width': 1, 'height': 1}])
        del caption['message']['text']
        self.assertEqual(self.store.accept(caption), 'envelope_reject')
        self.vault.fail_next = 'io'
        self.assertEqual(self.store.accept(topic_reply(2, 900)), 'envelope_reject')
        self.assertEqual(self.deletes(), [201, 202])
        self.assertEqual(self.vault.values, {})
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assert_value_absent()

    def test_forwarded_text_reply_to_card_fills_without_a_message_record(self):
        self.delivered_card()
        update = topic_reply(1, 900, forward_origin={'type': 'user', 'sender_user': {'id': 55}, 'date': 1})
        self.assertEqual(self.store.accept(update), 'envelope_fill')
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.deletes(), [201])
        self.assert_value_absent()

    def test_group_fill_failure_still_deletes_and_points_to_the_card(self):
        self.delivered_card()
        with patch('coordinator.envelopes._fill', side_effect=RuntimeError('test failure')):
            self.assertEqual(self.store.accept(topic_reply(1, 900)), 'envelope_failed')
        self.assertEqual(self.deletes(), [201])
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertIn('Reply to the card again', self.replies()[-1])
        self.assert_value_absent()

    def test_other_senders_replies_are_deleted_and_ignored(self):
        self.delivered_card()
        replies = (topic_reply(1, 900, sender=99), topic_reply(2, 900, sender=OWNER, sender_chat={'id': GROUP}),
                   dict(topic_reply(3, 900), message=dict(topic_reply(3, 900)['message'],
                                                          **{'from': {'id': OWNER, 'is_bot': True}})))
        for update in replies:
            self.assertEqual(self.store.accept(update), 'envelope_intercept')
        self.assertEqual(self.topic_effects(), [('delete', GROUP, number, None, 4) for number in (201, 202, 203)])
        self.assertEqual(self.vault.values, {})
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertEqual(self.events()[-1], ('reject', 'not_owner', 'topic'))
        self.assertEqual(self.count('messages'), 0)
        self.assert_value_absent()

    def test_reply_to_a_closed_or_filled_card_stores_nothing(self):
        self.delivered_card()
        self.assertEqual(self.store.accept(topic_reply(1, 900)), 'envelope_fill')
        self.assertEqual(self.store.accept(topic_reply(2, 900, 'FAKE-SECOND-VALUE')), 'envelope_reject')
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.ask(name='NPM_TOKEN')
        npm = self.envelope('NPM_TOKEN')
        self.store.delivered(npm['card_outbox'], 901)
        self.click_cancel(3, npm)
        self.assertEqual(self.store.accept(topic_reply(4, 901)), 'envelope_reject')
        self.assertNotIn('NPM_TOKEN', self.vault.values)
        closed = envelopes.REPLIES['closed_prompt']
        self.assertEqual([row for row in self.topic_effects() if row[2] in (202, 204) or row[3] == closed],
                         [('delete', GROUP, 202, None, 4), ('reply', GROUP, None, closed, 4),
                          ('delete', GROUP, 204, None, 4), ('reply', GROUP, None, closed, 4)])
        self.assertEqual(self.count('messages'), 1)
        self.assert_value_absent('FAKE-SECOND-VALUE')

    def test_a_bad_value_is_deleted_and_the_card_stays_armed(self):
        self.delivered_card()
        self.assertEqual(self.store.accept(topic_reply(1, 900, VALUE + '\nmore')), 'envelope_reject')
        self.assertEqual(self.store.accept(topic_reply(2, 900, '/settings-looking-value')), 'envelope_reject')
        self.assertEqual(self.deletes(), [201, 202])
        self.assertEqual([row[3] for row in self.topic_effects() if row[0] == 'reply'], [
            'The value must be one line. I deleted your message. Reply to the card again.',
            'The value cannot start with /. I deleted your message. Reply to the card again.'])
        self.assertEqual(self.envelope()['state'], 'armed')
        self.assertEqual(self.vault.values, {})
        self.assert_value_absent()

    def test_plain_messages_and_replies_to_other_messages_pass_through(self):
        self.delivered_card()
        plain = topic_reply(1, 900, 'hello')
        del plain['message']['reply_to_message']
        self.assertEqual(self.store.accept(plain), 'queued')
        self.assertEqual(self.store.accept(topic_reply(2, 555, 'thanks')), 'queued')
        self.assertEqual(self.topic_effects(), [])

    def test_failed_delete_records_a_problem_and_tells_the_owner(self):
        self.delivered_card()
        self.store.accept(topic_reply(1, 900))
        self.telegram.failures['deleteMessage'] = [TelegramError(400)]
        self.run_effects()
        notices = [row[0] for row in self.store.db.execute("SELECT text FROM outbox WHERE kind='report'")]
        self.assertEqual(notices[-1], 'I could not delete your reply in this channel. '
                                      'Delete it yourself and consider rotating GITHUB_TOKEN.')
        self.assertIn('consider rotating GITHUB_TOKEN', self.outbox(self.envelope()['card_outbox'])['text'])
        problem, = self.store.db.execute("SELECT code,detail FROM problems WHERE area='secrets'").fetchall()
        self.assertEqual(problem['code'], 'effect-failed')
        self.assertIn('kind=delete telegram=400', problem['detail'])
        self.assert_value_absent()


class OperationTests(IntakeFixture):
    def fill(self, name='GITHUB_TOKEN', number=1):
        self.ask(name)
        self.run_effects()
        self.store.accept(self.dated_private(number + 1, VALUE))

    def service(self, pair_only=False):
        return Service(self.store, self.telegram, object(), self.root, pair_only=pair_only, vault=self.vault)

    def requests(self):
        return [tuple(row) for row in self.store.db.execute('SELECT op,state,result FROM service_requests ORDER BY id')]

    def test_list_shows_state_and_facts_but_never_values_or_tokens(self):
        self.fill()
        self.ask('NPM_TOKEN')
        legacy_hash = 'fake-legacy-token-hash'
        with self.store.db:
            self.store.db.execute("UPDATE envelopes SET token_hash=? WHERE name='NPM_TOKEN'", (legacy_hash,))
        result = self.call('secret.list')
        self.assertEqual([row['name'] for row in result.data], ['GITHUB_TOKEN', 'NPM_TOKEN'])
        filled = result.data[0]
        self.assertEqual((filled['state'], filled['length'], filled['fingerprint']),
                         ('filled', len(VALUE), self.vault.fingerprint(VALUE)))
        self.assertEqual(filled['last_use_source'], 'intake:readback')
        self.assertIn('GITHUB_TOKEN: filled, length 30, fingerprint', result.text)
        self.assertIn('NPM_TOKEN: armed', result.text)
        rendered = result.text + json.dumps(result.data)
        for secret in (VALUE, legacy_hash):
            self.assertNotIn(secret, rendered)
        self.assertEqual(self.call('secret.list', name='NPM_TOKEN').data[0]['name'], 'NPM_TOKEN')

    def test_revoke_is_queued_for_the_service_and_changes_nothing_yet(self):
        self.fill()
        before = self.envelope()
        queued = self.call('secret.revoke', name='GITHUB_TOKEN')
        self.assertEqual(queued.state, 'queued')
        self.assertEqual(self.requests(), [('secret.revoke', 'queued', None)])
        self.assertEqual(self.envelope(), before)
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        unknown = self.call('secret.revoke', name='NEVER_ASKED')
        self.assertEqual(unknown.state, 'refused')
        with self.store.db:
            self.store.put('pair_only', True)
        self.assertIn('pair-only', self.call('secret.revoke', name='GITHUB_TOKEN').text)
        self.assertEqual(len(self.requests()), 1)

    def test_service_revokes_idempotently_and_reports(self):
        self.fill()
        self.call('secret.rotate', name='GITHUB_TOKEN')
        live = self.envelope()
        service = self.service()
        self.call('secret.revoke', name='GITHUB_TOKEN')
        asyncio.run(service.controls_once())
        self.assertFalse(self.store.db.in_transaction)
        self.assertEqual(self.vault.values, {})
        states = [row[0] for row in self.store.db.execute("SELECT state FROM envelopes WHERE name='GITHUB_TOKEN'")]
        self.assertEqual(states, ['revoked', 'revoked'])
        self.assertIn('Revoked', self.outbox(self.envelope()['card_outbox'])['text'])
        self.assertIsNone(self.outbox(live['card_outbox'])['reply_markup'])
        revokes = [row for row in self.events() if row[0] == 'revoke']
        self.assertEqual(revokes, [('revoke', None, 'service:revoke')] * 2)
        self.assertEqual(self.requests()[-1], ('secret.revoke', 'done', json.dumps({'text': 'GITHUB_TOKEN revoked.'})))
        report = self.store.db.execute("SELECT text FROM outbox WHERE kind='report' ORDER BY id DESC").fetchone()[0]
        self.assertTrue(report.startswith('GITHUB_TOKEN revoked.'))
        self.call('secret.revoke', name='GITHUB_TOKEN')
        asyncio.run(service.controls_once())
        self.assertEqual(json.loads(self.requests()[-1][2])['text'], 'GITHUB_TOKEN had no stored value. Nothing changed.')
        self.assertEqual(self.requests()[-1][1], 'done')
        self.assertEqual(self.events()[-1], ('revoke', 'nothing_stored', 'service:revoke'))
        self.assertFalse(self.store.db.in_transaction)
        self.assertTrue(self.ask('GITHUB_DEPLOY_TOKEN').ok)
        self.assertTrue(self.ask().ok)
        self.assertIn('Torii stored a value under this name earlier.',
                      self.outbox(self.envelope()['card_outbox'])['text'])

    def test_vault_failure_during_revoke_changes_nothing(self):
        self.fill()
        before = [tuple(row) for row in self.store.db.execute('SELECT * FROM envelopes')]
        events = self.count('envelope_events')
        self.call('secret.revoke', name='GITHUB_TOKEN')
        self.vault.fail_next = 'io'
        asyncio.run(self.service().controls_once())
        self.assertEqual(self.requests()[-1][1:], ('refused', json.dumps({'text': 'The vault delete failed. Nothing changed.'})))
        self.assertEqual([tuple(row) for row in self.store.db.execute('SELECT * FROM envelopes')], before)
        self.assertEqual(self.count('envelope_events'), events)
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})

    def worker_ask(self, worker, name='GITHUB_TOKEN'):
        with self.store.db:
            return control_api.call(self.store, 'secret.ask', {
                'topic': TOPIC, 'name': name, 'reason': 'Push', 'consumer': 'worker'}, source='cli', source_worker=worker)

    def test_ask_for_a_stored_name_is_refused_without_a_card(self):
        self.fill()
        before = [self.count(table) for table in ('envelopes', 'envelope_events', 'outbox', 'messages')]
        result = self.ask()
        self.assertEqual(result.state, 'refused')
        self.assertTrue(result.text.startswith('GITHUB_TOKEN is stored. Do not ask the owner again.'), result.text)
        self.assertIn('tasks.update task=N secrets=GITHUB_TOKEN', result.text)
        self.assertIn('secret.rotate', result.text)
        self.assertNotIn(VALUE, json.dumps(result.data))
        self.assertEqual(self.ask(confirm=True).state, 'refused')
        self.assertEqual([self.count(table) for table in ('envelopes', 'envelope_events', 'outbox', 'messages')], before)
        self.assertEqual(self.vault.calls, [('put', 'GITHUB_TOKEN')])
        self.assertTrue(self.call('secret.rotate', name='GITHUB_TOKEN').ok)

    def test_near_matches_use_provider_words_and_client_id(self):
        self.fill('BILLING_PLAID_PRODUCTION_SECRET')
        self.fill('PAYMENT_CLIENT_ID', number=2)
        self.assertTrue(self.ask('PLAID_STAGING_KEY', confirm=True).ok)
        tables = ('envelopes', 'envelope_events', 'outbox', 'messages', 'envelope_effects')
        before = [self.count(table) for table in tables]
        for name, matches in (
                ('PLAID_CLIENT_ID', ['BILLING_PLAID_PRODUCTION_SECRET', 'PAYMENT_CLIENT_ID']),
                ('PLAID_SANDBOX_SECRET', ['BILLING_PLAID_PRODUCTION_SECRET'])):
            with self.subTest(name=name):
                result = self.ask(name)
                self.assertEqual(result.state, 'refused')
                self.assertEqual(result.data, {'name': name, 'matches': matches})
                self.assertIn(', '.join(matches), result.text)
                self.assertIn('tasks.update secrets=ENV_NAME=VAULT_NAME', result.text)
                self.assertIn('ask again with confirm=true', result.text)
        self.assertEqual([self.count(table) for table in tables], before)
        self.assertEqual(self.vault.calls, [('put', 'BILLING_PLAID_PRODUCTION_SECRET'),
                                            ('put', 'PAYMENT_CLIENT_ID')])

    def test_generic_words_do_not_block_an_ask(self):
        self.fill('GITHUB_PRODUCTION_API_TOKEN')
        self.fill('PAYMENT_CLIENT_ID', number=2)
        result = self.ask('NPM_PRODUCTION_CLIENT_API_KEY')
        self.assertTrue(result.ok, result.text)

    def test_confirm_allows_a_near_match_after_an_unfilled_ask_expires(self):
        self.fill('BILLING_PLAID_PRODUCTION_SECRET')
        name = 'PLAID_CLIENT_ID'
        reason = 'The saved copy expired.'
        result = self.ask(name, reason=reason, confirm=True)
        self.assertTrue(result.ok, result.text)
        first = self.envelope(name)
        card = self.outbox(first['card_outbox'])['text']
        self.assertIn('Torii has never stored a value under this name.', card)
        self.assertIn('Why: ' + reason, card)
        self.assertLess(card.index('Why: ' + reason), card.index('Torii has never stored a value under this name.'))
        self.assertEqual(first['reason'], reason)
        with self.store.transaction():
            self.store.db.execute('UPDATE envelopes SET expires=created-1 WHERE id=?', (first['id'],))
            envelopes.sweep(self.store)
        self.assertEqual(self.ask(name, reason=reason).state, 'refused')
        result = self.ask(name, reason='The old saved credential is no longer valid.', confirm=True)
        self.assertTrue(result.ok, result.text)
        self.assertNotEqual(result.data['envelope'], first['id'])
        card = self.outbox(self.envelope(name)['card_outbox'])['text']
        self.assertIn('Why: The old saved credential is no longer valid.\n'
                      'An earlier request for this name expired without a value.', card)
        self.assertEqual(self.vault.calls, [('put', 'BILLING_PLAID_PRODUCTION_SECRET')])

    def test_worker_ask_for_a_stored_name_notifies_its_coordinator_only(self):
        self.fill()
        job = self.store.task_create(TOPIC, 'Deploy', secrets=['OTHER_KEY'])
        worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated)
            VALUES (?,?,?,?,?,?)''', (job['id'], TOPIC, 'codex', 'Work', 1, 1)).lastrowid
        self.store.db.commit()
        outbox = self.count('outbox')
        envelopes_before = self.count('envelopes')
        result = self.worker_ask(worker)
        self.assertEqual(result.state, 'refused')
        self.assertIn("I told this job's coordinator.", result.text)
        self.assertEqual((self.count('outbox'), self.count('envelopes')), (outbox, envelopes_before))
        notice = dict(self.store.db.execute("SELECT * FROM messages WHERE kind='event' ORDER BY id DESC").fetchone())
        self.assertEqual((notice['topic'], notice['source_worker'], notice['from_name']), (TOPIC, worker, None))
        self.assertEqual(notice['text'], 'Job %d: worker %d asked the owner for GITHUB_TOKEN, which is already '
                         'stored. I refused the ask and posted no card. Declare it: tasks.update task=%d '
                         'secrets=GITHUB_TOKEN,OTHER_KEY' % (job['number'], worker, job['id']))
        repeat = self.worker_ask(worker)
        self.assertEqual(repeat.state, 'refused')
        self.assertIn("This job's coordinator was already told.", repeat.text)
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM messages WHERE kind='event'").fetchone()[0], 1)
        with self.store.db:
            self.store.db.execute("UPDATE messages SET created=created-601 WHERE kind='event'")
        self.assertEqual(self.store.task_get(job['id'])['secrets'], ['OTHER_KEY'])
        self.assertNotIn(VALUE, json.dumps([result.text, result.data, notice['text']]))
        with self.store.db:
            self.store.task_update(job['id'], secrets=['GITHUB_TOKEN'])
        self.assertEqual(self.worker_ask(worker).state, 'refused')
        latest = self.store.db.execute("SELECT text FROM messages WHERE kind='event' ORDER BY id DESC").fetchone()[0]
        self.assertIn('already declared on the job. Worker %d started before that' % worker, latest)
        self.assertTrue(self.worker_ask(worker, 'NEW_KEY').ok)

    def test_worker_ask_with_an_environment_name_conflict_tells_the_coordinator(self):
        self.fill()
        self.fill('OTHER_TOKEN', number=2)
        job = self.store.task_create(TOPIC, 'Deploy', secrets=['GITHUB_TOKEN=OTHER_TOKEN'])
        worker = self.store.db.execute('''INSERT INTO workers(task,topic,provider,prompt,created,updated)
            VALUES (?,?,?,?,?,?)''', (job['id'], TOPIC, 'codex', 'Work', 1, 1)).lastrowid
        self.store.db.commit()
        result = self.worker_ask(worker)
        self.assertEqual(result.state, 'refused', result.text)
        notice = self.store.db.execute("SELECT text FROM messages WHERE kind='event'").fetchall()
        self.assertEqual(len(notice), 1)
        self.assertIn('maps environment name GITHUB_TOKEN to another vault name (secrets=GITHUB_TOKEN=OTHER_TOKEN)',
                      notice[0][0])
        self.assertEqual(self.store.task_get(job['id'])['secrets'], ['GITHUB_TOKEN=OTHER_TOKEN'])

    def test_rotate_asks_again_and_keeps_the_old_value_until_the_new_fill(self):
        self.fill()
        rotated = self.call('secret.rotate', name='GITHUB_TOKEN')
        self.assertTrue(rotated.ok, rotated.text)
        fresh = self.envelope()
        self.assertEqual((fresh['state'], fresh['reason'], fresh['consumer']),
                         ('armed', 'Push the release branch', 'release worker'))
        self.assertIn('Torii stored a value under this name earlier.', self.outbox(fresh['card_outbox'])['text'])
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.vault.calls, [('put', 'GITHUB_TOKEN')])
        self.assertEqual(self.call('secret.rotate', name='GITHUB_TOKEN').state, 'refused')
        self.assertEqual(self.call('secret.rotate', name='NEVER_ASKED').state, 'refused')
        self.assertFalse(self.store.db.in_transaction)

    def test_telegram_revoke_needs_confirmation(self):
        from coordinator.controls import handle_control
        number = 60

        def tap(label, data=None):
            nonlocal number
            card = self.store.db.execute('SELECT * FROM outbox ORDER BY id DESC LIMIT 1').fetchone()
            if data is None:
                buttons = json.loads(card['reply_markup'])['inline_keyboard']
                data = next(button['callback_data'] for row in buttons for button in row if button['text'] == label)
            number += 1
            return self.store.accept({'update_id': number, 'callback_query': {
                'id': str(number), 'from': {'id': OWNER}, 'data': data,
                'message': {'message_id': 1000 + card['id'], 'message_thread_id': 4,
                            'chat': {'id': GROUP, 'type': 'supergroup'}}}})

        self.fill()
        with self.store.db:
            handle_control(self.store, TOPIC, 50, '/secrets')
        listing = self.store.db.execute('SELECT * FROM outbox ORDER BY id DESC LIMIT 1').fetchone()
        labels = [button['text'] for row in json.loads(listing['reply_markup'])['inline_keyboard'] for button in row]
        self.assertEqual(labels, ['GITHUB_TOKEN'])
        self.assertEqual(tap('GITHUB_TOKEN'), 'control_callback')
        self.assertEqual(tap('Revoke'), 'control_callback')
        self.assertEqual(self.requests(), [])
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.envelope()['state'], 'filled')
        confirm = self.store.db.execute('SELECT * FROM outbox ORDER BY id DESC LIMIT 1').fetchone()
        self.assertEqual(confirm['text'], 'Revoke GITHUB_TOKEN? This deletes the stored value. '
                         'Workers already running keep their copy until they exit.')
        buttons = json.loads(confirm['reply_markup'])['inline_keyboard']
        self.assertEqual([row[0]['text'] for row in buttons], ['Revoke', 'Back'])
        data = buttons[0][0]['callback_data']
        self.assertEqual(tap('Revoke', data), 'control_callback')
        request, = self.store.service_requests_pending()
        self.assertEqual((request['op'], json.loads(request['params'])), ('secret.revoke', {'name': 'GITHUB_TOKEN'}))
        self.assertEqual(tap('Revoke', data), 'stale_callback')
        self.assertEqual(len(self.store.service_requests_pending()), 1)
        self.assertEqual(self.vault.values, {'GITHUB_TOKEN': VALUE})
        self.assertEqual(self.envelope()['state'], 'filled')

    def test_manifest_lists_the_four_secret_operations(self):
        ids = [op.id for op in control_api.OPS]
        for op_id in ('secret.ask', 'secret.list', 'secret.rotate', 'secret.revoke'):
            self.assertIn(op_id, ids)
        self.assertEqual(control_api.find('secret.revoke').transport, control_api.SERVICE)


FAKE_WORKER = '''#!/usr/bin/env python3
import json,os,sys
from pathlib import Path
sid=sys.argv[sys.argv.index('--session-id')+1]
value=os.environ['GITHUB_TOKEN']
Path(__file__).with_name('worker-saw').write_text(str(len(value)))
Path(__file__).with_name('worker-environment').write_text(json.dumps(sorted(os.environ)))
print(json.dumps({'type':'system','subtype':'init','session_id':sid}),flush=True)
for line in sys.stdin:
    event=json.loads(line)
    print(json.dumps({**event,'isReplay':True}),flush=True)
    print(json.dumps({'type':'assistant','session_id':sid,'message':{'content':'token '+value}}),flush=True)
    print('stderr '+value,file=sys.stderr,flush=True)
    print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'used '+value,
        'structured_output':{'echo':value}}),flush=True)
'''


class EndToEndTests(unittest.IsolatedAsyncioTestCase):
    """R13: no persisted Torii file holds a value, its encodings, or the key outside master.key."""

    async def asyncSetUp(self):
        from coordinator import log
        from coordinator.providers import ProviderRunner
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.addCleanup(self.temp.cleanup)
        environment = patch.dict(os.environ, {'PATH': os.environ.get('PATH', '/usr/bin:/bin')}, clear=True)
        environment.start()
        self.addCleanup(environment.stop)
        isolate_shared_mcp_home(self, self.root)
        self.addCleanup(stop_test_hosts, self.root)
        self.state = self.root / 'state'
        self.work = self.root / 'work'
        self.work.mkdir()
        self.binary = self.work / 'fake-claude'
        self.binary.write_text(FAKE_WORKER)
        self.binary.chmod(0o700)
        log.configure(self.state, stderr=False)
        self.store = Store(self.state)
        profile = self.root / 'claude-profile'
        profile.mkdir()
        with self.store.db:
            self.store.put('accounts', {'test': {'config_dir': str(profile), 'enabled': True}})
            self.store.put('account_status', {'test': {'identity': {
                'email': 'test@example.com', 'logged_in': True}, 'observed_at': time.time(),
                'usage': {'seven_day': {'utilization': 10, 'resets_at': time.time() + 3600}}}})
        self.telegram = FakeTelegram()
        self.service = Service(self.store, self.telegram, ProviderRunner(self.state, {'claude': str(self.binary)}),
                               self.root, vault=FileVault(self.state))
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES (?,?,?,?,?,1)''', (TOPIC, GROUP, 4, 'Torii', str(self.work)))
            self.store.put('owner', OWNER)
            self.store.put('group', GROUP)
            self.store.put('bot_username', BOT)

    async def asyncTearDown(self):
        from coordinator import log
        await finish_background_tasks()
        self.store.close()
        log.reset()

    def call(self, op, **params):
        with self.store.db:
            result = control_api.call(self.store, op, params, topic=TOPIC, source='mcp')
        self.assertTrue(result.ok, result.text)
        return result

    async def update(self, **params):
        result = control_api.call(self.store, 'tasks.update', params, topic=TOPIC, source='mcp')
        self.assertTrue(result.ok, result.text)
        return result

    def files(self):
        return {str(path.relative_to(self.state)): restart_backup_bytes(path)
                for path in sorted(self.state.rglob('*')) if path.is_file()}

    def holding(self, needle):
        return {name for name, data in self.files().items() if needle in data}

    def forms(self, value):
        encoded = value.encode()
        return [encoded, encoded.hex().encode(), base64.b64encode(encoded), json.dumps(value)[1:-1].encode(),
                json.dumps(value, ensure_ascii=False)[1:-1].encode()]


    async def drive(self, value=VALUE):
        self.call('secret.ask', name='GITHUB_TOKEN', reason='Push the release branch', consumer='release worker')
        await self.service.envelopes_once()
        self.assertEqual(self.store.accept(private(2, value, date=self.telegram.date + 1)), 'envelope_fill')
        await self.service.envelopes_once()
        asked = self.store.message_save(TOPIC, 'owner', 'Release it')['id']
        task = self.call('tasks.create', message=asked, title='Release', secrets='GITHUB_TOKEN').data
        with self.store.db:
            self.store.task_update(task['id'], worktree=str(self.work))
        worker = self.call('workers.spawn', task=task['id'], kind='design', reason='UI design', prompt='release').data['worker']
        row = dict(self.store.db.execute('SELECT * FROM workers WHERE id=?', (worker,)).fetchone())
        await asyncio.wait_for(self.service.workers.run(row, self.store.topic(TOPIC)), 30)
        self.assertEqual((self.work / 'worker-saw').read_text(), str(len(value)))
        environment = json.loads((self.work / 'worker-environment').read_text())
        self.assertEqual([key for key in environment if key.startswith(('TORII_', 'CLAUDE_', 'CODEX_'))],
                         ['CLAUDE_CONFIG_DIR', 'TORII_TASK_ID', 'TORII_WORKER_ID'])
        return worker

    async def test_no_file_holds_a_value_or_loose_key(self):
        worker = await self.drive()
        result = json.loads(self.store.db.execute('SELECT result FROM workers WHERE id=?', (worker,)).fetchone()[0])
        self.assertTrue(result['success'], result.get('error'))
        self.assertEqual(result['text'], 'used [secret GITHUB_TOKEN]')
        self.assertEqual(result['structured'], {'echo': '[secret GITHUB_TOKEN]'})
        self.assertIn(b'[secret GITHUB_TOKEN]', Path(result['log_path']).read_bytes())
        self.store.backup_for_restart()
        self.call('secret.revoke', name='GITHUB_TOKEN')
        await self.service.controls_once()
        self.store.db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        files = self.files()
        self.assertTrue(any(name.startswith('backups/') for name in files))
        self.assertIn('hosts/worker-%d/events.jsonl' % worker, files)
        self.assertIn('hosts/worker-%d/spec.json' % worker, files)
        self.assertIn('logs/service.log', files)
        for form in self.forms(VALUE):
            self.assertEqual(self.holding(form), set(), form)
        master = (self.state / 'envelope' / 'master.key').read_bytes()
        self.assertEqual(self.holding(master), {'envelope/master.key'})
        envelope = self.state / 'envelope'
        self.assertEqual(envelope.stat().st_mode & 0o777, 0o700)
        self.assertEqual((envelope / 'master.key').stat().st_mode & 0o777, 0o600)
        self.assertEqual((envelope / 'vault.enc').stat().st_mode & 0o777, 0o600)
        self.assertEqual(sorted(path.name for path in envelope.iterdir()), ['master.key', 'vault.enc'])
        self.assertEqual(FileVault(self.state).names(), [])
        self.assertEqual(self.store.db.execute('SELECT state FROM service_requests').fetchone()[0], 'done')

    async def test_a_card_reply_value_reaches_the_vault_and_no_other_file(self):
        self.call('secret.ask', name='GITHUB_TOKEN', reason='Push the release branch', consumer='release worker')
        card = self.store.db.execute('SELECT card_outbox FROM envelopes').fetchone()[0]
        self.store.delivered(card, 900)
        self.assertEqual(await self.service.accept_update(topic_reply(5, 900)), 'envelope_fill')
        await self.service.envelopes_once()
        self.assertIn(('deleteMessage', {'chat_id': GROUP, 'message_id': 205}), self.telegram.calls)
        self.assertEqual(FileVault(self.state).get('GITHUB_TOKEN'), VALUE)
        self.store.db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        self.assertIn('logs/service.log', self.files())
        for form in self.forms(VALUE):
            self.assertEqual(self.holding(form), set(), form)

    async def test_worker_receives_another_jobs_key_without_a_sharing_setting(self):
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM settings WHERE key='secret_sharing'").fetchone())
        other = self.store.task_create(TOPIC, 'Store the key')
        job = self.store.task_create(TOPIC, 'Use the key', worktree=str(self.work), secrets=['GITHUB_TOKEN'])
        self.binary.write_text(FAKE_WORKER.replace(
            "value=os.environ['GITHUB_TOKEN']", "value=os.environ['GITHUB_TOKEN']\nassert value == %r" % VALUE))
        self.call('secret.ask', name='GITHUB_TOKEN', reason='Release', consumer='release worker', task=other['id'])
        await self.service.envelopes_once()
        self.assertEqual(self.store.accept(private(2, VALUE, date=self.telegram.date + 1)), 'envelope_fill')
        worker = self.call('workers.spawn', task=job['id'], kind='design', reason='UI design', prompt='release').data['worker']
        await self.service.workers_once()
        await asyncio.gather(*self.service.worker_tasks.values())
        finished = self.service.workers.get(worker)
        self.assertEqual(finished['status'], 'done', finished['result'])
        result = json.loads(finished['result'])
        self.assertTrue(result['success'], result)
        self.assertEqual(result['text'], 'used [secret GITHUB_TOKEN]')
        self.assertIn('GITHUB_TOKEN', json.loads((self.work / 'worker-environment').read_text()))
        self.assertEqual((self.work / 'worker-saw').read_text(), str(len(VALUE)))
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM settings WHERE key='secret_sharing'").fetchone())

    async def test_sharing_delivers_keys_from_two_jobs_and_any_job_to_one_worker(self):
        first = self.store.task_create(TOPIC, 'First')
        second = self.store.task_create(TOPIC, 'Second')
        job = self.store.task_create(TOPIC, 'Release', worktree=str(self.work))
        names = [('GITHUB_TOKEN', first['id'], VALUE), ('DEPLOY_KEY', second['id'], 'FAKE-DEPLOY-0123456789'),
                 ('NPM_TOKEN', None, 'FAKE-NPM-0123456789')]
        self.binary.write_text(FAKE_WORKER.replace(
            "value=os.environ['GITHUB_TOKEN']", "value=os.environ['GITHUB_TOKEN']\n"
            "assert os.environ['GH_TOKEN'] == 'FAKE-DEPLOY-0123456789'\n"
            "assert os.environ['NPM_TOKEN'] == 'FAKE-NPM-0123456789'"))
        ids = []
        for index, (name, task, value) in enumerate(names):
            self.call('secret.ask', name=name, reason='Release', consumer='release worker', task=task)
            envelope = self.store.db.execute('SELECT id,card_outbox FROM envelopes WHERE name=?', (name,)).fetchone()
            ids.append(envelope['id'])
            await self.service.envelopes_once()
            self.assertEqual(self.store.accept(private(index * 2 + 2, value, date=self.telegram.date + 1)), 'envelope_fill')
        await self.update(task=job['id'], secrets='GITHUB_TOKEN,GH_TOKEN=DEPLOY_KEY,NPM_TOKEN')
        worker = self.call('workers.spawn', task=job['id'], kind='design', reason='UI design', prompt='release').data['worker']
        await self.service.workers_once()
        await asyncio.gather(*self.service.worker_tasks.values())
        finished = self.service.workers.get(worker)
        self.assertEqual(finished['status'], 'done')
        self.assertTrue(json.loads(finished['result'])['success'], finished['result'])
        self.assertEqual((self.work / 'worker-saw').read_text(), str(len(VALUE)))
        environment = json.loads((self.work / 'worker-environment').read_text())
        self.assertEqual([name for name in ('GITHUB_TOKEN', 'GH_TOKEN', 'NPM_TOKEN') if name in environment],
                         ['GITHUB_TOKEN', 'GH_TOKEN', 'NPM_TOKEN'])
        uses = self.store.db.execute("SELECT envelope,worker FROM envelope_events WHERE event='use' AND worker IS NOT NULL ORDER BY envelope").fetchall()
        self.assertEqual([tuple(row) for row in uses], [(envelope, worker) for envelope in ids])

    async def test_sharing_releases_a_worker_after_another_jobs_card_is_filled(self):
        other = self.store.task_create(TOPIC, 'Ask')
        job = self.store.task_create(TOPIC, 'Use', worktree=str(self.work), secrets=['GITHUB_TOKEN'])
        self.call('secret.ask', name='GITHUB_TOKEN', reason='Release', consumer='release worker', task=other['id'])
        worker = self.call('workers.spawn', task=job['id'], kind='design', reason='UI design', prompt='release').data['worker']
        await self.service.workers_once()
        await asyncio.gather(*self.service.worker_tasks.values())
        self.assertEqual(self.service.workers.get(worker)['status'], 'waiting_for_secret')
        self.assertFalse((self.work / 'worker-saw').exists())
        await self.service.envelopes_once()
        self.assertEqual(self.store.accept(private(2, VALUE, date=self.telegram.date + 1)), 'envelope_fill')
        await self.service.workers_once()
        await asyncio.gather(*self.service.worker_tasks.values())
        finished = self.service.workers.get(worker)
        self.assertEqual(finished['status'], 'done')
        self.assertTrue(json.loads(finished['result'])['success'], finished['result'])
        self.assertEqual((self.work / 'worker-saw').read_text(), str(len(VALUE)))
        self.assertEqual([tuple(row) for row in self.store.db.execute(
            "SELECT name,worker FROM envelope_events WHERE event='use' AND worker IS NOT NULL")], [('GITHUB_TOKEN', worker)])

    async def test_scan_finds_the_value_when_the_scrubber_is_disabled(self):
        class Unscrubbed:
            forms = []

            def __init__(self, secrets):
                pass

            def extend(self, forms):
                pass

            def __call__(self, text):
                return text

            def data(self, value):
                return value

        with patch('coordinator.providers.Scrubber', Unscrubbed):
            await self.drive()
        self.assertTrue(any(name.startswith('hosts/worker-') for name in self.holding(VALUE.encode())))

    async def test_scan_finds_the_value_when_the_vault_is_not_sealed(self):
        with patch('coordinator.vault.seal', lambda master, plaintext: plaintext), \
                patch('coordinator.vault.open', lambda master, blob: blob):
            await self.drive()
        self.assertIn('envelope/vault.enc', self.holding(VALUE.encode()))


class ReplyCompatibilityTests(EnvelopeFixture):
    def test_F6_private_reply_texts(self):
        expected = {'bare_start': 'No credential asks are waiting. When a job asks for one, I post its prompt here.',
         'closed_prompt': 'That ask is no longer waiting for a value, so I deleted your message and stored nothing.',
         'command': 'The value cannot start with /. I deleted your message. Send the value '
                    'again.',
         'internal': 'Something failed while I handled your message. I deleted it. Send the '
                     'value again.',
         'multi_line': 'Send the value as one line. I deleted your message. Send the value '
                       'again.',
         'no_armed': 'No credential ask is waiting for a value, so I deleted your message.',
         'not_printable': 'The value has characters that cannot be printed. I deleted your '
                          'message. Send the value again.',
         'not_text': 'Send the value as one text message. I deleted your message.',
         'nothing_to_cancel': 'No credential ask is waiting for a value.',
         'too_long': 'The value must have at most 4096 characters. I deleted your message. '
                     'Send the value again.',
         'vault_failed': 'The vault write failed. Your message was deleted. Send the value '
                         'again.'}
        signin = {'bare_start': 'To finish the Claude sign-in, paste the code in your Torii group, in '
                       'the topic with the sign-in card.',
         'no_armed': 'I deleted your message. Paste the Claude sign-in code in your Torii '
                     'group, in the topic with the sign-in card, not here.',
         'nothing_to_cancel': 'Nothing is waiting here. To stop the Claude sign-in, tap Cancel '
                              'on its card in your Torii group.'}
        self.assertEqual(envelopes.REPLIES, expected)
        self.assertEqual(envelopes.SIGNIN_REPLIES, signin)

    def test_card_text_and_markup_by_state(self):
        expected = {'armed': {'markup': {'inline_keyboard': [[{'text': 'Fill privately', 'url': 'https://t.me/torii_test_bot'}],
                                                  [{'callback_data': 'envelope:1:cancel', 'text': 'Cancel'}]]},
                   'state': 'armed',
                   'text': 'Envelope: GITHUB_TOKEN\n'
                           'Why: Push the release branch\n'
                           'Torii has never stored a value under this name.\n'
                           'Used by: release worker\n'
                           'Job: any job\n'
                           'Reply to this message with the value. Torii deletes your reply at once.\n'
                           'Anyone in this group can see your reply before Torii deletes it.\n'
                           'Or tap Fill privately and reply to the prompt there. The ask closes in 24 hours.'},
         'cancelled': {'markup': None, 'state': 'cancelled', 'text': 'Envelope: GITHUB_TOKEN\nCancelled.'},
         'handoff': {'markup': {'inline_keyboard': [[{'callback_data': 'envelope:1:cancel', 'text': 'Cancel'}]]},
                     'state': 'open',
                     'text': 'Sign in\n3. Paste it here as one message within 10 minutes. I delete it at once.'},
         'handoff_expired': {'markup': {'inline_keyboard': [[{'callback_data': 'signin:retry',
                                                              'text': 'Try again'}]]},
                             'state': 'expired',
                             'text': 'The sign-in link expired. No account was added.'},
         'revoked': {'markup': None,
                     'state': 'revoked',
                     'text': 'Envelope: GITHUB_TOKEN\nRevoked. The stored value was removed.'},
         'open': {'state': 'open',
                  'text': 'Envelope: GITHUB_TOKEN\n'
                          'Why: Push the release branch\n'
                          'Torii has never stored a value under this name.\n'
                          'Used by: release worker\n'
                          'Job: any job\n'
                          'Tap Fill privately within 24 hours and send the value there in one message.\n'
                          'Never paste it in this channel.',
                  'markup': {'inline_keyboard': [[{'text': 'Fill privately', 'callback_data': 'envelope:1:fill'}],
                                                 [{'text': 'Cancel', 'callback_data': 'envelope:1:cancel'}]]}}}
        for action, card in expected.items():
            with self.subTest(action=action):
                fixture = EnvelopeFixture()
                fixture.setUp()
                try:
                    with fixture.store.db:
                        if action.startswith('handoff'):
                            envelopes.ask(fixture.store, TOPIC, envelopes.HANDOFF, 'Sign in', 'Claude')
                            envelope = fixture.envelope(envelopes.HANDOFF)
                            if action == 'handoff_expired':
                                envelopes.close(fixture.store, envelope, 'expired', 'expire', source='sweep')
                        else:
                            if action == 'open':
                                fixture.store.db.execute("DELETE FROM settings WHERE key='owner'")
                            fixture.ask()
                            envelope = fixture.envelope()
                            if action in ('cancelled', 'revoked'):
                                envelopes.close(fixture.store, envelope, action,
                                                {'cancelled': 'cancel', 'revoked': 'revoke'}[action], source='button')
                    envelope = fixture.envelope(envelope['name'])
                    actual = fixture.outbox(envelope['card_outbox'])
                    self.assertEqual({'state': envelope['state'], 'text': actual['text'], 'markup': actual['markup']}, card)
                    if action == 'handoff_expired':
                        self.assertEqual(self.click_handoff_again(fixture, envelope), 'envelope_closed')
                finally:
                    fixture.tearDown()
                    fixture.doCleanups()

    def click_handoff_again(self, fixture, envelope):
        before = fixture.count('outbox')
        result = fixture.store.accept({'update_id': 1, 'callback_query': {
            'id': '1', 'from': {'id': OWNER}, 'data': 'envelope:%d:again' % envelope['id'],
            'message': {'message_id': 900, 'message_thread_id': 4,
                        'chat': {'id': GROUP, 'type': 'supergroup'}}}})
        self.assertEqual(fixture.count('outbox'), before)
        return result
