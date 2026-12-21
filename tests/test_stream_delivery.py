"""The final of a previewed parent turn on the bound Telegram message: promotion, replacement, cleanup and holds."""

import asyncio
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from coordinator import (albums, control_api, outbox_files, parent_replies, parent_state, parent_streams, setup_flow,
                         stream_delivery, stream_stops)
from coordinator.service import Service
from coordinator.store import Store
from coordinator.telegram import Telegram, TelegramError
from tests.test_service import TOPIC, ServiceTestsSupport


CHAT = -10042
PREVIEW = 71
TABLE = 'Results\n\n| Name | Value |\n| --- | --- |\n| a | 1 |\n| b | 2 |'
QUOTE = 'Log\n\n<blockquote expandable>\nline one\nline two\n</blockquote>'
PR2_STREAMS = """CREATE TABLE parent_streams (
    turn_id TEXT PRIMARY KEY, host TEXT NOT NULL, turn TEXT NOT NULL, session_key TEXT NOT NULL, provider TEXT NOT NULL,
    native TEXT, topic TEXT NOT NULL, chat INTEGER NOT NULL, thread INTEGER NOT NULL, owner INTEGER, reply_to INTEGER,
    members TEXT NOT NULL, decision TEXT NOT NULL DEFAULT 'active', telegram TEXT NOT NULL DEFAULT 'none',
    telegram_message INTEGER, sequence INTEGER NOT NULL DEFAULT 0, created REAL NOT NULL, updated REAL NOT NULL,
    stop_cause TEXT, stop_update INTEGER, interrupt TEXT, dispatch TEXT, owners TEXT, UNIQUE(host,turn))"""


def refused(reason):
    return TelegramError(400, reason=reason)


class StreamDeliveryCase(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        token = self.root / 'token'
        token.write_text('test-token')
        self.api = Telegram(token, self.store)
        self.api.call = self.call
        self.service.telegram = self.api
        self.calls, self.answers, self.next_id = [], [], 900
        self.session = SimpleNamespace(store=self.store, key='coordinator', host_id='h1', provider='codex',
                                       session_id='native-1', account_alias=None, retries_in_place=False, _rows={})
        self.owner = self.store.message_save(TOPIC, 'owner', 'Go', telegram_message=70)
        with self.store.db:
            self.store.db.execute("UPDATE messages SET delivered='received',turn_started=1 WHERE id=?",
                                  (self.owner['id'],))
            self.store.put('coordinator_host', {'id': 'h1'})
        parent_replies.started(self.session, 'turn-1', {self.owner['id']})
        self.assertTrue(parent_streams.register(self.session, 'turn-1', {self.owner['id']}, True))
        self.handle = self.stream()['turn_id']

    async def call(self, method, **data):
        self.calls.append((method, data))
        answer = self.answers.pop(0) if self.answers else {'message_id': self.next_id + len(self.calls)}
        if isinstance(answer, Exception):
            raise answer
        return answer

    def stream(self):
        return self.store.db.execute('SELECT * FROM parent_streams WHERE turn=?', ('turn-1',)).fetchone()

    def bind(self, message_id=PREVIEW):
        sequence = stream_delivery.creating(self.store, self.handle)
        self.assertTrue(stream_delivery.bind(self.store, self.handle, sequence, message_id))

    def close(self, text):
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(self.session, 'turn-1', {self.owner['id']}, text)

    def rows(self):
        return [dict(row) for row in self.store.db.execute('SELECT * FROM outbox ORDER BY id')]

    def methods(self):
        return [method for method, _ in self.calls]

    def due(self):
        with self.store.db:
            self.store.db.execute('UPDATE outbox SET next_attempt=0,retry_scheduled=0')
            self.store.db.execute('UPDATE parent_streams SET retry_at=0')

    def reset(self):
        with self.store.db:
            self.store.db.execute('UPDATE parent_reply_turns SET outbox=NULL,checked=0')
            self.store.db.execute('DELETE FROM outbox')
            self.store.db.execute('DELETE FROM settings WHERE key GLOB ?', (albums.MARKER + '*',))
            self.store.db.execute("UPDATE parent_streams SET decision='active',action=NULL,finals=NULL,telegram='none',"
                                  "telegram_message=NULL,reply_to=70,released=0,attempts=0,retry_at=0,"
                                  "uncertain=NULL,operation=NULL,refusals=0")
        self.calls.clear()

    async def drain(self):
        while await stream_delivery.clean_once(self.service) or await self.service.deliver_once():
            pass

    def held(self):
        marker = self.store.get(albums.MARKER + str(self.rows()[0]['id']))
        return bool(marker and marker.get('held'))


class PromotionTests(StreamDeliveryCase):
    async def test_one_text_answer_edits_the_bound_preview_with_html_and_no_keyboard(self):
        self.bind()
        self.close('**Done.** See https://example.test')
        row = self.rows()[0]
        self.assertEqual((row['edit_message'], row['stream'], row['reply_to']), (PREVIEW, 'edit', 70))
        stream = self.stream()
        self.assertEqual((stream['decision'], stream['action'], json.loads(stream['finals'])),
                         ('sealed', 'edit', [row['id']]))
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.calls, [('editMessageText', {
            'chat_id': CHAT, 'message_id': PREVIEW, 'text': '<b>Done.</b> See https://example.test',
            'parse_mode': 'HTML', 'reply_markup': {'inline_keyboard': []}, 'link_preview_options': {'is_disabled': True}})])
        self.assertEqual((self.rows()[0]['delivered'], self.rows()[0]['telegram_message']), (1, PREVIEW))
        owner = dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (self.owner['id'],)).fetchone())
        self.assertTrue(parent_state.owner_replied(self.store, TOPIC, owner))
        self.assertFalse(await stream_delivery.clean_once(self.service))
        self.assertEqual(len(self.calls), 1)

    async def test_an_entity_rejection_retries_plain_text_on_the_same_message(self):
        self.bind()
        self.close('**Done.**')
        self.answers = [refused('parse_failed')]
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.methods(), ['editMessageText', 'editMessageText'])
        plain = self.calls[1][1]
        self.assertEqual((plain['message_id'], plain['text'], 'parse_mode' in plain), (PREVIEW, 'Done.', False))
        self.assertEqual(plain['reply_markup'], {'inline_keyboard': []})
        self.assertEqual(self.rows()[0]['delivered'], 1)

    async def test_an_unchanged_message_counts_as_the_delivered_edit(self):
        self.bind()
        self.close('Done.')
        self.answers = [refused('message_not_modified')]
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual((self.methods(), self.rows()[0]['delivered']), (['editMessageText'], 1))

    async def test_a_lost_edit_retries_the_same_message_and_never_sends_a_second_answer(self):
        self.bind()
        self.close('Done.')
        self.answers = [TelegramError('network-or-invalid-response'), refused('parse_failed'), refused('parse_failed')]
        self.assertTrue(await self.service.deliver_once())
        row = self.rows()[0]
        self.assertEqual((row['delivered'], row['edit_message'], row['attempts']), (0, PREVIEW, 1))
        self.due()
        await self.service.deliver_once()
        self.assertEqual(self.rows()[0]['edit_message'], PREVIEW)
        self.due()
        await self.service.deliver_once()
        self.assertNotIn('sendMessage', self.methods())
        self.assertEqual({data['message_id'] for _, data in self.calls}, {PREVIEW})

    async def test_an_edit_rejected_on_every_attempt_becomes_one_new_send_after_cleanup(self):
        self.bind()
        self.close('Done.')
        for _ in range(stream_delivery.GIVE_UP):
            self.answers = [refused('parse_failed'), refused('parse_failed')]
            self.due()
            await self.service.deliver_once()
        self.assertEqual(self.methods(), ['editMessageText'] * 2 * stream_delivery.GIVE_UP)
        row = self.rows()[0]
        self.assertEqual((row['retired'], row['edit_message'], row['stream']), (0, None, 'html'))
        self.assertEqual((self.stream()['telegram'], self.stream()['action']), ('cleanup_due', 'replace'))
        self.assertIsNone(self.store.get(albums.MARKER + str(row['id'])))
        self.due()
        await self.drain()
        self.assertEqual(self.methods()[-2:], ['deleteMessage', 'sendMessage'])

    async def test_a_long_flood_wait_holds_the_cleanup_and_a_stale_marker_clears_when_the_loop_starts(self):
        self.bind()
        self.close('\n\n'.join('x' * 3000 for _ in range(2)))
        self.answers = [TelegramError(429, retry_after=900)]
        self.assertTrue(await stream_delivery.clean_once(self.service))
        self.assertFalse(await stream_delivery.clean_once(self.service))
        self.assertEqual(self.methods(), ['deleteMessage'])
        with self.store.db:
            self.store.db.execute("UPDATE parent_streams SET operation='cleanup',retry_at=0")
        self.assertFalse(await stream_delivery.clean_once(self.service))
        loop = asyncio.ensure_future(stream_delivery.run(self.service))
        try:
            for _ in range(20):
                await asyncio.sleep(0)
            self.assertEqual(self.stream()['telegram'], 'gone')
        finally:
            loop.cancel()
            await asyncio.gather(loop, return_exceptions=True)

    async def test_a_receipt_recovered_at_restart_delivers_the_edit_without_a_call(self):
        self.bind()
        self.close('Done.')
        row = self.store.pending_delivery(False, ())
        key = (row['id'], outbox_files.fingerprint(row))
        directory = self.store.directory / 'outbox-receipts'
        directory.mkdir(mode=0o700)
        (directory / ('%d.json' % row['id'])).write_text(json.dumps([key[1], PREVIEW]))
        outbox_files.recover_accepted(self.store)
        self.assertEqual(self.rows()[0]['delivered'], 1)
        self.assertFalse(await self.service.deliver_once())
        self.assertEqual(self.calls, [])

    async def test_a_local_server_edits_a_table_or_expandable_quote_as_html(self):
        for text in (TABLE, QUOTE):
            with self.subTest(text=text[:5]):
                self.reset()
                self.bind()
                self.api._local = True
                with patch.object(stream_delivery, 'local', return_value=True):
                    self.close(text)
                    self.assertTrue(await self.service.deliver_once())
                self.assertEqual(self.methods(), ['editMessageText'])
                self.assertEqual(self.calls[0][1]['message_id'], PREVIEW)


class ReplacementTests(StreamDeliveryCase):
    async def test_a_cloud_table_or_expandable_quote_replaces_the_preview_with_a_rich_message(self):
        for text in (TABLE, QUOTE):
            with self.subTest(text=text[:5]):
                self.reset()
                self.bind()
                self.close(text)
                row = self.rows()[0]
                self.assertEqual((row['edit_message'], row['stream'], row['reply_to']), (None, 'rich', 70))
                self.assertFalse(await self.service.deliver_once())
                self.assertTrue(await stream_delivery.clean_once(self.service))
                self.assertTrue(await self.service.deliver_once())
                self.assertEqual(self.methods(), ['deleteMessage', 'sendRichMessage'])
                self.assertEqual(self.calls[0][1], {'chat_id': CHAT, 'message_id': PREVIEW})
                sent = self.calls[1][1]
                self.assertEqual((sent['message_thread_id'], sent['reply_parameters']['message_id']), (4, 70))
                self.assertIsNone(self.store.get(albums.MARKER + str(row['id'])))

    async def test_a_rich_format_rejection_pins_html_then_plain_one_attempt_at_a_time(self):
        self.bind()
        self.close(TABLE)
        row_id = self.rows()[0]['id']
        await stream_delivery.clean_once(self.service)
        self.answers = [refused('rich_invalid')]
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual((self.rows()[0]['stream'], self.rows()[0]['delivered']), ('html', 0))
        self.assertIsNone(self.store.get(albums.MARKER + str(row_id)))
        self.answers = [refused('parse_failed')]
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.rows()[0]['stream'], 'plain')
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.methods(), ['deleteMessage', 'sendRichMessage', 'sendMessage', 'sendMessage'])
        self.assertEqual(self.calls[2][1]['parse_mode'], 'HTML')
        self.assertNotIn('parse_mode', self.calls[3][1])
        self.assertEqual(self.rows()[0]['delivered'], 1)

    async def test_parts_replace_the_preview_once_before_part_one_and_stop_at_four(self):
        self.bind()
        self.close('\n\n'.join('Paragraph %d ' % index + 'x' * 3000 for index in range(9)))
        rows = self.rows()
        self.assertEqual(len(rows), 4)
        self.assertIn('Cut here', rows[-1]['text'])
        self.assertEqual({row['stream'] for row in rows}, {'html'})
        self.assertEqual(json.loads(self.stream()['finals']), [row['id'] for row in rows])
        self.assertEqual(self.rows()[0]['reply_to'], 70)
        await self.drain()
        self.assertEqual(self.methods(), ['deleteMessage'] + ['sendMessage'] * 4)
        self.assertEqual(self.stream()['telegram'], 'gone')
        self.assertEqual([row['delivered'] for row in self.rows()], [1, 1, 1, 1])

    async def test_output_after_the_preview_forces_replacement(self):
        self.bind()
        with self.store.db:
            self.store.enqueue_report(TOPIC, 'A job note')
        self.close('Done.')
        self.assertEqual(self.rows()[-1]['stream'], 'html')
        self.assertEqual(self.stream()['telegram'], 'cleanup_due')

    async def test_a_steer_confirmed_after_the_preview_replaces_it_and_quotes_the_steer(self):
        self.bind()
        steer = self.store.message_save(TOPIC, 'owner', 'Steer', telegram_message=72)
        with self.store.db:
            self.store.db.execute("UPDATE messages SET delivered='received',turn_started=1 WHERE id=?", (steer['id'],))
        self.assertTrue(parent_streams.register(self.session, 'turn-1', {steer['id']}, False))
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(self.session, 'turn-1', {self.owner['id'], steer['id']}, 'Done.')
        self.assertEqual((self.rows()[0]['reply_to'], self.rows()[0]['stream']), (72, 'html'))
        await self.drain()
        self.assertEqual(self.methods(), ['deleteMessage', 'sendMessage'])
        self.assertEqual(self.calls[0][1]['message_id'], PREVIEW)
        self.assertEqual(self.calls[1][1]['reply_parameters']['message_id'], 72)

    async def test_a_missing_target_becomes_one_guarded_new_send(self):
        self.bind()
        self.close('Done.')
        self.answers = [refused('message_not_found')]
        self.assertTrue(await self.service.deliver_once())
        row = self.rows()[0]
        self.assertEqual((row['edit_message'], row['stream'], row['delivered']), (None, 'html', 0))
        self.assertEqual((self.stream()['telegram'], self.stream()['action']), ('gone', 'replace'))
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.methods(), ['editMessageText', 'sendMessage'])
        self.assertEqual(self.calls[1][1]['reply_parameters']['message_id'], 70)
        self.assertEqual(self.rows()[0]['delivered'], 1)

    async def test_a_target_gone_after_an_unanswered_edit_waits_for_the_owner(self):
        self.bind()
        self.close('Done.')
        self.answers = [TelegramError('network-or-invalid-response'), refused('message_not_found')]
        await self.service.deliver_once()
        self.due()
        await self.service.deliver_once()
        row = self.rows()[0]
        self.assertEqual((row['edit_message'], row['stream'], row['delivered']), (None, 'html', 0))
        self.assertTrue(self.store.get(albums.MARKER + str(row['id']))['held'])
        self.due()
        await self.service.deliver_once()
        self.assertEqual(self.methods(), ['editMessageText', 'editMessageText'])
        with self.store.db:
            result = control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'retry': True})
        self.assertTrue(result.ok, result.text)
        await self.service.deliver_once()
        self.assertEqual(self.methods()[-1], 'sendMessage')

    async def test_a_target_that_refuses_edits_is_cleaned_before_the_new_send(self):
        self.bind()
        self.close('Done.')
        self.answers = [refused('message_locked')]
        await self.service.deliver_once()
        self.assertEqual(self.stream()['telegram'], 'cleanup_due')
        self.assertFalse(await self.service.deliver_once())
        await self.drain()
        self.assertEqual(self.methods(), ['editMessageText', 'deleteMessage', 'sendMessage'])

    async def test_an_unknown_create_never_sends_a_preview_again_and_sends_the_final_guarded(self):
        sequence = stream_delivery.creating(self.store, self.handle)
        stream_delivery.create_lost(self.store, self.handle, sequence)
        self.assertIsNone(stream_delivery.creating(self.store, self.handle))
        self.assertEqual((self.stream()['telegram'], self.stream()['uncertain']), ('unknown', 'create'))
        self.close('Done.')
        await self.drain()
        self.assertEqual(self.methods(), ['sendMessage'])
        self.assertEqual(self.rows()[0]['stream'], 'html')
        self.assertTrue(stream_delivery.bind(self.store, self.handle, sequence, 75))
        self.assertEqual(self.stream()['telegram'], 'cleanup_due')
        await self.drain()
        self.assertEqual(self.calls[-1], ('deleteMessage', {'chat_id': CHAT, 'message_id': 75}))

    async def test_an_edit_in_flight_at_the_close_forces_replacement_and_waits_for_its_outcome(self):
        self.bind()
        sequence = stream_delivery.editing(self.store, self.handle)
        self.close('Done.')
        self.assertEqual((self.rows()[0]['stream'], self.stream()['telegram']), ('html', 'cleanup_due'))
        self.assertFalse(await stream_delivery.clean_once(self.service))
        self.assertFalse(await self.service.deliver_once())
        stream_delivery.edited(self.store, self.handle, sequence, 'unknown')
        self.assertEqual(self.stream()['uncertain'], 'edit')
        await self.drain()
        self.assertEqual(self.methods(), ['deleteMessage', 'sendMessage'])

    async def test_a_restart_turns_operations_in_flight_into_uncertainty(self):
        self.bind()
        stream_delivery.editing(self.store, self.handle)
        stream_delivery.recover(self.store)
        self.assertEqual((self.stream()['operation'], self.stream()['uncertain']), (None, 'edit'))
        self.close('Done.')
        self.assertEqual(self.rows()[0]['stream'], 'html')


class UncertainEditTests(StreamDeliveryCase):
    async def lost_then(self, answers, attempts=1):
        self.bind()
        self.close('Done.')
        self.answers = [TelegramError('network-or-invalid-response')] + list(answers)
        for _ in range(attempts + 1):
            self.due()
            await self.service.deliver_once()

    async def test_a_refusal_after_a_lost_edit_holds_the_edit_without_cleanup_or_a_new_send(self):
        cases = (('locked', [refused('message_locked')], 1),
                 ('refused', [refused('parse_failed')] * 2 * stream_delivery.GIVE_UP, stream_delivery.GIVE_UP))
        for name, answers, attempts in cases:
            with self.subTest(name):
                self.reset()
                await self.lost_then(answers, attempts)
                row = self.rows()[0]
                self.assertTrue(self.held())
                self.assertEqual((row['edit_message'], row['stream'], self.stream()['telegram']), (PREVIEW, 'edit', 'bound'))
                self.due()
                await self.drain()
                self.assertEqual(set(self.methods()), {'editMessageText'})
                with self.store.db:
                    result = control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'ids': '[%d]' % PREVIEW})
                self.assertTrue(result.ok, result.text)
                self.assertEqual((self.rows()[0]['delivered'], self.rows()[0]['telegram_message']), (1, PREVIEW))

    async def test_an_owner_retry_of_a_held_edit_allows_one_replacement(self):
        await self.lost_then([refused('message_locked'), refused('message_locked')])
        self.assertTrue(self.held())
        with self.store.db:
            result = control_api.call(self.store, 'outbox.resolve', {'outbox': self.rows()[0]['id'], 'retry': True})
        self.assertTrue(result.ok, result.text)
        await self.drain()
        self.assertEqual(self.methods(), ['editMessageText'] * 3 + ['deleteMessage', 'sendMessage'])

    async def test_refusals_count_apart_from_answers_that_never_reached_the_preview(self):
        self.bind()
        self.close('Done.')
        self.answers = [TelegramError(429, retry_after=1)] + [refused('parse_failed')] * 2 * (stream_delivery.GIVE_UP - 1)
        for _ in range(stream_delivery.GIVE_UP):
            self.due()
            await self.service.deliver_once()
        self.assertEqual((self.rows()[0]['attempts'], self.rows()[0]['stream']), (stream_delivery.GIVE_UP, 'edit'))
        self.answers = [refused('parse_failed')] * 2
        self.due()
        await self.service.deliver_once()
        self.assertEqual((self.rows()[0]['stream'], self.stream()['action']), ('html', 'replace'))

    async def test_a_crash_while_an_edit_is_out_leaves_it_uncertain(self):
        self.bind()
        self.close('Done.')
        committed = []

        async def crash(method, **data):
            self.calls.append((method, data))
            with closing(sqlite3.connect(str(self.store.directory / 'state.sqlite'))) as other:
                committed.append(other.execute('SELECT operation FROM parent_streams').fetchone()[0])
            raise asyncio.CancelledError()
        self.api.call = crash
        with self.assertRaises(asyncio.CancelledError):
            await self.service.deliver_once()
        self.assertEqual(committed, ['edit'])
        await self.service.shutdown([])
        self.store.close()
        self.store = Store(self.store.directory)
        self.session.store = self.store
        self.service = Service(self.store, self.api, self.runner, self.root)
        stream_delivery.recover(self.store)
        self.assertEqual((self.stream()['operation'], self.stream()['uncertain']), (None, 'edit'))
        self.api.call = self.call
        self.answers = [refused('message_locked')]
        await self.drain()
        self.assertEqual(self.methods(), ['editMessageText', 'editMessageText'])
        self.assertTrue(self.held())


class RouteTests(StreamDeliveryCase):
    async def test_a_migrated_chat_gets_the_final_as_a_new_message_never_an_edit(self):
        self.bind()
        self.close('Done.')
        with self.store.transaction():
            self.assertTrue(setup_flow.migrate(self.store, CHAT, -10043))
        await self.drain()
        self.assertEqual(self.methods(), ['sendMessage'])
        self.assertEqual(self.calls[0][1]['chat_id'], -10043)
        self.assertEqual((self.stream()['telegram'], self.rows()[0]['delivered']), ('gone', 1))

    async def test_a_migration_after_a_lost_edit_holds_the_new_send(self):
        self.bind()
        self.close('Done.')
        self.answers = [TelegramError('network-or-invalid-response')]
        await self.service.deliver_once()
        with self.store.transaction():
            setup_flow.migrate(self.store, CHAT, -10043)
        self.due()
        await self.drain()
        self.assertEqual(self.methods(), ['editMessageText'])
        self.assertTrue(self.held())

    async def test_an_unpaired_chat_drops_the_cleanup_without_a_call(self):
        self.bind()
        self.close(TABLE)
        setup_flow.replace_pairing(self.store)
        await stream_delivery.clean_once(self.service)
        self.assertEqual((self.calls, self.stream()['telegram']), ([], 'gone'))

    async def test_a_removed_bot_reports_once_and_cleans_after_it_returns(self):
        self.bind()
        self.close(TABLE)
        self.answers = [TelegramError(403, reason='chat_error')]
        self.assertTrue(await stream_delivery.clean_once(self.service))
        with self.store.db:
            self.store.put('setup_problem', 'removed')
        for _ in range(3):
            with patch('time.time', return_value=self.stream()['retry_at'] + 1):
                self.assertFalse(await stream_delivery.clean_once(self.service))
        self.assertEqual(self.methods(), ['deleteMessage'])
        count = "SELECT COUNT(*) FROM problems WHERE code='stream-cleanup-failed'"
        self.assertEqual(self.store.db.execute(count).fetchone()[0], 1)
        with self.store.db:
            self.store.put('setup_problem', None)
        self.due()
        self.assertTrue(await stream_delivery.clean_once(self.service))
        self.assertEqual((self.methods(), self.stream()['telegram']), (['deleteMessage'] * 2, 'gone'))
        self.assertEqual(self.store.db.execute(count).fetchone()[0], 1)


class CleanupTests(StreamDeliveryCase):
    async def test_a_refused_delete_neutralizes_the_preview_in_place(self):
        cases = (([refused('message_locked')], 'Answer follows.', ['deleteMessage', 'editMessageText']),
                 ([refused('message_locked'), refused('message_locked')], None,
                  ['deleteMessage', 'editMessageText', 'editMessageReplyMarkup']))
        for answers, label, methods in cases:
            with self.subTest(methods=methods):
                self.reset()
                self.calls.clear()
                self.bind()
                self.close('\n\n'.join('x' * 3000 for _ in range(2)))
                self.answers = list(answers)
                await self.drain()
                self.assertEqual(self.methods()[:len(methods)], methods)
                self.assertNotIn('Answer follows.', [data.get('text') for method, data in self.calls
                                                     if method == 'sendMessage'])
                if label:
                    self.assertEqual(self.calls[1][1], {'chat_id': CHAT, 'message_id': PREVIEW, 'text': label,
                                                        'reply_markup': {'inline_keyboard': []}})
                else:
                    self.assertEqual(self.calls[2][1]['reply_markup'], {'inline_keyboard': []})
                self.assertEqual(self.stream()['telegram'], 'gone')

    async def test_a_suppressed_final_only_closes_the_preview(self):
        self.bind()
        self.close(None)
        self.assertEqual((self.rows(), self.stream()['action']), ([], 'close'))
        self.answers = [refused('message_locked')]
        await self.drain()
        self.assertEqual(self.calls[1][1]['text'], 'Preview closed.')
        self.assertNotIn('sendMessage', self.methods())

    async def test_a_failed_cleanup_releases_the_final_and_retries_with_backoff(self):
        self.bind()
        self.close('\n\n'.join('x' * 3000 for _ in range(2)))
        self.answers = [TelegramError('network-or-invalid-response')]
        self.assertTrue(await stream_delivery.clean_once(self.service))
        stream = self.stream()
        self.assertEqual((stream['telegram'], stream['released'], stream['attempts']), ('cleanup_due', 1, 1))
        self.assertGreater(stream['retry_at'], time.time())
        self.assertTrue(await self.service.deliver_once())
        self.assertFalse(await stream_delivery.clean_once(self.service))
        self.due()
        self.assertTrue(await stream_delivery.clean_once(self.service))
        self.assertEqual(self.stream()['telegram'], 'gone')
        self.assertEqual(self.methods()[:3], ['deleteMessage', 'sendMessage', 'deleteMessage'])

    async def test_a_flood_wait_on_the_first_cleanup_holds_the_final_until_it_ends(self):
        self.bind()
        self.close(TABLE)
        self.answers = [TelegramError(429, retry_after=900)]
        self.assertTrue(await stream_delivery.clean_once(self.service))
        self.assertEqual(self.stream()['released'], 0)
        self.assertFalse(await self.service.deliver_once())
        self.due()
        await self.drain()
        self.assertEqual(self.methods(), ['deleteMessage', 'deleteMessage', 'sendRichMessage'])

    async def test_cleanup_waits_for_a_lane_that_sends_for_its_topic(self):
        self.bind()
        self.close('\n\n'.join('x' * 3000 for _ in range(2)))
        self.service.delivering[False] = TOPIC
        self.assertFalse(await stream_delivery.clean_once(self.service))
        del self.service.delivering[False]
        self.service.stream_cleaning.add(TOPIC)
        self.assertIn(TOPIC, stream_delivery.busy(self.service))
        self.service.stream_cleaning.clear()
        self.assertIn(TOPIC, stream_delivery.busy(self.service))
        self.assertTrue(await stream_delivery.clean_once(self.service))
        self.assertNotIn(TOPIC, stream_delivery.busy(self.service))

    async def test_an_earlier_row_goes_out_before_the_cleanup_starts(self):
        self.bind()
        with self.store.db:
            self.store.db.execute('UPDATE parent_streams SET outbox_mark=-1')
            first = self.store.enqueue_report(TOPIC, 'Earlier note')
        self.close('Done.')
        self.assertFalse(await stream_delivery.clean_once(self.service))
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.calls[0][1]['text'], 'Earlier note')
        self.assertEqual(self.rows()[0]['id'], first)
        await self.drain()
        self.assertEqual(self.methods(), ['sendMessage', 'deleteMessage', 'sendMessage'])


class ReportTests(StreamDeliveryCase):
    def send(self, turn):
        with self.store.db:
            return control_api.call(self.store, 'telegram.send', {'text': 'Report'}, topic=TOPIC, source='mcp',
                                    caller=TOPIC, turn={'host': 'h1', 'turn': turn})

    async def test_an_agent_report_seals_the_turn_and_cleans_the_preview_untouched(self):
        self.bind()
        self.assertTrue(self.send(self.handle).ok)
        stream = self.stream()
        self.assertEqual((stream['decision'], stream['action'], stream['telegram']), ('sealed', 'report', 'cleanup_due'))
        self.close('Final text')
        self.assertEqual([(row['kind'], row['stream'], row['edit_message']) for row in self.rows()],
                         [('report', None, None)])
        await self.drain()
        self.assertEqual(self.methods(), ['deleteMessage', 'sendMessage'])

    async def test_a_late_report_after_a_promoted_final_is_its_own_message(self):
        self.bind()
        self.close('Done.')
        self.assertTrue(self.send(self.handle).ok)
        await self.drain()
        self.assertEqual(self.methods(), ['editMessageText', 'sendMessage'])
        self.assertEqual(self.stream()['action'], 'edit')


class HoldTests(StreamDeliveryCase):
    async def replacement(self):
        self.bind()
        self.close('\n\n'.join('x' * 3000 for _ in range(2)))
        await stream_delivery.clean_once(self.service)
        return self.rows()[0]['id']

    async def test_a_lost_replacement_holds_until_the_owner_resolves_it(self):
        for outcome in ('ids', 'retry'):
            with self.subTest(outcome=outcome):
                self.reset()
                row_id = await self.replacement()
                for answer in (TelegramError('network-or-invalid-response'), TelegramError(408),
                               TelegramError(502), {'ok': True}):
                    self.answers = [answer]
                    self.due()
                    with self.store.db:
                        self.store.db.execute('DELETE FROM settings WHERE key=?', (albums.MARKER + str(row_id),))
                    self.assertTrue(await self.service.deliver_once())
                    marker = self.store.get(albums.MARKER + str(row_id))
                    self.assertTrue(marker and marker.get('held'))
                    self.assertFalse(self.store.outbox_has_pending())
                self.due()
                sends = self.methods().count('sendMessage')
                self.assertTrue(await self.service.deliver_once())
                self.assertEqual(self.methods().count('sendMessage'), sends)
                problem = self.store.db.execute("SELECT detail FROM problems WHERE code='message-delivery-unknown'"
                                                ).fetchone()[0]
                self.assertIn('outbox.resolve', problem)
                params = {'outbox': row_id, 'ids': '[555]'} if outcome == 'ids' else {'outbox': row_id, 'retry': True}
                with self.store.db:
                    result = control_api.call(self.store, 'outbox.resolve', params)
                self.assertTrue(result.ok, result.text)
                if outcome == 'ids':
                    self.assertEqual((self.rows()[0]['delivered'], self.rows()[0]['telegram_message']), (1, 555))
                else:
                    self.assertTrue(await self.service.deliver_once())
                    self.assertEqual(self.rows()[0]['delivered'], 1)

    async def test_a_success_naming_another_chat_or_thread_holds_the_replacement_with_its_id(self):
        answers = ({'message_id': 555, 'chat': {'id': -10099}, 'message_thread_id': 4, 'is_topic_message': True},
                   {'message_id': 555, 'chat': {'id': CHAT}, 'message_thread_id': 999, 'is_topic_message': True})
        for answer in answers:
            with self.subTest(answer=answer):
                self.reset()
                row_id = await self.replacement()
                self.answers = [answer]
                self.assertTrue(await self.service.deliver_once())
                self.assertEqual(self.rows()[0]['delivered'], 0)
                self.assertTrue(self.held())
                exception = self.store.directory / 'outbox-exceptions' / ('%d.json' % row_id)
                self.assertEqual(json.loads(exception.read_text())[1], [555])
        self.reset()
        await self.replacement()
        self.answers = [{'message_id': 556, 'chat': {'id': CHAT}, 'message_thread_id': 4, 'is_topic_message': True}]
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual((self.rows()[0]['delivered'], self.rows()[0]['telegram_message']), (1, 556))

    async def test_a_restart_after_an_unrecorded_send_sends_nothing_more(self):
        row_id = await self.replacement()
        albums.attempt(self.store, self.store.pending_delivery(False, ()))
        restarted = Service(self.store, self.api, self.runner, self.root, session_factory=self.service.session_factory)
        self.assertTrue(await restarted.deliver_once())
        self.assertEqual(self.methods(), ['deleteMessage'])
        self.assertTrue(self.store.get(albums.MARKER + str(row_id))['held'])
        await restarted.shutdown([])


class StopReceiptTests(StreamDeliveryCase):
    def stop(self):
        self.assertIsNotNone(stream_stops.request(self.store, self.handle, 'driver'))
        self.assertTrue(parent_replies.stopped(self.store, 'h1', 'turn-1'))

    async def test_a_stop_edits_the_bound_preview_to_stopped_without_a_keyboard(self):
        self.bind()
        self.stop()
        row = self.rows()[0]
        self.assertEqual((row['kind'], row['edit_message'], row['stream'], row['reply_to']),
                         ('stream-stop', PREVIEW, 'edit', None))
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.calls, [('editMessageText', {
            'chat_id': CHAT, 'message_id': PREVIEW, 'text': 'Stopped.', 'parse_mode': 'HTML',
            'reply_markup': {'inline_keyboard': []}, 'link_preview_options': {'is_disabled': True}})])

    async def test_a_stopped_card_already_gone_retires_without_a_repost(self):
        self.bind()
        self.stop()
        self.answers = [refused('message_not_found')]
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual((self.rows()[0]['retired'], self.stream()['telegram']), (1, 'gone'))
        self.assertFalse(await self.service.deliver_once())
        self.assertEqual(self.methods(), ['editMessageText'])

    async def test_without_a_known_preview_the_stop_sends_one_guarded_receipt(self):
        self.stop()
        row = self.rows()[0]
        self.assertEqual((row['edit_message'], row['stream']), (None, 'html'))
        self.answers = [TelegramError('network-or-invalid-response')]
        self.assertTrue(await self.service.deliver_once())
        self.assertTrue(self.store.get(albums.MARKER + str(row['id']))['held'])
        self.due()
        await self.service.deliver_once()
        self.assertEqual(self.methods(), ['sendMessage'])


class FingerprintTests(unittest.TestCase):
    def test_only_a_stream_row_adds_its_action_and_keyboard(self):
        row = {'id': 3, 'created': 1.0, 'topic': 't', 'chat': -1, 'thread': 2, 'kind': 'parent-reply', 'text': 'x',
               'reply_to': 70, 'edit_message': None, 'image': None, 'as_document': 0, 'reply_markup': None}
        legacy = hashlib.sha256(json.dumps([3, 1.0, 't', -1, 2, 'parent-reply', 'x', 70, None, None, 0]).encode()
                                ).hexdigest()
        self.assertEqual(outbox_files.fingerprint(row), legacy)
        self.assertEqual(outbox_files.fingerprint(dict(row, stream=None)), legacy)
        html = outbox_files.fingerprint(dict(row, stream='html'))
        self.assertNotIn(html, (legacy, outbox_files.fingerprint(dict(row, stream='plain'))))
        self.assertNotEqual(outbox_files.fingerprint(dict(row, stream='edit', reply_markup='{"inline_keyboard":[]}')),
                            outbox_files.fingerprint(dict(row, stream='edit')))


class MigrationTests(unittest.TestCase):
    def test_a_database_without_the_delivery_columns_settles_and_sends_ordinary_replies(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        store = Store(Path(temp.name))
        with store.db:
            store.db.execute('DROP TABLE parent_streams')
            store.db.execute(PR2_STREAMS)
            store.db.execute('ALTER TABLE outbox DROP COLUMN stream')
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test','/x',1)")
            for key, value in (('owner', 1), ('mode', 'group'), ('group', 1), ('coordinator_home_topic', '1:2')):
                store.put(key, value)
        store.close()
        store = Store(Path(temp.name), existing=True)
        self.addCleanup(store.close)
        self.assertFalse(stream_delivery.ready(store))
        session = SimpleNamespace(store=store, key='coordinator', provider='codex', account_alias=None, host_id='h1',
                                  session_id='s', retries_in_place=False, _rows={})
        owner = store.message_save('1:2', 'owner', 'first', telegram_message=70)
        with store.db:
            store.db.execute("UPDATE messages SET delivered='received',turn_started=1 WHERE id=?", (owner['id'],))
            store.db.execute("INSERT INTO parent_reply_turns(host,turn,provider,topic,outbox_start,messages) "
                             "VALUES ('h1','t0','codex','1:2',0,'[]')")
            store.db.execute("INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,topic,chat,thread,members,"
                             "created,updated,telegram,telegram_message) VALUES (?,'h1','t0','coordinator','codex','1:2',"
                             "1,2,'[]',1,1,'bound',71)", ('a' * 32,))
        parent_replies.started(session, 't', {owner['id']})
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(session, 't', {owner['id']}, 'Final')
        row = store.pending_delivery(False, ())
        self.assertEqual((row['kind'], row['reply_to'], row['edit_message'], 'stream' in row), ('parent-reply', 70, None, False))
        self.assertEqual(outbox_files.identity(store, row['id']), outbox_files.fingerprint(row))
        with store.db:
            sent = control_api.call(store, 'telegram.send', {'text': 'Report'}, topic='1:2', source='mcp', caller='1:2',
                                    turn={'host': 'h1', 'turn': 'a' * 32})
        self.assertTrue(sent.ok, sent.text)
        stream_delivery.recover(store)
        stream_delivery.plan(store, 'h1', 't0', [row['id']])
        self.assertEqual(store.db.execute('SELECT telegram FROM parent_streams').fetchone()[0], 'bound')
        self.assertEqual(stream_delivery.busy(SimpleNamespace(store=store, delivering={True: '1:2'})), {'1:2'})

    def test_a_fresh_or_upgraded_store_has_every_column(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        store = Store(Path(temp.name))
        with store.db:
            store.db.execute('DROP TABLE parent_streams')
            store.db.execute(PR2_STREAMS)
            store.db.execute('ALTER TABLE outbox DROP COLUMN stream')
        store.close()
        for _ in range(2):
            store = Store(Path(temp.name))
            self.assertTrue(stream_delivery.ready(store))
            columns = {row[1] for row in store.db.execute('PRAGMA table_info(parent_streams)')}
            self.assertLessEqual({name for name, _ in stream_delivery.COLUMNS}, columns)
            store.close()


if __name__ == '__main__':
    unittest.main()
