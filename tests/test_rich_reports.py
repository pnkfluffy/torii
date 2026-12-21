import asyncio
import json
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_api, mcp, rich_reports
from coordinator.formatting import markdown_to_html
from coordinator.service import Service
from coordinator.store import Store
from coordinator.telegram import Telegram, TelegramError, _reason
from coordinator.vault import VaultError


TOPIC = '-10042:4'
PR_URL = 'https://github.com/example/demo/pull/42'
COPY_ROW = [{'text': 'Copy PR', 'copy_text': {'text': PR_URL}, 'style': 'primary'}]
TABLE = 'Both passed.\n\n|Build|Result|\n|:---|---:|\n|A|`a|b`|\n|B \\| C|Pass|'
VAULT_VALUE = 'Zq' + 'Wx' * 10
SHAPED = '1234567' + ':' + 'Qk' * 18


class FakeVault:
    def __init__(self, values=(), broken=False):
        self.values = tuple(values)
        self.broken = broken

    def scrub_values(self):
        if self.broken:
            raise VaultError('unavailable')
        return self.values


def api(*results):
    telegram = object.__new__(Telegram)
    telegram.call = AsyncMock(side_effect=list(results))
    return telegram


def row(text, kind='report', **extra):
    return dict({'id': 1, 'kind': kind, 'chat': -10042, 'thread': 4, 'text': text, 'reply_to': None,
                 'reply_markup': None, 'image': None, 'edit_message': None}, **extra)


def update(number, text, **extra):
    return {'update_id': number, 'message': dict({
        'message_id': number, 'from': {'id': 7, 'is_bot': False}, 'chat': {'id': -10042, 'type': 'supergroup'},
        'message_thread_id': 4, 'text': text}, **extra)}


class RichBlockTests(unittest.TestCase):
    def test_plain_markdown_and_ordinary_keyboards_keep_the_html_path(self):
        for text in ('# Head\n- a\n1. b\n> quote\n```py\ncode\n```\nhttps://example.test/a',
                     'Pipes | alone', '|a|b|\n|---|---|\n|1|2|3|', '```\n<details><summary>S</summary>\nx\n</details>\n```',
                     'Opened ' + PR_URL):
            with self.subTest(text=text):
                self.assertIsNone(rich_reports.rich_message(text, {'inline_keyboard': [COPY_ROW]}))

    def test_table_blocks_keep_alignment_escaped_pipes_and_code(self):
        message, keyboard = rich_reports.rich_message(TABLE)
        self.assertIsNone(keyboard)
        paragraph, table = message['blocks']
        self.assertEqual(paragraph, {'type': 'paragraph', 'text': 'Both passed.'})
        self.assertEqual(table, {'type': 'table', 'is_compact': True, 'cells': [
            [{'align': 'left', 'valign': 'top', 'text': 'Build', 'is_header': True},
             {'align': 'right', 'valign': 'top', 'text': 'Result', 'is_header': True}],
            [{'align': 'left', 'valign': 'top', 'text': 'A'},
             {'align': 'right', 'valign': 'top', 'text': {'type': 'code', 'text': 'a|b'}}],
            [{'align': 'left', 'valign': 'top', 'text': 'B | C'}, {'align': 'right', 'valign': 'top', 'text': 'Pass'}]]})

    def test_nested_disclosure_quote_heading_list_code_and_inline_spans(self):
        text = ('# Result\n<details><summary>Proof **ok**</summary>\n1. first\n2. second\n'
                '<blockquote expandable>\nlog [x](https://example.test/x)\n```text\n12 passed\n```\n</blockquote>\n'
                '</details>\n> plain quote')
        message, _ = rich_reports.rich_message(text)
        self.assertEqual(message['blocks'], [
            {'type': 'heading', 'size': 1, 'text': 'Result'},
            {'type': 'details', 'summary': ['Proof ', {'type': 'bold', 'text': 'ok'}], 'blocks': [
                {'type': 'list', 'items': [
                    {'blocks': [{'type': 'paragraph', 'text': 'first'}], 'value': 1, 'type': '1'},
                    {'blocks': [{'type': 'paragraph', 'text': 'second'}], 'value': 2, 'type': '1'}]},
                {'type': 'expandable_blockquote', 'blocks': [
                    {'type': 'paragraph', 'text': ['log ', {'type': 'url', 'text': 'x', 'url': 'https://example.test/x'}]},
                    {'type': 'pre', 'text': '12 passed', 'language': 'text'}]}]},
            {'type': 'blockquote', 'blocks': [{'type': 'paragraph', 'text': 'plain quote'}]}])
        self.assertNotIn('is_open', message['blocks'][1])

    def test_depth_past_four_and_unbalanced_tags_stay_literal(self):
        deep = ''.join('<details><summary>L%d</summary>\n' % level for level in range(5)) + 'core\n' + '</details>\n' * 5
        message, _ = rich_reports.rich_message(deep)
        block, depth = message['blocks'][0], 0
        while block.get('type') == 'details':
            depth += 1
            block = block['blocks'][0]
        self.assertEqual(depth, 4)
        self.assertEqual(block, {'type': 'paragraph', 'text': '<details><summary>L4</summary>\ncore\n</details>'})
        self.assertIsNone(rich_reports.rich_message('<details><summary>S</summary>\nnever closed'))
        self.assertEqual(markdown_to_html('<details>\nno summary\n</details>'),
                         '&lt;details&gt;\nno summary\n&lt;/details&gt;')

    def test_html_equivalent_is_bold_summary_and_one_flat_expandable_quote(self):
        self.assertEqual(markdown_to_html('<details><summary>Proof</summary>\na\n<blockquote expandable>\nb\n</blockquote>\n'
                                          '> c\n</details>'),
                         '<b>Proof</b>\n<blockquote expandable>a\nb\nc</blockquote>')

    def test_copy_pr_moves_only_beside_its_exact_standalone_link(self):
        markup = {'inline_keyboard': [COPY_ROW, [{'text': 'Approve', 'callback_data': 'yes'}]]}
        message, keyboard = rich_reports.rich_message('Opened the PR.\n' + PR_URL + '\n\nNext steps.', markup)
        self.assertEqual(message['blocks'], [
            {'type': 'paragraph', 'text': 'Opened the PR.\n' + PR_URL},
            {'type': 'buttons', 'buttons': [{'text': 'Copy PR', 'copy_text': {'text': PR_URL}, 'style': 'primary'}]},
            {'type': 'paragraph', 'text': 'Next steps.'}])
        self.assertEqual(keyboard, {'inline_keyboard': [[{'text': 'Approve', 'callback_data': 'yes'}]]})
        for text, rows in ((PR_URL, [[dict(COPY_ROW[0], text='Copy')]]), (PR_URL, [COPY_ROW, COPY_ROW]),
                           (PR_URL + '/files', [COPY_ROW]), (PR_URL, [COPY_ROW + [{'text': 'B', 'callback_data': 'b'}]])):
            with self.subTest(text=text, rows=rows):
                self.assertIsNone(rich_reports.rich_message(text, {'inline_keyboard': rows}))
        _, keyboard = rich_reports.rich_message(TABLE + '\n' + PR_URL, {'inline_keyboard': [COPY_ROW]})
        self.assertIsNone(keyboard)

    def test_more_than_five_hundred_blocks_keep_the_html_path(self):
        self.assertIsNone(rich_reports.rich_message(TABLE + '\n\n' + '\n\n'.join('p%d' % index for index in range(500))))

    def test_oversized_table_and_disclosure_become_readable_text(self):
        table = '|Name|Value|\n|---|---|\n' + '\n'.join('|row %d|%s|' % (index, 'x' * 40) for index in range(120))
        fitted = rich_reports.fit('Intro\n' + table + '\nEnd', 4096)
        self.assertTrue(fitted.startswith('Intro\nName: row 0 · Value: ' + 'x' * 40 + '\nName: row 1'))
        self.assertTrue(fitted.endswith('Name: row 119 · Value: ' + 'x' * 40 + '\nEnd'))
        body = '\n'.join('line %d %s' % (index, 'y' * 50) for index in range(100))
        fitted = rich_reports.fit('<details><summary>Proof</summary>\n' + body + '\n</details>', 4096)
        self.assertEqual(fitted, '**Proof**\n' + body)
        small = '<details><summary>Proof</summary>\nshort\n</details>'
        self.assertIs(rich_reports.fit(small, 4096), small)
        self.assertEqual(rich_reports.fit('|' + 'a' * 4089 + '|B|\n|---|---|', 4096), 'a' * 4089 + ' · B')

    def test_copy_whose_text_rich_blocks_would_hide_keeps_the_html_path(self):
        markup = {'inline_keyboard': [COPY_ROW]}
        hidden = '|Build|Status|\n|---|---|\n|[Open](' + PR_URL + ')|ok|'
        self.assertIsNone(rich_reports.rich_message(hidden, markup))
        message, keyboard = rich_reports.rich_message('|Build|PR|\n|---|---|\n|A|' + PR_URL + '|', markup)
        self.assertEqual(message['blocks'][0]['cells'][1][1]['text'], PR_URL)
        self.assertEqual(keyboard, markup)
        telegram = api({'message_id': 5})
        asyncio.run(telegram.send(row(hidden, kind='parent-reply', reply_markup=json.dumps(markup))))
        sent = telegram.call.call_args
        self.assertEqual((sent.args, sent.kwargs['reply_markup']), (('sendMessage',), markup))
        self.assertIn(PR_URL, sent.kwargs['text'])


class TransportTests(unittest.TestCase):
    def send(self, telegram, item):
        return asyncio.run(telegram.send(item))

    def test_plain_report_makes_one_html_send(self):
        telegram = api({'message_id': 5})
        self.send(telegram, row('# Head\n- a\n> quote', reply_markup=json.dumps({'inline_keyboard': [COPY_ROW]})))
        telegram.call.assert_awaited_once()
        self.assertEqual(telegram.call.call_args.args, ('sendMessage',))
        self.assertEqual(telegram.call.call_args.kwargs['parse_mode'], 'HTML')

    def test_rich_report_keeps_the_envelope_and_downgrades_once_then_to_plain(self):
        markup = {'inline_keyboard': [COPY_ROW]}
        item = row(TABLE + '\n' + PR_URL, kind='parent-reply', reply_to=81, reply_markup=json.dumps(markup))
        telegram = api({'message_id': 5})
        self.send(telegram, item)
        sent = telegram.call.call_args
        self.assertEqual(sent.args, ('sendRichMessage',))
        self.assertEqual(set(sent.kwargs), {'chat_id', 'message_thread_id', 'reply_parameters', 'rich_message'})
        self.assertEqual(sent.kwargs['reply_parameters'], {'message_id': 81, 'allow_sending_without_reply': True})
        self.assertEqual(sent.kwargs['rich_message']['blocks'][-1]['type'], 'buttons')
        telegram = api(TelegramError(400, description='Bad Request: RICH_MESSAGE_INVALID'),
                       TelegramError(400, description="Bad Request: can't parse entities"), {'message_id': 6})
        self.assertEqual(self.send(telegram, item), {'message_id': 6})
        (rich, html, plain) = telegram.call.await_args_list
        self.assertEqual([call.args[0] for call in (rich, html, plain)], ['sendRichMessage', 'sendMessage', 'sendMessage'])
        self.assertEqual(html.kwargs['reply_markup'], markup)
        self.assertEqual(html.kwargs['reply_parameters'], rich.kwargs['reply_parameters'])
        self.assertNotIn('parse_mode', plain.kwargs)

    def test_uncertain_rate_limited_and_routing_failures_never_downgrade(self):
        for error in (TelegramError('network-or-invalid-response', reason='timeout'), TelegramError(429, retry_after=3),
                      TelegramError(502), TelegramError(400, description='Bad Request: message thread not found'),
                      TelegramError(403, description='Forbidden: bot was kicked')):
            with self.subTest(code=error.code):
                telegram = api(error)
                with self.assertRaises(TelegramError):
                    self.send(telegram, row(TABLE))
                telegram.call.assert_awaited_once()

    def test_quote_rejection_drops_only_the_quote_and_repeats_the_same_method(self):
        quote = json.dumps({'text': 'Retry the upload', 'position': 3})
        for text, method in ((TABLE, 'sendRichMessage'), ('Fixed.', 'sendMessage')):
            with self.subTest(method=method):
                telegram = api(TelegramError(400, description='Bad Request: QUOTE_TEXT_INVALID'), {'message_id': 7})
                self.send(telegram, row(text, reply_to=81, reply_quote=quote))
                first, retry = telegram.call.await_args_list
                self.assertEqual((first.args, retry.args), ((method,), (method,)))
                self.assertEqual(first.kwargs['reply_parameters'], {'message_id': 81, 'allow_sending_without_reply': True,
                                                                    'quote': 'Retry the upload', 'quote_position': 3})
                self.assertEqual(retry.kwargs, dict(first.kwargs, reply_parameters={
                    'message_id': 81, 'allow_sending_without_reply': True}))

    def test_late_quote_rejection_keeps_the_parent_and_keyboard_of_the_step_it_hit(self):
        quote = json.dumps({'text': 'Retry the upload', 'position': 3})
        markup = {'inline_keyboard': [[{'text': 'OK', 'callback_data': 'ok', 'style': 'primary'}]]}
        cases = (('Fixed.', ("can't parse entities", 'QUOTE_TEXT_INVALID'), [None, None], markup),
                 (TABLE, ('RICH_MESSAGE_INVALID', "can't parse entities", 'QUOTE_TEXT_INVALID'), [None, None], markup),
                 ('Fixed.', ('BUTTON_DATA_INVALID', 'QUOTE_TEXT_INVALID'), ['HTML', 'HTML'],
                  {'inline_keyboard': [[{'text': 'OK', 'callback_data': 'ok'}]]}))
        for text, errors, modes, keyboard in cases:
            with self.subTest(errors=errors):
                telegram = api(*[TelegramError(400, description='Bad Request: ' + name) for name in errors],
                               {'message_id': 7})
                result = self.send(telegram, row(text, kind='parent-reply', reply_to=81, reply_quote=quote,
                                                 reply_markup=json.dumps(markup)))
                self.assertEqual(result, {'message_id': 7})
                calls = telegram.call.await_args_list
                self.assertEqual(len(calls), len(errors) + 1)
                hit, retry = calls[-2:]
                self.assertEqual([call.kwargs.get('parse_mode') for call in (hit, retry)], modes)
                self.assertEqual(retry.args, hit.args)
                self.assertEqual(retry.kwargs, dict(hit.kwargs, reply_parameters={
                    'message_id': 81, 'allow_sending_without_reply': True}))
                self.assertEqual(retry.kwargs['reply_markup'], keyboard)

    def test_quote_is_stripped_at_most_once_per_send(self):
        quote = json.dumps({'text': 'Retry the upload'})
        telegram = api(*[TelegramError(400, description='Bad Request: QUOTE_TEXT_INVALID')] * 3)
        with self.assertRaises(TelegramError):
            self.send(telegram, row('Fixed.', reply_to=81, reply_quote=quote))
        quoted = ['quote' in call.kwargs['reply_parameters'] for call in telegram.call.await_args_list]
        self.assertEqual(quoted, [True, False, False])

    def test_edits_wait_cards_and_local_servers_keep_the_html_path(self):
        for item, local in ((row(TABLE, edit_message=9), False), (row(TABLE, kind='wait-ask'), False), (row(TABLE), True)):
            with self.subTest(kind=item['kind'], local=local):
                telegram = api({'message_id': 5})
                telegram._local = local
                self.send(telegram, item)
                self.assertNotEqual(telegram.call.call_args.args[0], 'sendRichMessage')

    def test_fixed_reason_codes(self):
        cases = {'Bad Request: QUOTE_TEXT_INVALID': 'quote_invalid',
                 "Bad Request: can't parse entities: unclosed start tag blockquote": 'parse_failed',
                 'Bad Request: RICH_MESSAGE_INVALID': 'rich_invalid', 'Bad Request: message thread not found': 'thread_not_found',
                 'Bad Request: BUTTON_DATA_INVALID': 'reply_markup_invalid', 'Bad Request: something else': None}
        for description, reason in cases.items():
            with self.subTest(description):
                self.assertEqual(_reason({'description': description}), reason)


class StreamFormatTests(unittest.TestCase):
    """The plan for a stream final and Telegram.send agree on rich output, and a pinned format makes one call."""

    def test_the_plan_and_the_sender_share_the_rich_decision(self):
        from coordinator import stream_delivery
        for text, rich in ((TABLE, True), ('<blockquote expandable>\nlong\n</blockquote>', True),
                           ('# Head\n- a', False)):
            for local in (False, True):
                with self.subTest(text=text[:8], local=local):
                    item = row(text, kind='parent-reply')
                    with patch.object(stream_delivery, 'local', return_value=local):
                        planned = stream_delivery.rich(None, item)
                    telegram = api({'message_id': 5})
                    telegram._local = local
                    self.send(telegram, item)
                    self.assertEqual(planned, rich and not local)
                    self.assertEqual(telegram.call.call_args.args[0] == 'sendRichMessage', planned)

    def test_each_pinned_format_makes_exactly_one_call(self):
        for stream, method, parse in (('rich', 'sendRichMessage', None), ('html', 'sendMessage', 'HTML'),
                                      ('plain', 'sendMessage', None)):
            with self.subTest(stream=stream):
                telegram = api(TelegramError(400, reason='parse_failed'))
                telegram._local = False
                with self.assertRaises(TelegramError):
                    self.send(telegram, row(TABLE, kind='parent-reply', stream=stream, reply_to=70))
                telegram.call.assert_awaited_once()
                self.assertEqual(telegram.call.call_args.args, (method,))
                self.assertEqual(telegram.call.call_args.kwargs.get('parse_mode'), parse)
        telegram = api({'message_id': 5})
        telegram._local = True
        with self.assertRaises(TelegramError) as raised:
            self.send(telegram, row(TABLE, kind='parent-reply', stream='rich'))
        self.assertEqual((raised.exception.code, raised.exception.reason, telegram.call.await_count), (400, 'rich_invalid', 0))

    def send(self, telegram, item):
        return asyncio.run(telegram.send(item))


class NoteTests(unittest.TestCase):
    def test_summary_fits_thirty_two_columns_with_wide_and_combining_text(self):
        cases = (('Build', 'Tests passed in both lanes.', '🤖 Build · Tests passed in both…'),
                 ('日本語のボット名前長い', '結果は全部合格しました。とても長い説明です', '🤖 日本語のボ… · 結果は全部合格…'),
                 ('Bot', '\n```\n## Re\u0301sume\u0301 ok', '🤖 Bot · Re\u0301sume\u0301 ok'),
                 ('A\nB\tC', '', '🤖 A B C'))
        for sender, body, expected in cases:
            with self.subTest(sender=sender):
                summary = rich_reports.note_summary(sender, body)
                self.assertEqual(summary, expected)
                self.assertLessEqual(rich_reports.columns(summary), 32)

    def test_emoji_presentation_counts_two_columns_and_is_never_split(self):
        for emoji in ('❤️', '☀️', '👍🏽', '👨\u200d👩\u200d👧', '🇯🇵', '1️⃣'):
            with self.subTest(emoji=emoji):
                self.assertEqual(rich_reports.columns(emoji), 2)
                summary = rich_reports.note_summary('A\tB\x00C', 'A' + emoji * 40)
                self.assertLessEqual(rich_reports.columns(summary), 32)
                kept = summary.split(' · ', 1)[1][1:-1]
                self.assertTrue(kept and kept == emoji * (len(kept) // len(emoji)), repr(summary))

    def test_note_message_is_one_closed_details_block_with_the_excerpt(self):
        message = rich_reports.note_message('🤖 Build\nTests passed.\n12 passed')
        self.assertEqual(message, {'blocks': [{'type': 'details', 'summary': '🤖 Build · Tests passed.', 'blocks': [
            {'type': 'expandable_blockquote', 'blocks': [{'type': 'paragraph', 'text': 'Tests passed.\n12 passed'}]}]}]})
        long_name = rich_reports.note_message('🤖 A very long research bot name\nDone')
        self.assertEqual(long_name['blocks'][0]['blocks'][0]['blocks'][0]['text'], 'A very long research bot name\nDone')


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name))
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,-10042,4,'test','',1)", (TOPIC,))
            self.store.put('owner', 7)
            self.store.put('group', -10042)
            self.store.put('mode', 'group')
            self.store.put('event_notes', True)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def notes(self):
        return [row[0] for row in self.store.db.execute("SELECT text FROM outbox WHERE kind='local-note' ORDER BY id")]

    def test_note_is_scrubbed_before_its_excerpt_is_cut(self):
        self.store.vault = FakeVault([VAULT_VALUE])
        body = 'a' * 790 + ' ' + VAULT_VALUE + ' tail ' + SHAPED
        self.store.message_event(TOPIC, body, from_name='Bot ' + VAULT_VALUE)
        note, = self.notes()
        self.assertNotIn(VAULT_VALUE[:10], note)
        self.assertNotIn(SHAPED[:10], note)
        self.assertTrue(note.startswith('🤖 Bot [token]\n'))
        self.assertTrue(note.endswith('…\n\nA credential was redacted. Rotate it.'))

    def test_unreadable_vault_skips_the_echo_but_keeps_the_event(self):
        self.store.vault = FakeVault(broken=True)
        event = self.store.message_event(TOPIC, 'Done', from_name='Bot')
        self.assertEqual(self.notes(), [])
        self.assertEqual(event['text'], 'Done')

    def test_legacy_queued_note_is_scrubbed_again_on_delivery(self):
        self.store.vault = FakeVault([VAULT_VALUE])
        self.assertEqual(rich_reports.rescrub_note(self.store, '🤖 Bot\nold ' + VAULT_VALUE),
                         '🤖 Bot\nold [token]\n\nA credential was redacted. Rotate it.')
        self.store.vault = FakeVault(broken=True)
        self.assertIsNone(rich_reports.rescrub_note(self.store, '🤖 Bot\nold'))

    def receipts(self):
        return [tuple(row) for row in self.store.db.execute(
            'SELECT kind,delivered,retired,telegram_message FROM outbox ORDER BY id')]

    def test_redacted_note_records_its_receipt_before_the_next_report(self):
        self.store.vault = FakeVault()
        self.store.message_event(TOPIC, 'result ' + VAULT_VALUE, from_name='Bot')
        self.assertIn(VAULT_VALUE, self.notes()[0])
        with self.store.db:
            self.store.enqueue_report(TOPIC, 'Next report')
        bot = api({'message_id': 701}, {'message_id': 702})
        service = Service(self.store, bot, None, self.store.directory, vault=FakeVault([VAULT_VALUE]))

        asyncio.run(service.deliver_once())
        bot.call.assert_awaited_once()
        self.assertIn('result [token]', str(bot.call.await_args))
        self.assertNotIn(VAULT_VALUE, str(bot.call.await_args))
        self.assertEqual(self.receipts(), [('local-note', 1, 0, 701), ('report', 0, 0, None)])

        asyncio.run(service.deliver_once())
        self.assertEqual(bot.call.await_count, 2)
        self.assertEqual(bot.call.await_args.kwargs['text'], 'Next report')
        self.assertEqual(self.receipts(), [('local-note', 1, 0, 701), ('report', 1, 0, 702)])

    def test_accepted_note_records_its_receipt_when_the_vault_goes_offline(self):
        vault = FakeVault()
        bot = api({'message_id': 701})
        service = Service(self.store, bot, None, self.store.directory, vault=vault)
        self.store.message_event(TOPIC, 'Done', from_name='Bot')
        with patch.object(self.store, 'delivered', side_effect=sqlite3.OperationalError('database is locked')):
            with self.assertRaises(sqlite3.OperationalError):
                asyncio.run(service.deliver_once())
        vault.broken = True
        asyncio.run(service.deliver_once())
        bot.call.assert_awaited_once()
        self.assertEqual(self.receipts(), [('local-note', 1, 0, 701)])

    def test_one_vault_read_scrubs_sender_and_body(self):
        class OneRead(FakeVault):
            def scrub_values(self):
                values, self.broken = super().scrub_values(), True
                return values
        self.store.vault = OneRead([VAULT_VALUE])
        note = rich_reports.rescrub_note(self.store, '🤖 Bot ' + VAULT_VALUE + '\nold ' + VAULT_VALUE)
        self.assertEqual(note, '🤖 Bot [token]\nold [token]\n\nA credential was redacted. Rotate it.')

    def test_unclosed_tags_render_and_split_in_linear_time(self):
        for line in ('<details>', '<details><summary>x</summary>', '<blockquote expandable>'):
            text = (line + '\n') * (102400 // (len(line) + 1))
            with self.subTest(line=line):
                start = time.monotonic()
                self.assertEqual(markdown_to_html(text).count('&lt;'), text.count('<'))
                with self.store.db:
                    self.store.db.execute('DELETE FROM outbox')
                    self.store.enqueue_report(TOPIC, text, kind='parent-reply')
                self.assertLess(time.monotonic() - start, 3)
                self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 4)

    def test_oversized_table_without_rows_is_delivered_as_its_header(self):
        self.store.enqueue_report(TOPIC, '|' + 'a' * 4089 + '|B|\n|---|---|', kind='parent-reply')
        parts = [row[0] for row in self.store.db.execute('SELECT text FROM outbox ORDER BY id')]
        self.assertEqual(''.join(parts).replace(' ', ''), 'a' * 4089 + '·B')

    def test_split_never_cuts_a_disclosure_and_parent_replies_keep_four_parts(self):
        lead = '\n\n'.join('p%d %s' % (index, 'w ' * 300) for index in range(5))
        proof = '<details><summary>Proof</summary>\n' + '\n\n'.join('e%d %s' % (index, 'z ' * 200) for index in range(8)) + '\n</details>'
        self.store.enqueue_report(TOPIC, lead + '\n\n' + proof + '\n\nDone.')
        parts = [row[0] for row in self.store.db.execute('SELECT text FROM outbox ORDER BY id')]
        holder, = [part for part in parts if '<details>' in part]
        self.assertIn('</details>', holder)
        self.assertEqual(sum('</details>' in part for part in parts), 1)
        self.store.enqueue_report(TOPIC, '\n\n'.join([proof] * 6), kind='parent-reply')
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='parent-reply'").fetchone()[0], 4)

    def test_inbound_quote_is_one_json_line_and_bad_quotes_keep_the_preview(self):
        outbox = self.store.enqueue_report(TOPIC, 'Line one\n' + 'filler ' * 60 + '\nRetry the last upload')
        self.store.delivered(outbox, 99)
        reply = {'message_id': 99}
        quote = {'text': 'Retry the last upload\nnow', 'position': 430, 'is_manual': True}
        rich = {'text': '', 'position': 0, 'rich_texts': ['Retry ', [{'type': 'bold', 'text': 'the'}], ' last']}
        for number, extra in ((2, {'quote': quote}), (3, {'quote': rich}), (4, {'quote': {'text': 'x', 'position': 'a'}}),
                              (5, {'quote': dict(quote, entities=[{'type': 'bold', 'offset': 20, 'length': 9}])})):
            self.assertEqual(self.store.accept(update(number, 'Fix this', reply_to_message=reply, **extra)), 'queued')
        texts = [row['text'] for row in self.store.messages_pending()]
        self.assertEqual(texts[0], 'Replying to: "Retry the last upload\\nnow"\nFix this')
        self.assertEqual(texts[1], 'Replying to: "Retry \\nthe\\n last"\nFix this')
        preview = 'Replying to: ' + ' '.join(('Line one\n' + 'filler ' * 60).split())[:300] + '\nFix this'
        self.assertEqual(texts[2:], [preview, preview])

    def test_inbound_quote_without_a_same_topic_parent_adds_nothing(self):
        quote = {'text': 'elsewhere', 'position': 0}
        self.store.accept(update(2, 'Fix this', reply_to_message={'message_id': 500}, quote=quote))
        self.assertEqual(self.store.messages_pending()[-1]['text'], 'Fix this')

    def test_malformed_rich_quotes_keep_the_preview_and_the_offset(self):
        outbox = self.store.enqueue_report(TOPIC, 'Parent text')
        self.store.delivered(outbox, 99)
        shapes = ([{'type': []}], [{'type': {}}], [{'type': 'bold', 'text': [{'type': ['x']}]}],
                  [{'type': 'custom_emoji', 'alternative_text': []}], [None, 3], {'type': 'bold'})
        for number, rich in enumerate(shapes, 40):
            with self.subTest(rich=rich):
                quote = {'text': '', 'position': 0, 'rich_texts': rich}
                self.assertEqual(self.store.accept(update(number, 'Fix', reply_to_message={'message_id': 99}, quote=quote)),
                                 'queued')
                self.assertEqual(self.store.messages_pending()[-1]['text'], 'Replying to: Parent text\nFix')
                self.assertEqual(self.store.get('offset'), number + 1)


class OutboundQuoteTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = Store(self.root)
        self.store.vault = FakeVault([VAULT_VALUE])
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,-10042,4,'test','',1)", (TOPIC,))
            self.store.put('owner', 7)
            self.store.put('group', -10042)
            self.store.put('mode', 'group')
        self.message = self.store.message_save(TOPIC, 'owner', '😀 Start\nRetry the last upload\nRetry twice\nRetry twice',
                                               telegram_message=81)['id']

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def send(self, **params):
        with self.store.db:
            return control_api.call(self.store, 'telegram.send', dict({'text': 'Fixed.'}, **params), topic=TOPIC)

    def quotes(self):
        return [row[0] for row in self.store.db.execute('SELECT reply_quote FROM outbox ORDER BY id')]

    def test_exact_quote_is_stored_on_the_first_row_with_a_utf16_position(self):
        result = self.send(reply_to=self.message, quote='Retry the last upload', text='x ' * 3000)
        self.assertTrue(result.ok, result.text)
        quotes = self.quotes()
        self.assertGreater(len(quotes), 1)
        self.assertEqual(json.loads(quotes[0]), {'text': 'Retry the last upload', 'position': 9})
        self.assertEqual(quotes[1:], [None] * (len(quotes) - 1))
        self.assertTrue(self.send(reply_to=self.message, text='No quote').ok)
        self.assertIsNone(self.quotes()[-1])

    def test_invalid_quotes_are_refused_before_any_row(self):
        cases = {'no reply_to': {'quote': 'Retry the last upload'},
                 'too long': {'reply_to': self.message, 'quote': 'x' * 1025},
                 'ambiguous': {'reply_to': self.message, 'quote': 'Retry twice'},
                 'not found': {'reply_to': self.message, 'quote': 'Something else'}}
        for name, params in cases.items():
            with self.subTest(name):
                result = self.send(**params)
                self.assertFalse(result.ok)
                self.assertIn('quote', result.text)
        secret = self.store.message_save(TOPIC, 'owner', 'key ' + VAULT_VALUE, telegram_message=82)['id']
        self.assertFalse(self.send(reply_to=secret, quote=VAULT_VALUE).ok)
        self.assertEqual(self.quotes(), [])

    def test_quote_with_an_album_is_refused_before_any_row(self):
        result = self.send(reply_to=self.message, quote='Retry the last upload', images=[{'path': 'a.jpg'}, {'path': 'b.jpg'}])
        self.assertFalse(result.ok)
        self.assertIn('album carries no quote', result.text)
        self.assertEqual(self.quotes(), [])

    def test_overlapping_repeats_are_ambiguous(self):
        repeated = self.store.message_save(TOPIC, 'owner', 'aaaa', telegram_message=83)['id']
        result = self.send(reply_to=repeated, quote='aaa')
        self.assertFalse(result.ok)
        self.assertIn('exactly once', result.text)
        self.assertEqual(self.quotes(), [])

    def test_quote_in_a_telegram_blockquote_gets_no_position(self):
        entities = {'blockquote': [{'type': 'blockquote', 'offset': 0, 'length': 7}],
                    'bold': [{'type': 'bold', 'offset': 2, 'length': 1}], 'none': []}
        for number, (name, found) in enumerate(entities.items(), 300):
            with self.subTest(name):
                self.store.accept(update(number, '😀日日abc', entities=found))
                parent = self.store.messages_pending()[-1]['id']
                self.assertTrue(self.send(reply_to=parent, quote='abc').ok)
                expected = {'text': 'abc', 'position': 4} if name == 'none' else {'text': 'abc'}
                self.assertEqual(json.loads(self.quotes()[-1]), expected)

    def test_pre_migration_database_sends_ordinary_reports_and_refuses_quotes(self):
        self.store.close()
        db = sqlite3.connect(self.root / 'state.sqlite')
        db.execute('ALTER TABLE outbox DROP COLUMN reply_quote')
        db.commit()
        db.close()
        self.store = Store(self.root, existing=True)
        self.store.vault = FakeVault()
        self.assertNotIn('reply_quote', self.store._columns('outbox'))
        self.assertTrue(self.send(reply_to=self.message, text='Still delivered').ok)
        refused = self.send(reply_to=self.message, quote='Retry the last upload')
        self.assertFalse(refused.ok)
        self.assertIn('updated Torii database', refused.text)
        self.store.close()
        self.store = Store(self.root)
        self.assertIn('reply_quote', self.store._columns('outbox'))

    def test_mcp_schema_publishes_the_quote_limit(self):
        schema = mcp.input_schema(control_api.find('telegram.send'))
        self.assertEqual(schema['properties']['quote']['maxLength'], 1024)
        self.assertNotIn('quote', schema['required'])


if __name__ == '__main__':
    unittest.main()
