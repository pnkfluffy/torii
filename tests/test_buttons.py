import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from coordinator import buttons, control_api, envelopes, mcp
from coordinator.store import Store
from coordinator.telegram import Telegram, TelegramError
from coordinator.vault import VaultError
from tests.test_service import ServiceTestsSupport, TOPIC, owner_update


PR_URL = 'https://github.com/example/demo/pull/42'
COMMIT = 'a' * 40
OPAQUE = 'Zx9Qw3' + 'Er5Ty7' + 'Ui9Op1' + 'As3D'


def assignment(key, separator, value):
    return separator.join((key, value))


class FakeVault:
    def __init__(self, values=(), broken=False):
        self.values = tuple(values)
        self.broken = broken

    def scrub_values(self):
        if self.broken:
            raise VaultError('unavailable')
        return self.values


def copy(text, **extra):
    return dict({'text': 'Copy', 'copy_text': {'text': text}}, **extra)


class ParseTests(unittest.TestCase):
    def test_accepts_both_actions_from_a_list_or_json_and_builds_fresh_dicts(self):
        given = [[{'text': 'Approve', 'callback_data': 'yes', 'style': 'success'}],
                 [copy(PR_URL, style='primary'), {'text': 'Stop', 'callback_data': 'stop', 'style': 'danger'}]]
        for value in (given, json.dumps(given)):
            with self.subTest(json=isinstance(value, str)):
                rows, problem = buttons.parse(value, 'telegram.send')
                self.assertIsNone(problem)
                self.assertEqual(rows, given)
                self.assertIsNot(rows[1][0]['copy_text'], given[1][0]['copy_text'])

    def test_edges_of_callback_bytes_and_copy_characters(self):
        for button, ok in (({'text': 'a', 'callback_data': ''}, False), ({'text': 'a', 'callback_data': 'x'}, True),
                           ({'text': 'a', 'callback_data': 'x' * 64}, True), ({'text': 'a', 'callback_data': 'é' * 32}, True),
                           ({'text': 'a', 'callback_data': 'x' * 65}, False), ({'text': 'a', 'callback_data': 'é' * 33}, False),
                           (copy(''), False), (copy('x'), True), (copy('x' * 256), True), (copy('x' * 257), False)):
            with self.subTest(button=button):
                self.assertEqual(buttons.parse([[button]], 'telegram.send')[1] is None, ok)

    def test_refuses_every_other_shape(self):
        cases = {'empty row': [[]], 'not rows': [{'text': 'a', 'callback_data': 'x'}], 'not a list': {'a': 1},
                 'extra key': [[{'text': 'a', 'callback_data': 'x', 'url': 'https://example.com'}]],
                 'mixed actions': [[{'text': 'a', 'callback_data': 'x', 'copy_text': {'text': 'x'}}]],
                 'empty copy beside callback': [[{'text': 'a', 'callback_data': 'x', 'copy_text': {}}]],
                 'empty copy': [[{'text': 'a', 'copy_text': {}}]],
                 'no action': [[{'text': 'a'}]], 'copy extra key': [[{'text': 'a', 'copy_text': {'text': 'x', 'y': 1}}]],
                 'label type': [[{'text': 7, 'callback_data': 'x'}]], 'blank label': [[{'text': ' ', 'callback_data': 'x'}]],
                 'control label': [[{'text': 'a\nb', 'callback_data': 'x'}]],
                 'control callback': [[{'text': 'a', 'callback_data': 'x\x00'}]],
                 'unknown style': [[{'text': 'a', 'callback_data': 'x', 'style': 'blue'}]],
                 'style type': [[{'text': 'a', 'callback_data': 'x', 'style': True}]],
                 'two primaries': [[{'text': 'a', 'callback_data': 'x', 'style': 'primary'}],
                                   [copy(COMMIT, style='primary')]],
                 'reserved wait': [[{'text': 'a', 'callback_data': 'wait:1:0'}]],
                 'reserved torii': [[{'text': 'a', 'callback_data': 'torii:0123:0'}]],
                 'reserved envelope': [[{'text': 'a', 'callback_data': 'envelope:1:cancel'}]],
                 'reserved update': [[{'text': 'a', 'callback_data': 'update:abc:confirm'}]],
                 'reserved update cancel': [[{'text': 'a', 'callback_data': 'update:abc:cancel'}]],
                 'bad json': '[[{'}
        for name, value in cases.items():
            with self.subTest(name):
                rows, problem = buttons.parse(value, 'telegram.send')
                self.assertIsNone(rows)
                self.assertIn('button list', problem)

    def test_labels_cannot_claim_the_selection_mark(self):
        for label in ('✓ Reject', ' ✓Reject', '✓'):
            with self.subTest(label=label):
                self.assertIsNotNone(buttons.parse([[{'text': label, 'callback_data': 'x'}]], 'tasks.wait')[1])
        self.assertIsNone(buttons.parse([[{'text': 'Reject ✓', 'callback_data': 'x'}]], 'tasks.wait')[1])

    def test_owner_waits_keep_the_callback_shape_and_take_no_copy(self):
        self.assertIsNotNone(buttons.parse([[copy(COMMIT)]], 'tasks.wait')[1])
        rows, problem = buttons.parse([[{'text': 'Yes', 'callback_data': 'y', 'style': 'success'}]], 'tasks.wait')
        self.assertEqual((rows, problem), ([[{'text': 'Yes', 'callback_data': 'y', 'style': 'success'}]], None))

    def test_tasks_wait_refuses_reserved_callbacks(self):
        for data in ('update:abc:confirm', 'update:abc:cancel', 'torii:0123:0', 'wait:1:0',
                     'envelope:1:cancel', 'signin:cancel:x'):
            with self.subTest(data=data):
                rows, problem = buttons.parse([[{'text': 'Update', 'callback_data': data}]], 'tasks.wait')
                self.assertIsNone(rows)
                self.assertIn('button list', problem)


class CopyTests(unittest.TestCase):
    def test_trusted_fields_and_visible_clean_literals(self):
        for text in (PR_URL, COMMIT, 'b' * 64, 'git show ' + 'c' * 12, 'git status --short'):
            with self.subTest(text=text):
                self.assertTrue(buttons.copyable(text))
                self.assertTrue(buttons.copyable(text, shown='See ' + text + ' now.'))
                self.assertFalse(buttons.copyable(text, shown='unrelated'))
        for text in ('torii/task-15547', 'v1.2.3', 'https://example.com/docs/setup'):
            with self.subTest(text=text):
                self.assertTrue(buttons.copyable(text, shown='Use ' + text + ' now.'))

    def test_copies_must_be_in_the_rendered_text_not_a_link_destination(self):
        self.assertFalse(buttons.copyable('b' * 64, shown='[Read me](https://example.org/' + 'b' * 64 + ')'))
        self.assertTrue(buttons.copyable('b' * 64, shown='Commit **' + 'b' * 64 + '**'))

    def test_refuses_commands_credentials_queries_placeholders_and_opaque_words(self):
        for text in ('rm -rf build', 'sh script.sh', 'make test', 'rm -rf build && make', 'curl https://example.com/a?token=1',
                     'git show <sha>', 'deploy $HOST', 'git show XXXXXXX', 'see ../secret', 'git show HEAD; ls',
                     'key ' + OPAQUE, assignment('password', ':', 'abc'), assignment('token', '=', 'foo'),
                     assignment('secret', ':', 'bar'), assignment('api_key', '=', 'x1'), assignment('TOKEN', '=', 'abc'),
                     'https://user:pw@example.com/a'):
            with self.subTest(text=text):
                self.assertFalse(buttons.copyable(text, shown=text))


class SendTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name))
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('-10042:4',-10042,4,'test',?,1)",
                                  (self.temp.name,))
            self.store.put('owner', 7)
            self.store.put('mode', 'group')
            self.store.put('group', -10042)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def send(self, text, rows):
        with self.store.db:
            return control_api.call(self.store, 'telegram.send', {'text': text, 'buttons': rows}, topic='-10042:4')

    def markups(self):
        return [row[0] for row in self.store.db.execute('SELECT reply_markup FROM outbox')]

    def test_copy_and_style_reach_the_outbox_exactly(self):
        self.store.vault = FakeVault()
        rows = [[copy('git status --short', style='primary')], [{'text': 'Later', 'callback_data': 'later'}]]
        result = self.send('Run git status --short', rows)
        self.assertTrue(result.ok, result.text)
        self.assertEqual([json.loads(markup) for markup in self.markups()], [{'inline_keyboard': rows}])

    def test_secret_payloads_never_reach_the_database(self):
        self.store.vault = FakeVault(['Qz'])
        cases = (('vault value in copy', 'Run build-Qz', [[copy('build-Qz')]]),
                 ('vault value in label', 'Pick', [[{'text': 'Use Qz', 'callback_data': 'x'}]]),
                 ('vault value in callback', 'Pick', [[{'text': 'Go', 'callback_data': 'Qz'}]]),
                 ('token assignment', 'Run ' + assignment('api_key', '=', OPAQUE),
                  [[copy(assignment('api_key', '=', OPAQUE))]]),
                 ('short credential', assignment('password', ':', 'abc'), [[copy(assignment('password', ':', 'abc'))]]),
                 ('arbitrary command', 'rm -rf build', [[copy('rm -rf build')]]),
                 ('token shape label', 'Pick', [[{'text': 'ghp_' + 'a1B2' * 9, 'callback_data': 'x'}]]),
                 ('invisible literal', 'Pick one', [[copy('make deploy')]]),
                 ('invisible hex', 'Pick one', [[copy('f' * 64)]]),
                 ('invisible PR', 'Pick one', [[copy(PR_URL)]]),
                 ('redacted token payload', 'ghp_' + 'ab12' * 10, [[copy('ab12' * 10)]]),
                 ('link destination only', '[Read me](https://example.org/' + 'f' * 64 + ')', [[copy('f' * 64)]]),
                 ('commit on an earlier part', COMMIT + '\n\n' + 'q' * 4080, [[copy(COMMIT)]]))
        for name, text, rows in cases:
            with self.subTest(name):
                result = self.send(text, rows)
                self.assertFalse(result.ok)
                self.assertNotIn('Qz', result.text)
                self.assertEqual(self.markups(), [])

    def test_an_unreadable_vault_refuses_copies_but_keeps_callbacks(self):
        self.store.vault = FakeVault(broken=True)
        self.assertFalse(self.send('Run git status --short', [[copy('git status --short')]]).ok)
        self.assertEqual(self.markups(), [])
        self.assertTrue(self.send('Pick', [[{'text': 'Go', 'callback_data': 'go'}]]).ok)

    def test_agent_send_and_tasks_wait_reject_update_callbacks(self):
        self.store.vault = FakeVault()
        for data in ('update:abc:confirm', 'update:abc:cancel'):
            with self.subTest(data=data):
                rows = [[{'text': 'Update', 'callback_data': data}]]
                self.assertFalse(self.send('Update Torii?', rows).ok)
                with self.store.db:
                    wait_result = control_api.call(self.store, 'tasks.wait', {
                        'kind': 'owner', 'ask': 'Update Torii?', 'buttons': rows}, topic='-10042:4')
                self.assertFalse(wait_result.ok)
                mcp_result = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                    'name': 'tasks_wait', 'arguments': {'kind': 'owner', 'ask': 'Update Torii?', 'buttons': rows}}},
                    topic='-10042:4')
                self.assertTrue(mcp_result.get('isError', False), mcp_result)
        self.assertEqual(self.markups(), [])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM waits').fetchone()[0], 0)


class FallbackTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        path = Path(self.temp.name) / 'token'
        path.write_text('test-token')
        self.api = Telegram(path)
        self.calls = []

    async def asyncTearDown(self):
        self.temp.cleanup()

    def refuse_first(self, method, parameters, *args):
        self.calls.append((method, parameters))
        if len(self.calls) == 1:
            raise TelegramError(400, reason='reply_markup_invalid')
        return {'message_id': 9}

    async def test_a_refused_send_retries_once_without_decoration(self):
        markup = {'inline_keyboard': [[{'text': 'Copy', 'copy_text': {'text': COMMIT}, 'style': 'primary'}],
                                      [{'text': 'Yes', 'callback_data': 'wait:1:0', 'style': 'success'}]],
                  'force_reply': True}
        with patch.object(self.api, '_call', side_effect=self.refuse_first):
            await self.api.send({'chat': -10042, 'thread': 4, 'text': 'Pick', 'reply_markup': json.dumps(markup)})
        self.assertEqual([method for method, _ in self.calls], ['sendMessage', 'sendMessage'])
        self.assertEqual(self.calls[1][1]['reply_markup'], {'inline_keyboard': [
            [{'text': 'Copy', 'copy_text': {'text': COMMIT}}], [{'text': 'Yes', 'callback_data': 'wait:1:0'}]]})

    async def test_a_stored_marked_label_never_names_the_wrong_choice(self):
        for label, shown in (('✓ Reject', 'Reject'), ('✓ ✓', '…'), ('✓ ', '…')):
            with self.subTest(label=label):
                self.calls.clear()
                markup = buttons.completion([[label, 'Approve']], 1)
                with patch.object(self.api, '_call', side_effect=self.refuse_first):
                    await self.api.send({'chat': -10042, 'thread': 4, 'text': 'Ship it?', 'edit_message': 77,
                                         'reply_markup': json.dumps(markup)})
                self.assertEqual(self.calls[1][1]['text'], 'Ship it?\n\nSelected · Approve')
                self.assertEqual(markup['inline_keyboard'][0], [
                    {'text': shown, 'disabled': {}}, {'text': '✓ Approve', 'disabled': {}}])

    async def test_plain_retry_keeps_only_copies_still_visible_after_link_expansion(self):
        keep = [copy('git'), {'text': 'OK', 'callback_data': 'ok'}]
        markup = {'inline_keyboard': [[copy('git status --short'), *keep]]}
        error = TelegramError(400, description="Bad Request: can't parse entities")
        with patch.object(self.api, '_call', side_effect=[error, {'message_id': 9}]) as call:
            await self.api.send({'chat': -10042, 'thread': 4, 'text': '[git](https://example.org/docs) status --short',
                                 'reply_markup': json.dumps(markup)})
        first, retry = [request.args[1] for request in call.call_args_list]
        self.assertEqual(first['reply_markup'], markup)
        self.assertEqual(first['parse_mode'], 'HTML')
        self.assertNotIn('parse_mode', retry)
        self.assertEqual(retry['text'], 'git (https://example.org/docs) status --short')
        self.assertEqual(retry['reply_markup'], {'inline_keyboard': [keep]})

    def test_a_full_message_is_shortened_to_keep_the_selection(self):
        choice = 'Choose' + 'B' * 70
        for size in (1, 4050, 4096):
            for rich in (False, True):
                with self.subTest(size=size, rich=rich):
                    parameters = dict({'message_id': 70, 'text': 'A' * size,
                                       'reply_markup': buttons.completion([[choice]], 0)},
                                      **({'parse_mode': 'HTML'} if rich else {}))
                    retry = buttons.fallback(parameters)
                    self.assertLessEqual(len(retry['text']), 4096)
                    self.assertTrue(retry['text'].endswith('\n\nSelected · ' + choice[:39] + '…'))
                    self.assertEqual(retry['reply_markup'], {'inline_keyboard': []})

    async def test_a_refused_finished_card_edit_names_the_choice_and_never_revives_a_button(self):
        markup = {'inline_keyboard': [[{'text': '✓ Approve', 'disabled': {}}, {'text': 'Decline', 'disabled': {}}],
                                      [{'text': 'Back', 'callback_data': 'torii:ab:0'}]]}
        with patch.object(self.api, '_call', side_effect=self.refuse_first):
            await self.api.send({'chat': -10042, 'thread': 4, 'text': 'Ship it?', 'edit_message': 77,
                                 'reply_markup': json.dumps(markup)})
        retry = self.calls[1][1]
        self.assertEqual((retry['message_id'], retry['text']), (77, 'Ship it?\n\nSelected · Approve'))
        self.assertEqual(retry['reply_markup'], {'inline_keyboard': [[{'text': 'Back', 'callback_data': 'torii:ab:0'}]]})

    async def test_other_rejections_take_the_existing_path(self):
        with patch.object(self.api, '_call', side_effect=[TelegramError(400, reason=None), {'message_id': 9}]) as call:
            await self.api.send({'chat': -10042, 'thread': 4, 'text': 'Pick', 'reply_markup': json.dumps(
                {'inline_keyboard': [[{'text': 'Yes', 'callback_data': 'y', 'style': 'success'}]]})})
        self.assertEqual(call.call_args.args[1]['reply_markup']['inline_keyboard'][0][0]['style'], 'success')


class DeliveryTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    def sent_markup(self):
        return json.loads(self.telegram.sent[-1]['reply_markup'] or 'null')

    async def test_delivery_rechecks_copies_and_labels_after_rotation(self):
        rows = [[copy(COMMIT)], [{'text': 'Use Wq', 'callback_data': 'x'}], [{'text': 'Keep', 'callback_data': 'k'}]]
        with self.store.db:
            self.store.enqueue_report(TOPIC, 'Commit ' + COMMIT, reply_markup={'inline_keyboard': rows})
        self.store.vault = FakeVault(['Wq'])
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.sent_markup(), {'inline_keyboard': [rows[0], rows[2]]})
        self.assertEqual([row['code'] for row in self.problems()], ['button-omitted'])

    async def test_delivery_omits_copies_without_a_readable_vault_and_on_private_cards(self):
        for vault, kind in ((None, 'report'), (FakeVault(broken=True), 'report'), (FakeVault(), 'envelope')):
            with self.subTest(vault=vault, kind=kind):
                self.store.vault = vault
                with self.store.db:
                    self.store.enqueue_report(TOPIC, 'Commit', kind=kind, reply_markup={'inline_keyboard': [
                        [copy(COMMIT)], [{'text': 'Keep', 'callback_data': 'k'}]]})
                self.assertTrue(await self.service.deliver_once())
                self.assertEqual(self.sent_markup(), {'inline_keyboard': [[{'text': 'Keep', 'callback_data': 'k'}]]})

    async def test_delivery_rechecks_copies_against_the_stored_part(self):
        with self.store.db:
            self.store.enqueue_report(TOPIC, '[Read me](https://example.org/' + COMMIT + ')', reply_markup={
                'inline_keyboard': [[copy(COMMIT)], [{'text': 'Keep', 'callback_data': 'k'}]]})
        self.store.vault = FakeVault()
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.sent_markup(), {'inline_keyboard': [[{'text': 'Keep', 'callback_data': 'k'}]]})

    async def test_a_short_vault_value_keeps_torii_controls_and_strips_dynamic_labels(self):
        with self.store.db:
            self.store.put('bot_username', 'example_bot')
        controls = [[{'text': label, 'callback_data': 'torii:abcd:%d' % index}
                     for index, label in enumerate(('Revoke', 'Confirm', 'Cancel', 'Back', 'Remove Conf-an Rev'))]]
        for value in ('e', 'an', 'Rev', 'Conf'):
            with self.subTest(value=value):
                self.store.vault = FakeVault([value])
                with self.store.db:
                    self.store.enqueue_report(TOPIC, 'Envelope', kind='envelope', reply_markup={'inline_keyboard': [
                        envelopes._private_chat_button(self.store), envelopes._cancel_button({'id': 3})]})
                    self.store.enqueue_report(TOPIC, 'Sign in', kind='envelope', reply_markup={'inline_keyboard': [
                        [{'text': 'Cancel sign-in', 'callback_data': 'signin:cancel:test'}]]})
                    self.store.enqueue_report(TOPIC, 'Controls', kind='status', reply_markup={'inline_keyboard': controls})
                    self.store.enqueue_report(TOPIC, 'Update', kind='status', reply_markup={'inline_keyboard': [
                        [{'text': 'Update', 'callback_data': 'update:abcd:confirm'},
                         {'text': 'Cancel', 'callback_data': 'update:abcd:cancel'}]]})
                    self.store.enqueue_report(TOPIC, 'Done', kind='status', edit=81, reply_markup={'inline_keyboard': [
                        [buttons.disabled('✓ Revoke')], [{'text': 'Back', 'callback_data': 'torii:abcd:0'}]]})
                    self.store.enqueue_report(TOPIC, 'Ask', kind='wait-ask', reply_markup={'inline_keyboard': [
                        [{'text': 'Cancel ' + value, 'callback_data': 'wait:1:0'}, {'text': 'Revoke', 'callback_data': 'wait:1:1'}]]})
                    self.store.enqueue_report(TOPIC, 'Agent', reply_markup={'inline_keyboard': [
                        [{'text': 'Cancel', 'callback_data': 'agent-' + value}, {'text': 'Use ' + value, 'callback_data': 'k'}]]})
                start = len(self.telegram.sent)
                while await self.service.deliver_once():
                    pass
                labels = [[button['text'] for line in json.loads(row['reply_markup'] or '{"inline_keyboard": []}')
                           ['inline_keyboard'] for button in line] for row in self.telegram.sent[start:]]
                self.assertEqual(labels[:5], [['Fill privately', 'Cancel'], ['Cancel sign-in'],
                                              ['Revoke', 'Confirm', 'Cancel', 'Back'], ['Update', 'Cancel'],
                                              ['✓ Revoke', 'Back']])
                self.assertNotIn('Cancel ' + value, labels[5])
                self.assertEqual([label for label in labels[6] if value in label], [])

    async def test_short_vault_values_preserve_fixed_update_buttons_and_strip_dynamic_ones(self):
        for value in ('Up', 'Ca'):
            with self.subTest(value=value):
                self.store.vault = FakeVault([value])
                with self.store.db:
                    self.store.enqueue_report(TOPIC, 'Update Torii?', kind='status', reply_markup={'inline_keyboard': [
                        [{'text': 'Update', 'callback_data': 'update:abcd:confirm'},
                         {'text': 'Cancel', 'callback_data': 'update:abcd:cancel'}]]})
                    self.store.enqueue_report(TOPIC, 'Agent prompt', reply_markup={'inline_keyboard': [
                        [{'text': 'Update', 'callback_data': 'agent-up'},
                         {'text': 'Cancel', 'callback_data': 'agent-ca'}]]})
                start = len(self.telegram.sent)
                while await self.service.deliver_once():
                    pass
                sent = [json.loads(row['reply_markup'] or '{"inline_keyboard": []}')['inline_keyboard']
                        for row in self.telegram.sent[start:]]
                self.assertEqual(sent[0], [[{'text': 'Update', 'callback_data': 'update:abcd:confirm'},
                                            {'text': 'Cancel', 'callback_data': 'update:abcd:cancel'}]])
                dynamic_labels = [button['text'] for line in sent[1] for button in line]
                self.assertEqual([label for label in dynamic_labels if value in label], [])

    async def test_a_completion_without_a_readable_vault_sends_no_dynamic_label(self):
        finished = buttons.completion([['Hidden Wq', 'Approve']], 1)
        for vault in (None, FakeVault(broken=True)):
            with self.subTest(vault=vault):
                self.store.vault = None
                with self.store.db:
                    self.store.enqueue_report(TOPIC, 'Ship it?', kind='wait-ask', edit=57, reply_markup=finished)
                self.store.vault = vault
                self.assertTrue(await self.service.deliver_once())
                self.assertEqual(self.sent_markup(), {'inline_keyboard': []})
        self.store.vault = FakeVault(['Wq'])
        with self.store.db:
            self.store.enqueue_report(TOPIC, 'Ship it?', kind='wait-ask', edit=58, reply_markup=finished)
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(self.sent_markup(), {'inline_keyboard': [[{'text': '✓ Approve', 'disabled': {}}]]})

    async def test_a_failed_finished_card_edit_is_retired_without_a_new_post(self):
        finished = buttons.completion([['Approve', 'Decline']], 0)
        with self.store.db:
            row = self.store.enqueue_report(TOPIC, 'Ship it?', kind='wait-ask', edit=55, reply_markup=finished)

        async def gone(row):
            raise TelegramError(400, reason='message_not_found')

        self.telegram.send = gone
        self.assertTrue(await self.service.deliver_once())
        saved = self.store.db.execute('SELECT retired,edit_message FROM outbox WHERE id=?', (row,)).fetchone()
        self.assertEqual(tuple(saved), (1, 55))
        self.assertFalse(await self.service.deliver_once())

    async def test_a_finished_card_emptied_by_the_recheck_is_still_retired(self):
        finished = buttons.completion([['Use Wq', 'Decline Wq']], 0)
        with self.store.db:
            row = self.store.enqueue_report(TOPIC, 'Ship it?', kind='wait-ask', edit=56, reply_markup=finished)
        self.store.vault = FakeVault(['Wq'])
        seen = []

        async def gone(row):
            seen.append(json.loads(row['reply_markup']))
            raise TelegramError(400, reason='message_not_found')

        self.telegram.send = gone
        self.assertTrue(await self.service.deliver_once())
        self.assertEqual(seen, [{'inline_keyboard': []}])
        saved = self.store.db.execute('SELECT retired,edit_message FROM outbox WHERE id=?', (row,)).fetchone()
        self.assertEqual(tuple(saved), (1, 56))


class WaitButtonTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        origin = self.store.message_save(TOPIC, 'owner', 'Build the job', telegram_message=405)
        self.task = self.store.task_create(TOPIC, 'Build', worktree=str(self.root), origin=origin['id'])

    def wait(self, **params):
        with self.store.db:
            return control_api.call(self.store, 'tasks.wait', dict(task=self.task['id'], ask='Ship it?', **params),
                                    topic=TOPIC)

    def outbox(self, identifier):
        return dict(self.store.db.execute('SELECT * FROM outbox WHERE id=?', (identifier,)).fetchone())

    async def deliver_all(self):
        for unused in range(20):
            if not await self.service.deliver_once():
                return
        self.fail('Delivery did not settle after 20 passes.')

    def tap(self, wait, message, index, update_id):
        return self.store.accept({'update_id': update_id, 'callback_query': {
            'id': str(update_id), 'from': {'id': 7}, 'data': 'wait:%d:%d' % (wait, index),
            'message': {'message_id': message, 'message_thread_id': 4, 'chat': {'id': -10042, 'type': 'supergroup'}}}})

    async def test_force_reply_is_stored_and_sent_only_on_the_first_prompt(self):
        result = self.wait(kind='owner', force_reply=True, buttons=[[{'text': 'Approve', 'callback_data': 'y',
                                                                      'style': 'success'}]])
        self.assertTrue(result.ok, result.text)
        self.assertTrue(result.data['detail']['force_reply'])
        self.assertEqual(json.loads(self.outbox(result.data['ask_outbox'])['reply_markup']), {
            'inline_keyboard': [[{'text': 'Approve', 'callback_data': 'wait:%d:0' % result.data['id'],
                                  'style': 'success'}]], 'force_reply': True})
        await self.deliver_all()
        message = self.outbox(result.data['ask_outbox'])['telegram_message']
        self.assertEqual(self.tap(result.data['id'], message, 0, 950), 'wait_choice_received')
        edit = self.outbox(self.store.wait_get(result.data['id'])['ask_outbox'])
        self.assertNotIn('force_reply', json.loads(edit['reply_markup']))

    async def test_force_reply_false_is_ignored_on_other_waits(self):
        result = self.wait(kind='time', at='2099-01-01T00:00:00+00:00', force_reply=False)
        self.assertTrue(result.ok, result.text)
        self.assertNotIn('force_reply', result.data['detail'])

    async def test_force_reply_needs_an_owner_wait_with_buttons(self):
        for params in (dict(kind='owner', force_reply=True), dict(kind='time', at='2099-01-01T00:00:00+00:00',
                                                                  force_reply=True)):
            with self.subTest(params=params):
                self.assertFalse(self.wait(**params).ok)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM waits').fetchone()[0], 0)

    async def test_a_tap_finishes_the_card_once_and_marks_the_tapped_duplicate(self):
        wait = self.wait(kind='owner', buttons=[[{'text': 'Retry', 'callback_data': 'a'},
                                                 {'text': 'Retry', 'callback_data': 'b'}]]).data
        await self.deliver_all()
        message = self.outbox(wait['ask_outbox'])['telegram_message']
        self.assertEqual(self.tap(wait['id'], message, 1, 951), 'wait_choice_received')
        self.assertEqual(self.tap(wait['id'], message, 0, 952), 'wait_already_answered')
        await self.deliver_all()
        with self.store.db:
            self.store.refresh_owner_waiting()
        edits = self.store.db.execute('SELECT reply_markup FROM outbox WHERE edit_message=?', (message,)).fetchall()
        self.assertEqual([json.loads(row[0]) for row in edits], [{'inline_keyboard': [
            [{'text': 'Retry', 'disabled': {}}, {'text': '✓ Retry', 'disabled': {}}]]}])
        self.assertEqual(len(self.store.task_iterations(self.task['id'])), 2)

    async def test_only_a_typed_reply_can_show_answered_after_vault_rotation(self):
        rows = [[{'text': 'Answered', 'callback_data': 'a'}, {'text': 'OK', 'callback_data': 'b'}]]
        for mode, vault in (('short', FakeVault(['e'])), ('missing', None), ('unreadable', FakeVault(broken=True))):
            for choice in (None, 0, 1):
                with self.subTest(mode=mode, choice=choice):
                    self.store.vault = FakeVault()
                    wait = self.wait(kind='owner', buttons=rows).data
                    await self.deliver_all()
                    message = self.outbox(wait['ask_outbox'])['telegram_message']
                    self.store.vault = vault
                    update = 953 + wait['id']
                    if choice is None:
                        reply = owner_update(update, 'Ship the secret plan', reply=message)
                        self.assertEqual(self.store.accept(reply), 'queued')
                        expected = [[{'text': 'Answered', 'disabled': {}}]]
                    else:
                        self.assertEqual(self.tap(wait['id'], message, choice, update), 'wait_choice_received')
                        label = '✓ OK' if choice == 1 else 'OK'
                        expected = [[{'text': label, 'disabled': {}}]] if mode == 'short' else []
                    await self.deliver_all()
                    edit = next(row for row in self.telegram.sent if row.get('edit_message') == message)
                    self.assertEqual(edit['text'], 'Ship it?')
                    self.assertEqual(json.loads(edit['reply_markup']), {'inline_keyboard': expected})


if __name__ == '__main__':
    unittest.main()
