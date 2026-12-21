import json
import sqlite3
import time
import unittest
from unittest.mock import patch

from coordinator import albums, control_api, mcp, polls, topics
from coordinator.service import Service
from coordinator.telegram import Telegram, TelegramError
from coordinator.telegram_updates import update_problem
from tests import test_waits
from tests.test_buttons import FakeVault, OPAQUE, assignment
from tests.test_service import TOPIC, ServiceTestsSupport, owner_update
from tests.support import owner_request


CHAT = -10042
LABELS = ['List', 'Grid', 'Map']
DONE_KEYBOARD = {'inline_keyboard': [[{'text': 'Done', 'callback_data': 'wait:%d:done', 'style': 'success'}]]}
SENT = {'chat': CHAT, 'thread': 4, 'poll': {'options': LABELS}}


def sent_poll(message_id=801, poll_id='P1', labels=LABELS, persistent=True, thread=4):
    options = [dict({'text': label, 'voter_count': 0}, **({'persistent_id': 'o%d' % index} if persistent else {}))
               for index, label in enumerate(labels)]
    return dict({'message_id': message_id, 'chat': {'id': CHAT, 'type': 'supergroup'},
                 'poll': {'id': poll_id, 'question': 'Which views should stay?', 'options': options, 'is_closed': False,
                          'total_voter_count': 0}}, **({'message_thread_id': thread} if thread else {}))


def vote(update_id, poll_id='P1', ids=None, persistent=None, user=None, **extra):
    answer = dict({'poll_id': poll_id, 'user': user or {'id': 7, 'is_bot': False, 'first_name': 'Owner'}}, **extra)
    if ids is not None:
        answer['option_ids'] = ids
    if persistent is not None:
        answer['option_persistent_ids'] = persistent
    return {'update_id': update_id, 'poll_answer': answer}


class PollInputTests(unittest.TestCase):
    def test_accepts_two_to_twelve_distinct_one_line_labels_from_a_list_or_json(self):
        for value in (['A', 'B'], json.dumps(['A', 'B']), ['x' * 100] + [str(n) for n in range(11)]):
            with self.subTest(value=value):
                labels, problem = polls.parse(value)
                self.assertIsNone(problem)
                self.assertEqual(len(labels), 2 if len(value) < 12 or isinstance(value, str) else 12)
        self.assertEqual(polls.parse([' List ', 'Grid'])[0], ['List', 'Grid'])

    def test_refuses_every_other_shape(self):
        cases = {'one': ['A'], 'thirteen': [str(n) for n in range(13)], 'blank': ['A', '  '], 'long': ['A', 'x' * 101],
                 'duplicate': ['A', 'A'], 'duplicate after strip': ['A', ' A'], 'newline': ['A', 'B\nC'],
                 'control': ['A', 'B\x00'], 'line separator': ['A', 'B\u2028C'], 'number': ['A', 3], 'not a list': 'A',
                 'object': {'A': 1}, 'bad json': '["A",'}
        for name, value in cases.items():
            with self.subTest(name):
                labels, problem = polls.parse(value)
                self.assertIsNone(labels)
                self.assertIn('2 to 12 distinct option labels', problem)

    def test_update_shapes_never_reach_admission(self):
        good = vote(1, ids=[0], persistent=['o0'])
        self.assertIsNone(update_problem(good))
        self.assertIsNone(update_problem({'update_id': 2, 'poll': {'id': 'P1', 'is_closed': True, 'options': []}}))
        bad = {'answer object': {'poll_answer': []}, 'no poll id': {'poll_answer': {'user': {'id': 7}}},
               'empty poll id': {'poll_answer': {'poll_id': ''}}, 'long poll id': {'poll_answer': {'poll_id': 'p' * 257}},
               'user type': {'poll_answer': {'poll_id': 'P', 'user': 7}},
               'voter chat type': {'poll_answer': {'poll_id': 'P', 'voter_chat': 'x'}},
               'index type': {'poll_answer': {'poll_id': 'P', 'option_ids': ['0']}},
               'bool index': {'poll_answer': {'poll_id': 'P', 'option_ids': [True]}},
               'persistent type': {'poll_answer': {'poll_id': 'P', 'option_persistent_ids': [1]}},
               'too many': {'poll_answer': {'poll_id': 'P', 'option_ids': list(range(13))}},
               'poll object': {'poll': 'x'}, 'poll closed flag': {'poll': {'id': 'P', 'is_closed': 1}}}
        for name, update in bad.items():
            with self.subTest(name):
                self.assertIsNotNone(update_problem(update))

    def test_mcp_publishes_the_array_and_the_description_stays_short(self):
        tool = next(tool for tool in mcp.tools_list() if tool['name'] == 'tasks_wait')
        schema = tool['inputSchema']['properties']['poll']
        self.assertEqual((schema['type'], schema['minItems'], schema['maxItems']), ('array', 2, 12))
        self.assertEqual(schema['items'], {'type': 'string', 'minLength': 1, 'maxLength': 100})
        self.assertLessEqual(len(tool['description']), 300)


class PollTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.origin = self.store.message_save(TOPIC, 'owner', 'Build the job', telegram_message=405)
        token = self.root / 'test-token'
        token.write_text('fixture')
        self.api = Telegram(token, self.store)
        self.calls = []
        self.answers = []
        self.during = None
        self.api.call = self.call_api
        self.telegram.send = self.api.send
        self.store.vault = FakeVault()

    call = test_waits.WaitTests.call
    job = test_waits.WaitTests.job
    outbox = test_waits.WaitTests.outbox
    other_topic = test_waits.WaitTests.other_topic

    async def call_api(self, method, **params):
        self.calls.append((method, json.loads(json.dumps(params))))
        if method == 'sendPoll' and self.during:
            during, self.during = self.during, None
            during()
        polls_sent = len(self.methods('sendPoll'))
        if self.answers:
            answer = self.answers.pop(0)
        elif method == 'sendPoll':
            answer = sent_poll(800 + polls_sent, 'P%d' % polls_sent, thread=params.get('message_thread_id'))
        else:
            answer = dict({'message_id': 900 + len(self.calls), 'chat': {'id': CHAT, 'type': 'supergroup'}},
                          **({'message_thread_id': params['message_thread_id']} if params.get('message_thread_id') else {})
                          ) if method == 'sendMessage' else True
        if isinstance(answer, Exception):
            raise answer
        return answer

    def methods(self, *names):
        return [params for method, params in self.calls if method in names]

    def poll_wait(self, task=None, ask='Which views should stay?', options=LABELS, **params):
        arguments = dict(kind='owner', ask=ask, poll=options, **params)
        if task is not None:
            arguments['task'] = task['id']
        else:
            arguments.setdefault('topic', TOPIC)
        return self.call('tasks.wait', **arguments).data

    async def deliver(self):
        for unused in range(20):
            if not await self.service.deliver_once():
                return
        self.fail('delivery did not settle')

    async def delivered_poll(self, task=None, **params):
        wait = self.poll_wait(task, **params)
        await self.deliver()
        return self.store.wait_get(wait['id'])

    def done(self, wait, message=801, update_id=900, user=7, thread=4):
        return self.store.accept({'update_id': update_id, 'callback_query': {
            'id': str(update_id), 'from': {'id': user}, 'data': 'wait:%d:done' % wait['id'],
            'message': {'message_id': message, 'message_thread_id': thread, 'chat': {'id': CHAT, 'type': 'supergroup'}}}})

    def edits(self, message):
        return [params for params in self.methods('editMessageText') if params['message_id'] == message]

    def stop(self, wait):
        return self.store.get(polls.STOP + str(self.store.wait_get(wait['id'])['ask_outbox']))

    def binding(self, poll_id='P1'):
        return self.store.get(polls.KEY + poll_id)

    def problems(self, code):
        return self.store.db.execute('SELECT COUNT(*) FROM problems WHERE code=?', (code,)).fetchone()[0]

    async def test_owner_poll_wait_queues_one_numbered_prompt_with_done(self):
        task = self.job()
        wait = self.poll_wait(task)
        self.assertEqual(wait['detail'], {'buttons': [], 'poll': LABELS})
        row = self.outbox(wait['ask_outbox'])
        self.assertEqual(row['kind'], 'wait-ask')
        self.assertEqual(row['text'], 'Which views should stay?\n\n1. List\n2. Grid\n3. Map\n\n' + polls.FOOTER)
        markup = json.loads(row['reply_markup'])
        markup['inline_keyboard'][0][0]['callback_data'] = 'wait:%d:done'
        self.assertEqual(markup, DONE_KEYBOARD)
        self.assertEqual(self.store.task_get(task['id'])['status'], 'waiting')
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='wait-ask'").fetchone()[0], 1)

    async def test_poll_input_is_refused_before_anything_is_saved(self):
        self.store.vault = FakeVault(['Qz'])
        worker_job = self.job('Worker job')
        cases = {'buttons': dict(buttons=[[{'text': 'A', 'callback_data': 'a'}]]), 'force_reply': dict(force_reply=True),
                 'long question': dict(ask='q' * 301), 'two lines': dict(ask='Pick\nnow'),
                 'vault value in option': dict(options=['List', 'Use Qz']),
                 'vault value in question': dict(ask='Keep Qz?'),
                 'assignment in option': dict(options=['List', assignment('api_key', '=', OPAQUE)]),
                 'token shape in question': dict(ask='Keep ghp_' + 'a1B2' * 9 + '?')}
        for name, params in cases.items():
            with self.subTest(name):
                arguments = dict(kind='owner', ask=params.pop('ask', 'Which?'), poll=params.pop('options', LABELS),
                                 topic=TOPIC, **params)
                result = control_api.call(self.store, 'tasks.wait', arguments, topic=TOPIC)
                self.assertFalse(result.ok, result.text)
                self.assertNotIn('Qz', result.text)
        time_wait = control_api.call(self.store, 'tasks.wait', {'kind': 'time', 'ask': 'Later', 'topic': TOPIC,
                                                                'at': '2999-01-01T00:00:00Z', 'poll': LABELS}, topic=TOPIC)
        self.assertFalse(time_wait.ok)
        self.assertIn('Unexpected fields', time_wait.text)
        spawned = self.call('workers.spawn', task=worker_job['id'], provider='codex', prompt='Build', kind='general',
                            message=owner_request(self.store, worker_job['id']))
        with self.store.db:
            self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (spawned.data['worker'],))
        worker = control_api.call(self.store, 'tasks.wait', {'kind': 'owner', 'ask': 'Which?', 'poll': LABELS,
                                                             'task': worker_job['id']}, source_worker=spawned.data['worker'])
        self.assertFalse(worker.ok)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM waits').fetchone()[0], 0)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='wait-ask'").fetchone()[0], 0)

    async def test_a_shared_key_reuses_only_the_same_prompt_and_options(self):
        first, second = self.job('One'), self.job('Two')
        wait = self.poll_wait(first, key='views')
        same = self.poll_wait(second, key='views')
        self.assertEqual(same['id'], wait['id'])
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='wait-ask'").fetchone()[0], 1)
        for params in (dict(options=['List', 'Grid']), dict(ask='Other question?')):
            with self.subTest(params=params):
                arguments = dict(kind='owner', ask=params.get('ask', 'Which views should stay?'),
                                 poll=params.get('options', LABELS), task=self.job('Three')['id'], key='views')
                result = control_api.call(self.store, 'tasks.wait', arguments, topic=TOPIC)
                self.assertFalse(result.ok)
                self.assertIn('different trigger', result.text)
        plain = control_api.call(self.store, 'tasks.wait', {'kind': 'owner', 'ask': 'Which views should stay?',
                                                            'task': self.job('Four')['id'], 'key': 'views'}, topic=TOPIC)
        self.assertFalse(plain.ok)

    async def test_send_poll_payload_and_binding(self):
        task = self.job()
        wait = await self.delivered_poll(task)
        method, params = self.calls[0]
        self.assertEqual(method, 'sendPoll')
        self.assertEqual(params, {
            'chat_id': CHAT, 'message_thread_id': 4, 'question': 'Which views should stay?',
            'options': [{'text': label} for label in LABELS], 'type': 'regular', 'is_anonymous': False,
            'allows_multiple_answers': True, 'allows_revoting': True, 'shuffle_options': False,
            'allow_adding_options': False,
            'reply_markup': {'inline_keyboard': [[{'text': 'Done', 'callback_data': 'wait:%d:done' % wait['id'],
                                                   'style': 'success'}]]}})
        self.assertEqual(len(self.methods('sendPoll')), 1)
        self.assertEqual(wait['detail']['poll_id'], 'P1')
        binding = self.binding()
        self.assertEqual({key: binding[key] for key in ('wait', 'outbox', 'owner', 'chat', 'topic', 'message', 'options')},
                         {'wait': wait['id'], 'outbox': wait['ask_outbox'], 'owner': 7, 'chat': CHAT, 'topic': TOPIC,
                          'message': 801, 'options': ['o0', 'o1', 'o2']})
        row = self.outbox(wait['ask_outbox'])
        self.assertEqual((row['delivered'], row['telegram_message']), (1, 801))
        self.assertIsNone(self.store.get(albums.MARKER + str(row['id'])))
        self.assertTrue(self.store.get('owner_waiting_card'))

    async def test_votes_revotes_retraction_and_done_fire_once_with_the_ordered_set(self):
        task = self.job()
        wait = await self.delivered_poll(task)
        self.assertEqual(self.store.accept(vote(1, ids=[2, 0], persistent=['o2', 'o0'])), 'poll_vote')
        self.assertEqual(self.binding()['selected'], [0, 2])
        self.assertEqual(self.store.accept(vote(1, ids=[1])), 'duplicate')
        self.assertEqual(self.store.accept(vote(2, ids=[])), 'poll_vote')
        self.assertEqual(self.done(wait, update_id=3), 'poll_empty')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.assertEqual(self.store.accept(vote(4, ids=[2, 1])), 'poll_vote')
        self.assertEqual(self.store.accept(vote(5, persistent=['o2', 'o0'])), 'poll_vote')
        self.assertEqual(self.done(wait, update_id=6), 'wait_choice_received')
        self.assertEqual(self.done(wait, update_id=7), 'wait_already_answered')
        self.assertEqual(self.store.accept(vote(8, ids=[1])), 'stale_poll')
        fired = self.store.wait_get(wait['id'])
        self.assertEqual((fired['state'], fired['outcome']), ('fired', 'choice:["List", "Map"]'))
        callbacks = self.store.db.execute("SELECT text FROM messages WHERE kind='callback'").fetchall()
        self.assertEqual(len(callbacks), 1)
        self.assertTrue(callbacks[0]['text'].startswith('Owner chose ["List", "Map"].'))
        self.assertEqual(self.store.task_get(task['id'])['status'], 'open')
        self.assertEqual(self.binding()['selected'], [0, 2])
        await self.deliver()
        stops = self.methods('stopPoll')
        self.assertEqual(stops, [{'chat_id': CHAT, 'message_id': 801,
                                  'reply_markup': {'inline_keyboard': [[{'text': '✓ Done', 'disabled': {}}]]}}])
        self.assertEqual(self.edits(801), [])
        with self.store.db:
            self.store.refresh_owner_waiting()
        await self.deliver()
        self.assertEqual(len(self.methods('stopPoll')), 1)

    async def test_foreign_anonymous_bot_and_malformed_votes_never_count(self):
        wait = await self.delivered_poll()
        self.store.accept(vote(1, ids=[1]))
        outcomes = [self.store.accept(vote(2, ids=[0], user={'id': 8, 'is_bot': False})),
                    self.store.accept(vote(3, ids=[0], user={'id': 7, 'is_bot': True})),
                    self.store.accept(vote(4, ids=[0], voter_chat={'id': CHAT, 'type': 'supergroup'})),
                    self.store.accept({'update_id': 5, 'poll_answer': {'poll_id': 'P1', 'voter_chat': {'id': CHAT}, 'option_ids': [0]}}),
                    self.store.accept(vote(6, ids=[0], user={'id': '7'})),
                    self.store.accept(vote(7, ids=[3])),
                    self.store.accept(vote(8, ids=[0, 0])),
                    self.store.accept(vote(9, persistent=['o9'])),
                    self.store.accept(vote(10)),
                    self.store.accept({'update_id': 11, 'poll_answer': {'poll_id': 'P1', 'user': {'id': 7}, 'option_ids': 'x'}}),
                    self.store.accept(vote(12, 'P-other', ids=[0]))]
        self.assertEqual(outcomes, ['unauthorized', 'unauthorized', 'poll_anonymous', 'poll_anonymous', 'unauthorized',
                                    'invalid', 'invalid', 'invalid', 'invalid', 'invalid', 'stale_poll'])
        self.assertEqual(self.binding()['selected'], [1])
        self.assertEqual(self.store.get('offset'), 13)
        self.assertEqual(self.done(wait, update_id=20, user=8), 'unauthorized')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')

    async def test_closure_from_a_poll_update_never_authorizes_and_stales_later_votes(self):
        wait = await self.delivered_poll()
        counted = {'id': 'P1', 'is_closed': False, 'total_voter_count': 9,
                   'options': [{'text': label, 'voter_count': 9} for label in LABELS]}
        self.assertEqual(self.store.accept({'update_id': 1, 'poll': counted}), 'ignored')
        self.assertNotIn('selected', self.binding())
        self.assertEqual(self.store.accept({'update_id': 2, 'poll': dict(counted, is_closed=True)}), 'poll_closed')
        self.assertEqual(self.store.accept(vote(3, ids=[0])), 'stale_poll')
        self.assertEqual(self.done(wait, update_id=4), 'poll_empty')

    async def test_done_checks_the_delivered_card_topic_and_binding(self):
        wait = self.poll_wait()
        self.assertEqual(self.done(wait, update_id=1), 'poll_not_ready')
        await self.deliver()
        self.store.accept(vote(2, ids=[0]))
        self.assertEqual(self.done(wait, message=802, update_id=3), 'stale_callback')
        other = self.other_topic()
        self.assertEqual(self.done(wait, update_id=4, thread=self.store.topic(other)['thread']), 'stale_callback')
        forged = self.store.accept({'update_id': 5, 'callback_query': {
            'id': '5', 'from': {'id': 7}, 'data': 'wait:%d:0' % wait['id'],
            'message': {'message_id': 801, 'message_thread_id': 4, 'chat': {'id': CHAT, 'type': 'supergroup'}}}})
        self.assertEqual(forged, 'stale_callback')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.assertEqual(self.done(wait, update_id=6), 'wait_choice_received')

    async def test_a_vote_before_the_receipt_commit_waits_for_the_binding(self):
        wait = self.poll_wait()
        self.during = lambda: self.outcomes.extend([self.store.accept(vote(1, ids=[2, 1])), self.done(wait, update_id=2)])
        self.outcomes = []
        await self.deliver()
        self.assertEqual(self.outcomes, ['poll_buffered', 'poll_not_ready'])
        self.assertEqual(self.binding()['selected'], [1, 2])
        self.assertIsNone(self.store.get(polls.EARLY + 'P1'))
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.assertEqual(self.done(wait, update_id=3), 'wait_choice_received')
        self.assertEqual(self.store.wait_get(wait['id'])['outcome'], 'choice:["Grid", "Map"]')

    async def test_unknown_poll_votes_are_not_kept_without_a_send_in_flight(self):
        self.assertEqual(self.store.accept(vote(1, 'P9', ids=[0])), 'stale_poll')
        self.assertIsNone(self.store.get(polls.EARLY + 'P9'))

    async def test_a_definite_format_rejection_sends_the_numbered_text_once(self):
        wait = self.poll_wait()
        self.answers = [TelegramError(400, description='Bad Request: POLL_ANSWERS_INVALID')]
        await self.deliver()
        self.assertEqual([method for method, unused in self.calls][:2], ['sendPoll', 'sendMessage'])
        self.assertEqual(len(self.methods('sendPoll')), 1)
        text = self.methods('sendMessage')[0]
        self.assertIn('1. List', text['text'])
        self.assertEqual(text['reply_markup']['inline_keyboard'][0][0]['callback_data'], 'wait:%d:done' % wait['id'])
        item = self.store.wait_get(wait['id'])
        self.assertTrue(item['detail']['poll_plain'])
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM settings WHERE key GLOB 'poll:*'").fetchone())
        self.assertEqual(self.problems('poll-refused'), 1)
        self.assertEqual(self.done(wait, message=self.outbox(wait['ask_outbox'])['telegram_message'], update_id=1),
                         'poll_reply_needed')
        reply = self.outbox(wait['ask_outbox'])['telegram_message']
        self.assertEqual(self.store.accept(owner_update(2, '1 and 3', reply=reply)), 'queued')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
        await self.deliver()
        self.assertEqual(self.methods('stopPoll'), [])
        self.assertEqual([edit['reply_markup'] for edit in self.edits(reply)],
                         [{'inline_keyboard': [[{'text': 'Answered', 'disabled': {}}]]}])

    async def test_routing_rate_limits_and_unknown_outcomes_never_send_the_text_form(self):
        row = {'chat': CHAT, 'thread': 4, 'text': 'Which?', 'reply_markup': json.dumps(DONE_KEYBOARD),
               'poll': {'question': 'Which?', 'options': LABELS}}
        for error in (TelegramError(400, reason='thread_not_found'), TelegramError(400, reason='topics_off'),
                      TelegramError(400, reason='chat_error'), TelegramError(429, retry_after=30), TelegramError(502),
                      TelegramError(408, reason='reply_markup_invalid'), TelegramError(403, reason='reply_markup_invalid'),
                      TelegramError(429, retry_after=47, reason='poll_invalid'), TelegramError(502, reason='poll_invalid'),
                      TelegramError('network-or-invalid-response', reason='timeout')):
            with self.subTest(code=error.code, reason=error.reason):
                self.calls.clear()
                self.answers = [error]
                with self.assertRaises(TelegramError):
                    await self.api.send(dict(row))
                self.assertEqual([method for method, unused in self.calls], ['sendPoll'])

    async def test_a_rate_limit_clears_the_marker_and_waits(self):
        wait = self.poll_wait()
        self.answers = [TelegramError(429, retry_after=30)]
        await self.service.deliver_once()
        row = self.outbox(wait['ask_outbox'])
        self.assertEqual((row['delivered'], row['retired'], row['attempts']), (0, 0, 1))
        self.assertGreaterEqual(row['next_attempt'] - row['retry_scheduled'], 30)
        self.assertIsNone(self.store.get(albums.MARKER + str(wait['ask_outbox'])))

    async def test_an_api_error_inside_http_success_cannot_authorize_a_poll_fallback(self):
        del self.api.call
        row = dict(SENT, text='Which?', poll=dict(SENT['poll'], question='Which?'), reply_markup=json.dumps(DONE_KEYBOARD))
        for description in ('inline keyboard', 'poll question'):
            body = json.dumps(dict(ok=False, error_code=400, description=description)).encode()
            with self.subTest(description), patch('coordinator.telegram.pool') as pool:
                pool.return_value.prefix = ''
                pool.return_value.post.return_value = (200, '', body)
                with self.assertRaises(TelegramError):
                    await self.api.send(dict(row))
                self.assertEqual(pool.return_value.post.call_count, 1)
        with patch('coordinator.telegram.pool') as pool:
            pool.return_value.prefix = ''
            pool.return_value.post.side_effect = [
                (400, '', b'{"ok":false,"description":"poll question"}'),
                (200, '', b'{"ok":false,"error_code":400,"description":"inline keyboard"}'),
                (200, '', b'{"ok":true,"result":{"message_id":802}}')]
            with self.assertRaises(TelegramError):
                await self.api.send(dict(row))
            self.assertEqual(pool.return_value.post.call_count, 2)

    async def test_a_refused_keyboard_retries_the_poll_once_without_style(self):
        wait = self.poll_wait()
        self.answers = [TelegramError(400, reason='reply_markup_invalid')]
        await self.service.deliver_once()
        retried = self.methods('sendPoll')
        self.assertEqual(len(retried), 2)
        self.assertEqual(retried[1]['reply_markup'], {'inline_keyboard': [[{'text': 'Done', 'callback_data':
                                                                             'wait:%d:done' % wait['id']}]]})
        self.assertEqual(self.store.wait_get(wait['id'])['detail']['poll_id'], 'P2')

    async def test_an_unknown_outcome_holds_only_the_topic_and_never_resends(self):
        other = self.other_topic()
        wait = self.poll_wait()
        with self.store.db:
            self.store.enqueue_report(other, 'other topic')
        self.answers = [TelegramError('network-or-invalid-response', reason='timeout')]
        self.assertTrue(await self.service.deliver_once())
        marker = self.store.get(albums.MARKER + str(wait['ask_outbox']))
        self.assertTrue(marker['held'])
        self.assertEqual(self.problems('poll-delivery-unknown'), 1)
        await self.deliver()
        self.assertFalse(self.store.outbox_has_pending())
        self.assertEqual(len(self.methods('sendPoll')), 1)
        self.assertIn('other topic', [params['text'] for params in self.methods('sendMessage')])
        self.assertEqual(len(self.methods('sendMessage')), 1)
        with self.store.db:
            self.store.db.execute('UPDATE outbox SET next_attempt=0 WHERE id=?', (wait['ask_outbox'],))
        await self.service.deliver_once()
        self.assertEqual(len(self.methods('sendPoll')), 1)
        refused = control_api.call(self.store, 'outbox.resolve', {'outbox': wait['ask_outbox'], 'ids': '[1, 2]'})
        self.assertFalse(refused.ok)
        self.assertTrue(control_api.call(self.store, 'outbox.resolve', {'outbox': wait['ask_outbox'], 'ids': '[801]'}).ok)
        self.assertEqual(self.done(wait, update_id=1), 'poll_reply_needed')
        with self.store.db:
            self.store.wait_cancel(wait['id'], 'Settled by hand')
        await self.deliver()
        self.assertEqual(self.methods('stopPoll'), [{'chat_id': CHAT, 'message_id': 801, 'reply_markup': {'inline_keyboard': []}}])
        self.assertEqual(self.edits(801), [])

    async def test_a_malformed_poll_reply_holds_with_an_exception_receipt(self):
        wait = self.poll_wait()
        broken = sent_poll()
        broken['poll'].pop('id')
        self.answers = [broken]
        await self.service.deliver_once()
        receipt = self.store.directory / 'outbox-exceptions' / ('%d.json' % wait['ask_outbox'])
        self.assertEqual(json.loads(receipt.read_text())[1], [801])
        self.assertEqual(self.outbox(wait['ask_outbox'])['delivered'], 0)
        with self.store.db:
            self.store.db.execute('UPDATE outbox SET next_attempt=0 WHERE id=?', (wait['ask_outbox'],))
        await self.service.deliver_once()
        self.assertEqual(len(self.methods('sendPoll')), 1)
        repeated = sent_poll()
        repeated['poll']['options'][2]['persistent_id'] = 'o1'
        mixed = sent_poll()
        mixed['poll']['options'][0].pop('persistent_id')
        surrogate = sent_poll()
        surrogate['poll']['options'][1]['persistent_id'] = '\udc00'
        for value in ({'message_id': 0, 'poll': sent_poll()['poll']}, {'message_id': 1 << 63, 'poll': sent_poll()['poll']},
                      dict(sent_poll(), poll={'id': 'P1', 'options': []}), dict(sent_poll(), poll={'id': 7, 'options': []}),
                      repeated, mixed, [sent_poll()], dict(sent_poll(), chat={'id': CHAT - 1}), sent_poll(thread=5),
                      dict(sent_poll(), chat=None), sent_poll(poll_id='  '), sent_poll(poll_id='\ud800'), surrogate):
            with self.subTest(value=value):
                with self.assertRaises(albums.Malformed):
                    polls.accepted(value, SENT)
        bare = polls.accepted(sent_poll(persistent=False), SENT)
        self.assertEqual(polls.receipt(bare), {'message_id': 801, 'poll': 'P1', 'options': None})
        plain = polls.accepted({'message_id': 5, 'chat': {'id': CHAT}}, dict(SENT, poll=None))
        self.assertEqual(polls.receipt(plain), {'message_id': 5})
        for value in (801, [801, 807], [801, 'x']):
            self.assertIsNone(polls.receipt(value))

    async def test_a_locked_commit_keeps_a_poll_receipt_that_startup_binds(self):
        wait = self.poll_wait()
        with patch.object(self.store, 'delivered', side_effect=sqlite3.OperationalError('database is locked')):
            with self.assertRaises(sqlite3.OperationalError):
                await self.service.deliver_once()
        receipt = self.store.directory / 'outbox-receipts' / ('%d.json' % wait['ask_outbox'])
        identity, value = json.loads(receipt.read_text())
        self.assertEqual(value, [801, 'poll', 'P1', 'o0', 'o1', 'o2'])
        self.assertEqual(self.store.accept(vote(1, ids=[0])), 'poll_buffered')
        service = Service(self.store, self.telegram, self.runner, self.root)
        service.record_start()
        self.assertFalse(receipt.exists())
        self.assertEqual(self.store.wait_get(wait['id'])['detail']['poll_id'], 'P1')
        self.assertEqual(self.binding()['selected'], [0])
        await service.deliver_once()
        self.assertEqual(len(self.methods('sendPoll')), 1)

    async def test_a_marker_without_a_receipt_after_restart_holds_without_sending(self):
        wait = self.poll_wait()
        row = self.store.pending_delivery(False)
        albums.attempt(self.store, row)
        service = Service(self.store, self.telegram, self.runner, self.root)
        service.record_start()
        self.assertTrue(await service.deliver_once(False))
        self.assertEqual(self.calls, [])
        self.assertTrue(self.store.get(albums.MARKER + str(wait['ask_outbox']))['held'])
        self.store.vault = FakeVault(['Grid'])
        with self.store.db:
            self.store.db.execute('UPDATE outbox SET next_attempt=0 WHERE id=?', (wait['ask_outbox'],))
        await service.deliver_once(False)
        self.assertEqual(self.outbox(wait['ask_outbox'])['retired'], 0)
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')

    async def test_a_value_that_became_secret_is_rechecked_before_delivery(self):
        task = self.job()
        wait = self.poll_wait(task, options=['List', 'Grid', 'Wq'])
        self.store.vault = FakeVault(['Wq'])
        await self.service.deliver_once()
        self.assertEqual(self.methods('sendPoll', 'sendMessage'), [])
        self.assertEqual(self.outbox(wait['ask_outbox'])['retired'], 1)
        ended = self.store.wait_get(wait['id'])
        self.assertEqual((ended['state'], ended['reason']), ('cancelled', polls.REFUSED))
        self.assertEqual(self.store.task_get(task['id'])['status'], 'open')
        self.assertEqual(self.problems('poll-refused'), 1)

    async def test_cancellation_and_replacement_stop_the_poll_with_no_keyboard(self):
        task = self.job()
        wait = await self.delivered_poll(task)
        replacement = self.poll_wait(task, ask='Which layout?')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'cancelled')
        await self.deliver()
        self.assertEqual(self.methods('stopPoll'), [{'chat_id': CHAT, 'message_id': 801, 'reply_markup': {'inline_keyboard': []}}])
        self.assertEqual(self.store.accept(vote(1, ids=[0])), 'stale_poll')
        self.assertEqual(self.store.accept(vote(2, 'P2', ids=[1])), 'poll_vote')
        result = control_api.call(self.store, 'pending.cancel', {'wait': replacement['id'], 'reason': 'Not needed'})
        self.assertTrue(result.ok, result.text)
        await self.deliver()
        self.assertEqual([params['message_id'] for params in self.methods('stopPoll')], [801, 802])

    async def test_a_cancel_while_the_poll_is_in_flight_stops_it_after_delivery(self):
        wait = self.poll_wait()
        self.during = lambda: self.store.wait_cancel(wait['id'], 'Changed my mind')
        await self.deliver()
        self.assertEqual(self.methods('stopPoll'), [{'chat_id': CHAT, 'message_id': 801, 'reply_markup': {'inline_keyboard': []}}])
        self.assertIsNotNone(self.stop(wait))

    async def test_a_typed_reply_to_the_poll_answers_the_wait_and_closes_it(self):
        task = self.job()
        wait = await self.delivered_poll(task)
        self.assertEqual(self.store.accept(owner_update(50, 'List and Map', reply=801)), 'queued')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'fired')
        await self.deliver()
        self.assertEqual(self.methods('stopPoll'), [{'chat_id': CHAT, 'message_id': 801,
                                                     'reply_markup': {'inline_keyboard': [[{'text': 'Answered', 'disabled': {}}]]}}])
        self.assertEqual(self.edits(801), [])
        self.assertEqual(self.done(wait, update_id=51), 'wait_already_answered')

    async def test_stop_poll_retries_transient_errors_and_retires_an_already_closed_poll(self):
        wait = await self.delivered_poll()
        self.store.accept(vote(1, ids=[0]))
        self.done(wait, update_id=2)
        stop = self.stop(wait)
        for error in (TelegramError(502), TelegramError(429, retry_after=47, reason='reply_markup_invalid'),
                      TelegramError('network-or-invalid-response', reason='timeout')):
            self.answers = [error]
            await self.service.deliver_once()
            row = self.outbox(stop)
            self.assertEqual((row['delivered'], row['retired']), (0, 0))
            self.assertGreaterEqual(row['next_attempt'] - row['retry_scheduled'], error.retry_after or 0)
            with self.store.db:
                self.store.db.execute('UPDATE outbox SET next_attempt=0 WHERE id=?', (stop,))
        self.answers = [TelegramError(400, reason='poll_closed')]
        await self.service.deliver_once()
        self.assertEqual(self.outbox(stop)['retired'], 1)
        self.assertEqual(len(self.methods('stopPoll')), 4)

    async def test_stop_denial_retires_once_and_drains_the_outbox(self):
        for code in (400, 403):
            with self.subTest(code=code):
                wait = await self.delivered_poll()
                with self.store.db:
                    self.store.wait_cancel(wait['id'], 'Gone')
                self.calls.clear()
                self.answers = [TelegramError(code, reason='chat_error')]
                await self.deliver()
                self.assertEqual(len(self.methods('stopPoll')), 1)
                self.assertEqual(self.outbox(self.stop(wait))['retired'], 1)
                self.assertFalse(self.store.outbox_has_pending())

    async def test_a_stop_for_a_missing_poll_retires_without_a_new_message(self):
        wait = await self.delivered_poll()
        with self.store.db:
            self.store.wait_cancel(wait['id'], 'Gone')
        stop = self.stop(wait)
        self.answers = [TelegramError(400, reason='message_not_found')]
        await self.deliver()
        self.assertEqual(self.outbox(stop)['retired'], 1)
        self.assertEqual(self.outbox(stop)['edit_message'], 801)
        self.assertEqual(len(self.methods('stopPoll')), 1)

    async def test_a_refused_finished_keyboard_still_closes_the_poll(self):
        wait = await self.delivered_poll()
        self.store.accept(vote(1, ids=[0]))
        self.done(wait, update_id=2)
        self.answers = [TelegramError(400, reason='reply_markup_invalid')]
        await self.deliver()
        self.assertEqual([params['reply_markup'] for params in self.methods('stopPoll')],
                         [{'inline_keyboard': [[{'text': '✓ Done', 'disabled': {}}]]}, {'inline_keyboard': []}])
        self.assertEqual(self.outbox(self.stop(wait))['delivered'], 1)

    async def test_a_moved_wait_closes_the_old_poll_and_asks_again_in_the_new_chat(self):
        other = self.other_topic()
        first, second = self.job('Here'), self.job('There', topic=other)
        wait = await self.delivered_poll(first, key='views')
        self.poll_wait(second, key='views')
        with self.store.db:
            self.store.put('coordinator_home_topic', other)
            self.store.db.execute('UPDATE topics SET enabled=0 WHERE id=?', (TOPIC,))
            self.store.put('topic_lifecycle:' + TOPIC, {'state': 'closing', 'request': 1})
        for phase in ('stopped', 'dropped', 'retired'):
            with patch.object(self.telegram, 'call', side_effect=TelegramError(403)):
                await topics._close(self.service, {'id': 1}, {'topic': TOPIC, '_chat': CHAT}, {'phase': phase})
        self.assertEqual(topics.lifecycle(self.store, TOPIC)['state'], 'disabled')
        moved = self.store.wait_get(wait['id'])
        self.assertEqual(moved['topic'], other)
        self.assertNotIn('poll_id', moved['detail'])
        self.assertIsNotNone(self.store.get(polls.STOP + str(wait['ask_outbox'])))
        prompt = self.outbox(moved['ask_outbox'])
        self.assertEqual((prompt['topic'], prompt['kind'], prompt['delivered']), (other, 'wait-ask', 0))
        self.assertEqual(self.store.accept(vote(1, ids=[0])), 'stale_poll')
        await self.deliver()
        self.assertEqual(self.methods('stopPoll'), [{'chat_id': CHAT, 'message_id': 801, 'reply_markup': {'inline_keyboard': []}}])
        self.assertEqual([params.get('message_thread_id') for params in self.methods('sendPoll')], [4, 9])

    def numbered(self):
        return [params for params in self.methods('sendMessage') if '1. List' in params['text']]

    async def test_a_vault_that_cannot_prove_the_poll_clean_refuses_it(self):
        self.store.vault = FakeVault(broken=True)
        refused = control_api.call(self.store, 'tasks.wait', {'kind': 'owner', 'ask': 'Which?', 'poll': LABELS,
                                                              'topic': TOPIC}, topic=TOPIC)
        self.assertFalse(refused.ok)
        self.assertIn(polls.VAULT, refused.text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM waits').fetchone()[0], 0)
        self.store.vault = None
        self.assertTrue(control_api.call(self.store, 'tasks.wait', {'kind': 'owner', 'ask': 'Which?', 'poll': LABELS,
                                                                    'topic': TOPIC, 'key': 'cli'}, topic=TOPIC).ok)
        self.assertFalse(control_api.call(self.store, 'tasks.wait', {'kind': 'owner', 'ask': 'Keep ghp_' + 'a1B2' * 9 + '?',
                                                                     'poll': LABELS, 'topic': TOPIC}, topic=TOPIC).ok)
        for name, vault in (('unreadable', FakeVault(broken=True)), ('missing', None)):
            with self.subTest(name):
                self.store.vault = FakeVault()
                task = self.job(name)
                wait = self.poll_wait(task)
                self.store.vault = vault
                self.calls.clear()
                await self.deliver()
                self.assertEqual(self.methods('sendPoll'), [])
                self.assertEqual(self.numbered(), [])
                self.assertEqual(self.outbox(wait['ask_outbox'])['retired'], 1)
                ended = self.store.wait_get(wait['id'])
                self.assertEqual((ended['state'], ended['reason']), ('cancelled', polls.VAULT))
                self.assertEqual(self.store.task_get(task['id'])['status'], 'open')

    async def test_refused_or_ambiguous_creates_never_post_the_numbered_text_or_resend(self):
        refusals = {'polls forbidden': TelegramError(400, description='Bad Request: POLLS_FORBIDDEN'),
                    'option rights': TelegramError(400, description='not enough rights to send poll options'),
                    'keyboard rights': TelegramError(400, description='Forbidden: inline keyboard in poll question'),
                    'forbidden option': TelegramError(400, description='POLL_OPTION_FORBIDDEN'),
                    'empty 400': TelegramError(400),
                    'rights': TelegramError(400, description='Bad Request: not enough rights to send polls'),
                    'kicked': TelegramError(403, description='Forbidden: bot was kicked from the supergroup chat')}
        for description in ('Bad Request: POLL_OPTION_TOO_LONG', 'Bad Request: POLL_ANSWERS_INVALID',
                            'Bad Request: poll question length must not exceed 300', 'Bad Request: POLL_QUESTION_INVALID'):
            self.assertEqual(TelegramError(400, description=description).reason, 'poll_invalid')
        for name, error in refusals.items():
            with self.subTest(name):
                task = self.job(name)
                wait = self.poll_wait(task)
                self.calls.clear()
                self.answers = [error]
                await self.deliver()
                with self.store.db:
                    self.store.db.execute('UPDATE outbox SET next_attempt=0')
                await self.deliver()
                self.assertEqual((len(self.methods('sendPoll')), self.numbered()), (1, []))
                self.assertEqual(self.outbox(wait['ask_outbox'])['retired'], 1)
                self.assertIsNone(self.store.get(albums.MARKER + str(wait['ask_outbox'])))
                ended = self.store.wait_get(wait['id'])
                self.assertEqual(ended['state'], 'cancelled')
                self.assertTrue(ended['reason'].startswith('Telegram refused the poll'))
                self.assertNotIn('poll_plain', ended['detail'])

    async def test_an_aborted_refusal_keeps_the_attempt_marker_and_prevents_resending(self):
        wait = self.poll_wait()
        self.answers = [TelegramError(400, reason='chat_error')]
        self.store.db.execute("""CREATE TEMP TRIGGER fail_cancel BEFORE UPDATE OF state ON waits
            WHEN NEW.state='cancelled' BEGIN SELECT RAISE(ABORT,'cancel failed'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'cancel failed'):
            await self.service.deliver_once()
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        self.assertFalse(self.outbox(wait['ask_outbox'])['retired'])
        self.assertTrue(self.store.get(albums.MARKER + str(wait['ask_outbox'])))
        await self.service.deliver_once()
        self.assertEqual(len(self.methods('sendPoll')), 1)

    async def test_a_null_result_or_a_timeout_holds_without_a_second_prompt(self):
        for name, answer in (('null result', None), ('408', TelegramError(408)),
                             ('surrogate poll id', sent_poll(poll_id='\ud800'))):
            with self.subTest(name):
                wait = self.poll_wait(key=name)
                self.calls.clear()
                self.answers = [answer]
                await self.deliver()
                with self.store.db:
                    self.store.db.execute('UPDATE outbox SET next_attempt=0 WHERE id=?', (wait['ask_outbox'],))
                await self.deliver()
                row = self.outbox(wait['ask_outbox'])
                self.assertEqual((len(self.methods('sendPoll')), self.numbered()), (1, []))
                self.assertEqual((row['delivered'], row['retired']), (0, 0))
                self.assertTrue(self.store.get(albums.MARKER + str(wait['ask_outbox']))['held'])
                self.assertIsNone(self.store.db.execute("SELECT 1 FROM settings WHERE key GLOB 'poll:*'").fetchone())
                with self.store.db:
                    self.store.wait_cancel(wait['id'], 'Next case')
                    self.store.db.execute('DELETE FROM settings WHERE key=?', (albums.MARKER + str(wait['ask_outbox']),))
                await self.deliver()

    async def test_an_empty_persistent_set_retracts_without_persistent_ids(self):
        self.answers = [sent_poll(persistent=False)]
        wait = await self.delivered_poll()
        self.assertIsNone(self.binding()['options'])
        self.assertEqual(self.store.accept(vote(1, ids=[0])), 'poll_vote')
        self.assertEqual(self.store.accept(vote(2, persistent=[])), 'poll_vote')
        self.assertEqual(self.binding()['selected'], [])
        self.assertEqual(self.store.accept(vote(3, ids=[1])), 'poll_vote')
        self.assertEqual(self.store.accept(vote(4, ids=[0], persistent=[])), 'poll_vote')
        self.assertEqual(self.done(wait, update_id=5), 'poll_empty')
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')

    async def test_a_voter_without_a_false_bot_flag_never_counts(self):
        wait = await self.delivered_poll()
        for number, user in enumerate(({'id': 7}, {'id': 7, 'is_bot': None}, {'id': 7, 'is_bot': []},
                                       {'id': 7, 'is_bot': 0}), 1):
            with self.subTest(user=user):
                self.assertEqual(self.store.accept(vote(number, ids=[0], user=user)), 'unauthorized')
        self.assertNotIn('selected', self.binding())
        self.assertEqual(self.done(wait, update_id=9), 'poll_empty')

    async def test_an_owner_message_beside_a_malformed_poll_field_is_kept(self):
        for number, extra in enumerate(({'poll_answer': []}, {'poll': {}}, {'poll_answer': {'poll_id': 'P1'}})):
            update = owner_update(60 + number, 'Keep note %d' % number)
            update.update(extra)
            self.assertEqual(self.store.accept(update), 'queued')
        kept = self.store.db.execute("SELECT COUNT(*) FROM messages WHERE text LIKE 'Keep note %'").fetchone()[0]
        self.assertEqual((kept, self.store.get('offset')), (3, 63))

    async def test_binding_uses_the_latest_valid_early_vote(self):
        wait = self.poll_wait()

        def early():
            self.assertEqual(self.store.accept(vote(1, ids=[0])), 'poll_buffered')
            self.assertEqual(self.store.accept(vote(2, persistent=['o2'])), 'poll_buffered')
            for update in (vote(3), vote(4, ids=[-1]), vote(5, ids=[1, 1]), vote(6, persistent=['o1', 'o1']),
                           vote(7, ids=[True]), vote(8, ids=['0']), vote(9, persistent=[1])):
                self.assertEqual(self.store.accept(update), 'invalid')
            self.store.accept(vote(10, ids=[3]))
            self.store.accept(vote(11, persistent=['unknown']))

        self.during = early
        await self.deliver()
        self.assertEqual(self.binding()['selected'], [2])
        self.assertEqual(self.done(wait, update_id=12), 'wait_choice_received')
        self.assertEqual(self.store.wait_get(wait['id'])['outcome'], 'choice:["Map"]')

    async def test_an_expired_early_vote_is_dropped_at_binding(self):
        wait = self.poll_wait()

        def early():
            self.assertEqual(self.store.accept(vote(1, ids=[2])), 'poll_buffered')
            with self.store.db:
                self.store.put(polls.EARLY + 'P1', dict(self.store.get(polls.EARLY + 'P1'),
                                                        at=time.time() - polls.EARLY_SECONDS - 1))
        self.during = early
        await self.deliver()
        self.assertNotIn('selected', self.binding())
        self.assertIsNone(self.store.get(polls.EARLY + 'P1'))
        self.assertEqual(self.done(wait, update_id=2), 'poll_empty')

    async def test_an_early_retraction_survives_an_unknown_option(self):
        self.answers = [sent_poll(persistent=False)]
        wait = self.poll_wait()

        def early():
            self.store.accept(vote(1, ids=[1]))
            self.store.accept(vote(2, ids=[0], persistent=[]))
            self.store.accept(vote(3, ids=[3]))

        self.during = early
        await self.deliver()
        self.assertEqual(self.binding()['selected'], [])
        self.assertEqual(self.done(wait, update_id=4), 'poll_empty')

    async def test_a_held_poll_whose_wait_ended_can_still_be_resolved_and_stopped(self):
        wait = self.poll_wait(self.job())
        self.answers = [TelegramError('network-or-invalid-response', reason='timeout')]
        await self.service.deliver_once()
        with self.store.db:
            self.store.wait_cancel(wait['id'], 'Changed my mind')
        self.assertEqual(self.outbox(wait['ask_outbox'])['retired'], 1)
        retry = control_api.call(self.store, 'outbox.resolve', {'outbox': wait['ask_outbox'], 'retry': True})
        self.assertFalse(retry.ok)
        resolved = control_api.call(self.store, 'outbox.resolve', {'outbox': wait['ask_outbox'], 'ids': '[801]'})
        self.assertTrue(resolved.ok, resolved.text)
        await self.deliver()
        self.assertEqual(self.methods('stopPoll'), [{'chat_id': CHAT, 'message_id': 801, 'reply_markup': {'inline_keyboard': []}}])
        self.assertEqual(len(self.methods('sendPoll')), 1)

    async def test_the_poller_asks_for_poll_updates(self):
        with patch.object(self.api, '_call', return_value=[]) as call:
            await self.api.updates(0)
        self.assertEqual(call.call_args.args[1]['allowed_updates'][-2:], ['poll', 'poll_answer'])


if __name__ == '__main__':
    unittest.main()
