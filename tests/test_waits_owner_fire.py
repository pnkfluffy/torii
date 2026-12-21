import json
import unittest

from coordinator import control_api, mcp
from coordinator.waits import owner_header
from tests import test_waits
from tests.test_service import TOPIC, ServiceTestsSupport, owner_update
from tests.test_waits import BUTTONS, owner_answer
from tests.support import owner_request


class OwnerWaitFireTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.origin = self.store.message_save(TOPIC, 'owner', 'Build the job', telegram_message=405)

    call = test_waits.WaitTests.call
    job = test_waits.WaitTests.job
    wait = test_waits.WaitTests.wait
    outbox = test_waits.WaitTests.outbox
    deliver_ask = test_waits.WaitTests.deliver_ask
    callback = test_waits.WaitTests.callback
    other_topic = test_waits.WaitTests.other_topic

    def fire(self, wait, message, source_worker=None, **params):
        return control_api.call(self.store, 'pending.fire', dict(params, wait=wait['id'], message=message['id']),
                                topic=TOPIC, source_worker=source_worker)

    def worker(self, task):
        spawned = self.call('workers.spawn', task=task['id'], provider='codex', prompt='Build',
                            kind='general', message=owner_request(self.store, task['id']))
        with self.store.db:
            self.store.db.execute("UPDATE workers SET status='running' WHERE id=?", (spawned.data['worker'],))
        return spawned.data['worker']

    def tap_callback(self):
        """A real callback message from an earlier tap on another owner wait in this chat."""
        other = self.wait(topic=TOPIC, ask='Earlier question', buttons=BUTTONS)
        self.store.delivered(other['ask_outbox'], 6000 + other['id'])
        self.store.accept(self.callback(other, 6000 + other['id'], update_id=6000 + other['id']))
        return dict(self.store.db.execute('SELECT * FROM messages WHERE id=?',
                                          (int(self.store.wait_get(other['id'])['fired_by']),)).fetchone())

    async def test_worker_cannot_fire_an_owner_wait_or_a_time_wait(self):
        task = self.job()
        owner_wait = self.wait(task, buttons=BUTTONS)
        time_wait = self.wait(task, kind='time', ask='Later', at='2999-01-01T00:00:00Z')
        callback = self.tap_callback()
        attempts = [(owner_wait, owner_answer(self.store, owner_wait, 'A'), {'choice': 'A'}),
                    (owner_wait, callback, {'choice': 'A'}),
                    (time_wait, callback, {})]
        worker = self.worker(self.job('Other job'))
        for wait, message, params in attempts:
            with self.subTest(kind=wait['kind'], message=message['kind']):
                result = self.fire(wait, message, source_worker=worker, **params)
                self.assertFalse(result.ok, result.text)
                self.assertIn('Workers cannot fire waits', result.text)
                self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')

    async def test_owner_wait_takes_a_plain_owner_message_sent_after_its_ask_and_only_a_button_choice(self):
        taps = [self.tap_callback(), self.tap_callback()]
        task = self.job()
        early = self.store.message_save(TOPIC, 'owner', 'Sent before the ask', telegram_message=600)
        wait = self.wait(task, buttons=BUTTONS)
        undelivered = self.wait(self.job('Other job'), ask='Not sent yet', buttons=BUTTONS)
        self.store.delivered(wait['ask_outbox'], 700)
        answer = self.store.message_save(TOPIC, 'owner', 'B please', telegram_message=800)
        elsewhere = self.store.message_save(self.other_topic(), 'owner', 'B from another chat', telegram_message=900)
        attempts = [(wait, answer, {'choice': 'Approve'}), (wait, early, {'choice': 'B'}), (wait, elsewhere, {'choice': 'B'}),
                    (wait, taps[0], {'choice': 'B'}), (wait, taps[1], {}), (undelivered, answer, {})]
        for target, message, params in attempts:
            for source in ('cli', 'mcp'):
                with self.subTest(message=message['text'], source=source, **params):
                    result = control_api.call(self.store, 'pending.fire',
                                              dict(params, wait=target['id'], message=message['id']), topic=TOPIC, source=source)
                    self.assertFalse(result.ok, result.text)
                    self.assertEqual(self.store.wait_get(target['id'])['state'], 'armed')
        fired = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'pending_fire', 'arguments': {'wait': wait['id'], 'message': answer['id'], 'choice': 'B'}}}, topic=TOPIC)
        self.assertFalse(fired.get('isError'), fired)
        self.assertEqual((self.store.wait_get(wait['id'])['outcome'], self.store.wait_get(wait['id'])['fired_by']),
                         ('choice:B', str(answer['id'])))

    async def test_owner_tap_and_reply_still_fire_owner_waits(self):
        task = self.job()
        tapped = self.wait(task, buttons=BUTTONS)
        ask = await self.deliver_ask(tapped)
        self.assertEqual(self.store.accept(self.callback(tapped, ask['telegram_message'], index=1)), 'wait_choice_received')
        self.assertEqual(self.store.wait_get(tapped['id'])['outcome'], 'choice:B')
        replied = self.wait(task, buttons=BUTTONS)
        ask = await self.deliver_ask(replied)
        self.assertEqual(self.store.accept(owner_update(950, 'Use A', reply=ask['telegram_message'])), 'queued')
        self.assertEqual(self.store.wait_get(replied['id'])['outcome'], 'answered')

    async def test_owner_header_names_the_three_newest_waits_and_counts_the_rest(self):
        for number in range(3):
            self.wait(self.job('Job %d' % number), ask='Question %d' % number)
        self.assertEqual(owner_header(self.store, TOPIC), 'Job 0: Question 0; Job 1: Question 1; Job 2: Question 2')
        self.wait(self.job('Job 3'), ask='Question 3')
        self.assertEqual(owner_header(self.store, TOPIC),
                         'Job 1: Question 1; Job 2: Question 2; Job 3: Question 3 (+1 more; call pending.list)')
        for number in range(4, 53):
            self.wait(self.job('Job %d ' % number + 't' * 300), ask='Question %d ' % number + 'a' * 3900)
        header = owner_header(self.store, TOPIC)
        self.assertIn('Job 52 ', header)
        self.assertTrue(header.endswith(' (+50 more; call pending.list)'), header[-60:])
        self.assertLessEqual(len(header), 800)

    async def test_buttonless_owner_wait_posts_nothing_and_fires_on_a_later_owner_message(self):
        task = self.job()
        early = self.store.message_save(TOPIC, 'owner', 'Sent before the wait', telegram_message=600)
        wait = self.wait(task)
        self.assertIsNone(wait['ask_outbox'])
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='wait-ask'").fetchone()[0], 0)
        self.assertEqual(self.store.task_get(task['id'])['status'], 'waiting')
        self.assertEqual(self.call('pending.list', owner=True).text, 'Waiting on you\nTorii · Build: Pick A or B')
        self.assertEqual(owner_header(self.store, TOPIC), 'Build: Pick A or B')
        card = self.store.db.execute("SELECT text FROM outbox WHERE kind='owner-waiting' ORDER BY id DESC").fetchone()
        self.assertEqual(card['text'], 'Waiting on you\nTorii · Build: Pick A or B')
        refused = self.fire(wait, early)
        self.assertFalse(refused.ok, refused.text)
        self.assertIn('sent after its ask', refused.text)
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        answer = self.store.message_save(TOPIC, 'owner', 'Use A', telegram_message=800)
        self.assertTrue(self.fire(wait, answer).ok)
        self.assertEqual((self.store.wait_get(wait['id'])['state'], self.store.task_get(task['id'])['status']),
                         ('fired', 'open'))
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='wait-ask'").fetchone()[0], 0)

    async def test_buttonless_owner_waits_in_one_chat_get_distinct_keys(self):
        first = self.wait(self.job(), ask='First question')
        second = self.wait(self.job('Second'), ask='Second question')
        chat = self.wait(topic=TOPIC, ask='Chat question')
        keys = [self.store.wait_get(item['id'])['key'] for item in (first, second, chat)]
        self.assertEqual(len(set(keys)), 3)
        self.assertEqual([item['id'] for item in self.store.waits_list(TOPIC, owner=True)],
                         [first['id'], second['id'], chat['id']])

    async def test_button_wait_posts_its_keyboard_and_cancel_clears_it(self):
        wait = self.wait(self.job(), buttons=BUTTONS)
        ask = await self.deliver_ask(wait)
        self.assertEqual((ask['kind'], ask['text']), ('wait-ask', 'Pick A or B'))
        self.assertEqual([button['text'] for row in json.loads(ask['reply_markup'])['inline_keyboard'] for button in row],
                         ['A', 'B'])
        self.call('pending.cancel', wait=wait['id'], reason='Not needed')
        cleared = self.store.db.execute("SELECT * FROM outbox WHERE kind='wait-ask' AND edit_message=?",
                                        (ask['telegram_message'],)).fetchone()
        self.assertEqual((cleared['text'], cleared['reply_markup']), ('Pick A or B', None))

    async def test_coordinator_fires_a_time_wait_from_its_callback_but_not_with_a_choice(self):
        task = self.job()
        wait = self.wait(task, kind='time', ask='Check later', at='2999-01-01T00:00:00Z')
        callback = self.tap_callback()
        arguments = {'wait': wait['id'], 'message': callback['id']}
        forged = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'pending_fire', 'arguments': dict(arguments, choice='Approve')}}, topic=TOPIC)
        self.assertTrue(forged['isError'], forged)
        self.assertEqual(self.store.wait_get(wait['id'])['state'], 'armed')
        fired = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
            'name': 'pending_fire', 'arguments': arguments}}, topic=TOPIC)
        self.assertFalse(fired.get('isError'), fired)
        self.assertEqual((self.store.wait_get(wait['id'])['state'], self.store.wait_get(wait['id'])['outcome']),
                         ('fired', 'due'))

    async def test_pending_fire_on_owner_wait_posts_lost_timer_notice_with_no_outbox(self):
        with self.store.db:
            self.store.put('coordinator_home_topic', None)
            self.store.put('event_notes', True)
        task = self.job()
        owner_wait = self.wait(task, ask='Confirm order')
        timer = self.wait(task, kind='time', ask='Check Gmail for vendor reply', at='2999-01-03T00:05:00Z')
        answer = owner_answer(self.store, owner_wait, 'Confirmed', telegram_message=951)
        result = self.fire(owner_wait, answer)
        self.assertTrue(result.ok, result.text)
        self.assertEqual(self.store.wait_get(owner_wait['id'])['state'], 'fired')
        self.assertEqual(self.store.wait_get(timer['id'])['state'], 'cancelled')
        events = [dict(row) for row in self.store.db.execute("SELECT * FROM messages WHERE kind='event' ORDER BY id")]
        self.assertEqual(len(events), 1)
        event = events[0]
        self.assertEqual((event['topic'], event['kind'], event['from_name']), (TOPIC, 'event', 'Torii'))
        self.assertIn('Job %d reopened.' % task['number'], event['text'])
        self.assertIn('wait %d, 2999-01-03T00:05:00+00:00: "Check Gmail for vendor reply"' % timer['id'], event['text'])
        self.assertIn('Re-arm it on its own job if it is still needed.', event['text'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)


if __name__ == '__main__':
    unittest.main()
