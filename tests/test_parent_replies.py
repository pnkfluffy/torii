"""Offline parent reply forwarding across native providers and restarts."""

import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import control_api, control_ui, mcp, parent_replies, parent_state, reactions, service as service_module
from coordinator.formatting import markdown_to_html
from coordinator.providers import ProviderRunner
from coordinator.reactions import deliver_reaction, parent_tools
from coordinator.service import Service
from coordinator.session import CoordinatorSession
from coordinator.store import Store
from coordinator.telegram import Telegram, TelegramError
from tests import test_antigravity_parent, test_codex_parent, test_opencode_parent, test_parent_turns
from tests.support import telegram_text, until
from tests.test_service import FakeTelegram


PROVIDERS = ('opencode', 'claude', 'codex')


class AntigravityReplyTests(test_antigravity_parent.ParentCase):
    async def test_nul_only_reply_retries_once_then_reports_an_empty_answer(self):
        self.assertTrue(self.pick(model='model-b-low').ok)
        self.scenario(upstream_error='\n\x00\n')
        session = await self.start()
        owner = self.row()
        await self.send(session, owner)
        self.assertEqual([row['id'] for row in self.store.messages_pending()], [owner['id']])
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM outbox WHERE topic='chat'").fetchone())
        await self.send(session, owner)
        self.assertEqual(self.store.messages_pending(), [])
        replies = self.store.db.execute("SELECT text FROM outbox WHERE topic='chat'")
        self.assertEqual([row[0] for row in replies],
                         ['Antigravity returned an empty answer. Resend your message or rephrase it.'])
        failure = self.store.db.execute("SELECT detail FROM problems WHERE code='parent-turn-failed'").fetchone()
        self.assertEqual(failure[0], 'provider=antigravity code=empty_reply')


class ParentCase:
    def __init__(self, fixture, provider, topic, release, response):
        self.fixture, self.provider, self.topic = fixture, provider, topic
        self.release, self.response = release, response
        self.session = None
        self.telegram = FakeTelegram()
        self.service = None

    @property
    def store(self):
        return self.fixture.store

    async def start(self):
        if self.provider == 'claude':
            self.session = await CoordinatorSession.start(self.store, self.fixture.runner,
                self.fixture.root, 'test', 'policy', topic=self.topic, receipt_timeout=2)
            self.fixture.session = self.session
        else:
            self.session = await self.fixture.start()
        self.service = Service(self.store, self.telegram, self.fixture.runner, self.fixture.root)
        self.service.sessions[self.topic] = self.session

    def row(self, text='Owner asks', kind='owner'):
        number = self.store.db.execute('SELECT COALESCE(MAX(id),0)+1 FROM messages').fetchone()[0]
        if kind == 'worker_result':
            text = json.dumps({'worker': 1, 'text': text})
        return self.store.message_save(self.topic, kind, text,
                                       telegram_message=100 + number if kind == 'owner' else None)

    def coordinator_send(self, text, reply_to=None, store=None):
        arguments = {'topic': self.topic, 'text': text}
        if reply_to is not None:
            arguments['reply_to'] = reply_to
        result = mcp.dispatch(store or self.store, {'method': 'tools/call', 'params': {
            'name': 'telegram_send', 'arguments': arguments}}, topic=self.topic)
        if result['isError']:
            raise AssertionError(result)

    def output(self):
        return [dict(row) for row in self.store.db.execute(
            "SELECT * FROM outbox WHERE kind!='local-note' ORDER BY id")]

    def problems(self):
        return [dict(row) for row in self.store.db.execute(
            'SELECT area,code,detail,topic,task,worker,message FROM problems ORDER BY id')]

    async def send(self, row):
        prompt = await self.service._prepare_message(row, self.session)
        receipt = await self.service._send_message(row, prompt, self.session)
        if receipt != 'received':
            raise AssertionError(receipt)

    async def finish(self, text='Final answer', error=False, info=None):
        self.response.write_text(json.dumps({'text': text, 'chunks': [text] if text else [], 'info': info,
                                             'error': error, 'stop_reason': 'cancelled' if error else 'end_turn'}))
        self.release.touch()
        await until(lambda: self.session.closed or self.session.idle())

    async def next_turn(self):
        self.release.unlink(missing_ok=True)

    async def restart(self, sequence=None):
        identity = (self.session.session_id, self.session.host_id)
        key = self.session.key
        await self.session.detach()
        if sequence is not None:
            with self.store.db:
                self.store.put(key + '_host_seq', sequence)
        directory = self.store.directory
        self.store.close()
        self.fixture.store = Store(directory)
        self.fixture.addCleanup(self.store.close)
        self.fixture.runner = ProviderRunner(directory, getattr(self.fixture.runner, 'binaries', {}))
        await self.start()
        if (self.session.session_id, self.session.host_id) != identity:
            raise AssertionError('Restart changed the native session or host')


class ParentReplyTests(unittest.IsolatedAsyncioTestCase):
    @asynccontextmanager
    async def case(self, provider, tools=False, codex_hold_started=False, claude_steer=False):
        classes = {'opencode': test_opencode_parent.OpenCodeParentTests,
                   'claude': test_parent_turns.ParentTurnTests,
                   'codex': test_codex_parent.CodexParentTests}
        fixture = classes[provider]()
        if provider == 'opencode':
            fixture.setUp()
            topic = 'chat'
        else:
            await fixture.asyncSetUp()
            topic = 'home'
        try:
            with fixture.store.db:
                fixture.store.put('owner', 1)
                fixture.store.put('group', 1)
                fixture.store.put('mode', 'group')
                fixture.store.put('coordinator_home_topic', 'home')
                if provider == 'claude':
                    fixture.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) "
                                             "VALUES ('home',1,1,'Home',?,1)", (str(fixture.root),))
            release = fixture.root / 'forward-release'
            response = fixture.root / 'forward-response.json'
            response.write_text(json.dumps({'text': 'Final answer', 'chunks': ['Final answer']}))
            if provider == 'opencode':
                tool_calls = [{'sessionUpdate': 'agent_thought_chunk',
                               'content': {'type': 'text', 'text': 'PRIVATE THINKING'}},
                              {'sessionUpdate': 'tool_call', 'toolCallId': 'list', 'title': 'torii_tasks_list',
                               'rawInput': {'value': 'PRIVATE ARGUMENTS'}, 'status': 'pending'},
                              {'sessionUpdate': 'tool_call_update', 'toolCallId': 'list', 'status': 'completed',
                               'content': [{'type': 'content', 'content': {'type': 'text', 'text': 'PRIVATE OUTPUT'}}]}]
                fixture.scenario(release=str(release), response_file=str(response), tool_calls=tool_calls if tools else [])
            elif provider == 'claude':
                binary = fixture.root / 'claude'
                old = "    emit({'type':'result','subtype':'success','result':'done:'+text})"
                new = "\n".join([
                    "    while not (root/'forward-release').exists():",
                    "        time.sleep(.01)",
                    "    answer=json.loads((root/'forward-response.json').read_text())",
                    "    for tool in answer.get('tools',[]):",
                    "        hold=tool.pop('hold',False)",
                    "        emit({'type':'assistant','parent_tool_use_id':tool.pop('parent',None),'message':{'role':'assistant','content':[dict(tool,type='tool_use')]}})",
                    "        while hold and not (root/'result-release').exists():",
                    "            time.sleep(.01)",
                    "    emit({'type':'assistant','message':{'role':'assistant','content':[{'type':'thinking','thinking':'PRIVATE THINKING'},{'type':'text','text':answer['text']}]}})",
                    "    emit({'type':'result','subtype':'error' if answer.get('error') else 'success','is_error':answer.get('error',False),'result':answer['text']})"])
                binary.write_text(test_parent_turns.FAKE.replace(old, new).replace(
                    "if text=='bg-work':", "if 'bg-work' in text:"))
                if claude_steer:
                    binary.write_text(binary.read_text().replace(new, "    if 'Background hold' in text:\n        continue\n" + new))
            else:
                source = test_codex_parent.APP_SERVER.replace('    global turn\n', "\n".join([
                    '    global turn',
                    "    while not (root/'forward-release').exists():",
                    "        time.sleep(.01)",
                    "    answer=json.loads((root/'forward-response.json').read_text())", '']))
                source = source.replace("'text':'done'", "'text':answer['text']", 1)
                source = source.replace("if text.endswith('hold') and not", "if (text.endswith('hold') or 'Background hold' in text) and not", 1)
                source = source.replace("'status':'completed'", "**({'status':'failed','error':{'codexErrorInfo':answer.get('info')}} "
                                        "if answer.get('error') else {'status':'completed'})", 1)
                if codex_hold_started:
                    marker = "\n            emit({'method':'turn/started','params':{'threadId':thread,'turn':{'id':turn}}})"
                    self.assertEqual(source.count(marker), 1)
                    source = source.replace(marker, "\n".join([
                        "",
                        "            while not (root/'started-go').exists():",
                        "                time.sleep(.01)", marker.lstrip('\n')]))
                fixture.binary.write_text(source)
            case = ParentCase(fixture, provider, topic, release, response)
            await case.start()
            yield case
        finally:
            await fixture.asyncTearDown()
            while fixture._cleanups:
                callback, args, kwargs = fixture._cleanups.pop()
                callback(*args, **kwargs)

    async def assert_forward(self, case, row=None, text='Final answer'):
        self.assertEqual([(item['topic'], item['text'], item['reply_to'], item['kind']) for item in case.output()],
                         [(case.topic, text, row['telegram_message'] if row else None, 'parent-reply')])
        self.assertEqual(case.store.messages_pending(), [])

    async def test_success_clears_matching_pause_notice_for_every_provider(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    session = case.session
                    pause_key = (session.key + '_selection' if case.store.get(session.key + '_selection')
                                 else 'coordinator_account')
                    case.store.put(pause_key + '_notice', {
                        'key': [provider, session.account_alias, None, 'unavailable'],
                        'text': 'Saved pause notice', 'topics': [case.topic]})
                    owner = case.row()
                    await case.send(owner)
                    await case.finish()
                    self.assertIsNone(case.store.get(pause_key + '_notice'))

    async def test_a_paused_chat_tries_its_account_again_only_for_an_owner_message_no_turn_carried(self):
        from coordinator.session import AccountsUnavailable
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    service, alias = case.service, case.session.account_alias
                    refusal = AccountsUnavailable(time.time() + 3600, provider=provider, alias=alias)
                    service.pause_parent(case.topic, refusal)
                    await case.send(case.row())
                    service.pause_parent(case.topic, refusal)
                    service.sessions.pop(case.topic)
                    tries = AsyncMock(side_effect=refusal)
                    service.session_factory = tries
                    with patch('coordinator.parent.retry_paused', AsyncMock()), \
                            patch.object(service, 'parent_available', return_value=False):
                        await service.start_session(case.topic)
                        self.assertEqual(tries.await_count, 0)
                        case.row('Owner asks again')
                        await service.start_session(case.topic)
                        self.assertEqual(tries.await_count, 1)

    async def test_a_paused_chat_counts_the_owner_message_a_lost_turn_notice_carried(self):
        from coordinator.session import AccountsUnavailable
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    service, store, key = case.service, case.store, case.session.key
                    refusal = AccountsUnavailable(time.time() + 3600, provider=provider,
                                                  alias=case.session.account_alias)
                    service.pause_parent(case.topic, refusal)
                    owner = case.row('Owner asks')
                    with store.db:
                        store.db.execute("UPDATE messages SET delivered='uncertain' WHERE id=?", (owner['id'],))
                    parent_state.settle(store, key, {owner['id']}, lambda rows: set())
                    notice = store.db.execute("SELECT * FROM messages WHERE kind='callback' ORDER BY id DESC").fetchone()
                    await case.send(dict(notice))
                    service.pause_parent(case.topic, refusal)
                    service.sessions.pop(case.topic)
                    tries = AsyncMock(side_effect=refusal)
                    service.session_factory = tries
                    with patch('coordinator.parent.retry_paused', AsyncMock()), \
                            patch.object(service, 'parent_available', return_value=False):
                        await service.start_session(case.topic)
                    self.assertEqual(tries.await_count, 0)

    async def test_plain_owner_answer_forwards_for_every_provider(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider, tools=True) as case:
                    owner = case.row()
                    await case.send(owner)
                    await case.finish()
                    await self.assert_forward(case, owner)

    async def test_reaction_only_turn_stays_private_and_next_owner_answer_forwards(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    target = case.row('Audit summary')
                    await case.send(target)
                    await case.finish('Summary')
                    await case.next_turn()
                    self.assertEqual(reactions.accept_reaction(case.store, {
                        'user': {'id': 1}, 'chat': {'id': 1}, 'message_id': target['telegram_message'],
                        'old_reaction': [], 'new_reaction': [{'type': 'emoji', 'emoji': '👍'}]}), 'queued')
                    reaction = case.store.messages_pending()[0]
                    self.assertEqual(reaction['reacted_to'], target['telegram_message'])
                    await case.send(reaction)
                    await case.finish('The 👍 was on my audit summary, and it needs no reply.')
                    self.assertEqual(case.store.messages_pending(), [])
                    self.assertEqual([row['text'] for row in case.output()], ['Summary'])
                    self.assertEqual(case.problems(), [])
                    await case.next_turn()
                    owner = case.row('Reacted 👍')
                    await case.send(owner)
                    await case.finish()
                    self.assertEqual([row['text'] for row in case.output()], ['Summary', 'Final answer'])

    async def test_mixed_reaction_and_owner_turn_forwards_for_every_provider(self):
        for provider in PROVIDERS:
            for reaction_first in (True, False):
                with self.subTest(provider=provider, reaction_first=reaction_first):
                    async with self.case(provider) as case:
                        owner = case.row()
                        reaction = case.store.message_save(case.topic, 'owner', 'Reacted 👍',
                                                           reacted_to=owner['telegram_message'])
                        rows = [reaction, owner] if reaction_first else [owner, reaction]
                        await case.service._deliver_batch(rows, case.session, case.topic)
                        await case.finish()
                        self.assertEqual([(row['text'], row['reply_to']) for row in case.output()],
                                         [('Final answer', owner['telegram_message'])])
                        self.assertEqual(case.problems(), [])
                        self.assertEqual(case.store.messages_pending(), [])

    async def test_opencode_worker_result_and_event_answers_forward(self):
        for kind in ('worker_result', 'event'):
            with self.subTest(kind=kind):
                async with self.case('opencode') as case:
                    await case.send(case.row('Background result', kind))
                    await case.finish()
                    self.assertEqual([(row['text'], row['reply_to']) for row in case.output()], [('Final answer', None)])

    async def test_internal_event_and_worker_notes_stay_private_for_claude_and_codex(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    for kind in ('worker_result', 'event'):
                        await case.send(case.row('Internal result', kind))
                        await case.finish('Private note')
                        self.assertEqual(case.output(), [])
                        await case.next_turn()
                    owner = case.row()
                    await case.send(owner)
                    await case.finish()
                    await self.assert_forward(case, owner)

    async def test_midturn_owner_reply_survives_unrelated_waiting_card(self):
        for kind, card in (('event', 'owner-waiting'), ('worker_result', 'owner-waiting'),
                           ('worker_result', 'status'), ('event', 'wait-ask')):
            with self.subTest(kind=kind, card=card):
                async with self.case('codex') as case:
                    with case.store.db:
                        case.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) "
                                              "VALUES ('other',1,9,'Other',?,1)", (str(case.fixture.root),))
                    await case.send(case.row('Background hold', kind))
                    await until(lambda: case.store.db.execute(
                        'SELECT COUNT(*) FROM parent_reply_turns WHERE checked=0').fetchone()[0] == 1)
                    if card == 'status':
                        control_ui.emit(case.store, case.topic, 'Status card', [])
                    else:
                        case.store.task_wait(case.topic if card == 'wait-ask' else 'other',
                                             'owner', 'Approve another job')
                    owner = case.row('Question during the running turn')
                    await case.send(owner)
                    await until(lambda: case.store.db.execute(
                        'SELECT turn_started FROM messages WHERE id=?', (owner['id'],)).fetchone()[0] is not None)
                    await case.finish('Owner answer')
                    replies = [row for row in case.output() if row['kind'] == 'parent-reply']
                    self.assertEqual([(row['topic'], row['text'], row['reply_to']) for row in replies],
                                     [(case.topic, 'Owner answer', owner['telegram_message'])])
                    self.assertEqual(case.problems(), [])

    async def test_turn_that_answered_with_a_tool_and_empty_text_stays_quiet(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    owner = case.row()
                    await case.send(owner)
                    await until(lambda: case.store.db.execute(
                        'SELECT turn_started FROM messages WHERE id=?', (owner['id'],)).fetchone()[0] is not None)
                    case.coordinator_send('Sent with tool', reply_to=owner['id'])
                    await case.finish('')
                    self.assertEqual([row['text'] for row in case.output()], ['Sent with tool'])
                    self.assertEqual(case.store.messages_pending(), [])
                    self.assertEqual(self.failures(case), [])

    async def test_opencode_native_tool_with_empty_reply_stays_quiet(self):
        async with self.case('opencode') as case:
            case.fixture.scenario(release=str(case.release), response_file=str(case.response), tool_calls=[
                {'sessionUpdate': 'tool_call', 'toolCallId': 'b', 'title': 'bash', 'status': 'pending',
                 'rawInput': {'command': 'git push'}},
                {'sessionUpdate': 'tool_call_update', 'toolCallId': 'b', 'status': 'completed'}])
            await case.send(case.row('Push the branch'))
            await case.finish('')
            self.assertEqual(case.store.messages_pending(), [])
            self.assertEqual(len(case.fixture.calls('session/prompt')), 1)
            self.assertEqual(case.output(), [])
            self.assertEqual(self.failures(case), [])

    async def test_retryable_failure_after_telegram_send_stays_quiet(self):
        async with self.case('opencode') as case:
            owner = case.row()
            await case.send(owner)
            turn = case.store.db.execute('SELECT turn FROM parent_reply_turns WHERE checked=0').fetchone()[0]
            case.coordinator_send('Sent with tool', reply_to=owner['id'])
            parent_replies.failed(case.session, turn, {owner['id']}, 'provider_error', retryable=True)
            await case.finish('')
            self.assertEqual(case.store.messages_pending(), [])
            self.assertEqual([row['text'] for row in case.output()], ['Sent with tool'])

    async def test_turn_that_sent_does_not_forward_and_next_silent_turn_does(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    owner = case.row()
                    await case.send(owner)
                    await until(lambda: case.store.db.execute(
                        'SELECT turn_started FROM messages WHERE id=?', (owner['id'],)).fetchone()[0] is not None)
                    case.coordinator_send('Sent with tool', reply_to=owner['id'])
                    await case.finish('Do not duplicate this')
                    self.assertEqual([(row['text'], row['reply_to']) for row in case.output()],
                                     [('Sent with tool', owner['telegram_message'])])
                    await case.next_turn()
                    next_owner = case.row('Next question')
                    await case.send(next_owner)
                    await case.finish()
                    self.assertEqual([row['text'] for row in case.output()], ['Sent with tool', 'Final answer'])

    async def test_report_from_another_sender_during_owner_turn_does_not_suppress_reply(self):
        for provider in PROVIDERS:
            for sender in ('cli', 'other chat'):
                with self.subTest(provider=provider, sender=sender):
                    async with self.case(provider) as case:
                        with case.store.db:
                            case.store.db.execute("INSERT OR IGNORE INTO topics(id,chat,thread,name,cwd,enabled) "
                                                  "VALUES ('other',1,9,'Other',?,1)", (str(case.fixture.root),))
                        owner = case.row()
                        await case.send(owner)
                        await until(lambda: case.store.db.execute(
                            'SELECT turn_started FROM messages WHERE id=?', (owner['id'],)).fetchone()[0] is not None)
                        if sender == 'cli':
                            result = control_api.call(case.store, 'telegram.send', {'topic': case.topic, 'text': 'CI alert'})
                            self.assertTrue(result.ok, result.text)
                        else:
                            result = mcp.dispatch(case.store, {'method': 'tools/call', 'params': {
                                'name': 'telegram_send', 'arguments': {'topic': case.topic, 'text': 'CI alert'}}},
                                topic='other')
                            self.assertFalse(result['isError'], result)
                        await case.finish('Final answer')
                        self.assertEqual([(row['text'], row['kind'], row['reply_to']) for row in case.output()],
                                         [('CI alert', 'report', None),
                                          ('Final answer', 'parent-reply', owner['telegram_message'])])

    async def test_restart_before_completion_then_replay_after_commit_forwards_once(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    owner = case.row()
                    await case.send(owner)
                    await until(lambda: case.store.db.execute(
                        'SELECT turn_started FROM messages WHERE id=?', (owner['id'],)).fetchone()[0] is not None)
                    await case.restart()
                    sequence = case.store.get(case.session.key + '_host_seq', 0)
                    await case.finish()
                    await self.assert_forward(case, owner)
                    await case.restart(sequence)
                    await until(case.session.idle)
                    await case.service.feed_once()
                    await self.assert_forward(case, owner)

    async def test_opencode_session_load_history_is_not_forwarded(self):
        async with self.case('opencode') as case:
            owner = case.row()
            await case.send(owner)
            await case.finish()
            await self.assert_forward(case, owner)
            await case.session.stop()
            await case.start()
            await until(case.session.idle)
            self.assertEqual([row['text'] for row in case.output()], ['Final answer'])
            self.assertEqual(len(case.fixture.calls('session/load')), 1)

    async def test_final_message_renders_like_report_without_thinking_or_tool_output(self):
        text = '  **literal** <tag> & `code`\n'
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider, tools=True) as case:
                    owner = case.row()
                    await case.send(owner)
                    await case.finish(text)
                    await self.assert_forward(case, owner, text.strip())
                    api = object.__new__(Telegram)
                    api.call = AsyncMock(return_value={'message_id': 999})
                    await api.send(dict(case.output()[0], chat=1, thread=2))
                    self.assertEqual(api.call.call_args.kwargs['text'], markdown_to_html(text.strip()))
                    forwarded = api.call.call_args.kwargs['text']
                    self.assertNotIn('PRIVATE', api.call.call_args.kwargs['text'])
                    await api.send(dict(case.output()[0], kind='report', chat=1, thread=2))
                    self.assertEqual(api.call.call_args.kwargs['text'], forwarded)

    def failures(self, case):
        return [row['detail'].split()[:2] for row in case.problems() if row['code'] == 'parent-turn-failed']

    async def test_empty_owner_turn_sends_one_plain_notice_after_at_most_one_quiet_retry(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    owner = case.row()
                    await case.send(owner)
                    await case.finish()
                    await self.assert_forward(case, owner)
                    name = {'opencode': 'OpenCode', 'claude': 'Claude', 'codex': 'Codex'}[provider]
                    notice = '%s returned an empty answer. Resend your message or rephrase it.' % name
                    expected = ['Final answer']
                    for text in ('\n\x00\n', '', ' \n\t '):
                        question = case.row('Empty result')
                        await case.next_turn()
                        await case.send(question)
                        await case.finish(text)
                        if case.session.retries_in_place:
                            self.assertEqual([row['text'] for row in case.output()], expected)
                            self.assertEqual([row['id'] for row in case.store.messages_pending()], [question['id']])
                            await case.next_turn()
                            await case.send(case.store.messages_pending()[0])
                            await case.finish(text)
                        expected.append(notice)
                        self.assertEqual([row['text'] for row in case.output()], expected)
                        self.assertEqual(case.output()[-1]['reply_to'], question['telegram_message'])
                        self.assertEqual(case.store.messages_pending(), [])
                    self.assertEqual(self.failures(case)[0], ['provider=' + provider, 'code=empty_reply'])

    async def test_failed_turn_sends_one_plain_notice_not_provider_text(self):
        for provider in PROVIDERS:
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    owner = case.row()
                    await case.send(owner)
                    await case.finish()
                    await self.assert_forward(case, owner)
                    await case.next_turn()
                    failed = case.row('Failure')
                    await case.send(failed)
                    await case.finish('Failure details', error=True)
                    if provider == 'opencode':
                        self.assertEqual([row['text'] for row in case.output()], ['Final answer'])
                        continue
                    notice = parent_replies.notice(provider, 'provider_error')
                    self.assertEqual([(row['text'], row['reply_to']) for row in case.output()],
                                     [('Final answer', owner['telegram_message']),
                                      (notice, failed['telegram_message'])])
                    self.assertEqual(case.store.messages_pending(), [])
                    self.assertEqual(self.failures(case), [['provider=' + provider, 'code=provider_error']])
                async with self.case(provider) as case:
                    owner = case.row()
                    await case.send(owner)
                    await case.session.stop()
                    self.assertEqual(case.output(), [])

    async def test_classified_parent_failures_send_the_matching_notice(self):
        cases = (('claude', 'API Error: 529 {"type":"overloaded_error"}', None, 'overloaded'),
                 ('claude', 'Prompt is too long', None, 'context_overflow'),
                 ('claude', 'OAuth token has expired. Please obtain a new token.', None, 'auth_failed'),
                 ('codex', 'x', 'serverOverloaded', 'overloaded'),
                 ('codex', 'x', 'contextWindowExceeded', 'context_overflow'),
                 ('codex', 'x', 'unauthorized', 'auth_failed'),
                 ('codex', 'x', 'modelNotFound', 'model_unavailable'))
        for provider, text, info, code in cases:
            with self.subTest(provider=provider, code=code):
                async with self.case(provider) as case:
                    owner = case.row()
                    await case.send(owner)
                    await case.finish(text, error=True, info=info)
                    self.assertEqual([(row['text'], row['reply_to']) for row in case.output()],
                                     [(parent_replies.notice(provider, code), owner['telegram_message'])])
                    self.assertEqual(self.failures(case), [['provider=' + provider, 'code=' + code]])
                    self.assertEqual(bool(case.store.get('codex_account_status_refresh_requested')),
                                     (provider, code) == ('codex', 'auth_failed'))

    async def test_claude_usage_limit_text_moves_account_without_a_notice(self):
        async with self.case('claude') as case:
            owner = case.row()
            await case.send(owner)
            alias = case.session.account_alias
            await case.finish('Claude AI usage limit reached|1900000000', error=True)
            await until(lambda: case.session.rejected)
            self.assertEqual(case.output(), [])
            self.assertEqual(self.failures(case), [])
            self.assertEqual(case.store.get('account_blocks')[alias]['reason'], 'quota')
            self.assertIn(owner['id'], case.store.get(case.session.key + '_lost'))

    def test_reply_retry_memory_keeps_earlier_rows_and_is_bounded(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            try:
                session = SimpleNamespace(store=store, key='chat', retries_in_place=True, _rows={}, control=None)
                rows = list(range(1, 71))
                with store.db:
                    self.assertTrue(parent_replies._retry(session, {rows[0]}))
                    self.assertTrue(parent_replies._retry(session, {rows[1]}))
                    self.assertFalse(parent_replies._retry(session, {rows[0]}))
                    for row in rows[2:]:
                        self.assertTrue(parent_replies._retry(session, {row}))
                self.assertEqual(store.get('chat_reply_retry'), rows[-parent_replies.RETRY_MEMORY:])
            finally:
                store.close()

    def test_a_finished_turn_forgets_its_lost_turn_notice_and_keeps_one_that_waits_again(self):
        from coordinator import parent_state
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            try:
                with store.db:
                    store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('chat',1,1,'Chat',?,1)",
                                     (directory,))
                session = SimpleNamespace(store=store, key='coordinator:chat', provider='claude', account_alias='team',
                                          host_id='host')
                rows = [store.message_save('chat', 'owner', text)['id'] for text in ('first', 'second')]
                for row in rows:
                    store.message_sending(row)
                    parent_state.settle(store, 'coordinator:chat', [row], lambda found: set())
                finished, waiting = [row['id'] for row in store.messages_pending()]
                store.message_sending(finished)
                store.messages_confirm([finished], 'replayed')
                parent_replies.completed(session, 'turn', [finished, waiting], 'Done.')
                self.assertEqual(store.get('coordinator:chat_lost_turns'), {str(waiting): [rows[1]]})
            finally:
                store.close()

    def lost_turn_notice(self, store, directory):
        from coordinator import parent_state
        with store.db:
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('chat',1,1,'Chat',?,1)",
                             (directory,))
        row = store.message_save('chat', 'owner', 'rotate the prod keys', telegram_message=101)['id']
        store.message_sending(row)
        store.messages_confirm([row], 'replayed')
        parent_state.settle(store, 'coordinator:chat', [row], lambda found: set())
        notice, = [item['id'] for item in store.messages_pending()]
        store.message_sending(notice)
        store.messages_confirm([notice], 'replayed')
        session = SimpleNamespace(store=store, key='coordinator:chat', provider='claude', account_alias='team',
                                  host_id='host', retries_in_place=False, _rows={})
        return session, row, notice

    def test_a_failed_lost_turn_notice_tells_the_owner_about_the_messages_it_names(self):
        from coordinator import parent_state
        for recorded in (True, False):
            with self.subTest(turn_start_recorded=recorded), tempfile.TemporaryDirectory() as directory:
                store = Store(Path(directory))
                try:
                    session, row, notice = self.lost_turn_notice(store, directory)
                    if recorded:
                        parent_replies.started(session, 'turn', set(), initial=[notice])
                    parent_replies.failed(session, 'turn', [notice], 'provider_error', 'boom')
                    told = [tuple(item) for item in store.db.execute('SELECT text,reply_to FROM outbox')]
                    self.assertEqual(told, [(parent_replies.notice('claude', 'provider_error'), 101)])
                    self.assertIsNone(store.get('coordinator:chat_lost_turns'))
                    self.assertTrue(parent_state.owner_replied(store, 'chat', {'id': row, 'telegram_message': 101}))
                    parent_state.hand_over(store, 'coordinator:chat')
                    self.assertEqual(store.messages_pending(), [])
                finally:
                    store.close()

    def test_a_lost_turn_answer_sent_before_reattach_is_not_forwarded_again(self):
        for case in ('pending', 'delivered', 'other owner', 'unquoted', 'other sender', 'retired', 'old', 'no cursor'):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                store = Store(Path(directory))
                try:
                    session, row, notice = self.lost_turn_notice(store, directory)
                    with store.db:
                        if case not in ('old', 'no cursor'):
                            reactions.handed_off(store, row)
                        target = {'other owner': 102, 'unquoted': None}.get(case, 101)
                        sender = 'other' if case == 'other sender' else 'chat'
                        report = store.enqueue_report('chat', 'Tool answer', sender=sender, reply_to=target)
                        if case == 'old':
                            reactions.handed_off(store, row)
                        if case == 'retired':
                            store.db.execute('UPDATE outbox SET retired=1 WHERE id=?', (report,))
                    if case == 'delivered':
                        store.delivered(report, 201)
                    parent_replies.started(session, 'turn', set(), initial=[notice])
                    attempted = {row} if case == 'pending' else set()
                    parent_replies.completed(session, 'turn', [notice], 'Final answer', replied=attempted)
                    replies = [tuple(item) for item in store.db.execute(
                        "SELECT text,reply_to FROM outbox WHERE kind='parent-reply'")]
                    answered = case in ('pending', 'delivered', 'no cursor')
                    self.assertEqual(replies, [] if answered else [('Final answer', 101)])
                finally:
                    store.close()

    def test_a_partly_answered_lost_turn_settles_only_the_unanswered_owner_without_retry(self):
        for case in ('failed quote', 'retryable error', 'plain answer'):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                store = Store(Path(directory))
                try:
                    session, row, notice = self.lost_turn_notice(store, directory)
                    session.retries_in_place = True
                    second = store.message_save('chat', 'owner', 'Second question', telegram_message=102)['id']
                    store.message_sending(second)
                    store.messages_confirm([second], 'replayed')
                    with store.db:
                        store.put(session.key + '_lost_turns', {str(notice): [row, second]})
                        reactions.handed_off(store, row)
                        reactions.handed_off(store, second)
                        store.enqueue_report('chat', 'Second answer', sender='chat', reply_to=102)
                    parent_replies.started(session, 'turn', set(), initial=[notice])
                    if case == 'retryable error':
                        parent_replies.failed(session, 'turn', [notice], 'provider_error', retryable=True)
                        expected = parent_replies.notice('claude', 'provider_error')
                    else:
                        attempted = {row, second} if case == 'failed quote' else {second}
                        parent_replies.completed(session, 'turn', [notice], 'Final answer', replied=attempted)
                        expected = parent_replies.notice('claude', 'reply_failed') if row in attempted else 'Final answer'
                    self.assertEqual(store.messages_pending(), [])
                    replies = [tuple(item) for item in store.db.execute('SELECT text,reply_to FROM outbox ORDER BY id')]
                    self.assertEqual(replies, [('Second answer', 102), (expected, 101)])
                finally:
                    store.close()

    def test_a_plain_answer_to_a_lost_turn_notice_reaches_the_owner_as_a_reply_to_the_message_it_names(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            try:
                session, row, notice = self.lost_turn_notice(store, directory)
                parent_replies.started(session, 'turn', set(), initial=[notice])
                parent_replies.completed(session, 'turn', [notice], 'The keys are rotated.')
                told = [tuple(item) for item in store.db.execute('SELECT text,reply_to FROM outbox')]
                self.assertEqual(told, [('The keys are rotated.', 101)])
            finally:
                store.close()

    async def test_local_notes_and_other_topics_do_not_suppress_forwarding(self):
        async with self.case('opencode') as case:
            owner = case.row()
            await case.send(owner)
            with case.store.db:
                case.store.message_event(case.topic, 'Local preview', from_name='Test')
                case.store.enqueue_report('home', 'Different topic')
            await case.finish()
            self.assertEqual([(row['topic'], row['text']) for row in case.output()],
                             [('home', 'Different topic'), ('chat', 'Final answer')])

    async def test_delivered_forward_does_not_react_to_owner_after_retry_and_splits_safely(self):
        async with self.case('opencode') as case:
            owner = case.row()
            await case.send(owner)
            parent_tools(case.store, [owner['id']], [
                {'type': 'tool_use', 'name': 'Read'}, {'type': 'tool_use', 'name': 'WebSearch'}])
            self.assertEqual(case.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                   (owner['id'],)).fetchone()[0], '👀')
            text = '  **Rendered** <&> 😀\n' * 300
            await case.finish(text)
            output = case.output()
            self.assertGreater(len(output), 1)
            with case.store.db:
                case.store.enqueue_report('home', text)
            normal = [row['text'] for row in case.output() if row['topic'] == 'home']
            self.assertEqual([row['text'] for row in output], normal)
            self.assertTrue(all(len(telegram_text(row['text'])) <= 4096 for row in output))
            self.assertEqual({row['reply_to'] for row in output}, {owner['telegram_message']})
            original = case.telegram.send
            case.telegram.send = AsyncMock(side_effect=TelegramError(500, reason='synthetic failure'))
            await case.service.deliver_once()
            self.assertEqual(case.telegram.sent, [])
            case.telegram.send = original
            with case.store.db:
                case.store.db.execute('UPDATE outbox SET next_attempt=0')
            while await case.service.deliver_once():
                pass
            self.assertEqual([row['text'] for row in case.telegram.sent if row['topic'] == case.topic], normal)
            self.assertIsNone(case.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                    (owner['id'],)).fetchone()[0])
            await deliver_reaction(case.store, case.telegram)
            self.assertNotIn(('setMessageReaction', {'chat_id': 1, 'message_id': owner['telegram_message'],
                               'reaction': [{'type': 'emoji', 'emoji': '👌'}]}), case.telegram.calls)

    async def test_job_origin_reaction_survives_forward(self):
        async with self.case('opencode') as case:
            owner = case.row('Please build X')
            await case.send(owner)
            task = case.store.task_create(case.topic, 'Build X', origin=owner['id'])
            with case.store.db:
                reactions.worker_started(case.store, {'task': task['id'], 'work': 'dev'})
            await case.finish('Started a worker on X.')
            await self.assert_forward(case, owner, 'Started a worker on X.')
            while await case.service.deliver_once():
                pass
            self.assertEqual(case.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                   (owner['id'],)).fetchone()[0], '👨\u200d💻')

    async def test_quiet_job_keeps_reaction_and_delivers_the_later_result(self):
        async with self.case('opencode') as case:
            case.store.put('delegation_acks', False)
            owner = case.row()
            await case.send(owner)
            task = case.store.task_create(case.topic, 'Build X', origin=owner['id'])
            with case.store.db:
                reactions.worker_started(case.store, {'task': task['id'], 'work': 'dev'})
            await case.finish('Checking now.\nI will check the build and inspect the logs.')
            self.assertEqual((case.output(), case.store.messages_pending()), ([], []))
            self.assertEqual(case.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                   (owner['id'],)).fetchone()[0], '👨\u200d💻')
            await case.next_turn()
            await case.send(case.row('Finished', 'worker_result'))
            await case.finish('X is built.')
            await self.assert_forward(case, text='X is built.')

    def spawn_worker(self, store, task):
        spawn = control_api.call(store, 'workers.spawn', {
            'task': task['id'], 'provider': 'codex', 'message': task['origin'], 'kind': 'general', 'prompt': 'Build'},
            source='mcp', caller=task['topic'])
        self.assertTrue(spawn.ok, spawn.text)
        return spawn.data['worker']

    async def test_quiet_spawn_and_steer_apply_only_to_the_delegating_turn(self):
        async with self.case('opencode') as case:
            store = case.store
            store.put('delegation_acks', False)
            origin = case.row()
            await case.send(origin)
            task = store.task_create(case.topic, 'Build X', origin=origin['id'])
            await case.finish('')
            await case.next_turn()
            await case.send(case.row('Start a worker'))
            worker = self.spawn_worker(store, task)
            with store.db:
                reactions.worker_started(store, {'task': task['id'], 'work': 'research'})
            await case.finish('Started.')
            self.assertEqual(case.output(), [])
            for text in ('Checking now.', ''):
                await case.next_turn()
                await case.send(case.row('Also check Y'))
                steer = control_api.call(store, 'workers.steer', {'worker': worker, 'prompt': 'Check Y'})
                self.assertTrue(steer.ok, steer.text)
                if text:
                    store.service_request_settle(steer.data['request'], 'done')
                await case.finish(text)
                self.assertEqual((case.output(), store.messages_pending(), self.failures(case)), ([], [], []))
                self.assertEqual(store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                  (origin['id'],)).fetchone()[0], '🤔')
            await case.next_turn()
            question = case.row('What is X?')
            await case.send(question)
            with store.db:
                store.db.execute('UPDATE workers SET updated=? WHERE id=?', (time.time(), worker))
            await case.finish('X is a library.')
            await self.assert_forward(case, question, 'X is a library.')

    async def test_quiet_mode_keeps_an_answer_when_only_one_request_has_a_job(self):
        async with self.case('opencode') as case:
            case.store.put('delegation_acks', False)
            request, question = case.row('Build X'), case.row('What is Y?')
            await case.service._deliver_batch([request, question], case.session, case.topic)
            case.store.task_create(case.topic, 'Build X', origin=request['id'])
            await case.finish('Y is a library.')
            await self.assert_forward(case, question, 'Y is a library.')

    async def test_quiet_mode_ignores_delegation_in_another_topic(self):
        async with self.case('opencode') as case:
            store = case.store
            store.put('delegation_acks', False)
            question = case.row()
            await case.send(question)
            origin = store.message_save('home', 'owner', 'Build X')
            task = store.task_create('home', 'Build X', origin=origin['id'])
            worker = self.spawn_worker(store, task)
            steer = control_api.call(store, 'workers.steer', {'worker': worker, 'prompt': 'Check Y'})
            self.assertTrue(steer.ok, steer.text)
            await case.finish()
            self.assertEqual([row['text'] for row in case.output()], ['Final answer'])

    async def test_enabled_delegation_acks_forward_closing_text(self):
        async with self.case('claude') as case:
            case.store.put('delegation_acks', True)
            owner = case.row()
            await case.send(owner)
            case.store.task_create(case.topic, 'Build X', origin=owner['id'])
            await case.finish('Checking now.')
            await self.assert_forward(case, owner, 'Checking now.')

    async def test_quiet_delegation_keeps_explicit_reports_and_failure_notices(self):
        async with self.case('claude') as case:
            case.store.put('delegation_acks', False)
            owner = case.row()
            await case.send(owner)
            case.store.task_create(case.topic, 'Build X', origin=owner['id'])
            case.coordinator_send('Which version?', owner['id'])
            await case.finish('Checking now.')
            await case.next_turn()
            failed = case.row()
            await case.send(failed)
            case.store.task_create(case.topic, 'Build Y', origin=failed['id'])
            await case.finish('Failure details', error=True)
            self.assertEqual([(row['kind'], row['text'], row['reply_to']) for row in case.output()], [
                ('report', 'Which version?', owner['telegram_message']),
                ('parent-reply', parent_replies.notice('claude', 'provider_error'), failed['telegram_message'])])

    async def test_job_origin_reaction_survives_empty_turn(self):
        async with self.case('opencode') as case:
            owner = case.row('Please build X')
            await case.send(owner)
            task = case.store.task_create(case.topic, 'Build X', origin=owner['id'])
            with case.store.db:
                reactions.worker_started(case.store, {'task': task['id'], 'work': 'dev'})
            await case.finish('')
            self.assertEqual(case.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                   (owner['id'],)).fetchone()[0], '👨\u200d💻')
            self.assertEqual((case.output(), case.store.messages_pending()), ([], []))

    async def test_job_done_reaction_after_empty_origin_turn(self):
        async with self.case('opencode') as case:
            owner = case.row('Please build X')
            await case.send(owner)
            task = case.store.task_create(case.topic, 'Build X', origin=owner['id'])
            await case.finish('')
            await case.next_turn()
            await case.send(case.row('Worker finished X', 'worker_result'))
            case.coordinator_send('X is built.')
            case.store.task_update(task['id'], status='done')
            await case.finish('Reported.')
            while await case.service.deliver_once():
                pass
            self.assertEqual(case.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                   (owner['id'],)).fetchone()[0], '👌')

    async def test_forward_has_no_whitespace_only_parts(self):
        for text in ('x' * 4095 + '\n\n', 'A' * 100 + '\n' * 10000 + 'B'):
            with self.subTest(size=len(text)):
                async with self.case('opencode') as case:
                    await case.send(case.row())
                    await case.finish(text)
                    self.assertTrue(case.output())
                    self.assertTrue(all(row['text'].strip() for row in case.output()))

    async def test_forward_caps_at_four_messages_with_history_notice(self):
        for text in ('x' * 25000, '```python\n' + 'print("<&>")\n' * 4000 + '```'):
            with self.subTest(fenced=text.startswith('```')):
                async with self.case('opencode') as case:
                    owner = case.row()
                    await case.send(owner)
                    await case.finish(text)
                    output = case.output()
                    self.assertEqual(len(output), 4)
                    notice = "(Cut here. The rest is in this chat's own history.)"
                    self.assertTrue(output[-1]['text'].endswith('\n' + notice))
                    self.assertTrue(all(len(telegram_text(row['text'])) <= 4096 for row in output))
                    self.assertEqual({row['reply_to'] for row in output}, {owner['telegram_message']})
                    while await case.service.deliver_once():
                        pass
                    self.assertIsNone(case.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                            (owner['id'],)).fetchone()[0])

    async def test_a_stop_while_another_process_holds_the_database_ends_within_the_shutdown_bound(self):
        for provider, locked in [(provider, locked) for provider in ('claude', 'codex')
                                 for locked in ('before the stop', 'once the exit is recorded')]:
            with self.subTest(provider=provider, locked=locked):
                async with self.case(provider) as case:
                    with case.store.db:
                        case.store.put('parent_reply_initial:%s:1' % case.session.host_id, [1])
                    looping = asyncio.Event()

                    async def loop():
                        looping.set()
                        await asyncio.Event().wait()
                    with patch.object(case.service, 'supervised', lambda: [('loop', loop)]):
                        run = asyncio.create_task(case.service.run())
                        await asyncio.wait_for(looping.wait(), 30)
                    case.store.consumed_flush(wait=True)
                    other = sqlite3.connect(str(case.store.directory / 'state.sqlite'), isolation_level=None)

                    def record_exit(cause, record=case.service.record_exit):
                        record(cause)
                        if not other.in_transaction:
                            other.execute('BEGIN IMMEDIATE')
                    if locked == 'before the stop':
                        other.execute('BEGIN IMMEDIATE')
                    started = time.monotonic()
                    with patch.object(case.service, 'record_exit', record_exit):
                        run.cancel()
                        try:
                            stopped = (await asyncio.gather(run, return_exceptions=True))[0]
                        finally:
                            elapsed = time.monotonic() - started
                            if other.in_transaction:
                                other.execute('COMMIT')
                            other.close()
                    self.assertIsInstance(stopped, asyncio.CancelledError)
                    self.assertLess(elapsed, service_module.SHUTDOWN_SECONDS)
                    await case.restart()

    async def test_a_stop_during_a_summary_under_another_process_lock_still_shuts_down_within_the_bound(self):
        async with self.case('claude') as case:
            summarizing = asyncio.Event()

            async def summarize(*args, **kwargs):
                summarizing.set()
                await asyncio.sleep(3600)

            case.store.service_request('tldr', {'topic': case.topic, 'message': 1})
            with patch('coordinator.tldr.summarize', summarize), \
                    patch.object(case.service, 'supervised', lambda: [('tldr', case.service.tldr)]):
                run = asyncio.create_task(case.service.run())
                await asyncio.wait_for(summarizing.wait(), 30)
                other = sqlite3.connect(str(case.store.directory / 'state.sqlite'), isolation_level=None,
                                        check_same_thread=False)
                self.addCleanup(other.close)
                other.execute('BEGIN IMMEDIATE')
                release = threading.Timer(2, other.execute, ('COMMIT',))
                release.start()
                started = time.monotonic()
                case.service.stop(run)
                await asyncio.wait({run}, timeout=service_module.SHUTDOWN_SECONDS + 5)
                elapsed = time.monotonic() - started
                release.join()
                if not run.done():
                    run.cancel()
                    await asyncio.wait({run}, timeout=30)
            self.assertLess(elapsed, service_module.SHUTDOWN_SECONDS)
            self.assertEqual(case.store.get('service_run')['state'], 'exited')
            self.assertEqual(case.store.db.execute('PRAGMA busy_timeout').fetchone()[0], 30000)
            await case.restart()

    async def test_a_reply_that_lands_while_the_stop_unwinds_under_another_process_lock_ends_within_the_bound(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                async with self.case(provider) as case:
                    owner = case.row()
                    await case.send(owner)
                    other = sqlite3.connect(str(case.store.directory / 'state.sqlite'), isolation_level=None,
                                            check_same_thread=False)
                    release = threading.Timer(service_module.SHUTDOWN_SECONDS + 5, other.execute, ('COMMIT',))
                    looping = asyncio.Event()

                    async def loop():
                        looping.set()
                        try:
                            await asyncio.Event().wait()
                        finally:
                            await asyncio.wait({asyncio.ensure_future(case.finish('Answer during the stop'))},
                                               timeout=service_module.SHUTDOWN_SECONDS)
                    with patch.object(case.service, 'supervised', lambda: [('loop', loop)]):
                        run = asyncio.create_task(case.service.run())
                        await asyncio.wait_for(looping.wait(), 30)
                    case.store.consumed_flush(wait=True)
                    other.execute('BEGIN IMMEDIATE')
                    release.start()
                    started = time.monotonic()
                    case.service.stop(run)
                    try:
                        stopped = (await asyncio.gather(run, return_exceptions=True))[0]
                    finally:
                        elapsed = time.monotonic() - started
                        release.cancel()
                        release.join()
                        if other.in_transaction:
                            other.execute('COMMIT')
                        other.close()
                    self.assertIsInstance(stopped, asyncio.CancelledError)
                    self.assertLess(elapsed, service_module.SHUTDOWN_SECONDS)
                    await case.restart()

    async def test_codex_reply_during_restart_window_is_not_duplicated(self):
        async with self.case('codex', codex_hold_started=True) as case:
            owner = case.row('Owner question')
            await case.send(owner)
            await case.session.detach()
            (case.fixture.root / 'started-go').touch()
            other = Store(case.store.directory)
            try:
                case.coordinator_send('Parent reply via telegram_send', reply_to=owner['id'], store=other)
            finally:
                other.close()
            case.store.messages_uncertain()
            await case.restart()
            await case.finish('Final answer')
            self.assertEqual([row['text'] for row in case.output()], ['Parent reply via telegram_send'])

    async def test_failed_forward_rolls_back_before_retry(self):
        async with self.case('opencode') as case:
            owner = case.row()
            await case.send(owner)
            await case.finish()
            await self.assert_forward(case, owner)
            await case.next_turn()
            owner = case.row('Next turn')
            await case.send(owner)
            await until(lambda: case.store.db.execute(
                'SELECT COUNT(*) FROM parent_reply_turns WHERE checked=0').fetchone()[0] == 1)
            turn = case.store.db.execute('SELECT turn FROM parent_reply_turns WHERE checked=0').fetchone()[0]
            from coordinator import parent_replies
            with case.store.db:
                case.store.db.execute("CREATE TRIGGER fail_forward BEFORE INSERT ON outbox "
                    "WHEN NEW.kind='parent-reply' BEGIN SELECT RAISE(ABORT,'synthetic failure'); END")
            with self.assertRaises(sqlite3.IntegrityError):
                parent_replies.completed(case.session, turn, {owner['id']}, 'Next answer')
            self.assertEqual([row['text'] for row in case.output()], ['Final answer'])
            self.assertEqual(case.store.db.execute(
                'SELECT checked FROM parent_reply_turns WHERE turn=?', (turn,)).fetchone()[0], 0)
            with case.store.db:
                case.store.db.execute('DROP TRIGGER fail_forward')
            await case.finish('Next answer')
            self.assertEqual([row['text'] for row in case.output()], ['Final answer', 'Next answer'])

    async def test_two_owners_in_one_opencode_prompt_reply_to_newest(self):
        async with self.case('opencode') as case:
            await case.send(case.row('Background only', 'event'))
            first, newest = case.row('First question'), case.row('Second question')
            await case.send(first)
            await case.send(newest)
            case.response.write_text(json.dumps({'chunks': ['Combined answer'], 'only_owner_text': True}))
            case.release.touch()
            await until(case.session.idle)
            self.assertEqual([(row['text'], row['reply_to']) for row in case.output()],
                             [('Combined answer', newest['telegram_message'])])
            while await case.service.deliver_once():
                pass
            states = case.store.db.execute("SELECT reaction_desired FROM messages WHERE kind='owner' ORDER BY id").fetchall()
            self.assertEqual([row[0] for row in states], [None, None])

    async def test_an_owner_message_whose_reply_failed_is_answered_when_its_batch_mate_was(self):
        for failed in (True, False):
            with self.subTest(failed=failed):
                async with self.case('claude') as case:
                    first, second = case.row('First question'), case.row('Second question')
                    await case.service._deliver_batch([first, second], case.session, case.topic)
                    await until(lambda: case.store.db.execute(
                        'SELECT count(*) FROM messages WHERE turn_started IS NOT NULL').fetchone()[0] == 2)
                    case.coordinator_send('Second answer', reply_to=second['id'])
                    tools = [{'id': 'send-%d' % row['id'], 'name': reactions.REPLY_TOOL,
                              'input': {'topic': case.topic, 'text': 'Answer', 'reply_to': row['id']}}
                             for row in ([first, second] if failed else [second])]
                    case.response.write_text(json.dumps({'text': 'ok', 'chunks': ['ok'], 'tools': tools}))
                    case.release.touch()
                    await until(lambda: case.session.idle() and case.store.db.execute(
                        'SELECT count(*) FROM parent_reply_turns WHERE checked=0').fetchone()[0] == 0)
                    replies = [(row['reply_to'], row['kind']) for row in case.output()]
                    self.assertEqual(replies, [(second['telegram_message'], 'report')] +
                                     ([(first['telegram_message'], 'parent-reply')] if failed else []))
                    self.assertEqual(case.store.messages_pending(), [])

    async def reply_failed_outbox(self, case, attempts, restart=False):
        """Run a turn on `first` and `second` whose reply to `second` lands, with the telegram_send
        attempts `attempts(first, second)` returns, and return the owner rows and the outbox."""
        first, second = case.row('First question'), case.row('Second question')
        await case.service._deliver_batch([first, second], case.session, case.topic)
        await until(lambda: case.store.db.execute(
            'SELECT count(*) FROM messages WHERE turn_started IS NOT NULL').fetchone()[0] == 2)
        case.coordinator_send('Second answer', reply_to=second['id'])
        tools = [dict({'id': 'send-%d' % row['id'], 'name': reactions.REPLY_TOOL,
                       'input': {'topic': case.topic, 'text': 'Answer', 'reply_to': reply_to}}, **extra)
                 for row, reply_to, extra in attempts(first, second)]
        tools[-1]['hold'] = restart
        case.response.write_text(json.dumps({'text': 'ok', 'chunks': ['ok'], 'tools': tools}))
        case.release.touch()
        if restart:
            def journal():
                return list(case.session.process.history(1 << 62))
            await until(lambda: any(tools[-1]['id'] in line for line in journal()))
            await case.restart(len(journal()))
            (case.fixture.root / 'result-release').touch()
        await until(lambda: case.session.idle() and case.store.db.execute(
            'SELECT count(*) FROM parent_reply_turns WHERE checked=0').fetchone()[0] == 0 and case.store.db.execute(
            'SELECT count(*) FROM parent_reply_turns').fetchone()[0] > 0)
        return first, second, [(row['reply_to'], row['kind'], row['text']) for row in case.output()]

    def assert_reply_failed_notice(self, first, second, outbox):
        self.assertEqual(outbox, [(second['telegram_message'], 'report', 'Second answer'),
                                  (first['telegram_message'], 'parent-reply',
                                   parent_replies.notice('claude', 'reply_failed'))])

    async def test_an_owner_message_whose_reply_failed_before_a_restart_is_answered(self):
        async with self.case('claude') as case:
            self.assert_reply_failed_notice(*await self.reply_failed_outbox(
                case, lambda first, second: [(first, first['id'], {}), (second, second['id'], {})], restart=True))

    async def test_an_owner_message_whose_reply_to_was_a_string_is_answered(self):
        async with self.case('claude') as case:
            self.assert_reply_failed_notice(*await self.reply_failed_outbox(
                case, lambda first, second: [(first, str(first['id']), {}), (second, second['id'], {})]))

    async def test_an_owner_message_whose_reply_from_a_subagent_failed_is_answered(self):
        async with self.case('claude') as case:
            self.assert_reply_failed_notice(*await self.reply_failed_outbox(
                case, lambda first, second: [(second, second['id'], {}),
                                             (first, first['id'], {'parent': 'toolu_task_1'})]))

    async def test_owner_joins_event_turn_and_receives_final_answer(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                async with self.case(provider, claude_steer=True) as case:
                    await case.send(case.row('Background hold', 'event'))
                    owner = case.row('Owner joins the running turn')
                    await case.send(owner)
                    await case.finish()
                    await self.assert_forward(case, owner)

    async def test_owner_joins_after_earlier_send_receives_final_answer(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                async with self.case(provider, claude_steer=True) as case:
                    await case.send(case.row('Background hold', 'event'))
                    case.coordinator_send('Earlier update')
                    owner = case.row('Owner joins after the update')
                    await case.send(owner)
                    await case.finish('Answer to owner')
                    self.assertEqual([(row['text'], row['reply_to']) for row in case.output()],
                                     [('Earlier update', None), ('Answer to owner', owner['telegram_message'])])

    async def test_event_turn_does_not_forward_after_owner_and_explicit_send(self):
        for provider in ('claude', 'codex'):
            with self.subTest(provider=provider):
                async with self.case(provider, claude_steer=True) as case:
                    await case.send(case.row('Background hold', 'event'))
                    owner = case.row('Owner joins')
                    await case.send(owner)
                    case.coordinator_send('Update')
                    await case.finish('Final answer')
                    self.assertEqual([(row['text'], row['reply_to']) for row in case.output()],
                                     [('Update', None)])

    async def test_event_turn_initial_settings_clear_after_error_or_stop(self):
        for provider in ('claude', 'codex'):
            for action in ('error', 'stop'):
                with self.subTest(provider=provider, action=action):
                    async with self.case(provider, claude_steer=True) as case:
                        await case.send(case.row('Background hold', 'event'))
                        keys = lambda: case.store.db.execute("SELECT key FROM settings WHERE key LIKE 'parent_reply_initial:%'").fetchall()
                        await until(lambda: bool(keys()))
                        await case.send(case.row('Owner joins'))
                        if action == 'stop':
                            await case.session.stop()
                        elif provider == 'claude':
                            case.response.write_text(json.dumps({'text': 'Failed', 'chunks': [], 'error': True}))
                            case.release.touch()
                            await until(lambda: not keys())
                        else:
                            turn = next(iter(case.session._turn_messages), None) or case.session.protocol.turn_id
                            case.session._apply_event({'type': 'turn.failed', 'turn_id': turn, 'error': {}})
                        self.assertEqual(keys(), [])

    async def test_group_migration_preserves_forward_delivery_and_reactions(self):
        async with self.case('opencode') as case:
            owner = case.row()
            await case.send(owner)
            await case.finish()
            await self.assert_forward(case, owner)
            from coordinator.setup_flow import migrate
            with case.store.db:
                self.assertTrue(migrate(case.store, 1, 5))
            self.assertEqual(case.store.db.execute('SELECT topic FROM parent_reply_turns').fetchone()[0], '5:2')
            self.assertEqual(case.store.db.execute('PRAGMA foreign_key_check').fetchall(), [])
            while await case.service.deliver_once():
                pass
            self.assertEqual(len(case.telegram.sent), 1)
            self.assertIsNone(case.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                                    (owner['id'],)).fetchone()[0])

    async def test_claude_queued_owner_does_not_belong_to_previous_background_turn(self):
        async with self.case('claude') as case:
            root = case.fixture.root
            (root / 'hold-auto').touch()
            await case.send(case.row('bg-work', 'event'))
            await until(lambda: not case.session.busy and not case.session.turn_open)
            (root / 'bg-finish').touch()
            await until(lambda: (root / 'auto.started').exists())
            owner = case.row('Queued while background task finishes')
            await case.send(owner)
            (root / 'release-auto').touch()
            await until(lambda: case.store.db.execute('SELECT receipt FROM messages WHERE id=?',
                                                      (owner['id'],)).fetchone()[0] == 'replayed')
            self.assertEqual(case.output(), [])
            await case.finish('Owner answer')
            await self.assert_forward(case, owner, 'Owner answer')


class StreamPlanTests(unittest.TestCase):
    """The close hands stream_delivery the exact rows it queued, inside its own transaction."""

    def setUp(self):
        from types import SimpleNamespace
        from coordinator import parent_streams
        from coordinator.store import Store
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = store = Store(Path(temp.name) / 'state')
        self.addCleanup(store.close)
        with store.db:
            store.put('owner', 1)
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('home',1,1,'Home',?,1)",
                             (temp.name,))
            store.put('coordinator_home_topic', 'home')
        self.owner = store.message_save('home', 'owner', 'go', telegram_message=70)['id']
        with store.db:
            store.db.execute("UPDATE messages SET delivered='received',turn_started=1")
        self.session = SimpleNamespace(store=store, key='coordinator', host_id='h1', provider='codex', session_id='s1',
                                       account_alias=None, retries_in_place=True, _rows={})
        parent_replies.started(self.session, 't1', {self.owner})
        parent_streams.register(self.session, 't1', {self.owner}, True)

    def close(self, text, **kwargs):
        from unittest.mock import patch
        from coordinator import stream_delivery
        with patch.object(stream_delivery, 'plan', wraps=stream_delivery.plan) as plan:
            with patch.object(parent_replies, 'clear_unknown_limit_notice'):
                if text is None:
                    parent_replies.failed(self.session, 't1', {self.owner}, 'overloaded', retryable=True)
                else:
                    parent_replies.completed(self.session, 't1', {self.owner}, text)
        return plan

    def test_the_close_plans_the_exact_rows_and_keeps_the_last_reply_cursor(self):
        plan = self.close('\n\n'.join('x' * 3000 for _ in range(2)))
        rows = [row[0] for row in self.store.db.execute('SELECT id FROM outbox ORDER BY id')]
        self.assertEqual(plan.call_args.args, (self.store, 'h1', 't1', rows, False))
        self.assertEqual(self.store.db.execute('SELECT outbox FROM parent_reply_turns').fetchone()[0], rows[-1])
        self.assertEqual({row[0] for row in self.store.db.execute('SELECT stream FROM outbox')}, {None})
        self.assertEqual(self.store.db.execute('SELECT action FROM parent_streams').fetchone()[0], None)

    def test_a_retried_turn_plans_no_rows(self):
        plan = self.close(None)
        self.assertEqual(plan.call_args.args, (self.store, 'h1', 't1', []))


class StoppedReplyTests(unittest.TestCase):
    """A stop receipt is neither a reply nor a report, so the next turn still answers."""

    def test_the_turn_after_a_stop_still_forwards_its_answer(self):
        from types import SimpleNamespace
        from unittest.mock import patch
        from coordinator import parent_replies, stream_stops
        from coordinator.store import Store
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        store = Store(Path(temp.name) / 'state')
        self.addCleanup(store.close)
        with store.db:
            store.put('owner', 1)
            store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('home',1,1,'Home',?,1)",
                             (temp.name,))
            store.put('coordinator_home_topic', 'home')
            store.put('coordinator_host', {'id': 'h1'})
        first, second = (store.message_save('home', 'owner', text, telegram_message=number)['id']
                         for text, number in (('stop', 70), ('next', 71)))
        with store.db:
            store.db.execute("UPDATE messages SET delivered='received',turn_started=1")
        session = SimpleNamespace(store=store, key='coordinator', host_id='h1', provider='claude', session_id='s1',
                                  account_alias=None, retries_in_place=False, _rows={})
        parent_replies.started(session, 't1', {first})
        parent_replies.started(session, 't2', {second})
        with store.db:
            store.db.execute("INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,topic,chat,thread,members,"
                             "created,updated) VALUES (?,'h1','t1','coordinator','claude','home',1,1,?,1,1)",
                             ('a' * 32, json.dumps([first])))
        stream_stops.request(store, 'a' * 32, 'driver')
        parent_replies.failed(session, 't1', {first}, 'provider_error')
        with patch.object(parent_replies, 'clear_unknown_limit_notice'):
            parent_replies.completed(session, 't2', {second}, 'The answer')
        self.assertEqual([tuple(row) for row in store.db.execute('SELECT kind,text,reply_to FROM outbox ORDER BY id')],
                         [('stream-stop', 'Stopped.', None), ('parent-reply', 'The answer', 71)])
        self.assertEqual(store.db.execute("SELECT COUNT(*) FROM problems WHERE code='parent-turn-failed'").fetchone()[0], 0)
