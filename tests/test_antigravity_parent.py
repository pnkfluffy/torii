"""Offline Antigravity chat agent: selection, launch, MCP, resume, usage and fallback against the fake agy."""

import asyncio
import json
import re
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from coordinator import antigravity_accounts, antigravity_parent, antigravity_runtime, control_api, mcp, parent, parent_replies, parent_state, stream_stops
from coordinator.accounts import AccountBroker
from coordinator.host import HostClient
from coordinator.opencode_parent import AcpParentSession
from coordinator.parent_streams import Activity, Answer, Progress
from coordinator.service import Service
from coordinator.session import AccountsUnavailable, message_uuid
from tests.fake_agy import MODELS
from tests.mcp_authority_support import check_parent_authority
from tests.support import settle, until
from tests.test_opencode_parent import StopChecks
from tests.test_antigravity_runtime import AntigravityCase, CAPACITY_WARNING, EXECUTOR_ERROR, QUOTA_RESET_SECONDS, QUOTA_WARNING
from tests.test_parent_turns import FAKE as FAKE_CLAUDE
from tests.test_service import FakeTelegram


INVALID_ARGUMENT = '⚠ INVALID_ARGUMENT (code 400): Request contains an invalid argument.'


class Observed:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def __call__(self, ref, event):
        self.calls.append((ref, event))
        if self.fail:
            raise RuntimeError('observer failed')

    def events(self):
        return [event for ref, event in self.calls]


class ParentCase(AntigravityCase):
    def setUp(self):
        super().setUp()
        self.register()
        statuses = self.store.get('antigravity_account_status')
        statuses['one']['models'].append({'id': 'model-b-low', 'name': 'Model B (Low)'})
        with self.store.db:
            self.store.put('antigravity_account_status', statuses)
            self.store.put('coordinator_home_topic', 'home')
            for topic, thread in (('home', 1), ('chat', 2)):
                self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,1,?,?,?,1)',
                                      (topic, thread, topic, str(self.cwd)))
        self.parents = []

    def scenario(self, **options):
        super().scenario(**{'models': [*MODELS, ('model-b-low', 'Model B (Low)')], **options})

    async def asyncTearDown(self):
        for session in self.parents:
            if session.process is not None and session.process.returncode is None:
                await session.stop()

    def pick(self, topic='chat', **params):
        with self.store.db:
            return control_api.call(self.store, 'model.parent', {'topic': topic, 'provider': 'antigravity', **params})

    async def start(self, instructions='TORII_RULES_FOR_THIS_CHAT', topic='chat'):
        session = await parent.start(self.store, self.runner, self.cwd, 'claude-opus-5-5', instructions, topic=topic)
        if session is not None:
            self.parents.append(session)
        return session

    def row(self, text='Hello'):
        row = self.store.message_save('chat', 'owner', text)
        self.store.db.execute('UPDATE messages SET telegram_message=? WHERE id=?', (row['id'] + 100, row['id']))
        self.store.db.commit()
        return row

    async def send(self, session, row):
        prompt = await Service(self.store, None, self.runner, self.cwd)._prepare_message(row, session)
        self.store.message_sending(row['id'])
        receipt = await session.send(message_uuid(row['id']), prompt, row_id=row['id'])
        self.store.message_delivered(row['id'], receipt)
        self.assertEqual(receipt, 'received')
        await until(session.idle)
        return prompt


class SelectionTests(ParentCase):
    def test_model_parent_accepts_an_offered_model_with_effort(self):
        result = self.pick(model='model-b-low', effort='high')
        self.assertTrue(result.ok, result.text)
        self.assertEqual(result.data['selection'], {
            'provider': 'antigravity', 'model': 'model-b-low', 'effort': 'high', 'revision': 1})
        agent = parent_state.effective_agent(self.store, 'coordinator:chat')
        self.assertEqual((agent['provider'], agent['model'], agent['effort']), ('antigravity', 'model-b-low', 'high'))

    def test_a_chat_with_no_pick_does_not_reach_antigravity_by_default(self):
        self.assertEqual(parent_state.providers(self.store, 'coordinator:chat'), ['claude', 'codex'])

    def test_a_chat_reaches_antigravity_only_through_the_general_list_dev_chats_too(self):
        key = 'coordinator:chat'
        self.store.put('routes', {'general': ['codex', 'antigravity/gemini-4-neon-high']})
        self.assertEqual(parent_state.providers(self.store, key), ['claude', 'codex', 'antigravity'])
        self.store.put('chat_tags:another-chat', ['dev_agent'])
        self.assertEqual(parent_state.providers(self.store, key), ['claude', 'codex', 'antigravity'])
        self.store.put('chat_tags:chat', ['dev_agent'])
        self.assertEqual(parent_state.providers(self.store, key), ['claude', 'codex', 'antigravity'])
        self.assertTrue(self.pick().ok)
        self.assertEqual(parent_state.providers(self.store, key), ['antigravity', 'codex', 'claude'])

    def test_default_model_is_the_antigravity_default(self):
        self.assertTrue(self.pick().ok)
        self.assertEqual(parent_state.effective_agent(self.store, 'coordinator:chat')['model'], 'model-a')

    def test_model_parent_refusals(self):
        cases = [({'model': 'model-z'}, 'No Antigravity account offers model model-z')]
        for params, text in cases:
            with self.subTest(params=params):
                options = {'topic': 'chat', 'provider': 'antigravity', **params}
                with self.store.db:
                    result = control_api.call(self.store, 'model.parent',
                                              {name: value for name, value in options.items() if value is not None})
                self.assertFalse(result.ok)
                self.assertIn(text, result.text)
        self.assertIsNone(self.store.get('coordinator:chat_selection'))
        statuses = self.store.get('antigravity_account_status')
        statuses['one']['logged_in'] = False
        self.store.put('antigravity_account_status', statuses)
        self.assertIn('No Antigravity account is signed in', self.pick().text)

    def test_unknown_provider_text_is_unchanged(self):
        with self.store.db:
            result = control_api.call(self.store, 'model.parent', {'topic': 'chat', 'provider': 'other'})
        self.assertEqual(result.text, 'Send claude, codex or opencode for provider.')

    def test_topic_create_checks_the_antigravity_pick(self):
        statuses = self.store.get('antigravity_account_status')
        statuses['one']['logged_in'] = False
        self.store.put('antigravity_account_status', statuses)
        self.store.put('group', 1)
        asking = self.store.message_save('home', 'owner', 'Make a writing chat')
        result = control_api.call(self.store, 'topic.create', {'name': 'Writing', 'provider': 'antigravity',
                                                                'message': asking['id']}, topic='home')
        self.assertFalse(result.ok)
        self.assertIn('No Antigravity account is signed in', result.text)

    async def test_an_antigravity_chat_moves_along_its_queue_while_antigravity_is_out(self):
        out = set()
        claude = SimpleNamespace(select=lambda model=None: None if 'claude' in out else 'c',
                                 earliest_reset=lambda model=None: None)
        codex = SimpleNamespace(parent_account=lambda model=None: None if 'codex' in out else 'g', active=lambda: 'g')
        self.assertTrue(self.pick().ok)
        key = 'coordinator:chat'

        async def choose():
            with patch('coordinator.parent.codex_binary', return_value='codex'):
                return await parent.choose_parent(self.store, claude, codex, key)
        self.assertEqual(await choose(), ('antigravity', 'one'))
        self.assertFalse(parent_state.provider_out(self.store, key, 'antigravity'))
        self.store.put('antigravity_account_blocks', {'one': time.time() + 3600})
        self.assertTrue(parent_state.provider_out(self.store, key, 'antigravity'))
        order = parent_state.providers(self.store, key)
        self.assertEqual((order[0], sorted(order[1:])), ('antigravity', ['claude', 'codex']))
        account = {'claude': 'c', 'codex': 'g'}
        self.assertEqual(await choose(), (order[1], account[order[1]]))
        out.add(order[1])
        self.assertEqual(await choose(), (order[2], account[order[2]]))
        self.assertEqual(parent.switch_reason(self.store, 'codex', 'claude', claude, codex, key),
                         'Antigravity is out of usage')
        session = SimpleNamespace(provider='claude', store=self.store, key=key, model='claude-sonnet-5-5')
        self.store.put(key + '_host', {'provider': 'claude', 'picked': True,
                                       'effort': parent_state.effective_agent(self.store, key, 'claude')['effort']})
        self.store.put(key + '_selection_revision', self.store.get(key + '_selection')['revision'])
        self.assertFalse(parent_state.selection_changed(session))
        self.store.put('antigravity_account_blocks', {})
        self.assertTrue(parent_state.selection_changed(session))
        self.store.put('antigravity_account_blocks', {'one': time.time() + 3600})
        self.store.put(key + '_host', None)
        out.update(('claude', 'codex'))
        with self.assertRaises(AccountsUnavailable) as raised:
            await choose()
        self.assertEqual((raised.exception.provider, raised.exception.alias), ('antigravity', 'one'))

    def test_model_level_splits_coordinator_ids(self):
        families = ['gemini-4-neon', 'gemini-pro-orchestrator-neon']
        levels = ['low', 'medium', 'high', 'xhigh']
        self.assertEqual(antigravity_runtime.model_level('gemini-4-neon-high', families, levels), ('gemini-4-neon', 'high'))
        self.assertEqual(antigravity_runtime.model_level('gemini-pro-orchestrator-neon', families, levels),
                         ('gemini-pro-orchestrator-neon', None))


class SessionTests(ParentCase):
    def setUp(self):
        super().setUp()
        self.assertTrue(self.pick(model='model-b-low').ok)

    async def test_restart_notice_settles_after_the_reattached_turn_completes(self):
        first = await self.start()
        await first.stop()
        old = self.row('Uncertain request covered by the restart notice')
        self.store.message_sending(old['id'])
        self.store.messages_uncertain()

        def receipt():
            return tuple(self.store.db.execute('SELECT delivered,receipt FROM messages WHERE id=?',
                                               (old['id'],)).fetchone())

        self.scenario(hold=True)
        service = Service(self.store, None, self.runner, self.cwd)
        resumed = await service.start_session('chat')
        self.parents.append(resumed)
        notice_id = service.restart_messages['chat']
        await service.feed_once()
        self.assertEqual(resumed.receipt_rows(resumed.transcript_path, [notice_id]), {notice_id})
        self.assertEqual(receipt(), ('uncertain', 'restarted_unwritten'))

        await resumed.detach()
        self.store.messages_uncertain()
        service = Service(self.store, None, self.runner, self.cwd)
        reattached = await service.start_session('chat')
        self.parents.remove(resumed)
        self.parents.append(reattached)
        self.assertEqual(reattached.host_id, resumed.host_id)
        self.assertEqual(receipt(), ('uncertain', 'restarted_unwritten'))

        (self.binary.parent / 'release').touch()
        await until(reattached.idle)
        self.assertEqual(receipt(), ('received', 'restart_notice'))

    async def test_parent_mcp_authority_on_home_and_project_reattach(self):
        self.assertTrue(self.pick(topic='home', model='model-b-low').ok)
        for topic in ('home', 'chat'):
            with self.subTest(topic=topic):
                await check_parent_authority(self, 'antigravity', topic)

    async def test_a_dev_chat_parent_gets_the_pinned_pstack_skills_pointer(self):
        from coordinator.claude_settings import PSTACK, PSTACK_VERSION
        claude = self.root / 'claude-home'
        install = claude / 'plugins/cache/pstack-claude/pstack' / PSTACK_VERSION
        (install / 'skills/poteto-mode').mkdir(parents=True)
        (install / 'skills/poteto-mode/SKILL.md').write_text('# poteto-mode\n')
        (claude / 'plugins/installed_plugins.json').write_text(json.dumps({'plugins': {PSTACK: [
            {'scope': 'user', 'version': PSTACK_VERSION, 'installPath': str(install)}]}}))
        self.store.put('accounts', {'work': {'config_dir': str(claude)}})
        pointer = 'Skills: pstack is installed read-only at %s.' % (install / 'skills')
        for tags, expected in (([], False), (['dev_agent'], True)):
            with self.subTest(tags=tags):
                self.store.put('chat_tags:chat', tags)
                session = await self.start()
                rules = self.calls('session/new')[-1]['message']['params']['_meta']['antigravity']['systemPrompt']['append']
                self.assertEqual(pointer in rules, expected)
                await session.stop()
                self.parents.remove(session)
                self.store.put('coordinator:chat_host', None)
                self.store.put('coordinator:chat_session', None)

    async def test_launch_argv_env_rules_and_mcp_servers(self):
        entry = {'type': 'http', 'url': 'https://example.invalid/chat', 'headers': {'Authorization': 'Bearer chat-only'}}
        other = {'type': 'http', 'url': 'https://example.invalid/home', 'headers': {}}
        (self.home / '.claude.json').write_text(json.dumps({'mcpServers': {'notes': entry, 'work': other}}))
        self.store.put('chat_config:chat', {'mcp_servers': ['notes']})
        session = await self.start()
        self.assertEqual((session.provider, session.account_alias, session.model), ('antigravity', 'one', 'model-b-low'))
        spec = json.loads((session.process.directory / 'spec.json').read_text())
        self.assertEqual(spec['argv'], [str(self.binary), 'acp', '--dangerously-skip-permissions'])
        self.assertEqual(spec['env']['HOME'], str(self.account))
        self.assertNotIn('GEMINI_API_KEY', spec['env'])
        created = self.calls('session/new')[0]
        params = created['message']['params']
        self.assertEqual(created['home'], str(self.account))
        rules = params['_meta']['antigravity']['systemPrompt']['append']
        self.assertTrue(rules.startswith('TORII_RULES_FOR_THIS_CHAT\nCurrent usage policy:\n'))
        torii, notes = params['mcpServers']
        self.assertEqual(torii['name'], 'torii')
        self.assertEqual(torii['args'][-2:], ['mcp', '--topic=chat'])
        self.assertEqual(notes, {'type': 'http', 'name': 'notes', 'url': entry['url'],
                                 'headers': [{'name': 'Authorization', 'value': 'Bearer chat-only'}]})
        for path in session.process.directory.rglob('*'):
            if path.is_file():
                self.assertNotIn(b'chat-only', path.read_bytes(), path.name)
        options = [call['message']['params'] for call in self.calls('session/set_config_option')]
        self.assertEqual([(item['configId'], item['value']) for item in options],
                         [('model', 'model-b'), ('thought_level', 'low')])

    async def test_turn_reply_tool_reaction_and_token_count(self):
        self.scenario(tool='Run mcp_torii_tasks_list')
        session = await self.start()
        row = self.row('Answer me')
        prompt = await self.send(session, row)
        self.assertIn('message=%d kind=owner' % row['id'], prompt)
        reply = self.store.db.execute("SELECT text FROM outbox WHERE topic='chat' AND kind='parent-reply'").fetchone()
        self.assertIn('turn 1 model-b:low', reply['text'])
        saved = self.store.get('coordinator:chat_antigravity')
        self.assertEqual((saved['account'], saved['session'], saved['host']), ('one', session.session_id, session.host_id))
        self.assertEqual(saved['tokens'], {'input_tokens': 100, 'output_tokens': 20, 'cached_tokens': 300, 'thought_tokens': 5})
        self.assertEqual(session.receipt_rows(session.transcript_path, [row['id'], row['id'] + 99]), {row['id']})
        tools = self.store.db.execute('SELECT turn_tools FROM messages WHERE id=?', (row['id'],)).fetchone()[0]
        self.assertGreaterEqual(tools, 1)

    async def test_native_tool_with_empty_reply_stays_quiet(self):
        self.scenario(upstream_error='', upstream_tool=True)
        session = await self.start()
        await self.send(session, self.row('Run a command'))
        self.assertEqual(self.store.messages_pending(), [])
        self.assertEqual(len(self.calls('session/prompt')), 1)
        self.assertEqual(self.store.db.execute("SELECT text FROM outbox WHERE topic='chat'").fetchall(), [])
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM problems WHERE code='parent-turn-failed'").fetchone())

    async def test_executor_error_retries_on_a_new_host_with_the_same_session(self):
        self.scenario(upstream_error='\n⚠ ' + EXECUTOR_ERROR + '\n')
        broken = await self.start()
        service = Service(self.store, None, self.runner, self.cwd)
        service.sessions['chat'] = broken
        service.last_turn['chat'] = time.monotonic()
        row = self.row('Answer after a host restart')
        await service.feed_once()
        await settle(broken.wait_closed())
        self.assertEqual([item['id'] for item in self.store.messages_pending()], [row['id']])
        self.assertEqual(self.executor_replies(), [])
        self.assertEqual(self.executor_problems(), 1)

        self.scenario()
        await service.feed_once()
        resumed = service.sessions['chat']
        self.parents.append(resumed)
        self.assertNotEqual(resumed.host_id, broken.host_id)
        self.assertEqual(resumed.session_id, broken.session_id)
        await until(self.executor_replies)
        self.assertEqual(len(self.calls('session/new')), 1)
        self.assertEqual(len(self.calls('session/resume')), 1)
        self.assertIn('turn 1 model-b:low', self.executor_replies()[0])

    async def test_executor_error_replaces_a_poisoned_session_and_retries_the_message(self):
        self.scenario(upstream_error='⚠️ ' + EXECUTOR_ERROR, upstream_usage={'totalTokens': 0})
        row = self.row('Answer on a fresh session')
        broken = await self.start()
        await self.send(broken, row)
        await settle(broken.wait_closed())
        resumed = await self.start()
        await self.send(resumed, row)
        await settle(resumed.wait_closed())
        self.assertEqual(resumed.session_id, broken.session_id)
        self.assertIsNone(self.store.get(resumed.key + '_session'))
        self.assertEqual([item['id'] for item in self.store.messages_pending()], [row['id']])
        self.assertEqual(self.executor_replies(), [])
        self.assertEqual(self.executor_problems(), 2)

        self.scenario()
        fresh = await self.start()
        self.assertNotEqual(fresh.session_id, broken.session_id)
        await self.send(fresh, row)
        self.assertEqual(len(self.calls('session/new')), 2)
        self.assertIn('turn 1 model-b:low', self.executor_replies()[0])

    async def test_executor_error_on_the_replacement_session_stops_the_retry(self):
        self.scenario(upstream_error='⚠ ' + EXECUTOR_ERROR)
        row = self.row('Try the configured model')
        for _ in range(2):
            attempt = await self.start()
            await self.send(attempt, row)
            await settle(attempt.wait_closed())
        fresh = await self.start()
        await self.send(fresh, row)
        self.assertFalse(fresh.closed)
        self.assertEqual(self.store.messages_pending(), [])
        self.assertEqual(len(self.calls('session/prompt')), 3)
        self.assertEqual(self.executor_problems(), 3)
        replies = self.executor_replies()
        self.assertEqual(len(replies), 1)
        self.assertEqual(replies, [parent_replies.notice('antigravity', 'model_unavailable')])
        self.assertNotIn(EXECUTOR_ERROR, replies[0])
        failed = self.store.db.execute("SELECT detail FROM problems WHERE code='parent-turn-failed'").fetchall()
        self.assertEqual([row[0].split()[:2] for row in failed], [['provider=antigravity', 'code=model_unavailable']])

    async def test_executor_recovery_survives_reattach_before_retiring_the_old_host(self):
        self.scenario(upstream_error='⚠ ' + EXECUTOR_ERROR)
        row = self.row('Keep this request through a restart')
        broken = await self.start()
        await self.send(broken, row)
        await settle(broken.wait_closed())
        resumed = await self.start()
        with patch.object(resumed, 'relaunch'):
            await self.send(resumed, row)
            self.assertIsNone(self.store.get(resumed.key + '_session'))
            await resumed.detach()

        self.scenario()
        fresh = await self.start()
        self.assertNotEqual(fresh.host_id, resumed.host_id)
        self.assertNotEqual(fresh.session_id, resumed.session_id)
        self.assertEqual(len(self.calls('session/resume')), 1)
        self.assertEqual([item['id'] for item in self.store.messages_pending()], [row['id']])
        await self.send(fresh, row)
        self.assertEqual(len(self.executor_replies()), 1)
        self.assertIn('turn 1 model-b:low', self.executor_replies()[0])

    async def test_executor_error_quoted_in_normal_prose_is_delivered(self):
        replies = ['Heavy failed with: ' + EXECUTOR_ERROR, '⚠ ' + EXECUTOR_ERROR + '\nThis text is from Heavy.']
        for reply in replies:
            self.scenario(upstream_error=reply)
            session = await self.start()
            await self.send(session, self.row())
            self.assertFalse(session.rejected)
            await session.stop()
        self.assertEqual(self.executor_replies(), replies)
        self.assertEqual(self.executor_problems(), 0)

    async def capacity_attempt(self, service, session, row):
        self.assertTrue(await service.feed_once())
        await settle(service.feed_tasks[row['id']])
        await until(session.idle)
        self.assertIs(service.sessions['chat'], session)

    async def capacity_service(self):
        with self.store.db:
            self.store.put('group', 1)
        telegram = FakeTelegram()
        service = Service(self.store, telegram, self.runner, self.cwd)
        session = await service.start_session('chat')
        self.parents.append(session)
        return service, session, telegram

    async def test_capacity_retry_recovers_on_the_same_host_after_reattach(self):
        self.scenario(upstream_error=CAPACITY_WARNING, upstream_turns=[1, 2])
        service, session, telegram = await self.capacity_service()
        row = self.row()
        started = time.time()
        send = session.send

        async def late_receipt(*args, **kwargs):
            receipt = await send(*args, **kwargs)
            await until(session.idle)
            return receipt

        with patch('time.time', return_value=started) as clock, patch.object(session, 'send', late_receipt):
            await self.capacity_attempt(service, session, row)
            self.assertEqual([item['id'] for item in self.store.messages_pending()], [row['id']])
            self.assertFalse(await service.deliver_once())
            clock.return_value = started + 14
            self.assertFalse(await service.feed_once())

        host, native_session = session.host_id, session.session_id
        await session.detach()
        self.parents.remove(session)
        service = Service(self.store, telegram, self.runner, self.cwd)
        with patch('time.time', return_value=started + 14) as clock:
            resumed = await service.start_session('chat')
            self.parents.append(resumed)
            self.assertEqual((resumed.host_id, resumed.session_id), (host, native_session))
            await until(resumed.idle)
            self.assertFalse(await service.feed_once())
            clock.return_value = started + 15
            await self.capacity_attempt(service, resumed, row)
            self.assertFalse(await service.deliver_once())
            clock.return_value = started + 44
            self.assertFalse(await service.feed_once())
            with self.store.db:
                self.store.put('coordinator_account_retry_at', started + 105)
            sleeping = asyncio.Event()
            from coordinator.service import pause

            async def observe_pause(wake, seconds):
                sleeping.set()
                await pause(wake, seconds)

            with patch('coordinator.service.pause', observe_pause):
                feed = asyncio.create_task(service.feed())
                try:
                    await settle(sleeping.wait())
                    clock.return_value = started + 45
                    await until(self.executor_replies)
                finally:
                    feed.cancel()
                    await asyncio.gather(feed, return_exceptions=True)
            self.assertTrue(await service.deliver_once())
            self.assertEqual(len(telegram.sent), 1)
            self.assertIn('turn 3 model-b:low', telegram.sent[0]['text'])
            self.assertEqual(resumed.capacity_retry(), {})
            self.assertFalse(any(item['id'] == row['id'] for item in self.store.messages_pending()))
            self.assertEqual(self.executor_replies(), [telegram.sent[0]['text']])
            self.assertEqual(len(self.calls('session/new')), 1)
            self.assertEqual(self.calls('session/resume'), [])
            prompts = [call['message']['params'] for call in self.calls('session/prompt')
                       if ('message=%d kind=owner' % row['id']) in call['message']['params']['prompt'][0]['text']]
            self.assertEqual([prompt['sessionId'] for prompt in prompts], [native_session] * 3)

    async def test_capacity_retry_sends_one_notice_after_four_failures(self):
        self.scenario(upstream_error=CAPACITY_WARNING)
        service, session, telegram = await self.capacity_service()
        row = self.row()
        started = time.time()
        with patch('time.time', return_value=started) as clock:
            await self.capacity_attempt(service, session, row)
            for before, due in ((14, 15), (44, 45), (104, 105)):
                self.assertFalse(await service.deliver_once())
                clock.return_value = started + before
                self.assertFalse(await service.feed_once())
                clock.return_value = started + due
                await self.capacity_attempt(service, session, row)
            self.assertTrue(await service.deliver_once())
            self.assertFalse(await service.deliver_once())
            clock.return_value = started + 1000
            self.assertFalse(await service.feed_once())
            self.assertEqual(self.store.messages_pending(), [])
        self.assertEqual(len(self.calls('session/prompt')), 4)
        self.assertEqual(len(self.calls('session/new')), 1)
        self.assertEqual(self.calls('session/resume'), [])
        self.assertEqual(len(telegram.sent), 1)
        self.assertEqual(telegram.sent[0]['text'], parent_replies.notice('antigravity', 'overloaded'))
        diagnostics = self.store.db.execute("SELECT code,detail FROM problems WHERE area='coordinator' "
                                            "AND code!='antigravity-executor-error' ORDER BY id").fetchall()
        self.assertEqual([(code, detail.split()[1]) for code, detail in diagnostics],
                         [('antigravity-capacity-retry', 'attempt=1'), ('parent-turn-failed', 'code=overloaded')])

    async def test_disabling_a_chat_during_a_capacity_failure_keeps_the_retry_quiet(self):
        self.scenario(upstream_error=CAPACITY_WARNING)
        service, session, telegram = await self.capacity_service()
        row = self.row()
        apply_event = session._apply_event

        def disable_on_completion(event, replay=False):
            if event['type'] == 'turn.completed':
                with self.store.db:
                    self.store.db.execute("UPDATE topics SET enabled=0 WHERE id='chat'")
            apply_event(event, replay=replay)

        with patch.object(session, '_apply_event', disable_on_completion):
            await self.capacity_attempt(service, session, row)
        self.assertFalse(await service.deliver_once())
        self.assertEqual(telegram.sent, [])
        self.assertEqual([item['id'] for item in self.store.messages_pending()], [row['id']])
        self.assertEqual(len(self.calls('session/prompt')), 1)

    async def test_capacity_error_quoted_in_prose_reaches_telegram(self):
        reply = '⚠ The fetch logged "UNAVAILABLE (code 503): No capacity available" yesterday.'
        self.scenario(upstream_error=reply, upstream_thought=True)
        service, session, telegram = await self.capacity_service()
        await self.capacity_attempt(service, session, self.row())
        self.assertTrue(await service.deliver_once())
        self.assertEqual([item['text'] for item in telegram.sent], [reply])

    async def test_api_error_after_thinking_or_tools_sends_a_plain_notice_without_a_rerun(self):
        for count, work in enumerate(({'upstream_thought': True}, {'upstream_tool': True}), 1):
            with self.subTest(work=work):
                self.scenario(upstream_error=INVALID_ARGUMENT, **work)
                session = await self.start()
                await self.send(session, self.row())
                await session.stop()
                self.assertEqual(self.executor_replies(), [parent_replies.notice('antigravity', 'provider_error')] * count)
                self.assertEqual(len(self.calls('session/prompt')), count)
                self.assertEqual(self.store.messages_pending(), [])
        self.assertNotIn('INVALID_ARGUMENT', parent_replies.notice('antigravity', 'provider_error'))

    async def test_capacity_and_quota_errors_after_tools_never_rerun_the_turn(self):
        for banner, code in (('⚠ UNAVAILABLE (code 503): The service is currently unavailable.', 'overloaded'),
                             ('⚠ RESOURCE_EXHAUSTED (code 429): Resource has been exhausted.', 'quota_limited')):
            with self.subTest(code=code):
                self.scenario(upstream_error=banner, upstream_tool=True)
                session = await self.start()
                await self.send(session, self.row())
                await settle(session.stop())
                self.assertEqual(self.executor_replies()[-1], parent_replies.notice('antigravity', code))
                self.assertEqual(self.store.messages_pending(), [])
                self.assertIsNone(self.store.get('coordinator:chat_antigravity_capacity_retry'))
                self.assertEqual(self.store.get('coordinator:chat_lost') or [], [])
        self.assertEqual(len(self.calls('session/prompt')), 2)
        self.assertGreater(self.store.get('antigravity_account_blocks')['one'], time.time())

    async def test_api_error_after_telegram_send_stays_quiet(self):
        self.scenario(upstream_error=INVALID_ARGUMENT, upstream_tool=True)
        with self.store.db:
            self.store.put('owner', 1)
            self.store.put('group', 1)
        session = await self.start()
        apply_event = session._apply_event

        def send_first(event, replay=False):
            if event['type'] == 'turn.completed':
                sent = mcp.dispatch(self.store, {'method': 'tools/call', 'params': {
                    'name': 'telegram_send', 'arguments': {'topic': 'chat', 'text': 'Sent with tool'}}}, topic='chat')
                self.assertFalse(sent['isError'], sent)
            apply_event(event, replay=replay)

        with patch.object(session, '_apply_event', send_first):
            await self.send(session, self.row())
        self.assertEqual([row['text'] for row in self.store.db.execute(
            "SELECT text FROM outbox WHERE topic='chat' AND kind!='local-note' ORDER BY id")], ['Sent with tool'])
        self.assertIn('code=provider_error', self.store.db.execute(
            "SELECT detail FROM problems WHERE code='parent-turn-failed'").fetchone()[0])

    async def test_warning_written_by_the_agent_after_tools_reaches_telegram(self):
        self.scenario(upstream_error='⚠ Tests failed on shard 2.', upstream_tool=True)
        session = await self.start()
        await self.send(session, self.row())
        self.assertEqual(self.executor_replies(), ['⚠ Tests failed on shard 2.'])

    def executor_replies(self):
        return [row['text'] for row in self.store.db.execute("SELECT text FROM outbox WHERE topic='chat' "
                                                          "AND kind='parent-reply' ORDER BY id")]

    def executor_problems(self):
        return self.store.db.execute("SELECT count(*) FROM problems WHERE area='coordinator' "
                                     "AND code='antigravity-executor-error'").fetchone()[0]

    async def test_owner_image_instructions_name_view_file(self):
        session = await self.start()
        from coordinator.media import attachment_instructions
        text = attachment_instructions([{'mime': 'image/png', 'path': '/tmp/owner.png', 'size': 3}],
                                       coordinator=True, provider=session.provider)
        self.assertIn('Open each image with view_file', text)

    async def test_reattach_keeps_the_host_and_restart_resumes_the_session(self):
        entry = {'type': 'http', 'url': 'https://example.invalid/chat', 'headers': {'Authorization': 'Bearer chat-only'}}
        (self.home / '.claude.json').write_text(json.dumps({'mcpServers': {'notes': entry}}))
        self.store.put('chat_config:chat', {'mcp_servers': ['notes']})
        session = await self.start()
        sid, host = session.session_id, session.host_id
        await session.detach()
        again = await self.start()
        self.assertEqual((again.host_id, again.session_id), (host, sid))
        self.assertEqual(len(self.calls('session/new')), 1)
        await again.stop()
        resumed = await self.start()
        self.assertNotEqual(resumed.host_id, host)
        self.assertEqual(resumed.session_id, sid)
        resume = self.calls('session/resume')[-1]['message']['params']
        self.assertEqual(resume['sessionId'], sid)
        self.assertEqual(resume['mcpServers'][-1]['headers'], [{'name': 'Authorization', 'value': 'Bearer chat-only'}])
        self.assertIn('TORII_RULES_FOR_THIS_CHAT', resume['_meta']['antigravity']['systemPrompt']['append'])
        await self.send(resumed, self.row('After restart'))

    async def test_chat_memory_reaches_launch_and_edits_keep_host(self):
        index = self.store.directory / 'chats' / 'chat' / 'memory' / 'MEMORY.md'
        index.parent.mkdir(parents=True, exist_ok=True)
        index.write_text('[Notes](notes.md)\n')
        session = await self.start()
        params = self.calls('session/new')[0]['message']['params']
        prompt = params['_meta']['antigravity']['systemPrompt']['append']
        self.assertIn(f'Chat memory: {index.parent}\n', prompt)
        self.assertIn('Keep MEMORY.md at or below 40 lines.\nMEMORY.md:\n[Notes](notes.md)', prompt)
        await session.detach()
        self.parents.remove(session)
        index.write_text('[Edited](edited.md)\n')
        attached = await self.start()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertFalse(attached.outdated)

    async def test_changed_personal_rules_keep_the_host_and_reach_the_next_turn(self):
        from coordinator.policy import personal_path
        session = await self.start()
        host = session.host_id
        await session.detach()
        personal_path(self.store).write_text('- Use one worker.\n')
        again = await self.start()
        self.assertFalse(again.outdated)
        self.assertEqual(again.host_id, host)
        self.assertIsNone(again.usage_policy)
        await again.stop()

    async def test_changed_rules_relaunch_on_the_same_session(self):
        session = await self.start()
        sid = session.session_id
        await session.detach()
        again = await self.start('CHANGED_RULES')
        self.assertTrue(again.outdated)
        await settle(again.wait_closed())
        resumed = await self.start('CHANGED_RULES')
        self.assertEqual(resumed.session_id, sid)
        self.assertIn('CHANGED_RULES', self.calls('session/resume')[-1]['message']['params']['_meta']['antigravity'][
            'systemPrompt']['append'])

    async def test_quota_refusal_holds_the_account_and_settles_the_turn(self):
        self.scenario(quota=True)
        session = await self.start()
        row = self.row('Out of usage')
        prompt = await Service(self.store, None, self.runner, self.cwd)._prepare_message(row, session)
        self.store.message_sending(row['id'])
        self.assertEqual(await session.send(message_uuid(row['id']), prompt, row_id=row['id']), 'received')
        await settle(session.wait_closed())
        self.assertGreater(self.store.get('antigravity_account_blocks')['one'], time.time())
        self.assertTrue(antigravity_parent.out(self.store, 'coordinator:chat'))
        callback = self.store.db.execute("SELECT text FROM messages WHERE topic='chat' AND kind='callback'").fetchone()
        self.assertIn('message=%d' % row['id'], callback['text'])
        with self.assertRaises(AccountsUnavailable) as raised:
            await self.start()
        self.assertEqual(raised.exception.provider, 'antigravity')

    async def test_an_owner_message_the_agent_read_before_its_host_died_is_not_sent_again(self):
        service = Service(self.store, None, self.runner, self.cwd)
        session = await service.start_session('chat')
        self.parents.append(session)
        protocol = session.protocol
        original = protocol.write

        async def write(event, *rest):
            await original(event, *rest)
            if event.get('method') == 'session/prompt' and 'read-then-crash' in json.dumps(event):
                protocol.disconnect()
                asyncio.ensure_future(session.process.stop())

        protocol.write = write
        row = self.row('read-then-crash')
        await service.feed_once()
        await settle(session.wait_closed())
        for _ in range(10):
            await service.feed_once()
            await asyncio.sleep(.1)
        self.parents.extend(service.sessions.values())
        prompts = [call for call in self.calls('session/prompt') if 'read-then-crash' in json.dumps(call)]
        self.assertEqual(len(prompts), 1)
        callback, = self.store.db.execute("SELECT text FROM messages WHERE topic='chat' AND kind='callback'")
        self.assertIn('message=%d' % row['id'], callback['text'])

    async def test_billed_quota_banner_holds_the_account_instead_of_echoing(self):
        self.scenario(upstream_error=QUOTA_WARNING, upstream_usage={'totalTokens': 12, 'outputTokens': 4})
        session = await self.start()
        row = self.row('Out of usage with token counts')
        await self.send(session, row)
        await settle(session.wait_closed())
        self.assertGreater(self.store.get('antigravity_account_blocks')['one'], time.time())
        self.assertEqual(self.executor_replies(), [])
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM problems WHERE code='parent-turn-failed'").fetchone())

    async def test_auth_banner_signs_the_account_out_and_relaunches(self):
        self.scenario(upstream_error='⚠ UNAUTHENTICATED (code 401): Request had invalid authentication credentials.',
                      upstream_usage={'totalTokens': 3})
        session = await self.start()
        row = self.row('Signed out upstream')
        await self.send(session, row)
        await settle(session.wait_closed())
        self.assertFalse(antigravity_accounts.AntigravityBroker(self.store).signed_in('one'))
        self.assertEqual(self.executor_replies(), [])
        with self.assertRaises(AccountsUnavailable):
            await self.start()

    async def test_executor_error_rereads_the_model_list_once_before_the_next_host(self):
        self.scenario(upstream_error='⚠ failed to construct executor: invalid model config')
        broken = await self.start()
        await self.send(broken, self.row('Use the renamed model'))
        await settle(broken.wait_closed())
        self.scenario(models=[('model-a', 'Model A')])
        read = antigravity_accounts.read_models
        with patch.object(antigravity_accounts, 'read_models', side_effect=read) as checks:
            for _ in range(2):
                with self.assertRaises(AccountsUnavailable):
                    await self.start()
        self.assertEqual(checks.call_count, 1)
        self.assertEqual(antigravity_accounts.offered(self.store, 'one'), {'model-a'})
        self.assertEqual(self.executor_replies(), [])

    async def test_account_switch_starts_a_new_session(self):
        session = await self.start()
        await session.stop()
        self.store.put('coordinator:chat_antigravity', dict(self.store.get('coordinator:chat_antigravity'), account='gone'))
        with patch.object(antigravity_parent, 'account', return_value='one'):
            fresh = await self.start()
        self.assertNotEqual(fresh.session_id, session.session_id)
        self.assertEqual(len(self.calls('session/new')), 2)
        self.assertEqual(fresh.switch['to'], 'antigravity')



class StreamTests(ParentCase):
    def setUp(self):
        super().setUp()
        self.assertTrue(self.pick(model='model-b-low').ok)
        written = asyncio.Event()
        written.set()
        started, confirmed, read = AcpParentSession._prompt_started, AcpParentSession._prompt_written, HostClient.next_event

        def prompt_started(session, turn, wires):
            written.clear()
            return started(session, turn, wires)

        def prompt_written(session, turn, wires):
            try:
                return confirmed(session, turn, wires)
            finally:
                written.set()

        async def next_event(client):
            event = await read(client)
            await written.wait()
            return event

        for name, replacement in (('_prompt_started', prompt_started), ('_prompt_written', prompt_written)):
            patched = patch.object(AcpParentSession, name, replacement)
            patched.start()
            self.addCleanup(patched.stop)
        patched = patch.object(HostClient, 'next_event', next_event)
        patched.start()
        self.addCleanup(patched.stop)

    async def start_observed(self, observer):
        session = await parent.start(self.store, self.runner, self.cwd, 'claude-opus-5-5', 'TORII_RULES_FOR_THIS_CHAT',
                                     topic='chat', observer=observer)
        self.parents.append(session)
        return session

    async def submit(self, session, row):
        prompt = await Service(self.store, None, self.runner, self.cwd)._prepare_message(row, session)
        self.store.message_sending(row['id'])
        receipt = await session.send(message_uuid(row['id']), prompt, row_id=row['id'])
        self.store.message_delivered(row['id'], receipt)
        self.assertEqual(receipt, 'received')

    def streams(self):
        return [(saved['turn'], json.loads(saved['members']), saved['reply_to'], saved['decision'])
                for saved in self.store.db.execute('SELECT * FROM parent_streams ORDER BY created, rowid')]

    def parent_replies(self):
        return [item['text'] for item in self.store.db.execute(
            "SELECT text FROM outbox WHERE topic='chat' AND kind='parent-reply' ORDER BY id")]

    def feed(self, session, kind, text=None, **fields):
        update = {'sessionUpdate': kind, **fields}
        if text is not None:
            update['content'] = {'type': 'text', 'text': text}
        raw = {'jsonrpc': '2.0', 'method': 'session/update',
               'params': {'sessionId': session.session_id, 'update': update}}
        event = session.stream.acp(session.protocol, raw)
        if event is not None:
            session._apply_event(event)

    async def held_turn(self, observer):
        self.scenario(hold=True)
        session = await self.start_observed(observer)
        row = self.row('Answer me')
        await self.submit(session, row)
        await until(lambda: len(observer.calls) >= 2, 'the held turn to stream')
        return session, row

    async def test_stream_opens_on_the_written_prompt_and_streams_the_answer_text(self):
        observed = Observed()
        self.scenario(hold=True)
        session = await self.start_observed(observed)
        self.assertEqual((observed.calls, self.streams()), ([], []))
        row = self.row('Answer me')
        await self.submit(session, row)
        turn = str(self.calls('session/prompt')[-1]['message']['id'])
        self.assertEqual(self.streams(), [(turn, [row['id']], row['id'] + 100, 'active')])
        await until(lambda: len(observed.calls) >= 2)
        tool, answer = observed.events()
        self.assertEqual((tool, answer.item_id), (Progress(Activity.TOOL), '1'))
        self.assertTrue(answer.snapshot.startswith('turn 1 model-b:low '))
        self.assertEqual({(ref.host, ref.turn) for ref, event in observed.calls}, {(session.host_id, turn)})
        (self.binary.parent / 'release').touch()
        await until(session.idle)
        self.assertEqual(self.parent_replies(), [answer.snapshot])
        self.assertEqual(self.streams(), [(turn, [row['id']], row['id'] + 100, 'sealed')])
        self.assertEqual(len(observed.calls), 2)

    async def test_a_tool_call_or_thought_starts_a_new_answer_segment_that_is_not_appended_to_the_old_one(self):
        observed = Observed()
        session, row = await self.held_turn(observed)
        first = observed.events()[1].snapshot
        self.feed(session, 'agent_thought_chunk', 'PRIVATE-THOUGHT')
        self.feed(session, 'agent_message_chunk', 'Next ')
        self.feed(session, 'agent_message_chunk', 'bit')
        self.feed(session, 'tool_call_update', toolCallId='call', title='PRIVATE-TITLE', status='completed')
        self.assertEqual(observed.events()[1:], [
            Answer('1', first), Progress(Activity.THINKING), Answer('2', 'Next '), Answer('2', 'Next bit'),
            Progress(Activity.TOOL)])
        self.assertNotIn('PRIVATE', repr(observed.calls))
        (self.binary.parent / 'release').touch()
        await until(session.idle)
        self.assertEqual(len(observed.calls), 6)

    async def test_an_observer_that_raises_turns_the_preview_off_and_leaves_the_reply_unchanged(self):
        observed = Observed(fail=True)
        self.scenario()
        session = await self.start_observed(observed)
        row = self.row('Answer me')
        await self.submit(session, row)
        await until(session.idle)
        self.assertEqual(len(observed.calls), 1)
        self.assertEqual(len(self.parent_replies()), 1)
        self.assertTrue(self.parent_replies()[0].startswith('turn 1 model-b:low '))
        self.assertEqual(self.store.messages_pending(), [])
        self.assertEqual([saved[3] for saved in self.streams()], ['sealed'])
        self.assertIsNone(self.store.db.execute('SELECT turn_started FROM messages WHERE id=?',
                                                (row['id'],)).fetchone()[0])

    async def test_the_reply_with_an_observer_equals_the_reply_without_one(self):
        replies = {}
        for name, observer in (('without', None), ('with', Observed())):
            with self.subTest(observer=name):
                self.scenario(report='closing report')
                earlier = len(self.parent_replies())
                session = await self.start_observed(observer)
                await self.submit(session, self.row('Answer me'))
                await until(session.idle)
                replies[name] = self.parent_replies()[earlier:]
                await session.stop()
        self.assertEqual(len(replies['without']), 1)
        replies['without'] = [re.sub(r'message=\d+', 'message=N', text) for text in replies['without']]
        self.assertEqual([re.sub(r'message=\d+', 'message=N', text) for text in replies['with']], replies['without'])
        self.assertIn('closing report', replies['with'][0])

    async def test_capacity_retries_leave_no_active_generation_behind(self):
        self.scenario(upstream_error=CAPACITY_WARNING, upstream_turns=[1, 2])
        with self.store.db:
            self.store.put('group', 1)
        service = Service(self.store, FakeTelegram(), self.runner, self.cwd)
        service.stream_observer = Observed()
        session = await service.start_session('chat')
        self.parents.append(session)
        row = self.row()
        started = time.time()
        with patch('time.time', return_value=started) as clock:
            for offset in (0, 15, 45):
                clock.return_value = started + offset
                await SessionTests.capacity_attempt(self, service, session, row)
        self.assertEqual(len(self.parent_replies()), 1)
        self.assertEqual([saved[3] for saved in self.streams()], ['sealed'] * len(self.streams()))
        self.assertGreater(len(self.streams()), 1)

    async def test_executor_retry_seals_the_old_stream_before_relaunch(self):
        self.scenario(upstream_error='⚠ ' + EXECUTOR_ERROR)
        service = Service(self.store, None, self.runner, self.cwd)
        service.stream_observer = Observed()
        broken = await service.start_session('chat')
        self.parents.append(broken)
        service.last_turn['chat'] = time.monotonic()
        row = self.row('Answer after a host restart')
        await service.feed_once()
        await settle(broken.wait_closed())
        self.assertEqual([item['id'] for item in self.store.messages_pending()], [row['id']])
        self.assertEqual([saved[3] for saved in self.streams()], ['sealed'])
        self.scenario()
        await service.feed_once()
        resumed = service.sessions['chat']
        self.parents.append(resumed)
        self.assertNotEqual(resumed.host_id, broken.host_id)
        self.assertEqual(resumed.session_id, broken.session_id)
        await until(self.parent_replies)
        self.assertEqual(len(self.parent_replies()), 1)
        self.assertEqual([saved[3] for saved in self.streams()], ['sealed', 'sealed'])

    async def test_detach_keeps_an_active_antigravity_stream_until_the_host_finishes(self):
        observed = Observed()
        session, row = await self.held_turn(observed)
        self.assertEqual([saved[3] for saved in self.streams()], ['active'])
        await session.detach()
        self.parents.remove(session)
        self.assertEqual([saved[3] for saved in self.streams()], ['active'])
        attached = await self.start_observed(Observed())
        self.assertEqual(attached.host_id, session.host_id)
        (self.binary.parent / 'release').touch()
        await until(attached.idle)
        self.assertEqual(len(self.parent_replies()), 1)
        self.assertEqual([saved[3] for saved in self.streams()], ['sealed'])

    async def test_a_sealed_turn_sends_later_events_to_no_observer(self):
        observed = Observed()
        session, row = await self.held_turn(observed)
        (self.binary.parent / 'release').touch()
        await until(session.idle)
        self.assertEqual([saved[3] for saved in self.streams()], ['sealed'])
        before = list(observed.calls)
        self.feed(session, 'agent_message_chunk', 'late text')
        self.feed(session, 'tool_call', toolCallId='call', title='late', status='pending')
        self.assertEqual(observed.calls, before)

    async def test_replayed_history_after_a_reattach_reaches_no_observer_and_registers_nothing(self):
        self.scenario(hold=True)
        session = await self.start()
        row = self.row('Answer me')
        await self.submit(session, row)
        await until(lambda: self.calls('session/prompt'))
        await session.detach()
        self.parents.remove(session)
        observed = Observed()
        attached = await self.start_observed(observed)
        self.assertEqual(attached.host_id, session.host_id)
        self.assertEqual((observed.calls, self.streams()), ([], []))
        (self.binary.parent / 'release').touch()
        await until(attached.idle)
        self.assertEqual((observed.calls, self.streams()), ([], []))
        self.assertEqual(len(self.parent_replies()), 1)

    async def test_a_queued_steer_registers_nothing_until_its_own_prompt_is_written(self):
        observed = Observed()
        session, first = await self.held_turn(observed)
        first_turn = self.streams()[0][0]
        second = self.row('second ask')
        await self.submit(session, second)
        self.assertEqual([wire for wire, text in session.protocol.queued], [str(second['id'])])
        self.assertEqual(len(self.streams()), 1)
        self.assertEqual({ref.turn for ref, event in observed.calls}, {first_turn})
        (self.binary.parent / 'release').touch()
        await until(lambda: len(self.streams()) == 2 and session.idle())
        (turn_one, members_one, _, sealed_one), (turn_two, members_two, reply_to, sealed_two) = self.streams()
        self.assertEqual((turn_one, members_one, sealed_one), (first_turn, [first['id']], 'sealed'))
        self.assertNotEqual(turn_two, first_turn)
        self.assertEqual((members_two, reply_to, sealed_two), ([second['id']], second['id'] + 100, 'sealed'))
        refs = [ref.turn for ref, event in observed.calls]
        self.assertEqual(refs, sorted(refs, key=[first_turn, turn_two].index))
        self.assertIn(turn_two, refs)


class StopTests(StopChecks, ParentCase):
    def setUp(self):
        super().setUp()
        self.assertTrue(self.pick(model='model-b-low').ok)
        self.results = None
        written = asyncio.Event()
        written.set()
        started, confirmed, read = AcpParentSession._prompt_started, AcpParentSession._prompt_written, HostClient.next_event

        def prompt_started(session, turn, wires):
            written.clear()
            return started(session, turn, wires)

        def prompt_written(session, turn, wires):
            try:
                return confirmed(session, turn, wires)
            finally:
                written.set()

        async def next_event(client):
            event = await read(client)
            await written.wait()
            if self.results is not None and event is not None and 'stopReason' in (json.loads(event).get('result') or {}):
                await self.results.wait()
            return event

        for target, name, replacement in ((AcpParentSession, '_prompt_started', prompt_started),
                                          (AcpParentSession, '_prompt_written', prompt_written),
                                          (HostClient, 'next_event', next_event)):
            patched = patch.object(target, name, replacement)
            patched.start()
            self.addCleanup(patched.stop)

    async def start_observed(self):
        session = await parent.start(self.store, self.runner, self.cwd, 'claude-opus-5-5', 'TORII_RULES_FOR_THIS_CHAT',
                                     topic='chat', observer=Observed())
        self.parents.append(session)
        return session

    async def submit(self, session, row):
        await StreamTests.submit(self, session, row)

    async def held(self, text='Answer me', **options):
        self.scenario(hold=True, **options)
        session = await self.start_observed()
        row = self.row(text)
        await self.submit(session, row)
        await self.opened(row)
        return session, row

    async def assert_answers_next(self, session, row, host):
        self.assertEqual((session.closed, session.rejected, session.host_id), (False, False, host))
        self.assertIsNone(session.process.returncode)
        (self.binary.parent / 'release').touch()
        await until(lambda: self.stream_of(row) is not None and session.idle(), 'the next prompt to finish')
        answer, = self.answers()
        self.assertTrue(answer.startswith('turn 2 model-b:low '), answer)
        self.assertEqual(self.stream_of(row)['decision'], 'sealed')
        self.assertTrue(parent_state.owner_replied(self.store, 'chat', self.owner_row(row)))

    async def test_a_stopped_text_turn_settles_once_and_the_queued_owner_message_gets_its_answer(self):
        session, first = await self.held('first ask', no_tool=True)
        second = self.row('second ask')
        await self.submit(session, second)
        self.assertIsNone(self.stream_of(second))
        found = await self.stop(session, first)
        self.assert_cancelled_once(session, found)
        self.assert_stopped(session, first)
        await self.assert_answers_next(session, second, found.host)
        self.assertEqual((len(self.cancels()), len(self.stop_receipts())), (1, 1))
        self.assertFalse(parent_state.owner_replied(self.store, 'chat', self.owner_row(first)))

    async def test_a_stopped_tool_turn_clears_its_reaction_and_the_next_owner_message_gets_its_answer(self):
        session, first = await self.held(tool='Run mcp_torii_workers_spawn')
        await until(lambda: self.owner_row(first)['reaction_desired'] == '👀', 'the tool reaction')
        found = await self.stop(session, first)
        self.assert_cancelled_once(session, found)
        self.assert_stopped(session, first)
        second = self.row('next ask')
        await self.submit(session, second)
        await self.assert_answers_next(session, second, found.host)

    async def test_a_prompt_that_ends_before_the_cancel_is_answered_and_its_successor_gets_no_cancel(self):
        session, first = await self.held('first ask')
        found = stream_stops.request(self.store, self.stream_of(first)['turn_id'], 'owner')
        self.assertIsNotNone(found)
        second = self.row('second ask')
        await self.submit(session, second)
        (self.binary.parent / 'release').touch()
        await until(lambda: self.stream_of(second) is not None and session.idle(), 'both prompts to finish')
        self.assertFalse(await settle(stream_stops.dispatch(session)))
        self.assertIsNone(stream_stops.request(self.store, found.turn_id, 'owner'))
        self.assertEqual(len(self.answers()), 2)
        self.assertEqual([self.stream_of(row)['decision'] for row in (first, second)], ['sealed', 'sealed'])
        self.assertEqual((self.cancels(), self.stop_receipts()), ([], []))
        self.assertTrue(parent_state.owner_replied(self.store, 'chat', self.owner_row(first)))

    async def assert_failed_prompt_settles_stopped(self, banner, moves=False):
        self.results = asyncio.Event()
        self.scenario(upstream_error=banner, upstream_turns=[1])
        session = await self.start_observed()
        host = session.host_id
        row = self.row('first ask')
        await self.submit(session, row)
        found = stream_stops.request(self.store, (await self.opened(row))['turn_id'], 'owner')
        self.assertTrue(await settle(stream_stops.dispatch(session)))
        self.results.set()
        await until(lambda: self.stream_of(row)['decision'] == 'stopped', 'the stop to settle')
        await until(session.idle)
        self.assert_cancelled_once(session, found)
        self.assert_stopped(session, row)
        for suffix in ('_antigravity_executor_retry', '_antigravity_capacity_retry'):
            self.assertIsNone(self.store.get(session.key + suffix))
        self.assertEqual(len(self.calls('session/prompt')), 1)
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM messages WHERE kind='callback'").fetchone())
        if moves:
            await until(lambda: session.rejected, 'the account to move off its quota')
            self.assertEqual(self.store.messages_pending(), [])
            return
        second = self.row('next ask')
        await self.submit(session, second)
        await self.assert_answers_next(session, second, host)
        self.assertEqual(len(self.calls('session/new')), 1)

    async def test_a_stopping_turn_whose_prompt_ends_in_an_executor_error_is_not_retried(self):
        await self.assert_failed_prompt_settles_stopped('⚠ ' + EXECUTOR_ERROR)

    async def test_a_stopping_turn_whose_prompt_ends_in_a_capacity_error_is_not_retried(self):
        await self.assert_failed_prompt_settles_stopped(CAPACITY_WARNING)

    async def test_a_stopping_turn_whose_prompt_ends_in_a_quota_error_is_not_requeued_and_its_account_moves(self):
        await self.assert_failed_prompt_settles_stopped(QUOTA_WARNING, moves=True)

    async def test_two_dispatches_of_one_stop_write_one_cancel(self):
        session, row = await self.held()
        found = stream_stops.request(self.store, self.stream_of(row)['turn_id'], 'owner')
        self.assertIsNone(stream_stops.request(self.store, found.turn_id, 'owner'))
        written = await settle(asyncio.gather(stream_stops.dispatch(session), stream_stops.dispatch(session)))
        self.assertEqual(sorted(written), [False, True])
        await until(lambda: self.stream_of(row)['decision'] == 'stopped', 'the stop to settle')
        self.assertFalse(await settle(stream_stops.dispatch(session)))
        self.assert_cancelled_once(session, found)
        self.assert_stopped(session, row)

    async def test_a_host_that_exits_while_its_turn_is_stopping_closes_the_turn_without_replay(self):
        session, row = await self.held()
        self.assertIsNotNone(stream_stops.request(self.store, self.stream_of(row)['turn_id'], 'owner'))
        await session.process.stop()
        await settle(session.wait_closed())
        self.assertEqual(self.cancels(), [])
        self.assert_stopped(session, row, stream_stops.ENDED)
        self.assertEqual(len(self.calls('session/prompt')), 1)


    async def test_a_reattach_after_the_stop_settled_keeps_the_session_for_the_next_message(self):
        session, row = await self.held(no_tool=True)
        found = await self.stop(session, row)
        self.assert_stopped(session, row)
        await session.detach()
        self.parents.remove(session)
        attached = await self.start_observed()
        self.assertEqual(attached.host_id, found.host)
        second = self.row('second')
        await self.submit(attached, second)
        await self.assert_answers_next(attached, second, found.host)
        self.assertEqual(self.stop_receipts(), [(stream_stops.RECEIPT, None, None)])


class HomeTests(ParentCase):
    def pick_home(self, **params):
        with self.store.db:
            return control_api.call(self.store, 'model.parent', {'topic': 'home', 'provider': 'antigravity', **params})

    async def start_home(self):
        session = await parent.start(self.store, self.runner, self.cwd, 'claude-opus-5-5', 'HOME_RULES', topic='home')
        if getattr(session, 'protocol', None) is not None:
            self.parents.append(session)
        return session

    def claude(self):
        started = []

        async def fake(store, runner, cwd, model, instructions, **kwargs):
            started.append(model)
            return SimpleNamespace(provider='claude', host_id='claude-host', model=model)
        return started, patch.object(parent.CoordinatorSession, 'start', fake)

    async def test_home_chat_and_the_default_accept_antigravity(self):
        result = self.pick_home()
        self.assertTrue(result.ok, result.text)
        with self.store.db:
            default = control_api.call(self.store, 'model.parent', {'provider': 'antigravity'})
        self.assertTrue(default.ok, default.text)
        self.assertEqual(self.store.get('parent_selection'), {'provider': 'antigravity', 'model': 'model-a'})
        session = await self.start_home()
        self.assertEqual((session.provider, session.key, session.model), ('antigravity', 'coordinator', 'model-a'))
        self.assertIn('--topic=home', self.calls('session/new')[0]['message']['params']['mcpServers'][0]['args'])

    async def test_failed_home_start_runs_on_default_claude_until_antigravity_is_back(self):
        self.assertTrue(self.pick_home().ok)
        (self.account / 'signed-in').unlink()
        started, fake = self.claude()
        with fake, patch.object(AccountBroker, 'select', return_value='c'):
            session = await self.start_home()
            self.assertEqual(session.provider, 'claude')
            self.assertEqual(started, ['claude-opus-5-5'])
            self.assertEqual(self.store.get('coordinator_start_failed')['provider'], 'antigravity')
            self.assertTrue(parent_state.provider_out(self.store, 'coordinator', 'antigravity'))
            self.assertTrue(parent.available(self.store, AccountBroker(self.store),
                                             SimpleNamespace(parent_account=lambda model=None: None), key='coordinator'))
            claude = SimpleNamespace(provider='claude', store=self.store, key='coordinator', model=started[0])
            self.store.put('coordinator_host', {'provider': 'claude', 'picked': True,
                                                'effort': parent_state.effective_agent(self.store, 'coordinator', 'claude')['effort']})
            self.store.put('coordinator_selection_revision', self.store.get('coordinator_selection')['revision'])
            self.assertFalse(parent_state.selection_changed(claude))
            failed = self.store.get('coordinator_start_failed')
            self.store.put('coordinator_start_failed', dict(failed, until=time.time() - 1))
            self.store.put('coordinator_host', None)
            (self.account / 'signed-in').write_text('fixture\n')
            self.assertFalse(parent_state.provider_out(self.store, 'coordinator', 'antigravity'))
            self.assertTrue(parent_state.selection_changed(claude))
            back = await self.start_home()
        self.assertEqual(back.provider, 'antigravity')
        self.assertIsNone(self.store.get('coordinator_start_failed'))
        self.assertEqual(back.switch['to'], 'antigravity')

    async def test_a_chat_out_of_usage_runs_on_the_next_agent_of_its_queue(self):
        self.assertTrue(self.pick().ok)
        self.store.put('antigravity_account_blocks', {'one': time.time() + 3600})
        started, fake = self.claude()
        with fake, patch.object(AccountBroker, 'select', return_value='c'):
            session = await parent.start(self.store, self.runner, self.cwd, 'claude-opus-5-5', 'RULES', topic='chat')
        self.assertEqual((session.provider, started), ('claude', ['claude-opus-5-5']))

    async def test_individual_quota_warning_retries_the_owner_message_on_the_next_agent(self):
        binary = self.root / 'claude'
        binary.write_text(FAKE_CLAUDE)
        binary.chmod(0o700)
        profile = self.root / 'claude-profile'
        profile.mkdir()
        before = time.time()
        self.store.put('accounts', {'c': {'config_dir': str(profile), 'enabled': True}})
        self.store.put('account_status', {'c': {
            'identity': {'logged_in': True, 'email': 'claude@example.invalid'}, 'observed_at': before,
            'usage': {'five_hour': {'utilization': 10}, 'seven_day': {'utilization': 10}}}})
        self.runner.binaries['claude'] = str(binary)
        self.assertTrue(self.pick().ok)
        self.scenario(upstream_error=QUOTA_WARNING)
        session = await self.start()
        self.assertEqual(session.provider, 'antigravity')
        service = Service(self.store, None, self.runner, self.cwd)
        service.sessions['chat'] = session
        service.last_turn['chat'] = time.monotonic()
        row = self.row('Please answer this message')
        await service.feed_once()
        await settle(next(iter(service.feed_tasks.values())))
        await until(lambda: session.rejected or session.idle())

        def replies():
            return self.store.db.execute(
                "SELECT text,reply_to FROM outbox WHERE topic='chat' AND kind='parent-reply'").fetchall()

        self.assertEqual([item['text'] for item in replies()], [])
        await settle(session.wait_closed())
        reset = antigravity_accounts.AntigravityBroker(self.store).limited_until('one')
        self.assertGreaterEqual(reset, before + QUOTA_RESET_SECONDS)
        self.assertLessEqual(reset, time.time() + QUOTA_RESET_SECONDS)

        await service.feed_once()
        fallback = service.sessions['chat']
        self.parents.append(fallback)
        self.assertEqual(fallback.provider, 'claude')
        await until(replies)
        reply, = replies()
        self.assertEqual(reply['reply_to'], row['id'] + 100)
        self.assertIn(row['text'], reply['text'])
        self.assertNotIn(QUOTA_WARNING, reply['text'])

    async def test_a_crash_as_a_quota_refusal_is_recorded_leaves_the_message_refused_and_announced(self):
        class Crash(BaseException):
            pass

        def crash(*args):
            raise Crash()

        self.assertTrue(self.pick().ok)
        self.scenario(upstream_error=QUOTA_WARNING)
        session = await self.start()
        service = Service(self.store, None, self.runner, self.cwd)
        service.sessions['chat'] = session
        service.last_turn['chat'] = time.monotonic()
        row = self.row('Please answer this message')
        with patch.object(parent_state, 'refuse_turn', crash), patch.object(session, 'relaunch'):
            await service.feed_once()
            await settle(next(iter(service.feed_tasks.values())))
            await asyncio.sleep(1)
            await session.detach()
        self.parents.remove(session)
        again = Service(self.store, None, self.runner, self.cwd)
        try:
            again.sessions['chat'] = await self.start()
        except RuntimeError:
            with self.store.db:
                self.store.put('antigravity_account_blocks', {})
            again.sessions['chat'] = await self.start()
        again.last_turn['chat'] = time.monotonic()
        for _ in range(15):
            await again.feed_once()
            await asyncio.sleep(0.2)
        self.parents.extend(again.sessions.values())
        receipt, = self.store.db.execute('SELECT receipt FROM messages WHERE id=?', (row['id'],)).fetchone()
        self.assertEqual(receipt, 'refused')
        notice, = self.store.db.execute("SELECT text FROM outbox WHERE kind='report'").fetchone()
        self.assertIn('This chat is paused', notice)

    async def test_home_pause_says_no_other_agent_can_take_it(self):
        self.assertTrue(self.pick_home().ok)
        self.store.put('antigravity_account_blocks', {'one': time.time() + 3600})
        with patch.object(AccountBroker, 'select', return_value=None):
            with self.assertRaises(AccountsUnavailable) as raised:
                await self.start_home()
        Service(self.store, None, self.runner, self.cwd).pause_parent('home', raised.exception)
        text = self.store.get('coordinator_selection_notice')['text']
        self.assertIn('No other agent of its queue can take it now.', text)
        self.assertNotIn('fallback', text)

    async def test_a_chat_pauses_when_no_agent_of_its_queue_can_run(self):
        self.assertTrue(self.pick().ok)
        self.store.put('antigravity_account_blocks', {'one': time.time() + 3600})
        with patch.object(AccountBroker, 'select', return_value=None):
            with self.assertRaises(AccountsUnavailable) as raised:
                await self.start()
        self.assertEqual(raised.exception.provider, 'antigravity')


if __name__ == '__main__':
    unittest.main()
