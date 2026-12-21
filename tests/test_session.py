import asyncio
from contextlib import AsyncExitStack
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch
import uuid

from coordinator import control_api, parent_replies, parent_state, stream_stops
from coordinator.host import HostClient
from coordinator.parent_streams import Activity, Answer, Progress, TurnRef
from coordinator.policy import chat_policy
from coordinator.providers import ProviderRunner
from coordinator.service import Service
from coordinator.parent_state import (ATTACHMENTS_LEFT_OUT, LOST_TURN, RESTART_MESSAGE_CHARS, RESTART_MESSAGE_HEAD,
                                      RESTART_MESSAGES, UNSEEN_TURN)
from coordinator.session import CoordinatorSession, message_tag, message_uuid, transcript_receipts
from coordinator.store import Store
from coordinator.worker_hooks import claude_hooks
from tests.mcp_authority_support import check_parent_authority
from tests.support import left_open, plain, read_jsonl, restart_work_rows, settle, stop_test_hosts, until


MEMORY_NOTE = ('\nKeep your memory index at or below 40 lines. If it exceeds 40 lines, '
               'trim the index without deleting memory notes.\n')


def lost_note(message, *rows):
    return '[topic=home name="Home" message=%d kind=callback] ' % message + LOST_TURN % ', '.join(
        'message=%d' % row for row in rows)


class McpConfigTests(unittest.TestCase):
    def test_coordinator_config_keeps_launch_fields_without_server_always_load(self):
        with tempfile.TemporaryDirectory() as root:
            store = Store(Path(root) / 'state')
            self.addCleanup(store.close)
            path = CoordinatorSession.write_mcp_config(store)
            self.assertEqual(path, store.directory / 'coordinator-mcp.json')
            self.assertEqual(json.loads(path.read_text()), {'mcpServers': {'torii': {
                'command': sys.executable,
                'args': [str(Path(__file__).resolve().parents[1] / 'scripts' / 'torii-cli.py'), '--state-dir', str(store.directory), 'mcp'],
                'env': {'PYTHONPATH': str(Path(__file__).resolve().parents[1])}}}})


class CoordinatorSessionTestsSupport:
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(stop_test_hosts, self.root)
        home = self.root / 'torii-home'
        home.mkdir()
        (home / '.claude.json').write_text(json.dumps({'mcpServers': {
            name: {'type': 'http', 'url': 'http://127.0.0.1:1/' + name, 'headers': {}}
            for name in ('example-mcp', 'other-mcp')}}))
        environment = patch.dict(os.environ, {'HOME': str(home)})
        environment.start()
        self.addCleanup(environment.stop)
        overrides = self.root / 'local-overrides.json'
        overrides.write_text('{}')
        selection = patch('coordinator.accounts.LOCAL_OVERRIDES_PATH', overrides)
        selection.start()
        self.addCleanup(selection.stop)
        self.binary = self.root / 'claude'
        self.binary.write_text('''#!/usr/bin/env python3
import json,os,sys,time
from pathlib import Path

root=Path(__file__).parent
sid=sys.argv[sys.argv.index('--session-id')+1] if '--session-id' in sys.argv else sys.argv[sys.argv.index('--resume')+1]
sid=Path(sid).stem if '/' in sid else sid
profile=os.environ.get('CLAUDE_CONFIG_DIR')
resume=sys.argv[sys.argv.index('--resume')+1] if '--resume' in sys.argv else None
transcript=Path(resume) if resume and '/' in resume else (Path(profile)/'projects'/'test'/(sid+'.jsonl') if profile else None)
if profile and ('--session-id' in sys.argv or '/' not in resume):
    transcript.parent.mkdir(parents=True,exist_ok=True)
    transcript.touch()
seen=set(json.loads(line)['uuid'] for line in transcript.read_text().splitlines() if line.strip()) if transcript and transcript.exists() else set()
with (root/'launches.jsonl').open('a') as log:
    log.write(json.dumps({'argv':sys.argv[1:],'pid':os.getpid(),'profile':profile})+'\\n')
if '--resume' in sys.argv and (root/'resume-fails').exists():
    sys.stdin.readline()
    time.sleep(.5)
    sys.exit(1)
if '--resume' in sys.argv and (root/'resume-crashes').exists():
    for line in sys.stdin:
        if line.strip()=='release':
            (root/'release-echo').touch()
            break
    sys.exit(1)
print(json.dumps({'type':'system','subtype':'init','session_id':sid}),flush=True)
commands=set()
def begin(event):
    commands.add(event['uuid'])
    print(json.dumps({'type':'command_lifecycle','command_uuid':event['uuid'],'state':'queued','session_id':sid}),flush=True)
    print(json.dumps({'type':'command_lifecycle','command_uuid':event['uuid'],'state':'started','session_id':sid}),flush=True)
    print(json.dumps({**event,'isReplay':True}),flush=True)
    print(json.dumps({'type':'tool_progress','tool_use_id':'normal-tool','elapsed_time_seconds':1}),flush=True)
def complete():
    if (root/'pause-completion').exists():
        (root/'completion.ready').touch()
        while not (root/'completion.release').exists():
            time.sleep(.02)
    for wire in commands:
        print(json.dumps({'type':'command_lifecycle','command_uuid':wire,'state':'completed','session_id':sid}),flush=True)
    commands.clear()
for line in sys.stdin:
    event=json.loads(line)
    if event.get('type')=='control_response':
        continue
    with (root/'inputs.jsonl').open('a') as log:
        log.write(json.dumps({**event,'profile':profile})+'\\n')
    if event.get('uuid') in seen:
        print(json.dumps({**event,'isReplay':True}),flush=True)
        print(json.dumps({'type':'command_lifecycle','command_uuid':event['uuid'],'state':'completed','session_id':sid}),flush=True)
        continue
    seen.add(event.get('uuid'))
    if transcript:
        with transcript.open('a') as log:
            log.write(json.dumps({'type':'user','uuid':event.get('uuid')})+'\\n')
    text=event['message']['content']
    if text.endswith('reject-everywhere'):
        (root/'reject-all').touch()
    if text.endswith('next-quota') and profile and profile.endswith('/a'):
        print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:hold'}),flush=True)
        print(json.dumps({'type':'rate_limit_event','rate_limit_info':{'status':'rejected','resetsAt':time.time()+3600}}),flush=True)
        print(json.dumps({**event,'isReplay':True}),flush=True)
        print(json.dumps({'type':'result','subtype':'error','session_id':sid,'is_error':True,'result':'out of credits'}),flush=True)
        continue
    if text=='die':
        sys.exit(3)
    if text=='bg':
        print(json.dumps({'type':'system','subtype':'background_tasks_changed','session_id':sid,
                          'tasks':[{'id':'b1','status':'running'}]}),flush=True)
    if text=='bg-done':
        begin(event)
        time.sleep(.3)
        print(json.dumps({'type':'system','subtype':'background_tasks_changed','session_id':sid,'tasks':[]}),flush=True)
        print(json.dumps({'type':'system','subtype':'task_notification','session_id':sid,'task_id':'bg-1','status':'completed'}),flush=True)
        print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:bg-done'}),flush=True)
        complete()
        if (root/'hold-after-turn').exists():
            while not (root/'after-turn.release').exists():
                time.sleep(.02)
        else:
            time.sleep(.3)
        print(json.dumps({'type':'system','subtype':'status','session_id':sid}),flush=True)
        continue
    if text=='cmds':
        begin(event)
        print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:cmds'}),flush=True)
        complete()
        if (root/'hold-after-turn').exists():
            while not (root/'after-turn.release').exists():
                time.sleep(.02)
        else:
            time.sleep(.3)
        print(json.dumps({'type':'system','subtype':'commands_changed','session_id':sid,'commands':[]}),flush=True)
        continue
    if text=='no-echo':
        (root/'no-echo.started').touch()
        continue
    if text=='span-reject':
        print(json.dumps({**event,'isReplay':True}),flush=True)
        (root/'span.started').touch()
        while not (root/'span.go').exists():
            time.sleep(.02)
        print(json.dumps({'type':'rate_limit_event','rate_limit_info':{'status':'rejected','resetsAt':time.time()+3600}}),flush=True)
        print(json.dumps({'type':'result','subtype':'error','session_id':sid,'is_error':True,'result':"You're out of usage credits"}),flush=True)
        continue
    if text=='life-hold':
        held=event['uuid']
        print(json.dumps({'type':'command_lifecycle','command_uuid':held,'state':'queued','session_id':sid}),flush=True)
        print(json.dumps({'type':'command_lifecycle','command_uuid':held,'state':'started','session_id':sid}),flush=True)
        print(json.dumps({**event,'isReplay':True}),flush=True)
        print(json.dumps({'type':'tool_progress','tool_use_id':'life-tool','elapsed_time_seconds':1}),flush=True)
        (root/'life-hold.started').touch()
        continue
    if text=='life-next':
        for line in ({'type':'command_lifecycle','command_uuid':event['uuid'],'state':'queued','session_id':sid},
                     {'type':'result','subtype':'success','session_id':sid,'result':'done:life-hold'},
                     {'type':'command_lifecycle','command_uuid':held,'state':'completed','session_id':sid},
                     {'type':'command_lifecycle','command_uuid':event['uuid'],'state':'started','session_id':sid},
                     {**event,'isReplay':True},
                     {'type':'result','subtype':'success','session_id':sid,'result':'done:life-next'},
                     {'type':'command_lifecycle','command_uuid':event['uuid'],'state':'completed','session_id':sid}):
            time.sleep(.05)
            print(json.dumps(line),flush=True)
        continue
    if (text.endswith('quota') and profile and profile.endswith('/a')) or (root/'reject-all').exists():
        print(json.dumps({'type':'rate_limit_event','rate_limit_info':{'status':'rejected','resetsAt':time.time()+3600}}),flush=True)
        print(json.dumps({**event,'isReplay':True}),flush=True)
        print(json.dumps({'type':'result','subtype':'error','session_id':sid,'is_error':True,'result':"You're out of usage credits"}),flush=True)
        continue
    begin(event)
    if text=='hit-limit':
        print(json.dumps({'type':'result','subtype':'error_during_execution','session_id':sid,'is_error':True,'result':"You've hit your limit"}),flush=True)
        complete()
        continue
    if text=='bad-line':
        print('not json',flush=True)
        (root/'bad-line.ready').touch()
        while not (root/'bad-line.release').exists():
            time.sleep(.02)
    if text=='threshold':
        print(json.dumps({'type':'rate_limit_event','session_id':sid,'rate_limit_info':
            {'status':'allowed_warning','rateLimitType':'seven_day','utilization':.99,'resetsAt':time.time()+3600}}),flush=True)
        print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:threshold'}),flush=True)
        complete()
        continue
    if text=='slow-error':
        print(json.dumps({'type':'assistant','session_id':sid,'message':{'content':[
            {'type':'tool_use','id':'read','name':'Read','input':{}},
            {'type':'tool_use','id':'search','name':'WebSearch','input':{}}]}}),flush=True)
        (root/'slow.started').touch()
        while not (root/'slow.go').exists():
            time.sleep(.02)
        print(json.dumps({'type':'result','subtype':'error_during_execution','session_id':sid,
                          'is_error':True,'result':'API Error: 500'}),flush=True)
        complete()
        continue
    if text=='slow':
        print(json.dumps({'type':'assistant','session_id':sid,'message':{'content':[
            {'type':'tool_use','id':'read','name':'Read','input':{}},
            {'type':'tool_use','id':'search','name':'WebSearch','input':{}}]}}),flush=True)
        (root/'slow.started').touch()
        while not (root/'slow.go').exists():
            time.sleep(.02)
        print(json.dumps({'type':'assistant','session_id':sid,'message':{'role':'assistant','content':[]}}),flush=True)
        time.sleep(.3)
        print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:slow'}),flush=True)
        complete()
        continue
    if text=='hold':
        (root/'hold.started').touch()
        continue
    if text=='follow' and (root/'hold.started').exists():
        print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:hold'}),flush=True)
    print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:'+text}),flush=True)
    complete()
''')
        self.binary.chmod(0o700)
        self.store = Store(self.root / 'state')
        profile = self.root / 'claude-profile'
        profile.mkdir()
        with self.store.db:
            self.store.put('coordinator_home_topic', 'home')
            self.store.put('accounts', {'test': {'config_dir': str(profile), 'enabled': True}})
            self.store.put('account_status', {'test': {'identity': {'email': 'test@example.com', 'logged_in': True},
                'observed_at': time.time(), 'usage': {'five_hour': {'utilization': 10},
                'seven_day': {'utilization': 10, 'resets_at': time.time() + 3600}}}})
        self.runner = ProviderRunner(self.store.directory, {'claude': str(self.binary)})
        self.sessions = []
        self.turns = []

    async def asyncTearDown(self):
        try:
            if hasattr(self, 'service'):
                for task in self.service.feed_tasks.values():
                    task.cancel()
                if self.service.feed_tasks:
                    await asyncio.gather(*self.service.feed_tasks.values(), return_exceptions=True)
            async with AsyncExitStack() as cleanup:
                for session in reversed(self.sessions):
                    cleanup.push_async_callback(session.stop)
                if hasattr(self, 'service') and self.service.session:
                    cleanup.push_async_callback(self.service.session.stop)
        finally:
            self.store.close()

    async def start(self, **options):
        model = options.pop('model', 'model')
        instructions = options.pop('instructions', 'instructions')
        session = await CoordinatorSession.start(self.store, self.runner, self.root, model,
                                                  instructions, on_turn=self.turns.append, **options)
        self.sessions.append(session)
        return session

    def enable_chat_mcp(self):
        self.store.put('coordinator_home_topic', 'home')
        self.store.put('chat_config:home', {'mcp_servers': ['example-mcp', 'other-mcp']})

    async def reattach(self, session, **options):
        await session.detach()
        self.sessions.remove(session)
        return await self.start(**options)

    async def finished_parent(self, **options):
        session = await self.start(**options)
        self.assertEqual(await session.send(str(uuid.uuid4()), 'one'), 'received')
        await self.until(lambda: self.turns == ['done:one'])
        return session

    async def assert_changed_input_relaunches(self, first, **options):
        old_host = first.host_id
        old_fingerprint = self.store.get('coordinator_host')['fingerprint']
        attached = await self.reattach(first, **options)
        self.assertEqual(attached.host_id, old_host)
        self.assertTrue(attached.outdated)
        self.assertTrue(attached.movable())
        await attached.wait_closed()
        replacement = await self.start(**options)
        self.assertNotEqual(replacement.host_id, old_host)
        new_record = self.store.get('coordinator_host')
        self.assertNotEqual(new_record['fingerprint'], old_fingerprint)
        self.assertEqual(new_record['id'], replacement.host_id)
        again = await self.reattach(replacement, **options)
        self.assertEqual(again.host_id, replacement.host_id)
        self.assertFalse(again.outdated)
        self.assertFalse(again.movable())

    async def queued_command_survives_restart(self, kind, *, completed=False):
        source = self.binary.read_text()
        before = '            print(json.dumps(line),flush=True)\n        continue'
        after = '''            print(json.dumps(line),flush=True)
            if line.get('result') == 'done:life-hold':
                (root/'queued.pause').touch()
                while not (root/'queued.release').exists():
                    time.sleep(.02)
        continue'''
        if completed:
            after = after.replace("line.get('result') == 'done:life-hold'",
                                  "line.get('state') == 'completed' and line.get('command_uuid') == held")
        self.assertEqual(source.count(before), 1)
        self.binary.write_text(source.replace(before, after))
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('home', -100, 1, 'Home', str(self.root)))
        first = await self.start(topic='home')
        for text, row_kind in [('life-hold', 'owner'), ('life-next', kind)]:
            row = self.store.message_save('home', row_kind, text)
            self.store.message_sending(row['id'])
            self.assertEqual(await first.send(message_uuid(row['id']), text, row_id=row['id']), 'received')
            self.store.message_delivered(row['id'], 'written')
            if text == 'life-hold':
                await self.until(lambda: (self.root / 'life-hold.started').exists())
        await self.until(lambda: (self.root / 'queued.pause').exists() and self.turns == ['done:life-hold'])
        self.assertTrue(first.protocol.pending)
        self.assertTrue(first._unreplayed)
        self.assertFalse(first.idle())
        self.assertEqual(self.store.get(first.key + '_turn'), [row['id']])
        with self.store.db:
            host = self.store.get('coordinator_host')
            host.pop('fingerprint', None)
            self.store.put('coordinator_host', host)
        self.store.messages_uncertain()
        attached = await self.reattach(first, topic='home')
        service = Service(self.store, None, self.runner, self.root, coordinator_model='model')
        service.confirm_from_transcript('home', attached)
        if attached.rejected:
            await asyncio.wait_for(attached.wait_closed(), 5)
            replacement = await self.start(topic='home')
            await replacement.send(str(uuid.uuid4()), 'wake')
            await self.until(lambda: 'done:wake' in self.turns)
        else:
            (self.root / 'queued.release').touch()
            await self.until(lambda: 'done:life-next' in self.turns)
        self.assertIn('done:life-next', self.turns)
        return attached

    async def until(self, predicate):
        async def wait():
            while not predicate():
                await asyncio.sleep(.01)
        await asyncio.wait_for(wait(), 5)

    def launches(self):
        path = self.root / 'launches.jsonl'
        return read_jsonl(path)

    def transcript(self, session):
        return str((self.root / 'claude-profile' / 'projects' / 'test' / (session.session_id + '.jsonl')).resolve())

    def callbacks(self):
        return [row[0] for row in self.store.db.execute("SELECT text FROM messages WHERE kind='callback' ORDER BY id")]

    def inputs(self):
        return read_jsonl(self.root / 'inputs.jsonl')

    def account_service(self):
        a = self.root / 'a'
        b = self.root / 'b'
        a.mkdir()
        b.mkdir()
        with self.store.db:
            self.store.put('accounts', {'a': {'config_dir': str(a), 'enabled': True},
                                        'b': {'config_dir': str(b), 'enabled': True}})
            now = time.time()
            self.store.put('account_status', {alias: {'identity': {'email': alias + '@example.com', 'logged_in': True},
                'observed_at': now, 'usage': {'five_hour': {'utilization': 10},
                'seven_day': {'utilization': 10, 'resets_at': now + (3600 if alias == 'a' else 7200)}}}
                for alias in ('a', 'b')})
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES (?,?,?,?,?,1)''', ('home', -100, 1, 'Home', str(self.root)))
        self.store.put('coordinator_home_topic', 'home')
        self.service = Service(self.store, None, self.runner, self.root, coordinator_model='model')
        return self.service

    async def feed_until(self, predicate):
        async def drive():
            while not predicate():
                await self.service.feed_once()
                await asyncio.sleep(.02)
        await asyncio.wait_for(drive(), 20)

    def owner_rows(self, *texts):
        with self.store.db:
            self.store.db.execute('''INSERT OR IGNORE INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('home',-100,1,'Home',?,1)''', (str(self.root),))
        return [self.store.message_save('home', 'owner', text)['id'] for text in texts]

    def delivery(self, row):
        return tuple(self.store.db.execute('SELECT delivered,receipt FROM messages WHERE id=?', (row,)).fetchone())

    async def deliver(self, session, row, text):
        self.store.message_sending(row)
        receipt = await session.send(message_uuid(row), text, row_id=row)
        self.store.message_delivered(row, receipt)
        return receipt

    def problems(self):
        return [(row['area'], row['code'], row['detail']) for row in self.store.db.execute(
            'SELECT area,code,detail FROM problems ORDER BY id')]


class SessionTeardownTests(unittest.IsolatedAsyncioTestCase):
    async def test_stop_failure_closes_store_and_remains_visible(self):
        for service in (False, True):
            with self.subTest(service=service), tempfile.TemporaryDirectory() as root:
                fixture = CoordinatorSessionTestsSupport()
                fixture.store = Store(Path(root) / 'state')
                self.addCleanup(fixture.store.close)
                failure = ConnectionRefusedError('Synthetic cleanup failure')
                session = AsyncMock()
                session.stop.side_effect = failure
                fixture.sessions = [] if service else [session]
                if service:
                    fixture.service = AsyncMock()
                    fixture.service.feed_tasks = {}
                    fixture.service.session = session
                with self.assertRaises(ConnectionRefusedError) as raised:
                    await fixture.asyncTearDown()
                self.assertIs(raised.exception, failure)
                with self.assertRaises(sqlite3.ProgrammingError):
                    fixture.store.db.execute('SELECT 1')

    async def test_stop_failures_join_other_sessions_before_store_close(self):
        with tempfile.TemporaryDirectory() as root:
            fixture = CoordinatorSessionTestsSupport()
            fixture.store = Store(Path(root) / 'state')
            self.addCleanup(fixture.store.close)
            first_failure = ConnectionRefusedError('Synthetic first stop failure')
            last_failure = RuntimeError('Synthetic last stop failure')
            started, release = asyncio.Event(), asyncio.Event()
            first, last = AsyncMock(), AsyncMock()
            first.stop.side_effect = first_failure

            async def stop_last():
                self.assertEqual(fixture.store.db.execute('SELECT 1').fetchone()[0], 1)
                started.set()
                await release.wait()
                raise last_failure

            last.stop.side_effect = stop_last
            fixture.sessions = [first, last]
            tearing_down = asyncio.create_task(fixture.asyncTearDown())
            try:
                await until(lambda: started.is_set() or tearing_down.done())
                self.assertTrue(started.is_set(), 'An earlier stop failure skipped the remaining session')
                self.assertFalse(tearing_down.done())
                self.assertEqual(fixture.store.db.execute('SELECT 1').fetchone()[0], 1)
            finally:
                release.set()
                outcomes = await settle(asyncio.gather(tearing_down, return_exceptions=True))
            self.assertIs(outcomes[0], last_failure)
            first.stop.assert_awaited_once_with()
            last.stop.assert_awaited_once_with()
            with self.assertRaises(sqlite3.ProgrammingError):
                fixture.store.db.execute('SELECT 1')


class CoordinatorSessionTests(CoordinatorSessionTestsSupport, unittest.IsolatedAsyncioTestCase):
    def test_stopped_turn_needs_a_confirmed_reply_for_each_batch_member(self):
        rows = self.owner_rows('first', 'second', 'refused', 'error', 'missing')
        first, second, refused, error, missing = rows
        self.assertTrue(self.store.message_batch_sending([first, second]))
        self.store.messages_delivered(rows, 'written')
        session = CoordinatorSession(self.store, self.runner, 'stopped', None, 30)
        path = self.root / 'session.jsonl'
        session.transcript_path = str(path)
        calls = [{'type': 'tool_use', 'id': str(row), 'name': 'mcp__torii__telegram_send',
                  'input': {'topic': 'home', 'reply_to': row, 'text': 'answer'}} for row in (first, refused, error, missing)]
        results = [{'type': 'tool_result', 'tool_use_id': str(row), 'is_error': row == error,
                    'content': 'This chat is closing or closed.' if row == refused else 'Telegram message queued.'}
                   for row in (error, refused, first)]
        entries = [{'type': 'user', 'uuid': message_uuid(first)}]
        entries.extend({'type': 'attachment', 'attachment': {'type': 'queued_command', 'source_uuid': message_uuid(row)}}
                       for row in (refused, error, missing))
        entries.extend([{'type': 'assistant', 'message': {'content': calls}},
                        {'type': 'user', 'message': {'content': results}}])
        path.write_text(''.join(json.dumps(entry) + '\n' for entry in entries))
        session._settle(rows)
        self.assertEqual(left_open(self.store, session.key), {second, refused, error, missing})

    def test_synthetic_and_sidechain_output_leave_a_late_event_pending(self):
        first, = self.owner_rows('first')
        event = self.store.message_save('home', 'event', 'late')['id']
        self.store.messages_delivered([first, event], 'written')
        session = CoordinatorSession(self.store, self.runner, 'stopped', None, 30)
        path = self.root / 'session.jsonl'
        session.transcript_path = str(path)
        entries = [{'type': 'user', 'uuid': message_uuid(first)},
                   {'type': 'assistant', 'message': {'content': [{'type': 'tool_use', 'id': 'a',
                    'name': 'mcp__torii__telegram_send', 'input': {'topic': None, 'text': 'answer'}}]}},
                   {'type': 'user', 'message': {'content': [{'type': 'tool_result', 'tool_use_id': 'a',
                    'content': [{'type': 'text', 'text': 'Telegram message queued.'}]}]}},
                   {'type': 'attachment', 'attachment': {'type': 'queued_command', 'source_uuid': message_uuid(event)}},
                   {'type': 'assistant', 'isSidechain': True, 'message': {'content': 'text'}},
                   {'type': 'assistant', 'message': {'model': '<synthetic>', 'content': 'API Error'}}]
        path.write_text(''.join(json.dumps(entry) + '\n' for entry in entries))
        session._settle([first, event])
        self.assertEqual(left_open(self.store, session.key), {event})

    async def test_d2_chat_policy_launch_and_edit_do_not_relaunch_claude(self):
        from coordinator.policy import chat_policy, personal_path
        personal_path(self.store).write_text('- Use Sol.\n')
        combined = chat_policy(self.store, 'coordinator')
        first = await self.finished_parent()
        launch = self.launches()[0]
        self.assertEqual(launch['argv'][launch['argv'].index('--append-system-prompt') + 1],
                         'instructions' + MEMORY_NOTE + '\nCurrent usage policy:\n' + combined)
        self.assertEqual(first.usage_policy, combined)
        fingerprint = self.store.get('coordinator_host')['fingerprint']
        personal_path(self.store).write_text('- Use Luna.\n')
        attached = await self.reattach(first)
        self.assertFalse(attached.outdated)
        self.assertFalse(attached.movable())
        self.assertEqual(attached.session_id, first.session_id)
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], fingerprint)
        self.assertEqual(len(self.launches()), 1)

    def default_parent_argv(self, session, resume=False):
        settings = json.dumps({'ultracode': False,
            'autoMemoryDirectory': str((self.store.directory / 'chats' / 'home' / 'memory').resolve()),
            'claudeMdExcludes': [str(parent / name) for parent in Path.home().parents
                                for name in ('CLAUDE.md', 'CLAUDE.local.md', '.claude/CLAUDE.md')],
            'disableAllHooks': False, 'hooks': claude_hooks(), 'enabledPlugins': {'pstack@pstack-claude': False}})
        return ['--print', '--verbose', '--output-format', 'stream-json', '--input-format', 'stream-json',
                '--replay-user-messages', '--dangerously-skip-permissions', '--model', 'model',
                '--effort', 'medium', '--settings', settings, '--resume' if resume else '--session-id',
                self.transcript(session) if resume else session.session_id,
                '--append-system-prompt', 'instructions' + MEMORY_NOTE + '\nCurrent usage policy:\n' +
                chat_policy(self.store, 'coordinator'), '--system-prompt-snapshot', 'off',
                '--disallowedTools', 'SendUserFile', '--mcp-config',
                str(self.store.directory / ('coordinator-mcp-' + hashlib.sha256(b'home').hexdigest()[:16] + '.json'))]

    async def test_parent_effort_default_launch_bytes(self):
        with patch('coordinator.session.write_shared_mcp_config', return_value=None):
            session = await self.finished_parent()
        self.assertEqual(json.dumps(self.launches()[0]['argv']).encode(),
                         json.dumps(self.default_parent_argv(session)).encode())

    async def test_parent_gets_full_coordinators_usage_section(self):
        from coordinator.policy import personal_path
        policy = '- Shared.\n## Coordinators\n- Owner only.\n## Effort\n- Keep.'
        personal_path(self.store).write_text(policy + '\n')
        with patch('coordinator.session.write_shared_mcp_config', return_value=None):
            await self.finished_parent()
        args = self.launches()[0]['argv']
        self.assertEqual(args[args.index('--append-system-prompt') + 1],
                         'instructions' + MEMORY_NOTE + '\nCurrent usage policy:\n' + policy)

    async def test_parent_effort_levels_reach_launch_and_clear_restores_default(self):
        for turn, effort in enumerate(('max', 'low', 'medium', 'high', None)):
            with self.subTest(effort=effort):
                result = control_api.call(self.store, 'effort.parent', {'provider': 'claude', 'effort': effort})
                self.assertTrue(result.ok, result.text)
                with patch('coordinator.session.write_shared_mcp_config', return_value=None):
                    session = await self.start()
                try:
                    self.assertEqual(await session.send(str(uuid.uuid4()), 'one'), 'received')
                    await self.until(lambda: len(self.turns) == turn + 1)
                    expected = self.default_parent_argv(session, resume=turn > 0)
                    expected[expected.index('--effort') + 1] = effort or 'medium'
                    self.assertEqual(json.dumps(self.launches()[-1]['argv']).encode(), json.dumps(expected).encode())
                finally:
                    await session.stop()

    async def test_codex_parent_effort_leaves_claude_launch_unchanged(self):
        before = CoordinatorSession._launch_inputs(self.store, 'model', 'instructions', None, topic='home')
        self.assertTrue(control_api.call(self.store, 'effort.parent', {'provider': 'codex', 'effort': 'low'}).ok)
        after = CoordinatorSession._launch_inputs(self.store, 'model', 'instructions', None, topic='home')
        self.assertEqual((before.effort, before.fingerprint), (after.effort, after.fingerprint))
        with patch('coordinator.session.write_shared_mcp_config', return_value=None):
            session = await self.finished_parent()
        self.assertEqual(self.launches()[0]['argv'], self.default_parent_argv(session))

    async def test_claude_parent_launch_settings_carry_the_guard(self):
        settings = json.loads(CoordinatorSession._launch_inputs(self.store, 'model', 'instructions', None, topic='home').settings)
        self.assertIs(settings['disableAllHooks'], False)
        self.assertEqual(settings['hooks'], claude_hooks())

    async def test_claude_parent_has_no_codex_skills_instructions(self):
        inputs = CoordinatorSession._launch_inputs(self.store, 'model', 'instructions', None, topic='home')
        self.assertNotIn('## Codex skills', inputs.instructions)
        with patch('coordinator.session.write_shared_mcp_config', return_value=None):
            session = await self.finished_parent()
        self.assertEqual(self.launches()[0]['argv'], self.default_parent_argv(session))

    async def test_parent_effort_changed_fingerprint_resumes_same_native_session(self):
        first = await self.finished_parent()
        sid = first.session_id
        self.assertTrue(control_api.call(self.store, 'effort.parent', {'provider': 'claude', 'effort': 'high'}).ok)
        await self.assert_changed_input_relaunches(first)
        self.assertEqual(self.sessions[-1].session_id, sid)
        await self.until(lambda: len(self.launches()) == 2)
        argv = self.launches()[-1]['argv']
        self.assertIn('--resume', argv)
        self.assertEqual(argv[argv.index('--effort') + 1], 'high')

    async def test_tool_description_change_relaunches_idle_parent_once(self):
        from dataclasses import replace
        from coordinator import mcp
        first = await self.finished_parent()
        native_id = first.session_id
        op = mcp.TOOLS['telegram_send']
        with patch.dict(mcp.TOOLS, {'telegram_send': replace(op, description=op.description + ' Updated.')}):
            await self.assert_changed_input_relaunches(first)
        self.assertEqual(self.sessions[-1].session_id, native_id)
        await self.until(lambda: len(self.launches()) == 2)
        self.assertEqual(len(self.launches()), 2)

    async def test_native_handoff_and_result_drive_tool_reactions(self):
        self.account_service()
        message = self.store.message_save('home', 'owner', 'slow', telegram_message=501)
        session = await self.start(topic='home')
        self.assertIsNone(message['turn_started'])
        self.assertEqual(await session.send(message_uuid(message['id']), 'slow', row_id=message['id']), 'received')
        await self.until(lambda: (self.root / 'slow.started').exists())
        await self.until(lambda: self.store.db.execute('SELECT turn_tools FROM messages WHERE id=?',
                                                       (message['id'],)).fetchone()[0] == 2)
        row = self.store.db.execute('SELECT turn_started FROM messages WHERE id=?', (message['id'],)).fetchone()
        self.assertIsNotNone(row['turn_started'])
        self.assertEqual(self.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                              (message['id'],)).fetchone()[0], '👀')
        (self.root / 'slow.go').touch()
        await self.until(lambda: self.turns == ['done:slow'])
        row = self.store.db.execute('SELECT reaction_desired,turn_started FROM messages WHERE id=?',
                                     (message['id'],)).fetchone()
        self.assertEqual(tuple(row), (None, None))

    async def test_native_error_clears_tool_reaction_without_a_reply(self):
        from coordinator.reactions import deliver_reaction
        self.account_service()
        message = self.store.message_save('home', 'owner', 'slow-error', telegram_message=501)
        session = await self.start(topic='home')
        self.assertEqual(await session.send(message_uuid(message['id']), 'slow-error', row_id=message['id']), 'received')
        await self.until(lambda: (self.root / 'slow.started').exists())
        await self.until(lambda: self.store.db.execute('SELECT turn_tools FROM messages WHERE id=?',
                                                       (message['id'],)).fetchone()[0] == 2)
        telegram = AsyncMock()
        await deliver_reaction(self.store, telegram)
        telegram.call.assert_awaited_with('setMessageReaction', chat_id=-100, message_id=501,
                                         reaction=[{'type': 'emoji', 'emoji': '👀'}])
        (self.root / 'slow.go').touch()
        await self.until(lambda: self.turns == ['API Error: 500'])
        row = self.store.db.execute('SELECT reaction_desired,turn_started,turn_eyes FROM messages WHERE id=?',
                                    (message['id'],)).fetchone()
        self.assertEqual(tuple(row), (None, None, 0))
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        await deliver_reaction(self.store, telegram)
        telegram.call.assert_awaited_with('setMessageReaction', chat_id=-100, message_id=501, reaction=[])

    async def test_native_quick_result_clears_handoff_without_a_reaction(self):
        self.account_service()
        message = self.store.message_save('home', 'owner', 'hello', telegram_message=501)
        session = await self.start(topic='home')
        self.assertEqual(await session.send(message_uuid(message['id']), 'hello', row_id=message['id']), 'received')
        await self.until(lambda: self.turns == ['done:hello'])
        row = self.store.db.execute('SELECT reaction_desired,turn_started FROM messages WHERE id=?',
                                     (message['id'],)).fetchone()
        self.assertEqual(tuple(row), (None, None))

    async def test_reattach_preserves_replayed_turn_after_an_earlier_result(self):
        from coordinator.reactions import deliver_reaction
        self.account_service()
        first = await self.finished_parent(topic='home')
        row = self.store.message_save('home', 'owner', 'slow', telegram_message=501)['id']
        self.store.message_sending(row)
        self.assertEqual(await first.send(message_uuid(row), 'slow', row_id=row), 'received')
        await self.until(lambda: (self.root / 'slow.started').exists())
        await self.until(lambda: self.store.db.execute('SELECT receipt FROM messages WHERE id=?',
                                                       (row,)).fetchone()[0] == 'replayed')
        message = self.store.db.execute('SELECT * FROM messages WHERE id=?', (row,)).fetchone()
        self.assertEqual((message['delivered'], message['receipt']), ('received', 'replayed'))
        await self.until(lambda: self.store.db.execute('SELECT turn_tools FROM messages WHERE id=?',
                                                       (row,)).fetchone()[0] == 2)
        telegram = AsyncMock()
        await deliver_reaction(self.store, telegram)
        telegram.call.assert_awaited_with('setMessageReaction', chat_id=-100, message_id=501,
                                         reaction=[{'type': 'emoji', 'emoji': '👀'}])
        attached = await self.reattach(first, topic='home')
        self.assertEqual(attached.host_id, first.host_id)
        self.assertEqual(attached._turn_rows, {row})
        (self.root / 'slow.go').touch()
        await self.until(lambda: self.turns == ['done:one', 'done:slow'])
        message = self.store.db.execute('SELECT reaction_desired,turn_started,turn_eyes FROM messages WHERE id=?',
                                        (row,)).fetchone()
        self.assertEqual(tuple(message), (None, None, 0))
        await deliver_reaction(self.store, telegram)
        telegram.call.assert_awaited_with('setMessageReaction', chat_id=-100, message_id=501, reaction=[])

    async def test_batch_replay_and_reattach_keep_each_owner_receipt_and_reaction(self):
        self.account_service()
        rows = [self.store.message_save('home', 'owner', text, telegram_message=number)
                for number, text in ((501, 'first ask'), (502, 'second ask'))]
        ids = {row['id'] for row in rows}
        anchor = rows[-1]['id']
        self.assertTrue(self.store.message_batch_sending([anchor, rows[0]['id']]))
        session = await self.start(topic='home')
        self.assertEqual(await session.send(message_uuid(anchor), 'slow', row_id=anchor), 'received')
        await self.until(lambda: all(self.store.db.execute(
            'SELECT reaction_desired FROM messages WHERE id=?', (row,)).fetchone()[0] == '👀' for row in ids))
        self.assertEqual({self.delivery(row) for row in ids}, {('received', 'replayed')})
        self.assertEqual(session.receipt_rows(session.router.transcript(session.session_id), ids), ids)
        attached = await self.reattach(session, topic='home')
        self.assertEqual(attached.host_id, session.host_id)
        self.assertEqual(self.store.get(attached.key + '_turn'), sorted(ids))
        (self.root / 'slow.go').touch()
        await self.until(lambda: self.turns == ['done:slow'])
        self.assertEqual([tuple(row) for row in self.store.db.execute(
            'SELECT reaction_desired,turn_started FROM messages ORDER BY id')], [(None, None), (None, None)])
        self.assertEqual(sum(event['uuid'] == message_uuid(anchor) for event in self.inputs()), 1)

    def test_batch_receipts_require_the_native_anchor_uuid(self):
        first, anchor, quoted = self.owner_rows('first', 'second', 'quoted only')
        self.assertTrue(self.store.message_batch_sending([anchor, first]))
        session = CoordinatorSession(self.store, self.runner, str(uuid.uuid4()), None, 30)
        path = self.root / 'batch-receipts.jsonl'
        quoted_tag = '[topic=home message=%d kind=owner] quoted input' % quoted
        for entry in (
                {'type': 'user', 'uuid': message_uuid(anchor),
                 'message': {'role': 'user', 'content': quoted_tag}},
                {'type': 'attachment', 'attachment': {'type': 'queued_command',
                 'source_uuid': message_uuid(anchor), 'prompt': quoted_tag}}):
            with self.subTest(kind=entry['type']):
                path.write_text(json.dumps(entry) + '\n')
                self.assertEqual(session.receipt_rows(path, {first, anchor, quoted}), {first, anchor})
                self.assertEqual(CoordinatorSession.transcript_receipts(path, {first, anchor, quoted}), {anchor})

    def test_a_lost_turn_notice_that_is_lost_again_names_the_owner_message(self):
        from coordinator import parent_state
        row = self.owner_rows('lost twice')[0]
        self.store.message_sending(row)
        parent_state.settle(self.store, 'coordinator', [row], lambda rows: rows)
        notice = self.store.db.execute("SELECT id FROM messages WHERE kind='callback'").fetchone()[0]
        self.store.message_sending(notice)
        parent_state.settle(self.store, 'coordinator', [notice], lambda rows: rows)
        self.assertEqual(self.callbacks(), [LOST_TURN % ('message=%d' % row)] * 2)

    def test_provider_switch_names_all_native_batch_members_with_their_text(self):
        first, anchor, missing = self.owner_rows('first', 'second', 'not received')
        self.assertTrue(self.store.message_batch_sending([anchor, first]))
        self.store.message_sending(missing)
        self.store.put('coordinator_lost', [first, anchor, missing])
        from coordinator import parent_state
        parent_state.hand_over(self.store, 'coordinator')
        self.assertEqual(self.callbacks(), [
            UNSEEN_TURN % ', '.join('message=%d' % row for row in (first, anchor, missing)) +
            '\nMessage %d: first\nMessage %d: second\nMessage %d: not received' % (first, anchor, missing)])
        self.assertEqual({self.delivery(row) for row in (first, anchor, missing)}, {('received', 'turn_lost')})
        self.assertEqual(self.store.get('coordinator_lost'), None)

    async def test_launch_stores_fingerprint_and_unchanged_reattach_stays_on_host(self):
        first = await self.finished_parent()
        fingerprint = self.store.get('coordinator_host')['fingerprint']
        self.assertEqual(len(fingerprint), 64)
        attached = await self.reattach(first)
        self.assertEqual(attached.host_id, first.host_id)
        self.assertFalse(attached.outdated)
        self.assertFalse(attached.movable())
        self.assertEqual(len(self.launches()), 1)

    async def test_memory_setting_change_relaunches_idle_parent_once(self):
        first = await self.finished_parent()
        memory = self.store.directory / 'chats' / 'home' / 'memory'
        memory.rmdir()
        target = self.root / 'shared-memory'
        target.mkdir()
        memory.symlink_to(target, target_is_directory=True)
        await self.assert_changed_input_relaunches(first)

    async def test_shared_mcp_config_change_relaunches_idle_parent_once(self):
        self.enable_chat_mcp()
        first = await self.finished_parent()
        source = Path.home() / '.claude.json'
        document = json.loads(source.read_text())
        document['mcpServers']['example-mcp']['url'] = 'http://127.0.0.1:2/example-mcp'
        source.write_text(json.dumps(document))
        await self.assert_changed_input_relaunches(first)

    async def test_coordinator_mcp_content_change_relaunches_idle_parent_once(self):
        config = self.root / 'mcp.json'
        config.write_text('{"mcpServers":{}}')
        first = await self.finished_parent(mcp_config=config)
        config.write_text('{"mcpServers":{"changed":{}}}')
        await self.assert_changed_input_relaunches(first, mcp_config=config)

    async def test_instruction_change_relaunches_idle_parent_once(self):
        first = await self.finished_parent()
        await self.assert_changed_input_relaunches(first, instructions='changed instructions')

    def test_parent_enables_pstack_for_each_dev_agent_chat(self):
        pstack = 'pstack@pstack-claude'
        dev_chats = tuple(f'dev-{index}' for index in range(14))
        for topic in dev_chats:
            self.store.put('chat_tags:' + topic, ['dev_agent'])
        for topic in (*dev_chats, 'old-opt-in'):
            with self.subTest(topic=topic):
                inputs = CoordinatorSession._launch_inputs(self.store, 'model', 'instructions', None, topic=topic)
                self.assertEqual(json.loads(inputs.settings)['enabledPlugins'], {pstack: topic in dev_chats})

    async def test_dev_tag_change_relaunches_idle_parent_once(self):
        first = await self.finished_parent()
        def settings():
            argv = self.launches()[-1]['argv']
            return json.loads(argv[argv.index('--settings') + 1])
        self.assertEqual(settings()['enabledPlugins'], {'pstack@pstack-claude': False})
        self.store.put('chat_tags:home', ['dev_agent'])
        await self.assert_changed_input_relaunches(first)
        await self.until(lambda: len(self.launches()) >= 2)
        self.assertEqual(settings()['enabledPlugins'], {'pstack@pstack-claude': True})

    async def test_parent_flags_change_launch_fingerprint(self):
        first = await self.finished_parent()
        original_fingerprint = self.store.get('coordinator_host')['fingerprint']
        with patch('coordinator.session.PARENT_FLAGS', ('--system-prompt-snapshot', 'on')):
            await self.assert_changed_input_relaunches(first)
        self.assertNotEqual(self.store.get('coordinator_host')['fingerprint'], original_fingerprint)

    async def test_cli_change_relaunches_idle_parent_once(self):
        first = await self.finished_parent()
        native_id = first.session_id
        self.binary.write_text(self.binary.read_text() + '\n')
        await self.assert_changed_input_relaunches(first)
        self.assertEqual(self.sessions[-1].session_id, native_id)

    async def test_model_change_relaunches_idle_parent_once(self):
        first = await self.finished_parent()
        await self.assert_changed_input_relaunches(first, model='changed-model')

    async def test_host_without_fingerprint_relaunches_when_idle(self):
        first = await self.finished_parent()
        record = self.store.get('coordinator_host')
        record.pop('fingerprint')
        with self.store.db:
            self.store.put('coordinator_host', record)
        attached = await self.reattach(first)
        self.assertTrue(attached.outdated)
        self.assertTrue(attached.movable())
        await attached.wait_closed()
        replacement = await self.start()
        self.assertIn('fingerprint', self.store.get('coordinator_host'))
        self.assertNotEqual(replacement.host_id, first.host_id)

    async def test_usage_policy_change_does_not_relaunch_parent(self):
        first = await self.finished_parent()
        fingerprint = self.store.get('coordinator_host')['fingerprint']
        from coordinator.policy import personal_path
        personal_path(self.store).write_text('- Use one worker.\n')
        attached = await self.reattach(first)
        self.assertFalse(attached.outdated)
        self.assertFalse(attached.movable())
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], fingerprint)
        self.assertEqual(len(self.launches()), 1)

    async def test_changed_input_waits_for_a_running_turn_before_relaunch(self):
        first = await self.start()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'slow'), 'received')
        await self.until(lambda: (self.root / 'slow.started').exists() and first.busy)
        attached = await self.reattach(first, instructions='changed instructions')
        self.assertTrue(attached.outdated)
        self.assertTrue(attached.movable())
        self.assertFalse(attached.rejected)
        self.assertEqual(attached.host_id, first.host_id)
        (self.root / 'slow.go').touch()
        await self.until(lambda: self.turns == ['done:slow'])
        await attached.wait_closed()
        self.assertTrue(attached.rejected)
        self.assertEqual(len(self.launches()), 1)

    async def test_changed_input_relaunches_after_reattached_events_are_read(self):
        first = await self.start()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'cmds'), 'received')
        await self.until(lambda: self.turns == ['done:cmds'])
        events = read_jsonl(first.log_path)
        result_seq = next(event['seq'] for event in events
                          if json.loads(event['data']).get('type') == 'result')
        await self.until(lambda: self.store.consumed_flush() or self.store.get('coordinator_host_seq') > result_seq)
        with self.store.db:
            self.store.put('coordinator_host_seq', result_seq)
        attached = await self.reattach(first, instructions='changed instructions')
        self.assertGreater(attached._unread_reattach_events, 0)
        await attached.wait_closed()
        self.assertTrue(attached.rejected)
        self.assertEqual(len(self.launches()), 1)

    async def test_queued_owner_survives_restart(self):
        await self.queued_command_survives_restart('owner')

    async def test_queued_worker_result_survives_restart(self):
        await self.queued_command_survives_restart('worker_result')

    async def test_task_notification_turn_survives_restart(self):
        self.binary.write_text(self.binary.read_text() + '''    if text == 'notification':
        print(json.dumps({'type':'system','subtype':'task_notification','session_id':sid,
                          'task_id':'bg-1','status':'completed','summary':'Background work completed'}),flush=True)
        (root/'notification.pause').touch()
        while not (root/'notification.release').exists():
            time.sleep(.02)
        print(json.dumps({'type':'result','subtype':'success','session_id':sid,
                          'result':'background completion handled'}),flush=True)
''')
        first = await self.start()
        await first.send(str(uuid.uuid4()), 'notification')
        await self.until(lambda: (self.root / 'notification.pause').exists() and first.turn_open and
                         self.turns == ['done:notification'])
        self.assertFalse(first.idle())
        with self.store.db:
            host = self.store.get('coordinator_host')
            host.pop('fingerprint', None)
            self.store.put('coordinator_host', host)
        attached = await self.reattach(first)
        if attached.rejected:
            await asyncio.wait_for(attached.wait_closed(), 5)
        else:
            (self.root / 'notification.release').touch()
            await self.until(lambda: 'background completion handled' in self.turns)
        self.assertIn('background completion handled', self.turns)

    async def test_progress_turn_becomes_idle_and_stale_parent_relaunches_after_completion(self):
        first = await self.finished_parent()
        await self.until(lambda: not first.protocol.pending)
        self.assertFalse(first._recovery_uncertain)
        self.assertTrue(first.idle())
        (self.root / 'pause-completion').touch()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'slow'), 'received')
        await self.until(lambda: (self.root / 'slow.started').exists())
        first.stale = True
        (self.root / 'slow.go').touch()
        await self.until(lambda: (self.root / 'completion.ready').exists() and 'done:slow' in self.turns)
        self.assertTrue(first.protocol.pending)
        self.assertFalse(first.rejected)
        (self.root / 'completion.release').touch()
        await asyncio.wait_for(first.wait_closed(), 5)
        self.assertTrue(first.rejected)
        self.assertTrue(first.idle())
        replacement = await self.start()
        self.assertEqual(replacement.session_id, first.session_id)
        await self.until(lambda: len(self.launches()) == 2)

    async def test_progress_history_relaunches_outdated_parent_at_start(self):
        first = await self.finished_parent()
        await self.until(lambda: not first.protocol.pending)
        attached = await self.reattach(first, instructions='changed instructions')
        self.assertTrue(attached.outdated)
        self.assertTrue(attached.rejected)
        self.assertFalse(attached._recovery_uncertain)
        await asyncio.wait_for(attached.wait_closed(), 5)
        replacement = await self.start(instructions='changed instructions')
        self.assertEqual(replacement.session_id, first.session_id)
        await self.until(lambda: len(self.launches()) == 2)
        again = await self.reattach(replacement, instructions='changed instructions')
        self.assertFalse(again.outdated)
        self.assertEqual(len(self.launches()), 2)

    async def test_progress_history_with_queued_owner_relaunches_once_after_consumption(self):
        attached = await self.queued_command_survives_restart('owner', completed=True)
        await asyncio.wait_for(attached.wait_closed(), 5)
        self.assertTrue(attached.rejected)
        self.assertEqual(self.turns, ['done:life-hold', 'done:life-next'])
        inputs = read_jsonl(self.root / 'inputs.jsonl')
        queued = [event for event in inputs if event['message']['content'] == 'life-next']
        self.assertEqual(len(queued), 1)
        self.assertFalse(self.callbacks())
        replacement = await self.start(topic='home')
        self.assertEqual(replacement.session_id, attached.session_id)
        await self.until(lambda: len(self.launches()) == 2)
        again = await self.reattach(replacement, topic='home')
        self.assertFalse(again.outdated)
        self.assertEqual(len(self.launches()), 2)

    async def test_bad_live_line_recovers_at_first_idle_completion_after_result(self):
        first = await self.finished_parent()
        await self.until(lambda: not first.protocol.pending)
        (self.root / 'pause-completion').touch()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'bad-line'), 'received')
        await self.until(lambda: (self.root / 'bad-line.ready').exists() and first._recovery_uncertain)
        first.stale = True
        self.assertFalse(first.rejected)
        self.assertFalse(first.idle())
        (self.root / 'bad-line.release').touch()
        await self.until(lambda: (self.root / 'completion.ready').exists() and 'done:bad-line' in self.turns)
        self.assertTrue(first._recovery_uncertain)
        self.assertTrue(first.protocol.pending)
        self.assertFalse(first.rejected)
        (self.root / 'completion.release').touch()
        await asyncio.wait_for(first.wait_closed(), 5)
        self.assertTrue(first.rejected)
        self.assertFalse(first._recovery_uncertain)
        self.assertTrue(first.idle())

    async def test_missing_writes_and_unhandled_objects_do_not_delay_idle_reattach(self):
        self.binary.write_text(self.binary.read_text().replace(
            "'type':'tool_progress'", "'type':'future_native_event'"))
        first = await self.finished_parent()
        await self.until(lambda: not first.protocol.pending)
        (first.process.directory / 'writes.jsonl').rename(self.root / 'saved-writes.jsonl')
        self.assertEqual(first.process.written_lines(), [])
        history = HostClient.history
        with patch.object(HostClient, 'history', lambda client, seq: list(history(client, seq)) + [
                '{}', '{"type":"future_native_event"}']):
            attached = await self.reattach(first, instructions='changed instructions')
        self.assertTrue(attached.rejected)
        self.assertFalse(attached._recovery_uncertain)
        await asyncio.wait_for(attached.wait_closed(), 5)

    async def test_unreadable_host_writes_delay_relaunch_until_a_later_result(self):
        first = await self.finished_parent()
        with self.store.db:
            host = self.store.get('coordinator_host')
            host.pop('fingerprint', None)
            self.store.put('coordinator_host', host)
        with patch.object(HostClient, 'written_lines', side_effect=OSError('unreadable')):
            attached = await self.reattach(first)
        self.assertTrue(attached._recovery_uncertain)
        self.assertFalse(attached.rejected)
        self.assertEqual(await attached.send(str(uuid.uuid4()), 'two'), 'received')
        await self.until(lambda: self.turns == ['done:one', 'done:two'])
        await attached.wait_closed()
        self.assertTrue(attached.rejected)

    async def test_non_object_host_write_delays_relaunch_until_a_later_result(self):
        first = await self.finished_parent()
        with self.store.db:
            host = self.store.get('coordinator_host')
            host.pop('fingerprint', None)
            self.store.put('coordinator_host', host)
        written_lines = HostClient.written_lines
        with patch.object(HostClient, 'written_lines', lambda client: written_lines(client) + ['[]']):
            attached = await self.reattach(first)
        self.assertTrue(attached._recovery_uncertain)
        self.assertFalse(attached.rejected)
        self.assertEqual(await attached.send(str(uuid.uuid4()), 'two'), 'received')
        await self.until(lambda: self.turns == ['done:one', 'done:two'])
        await attached.wait_closed()
        self.assertTrue(attached.rejected)

    async def test_coordinator_session_never_receives_secrets(self):
        calls = []
        launch = HostClient.launch

        async def recorded(directory, spec, **options):
            calls.append(options)
            return await launch(directory, spec, **options)

        with patch('coordinator.parent_state.HostClient.launch', recorded):
            await self.start()
        self.assertEqual(len(calls), 1)
        self.assertEqual(set(calls[0]['private']['env']), {'TORII_MCP_AUTHORITY'})

    async def test_parent_mcp_authority_on_home_and_project_reattach(self):
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('home',1,1,'Home',?,1)",
                                  (str(self.root),))
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('chat',1,2,'Chat',?,1)",
                                  (str(self.root),))
        for topic in ('home', 'chat'):
            with self.subTest(topic=topic):
                await check_parent_authority(self, 'claude', topic)

    async def test_parent_host_from_before_mcp_authority_relaunches_when_idle(self):
        first = await self.finished_parent()
        with self.store.db:
            host = self.store.get('coordinator_host')
            host.pop('mcp')
            self.store.put('coordinator_host', host)
        attached = await self.reattach(first)
        self.assertEqual(attached.host_id, first.host_id)
        self.assertTrue(attached.outdated)
        await attached.wait_closed()
        replacement = await self.start()
        self.assertNotEqual(replacement.host_id, first.host_id)
        again = await self.reattach(replacement)
        self.assertEqual(again.host_id, replacement.host_id)
        self.assertFalse(again.outdated)

    async def test_busy_legacy_parent_keeps_mcp_until_retirement(self):
        from coordinator.log import code_stamp
        from tests.mcp_authority_support import CLI, note_through_server, plain_environment
        project = self.root.resolve() / 'project'
        source = CLI.parents[1] / 'coordinator'
        shutil.copytree(source, project / 'coordinator', ignore=shutil.ignore_patterns('__pycache__'))
        (project / 'scripts').mkdir()
        shutil.copy2(CLI, project / 'scripts')
        shutil.copy2(CLI.with_name('update-watchdog.py'), project / 'scripts')
        entry = project / 'coordinator' / '__main__.py'
        entry.write_text('''import sys
from pathlib import Path
from . import mcp
from .log import code_stamp
from .store import Store

def main():
    store = Store(Path(sys.argv[2]), existing=True)
    mcp.serve(store, code_stamp(Path(__file__).resolve().parents[1]), topic=sys.argv[4].split('=', 1)[1])
''')
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('home',1,1,'Home',?,1)",
                                  (str(self.root),))
        task = self.store.task_create('home', 'Upgrade')['id']
        with patch('coordinator.session.__file__', str(project / 'coordinator' / 'session.py')):
            config = CoordinatorSession.write_mcp_config(self.store, 'home')
        launch = json.loads(config.read_text())['mcpServers']['torii']
        self.binary.write_text(self.binary.read_text().replace("    if text=='slow':", f"""
    if text=='slow':
        import subprocess
        server=json.loads(Path(sys.argv[sys.argv.index('--mcp-config')+1]).read_text())['mcpServers']['torii']
        with subprocess.Popen([server['command'],*server['args']],env=server['env'],
                              stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as pipe:
            for phase in ('before','after'):
                if phase=='after':
                    while not (root/'upgrade.go').exists():
                        time.sleep(.02)
                request=dict(jsonrpc='2.0',id=phase,method='tools/call',
                             params=dict(name='tasks_get',arguments=dict(task={task})))
                print(json.dumps(request),file=pipe.stdin,flush=True)
                (root/phase).write_text(pipe.stdout.readline())
"""))
        service = Service(self.store, None, self.runner, project, code=code_stamp(project))
        service.record_start()
        with patch('coordinator.mcp_authority.private', side_effect=lambda private, token: private):
            first = await self.start(topic='home', mcp_config=config)
        with self.store.db:
            host = self.store.get('coordinator_host')
            host.pop('mcp')
            self.store.put('coordinator_host', host)
        self.assertEqual(await first.send(str(uuid.uuid4()), 'slow'), 'received')
        await until(lambda: (self.root / 'before').exists() and (self.root / 'before').stat().st_size and first.busy)
        self.assertFalse(json.loads((self.root / 'before').read_text())['result']['isError'])
        service.sessions[first.key] = first
        service.record_exit('restart reason=Telegram update')
        await service.shutdown([])
        self.sessions.remove(first)
        shutil.copy2(source / '__main__.py', entry)
        Service(self.store, None, self.runner, project, code=code_stamp(project)).record_start()
        attached = await self.start(topic='home', mcp_config=config)
        self.assertEqual(attached.host_id, first.host_id)
        self.assertTrue(attached.outdated)
        self.assertFalse(attached.idle())

        async def refused(**extra):
            done, reply = await asyncio.to_thread(note_through_server, launch['command'], launch['args'],
                                                  plain_environment(**extra), task)
            self.assertNotEqual(done.returncode, 0)
            self.assertIsNone(reply)
            self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM task_journal').fetchone()[0], 0)

        try:
            await refused(TORII_WORKER_ID='1', TORII_TASK_ID='1')
            await refused()
            (self.root / 'upgrade.go').touch()
            await until(lambda: (self.root / 'slow.started').exists())
            reply = json.loads((self.root / 'after').read_text())
            self.assertIn('result', reply, reply)
            self.assertFalse(reply['result']['isError'])
        finally:
            (self.root / 'upgrade.go').touch()
            (self.root / 'slow.go').touch()
        await until(lambda: self.turns == ['done:slow'])
        await settle(attached.wait_closed())
        replacement = await self.start(topic='home', mcp_config=config)
        self.assertNotEqual(replacement.host_id, first.host_id)
        self.assertEqual(replacement.session_id, first.session_id)
        self.assertTrue(self.store.get('coordinator_host')['mcp'])
        await refused()

    async def test_two_topic_parents_use_distinct_sessions_and_shared_cwd(self):
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('home',1,2,'Home',?,1)''', (str(self.root),))
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('other',1,3,'Other',?,1)''', (str(self.root / 'other'),))
            self.store.put('coordinator_home_topic', 'home')
        home = await self.start(topic='home')
        other = await self.start(topic='other')
        self.assertNotEqual(home.session_id, other.session_id)
        self.assertEqual(self.store.get('coordinator_session'), home.session_id)
        self.assertEqual(self.store.get('coordinator:other_session'), other.session_id)
        homes = [json.loads((self.store.directory / 'hosts' / session.host_id / 'spec.json').read_text())
                 for session in (home, other)]
        self.assertEqual([item['cwd'] for item in homes], [str(self.root)] * 2)

    async def test_account_notice_goes_to_the_main_channel_when_another_shares_its_folder(self):
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('main',1,2,'Main',?,1)''', (str(self.root),))
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('brainstorm',1,3,'Brainstorm',?,1)''', (str(self.root),))
            self.store.put('coordinator_home_topic', 'main')
            self.store.put('coordinator_rotation_from', 'old')
        brainstorm = await self.start(topic='brainstorm')
        self.assertIsNone(self.store.get('coordinator_session'))
        self.assertEqual(self.store.get('coordinator:brainstorm_session'), brainstorm.session_id)
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM outbox').fetchone())
        self.assertIsNotNone(self.store.db.execute(
            "SELECT 1 FROM problems WHERE area='accounts' AND code='rotated'").fetchone())

    async def test_channel_parent_resumes_its_own_session_after_stop(self):
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('home',1,2,'Home',?,1)''', (str(self.root),))
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('other',1,3,'Other',?,1)''', (str(self.root / 'other'),))
            self.store.put('coordinator_home_topic', 'home')
        first = await self.start(topic='other')
        self.assertEqual(await first.send(str(uuid.uuid4()), 'one'), 'received')
        await self.until(lambda: self.turns == ['done:one'])
        await first.stop()
        second = await self.start(topic='other')
        await self.until(lambda: len(self.launches()) == 2)
        args = self.launches()[1]['argv']
        self.assertEqual(Path(args[args.index('--resume') + 1]).resolve(), Path(self.transcript(first)).resolve())
        self.assertEqual(second.session_id, first.session_id)
        self.assertIsNone(self.store.get('coordinator_session'))

    async def test_rejected_turn_rotates_and_names_the_same_message_to_the_new_parent(self):
        service = self.account_service()
        row = self.store.message_save('home', 'owner', 'quota')
        await self.feed_until(lambda: len(self.launches()) == 2 and len(self.inputs()) == 2)
        launches = self.launches()
        self.assertEqual([entry['profile'] for entry in launches],
                         [str(self.root / 'a'), str(self.root / 'b')])
        transferred = self.root / 'b' / 'projects' / 'test' / (service.session.session_id + '.jsonl')
        self.assertEqual(launches[1]['argv'][launches[1]['argv'].index('--resume') + 1], str(transferred))
        self.assertTrue(transferred.is_symlink())
        self.assertEqual(transferred.resolve(), (self.root / 'a' / 'projects' / 'test' /
                                                  (service.session.session_id + '.jsonl')).resolve())
        self.assertEqual([plain(event['message']['content']) for event in self.inputs()],
                         ['[topic=home name="Home" message=1 kind=owner] quota', lost_note(2, 1)])
        self.assertEqual(self.store.db.execute('SELECT delivered FROM messages WHERE id=?',
                                               (row['id'],)).fetchone()[0], 'received')
        self.assertEqual(self.store.get('account_blocks')['a']['reason'], 'quota')
        hosts = sorted((self.store.directory / 'hosts').glob('coordinator-*'))
        self.assertEqual(len(hosts), 2)
        current = self.store.get('coordinator_host')
        self.assertEqual(current['account'], 'b')
        self.assertIn(current['id'], [path.name for path in hosts])
        self.assertEqual({json.loads((path / 'spec.json').read_text())['env']['CLAUDE_CONFIG_DIR'] for path in hosts},
                         {str(self.root / 'a'), str(self.root / 'b')})
        notices = [row['text'] for row in self.store.db.execute('SELECT text FROM outbox')]
        self.assertEqual(notices, [])

    async def test_owner_messages_whose_write_waited_out_their_conversation_retiring_reach_the_next_one(self):
        service = self.account_service()
        photo_path = str(self.root / 'photo.jpg')
        service._attachments = AsyncMock(return_value=[{'path': photo_path, 'mime': 'image/jpeg', 'kind': 'photo'}])
        self.owner_rows('warmup')
        await self.feed_until(lambda: len(self.inputs()) == 1 and service.sessions['home'].idle()
                              and not service.feed_tasks)
        first = service.sessions['home']
        await first.protocol.write_lock.acquire()
        text, photo = self.owner_rows('waited', 'waited photo')
        with self.store.db:
            self.store.db.execute("UPDATE messages SET images=? WHERE id=?",
                                  (json.dumps([{'path': 'photo.jpg'}]), photo))
        await self.feed_until(lambda: self.delivery(photo)[0] == 'sent')
        first.relaunch(first._turn_rows | first._unreplayed)
        first.protocol.write_lock.release()
        await self.feed_until(lambda: service.sessions['home'] is not first and service.sessions['home'].idle()
                              and not service.feed_tasks and len(self.inputs()) == 2)
        delivered = plain(self.inputs()[1]['message']['content'])
        self.assertTrue(delivered.startswith('[topic=home name="Home" message=%d kind=owner] waited\n\n'
                                             '[topic=home name="Home" message=%d kind=owner] waited photo\n'
                                             % (text, photo)), delivered)
        self.assertIn(photo_path, delivered)
        self.assertEqual(self.callbacks(), [])
        self.assertEqual([self.delivery(row) for row in (text, photo)], [('received', 'replayed')] * 2)

    async def test_a_turn_that_spans_a_restart_and_is_rejected_names_its_message(self):
        self.account_service()
        first = await self.start(topic='home')
        row = self.store.message_save('home', 'owner', 'span-reject')['id']
        self.assertEqual(await first.send(message_uuid(row), 'span-reject', row_id=row), 'received')
        await self.until(lambda: (self.root / 'span.started').exists())
        await first.detach()
        self.sessions.remove(first)
        attached = await self.start(topic='home')
        self.assertEqual(attached.host_id, first.host_id)
        (self.root / 'span.go').touch()
        await attached.wait_closed()
        self.assertEqual(self.callbacks(), [LOST_TURN % ('message=%d' % row)])

    async def test_a_reattached_parent_is_sent_again_a_turn_row_its_host_never_got(self):
        first = await self.finished_parent()
        row = self.owner_rows('never written')[0]
        self.store.message_sending(row)
        with self.store.db:
            self.store.put(first.key + '_turn', [row])
        await first.detach()
        self.sessions.remove(first)
        self.store.messages_uncertain()
        attached = await self.start()
        self.assertEqual(attached.host_id, first.host_id)
        self.assertEqual(self.delivery(row), ('pending', None))
        self.assertEqual(await self.deliver(attached, row, 'never written'), 'received')
        await self.until(lambda: 'done:never written' in self.turns)
        await self.until(attached.idle)

    async def test_a_damaged_journal_does_not_send_again_a_row_the_agent_may_have_read(self):
        row = self.owner_rows('slow once')[0]
        first = await self.start()
        self.store.message_sending(row)
        self.assertEqual(await first.send(message_uuid(row), 'slow', row_id=row), 'received')
        await self.until(lambda: (self.root / 'slow.started').exists())
        journal = first.process.directory / 'writes.jsonl'
        journal.write_bytes(b'\x00' * len(journal.read_bytes()))
        await first.detach()
        self.sessions.remove(first)
        self.store.messages_uncertain()
        attached = await self.start()
        self.assertTrue(attached.process.history_damaged)
        self.assertNotEqual(self.delivery(row)[0], 'pending')
        self.assertEqual(sum(event['uuid'] == message_uuid(row) for event in self.inputs()), 1)
        (self.root / 'slow.go').touch()

    async def test_a_service_stop_during_a_relaunch_settles_after_the_old_parent_exits(self):
        self.account_service()
        first = await self.start(topic='home')
        row = self.store.message_save('home', 'owner', 'span-reject')['id']
        await first.send(message_uuid(row), 'span-reject', row_id=row)
        await self.until(lambda: (self.root / 'span.started').exists())
        with patch.object(first.process, 'stop', AsyncMock()):
            first.relaunch(first._turn_rows | first._unreplayed)
            await first.detach()
        self.sessions.remove(first)
        self.assertEqual(self.callbacks(), [])
        self.assertEqual(self.store.get(first.key + '_lost'), [row])
        await HostClient(self.runner.state_dir / 'hosts' / first.host_id).stop()
        await self.start(topic='home')
        self.assertEqual(self.callbacks(), [LOST_TURN % ('message=%d' % row)])
        self.assertIsNone(self.store.get(first.key + '_lost'))

    async def test_a_message_refused_just_before_a_crash_is_named_again_and_not_closed_by_the_next_turn(self):
        refused, later = self.owner_rows('hit-limit', 'later')
        first = await self.start(topic='home')
        with patch.object(first, 'relaunch'):
            self.assertEqual(await self.deliver(first, refused, 'hit-limit'), 'received')
            await self.until(lambda: self.delivery(refused) == ('received', 'refused'))
            await first.detach()
        self.sessions.remove(first)
        attached = await self.start(topic='home')
        self.assertEqual(attached.host_id, first.host_id)
        if await self.deliver(attached, later, 'later') == 'received':
            await self.until(lambda: 'done:later' in self.turns)
        await self.until(lambda: self.callbacks() == [LOST_TURN % ('message=%d' % refused)])
        self.assertIsNone(self.store.db.execute('SELECT 1 FROM parent_reply_owners WHERE message=?', (refused,)).fetchone())

    async def test_a_parent_reattached_idle_with_a_refused_message_stops_and_names_it(self):
        refused = self.owner_rows('hit-limit')[0]
        first = await self.start(topic='home')
        with patch.object(first, 'relaunch'):
            self.assertEqual(await self.deliver(first, refused, 'hit-limit'), 'received')
            await self.until(lambda: self.delivery(refused) == ('received', 'refused'))
            await first.detach()
        self.sessions.remove(first)
        attached = await self.start(topic='home')
        self.assertEqual(attached.host_id, first.host_id)
        await self.until(lambda: self.callbacks() == [LOST_TURN % ('message=%d' % refused)])

    async def test_a_message_queued_behind_a_finished_turn_is_named_after_its_parent_dies(self):
        self.account_service()
        first = await self.start(topic='home')
        running, queued = self.owner_rows('slow', 'no-echo')
        self.assertEqual(await self.deliver(first, running, 'slow'), 'received')
        await self.until(lambda: (self.root / 'slow.started').exists())
        self.assertEqual(await self.deliver(first, queued, 'no-echo'), 'received')
        (self.root / 'slow.go').touch()
        await self.until(lambda: 'done:slow' in self.turns and (self.root / 'no-echo.started').exists())
        await first.detach()
        self.sessions.remove(first)
        await HostClient(self.runner.state_dir / 'hosts' / first.host_id).stop()
        self.store.messages_uncertain()
        exited = await self.start(topic='home')
        self.assertEqual(exited.host_id, first.host_id)
        await exited.wait_closed()
        await self.start(topic='home')
        self.assertEqual(self.callbacks(), [LOST_TURN % ('message=%d' % queued)])

    async def test_a_failed_settle_keeps_its_messages_for_the_next_start(self):
        self.account_service()
        first = await self.start(topic='home')
        shown = self.store.message_save('home', 'owner', 'recorded')['id']
        self.assertEqual(await first.send(message_uuid(shown), 'recorded', row_id=shown), 'received')
        await self.until(lambda: 'done:recorded' in self.turns)
        unsent = self.store.message_save('home', 'owner', 'unsent')['id']
        with self.store.db:
            self.store.put(first.key + '_lost', [shown, unsent])
        with patch.object(self.store, 'message_save', side_effect=sqlite3.OperationalError('locked')):
            with self.assertRaises(sqlite3.OperationalError):
                first._settle({shown, unsent})
        self.assertEqual(self.store.get(first.key + '_lost'), [shown, unsent])

    async def test_a_message_the_agent_may_have_started_is_named_with_its_text_and_not_sent_again(self):
        self.account_service()
        first = await self.start(topic='home')
        started, written, refused, waiting = self.owner_rows('started', 'written', 'refused', 'waiting')
        with self.store.db:
            self.store.db.execute("UPDATE messages SET images='[{\"path\":\"photo.jpg\"}]' WHERE id=?", (written,))
            self.store.db.execute("UPDATE messages SET delivered='received',receipt='replayed' WHERE id=?", (started,))
            self.store.db.execute("UPDATE messages SET delivered='uncertain',receipt='service_restarted' WHERE id=?",
                                  (written,))
            self.store.db.execute("UPDATE messages SET delivered='received',receipt='refused' WHERE id=?", (refused,))
        with patch.object(first, 'receipt_rows', return_value=set()):
            first._settle({started, written, refused, waiting})
        self.assertEqual([self.delivery(row) for row in (started, written, refused, waiting)],
                         [('received', 'turn_lost'), ('received', 'turn_lost'), ('pending', None), ('pending', None)])
        self.assertEqual(self.callbacks(), [
            UNSEEN_TURN % ('message=%d, message=%d' % (started, written)) +
            '\nMessage %d: started\nMessage %d: written%s' % (started, written, ATTACHMENTS_LEFT_OUT)])
        notice = self.store.db.execute("SELECT id FROM messages WHERE kind='callback'").fetchone()[0]
        self.store.message_sending(notice)
        with patch.object(first, 'receipt_rows', return_value=set()):
            first._settle({notice})
        self.assertEqual(self.delivery(notice), ('pending', None))
        self.assertEqual(len(self.callbacks()), 1)

    def test_a_notice_that_repeats_many_long_messages_is_split_and_names_every_one_in_full(self):
        from coordinator import parent_state
        texts = ['request %d ' % number + 'x' * 3000 for number in range(7)] + ['y' * 20000]
        rows = self.owner_rows(*texts)
        for row in rows:
            self.store.message_sending(row)
        parent_state.settle(self.store, 'coordinator', rows, lambda found: set())
        notices = self.callbacks()
        self.assertEqual([len(notice) <= parent_state.RESTART_NOTICE_CHARS for notice in notices], [True] * 4 + [False])
        for row, text in zip(rows, texts):
            self.assertEqual([('message=%d' % row in notice, '\nMessage %d: %s' % (row, text) in notice)
                              for notice in notices].count((True, True)), 1)
        self.assertEqual(sorted(row for named in self.store.get('coordinator_lost_turns').values() for row in named), rows)

    async def test_an_answered_message_a_truncated_transcript_lacks_is_not_sent_again(self):
        self.account_service()
        first = await self.start(topic='home')
        row, = self.owner_rows('answered')
        self.store.message_sending(row)
        self.store.message_delivered(row, 'received')
        with self.store.db:
            parent_replies.started(first, 'closed', [row])
            parent_replies.completed(first, 'closed', [row], 'answer')
            self.store.put(first.key + '_lost', [row])
        with patch.object(first, 'receipt_rows', return_value=set()):
            first._settle({row})
        self.assertEqual(self.delivery(row)[0], 'received')
        self.assertEqual(self.callbacks(), [])
        self.assertIsNone(self.store.get(first.key + '_lost'))

    async def test_parent_moves_after_a_turn_reaches_the_fixed_99_percent_point(self):
        self.account_service()
        first = await self.start(topic='home')
        self.assertEqual(first.account_alias, 'a')
        self.assertEqual(await first.send(str(uuid.uuid4()), 'threshold'), 'received')
        await self.until(lambda: self.turns == ['done:threshold'])
        self.assertEqual(self.store.get('active_account'), 'b')
        await first.wait_closed()
        self.assertTrue(first.rejected)

    async def test_parent_finishes_queued_turns_before_restarting_at_threshold(self):
        self.account_service()
        source = self.binary.read_text()
        before = '            print(json.dumps(line),flush=True)\n        continue'
        after = '''            if line.get('state') == 'completed' and line.get('command_uuid') == event['uuid']:
                complete()
            print(json.dumps(line),flush=True)
        continue'''
        self.assertEqual(source.count(before), 1)
        self.binary.write_text(source.replace(before, after))
        (self.root / 'pause-completion').touch()
        first = await self.start(topic='home')
        self.assertEqual(await first.send(str(uuid.uuid4()), 'life-hold'), 'received')
        await self.until(lambda: (self.root / 'life-hold.started').exists())
        status = self.store.get('account_status')
        status['a']['usage']['seven_day']['utilization'] = 99
        with self.store.db:
            self.store.put('account_status', status)
        self.assertEqual(first.router.activate(model='native-default'), 'b')
        self.assertEqual(await first.send(str(uuid.uuid4()), 'life-next'), 'received')
        await self.until(lambda: (self.root / 'completion.ready').exists()
                         and self.turns == ['done:life-hold', 'done:life-next'])
        self.assertEqual(self.turns, ['done:life-hold', 'done:life-next'])
        self.assertFalse(first.rejected)
        self.assertFalse(first.closed)
        self.assertFalse(first.idle())
        self.assertEqual(len(self.launches()), 1)
        (self.root / 'completion.release').touch()
        await first.wait_closed()
        self.assertTrue(first.rejected)

    async def test_reattached_parent_mid_turn_finishes_before_restarting_at_threshold(self):
        self.account_service()
        first = await self.start(topic='home')
        self.assertEqual(first.account_alias, 'a')
        self.assertEqual(await first.send(str(uuid.uuid4()), 'slow'), 'received')
        await self.until(lambda: (self.root / 'slow.started').exists() and first.busy)
        await first.detach()
        self.sessions.remove(first)
        status = self.store.get('account_status')
        status['a']['usage']['seven_day']['utilization'] = 99
        with self.store.db:
            self.store.put('account_status', status)
        attached = await self.start(topic='home')
        self.assertEqual(attached.host_id, first.host_id)
        self.assertEqual(attached.router.activate(model='native-default'), 'b')
        (self.root / 'slow.go').touch()
        await self.until(lambda: self.turns == ['done:slow'])
        self.assertEqual(self.turns, ['done:slow'])
        await attached.wait_closed()
        self.assertTrue(attached.rejected)

    async def test_owner_coordinator_model_setting_wins_over_the_command_line_default(self):
        self.account_service()
        with self.store.db:
            self.store.put('coordinator_model', 'claude-opus-5-5')
        row = self.store.message_save('home', 'owner', 'hello')['id']
        await self.feed_until(lambda: self.launches() and self.store.db.execute(
            'SELECT delivered FROM messages WHERE id=?', (row,)).fetchone()[0] == 'received')
        argv = self.launches()[0]['argv']
        snapshot_flag = argv.index('--system-prompt-snapshot')
        self.assertEqual(argv[snapshot_flag:snapshot_flag + 2], ['--system-prompt-snapshot', 'off'])
        denied = argv.index('--disallowedTools')
        self.assertEqual(argv[denied + 1], 'SendUserFile')
        self.assertEqual(argv[argv.index('--model') + 1], 'claude-opus-5-5')
        self.assertEqual(argv[argv.index('--effort') + 1], 'medium')
        settings = json.loads(argv[argv.index('--settings') + 1])
        memory_directory = (self.store.directory / 'chats' / 'home' / 'memory').resolve()
        self.assertEqual(settings, {'ultracode': False, 'autoMemoryDirectory': str(memory_directory),
            'claudeMdExcludes': [str(parent / name) for parent in Path.home().parents
                                for name in ('CLAUDE.md', 'CLAUDE.local.md', '.claude/CLAUDE.md')],
            'disableAllHooks': False, 'hooks': claude_hooks(), 'enabledPlugins': {'pstack@pstack-claude': False}})
        self.assertTrue(memory_directory.is_dir())

    async def test_parent_memory_setting_resolves_an_existing_directory_symlink(self):
        self.account_service()
        target = self.root / 'shared-memory'
        target.mkdir()
        link = self.store.directory / 'chats' / 'home' / 'memory'
        link.parent.mkdir(parents=True)
        link.symlink_to(target, target_is_directory=True)
        row = self.store.message_save('home', 'owner', 'hello')['id']
        await self.feed_until(lambda: self.launches() and self.store.db.execute(
            'SELECT delivered FROM messages WHERE id=?', (row,)).fetchone()[0] == 'received')
        argv = self.launches()[0]['argv']
        settings = json.loads(argv[argv.index('--settings') + 1])
        self.assertEqual(settings['autoMemoryDirectory'], str(target.resolve()))
        self.assertTrue(target.is_dir())

    async def test_memory_cap_warning_is_sent_once_per_over_cap_period(self):
        self.account_service()
        session = await self.start(topic='home')
        index = self.store.directory / 'chats' / 'home' / 'memory' / 'MEMORY.md'
        index.write_text('line\n' * 41)
        sent = []

        async def steer(message_id, text):
            self.assertFalse(self.store.db.in_transaction)
            sent.append(text)
            return 'received'

        with patch.object(session.control, 'steer', side_effect=steer):
            with self.assertLogs('coordinator.problems', level='WARNING'):
                await session.send(str(uuid.uuid4()), 'first')
            await session.send(str(uuid.uuid4()), 'second')
            index.write_text('short\n')
            await session.send(str(uuid.uuid4()), 'third')
            index.write_text('line\n' * 41)
            with self.assertLogs('coordinator.problems', level='WARNING'):
                await session.send(str(uuid.uuid4()), 'fourth')
        self.assertEqual(['exceeds 40 lines' in text for text in sent], [True, False, False, True])

    async def test_command_line_coordinator_model_applies_without_the_setting(self):
        self.account_service()
        row = self.store.message_save('home', 'owner', 'hello')['id']
        await self.feed_until(lambda: self.launches() and self.store.db.execute(
            'SELECT delivered FROM messages WHERE id=?', (row,)).fetchone()[0] == 'received')
        argv = self.launches()[0]['argv']
        self.assertEqual(argv[argv.index('--model') + 1], 'model')

    async def test_all_accounts_blocked_notifies_once_and_waits_for_reset(self):
        self.account_service()
        factory = self.service.session_factory
        attempts = []

        async def counted(*args, **kwargs):
            attempts.append(True)
            return await factory(*args, **kwargs)

        self.service.session_factory = counted
        self.store.message_save('home', 'owner', 'reject-everywhere')
        await self.feed_until(lambda: self.store.get('coordinator_account_retry_at') is not None)
        launches = len(self.launches())
        self.assertEqual(launches, 2)
        self.assertEqual(len(attempts), 3)
        self.assertGreater(self.store.get('coordinator_account_retry_at'), time.time())
        for _ in range(5):
            await self.service.feed_once()
        self.assertEqual(len(self.launches()), launches)
        self.assertEqual(len(attempts), 3)
        notices = [row['text'] for row in self.store.db.execute('SELECT text FROM outbox')]
        self.assertEqual(len([text for text in notices if 'No Claude account is available' in text]), 1)
        self.assertIn(datetime.fromtimestamp(self.store.get('coordinator_account_retry_at'),
                                         timezone.utc).isoformat(), notices[-1])
        retry_at = self.store.get('coordinator_account_retry_at')
        with patch('coordinator.service.time.time', return_value=retry_at + 1):
            with self.store.db:
                status = self.store.get('account_status')
                for snapshot in status.values():
                    snapshot['observed_at'] = retry_at + 1
                self.store.put('account_status', status)
            await self.feed_until(lambda: len(self.launches()) == 3)
        self.assertEqual(len(attempts), 4)

    async def test_two_turns_in_one_process(self):
        (self.root / 'mcp.json').write_text('{"mcpServers":{}}')
        session = await self.start(mcp_config=self.root / 'mcp.json')
        first = str(uuid.uuid4())
        second = str(uuid.uuid4())
        self.assertEqual(await session.send(first, 'one'), 'received')
        await self.until(lambda: len(self.turns) == 1)
        self.assertFalse(session.busy)
        self.assertEqual(await session.send(second, 'two'), 'received')
        await self.until(lambda: len(self.turns) == 2)
        self.assertEqual(await session.send(second, 'ignored duplicate'), 'received')
        self.assertEqual(self.turns, ['done:one', 'done:two'])
        self.assertFalse(session.closed)
        self.assertEqual(len(self.launches()), 1)
        self.assertEqual([event['uuid'] for event in self.inputs()], [first, second])
        self.assertFalse(session.busy)
        self.assertEqual(Path(session.log_path).stat().st_mode & 0o777, 0o600)
        args = self.launches()[0]['argv']
        self.assertEqual(args[args.index('--session-id') + 1], session.session_id)
        self.assertIn('instructions' + MEMORY_NOTE + '\nCurrent usage policy:\n', args[args.index('--append-system-prompt') + 1])
        self.assertEqual(args[args.index('--mcp-config') + 1], str(self.root / 'mcp.json'))

    async def test_parent_launches_with_shared_mcp_and_keeps_values_out_of_captures(self):
        self.enable_chat_mcp()
        home = self.root / 'home'
        home.mkdir()
        value = 'FAKE-SHARED-MCP-HEADER-VALUE'
        entries = {name: {'type': 'http', 'url': 'http://127.0.0.1:1/' + name,
                          'headers': {'Authorization': value}}
                   for name in ('example-mcp', 'other-mcp')}
        (home / '.claude.json').write_text(json.dumps({'mcpServers': entries}))
        script = self.binary.read_text()
        script = script.replace('root=Path(__file__).parent\n',
                                'root=Path(__file__).parent\n'
                                "config=json.loads(Path(sys.argv[sys.argv.index('--mcp-config')+2]).read_text())\n"
                                "print(config['mcpServers']['example-mcp']['headers']['Authorization'],"
                                "file=sys.stderr,flush=True)\n")
        self.binary.write_text(script)
        with patch.dict(os.environ, {'HOME': str(home)}):
            session = await self.start()
        await self.until(lambda: len(self.launches()) == 1)
        args = self.launches()[0]['argv']
        index = args.index('--mcp-config')
        shared_mcp_path = Path(args[index + 2])
        coordinator_path = CoordinatorSession.write_mcp_config(self.store, 'home')
        self.assertEqual(args[index + 1:], [str(coordinator_path), str(shared_mcp_path)])
        coordinator_config = json.loads(coordinator_path.read_text())
        self.assertNotIn('alwaysLoad', coordinator_config['mcpServers']['torii'])
        self.assertEqual(shared_mcp_path.parent, self.store.directory / 'shared-mcp')
        shared_mcp_config = json.loads(shared_mcp_path.read_text())
        self.assertEqual(shared_mcp_config, {'mcpServers': {
            name: dict(entry, headers={**entry['headers'], 'X-Torii-Topic': 'home'})
            for name, entry in entries.items()}})
        self.assertNotIn('alwaysLoad', shared_mcp_config['mcpServers']['example-mcp'])
        self.assertEqual(shared_mcp_path.stat().st_mode & 0o777, 0o600)
        host = self.runner.state_dir / 'hosts' / session.host_id
        for path in host.iterdir():
            if path.is_file():
                self.assertNotIn(value, path.read_text(errors='replace'), path.name)
        self.assertNotIn(value, json.dumps(self.problems()))
        self.assertNotIn(value, ''.join(self.store.db.iterdump()))
        self.assertNotIn(value, coordinator_path.read_text())

    async def test_parent_uses_only_its_chat_mcp_selection(self):
        self.enable_chat_mcp()
        self.store.put('chat_config:home', {'mcp_servers': ['example-mcp']})
        self.store.put('chat_config:other', {'mcp_servers': ['other-mcp']})
        await self.start()
        await self.until(lambda: len(self.launches()) == 1)
        args = self.launches()[0]['argv']
        config = json.loads(Path(args[args.index('--mcp-config') + 2]).read_text())
        self.assertEqual(list(config['mcpServers']), ['example-mcp'])

    async def test_mid_turn_message_is_received_without_closing_process(self):
        session = await self.start()
        self.assertEqual(await session.send(str(uuid.uuid4()), 'hold'), 'received')
        await self.until(lambda: (self.root / 'hold.started').exists())
        self.assertTrue(session.busy)
        follow = str(uuid.uuid4())
        self.assertEqual(await session.send(follow, 'follow'), 'received')
        await self.until(lambda: len(self.turns) == 2)
        self.assertEqual(self.turns, ['done:hold', 'done:follow'])
        self.assertFalse(session.closed)
        self.assertEqual(len(self.launches()), 1)

    async def test_written_input_is_the_receipt_without_waiting_for_the_turn(self):
        session = await self.start(receipt_timeout=30)
        started = time.monotonic()
        self.assertEqual(await session.send(str(uuid.uuid4()), 'no-echo'), 'received')
        self.assertLess(time.monotonic() - started, 10)
        await self.until(lambda: (self.root / 'no-echo.started').exists())
        self.assertEqual(await session.send(str(uuid.uuid4()), 'two'), 'received')
        await self.until(lambda: self.turns == ['done:two'])

    async def test_late_replay_clears_an_uncertain_message(self):
        session = await self.start()
        row, = self.owner_rows('late')
        with self.store.db:
            self.store.db.execute("UPDATE messages SET delivered='uncertain',receipt='uncertain' WHERE id=?", (row,))
        await session.send(message_uuid(row), 'late', row_id=row)
        await self.until(lambda: self.delivery(row) == ('received', 'replayed'))

    async def test_session_closing_before_replay_leaves_written_messages_uncertain(self):
        session = await self.start()
        quiet, dying = self.owner_rows('no-echo', 'die')
        self.assertEqual(await self.deliver(session, quiet, 'no-echo'), 'received')
        await self.until(lambda: (self.root / 'no-echo.started').exists())
        await self.deliver(session, dying, 'die')
        await session.wait_closed()
        self.assertEqual(self.delivery(quiet), ('uncertain', 'session_closed'))
        self.assertEqual(self.delivery(dying)[0], 'uncertain')

    async def test_replayed_message_stays_received_when_the_session_closes(self):
        session = await self.start()
        row, = self.owner_rows('one')
        self.assertEqual(await self.deliver(session, row, 'one'), 'received')
        await self.until(lambda: self.turns == ['done:one'])
        await session.stop()
        self.assertEqual(self.delivery(row)[0], 'received')

    async def test_parent_selection_attaches_exited_claude_and_replays_reactions_and_receipts(self):
        from coordinator import parent
        from coordinator.host import HostClient
        session = await self.start()
        quiet, completed = self.owner_rows('no-echo', 'one')
        await self.deliver(session, quiet, 'no-echo')
        with self.store.db:
            self.store.db.execute("UPDATE messages SET receipt='written' WHERE id=?", (quiet,))
        await self.until(lambda: (self.root / 'no-echo.started').exists())
        directory = session.process.directory
        await session.detach()
        self.sessions.remove(session)
        await session.process.request('write', line=json.dumps(session.protocol.user(message_uuid(completed), 'one')))
        self.store.message_sending(completed)
        session.process.stdin.close()
        await self.until(lambda: HostClient(directory).state == 'exited')
        session = await parent.start(self.store, self.runner, self.root, 'model', 'instructions',
                                     on_turn=self.turns.append)
        self.sessions.append(session)
        self.assertEqual(session.process.directory, directory)
        await session.wait_closed()
        self.assertEqual(self.turns, ['done:one'])
        self.assertEqual(self.delivery(quiet), ('uncertain', 'session_closed'))
        self.assertEqual(self.delivery(completed), ('received', 'replayed'))
        self.assertIsNone(self.store.db.execute('SELECT reaction_desired FROM messages WHERE id=?',
                                              (completed,)).fetchone()[0])

    async def test_resume_after_stop_uses_saved_session(self):
        session = await self.start()
        self.assertEqual(await session.send(str(uuid.uuid4()), 'one'), 'received')
        await self.until(lambda: self.turns == ['done:one'])
        await session.stop()
        resumed = await self.start()
        self.assertEqual(await resumed.send(str(uuid.uuid4()), 'two'), 'received')
        await self.until(lambda: self.turns == ['done:one', 'done:two'])
        args = self.launches()[1]['argv']
        self.assertEqual(args[args.index('--resume') + 1], self.transcript(session))
        self.assertEqual(resumed.session_id, session.session_id)

    async def test_resumed_parent_reads_changed_shared_mcp_source(self):
        self.enable_chat_mcp()
        home = self.root / 'home'
        home.mkdir()
        source = home / '.claude.json'
        first_entry = {'type': 'http', 'url': 'http://127.0.0.1:1/work', 'headers': {}}
        second_entry = {'type': 'http', 'url': 'http://127.0.0.1:2/work', 'headers': {}}
        source.write_text(json.dumps({'mcpServers': {'example-mcp': first_entry}}))
        with patch.dict(os.environ, {'HOME': str(home)}):
            first = await self.start()
            self.assertEqual(await first.send(str(uuid.uuid4()), 'one'), 'received')
            await self.until(lambda: self.turns == ['done:one'])
            await first.stop()
            source.write_text(json.dumps({'mcpServers': {'example-mcp': second_entry}}))
            resumed = await self.start()
        await self.until(lambda: len(self.launches()) == 2)
        args = self.launches()[1]['argv']
        self.assertIn('--resume', args)
        shared_mcp_path = Path(args[-1])
        self.assertEqual(args[-2:], [str(CoordinatorSession.write_mcp_config(self.store, 'home')), str(shared_mcp_path)])
        self.assertEqual(json.loads(shared_mcp_path.read_text()),
                         {'mcpServers': {'example-mcp': dict(second_entry, headers={'X-Torii-Topic': 'home'})}})
        self.assertEqual(resumed.session_id, first.session_id)

    async def test_resumed_parent_that_exits_early_keeps_its_saved_session(self):
        session = await self.start()
        self.assertEqual(await session.send(str(uuid.uuid4()), 'one'), 'received')
        await self.until(lambda: self.turns == ['done:one'])
        await session.stop()
        (self.root / 'resume-crashes').touch()
        crashed = await self.start()
        await HostClient(self.runner.state_dir / 'hosts' / crashed.host_id).request('write', line='release')
        await self.until(lambda: (self.root / 'release-echo').exists())
        await crashed.wait_closed()
        (self.root / 'resume-crashes').unlink()
        (self.root / 'resume-fails').touch()
        failed = await self.start()
        row, = self.owner_rows('lost')
        await self.deliver(failed, row, 'lost')
        await failed.wait_closed()
        (self.root / 'resume-fails').unlink()
        resumed = await self.start()
        await self.until(lambda: len(self.launches()) == 4)
        self.assertEqual([launch['argv'][launch['argv'].index('--resume') + 1] for launch in self.launches()[1:]],
                         [self.transcript(session)] * 3)
        self.assertEqual(resumed.session_id, session.session_id)
        self.assertEqual(self.store.get('coordinator_session'), session.session_id)
        self.assertEqual(self.delivery(row), ('received', 'turn_lost'))
        self.assertEqual(self.callbacks(), [UNSEEN_TURN % ('message=%d' % row) + '\nMessage %d: lost' % row])

    async def test_service_keeps_the_saved_session_when_a_resumed_parent_exits_early(self):
        service = self.account_service()

        def replayed(row):
            return self.store.db.execute('SELECT receipt FROM messages WHERE id=?', (row,)).fetchone()[0] == 'replayed'

        first = self.store.message_save('home', 'owner', 'hello')['id']
        await self.feed_until(lambda: replayed(first))
        saved = self.store.get('coordinator_session')
        (self.root / 'resume-crashes').touch()
        await service.session.stop()
        await self.feed_until(lambda: len(self.launches()) >= 2)
        resumed = service.session
        await HostClient(self.runner.state_dir / 'hosts' / resumed.host_id).request('write', line='release')
        await self.until(lambda: (self.root / 'release-echo').exists())
        await service.session.wait_closed()
        (self.root / 'resume-crashes').unlink()
        later = self.store.message_save('home', 'owner', 'later')['id']
        await self.feed_until(lambda: replayed(later))
        self.assertEqual(self.store.get('coordinator_session'), saved)
        self.assertEqual(service.session.session_id, saved)
        self.assertTrue(all('--resume' in launch['argv'] for launch in self.launches()[1:]))

    async def test_resume_without_its_transcript_starts_a_fresh_session(self):
        profile = self.root / 'a'
        profile.mkdir()
        with self.store.db:
            self.store.put('accounts', {'a': {'config_dir': str(profile), 'enabled': True}})
            self.store.put('account_status', {'a': {'identity': {'email': 'a@example.com', 'logged_in': True},
                'observed_at': time.time(), 'usage': {'seven_day': {'utilization': 10,
                'resets_at': time.time() + 3600}}}})
        session = await self.start()
        self.assertEqual(await session.send(str(uuid.uuid4()), 'one'), 'received')
        await self.until(lambda: self.turns == ['done:one'])
        await session.stop()
        for transcript in profile.glob('projects/*/' + session.session_id + '.jsonl'):
            transcript.unlink()
        fresh = await self.start()
        await self.until(lambda: len(self.launches()) == 2)
        args = self.launches()[1]['argv']
        self.assertNotIn('--resume', args)
        self.assertEqual(args[args.index('--session-id') + 1], fresh.session_id)
        self.assertNotEqual(fresh.session_id, session.session_id)
        self.assertTrue(fresh.resume_failed)
        self.assertEqual(self.store.get('coordinator_session'), fresh.session_id)
        lost, = [detail for area, code, detail in self.problems() if code == 'resume-lost']
        self.assertIn(session.session_id, lost)

    async def test_reattached_parent_still_sees_its_running_background_task(self):
        session = await self.start()
        self.assertEqual(await session.send(str(uuid.uuid4()), 'bg'), 'received')
        await self.until(lambda: self.turns == ['done:bg'])
        self.assertEqual(session.protocol.background, [{'id': 'b1', 'status': 'running'}])
        await session.detach()
        self.sessions.remove(session)
        attached = await self.start()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertEqual(attached.protocol.background, [{'id': 'b1', 'status': 'running'}])

    async def test_provider_event_after_the_turn_counts_as_activity(self):
        session = await self.start()
        (self.root / 'hold-after-turn').touch()
        self.assertEqual(await session.send(str(uuid.uuid4()), 'bg-done'), 'received')
        await self.until(lambda: self.turns == ['done:bg-done'])
        await self.until(session.idle)
        ended = session.last_turn_at
        (self.root / 'after-turn.release').touch()
        await self.until(lambda: session.last_turn_at > ended)

    async def test_skill_list_change_after_the_turn_is_not_activity(self):
        session = await self.start()
        (self.root / 'hold-after-turn').touch()
        self.assertEqual(await session.send(str(uuid.uuid4()), 'cmds'), 'received')
        await self.until(lambda: self.turns == ['done:cmds'])
        await self.until(session.idle)
        ended = session.last_turn_at
        self.store.consumed_flush()
        seq = self.store.get('coordinator_host_seq')
        (self.root / 'after-turn.release').touch()
        await self.until(lambda: self.store.consumed_flush() or self.store.get('coordinator_host_seq') > seq)
        self.assertEqual(session.last_turn_at, ended)

    async def test_reattached_main_parent_confirms_another_channels_replayed_row(self):
        with self.store.db:
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('home',1,2,'Home',?,1)''', (str(self.root),))
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES ('other',1,3,'Other',?,1)''', (str(self.root / 'other'),))
            self.store.put('coordinator_home_topic', 'home')
        session = await self.start(topic='home')
        await session.detach()
        self.sessions.remove(session)
        row = self.store.message_save('other', 'owner', 'queued before the split')['id']
        with self.store.db:
            self.store.db.execute("UPDATE messages SET delivered='uncertain',receipt='service_restarted' "
                                  "WHERE id=?", (row,))
        attached = await self.start(topic='home')
        self.assertEqual(await attached.send(message_uuid(row), 'queued before the split'), 'received')
        await self.until(lambda: self.delivery(row)[0] == 'received')

    async def test_dead_process_closes_session(self):
        session = await self.start()
        await session.send(str(uuid.uuid4()), 'die')
        await session.wait_closed()
        self.assertTrue(session.closed)
        self.assertEqual(await session.send(str(uuid.uuid4()), 'later'), 'closed')
        self.assertEqual(self.store.get('coordinator_session'), session.session_id)

    async def test_process_exit_the_service_did_not_ask_for_is_an_error_problem(self):
        session = await self.start()
        with self.assertLogs('coordinator.problems', 'ERROR') as logs:
            await session.send(str(uuid.uuid4()), 'die')
            await session.wait_closed()
        self.assertEqual(self.problems(), [('coordinator', 'session-closed', 'exit=3 failure=none')])
        self.assertIn('ERROR:coordinator.problems:problem area=coordinator code=session-closed', logs.output[0])

    async def test_repeated_session_closures_are_limited_to_one_per_five_minutes(self):
        for now in (1700000000, 1700000299, 1700000300):
            session = await self.start()
            with patch('coordinator.problems.time.time', return_value=now):
                await session.send(str(uuid.uuid4()), 'die')
                await session.wait_closed()
        self.assertEqual(len(self.problems()), 2)
        self.assertIn('repeated=1', self.problems()[-1][2])

    async def test_reader_failure_is_saved_and_named_when_the_session_closes(self):
        session = await self.start()

        def broken(event):
            raise RuntimeError('reader broke')
        session.protocol.handle = broken
        with self.assertLogs('coordinator.problems', 'ERROR'):
            await session.send(str(uuid.uuid4()), 'hello')
            await session.wait_closed()
        (area, code, detail), closed = self.problems()
        self.assertEqual((area, code), ('coordinator', 'reader-failed'))
        self.assertRegex(detail, r'^RuntimeError: reader broke at test_session\.py:\d+$')
        self.assertEqual(closed[:2], ('coordinator', 'session-closed'))
        self.assertIn('failure=RuntimeError: reader broke', closed[2])

    async def test_requested_stop_and_detach_save_no_problem(self):
        session = await self.start()
        await session.stop()
        self.sessions.remove(session)
        session = await self.start()
        await session.detach()
        self.sessions.remove(session)
        attached = await self.start()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertEqual(self.problems(), [])

    async def test_lock_refuses_second_owner(self):
        session = await self.start()
        with self.assertRaises(BlockingIOError):
            await CoordinatorSession.start(self.store, self.runner, self.root, 'model', 'instructions')
        self.assertFalse(session.closed)
        await self.until(lambda: (self.root / 'launches.jsonl').exists())
        self.assertEqual(len(self.launches()), 1)

    async def test_external_writer_refuses_start(self):
        async def external(provider, session_id):
            return True
        self.runner._external_writer = external
        with self.assertRaisesRegex(RuntimeError, 'external native process'):
            await CoordinatorSession.start(self.store, self.runner, self.root, 'model', 'instructions')
        self.assertFalse((self.root / 'launches.jsonl').exists())

    def test_restarted_prompt_lists_saved_work(self):
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd) VALUES (?,?,?,?,?)',
                                  ('home', 1, 1, 'Home', str(self.root)))
        job = self.store.task_create('home', 'Build')
        with self.store.db:
            worker = self.store.db.execute('''INSERT INTO workers
                (task,topic,provider,prompt,status,work,created,updated) VALUES (?,?,?,?,?,?,?,?)''',
                (job['id'], 'home', 'codex', 'Build', 'running', 'development', 1, 1)).lastrowid
        prompt = CoordinatorSession.restarted_prompt([job], store=self.store)
        self.assertIn('Worker %d: Job %d (#%d, Home [home]), codex, running' % (worker, job['id'], job['number']), prompt)
        self.assertIn('Job %d (#%d, Home [home]): Build' % (job['id'], job['number']), prompt)


class RestartPromptTests(unittest.TestCase):
    def test_uncertain_messages_are_capped_by_count_and_size(self):
        rows = [{'id': number, 'topic': 'home', 'kind': 'owner', 'text': 'm%d ' % number + 'x' * 30000}
                for number in range(1, 41)]
        prompt = CoordinatorSession.restarted_prompt([], rows)
        shown = [line for line in prompt.splitlines() if line.startswith('Uncertain message ')]
        self.assertEqual([int(line.split()[2]) for line in shown], list(range(40, 40 - len(shown), -1)))
        self.assertLessEqual(len(shown), RESTART_MESSAGES)
        self.assertTrue(all(len(line.split(': ', 1)[1]) <= RESTART_MESSAGE_HEAD + 1 for line in shown))
        self.assertIn('%d uncertain messages not shown.' % (40 - len(shown)), prompt)
        self.assertLess(len(prompt), RESTART_MESSAGE_CHARS + 2000)

    def test_large_restart_prompt_has_fixed_bound(self):
        tasks, workers = restart_work_rows(1000, 1000)
        tasks[0]['title'] = 'z' * 201
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        store = Store(Path(temporary.name) / 'state')
        self.addCleanup(store.db.close)
        with store.db:
            store.db.executemany('INSERT INTO topics(id,chat,thread,name,cwd) VALUES (?,?,?,?,?)',
                                 [('channel-%d' % number, 1, number, 'Channel ' + 'x' * 270, temporary.name)
                                  for number in range(7)])
            store.db.executemany('''INSERT INTO tasks(id,topic,number,title,notes,updated,created)
                VALUES (?,?,?,?,?,?,?)''', [(row['id'], row['topic'], row['number'], row['title'],
                                           row['notes'], row['updated'], 1) for row in tasks])
            store.db.executemany('''INSERT INTO workers(id,task,topic,provider,prompt,status,created,updated)
                VALUES (?,?,?,?,?,?,?,?)''', [(row['id'], row['task'], row['topic'], row['provider'],
                                             'Build', row['status'], 1, 1) for row in workers])
        rows = [{'id': number, 'topic': 'home', 'kind': 'owner', 'text': 'x' * 30000}
                for number in range(1, 41)]
        prompt = CoordinatorSession.restarted_prompt(tasks, rows, store=store)
        self.assertLessEqual(len(prompt), 8000)
        lines = prompt.splitlines()
        self.assertEqual(lines[0], 'The service restarted. Open jobs:')
        self.assertTrue(lines[1].startswith('Worker 1000: Job 1000 '))
        self.assertTrue(lines[-1].startswith('Inspect current state before acting.'))
        shown = sum(line.startswith('Uncertain message ') for line in lines)
        self.assertGreater(shown, 0)
        self.assertIn('%d uncertain messages not shown.' % (len(rows) - shown), lines)

    def test_short_uncertain_messages_are_shown_whole(self):
        rows = [{'id': 1, 'topic': 'home', 'kind': 'owner', 'text': 'check the build'}]
        prompt = CoordinatorSession.restarted_prompt([], rows)
        self.assertIn('Uncertain message 1 (owner): check the build', prompt)
        self.assertNotIn('not shown', prompt)

    def test_transcript_shows_turn_starts_and_mid_turn_queued_messages(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'session.jsonl'
            started, queued, missing, attachment_parent = (message_uuid(number) for number in (1, 2, 3, 4))
            path.write_text('\n'.join(json.dumps(entry) for entry in (
                {'type': 'user', 'uuid': started, 'message': {'role': 'user', 'content': 'one'}},
                {'type': 'attachment', 'uuid': str(uuid.uuid4()),
                 'attachment': {'type': 'queued_command', 'source_uuid': queued, 'prompt': 'two'}},
                {'type': 'attachment', 'uuid': str(uuid.uuid4()), 'parentUuid': attachment_parent,
                 'attachment': {'type': 'total_tokens_reminder'}},
                {'type': 'assistant', 'message': {'content': 'mentions ' + missing}})) + '\nnot json ' + missing + '\n')
            self.assertEqual(transcript_receipts(path, {started, queued, missing, attachment_parent}),
                             {started, queued})


class MessageTagTests(unittest.TestCase):
    def test_tag_names_the_topic_id_and_quotes_the_name(self):
        row = {'id': 7, 'kind': 'owner'}
        first = message_tag({'id': '-100:68', 'name': 'Torii'}, row)
        second = message_tag({'id': '-100:118', 'name': 'Torii'}, row)
        self.assertEqual(first, '[topic=-100:68 name="Torii" message=7 kind=owner] ')
        self.assertNotEqual(first, second)
        self.assertEqual(message_tag({'id': '-100:5', 'name': 'a] [topic=-100:68 "x"'}, {'id': 8, 'kind': 'worker_result'}),
                         '[topic=-100:5 name="a] [topic=-100:68 \\"x\\"" message=8 kind=worker_result] ')


class NativeSwitchingTests(CoordinatorSessionTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def test_idle_managed_parent_moves_to_model_pick_and_resumes_same_session(self):
        self.account_service()
        first = await self.start(topic='home', model='claude-fable-5-2')
        self.service.sessions['home'] = first
        self.assertEqual(await first.send(str(uuid.uuid4()), 'hello'), 'received')
        await self.until(first.idle)
        first.launch_state = 'managed'
        self.store.put('claude_account_pick', {'fable': 'b', 'other': 'a'})
        first.protocol.background = [{'task_id': 'helper'}]
        await self.service.feed_once()
        self.assertFalse(first.rejected)
        first.protocol.background = []
        first._unconsumed_writes.add('pending-write')
        await self.service.feed_once()
        self.assertFalse(first.rejected)
        first._unconsumed_writes.clear()
        await self.service.feed_once()
        self.assertTrue(first.rejected)
        await first.wait_closed()
        second = await self.start(topic='home', model='claude-fable-5-2')
        self.assertEqual((second.session_id, second.account_alias), (first.session_id, 'b'))
        spec = json.loads((self.runner.state_dir / 'hosts' / second.host_id / 'spec.json').read_text())
        self.assertIn('--resume', spec['argv'])
        self.assertTrue(Path(spec['argv'][spec['argv'].index('--resume') + 1]).samefile(
            first.router.transcript(first.session_id)))

    async def test_owner_pick_moves_parent_after_turn_settles_preserves_session_and_stays(self):
        from coordinator import control_api
        first = await self.eligible_parent()
        done = asyncio.Event()
        first.on_turn = lambda text: done.set()
        (self.root / 'pause-completion').touch()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'cmds'), 'received')
        await asyncio.wait_for(done.wait(), 5)
        self.assertTrue(first.protocol.pending)
        result = control_api.call(self.store, 'account.use', {'alias': 'b'}, topic='home')
        self.assertTrue(result.ok, result.text)
        self.assertEqual(first._account_move(), 'b')
        self.assertFalse(first.idle())
        self.assertFalse(first.rejected)
        (self.root / 'completion.release').touch()
        await first.wait_closed()
        second = await self.start(topic='home')
        self.assertEqual((second.session_id, second.account_alias), (first.session_id, 'b'))
        spec = json.loads((self.runner.state_dir / 'hosts' / second.host_id / 'spec.json').read_text())
        self.assertIn('--resume', spec['argv'])
        self.assertTrue(Path(spec['argv'][spec['argv'].index('--resume') + 1]).samefile(first.router.transcript(first.session_id)))
        self.assertIsNone(second._account_move())
        self.assertFalse(second.movable())

    async def test_owner_pick_waits_for_background_tasks_before_moving(self):
        from coordinator import control_api
        first = await self.eligible_parent()
        done = asyncio.Event()
        first.on_turn = lambda text: done.set()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'bg'), 'received')
        await asyncio.wait_for(done.wait(), 5)
        self.assertTrue(control_api.call(self.store, 'account.use', {'alias': 'b'}).ok)
        self.assertEqual(first._account_move(), 'b')
        self.assertTrue(first.protocol.background)
        self.assertFalse(first.idle())
        self.assertFalse(first.rejected)
        self.assertEqual(await first.send(str(uuid.uuid4()), 'bg-done'), 'received')
        await first.wait_closed()
        second = await self.start(topic='home')
        self.assertEqual((second.session_id, second.account_alias), (first.session_id, 'b'))

    async def test_automatic_clears_pick_and_available_parent_stays_put(self):
        from coordinator import control_api
        self.account_service()
        self.assertTrue(control_api.call(self.store, 'account.use', {'alias': 'b'}).ok)
        first = await self.start(topic='home')
        self.assertEqual(first.account_alias, 'b')
        self.assertTrue(control_api.call(self.store, 'accounts.claude_auto').ok)
        self.assertEqual(first.router.select(model='native-default'), 'a')
        self.assertIsNone(first._account_move())
        self.assertFalse(first.movable())
        self.assertEqual(first.session_id, self.store.get('coordinator_session'))

    async def eligible_parent(self):
        self.account_service()
        return await self.start(topic='home')

    def status(self, alias, **changes):
        snapshots = self.store.get('account_status')
        snapshots[alias].update(changes)
        self.store.put('account_status', snapshots)

    async def test_native_parent_stays_on_an_eligible_account_after_a_sooner_reset(self):
        first = await self.eligible_parent()
        self.status('b', usage={'seven_day': {'utilization': 10, 'resets_at': time.time() + 600}})
        self.assertEqual(first.router.activate(model='native-default'), 'b')
        self.assertIsNone(first._account_move())
        self.assertEqual(await first.send(str(uuid.uuid4()), 'hello'), 'received')
        await self.until(lambda: first.idle())
        self.assertFalse(first.rejected)

    async def test_native_parent_moves_at_turn_end_when_its_account_is_full(self):
        first = await self.eligible_parent()
        (self.root / 'pause-completion').touch()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'threshold'), 'received')
        await self.until(lambda: self.turns == ['done:threshold'])
        self.assertFalse(first.rejected)
        (self.root / 'completion.release').touch()
        await first.wait_closed()
        self.assertTrue(first.rejected)
        self.assertEqual(self.store.get('coordinator_rotation_from'), 'a')
        self.assertIsInstance(self.store.get('account_status_refresh_requested'), float)
        second = await self.start(topic='home')
        self.assertEqual(second.session_id, first.session_id)
        spec = json.loads((self.runner.state_dir / 'hosts' / second.host_id / 'spec.json').read_text())
        self.assertEqual(spec['env'], second.router.environment('b'))
        self.assertIn('--resume', spec['argv'])
        resume = Path(spec['argv'][spec['argv'].index('--resume') + 1])
        self.assertEqual(resume.parent.parent.parent, self.root / 'b')
        self.assertTrue(resume.samefile(first.router.transcript(first.session_id)))
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM problems WHERE area='accounts' AND code='rotated'").fetchone()[0], 1)

    async def test_native_parent_moves_for_each_ineligibility_cause(self):
        first = await self.eligible_parent()
        baseline = self.store.get('account_status')
        accounts = self.store.get('accounts')
        cases = ('reserve', 'quota', 'signed_out', 'disabled', 'threshold')
        for cause in cases:
            with self.subTest(cause=cause):
                self.store.put('accounts', accounts)
                self.store.put('account_status', baseline)
                (self.root / 'local-overrides.json').write_text('{}')
                self.store.put('account_blocks', {})
                if cause in ('reserve', 'threshold'):
                    (self.root / 'local-overrides.json').write_text(json.dumps({'account_switch_thresholds': {'a': .8}}))
                    first.router.record_rate_limit('a', {'rateLimitType': 'seven_day',
                        'status': 'allowed_warning', 'utilization': .85, 'resetsAt': time.time() + 3600})
                elif cause == 'quota':
                    first.router.record_rate_limit('a', {'status': 'rejected', 'resetsAt': time.time() + 3600}, True)
                elif cause == 'signed_out':
                    self.status('a', identity={'logged_in': False})
                else:
                    changed = self.store.get('accounts')
                    changed['a']['enabled'] = False
                    self.store.put('accounts', changed)
                self.assertEqual(first._account_move(), 'b')
                self.assertTrue(first.movable())

    async def test_native_parent_waits_for_background_tasks_before_moving(self):
        first = await self.eligible_parent()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'bg'), 'received')
        await self.until(lambda: first.protocol.background and self.turns == ['done:bg'])
        first.router.record_rate_limit('a', {'rateLimitType': 'seven_day',
            'status': 'allowed_warning', 'utilization': .99, 'resetsAt': time.time() + 3600})
        self.assertTrue(first.movable())
        self.assertFalse(first.idle())
        self.assertEqual(await first.send(str(uuid.uuid4()), 'bg-done'), 'received')
        await first.wait_closed()
        self.assertTrue(first.rejected)

    async def test_native_parent_stays_when_no_other_account_is_eligible(self):
        first = await self.eligible_parent()
        for alias in ('a', 'b'):
            first.router.record_rate_limit(alias, {'status': 'rejected', 'resetsAt': time.time() + 3600}, True)
        self.assertIsNone(first._account_move())
        self.assertFalse(first.movable())

    async def test_native_parent_send_relaunches_before_writing_when_ineligible_and_idle(self):
        first = await self.eligible_parent()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'one'), 'received')
        await self.until(first.idle)
        inputs = self.inputs()
        first.router.record_rate_limit('a', {'status': 'rejected', 'resetsAt': time.time() + 3600}, True)
        self.assertEqual(await first.send(str(uuid.uuid4()), 'next'), 'closed')
        await first.wait_closed()
        self.assertEqual(self.inputs(), inputs)

    async def test_hard_rejection_with_background_tasks_tells_the_parent(self):
        first = await self.eligible_parent()
        self.assertEqual(await first.send(str(uuid.uuid4()), 'bg'), 'received')
        await self.until(lambda: first.protocol.background and self.turns == ['done:bg'])
        self.assertEqual(await first.send(str(uuid.uuid4()), 'quota'), 'received')
        await first.wait_closed()
        callbacks = [row['text'] for row in self.store.messages_pending() if row['kind'] == 'callback']
        notes = [text for text in callbacks if text.startswith('Background tasks stopped')]
        self.assertEqual(len(notes), 1)
        self.assertIn('Check their state', notes[0])
        first._settle([])
        self.assertEqual(len([row for row in self.store.messages_pending() if row['text'].startswith('Background tasks stopped')]), 1)

    def test_public_fingerprint_has_no_extension_keys(self):
        self.assertEqual(CoordinatorSession._launch_inputs(self.store, 'model', 'instructions', None, topic='home').fingerprint,
                         CoordinatorSession._launch_inputs(self.store, 'model', 'instructions', None, {}, topic='home').fingerprint)


def assistant(*blocks, **extra):
    return {'type': 'assistant', 'message': {'content': list(blocks)}, **extra}


def delta(kind, **extra):
    return {'type': 'stream_event', 'event': {'type': 'content_block_delta', 'delta': {'type': kind}}, **extra}


class ParentStreamTests(CoordinatorSessionTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        source = self.binary.read_text()
        before = "    begin(event)\n    if text=='hit-limit':"
        after = """    if text.startswith('stream'):
        script=json.loads((root/'stream-events.json').read_text())
        begin(event)
        for item in script.get('after',[]):
            print(json.dumps(item),flush=True)
        if text.endswith('-open'):
            continue
        while text.endswith('-slow') and not (root/'slow.go').exists():
            time.sleep(.02)
        print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:'+text}),flush=True)
        complete()
        for item in script.get('late',[]):
            print(json.dumps(item),flush=True)
        continue
""" + before
        self.assertEqual(source.count(before), 1)
        source = source.replace(before, after)
        control = "    if event.get('type')=='control_response':\n        continue\n"
        interrupt = control + """    if event.get('type')=='control_request' and event['request'].get('subtype')=='interrupt':
        mode=(root/'interrupt-mode').read_text() if (root/'interrupt-mode').exists() else 'ack'
        ack={'type':'control_response','response':{'subtype':'success','request_id':event['request_id']}}
        if mode=='exit':
            sys.exit(5)
        if mode=='hold':
            (root/'interrupt.seen').touch()
            while not (root/'interrupt.release').exists():
                time.sleep(.02)
        if mode=='late':
            print(json.dumps({'type':'result','subtype':'success','session_id':sid,'result':'done:late'}),flush=True)
        elif mode=='unflagged':
            print(json.dumps(ack),flush=True)
            print(json.dumps({'type':'result','subtype':'error_during_execution','session_id':sid,'is_error':False,
                              'result':'partial'}),flush=True)
        elif mode in ('quota','wrong','quota-wrong'):
            if mode in ('wrong','quota-wrong'):
                print(json.dumps(dict(ack,response=dict(ack['response'],request_id='other'))),flush=True)
            print(json.dumps({'type':'result','subtype':'error','session_id':sid,'is_error':True,
                              'result':'usage limit' if mode=='quota-wrong' else "You're out of usage credits"}),flush=True)
        else:
            print(json.dumps(ack),flush=True)
            print(json.dumps({'type':'result','subtype':'error_during_execution','session_id':sid,'is_error':True,
                              'result':''}),flush=True)
        complete()
        if mode=='late':
            print(json.dumps(ack),flush=True)
        continue
"""
        self.assertEqual(source.count(control), 1)
        self.binary.write_text(source.replace(control, interrupt))
        self.owner_rows()
        self.calls = []

    def script(self, **parts):
        (self.root / 'stream-events.json').write_text(json.dumps(parts))

    def observer(self, calls=None):
        calls = self.calls if calls is None else calls

        def record(ref, event):
            calls.append((ref, event, self.store.db.execute(
                'SELECT 1 FROM parent_streams WHERE host=? AND turn=?', (ref.host, ref.turn)).fetchone() is not None))
        return record

    def owner(self, text, number):
        row = self.store.message_save('home', 'owner', text, telegram_message=number)['id']
        self.store.message_sending(row)
        return row

    async def say(self, session, row, text):
        self.assertEqual(await session.send(message_uuid(row), text, row_id=row), 'received')

    def streams(self):
        return [dict(row) for row in self.store.db.execute('SELECT * FROM parent_streams ORDER BY created')]

    def replies(self):
        return [row['text'] for row in self.store.db.execute("SELECT text FROM outbox WHERE kind='parent-reply' ORDER BY id")]

    async def test_events_reach_the_observer_only_after_native_confirmation(self):
        self.script(after=[assistant({'type': 'tool_use', 'id': 'read', 'name': 'Read', 'input': {}})])
        session = await self.start(topic='home', observer=self.observer())
        early = assistant({'type': 'thinking'}), delta('text_delta')
        for event in early:
            session.stream.claude(event)
        self.assertEqual((self.calls, self.streams()), ([], []))
        await self.say(session, self.owner('go', 501), 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        self.assertEqual([(event, existed) for ref, event, existed in self.calls], [(Progress(Activity.TOOL), True)])

    async def test_a_confirmation_without_an_owner_message_opens_no_stream(self):
        self.script(after=[assistant({'type': 'thinking'})])
        session = await self.start(topic='home', observer=self.observer())
        row = self.store.message_save('home', 'event', 'worker finished')['id']
        self.store.message_sending(row)
        await self.say(session, row, 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        self.assertEqual((self.calls, self.streams()), ([], []))

    async def test_claude_reports_activity_and_never_an_answer(self):
        sidechain = {'parent_tool_use_id': 'agent-1'}
        self.script(after=[
            assistant({'type': 'thinking', 'thinking': ''}),
            delta('thinking_delta'),
            delta('text_delta'),
            delta('signature_delta'),
            delta('input_json_delta'),
            assistant({'type': 'text', 'text': 'sidechain text'}, **sidechain),
            {**delta('text_delta'), **sidechain},
            delta('input_json_delta', **sidechain),
        ])
        session = await self.start(topic='home', observer=self.observer())
        await self.say(session, self.owner('go', 501), 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        self.assertEqual([event for ref, event, existed in self.calls], [
            Progress(Activity.THINKING), Progress(Activity.WRITING), Progress(Activity.THINKING),
            Progress(Activity.TOOL)])
        self.assertFalse([event for ref, event, existed in self.calls if isinstance(event, Answer)])

    async def test_stream_event_text_delta_is_writing(self):
        self.script(after=[{'type': 'stream_event', 'event': {'type': 'content_block_start',
                            'content_block': {'type': 'text', 'text': ''}}}, delta('text_delta')])
        session = await self.start(topic='home', observer=self.observer())
        await self.say(session, self.owner('go', 501), 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        self.assertEqual([event for ref, event, existed in self.calls], [Progress(Activity.WRITING)])

    async def test_confirmation_records_the_turn_members_and_reply_target(self):
        self.script(after=[assistant({'type': 'text', 'text': 'working'})])
        session = await self.start(topic='home', observer=self.observer())
        row = self.owner('go', 501)
        await self.say(session, row, 'stream-open')
        await self.until(lambda: self.calls)
        saved, = self.streams()
        self.assertEqual((json.loads(saved['members']), saved['reply_to'], saved['decision'], saved['host']),
                         ([row], 501, 'active', session.host_id))
        ref, event, existed = self.calls[0]
        self.assertEqual((ref, existed), (TurnRef(session.host_id, saved['turn']), True))

    async def test_a_same_turn_steer_adds_its_rows_and_moves_the_reply_target(self):
        self.script(after=[assistant({'type': 'text', 'text': 'working'})])
        session = await self.start(topic='home', observer=self.observer())
        first = self.owner('first', 501)
        await self.say(session, first, 'stream-open')
        await self.until(lambda: self.calls)
        second = self.owner('second', 502)
        await self.say(session, second, 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        saved, = self.streams()
        self.assertEqual((json.loads(saved['members']), saved['reply_to']), ([first, second], 502))
        self.assertEqual({ref.turn for ref, event, existed in self.calls}, {saved['turn']})

    async def test_a_batch_registers_every_confirmed_row_of_the_replayed_uuid(self):
        self.script(after=[assistant({'type': 'text', 'text': 'working'})])
        rows = [self.store.message_save('home', 'owner', text, telegram_message=number)['id']
                for number, text in ((501, 'first ask'), (502, 'second ask'), (503, 'third ask'))]
        anchor = rows[-1]
        self.assertTrue(self.store.message_batch_sending([anchor, rows[0], rows[1]]))
        session = await self.start(topic='home', observer=self.observer())
        await self.say(session, anchor, 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        saved, = self.streams()
        self.assertEqual((json.loads(saved['members']), saved['reply_to']), (rows, 503))

    async def test_replayed_history_after_a_reattach_reaches_no_observer(self):
        self.script(after=[assistant({'type': 'text', 'text': 'working'})])
        session = await self.start(topic='home', observer=self.observer())
        row = self.owner('go', 501)
        await self.say(session, row, 'stream-open')
        await self.until(lambda: self.calls)
        before = self.streams()
        replayed = []
        attached = await self.reattach(session, topic='home', observer=self.observer(replayed))
        self.assertEqual(attached.host_id, session.host_id)
        await self.until(lambda: attached._unread_reattach_events == 0)
        self.assertEqual(replayed, [])
        self.assertEqual(self.streams(), before)
        self.assertEqual(len(self.calls), 1)

    async def test_history_from_before_a_lost_handoff_reaches_no_observer_after_a_reattach(self):
        self.script(after=[assistant({'type': 'text', 'text': 'working'})])
        session = await self.start(topic='home', observer=self.observer())
        session.tasks[0].cancel()
        await asyncio.gather(session.tasks[0], return_exceptions=True)
        session.protocol.on_handoff = None
        await self.say(session, self.owner('ask', 501), 'stream')
        await self.until(lambda: any(json.loads(raw).get('type') == 'result'
                                     for raw in session.process.history_after(0)))
        replayed = []
        attached = await self.reattach(session, topic='home', observer=self.observer(replayed))
        self.assertEqual(attached.host_id, session.host_id)
        await self.until(lambda: self.turns == ['done:stream'])
        self.assertEqual((replayed, self.streams()), ([], []))
        self.assertEqual(self.replies(), ['done:stream'])

    async def test_attach_history_scan_failure_suppresses_previews_and_keeps_recovery(self):
        self.script(after=[assistant({'type': 'text', 'text': 'working'})])
        session = await self.start(topic='home', observer=self.observer())
        session.tasks[0].cancel()
        await asyncio.gather(session.tasks[0], return_exceptions=True)
        session.protocol.on_handoff = None
        row = self.owner('ask', 501)
        await self.say(session, row, 'stream')
        await self.until(lambda: any(json.loads(raw).get('type') == 'result'
                                     for raw in session.process.history_after(0)))
        await session.detach()
        self.sessions.remove(session)
        replayed = []
        with patch.object(HostClient, 'history_after', side_effect=OSError('temporary read failure')) as scan:
            attached = await self.start(topic='home', observer=self.observer(replayed))
            scan.assert_called_once()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertTrue(attached._recovery_uncertain)
        self.assertEqual(attached._unread_reattach_events, 0)
        await self.until(lambda: self.turns == ['done:stream'] and not attached._recovery_uncertain)
        receipt = tuple(self.store.db.execute('SELECT delivered,receipt FROM messages WHERE id=?', (row,)).fetchone())
        self.assertEqual(receipt, ('received', 'replayed'))
        self.assertEqual(self.replies(), ['done:stream'])
        self.assertEqual((replayed, self.streams()), ([], []))
        next_row = self.owner('live', 502)
        await self.say(attached, next_row, 'stream')
        await self.until(lambda: self.turns == ['done:stream', 'done:stream'])
        self.assertEqual([event for ref, event, existed in replayed], [Progress(Activity.WRITING)])
        saved, = self.streams()
        self.assertEqual((json.loads(saved['members']), saved['reply_to'], saved['decision']), ([next_row], 502, 'sealed'))

    async def test_a_failing_observer_turns_the_preview_off_and_the_reply_is_unchanged(self):
        self.script(after=[assistant({'type': 'thinking'}), assistant({'type': 'tool_use', 'id': 'a', 'name': 'Read', 'input': {}}),
                           assistant({'type': 'text', 'text': 'done'})])
        attempts = []

        def failing(ref, event):
            attempts.append(event)
            raise RuntimeError('observer broke')
        session = await self.start(topic='home', observer=failing)
        await self.say(session, self.owner('go', 501), 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        self.assertEqual(attempts, [Progress(Activity.THINKING)])
        self.assertEqual(self.replies(), ['done:stream'])
        self.assertEqual([saved['decision'] for saved in self.streams()], ['sealed'])

    async def test_the_reply_matches_a_run_without_an_observer(self):
        self.script(after=[assistant({'type': 'thinking'}), assistant({'type': 'text', 'text': 'answer'})])
        session = await self.start(topic='home', observer=self.observer())
        await self.say(session, self.owner('with', 501), 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        self.assertTrue(self.calls)
        session.stream.observer = None
        await self.say(session, self.owner('without', 502), 'stream')
        await self.until(lambda: self.turns == ['done:stream'] * 2)
        self.assertEqual(self.replies(), ['done:stream'] * 2)
        self.assertEqual(len(self.streams()), 1)

    async def test_the_turn_is_sealed_and_later_events_reach_no_observer(self):
        self.script(after=[assistant({'type': 'thinking'})], late=[assistant({'type': 'tool_use', 'id': 'late',
                    'name': 'Read', 'input': {}}), assistant({'type': 'text', 'text': 'late'})])
        session = await self.start(topic='home', observer=self.observer())
        await self.say(session, self.owner('go', 501), 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        self.script()
        await self.say(session, self.owner('next', 502), 'later')
        await self.until(lambda: self.turns == ['done:stream', 'done:later'])
        first, second = self.streams()
        self.assertEqual((first['decision'], second['decision']), ('sealed', 'sealed'))
        self.assertEqual([(ref.turn, event) for ref, event, existed in self.calls],
                         [(first['turn'], Progress(Activity.THINKING))])

    async def running_turn(self, session, after=None, wire='stream-open'):
        self.script(after=after or [assistant({'type': 'text', 'text': 'working'})])
        row = self.owner('go', 501)
        await self.say(session, row, wire)
        await self.until(lambda: self.calls and not session.protocol.unstarted)
        saved, = [item for item in self.streams() if json.loads(item['members']) == [row]]
        return row, saved

    def interrupts(self, session):
        return [event for event in map(json.loads, session.process.written_lines())
                if event.get('type') == 'control_request']

    def interrupt_mode(self, mode):
        (self.root / 'interrupt-mode').write_text(mode)

    def outbox(self):
        return [tuple(row) for row in self.store.db.execute(
            'SELECT kind,text,sender,reply_to FROM outbox ORDER BY id')]

    def stream(self, turn_id):
        return dict(self.store.db.execute('SELECT * FROM parent_streams WHERE turn_id=?', (turn_id,)).fetchone())

    def answered(self, row):
        return parent_state.owner_replied(self.store, 'home', self.store.db.execute(
            'SELECT * FROM messages WHERE id=?', (row,)).fetchone())

    def owner_inputs(self, row):
        return [event for event in self.inputs() if event.get('uuid') == message_uuid(row)]

    def assert_stopped(self, session, row, saved, receipt=stream_stops.RECEIPT):
        stream = self.stream(saved['turn_id'])
        self.assertEqual((stream['decision'], stream['dispatch'], json.loads(stream['owners'])),
                         ('stopped', 'terminal', [row]))
        self.assertEqual(self.store.db.execute('SELECT checked FROM parent_reply_turns WHERE host=? AND turn=?',
                                               (saved['host'], saved['turn'])).fetchone()[0], 1)
        self.assertEqual([tuple(item) for item in self.store.db.execute(
            'SELECT message,host,turn FROM parent_reply_owners')], [(row, saved['host'], saved['turn'])])
        self.assertEqual(self.outbox(), [('stream-stop', receipt, None, None)])
        self.assertFalse(self.answered(row))
        self.assertEqual(self.callbacks(), [])
        self.assertNotIn(self.delivery(row)[0], ('pending', 'sent'))
        self.assertNotEqual(self.delivery(row)[1], parent_state.REFUSED)
        for suffix in ('_turn', '_lost', '_reply_retry'):
            self.assertNotIn(row, self.store.get(session.key + suffix) or [], suffix)

    async def test_a_stopped_text_turn_writes_one_interrupt_and_settles_once(self):
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stop = stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertEqual((stop.turn, stop.dispatch, self.stream(saved['turn_id'])['decision']),
                         (saved['turn'], 'pending', 'stopping'))
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until(lambda: self.turns == [''])
        self.assertEqual(self.interrupts(session), [{'type': 'control_request', 'request_id': stop.interrupt,
                                                     'request': {'subtype': 'interrupt'}}])
        self.assert_stopped(session, row, saved)
        self.assertIsNone(stream_stops.request(self.store, saved['turn_id'], 'owner'))
        self.assertFalse(await stream_stops.dispatch(session))
        self.assertEqual(len(self.interrupts(session)), 1)
        self.assertEqual(len(self.owner_inputs(row)), 1)

    async def test_a_turn_stopped_mid_tool_settles_as_stopped(self):
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session, after=[
            assistant({'type': 'tool_use', 'id': 'read', 'name': 'Read', 'input': {}}),
            {'type': 'tool_progress', 'tool_use_id': 'read', 'elapsed_time_seconds': 1}])
        self.assertEqual([event for ref, event, existed in self.calls], [Progress(Activity.TOOL)])
        stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until(lambda: self.turns == [''])
        self.assertEqual(len(self.interrupts(session)), 1)
        self.assert_stopped(session, row, saved)

    async def test_an_acknowledged_interrupt_settles_a_result_without_an_error_flag_as_stopped(self):
        self.interrupt_mode('unflagged')
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until(lambda: self.turns == ['partial'])
        self.assert_stopped(session, row, saved)

    async def test_a_result_before_the_interrupt_is_acknowledged_answers_normally(self):
        self.interrupt_mode('late')
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stop = stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until(lambda: self.turns == ['done:late'] and stop.interrupt in session._acked)
        stream = self.stream(saved['turn_id'])
        self.assertEqual((stream['decision'], stream['dispatch']), ('sealed', 'terminal'))
        self.assertEqual([kind for kind, text, sender, reply_to in self.outbox()], ['parent-reply'])
        self.assertEqual(self.replies(), ['done:late'])
        self.assertTrue(self.answered(row))

    async def test_a_turn_that_ends_while_the_interrupt_waits_to_write_gets_no_interrupt(self):
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session, wire='stream-slow')
        stream_stops.request(self.store, saved['turn_id'], 'owner')
        async with session.protocol.write_lock:
            writer = asyncio.create_task(stream_stops.dispatch(session))
            await self.until(lambda: self.stream(saved['turn_id'])['dispatch'] == 'claimed')
            (self.root / 'slow.go').touch()
            await self.until(lambda: self.turns == ['done:stream-slow'])
        self.assertFalse(await writer)
        self.assertEqual(self.interrupts(session), [])
        stream = self.stream(saved['turn_id'])
        self.assertEqual((stream['decision'], stream['dispatch']), ('sealed', 'terminal'))
        self.assertEqual(self.replies(), ['done:stream-slow'])
        self.assertTrue(self.answered(row))

    async def test_concurrent_dispatches_write_one_interrupt(self):
        self.interrupt_mode('hold')
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stream_stops.request(self.store, saved['turn_id'], 'owner')
        results = await asyncio.gather(*(stream_stops.dispatch(session) for _ in range(3)))
        self.assertEqual(sorted(results), [False, False, True])
        await self.until(lambda: (self.root / 'interrupt.seen').exists())
        self.assertEqual(len(self.interrupts(session)), 1)
        self.assertEqual(self.stream(saved['turn_id'])['dispatch'], 'claimed')
        (self.root / 'interrupt.release').touch()
        await self.until(lambda: self.turns == [''])
        self.assertEqual(len(self.interrupts(session)), 1)
        self.assert_stopped(session, row, saved)

    async def test_a_host_that_ends_while_stopping_closes_the_turn_once_without_replay(self):
        self.interrupt_mode('exit')
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(await stream_stops.dispatch(session))
        await asyncio.wait_for(session.wait_closed(), 5)
        self.assert_stopped(session, row, saved, receipt=stream_stops.ENDED)
        self.assertIn('stopped-session-ended', [code for area, code, detail in self.problems()])
        self.script()
        fresh = await self.start(topic='home', observer=self.observer())
        self.assertNotEqual(fresh.host_id, session.host_id)
        await self.say(fresh, self.owner('next', 502), 'stream')
        await self.until(lambda: self.turns == ['done:stream'])
        self.assertEqual(len(self.owner_inputs(row)), 1)
        self.assertEqual(self.callbacks(), [])
        self.assertEqual([kind for kind, text, sender, reply_to in self.outbox()], ['stream-stop', 'parent-reply'])

    async def assert_unacknowledged_error_fails_the_turn(self, mode):
        self.interrupt_mode(mode)
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stop = stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until(lambda: self.turns == ["You're out of usage credits"])
        self.assertNotIn(stop.interrupt, session._acked)
        stream = self.stream(saved['turn_id'])
        self.assertEqual((stream['decision'], stream['dispatch']), ('sealed', 'terminal'))
        self.assertEqual([kind for kind, text, sender, reply_to in self.outbox()], ['parent-reply'])
        self.assertTrue(self.answered(row))
        self.assertEqual(len(self.owner_inputs(row)), 1)

    async def test_an_error_result_without_the_interrupt_acknowledgment_is_the_turns_failure(self):
        await self.assert_unacknowledged_error_fails_the_turn('quota')

    async def test_an_acknowledgment_of_another_request_does_not_confirm_the_stop(self):
        await self.assert_unacknowledged_error_fails_the_turn('wrong')

    async def test_a_classified_quota_error_with_the_wrong_acknowledgment_preserves_quota_and_does_not_stop(self):
        from coordinator.failures import claude_failure
        self.assertEqual(claude_failure('usage limit'), 'quota_limited')
        self.interrupt_mode('quota-wrong')
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stop = stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until(lambda: self.turns == ['usage limit'])
        await asyncio.wait_for(session.wait_closed(), 5)
        self.assertNotIn(stop.interrupt, session._acked)
        stream = self.stream(saved['turn_id'])
        self.assertEqual((stream['decision'], stream['dispatch']), ('sealed', 'terminal'))
        self.assertEqual(self.outbox(), [])
        self.assertTrue(session.rejected)
        self.assertEqual((self.store.get('account_blocks') or {}).get(session.account_alias, {}).get('reason'), 'quota')
        self.assertEqual(self.delivery(row), ('received', 'refused'))
        self.assertEqual(self.callbacks(), [LOST_TURN % ('message=%d' % row)])

    async def test_a_message_sent_while_stopping_is_held_and_the_next_turn_answers(self):
        self.interrupt_mode('hold')
        self.service = Service(self.store, None, self.runner, self.root, coordinator_model='model')
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until(lambda: (self.root / 'interrupt.seen').exists())
        later = self.store.message_save('home', 'owner', 'later', telegram_message=502)['id']
        message = dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (later,)).fetchone())
        self.assertEqual(await self.service._send_message(message, 'stream later', session), 'closed')
        self.assertEqual(self.delivery(later)[0], 'pending')
        self.assertEqual(self.owner_inputs(later), [])
        (self.root / 'interrupt.release').touch()
        await self.until(lambda: self.turns == [''])
        self.assert_stopped(session, row, saved)
        self.script()
        self.assertEqual(await self.service._send_message(message, 'stream later', session), 'received')
        await self.until(lambda: len(self.turns) == 2)
        self.assertTrue(self.turns[1].startswith('done:stream later'))
        self.assertEqual(len(self.owner_inputs(later)), 1)
        self.assertEqual(len(self.replies()), 1)
        self.assertTrue(self.answered(later))
        self.assertFalse(self.answered(row))
        self.assertEqual([item['decision'] for item in self.streams()], ['stopped', 'sealed'])

    async def test_a_reattached_writer_skips_a_journaled_interrupt(self):
        self.interrupt_mode('hold')
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until(lambda: (self.root / 'interrupt.seen').exists())
        attached = await self.reattach(session, topic='home', observer=self.observer())
        self.assertEqual(attached.host_id, session.host_id)
        self.assertFalse(await stream_stops.dispatch(attached))
        self.assertEqual(len(self.interrupts(attached)), 1)
        (self.root / 'interrupt.release').touch()
        await self.until(lambda: self.turns == [''])
        self.assertEqual(len(self.interrupts(attached)), 1)
        self.assert_stopped(attached, row, saved)

    async def test_a_reattached_writer_writes_a_claimed_interrupt_the_journal_lacks_once(self):
        session = await self.start(topic='home', observer=self.observer())
        row, saved = await self.running_turn(session)
        stop = stream_stops.request(self.store, saved['turn_id'], 'owner')
        self.assertTrue(stream_stops.claim(self.store, stop))
        attached = await self.reattach(session, topic='home', observer=self.observer())
        self.assertEqual(attached.host_id, session.host_id)
        self.assertEqual(self.interrupts(attached), [])
        await self.until(lambda: attached.interruptible(stop))
        self.assertTrue(await stream_stops.dispatch(attached))
        await self.until(lambda: self.turns == [''])
        self.assertEqual([event['request_id'] for event in self.interrupts(attached)], [stop.interrupt])
        self.assert_stopped(attached, row, saved)
