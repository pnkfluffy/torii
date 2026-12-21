import asyncio
import hashlib
import json
import os
from pathlib import Path
import tempfile
import sys
import time
import unittest
from unittest.mock import AsyncMock, patch
import uuid

from coordinator.codex_session import CodexCoordinatorSession, codex_transcript_receipts, toml
from coordinator import control_api, parent_state, stream_stops
from coordinator.parent_replies import notice
from coordinator.parent_streams import Activity, Answer, Progress, TurnRef
from coordinator.cli_identity import identity, PACKAGES
from coordinator.mcp import tools_hash
from coordinator.codex_accounts import CODEX_SKILLS_POINTER
from coordinator.providers import ProviderRunner
from coordinator.session import AccountsUnavailable, message_tag, message_uuid
from coordinator.store import Store
from tests.mcp_authority_support import check_parent_authority
from tests.support import (expected_codex_skills_pointer, isolate_shared_mcp_home, left_open, read_jsonl, stop_test_hosts,
                           until, settle)


APP_SERVER = '''#!/usr/bin/env python3
import json,os,sys,time,uuid
if sys.argv[1:]==['mcp','list','--json']:
    print('[]')
    sys.exit(0)
from pathlib import Path
root=Path(__file__).parent
home=Path(os.environ['CODEX_HOME'])
with (root/'launches').open('a') as log:
    log.write(json.dumps(sys.argv[1:])+'\\n')
thread=None
turn=None
extra=[]
number=0
def emit(value):
    print(json.dumps(value),flush=True)
def play(name):
    global turn
    path=root/name
    if path.exists():
        for line in path.read_text().splitlines():
            value=json.loads(line.replace('TURN',turn).replace('THREAD',thread))
            emit(value)
            if value.get('method')=='turn/completed':
                turn=None
def complete():
    global turn
    emit({'method':'item/completed','params':{'threadId':thread,'turnId':turn,'item':{'type':'agentMessage','text':'done'}}})
    emit({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':turn,'status':'completed'}}})
    turn=None
for line in sys.stdin:
    request=json.loads(line)
    with (root/'requests').open('a') as log:
        log.write(json.dumps(request)+'\\n')
    method=request.get('method')
    params=request.get('params') or {}
    if method=='initialize':
        emit({'id':request['id'],'result':{}})
    elif method in ('thread/start','thread/resume'):
        assert params['approvalPolicy']=='never' and params['sandbox']=='danger-full-access'
        assert 'policy' in params['developerInstructions'] and params['model']=='test-codex'
        if method=='thread/resume' and (root/'limit-resume').exists():
            emit({'method':'account/rateLimits/updated','params':{'rateLimits':{'primary':{
                'usedPercent':100,'windowDurationMins':300,'resetsAt':time.time()+3600}}}})
        if method=='thread/resume' and (root/'reject-resume').exists():
            emit({'id':request['id'],'error':{'code':-1}})
            continue
        thread=params.get('threadId') or str(uuid.uuid4())
        path=home/'sessions'/('rollout-test-'+thread+'.jsonl')
        assert path.resolve().is_relative_to(root.resolve())
        path.parent.mkdir(parents=True,exist_ok=True)
        path.touch(exist_ok=True)
        emit({'method':'thread/started','params':{'thread':{'id':thread}}})
        emit({'id':request['id'],'result':{'thread':{'id':thread,'path':str(path)}}})
    elif method in ('turn/start','turn/steer') and params.get('threadId')!=thread:
        emit({'id':request['id'],'error':{'code':-32600,'message':'thread not found'}})
    elif method in ('turn/start','turn/steer'):
        text=params['input'][0]['text']
        with path.open('a') as log:
            log.write(json.dumps({'type':'response_item','payload':{'role':'user','content':[{'type':'input_text','text':text}]}})+'\\n')
        if text.endswith('reject-once') and not (root/'rejected').exists():
            (root/'rejected').touch()
            emit({'id':request['id'],'error':{'code':-32600,'message':'ExpectedTurnMismatch'}})
            continue
        if text.endswith('end-race') and turn is not None:
            old=turn
            number+=1
            turn='turn-'+str(number)
            if (root/'started-first').exists():
                emit({'method':'turn/started','params':{'threadId':thread,'turn':{'id':turn}}})
            emit({'id':request['id'],'result':{'turn':{'id':turn}}})
            refuse=(root/'refuse-old').exists()
            if not refuse:
                emit({'method':'item/completed','params':{'threadId':thread,'turnId':old,'item':{'type':'agentMessage','text':'old'}}})
            for tool in ('commandExecution','fileChange'):
                emit({'method':'item/started','params':{'threadId':thread,'turnId':turn,'item':{'type':tool}}})
            emit({'method':'item/completed','params':{'threadId':thread,'turnId':turn,'item':{'type':'agentMessage','text':'done'}}})
            (root/'race-ready').touch()
            while not (root/'release-old').exists():
                time.sleep(.005)
            emit({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':old,'status':'completed'} if not refuse else
                  {'id':old,'status':'failed','error':{'codexErrorInfo':'modelNotFound'}}}})
            if not (root/'started-first').exists():
                emit({'method':'turn/started','params':{'threadId':thread,'turn':{'id':turn}}})
            while not (root/'release-new').exists():
                time.sleep(.005)
            emit({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':turn,'status':'completed'}}})
            turn=None
            continue
        if method=='turn/start' and turn is not None and text.endswith('parallel'):
            extra.append(turn)
            number+=1
            turn='turn-'+str(number)
            emit({'id':request['id'],'result':{'turn':{'id':turn}}})
            emit({'method':'turn/started','params':{'turn':{'id':turn},'threadId':thread}})
            continue
        if method=='turn/steer' and params.get('expectedTurnId')!=turn:
            emit({'id':request['id'],'error':{'code':-32600,'message':'ExpectedTurnMismatch'}})
            continue
        if method=='turn/start' and turn is None:
            number+=1
            turn='turn-'+str(number)
            if text.endswith('script'):
                play('script-before')
            emit({'id':request['id'],'result':{'turn':{'id':turn}}})
            emit({'method':'turn/started','params':{'threadId':thread,'turn':{'id':turn}}})
        elif method=='turn/start':
            if text.endswith('script'):
                play('script-before')
            emit({'id':request['id'],'result':{'turn':{'id':turn}}})
        else:
            if text.endswith('script'):
                play('script-before')
            emit({'id':request['id'],'result':{'turnId':turn}})
        if (home/'lacks-model').exists():
            if text.endswith('tools'):
                emit({'method':'item/started','params':{'threadId':thread,'turnId':turn,'item':{'type':'commandExecution'}}})
            emit({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':turn,'status':'failed','error':{
                  'message':'The model is not supported when using Codex with a ChatGPT account.',
                  'codexErrorInfo':'modelNotFound'}}}})
            turn=None
        elif text.endswith('wait'):
            continue
        elif text.endswith('release-turn'):
            while not (root/'release-turn').exists():
                time.sleep(.005)
            complete()
        elif text.endswith('script'):
            play('script-after')
        elif text.endswith('hold') and not text.endswith('quota-hold'):
            for tool in ('commandExecution','fileChange'):
                emit({'method':'item/started','params':{'threadId':thread,'turnId':turn,'item':{'type':tool}}})
        elif text.endswith('host-request'):
            emit({'id':'server-request','method':'item/tool/requestUserInput','params':{}})
        elif text.endswith('quota') or text.endswith('quota-hold'):
            emit({'method':'account/rateLimits/updated','params':{'rateLimits':{'primary':{
                'usedPercent':100,'windowDurationMins':300,'resetsAt':time.time()+3600}}}})
            if text.endswith('quota'):
                emit({'method':'turn/completed','params':{'threadId':thread,'turn':{'id':turn,'status':'failed',
                      'error':{'codexErrorInfo':'usageLimitExceeded'}}}})
        elif text.endswith('exit'):
            complete()
            sys.exit(0)
        else:
            complete()
    elif method=='turn/interrupt':
        target=params.get('turnId')
        if (root/'interrupt-exit').exists():
            sys.exit(0)
        while (root/'interrupt-hold').exists():
            time.sleep(.005)
        if params.get('threadId')!=thread or target is None or target not in [turn]+extra:
            emit({'id':request['id'],'error':{'code':-32600,'message':'no running turn '+str(target)}})
            continue
        emit({'id':request['id'],'result':{}})
        status=({'id':target,'status':'failed','error':{'codexErrorInfo':'usageLimitExceeded'}}
                if (root/'interrupt-quota').exists() else {'id':target,'status':'interrupted'})
        emit({'method':'turn/completed','params':{'threadId':thread,'turn':status}})
        if target==turn:
            turn=extra.pop() if extra else None
        else:
            extra.remove(target)
    elif request.get('id')=='server-request' and 'error' in request:
        complete()
'''


class CodexParentTests(unittest.IsolatedAsyncioTestCase):
    async def test_shared_home_replaces_an_inherited_codex_home(self):
        root = self.root / 'other-fixture'
        root.mkdir()
        fixture = unittest.TestCase()
        with patch.dict(os.environ, {'CODEX_HOME': str(self.root / 'outside')}):
            try:
                isolate_shared_mcp_home(fixture, root)
                self.assertEqual(Path(os.environ['CODEX_HOME']), root / 'shared_mcp-home' / '.codex')
            finally:
                fixture.doCleanups()

    async def test_a2_parent_skills_paths_match_each_launch_environment(self):
        other = self.root / 'account Y'
        other.mkdir()
        self.store.put('codex_accounts', {**self.store.get('codex_accounts'), 'Y': {
            'enabled': True, 'config_dir': str(other)}})
        self.store.put('codex_account_status', {**self.store.get('codex_account_status'), 'Y': {
            'identity': {'email': 'y@example.test', 'logged_in': True}}})
        notes = []
        for alias, home in (('gpt', self.profile), ('Y', other)):
            with self.subTest(account=alias):
                self.store.put('codex_active_account', alias)
                session = await self.start()
                try:
                    spec = json.loads((session.process.directory / 'spec.json').read_text())
                    env = spec['env']
                    self.assertEqual(env['CODEX_HOME'], str(home))
                    self.assertEqual(env['HOME'], os.environ['HOME'])
                    request = [item for item in read_jsonl(self.root / 'requests')
                               if item.get('method') in ('thread/start', 'thread/resume')][-1]
                    note = request['params']['developerInstructions'].split('\n## Codex skills\n\n')[1]
                    notes.append(note)
                    self.assertEqual(note, self.skills_pointer())
                    self.assertNotIn('$CODEX_HOME', note)
                    self.assertNotIn('~/', note)
                    self.assertNotIn('If CODEX_HOME is unset', note)
                    self.assertIn('skills.include_instructions=false', spec['argv'])
                finally:
                    await session.stop()
        self.assertNotEqual(*notes)

    def skills_pointer(self, enabled=False):
        alias = self.store.get('codex_active_account') or 'gpt'
        note = expected_codex_skills_pointer(os.environ['HOME'], self.store.get('codex_accounts')[alias]['config_dir'])
        return note if enabled else note.replace('For pstack, <source>/<plugin> is pstack-claude/pstack. ', '')

    def memory_section(self, topic='home'):
        directory = self.store.directory / 'chats' / topic / 'memory'
        return f'\nChat memory: {directory}\nKeep MEMORY.md at or below 40 lines.'

    def prompt_digest(self, prompt):
        self.assertIn(self.memory_section(), prompt)
        base = prompt.replace(self.memory_section(), '').replace(self.skills_pointer(), CODEX_SKILLS_POINTER)
        return hashlib.sha256(json.dumps(base).encode()).hexdigest()

    async def test_chat_memory_reaches_launch_and_edits_keep_host(self):
        index = self.store.directory / 'chats' / 'home' / 'memory' / 'MEMORY.md'
        index.parent.mkdir(parents=True, exist_ok=True)
        index.write_text('[Notes](notes.md)\n')
        session = await self.start()
        request = next(row for row in read_jsonl(self.root / 'requests') if row.get('method') == 'thread/start')
        self.assertIn(self.memory_section() + '\nMEMORY.md:\n[Notes](notes.md)', request['params']['developerInstructions'])
        await session.detach()
        index.write_text('[Edited](edited.md)\n')
        attached = await self.start()
        self.assertEqual(attached.host_id, session.host_id)
        self.assertFalse(attached.outdated)

    async def test_codex_skills_pointer_is_outside_this_chat_section(self):
        from coordinator.policy import chat_policy, personal_path
        personal_path(self.store).write_text('- Research to Sol.\n- UI to Claude.\n')
        session = await self.start()
        requests = read_jsonl(self.root / 'requests')
        prompt = next(row['params']['developerInstructions'] for row in requests if row.get('method') == 'thread/start')
        self.assertIn('- Research to Sol.\n- UI to Claude.', prompt)
        self.assertEqual(prompt.count(self.skills_pointer()), 1)
        self.assertLess(prompt.index('UI to Claude.'), prompt.index(self.skills_pointer()))
        self.assertEqual(session.usage_policy, chat_policy(self.store, 'coordinator'))

    async def test_codex_skills_pointer_ends_all_launch_prompts(self):
        baseline = 'dc8f3171d9d920a318a7541f3e2c9ea0de42b2de249ccb131c578b04b5f4b6ac'
        session = await self.start()
        await session.stop()
        (self.root / 'reject-resume').touch()
        session = await self.start()
        await session.stop()
        starts = [row for row in read_jsonl(self.root / 'requests')
                  if row.get('method') in ('thread/start', 'thread/resume')]
        self.assertEqual({row['method'] for row in starts}, {'thread/start', 'thread/resume'})
        for row in starts:
            self.assertEqual(self.prompt_digest(row['params']['developerInstructions']), baseline)
        self.assertGreaterEqual(len(starts), 2)

    async def test_d3_chat_policy_in_codex_developer_instructions_and_sibling_default(self):
        from coordinator.policy import chat_policy
        session = await self.start()
        starts = [row for row in read_jsonl(self.root / 'requests') if row.get('method') == 'thread/start']
        self.assertEqual(starts[-1]['params']['developerInstructions'],
                         'policy\nCurrent usage policy:\n' + chat_policy(self.store, 'coordinator')
                         + self.memory_section() + '\n## Codex skills\n\n' + self.skills_pointer())
        await session.stop()
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('plain',1,2,'Plain',?,1)",
                              (str(self.root),))
        self.store.db.commit()
        self.session = await CodexCoordinatorSession.start(self.store, self.runner, self.root, 'ignored',
                                                           'policy', topic='plain', receipt_timeout=1)
        starts = [row for row in read_jsonl(self.root / 'requests') if row.get('method') == 'thread/start']
        self.assertEqual(starts[-1]['params']['developerInstructions'],
                         'policy\nCurrent usage policy:\n' + chat_policy(self.store, 'coordinator:plain')
                         + self.memory_section('plain') + '\n## Codex skills\n\n' + self.skills_pointer())

    def expected_parent_overrides(self, effort='medium', pstack=False):
        values = {'model_reasoning_effort': effort, 'mcp_servers.torii.command': sys.executable,
                  'mcp_servers.torii.args': [str(Path(__file__).resolve().parents[1] / 'scripts' / 'torii-cli.py'),
                                            '--state-dir', str(self.store.directory),
                                            'mcp', '--topic=home'],
                  'mcp_servers.torii.env': {'PYTHONPATH': str(Path(__file__).resolve().parents[1])},
                  'mcp_servers.torii.env_vars': ['TORII_MCP_AUTHORITY'],
                  'mcp_servers.torii.required': True, 'mcp_servers.torii.startup_timeout_sec': 30,
                  'mcp_servers.torii.default_tools_approval_mode': 'approve',
                  'mcp_servers.torii.omit_tools_from': ['deferred', 'code_mode'],
                  'skills.include_instructions': False, 'plugins.pstack@pstack-claude.enabled': pstack}
        return [part for key, value in values.items() for part in ('-c', key + '=' + toml(value))]

    def expected_parent_fingerprint(self, effort='medium', model='test-codex'):
        content = {'tools': tools_hash(), 'model': model, 'effort': effort,
                   'instructions': 'policy\n## Codex skills\n\n' + self.skills_pointer(),
                   'overrides': self.expected_parent_overrides(effort), 'binary': str(self.binary),
                   'cli': identity(str(self.binary), PACKAGES['codex'])}
        return hashlib.sha256(json.dumps(content, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

    async def test_parent_effort_default_launch_bytes(self):
        await self.start()
        expected = self.expected_parent_overrides() + ['app-server', '--listen', 'stdio://']
        self.assertEqual(json.dumps(read_jsonl(self.root / 'launches')[0]).encode(), json.dumps(expected).encode())
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], self.expected_parent_fingerprint())

    async def test_parent_chat_mcp_header_is_private_and_scrubbed(self):
        from coordinator.shared_mcp import codex_launch
        value = 'DUMMY-CODEX-PARENT-HEADER'
        entry = {'type': 'http', 'url': 'https://example.invalid/personal', 'headers': {'Authorization': value}}
        (Path.home() / '.claude.json').write_text(json.dumps({'mcpServers': {'personal': entry}}))
        self.store.put('chat_config:home', {'mcp_servers': ['personal']})
        _, private = codex_launch({'personal': entry})
        variable = next(iter(private))
        self.binary.write_text(APP_SERVER.replace('root=Path(__file__).parent\n',
            'root=Path(__file__).parent\nprint(os.environ[%r],file=sys.stderr,flush=True)\n' % variable))
        session = await self.start()
        host = session.process.directory
        spec = json.loads((host / 'spec.json').read_text())
        self.assertIn('env_http_headers', json.dumps(spec['argv']))
        self.assertNotIn(value, json.dumps(spec))
        self.assertNotIn(variable, spec['env'])
        for path in host.iterdir():
            if path.is_file():
                self.assertNotIn(value, path.read_text(errors='replace'))

    async def test_parent_mcp_authority_on_home_and_project_reattach(self):
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('chat',1,2,'Chat',?,1)",
                                  (str(self.root),))
        for topic in ('home', 'chat'):
            with self.subTest(topic=topic):
                await check_parent_authority(self, 'codex', topic)

    async def test_parent_keeps_native_codex_servers_and_adds_the_chat_ones(self):
        entry = {'type': 'http', 'url': 'https://example.invalid/mcp', 'headers': {}}
        (Path.home() / '.claude.json').write_text(json.dumps({'mcpServers': {'personal': entry, 'work': entry}}))
        self.store.put('chat_config:home', {'mcp_servers': ['personal', 'work']})
        with patch('coordinator.codex_session.codex_inherited', AsyncMock(return_value={'native', 'personal'})):
            session = await self.start()
        argv = json.loads((session.process.directory / 'spec.json').read_text())['argv']
        servers = next(argv[index + 1] for index, item in enumerate(argv[:-1])
                       if item == '-c' and argv[index + 1].startswith('mcp_servers='))
        self.assertIn('work', servers)
        self.assertNotIn('personal', servers)
        self.assertNotIn('native', servers)
        self.assertNotIn('enabled', servers)

    async def test_pstack_launch_follows_the_dev_chat_tag(self):
        session = await self.start()
        disabled = self.store.get('coordinator_host')['fingerprint']
        self.assertEqual(disabled, self.expected_parent_fingerprint())
        await session.detach()
        self.store.put('chat_tags:home', ['dev_agent'])
        session = await self.start()
        self.assertTrue(session.outdated)
        await settle(session.wait_closed())
        await self.start()
        self.assertEqual(read_jsonl(self.root / 'launches')[-1], self.expected_parent_overrides(pstack=True) + [
            'app-server', '--listen', 'stdio://'])
        request = [item for item in read_jsonl(self.root / 'requests')
                   if item.get('method') in ('thread/start', 'thread/resume')][-1]
        self.assertIn('\n## Codex skills\n\n' + self.skills_pointer(enabled=True), request['params']['developerInstructions'])
        self.assertNotEqual(self.store.get('coordinator_host')['fingerprint'], disabled)

    async def test_parent_gets_full_coordinators_usage_section(self):
        from coordinator.policy import personal_path
        policy = '- Shared.\n## Coordinators\n- Owner only.\n## Effort\n- Keep.'
        personal_path(self.store).write_text(policy + '\n')
        await self.start()
        request = next(item for item in read_jsonl(self.root / 'requests') if item.get('method') == 'thread/start')
        self.assertEqual(request['params']['developerInstructions'], 'policy\nCurrent usage policy:\n' + policy
                         + self.memory_section() + '\n## Codex skills\n\n' + self.skills_pointer())

    async def test_codex_skills_fingerprint_includes_absolute_note(self):
        launch = AsyncMock(return_value=False)
        with patch('coordinator.codex_session.codex_binary', return_value='/fixture/codex'), \
                patch.object(CodexCoordinatorSession, 'overrides', return_value=['-c', 'fixture=true']), \
                patch('coordinator.mcp.tools_hash', return_value='fixture-tools'), \
                patch('coordinator.cli_identity.identity', return_value='fixture-cli'), \
                patch('coordinator.parent_state.launch', launch):
            await self.start()
        expected = {'tools': 'fixture-tools', 'model': 'test-codex', 'effort': 'medium',
            'instructions': 'policy\n## Codex skills\n\n' + self.skills_pointer(),
            'overrides': ['-c', 'fixture=true'], 'binary': '/fixture/codex', 'cli': 'fixture-cli'}
        self.assertEqual(launch.await_args.args[2], hashlib.sha256(json.dumps(
            expected, sort_keys=True, separators=(',', ':')).encode()).hexdigest())

    async def test_codex_skills_parent_launch_matches_fixture(self):
        self.store.put('codex_parent_effort', 'max')
        session = await self.start()
        try:
            argv = read_jsonl(self.root / 'launches')[-1]
            self.assertIn('model_reasoning_effort="max"', argv)
            self.assertNotIn('model_reasoning_effort="xhigh"', argv)
            command = json.dumps(argv)
            for old, new in ((str(self.root), '<worktree>'), (str(Path(__file__).resolve().parents[1]), '<repo>'),
                             (sys.executable, '<python>')):
                command = command.replace(old, new)
            self.assertEqual(hashlib.sha256(command.encode()).hexdigest(), '947da9fdd9657057a068809de4f4f51483bab52a936ec91f899f37abda8318f0')
            requests = read_jsonl(self.root / 'requests')
            prompt = [item['params']['developerInstructions'] for item in requests
                      if item.get('method') in ('thread/start', 'thread/resume')][-1]
            self.assertEqual(self.prompt_digest(prompt), 'dc8f3171d9d920a318a7541f3e2c9ea0de42b2de249ccb131c578b04b5f4b6ac')
            self.assertEqual(prompt.count(self.skills_pointer()), 1)
            self.assertTrue(prompt.endswith('\n## Codex skills\n\n' + self.skills_pointer()))
            self.assertEqual(self.store.get('coordinator_host')['fingerprint'], self.expected_parent_fingerprint('max'))
        finally:
            await session.stop()

    async def test_signed_out_accounts_keep_a_healthy_parent(self):
        self.store.put('codex_active_account', 'gpt')
        session = await self.start()
        sid, host, pid = session.session_id, session.host_id, session.process.pid
        fingerprint = self.expected_parent_fingerprint()
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], fingerprint)
        await session.detach()
        self.store.put('codex_account_status', {'gpt': {
            'identity': {'logged_in': False}, 'error': 'login_required'}})
        self.assertIsNone(session.router.parent_account())
        session = await self.start()
        self.assertFalse(session.outdated)
        self.assertEqual((session.session_id, session.host_id, session.process.pid), (sid, host, pid))
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], fingerprint)
        self.assertTrue(session.idle())
        self.assertFalse(session.rejected)
        self.assertFalse(session.closed)
        self.assertEqual((await self.send('still healthy'))[1], 'received')
        await until(lambda: len(self.turns) == 1)
        self.assertFalse(session.closed)
        self.assertFalse(session.rejected)
        self.assertEqual((session.session_id, session.host_id, session.process.pid), (sid, host, pid))

    async def test_eligible_account_pick_replaces_parent_on_the_same_native_session(self):
        session = await self.start()
        sid, host = session.session_id, session.host_id
        await session.detach()
        other = self.root / 'other'
        other.mkdir()
        self.store.put('codex_accounts', {**self.store.get('codex_accounts'), 'other': {
            'enabled': True, 'config_dir': str(other)}})
        self.store.put('codex_account_status', {**self.store.get('codex_account_status'), 'other': {
            'identity': {'logged_in': True, 'email': 'other@example.test'}}})
        self.store.put('codex_active_account', 'other')
        session = await self.start()
        self.assertTrue(session.outdated)
        self.assertEqual(session.session_id, sid)
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)
        session = await self.start()
        self.assertEqual(session.account_alias, 'other')
        self.assertEqual(session.session_id, sid)
        self.assertNotEqual(session.host_id, host)
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], self.expected_parent_fingerprint())
        request = [row for row in read_jsonl(self.root / 'requests')
                   if row.get('method') == 'thread/resume'][-1]
        self.assertEqual(request['params']['threadId'], sid)
        self.assertTrue(request['params']['developerInstructions'].endswith(self.skills_pointer()))

    async def test_rule_file_edit_keeps_codex_launch_fingerprint(self):
        from coordinator.policy import personal_path
        session = await self.start()
        host = session.host_id
        fingerprint = self.store.get('coordinator_host')['fingerprint']
        await session.detach()
        personal_path(self.store).write_text('# Personal\n- Updated rule\n')
        session = await self.start()
        self.assertFalse(session.outdated)
        self.assertEqual(session.host_id, host)
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], fingerprint)
        from coordinator.service import Service
        row = self.store.message_save('home', 'owner', 'next')
        with patch.object(session, 'send', new_callable=AsyncMock, return_value='received') as send:
            await Service(self.store, None, self.runner, self.root)._send_message(row, 'next', session)
        self.assertIn('Updated rule', send.await_args.args[1])

    async def test_eligible_account_keeps_the_same_parent(self):
        session = await self.start()
        sid, host, pid = session.session_id, session.host_id, session.process.pid
        fingerprint = self.expected_parent_fingerprint()
        await session.detach()
        session = await self.start()
        self.assertEqual(session.router.parent_account(), 'gpt')
        self.assertFalse(session.outdated)
        self.assertFalse(session.rejected)
        self.assertFalse(session.closed)
        self.assertEqual((session.session_id, session.host_id, session.process.pid), (sid, host, pid))
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], fingerprint)

    async def test_funded_parent_runs_multiple_turns_at_weekly_limit_with_one_home_notice(self):
        self.store.put('codex_auto_switch', True)
        status = self.store.get('codex_account_status')
        status['gpt'].update(usage_allowed=False, observed_at=time.time(),
                             credits={'has_credits': True, 'balance': '22849', 'unlimited': False},
                             usage={'seven_day': {'utilization': 100, 'resets_at': time.time() + 86400}})
        self.store.put('codex_account_status', status)
        session = await self.start()
        for number in (1, 2):
            self.assertEqual((await self.send('work'))[1], 'received')
            await until(lambda: len(self.turns) == number)
            self.assertFalse(session.movable())
        from coordinator.codex_accounts import CodexBroker
        CodexBroker(self.store).notify_credit_use('gpt')
        notices = self.store.db.execute("SELECT topic,text FROM outbox WHERE text LIKE '%now runs on credits.%'").fetchall()
        self.assertEqual([tuple(row) for row in notices], [
            ('home', 'ChatGPT weekly limits are used; ChatGPT work now runs on credits.')])

    async def test_signed_out_accounts_without_a_host_cannot_start(self):
        self.store.put('codex_account_status', {'gpt': {
            'identity': {'logged_in': False}, 'error': 'login_required'}})
        self.assertIsNone(self.store.get('coordinator_host'))
        with self.assertRaises(AccountsUnavailable) as raised:
            await self.start()
        self.assertEqual(str(raised.exception), 'No agent account is available')
        self.assertIsNone(self.store.get('coordinator_host'))
        self.assertFalse((self.root / 'launches').exists())

    async def test_signed_out_parent_note_uses_host_account_when_the_pick_differs(self):
        session = await self.start()
        sid, host, pid = session.session_id, session.host_id, session.process.pid
        fingerprint = self.expected_parent_fingerprint()
        self.assertEqual((await self.send('hold'))[1], 'received')
        await until(lambda: session.busy and session.protocol.turn_id is not None)
        await session.detach()
        other = self.root / 'other'
        other.mkdir()
        self.store.put('codex_accounts', {**self.store.get('codex_accounts'), 'other': {
            'enabled': True, 'config_dir': str(other)}})
        self.store.put('codex_active_account', 'other')
        self.store.put('codex_account_status', {alias: {
            'identity': {'logged_in': False}, 'error': 'login_required'} for alias in ('gpt', 'other')})
        session = await self.start()
        self.assertIsNone(session.router.parent_account())
        self.assertEqual(session.router.active(), 'other')
        self.assertFalse(session.outdated)
        self.assertTrue(session.busy)
        self.assertFalse(session.rejected)
        self.assertEqual((session.session_id, session.host_id, session.process.pid), (sid, host, pid))
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], fingerprint)

    async def test_parent_effort_levels_reach_launch_options_and_clear_restores_default(self):
        for effort, native in (('max', 'max'), ('xhigh', 'xhigh'), ('low', 'low'), ('medium', 'medium'),
                               ('high', 'high'), (None, 'medium')):
            with self.subTest(effort=effort):
                result = control_api.call(self.store, 'effort.parent', {'provider': 'codex', 'effort': effort})
                self.assertTrue(result.ok, result.text)
                session = await self.start()
                expected = self.expected_parent_overrides(native) + ['app-server', '--listen', 'stdio://']
                self.assertEqual(json.dumps(read_jsonl(self.root / 'launches')[-1]).encode(),
                                 json.dumps(expected).encode())
                self.assertEqual(self.store.get('coordinator_host')['fingerprint'],
                                 self.expected_parent_fingerprint(native))
                await session.stop()

    async def test_persistent_parent_effort_reaches_astra_launch_and_clamps_non_astra(self):
        from coordinator import parent_state
        refused = control_api.call(self.store, 'effort.parent', {'provider': 'codex', 'effort': 'persistent'})
        self.assertFalse(refused.ok)
        self.assertIn('Codex gpt-6.3-astra', refused.text)
        self.store.put('codex_model', 'gpt-6.3-astra')
        self.binary.write_text(APP_SERVER.replace("'test-codex'", "'gpt-6.3-astra'"))
        self.binary.chmod(0o700)
        ok = control_api.call(self.store, 'effort.parent', {'provider': 'codex', 'effort': 'persistent'})
        self.assertTrue(ok.ok, ok.text)
        session = await self.start()
        expected = self.expected_parent_overrides('persistent') + ['app-server', '--listen', 'stdio://']
        self.assertEqual(json.dumps(read_jsonl(self.root / 'launches')[-1]).encode(), json.dumps(expected).encode())
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'],
                         self.expected_parent_fingerprint('persistent', model='gpt-6.3-astra'))
        await session.stop()
        self.assertEqual(parent_state.effective_agent(self.store, 'coordinator', 'codex')['effort'], 'persistent')
        self.assertEqual(parent_state.effective_agent(self.store, 'coordinator', 'codex', 'gpt-6-luna')['effort'], 'high')
        self.assertIn('model_reasoning_effort="persistent"', CodexCoordinatorSession.overrides(self.store))
        self.assertIn('model_reasoning_effort="high"', CodexCoordinatorSession.overrides(self.store, model='gpt-6-luna'))

    async def test_claude_parent_effort_leaves_codex_launch_unchanged(self):
        before = CodexCoordinatorSession.overrides(self.store)
        self.assertTrue(control_api.call(self.store, 'effort.parent', {'provider': 'claude', 'effort': 'low'}).ok)
        self.assertEqual(CodexCoordinatorSession.overrides(self.store), before)
        await self.start()
        self.assertEqual(read_jsonl(self.root / 'launches')[0],
                         self.expected_parent_overrides() + ['app-server', '--listen', 'stdio://'])
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], self.expected_parent_fingerprint())

    async def test_parent_effort_changed_fingerprint_resumes_same_native_session(self):
        session = await self.start()
        sid, host = session.session_id, session.host_id
        await session.detach()
        self.assertTrue(control_api.call(self.store, 'effort.parent', {'provider': 'codex', 'effort': 'high'}).ok)
        session = await self.start()
        self.assertTrue(session.outdated)
        await settle(session.wait_closed())
        session = await self.start()
        self.assertEqual(session.session_id, sid)
        self.assertNotEqual(session.host_id, host)
        self.assertEqual(self.store.get('coordinator_host')['fingerprint'], self.expected_parent_fingerprint('high'))
        requests = read_jsonl(self.root / 'requests')
        resumed = [request for request in requests if request.get('method') == 'thread/resume']
        self.assertEqual(resumed[-1]['params']['threadId'], sid)

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name).resolve()
        self.addCleanup(self.temp.cleanup)
        isolate_shared_mcp_home(self, self.root)
        from tests.support import fake_codex_hook_trust
        fake_codex_hook_trust(self)
        self.addCleanup(stop_test_hosts, self.root)
        self.binary = self.root / 'codex'
        self.binary.write_text(APP_SERVER)
        self.binary.chmod(0o700)
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        self.profile = self.root / 'gpt'
        self.profile.mkdir()
        self.store.put('codex_accounts', {'gpt': {'enabled': True, 'config_dir': str(self.profile)}})
        self.store.put('codex_account_status', {'gpt': {'identity': {
            'email': 'gpt@example.test', 'logged_in': True}}})
        self.store.put('codex_model', 'test-codex')
        self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('home',1,1,'Home',?,1)",
                              (str(self.root),))
        self.store.put('coordinator_home_topic', 'home')
        self.store.db.commit()
        self.runner = ProviderRunner(self.store.directory, {'codex': str(self.binary)})
        self.session = None
        self.turns = []
        self.next_message = 100

    async def asyncTearDown(self):
        if self.session:
            await self.session.stop()

    async def start(self, topic=None, observer=None):
        self.session = await CodexCoordinatorSession.start(self.store, self.runner, self.root, 'ignored',
                            'policy', on_turn=self.turns.append, receipt_timeout=1, topic=topic, observer=observer)
        return self.session

    def message(self, number):
        return dict(self.store.db.execute('SELECT * FROM messages WHERE id=?', (number,)).fetchone())

    async def send(self, text):
        self.next_message += 1
        row = self.store.message_save('home', 'owner', text, telegram_message=self.next_message)
        self.store.message_sending(row['id'])
        receipt = await self.session.send(message_uuid(row['id']), message_tag(self.store.topic('home'), row) + text,
                                          row_id=row['id'])
        self.store.message_delivered(row['id'], 'written' if receipt == 'received' else 'uncertain')
        return row, receipt

    async def test_parent_uses_one_host_for_multiple_turns_and_clears_reactions(self):
        session = await self.start()
        self.assertTrue(session.idle())
        pid = session.process.pid
        row, receipt = await self.send('hold')
        self.assertEqual(receipt, 'received')
        await until(lambda: self.message(row['id'])['reaction_desired'] == '👀')
        self.assertTrue(session.busy)
        self.assertEqual((await self.send('finish'))[1], 'received')
        await until(session.idle)
        self.assertIsNone(self.message(row['id'])['reaction_desired'])
        self.assertEqual((await self.send('again'))[1], 'received')
        await until(lambda: len(self.turns) == 2)
        self.assertEqual(session.process.pid, pid)
        self.assertEqual(self.message(row['id'])['receipt'], 'replayed')
        argv = read_jsonl(self.root / 'launches')[0]
        self.assertIn('mcp_servers.torii.default_tools_approval_mode="approve"', argv)
        self.assertIn('mcp_servers.torii.omit_tools_from=["deferred", "code_mode"]', argv)
        self.assertIn('model_reasoning_effort="medium"', argv)

    async def test_reattach_rebuilds_an_active_turn_without_repeating_handshake_or_input(self):
        session = await self.start()
        row, _ = await self.send('hold')
        await until(lambda: session.protocol.turn_id is not None and session.busy)
        pid, sid = session.process.pid, session.session_id
        await session.detach()
        session = await self.start()
        self.assertEqual((session.process.pid, session.session_id), (pid, sid))
        self.assertTrue(session.busy)
        self.assertEqual((await self.send('finish'))[1], 'received')
        await until(session.idle)
        requests = read_jsonl(self.root / 'requests')
        self.assertEqual(sum(request.get('method') == 'initialize' for request in requests), 1)
        self.assertEqual(sum(request.get('method') == 'thread/start' for request in requests), 1)
        self.assertEqual(sum(request.get('method') == 'turn/start' for request in requests), 2)
        self.assertEqual(codex_transcript_receipts(session.transcript_path, [row['id']]), {row['id']})

    async def test_restart_before_the_thread_opens_still_answers_the_owner_on_the_same_thread(self):
        session = await self.start()
        sid = session.session_id
        await session.stop()
        with patch('coordinator.native_protocol.NativeProtocol.start', AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                await self.start()
        receipts = []
        for _ in range(3):
            session = await self.start()
            row, receipt = await self.send('answer me')
            receipts.append(receipt)
            if receipt != 'closed':
                break
            await settle(session.wait_closed())
        self.assertEqual(receipts[-1], 'received', receipts)
        await until(lambda: len(self.turns) == 1)
        self.assertEqual(session.session_id, sid)

    def assert_queued_reply_cursor(self, tool_reply=False, previous_host=None):
        from coordinator import parent_replies, reactions
        session = CodexCoordinatorSession(self.store, self.runner, None, 1, 'coordinator')
        session.host_id = 'queued-host'
        previous = CodexCoordinatorSession(self.store, self.runner, None, 1, 'coordinator')
        previous.host_id = previous_host or session.host_id
        owners = [self.store.message_save('home', 'owner', text, telegram_message=number)
                  for number, text in ((701, 'Previous owner'), (702, 'Queued owner'))]
        for row in owners:
            self.store.message_sending(row['id'])
            with self.store.db:
                reactions.handed_off(self.store, row['id'])
            self.store.messages_confirm([row['id']], 'replayed')
        cursor = parent_replies.outbox_cursor(self.store, 'home')
        parent_replies.started(previous, 'old-turn', {owners[0]['id']}, cursor)
        parent_replies.completed(previous, 'old-turn', {owners[0]['id']}, 'Previous answer. ' * 400)
        previous_outputs = list(self.store.db.execute('SELECT * FROM outbox ORDER BY id'))
        self.assertGreater(len(previous_outputs), 1)
        if tool_reply:
            with self.store.db:
                self.store.enqueue_report('home', 'Owner-directed tool answer', reply_to=702, sender='home')
        session._reply_started('new-turn', cursor, {owners[1]['id']})
        session._reply_started('new-turn', rows={owners[1]['id']})
        parent_replies.completed(session, 'new-turn', {owners[1]['id']}, 'Next owner answer')
        output = [dict(row) for row in self.store.db.execute('SELECT * FROM outbox WHERE reply_to=702 ORDER BY id')]
        if tool_reply:
            self.assertEqual([row['text'] for row in output], ['Owner-directed tool answer'])
        elif previous_host is not None:
            self.assertEqual(output, [])
        else:
            self.assertEqual([row['text'] for row in output], ['Next owner answer'])

    def test_queued_native_start_keeps_its_reply_after_previous_split_automatic_answer(self):
        self.assert_queued_reply_cursor()

    def test_queued_native_start_keeps_owner_directed_tool_output_as_duplicate_guard(self):
        self.assert_queued_reply_cursor(tool_reply=True)

    def test_queued_native_start_does_not_ignore_another_hosts_output(self):
        self.assert_queued_reply_cursor(previous_host='another-host')

    async def test_batch_reattach_keeps_every_owner_on_the_same_native_turn(self):
        session = await self.start()
        rows = [self.store.message_save('home', 'owner', text, telegram_message=number)
                for number, text in ((601, 'first hold'), (602, 'second hold'))]
        ids = {row['id'] for row in rows}
        anchor = rows[-1]['id']
        self.assertTrue(self.store.message_batch_sending([anchor, rows[0]['id']]))
        prompt = '\n\n'.join(message_tag(self.store.topic('home'), row) + row['text'] for row in reversed(rows))
        self.assertEqual(await session.send(message_uuid(anchor), prompt, row_id=anchor), 'received')
        await until(lambda: all(self.message(row)['reaction_desired'] == '👀' for row in ids))
        self.assertEqual({self.message(row)['receipt'] for row in ids}, {'replayed'})
        pid = session.process.pid
        await session.detach()
        session = await self.start()
        self.assertEqual(session.process.pid, pid)
        self.assertEqual(self.store.get(session.key + '_turn'), sorted(ids))
        self.assertEqual((await self.send('finish'))[1], 'received')
        await until(session.idle)
        self.assertEqual([(self.message(row)['reaction_desired'], self.message(row)['turn_started'])
                          for row in sorted(ids)], [(None, None), (None, None)])
        requests = read_jsonl(self.root / 'requests')
        self.assertEqual(sum(request.get('params', {}).get('clientUserMessageId') == message_uuid(anchor)
                             for request in requests), 1)
        self.assertEqual(codex_transcript_receipts(session.transcript_path, ids), ids)

    async def test_dead_host_resumes_and_a_rejected_resume_starts_a_fresh_thread(self):
        session = await self.start()
        old = session.session_id
        await session.stop()
        session = await self.start()
        self.assertEqual(session.session_id, old)
        await session.stop()
        (self.root / 'reject-resume').touch()
        session = await self.start()
        self.assertTrue(session.resume_failed)
        self.assertNotEqual(session.session_id, old)
        requests = read_jsonl(self.root / 'requests')
        self.assertEqual(sum(request.get('method') == 'initialize' for request in requests), 3)

    async def test_limit_during_rejected_resume_keeps_the_lost_turn_notice(self):
        session = await self.start()
        row, receipt = await self.send('hold')
        self.assertEqual(receipt, 'received')
        await session.process.stop()
        await settle(session.wait_closed())
        (self.root / 'limit-resume').touch()
        (self.root / 'reject-resume').touch()
        session = await self.start()
        await settle(session.wait_closed())
        self.assertTrue(session.resume_failed)
        self.assertTrue(session.rejected)
        callbacks = [item['text'] for item in self.store.messages_pending() if item['kind'] == 'callback']
        self.assertEqual(len(callbacks), 1)
        self.assertIn('message=%d' % row['id'], callbacks[0])

    async def test_account_pick_relaunches_when_idle_and_keeps_the_thread(self):
        session = await self.start()
        old = session.session_id
        await self.send('hold')
        other = self.root / 'other'
        other.mkdir()
        self.store.put('codex_accounts', {**self.store.get('codex_accounts'), 'other': {
            'enabled': True, 'config_dir': str(other)}})
        self.store.put('codex_account_status', {**self.store.get('codex_account_status'), 'other': {
            'identity': {'logged_in': True, 'email': 'other@example.test'}}})
        self.store.put('codex_active_account', 'other')
        self.assertTrue(session.movable())
        self.assertEqual((await self.send('finish'))[1], 'received')
        await settle(session.wait_closed())
        session = await self.start()
        self.assertEqual(session.session_id, old)
        self.assertEqual(session.account_alias, 'other')

    async def test_changed_tools_fingerprint_relaunches_a_reattached_idle_parent(self):
        session = await self.start()
        await session.detach()
        with patch('coordinator.mcp.tools_hash', return_value='changed'):
            session = await self.start()
        self.assertTrue(session.outdated)
        await settle(session.wait_closed())

    async def test_cli_change_marks_attached_parent_outdated_and_keeps_thread(self):
        session = await self.start()
        original = self.store.get('coordinator_host')['fingerprint']
        sid = session.session_id
        await session.detach()
        self.binary.write_text(APP_SERVER + '\n')
        session = await self.start()
        self.assertTrue(session.outdated)
        self.assertEqual(session.session_id, sid)
        await settle(session.wait_closed())
        session = await self.start()
        self.assertEqual(session.session_id, sid)
        self.assertNotEqual(self.store.get('coordinator_host')['fingerprint'], original)
        await session.detach()
        session = await self.start()
        self.assertFalse(session.outdated)

    async def test_host_request_is_refused_without_losing_the_parent(self):
        session = await self.start()
        self.assertEqual((await self.send('host-request'))[1], 'received')
        await until(lambda: bool(self.turns))
        self.assertFalse(session.closed)
        self.assertEqual((await self.send('again'))[1], 'received')

    async def test_limit_preserves_the_recorded_turn_and_holds_the_active_account(self):
        session = await self.start()
        row, _ = await self.send('quota')
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)
        self.assertIn('gpt', self.store.get('codex_account_blocks'))
        self.assertIsNone(self.store.get('coordinator_lost'))
        callbacks = [row['text'] for row in self.store.messages_pending() if row['kind'] == 'callback']
        self.assertTrue(any('message=%d' % row['id'] in text for text in callbacks))
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM problems WHERE code='parent-turn-failed'").fetchone())
        self.assertIsNone(self.store.db.execute("SELECT 1 FROM outbox WHERE kind='parent-reply'").fetchone())

    def add_account(self, alias):
        home = self.root / alias
        home.mkdir()
        self.store.put('codex_accounts', {**self.store.get('codex_accounts'), alias: {
            'enabled': True, 'config_dir': str(home)}})
        self.store.put('codex_account_status', {**self.store.get('codex_account_status'), alias: {
            'identity': {'logged_in': True, 'email': alias + '@example.test'}}})
        return home

    def add_claude(self):
        profile = self.root / 'claude'
        profile.mkdir()
        self.store.put('parent_selection', {'provider': 'codex', 'model': None})
        self.store.put('accounts', {'team': {'config_dir': str(profile), 'enabled': True}})
        self.store.put('account_status', {'team': {'identity': {'email': 'team@example.test', 'logged_in': True}}})

    def replies(self):
        return [row[0] for row in self.store.db.execute("SELECT text FROM outbox WHERE kind='parent-reply'")]

    async def refused_turn(self, text='hello'):
        session = self.session
        row, receipt = await self.send(text)
        self.assertEqual(receipt, 'received')
        await until(lambda: session.closed or self.replies())
        return row

    async def test_a_chat_agent_never_launches_on_an_account_without_its_model(self):
        self.store.put('codex_account_status', {'gpt': {'identity': {'email': 'gpt@example.test', 'logged_in': True},
                                                        'models': ['other-codex']}})
        with self.assertRaises(AccountsUnavailable):
            await self.start()
        self.assertFalse((self.root / 'launches').exists())

    async def test_a_model_refusal_moves_the_unanswered_turn_to_an_account_that_offers_the_model(self):
        self.store.put('codex_auto_switch', True)
        self.add_account('other')
        (self.profile / 'lacks-model').touch()
        session = await self.start()
        old = session.session_id
        self.assertEqual(session.account_alias, 'gpt')
        row = await self.refused_turn()
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)
        self.assertEqual(self.replies(), [])
        self.assertEqual(session.router.snapshot('gpt')['refused_models'], ['test-codex'])
        callbacks = [item['text'] for item in self.store.messages_pending() if item['kind'] == 'callback']
        self.assertEqual(len(callbacks), 1)
        self.assertIn('message=%d' % row['id'], callbacks[0])
        self.assertNotIn(row['id'], [item['id'] for item in self.store.messages_pending()])
        session = await self.start()
        self.assertEqual((session.account_alias, session.session_id), ('other', old))
        self.assertFalse(session.movable())
        self.assertEqual((await self.send('finish'))[1], 'received')
        await until(lambda: self.turns)
        self.assertEqual(self.turns, ['done'])

    async def test_a_model_refusal_moves_the_chat_to_claude_when_no_account_offers_the_model(self):
        self.add_claude()
        (self.profile / 'lacks-model').touch()
        session = await self.start()
        self.assertFalse(session.movable())
        await self.refused_turn()
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)
        self.assertEqual(self.replies(), [])
        self.assertEqual(session.router.snapshot('gpt')['refused_models'], ['test-codex'])
        from coordinator import parent
        self.assertEqual(await parent.choose_parent(self.store, parent.AccountBroker(self.store), session.router,
                                                    runner=self.runner), ('claude', 'team'))

    async def test_a_model_no_account_or_provider_offers_gets_one_notice_and_no_retry(self):
        (self.profile / 'lacks-model').touch()
        session = await self.start()
        for number, text in enumerate(('hello', 'again'), 1):
            row = await self.refused_turn(text)
            await until(lambda: len(self.replies()) == number)
            self.assertFalse(session.closed or session.rejected)
            self.assertIn('Choose another model', self.replies()[-1])
            self.assertNotIn(row['id'], [item['id'] for item in self.store.messages_pending()])
        self.assertEqual(session.router.snapshot('gpt')['refused_models'], ['test-codex'])
        self.assertFalse(session.movable())
        starts = [item for item in read_jsonl(self.root / 'requests') if item.get('method') == 'turn/start']
        self.assertEqual(len(starts), 2)

    async def test_a_model_refusal_after_a_tool_ran_is_never_run_again(self):
        self.store.put('codex_auto_switch', True)
        self.add_account('other')
        (self.profile / 'lacks-model').touch()
        session = await self.start()
        await self.refused_turn('hello-tools')
        self.assertFalse(session.closed or session.rejected)
        self.assertIn('Choose another model', self.replies()[-1])
        self.assertNotIn('refused_models', session.router.snapshot('gpt'))
        self.assertFalse(any(item['kind'] == 'callback' for item in self.store.messages_pending()))

    async def test_a_model_refusal_stays_put_after_a_tool_a_reply_an_unread_history_or_a_stored_answer(self):
        self.store.put('codex_auto_switch', True)
        self.add_account('other')
        session = await self.start()
        tool = {'type': 'assistant', 'turn_id': 'tool', 'message': {'content': [{'type': 'tool_use', 'name': 'fileChange'}]}}
        reply = {'type': 'item.completed', 'turn_id': 'reply', 'item': {'type': 'agent_message', 'text': 'partial'}}
        cases = (('tool', [(tool, True)]), ('reply', [(reply, False)]), ('unread', []), ('damaged', []),
                 ('stored tool', []), ('linked reply', []))
        for number, (turn, before) in enumerate(cases, 1):
            row = self.store.message_save('home', 'owner', turn, telegram_message=900 + number)
            session._turn_messages[turn] = {row['id']}
            if turn == 'stored tool':
                self.store.db.execute('UPDATE messages SET turn_tools=1 WHERE id=?', (row['id'],))
            if turn == 'linked reply':
                self.store.enqueue_report('home', 'answer', sender='home', reply_to=row['telegram_message'])
                self.store.delivered(self.store.db.execute('SELECT MAX(id) FROM outbox').fetchone()[0], 800 + number)
            for event, replay in before:
                session._apply_event(event, replay=replay)
            session._recovery_uncertain = turn == 'unread'
            session.process.history_damaged = turn == 'damaged'
            session._apply_event({'type': 'turn.failed', 'turn_id': turn,
                                  'error': {'code': 'model_unavailable', 'detail': None}})
            self.assertFalse(session.rejected, turn)
            self.assertNotIn('refused_models', session.router.snapshot('gpt'), turn)

    async def test_a_model_refusal_while_the_next_turn_runs_lets_that_turn_finish_on_codex(self):
        self.add_claude()
        for name in ('started-first', 'refuse-old'):
            (self.root / name).touch()
        session = await self.start()
        first, _ = await self.send('wait')
        second, receipt = await self.send('end-race')
        self.assertEqual(receipt, 'received')
        await until(lambda: self.message(second['id'])['turn_tools'] and 'turn-2' in session._replies)
        (self.root / 'release-old').touch()
        await until(lambda: session.closed or self.turns)
        self.assertFalse(session.closed or session.rejected)
        self.assertEqual(session.protocol.turn_id, 'turn-2')
        (self.root / 'release-new').touch()
        await until(lambda: session.idle() or session.closed)
        self.assertFalse(session.closed or session.rejected)
        self.assertEqual(self.turns, ['', 'done'])
        self.assertEqual([self.message(row['id'])['receipt'] for row in (first, second)], ['replayed', 'replayed'])
        self.assertFalse(self.store.messages_pending())
        self.assertNotIn('refused_models', session.router.snapshot('gpt'))

    async def test_the_last_account_that_refuses_the_model_keeps_the_chat_for_one_notice(self):
        self.store.put('codex_auto_switch', True)
        other = self.add_account('other')
        for home in (self.profile, other):
            (home / 'lacks-model').touch()
        session = await self.start()
        await self.refused_turn()
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)
        session = await self.start()
        self.assertEqual(session.account_alias, 'other')
        self.assertNotEqual(session.router.active(), 'other')
        self.assertEqual(len([item for item in self.store.messages_pending() if item['kind'] == 'callback']), 1)
        await self.refused_turn('again')
        await until(lambda: self.replies())
        self.assertFalse(session.closed or session.rejected)
        self.assertEqual(len(self.replies()), 1)
        self.assertIsNone(session.router.parent_account(session.model))
        self.assertFalse(session.movable())

    async def test_a_parent_moves_when_its_account_stops_offering_the_model(self):
        session = await self.start()
        self.assertFalse(session.movable())
        status = self.store.get('codex_account_status')
        status['gpt']['models'] = ['other-codex']
        self.store.put('codex_account_status', status)
        self.assertFalse(session.movable())
        self.add_claude()
        self.assertTrue(session.movable())
        self.store.put('accounts', {})
        self.store.put('codex_auto_switch', True)
        self.add_account('other')
        self.assertTrue(session.movable())

    async def test_a_turn_answered_after_a_refusal_of_unknown_reset_lets_the_chat_restart_and_announce_the_next(self):
        session = await self.start()
        refusal = {'limitId': 'codex', 'primary': {'usedPercent': 5, 'windowDurationMins': 300}}
        with self.store.db:
            session.router.record_rate_limit('gpt', refusal, rejected=True)
        row, receipt = await self.send('finish')
        self.assertEqual(receipt, 'received')
        await until(lambda: self.turns)
        await session.stop()
        session = await self.start()
        self.assertEqual(session.account_alias, 'gpt')
        with self.store.db:
            session.router.record_rate_limit('gpt', refusal, rejected=True)
        notices = self.store.db.execute("SELECT text FROM outbox WHERE text LIKE '%hit its usage limit%'").fetchall()
        self.assertEqual(len(notices), 2)

    async def test_stale_turn_id_still_delivers_into_the_active_turn(self):
        session = await self.start()
        await self.send('hold')
        await until(lambda: session.protocol.turn_id is not None)
        session.protocol.turn_id = 'stale-turn'
        row, receipt = await self.send('finish')
        self.assertEqual(receipt, 'received')
        await until(session.idle)
        self.assertEqual(self.message(row['id'])['receipt'], 'replayed')
        requests = read_jsonl(self.root / 'requests')
        self.assertFalse(any(request.get('method') == 'turn/steer' for request in requests))

    async def _end_of_turn_race(self, started_first=False, restart=False):
        from coordinator.reactions import finish_turn
        if started_first:
            (self.root / 'started-first').touch()
        session = await self.start()
        pid, sid = session.process.pid, session.session_id
        first, _ = await self.send('hold')
        await until(lambda: self.message(first['id'])['reaction_desired'] == '👀')
        with patch('coordinator.reactions.finish_turn', wraps=finish_turn) as finish:
            second, receipt = await self.send('end-race')
            self.assertEqual(receipt, 'received')
            await until(lambda: session.closed or self.message(second['id'])['reaction_desired'] == '👀')
            self.assertFalse(session.closed, session._failure)
            self.assertEqual(session.protocol.turn_id, 'turn-1')
            if restart:
                await session.detach()
                session = await self.start()
                self.assertEqual((session.process.pid, session.session_id), (pid, sid))
                self.assertEqual(session.protocol.turn_id, 'turn-1')
            (self.root / 'release-old').touch()
            await until(lambda: self.turns or session.closed)
            self.assertFalse(session.closed, session._failure)
            self.assertEqual(self.turns, ['old'])
            self.assertEqual(session.protocol.turn_id, 'turn-2')
            self.assertFalse(session.idle())
            self.assertIsNone(self.message(first['id'])['reaction_desired'])
            self.assertIsNone(self.message(first['id'])['turn_started'])
            self.assertEqual(self.message(second['id'])['reaction_desired'], '👀')
            self.assertIsNotNone(self.message(second['id'])['turn_started'])
            (self.root / 'release-new').touch()
            await until(lambda: session.idle() or session.closed)
            self.assertFalse(session.closed, session._failure)
            self.assertEqual(self.turns, ['old', 'done'])
            self.assertEqual([call.args[1] for call in finish.call_args_list],
                             [{first['id']}, {second['id']}])
        self.assertIsNone(session._failure)
        self.assertEqual(session.process.pid, pid)
        self.assertIsNone(session.process.returncode)
        self.assertIsNone(session.protocol.turn_id)
        self.assertTrue(session.idle())
        for row in (first, second):
            self.assertEqual(self.message(row['id'])['receipt'], 'replayed')
            self.assertEqual(self.message(row['id'])['delivered'], 'received')
            self.assertIsNone(self.message(row['id'])['reaction_desired'])
            self.assertIsNone(self.message(row['id'])['turn_started'])
        requests = read_jsonl(self.root / 'requests')
        self.assertEqual(sum(request.get('method') == 'turn/start' for request in requests), 2)
        self.assertEqual(sum(request.get('method') == 'initialize' for request in requests), 1)
        self.assertFalse(self.store.messages_pending())

    async def test_response_then_old_completion_keeps_both_turns(self):
        await self._end_of_turn_race()

    async def test_new_turn_started_before_old_completion_keeps_both_turns(self):
        await self._end_of_turn_race(started_first=True)

    async def test_reattach_replays_response_before_old_completion(self):
        await self._end_of_turn_race(restart=True)

    async def test_reattach_replays_started_before_old_completion(self):
        await self._end_of_turn_race(started_first=True, restart=True)

    async def test_rejected_input_is_requeued_and_survives_reattach_then_answers(self):
        from coordinator.service import Service
        from tests.test_service import FakeTelegram
        session = await self.start()
        service = Service(self.store, FakeTelegram(), self.runner, self.root)
        row = self.store.message_save('home', 'owner', 'reject-once')
        prompt = message_tag(self.store.topic('home'), row) + row['text']
        self.assertEqual(await service._send_message(row, prompt, session), 'unsupported')
        self.assertEqual(self.message(row['id'])['delivered'], 'pending')
        self.assertNotIn(row['id'], session._unreplayed)
        self.assertTrue(session.idle())
        await session.detach()
        session = await self.start()
        self.assertTrue(session.idle())
        self.assertNotIn(row['id'], session._unreplayed)
        self.assertEqual(await service._send_message(row, prompt, session), 'received')
        await until(session.idle)
        self.assertEqual(self.message(row['id'])['receipt'], 'replayed')

    async def test_restore_requeues_a_rejection_before_service_recorded_it(self):
        session = await self.start()
        row = self.store.message_save('home', 'owner', 'rejected')
        self.store.message_sending(row['id'])
        wire = message_uuid(row['id'])
        session._rows[wire] = {row['id']}
        session._track({row['id']})
        request = {'id': 999, 'method': 'turn/steer', 'params': {'clientUserMessageId': wire}}
        with patch.object(session.process, 'written_lines', return_value=[json.dumps(request)]), \
                patch.object(session.process, 'past_response', return_value={'id': 999, 'error': {'code': -32600}}):
            session._restore_state([])
        self.assertEqual(self.message(row['id'])['delivered'], 'pending')
        self.assertNotIn(row['id'], session._unreplayed)
        self.assertNotIn(row['id'], session._turn_rows)
        self.assertTrue(session.idle())

    async def test_restore_uses_the_latest_attempt_after_a_rejected_input(self):
        session = await self.start()
        row = self.store.message_save('home', 'owner', 'retried')
        self.store.message_sending(row['id'])
        wire = message_uuid(row['id'])
        session._rows[wire] = {row['id']}
        attempts = [json.dumps({'id': number, 'method': 'turn/start',
                               'params': {'clientUserMessageId': wire}}) for number in (998, 999)]
        responses = {998: {'error': {'code': -32600}}, 999: {'result': {'turn': {'id': 'turn-1'}}}}
        with patch.object(session.process, 'written_lines', return_value=attempts), \
                patch.object(session.process, 'past_response', side_effect=responses.get):
            session._restore_state([])
        self.assertEqual(self.message(row['id'])['receipt'], 'replayed')
        self.assertNotIn(row['id'], session._unreplayed)

    async def test_rate_limit_waits_for_the_current_turn_and_keeps_its_reply(self):
        session = await self.start()
        row, receipt = await self.send('quota-hold')
        self.assertEqual(receipt, 'received')
        await until(lambda: bool(self.store.get('codex_account_blocks')))
        self.assertTrue(session.busy)
        self.assertFalse(session.rejected)
        self.assertIsNone(session.process.returncode)
        self.assertEqual((await self.send('finish'))[1], 'received')
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)
        self.assertEqual(self.turns, ['done'])
        self.assertIsNone(self.message(row['id'])['reaction_desired'])
        self.assertFalse(any(row['kind'] == 'callback' for row in self.store.messages_pending()))

    async def test_rate_limit_relaunches_an_idle_session(self):
        session = await self.start()
        session._apply_event({'rate_limits': {'primary': {
            'usedPercent': 100, 'windowDurationMins': 300, 'resetsAt': time.time() + 3600}}})
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)

    async def test_rate_limit_waits_for_unread_reattach_events(self):
        session = await self.start()
        session._unread_reattach_events = 1
        session._apply_event({'rate_limits': {'primary': {
            'usedPercent': 100, 'windowDurationMins': 300, 'resetsAt': time.time() + 3600}}})
        self.assertFalse(session.rejected)
        session._unread_reattach_events = 0
        session._apply_event({'type': 'turn.completed'})
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)

    async def test_reattach_keeps_the_limit_pending_until_the_active_turn_finishes(self):
        session = await self.start()
        await self.send('quota-hold')
        await until(lambda: bool(self.store.get('codex_account_blocks')))
        pid = session.process.pid
        await session.detach()
        session = await self.start()
        self.assertEqual(session.process.pid, pid)
        self.assertFalse(session.rejected)
        self.assertEqual((await self.send('finish'))[1], 'received')
        await settle(session.wait_closed())
        self.assertEqual(self.turns, ['done'])

    async def test_exited_host_replays_completion_and_settles_unreceived_input(self):
        from coordinator import parent
        session = await self.start()
        row, _ = await self.send('hold')
        await until(lambda: self.message(row['id'])['reaction_desired'] == '👀')
        directory, sid = session.process.directory, session.session_id
        await session.detach()
        self.session = None
        await session.process.request('write', line=json.dumps({'id': 900, 'method': 'turn/start', 'params': {
            'threadId': sid, 'input': [{'type': 'text', 'text': 'exit'}]}}))
        from coordinator.host import HostClient
        await until(lambda: HostClient(directory).state == 'exited')
        unknown = self.store.message_save('home', 'owner', 'unreceived')
        self.store.message_sending(unknown['id'])
        self.store.message_delivered(unknown['id'], 'written')
        request = {'id': 901, 'method': 'turn/start', 'params': {
            'clientUserMessageId': message_uuid(unknown['id']), 'threadId': sid,
            'input': [{'type': 'text', 'text': 'unreceived'}]}}
        with (directory / 'writes.jsonl').open('a') as stream:
            stream.write(json.dumps({'seq': 901, 'line': json.dumps(request)}) + '\n')
        session = self.session = await parent.start(self.store, self.runner, self.root, 'ignored', 'policy',
                                                    on_turn=self.turns.append, receipt_timeout=1)
        self.assertEqual(session.process.directory, directory)
        await settle(session.wait_closed())
        self.assertEqual(self.turns, ['done'])
        self.assertIsNone(self.message(row['id'])['reaction_desired'])
        self.assertEqual(self.message(unknown['id'])['receipt'], 'session_closed')

    def recorder(self):
        self.calls = []
        return lambda ref, event: self.calls.append((ref, event))

    def heard(self):
        return [event for _, event in self.calls]

    def script(self, before=(), after=()):
        for name, events in (('script-before', before), ('script-after', after)):
            (self.root / name).write_text(''.join(json.dumps(event) + '\n' for event in events))

    def note(self, method, turn='TURN', thread='THREAD', **params):
        return {'method': method, 'params': {'threadId': thread, 'turnId': turn, **params}}

    def message_started(self, item_id, phase=None, **kwargs):
        return self.note('item/started', item={'type': 'agentMessage', 'id': item_id, 'phase': phase}, **kwargs)

    def message_delta(self, item_id, delta, **kwargs):
        return self.note('item/agentMessage/delta', itemId=item_id, delta=delta, **kwargs)

    def message_done(self, item_id, text, phase=None, **kwargs):
        return self.note('item/completed', item={'type': 'agentMessage', 'id': item_id, 'text': text, 'phase': phase},
                         **kwargs)

    def tool_started(self, kind, **item):
        return self.note('item/started', item={'type': kind, 'id': 'tool-' + kind, **item})

    def turn_done(self):
        return {'method': 'turn/completed', 'params': {'threadId': 'THREAD', 'turn': {'id': 'TURN', 'status': 'completed'}}}

    def stream_row(self, turn='turn-1'):
        row = self.store.db.execute('SELECT * FROM parent_streams WHERE turn=?', (turn,)).fetchone()
        return dict(row) if row else None

    def replies(self):
        return [row['text'] for row in self.store.db.execute("SELECT text FROM outbox WHERE kind='parent-reply' ORDER BY id")]

    async def streamed_turn(self, observer, after, text='go script'):
        session = await self.start(observer=observer)
        self.script(after=after)
        row, receipt = await self.send(text)
        self.assertEqual(receipt, 'received')
        await until(lambda: len(self.turns) == 1 and session.idle())
        return session, row

    async def test_stream_observer_hears_nothing_before_native_confirmation(self):
        observer = self.recorder()
        session = await self.start(observer=observer)
        self.assertEqual(self.calls, [])
        self.script(before=[self.message_started('early', 'final_answer'), self.message_delta('early', 'too soon'),
                            self.tool_started('reasoning')],
                    after=[self.message_started('m1', 'final_answer'), self.message_delta('m1', 'late'),
                           self.message_done('m1', 'late', 'final_answer'), self.turn_done()])
        row, _ = await self.send('go script')
        await until(lambda: len(self.turns) == 1)
        ref = TurnRef(session.host_id, 'turn-1')
        self.assertEqual(self.calls, [(ref, Answer('m1', 'late'))])
        saved = self.stream_row()
        self.assertEqual(json.loads(saved['members']), [row['id']])
        self.assertEqual(saved['reply_to'], row['telegram_message'])

    async def test_stream_final_answer_deltas_grow_and_completion_replaces(self):
        observer = self.recorder()
        session, _ = await self.streamed_turn(observer, [
            self.message_started('m1', 'final_answer'), self.message_delta('m1', 'Hel'), self.message_delta('m1', 'lo '),
            self.message_delta('m1', 'world'), self.message_done('m1', 'Hello world!', 'final_answer'),
            self.message_started('m2', 'final_answer'), self.message_delta('m2', 'Next'),
            self.message_done('m2', 'Next part', 'final_answer'), self.turn_done()])
        self.assertEqual(self.heard(), [Answer('m1', 'Hel'), Answer('m1', 'Hello '), Answer('m1', 'Hello world'),
                                        Answer('m1', 'Hello world!'), Answer('m2', 'Next'), Answer('m2', 'Next part')])
        self.assertEqual({ref for ref, _ in self.calls}, {TurnRef(session.host_id, 'turn-1')})
        self.assertEqual(self.turns, ['Next part'])

    async def test_stream_commentary_and_unphased_messages_show_only_writing(self):
        observer = self.recorder()
        await self.streamed_turn(observer, [
            self.message_started('c1', 'commentary'), self.message_delta('c1', 'thinking aloud'),
            self.message_done('c1', 'thinking aloud', 'commentary'),
            self.message_started('u1'), self.message_delta('u1', 'no phase'), self.message_done('u1', 'no phase'),
            self.turn_done()])
        self.assertEqual(self.heard(), [Progress(Activity.WRITING)])
        self.assertNotIn('aloud', repr(self.calls))
        self.assertNotIn('no phase', repr(self.calls))

    async def test_stream_delta_of_an_unstarted_item_is_held_until_its_final_answer_completes(self):
        observer = self.recorder()
        session = await self.start(observer=observer)
        self.script(after=[self.message_delta('m9', 'held back'), self.tool_started('reasoning')])
        await self.send('go script')
        await until(lambda: self.heard() == [Progress(Activity.THINKING)])
        self.script(after=[self.message_done('m9', 'held back for good', 'final_answer'), self.turn_done()])
        await self.send('more script')
        await until(lambda: len(self.turns) == 1 and session.idle())
        self.assertEqual(self.heard(), [Progress(Activity.THINKING), Answer('m9', 'held back for good')])

    async def test_stream_ignores_deltas_of_another_turn_or_thread(self):
        observer = self.recorder()
        await self.streamed_turn(observer, [
            self.message_started('m1', 'final_answer'),
            self.message_delta('m1', 'other turn', turn='turn-other'),
            self.message_delta('m1', 'other thread', thread='another-thread'),
            self.message_started('m2', 'final_answer', turn='turn-other'),
            self.message_done('m1', 'foreign text', 'final_answer', turn='turn-other'),
            self.message_delta('m1', 'ok'), self.turn_done()])
        self.assertEqual(self.heard(), [Answer('m1', 'ok')])

    async def test_stream_response_for_the_open_turn_adds_its_rows(self):
        observer = self.recorder()
        session = await self.start(observer=observer)
        first, _ = await self.send('hold')
        await until(lambda: self.stream_row() is not None)
        self.assertEqual(json.loads(self.stream_row()['members']), [first['id']])
        self.script(after=[self.turn_done()])
        second, receipt = await self.send('join script')
        self.assertEqual(receipt, 'received')
        await until(lambda: len(self.turns) == 1 and session.idle())
        saved = self.stream_row()
        self.assertEqual(json.loads(saved['members']), sorted([first['id'], second['id']]))
        self.assertEqual(saved['reply_to'], second['telegram_message'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM parent_streams').fetchone()[0], 1)

    async def test_stream_events_wait_while_a_same_turn_start_awaits_its_response(self):
        heard = []

        def observer(ref, event):
            if isinstance(event, Answer):
                saved = self.stream_row()
                heard.append((event.item_id, json.loads(saved['members']), saved['reply_to']))
        session = await self.start(observer=observer)
        first, _ = await self.send('hold')
        await until(lambda: self.stream_row() is not None)
        self.script(before=[self.message_started('early', 'final_answer'), self.message_delta('early', 'writing')],
                    after=[self.message_started('after', 'final_answer'),
                           self.message_done('after', 'answer', 'final_answer'), self.turn_done()])
        second, receipt = await self.send('join script')
        self.assertEqual(receipt, 'received')
        await until(lambda: session.idle() and self.turns)
        self.assertEqual(heard, [('after', [first['id'], second['id']], second['telegram_message'])])
        self.assertEqual(self.replies(), ['answer'])

    async def test_stream_holds_events_while_an_earlier_timed_out_start_remains_unresolved(self):
        marker = "        if text.endswith('reject-once')"
        branch = """        if text.endswith('defer'):
            deferred=request['id']
            continue
        if text.endswith('reject'):
            emit({'id':request['id'],'error':{'code':-32600,'message':'ExpectedTurnMismatch'}})
            play('script-before')
            emit({'id':deferred,'result':{'turn':{'id':turn}}})
            play('script-after')
            continue
"""
        self.assertEqual(APP_SERVER.count(marker), 1)
        self.binary.write_text(APP_SERVER.replace(marker, branch + marker))
        heard = []

        def observer(ref, event):
            if isinstance(event, Answer):
                saved = self.stream_row()
                heard.append((event.item_id, json.loads(saved['members']), saved['reply_to']))
        self.script(before=[self.message_started('early', 'final_answer'), self.message_delta('early', 'partial')],
                    after=[self.message_started('after', 'final_answer'),
                           self.message_done('after', 'answer', 'final_answer'), self.turn_done()])
        session = await self.start(observer=observer)
        first, receipt = await self.send('hold')
        self.assertEqual(receipt, 'received')
        await until(lambda: self.stream_row() is not None)
        second, late = await self.send('defer')
        self.assertEqual(late, 'uncertain')
        self.assertTrue(session.stream.pending_requests)
        third, rejected = await self.send('reject')
        self.assertEqual(rejected, 'unsupported')
        await until(lambda: self.turns)
        self.assertEqual(self.replies(), ['answer'])
        self.assertEqual(self.stream_row()['decision'], 'sealed')
        self.assertEqual(session.stream.pending_requests, set())
        self.assertEqual(heard, [('after', [first['id'], second['id']], second['telegram_message'])])

    async def test_stream_observer_cancellation_leaves_the_reader_and_the_reply_alone(self):
        pending = asyncio.get_running_loop().create_future()
        pending.cancel()

        def observer(ref, event):
            pending.result()
        session, _ = await self.streamed_turn(observer, [
            self.message_started('m1', 'final_answer'), self.message_delta('m1', 'partial'),
            self.message_done('m1', 'answer', 'final_answer'), self.turn_done()])
        self.assertFalse(session.tasks[0].done())
        self.assertEqual(self.replies(), ['answer'])
        self.assertEqual(self.stream_row()['decision'], 'sealed')

    async def test_stream_reasoning_and_tools_show_activity_never_their_text(self):
        observer = self.recorder()
        await self.streamed_turn(observer, [
            self.tool_started('reasoning', summary=['secret reasoning']),
            self.tool_started('mcpToolCall', server='torii', tool='lookup', arguments={'token': 'secret-token'}),
            self.tool_started('reasoning', text='secret thought'),
            self.tool_started('commandExecution', command='cat secret-file', aggregatedOutput='secret output'),
            self.turn_done()])
        self.assertEqual(self.heard(), [Progress(Activity.THINKING), Progress(Activity.TOOL),
                                        Progress(Activity.THINKING), Progress(Activity.TOOL)])
        self.assertNotIn('secret', repr(self.calls))

    async def test_stream_replay_after_reattach_reaches_no_observer_and_registers_nothing(self):
        first = self.recorder()
        session = await self.start(observer=first)
        self.script(after=[self.message_started('m1', 'final_answer'), self.message_delta('m1', 'part')])
        row, _ = await self.send('go script')
        await until(lambda: Answer('m1', 'part') in self.heard())
        before = self.stream_row()
        await session.detach()
        second = self.recorder()
        session = await self.start(observer=second)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.stream_row(), before)
        await self.send('finish')
        await until(lambda: len(self.turns) == 1 and session.idle())
        self.assertEqual(self.calls, [])
        self.assertEqual(self.turns, ['done'])
        saved = self.stream_row()
        self.assertIn(row['id'], json.loads(saved['members']))
        self.assertEqual(saved['decision'], 'sealed')

    async def test_stream_a_live_message_into_a_turn_from_before_a_reattach_opens_no_stream(self):
        session = await self.start(observer=self.recorder())
        self.script(after=[self.message_started('m1', 'final_answer'), self.message_delta('m1', 'part')])
        await self.send('go script')
        await until(lambda: Answer('m1', 'part') in self.heard())
        before = self.stream_row()
        await session.detach()
        session = await self.start(observer=self.recorder())
        self.script(after=[self.message_started('m2', 'final_answer'), self.message_delta('m2', 'more')])
        joined, _ = await self.send('again script')
        await until(lambda: joined['id'] in session._turn_messages.get('turn-1', ()))
        self.assertEqual(self.calls, [])
        self.assertEqual(self.stream_row(), before)
        await self.send('finish')
        await until(lambda: len(self.turns) == 1 and session.idle())
        self.assertEqual(self.calls, [])

    async def test_stream_a_response_read_after_a_reattach_opens_no_stream(self):
        session = await self.start(observer=self.recorder())
        reader = session.tasks[0]
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)
        self.script(after=[self.message_started('m1', 'final_answer'), self.message_delta('m1', 'before restart')])
        await self.send('go script')
        await session.detach()
        session = await self.start(observer=self.recorder())
        await until(lambda: 'turn-1' in session._turn_messages)
        await asyncio.sleep(0.2)
        self.assertEqual(self.calls, [])
        self.assertIsNone(self.stream_row())

    async def test_stream_observer_failure_turns_preview_off_and_leaves_the_turn_alone(self):
        calls = []

        def failing(ref, event):
            calls.append(event)
            raise RuntimeError('observer down')

        session, _ = await self.streamed_turn(failing, [
            self.message_started('m1', 'final_answer'), self.message_delta('m1', 'a'), self.message_delta('m1', 'ab'),
            self.message_done('m1', 'final text', 'final_answer'), self.turn_done()])
        self.assertEqual(calls, [Answer('m1', 'a')])
        self.assertEqual(self.turns, ['final text'])
        self.assertEqual(self.replies(), ['final text'])
        self.assertIsNone(session._failure)
        self.assertEqual(self.stream_row()['decision'], 'sealed')

    async def test_stream_does_not_change_the_final_reply(self):
        script = [self.message_started('m1', 'final_answer'), self.message_delta('m1', 'Hel'),
                  self.message_done('m1', 'Hello there', 'final_answer'), self.turn_done()]
        observer = self.recorder()
        await self.streamed_turn(observer, script)
        self.assertTrue(self.heard())
        watched = self.replies()
        await self.session.stop()
        self.turns.clear()
        self.session = None
        await self.streamed_turn(None, script)
        self.assertEqual(self.replies(), watched * 2)
        self.assertEqual(watched, ['Hello there'])

    async def test_stream_seals_with_the_turn_and_later_events_reach_no_observer(self):
        observer = self.recorder()
        session, row = await self.streamed_turn(observer, [
            self.message_started('m1', 'final_answer'), self.message_delta('m1', 'done'), self.turn_done()])
        saved = self.stream_row()
        self.assertEqual(saved['decision'], 'sealed')
        self.assertEqual(json.loads(saved['members']), [row['id']])
        heard = list(self.calls)
        for raw in (self.message_delta('m1', 'done and more', turn='turn-1', thread=session.session_id),
                    self.tool_started('commandExecution', turn='turn-1')):
            session.stream.codex(json.loads(json.dumps(raw).replace('THREAD', session.session_id)))
        self.assertEqual(self.calls, heard)
        self.assertEqual(self.stream_row(), saved)

    def requested(self, method='turn/interrupt'):
        return [item['params'] for item in read_jsonl(self.root / 'requests') if item.get('method') == method]

    def journaled(self, session, method='turn/interrupt'):
        return [json.loads(line)['params'] for line in session.process.written_lines()
                if json.loads(line).get('method') == method]

    def receipts(self):
        return [dict(row) for row in self.store.db.execute(
            "SELECT text,sender,reply_to FROM outbox WHERE kind='stream-stop' ORDER BY id")]

    def links(self, row):
        return [tuple(item) for item in self.store.db.execute(
            'SELECT host,turn FROM parent_reply_owners WHERE message=?', (row['id'],))]

    def problem_count(self, code):
        return self.store.db.execute('SELECT COUNT(*) FROM problems WHERE code=?', (code,)).fetchone()[0]

    async def stopping_turn(self, text='go wait', after=(), ready=None):
        session = await self.start(observer=self.recorder())
        self.script(after=after)
        row, receipt = await self.send(text)
        self.assertEqual(receipt, 'received')
        await until(lambda: self.stream_row() is not None and (ready is None or ready(row)))
        stop = stream_stops.request(self.store, self.stream_row()['turn_id'], 'owner')
        self.assertIsNotNone(stop)
        self.assertEqual(self.stream_row()['decision'], 'stopping')
        return session, row, stop

    async def until_settled(self, turn='turn-1'):
        await until(lambda: self.stream_row(turn)['decision'] != 'stopping', 'the stop to settle')

    def assert_stopped(self, row, host, text=stream_stops.RECEIPT, turn='turn-1'):
        saved = self.stream_row(turn)
        self.assertEqual((saved['decision'], saved['dispatch'], saved['owners']),
                         ('stopped', 'terminal', json.dumps([row['id']])))
        self.assertEqual(self.store.db.execute('SELECT checked FROM parent_reply_turns WHERE host=? AND turn=?',
                                               (host, turn)).fetchone()[0], 1)
        self.assertEqual(self.links(row), [(host, turn)])
        self.assertEqual(self.receipts(), [{'text': text, 'sender': None, 'reply_to': None}])
        self.assertEqual(self.replies(), [])
        self.assertEqual(self.problem_count('parent-turn-failed'), 0)
        self.assertEqual(self.message(row['id'])['receipt'], 'replayed')
        self.assertNotIn(row['id'], [item['id'] for item in self.store.messages_pending()])
        self.assertEqual([item for item in self.store.messages_pending() if item['kind'] == 'callback'], [])
        for suffix in ('_turn', '_lost', '_reply_retry'):
            self.assertNotIn(row['id'], self.store.get('coordinator' + suffix) or [], suffix)
        self.assertFalse(parent_state.owner_replied(self.store, 'home', self.message(row['id'])))
        self.assertIsNone(self.message(row['id'])['reaction_desired'])

    async def assert_next_message_answered(self, session):
        await until(session.idle)
        later, receipt = await self.send('next')
        self.assertEqual(receipt, 'received')
        await until(lambda: self.replies(), 'the next answer')
        self.assertEqual(self.replies(), ['done'])
        self.assertEqual(self.store.db.execute("SELECT reply_to FROM outbox WHERE kind='parent-reply'").fetchone()[0],
                         later['telegram_message'])
        self.assertTrue(parent_state.owner_replied(self.store, 'home', self.message(later['id'])))

    async def stop_running_turn(self, after, ready):
        session, row, stop = await self.stopping_turn('go script', after, ready)
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until_settled()
        interrupt = {'threadId': session.session_id, 'turnId': 'turn-1'}
        self.assertEqual(self.requested(), [interrupt])
        self.assertEqual(self.journaled(session), [interrupt])
        self.assertTrue(session.interrupt_written(stop))
        self.assert_stopped(row, session.host_id)
        self.assertFalse(session.closed or session.rejected)
        await self.assert_next_message_answered(session)
        self.assertEqual(len(self.receipts()), 1)
        self.assertEqual(len(self.requested()), 1)
        self.assertEqual(len(self.requested('turn/start')), 2)

    async def test_stop_of_a_writing_turn_interrupts_it_once_and_settles_without_an_answer(self):
        await self.stop_running_turn([
            self.message_started('c1', 'commentary'), self.message_done('c1', 'not an answer', 'commentary'),
            self.message_started('m1', 'final_answer'), self.message_delta('m1', 'partial answer')],
            lambda row: Answer('m1', 'partial answer') in self.heard())
        self.assertNotIn('not an answer', self.replies())

    async def test_stop_of_a_tool_turn_interrupts_it_once_and_settles_without_an_answer(self):
        await self.stop_running_turn([
            self.tool_started('mcpToolCall', server='torii', tool='lookup'),
            self.tool_started('commandExecution', command='sleep 60')],
            lambda row: self.message(row['id'])['turn_tools'] and Progress(Activity.TOOL) in self.heard())

    async def test_stop_after_the_turn_completed_writes_no_interrupt_and_keeps_the_answer(self):
        session, row, stop = await self.stopping_turn('go release-turn')
        (self.root / 'release-turn').touch()
        await until(lambda: self.replies(), 'the answer')
        self.assertFalse(await stream_stops.dispatch(session))
        self.assert_answered_despite_stop(session, row)
        self.assertEqual(self.requested(), [])
        self.assertEqual(self.journaled(session), [])

    async def test_stop_whose_interrupt_crosses_the_completion_is_rejected_and_keeps_the_answer(self):
        session, row, stop = await self.stopping_turn('go release-turn')
        dispatch = asyncio.create_task(stream_stops.dispatch(session))
        await until(lambda: session.interrupt_written(stop), 'the interrupt write')
        (self.root / 'release-turn').touch()
        self.assertFalse(await settle(dispatch))
        await until(lambda: self.replies(), 'the answer')
        self.assert_answered_despite_stop(session, row)
        self.assertEqual(self.requested(), [{'threadId': session.session_id, 'turnId': 'turn-1'}])
        self.assertEqual(self.problem_count('stop-write-failed'), 0)

    def assert_answered_despite_stop(self, session, row):
        saved = self.stream_row()
        self.assertEqual((saved['decision'], saved['dispatch']), ('sealed', 'terminal'))
        self.assertEqual(self.replies(), ['done'])
        self.assertEqual(self.store.db.execute("SELECT reply_to FROM outbox WHERE kind='parent-reply'").fetchone()[0],
                         row['telegram_message'])
        self.assertEqual(self.receipts(), [])
        self.assertEqual(self.links(row), [(session.host_id, 'turn-1')])
        self.assertTrue(parent_state.owner_replied(self.store, 'home', self.message(row['id'])))

    async def stop_one_of_two_turns(self, target):
        session = await self.start(observer=self.recorder())
        first, _ = await self.send('go wait')
        await until(lambda: self.stream_row() is not None)
        second, receipt = await self.send('side parallel')
        self.assertEqual(receipt, 'received')
        await until(lambda: self.stream_row('turn-2') is not None)
        rows = {'turn-1': first, 'turn-2': second}
        survivor = 'turn-2' if target == 'turn-1' else 'turn-1'
        self.assertIsNotNone(stream_stops.request(self.store, self.stream_row(target)['turn_id'], 'owner'))
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until_settled(target)
        self.assertEqual(self.requested(), [{'threadId': session.session_id, 'turnId': target}])
        self.assert_stopped(rows[target], session.host_id, turn=target)
        self.assertEqual(self.stream_row(survivor)['decision'], 'active')
        self.assertEqual(self.links(rows[survivor]), [])
        self.assertTrue(session.busy)
        finish, receipt = await self.send('finish')
        self.assertEqual(receipt, 'received')
        await until(lambda: self.replies(), 'the other turn to answer')
        self.assertEqual(self.replies(), ['done'])
        self.assertEqual(self.store.db.execute("SELECT reply_to FROM outbox WHERE kind='parent-reply'").fetchone()[0],
                         finish['telegram_message'])
        self.assertEqual(self.links(rows[survivor]), [(session.host_id, survivor)])
        self.assertEqual(self.stream_row(survivor)['decision'], 'sealed')
        self.assertEqual(len(self.receipts()), 1)
        self.assertFalse(await stream_stops.dispatch(session))
        self.assertEqual(len(self.requested()), 1)

    async def test_stop_of_the_first_turn_leaves_a_second_turn_of_the_thread_running(self):
        await self.stop_one_of_two_turns('turn-1')

    async def test_stop_of_the_second_turn_leaves_the_first_turn_of_the_thread_running(self):
        await self.stop_one_of_two_turns('turn-2')

    async def test_interrupted_turn_nobody_stopped_still_fails_with_the_provider_notice(self):
        session = await self.start(observer=self.recorder())
        self.script(after=[{'method': 'turn/completed', 'params': {'threadId': 'THREAD', 'turn': {
            'id': 'TURN', 'status': 'interrupted'}}}])
        row, _ = await self.send('go script')
        await until(lambda: self.replies(), 'the failure notice')
        self.assertEqual(self.replies(), [notice('codex', 'provider_error')])
        self.assertEqual(self.problem_count('parent-turn-failed'), 1)
        self.assertEqual(self.stream_row()['decision'], 'sealed')
        self.assertEqual(self.receipts(), [])
        self.assertTrue(parent_state.owner_replied(self.store, 'home', self.message(row['id'])))
        self.assertFalse(session.closed or session.rejected)

    async def test_concurrent_dispatches_of_one_stop_write_one_interrupt(self):
        session, row, stop = await self.stopping_turn()
        results = await asyncio.gather(*(stream_stops.dispatch(session) for _ in range(3)))
        self.assertEqual(sorted(results), [False, False, True])
        await self.until_settled()
        self.assertEqual(len(self.requested()), 1)
        self.assertEqual(len(self.journaled(session)), 1)
        self.assert_stopped(row, session.host_id)
        self.assertFalse(await stream_stops.dispatch(session))
        self.assertEqual(len(self.requested()), 1)

    async def test_quota_failure_of_a_stopping_turn_settles_stopped_and_still_moves_the_account(self):
        self.store.put('codex_auto_switch', True)
        self.add_account('other')
        (self.root / 'interrupt-quota').touch()
        session, row, stop = await self.stopping_turn('go quota-hold')
        await until(lambda: bool(self.store.get('codex_account_blocks')), 'the account limit')
        self.assertTrue(await stream_stops.dispatch(session))
        await settle(session.wait_closed())
        self.assertTrue(session.rejected)
        self.assertIn('gpt', self.store.get('codex_account_blocks'))
        self.assert_stopped(row, session.host_id)
        session = await self.start()
        self.assertEqual(session.account_alias, 'other')
        self.assertEqual(len(self.requested('turn/start')), 1)
        self.assert_stopped(row, stop.host)
        await self.assert_next_message_answered(session)
        self.assertEqual(len(self.receipts()), 1)

    async def test_a_message_that_joins_the_turn_as_the_stop_arrives_settles_with_it(self):
        session = await self.start(observer=self.recorder())
        first, _ = await self.send('go wait')
        await until(lambda: self.stream_row() is not None)
        original, stops = session._response_received, []

        def stop_before_the_join(event, replay=False):
            if 'id' in event and 'turn' in event.get('result', {}) and not stops:
                stops.append(stream_stops.request(self.store, self.stream_row()['turn_id'], 'owner'))
            return original(event, replay)

        with patch.object(session, '_response_received', stop_before_the_join):
            second, receipt = await self.send('join wait')
        self.assertEqual(receipt, 'received')
        self.assertIsNotNone(stops[0])
        self.assertEqual(session._turn_messages['turn-1'], {first['id'], second['id']})
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until_settled()
        self.assertEqual(json.loads(self.stream_row()['owners']), [first['id'], second['id']])
        self.assertEqual((self.links(first), self.links(second)), ([(session.host_id, 'turn-1')],) * 2)
        self.assertEqual(len(self.receipts()), 1)

    async def test_a_message_joining_a_stopping_turn_across_detach_settles_without_reopening_previews(self):
        session = await self.start(observer=self.recorder())
        first, _ = await self.send('go wait')
        await until(lambda: self.stream_row() is not None)
        reader = session.tasks[0]
        reader.cancel()
        await asyncio.gather(reader, return_exceptions=True)
        second_task = asyncio.create_task(self.send('join wait'))
        await until(lambda: len(self.journaled(session, 'turn/start')) == 2)
        stop = stream_stops.request(self.store, self.stream_row()['turn_id'], 'owner')
        self.assertIsNotNone(stop)
        second, _ = await second_task
        await session.detach()
        session = await self.start(observer=self.recorder())
        self.assertEqual(session.host_id, stop.host)
        await until(lambda: second['id'] in session._turn_messages.get(stop.turn, set()))
        self.assertEqual(session._turn_messages[stop.turn], {first['id'], second['id']})
        self.assertEqual(json.loads(self.stream_row()['members']), [first['id'], second['id']])
        self.assertEqual(self.calls, [])
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until_settled()
        self.assertEqual(json.loads(self.stream_row()['owners']), [first['id'], second['id']])
        self.assertEqual((self.links(first), self.links(second)), ([(stop.host, stop.turn)],) * 2)
        self.assertEqual(session._turn_rows, set())
        self.assertEqual(self.store.messages_pending(), [])
        self.assertEqual(self.calls, [])
        self.assertEqual(len(self.receipts()), 1)

    async def test_a_model_refusal_of_a_stopping_turn_settles_stopped_without_a_move(self):
        self.store.put('codex_auto_switch', True)
        self.add_account('other')
        session, row, stop = await self.stopping_turn()
        raw = {'method': 'turn/completed', 'params': {'threadId': session.session_id, 'turn': {
            'id': stop.turn, 'status': 'failed', 'error': {'codexErrorInfo': 'modelNotFound'}}}}
        event = session.protocol.handle(raw)
        self.assertEqual(event['error']['code'], 'model_unavailable')
        session._apply_event(event)
        self.assert_stopped(row, session.host_id)
        self.assertFalse(session.rejected)

    async def test_a_shutdown_announces_a_pending_stop_only_after_the_host_exits(self):
        session, row, stop = await self.stopping_turn()
        stop_process, seen = session.process.stop, []

        async def observed():
            seen.append((session.process.returncode, self.stream_row()['decision'], len(self.receipts())))
            await stop_process()

        with patch.object(session.process, 'stop', observed):
            await session.stop()
        self.assertEqual(seen, [(None, 'stopping', 0)])
        self.assertEqual(self.stream_row()['decision'], 'stopped')
        self.assertEqual(len(self.receipts()), 1)

    async def test_host_exit_while_stopping_settles_with_the_ended_receipt_and_no_replay(self):
        (self.root / 'interrupt-exit').touch()
        session, row, stop = await self.stopping_turn()
        dispatch = asyncio.create_task(stream_stops.dispatch(session))
        await settle(session.wait_closed())
        await asyncio.gather(dispatch, return_exceptions=True)
        self.assertEqual(self.requested(), [{'threadId': session.session_id, 'turnId': 'turn-1'}])
        self.assert_stopped(row, session.host_id, stream_stops.ENDED)
        self.assertEqual(self.problem_count('stopped-session-ended'), 1)
        (self.root / 'interrupt-exit').unlink()
        from coordinator import parent
        session = self.session = await parent.start(self.store, self.runner, self.root, 'ignored', 'policy',
                                                    on_turn=self.turns.append, receipt_timeout=1)
        self.assertEqual(len(self.requested('turn/start')), 1)
        self.assert_stopped(row, stop.host, stream_stops.ENDED)
        await self.assert_next_message_answered(session)

    async def test_reattach_after_a_journaled_interrupt_waits_for_its_terminal_event_without_a_second_write(self):
        (self.root / 'interrupt-hold').touch()
        session, row, stop = await self.stopping_turn()
        dispatch = asyncio.create_task(stream_stops.dispatch(session))
        await until(lambda: session.interrupt_written(stop), 'the interrupt write')
        dispatch.cancel()
        await asyncio.gather(dispatch, return_exceptions=True)
        await session.detach()
        session = await self.start(observer=self.recorder())
        self.assertEqual(session.host_id, stop.host)
        self.assertFalse(await stream_stops.dispatch(session))
        self.assertEqual((self.stream_row()['decision'], self.stream_row()['dispatch']), ('stopping', 'claimed'))
        (self.root / 'interrupt-hold').unlink()
        await self.until_settled()
        self.assertEqual(len(self.requested()), 1)
        self.assertEqual(len(self.journaled(session)), 1)
        self.assert_stopped(row, session.host_id)
        await self.assert_next_message_answered(session)

    async def test_reattach_after_a_claim_without_a_journaled_interrupt_writes_it_once(self):
        session, row, stop = await self.stopping_turn()
        self.assertTrue(stream_stops.claim(self.store, stop))
        await session.detach()
        session = await self.start(observer=self.recorder())
        self.assertEqual(session.host_id, stop.host)
        self.assertEqual(self.journaled(session), [])
        self.assertTrue(await stream_stops.dispatch(session))
        await self.until_settled()
        self.assertEqual(self.requested(), [{'threadId': session.session_id, 'turnId': 'turn-1'}])
        self.assertEqual(len(self.journaled(session)), 1)
        self.assert_stopped(row, session.host_id)
        self.assertFalse(await stream_stops.dispatch(session))
        self.assertEqual(len(self.requested()), 1)

    def test_rollout_scanner_requires_a_user_record_and_toml_maps_use_equals(self):
        path = self.root / 'rollout.jsonl'
        path.write_text('\n'.join(json.dumps(entry) for entry in [
            {'type': 'response_item', 'payload': {'role': 'assistant', 'content': [{'text': 'message=1 kind=owner'}]}},
            {'type': 'response_item', 'payload': {'role': 'user', 'content': [{'text': '[message=2 kind=owner]'}]}},
            {'type': 'event_msg', 'payload': {'type': 'user_message', 'message': '[message=3 kind=owner]'}},
        ]))
        self.assertEqual(codex_transcript_receipts(path, [1, 2, 3, 4]), {2, 3})
        self.assertEqual(toml({'PYTHONPATH': '/tmp'}), '{"PYTHONPATH" = "/tmp"}')

    def stopped_rows(self, *kinds):
        rows = [self.store.message_save('home', kind, kind)['id'] for kind in kinds]
        self.store.messages_delivered(rows, 'written')
        return rows

    def settle_rollout(self, rows, *items):
        session = CodexCoordinatorSession(self.store, self.runner, None, 30, 'coordinator')
        path = self.root / 'rollout.jsonl'
        session.transcript_path = str(path)
        with path.open('w') as stream:
            for item in items:
                if isinstance(item, int):
                    row = self.message(item)
                    item = {'role': 'user', 'content': [{'text': message_tag(self.store.topic(row['topic']), row)}]}
                stream.write(json.dumps({'type': 'response_item', 'payload': item}) + '\n')
        with patch.object(session, '_find_transcript'):
            session._settle(rows)
        return left_open(self.store, session.key)

    def send_call(self, call, **arguments):
        return {'type': 'function_call', 'namespace': 'mcp__torii', 'name': 'telegram_send',
                'call_id': call, 'arguments': json.dumps(dict(arguments, text='answer'))}

    def send_result(self, call, text='Telegram message queued.'):
        return {'type': 'function_call_output', 'call_id': call, 'output': [{'type': 'input_text', 'text': text}]}

    def test_refused_and_unconfirmed_sends_leave_their_rows_pending(self):
        rows = self.stopped_rows('owner', 'owner', 'owner')
        first, second, third = rows
        self.assertEqual(self.settle_rollout(rows, *rows, self.send_call('a', reply_to=first),
                         self.send_call('b', reply_to=second), self.send_call('c', reply_to=third),
                         self.send_result('b'), self.send_result('a', 'This chat is closing or closed.')), {first, third})

    def test_only_confirmed_torii_sends_count_as_replies(self):
        rows = self.stopped_rows('owner')
        other = dict(self.send_call('b'), namespace='mcp__other')
        malformed = dict(self.send_call('c'), arguments='{')
        self.assertEqual(self.settle_rollout(rows, *rows, self.send_call('a'),
                                             self.send_result('a', 'Telegram upload was retired before delivery.'),
                                             other, self.send_result('b'), malformed, self.send_result('c')), set(rows))

    def test_sent_attachment_answers_only_the_quoted_owner(self):
        rows = self.stopped_rows('owner', 'owner')
        first, second = rows
        self.assertEqual(self.settle_rollout(rows, *rows, self.send_call('a', topic='home', reply_to=first),
                                             self.send_result('a', 'Telegram attachment sent.')), {second})

    def test_quoted_send_keeps_the_other_owner_and_the_worker_result(self):
        rows = self.stopped_rows('owner', 'owner', 'worker_result', 'event')
        first, second, worker, event = rows
        self.assertEqual(self.settle_rollout(rows, *rows, self.send_call('a', topic='home', reply_to=first),
                                             self.send_result('a')), {second, worker})

    def test_send_to_another_topic_does_not_answer_this_chat(self):
        rows = self.stopped_rows('owner')
        self.assertEqual(self.settle_rollout(rows, *rows, self.send_call('a', topic='other'), self.send_result('a'),
                         self.send_call('b', topic='other', reply_to=rows[0]), self.send_result('b')), set(rows))

    def test_unquoted_send_uses_default_topic_and_only_rows_shown_before_the_call(self):
        rows = self.stopped_rows('owner', 'forwarded', 'worker_result', 'event')
        first, second, worker, event = rows
        self.assertEqual(self.settle_rollout(rows, first, second, self.send_call('a'), worker, event,
                                             self.send_result('a'), first), {first, worker, event})

    def test_reply_to_one_lost_turn_member_keeps_only_the_unanswered_member(self):
        first, second = self.stopped_rows('owner', 'owner')
        parent_state.settle(self.store, 'coordinator', [first, second], set)
        callback, = self.store.messages_pending()
        self.store.message_delivered(callback['id'], 'written')
        self.assertEqual(self.settle_rollout([callback['id']], callback['id'], self.send_call('a', reply_to=first),
                                             self.send_result('a')), {second})

    async def test_service_pauses_on_the_active_account_and_resumes_after_an_owner_pick(self):
        from coordinator.controls import op_account_use
        from coordinator.service import Service
        from tests.test_service import FakeTelegram
        self.store.put('owner', 1)
        self.store.put('group', 1)
        self.store.put('mode', 'group')
        self.store.put('codex_auto_switch', False)
        service = Service(self.store, FakeTelegram(), self.runner, self.root)
        self.session = await service.start_session('home')
        self.assertEqual(self.session.provider, 'codex')
        await self.send('quota')
        await settle(self.session.wait_closed())
        waiting = self.store.message_save('home', 'owner', 'again')
        self.assertIsNone(await service.start_session('home'))
        self.assertIsNone(await service.start_session('home'))
        notices = list(self.store.db.execute("SELECT text FROM outbox WHERE text LIKE 'The main chat is paused:%'"))
        self.assertEqual(len(notices), 1)
        self.assertIn('does not switch ChatGPT accounts on its own', notices[0]['text'])
        other = self.root / 'other'
        other.mkdir()
        self.store.put('codex_accounts', {**self.store.get('codex_accounts'), 'other': {
            'enabled': True, 'config_dir': str(other)}})
        self.store.put('codex_account_status', {**self.store.get('codex_account_status'), 'other': {
            'identity': {'logged_in': True, 'email': 'other@example.test'}}})
        with self.store.db:
            op_account_use(self.store, None, 'other')
        self.assertIsNone(self.store.get('coordinator_account_retry_at'))
        self.assertIsNone(self.store.get('coordinator_account_notice'))
        self.assertTrue(await service.feed_once())
        self.session = service.session
        await asyncio.gather(*service.feed_tasks.values())
        await until(self.session.idle)
        self.assertEqual(self.session.account_alias, 'other')
        self.assertEqual(self.message(waiting['id'])['delivered'], 'received')
