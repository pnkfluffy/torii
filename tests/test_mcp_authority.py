from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

from coordinator import mcp_authority, parent_state
from coordinator.providers import child_environment
from coordinator.store import Store
from tests.mcp_authority_support import (AUTHORITY, coordinator_authors, files_containing, host_listener,
                                         note_through_cli, plain_environment)


WORKER = {'TORII_WORKER_ID': '1', 'TORII_TASK_ID': '1'}


class CoordinatorAuthorityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Store(Path(self.temp.name) / 'state')
        self.addCleanup(self.store.close)
        with self.store.db:
            for topic, thread, name in (('home', 1, 'Home'), ('1:2', 2, 'Project')):
                self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,1,?,?,?,1)',
                                      (topic, thread, name, self.temp.name))
            self.store.put('coordinator_home_topic', 'home')
        self.task = self.store.task_create('1:2', 'Land the PR')['id']
        self.home_task = self.store.task_create('home', 'Home chore')['id']

    async def launch(self, key):
        """Launch a parent host for `key` and return the private environment its provider receives."""
        launched = []

        async def recorded(directory, spec, **options):
            host_listener(directory, self.store)
            launched.append(options.get('private') or {})
            return SimpleNamespace(directory=directory)

        session = SimpleNamespace(store=self.store, key=key, model='claude-opus-5-5', account_alias='one',
                                  runner=SimpleNamespace(state_dir=self.store.directory), host_id=None, process=None)
        with patch('coordinator.parent_state.HostClient.launch', recorded):
            self.assertTrue(await parent_state.launch(
                session, {'provider': 'claude', 'argv': [], 'cwd': self.temp.name, 'env': {}}, 'fingerprint',
                private={'env': {}}))
        env = launched[0]['env']
        self.assertTrue(env[AUTHORITY] in dict(launched[0]['scrub']))
        return env

    def refused(self, args, env):
        done, reply = note_through_cli(self.store.directory, args, env, self.task)
        self.assertIsNone(reply, done.stdout)
        self.assertNotEqual(done.returncode, 0, done.stderr)
        self.assertEqual(coordinator_authors(self.store, self.task), [])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM task_journal').fetchone()[0], 0)

    def test_worker_shell_cannot_start_coordinator_tools(self):
        for args, env in itertools.product((['--topic=1:2'], ['--topic=home'], []),
                                           (plain_environment(**WORKER), plain_environment())):
            with self.subTest(args=args, worker='TORII_WORKER_ID' in env):
                self.refused(args, env)

    def test_bogus_token_is_refused(self):
        for args in (['--topic=1:2'], []):
            with self.subTest(args=args):
                self.refused(args, plain_environment(**{AUTHORITY: 'not-a-real-token'}))

    async def test_token_serves_only_its_own_chat(self):
        project = await self.launch('coordinator:1:2')
        home = await self.launch('coordinator')
        for args, env in ((['--topic=home'], project), ([], project), (['--topic=1:2'], home)):
            with self.subTest(args=args):
                self.refused(args, plain_environment(**env))

    async def test_worker_identity_voids_a_valid_token(self):
        env = await self.launch('coordinator:1:2')
        for name in WORKER:
            with self.subTest(name=name):
                self.refused(['--topic=1:2'], plain_environment(**env, **{name: '1'}))

    async def test_replaced_or_stopped_host_revokes_its_token(self):
        first = await self.launch('coordinator:1:2')
        second = await self.launch('coordinator:1:2')
        self.refused(['--topic=1:2'], plain_environment(**first))
        with self.store.db:
            self.store.put('coordinator:1:2_host', None)
        self.refused(['--topic=1:2'], plain_environment(**second))

    async def test_omitted_topic_cannot_write_in_another_chat(self):
        home = await self.launch('coordinator')
        done, reply = note_through_cli(self.store.directory, [], plain_environment(**home), self.task)
        self.assertTrue(reply['result']['isError'], done.stdout)
        self.assertEqual(coordinator_authors(self.store, self.task), [])

    async def test_topicless_host_cannot_serve(self):
        with self.store.db:
            self.store.put('coordinator_home_topic', None)
        home = await self.launch('coordinator')
        self.refused([], plain_environment(**home))

    async def test_exited_host_with_stale_record_cannot_serve(self):
        env = await self.launch('coordinator:1:2')
        host = self.store.get('coordinator:1:2_host')
        (self.store.directory / 'hosts' / host['id'] / 'exit.json').write_text('{}')
        self.refused(['--topic=1:2'], plain_environment(**env))

    async def test_unverifiable_host_cannot_write_on_an_open_connection(self):
        env = await self.launch('coordinator:1:2')
        request = {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call',
                   'params': {'name': 'tasks_note', 'arguments': {'task': self.task, 'text': 'note'}}}

        def requests(error):
            yield json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'initialize'})
            with patch('os.kill', side_effect=error):
                yield json.dumps(request)

        for error in (ProcessLookupError, PermissionError):
            with self.subTest(error=error), patch.dict(os.environ, env), patch('sys.stdin', requests(error)), \
                    redirect_stdout(StringIO()) as output, redirect_stderr(StringIO()):
                status = mcp_authority.serve(self.store, None, '1:2')
                self.assertEqual(coordinator_authors(self.store, self.task), [])
                self.assertIn('result', json.loads(output.getvalue()))
                self.assertEqual(status, 1)

    async def test_unrelated_live_pid_cannot_stand_in_for_parent(self):
        env = await self.launch('coordinator:1:2')
        host = self.store.get('coordinator:1:2_host')
        directory = self.store.directory / 'hosts' / host['id']
        with subprocess.Popen([sys.executable, '-c', 'import sys; sys.stdin.read()'], stdin=subprocess.PIPE) as other:
            (directory / 'pid').write_text(str(other.pid))
            self.refused(['--topic=1:2'], plain_environment(**env))

    async def test_running_parent_token_writes_coordinator_notes(self):
        project = await self.launch('coordinator:1:2')
        home = await self.launch('coordinator')
        for args, env, task in ((['--topic=1:2'], project, self.task), (['--topic=home'], home, self.home_task),
                                ([], home, self.home_task)):
            with self.subTest(args=args):
                done, reply = note_through_cli(self.store.directory, args, plain_environment(**env), task)
                self.assertEqual(done.returncode, 0, done.stderr)
                self.assertFalse(reply['result']['isError'], reply)
        self.assertEqual(coordinator_authors(self.store, self.task), ['coordinator:Project'])
        self.assertEqual(len(coordinator_authors(self.store, self.home_task)), 2)
        for env in (project, home):
            self.assertEqual(files_containing(self.store.directory, env[AUTHORITY]), [])

    def stream(self, host, owner):
        with self.store.db:
            self.store.db.execute("INSERT INTO parent_reply_turns(host,turn,provider,topic,outbox_start,messages) "
                                  "VALUES (?,'t1','claude','1:2',0,'[]')", (host,))
            self.store.db.execute("INSERT INTO parent_streams(turn_id,host,turn,session_key,provider,topic,chat,thread,"
                                  "members,created,updated) VALUES (?,?,'t1','coordinator:1:2','claude','1:2',1,2,?,1,1)",
                                  ('a' * 32, host, json.dumps([owner])))

    def send(self, env, forwarded=None):
        request = {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call',
                   'params': {'name': 'telegram_send', 'arguments': {'topic': '1:2', 'text': 'Report'}}}
        extra = {} if forwarded is None else {mcp_authority.TURN: json.dumps(forwarded)}
        with self.store.db:
            self.store.put('owner', 1)
            self.store.put('group', 1)
            self.store.put('mode', 'group')
        with patch.dict(os.environ, dict(env, **extra)), patch('sys.stdin', iter([json.dumps(request)])), \
                redirect_stdout(StringIO()) as output, redirect_stderr(StringIO()):
            self.assertEqual(mcp_authority.serve(self.store, None, '1:2'), 0)
        return json.loads(output.getvalue())['result']

    async def test_a_send_carries_the_turn_its_host_ran_as_the_call_arrived(self):
        from coordinator import stream_stops
        env = await self.launch('coordinator:1:2')
        host = self.store.get('coordinator:1:2_host')['id']
        owner = self.store.message_save('1:2', 'owner', 'Go', telegram_message=70)['id']
        self.stream(host, owner)
        stream_stops.request(self.store, 'a' * 32, 'driver')
        refused = self.send(env)
        self.assertTrue(refused['isError'])
        self.assertIn(stream_stops.REFUSED, refused['content'][0]['text'])
        for forwarded in ({'host': host, 'turn': 'a' * 32}, {'host': 'coordinator-other', 'turn': 'b' * 32}):
            with self.subTest(forwarded=forwarded):
                self.assertTrue(self.send(env, forwarded)['isError'])
        with self.store.db:
            self.store.db.execute("UPDATE parent_streams SET decision='active'")
        self.assertFalse(self.send(env)['isError'])
        self.assertEqual(self.store.db.execute('SELECT decision FROM parent_streams').fetchone()[0], 'sealed')

    async def test_a_late_report_on_a_fresh_connection_is_refused_until_a_successor_turn_opens(self):
        from coordinator import parent_replies, stream_stops
        env = await self.launch('coordinator:1:2')
        host = self.store.get('coordinator:1:2_host')['id']
        owner = self.store.message_save('1:2', 'owner', 'Go', telegram_message=70)['id']
        self.stream(host, owner)
        stream_stops.request(self.store, 'a' * 32, 'driver')
        captured = stream_stops.ingress(self.store, host)
        self.assertTrue(parent_replies.stopped(self.store, host, 't1'))
        self.assertTrue(self.send(env, forwarded=captured)['isError'])
        self.assertEqual(stream_stops.ingress(self.store, host), {'host': host, 'turn': None})
        refused = self.send(env)
        self.assertIn(stream_stops.REFUSED, refused['content'][0]['text'])
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT kind FROM outbox ORDER BY id')], ['stream-stop'])
        session = SimpleNamespace(store=self.store, key='coordinator:1:2', host_id=host, provider='claude')
        parent_replies.started(session, 't2', set())
        self.assertFalse(self.send(env)['isError'])
        self.assertEqual([row[0] for row in self.store.db.execute('SELECT kind FROM outbox ORDER BY id')],
                         ['stream-stop', 'report'])

    def test_forwarding_to_current_code_keeps_the_captured_turn(self):
        from coordinator import mcp
        handle = {'host': 'coordinator-one', 'turn': 'a' * 32}
        done = SimpleNamespace(returncode=1, stdout='', stderr='stopped')
        with patch('coordinator.mcp.subprocess.run', return_value=done) as run:
            mcp.current_code_response(self.store, Path(self.temp.name), '{}', 1, '1:2', turn=handle)
        self.assertEqual(json.loads(run.call_args.kwargs['env'][mcp_authority.TURN]), handle)

    def test_worker_and_parent_environments_never_inherit_a_token(self):
        with patch.dict(os.environ, {AUTHORITY: 'inherited-token'}):
            self.assertNotIn(AUTHORITY, child_environment())


if __name__ == '__main__':
    unittest.main()
