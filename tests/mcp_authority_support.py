"""Drive one coordinator tool call through a Torii MCP server the way a provider starts it."""

import asyncio
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from unittest.mock import patch
import uuid
import weakref

from tests.support import SETTLE, until


AUTHORITY = 'TORII_MCP_AUTHORITY'
CLI = Path(__file__).resolve().parents[1] / 'scripts' / 'torii-cli.py'
APPROVAL = 'land go pnkfluffy/example#1 main ' + '6' * 40 + ' review=2'


def host_listener(directory, lifetime):
    """Keep a real Unix peer alive for this fixture without a native provider or a worker owner record."""
    from coordinator.host import _socket_path
    directory.mkdir(parents=True)
    (directory / 'pid').write_text(str(os.getpid()))
    alias, path = _socket_path(directory)
    alias.symlink_to(directory, target_is_directory=True)
    weakref.finalize(lifetime, alias.unlink, missing_ok=True)
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    weakref.finalize(lifetime, listener.close)
    listener.bind(str(path))
    listener.listen(socket.SOMAXCONN)


def grant(store, key='coordinator'):
    """Give `key` a running parent host record and return the environment its Torii MCP server receives."""
    from coordinator import mcp_authority
    topic = '1:2' if key == 'coordinator' else key.split(':', 1)[1]
    host = 'coordinator-' + str(uuid.uuid4())
    host_listener(store.directory / 'hosts' / host, store)
    token, digest = mcp_authority.mint(host, topic)
    with store.db:
        if not store.topic(topic):
            store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,1,?,?,?,1)',
                             (topic, -1 - len(store.topics()), topic, str(store.directory)))
        if key == 'coordinator':
            store.put('coordinator_home_topic', topic)
        store.put(key + '_host', {'id': host, 'mcp': digest})
    return {AUTHORITY: token}


def plain_environment(**extra):
    """The test environment without Torii variables, plus `extra`."""
    env = {name: value for name, value in os.environ.items() if not name.startswith('TORII_')}
    env.update(extra)
    return env


def note_through_server(command, args, env, task, text=APPROVAL):
    """Start `command args` with exactly `env` and call tasks_note once. Returns (process, tool reply or None)."""
    requests = [{'jsonrpc': '2.0', 'id': 1, 'method': 'initialize',
                 'params': {'protocolVersion': '2025-06-18', 'capabilities': {},
                            'clientInfo': {'name': 'test', 'version': '1'}}},
                {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call',
                 'params': {'name': 'tasks_note', 'arguments': {'task': task, 'text': text}}}]
    done = subprocess.run([command, *args], input=''.join(json.dumps(row) + '\n' for row in requests),
                          env=env, capture_output=True, text=True, timeout=3 * SETTLE)
    replies = [json.loads(line) for line in done.stdout.splitlines() if line.startswith('{')]
    reply = next((row for row in replies if row.get('id') == 2 and 'result' in row), None)
    return done, reply


def note_through_cli(state, args, env, task, text=APPROVAL):
    return note_through_server(sys.executable, [str(CLI), '--state-dir', str(state), 'mcp', *args], env, task, text)


def recording_launches(launches):
    """A HostClient.launch replacement that records each (spec, private env) and then launches."""
    from coordinator.host import HostClient
    launch = HostClient.launch

    async def recorded(directory, spec, **options):
        launches.append((spec, (options.get('private') or {}).get('env', {})))
        return await launch(directory, spec, **options)
    return recorded


def server_launch(session, spec, private):
    argv = spec['argv']
    if spec['provider'] == 'claude':
        config = json.loads(Path(argv[argv.index('--mcp-config') + 1]).read_text())['mcpServers']['torii']
        return config['command'], config['args'], {**spec['env'], **private, **config['env']}
    if spec['provider'] == 'codex':
        overrides = dict(argv[index + 1].split('=', 1) for index in range(len(argv) - 1) if argv[index] == '-c')
        config = {key: json.loads(overrides['mcp_servers.torii.' + key].replace('" = "', '": "'))
                  for key in ('command', 'args', 'env', 'env_vars')}
        forwarded = {name: private[name] for name in config['env_vars']}
        return config['command'], config['args'], plain_environment(**config['env'], **forwarded)
    server = next(item for item in session.protocol.mcp_servers if item['name'] == 'torii')
    env = {item['name']: item['value'] for item in server['env']}
    return server['command'], server['args'], plain_environment(**env)


async def check_parent_authority(test, provider, topic):
    store = test.store
    task = store.task_create(topic, 'Land the PR')['id']
    launches = []
    with patch('coordinator.parent_state.HostClient.launch', recording_launches(launches)):
        first = await test.start(topic=topic)
    spec, private = launches[0]
    test.assertEqual(spec['provider'], provider)
    server = server_launch(first, spec, private)
    token = server[2][AUTHORITY]
    test.assertFalse(token in json.dumps(spec))
    test.assertIn('--topic=' + topic, server[1])

    async def write():
        done, reply = await asyncio.to_thread(note_through_server, *server, task)
        test.assertEqual(done.returncode, 0, done.stderr)
        test.assertFalse(reply['result']['isError'], reply)

    await write()
    await first.detach()
    if provider in ('opencode', 'antigravity'):
        test.parents.remove(first)
    if provider == 'claude':
        test.sessions.remove(first)
    attached = await test.start(topic=topic)
    test.assertEqual(attached.host_id, first.host_id)
    test.assertFalse(attached.outdated)
    await write()
    test.assertEqual(coordinator_authors(store, task), ['coordinator:' + store.topic(topic)['name']] * 2)
    await attached.stop()
    await until(lambda: store.get(first.key + '_host') is None)
    done, reply = await asyncio.to_thread(note_through_server, *server, task)
    test.assertIsNone(reply)
    test.assertNotEqual(done.returncode, 0)
    test.assertEqual(files_containing(test.root, token), [])


def coordinator_authors(store, task):
    return [row[0] for row in store.db.execute(
        "SELECT by FROM task_journal WHERE task=? AND by LIKE 'coordinator:%' ORDER BY id", (task,))]


def files_containing(root, value):
    """Every file under `root` whose bytes contain `value`.

    A child process reads the files: closing a SQLite file here would drop this process's locks on the live store.
    """
    done = subprocess.run(['grep', '-rlF', '-D', 'skip', '--binary-files=text', '-f', '-', str(root)],
                          input=value + '\n', capture_output=True, text=True, timeout=SETTLE)
    if done.returncode not in (0, 1):
        raise AssertionError(done.stderr)
    return sorted(done.stdout.splitlines())
