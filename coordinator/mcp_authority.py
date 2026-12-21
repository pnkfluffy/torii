"""Bind Torii MCP stdio to one parent host and chat across service restarts."""

import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import sys

from . import host_os, stream_stops
from .host import _socket_path
from .scrub import Scrubber


NAME = 'TORII_MCP_AUTHORITY'
TURN = 'TORII_MCP_TURN'


def digest(host, topic, token):
    return hashlib.sha256(('%s\0%s\0%s' % (host, topic, token)).encode()).hexdigest()


def mint(host, topic):
    token = secrets.token_urlsafe(32)
    return token, digest(host, topic, token)


def private(launch, token):
    """Extend an explicit private environment. ACP parents supply only scrub rules and send a redacted request."""
    launch = dict(launch or {})
    if 'env' in launch:
        launch['env'] = {**launch['env'], NAME: token}
    launch['scrub'] = [*launch.get('scrub', []), *Scrubber({'torii-mcp-authority': token}).forms]
    return launch


def _peer_pid(channel):
    if host_os.linux():
        credentials = channel.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
        return struct.unpack('iII', credentials)[0]
    if host_os.macos():
        sol_local, local_peerpid = 0, 2
        return channel.getsockopt(sol_local, local_peerpid)
    raise OSError('Host socket identity is unavailable')


def _live_parent(directory):
    """Only the recorded parent can still own this launch's listening socket."""
    if (directory / 'exit.json').exists() or (directory / 'logs-deleted.json').exists():
        return None
    pid = int((directory / 'pid').read_text())
    if pid <= 1:
        return None
    os.kill(pid, 0)
    alias, path = _socket_path(directory)
    if not alias.samefile(directory):
        return None
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as channel:
        channel.settimeout(1)
        channel.connect(str(path))
        return pid if _peer_pid(channel) == pid else None


def _legacy_forward(directory, pid):
    """The old stdio server runs torii-cli.py and forwards one call with python -m coordinator."""
    if getattr(sys.modules['__main__'].__spec__, 'name', None) != 'coordinator.__main__':
        return False
    provider = int((directory / 'child.pid').read_text())
    server = os.getppid()
    if provider <= 1 or server <= 1:
        return False

    def process(number, *fields):
        return subprocess.check_output(['/bin/ps', '-ww', '-p', str(number), '-o', 'ppid=', *fields],
                                       text=True, stderr=subprocess.DEVNULL, timeout=2).strip()

    parent, command = process(server, '-o', 'command=').split(None, 1)
    caller, forwarded = process(os.getpid(), '-o', 'command=').split(None, 1)
    executable, _, arguments = forwarded.partition(' -m coordinator ')
    cli = Path(__file__).resolve().parents[1] / 'scripts' / 'torii-cli.py'
    return (int(caller) == server and int(parent) == provider and Path(executable).is_absolute()
            and arguments == ' '.join(sys.argv[1:]) and command == f'{executable} {cli} {arguments}'
            and int(process(provider)) == pid and os.getppid() == server)


def authorized(store, key, topic, token):
    """The name of the live parent host this token serves, or False."""
    if not topic or not (store.topic(topic) or {}).get('enabled'):
        return False
    host = store.get(key + '_host') or {}
    name = host.get('id')
    if not isinstance(name, str) or not name.startswith('coordinator-') or '/' in name:
        return False
    directory = store.directory / 'hosts' / name
    legacy = 'mcp' not in host
    if legacy:
        if token is not None:
            return False
    else:
        expected = host['mcp']
        if not (token and token.isascii() and isinstance(expected, str) and expected.isascii()
                and hmac.compare_digest(expected, digest(name, topic, token))):
            return False
    try:
        pid = _live_parent(directory)
        return name if pid is not None and (not legacy or _legacy_forward(directory, pid)) else False
    except (OSError, ValueError, OverflowError, struct.error, subprocess.SubprocessError):
        return False


def serve(store, code, topic):
    from . import mcp, problems
    from .parent_state import key_topic
    main = key_topic(store, 'coordinator')
    if topic is None:
        topic = main
    key = 'coordinator' if topic == main else 'coordinator:' + topic
    token = os.environ.get(NAME)
    worker = 'TORII_WORKER_ID' in os.environ or 'TORII_TASK_ID' in os.environ
    forwarded = os.environ.get(TURN)
    seen = {}

    def check():
        seen['host'] = not worker and authorized(store, key, topic, token)
        if not seen['host']:
            raise PermissionError('Coordinator tools require a running parent for this chat.')

    def ingress():
        """The turn a call belongs to, captured from the checked host as the call arrives. A call forwarded to the
        current code keeps the turn its first server captured."""
        if forwarded is None:
            return stream_stops.ingress(store, seen['host'])
        try:
            handle = json.loads(forwarded)
        except ValueError:
            handle = None
        return handle if isinstance(handle, dict) and handle.get('host') == seen['host'] else {
            'host': seen['host'], 'turn': None}

    def requests():
        for line in sys.stdin:
            check()
            yield line

    try:
        check()
        mcp.serve(store, code, source=requests(), topic=topic, ingress=ingress)
    except PermissionError as error:
        problems.record(store, 'mcp', 'authority-refused', str(error), topic=topic, every=600)
        print(str(error), file=sys.stderr)
        return 1
    return 0
