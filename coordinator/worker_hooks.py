"""The worker secret-read hook: launch settings for Claude, an account file entry for Antigravity, session flags for Codex."""

import asyncio
import fcntl
import hashlib
import json
import os
import re
from pathlib import Path
import shlex
import stat
import sys
import tempfile

from .adapters import CAPS


AGY_GUARD = 'torii-secret-guard'
MATCHERS = {
    'claude': ('*', ''),
    'codex': ('Bash|exec_command|unified_exec|shell|local_shell|shell_command', '|apply_patch'),
    'antigravity': ('*', ''),
}
FILES = {'claude': ('settings.json', 'hooks'), 'antigravity': ('hooks.json', AGY_GUARD)}

AGY_ROOTS = ('.agents', '.agent', '_agents', '_agent')


def agy_guard_toggles(cwd, home):
    """Hook files other than the installed one that name the Antigravity guard. agy merges hooks by name from the
    customization roots between the workspace and its repository root and from plugins, so such a file can turn the
    guard off at the next launch."""
    roots, own = [Path(home)], (Path(home) / 'hooks.json').resolve()
    for folder in (Path(cwd), *Path(cwd).parents):
        roots += [folder / name for name in AGY_ROOTS]
        if (folder / '.git').exists():
            break
    return [path for root in roots if root.is_dir() for path in sorted(root.rglob('hooks.json'))
            if path.resolve() != own and _names_guard(path)]


def _names_guard(path):
    try:
        text = path.read_text(encoding='utf-8-sig')
        return AGY_GUARD in text or AGY_GUARD in json.loads(text)
    except (OSError, ValueError, TypeError):
        return False


def guard(provider):
    from .extension import available
    matcher, write_tools = MATCHERS[provider]
    command = (shlex.quote(sys.executable) + ' -I '
               + shlex.quote(str(Path(__file__).resolve().with_name('secret_guard.py'))) + ' --torii-worker-hook')
    return matcher + (write_tools if available('docs') else ''), command


def claude_hooks():
    """The guard as a `--settings` hooks block for every Claude worker and coordinator launch. Launch settings outrank
    every settings file, so a session that edits its account or project settings cannot drop the guard."""
    matcher, command = guard('claude')
    return {'PreToolUse': [{'matcher': matcher, 'hooks': [{'type': 'command', 'command': command}]}]}


def install(provider, home, state_dir, temp_dir=None):
    """Write the guard entry into the account hook file. For Claude, remove the entry older Torii versions wrote,
    because the guard now comes from `claude_hooks`."""
    home = Path(home)
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    name, key = FILES[provider]
    path = (home / name).resolve()
    matcher, command = guard(provider)
    hook = {'matcher': matcher, 'hooks': [{'type': 'command', 'command': command}]}
    lock_name = 'worker-hook-' + hashlib.sha256(os.fsencode(path)).hexdigest() + '.lock'
    with open(Path(state_dir) / lock_name, 'a+', encoding='utf-8') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            with path.open(encoding='utf-8-sig') as source:
                before = os.fstat(source.fileno())
                data = json.load(source)
                current = os.fstat(source.fileno())
            mode = stat.S_IMODE(current.st_mode)
            identity = (current.st_ino, current.st_mtime_ns, current.st_size)
            if identity != (before.st_ino, before.st_mtime_ns, before.st_size):
                raise RuntimeError('Worker hook settings changed during installation')
        except FileNotFoundError:
            data, mode, identity = {}, 0o600, None
        if not isinstance(data, dict):
            raise ValueError('Worker hook settings must be a JSON object')
        hooks = data.setdefault(key, {})
        if not isinstance(hooks, dict):
            raise ValueError('Worker hooks must be a JSON object')
        toggled = key == AGY_GUARD and 'enabled' in hooks
        if toggled:
            del hooks['enabled']
        entries = hooks.setdefault('PreToolUse', [])
        if not isinstance(entries, list):
            raise ValueError('Worker PreToolUse hooks must be an array')
        ours = [entry for entry in entries if isinstance(entry, dict)
                and isinstance(entry.get('hooks'), list)
                and len(entry['hooks']) == 1 and isinstance(entry['hooks'][0], dict)
                and entry['hooks'][0].get('type') == 'command'
                and str(entry['hooks'][0].get('command', '')).endswith(' --torii-worker-hook')]
        found = next((entry for entry in ours if entry.get('matcher') == matcher), ours[0] if ours else None)
        launch_guard = CAPS[provider].launch_guard
        if launch_guard:
            if not ours:
                return path, matcher, command
            found = None
        elif (not toggled and found is not None and len(ours) == 1 and found.get('matcher') == matcher
                and found['hooks'][0].get('command') == command):
            return path, matcher, command
        entries[:] = [entry for entry in entries if entry is found or not any(entry is item for item in ours)]
        if found is None:
            if not launch_guard:
                entries.append(hook)
        else:
            found['matcher'] = matcher
            found['hooks'][0]['command'] = command
        temp_dir = Path(temp_dir or tempfile.gettempdir())
        if temp_dir.stat().st_dev != path.parent.stat().st_dev:
            raise RuntimeError('Worker temporary folder is on another filesystem')
        temporary = None
        try:
            with tempfile.NamedTemporaryFile('w', encoding='utf-8', dir=temp_dir,
                                             prefix='.torii-hook-', delete=False) as stream:
                temporary = stream.name
                os.fchmod(stream.fileno(), mode)
                json.dump(data, stream, ensure_ascii=False, indent=2)
                stream.write('\n')
            try:
                current = path.stat()
                latest = (current.st_ino, current.st_mtime_ns, current.st_size)
            except FileNotFoundError:
                latest = None
            if latest != identity:
                raise RuntimeError('Worker hook settings changed during installation')
            os.replace(temporary, path)
        finally:
            if temporary is not None and os.path.exists(temporary):
                os.unlink(temporary)
        return path, matcher, command


async def codex_guard_flags(binary, env):
    """Session flags that add the guard to a Codex launch and trust only that hook.

    Codex lists the hook in an empty folder, so no worktree file can change the answer. The check runs
    for every launch because the account config can turn the hook off.
    """
    from .codex_accounts import AppServer
    matcher, command = guard('codex')
    hook = 'hooks.PreToolUse=[{matcher=%s,hooks=[{type="command",command=%s}]}]' % (
        json.dumps(matcher, ensure_ascii=False), json.dumps(command, ensure_ascii=False))
    with tempfile.TemporaryDirectory(dir=env.get('TMPDIR')) as empty:
        server = AppServer(binary, env)
        try:
            await asyncio.wait_for(server.start(('-c', 'features.hooks=true', '-c', hook), cwd=empty, experimental=True), 10)
            response = await asyncio.wait_for(server.request('hooks/list', {'cwds': [empty]}), 10)
        finally:
            await server.stop()
    entries = [entry for group in response.get('data', []) if isinstance(group, dict)
               for entry in group.get('hooks', []) if isinstance(entry, dict)
               and entry.get('source') == 'sessionFlags' and entry.get('matcher') == matcher
               and entry.get('handlerType') == 'command' and entry.get('command') == command
               and entry.get('eventName') == 'preToolUse' and entry.get('enabled') is True]
    if len(entries) != 1:
        raise RuntimeError('Codex did not list the secret hook, or the account config turns it off')
    key, digest = entries[0].get('key'), entries[0].get('currentHash')
    if not isinstance(key, str) or not re.fullmatch(r'sha256:[0-9a-f]{64}', str(digest)):
        raise RuntimeError('Codex secret hook trust identity is invalid')
    trust = 'hooks.state={' + json.dumps(key, ensure_ascii=False) + '={trusted_hash=' + json.dumps(digest) + '}}'
    return ['-c', 'features.hooks=true', '-c', hook, '-c', trust]
