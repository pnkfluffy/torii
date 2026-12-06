import json
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from coordinator.worker_hooks import AGY_GUARD, codex_guard_flags, guard, install


class WorkerHooksTests(unittest.TestCase):
    def test_install_preserves_existing_hooks_and_is_idempotent(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            path = home / 'hooks.json'
            existing = {'matcher': 'Bash', 'hooks': [{'type': 'command', 'command': 'existing-guard'}]}
            path.write_text(json.dumps({'other': 1, AGY_GUARD: {'PreToolUse': [existing], 'Stop': []}}))
            install('antigravity', home, home)
            first = path.read_bytes()
            install('antigravity', home, home)
            data = json.loads(path.read_text())
            self.assertEqual(path.read_bytes(), first)
            self.assertEqual(data['other'], 1)
            self.assertEqual(data[AGY_GUARD]['Stop'], [])
            self.assertEqual(data[AGY_GUARD]['PreToolUse'][0], existing)
            self.assertEqual(data[AGY_GUARD]['PreToolUse'][1]['matcher'], '*')
            self.assertIn('secret_guard.py', data[AGY_GUARD]['PreToolUse'][1]['hooks'][0]['command'])

    def test_update_replaces_only_the_previous_torii_command(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch('coordinator.worker_hooks.__file__', str(root / 'old' / 'worker_hooks.py')):
                install('antigravity', root, root, root)
            with patch('coordinator.worker_hooks.__file__', str(root / 'new' / 'worker_hooks.py')):
                install('antigravity', root, root, root)
            hooks = json.loads((root / 'hooks.json').read_text())[AGY_GUARD]['PreToolUse']
            self.assertEqual(len(hooks), 1)
            self.assertIn('/new/secret_guard.py', hooks[0]['hooks'][0]['command'])

    def test_matcher_change_updates_the_one_torii_entry(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            old = {'matcher': 'Bash|Read|Grep', 'hooks': [{'type': 'command', 'command': 'python3 old --torii-worker-hook'}]}
            other = {'matcher': 'Bash', 'hooks': [{'type': 'command', 'command': 'existing-guard'}]}
            (root / 'hooks.json').write_text(json.dumps({AGY_GUARD: {'PreToolUse': [old, other, dict(old)]}}))
            _, matcher, command = install('antigravity', root, root, root)
            hooks = json.loads((root / 'hooks.json').read_text())[AGY_GUARD]['PreToolUse']
            self.assertEqual(hooks, [{'matcher': matcher, 'hooks': [{'type': 'command', 'command': command}]}, other])
            self.assertEqual(matcher, '*')

    def test_external_edit_is_not_overwritten_when_detected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / 'hooks.json'
            path.write_text('{}')
            original = json.dump
            def edit_during_write(*args, **kwargs):
                original(*args, **kwargs)
                path.write_text('{"other": true}')
            with patch('coordinator.worker_hooks.json.dump', side_effect=edit_during_write):
                with self.assertRaises(RuntimeError):
                    install('antigravity', root, root, root)
            self.assertEqual(json.loads(path.read_text()), {'other': True})
            self.assertEqual(list(root.glob('.torii-hook-*')), [])

    def test_invalid_settings_are_not_replaced(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / 'hooks.json'
            path.write_text('{invalid')
            with self.assertRaises(ValueError):
                install('antigravity', root, root)
            self.assertEqual(path.read_text(), '{invalid')

    def test_claude_install_removes_only_the_older_torii_entry(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            install('claude', root, root, root)
            self.assertFalse((root / 'settings.json').exists())
            old = {'matcher': 'Bash|Read|Grep', 'hooks': [{'type': 'command', 'command': 'python3 old --torii-worker-hook'}]}
            other = {'matcher': 'Bash', 'hooks': [{'type': 'command', 'command': 'existing-guard'}]}
            account = {'model': 'x', 'hooks': {'PreToolUse': [old, other, dict(old)], 'Stop': []}}
            (root / 'settings.json').write_text(json.dumps(account))
            install('claude', root, root, root)
            account['hooks']['PreToolUse'] = [other]
            self.assertEqual(json.loads((root / 'settings.json').read_text()), account)
            before = (root / 'settings.json').stat().st_mtime_ns
            install('claude', root, root, root)
            self.assertEqual((root / 'settings.json').stat().st_mtime_ns, before)


def listing(*hooks):
    return {'data': [{'hooks': list(hooks)}]}


def session_hook(**changes):
    matcher, command = guard('codex')
    return {'key': '/<session-flags>/config.toml:pre_tool_use:0:0', 'currentHash': 'sha256:' + 'a' * 64,
            'eventName': 'preToolUse', 'handlerType': 'command', 'command': command, 'matcher': matcher,
            'source': 'sessionFlags', 'enabled': True, **changes}


class CodexGuardFlagTests(unittest.IsolatedAsyncioTestCase):
    async def test_trusts_only_the_session_flag_guard(self):
        server = AsyncMock()
        server.request.return_value = listing(session_hook(source='user', key='user-hook', currentHash='sha256:' + 'b' * 64),
                                              session_hook())
        with patch('coordinator.codex_accounts.AppServer', return_value=server):
            flags = await codex_guard_flags('codex', {})
        self.assertEqual(flags[:3], ['-c', 'features.hooks=true', '-c'])
        self.assertIn(json.dumps(guard('codex')[1]), flags[3])
        self.assertEqual(flags[4:], ['-c', 'hooks.state={"/<session-flags>/config.toml:pre_tool_use:0:0"='
                                           '{trusted_hash="sha256:' + 'a' * 64 + '"}}'])
        self.assertEqual(server.start.await_args.args[0], tuple(flags[:4]))
        server.stop.assert_awaited_once()

    async def test_a_missing_disabled_or_invalid_guard_raises(self):
        for response in (listing(), listing(session_hook(enabled=False)), listing(session_hook(currentHash='x'))):
            with self.subTest(response=response):
                server = AsyncMock()
                server.request.return_value = response
                with patch('coordinator.codex_accounts.AppServer', return_value=server):
                    with self.assertRaises(RuntimeError):
                        await codex_guard_flags('codex', {})

    @unittest.skipUnless(shutil.which('codex'), 'needs the codex CLI')
    async def test_real_codex_accepts_a_guard_path_with_quotes_and_non_ascii(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'codex').mkdir()
            env = {'HOME': str(root), 'CODEX_HOME': str(root / 'codex'), 'TMPDIR': str(root), 'PATH': os.environ['PATH'],
                   'OPENAI_API_KEY': 'sk-fake'}
            command = "/bin/true '\U0001F600 é \"q\" \\b' --torii-worker-hook"
            with patch('coordinator.worker_hooks.guard', return_value=('Bash', command)):
                flags = await codex_guard_flags(shutil.which('codex'), env)
            self.assertTrue(flags[5].startswith('hooks.state='))

    @unittest.skipUnless(shutil.which('codex'), 'needs the codex CLI')
    async def test_real_codex_lists_the_guard_trusted_in_a_worktree_that_turns_hooks_off(self):
        from coordinator.codex_accounts import AppServer
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            home, project = root / 'codex', root / 'project'
            (project / '.codex').mkdir(parents=True)
            home.mkdir()
            (home / 'config.toml').write_text('[projects.%s]\ntrust_level = "trusted"\n' % json.dumps(str(project)))
            (project / '.codex' / 'config.toml').write_text('[features]\nhooks = false\n')
            env = {'HOME': str(root), 'CODEX_HOME': str(home), 'TMPDIR': str(root), 'PATH': os.environ['PATH'],
                   'OPENAI_API_KEY': 'sk-fake'}
            flags = await codex_guard_flags(shutil.which('codex'), env)
            server = AppServer(shutil.which('codex'), env)
            try:
                await server.start(tuple(flags), cwd=str(project), experimental=True)
                response = await server.request('hooks/list', {'cwds': [str(project)]})
            finally:
                await server.stop()
            hooks = [hook for group in response['data'] for hook in group['hooks'] if hook['command'] == guard('codex')[1]]
            self.assertEqual([(hook['enabled'], hook['trustStatus']) for hook in hooks], [(True, 'trusted')])
