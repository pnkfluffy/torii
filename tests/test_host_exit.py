import asyncio
from contextlib import suppress
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import unittest

from tests.support import read_jsonl


class HostExitTests(unittest.IsolatedAsyncioTestCase):
    async def serve(self, script, scrub=()):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            (directory / 'spec.json').write_text(json.dumps({
                'provider': 'opencode', 'argv': [sys.executable, '-c', script],
                'cwd': root, 'env': {}, 'group_owned': True,
            }))
            process = await asyncio.create_subprocess_exec(
                sys.executable, '-c',
                'import asyncio, json, sys; from pathlib import Path; from coordinator.host import _serve; '
                'asyncio.run(_serve(Path(sys.argv[1]), {"scrub": json.loads(sys.argv[2])}))',
                root, json.dumps(scrub), stderr=asyncio.subprocess.PIPE,
            )
            try:
                try:
                    _, error = await asyncio.wait_for(process.communicate(), 10)
                except asyncio.TimeoutError:
                    self.fail('Host did not exit while a grandchild held a pipe open')
                self.assertEqual(process.returncode, 0, error.decode(errors='replace'))
                self.assertEqual(json.loads((directory / 'exit.json').read_text())['returncode'], 0)
                return ([record['data'] for record in read_jsonl(directory / 'events.jsonl')],
                        (directory / 'stderr.log').read_text())
            finally:
                if process.returncode is None:
                    with suppress(ProcessLookupError):
                        process.kill()
                    await process.wait()
                for name in ('child.pid', 'grandchild.pid'):
                    pid = directory / name
                    if pid.exists():
                        with suppress(ProcessLookupError):
                            os.kill(int(pid.read_text()), signal.SIGTERM)

    async def grandchild(self, body, *, scrub=(), before_exit=''):
        body = "from pathlib import Path; Path('ready').touch()\n" + body
        script = (
            'from pathlib import Path\nimport subprocess, sys, time\n'
            'child = subprocess.Popen([sys.executable, "-c", %r], start_new_session=True)\n'
            'Path("grandchild.pid").write_text(str(child.pid))\n'
            'while not Path("ready").exists(): time.sleep(.001)\n'
            'print("done", flush=True)\n'
        ) % body
        return await self.serve(script + before_exit, scrub)

    async def test_chatty_grandchild_holding_stdout_does_not_block_exit(self):
        events, _ = await self.grandchild('import time\nwhile True:\n    print("gc", flush=True)\n    time.sleep(.005)')
        self.assertIn('done', events)

    async def test_grandchild_holding_stdout_with_scrubbed_stderr(self):
        events, stderr = await self.grandchild('import time; time.sleep(60)', scrub=[['synthetic-secret', '[secret]']],
                                              before_exit='sys.stderr.write("error synthetic-secret")\n')
        self.assertEqual(events, ['done'])
        self.assertEqual(stderr, 'error [secret]')

    async def test_line_over_limit_still_publishes_exit(self):
        events, _ = await self.serve('import sys; sys.stdout.write("before\\n" + "z" * (17 << 20) + "\\nafter\\n")')
        self.assertEqual(events, ['before', '[host dropped an over-limit line]', 'after'])
