import os
from pathlib import Path
import tempfile
import unittest

from coordinator import memory
from coordinator.store import Store


class ParentMemoryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        self.directory = self.store.directory / 'chats' / 'chat' / 'memory'
        self.index = self.directory / 'MEMORY.md'

    def prompt(self):
        return memory.parent_instructions(self.store, 'chat')

    def test_private_directory_and_empty_index(self):
        previous = os.umask(0)
        try:
            prompt = self.prompt()
        finally:
            os.umask(previous)
        for path in (self.directory, self.directory.parent, self.directory.parent.parent):
            self.assertEqual(path.stat().st_mode & 0o777, 0o700)
        self.assertIn(f'Chat memory: {self.directory}', prompt)
        self.assertIn('40 lines', prompt)
        self.assertNotIn('MEMORY.md:', prompt)
        self.index.write_text(' \n')
        self.assertEqual(self.prompt(), prompt)

    def test_over_cap_records_warning_and_loads_only_first_40_lines(self):
        self.directory.mkdir(parents=True)
        text = 'entry\n' * 39 + 'last visible\nexcess\n'
        self.index.write_text(text)
        prompt = self.prompt()
        self.assertIn('last visible', prompt)
        self.assertNotIn('excess', prompt)
        self.assertTrue(self.store.get('memory.over_cap:chat'))
        self.assertEqual(self.index.read_text(), text)
        self.index.write_text('short\n')
        self.assertIn('short', self.prompt())
        self.assertFalse(self.store.get('memory.over_cap:chat'))

    def test_huge_line_and_invalid_text_cannot_break_launch(self):
        empty = self.prompt()
        self.index.write_bytes(b'x' * 2_000_000 + b'outside the bound')
        prompt = self.prompt()
        self.assertLess(len(prompt), 32 * 1024)
        self.assertNotIn('outside the bound', prompt)
        self.index.write_bytes(b'bad utf8 \xff')
        self.assertEqual(self.prompt(), empty)

    def test_launch_byte_limit_preserves_claude_trim_notice(self):
        empty = self.prompt()
        self.index.write_text(('x' * 420 + '\n') * 41)
        self.assertEqual(self.prompt(), empty)
        self.assertTrue(memory.claim_notice(self.store, 'chat'))

    def test_directory_index_does_not_leak_descriptors(self):
        self.index.mkdir(parents=True)
        before = len(os.listdir('/dev/fd'))
        for _ in range(100):
            self.assertFalse(memory.check(self.store, 'chat'))
        self.assertEqual(len(os.listdir('/dev/fd')), before)

    def test_linked_index_counts_for_claude_only(self):
        empty = self.prompt()
        target = self.root / 'outside'
        target.write_text('outside\n' * 41)
        self.index.symlink_to(target)
        self.assertEqual(self.prompt(), empty)
        self.assertFalse(self.store.get('memory.over_cap:chat'))
        self.assertTrue(memory.check(self.store, 'chat'))
        self.assertTrue(memory.claim_notice(self.store, 'chat'))

    def test_fifo_is_never_read(self):
        empty = self.prompt()
        os.mkfifo(self.index)
        self.assertEqual(self.prompt(), empty)
        self.assertFalse(memory.check(self.store, 'chat'))

    def test_linked_directory_counts_for_claude_only(self):
        outside = self.root / 'outside'
        outside.mkdir()
        (outside / 'MEMORY.md').write_text('outside text\n' * 41)
        self.directory.parent.mkdir(parents=True)
        self.directory.symlink_to(outside)
        self.assertNotIn('outside text', self.prompt())
        self.assertFalse(self.store.get('memory.over_cap:chat'))
        self.assertTrue(memory.check(self.store, 'chat'))
        self.assertTrue(memory.claim_notice(self.store, 'chat'))

    def test_linked_chat_cannot_redirect_directory_creation(self):
        outside = self.root / 'outside'
        outside.mkdir()
        self.directory.parent.parent.mkdir(parents=True)
        (self.directory.parent.parent / 'other').symlink_to(outside)
        memory.parent_instructions(self.store, 'other')
        self.assertFalse((outside / 'memory').exists())
