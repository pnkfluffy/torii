import importlib.util
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from coordinator import restart_backup
from coordinator.store import Store
from tests.support import restored_backup


STDLIB_ZSTD = importlib.util.find_spec('compression') is not None and \
    importlib.util.find_spec('compression.zstd') is not None
ZSTD_PROGRAM = shutil.which('zstd')


class RestartBackupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = Store(self.root / 'state')
        self.folder = self.store.directory / 'backups'
        with self.store.db:
            self.store.db.execute('CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)')
            self.store.db.executemany('INSERT INTO notes(body) VALUES (?)',
                                      [('note %d ' % index * 40,) for index in range(2000)])
            self.store.db.execute('DELETE FROM notes WHERE id % 2 = 0')
        self.assertGreater(self.store.db.execute('PRAGMA freelist_count').fetchone()[0], 0)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def without_stdlib_zstd(self):
        return patch.dict(sys.modules, {'compression': None, 'compression.zstd': None})

    def assert_restores(self, backup):
        self.assertEqual(backup.stat().st_mode & 0o777, 0o600)
        self.assertEqual(sorted(path.name for path in self.folder.iterdir()), [backup.name])
        restored = restored_backup(backup, self.root)
        with sqlite3.connect(str(restored)) as copy:
            self.assertEqual(copy.execute('PRAGMA integrity_check').fetchone()[0], 'ok')
            self.assertEqual(copy.execute('PRAGMA freelist_count').fetchone()[0], 0)
            self.assertEqual(copy.execute('SELECT COUNT(*), MIN(id), MAX(id) FROM notes').fetchone(),
                             (1000, 1, 1999))
        return restored

    @unittest.skipUnless(STDLIB_ZSTD, 'needs compression.zstd')
    def test_stdlib_zstd_backup_restores_every_row(self):
        backup = self.store.backup_for_restart()
        self.assertTrue(backup.name.endswith('.sqlite.zst'))
        restored = self.assert_restores(backup)
        self.assertLess(backup.stat().st_size, restored.stat().st_size)

    @unittest.skipUnless(ZSTD_PROGRAM, 'needs the zstd program')
    def test_zstd_program_backup_restores_every_row(self):
        with self.without_stdlib_zstd():
            backup = self.store.backup_for_restart()
        self.assertTrue(backup.name.endswith('.sqlite.zst'))
        self.assert_restores(backup)

    def test_backup_without_any_zstd_keeps_a_compacted_sqlite_file(self):
        with self.without_stdlib_zstd(), patch.object(restart_backup.shutil, 'which', return_value=None):
            backup = self.store.backup_for_restart()
        self.assertTrue(backup.name.endswith('.sqlite'))
        self.assert_restores(backup)

    def test_pruning_keeps_five_newest_across_formats_and_drops_orphans(self):
        self.folder.mkdir(mode=0o700)
        names = ['state-before-restart-%d.sqlite%s' % (stamp, '.zst' if stamp % 2 else '')
                 for stamp in range(1, 8)]
        sidecars = ['state-before-restart-6.sqlite-wal', 'state-before-restart-6.sqlite-shm',
                    'state-before-restart-2.sqlite-wal', 'state-before-restart-9.sqlite-shm',
                    'state-before-restart-9.sqlite-wal']
        leftovers = ['state-before-restart-8.sqlite.tmp', 'state-before-restart-8.sqlite.zst.tmp']
        for name in names + sidecars + leftovers + ['notes.txt']:
            (self.folder / name).write_bytes(b'old')
        backup = self.store.backup_for_restart()
        self.assertEqual(sorted(path.name for path in self.folder.iterdir()), sorted([
            backup.name, 'notes.txt', 'state-before-restart-4.sqlite', 'state-before-restart-5.sqlite.zst',
            'state-before-restart-6.sqlite', 'state-before-restart-6.sqlite-shm',
            'state-before-restart-6.sqlite-wal', 'state-before-restart-7.sqlite.zst']))

    def test_failed_compression_leaves_no_partial_files(self):
        failing = subprocess.CalledProcessError(1, 'zstd')
        with self.without_stdlib_zstd(), \
                patch.object(restart_backup.shutil, 'which', return_value='/usr/bin/zstd'), \
                patch.object(restart_backup.subprocess, 'run', side_effect=failing):
            with self.assertRaises(subprocess.CalledProcessError):
                self.store.backup_for_restart()
        self.assertEqual(list(self.folder.iterdir()), [])

    @unittest.skipUnless(STDLIB_ZSTD, 'needs compression.zstd')
    def test_failed_stdlib_compression_leaves_no_partial_files(self):
        with patch.object(restart_backup.shutil, 'copyfileobj', side_effect=OSError('disk full')):
            with self.assertRaisesRegex(OSError, 'disk full'):
                self.store.backup_for_restart()
        self.assertEqual(list(self.folder.iterdir()), [])

    def test_backup_inside_an_open_transaction_fails_without_files(self):
        self.store.db.execute('BEGIN')
        self.store.db.execute('DELETE FROM notes')
        with self.assertRaises(sqlite3.OperationalError):
            self.store.backup_for_restart()
        self.store.db.rollback()
        self.assertEqual(list(self.folder.iterdir()), [])


if __name__ == '__main__':
    unittest.main()
