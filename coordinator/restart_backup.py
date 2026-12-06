"""Compact, compress and prune the state snapshot taken before each restart.

`VACUUM INTO` writes a defragmented copy without WAL sidecars. The copy is
compressed with zstd level 3 on one thread: stdlib `compression.zstd` when the
interpreter has it, else the `zstd` program, else the copy stays uncompressed so
a restart never depends on zstd being installed.
"""

import os
import re
import shutil
import subprocess
import time


PREFIX = 'state-before-restart-'
NAME = re.compile(re.escape(PREFIX) + r'([0-9]+)\.sqlite(\.zst|-wal|-shm|\.tmp|\.zst\.tmp)?\Z')
KEEP = 5
CHUNK = 256 * 1024
LEVEL = 3


def save(db, folder):
    folder.mkdir(mode=0o700, exist_ok=True)
    folder.chmod(0o700)
    stem = '%s%d.sqlite' % (PREFIX, time.time_ns())
    raw = folder / (stem + '.tmp')
    packed = folder / (stem + '.zst.tmp')
    try:
        db.execute('VACUUM INTO ?', (str(raw),))
        raw.chmod(0o600)
        if compress(raw, packed):
            target = folder / (stem + '.zst')
            os.replace(str(packed), str(target))
        else:
            target = folder / stem
            os.replace(str(raw), str(target))
    finally:
        raw.unlink(missing_ok=True)
        packed.unlink(missing_ok=True)
    prune(folder)
    return target


def compress(source, target):
    try:
        from compression import zstd
    except ImportError:
        zstd = None
    program = None if zstd else shutil.which('zstd')
    if zstd is None and program is None:
        return False
    with open(str(source), 'rb') as raw, os.fdopen(
            os.open(str(target), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'wb') as out:
        if zstd is None:
            subprocess.run([program, '-q', '-%d' % LEVEL, '-T1', '--no-progress', '-c'],
                           stdin=raw, stdout=out, stderr=subprocess.PIPE, check=True)
        else:
            with zstd.ZstdFile(out, 'wb', level=LEVEL) as packed:
                shutil.copyfileobj(raw, packed, CHUNK)
    return True


def prune(folder):
    found = [(path, NAME.match(path.name)) for path in folder.iterdir()]
    found = [(path, match) for path, match in found if match]
    stamps = sorted({int(match[1]) for _, match in found if match[2] in (None, '.zst')})
    kept = set(stamps[-KEEP:])
    for path, match in found:
        if int(match[1]) not in kept or match[2] in ('.tmp', '.zst.tmp'):
            path.unlink(missing_ok=True)
        elif match[2] in ('-wal', '-shm') and not path.with_name(path.name[:-4]).exists():
            path.unlink(missing_ok=True)
