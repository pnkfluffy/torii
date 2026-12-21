"""Read a chat's memory index and reject symlinks for launch prompts."""

import os
from pathlib import Path
import stat

from . import problems


INDEX_BYTES = 16 * 1024


def directory(store, topic):
    if not topic or topic in ('.', '..') or Path(topic).name != topic:
        raise ValueError('A valid topic is required for per-chat memory')
    return store.directory / 'chats' / topic / 'memory'


def read_index(store, topic, *, launch=False):
    path = directory(store, topic)
    link = os.O_NOFOLLOW if launch else 0
    flags = os.O_RDONLY | os.O_DIRECTORY | link
    parent = os.open(store.directory, flags)
    try:
        for name in path.relative_to(store.directory).parts:
            if launch:
                try:
                    os.mkdir(name, 0o700, dir_fd=parent)
                except FileExistsError:
                    pass
            child = os.open(name, flags, dir_fd=parent)
            os.close(parent)
            parent = child
        fd = os.open('MEMORY.md', os.O_RDONLY | link | os.O_NONBLOCK, dir_fd=parent)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise OSError('Memory index must be a regular file')
            stream = os.fdopen(fd, 'rb')
        except BaseException:
            os.close(fd)
            raise
        with stream:
            data = stream.read(INDEX_BYTES + 1 if launch else -1)
            if launch and len(data) > INDEX_BYTES:
                raise OSError('Memory index exceeds the byte limit')
            return data.decode('utf-8').splitlines()
    except FileNotFoundError:
        return []
    except (OSError, UnicodeError) as error:
        problems.record(store, 'memory', 'index-read-failed', type(error).__name__, topic=topic)
        return None
    finally:
        os.close(parent)


def exists_or_unknown(parent, link):
    try:
        return (parent / Path(link).expanduser()).exists()
    except (OSError, RuntimeError, ValueError):
        return True
