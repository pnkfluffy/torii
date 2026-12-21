"""Manage files staged for queued Telegram messages."""

import hashlib
import json
import logging
from pathlib import Path
import shutil
import sqlite3

logger = logging.getLogger(__name__)


def remove(path, root, store=None):
    path, root = Path(path), Path(root)
    if path.parent.parent != root or path.parent.is_symlink():
        return
    try:
        shutil.rmtree(path.parent)
    except FileNotFoundError:
        pass
    except OSError as error:
        if store is None:
            logger.warning('outbox attachment cleanup failed: %s', type(error).__name__)
        else:
            from . import problems
            problems.record(store, 'outbox', 'attachment-cleanup-failed', type(error).__name__, every=3600)


def fingerprint(row, media=None):
    """The receipt identity of a row. An album adds its ordered manifest and a version prefix; a stream row adds
    its pinned action and final keyboard."""
    fields = ('id', 'created', 'topic', 'chat', 'thread', 'kind', 'text', 'reply_to', 'edit_message', 'image', 'as_document')
    fields += ('stream', 'reply_markup') if 'stream' in row.keys() and row['stream'] else ()
    if media is None:
        return hashlib.sha256(json.dumps([row[key] for key in fields]).encode()).hexdigest()
    items = [[item[key] for key in ('position', 'kind', 'path', 'cover', 'start_timestamp')] for item in media]
    return 'v2:' + hashlib.sha256(json.dumps([[row[key] for key in fields], items]).encode()).hexdigest()


def exception(store, row_id, identity, ids):
    """Keep the IDs Telegram named for a row that cannot take them in a private file for the owner's check."""
    from .media import write_private
    directory = store.directory / 'outbox-exceptions'
    directory.mkdir(mode=0o700, exist_ok=True)
    write_private(directory, directory / ('%d.json' % row_id), json.dumps([identity, ids]).encode())


def identity(store, row_id):
    """The fingerprint of an undelivered row as SQLite holds it now, with its album manifest, or None."""
    from .albums import manifest
    row = store.db.execute("""SELECT o.*,t.chat,t.thread FROM outbox o JOIN topics t ON t.id=o.topic
        WHERE o.id=? AND o.delivered=0""", (row_id,)).fetchone()
    if row is None:
        return None
    return fingerprint(dict(row, text=row['text'].replace('\x00', '')), manifest(store, row_id) or None)


def record_accepted(store, accepted, key, receipt=False):
    """Record the IDs Telegram accepted under key, the row ID and the fingerprint of the row that was sent.

    The row takes them only while it keeps that identity; a changed album or poll row leaves them in outbox-exceptions.
    With receipt, a private receipt keeps them across restarts when SQLite cannot record them."""
    row_id, sent = key
    path = store.directory / 'outbox-receipts' / ('%d.json' % row_id)
    try:
        with store.transaction():
            current = identity(store, row_id)
            if current == sent:
                store.delivered(row_id, accepted[key])
    except sqlite3.OperationalError:
        if receipt:
            from .media import write_private
            path.parent.mkdir(mode=0o700, exist_ok=True)
            write_private(path.parent, path, json.dumps([sent, accepted[key]]).encode())
        raise
    ids = accepted.pop(key)
    if current not in (None, sent) and isinstance(ids, list):
        exception(store, row_id, sent, ids)
    if not receipt:
        path.unlink(missing_ok=True)


def recover_accepted(store):
    """Commit matching receipts before the delivery loops can resend pending rows.

    An album receipt holds a list of IDs; its manifest is read again from SQLite. A mismatched album
    or poll receipt for an open row moves to outbox-exceptions for a check. Staged files go only after the commit."""
    for path in (store.directory / 'outbox-receipts').glob('*.json'):
        recorded, message_id = json.loads(path.read_bytes())
        with store.transaction():
            current = identity(store, int(path.stem))
            if current == recorded:
                store.delivered(int(path.stem), message_id)
            elif current is not None and isinstance(message_id, list):
                (store.directory / 'outbox-exceptions').mkdir(mode=0o700, exist_ok=True)
                path.replace(store.directory / 'outbox-exceptions' / path.name)
        path.unlink(missing_ok=True)


class Connection(sqlite3.Connection):
    def track_outbox_file(self, path, root):
        if not hasattr(self, '_outbox_files'):
            self._outbox_files = {}
        self._outbox_files[str(path)] = str(root)

    def cleanup_outbox_file(self, path, root):
        if not hasattr(self, '_outbox_cleanup'):
            self._outbox_cleanup = {}
        self._outbox_cleanup[str(path)] = str(root)
        if not self.in_transaction:
            self._reconcile_outbox_files()

    def _reconcile_outbox_files(self):
        if getattr(self, '_outbox_reconciling', False):
            return
        self._outbox_reconciling = True
        try:
            files = getattr(self, '_outbox_files', {})
            for path, root in list(files.items()):
                if not self.execute('SELECT 1 FROM outbox WHERE image=? LIMIT 1', (path,)).fetchone():
                    remove(path, root, getattr(self, '_outbox_owner', None))
                    del files[path]
                elif not self.in_transaction:
                    del files[path]
            if not self.in_transaction:
                cleanup = getattr(self, '_outbox_cleanup', {})
                for path, root in list(cleanup.items()):
                    if not self.execute('SELECT 1 FROM outbox WHERE image=? AND delivered=0 AND retired=0 LIMIT 1', (path,)).fetchone():
                        remove(path, root, getattr(self, '_outbox_owner', None))
                    del cleanup[path]

        finally:
            self._outbox_reconciling = False

    def execute(self, sql, parameters=()):
        result = super().execute(sql, parameters)
        if sql.lstrip().upper().startswith('ROLLBACK'):
            self._reconcile_outbox_files()
        return result

    def commit(self):
        super().commit()
        self._reconcile_outbox_files()
        owner = getattr(self, '_outbox_owner', None)
        if owner is not None:
            owner.committed()

    def rollback(self):
        super().rollback()
        self._reconcile_outbox_files()

    def open_change(self, begin=None):
        """Open one nested change. Inside an open transaction it is a savepoint; only the outermost change commits."""
        levels = self.__dict__.setdefault('_change_levels', [])
        savepoint = self.in_transaction and bool(levels or begin)
        if savepoint:
            self.execute('SAVEPOINT nested_change')
        elif begin:
            self.execute(begin)
        levels.append(savepoint)

    def close_change(self, ok):
        """Close the innermost change: release or undo its savepoint, or commit or roll back when it is outermost."""
        levels = self._change_levels
        if levels.pop():
            if not ok:
                self.execute('ROLLBACK TO nested_change')
            self.execute('RELEASE nested_change')
        elif not levels:
            self.commit() if ok else self.rollback()
        elif not ok and self.in_transaction:
            self.rollback()

    def __enter__(self):
        self.open_change()
        return self

    def __exit__(self, kind, value, traceback):
        try:
            self.close_change(kind is None)
        finally:
            self._reconcile_outbox_files()
        return False

    def close(self):
        if getattr(self, '_outbox_closed', False):
            return
        if self.in_transaction:
            self.rollback()
        super().close()
        self._outbox_closed = True
