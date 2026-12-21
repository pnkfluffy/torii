"""Ordered photo and video albums for telegram.send.

This module owns the `images` input, private staging, the immutable manifest in outbox_media,
the Bot API request, the reply check, and the hold that stops a blind resend when Telegram may
already show the album.
"""

import json
import os
from pathlib import Path
import shutil
import stat
import tempfile
import time

from . import outbox_files
from .telegram import MAX_PHOTO_BYTES, PHOTO_SUFFIXES, VIDEO_SUFFIXES

LIMIT = 10
KEYS = frozenset({'path', 'cover', 'start_timestamp'})
MARKER = 'album_attempt:'
HOLD_SECONDS = 3600
MAX_ID = (1 << 63) - 1
SHAPE = ('a list of 1 to 10 objects, each {"path": absolute file} with optional "cover" (a photo for a video) '
         'and "start_timestamp" (whole seconds for a video)')
UNSUPPORTED = 'Each images item must be a photo (.jpg, .jpeg, .png or .webp, at most 10 MB) or a video (.mp4, .mov or .m4v).'


class Malformed(Exception):
    """Telegram answered success, but the reply does not prove each item. ids keeps the message IDs it named."""

    def __init__(self, ids):
        super().__init__('album-reply-malformed')
        self.ids = ids


def parse(value):
    """Return (items, problem) for a JSON array or a list of item objects."""
    try:
        items = json.loads(value) if isinstance(value, str) else value
    except ValueError:
        return None, SHAPE
    def valid(item):
        return (isinstance(item, dict) and set(item) <= KEYS and isinstance(item.get('path'), str) and item['path']
                and ('cover' not in item or isinstance(item['cover'], str) and item['cover'])
                and ('start_timestamp' not in item or type(item['start_timestamp']) is int and item['start_timestamp'] >= 0))
    if not isinstance(items, list) or not 1 <= len(items) <= LIMIT or not all(map(valid, items)):
        return None, SHAPE
    return [dict(item) for item in items], None


def kind(path, size):
    suffix = Path(path).suffix.lower()
    if suffix in PHOTO_SUFFIXES and size <= MAX_PHOTO_BYTES:
        return 'photo'
    return 'video' if suffix in VIDEO_SUFFIXES else None


def open_nofollow(path):
    """Open a resolved absolute path from / without following a symbolic link at any component."""
    folder = os.open(path.anchor, os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=folder)
            os.close(folder)
            folder = child
        return os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder)
    finally:
        os.close(folder)


def _copy(source, target, limit, protected):
    """Copy one checked source into a new 0600 file through a descriptor bound to its checked path.

    Return the byte count."""
    from .control_api import Refused

    with os.fdopen(open_nofollow(source), 'rb') as reader:
        metadata = os.fstat(reader.fileno())
        if not stat.S_ISREG(metadata.st_mode) or protected.protected(source, metadata):
            raise Refused('An images file changed or is protected.')
        if metadata.st_size > limit:
            raise Refused('An images file is too large.')
        output = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(output, 'wb') as writer:
            shutil.copyfileobj(reader, writer, 1024 * 1024)
    return metadata.st_size


def stage(store, items, root):
    """Check every source and cover, then copy them into one new private directory.

    Return (directory, manifest, total bytes). The directory is removed on any error."""
    from .attachment_paths import attachment_paths
    from .control_api import Refused, resolve_image
    from .telegram import document_limit

    planned = []
    for position, item in enumerate(items):
        sources = []
        for field in ('path', 'cover'):
            if field in item:
                if Path(item[field]).is_symlink():
                    raise Refused('An images file cannot be a symbolic link.')
                source = Path(resolve_image(store, item[field]))
                sources.append((field, source, kind(source, source.stat().st_size)))
        if sources[0][2] is None:
            raise Refused(UNSUPPORTED)
        if sources[0][2] != 'video' and (len(sources) > 1 or 'start_timestamp' in item):
            raise Refused('Only a video item takes cover or start_timestamp.')
        if len(sources) > 1 and sources[1][2] != 'photo':
            raise Refused('A video cover must be a photo of at most 10 MB.')
        planned.append((position, item.get('start_timestamp'), sources))
    protected, documents = attachment_paths(store), document_limit(store)
    root.mkdir(mode=0o700, exist_ok=True)
    directory = Path(tempfile.mkdtemp(dir=root))
    staged, total = [], 0
    try:
        for position, start, sources in planned:
            entry = {'position': position, 'kind': sources[0][2], 'cover': None, 'start_timestamp': start}
            for field, source, found in sources:
                name = '%s%d-%s' % ('m' if field == 'path' else 'c', position, source.name)
                total += _copy(source, directory / name, MAX_PHOTO_BYTES if found == 'photo' else documents, protected)
                entry['path' if field == 'path' else 'cover'] = name
            staged.append(entry)
    except BaseException as error:
        shutil.rmtree(directory, ignore_errors=True)
        if isinstance(error, OSError) and not isinstance(error, FileNotFoundError):
            raise Refused('An images file cannot be read.') from None
        raise
    return directory, staged, total


def manifest(store, row_id):
    return [dict(item) for item in store.db.execute(
        'SELECT position,kind,path,cover,start_timestamp FROM outbox_media WHERE outbox=? ORDER BY position', (row_id,))]


def files(row):
    """Every staged path a row uploads: the album items and covers, or its single image."""
    if not row.get('media'):
        return [row['image']] if row.get('image') else []
    directory = Path(row['image']).parent
    return [str(directory / name) for item in row['media'] for name in (item['path'], item['cover']) if name]


def request(row, caption):
    """Return (method, parameters, files) for a manifest row. caption holds item 0's caption fields, or nothing."""
    directory, items = Path(row['image']).parent, row['media']
    parameters, uploads = {'chat_id': row['chat']}, {}
    if row['thread']:
        parameters['message_thread_id'] = row['thread']
    if row.get('reply_to'):
        parameters['reply_parameters'] = {'message_id': row['reply_to'], 'allow_sending_without_reply': True}

    def media(item, field, target):
        uploads[field] = (directory / item['path'], item['kind'] == 'photo')
        if item['kind'] == 'video':
            target['supports_streaming'] = True if target is not parameters else 'true'
            if item['cover']:
                uploads['c%d' % item['position']] = (directory / item['cover'], True)
                target['cover'] = 'attach://c%d' % item['position']
            if item['start_timestamp'] is not None:
                target['start_timestamp'] = item['start_timestamp']
        return target

    if len(items) == 1:
        media(items[0], items[0]['kind'], parameters).update(caption)
        return ('sendPhoto' if items[0]['kind'] == 'photo' else 'sendVideo'), parameters, uploads
    group = [media(item, 'm%d' % item['position'], {'type': item['kind'], 'media': 'attach://m%d' % item['position']})
             for item in items]
    group[0].update(caption)
    parameters['media'] = group
    return 'sendMediaGroup', parameters, uploads


async def send(telegram, row, rendered):
    """Send a manifest row once. A confirmed caption parse error retries the whole album with a plain caption."""
    from .telegram import TelegramError, _plain_parameters

    caption = {'caption': rendered, 'parse_mode': 'HTML'} if row['text'].strip() else {}
    action = 'upload_photo' if all(item['kind'] == 'photo' for item in row['media']) else 'upload_video'
    try:
        return await telegram.call_multipart(*request(row, caption), action)
    except TelegramError as error:
        if not caption or error.code != 400 or "can't parse entities" not in (error.description or '').lower():
            raise
    return await telegram.call_multipart(*request(row, _plain_parameters(caption)), action)


def refusal(store, text, image, as_document, buttons):
    """Why telegram.send cannot take images with these other arguments, or None."""
    if image or as_document:
        return 'Send images alone, without image or as_document.'
    if buttons and not text.strip():
        return 'Buttons with images need text for the message that carries them.'
    if not store.db.execute("SELECT 1 FROM sqlite_master WHERE name='outbox_media'").fetchone():
        return 'Albums need the running Torii service to upgrade first.'
    return None


def valid_id(value):
    """Whether value is a Telegram message ID that SQLite stores: a plain int from 1 to 2**63 - 1."""
    return type(value) is int and 1 <= value <= MAX_ID


def _threads_match(messages, row, forum):
    allow_reply = row['thread'] == 0 and row.get('reply_to') is not None and not forum
    threads = set()
    for message in messages:
        chat = message.get('chat')
        topic = message.get('is_topic_message') is True
        if topic or isinstance(chat, dict) and chat.get('is_forum') is True:
            allow_reply = False
        if topic or 'message_thread_id' in message:
            thread = message.get('message_thread_id')
            if type(thread) is not int:
                return False
            threads.add(thread)
    return not threads or threads == {row['thread']} or (allow_reply and len(threads) == 1)


def message_ids(result, row, *, forum=False):
    """Return the ordered message IDs Telegram accepted for a manifest row, or raise Malformed with the IDs it named."""
    messages = result if isinstance(result, list) else [result]
    messages = [message if isinstance(message, dict) else {} for message in messages]
    named = [message['message_id'] for message in messages if valid_id(message.get('message_id'))]
    if not _threads_match(messages, row, forum):
        raise Malformed(named)
    if len(row['media']) == 1:
        if len(messages) == len(named) == 1:
            return named
        raise Malformed(named)
    groups = [message.get('media_group_id') for message in messages]
    same = all(isinstance(message.get('chat'), dict) and message['chat'].get('id') == row['chat']
               for message in messages)
    if (len(messages) == len(named) == len(set(named)) == len(row['media']) and same
            and isinstance(groups[0], str) and groups[0] and all(group == groups[0] for group in groups)):
        return named
    raise Malformed(named)


def _identity(row):
    return outbox_files.fingerprint(row, row.get('media') or None)


def _marker(store, row):
    """The row's attempt marker when it belongs to this exact row and manifest, else None. A poll row has no manifest."""
    marker = store.get(MARKER + str(row['id']))
    if isinstance(marker, dict) and marker.get('fingerprint') == _identity(row):
        return marker
    return None


def unknown(store, row):
    """Whether a send of this row began without a recorded outcome: Telegram may show the album."""
    return _marker(store, row) is not None


def attempt(store, row):
    """Commit the attempt marker just before the upload starts."""
    with store.transaction():
        store.put(MARKER + str(row['id']), {'fingerprint': _identity(row)})


def clear(store, row_id):
    with store.transaction():
        store.db.execute('DELETE FROM settings WHERE key=?', (MARKER + str(row_id),))


def hold(store, row, ids=None):
    """Hold an album, poll or guarded replacement message whose delivery is unknown. Keep its files, block only its
    topic, and report it once."""
    if ids is not None:
        outbox_files.exception(store, row['id'], _identity(row), ids)
    from . import problems
    now = time.time()
    with store.transaction():
        store.db.execute('UPDATE outbox SET next_attempt=?,retry_scheduled=? WHERE id=?',
                         (now + HOLD_SECONDS, now, row['id']))
        marker = _marker(store, row) or {'fingerprint': _identity(row)}
        if not marker.get('held'):
            store.put(MARKER + str(row['id']), dict(marker, held=now))
            what = 'album' if row.get('media') else 'message' if row.get('stream') else 'poll'
            problems.record(store, 'outbox', what + '-delivery-unknown',
                            'outbox=%d items=%d Telegram may show this %s. Check the topic, then run outbox.resolve '
                            'outbox=%d with ids=[...] in order, or retry=true.'
                            % (row['id'], len(row.get('media') or [0]), what, row['id']), topic=row['topic'])


def op_outbox_resolve(store, ctx, outbox, ids=None, retry=False):
    """Settle a held album after the owner checked its topic: record the IDs Telegram shows, or allow one new send.

    Both forms apply only while the row still has the identity and manifest that were held. A held poll whose wait
    ended takes ids only, so its stopPoll can still close it."""
    from .control_api import Refused, Result

    if ctx.source_worker is not None:
        raise Refused('Workers do not settle Telegram deliveries.')
    if (ids is None) == (not retry):
        raise Refused('Supply ids, or retry=true.')
    values = None
    if ids is not None:
        try:
            values = json.loads(ids)
        except ValueError:
            pass
    with store.transaction():
        row = store.db.execute('''SELECT o.*,t.chat,t.thread FROM outbox o JOIN topics t ON t.id=o.topic
            WHERE o.id=? AND o.delivered=0 AND (o.retired=0 OR o.kind='wait-ask')''', (outbox,)).fetchone()
        row = dict(row, media=manifest(store, outbox)) if row else None
        marker = _marker(store, row) if row else None
        if marker is None or not marker.get('held'):
            raise Refused('Outbox %d is not an album that waits for a check.' % outbox)
        if retry and row['retired']:
            raise Refused('The wait for outbox %d ended. Send the poll message ID as ids=[...] so the poll closes.' % outbox)
        if retry:
            from .stream_delivery import resolved
            resolved(store, row)
            store.db.execute('DELETE FROM settings WHERE key=?', (MARKER + str(outbox),))
            store.db.execute('UPDATE outbox SET next_attempt=0,retry_scheduled=0 WHERE id=?', (outbox,))
            return Result(True, 'Outbox %d will be sent again.' % outbox, {'outbox': outbox})
        count = len(row['media']) or 1
        if (not isinstance(values, list) or len(values) != count or not all(map(valid_id, values))
                or len(set(values)) != len(values)):
            raise Refused('Send ids as a JSON list of the %d Telegram message IDs in album order.' % count)
        store.delivered(outbox, values)
        if row['retired']:
            from .polls import settle
            settle(store, outbox)
    return Result(True, 'Outbox %d is recorded as delivered.' % outbox, {'outbox': outbox})
