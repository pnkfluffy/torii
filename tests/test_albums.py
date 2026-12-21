import asyncio
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import tempfile
import threading
import unittest
from unittest.mock import patch

from coordinator import albums, control_api, outbox_files, setup_flow, telegram
from coordinator.reactions import stored_target
from coordinator.service import Service
from coordinator.store import Store
from coordinator.telegram import Telegram, TelegramError
from tests.test_service import TOPIC, ServiceTestsSupport

OTHER = '-10042:9'
CHAT = -10042


def parts(body, content_type):
    """Split a multipart body into {field: (filename, bytes)} in order."""
    boundary = content_type.split('boundary=')[1].encode()
    found = {}
    for chunk in body.split(b'--' + boundary)[1:-1]:
        head, _, content = chunk[2:].partition(b'\r\n\r\n')
        disposition = head.split(b'\r\n')[0].decode()
        name = disposition.split('name="')[1].split('"')[0]
        filename = disposition.split('filename="')[1].split('"')[0] if 'filename="' in disposition else None
        found[name] = (filename, content[:-2])
    return found


def reply(ids, group='g1', thread=4, chat=CHAT):
    return [{'message_id': value, 'chat': {'id': chat}, 'message_thread_id': thread, 'media_group_id': group}
            for value in ids]


class AlbumInputTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.store = Store(self.root / 'state')
        self.addCleanup(self.store.close)
        with self.store.db:
            self.store.db.execute("INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES ('1:2',1,2,'test',?,1)",
                                  (str(self.root),))
            self.store.put('owner', 1)
            self.store.put('mode', 'group')
            self.store.put('group', 1)

    def file(self, name, data=b'media', folder=''):
        path = self.root / folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return str(path)

    def send(self, images, text='Before and after', **extra):
        with self.store.db:
            return control_api.call(self.store, 'telegram.send', dict(extra, text=text, images=images), topic='1:2')

    def staged(self):
        root = self.store.directory / 'outbox-attachments'
        return sorted(path.name for path in root.iterdir()) if root.exists() else []

    def test_parse_accepts_one_to_ten_objects_from_json_or_a_list(self):
        item = {'path': '/project/a.mp4', 'cover': '/project/a.jpg', 'start_timestamp': 7}
        self.assertEqual(albums.parse(json.dumps([item])), ([item], None))
        self.assertEqual(albums.parse([item] * 10)[0], [item] * 10)
        for bad in ([], [item] * 11, [{'path': '/a.png', 'extra': 1}], [{'path': ''}], [{'cover': '/a.png'}],
                    [{'path': '/a.mp4', 'start_timestamp': True}], [{'path': '/a.mp4', 'start_timestamp': -1}],
                    [{'path': '/a.mp4', 'start_timestamp': 1.5}], [{'path': '/a.mp4', 'cover': None}],
                    [{'path': '/a.mp4', 'cover': ''}], ['/a.png'], '{"path": "/a.png"}', 'not json'):
            with self.subTest(bad=bad):
                self.assertEqual(albums.parse(bad)[0], None)

    def test_eleven_items_are_refused_before_any_staging(self):
        path = self.file('a.png')
        result = self.send(json.dumps([{'path': path}] * 11))
        self.assertFalse(result.ok)
        self.assertIn('1 to 10', result.text)
        self.assertEqual(self.staged(), [])

    def test_album_stages_private_unique_copies_and_one_manifest(self):
        first, second = self.file('shot.png', b'one', 'a'), self.file('shot.png', b'two', 'b')
        video, cover = self.file('cover-m2.mp4', b'video'), self.file('m2-shot.jpg', b'cover')
        result = self.send(json.dumps([{'path': first}, {'path': second},
                                       {'path': video, 'cover': cover, 'start_timestamp': 7}]))
        self.assertTrue(result.ok, result.text)
        row = self.store.db.execute('SELECT * FROM outbox WHERE id=?', (result.data['outbox'],)).fetchone()
        media = albums.manifest(self.store, row['id'])
        directory = Path(row['image']).parent
        self.assertEqual(row['image'], str(directory / 'm0-shot.png'))
        self.assertEqual(row['text'], 'Before and after')
        self.assertEqual([(item['kind'], item['path'], item['cover'], item['start_timestamp']) for item in media],
                         [('photo', 'm0-shot.png', None, None), ('photo', 'm1-shot.png', None, None),
                          ('video', 'm2-cover-m2.mp4', 'c2-m2-shot.jpg', 7)])
        self.assertEqual(sorted(path.name for path in directory.iterdir()),
                         ['c2-m2-shot.jpg', 'm0-shot.png', 'm1-shot.png', 'm2-cover-m2.mp4'])
        self.assertEqual([(directory / name).read_bytes() for name in ('m0-shot.png', 'm1-shot.png')], [b'one', b'two'])
        for path in directory.iterdir():
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
        self.assertEqual(len(self.staged()), 1)

    def test_invalid_combinations_are_refused_without_a_copy(self):
        photo, video, gif, pdf = self.file('a.png'), self.file('b.mp4'), self.file('c.gif'), self.file('d.pdf')
        cases = (
            ({'image': photo}, [{'path': photo}], 'without image'),
            ({'as_document': True}, [{'path': photo}], 'without image'),
            ({}, [{'path': gif}], 'photo'),
            ({}, [{'path': pdf}], 'photo'),
            ({}, [{'path': photo, 'cover': photo}], 'Only a video'),
            ({}, [{'path': photo, 'start_timestamp': 3}], 'Only a video'),
            ({}, [{'path': video, 'cover': video}], 'cover must be a photo'),
            ({}, [{'path': 'relative.png'}], 'absolute'),
            ({}, [{'path': str(self.root / 'missing.png')}], 'does not exist'),
        )
        for extra, images, message in cases:
            with self.subTest(images=images, extra=extra):
                result = self.send(json.dumps(images), **extra)
                self.assertFalse(result.ok)
                self.assertIn(message, result.text)
        self.assertEqual(self.staged(), [])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)

    def test_symlinks_and_protected_files_are_refused(self):
        target = self.file('real.png')
        link = self.root / 'link.png'
        link.symlink_to(target)
        result = self.send(json.dumps([{'path': str(link)}]))
        self.assertFalse(result.ok)
        self.assertIn('symbolic link', result.text)
        with patch('coordinator.control_api.attachment_paths') as paths:
            paths.return_value.protected.return_value = True
            result = self.send(json.dumps([{'path': target}]))
        self.assertFalse(result.ok)
        self.assertIn('protected', result.text)
        self.assertEqual(self.staged(), [])

    def test_a_failed_copy_removes_the_partial_directory(self):
        first, second = self.file('a.png'), self.file('b.png')
        copy = albums._copy
        calls = []

        def failing(*args):
            calls.append(args)
            if len(calls) == 2:
                raise FileNotFoundError('vanished')
            return copy(*args)

        with patch('coordinator.albums._copy', side_effect=failing):
            result = self.send(json.dumps([{'path': first}, {'path': second}]))
        self.assertFalse(result.ok)
        self.assertIn('does not exist', result.text)
        self.assertEqual(self.staged(), [])

    def test_a_folder_swapped_during_staging_cannot_redirect_a_later_copy(self):
        first, second = self.file('a.png', b'first'), self.file('b.png', b'second', folder='inner')
        outside = tempfile.TemporaryDirectory()
        self.addCleanup(outside.cleanup)
        (Path(outside.name) / 'b.png').write_bytes(b'outside-test')
        copy = albums._copy

        def swapping(source, *args):
            size = copy(source, *args)
            if str(source) == os.path.realpath(first):
                inner = Path(second).parent
                inner.rename(self.root / 'old')
                inner.symlink_to(outside.name, target_is_directory=True)
            return size

        with patch('coordinator.albums._copy', side_effect=swapping):
            result = self.send([{'path': first}, {'path': second}])
        self.assertFalse(result.ok)
        self.assertIn('cannot be read', result.text)
        self.assertEqual(self.staged(), [])

    def test_a_rolled_back_enqueue_leaves_no_copy(self):
        path = self.file('a.png')
        with self.assertRaises(RuntimeError):
            with self.store.db:
                sent = control_api.call(self.store, 'telegram.send', {'text': 'x', 'images': [{'path': path}] * 2},
                                        topic='1:2')
                self.assertTrue(sent.ok, sent.text)
                raise RuntimeError('rollback')
        self.assertEqual(self.staged(), [])

    def test_caption_goes_on_item_zero_and_overflow_follows_in_order(self):
        path = self.file('a.png')
        text = ('word ' * 400).strip()
        result = self.send([{'path': path}, {'path': path}], text=text)
        rows = [dict(row) for row in self.store.db.execute('SELECT id,text,image,album_parent FROM outbox ORDER BY id')]
        self.assertEqual(len(rows), 2)
        self.assertTrue(rows[0]['image'])
        self.assertLessEqual(len(rows[0]['text']), 1024)
        self.assertEqual(rows[1]['album_parent'], rows[0]['id'])
        self.assertEqual((rows[0]['text'] + ' ' + rows[1]['text']).split(), text.split())
        self.assertEqual(result.data['outbox'], rows[1]['id'])

    def test_buttons_move_with_short_text_to_one_companion(self):
        path = self.file('a.png')
        buttons = [[{'text': 'Approve', 'callback_data': 'yes'}]]
        result = self.send([{'path': path}, {'path': path}], text='Pick one', buttons=buttons)
        self.assertTrue(result.ok, result.text)
        rows = [dict(row) for row in self.store.db.execute('SELECT id,text,reply_markup,album_parent FROM outbox ORDER BY id')]
        self.assertEqual([(row['text'], row['reply_markup'] is not None, row['album_parent']) for row in rows],
                         [('', False, None), ('Pick one', True, rows[0]['id'])])
        refused = self.send([{'path': path}], text='\x00', buttons=buttons)
        self.assertFalse(refused.ok)
        self.assertIn('need text', refused.text)

    def test_an_old_schema_refuses_albums(self):
        path = self.file('a.png')
        with self.store.db:
            self.store.db.execute('DROP TABLE outbox_media')
        result = self.send([{'path': path}])
        self.assertFalse(result.ok)
        self.assertIn('upgrade', result.text)

    def test_legacy_scalar_fingerprint_is_unchanged(self):
        with self.store.db:
            row_id = self.store.enqueue_report('1:2', 'Plain')
        row = self.store.db.execute('SELECT o.*,t.chat,t.thread FROM outbox o JOIN topics t ON t.id=o.topic WHERE o.id=?',
                                    (row_id,)).fetchone()
        fields = ('id', 'created', 'topic', 'chat', 'thread', 'kind', 'text', 'reply_to', 'edit_message', 'image', 'as_document')
        expected = hashlib.sha256(json.dumps([row[key] for key in fields]).encode()).hexdigest()
        self.assertEqual(outbox_files.fingerprint(row), expected)
        media = [{'position': 0, 'kind': 'photo', 'path': 'm0-a.png', 'cover': None, 'start_timestamp': None}]
        versioned = outbox_files.fingerprint(row, media)
        self.assertTrue(versioned.startswith('v2:'))
        self.assertNotEqual(versioned, outbox_files.fingerprint(row, [dict(media[0], start_timestamp=1)]))


class AlbumTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        token = self.root / 'token'
        token.write_text('test-token')
        self.api = Telegram(token)
        self.directory = self.root.resolve() / 'staged'
        self.directory.mkdir()
        for name, data in (('m0-wide.mp4', b'wide-video'), ('c0-wide.jpg', b'wide-cover'),
                           ('m1-tall.mp4', b'tall-video'), ('m2-shot.png', b'shot')):
            (self.directory / name).write_bytes(data)
        self.requests = []

    def row(self, media, text='**Two** cuts'):
        return {'id': 3, 'chat': CHAT, 'thread': 4, 'text': text, 'reply_to': 81, 'image': str(self.directory / media[0]['path']),
                'media': media, 'reply_markup': '{"inline_keyboard": [[{"text": "x", "callback_data": "y"}]]}'}

    def capture(self, *results):
        results = list(results)

        def request(method, body, content_type, timeout, *, content_length):
            data = b''.join(body)
            self.assertEqual(len(data), content_length)
            self.requests.append((method, parts(data, content_type), self.api.uploads.copy()))
            result = results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result
        return patch.object(self.api, '_request', side_effect=request)

    async def test_one_group_request_carries_ordered_items_covers_and_no_keyboard(self):
        media = [{'position': 0, 'kind': 'video', 'path': 'm0-wide.mp4', 'cover': 'c0-wide.jpg', 'start_timestamp': 7},
                 {'position': 1, 'kind': 'video', 'path': 'm1-tall.mp4', 'cover': None, 'start_timestamp': None},
                 {'position': 2, 'kind': 'photo', 'path': 'm2-shot.png', 'cover': None, 'start_timestamp': None}]
        with self.capture(reply([5, 9, 11])):
            result = await self.api.send(self.row(media))
        self.assertEqual([item['message_id'] for item in result], [5, 9, 11])
        method, fields, uploads = self.requests[0]
        self.assertEqual(method, 'sendMediaGroup')
        self.assertEqual(list(fields), ['chat_id', 'message_thread_id', 'reply_parameters', 'media', 'm0', 'c0', 'm1', 'm2'])
        self.assertNotIn('reply_markup', fields)
        self.assertEqual(json.loads(fields['reply_parameters'][1]), {'message_id': 81, 'allow_sending_without_reply': True})
        self.assertEqual(json.loads(fields['media'][1]), [
            {'type': 'video', 'media': 'attach://m0', 'supports_streaming': True, 'cover': 'attach://c0',
             'start_timestamp': 7, 'caption': '<b>Two</b> cuts', 'parse_mode': 'HTML'},
            {'type': 'video', 'media': 'attach://m1', 'supports_streaming': True},
            {'type': 'photo', 'media': 'attach://m2'}])
        self.assertEqual(fields['m0'], ('m0-wide.mp4', b'wide-video'))
        self.assertEqual(fields['c0'], ('c0-wide.jpg', b'wide-cover'))
        self.assertEqual(fields['m2'], ('m2-shot.png', b'shot'))
        self.assertEqual(uploads, {(CHAT, 4): ['upload_video']})
        self.assertEqual(self.api.uploads, {})

    async def test_a_single_video_uses_send_video_with_cover_and_start(self):
        media = [{'position': 0, 'kind': 'video', 'path': 'm0-wide.mp4', 'cover': 'c0-wide.jpg', 'start_timestamp': 3}]
        with self.capture({'message_id': 5, 'chat': {'id': CHAT}}):
            await self.api.send(self.row(media))
        method, fields, _ = self.requests[0]
        self.assertEqual(method, 'sendVideo')
        self.assertEqual(fields['video'][0], 'm0-wide.mp4')
        self.assertEqual(fields['cover'][1], b'attach://c0')
        self.assertEqual(fields['c0'], ('c0-wide.jpg', b'wide-cover'))
        self.assertEqual(fields['start_timestamp'][1], b'3')
        self.assertEqual(fields['supports_streaming'][1], b'true')
        self.assertNotIn('reply_markup', fields)

    async def test_a_caption_parse_error_retries_the_whole_album_once_in_plain_text(self):
        media = [{'position': 0, 'kind': 'photo', 'path': 'm2-shot.png', 'cover': None, 'start_timestamp': None},
                 {'position': 1, 'kind': 'video', 'path': 'm1-tall.mp4', 'cover': None, 'start_timestamp': None}]
        parse = TelegramError(400, description="Bad Request: can't parse entities")
        with self.capture(parse, reply([5, 6])):
            await self.api.send(self.row(media))
        self.assertEqual([method for method, _, _ in self.requests], ['sendMediaGroup', 'sendMediaGroup'])
        retried = json.loads(self.requests[1][1]['media'][1])
        self.assertEqual(retried[0]['caption'], 'Two cuts')
        self.assertNotIn('parse_mode', retried[0])
        self.assertEqual(len(retried), 2)
        self.requests.clear()
        with self.capture(TelegramError(400, description='Bad Request: wrong file')):
            with self.assertRaises(TelegramError):
                await self.api.send(self.row(media))
        self.assertEqual(len(self.requests), 1)

    async def test_upload_action_follows_the_actual_content(self):
        cases = (([('photo', 'm2-shot.png')], 'upload_photo'), ([('photo', 'm2-shot.png'), ('photo', 'm2-shot.png')], 'upload_photo'),
                 ([('video', 'm1-tall.mp4')], 'upload_video'), ([('photo', 'm2-shot.png'), ('video', 'm1-tall.mp4')], 'upload_video'))
        for items, action in cases:
            with self.subTest(items=items):
                media = [{'position': index, 'kind': kind, 'path': path, 'cover': None, 'start_timestamp': None}
                         for index, (kind, path) in enumerate(items)]
                self.requests.clear()
                with self.capture(reply(list(range(1, len(items) + 1))) if len(items) > 1 else {'message_id': 1}):
                    await self.api.send(self.row(media))
                self.assertEqual(self.requests[0][2], {(CHAT, 4): [action]})
                self.assertEqual(self.api.uploads, {})
        for suffix, action in (('.png', 'upload_photo'), ('.mp4', 'upload_video'), ('.gif', 'upload_document'),
                               ('.pdf', 'upload_document')):
            path = self.root / ('file' + suffix)
            path.write_bytes(b'x')
            self.requests.clear()
            with self.subTest(suffix=suffix), self.capture({'message_id': 1}):
                await self.api.send({'chat': CHAT, 'thread': 0, 'text': 'File', 'image': str(path)})
                self.assertEqual(self.requests[0][2], {(CHAT, 0): [action]})
        self.requests.clear()
        with self.capture(TelegramError(400), {'message_id': 1}):
            await self.api.send({'chat': CHAT, 'thread': 0, 'text': 'File', 'image': str(self.root / 'file.png')})
        self.assertEqual([uploads for _, _, uploads in self.requests],
                         [{(CHAT, 0): ['upload_photo']}, {(CHAT, 0): ['upload_document']}])

    async def test_the_upload_entry_covers_only_the_http_request(self):
        path = self.root / 'file.png'
        path.write_bytes(b'x')
        with self.capture(TelegramError('network-or-invalid-response')):
            with self.assertRaises(TelegramError):
                await self.api.call_multipart('sendPhoto', {'chat_id': CHAT}, str(path))
        self.assertEqual(self.api.uploads, {})
        seen, release, body = [], threading.Event(), telegram.multipart_body

        def checked(*args):
            seen.append(dict(self.api.uploads))
            return body(*args)

        def request(*args, **kwargs):
            seen.append(dict(self.api.uploads))
            release.wait(5)
            return {'message_id': 1}

        async def until(condition):
            for _ in range(500):
                if condition():
                    return
                await asyncio.sleep(0.01)
            self.fail('condition not reached')

        with patch('coordinator.telegram.multipart_body', side_effect=checked), \
                patch.object(self.api, '_request', side_effect=request):
            task = asyncio.create_task(self.api.call_multipart('sendPhoto', {'chat_id': CHAT, 'message_thread_id': 4},
                                                               str(path)))
            await until(lambda: len(seen) == 2)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(self.api.uploads, {(CHAT, 4): ['upload_photo']})
            release.set()
            await until(lambda: not self.api.uploads)
        self.assertEqual(seen, [{}, {(CHAT, 4): ['upload_photo']}])

    async def test_staged_video_cover_cannot_be_a_symlink(self):
        cover = self.directory / 'substitute.jpg'
        cover.symlink_to(self.directory / 'c0-wide.jpg')
        media = [{'position': 0, 'kind': 'video', 'path': 'm0-wide.mp4', 'cover': cover.name, 'start_timestamp': None}]
        with self.capture(), self.assertRaises(TelegramError) as caught:
            await self.api.send(self.row(media))
        self.assertEqual(caught.exception.code, 'image-read-failed')
        self.assertEqual(self.requests, [])

    async def test_multipart_rechecks_each_staged_file(self):
        media = [{'position': 0, 'kind': 'photo', 'path': 'm2-shot.png', 'cover': None, 'start_timestamp': None},
                 {'position': 1, 'kind': 'photo', 'path': 'gone.png', 'cover': None, 'start_timestamp': None}]
        from coordinator.telegram import ImageUnavailable
        with self.capture():
            with self.assertRaises(ImageUnavailable):
                await self.api.send(self.row(media))
        (self.root / 'outside.png').write_bytes(b'outside-test')
        (self.directory / 'link.png').symlink_to(self.root / 'outside.png')
        media[1]['path'] = 'link.png'
        with self.capture():
            with self.assertRaises(TelegramError) as caught:
                await self.api.send(self.row(media))
        self.assertEqual(caught.exception.code, 'image-read-failed')
        large = self.directory / 'large.png'
        with large.open('wb') as output:
            output.truncate(10 * 1024 * 1024 + 1)
        media[1]['path'] = 'large.png'
        with self.capture():
            with self.assertRaises(TelegramError) as caught:
                await self.api.send(self.row(media))
        self.assertEqual(caught.exception.code, 'image-too-large')
        self.assertEqual(self.requests, [])


class AlbumReplyTests(unittest.TestCase):
    row = {'chat': CHAT, 'thread': 4, 'media': [{}, {}, {}]}

    def test_exactly_n_distinct_ids_in_order_from_one_group(self):
        self.assertEqual(albums.message_ids(reply([9, 3, 40]), self.row), [9, 3, 40])
        self.assertEqual(albums.message_ids({'message_id': 5}, dict(self.row, media=[{}])), [5])

    def test_topic_flag_requires_the_expected_thread_on_that_item(self):
        answer = reply([1, 2, 3])
        answer[1]['is_topic_message'] = True
        self.assertEqual(albums.message_ids(answer, self.row), [1, 2, 3])
        del answer[1]['message_thread_id']
        with self.assertRaises(albums.Malformed):
            albums.message_ids(answer, self.row)

    def test_one_forum_flag_applies_to_the_whole_group(self):
        answer = reply([1, 2, 3], thread=5)
        answer[-1]['chat']['is_forum'] = True
        del answer[-1]['message_thread_id']
        with self.assertRaises(albums.Malformed):
            albums.message_ids(answer, dict(self.row, thread=0, reply_to=81))

    def test_malformed_success_keeps_the_ids_it_named(self):
        cases = (reply([9, 3]), reply([9, 3, 3]), reply([9, 3, 40], chat=-1), reply([9, 3, 40], thread=5),
                 reply([9, 3]) + reply([40], group='g2'), reply([9, 3, 40], group=None),
                 [dict(item, message_id=True) for item in reply([1, 2, 3])], {'message_id': 5}, None, 'ok')
        for result in cases:
            with self.subTest(result=result):
                with self.assertRaises(albums.Malformed) as caught:
                    albums.message_ids(result, self.row)
                if isinstance(result, list) and result and result[0]['message_id'] is not True:
                    self.assertEqual(caught.exception.ids, [item['message_id'] for item in result])
        with self.assertRaises(albums.Malformed):
            albums.message_ids({'message_id': 0}, dict(self.row, media=[{}]))

    def test_each_reply_field_is_checked_and_valid_ids_survive_a_bad_shape(self):
        general = dict(self.row, thread=0)
        cases = (({'message_id': 47}, self.row, [47]), (reply([1, 2, 3], group=[]), self.row, [1, 2, 3]),
                 (reply([1, 2, 3], group=''), self.row, [1, 2, 3]), (reply([1, 2, 3], group=True), self.row, [1, 2, 3]),
                 (reply([1, 2, 3], group=7), self.row, [1, 2, 3]), (reply([1, 2, 3], thread=5), general, [1, 2, 3]),
                 (reply([1, 2, 1 << 63]), self.row, [1, 2]), (reply([1, 2, 3], thread=[4]), self.row, [1, 2, 3]),
                 ([dict(item, is_topic_message=True) for item in reply([1, 2, 3], thread=5)],
                  dict(general, reply_to=9), [1, 2, 3]))
        for result, row, named in cases:
            with self.subTest(result=result, row=row):
                with self.assertRaises(albums.Malformed) as caught:
                    albums.message_ids(result, row)
                self.assertEqual(caught.exception.ids, named)
        self.assertEqual(albums.message_ids([{k: v for k, v in item.items() if k != 'message_thread_id'}
                                             for item in reply([1, 2, 3])], general), [1, 2, 3])
        self.assertEqual(albums.message_ids(reply([1, 2, (1 << 63) - 1], thread=9), dict(general, reply_to=9)),
                         [1, 2, (1 << 63) - 1])


class AlbumDeliveryTests(ServiceTestsSupport, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,9,?,?,1)',
                                  (OTHER, CHAT, OTHER, str(self.root)))
        self.calls = []
        self.answers = []
        self.telegram.send = self.send

    async def send(self, row):
        self.calls.append(dict(row))
        answer = self.answers.pop(0) if self.answers else {'message_id': 1000 + len(self.calls)}
        if isinstance(answer, Exception):
            raise answer
        return answer

    def album(self, count=3, text='Before and after', topic=TOPIC, **extra):
        paths = []
        for index in range(count):
            path = self.root / ('shot%d.png' % index)
            path.write_bytes(b'png%d' % index)
            paths.append({'path': str(path)})
        with self.store.db:
            result = control_api.call(self.store, 'telegram.send', dict(extra, text=text, images=paths), topic=topic)
        self.assertTrue(result.ok, result.text)
        return self.store.db.execute('SELECT * FROM outbox WHERE image IS NOT NULL ORDER BY id DESC LIMIT 1').fetchone()

    def outbox(self, row_id):
        return self.store.db.execute('SELECT * FROM outbox WHERE id=?', (row_id,)).fetchone()

    def media_ids(self, row_id):
        return [row[0] for row in self.store.db.execute(
            'SELECT telegram_message FROM outbox_media WHERE outbox=? ORDER BY position', (row_id,))]

    def problems(self, code):
        return self.store.db.execute('SELECT COUNT(*) FROM problems WHERE code=?', (code,)).fetchone()[0]

    def due(self, row_id):
        with self.store.db:
            self.store.db.execute('UPDATE outbox SET next_attempt=0,retry_scheduled=0 WHERE id=?', (row_id,))

    async def test_a_held_stream_replacement_is_one_message_the_owner_resolves(self):
        with self.store.db:
            row_id = self.store.enqueue_report(TOPIC, 'Final answer', kind='parent-reply', reply_to=70)
            self.store.db.execute("UPDATE outbox SET stream='html' WHERE id=?", (row_id,))
        self.answers = [TelegramError('network-or-invalid-response')]
        self.assertTrue(await self.service.deliver_once(False))
        self.assertTrue(self.store.get(albums.MARKER + str(row_id))['held'])
        self.assertFalse(self.store.outbox_has_pending())
        detail = self.store.db.execute("SELECT detail FROM problems WHERE code='message-delivery-unknown'").fetchone()[0]
        self.assertIn('Telegram may show this message', detail)
        self.due(row_id)
        self.assertTrue(await self.service.deliver_once(False))
        self.assertEqual(len(self.calls), 1)
        with self.store.db:
            refused = control_api.call(self.store, 'outbox.resolve', {'outbox': row_id, 'ids': '[777, 778]'})
        self.assertFalse(refused.ok)
        with self.store.db:
            resolved = control_api.call(self.store, 'outbox.resolve', {'outbox': row_id, 'ids': '[777]'})
        self.assertTrue(resolved.ok, resolved.text)
        self.assertEqual((self.outbox(row_id)['delivered'], self.outbox(row_id)['telegram_message']), (1, 777))

    async def test_a_changed_stream_format_drops_the_held_identity(self):
        with self.store.db:
            row_id = self.store.enqueue_report(TOPIC, 'Final answer', kind='parent-reply')
            self.store.db.execute("UPDATE outbox SET stream='html' WHERE id=?", (row_id,))
        self.answers = [TelegramError(502)]
        await self.service.deliver_once(False)
        with self.store.db:
            self.store.db.execute("UPDATE outbox SET stream='plain' WHERE id=?", (row_id,))
        with self.store.db:
            refused = control_api.call(self.store, 'outbox.resolve', {'outbox': row_id, 'retry': True})
        self.assertFalse(refused.ok)

    async def test_an_album_records_every_id_then_its_companion_follows(self):
        row = self.album(buttons=[[{'text': 'Approve', 'callback_data': 'yes'}]])
        self.answers = [reply([501, 507, 509])]
        companion = self.store.db.execute('SELECT id FROM outbox WHERE album_parent=?', (row['id'],)).fetchone()[0]
        self.assertFalse(await self.service.deliver_once(False))
        self.assertTrue(await self.service.deliver_once(True))
        self.assertEqual((self.outbox(row['id'])['delivered'], self.outbox(row['id'])['telegram_message']), (1, 501))
        self.assertEqual(self.media_ids(row['id']), [501, 507, 509])
        self.assertIsNone(self.store.get(albums.MARKER + str(row['id'])))
        self.assertFalse(Path(row['image']).parent.exists())
        self.assertNotIn('reply_markup', {key for key, value in self.calls[0].items() if value})
        self.assertEqual(len(self.calls[0]['media']), 3)
        self.assertTrue(await self.service.deliver_once(False))
        self.assertEqual(self.calls[1]['id'], companion)
        self.assertEqual(json.loads(self.calls[1]['reply_markup'])['inline_keyboard'][0][0]['text'], 'Approve')

    async def check_general(self, threads, *, forum=None, topic_flag=None, configured=False, replying=True, accepted=False):
        with self.store.db:
            self.store.put('group_is_forum', configured)
            topic = setup_flow.general_topic(self.store, CHAT)
            self.store.db.execute('UPDATE topics SET enabled=1,cwd=? WHERE id=?', (str(self.root), topic))
        origin = self.store.message_save(topic, 'owner', 'test', telegram_message=81)
        row = self.album(count=2, topic=topic, reply_to=origin['id'] if replying else None,
                         buttons=[[{'text': 'Approve', 'callback_data': 'yes'}]])
        answer = reply([201, 203])
        for item, thread in zip(answer, threads):
            if thread is None:
                del item['message_thread_id']
            else:
                item['message_thread_id'] = thread
            if forum is not None:
                item['chat']['is_forum'] = forum
            if topic_flag is not None:
                item['is_topic_message'] = topic_flag
        self.answers = [answer]
        self.assertTrue(await self.service.deliver_once(True))
        self.assertEqual(self.calls[0]['reply_to'], 81 if replying else None)
        self.assertEqual(self.media_ids(row['id']), [201, 203] if accepted else [None, None])
        self.assertEqual(self.outbox(row['id'])['delivered'], accepted)
        marker = self.store.get(albums.MARKER + str(row['id']))
        self.assertEqual(bool(marker and marker.get('held')), not accepted)
        self.assertEqual(await self.service.deliver_once(False), accepted)

    async def test_forum_reply_cannot_span_threads(self):
        await self.check_general([4, 9], forum=True, configured=True)

    async def test_forum_reply_cannot_span_threads_with_false_topic_flag(self):
        await self.check_general([4, 9], forum=True, topic_flag=False)

    async def test_non_forum_reply_cannot_span_threads(self):
        await self.check_general([4, 9])

    async def test_forum_reply_cannot_change_thread_without_topic_flag(self):
        await self.check_general([5, 5], forum=True)

    async def test_forum_reply_cannot_change_thread_with_false_topic_flag(self):
        await self.check_general([5, 5], forum=True, topic_flag=False)

    async def test_forum_reply_cannot_change_thread_with_true_topic_flag(self):
        await self.check_general([5, 5], forum=True, topic_flag=True)

    async def test_configured_forum_needs_no_response_flag(self):
        await self.check_general([5, 5], configured=True)

    async def test_topic_message_requires_a_thread(self):
        await self.check_general([None, None], forum=True, topic_flag=True)

    async def test_non_forum_reply_accepts_one_thread_without_flags(self):
        await self.check_general([5, 5], accepted=True)

    async def test_non_forum_reply_accepts_one_thread_with_false_flags(self):
        await self.check_general([5, 5], forum=False, topic_flag=False, accepted=True)

    async def test_non_reply_cannot_change_thread(self):
        await self.check_general([5, 5], forum=False, replying=False)

    async def test_a_reply_or_reaction_to_item_two_keeps_that_item(self):
        row = self.album()
        self.answers = [reply([501, 507, 509])]
        await self.service.deliver_once(True)
        update = {'update_id': 1, 'message': {'message_id': 600, 'from': {'id': 7, 'is_bot': False},
                                              'chat': {'id': CHAT, 'type': 'supergroup'}, 'message_thread_id': 4,
                                              'text': 'Fix this', 'reply_to_message': {'message_id': 507}}}
        self.assertEqual(self.store.accept(update), 'queued')
        saved = self.store.db.execute('SELECT text FROM messages WHERE telegram_message=600').fetchone()[0]
        self.assertEqual(saved, 'Replying to: Album item 2 of 3. Before and after\nFix this')
        target = stored_target(self.store, CHAT, 509)
        self.assertEqual((target['id'], target['telegram_message'], target['album_message'], target['album_position']),
                         (row['id'], 501, 509, 2))
        reaction = {'message_id': 509, 'chat': {'id': CHAT, 'type': 'supergroup'}, 'user': {'id': 7},
                    'old_reaction': [], 'new_reaction': [{'type': 'emoji', 'emoji': '👍'}]}
        self.assertEqual(self.store.accept({'update_id': 2, 'message_reaction': reaction}), 'queued')
        saved = self.store.db.execute('SELECT text,reacted_to FROM messages WHERE reacted_to=509').fetchone()
        self.assertEqual(saved[0], 'Replying to: Album item 3 of 3. Before and after\nReacted 👍')
        self.assertEqual(self.outbox(row['id'])['telegram_message'], 501)
        self.assertIsNone(stored_target(self.store, CHAT + 1, 509))

    async def test_an_uncertain_send_holds_the_album_and_only_its_topic(self):
        row = self.album(text=('word ' * 400).strip())
        with self.store.db:
            self.store.enqueue_report(OTHER, 'other topic')
        self.answers = [TelegramError('network-or-invalid-response', reason='timeout')]
        self.assertTrue(await self.service.deliver_once(True))
        held = self.outbox(row['id'])
        self.assertEqual((held['delivered'], held['retired']), (0, 0))
        self.assertGreater(held['next_attempt'], held['retry_scheduled'])
        self.assertTrue(self.store.get(albums.MARKER + str(row['id']))['held'])
        self.assertTrue(Path(row['image']).exists())
        self.assertEqual(self.problems('album-delivery-unknown'), 1)
        self.assertTrue(await self.service.deliver_once(False))
        self.assertEqual(self.calls[-1]['text'], 'other topic')
        self.assertFalse(self.store.outbox_has_pending())
        self.due(row['id'])
        self.assertTrue(await self.service.deliver_once(True))
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.problems('album-delivery-unknown'), 1)
        self.assertGreater(self.outbox(row['id'])['next_attempt'], 0)

    async def test_a_marker_without_receipt_after_restart_holds_without_sending(self):
        row = self.album()
        pending = self.store.pending_delivery(True)
        pending['media'] = albums.manifest(self.store, row['id'])
        albums.attempt(self.store, pending)
        service = Service(self.store, self.telegram, self.runner, self.root)
        service.record_start()
        self.assertTrue(await service.deliver_once(True))
        self.assertEqual(self.calls, [])
        self.assertTrue(self.store.get(albums.MARKER + str(row['id']))['held'])

    async def test_a_stale_marker_of_a_replaced_row_does_not_hold_it(self):
        row = self.album()
        with self.store.db:
            self.store.put(albums.MARKER + str(row['id']), {'fingerprint': 'v2:old', 'held': 1})
        self.answers = [reply([1, 2, 3])]
        await self.service.deliver_once(True)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.media_ids(row['id']), [1, 2, 3])

    async def test_resolve_retries_or_records_ids_only_for_a_held_album(self):
        row = self.album()
        refused = control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'retry': True})
        self.assertFalse(refused.ok)
        self.assertIn('not an album that waits', refused.text)
        self.answers = [TelegramError(502)]
        await self.service.deliver_once(True)
        for params, text in (({}, 'Supply ids'), ({'ids': '[1,2]'}, '3 Telegram message IDs'),
                             ({'ids': '[1,1,2]'}, '3 Telegram'), ({'ids': '[1,2,3]', 'retry': True}, 'Supply ids')):
            with self.subTest(params=params):
                result = control_api.call(self.store, 'outbox.resolve', dict(params, outbox=row['id']))
                self.assertFalse(result.ok)
                self.assertIn(text, result.text)
        worker = control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'retry': True}, source='mcp')
        self.assertFalse(worker.ok)
        self.assertTrue(control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'retry': True}).ok)
        self.answers = [reply([7, 8, 9])]
        await self.service.deliver_once(True)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.media_ids(row['id']), [7, 8, 9])
        second = self.album()
        self.answers = [TelegramError('network-or-invalid-response')]
        await self.service.deliver_once(True)
        result = control_api.call(self.store, 'outbox.resolve', {'outbox': second['id'], 'ids': '[20, 24, 21]'})
        self.assertTrue(result.ok, result.text)
        self.assertEqual(self.media_ids(second['id']), [20, 24, 21])
        self.assertEqual(self.outbox(second['id'])['telegram_message'], 20)
        self.assertFalse(Path(second['image']).parent.exists())
        self.assertFalse(await self.service.deliver_once(True))
        self.assertEqual(len(self.calls), 3)

    async def test_malformed_success_keeps_an_exception_receipt_and_never_resends(self):
        row = self.album()
        self.answers = [reply([501, 507])]
        await self.service.deliver_once(True)
        receipt = self.store.directory / 'outbox-exceptions' / ('%d.json' % row['id'])
        self.assertEqual(json.loads(receipt.read_text())[1], [501, 507])
        self.assertEqual(stat.S_IMODE(receipt.stat().st_mode), 0o600)
        self.due(row['id'])
        await self.service.deliver_once(True)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.outbox(row['id'])['delivered'], 0)

    async def test_a_permanent_rejection_retires_the_album_with_its_companions_once(self):
        row = self.album(text=('word ' * 400).strip())
        self.answers = [TelegramError(400, description='Bad Request: wrong file identifier')]
        await self.service.deliver_once(True)
        rows = [tuple(item) for item in self.store.db.execute('SELECT retired,delivered FROM outbox ORDER BY id')]
        self.assertEqual(rows, [(1, 0), (1, 0)])
        self.assertIsNone(self.store.get(albums.MARKER + str(row['id'])))
        self.assertFalse(Path(row['image']).parent.exists())
        self.assertFalse(await self.service.deliver_once())

    async def test_a_missing_staged_file_retires_the_album_without_a_text_fallback(self):
        row = self.album(count=2)
        Path(row['image']).unlink()
        await self.service.deliver_once(True)
        self.assertEqual(self.calls, [])
        self.assertEqual(self.outbox(row['id'])['retired'], 1)
        self.assertEqual(self.outbox(row['id'])['text'], 'Before and after')

    async def check_staged_swap(self, parent):
        row = self.album(count=2, buttons=[[{'text': 'Approve', 'callback_data': 'yes'}]])
        directory = Path(row['image']).parent
        second = directory / albums.manifest(self.store, row['id'])[1]['path']
        outside = tempfile.TemporaryDirectory()
        self.addCleanup(outside.cleanup)
        other = Path(outside.name)
        for path in directory.iterdir():
            (other / path.name).write_bytes(b'outside')
        target = other / second.name
        with self.assertRaises(control_api.Refused):
            control_api.resolve_image(self.store, str(target))
        token = self.root / 'test-token'
        token.write_text('fixture')
        api = Telegram(token, self.store)

        async def after_preflight(pending):
            if parent:
                directory.rename(directory.with_name('original'))
                directory.symlink_to(other, target_is_directory=True)
            else:
                second.rename(directory / 'original')
                second.symlink_to(target)
            self.assertEqual(second.resolve(strict=True), target.resolve(strict=True))
            return await api.send(pending)

        self.telegram.send = after_preflight
        with patch.object(api, '_request', return_value=reply([51, 55])) as request:
            self.assertTrue(await self.service.deliver_once(True))
        request.assert_not_called()
        rows = self.store.db.execute('SELECT delivered,retired FROM outbox WHERE id=? OR album_parent=?',
                                     (row['id'], row['id']))
        self.assertEqual(list(map(tuple, rows)), [(0, 1), (0, 1)])
        self.assertIsNone(self.store.get(albums.MARKER + str(row['id'])))
        self.assertEqual(self.media_ids(row['id']), [None, None])
        self.assertEqual(target.read_bytes(), b'outside')

    async def test_staged_parent_symlink_after_preflight_retires_without_http(self):
        await self.check_staged_swap(True)

    async def test_staged_file_symlink_after_preflight_retires_without_http(self):
        await self.check_staged_swap(False)

    async def test_a_rate_limit_clears_the_marker_and_waits(self):
        row = self.album()
        self.answers = [TelegramError(429, retry_after=30)]
        await self.service.deliver_once(True)
        held = self.outbox(row['id'])
        self.assertEqual((held['retired'], held['attempts']), (0, 1))
        self.assertIsNone(self.store.get(albums.MARKER + str(row['id'])))
        self.assertGreaterEqual(held['next_attempt'] - held['retry_scheduled'], 30)

    async def test_a_locked_commit_keeps_a_versioned_receipt_that_startup_settles(self):
        row = self.album()
        self.answers = [reply([501, 507, 509])]
        with patch.object(self.store, 'delivered', side_effect=sqlite3.OperationalError('database is locked')):
            with self.assertRaises(sqlite3.OperationalError):
                await self.service.deliver_once(True)
        receipt = self.store.directory / 'outbox-receipts' / ('%d.json' % row['id'])
        identity, ids = json.loads(receipt.read_text())
        self.assertTrue(identity.startswith('v2:'))
        self.assertEqual(ids, [501, 507, 509])
        self.assertTrue(Path(row['image']).exists())
        service = Service(self.store, self.telegram, self.runner, self.root)
        service.record_start()
        self.assertFalse(receipt.exists())
        self.assertEqual(self.media_ids(row['id']), [501, 507, 509])
        self.assertFalse(Path(row['image']).parent.exists())
        self.assertFalse(await service.deliver_once(True))
        self.assertEqual(len(self.calls), 1)

    async def test_a_receipt_for_a_changed_manifest_is_kept_for_diagnosis_and_never_applied(self):
        row = self.album()
        self.answers = [reply([501, 507, 509])]
        with patch.object(self.store, 'delivered', side_effect=sqlite3.OperationalError('database is locked')):
            with self.assertRaises(sqlite3.OperationalError):
                await self.service.deliver_once(True)
        with self.store.db:
            self.store.db.execute('UPDATE outbox_media SET start_timestamp=1 WHERE outbox=? AND position=0', (row['id'],))
        service = Service(self.store, self.telegram, self.runner, self.root)
        service.record_start()
        self.assertTrue((self.store.directory / 'outbox-exceptions' / ('%d.json' % row['id'])).exists())
        self.assertEqual(self.outbox(row['id'])['delivered'], 0)
        self.assertEqual(self.media_ids(row['id']), [None, None, None])

    async def test_text_and_one_image_queue_before_the_service_adds_the_album_schema(self):
        with self.store.db:
            self.store.db.execute('DROP TABLE outbox_media')
            self.store.db.execute('ALTER TABLE outbox DROP COLUMN album_parent')
        image = self.root / 'one.png'
        image.write_bytes(b'png')
        with self.store.db:
            text = control_api.call(self.store, 'telegram.send', {'text': 'ordinary'}, topic=TOPIC)
            single = control_api.call(self.store, 'telegram.send', {'text': 'one', 'image': str(image)}, topic=TOPIC)
            album = control_api.call(self.store, 'telegram.send', {'text': 'two', 'images': [{'path': str(image)}]},
                                     topic=TOPIC)
        self.assertTrue(text.ok, text.text)
        self.assertTrue(single.ok, single.text)
        self.assertFalse(album.ok)
        self.assertIn('upgrade', album.text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 2)

    async def test_rows_behind_a_held_album_do_not_hold_restart_and_other_topics_still_count(self):
        row = self.album()
        self.answers = [TelegramError(503)]
        await self.service.deliver_once(True)
        with self.store.db:
            self.store.enqueue_report(TOPIC, 'later in the held topic')
        self.assertIsNone(self.store.pending_delivery())
        self.assertFalse(self.store.outbox_has_pending())
        with self.store.db:
            self.store.enqueue_report(OTHER, 'other topic')
        self.assertTrue(self.store.outbox_has_pending())
        self.assertTrue(await self.service.deliver_once(False))
        self.assertFalse(self.store.outbox_has_pending())
        self.assertTrue(control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'ids': '[4,5,6]'}).ok)
        self.assertTrue(self.store.outbox_has_pending())
        self.assertTrue(await self.service.deliver_once(False))
        self.assertEqual(self.calls[-1]['text'], 'later in the held topic')

    async def test_a_rolled_back_resolve_keeps_the_files_and_the_hold(self):
        row = self.album()
        self.answers = [TelegramError(502), reply([21, 22, 23])]
        await self.service.deliver_once(True)
        with self.assertRaises(RuntimeError):
            with self.store.db:
                result = control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'ids': '[7,9,13]'})
                self.assertTrue(result.ok, result.text)
                self.assertTrue(Path(row['image']).exists())
                raise RuntimeError('rollback')
        self.assertEqual(self.outbox(row['id'])['delivered'], 0)
        self.assertEqual(self.media_ids(row['id']), [None, None, None])
        self.assertTrue(self.store.get(albums.MARKER + str(row['id']))['held'])
        self.assertTrue(Path(row['image']).exists())
        self.assertTrue(control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'retry': True}).ok)
        await self.service.deliver_once(True)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.media_ids(row['id']), [21, 22, 23])
        self.assertFalse(Path(row['image']).parent.exists())

    async def test_a_failed_startup_commit_keeps_the_receipt_and_the_files(self):
        row = self.album()
        self.answers = [reply([501, 507, 509])]
        with patch.object(self.store, 'delivered', side_effect=sqlite3.OperationalError('database is locked')):
            with self.assertRaises(sqlite3.OperationalError):
                await self.service.deliver_once(True)
        receipt = self.store.directory / 'outbox-receipts' / ('%d.json' % row['id'])

        def failing(db):
            db.rollback()
            raise sqlite3.OperationalError('commit failed')

        with patch.object(outbox_files.Connection, 'commit', failing), self.assertRaises(sqlite3.OperationalError):
            outbox_files.recover_accepted(self.store)
        self.assertTrue(receipt.exists())
        self.assertTrue(Path(row['image']).exists())
        self.assertEqual(self.media_ids(row['id']), [None, None, None])
        outbox_files.recover_accepted(self.store)
        self.assertFalse(receipt.exists())
        self.assertEqual(self.media_ids(row['id']), [501, 507, 509])
        self.assertFalse(Path(row['image']).parent.exists())

    async def test_settlement_refuses_a_row_whose_identity_or_manifest_changed(self):
        row = self.album()
        self.answers = [TelegramError(502)]
        await self.service.deliver_once(True)
        changes = (('UPDATE outbox SET created=created+60 WHERE id=?', 'UPDATE outbox SET created=created-60 WHERE id=?'),
                   ('UPDATE outbox_media SET start_timestamp=3 WHERE outbox=? AND position=0',
                    'UPDATE outbox_media SET start_timestamp=NULL WHERE outbox=? AND position=0'))
        for change, undo in changes:
            with self.store.db:
                self.store.db.execute(change, (row['id'],))
            for params in ({'ids': '[7,9,13]'}, {'retry': True}):
                with self.subTest(change=change, params=params):
                    result = control_api.call(self.store, 'outbox.resolve', dict(params, outbox=row['id']))
                    self.assertFalse(result.ok)
                    self.assertIn('not an album that waits', result.text)
            with self.store.db:
                self.store.db.execute(undo, (row['id'],))
        self.assertEqual((self.outbox(row['id'])['delivered'], self.media_ids(row['id'])), (0, [None, None, None]))
        self.assertTrue(control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'ids': '[7,9,13]'}).ok)

    async def test_accepted_ids_in_memory_never_reach_a_replaced_row(self):
        row = self.album()
        self.answers = [reply([31, 36, 41]), reply([51, 56, 61])]
        with patch.object(self.store, 'delivered', side_effect=sqlite3.OperationalError('database is locked')):
            with self.assertRaises(sqlite3.OperationalError):
                await self.service.deliver_once(True)
        with self.store.db:
            self.store.db.execute("UPDATE outbox SET created=created+10,text='replacement' WHERE id=?", (row['id'],))
        await self.service.deliver_once(True)
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.media_ids(row['id']), [51, 56, 61])
        (key,) = self.service.accepted
        outbox_files.record_accepted(self.store, self.service.accepted, key)
        self.assertEqual((self.service.accepted, self.media_ids(row['id'])), ({}, [51, 56, 61]))

    async def test_a_bad_reply_or_bad_cli_ids_hold_without_a_crash(self):
        cases = (({'message_id': 47}, [47]), (reply([91, 93, 1 << 63]), [91, 93]), (reply([5, 6, 7], group=[]), [5, 6, 7]))
        for answer, named in cases:
            with self.subTest(answer=answer):
                row = self.album()
                self.answers = [answer]
                self.assertTrue(await self.service.deliver_once(True))
                receipt = self.store.directory / 'outbox-exceptions' / ('%d.json' % row['id'])
                self.assertEqual(json.loads(receipt.read_text())[1], named)
                self.assertTrue(self.store.get(albums.MARKER + str(row['id']))['held'])
                self.assertEqual(self.service.accepted, {})
                for ids in ('[true,2,3]', '[0,2,3]', '[[1],2,3]', '[1,2,9223372036854775808]', '[1.0,2,3]', '{"a":1}'):
                    result = control_api.call(self.store, 'outbox.resolve', {'outbox': row['id'], 'ids': ids})
                    self.assertFalse(result.ok, ids)
                    self.assertIn('JSON list of the 3', result.text)
                self.assertTrue(control_api.call(self.store, 'outbox.resolve',
                                                 {'outbox': row['id'], 'ids': '[1,2,%d]' % ((1 << 63) - 1)}).ok)
        self.assertEqual(len(self.calls), 3)

    async def test_a_legacy_receipt_keeps_its_bytes(self):
        with self.store.db:
            row_id = self.store.enqueue_report(TOPIC, 'reply')
        with patch.object(self.store, 'delivered', side_effect=sqlite3.OperationalError('database is locked')):
            with self.assertRaises(sqlite3.OperationalError):
                await self.service.deliver_once(False)
        row = self.store.db.execute('SELECT o.*,t.chat,t.thread FROM outbox o JOIN topics t ON t.id=o.topic WHERE o.id=?',
                                    (row_id,)).fetchone()
        receipt = self.store.directory / 'outbox-receipts' / ('%d.json' % row_id)
        self.assertEqual(receipt.read_bytes(), json.dumps([outbox_files.fingerprint(row), 1001]).encode())


if __name__ == '__main__':
    unittest.main()
