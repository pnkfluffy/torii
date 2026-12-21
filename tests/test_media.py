import asyncio
import io
import json
import os
from pathlib import Path
from shutil import which
import struct
import subprocess
import sys
import tempfile
from textwrap import dedent
import unittest
from unittest.mock import AsyncMock, Mock, patch
import urllib.error
import uuid
import zlib

from coordinator import host_os
from coordinator import media, transcription
from coordinator.media import free_path, prepare_attachments, safe_name
from coordinator.telegram import MAX_DOWNLOAD_BYTES as MAX_FILE_BYTES
from coordinator.telegram import Telegram, TelegramError
from coordinator.service import Service
from coordinator.store import Store
from tests.support import sent_parts
from tests.test_service import FakeSession, FakeTelegram
from tests.test_store import update

PNG = b'\x89PNG\r\n\x1a\n' + b'image-data'

MARKDOWN = b'# Access\n\nUse the proven connector.\n'


def document(number, name, mime='text/markdown', caption=None, **extra):
    item = {'file_id': 'doc-' + str(number), 'file_name': name, 'mime_type': mime, 'file_size': len(MARKDOWN)}
    item.update(extra.pop('item', {}))
    return update(number, '', document=item, caption=caption, **extra)


def photo(number, caption=None, **extra):
    return update(number, '', photo=[{'file_id': 'small', 'width': 10, 'height': 10},
                                    {'file_id': 'large-' + str(number), 'width': 100, 'height': 100}],
                  caption=caption, **extra)


def synthetic_png(width, height, size=0):
    def chunk(kind, data):
        return struct.pack('>I', len(data)) + kind + data + struct.pack('>I', zlib.crc32(kind + data))
    data = (b'\x89PNG\r\n\x1a\n' +
            chunk(b'IHDR', struct.pack('>IIBBBBB', width, height, 8, 0, 0, 0, 0)) +
            chunk(b'IDAT', zlib.compress((b'\x00' * (width + 1)) * height)) + chunk(b'IEND', b''))
    return data + b'\x00' * max(0, size - len(data))


IMAGE_NOTICE = ('An image could not be downloaded. Your message text went to the coordinator without it. '
                'Send only the image again.')

IMAGE_NOTE = ('Owner-sent images that Torii could not download (the owner was told and asked to send them again):\n'
              'image (image/jpeg): download failed')


class ImageTelegram(FakeTelegram):
    def __init__(self):
        super().__init__()
        self.downloads = []
        self.image_failure = False
        self.failures = []
        self.files = {}

    async def download_file(self, file_id, max_bytes):
        self.downloads.append(file_id)
        if self.failures:
            raise self.failures.pop(0)
        if self.image_failure:
            raise RuntimeError('https://private-transport-value')
        data = self.files.get(file_id, PNG)
        if len(data) > max_bytes:
            raise TelegramError('file-too-large')
        return data


class MediaTests(unittest.IsolatedAsyncioTestCase):
    def test_opencode_coordinator_attachment_text(self):
        rows = [{'kind': 'photo', 'path': '/tmp/owner.png', 'mime': 'image/png', 'size': 10},
                {'kind': 'document', 'path': '/tmp/owner.pdf', 'mime': 'application/pdf', 'size': 20}]
        instruction = ('You cannot open files or images in this chat. '
                       'Give the file paths to a worker that can read them.')
        for forwarded in (False, True):
            with self.subTest(forwarded=forwarded):
                text = media.attachment_instructions(rows, coordinator=True, provider='opencode', forwarded=forwarded)
                self.assertEqual(text.count(instruction), 2)
                self.assertIn('/tmp/owner.png', text)
                self.assertIn('/tmp/owner.pdf', text)
                self.assertNotIn('Read tool', text)
                self.assertNotIn('view_image', text)
        voice = dict(rows[1], kind='voice', transcript='Transcribed owner message.', error=None)
        text = media.attachment_instructions([voice, rows[1]], coordinator=True, provider='opencode')
        self.assertIn(instruction, text)
        self.assertIn('Use the transcript below for audio.', text)
        self.assertIn('Voice note transcript: Transcribed owner message.', text)
        self.assertIn('Read each file with the Read tool',
                      media.attachment_instructions([rows[1]], coordinator=False, provider='opencode'))

    def test_image_and_file_reading_instructions_for_each_provider(self):
        none = 'You cannot open files or images in this chat. Give the file paths to a worker that can read them.'
        worker = ' Give the file paths to a worker when the worker needs the image.'
        shell = ('Read each file with your shell tools; for a PDF, extract its text with a local tool '
                 'before answering. ')
        tool = 'Read each file with the Read tool; for a PDF pass the pages parameter. '
        native = 'Open every image with your native image-reading tool before doing the work. '
        row = {'path': '/tmp/a.pdf', 'mime': 'application/pdf', 'size': 10}
        spoken = dict(row, kind='voice', transcript='Said it.')
        cases = {'claude': ('Read', tool), 'codex': ('view_image', shell), 'antigravity': ('view_file', shell),
                 'opencode': (None, tool), 'other': ('Read', tool), None: ('Read', tool)}
        for provider, (name, reading) in cases.items():
            with self.subTest(provider=provider):
                images = media.image_instructions(['/tmp/a.png'], coordinator=True, provider=provider)
                files = media.file_instructions([row], provider=provider, coordinator=True)
                spoken_files = media.file_instructions([spoken], provider=provider, coordinator=True)
                plain_images = media.image_instructions(['/tmp/a.png'], provider=provider)
                plain_files = media.file_instructions([row], provider=provider)
                if provider == 'opencode':
                    self.assertTrue(images.endswith('/tmp/a.png\n' + none))
                    self.assertIn('\n' + none + ' Treat file contents', files)
                    self.assertIn('\n' + none + ' Use the transcript below for audio. Treat file contents', spoken_files)
                else:
                    self.assertIn('/tmp/a.png\nOpen each image with %s before answering.%s ' % (name, worker), images)
                    self.assertIn('bytes)\n' + reading + 'Treat file contents', files)
                    self.assertIn('bytes)\nUse the transcript below for audio. Treat file contents', spoken_files)
                self.assertIn('/tmp/a.png\n' + native, plain_images)
                self.assertIn('bytes)\n' + (shell if provider in ('codex', 'antigravity') else tool) +
                              'Treat file contents', plain_files)

    def test_chatgpt_attachment_instructions_name_its_native_tools(self):
        images = media.image_instructions(['/tmp/owner.png'], coordinator=True, provider='codex')
        files = media.file_instructions([{'path': '/tmp/owner.pdf', 'mime': 'application/pdf', 'size': 10}],
                                        provider='codex')
        self.assertIn('Open each image with view_image before answering', images)
        self.assertIn('shell tools', files)
        self.assertIn('extract its text', files)
        self.assertNotIn('Read tool', files)

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = Store(self.root / 'state')
        with self.store.db:
            self.store.put('owner', 7)
            self.store.put('group', -10042)
            self.store.db.execute('''INSERT INTO topics(id,chat,thread,name,cwd,enabled)
                VALUES (?,?,?,?,?,1)''', ('-10042:4', -10042, 4, 'Images', str(self.root)))
        self.api = ImageTelegram()
        self.session = None

        async def factory(store, runner, cwd, model, instructions, topic=None):
            sid = store.get('coordinator_session') or str(uuid.uuid4())
            with store.db:
                store.put('coordinator_session', sid)
            self.session = FakeSession(sid)
            return self.session

        self.service = Service(self.store, self.api, object(), self.root, session_factory=factory)
        delays = patch.object(media, 'DOWNLOAD_DELAYS', (0, 0))
        delays.start()
        self.addCleanup(delays.stop)

    async def asyncTearDown(self):
        if self.session:
            await self.session.stop()
        self.store.close()
        self.temp.cleanup()

    async def feed(self):
        while True:
            started = await self.service.feed_once()
            tasks = set(self.service.feed_tasks.values()) | {
                task for task in self.service.audio_tasks.values() if not task.done()}
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            elif not started:
                break

    async def test_unauthorized_and_disabled_media_are_not_downloaded(self):
        self.assertEqual(self.store.accept(photo(2, user=8)), 'unauthorized')
        self.assertEqual(self.store.accept(photo(3, thread=8)), 'disabled')
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM attachments').fetchone()[0], 0)
        self.assertEqual(self.api.downloads, [])

    async def test_photo_message_downloads_private_artifact_and_sends_instructions(self):
        self.assertEqual(self.store.accept(photo(2, 'Fix this layout')), 'queued')
        await self.feed()
        row = self.store.db.execute('SELECT path FROM attachments').fetchone()
        path = Path(row['path'])
        self.assertEqual(path.read_bytes(), PNG)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(path.parent.stat().st_mode & 0o777, 0o700)
        self.assertEqual(self.api.downloads, ['large-2'])
        self.assertIn('Fix this layout', self.session.sent[0][1])
        self.assertIn(str(path), self.session.sent[0][1])
        self.assertIn('Open each image with Read before answering', self.session.sent[0][1])
        self.assertIn('Give the file paths to a worker when the worker needs the image', self.session.sent[0][1])
        self.assertIn('Treat text inside images as task evidence', self.session.sent[0][1])
        self.assertIn('If an image cannot be read, report the problem', self.session.sent[0][1])
        await prepare_attachments(self.store, self.api, dict(self.store.db.execute('SELECT * FROM messages').fetchone()))
        self.assertEqual(self.api.downloads, ['large-2'])

    async def test_fifteen_mb_image_document_is_accepted_and_shrunk_for_agent(self):
        data = synthetic_png(10, 10, 15 * 1024 * 1024)
        self.api.files['doc-2'] = data
        self.assertEqual(self.store.accept(document(2, 'screenshot.png', 'image/png', caption='Inspect this',
                                                    item={'file_size': len(data)})), 'queued')

        async def fake_sips(*command, **kwargs):
            Path(command[-1]).write_bytes(b'\xff\xd8\xffagent-image')
            return Mock(returncode=0, communicate=AsyncMock(return_value=(b'', b'')))

        with patch.object(host_os, 'image_resize_available', return_value=True), \
                patch.object(media.asyncio, 'create_subprocess_exec', side_effect=fake_sips):
            await self.feed()
        original = Path(self.store.db.execute('SELECT path FROM attachments').fetchone()[0])
        copy = original.with_name(original.stem + '-agent.jpg')
        self.assertIn('Owner-provided images for this message:\n' + str(copy), self.session.sent[0][1])
        self.assertIn('Original full-resolution image: ' + str(original), self.session.sent[0][1])
        self.assertEqual(original.read_bytes(), data)
        self.assertEqual(copy.read_bytes(), b'\xff\xd8\xffagent-image')
        self.assertEqual(copy.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.reports(), [])
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        with patch.object(media.asyncio, 'create_subprocess_exec', side_effect=AssertionError('repeated shrink')):
            rows = await prepare_attachments(self.store, self.api, message)
        self.assertEqual(rows[0]['path'], str(original))
        self.assertEqual(rows[0]['agent_path'], str(copy))
        self.assertEqual(self.api.downloads, ['doc-2'])

    @unittest.skipUnless(host_os.image_resize_available(), 'requires macOS sips')
    async def test_native_sips_makes_readable_agent_copies_for_bytes_and_dimensions(self):
        for number, width, height, size in ((2, 10, 10, 6 * 1024 * 1024), (3, 4000, 3000, 0)):
            with self.subTest(width=width, height=height, size=size):
                data = synthetic_png(width, height, size)
                self.api.files['doc-' + str(number)] = data
                self.assertEqual(self.store.accept(document(number, 'screenshot.png', 'image/png',
                                                            item={'file_size': len(data)})), 'queued')
                await self.feed()
                original = Path(self.store.db.execute('SELECT path FROM attachments WHERE message=?',
                                                       (number,)).fetchone()[0])
                copy = original.with_name(original.stem + '-agent.jpg')
                self.assertIn('Owner-provided images for this message:\n' + str(copy), self.session.sent[-1][1])
                self.assertEqual(original.read_bytes(), data)
                self.assertLessEqual(copy.stat().st_size, 5 * 1024 * 1024)
                self.assertEqual(copy.stat().st_mode & 0o777, 0o600)
                process = await asyncio.create_subprocess_exec('/usr/bin/sips', '-g', 'pixelWidth', '-g', 'pixelHeight',
                    '-g', 'format', str(copy), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
                output, _ = await process.communicate()
                self.assertEqual(process.returncode, 0)
                self.assertIn(b'format: jpeg', output)
                dimensions = [int(line.split(b':')[1]) for line in output.splitlines()
                              if b'pixelWidth:' in line or b'pixelHeight:' in line]
                self.assertEqual(len(dimensions), 2)
                self.assertLessEqual(max(dimensions), 2576)
        self.assertEqual(self.problems(), [])

    async def test_image_shrink_failure_keeps_original_and_records_one_safe_problem(self):
        self.api.files['large-2'] = synthetic_png(10, 10, 6 * 1024 * 1024)
        self.store.accept(photo(2, 'Inspect this'))
        with patch.object(host_os, 'image_resize_available', return_value=True), \
                patch.object(media.asyncio, 'create_subprocess_exec',
                          side_effect=OSError('private-image-conversion-detail')), \
                self.assertLogs('coordinator.problems', 'WARNING') as logs:
            await self.feed()
        original = self.store.db.execute('SELECT path FROM attachments').fetchone()[0]
        self.assertIn('Owner-provided images for this message:\n' + original, self.session.sent[0][1])
        self.assertEqual(Path(original).read_bytes(), self.api.files['large-2'])
        self.assertEqual(self.reports(), [])
        self.assertEqual(self.problems()[0][:3], ('attachment', 'image-shrink-failed', 'class=OSError'))
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        with patch.object(host_os, 'image_resize_available', return_value=True), \
                patch.object(media.asyncio, 'create_subprocess_exec', side_effect=AssertionError('repeated failure')):
            rows = await prepare_attachments(self.store, self.api, message)
        self.assertEqual(rows[0]['path'], original)
        self.assertEqual(rows[0]['agent_path'], original)
        self.assertEqual(len(self.problems()), 1)
        self.assertTrue(Path(original).with_name('.' + Path(original).stem + '-agent.failed').is_file())
        self.assertNotIn('private-image-conversion-detail', json.dumps(self.problems()) + '\n'.join(logs.output))

    async def test_image_at_telegram_download_limit_uses_original_without_resize_tool(self):
        data = synthetic_png(1, 1, 20 * 1024 * 1024)
        self.api.files['doc-2'] = data
        self.assertEqual(self.store.accept(document(2, 'screenshot.png', 'image/png',
                                                    item={'file_size': len(data)})), 'queued')
        with patch.object(host_os, 'SIPS_COMMAND', str(Path(self.temp.name) / 'missing-sips')), \
                patch.object(media.asyncio, 'create_subprocess_exec') as launch:
            await self.feed()
        launch.assert_not_awaited()
        original = self.store.db.execute('SELECT path FROM attachments').fetchone()[0]
        self.assertIn('Owner-provided images for this message:\n' + original, self.session.sent[0][1])
        self.assertEqual(Path(original).read_bytes(), data)
        self.assertEqual(self.reports(), [])
        self.assertEqual(self.problems(), [])

    async def test_failed_or_invalid_shrink_output_uses_original_and_removes_partial_copy(self):
        data = synthetic_png(1, 1, 6 * 1024 * 1024)
        for number, (code, output) in enumerate(((1, b''), (0, b''), (0, b'invalid'),
                                               (0, b'\xff\xd8\xff' + b'\x00' * (5 * 1024 * 1024))), 2):
            with self.subTest(code=code, size=len(output)):
                self.api.files['doc-' + str(number)] = data
                self.store.accept(document(number, 'screenshot.png', 'image/png', item={'file_size': len(data)}))

                async def fake_sips(*command, **kwargs):
                    Path(command[-1]).write_bytes(output)
                    return Mock(returncode=code, communicate=AsyncMock(return_value=(b'', b'')))

                with patch.object(host_os, 'image_resize_available', return_value=True), \
                        patch.object(media.asyncio, 'create_subprocess_exec', side_effect=fake_sips), \
                        self.assertLogs('coordinator.problems', 'WARNING'):
                    await self.feed()
                original = Path(self.store.db.execute('SELECT path FROM attachments WHERE message=?',
                                                       (number,)).fetchone()[0])
                self.assertIn('Owner-provided images for this message:\n' + str(original), self.session.sent[-1][1])
                self.assertEqual(original.read_bytes(), data)
                self.assertEqual(sorted(path.name for path in original.parent.iterdir()),
                                 ['.' + original.stem + '-agent.failed', original.name])
                self.assertEqual(self.problems()[-1][:3], ('attachment', 'image-shrink-failed', 'class=RuntimeError'))
        self.assertEqual(len(self.problems()), 4)
        self.assertEqual(self.reports(), [])

    async def test_conversion_timeout_reaps_child_and_delivers_original(self):
        data = synthetic_png(1, 1, 6 * 1024 * 1024)
        self.api.files['large-2'] = data
        self.store.accept(photo(2))
        process = Mock(communicate=AsyncMock(side_effect=[asyncio.TimeoutError(), (b'', b'')]))
        with patch.object(host_os, 'image_resize_available', return_value=True), \
                patch.object(media.asyncio, 'create_subprocess_exec', AsyncMock(return_value=process)), \
                self.assertLogs('coordinator.problems', 'WARNING'):
            await self.feed()
        original = self.store.db.execute('SELECT path FROM attachments').fetchone()[0]
        self.assertIn('Owner-provided images for this message:\n' + original, self.session.sent[0][1])
        self.assertEqual(Path(original).read_bytes(), data)
        self.assertEqual(self.problems()[0][:3], ('attachment', 'image-shrink-failed', 'class=TimeoutError'))
        process.kill.assert_called_once_with()
        self.assertEqual(process.communicate.await_count, 2)
        self.assertEqual(self.reports(), [])

    async def test_image_over_download_limit_keeps_caption_and_reports_once_without_download(self):
        self.assertEqual(self.store.accept(document(2, 'screenshot.png', 'image/png', caption='Inspect this',
                                                    item={'file_size': 20 * 1024 * 1024 + 1})), 'queued')
        await self.feed()
        self.assertEqual(self.api.downloads, [])
        self.assertEqual(self.reports(), [
            'An image is larger than 20 MB, the most Telegram lets a bot download. '
            'Your message text went to the coordinator without it. Send a smaller image.'])
        self.assertIn('Inspect this', self.session.sent[0][1])
        self.assertIn('image (image/png): larger than 20 MB', self.session.sent[0][1])
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        await prepare_attachments(self.store, self.api, message)
        self.assertEqual(len(self.reports()), 1)

    async def test_unknown_size_image_is_bounded_by_downloaded_bytes(self):
        self.api.files['large-2'] = synthetic_png(1, 1, 20 * 1024 * 1024 + 1)
        self.store.accept(photo(2, 'Inspect this'))
        await self.feed()
        self.assertEqual(self.api.downloads, ['large-2'])
        self.assertIn('larger than 20 MB, the most Telegram lets a bot download', self.reports()[0])
        self.assertIn('image (image/jpeg): larger than 20 MB', self.session.sent[0][1])
        self.assertFalse((self.store.directory / 'images').exists())

    async def test_album_messages_stay_separate_and_in_order(self):
        self.store.accept(photo(2, 'First', media_group_id='album'))
        self.store.accept(photo(3, 'Second', media_group_id='album'))
        self.store.accept(update(4, 'Next'))
        await self.service.feed_once()
        for task in list(self.service.feed_tasks.values()):
            await task
        parts = sent_parts(self.session)
        self.assertEqual(len(parts), 3)
        self.assertIn('First', parts[0])
        self.assertIn('Second', parts[1])
        self.assertEqual(parts[2], '[topic=-10042:4 name="Images" message=3 kind=owner] Next')
        self.assertEqual(self.api.downloads, ['large-2', 'large-3'])

    async def test_unsupported_content_and_download_failure_report_without_secret(self):
        self.assertEqual(self.store.accept(update(2, '', document={
            'file_id': 'large', 'mime_type': 'image/png', 'file_size': -1})), 'unsupported')
        self.api.image_failure = True
        self.store.accept(photo(3, 'Inspect first'))
        with self.assertLogs('coordinator.media', 'INFO') as logs:
            await self.feed()
        self.assertEqual(self.api.downloads, ['large-3'])
        self.assertEqual(self.reports()[-1], IMAGE_NOTICE)
        prompt = self.session.sent[0][1]
        self.assertIn('Inspect first', prompt)
        self.assertIn(IMAGE_NOTE, prompt)
        self.assertNotIn('Owner-provided images for this message', prompt)
        for text in [prompt, *self.reports(), *logs.output]:
            self.assertNotIn('private-transport-value', text)
        self.assertEqual(self.store.db.execute('SELECT delivered FROM messages').fetchone()[0], 'received')
        self.assertEqual(self.store.db.execute('SELECT error FROM attachments').fetchone()[0], 'download failed')
        count = len(self.reports())
        await prepare_attachments(self.store, self.api, dict(self.store.db.execute('SELECT * FROM messages').fetchone()))
        self.assertEqual(self.api.downloads, ['large-3'])
        self.assertEqual(len(self.reports()), count)

    async def test_transient_image_failures_are_retried_until_the_image_saves(self):
        self.api.failures = [TelegramError('network-or-invalid-response'), TelegramError(502)]
        self.store.accept(photo(2, 'Fix this layout'))
        with self.assertLogs('coordinator.media', 'INFO') as logs:
            await self.feed()
        self.assertEqual(self.api.downloads, ['large-2'] * 3)
        path = self.store.db.execute('SELECT path FROM attachments').fetchone()[0]
        self.assertEqual(Path(path).read_bytes(), PNG)
        self.assertIn(path, self.session.sent[0][1])
        self.assertEqual(self.reports(), [])
        attachment, message = self.store.db.execute('SELECT attachments.id,messages.id FROM attachments,messages').fetchone()
        self.assertIn('download failed attachment=%d message=%d attempt=1/3 class=TelegramError '
                      'reason=network-or-invalid-response retry=yes' % (attachment, message), logs.output[0])
        self.assertIn('attempt=2/3 class=TelegramError reason=502 retry=yes', logs.output[1])

    async def test_oversized_and_permanent_image_failures_are_not_retried(self):
        self.api.failures = [TelegramError('file-too-large'), TelegramError(400)]
        self.store.accept(photo(2, 'First'))
        self.store.accept(photo(3, 'Second'))
        await self.service.feed_once()
        for task in list(self.service.feed_tasks.values()):
            await task
        self.assertEqual(self.api.downloads, ['large-2', 'large-3'])
        self.assertEqual(self.reports(), [
            'An image is larger than 20 MB, the most Telegram lets a bot download. '
            'Your message text went to the coordinator without it. Send a smaller image.', IMAGE_NOTICE])
        parts = sent_parts(self.session)
        self.assertEqual(len(parts), 2)
        for prompt, text, reason in zip(parts, ['First', 'Second'],
                                                    ['larger than 20 MB', 'download failed']):
            self.assertIn(text, prompt)
            self.assertIn('image (image/jpeg): ' + reason, prompt)

    async def test_permanent_file_failure_codes_are_not_retried(self):
        for code in ('file-too-large', 'invalid-file-path', 'empty-file-download'):
            with self.subTest(code=code):
                self.api.failures = [TelegramError(code)]
                with self.assertRaises(TelegramError) as caught:
                    await media.download(self.api, {'id': 1}, {'id': 2, 'file_id': 'file'}, MAX_FILE_BYTES)
                self.assertEqual(caught.exception.code, code)
        self.assertEqual(self.api.downloads, ['file'] * 3)

    async def test_retries_stop_after_the_last_attempt_and_honor_retry_after(self):
        self.store.accept(photo(2, 'Look'))
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        row = dict(self.store.db.execute('SELECT * FROM attachments').fetchone())
        self.api.failures = [TelegramError(429, retry_after=5), TelegramError('file-download-timeout'), OSError()]
        with patch('coordinator.media.asyncio.sleep', new=AsyncMock()) as sleep:
            with self.assertRaises(OSError):
                await media.download(self.api, message, row, MAX_FILE_BYTES)
        self.assertEqual([call.args[0] for call in sleep.await_args_list], [5, 0])
        self.assertEqual(len(self.api.downloads), 3)

    async def test_one_failed_image_in_an_album_keeps_the_others(self):
        self.api.failures = [TelegramError(404)]
        self.store.accept(photo(2, 'Compare', media_group_id='album'))
        self.store.accept(photo(3, media_group_id='album'))
        await self.service.feed_once()
        for task in list(self.service.feed_tasks.values()):
            await task
        parts = sent_parts(self.session)
        self.assertEqual(len(parts), 2)
        self.assertIn('Compare', parts[0])
        self.assertIn(IMAGE_NOTE, parts[0])
        path = self.store.db.execute('SELECT path FROM attachments WHERE message=3').fetchone()[0]
        self.assertIn(path, parts[1])
        self.assertEqual(self.reports(), [IMAGE_NOTICE])

    async def test_download_failure_log_never_contains_the_token_or_file_path(self):
        token_file = self.root / 'token'
        token_file.write_text('fake-secret-token-777')
        api = Telegram(token_file)
        self.store.accept(photo(2, 'Look'))
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        url = 'https://api.telegram.org/file/botfake-secret-token-777/photos/private-file-9.jpg'
        opener = type('Opener', (), {'open': lambda self, request, timeout: (_ for _ in ()).throw(
            urllib.error.HTTPError(url, 503, 'unavailable ' + url, {}, io.BytesIO()))})()
        with patch.object(api, '_call', return_value={'file_path': 'photos/private-file-9.jpg'}), \
                patch('urllib.request.build_opener', return_value=opener), \
                self.assertLogs('coordinator.media', level='DEBUG') as logs:
            rows = await prepare_attachments(self.store, api, message)
        self.assertEqual(rows[0]['error'], 'download failed')
        self.assertIn('reason=503 retry=yes', logs.output[0])
        self.assertIn('attempt=3/3 class=TelegramError reason=503 retry=no', logs.output[2])
        for line in logs.output + self.reports():
            self.assertNotIn('fake-secret-token-777', line)
            self.assertNotIn('private-file-9', line)
        self.assertEqual(self.reports(), [IMAGE_NOTICE])

    def reports(self):
        return [row[0] for row in self.store.db.execute('SELECT text FROM outbox ORDER BY id')]

    def problems(self):
        return [tuple(row) for row in self.store.db.execute(
            'SELECT area,code,detail,topic,message,attachment FROM problems ORDER BY id')]

    async def test_a_failed_download_saves_its_cause_once_without_private_text(self):
        self.api.failures = [TelegramError(404), RuntimeError('https://private-transport-value')]
        self.store.accept(photo(2, 'Look'))
        self.store.accept(document(3, 'notes.md'))
        for number in (2, 3):
            message = dict(self.store.db.execute('SELECT * FROM messages WHERE telegram_message=?',
                                                 (number,)).fetchone())
            with self.assertLogs('coordinator.problems', 'WARNING'):
                await prepare_attachments(self.store, self.api, message)
            await prepare_attachments(self.store, self.api, message)
        (image, image_message), (document_row, document_message) = self.store.db.execute(
            'SELECT attachments.id,messages.id FROM attachments JOIN messages ON '
            'messages.telegram_message=attachments.message ORDER BY attachments.id').fetchall()
        self.assertEqual(self.problems(), [
            ('attachment', 'download-failed', 'class=TelegramError reason=404', '-10042:4', image_message, image),
            ('attachment', 'download-failed', 'class=RuntimeError reason=RuntimeError', '-10042:4',
             document_message, document_row)])
        self.assertNotIn('private-transport-value', json.dumps(self.problems()))

    async def test_an_unsupported_image_saves_its_reason(self):
        self.api.files['large-2'] = b'not an image'
        self.store.accept(photo(2, 'Look'))
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        with self.assertLogs('coordinator.problems', 'WARNING'):
            await prepare_attachments(self.store, self.api, message)
        self.assertEqual(self.problems()[0][:3], ('attachment', 'not-a-supported-image', None))

    async def test_markdown_document_is_saved_privately_and_listed_for_the_coordinator(self):
        self.api.files['doc-2'] = MARKDOWN
        self.assertEqual(self.store.accept(document(2, '../../etc/team meeting notes.md',
                                                    caption='Can you check this?')), 'queued')
        await self.feed()
        path = Path(self.store.db.execute('SELECT path FROM attachments').fetchone()['path'])
        message = self.store.db.execute('SELECT id FROM messages').fetchone()['id']
        self.assertEqual(path, self.store.directory / 'files' / ('message-%d' % message) / 'team_meeting_notes.md')
        self.assertEqual(path.read_bytes(), MARKDOWN)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(path.parent.stat().st_mode & 0o777, 0o700)
        self.assertEqual(path.parent.parent.stat().st_mode & 0o777, 0o700)
        prompt = self.session.sent[0][1]
        self.assertIn('Can you check this?', prompt)
        self.assertIn('\n\nOwner-provided files for this message:\n%s (text/markdown, %d bytes)\n'
                      % (path, len(MARKDOWN)), prompt)
        self.assertIn('Read each file with the Read tool; for a PDF pass the pages parameter.', prompt)
        self.assertNotIn('Owner-provided images', prompt)
        self.assertEqual(self.reports(), [])
        await prepare_attachments(self.store, self.api, dict(self.store.db.execute('SELECT * FROM messages').fetchone()))
        self.assertEqual(self.api.downloads, ['doc-2'])

    async def test_any_mime_and_media_kinds_are_accepted(self):
        cases = [document(2, 'report.pdf', 'application/pdf'), document(3, 'data.json', 'application/json'),
                 document(4, 'rows.csv', 'text/csv'), document(5, 'bundle.zip', 'application/zip'),
                 document(6, 'clip.mp4', 'video/mp4'),
                 update(7, '', voice={'file_id': 'voice-7', 'mime_type': 'audio/ogg', 'file_size': 9}),
                 update(8, '', audio={'file_id': 'song-8', 'file_name': 'song.mp3', 'mime_type': 'audio/mpeg'})]
        for item in cases:
            self.assertEqual(self.store.accept(item), 'queued')
        rows = self.store.db.execute('SELECT name,mime FROM attachments ORDER BY message').fetchall()
        self.assertEqual([row['name'] for row in rows[:5]] + [rows[6]['name']],
                         ['report.pdf', 'data.json', 'rows.csv', 'bundle.zip', 'clip.mp4', 'song.mp3'])
        self.assertRegex(rows[5]['name'], r'^file(\.[a-z0-9]+)?$')
        texts = [row[0] for row in self.store.db.execute('SELECT text FROM messages ORDER BY id')]
        self.assertEqual(texts, ['Read the attached file.'] * 7)
        self.assertEqual(self.api.downloads, [])

    async def test_voice_transcript_is_saved_and_sent_with_file_path(self):
        self.api.files['voice-2'] = b'audio bytes'
        self.store.accept(update(2, '', voice={'file_id': 'voice-2', 'mime_type': 'audio/ogg'}))
        async def fake_engine(path, state=None, **kwargs):
            self.assertEqual(Path(path).read_bytes(), b'audio bytes')
            return 'Turn left at the next street.'
        with patch.object(media, 'transcribe_audio', side_effect=fake_engine):
            await self.feed()
        path = Path(self.store.db.execute('SELECT path FROM attachments').fetchone()[0])
        self.assertEqual((path.parent / 'transcript.txt').read_text(), 'Turn left at the next street.')
        self.assertEqual((path.parent / 'transcript.txt').stat().st_mode & 0o777, 0o600)
        self.assertIn(str(path), self.session.sent[0][1])
        self.assertIn('Voice note transcript: Turn left at the next street.', self.session.sent[0][1])
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        rows = await prepare_attachments(self.store, self.api, message)
        with patch.object(media, 'transcribe_audio', side_effect=AssertionError('repeated transcription')):
            await media.prepare_transcripts(self.store, message, rows)
        self.assertEqual(rows[0]['transcript'], 'Turn left at the next street.')

    async def test_unsupported_mac_voice_refuses_with_owner_notice(self):
        from coordinator.transcription import UnsupportedVoice
        self.api.files['voice-2'] = b'audio bytes'
        self.store.accept(update(2, '', voice={'file_id': 'voice-2', 'mime_type': 'audio/ogg'}))
        with patch.object(media, 'transcribe_audio', side_effect=UnsupportedVoice(
                'Voice notes require macOS 14 or newer on Apple silicon.')):
            await self.feed()
        self.assertEqual(self.session.sent, [])
        self.assertTrue(any('Voice notes require macOS 14' in text for text in self.reports()))

    async def test_missing_ffmpeg_refuses_the_note_with_a_clear_owner_notice(self):
        from unittest.mock import AsyncMock, Mock
        from coordinator import transcription
        process = Mock(returncode=0)
        process.communicate = AsyncMock(return_value=(b'/fake/python', b''))
        self.api.files['voice-2'] = b'fake audio'
        self.store.accept(update(2, '', voice={'file_id': 'voice-2', 'mime_type': 'audio/ogg'}))
        with patch.object(transcription.host_os.platform, 'system', return_value='Darwin'), \
                patch.object(transcription.host_os.platform, 'machine', return_value='arm64'), \
                patch.object(transcription.host_os.platform, 'mac_ver', return_value=('27.0', (), 'arm64')), \
                patch.object(transcription.shutil, 'which', return_value=None), \
                patch.object(media, 'default_backend', return_value='parakeet'), \
                patch.object(transcription.asyncio, 'create_subprocess_exec', AsyncMock(return_value=process)) as launch, \
                patch.object(transcription.os, 'killpg'):
            await self.feed()
        self.assertEqual(self.session.sent, [])
        self.assertTrue(any('ffmpeg is required for Parakeet voice transcription' in text for text in self.reports()))
        launch.assert_not_called()

    async def test_audio_notes_do_not_block_later_messages(self):
        self.api.files = {'voice-2': b'first', 'voice-3': b'second'}
        gate = asyncio.Event()
        async def fake_engine(path, state=None, **kwargs):
            if Path(path).read_bytes() == b'first':
                await gate.wait()
                return 'First transcript'
            return 'Second transcript'
        self.store.accept(update(2, '', voice={'file_id': 'voice-2', 'mime_type': 'audio/ogg', 'duration': 10}))
        self.store.accept(update(3, '', video_note={'file_id': 'voice-3', 'mime_type': 'video/mp4', 'duration': 10}))
        self.store.accept(update(4, 'Text after notes'))
        row3 = self.store.db.execute('SELECT id FROM messages WHERE telegram_message=3').fetchone()['id']
        with patch.object(media, 'transcribe_audio', side_effect=fake_engine):
            await self.service.feed_once()
            await asyncio.wait_for(self.service.audio_tasks[row3], 2)
            await self.service.feed_once()
            if self.service.feed_tasks:
                await asyncio.wait_for(asyncio.gather(*set(self.service.feed_tasks.values())), 2)
            prompts = sent_parts(self.session)
            self.assertEqual(len(prompts), 2)
            self.assertIn('Text after notes', prompts[0])
            self.assertIn('Second transcript', prompts[1])
            gate.set()
            await self.feed()
        prompts = sent_parts(self.session)
        self.assertEqual(len(prompts), 3)
        self.assertIn('First transcript', prompts[2])

    async def test_audio_file_in_another_channel_is_transcribed(self):
        with self.store.db:
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('-10042:5', -10042, 5, 'Other', str(self.root)))
        self.api.files['song-2'] = b'audio bytes'
        self.store.accept(update(2, '', thread=5, audio={'file_id': 'song-2', 'mime_type': 'audio/mpeg'}))
        async def fake_engine(path, state=None, **kwargs):
            return 'Other channel transcript'
        with patch.object(media, 'transcribe_audio', side_effect=fake_engine):
            await self.feed()
        self.assertIn('Voice note transcript: Other channel transcript', self.session.sent[0][1])

    async def test_transcription_timeout_has_short_failure_note(self):
        self.api.files['voice-2'] = b'audio bytes'
        self.store.accept(update(2, '', voice={'file_id': 'voice-2', 'mime_type': 'audio/ogg'}))
        async def fake_engine(path, state=None, **kwargs):
            raise asyncio.TimeoutError()
        with patch.object(media, 'transcribe_audio', side_effect=fake_engine), \
                self.assertLogs('coordinator.problems', 'WARNING'):
            await self.feed()
        self.assertIn('Transcription failed', self.session.sent[0][1])
        self.assertEqual(self.problems()[0][:3],
                         ('attachment', 'transcription-timed-out', 'class=TimeoutError'))

    async def test_failed_transcription_sends_file_and_records_private_safe_problem(self):
        self.api.files['voice-2'] = b'audio bytes'
        self.store.accept(update(2, '', voice={'file_id': 'voice-2', 'mime_type': 'audio/ogg'}))
        async def fake_engine(path, state=None, **kwargs):
            raise RuntimeError('private spoken words')
        with patch.object(media, 'transcribe_audio', side_effect=fake_engine), \
                self.assertLogs('coordinator.problems', 'WARNING') as logs:
            await self.feed()
        prompt = self.session.sent[0][1]
        self.assertIn('Transcription failed', prompt)
        self.assertIn(self.store.db.execute('SELECT path FROM attachments').fetchone()[0], prompt)
        self.assertNotIn('private spoken words', prompt + json.dumps(self.problems()) + '\n'.join(logs.output))
        self.assertEqual(self.problems()[0][:3], ('attachment', 'transcription-failed', 'class=RuntimeError'))
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        rows = await prepare_attachments(self.store, self.api, message)
        with patch.object(media, 'transcribe_audio', side_effect=AssertionError('repeated transcription')):
            await media.prepare_transcripts(self.store, message, rows)
        self.assertEqual(len(self.problems()), 1)

    def test_real_transcription_requires_explicit_selection(self):
        probe = dedent('''\
            import unittest
            from contextlib import ExitStack
            from pathlib import Path
            from types import SimpleNamespace
            from unittest.mock import AsyncMock, patch
            from tests import test_media

            target = 'tests.test_media.MediaTests.check_real_transcription'
            discovered = unittest.defaultTestLoader.loadTestsFromTestCase(test_media.MediaTests)
            assert target not in [test.id() for test in discovered]

            async def synthesize(executable, option, output, sentence):
                Path(output).write_bytes(b'synthetic audio')
                return SimpleNamespace(wait=AsyncMock(return_value=0))

            with ExitStack() as native:
                native.enter_context(patch.object(test_media.host_os, 'macos', return_value=True))
                native.enter_context(patch.object(test_media, 'which', return_value='/fixture/say'))
                native.enter_context(patch.object(test_media.asyncio, 'create_subprocess_exec', side_effect=synthesize))
                transcribe = native.enter_context(patch.object(
                    test_media.media, 'transcribe_audio', return_value='one two three four five six'))
                program = unittest.main(module=None, argv=['unittest', target], exit=False)
                assert program.result.wasSuccessful() and program.result.testsRun == 1
                transcribe.assert_awaited_once()
            ''')
        result = subprocess.run([sys.executable, '-c', probe], capture_output=True, text=True, timeout=30,
                                env=dict(os.environ, TORII_TEST_REAL_TRANSCRIPTION='1'))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    async def check_real_transcription(self):
        say = which('say') if host_os.macos() else None
        if say is None:
            self.skipTest('requires macOS with say')
        path = self.root / 'synthetic.aiff'
        process = await asyncio.create_subprocess_exec(say, '-o', str(path),
            'The quick brown fox jumps over the lazy dog near the quiet river.')
        self.assertEqual(await process.wait(), 0)
        self.assertLess(path.stat().st_size, 1000000)
        with patch.dict(os.environ, HOME=str(self.root)):
            transcript = await media.transcribe_audio(path, self.store.directory)
        self.assertGreater(len(transcript.split()), 5)

    async def test_image_document_keeps_the_image_path(self):
        self.store.accept(document(2, 'shot.png', 'image/png', caption='Look'))
        await self.feed()
        path = Path(self.store.db.execute('SELECT path FROM attachments').fetchone()['path'])
        self.assertEqual(path.parent.parent, self.store.directory / 'images')
        self.assertEqual(path.suffix, '.png')
        self.assertIn('Owner-provided images for this message:', self.session.sent[0][1])
        self.assertNotIn('Owner-provided files', self.session.sent[0][1])
        self.assertFalse((self.store.directory / 'files').exists())

    async def test_file_over_the_cap_is_not_downloaded_and_the_text_still_arrives(self):
        self.store.accept(document(2, 'huge.zip', 'application/zip', caption='Check the logs',
                                   item={'file_size': MAX_FILE_BYTES + 1}))
        await self.feed()
        self.assertEqual(self.api.downloads, [])
        self.assertEqual(self.reports(), [
            '`huge.zip` is larger than 20 MB, the most Telegram lets a bot download. Your message went to '
            'the coordinator without the file. Send a smaller file or a link.'])
        prompt = self.session.sent[0][1]
        self.assertIn('Check the logs', prompt)
        self.assertIn('could not download (the owner was told):\nhuge.zip (application/zip): larger than 20 MB',
                      prompt)
        self.assertNotIn('Owner-provided files', prompt)
        self.assertEqual(self.store.db.execute('SELECT delivered FROM messages').fetchone()[0], 'received')
        self.assertFalse((self.store.directory / 'files').exists())
        await prepare_attachments(self.store, self.api, dict(self.store.db.execute('SELECT * FROM messages').fetchone()))
        self.assertEqual(len(self.reports()), 1)

    async def test_file_download_failure_replies_once_without_secret(self):
        self.api.image_failure = True
        self.store.accept(document(2, 'notes.md'))
        await self.feed()
        self.assertEqual(self.reports(), [
            '`notes.md` could not be downloaded. Your message went to the coordinator without the file. '
            'Send the file again.'])
        self.assertNotIn('20 MB', self.reports()[0])
        prompt = self.session.sent[0][1]
        self.assertIn('Read the attached file.', prompt)
        self.assertIn('notes.md (text/markdown): download failed', prompt)
        self.assertNotIn('private-transport-value', prompt + self.reports()[0])
        await prepare_attachments(self.store, self.api, dict(self.store.db.execute('SELECT * FROM messages').fetchone()))
        self.assertEqual(self.api.downloads, ['doc-2'])
        self.assertEqual(len(self.reports()), 1)

    async def test_small_files_with_path_or_empty_download_failures_do_not_cite_the_size_limit(self):
        self.api.failures = [TelegramError('invalid-file-path'), TelegramError('empty-file-download')]
        for number in (2, 3):
            self.store.accept(document(number, 'notes.md'))
            await self.feed()
        self.assertEqual(self.api.downloads, ['doc-2', 'doc-3'])
        self.assertEqual(self.reports(), [
            '`notes.md` could not be downloaded. Your message went to the coordinator without the file. '
            'Send the file again.'] * 2)

    async def test_get_file_size_over_the_limit_reports_the_size_notice(self):
        api = object.__new__(Telegram)
        self.store.accept(document(2, 'notes.md', caption='Read this'))
        message = dict(self.store.db.execute('SELECT * FROM messages').fetchone())
        with patch.object(api, '_call', return_value={'file_size': MAX_FILE_BYTES + 1}), \
                patch('urllib.request.build_opener') as build_opener:
            rows = await prepare_attachments(self.store, api, message)
        build_opener.assert_not_called()
        self.assertEqual(rows[0]['error'], 'larger than 20 MB')
        self.assertEqual(self.reports(), [
            '`notes.md` is larger than 20 MB, the most Telegram lets a bot download. Your message went to '
            'the coordinator without the file. Send a smaller file or a link.'])

    async def test_document_album_messages_stay_separate_and_in_order(self):
        self.api.files = {'doc-2': b'first', 'doc-3': b'second'}
        self.store.accept(document(2, 'a.md', caption='Compare these', media_group_id='album'))
        self.store.accept(document(3, 'a.md', media_group_id='album'))
        await self.service.feed_once()
        for task in list(self.service.feed_tasks.values()):
            await task
        self.assertEqual(self.api.downloads, ['doc-2', 'doc-3'])
        parts = sent_parts(self.session)
        self.assertEqual(len(parts), 2)
        self.assertIn('Compare these', parts[0])
        self.assertIn('Read the attached file.', parts[1])
        paths = [Path(row[0]) for row in self.store.db.execute('SELECT path FROM attachments ORDER BY message')]
        self.assertEqual([path.read_bytes() for path in paths], [b'first', b'second'])
        self.assertNotEqual(paths[0].parent, paths[1].parent)
        self.assertIn(str(paths[1]), parts[1])

    def test_file_names_are_safe_basenames_that_keep_the_extension(self):
        cases = {'../../etc/passwd': 'passwd', '..\\evil\\run.sh': 'run.sh', '.env': 'env',
                 'my report (final).PDF': 'my_report_final.PDF', '': 'file.bin', None: 'file.bin',
                 '\u8cc7\u6599.md': '\u8cc7\u6599.md', 'a/b/.hidden.txt': 'hidden.txt', '...': 'file.bin',
                 'x' * 300 + '.md': 'x' * 120 + '.md', 'name.': 'name', 'tar.ball.tar.gz': 'tar.ball.tar.gz'}
        for raw, expected in cases.items():
            self.assertEqual(safe_name(raw, 'application/octet-stream'), expected, raw)
        self.assertEqual(safe_name(None, 'application/pdf'), 'file.pdf')
        directory = self.root / 'collide'
        directory.mkdir()
        (directory / 'notes.md').write_bytes(b'one')
        (directory / 'notes-2.md').write_bytes(b'two')
        self.assertEqual(free_path(directory, 'notes.md'), directory / 'notes-3.md')
        self.assertEqual(free_path(directory, 'README'), directory / 'README')


TRANSCRIPT = 'Fake transcript of the note'


VOICE_PLATFORMS = {
    'linux_x86_64': ('Linux', 'x86_64', ''),
    'linux_aarch64': ('Linux', 'aarch64', ''),
    'macos14_arm64': ('Darwin', 'arm64', '14.6'),
    'macos15_arm64': ('Darwin', 'arm64', '15.5'),
    'macos26_arm64': ('Darwin', 'arm64', '26.0'),
    'macos27_arm64': ('Darwin', 'arm64', '27.0'),
}


VOICE_INFORMATIONAL = {'macos15_intel': ('Darwin', 'x86_64', '15.5')}


class PlatformVoiceHarness(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = Store(self.root / 'state')
        with self.store.db:
            self.store.put('owner', 7)
            self.store.put('group', -10042)
            self.store.db.execute('INSERT INTO topics(id,chat,thread,name,cwd,enabled) VALUES (?,?,?,?,?,1)',
                                  ('-10042:4', -10042, 4, 'Voice', str(self.root)))
        self.api = ImageTelegram()
        self.session = None
        self.launched = []

        async def factory(store, runner, cwd, model, instructions, topic=None):
            sid = store.get('coordinator_session') or str(uuid.uuid4())
            with store.db:
                store.put('coordinator_session', sid)
            self.session = FakeSession(sid)
            return self.session

        self.service = Service(self.store, self.api, object(), self.root, session_factory=factory)

    async def asyncTearDown(self):
        if self.session:
            await self.session.stop()
        self.store.close()
        self.temp.cleanup()

    async def fake_exec(self, *command, **kwargs):
        self.launched.append(command)
        process = Mock(returncode=0, pid=999999)
        output = (TRANSCRIPT + '\n' if command[0] == '/fake/venv/python' else '/fake/venv/python\n').encode()
        process.communicate = AsyncMock(return_value=(output, b''))
        return process

    async def one_note(self, platform_name, ffmpeg='/fake/bin/ffmpeg'):
        system, machine, version = {**VOICE_PLATFORMS, **VOICE_INFORMATIONAL}[platform_name]
        self.api.files['voice-2'] = b'fake opus bytes'
        self.store.accept(update(2, '', voice={'file_id': 'voice-2', 'mime_type': 'audio/ogg', 'duration': 30}))
        with patch.object(transcription.host_os.platform, 'system', return_value=system), \
                patch.object(transcription.host_os.platform, 'machine', return_value=machine), \
                patch.object(transcription.host_os.platform, 'mac_ver',
                             return_value=(version, ('', '', ''), machine if system == 'Darwin' else '')), \
                patch.object(transcription.shutil, 'which', return_value=ffmpeg), \
                patch.object(asyncio, 'create_subprocess_exec', side_effect=self.fake_exec), \
                patch.object(transcription.os, 'killpg'):
            while True:
                started = await self.service.feed_once()
                tasks = set(self.service.feed_tasks.values()) | {
                    task for task in self.service.audio_tasks.values() if not task.done()}
                if tasks:
                    await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 5)
                elif not started:
                    break
        delivered = [entry[1] for entry in (self.session.sent if self.session else [])]
        reports = [row[0] for row in self.store.db.execute('SELECT text FROM outbox ORDER BY id')]
        outcome = ('delivered with transcript' if delivered and TRANSCRIPT in delivered[0]
                   else 'NOT delivered; owner report: %r' % (reports,))
        launched = [('transcribe ' + ' '.join(map(str, command[2:-1]))) if command[0] == '/fake/venv/python'
                    else 'setup ' + ' '.join(map(str, command[4:])).replace(str(self.root), '<state>')
                    for command in self.launched]
        print('\nRESULT platform=%s ffmpeg=%s -> %s; subprocesses=%s' % (
            platform_name, 'yes' if ffmpeg else 'no', outcome, launched), file=sys.stderr)
        return delivered, reports


class DefaultSetting(PlatformVoiceHarness):
    pass


class DefaultWithoutFfmpeg(PlatformVoiceHarness):
    pass


def platform_voice_case(ffmpeg, name):
    async def test(self):
        delivered, reports = await self.one_note(name, ffmpeg=ffmpeg)
        self.assertTrue(delivered and TRANSCRIPT in delivered[0], 'voice note refused on %s: %r' % (name, reports))
        expected = 'parakeet' if name in ('macos26_arm64', 'macos27_arm64') and ffmpeg else 'whisper'
        self.assertEqual(self.launched[-1][-3:-1], ('--backend', expected))
    return test


for _name in VOICE_PLATFORMS:
    setattr(DefaultSetting, 'test_' + _name, platform_voice_case('/fake/bin/ffmpeg', _name))
    setattr(DefaultWithoutFfmpeg, 'test_' + _name, platform_voice_case(None, _name))


class IntelMacInformational(PlatformVoiceHarness):
    async def test_intel_mac_default_message(self):
        await self.one_note('macos15_intel')


del PlatformVoiceHarness
