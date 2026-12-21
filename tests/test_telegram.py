import asyncio
import base64
import http.server
import io
import json
import os
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import AsyncMock, call, Mock, patch

from coordinator import telegram as transport
from coordinator.telegram import Telegram, TelegramError, multipart_body


class ConnectionTests(unittest.TestCase):
    def test_ipv4_is_tried_before_ipv6(self):
        ipv6 = (socket.AF_INET6, socket.SOCK_STREAM, 6, '', ('::1', 443, 0, 0))
        ipv4 = (socket.AF_INET, socket.SOCK_STREAM, 6, '', ('127.0.0.1', 443))
        first = Mock()
        first.connect.side_effect = socket.timeout('timed out')
        second = Mock()
        with patch('coordinator.telegram.socket.getaddrinfo', return_value=[ipv6, ipv4]), \
                patch('coordinator.telegram.socket.socket', side_effect=[first, second]) as sockets:
            connected = transport._create_connection(('api.telegram.org', 443), timeout=40)
        self.assertIs(connected, second)
        self.assertEqual(sockets.call_args_list, [call(socket.AF_INET, socket.SOCK_STREAM, 6),
                                                   call(socket.AF_INET6, socket.SOCK_STREAM, 6)])
        first.connect.assert_called_once_with(ipv4[4])
        first.close.assert_called_once_with()
        second.connect.assert_called_once_with(ipv6[4])

    def test_connect_timeout_is_bounded_and_call_timeout_is_restored(self):
        address = (socket.AF_INET, socket.SOCK_STREAM, 6, '', ('127.0.0.1', 443))
        for timeout, connect_timeout in ((40, 5), (3, 3)):
            connection = Mock()
            with patch('coordinator.telegram.socket.getaddrinfo', return_value=[address]), \
                    patch('coordinator.telegram.socket.socket', return_value=connection):
                self.assertIs(transport._create_connection(('api.telegram.org', 443), timeout), connection)
            self.assertEqual(connection.settimeout.call_args_list,
                             [call(connect_timeout), call(timeout)])

    def test_https_connection_uses_bounded_connect(self):
        connection = transport.TelegramHTTPSConnection('api.telegram.org', timeout=40)
        self.assertIs(connection._create_connection, transport._create_connection)

    def test_all_connect_failures_raise_the_last_error(self):
        addresses = [(socket.AF_INET, socket.SOCK_STREAM, 6, '', ('127.0.0.1', 443)),
                     (socket.AF_INET6, socket.SOCK_STREAM, 6, '', ('::1', 443, 0, 0))]
        first = Mock()
        first.connect.side_effect = OSError('first')
        second = Mock()
        second.connect.side_effect = OSError('last')
        with patch('coordinator.telegram.socket.getaddrinfo', return_value=addresses), \
                patch('coordinator.telegram.socket.socket', side_effect=[first, second]):
            with self.assertRaisesRegex(OSError, 'last'):
                transport._create_connection(('api.telegram.org', 443), timeout=40)
        first.close.assert_called_once_with()
        second.close.assert_called_once_with()


class BotServer:
    """A Telegram stand-in on localhost that counts accepted TCP connections and records each request."""

    def __init__(self, test):
        self.accepted = 0
        self.requests = []
        self.closed = threading.Event()
        self.close_after = False
        self.connection_close = False
        self.hold = {}
        self.quiet = transport._quiet
        server = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def setup(self):
                super().setup()
                server.accepted += 1

            def finish(self):
                super().finish()
                server.closed.set()

            def do_POST(self):
                body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
                method = self.path.rsplit('/', 1)[-1]
                server.requests.append((self.path, body))
                if method in server.hold:
                    server.hold[method]()
                payload = json.dumps({'ok': True, 'result': {'method': method, 'bytes': len(body)}}).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(payload)))
                if server.connection_close:
                    self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(payload)
                self.wfile.flush()
                if server.close_after:
                    self.close_connection = True

            def log_message(self, *args):
                pass

        self.httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.base = 'http://127.0.0.1:%d' % self.httpd.server_address[1]
        thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        thread.start()
        test.addCleanup(self.stop)
        self.api = object.__new__(Telegram)
        self.api._token = '123:pool-test-token'
        self.api._api = self.base
        self.api.uploads = {}

    def stop(self):
        pool = transport._pools.pop(self.base, None)
        if pool is not None:
            for idle in pool.idle.values():
                for connection, _ in idle:
                    connection.close()
        self.httpd.shutdown()
        self.httpd.server_close()

    def methods(self):
        return [path.rsplit('/', 1)[-1] for path, _ in self.requests]

    def wait_for_close(self):
        self.assertTrue(self.closed.wait(5), 'server never closed the connection')
        pooled = transport.pool(self.base).idle[False]
        deadline = time.monotonic() + 5
        while pooled and self.quiet(pooled[-1][0].sock) and time.monotonic() < deadline:
            time.sleep(0.01)
        self.closed.clear()

    def assertTrue(self, value, message):
        if not value:
            raise AssertionError(message)


class PoolTests(unittest.IsolatedAsyncioTestCase):
    async def test_consecutive_calls_share_one_connection(self):
        server = BotServer(self)
        for index in range(5):
            result = await server.api.call('sendMessage', chat_id=1, text='hello %d' % index)
            self.assertEqual(result['method'], 'sendMessage')
        self.assertEqual(server.accepted, 1, 'five calls opened more than one TCP connection')
        self.assertEqual(server.methods(), ['sendMessage'] * 5)
        self.assertTrue(all(path == '/bot123:pool-test-token/sendMessage' for path, _ in server.requests))

    async def test_long_poll_has_its_own_connection_and_never_blocks_sends(self):
        server = BotServer(self)
        polling = threading.Event()
        release = threading.Event()
        server.hold['getUpdates'] = lambda: (polling.set(), release.wait(10))
        poll = asyncio.create_task(server.api.updates(0))
        self.assertTrue(await asyncio.to_thread(polling.wait, 5), 'getUpdates never reached the server')
        sent = await asyncio.wait_for(server.api.call('sendMessage', chat_id=1, text='during poll'), 5)
        self.assertEqual(sent['method'], 'sendMessage')
        self.assertFalse(poll.done(), 'the long poll ended before the send finished')
        release.set()
        self.assertEqual((await poll)['method'], 'getUpdates')
        server.hold.clear()
        await server.api.updates(1)
        await server.api.call('answerCallbackQuery', callback_query_id='q')
        self.assertEqual(server.accepted, 2, 'each lane should keep exactly one reusable connection')

    async def test_concurrent_calls_never_share_a_connection(self):
        server = BotServer(self)
        meeting = threading.Barrier(3, timeout=5)
        for method in ('answerCallbackQuery', 'setMessageReaction', 'sendMessage'):
            server.hold[method] = meeting.wait
        results = await asyncio.gather(
            server.api.call('answerCallbackQuery', callback_query_id='q'),
            server.api.call('setMessageReaction', chat_id=1, message_id=2, reaction=[]),
            server.api.call('sendMessage', chat_id=1, text='hi'))
        self.assertEqual([result['method'] for result in results],
                         ['answerCallbackQuery', 'setMessageReaction', 'sendMessage'])
        self.assertEqual(server.accepted, 3)

    async def test_idle_socket_the_server_closed_is_replaced_before_a_send(self):
        server = BotServer(self)
        server.close_after = True
        await server.api.call('sendMessage', chat_id=1, text='first')
        server.wait_for_close()
        server.close_after = False
        result = await server.api.call('sendMessage', chat_id=1, text='second')
        self.assertEqual(result['method'], 'sendMessage')
        self.assertEqual(server.accepted, 2)
        self.assertEqual(server.methods(), ['sendMessage', 'sendMessage'])

    async def test_dropped_reused_socket_retries_only_idempotent_methods(self):
        server = BotServer(self)
        server.close_after = True
        with patch.object(transport, '_quiet', return_value=True):
            await server.api.call('sendMessage', chat_id=1, text='first')
            server.wait_for_close()
            with self.assertRaises(TelegramError) as caught:
                await server.api.call('sendMessage', chat_id=1, text='maybe twice')
            self.assertEqual(caught.exception.code, 'network-or-invalid-response')
            self.assertEqual(server.methods(), ['sendMessage'])
            await server.api.call('getMe')
            server.wait_for_close()
            server.close_after = False
            self.assertEqual((await server.api.call('getMe'))['method'], 'getMe')
        self.assertEqual(server.methods(), ['sendMessage', 'getMe', 'getMe'])
        self.assertEqual(server.accepted, 3)

    async def test_connection_close_response_is_not_pooled(self):
        server = BotServer(self)
        server.connection_close = True
        await server.api.call('getMe')
        self.assertEqual(transport.pool(server.base).idle[False], [])
        await server.api.call('getMe')
        self.assertEqual(server.accepted, 2)

    async def test_expired_idle_connection_is_not_reused(self):
        server = BotServer(self)
        with patch.object(transport, 'IDLE_SECONDS', 0):
            await server.api.call('getMe')
            await server.api.call('getMe')
        self.assertEqual(server.accepted, 2)

    def test_multipart_upload_streams_over_the_pooled_connection(self):
        server = BotServer(self)
        with tempfile.TemporaryDirectory() as temp:
            document = Path(temp) / 'report.bin'
            content = os.urandom(300 * 1024)
            document.write_bytes(content)
            result = server.api._call_multipart('sendDocument', {'chat_id': 1}, str(document),
                                                Mock(protected=Mock(return_value=False)))
        self.assertEqual(result['method'], 'sendDocument')
        path, body = server.requests[0]
        self.assertEqual(result['bytes'], len(body))
        self.assertIn(content, body)
        self.assertIn(b'name="document"; filename="report.bin"', body)
        server.api._call('getMe', {})
        self.assertEqual(server.accepted, 1)

    def test_proxy_from_the_environment_tunnels_with_credentials(self):
        proxied = {'HTTPS_PROXY': 'http://{}@proxy.test:3128'.format('user:pa%20ss'), 'NO_PROXY': 'local.test'}
        with patch.dict(os.environ, proxied, clear=False):
            for name in ('https_proxy', 'no_proxy'):
                os.environ.pop(name, None)
            self.assertIsNone(transport._proxy('https', 'local.test'))
            pool = transport.Pool(transport.CLOUD_API)
        token = base64.b64encode(b'user:pa ss').decode()
        self.assertEqual(pool.proxy, ('proxy.test', 3128, {'Proxy-Authorization': 'Basic ' + token}))
        connection = pool.connect(5)
        self.assertEqual((connection.host, connection.port), ('proxy.test', 3128))
        self.assertEqual((connection._tunnel_host, connection._tunnel_port), ('api.telegram.org', 443))
        self.assertIs(connection._context, pool.context)


class TelegramTests(unittest.IsolatedAsyncioTestCase):
    def test_topic_rename_errors_have_safe_reason_codes(self):
        cases = [('Bad Request: not enough rights to manage topics', 'topic_manage_required'),
                 ('Forbidden: CHAT_ADMIN_REQUIRED', 'topic_manage_required'),
                 ('Bad Request: TOPIC_NAME_INVALID', 'topic_name_invalid'),
                 ('Bad Request: TOPIC_NOT_MODIFIED', 'topic_not_modified'),
                 ('Bad Request: topic is not modified', 'topic_not_modified')]
        for description, expected in cases:
            with self.subTest(description=description):
                self.assertEqual(transport._reason({'description': description}, 'editForumTopic'), expected)

    def test_administrator_permission_reason_depends_on_method(self):
        detail = {'ok': False, 'error_code': 400, 'description': 'Bad Request: CHAT_ADMIN_REQUIRED'}
        for method, expected in (('editForumTopic', 'topic_manage_required'), ('sendMessage', 'chat_error')):
            for http_error in (False, True):
                with self.subTest(method=method, http_error=http_error):
                    api = object.__new__(Telegram)
                    api._token = 'fake-test-token'
                    answer = (400 if http_error else 200, 'Bad Request', json.dumps(detail).encode())
                    with patch.object(transport.Pool, 'post', return_value=answer):
                        with self.assertRaises(TelegramError) as caught:
                            api._call(method, {})
                    self.assertEqual(caught.exception.reason, expected)

    def test_chat_errors_are_distinct_from_rejected_messages(self):
        for text in ('not enough rights to send text messages to the chat', 'have no rights to send a message',
                     'CHAT_WRITE_FORBIDDEN', 'chat not found', 'bot was kicked from the supergroup chat',
                     'bot is not a member', 'need administrator rights', 'CHAT_ADMIN_REQUIRED',
                     'group chat was upgraded to a supergroup chat', 'user is deactivated'):
            with self.subTest(text=text):
                self.assertEqual(transport._reason({'description': 'Bad Request: ' + text}, 'sendMessage'), 'chat_error')
        for text in ('message text is empty', 'message to reply not found', 'unknown message error'):
            with self.subTest(text=text):
                self.assertIsNone(transport._reason({'description': 'Bad Request: ' + text}, 'sendMessage'))

    async def test_chat_error_skips_plain_text_fallback(self):
        api = object.__new__(Telegram)
        for extras in ({}, {'edit_message': 12}, {'kind': 'local-note'}):
            with self.subTest(extras=extras):
                api.call = AsyncMock(side_effect=TelegramError(400, description='Bad Request: chat not found'))
                with self.assertRaises(TelegramError) as caught:
                    await api.send({'chat': -42, 'thread': 7, 'text': 'done', **extras})
                self.assertEqual(caught.exception.reason, 'chat_error')
                api.call.assert_awaited_once()

    async def test_general_omits_thread_and_create_topic(self):
        api = object.__new__(Telegram)
        api.call = AsyncMock(return_value={'message_id': 12, 'message_thread_id': 8})
        await api.send({'chat': 42, 'thread': 0, 'text': 'done'})
        self.assertNotIn('message_thread_id', api.call.call_args.kwargs)
        self.assertEqual(await api.create_topic(42, 'Project'), 8)
        api.call.assert_awaited_with('createForumTopic', chat_id=42, name='Project')

    def test_group_topic_error_codes(self):
        self.assertEqual(transport._reason({'description': 'Bad Request: message thread not found'}),
                         'thread_not_found')
        for text in ('Bad Request: the chat is not a forum', 'CHANNEL_FORUM_MISSING'):
            self.assertEqual(transport._reason({'description': text}), 'topics_off')

    def test_topic_gone_error_codes_preserve_other_failures(self):
        cases = [('Bad Request: TOPIC_ID_INVALID', 'topic_gone'),
                 ('Bad Request: TOPIC_DELETED', 'topic_gone'),
                 ('Bad Request: message thread not found', 'thread_not_found'),
                 ('Bad Request: invalid forum topic identifier specified', None),
                 ('Bad Request: not enough rights to delete the topic', None),
                 ('Bad Request: not enough rights to close or open the topic', None),
                 ('Bad Request: CHAT_ADMIN_REQUIRED', 'chat_error'),
                 ('Bad Request: CHAT_WRITE_FORBIDDEN', 'chat_error'),
                 ('Bad Request: the chat is not a forum', 'topics_off'),
                 ('Bad Request: the chat is not a supergroup forum', None),
                 ('Bad Request: CHANNEL_FORUM_MISSING', 'topics_off')]
        for description, reason in cases:
            with self.subTest(description=description):
                self.assertEqual(transport._reason({'description': description}), reason)

    def test_multipart_body_contains_file_caption_and_thread(self):
        with tempfile.TemporaryDirectory() as temp:
            image = Path(temp) / 'sample.png'
            image.write_bytes(b'\x00\xffimage-bytes')
            with multipart_body(
                {'chat_id': -42, 'message_thread_id': 7, 'caption': 'A caption',
                 'reply_markup': {'inline_keyboard': []},
                 'reply_parameters': {'message_id': 9, 'allow_sending_without_reply': True}},
                {'photo': (image, True)}) as (chunks, content_type, size):
                body = b''.join(chunks)
            self.assertEqual(size, len(body))
            self.assertIn(b'\x00\xffimage-bytes', body)
            self.assertIn(b'A caption', body)
            self.assertIn(b'name="message_thread_id"\r\n\r\n7', body)
            self.assertIn(b'name="photo"; filename="sample.png"', body)
            self.assertIn(b'"message_id":9', body)
            self.assertIn(b'"inline_keyboard":[]', body)
            self.assertTrue(content_type.startswith('multipart/form-data; boundary='))

    async def test_network_error_does_not_expose_token(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "token"
            path.write_text("secret-test-token")
            api = Telegram(path)
            with patch.object(transport.Pool, 'post', side_effect=OSError('url with secret-test-token')):
                with self.assertRaises(TelegramError) as caught:
                    await api.call("getMe")
                self.assertNotIn("secret-test-token", str(caught.exception))

    async def test_topic_and_reply_are_preserved(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "token"
            path.write_text("test-token")
            api = Telegram(path)
            with patch.object(api, "_call", return_value={"message_id": 12}) as call:
                await api.send({"chat": -42, "thread": 7, "text": "done", "reply_to": 9})
                self.assertEqual(call.call_args.args[1]["message_thread_id"], 7)
                self.assertEqual(call.call_args.args[1]["reply_parameters"]["message_id"], 9)
                self.assertEqual(call.call_args.args[1]['parse_mode'], 'HTML')

    async def test_html_400_falls_back_once_to_rendered_text(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            with patch.object(api, 'call', side_effect=[TelegramError(400), {'message_id': 12}]) as call:
                await api.send({'chat': -42, 'thread': 7, 'text': '**bold**'})
                self.assertEqual(call.call_count, 2)
                self.assertEqual(call.call_args_list[0].kwargs['text'], '<b>bold</b>')
                self.assertEqual(call.call_args_list[0].kwargs['parse_mode'], 'HTML')
                self.assertEqual(call.call_args_list[1].kwargs['text'], 'bold')
                self.assertNotIn('parse_mode', call.call_args_list[1].kwargs)

    async def test_two_400_responses_stop_after_plain_fallback(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            with patch.object(api, 'call', side_effect=TelegramError(400)) as call:
                with self.assertRaises(TelegramError):
                    await api.send({'chat': -42, 'thread': 7, 'text': '**bold**'})
                self.assertEqual(call.call_count, 2)

    async def test_plain_fallback_fits_when_markdown_exceeds_the_text_limit(self):
        api = object.__new__(Telegram)
        for edit in (None, 12):
            with self.subTest(edit=edit):
                api.call = AsyncMock(side_effect=[TelegramError(400), {'message_id': 12}])
                await api.send({'chat': -42, 'thread': 7, 'text': '**' + '😀' * 4096 + '**',
                                'edit_message': edit})
                fallback = api.call.call_args.kwargs
                self.assertEqual(fallback['text'], '😀' * 4096)
                self.assertEqual(len(fallback['text']), 4096)
                self.assertNotIn('parse_mode', fallback)

    async def test_plain_retry_keeps_link_urls_for_messages_edits_and_captions(self):
        api = object.__new__(Telegram)
        api._store = None
        url = 'https://example.test/?a=1&b=2'
        with tempfile.TemporaryDirectory() as temp:
            image = Path(temp) / 'image.png'
            image.write_bytes(b'image')
            for extra in ({}, {'edit_message': 12}, {'image': str(image)}):
                with self.subTest(extra=extra):
                    api.call = AsyncMock(side_effect=[TelegramError(400), {'message_id': 12}])
                    api.call_multipart = AsyncMock(side_effect=[TelegramError(400), {'message_id': 12}])
                    await api.send({'chat': -42, 'thread': 7, 'text': '[review & notes](' + url + ')', **extra})
                    fallback = api.call_multipart.call_args.args[1] if 'image' in extra else api.call.call_args.kwargs
                    self.assertEqual(fallback['caption' if 'image' in extra else 'text'],
                                     'review & notes (' + url + ')')
                    self.assertNotIn('parse_mode', fallback)

    async def test_plain_retry_keeps_long_link_urls_without_exceeding_capacity(self):
        api = object.__new__(Telegram)
        api._store = None
        url = 'https://example.test/' + 'a' * 5000
        with tempfile.TemporaryDirectory() as temp:
            image = Path(temp) / 'image.png'
            image.write_bytes(b'image')
            for extra, count in (({}, 4096), ({'edit_message': 12}, 4096), ({'image': str(image)}, 1024)):
                with self.subTest(extra=extra):
                    api.call = AsyncMock(side_effect=[TelegramError(400), {'message_id': 12}])
                    api.call_multipart = AsyncMock(side_effect=[TelegramError(400), {'message_id': 12}])
                    await api.send({'chat': -42, 'thread': 7, 'text': '[' + '😀' * count + '](' + url + ')', **extra})
                    fallback = api.call_multipart.call_args.args[1] if 'image' in extra else api.call.call_args.kwargs
                    self.assertEqual(fallback['caption' if 'image' in extra else 'text'], '😀' * count)
                    self.assertEqual(fallback.get('caption_entities' if 'image' in extra else 'entities'),
                                     [{'type': 'text_link', 'offset': 0, 'length': count * 2, 'url': url}])
                    self.assertNotIn('parse_mode', fallback)

    async def test_plain_retry_link_offsets_use_utf16_without_expanding_prior_urls(self):
        api = object.__new__(Telegram)
        url = 'https://example.test/' + 'a' * 5000
        api.call = AsyncMock(side_effect=[TelegramError(400), {'message_id': 12}])
        await api.send({'chat': -42, 'thread': 7,
                        'text': '**😀** [first](' + url + ') & [next](https://next.test)'})
        fallback = api.call.call_args.kwargs
        self.assertEqual(fallback['text'], '😀 first & next')
        self.assertEqual(fallback['entities'], [
            {'type': 'text_link', 'offset': 3, 'length': 5, 'url': url},
            {'type': 'text_link', 'offset': 11, 'length': 4, 'url': 'https://next.test'}])

    async def test_edit_card_escapes_text_and_uses_html(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            with patch.object(api, 'call', return_value={'message_id': 12}) as call:
                await api.send({'chat': -42, 'thread': 7, 'text': 'A < B & C', 'edit_message': 12})
                self.assertEqual(call.call_args.args[0], 'editMessageText')
                self.assertEqual(call.call_args.kwargs['text'], 'A &lt; B &amp; C')
                self.assertEqual(call.call_args.kwargs['parse_mode'], 'HTML')

    async def test_a_stream_final_edit_sets_its_keyboard_and_disables_link_previews(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            markup = {'inline_keyboard': [[{'text': 'Open', 'url': 'https://example.test'}]]}
            for reply_markup, expected in ((json.dumps(markup), markup), (None, {'inline_keyboard': []})):
                with patch.object(api, 'call', return_value={'message_id': 12}) as call:
                    await api.send({'chat': -42, 'thread': 7, 'text': 'Done', 'edit_message': 12, 'stream': 'edit',
                                    'reply_markup': reply_markup})
                self.assertEqual(call.call_args.kwargs['reply_markup'], expected)
                self.assertEqual(call.call_args.kwargs['link_preview_options'], {'is_disabled': True})
                self.assertNotIn('message_thread_id', call.call_args.kwargs)
            with patch.object(api, 'call', return_value={'message_id': 12}) as call:
                await api.send({'chat': -42, 'thread': 7, 'text': 'Card', 'edit_message': 12})
            self.assertNotIn('link_preview_options', call.call_args.kwargs)

    async def test_a_missing_or_locked_edit_target_raises_without_a_plain_retry(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            for description, reason in (('Bad Request: message to edit not found', 'message_not_found'),
                                         ("Bad Request: message can't be edited", 'message_locked')):
                error = TelegramError(400, description=description)
                self.assertEqual(error.reason, reason)
                with patch.object(api, 'call', side_effect=error) as call:
                    with self.assertRaises(TelegramError):
                        await api.send({'chat': -42, 'thread': 7, 'text': 'Done', 'edit_message': 12, 'stream': 'edit'})
                self.assertEqual(call.call_count, 1)

    async def test_unchanged_card_edit_counts_as_delivered_in_place(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            unchanged = TelegramError(400, reason='message_not_modified')
            with patch.object(api, 'call', side_effect=unchanged) as call:
                result = await api.send({'chat': -42, 'thread': 7, 'text': 'Same', 'edit_message': 12})
            self.assertEqual(result, {'message_id': 12})
            self.assertEqual(call.call_count, 1)

    async def test_an_unchanged_compatible_keyboard_edit_counts_as_delivered(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            markup = {'inline_keyboard': [[{'text': 'Open', 'style': 'primary', 'url': 'https://example.test'}]]}
            answers = [TelegramError(400, reason='reply_markup_invalid'), TelegramError(400, reason='message_not_modified')]
            with patch.object(api, 'call', side_effect=answers) as call:
                result = await api.send({'chat': -42, 'thread': 7, 'text': 'Done', 'edit_message': 12, 'stream': 'edit',
                                         'reply_markup': json.dumps(markup)})
            self.assertEqual(result, {'message_id': 12})
            self.assertEqual(call.call_count, 2)
            self.assertNotIn('style', call.call_args.kwargs['reply_markup']['inline_keyboard'][0][0])

    async def test_inline_keyboard_transport_and_callback_subscription(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            markup = {'inline_keyboard': [[{'text': 'New project', 'callback_data': 'torii:abc:0'}]]}
            with patch.object(api, '_call', return_value=[]) as call:
                await api.send({'chat': -42, 'thread': 7, 'text': 'Setup', 'reply_markup': json.dumps(markup)})
                self.assertEqual(call.call_args.args[1]['reply_markup'], markup)
                await api.updates(10)
                self.assertIn('callback_query', call.call_args.args[1]['allowed_updates'])

    async def test_long_poll_socket_timeout_is_ten_seconds_past_the_poll(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('test-token')
            api = Telegram(path)
            with patch.object(transport.Pool, 'post', side_effect=OSError('down')) as post:
                with self.assertRaises(TelegramError):
                    await api.updates(10)
                self.assertEqual(post.call_args.args[4], 30)
                self.assertEqual(json.loads(post.call_args.args[2])['timeout'], 20)
                with self.assertRaises(TelegramError):
                    await api.call('getMe')
                self.assertEqual(post.call_args.args[4], 40)
                with self.assertRaises(TelegramError):
                    await api.call('deleteMessage', chat_id=-42, message_id=5)
                self.assertEqual(post.call_args.args[4], 10)
                with self.assertRaises(TelegramError):
                    await api.call('setMessageReaction', chat_id=-42, message_id=5,
                                   reaction=[{'type': 'emoji', 'emoji': '👀'}])
                self.assertEqual(post.call_args.args[4], 5)
            for error, reason in ((socket.timeout('timed out'), 'timeout'), (OSError('down'), None)):
                with patch.object(transport.Pool, 'post', side_effect=error):
                    with self.assertRaises(TelegramError) as raised:
                        await api.call('setMessageReaction', chat_id=-42, message_id=5,
                                       reaction=[{'type': 'emoji', 'emoji': '👀'}])
                self.assertEqual((raised.exception.code, raised.exception.reason),
                                 ('network-or-invalid-response', reason))

    async def test_file_fetch_failures_keep_the_status_or_timeout_code(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('secret-test-token')
            api = Telegram(path)
            url = 'https://api.telegram.org/file/botsecret-test-token/photos/a.jpg'
            cases = [(urllib.error.HTTPError(url, 503, url, {}, io.BytesIO()), 503),
                     (urllib.error.URLError(socket.timeout('timed out')), 'file-download-timeout'),
                     (socket.timeout('timed out'), 'file-download-timeout'),
                     (urllib.error.URLError('refused ' + url), 'file-download-failed')]
            for error, code in cases:
                opener = type('Opener', (), {'open': lambda self, request, timeout, error=error: (_ for _ in ()).throw(error)})()
                with patch.object(api, '_call', return_value={'file_path': 'photos/a.jpg'}), \
                        patch('urllib.request.build_opener', return_value=opener) as builder:
                    with self.assertRaises(TelegramError) as caught:
                        await api.download_file('file', 100)
                self.assertEqual(caught.exception.code, code)
                self.assertNotIn('secret-test-token', str(caught.exception))
                self.assertTrue(any(isinstance(handler, transport.TelegramHTTPSHandler)
                                    for handler in builder.call_args.args))

    async def test_file_path_is_encoded_once_without_encoding_the_token(self):
        api = object.__new__(Telegram)
        api._token = '123:test-token'
        cases = [
            ('documents/file_42. Q3,',
             'https://api.telegram.org/file/bot123:test-token/documents/file_42.%20Q3%2C'),
            ("documents/file_42. Q3,'#?%20é",
             'https://api.telegram.org/file/bot123:test-token/documents/file_42.%20Q3%2C%27%23%3F%2520%C3%A9'),
        ]
        for file_path, expected_url in cases:
            with self.subTest(file_path=file_path):
                download_opener = Mock()
                download_opener.open.return_value = io.BytesIO(b'document')
                with patch.object(api, '_call', return_value={'file_path': file_path, 'file_size': 8}), \
                        patch('urllib.request.build_opener', return_value=download_opener):
                    self.assertEqual(await api.download_file('file', 100), b'document')
                download_opener.open.assert_called_once()
                self.assertEqual(download_opener.open.call_args.args[0].full_url, expected_url)

    async def test_invalid_file_paths_are_rejected_without_a_download_request(self):
        api = object.__new__(Telegram)
        paths = [None, '', 42, b'documents/file', {}, [], '/documents/file', '//documents/file',
                 '..', '../file', 'documents/../file', 'documents/file/..', 'documents\\file']
        paths.extend('documents/file' + chr(code) for code in list(range(32)) + list(range(127, 160)))
        for file_path in paths:
            with self.subTest(file_path=file_path), \
                    patch.object(api, '_call', return_value={'file_path': file_path}), \
                    patch('urllib.request.build_opener') as build_opener:
                with self.assertRaises(TelegramError) as caught:
                    await api.download_file('file', 100)
                self.assertEqual(caught.exception.code, 'invalid-file-path')
                build_opener.assert_not_called()

    async def test_bad_file_metadata_is_rejected_without_a_download_request(self):
        api = object.__new__(Telegram)
        metadata = [None, [], 'file', 42, {}, {'file_path': 'documents/file', 'file_size': True},
                    {'file_path': 'documents/file', 'file_size': '8'},
                    {'file_path': 'documents/file', 'file_size': -1}]
        for info in metadata:
            with self.subTest(info=info), patch.object(api, '_call', return_value=info), \
                    patch('urllib.request.build_opener') as build_opener:
                with self.assertRaises(TelegramError) as caught:
                    await api.download_file('file', 100)
                self.assertEqual(caught.exception.code, 'invalid-file-path')
                build_opener.assert_not_called()

    async def test_file_size_metadata_over_the_limit_is_rejected_without_a_download_request(self):
        api = object.__new__(Telegram)
        for info in ({'file_path': 'documents/file', 'file_size': 101}, {'file_size': 101}):
            with self.subTest(info=info), patch.object(api, '_call', return_value=info), \
                    patch('urllib.request.build_opener') as build_opener:
                with self.assertRaises(TelegramError) as caught:
                    await api.download_file('file', 100)
                self.assertEqual(caught.exception.code, 'file-too-large')
                build_opener.assert_not_called()

    async def test_oversized_and_empty_downloads_have_distinct_codes(self):
        api = object.__new__(Telegram)
        api._token = 'test-token'
        for body, code in ((b'four', 'file-too-large'), (b'', 'empty-file-download')):
            with self.subTest(code=code):
                download_opener = Mock()
                download_opener.open.return_value = io.BytesIO(body)
                with patch.object(api, '_call', return_value={'file_path': 'documents/file', 'file_size': 3}), \
                        patch('urllib.request.build_opener', return_value=download_opener):
                    with self.assertRaises(TelegramError) as caught:
                        await api.download_file('file', 3)
                self.assertEqual(caught.exception.code, code)

    def test_slow_call_logs_method_only_and_skips_get_updates(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'token'
            path.write_text('secret-test-token')
            api = Telegram(path)
            response = (200, 'OK', b'{"ok":true,"result":{}}')
            with patch.object(transport.Pool, 'post', side_effect=[response, response]), \
                    patch('coordinator.telegram.time') as clock, \
                    patch.object(transport.logger, 'info') as log:
                clock.monotonic.side_effect = [0, 5.1, 10, 30]
                api._call('getMe', {})
                api._call('getUpdates', {})
            log.assert_called_once_with('telegram call slow method=%s seconds=%.1f', 'getMe', 5.1)

    async def test_image_delivery_selects_photo_or_document(self):
        with tempfile.TemporaryDirectory() as temp:
            token = Path(temp) / 'token'
            token.write_text('test-token')
            api = Telegram(token)
            photo = Path(temp) / 'photo.webp'
            document = Path(temp) / 'report.pdf'
            large_photo = Path(temp) / 'large.png'
            photo.write_bytes(b'photo')
            document.write_bytes(b'document')
            with large_photo.open('wb') as output:
                output.truncate(10 * 1024 * 1024 + 1)
            with patch.object(api, 'call_multipart', return_value={'message_id': 12}) as call:
                for image, method in ((photo, 'sendPhoto'), (document, 'sendDocument'),
                                      (large_photo, 'sendDocument')):
                    await api.send({'chat': -42, 'thread': 7, 'text': 'Attached',
                                    'image': str(image), 'reply_to': 9})
                    self.assertEqual(call.call_args.args[0], method)
                    self.assertEqual(call.call_args.args[1]['caption'], 'Attached')
                    self.assertEqual(call.call_args.args[1]['message_thread_id'], 7)
                    self.assertEqual(call.call_args.args[1]['reply_parameters']['message_id'], 9)
                    self.assertEqual(call.call_args.args[1]['parse_mode'], 'HTML')

    async def test_motion_uploads_and_document_override(self):
        bodies = []

        def capture(method, body, content_type, timeout, *, content_length):
            bodies.append(b''.join(body))
            self.assertEqual(len(bodies[-1]), content_length)
            return {'message_id': 12}

        with tempfile.TemporaryDirectory() as temp:
            token = Path(temp) / 'token'
            token.write_text('test-token')
            api = Telegram(token)
            for suffix, method, field in (('.mp4', 'sendVideo', 'video'), ('.MOV', 'sendVideo', 'video'),
                                          ('.m4v', 'sendVideo', 'video'), ('.gif', 'sendAnimation', 'animation')):
                image = Path(temp) / ('clip' + suffix)
                image.write_bytes(b'media')
                row = {'chat': -42, 'thread': 7, 'text': 'Attached', 'image': str(image)}
                with patch.object(api, '_request', side_effect=capture) as request:
                    bodies.clear()
                    await api.send(row)
                    await api.send(row)
                    for invocation, body in zip(request.call_args_list, bodies):
                        self.assertEqual(invocation.args[0], method)
                        self.assertIn(('name="%s"; filename=' % field).encode(), body)
                        self.assertEqual(b'name="supports_streaming"\r\n\r\ntrue' in body, method == 'sendVideo')
                    row['as_document'] = True
                    await api.send(row)
                    self.assertEqual(request.call_args.args[0], 'sendDocument')
                    self.assertIn(b'name="document"; filename=', bodies[-1])

    async def test_media_rejection_falls_back_to_document_and_records_problem(self):
        with tempfile.TemporaryDirectory() as temp:
            token = Path(temp) / 'token'
            token.write_text('test-token')
            api = Telegram(token, store=Mock())
            for suffix, method in (('.png', 'sendPhoto'), ('.mp4', 'sendVideo'), ('.gif', 'sendAnimation')):
                image = Path(temp) / ('clip' + suffix)
                image.write_bytes(b'media')
                with patch.object(api, 'call_multipart', side_effect=[TelegramError(400), {'message_id': 12}]) as send, \
                        patch('coordinator.problems.record') as record:
                    await api.send({'chat': -42, 'thread': 7, 'text': '**Attached**', 'image': str(image)})
                    self.assertEqual([item.args[0] for item in send.call_args_list], [method, 'sendDocument'])
                    self.assertEqual(send.call_args.args[2], str(image))
                    self.assertNotIn('supports_streaming', send.call_args.args[1])
                    self.assertEqual(send.call_args.args[1]['caption'], 'Attached')
                    record.assert_called_once_with(api._store, 'telegram', 'media-send-failed',
                                                   'method=%s telegram=400' % method)

    async def test_as_document_forces_document_for_small_photo(self):
        with tempfile.TemporaryDirectory() as temp:
            token = Path(temp) / 'token'
            token.write_text('test-token')
            api = Telegram(token)
            photo = Path(temp) / 'original.jpg'
            photo.write_bytes(b'jpeg')
            with patch.object(api, 'call_multipart', return_value={'message_id': 12}) as call:
                await api.send({'chat': -42, 'thread': 7, 'text': 'Attached', 'image': str(photo),
                                'as_document': 1})
                self.assertEqual(call.call_args.args[0], 'sendDocument')
                self.assertEqual(call.call_args.args[2], str(photo))
                await api.send({'chat': -42, 'thread': 7, 'text': 'Attached', 'image': str(photo),
                                'as_document': 0})
                self.assertEqual(call.call_args.args[0], 'sendPhoto')

    async def test_caption_uses_html_and_400_falls_back_once(self):
        with tempfile.TemporaryDirectory() as temp:
            token = Path(temp) / 'token'
            token.write_text('test-token')
            photo = Path(temp) / 'photo.png'
            photo.write_bytes(b'photo')
            api = Telegram(token)
            with patch.object(api, 'call_multipart', side_effect=[TelegramError(400),
                                                                   {'message_id': 12}]) as call:
                await api.send({'chat': -42, 'thread': 7, 'text': '**Photo** & more',
                                'image': str(photo)})
                self.assertEqual(call.call_count, 2)
                self.assertEqual(call.call_args_list[0].args[1]['caption'], '<b>Photo</b> &amp; more')
                self.assertEqual(call.call_args_list[0].args[1]['parse_mode'], 'HTML')
                self.assertEqual(call.call_args_list[1].args[1]['caption'], 'Photo & more')
                self.assertNotIn('parse_mode', call.call_args_list[1].args[1])
