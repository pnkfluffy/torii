"""Telegram transport. Errors never include credential-bearing URLs."""

import asyncio
import base64
from contextlib import contextmanager
import http.client
import json
import logging
import mimetypes
import os
import re
from pathlib import Path
import selectors
import socket
import ssl
import stat
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

from . import extension
from . import tls
from .formatting import html_link_entities, html_to_text, markdown_to_html
from .scrub import sanitize

logger = logging.getLogger(__name__)

MAX_PHOTO_BYTES = 10 * 1024 * 1024
MAX_DOCUMENT_BYTES = 50 * 1024 * 1024
MAX_DOWNLOAD_BYTES = 20 * 1024 * 1024
CLOUD_API = 'https://api.telegram.org'
MIB = 1024 * 1024
PHOTO_SUFFIXES = {'.jpg', '.jpeg', '.png', '.webp'}
LONG_POLL_SECONDS = 20
REQUEST_SECONDS = 40
CONNECT_SECONDS = 5
TOPIC_ERRORS = {'thread_not_found': ('message thread not found', 'thread_not_found'),
                'topic_gone': ('topic_id_invalid', 'topic_deleted'),
                'topics_off': ('the chat is not a forum', 'channel_forum_missing'),
                'topic_manage_required': ('not enough rights to manage topics',),
                'topic_name_invalid': ('topic_name_invalid',),
                'topic_not_modified': ('topic_not_modified', 'topic is not modified')}
CALL_SECONDS = {'setMessageReaction': 5, 'deleteMessage': 10}
IDLE_SECONDS = 45
IDLE_PER_LANE = 4
RETRY_METHODS = frozenset({'getUpdates', 'getMe', 'getFile', 'editMessageText', 'answerCallbackQuery',
                           'setMessageReaction'})


def _plain_parameters(rendered, caption=False):
    field = 'caption' if caption else 'text'
    text = html_to_text(rendered)
    if len(text) <= (1024 if caption else 4096):
        return {field: text}
    return {field: html_to_text(rendered, link_urls=False),
            'caption_entities' if caption else 'entities': html_link_entities(rendered)}


def _create_connection(address, timeout=REQUEST_SECONDS, source_address=None):
    host, port = address
    addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    addresses.sort(key=lambda entry: entry[0] != socket.AF_INET)
    last_error = None
    for family, socktype, proto, _, sockaddr in addresses:
        connection = None
        try:
            connection = socket.socket(family, socktype, proto)
            connection.settimeout(min(CONNECT_SECONDS, timeout) if timeout is not None else CONNECT_SECONDS)
            if source_address:
                connection.bind(source_address)
            connection.connect(sockaddr)
            connection.settimeout(timeout)
            return connection
        except OSError as error:
            last_error = error
            if connection is not None:
                connection.close()
    if last_error is not None:
        raise last_error
    raise OSError('no address available')


class TelegramConnection:
    """Let the HTTP layer read an early response if the server closes the upload stream."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._create_connection = _create_connection

    def request(self, method, url, body=None, headers=None, *, encode_chunked=False):
        try:
            super().request(method, url, body, headers or {}, encode_chunked=encode_chunked)
        except (BrokenPipeError, ConnectionResetError):
            if body is None or isinstance(body, bytes) or self.sock is None:
                raise


class TelegramHTTPConnection(TelegramConnection, http.client.HTTPConnection):
    pass


class TelegramHTTPSConnection(TelegramConnection, http.client.HTTPSConnection):
    pass


class TelegramHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self):
        super().__init__(context=tls.client_context())

    def https_open(self, request):
        return self.do_open(TelegramHTTPSConnection, request, context=self._context)


def _quiet(sock):
    """Whether an idle socket has no buffered bytes and no FIN, so a request on it cannot meet a closed peer."""
    if sock is None or isinstance(sock, ssl.SSLSocket) and sock.pending():
        return False
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(sock, selectors.EVENT_READ)
            return not selector.select(0)
    except (OSError, ValueError):
        return False


def _proxy(scheme, host):
    """The proxy urllib would use for this server, as (host, port, CONNECT headers), or None."""
    proxy = urllib.request.getproxies().get(scheme)
    if not proxy or urllib.request.proxy_bypass(host):
        return None
    parts = urllib.parse.urlsplit(proxy if '://' in proxy else 'http://' + proxy)
    headers = {}
    if parts.username is not None:
        credentials = urllib.parse.unquote(parts.username) + ':' + urllib.parse.unquote(parts.password or '')
        headers['Proxy-Authorization'] = 'Basic ' + base64.b64encode(credentials.encode()).decode()
    return parts.hostname, parts.port or 80, headers


class Pool:
    """Keep-alive connections to one Telegram server.

    getUpdates has its own lane, so a long poll never holds a connection a send needs.
    Each connection in use belongs to one thread; only the idle stacks are shared.
    """

    def __init__(self, base):
        parts = urllib.parse.urlsplit(base)
        self.prefix = parts.path.rstrip('/')
        self.https = parts.scheme == 'https'
        self.host = parts.hostname
        self.port = parts.port or (443 if self.https else 80)
        self.context = tls.client_context() if self.https else None
        self.proxy = _proxy(parts.scheme, self.host)
        self.lock = threading.Lock()
        self.idle = {True: [], False: []}

    def connect(self, timeout):
        host, port, headers = self.proxy or (self.host, self.port, None)
        if self.https:
            connection = TelegramHTTPSConnection(host, port, timeout=timeout, context=self.context)
        else:
            connection = TelegramHTTPConnection(host, port, timeout=timeout)
        if self.proxy:
            connection.set_tunnel(self.host, self.port, headers)
        return connection

    def take(self, lane):
        stale = []
        connection = None
        with self.lock:
            idle = self.idle[lane]
            while idle and connection is None:
                candidate, used = idle.pop()
                if time.monotonic() - used < IDLE_SECONDS and _quiet(candidate.sock):
                    connection = candidate
                else:
                    stale.append(candidate)
        for candidate in stale:
            candidate.close()
        return connection

    def give(self, lane, connection):
        with self.lock:
            if len(self.idle[lane]) < IDLE_PER_LANE:
                self.idle[lane].append((connection, time.monotonic()))
                return
        connection.close()

    def post(self, lane, path, body, headers, timeout, retry):
        """Return (status, reason, body).

        A reused socket the peer dropped is replaced and the request sent again only when retry is set,
        because bytes of a send may already have reached Telegram.
        """
        connection = self.take(lane)
        while True:
            reused = connection is not None
            if reused:
                connection.timeout = timeout
                connection.sock.settimeout(timeout)
            else:
                connection = self.connect(timeout)
            try:
                connection.request('POST', path, body, headers)
                response = connection.getresponse()
                data = response.read()
            except (http.client.BadStatusLine, ConnectionError):
                connection.close()
                if not (reused and retry):
                    raise
                connection = None
                continue
            except BaseException:
                connection.close()
                raise
            if response.will_close:
                connection.close()
            else:
                self.give(lane, connection)
            return response.status, response.reason, data


_pools = {}
_pools_lock = threading.Lock()


def pool(base):
    with _pools_lock:
        if base not in _pools:
            _pools[base] = Pool(base)
        return _pools[base]


def local_server(store):
    """The add-on's own Telegram server, or None for the cloud API."""
    return extension.active().telegram_server(store) if store is not None else None


def local_api(store):
    server = local_server(store)
    return server.base(store) if server else None


def document_limit(store):
    server = local_server(store)
    return server.LOCAL_BYTES if server else MAX_DOCUMENT_BYTES


def download_limit(store):
    server = local_server(store)
    return server.LOCAL_BYTES if server else MAX_DOWNLOAD_BYTES


def follow_server(store):
    """Each Telegram server numbers updates on its own, so a saved offset is dropped when the server changes."""
    server = local_api(store) or CLOUD_API
    if (store.get('offset_server') or CLOUD_API) != server:
        with store.db:
            store.put('offset', 0)
            store.put('offset_server', server)
        logger.info('telegram server changed; update offset reset local=%s', server != CLOUD_API)


def photo_path(path, size):
    return path.suffix.lower() in PHOTO_SUFFIXES and size <= MAX_PHOTO_BYTES


def _multipart_chunks(source, size, prefix, suffix):
    yield prefix
    while size:
        chunk = source.read(min(size, 64 * 1024))
        if not chunk:
            raise TelegramError('image-read-failed')
        size -= len(chunk)
        yield chunk
    yield suffix


@contextmanager
def multipart_body(parameters, path, method, protected=None, document_bytes=MAX_DOCUMENT_BYTES):
    boundary = 'torii-' + uuid.uuid4().hex
    chunks = []
    for name, value in parameters.items():
        encoded = json.dumps(value, separators=(',', ':')) if isinstance(value, (dict, list)) else str(value)
        chunks.extend((('--' + boundary + '\r\n').encode(),
                       ('Content-Disposition: form-data; name="' + name + '"\r\n\r\n').encode(),
                       encoded.encode(), b'\r\n'))
    field = {'sendPhoto': 'photo', 'sendVideo': 'video', 'sendAnimation': 'animation'}.get(method, 'document')
    filename = urllib.parse.quote(path.name, safe='')
    mime = mimetypes.guess_type(path.name)[0] or 'application/octet-stream'
    limit = MAX_PHOTO_BYTES if method == 'sendPhoto' else document_bytes
    chunks.extend((('--' + boundary + '\r\n').encode(),
                   ('Content-Disposition: form-data; name="' + field + '"; filename="' + filename + '"\r\n').encode(),
                   ('Content-Type: ' + mime + '\r\n\r\n').encode()))
    prefix = b''.join(chunks)
    suffix = ('\r\n--' + boundary + '--\r\n').encode()
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, 'rb') as source:
        metadata = os.fstat(source.fileno())
        if protected is not None and protected.protected(path, metadata):
            raise TelegramError('protected-image-path')
        if not stat.S_ISREG(metadata.st_mode):
            raise TelegramError('image-is-not-a-file')
        size = metadata.st_size
        if size > limit:
            raise TelegramError('image-too-large')
        yield (_multipart_chunks(source, size, prefix, suffix), 'multipart/form-data; boundary=' + boundary,
               len(prefix) + size + len(suffix))


def _reason(detail, method=None):
    """Fixed codes for API descriptions Torii acts on."""
    description = detail.get("description") if isinstance(detail, dict) else None
    description = description.lower() if isinstance(description, str) else ''
    if "message to delete not found" in description:
        return "message_not_found"
    if method == 'editForumTopic' and 'chat_admin_required' in description:
        return 'topic_manage_required'
    if any(fragment in description for fragment in ('button_', 'reply markup', 'inline keyboard')):
        return 'reply_markup_invalid'
    for code, fragments in TOPIC_ERRORS.items():
        if any(fragment in description for fragment in fragments):
            return code
    return "message_not_modified" if "message is not modified" in description else None


class TelegramError(Exception):
    def __init__(self, code, retry_after=None, reason=None, description=None):
        self.code = code
        self.retry_after = retry_after
        self.reason = reason
        self.description = description
        super().__init__(f"Telegram request failed ({code})")


class ImageUnavailable(Exception):
    pass


class Telegram:
    _api = CLOUD_API
    _local = False
    _document_bytes = MAX_DOCUMENT_BYTES
    _server = None

    def __init__(self, token_file: Path, store=None):
        self._store = store
        self._server = local_server(store)
        if self._server:
            self._api, self._local, self._document_bytes = self._server.base(store), True, self._server.LOCAL_BYTES
        self._token_file = token_file.resolve()
        self._token = token_file.read_text().strip()
        if not self._token:
            raise ValueError("Token file is empty")

    def _call(self, method, data, timeout=REQUEST_SECONDS):
        return self._request(method, json.dumps(data).encode(), 'application/json', timeout)

    def _upload_description(self, text):
        if isinstance(text, str) and text.strip():
            text = urllib.parse.unquote(text).replace(self._token, '[token]')
            return sanitize(text, limit=1024)
        return None

    def _request(self, method, data, content_type, timeout=REQUEST_SECONDS, *, content_length=None):
        started = time.monotonic()
        headers = {'Content-Type': content_type}
        if content_length is not None:
            headers['Content-Length'] = str(content_length)
        connections = pool(self._api)
        try:
            status, status_reason, body = connections.post(
                method == 'getUpdates', connections.prefix + '/bot' + self._token + '/' + method,
                data, headers, timeout, method in RETRY_METHODS)
            if 200 <= status < 300:
                result = json.loads(body)
        except (OSError, ValueError, http.client.HTTPException) as error:
            raise TelegramError("network-or-invalid-response",
                                reason='timeout' if isinstance(error, socket.timeout) else None) from None
        finally:
            seconds = time.monotonic() - started
            if method != 'getUpdates' and seconds > 5:
                logger.info('telegram call slow method=%s seconds=%.1f', method, seconds)
        if not 200 <= status < 300:
            text = body[:8192].decode('utf-8', errors='replace')
            try:
                detail = json.loads(text)
            except ValueError:
                detail = None
            parsed = detail if isinstance(detail, dict) else {}
            parameters = parsed.get('parameters')
            retry = parameters.get('retry_after') if isinstance(parameters, dict) else None
            description = None
            if content_length is not None:
                fallback = html_to_text(text, link_urls=False).strip() if detail is None else ''
                description = self._upload_description(parsed.get('description') or fallback or status_reason)
            raise TelegramError(status, retry, _reason(parsed, method), description)
        if not isinstance(result, dict):
            raise TelegramError('network-or-invalid-response')
        if not result.get("ok"):
            code = result.get('error_code')
            parameters = result.get('parameters')
            retry = parameters.get('retry_after') if isinstance(parameters, dict) else None
            description = self._upload_description(result.get('description')) if content_length is not None else None
            raise TelegramError(code if type(code) is int else 'api', retry, _reason(result, method), description)
        return result["result"]

    def _call_multipart(self, method, parameters, image, protected=None):
        from .attachment_paths import attachment_paths

        protected = protected or attachment_paths(self._store, self._token_file)
        try:
            path = Path(image).resolve(strict=True)
            if protected.protected(path):
                raise TelegramError('protected-image-path')
            with multipart_body(parameters, path, method, protected, self._document_bytes) as (body, content_type, length):
                timeout = REQUEST_SECONDS + length // MIB if self._local else REQUEST_SECONDS
                return self._request(method, body, content_type, timeout, content_length=length)
        except FileNotFoundError:
            raise ImageUnavailable() from None
        except OSError:
            raise TelegramError('image-read-failed') from None

    async def call(self, method, **data):
        return await asyncio.to_thread(self._call, method, data, CALL_SECONDS.get(method, REQUEST_SECONDS))

    async def call_multipart(self, method, parameters, image):
        from .attachment_paths import attachment_paths

        protected = attachment_paths(self._store, self._token_file)
        return await asyncio.to_thread(self._call_multipart, method, parameters, image, protected)

    async def updates(self, offset):
        return await asyncio.to_thread(self._call, "getUpdates", {
            "offset": offset, "timeout": LONG_POLL_SECONDS, "allowed_updates": ["message", "callback_query", "message_reaction", "my_chat_member"]},
            LONG_POLL_SECONDS + 10)

    async def create_topic(self, chat, name):
        topic = await self.call('createForumTopic', chat_id=chat, name=name)
        return topic['message_thread_id']

    async def set_default_admin_rights(self):
        return await self.call('setMyDefaultAdministratorRights', rights={
            'is_anonymous': False, 'can_manage_chat': True, 'can_delete_messages': True,
            'can_manage_video_chats': False, 'can_restrict_members': False,
            'can_promote_members': False, 'can_change_info': False, 'can_invite_users': False,
            'can_pin_messages': False, 'can_manage_topics': True})

    async def send(self, row):
        if row.get('kind') == 'local-note':
            marker, _, quote = row['text'].partition('\n')
            parameters = {'chat_id': row['chat'], 'text': row['text'], 'disable_notification': True,
                          'entities': [{'type': 'expandable_blockquote',
                                        'offset': len((marker + '\n').encode('utf-16-le')) // 2,
                                        'length': len(quote.encode('utf-16-le')) // 2}]}
            if row['thread']:
                parameters['message_thread_id'] = row['thread']
            try:
                return await self.call('sendMessage', **parameters)
            except TelegramError as error:
                if error.code != 400:
                    raise
                parameters.pop('entities')
                return await self.call('sendMessage', **parameters)
        rendered = markdown_to_html(row['text'])
        if row.get('edit_message'):
            parameters = {"chat_id": row["chat"], "message_id": row["edit_message"], "text": rendered,
                          "parse_mode": "HTML",
                          "reply_markup": json.loads(row['reply_markup']) if row.get('reply_markup')
                          else {"inline_keyboard": []}}
            try:
                await self.call("editMessageText", **parameters)
            except TelegramError as error:
                if error.code != 400:
                    raise
                if error.reason != 'message_not_modified':
                    parameters = dict(parameters)
                    parameters.pop('parse_mode')
                    parameters.update(_plain_parameters(rendered))
                    try:
                        await self.call("editMessageText", **parameters)
                    except TelegramError as retry:
                        if retry.reason != 'message_not_modified':
                            raise
            return {"message_id": row["edit_message"]}
        parameters = {"chat_id": row["chat"]}
        if row["thread"]:
            parameters["message_thread_id"] = row["thread"]
        if row.get('image'):
            parameters['caption'] = rendered
        else:
            parameters['text'] = rendered
        parameters['parse_mode'] = 'HTML'
        if row.get('reply_markup'):
            parameters['reply_markup'] = json.loads(row['reply_markup'])
        if row.get("reply_to"):
            parameters["reply_parameters"] = {"message_id": row["reply_to"], "allow_sending_without_reply": True}
        if row.get('image'):
            path = Path(row['image'])
            try:
                size = path.stat().st_size
            except FileNotFoundError:
                raise ImageUnavailable() from None
            except OSError:
                raise TelegramError('image-read-failed') from None
            method = 'sendDocument'
            if not row.get('as_document'):
                if photo_path(path, size):
                    method = 'sendPhoto'
                elif path.suffix.lower() in {'.mp4', '.mov', '.m4v'}:
                    method = 'sendVideo'
                    parameters['supports_streaming'] = 'true'
                elif path.suffix.lower() == '.gif':
                    method = 'sendAnimation'
            try:
                return await self.call_multipart(method, parameters, row['image'])
            except TelegramError as error:
                if error.code != 400:
                    raise
                if (row.get('upload_error') is not None and method == 'sendDocument'
                        and "can't parse entities" not in (error.description or '').lower()):
                    raise
                parameters = dict(parameters)
                parameters.pop('parse_mode')
                parameters.update(_plain_parameters(rendered, caption=True))
                if method in ('sendPhoto', 'sendVideo', 'sendAnimation'):
                    from . import problems
                    if self._store is not None:
                        problems.record(self._store, 'telegram', 'media-send-failed',
                                        'method=%s telegram=%s' % (method, error.code))
                    parameters.pop('supports_streaming', None)
                    method = 'sendDocument'
                return await self.call_multipart(method, parameters, row['image'])
        try:
            return await self.call("sendMessage", **parameters)
        except TelegramError as error:
            if error.code != 400:
                raise
            parameters.pop('parse_mode')
            parameters.update(_plain_parameters(rendered))
            return await self.call("sendMessage", **parameters)

    def _download_file(self, file_id, max_bytes):
        info = self._call("getFile", {"file_id": file_id},
                          REQUEST_SECONDS + max_bytes // MIB if self._local else REQUEST_SECONDS)
        if not isinstance(info, dict):
            raise TelegramError("invalid-file-path")
        path = info.get("file_path")
        size = info.get("file_size")
        if size is not None:
            if type(size) is not int or size < 0:
                raise TelegramError("invalid-file-path")
            if size > max_bytes:
                raise TelegramError("file-too-large")
        if self._local:
            return self._read_local(path, max_bytes)
        if (not isinstance(path, str) or not path or re.search(r"[\x00-\x1f\x7f-\x9f\\]", path)
                or path.startswith("/") or ".." in path.split("/")):
            raise TelegramError("invalid-file-path")

        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, request, fp, code, msg, headers, newurl):
                return None

        request = urllib.request.Request(self._api + "/file/bot" + self._token + "/"
                                         + urllib.parse.quote(path, safe='/'))
        try:
            download_opener = urllib.request.build_opener(NoRedirect, TelegramHTTPSHandler())
            with download_opener.open(request, timeout=40) as response:
                data = response.read(max_bytes + 1)
        except urllib.error.HTTPError as error:
            raise TelegramError(error.code) from None
        except (OSError, ValueError) as error:
            timed_out = isinstance(error, socket.timeout) or isinstance(getattr(error, 'reason', None), socket.timeout)
            raise TelegramError("file-download-timeout" if timed_out else "file-download-failed") from None
        if len(data) > max_bytes:
            raise TelegramError("file-too-large")
        if not data:
            raise TelegramError("empty-file-download")
        return data

    def _read_local(self, path, max_bytes):
        try:
            data = self._server.read_file(path, max_bytes)
        except ValueError as error:
            code = 'file-too-large' if str(error) == 'file-too-large' else 'invalid-file-path'
            raise TelegramError(code) from None
        except OSError:
            raise TelegramError('file-download-failed') from None
        if not data:
            raise TelegramError("empty-file-download")
        return data

    async def download_file(self, file_id, max_bytes):
        return await asyncio.to_thread(self._download_file, file_id, max_bytes)
