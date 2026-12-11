import ast
import contextlib
import io
import json
from pathlib import Path
import re
import ssl
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch
import urllib.request

from coordinator import opencode_subscription, telegram, tls, transcription


HOOKS = bool(tls.libssl()) or hasattr(ssl.SSLContext, 'set_groups')
STRONG = {'TLS_AES_256_GCM_SHA384', 'TLS_CHACHA20_POLY1305_SHA256'}
CERT_CONFIG = '''[req]
distinguished_name = name
x509_extensions = leaf
prompt = no
[name]
CN = 127.0.0.1
[leaf]
basicConstraints = critical, CA:TRUE
keyUsage = critical, digitalSignature, keyCertSign
extendedKeyUsage = serverAuth
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid
subjectAltName = IP:127.0.0.1
'''


def assert_hardened(case, context):
    minimum_version = (ssl.TLSVersion.TLSv1_3 if ssl.HAS_TLSv1_3
                       else ssl.create_default_context().minimum_version)
    case.assertEqual(context.minimum_version, minimum_version)
    case.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
    case.assertTrue(context.check_hostname)
    if ssl.HAS_TLSv1_3 and HOOKS:
        case.assertEqual({c['name'] for c in context.get_ciphers() if c['protocol'] == 'TLSv1.3'}, STRONG)


def mlkem_supported():
    return tls.set_groups(ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER), 'X25519MLKEM768')


def direct_tls_bypasses(source, module, *, private=False):
    local_cert_validation = private and 'PROTOCOL_TLS_SERVER' in source and '.load_verify_locations(' in source
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call):
            continue
        name = ast.unparse(node.func).rsplit('.', 1)[-1]
        keywords = {keyword.arg: keyword.value for keyword in node.keywords}
        if name == 'SSLContext' and not local_cert_validation:
            protocol = keywords.get('protocol', node.args[0] if node.args else None)
            if protocol is not None and ast.unparse(protocol).rsplit('.', 1)[-1] == 'PROTOCOL_TLS_CLIENT':
                yield node.lineno
        if name in ('open_connection', 'create_connection') and 'ssl' in keywords:
            context = ast.unparse(keywords['ssl'])
            if module == 'update_freeze.py' and name == 'open_connection' and context == 'context':
                continue
            if context not in ('tls.client_context()', 'None', 'False'):
                yield node.lineno


class HandshakeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        root = Path(temporary.name)
        cls.cert, cls.key = root / 'cert.pem', root / 'key.pem'
        (root / 'openssl.cnf').write_text(CERT_CONFIG)
        subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                        '-config', root / 'openssl.cnf', '-keyout', cls.key, '-out', cls.cert],
                       check=True, capture_output=True, timeout=60)

    def server(self, maximum=None, ciphersuites=None, groups=None):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(self.cert, self.key)
        if maximum:
            context.maximum_version = maximum
        if ciphersuites:
            self.assertTrue(tls.set_ciphersuites(context, ciphersuites))
        if groups:
            self.assertTrue(tls.set_groups(context, groups))
        return context

    def handshake(self, server, client=None):
        if client is None:
            client = tls.client_context()
        client.load_verify_locations(self.cert)
        wires = [ssl.MemoryBIO() for _ in range(4)]
        ends = [client.wrap_bio(wires[0], wires[1], server_hostname='127.0.0.1'),
                server.wrap_bio(wires[2], wires[3], server_side=True)]
        finished = set()
        for _ in range(20):
            for end in ends:
                if end not in finished:
                    try:
                        end.do_handshake()
                        finished.add(end)
                    except ssl.SSLWantReadError:
                        pass
            wires[2].write(wires[1].read())
            wires[0].write(wires[3].read())
            if len(finished) == 2:
                return ends[0]
        raise AssertionError('handshake did not settle')

    @unittest.skipUnless(ssl.HAS_TLSv1_3, 'host OpenSSL has no TLS 1.3 support')
    def test_hardened_context_completes_tls13_with_a_256_bit_cipher(self):
        connection = self.handshake(self.server())
        self.assertEqual(connection.version(), 'TLSv1.3')
        self.assertEqual(connection.cipher()[2], 256)
        self.assertEqual(connection.getpeercert()['subject'], ((('commonName', '127.0.0.1'),),))

    @unittest.skipUnless(ssl.HAS_TLSv1_3, 'host OpenSSL has no TLS 1.3 support')
    def test_tls12_server_is_rejected(self):
        with self.assertRaises(ssl.SSLError):
            self.handshake(self.server(maximum=ssl.TLSVersion.TLSv1_2))

    def test_untrusted_certificate_is_rejected(self):
        client = tls.client_context()
        with self.assertRaises(ssl.SSLCertVerificationError):
            wires = [ssl.MemoryBIO() for _ in range(4)]
            near = client.wrap_bio(wires[0], wires[1], server_hostname='127.0.0.1')
            far = self.server().wrap_bio(wires[2], wires[3], server_side=True)
            for _ in range(6):
                for end in (near, far):
                    try:
                        end.do_handshake()
                    except ssl.SSLWantReadError:
                        pass
                wires[2].write(wires[1].read())
                wires[0].write(wires[3].read())

    @unittest.skipUnless(ssl.HAS_TLSv1_3 and HOOKS,
                         'host OpenSSL lacks TLS 1.3 or its ciphersuite hook')
    def test_aes128_only_server_is_rejected(self):
        with self.assertRaises(ssl.SSLError):
            self.handshake(self.server(ciphersuites='TLS_AES_128_GCM_SHA256'))
        connection = self.handshake(self.server(ciphersuites='TLS_CHACHA20_POLY1305_SHA256'))
        self.assertEqual(connection.cipher()[0], 'TLS_CHACHA20_POLY1305_SHA256')

    @unittest.skipUnless(ssl.HAS_TLSv1_3 and HOOKS and mlkem_supported(),
                         'host OpenSSL lacks TLS 1.3 or X25519MLKEM768')
    def test_hybrid_group_is_offered_and_classic_groups_remain_fallbacks(self):
        for group in ('X25519MLKEM768', 'X25519', 'P-256'):
            self.assertEqual(self.handshake(self.server(groups=group)).version(), 'TLSv1.3')
        with self.assertRaises(ssl.SSLError):
            self.handshake(self.server(groups='X448'))

    @unittest.skipUnless(ssl.HAS_TLSv1_3 and HOOKS, 'host OpenSSL lacks TLS 1.3 or its group hook')
    def test_rejected_hybrid_list_falls_back_to_classic_groups(self):
        servers = {group: self.server(groups=group) for group in ('X25519', 'P-256', 'X448')}
        set_groups = tls.set_groups
        with patch.object(tls, 'set_groups', side_effect=lambda context, groups:
                          set_groups(context, groups.replace('X25519MLKEM768', 'NOT-A-GROUP'))) as configure:
            client = tls.client_context()
        self.assertEqual([call.args[1] for call in configure.call_args_list],
                         ['X25519MLKEM768:X25519:P-256', 'X25519:P-256'])
        for group in ('X25519', 'P-256'):
            self.assertEqual(self.handshake(servers[group], client).version(), 'TLSv1.3')
        with self.assertRaises(ssl.SSLError):
            self.handshake(servers['X448'], client)

    @unittest.skipUnless(ssl.HAS_TLSv1_3, 'host OpenSSL has no TLS 1.3 support')
    def test_pointer_options_mismatch_preserves_verified_tls13_without_c_writes(self):
        context = ssl.create_default_context()
        library = Mock()
        library.SSL_CTX_get_options.return_value = int(context.options) ^ (1 << 63)
        pointer = tls.ctypes.c_void_p(1)
        with patch.object(tls, 'libssl', return_value=library), \
                patch.object(tls.ctypes.c_void_p, 'from_address', return_value=pointer), \
                patch.object(ssl.SSLContext, 'set_ciphersuites', None, create=True), \
                patch.object(ssl.SSLContext, 'set_groups', None, create=True):
            self.assertIsNone(tls.handle(context))
            library.SSL_CTX_get_options.assert_called_once_with(pointer.value)
            context = tls.client_context()
        library.SSL_CTX_set_ciphersuites.assert_not_called()
        library.SSL_CTX_ctrl.assert_not_called()
        self.assertEqual(context.minimum_version, ssl.TLSVersion.TLSv1_3)
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(context.check_hostname)
        self.assertEqual(self.handshake(self.server(), context).version(), 'TLSv1.3')

    @unittest.skipUnless(ssl.HAS_TLSv1_3, 'host OpenSSL has no TLS 1.3 support')
    def test_missing_hooks_keep_a_working_verified_tls13_context(self):
        native = [patch.object(ssl.SSLContext, name, create=True, side_effect=ssl.SSLError)
                  for name in ('set_groups', 'set_ciphersuites')]
        for patches in ([patch.object(tls, 'libssl', return_value=None)], native):
            with self.subTest(patches=len(patches)), contextlib.ExitStack() as stack:
                for item in patches:
                    stack.enter_context(item)
                context = tls.client_context()
                self.assertFalse(tls.set_groups(context, tls.GROUPS))
                self.assertFalse(tls.set_ciphersuites(context, tls.CIPHERSUITES))
                self.assertEqual(context.minimum_version, ssl.TLSVersion.TLSv1_3)
                self.assertIn('TLS_AES_128_GCM_SHA256', {c['name'] for c in context.get_ciphers()})
                self.assertEqual(self.handshake(self.server()).version(), 'TLSv1.3')
                with self.assertRaises(ssl.SSLError):
                    self.handshake(self.server(maximum=ssl.TLSVersion.TLSv1_2))

    def test_host_without_tls13_keeps_the_default_floor(self):
        with patch.object(ssl, 'HAS_TLSv1_3', False):
            context = tls.client_context()
        self.assertEqual(context.minimum_version, ssl.create_default_context().minimum_version)
        self.assertTrue(context.check_hostname)

    def test_unknown_group_list_is_refused_without_breaking_the_context(self):
        context = tls.client_context()
        self.assertFalse(tls.set_groups(context, 'NOT-A-GROUP'))
        minimum_version = (ssl.TLSVersion.TLSv1_3 if ssl.HAS_TLSv1_3
                           else ssl.create_default_context().minimum_version)
        self.assertEqual(context.minimum_version, minimum_version)

    def test_unsupported_builds_skip_the_pointer_hooks(self):
        self.addCleanup(tls.libssl.cache_clear)
        for override in (patch.object(ssl, 'OPENSSL_VERSION', 'LibreSSL 2.8.3'),
                         patch.object(tls.sys, 'version_info', (3, 15))):
            tls.libssl.cache_clear()
            with override, patch.object(tls.ctypes, 'CDLL') as open_library:
                self.assertIsNone(tls.libssl())
                open_library.assert_not_called()


class CallerTests(unittest.IsolatedAsyncioTestCase):
    def test_telegram_api_and_downloads_use_the_hardened_context(self):
        pool = telegram.Pool(telegram.CLOUD_API)
        assert_hardened(self, pool.context)
        self.assertIs(pool.connect(5)._context, pool.context)
        self.assertIsNone(telegram.Pool('http://127.0.0.1:8081').context)
        assert_hardened(self, telegram.TelegramHTTPSHandler()._context)

    def test_opencode_requests_use_the_hardened_context(self):
        with patch.object(opencode_subscription, 'build_opener') as build:
            opencode_subscription.open_url(urllib.request.Request('https://opencode.ai/zen/go/v1/usage'))
        handler, = [h for h in build.call_args.args if isinstance(h, urllib.request.HTTPSHandler)]
        assert_hardened(self, handler._context)

    def test_uv_download_uses_the_hardened_context(self):
        with tempfile.TemporaryDirectory() as root, \
                patch.object(transcription.shutil, 'which', return_value=None), \
                patch.object(transcription.host_os.platform, 'system', return_value='Darwin'), \
                patch.object(transcription.host_os.platform, 'machine', return_value='arm64'), \
                patch.object(transcription.urllib.request, 'urlopen', return_value=io.BytesIO(b'x')) as fetch:
            with self.assertRaises(RuntimeError):
                transcription.uv_binary(Path(root), {'PATH': ''})
        assert_hardened(self, fetch.call_args.kwargs['context'])

    def test_no_outbound_https_client_bypasses_the_shared_context(self):
        repo = Path(__file__).resolve().parents[1]
        omitted = json.loads((repo / 'scripts/public_snapshot_files.json').read_text())['omit']
        root = repo / 'coordinator'
        for path in sorted(root.rglob('*.py')):
            module = path.relative_to(root).as_posix()
            if module == 'tls.py':
                continue
            source = path.read_text()
            self.assertEqual(re.findall(r'^(?!class ).*?(create_default_context|_create_unverified_context|(?<!Telegram)HTTPSConnection\(|wrap_socket\(|wrap_bio\()',
                                        source, re.M), [], str(path))
            for call in re.findall(r'^(?!class ).*TelegramHTTPSConnection\([^\n]*', source, re.M):
                self.assertIn('context=self.context', call, str(path))
            for call in re.findall(r'urlopen\([^\n]*', source):
                self.assertIn('context=tls.client_context()', call, str(path))
            for call in re.findall(r'build_opener\([^\n]*', source):
                self.assertIn('HTTPSHandler(', call, str(path))
            for call in re.findall(r'(?<!Telegram)HTTPSHandler\([^\n]*', source):
                self.assertIn('context=tls.client_context()', call, str(path))
            private = path.relative_to(repo).as_posix() in omitted
            self.assertEqual(list(direct_tls_bypasses(source, module, private=private)), [], str(path))

    def test_direct_tls_bypass_guard_distinguishes_client_and_server_use(self):
        for source, module, bypass in (
            ('ssl.SSLContext(\n    ssl.PROTOCOL_TLS_CLIENT)', 'other.py', [1]),
            ('SSLContext(protocol=PROTOCOL_TLS_CLIENT)', 'other.py', [1]),
            ('SSLContext(PROTOCOL_TLS_SERVER)', 'other.py', []),
            ('loop.create_connection(factory, host,\n    ssl=True)', 'other.py', [1]),
            ('open_connection(host, ssl=context)', 'other.py', [1]),
            ('open_connection(host, ssl=context)', 'update_freeze.py', []),
            ('loop.create_connection(factory, host, ssl=tls.client_context())', 'other.py', []),
            ('socket.create_connection((host, port))', 'other.py', []),
        ):
            with self.subTest(source=source, module=module):
                self.assertEqual(list(direct_tls_bypasses(source, module)), bypass)

    def test_private_local_certificate_validation_keeps_outbound_checks(self):
        client = 'trust = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)\n'
        local = client + ('trust.load_verify_locations(cert)\n'
                          'server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)\n')
        self.assertEqual(list(direct_tls_bypasses(client, 'client.py', private=True)), [1])
        self.assertEqual(list(direct_tls_bypasses(local, 'local.py')), [1])
        self.assertEqual(list(direct_tls_bypasses(local, 'local.py', private=True)), [])
        outbound = local + 'loop.create_connection(factory, host, ssl=trust)'
        self.assertEqual(list(direct_tls_bypasses(outbound, 'local.py', private=True)), [4])


if __name__ == '__main__':
    unittest.main()
