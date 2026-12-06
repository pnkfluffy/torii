"""Hardened TLS client context shared by every outbound HTTPS caller.

CPython through 3.14 can apply TLS 1.3 ciphersuites and key-exchange groups
through the ``_ssl`` module's libssl when it uses OpenSSL 1.1.1 or newer.
Certificate and hostname verification apply on every host.
"""

import ctypes
import functools
import ssl
import sys

CIPHERSUITES = 'TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256'
CLASSIC_GROUPS = 'X25519:P-256'
GROUPS = 'X25519MLKEM768:' + CLASSIC_GROUPS
SET_GROUPS_LIST = 92


def client_context():
    """Return a verifying client context with TLS 1.3 and restricted groups and ciphers where supported."""
    context = ssl.create_default_context()
    if ssl.HAS_TLSv1_3:
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        set_ciphersuites(context, CIPHERSUITES)
        if not set_groups(context, GROUPS):
            set_groups(context, CLASSIC_GROUPS)
    return context


def set_ciphersuites(context, value):
    """Restrict TLS 1.3 ciphersuites; return whether the context now offers only them."""
    native = getattr(context, 'set_ciphersuites', None)
    if native is not None:
        try:
            native(value)
        except ssl.SSLError:
            return False
    else:
        library = libssl()
        if library is None or (pointer := handle(context)) is None:
            return False
        if library.SSL_CTX_set_ciphersuites(pointer, value.encode()) != 1:
            return False
    offered = {cipher['name'] for cipher in context.get_ciphers() if cipher['protocol'] == 'TLSv1.3'}
    return offered == set(value.split(':'))


def set_groups(context, value):
    """Return whether the context accepted the key-exchange group list."""
    native = getattr(context, 'set_groups', None)
    if native is not None:
        try:
            native(value)
        except ssl.SSLError:
            return False
        return True
    library = libssl()
    if library is None or (pointer := handle(context)) is None:
        return False
    return library.SSL_CTX_ctrl(pointer, SET_GROUPS_LIST, 0, ctypes.c_char_p(value.encode())) == 1


def handle(context):
    """Return the candidate ``SSL_CTX`` pointer only if its options match Python's view."""
    library = libssl()
    if library is None or not isinstance(context, ssl.SSLContext):
        return None
    pointer = ctypes.c_void_p.from_address(id(context) + object.__basicsize__).value
    if pointer is None or library.SSL_CTX_get_options(pointer) != int(context.options):
        return None
    return pointer


@functools.lru_cache(maxsize=None)
def libssl():
    """Return the libssl that ``_ssl`` links, or None where the pointer layout or symbols are unknown."""
    if (sys.implementation.name != 'cpython' or sys.version_info >= (3, 15)
            or not ssl.OPENSSL_VERSION.startswith('OpenSSL ')
            or ssl.OPENSSL_VERSION_INFO < (1, 1, 1)):
        return None
    try:
        library = ctypes.CDLL(ssl._ssl.__file__)
        library.SSL_CTX_get_options.argtypes = [ctypes.c_void_p]
        library.SSL_CTX_get_options.restype = ctypes.c_uint64 if ssl.OPENSSL_VERSION_INFO >= (3,) else ctypes.c_ulong
        library.SSL_CTX_set_ciphersuites.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
        library.SSL_CTX_set_ciphersuites.restype = ctypes.c_int
        library.SSL_CTX_ctrl.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_long, ctypes.c_void_p]
        library.SSL_CTX_ctrl.restype = ctypes.c_long
    except (AttributeError, OSError):
        return None
    return library
