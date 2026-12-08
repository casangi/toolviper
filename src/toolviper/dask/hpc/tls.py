"""TLS for toolviper's Dask clusters: distributed's ``Security``, with sockets that clear OpenSSL's error queue after a
failed call, on Pythons that do not do it themselves.

CPython up to 3.14.10 and 3.15.2 (all of 3.12 and 3.13) leaves an ``ERR_LIB_SYS`` entry on the thread's OpenSSL error
queue when an ``ssl`` call fails on a socket error: ``PySSL_SetError`` raises the ``OSError`` without
``ERR_clear_error()`` (python/cpython#158313, fixed in 3.14.11 and 3.15.3). OpenSSL's ``SSL_get_error()`` reads that
queue first, so from then on every TLS read or write on that thread that would block, on any connection, raises the
same ``OSError``. Tornado takes a ``BrokenPipeError`` or ``ConnectionResetError`` for a closed connection: one peer
that goes away while it is written to (a worker that stops, a Nanny's registration comm, dask/distributed#9415) closes
every healthy connection the thread then reads from. The sockets here clear the queue when a call raises an
``OSError``, as CPython now does.
"""

from __future__ import annotations

import ctypes
import functools
import ssl
import sys

import distributed.security

#: CPython clears the OpenSSL error queue itself from 3.14.11 and 3.15.3 (python/cpython#158313)
CPYTHON_CLEARS = sys.version_info >= (3, 15, 3) or (
    (3, 14, 11) <= sys.version_info < (3, 15)
)


def _err_clear_error():
    """OpenSSL's ERR_clear_error, from the libcrypto the ssl module is linked with; None if it is not found."""
    import _ssl

    for library in (getattr(_ssl, "__file__", None), None):
        try:
            function = ctypes.CDLL(library).ERR_clear_error
        except (OSError, AttributeError):
            continue
        function.argtypes, function.restype = [], None
        return function
    return None


_ERR_CLEAR_ERROR = None if CPYTHON_CLEARS else _err_clear_error()


def _clearing(method):
    """``method`` of ssl.SSLSocket, clearing the thread's OpenSSL error queue when it raises an OSError that is not an
    ssl.SSLError (CPython clears the queue before it raises those)."""

    @functools.wraps(method)
    def call(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except ssl.SSLError:
            raise
        except OSError:
            _ERR_CLEAR_ERROR()
            raise

    return call


class _SSLSocket(ssl.SSLSocket):
    """ssl.SSLSocket whose calls into OpenSSL that can fail leave no error on the queue."""

    read = _clearing(ssl.SSLSocket.read)  # recv and recv_into
    write = _clearing(ssl.SSLSocket.write)
    send = _clearing(ssl.SSLSocket.send)  # sendall
    do_handshake = _clearing(ssl.SSLSocket.do_handshake)
    unwrap = _clearing(ssl.SSLSocket.unwrap)
    pending = _clearing(ssl.SSLSocket.pending)


def _with_clearing_sockets(args: dict) -> dict:
    context = args.get("ssl_context")
    if context is not None and _ERR_CLEAR_ERROR is not None:
        context.sslsocket_class = _SSLSocket
    return args


class Security(distributed.security.Security):
    """distributed.security.Security whose TLS contexts make sockets that clear OpenSSL's error queue after a failed
    call (on Pythons that do not)."""

    def get_connection_args(self, role):
        return _with_clearing_sockets(super().get_connection_args(role))

    def get_listen_args(self, role):
        return _with_clearing_sockets(super().get_listen_args(role))
