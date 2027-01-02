"""The connection to a REST catalog has to outlive the work between two calls.

The first copy to Basin (2027-01-01) wrote data files for nine minutes between
creating a table and committing it. The idle connection was dropped on the way,
the commit never arrived, and the client waited 16 minutes to find out.
"""

from __future__ import annotations

import socket
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from pyiceberg.catalog.rest import RestCatalog
from requests import Session
from requests.exceptions import ReadTimeout
from urllib3.connection import HTTPConnection

from common.iceberg import catalog as catalog_module
from common.iceberg.rest_connection import (
    KEEPALIVE_IDLE_SECONDS,
    READ_TIMEOUT_SECONDS,
    KeepAliveAdapter,
)

# The shortest idle time after which a known hop (the NAT in front of GitHub's
# runners) forgets a connection.
NAT_IDLE_LIMIT_SECONDS = 240


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    release = threading.Event()

    def do_GET(self) -> None:
        if self.path == "/silent":
            self.release.wait(10)
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        del format, args


@pytest.fixture
def server_url() -> Iterator[str]:
    _Handler.release.clear()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    _Handler.release.set()
    server.shutdown()
    server.server_close()


def test_an_idle_connection_is_probed_before_a_nat_forgets_it(server_url: str) -> None:
    pool = KeepAliveAdapter().poolmanager.connection_from_url(server_url)
    connection = pool._new_conn()
    connection.connect()

    assert isinstance(connection, HTTPConnection)
    assert connection.sock is not None
    option = connection.sock.getsockopt
    assert option(socket.SOL_SOCKET, socket.SO_KEEPALIVE) == 1
    assert option(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE) == KEEPALIVE_IDLE_SECONDS
    # urllib3's own default is kept, not lost.
    assert option(socket.IPPROTO_TCP, socket.TCP_NODELAY) != 0
    assert KEEPALIVE_IDLE_SECONDS < NAT_IDLE_LIMIT_SECONDS
    connection.close()


def test_a_catalog_that_never_answers_is_given_up(server_url: str) -> None:
    with Session() as session:
        session.mount("http://", KeepAliveAdapter(read_timeout_seconds=0.2))

        with pytest.raises(ReadTimeout):
            session.get(f"{server_url}/silent")


def test_a_timeout_named_by_the_caller_wins(server_url: str) -> None:
    with Session() as session:
        session.mount("http://", KeepAliveAdapter())

        with pytest.raises(ReadTimeout):
            session.get(f"{server_url}/silent", timeout=0.2)


def test_a_request_is_never_sent_twice() -> None:
    """A commit that timed out may have landed: sending it again could write
    the same rows twice."""
    assert KeepAliveAdapter().max_retries.total == 0


def test_get_catalog_gives_a_rest_catalog_the_lasting_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rest_catalog = object.__new__(RestCatalog)
    rest_catalog._session = Session()
    monkeypatch.setattr(
        catalog_module, "load_catalog", lambda name, **properties: rest_catalog
    )
    monkeypatch.setenv("AWS_ENDPOINT_URL", "https://account.example.invalid")

    catalog = catalog_module.get_catalog("dlh_dev")

    assert catalog is rest_catalog
    adapter = rest_catalog._session.get_adapter("https://catalog.example.invalid/v1")
    assert isinstance(adapter, KeepAliveAdapter)
    assert adapter.read_timeout_seconds == READ_TIMEOUT_SECONDS
