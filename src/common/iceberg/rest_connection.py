"""An HTTPS connection to a REST catalog that survives long gaps between calls.

A pipeline asks the catalog for a table, works for minutes, and commits on the
same connection. Nothing crosses it meanwhile, so a NAT on the way may forget it
without telling either end (GitHub's runners: after about 4 minutes). The commit
then goes nowhere, and PyIceberg, which sets no timeout, waits until the kernel
gives up, about 16 minutes later. That happened to the first copy to Basin
(2027-01-01, docs/design/basin-catalog-migration.md).
"""

from __future__ import annotations

import socket
from typing import Any

from requests import PreparedRequest, Response
from requests.adapters import HTTPAdapter

# Probe an idle connection well inside the 4 minutes, so it is never forgotten.
KEEPALIVE_IDLE_SECONDS = 60
KEEPALIVE_INTERVAL_SECONDS = 30
KEEPALIVE_PROBES = 4
CONNECT_TIMEOUT_SECONDS = 30.0
# A commit took seconds in the PoC; minutes of silence mean no answer is coming.
READ_TIMEOUT_SECONDS = 300.0

_SOCKET_OPTIONS = [
    # urllib3's own default, which this list replaces.
    (socket.IPPROTO_TCP, socket.TCP_NODELAY, 1),
    (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
    (socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, KEEPALIVE_IDLE_SECONDS),
    (socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, KEEPALIVE_INTERVAL_SECONDS),
    (socket.IPPROTO_TCP, socket.TCP_KEEPCNT, KEEPALIVE_PROBES),
]


class KeepAliveAdapter(HTTPAdapter):
    """Keeps idle connections open and gives up on an answer that never comes.

    It never sends a request again (requests' default): a commit that timed out
    may have landed, and a second one could write the same rows twice.
    """

    def __init__(self, *, read_timeout_seconds: float = READ_TIMEOUT_SECONDS) -> None:
        self.read_timeout_seconds = read_timeout_seconds
        super().__init__()

    def init_poolmanager(
        self, connections: int, maxsize: int, block: bool = False, **pool_kwargs: Any
    ) -> None:
        super().init_poolmanager(
            connections,
            maxsize,
            block,
            **{**pool_kwargs, "socket_options": _SOCKET_OPTIONS},
        )

    def send(
        self,
        request: PreparedRequest,
        stream: bool = False,
        timeout: Any = None,
        verify: Any = True,
        cert: Any = None,
        proxies: Any = None,
    ) -> Response:
        if timeout is None:
            timeout = (CONNECT_TIMEOUT_SECONDS, self.read_timeout_seconds)
        return super().send(request, stream, timeout, verify, cert, proxies)
