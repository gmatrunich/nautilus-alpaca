"""Test doubles for the Alpaca trading stream."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import http
import json
import re
from typing import Any

from websockets.asyncio.server import serve


def trade_update_message(client_order_id: str = "O-1", event: str = "new") -> str:
    """A wire-format ``trade_updates`` frame alpaca-py parses into a TradeUpdate."""
    order = {
        "id": "61e69015-8549-4bfd-b9c3-01e75843f47d",
        "client_order_id": client_order_id,
        "created_at": "2026-12-14T14:00:00Z",
        "updated_at": "2026-12-14T14:00:00Z",
        "submitted_at": "2026-12-14T14:00:00Z",
        "asset_id": "b0b6dd9d-8b9b-48a9-ba46-b9d54906e415",
        "symbol": "AAPL",
        "asset_class": "us_equity",
        "qty": "1",
        "filled_qty": "0",
        "order_type": "market",
        "type": "market",
        "side": "buy",
        "time_in_force": "day",
        "status": "new",
        "extended_hours": False,
    }
    data = {"event": event, "timestamp": "2026-12-14T14:00:00Z", "order": order}
    return json.dumps({"stream": "trade_updates", "data": data})


class FakeSocket:
    """A socket whose ``recv()`` yields queued frames or raises queued errors.

    ``answers_pings=False`` makes it a connection which is open but silent.
    """

    def __init__(self, answers_pings: bool = True) -> None:
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        self.answers_pings = answers_pings
        self.pings = 0
        self.closed = False

    async def ping(self) -> asyncio.Future[float]:
        """Like websockets: returns the future which completes on the pong."""
        self.pings += 1
        pong: asyncio.Future[float] = asyncio.get_running_loop().create_future()
        if self.answers_pings:
            pong.set_result(0.0)
        return pong

    def push(self, item: Any) -> None:
        self._queue.put_nowait(item)

    async def recv(self) -> Any:
        item = await self._queue.get()
        if isinstance(item, BaseException):
            raise item
        return item

    async def close(self) -> None:
        self.closed = True


class FakeStream:
    """Stands in for alpaca-py's ``TradingStream`` connection primitives.

    ``outcomes`` scripts successive ``_start_ws()`` calls: an exception is
    raised, a ``FakeSocket`` becomes the open connection, a callable is
    called to produce either. When the script runs out, ``default`` is used
    the same way (a fresh socket if ``None``).
    """

    def __init__(self, outcomes: list[Any] | None = None, default: Any = None) -> None:
        self._outcomes = list(outcomes or [])
        self._default = default
        self._ws: FakeSocket | None = None
        self.handler: Any = None
        self.connect_calls = 0
        self.sockets: list[FakeSocket] = []
        self.connected = asyncio.Event()

    def subscribe_trade_updates(self, handler: Any) -> None:
        self.handler = handler

    async def _start_ws(self) -> None:
        self.connect_calls += 1
        outcome = self._outcomes.pop(0) if self._outcomes else self._default
        if callable(outcome):
            outcome = outcome()  # a factory: a fresh outcome per attempt
        if isinstance(outcome, BaseException):
            raise outcome
        socket = outcome if outcome is not None else FakeSocket()
        self._ws = socket
        self.sockets.append(socket)
        self.connected.set()

    async def _dispatch(self, msg: dict) -> None:
        if msg.get("stream") == "trade_updates" and self.handler is not None:
            await self.handler(msg["data"])


class FakeVenue:
    """A local WebSocket server speaking Alpaca's trading-stream handshake."""

    def __init__(self) -> None:
        self.port: int | None = None
        self.connections: list[Any] = []
        self.accepted = 0
        # Set to an HTTP status (e.g. 429) to reject the opening handshake.
        self.reject_status: int | None = None
        self.rejected = 0
        self._server: Any = None

    @property
    def url(self) -> str:
        return f"ws://127.0.0.1:{self.port}"

    async def start(self) -> None:
        # Port 0 on the first start; the same port again after an "outage".
        self._server = await serve(
            self._serve,
            "127.0.0.1",
            self.port or 0,
            process_request=self._process_request,
        )
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        """Drop every connection and refuse new ones."""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        self.connections.clear()

    async def drop_connections(self) -> None:
        for connection in list(self.connections):
            await connection.close()

    async def send_trade_update(self, client_order_id: str) -> None:
        for connection in list(self.connections):
            await connection.send(trade_update_message(client_order_id))

    def _process_request(self, connection: Any, request: Any) -> Any:
        if self.reject_status is None:
            return None
        self.rejected += 1
        return connection.respond(http.HTTPStatus(self.reject_status), "rejected\n")

    async def _serve(self, connection: Any) -> None:
        auth = json.loads(await connection.recv())
        assert auth["action"] == "authenticate"
        await connection.send(
            json.dumps(
                {
                    "stream": "authorization",
                    "data": {"status": "authorized", "action": "authenticate"},
                },
            ),
        )
        listen = json.loads(await connection.recv())
        assert listen == {"action": "listen", "data": {"streams": ["trade_updates"]}}
        await connection.send(
            json.dumps({"stream": "listening", "data": {"streams": ["trade_updates"]}}),
        )
        self.accepted += 1
        self.connections.append(connection)
        try:
            await connection.wait_closed()
        finally:
            if connection in self.connections:
                self.connections.remove(connection)


class MuteVenue:
    """Completes the WebSocket upgrade and then never says another word.

    No authentication reply, no pongs, no answer to a close frame: what a
    venue looks like when its front end is up and everything behind it is
    not. Written on raw sockets because a websockets server cannot be made
    to ignore close frames.
    """

    _GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    def __init__(self) -> None:
        self.port: int | None = None
        self.upgrades = 0
        self.open_connections = 0
        self._server: asyncio.AbstractServer | None = None

    @property
    def url(self) -> str:
        return f"ws://127.0.0.1:{self.port}"

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            self._server = None

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request = await reader.readuntil(b"\r\n\r\n")
            match = re.search(rb"sec-websocket-key:\s*(\S+)", request, re.IGNORECASE)
            assert match is not None
            accept = base64.b64encode(hashlib.sha1(match.group(1) + self._GUID).digest())
            writer.write(
                b"HTTP/1.1 101 Switching Protocols\r\n"
                b"Upgrade: websocket\r\n"
                b"Connection: Upgrade\r\n"
                b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n",
            )
            await writer.drain()
            self.upgrades += 1
            self.open_connections += 1
            try:
                while await reader.read(65536):
                    pass  # swallow everything, answer nothing
            finally:
                self.open_connections -= 1
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()


async def wait_until(predicate: Any, timeout: float = 5.0, interval: float = 0.005) -> None:
    """Poll ``predicate`` until it is true; fail the test after ``timeout``."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        await asyncio.sleep(interval)
