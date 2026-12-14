"""``AlpacaExecutionClient.is_connected`` follows the health of the order stream."""
from __future__ import annotations

import asyncio

import pytest
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.model.identifiers import TraderId

from nautilus_alpaca.config import AlpacaExecClientConfig
from nautilus_alpaca.execution import AlpacaExecutionClient
from nautilus_alpaca.factories import AlpacaLiveExecClientFactory
from nautilus_alpaca.providers import AlpacaInstrumentProvider
from nautilus_alpaca.websocket.trading import AlpacaTradingWebSocket
from tests.stream_fakes import FakeSocket
from tests.stream_fakes import FakeStream
from tests.stream_fakes import wait_until


class StubHttpClient:
    """REST is irrelevant here: the account call fails and is logged."""

    async def get_account(self):
        raise ConnectionError("no venue in tests")


class RecordingClient(AlpacaExecutionClient):
    """Keeps the order-stream health lines the client logs."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.health_lines: list[tuple[str, str]] = []

    def _log_order_stream(self, message: str, error: bool = False) -> None:
        self.health_lines.append(("ERROR" if error else "INFO", message))
        super()._log_order_stream(message, error=error)


class StubProvider(AlpacaInstrumentProvider):
    async def initialize(self, reload: bool = False) -> None:
        return None


def make_client(
    stream: FakeStream,
    startup_grace_secs: float = 0.0,
    **ws_kwargs,
) -> RecordingClient:
    ws_kwargs.setdefault("reconnect_delay_initial_secs", 0.001)
    ws_kwargs.setdefault("reconnect_delay_max_secs", 0.004)
    ws_kwargs.setdefault("stable_after_secs", 0.0)
    ws = AlpacaTradingWebSocket("key", "secret", **ws_kwargs)
    ws._stream = stream
    clock = LiveClock()
    http = StubHttpClient()
    return RecordingClient(
        loop=asyncio.get_running_loop(),
        http_client=http,
        trading_ws=ws,
        msgbus=MessageBus(trader_id=TraderId("TESTER-001"), clock=clock),
        cache=Cache(),
        clock=clock,
        instrument_provider=StubProvider(client=http),
        config=AlpacaExecClientConfig(
            api_key="key",
            api_secret="secret",
            trading_ws_startup_grace_secs=startup_grace_secs,
        ),
    )


@pytest.fixture
def gate() -> asyncio.Event:
    return asyncio.Event()


class OutageStream(FakeStream):
    """Connects, then refuses every reconnect until ``gate`` is set."""

    def __init__(self, gate: asyncio.Event) -> None:
        super().__init__()
        self._gate = gate

    async def _start_ws(self) -> None:
        if self.connect_calls >= 1 and not self._gate.is_set():
            self.connect_calls += 1
            raise OSError("connection refused")
        await super()._start_ws()


async def test_client_reports_disconnected_while_order_stream_is_degraded(gate):
    stream = OutageStream(gate)
    client = make_client(stream, degraded_after_failures=3)

    client.connect()
    await wait_until(lambda: client.is_connected and client._ws.is_connected)

    # Venue outage: the open session drops and reconnects keep failing.
    stream.sockets[0].push(ConnectionResetError("connection reset by peer"))
    await wait_until(lambda: not client.is_connected)
    assert client._ws.is_degraded is True
    assert stream.connect_calls >= 3  # the drop itself counts as the first failure

    gate.set()  # venue is back
    await wait_until(lambda: client.is_connected)
    assert client._ws.is_connected is True
    assert client._ws.is_degraded is False

    client.disconnect()
    await wait_until(lambda: not client.is_connected and client._ws._task is None)


async def test_short_blip_does_not_flip_the_client(gate):
    stream = OutageStream(gate)
    client = make_client(stream, degraded_after_failures=50)
    flips: list[bool] = []
    original = client._set_connected

    client.connect()
    await wait_until(lambda: client.is_connected and client._ws.is_connected)
    client._set_connected = lambda value=True: (flips.append(value), original(value))

    stream.sockets[0].push(ConnectionResetError("connection reset by peer"))
    await wait_until(lambda: stream.connect_calls >= 4)
    gate.set()
    await wait_until(lambda: client._ws.is_connected)

    assert flips == []
    assert client.is_connected is True

    client.disconnect()
    await wait_until(lambda: client._ws._task is None)


async def test_disconnect_during_outage_stays_disconnected(gate):
    stream = OutageStream(gate)
    client = make_client(stream, degraded_after_failures=2)

    client.connect()
    await wait_until(lambda: client.is_connected and client._ws.is_connected)
    stream.sockets[0].push(ConnectionResetError("connection reset by peer"))
    await wait_until(lambda: not client.is_connected)

    client.disconnect()
    await wait_until(lambda: client._ws._task is None)
    calls = stream.connect_calls
    gate.set()  # the venue coming back must not resurrect a stopped client
    await asyncio.sleep(0.05)

    assert client.is_connected is False
    assert stream.connect_calls == calls


async def test_reconnect_after_disconnect_restores_stream(gate):
    gate.set()
    stream = OutageStream(gate)
    client = make_client(stream)

    client.connect()
    await wait_until(lambda: client.is_connected and client._ws.is_connected)
    client.disconnect()
    await wait_until(lambda: not client.is_connected and client._ws._task is None)

    client.connect()
    await wait_until(lambda: client.is_connected and client._ws.is_connected)
    assert isinstance(stream.sockets[-1], FakeSocket)
    assert len(stream.sockets) == 2

    client.disconnect()
    await wait_until(lambda: client._ws._task is None)


async def test_venue_which_accepts_and_drops_flips_the_client_once():
    def dropped_at_once() -> FakeSocket:
        socket = FakeSocket()
        socket.push(ConnectionResetError("connection reset by peer"))
        return socket

    held = FakeSocket()
    stream = FakeStream(outcomes=[FakeSocket()] + [dropped_at_once] * 8 + [held])
    client = make_client(stream, degraded_after_failures=3, stable_after_secs=30.0)
    flips: list[bool] = []
    original = client._set_connected

    client.connect()
    await wait_until(lambda: client.is_connected and client._ws.is_connected)
    client._set_connected = lambda value=True: (flips.append(value), original(value))

    # Outage: the session drops, then eight handshakes succeed and die at once.
    stream.sockets[0].push(ConnectionResetError("connection reset by peer"))
    await wait_until(lambda: stream.connect_calls == 10 and client._ws.is_connected)

    assert flips == [False]  # one transition, not one per attempt
    assert client.is_connected is False
    # ...and one line for the whole outage, the one alerting matches, sent
    # to the logger as an error (the recorder sees the request, not the sink).
    assert client.health_lines == [
        (
            "ERROR",
            "Order stream degraded: 3 consecutive connection failures; "
            "trade updates are not arriving",
        ),
    ]

    stream.sockets[-1].push(trade_update_message_for_client())
    await wait_until(lambda: client.is_connected)
    assert flips == [False, True]
    assert client.health_lines[1:] == [
        ("INFO", "Order stream restored after 9 failed attempt(s)"),
    ]

    client.disconnect()
    await wait_until(lambda: client._ws._task is None)


def trade_update_message_for_client() -> str:
    # Not a parseable order: the client only needs to see a trade_updates frame.
    return '{"stream": "trade_updates", "data": {}}'


def test_factory_passes_the_reconnect_settings():
    config = AlpacaExecClientConfig(
        api_key="key",
        api_secret="secret",
        trading_ws_reconnect_delay_initial_secs=0.5,
        trading_ws_reconnect_delay_max_secs=12.0,
        trading_ws_degraded_after_failures=9,
    )
    clock = LiveClock()
    loop = asyncio.new_event_loop()
    try:
        client = AlpacaLiveExecClientFactory.create(
            loop=loop,
            name="ALPACA",
            config=config,
            msgbus=MessageBus(trader_id=TraderId("TESTER-001"), clock=clock),
            cache=Cache(),
            clock=clock,
        )
    finally:
        loop.close()

    ws = client._ws
    assert ws._delay_initial == 0.5
    assert ws._delay_max == 12.0
    assert ws._degraded_after == 9


def test_default_reconnect_settings():
    config = AlpacaExecClientConfig()
    assert config.trading_ws_reconnect_delay_initial_secs == 1.0
    assert config.trading_ws_reconnect_delay_max_secs == 30.0
    assert config.trading_ws_degraded_after_failures == 5
    assert config.trading_ws_startup_grace_secs == 90.0


async def test_stream_down_at_startup_does_not_flag_the_client_during_grace():
    # A node only starts its trader once every client is connected at the
    # same moment; an order stream which is down at boot must not veto that.
    stream = FakeStream(default=OSError("connection refused"))
    client = make_client(stream, startup_grace_secs=0.3, degraded_after_failures=2)
    loop = asyncio.get_running_loop()

    client.connect()
    connected_at = loop.time()
    await wait_until(lambda: client._ws.is_degraded)
    assert loop.time() - connected_at < 0.2
    assert client.is_connected is True  # logged, not yet flagged

    await asyncio.sleep(connected_at + 0.2 - loop.time())
    assert client.is_connected is True

    await wait_until(lambda: not client.is_connected, timeout=2.0)
    assert loop.time() - connected_at >= 0.3 - 0.005

    client.disconnect()
    await wait_until(lambda: client._ws._task is None)


async def test_stream_which_recovers_during_grace_never_flags_the_client(gate):
    class DownAtBootStream(FakeStream):
        async def _start_ws(self) -> None:
            if not gate.is_set():
                self.connect_calls += 1
                raise OSError("connection refused")
            await super()._start_ws()

    stream = DownAtBootStream()
    client = make_client(stream, startup_grace_secs=0.2, degraded_after_failures=2)
    flips: list[bool] = []

    client.connect()
    await wait_until(lambda: client.is_connected)
    original = client._set_connected
    client._set_connected = lambda value=True: (flips.append(value), original(value))
    await wait_until(lambda: client._ws.is_degraded)

    gate.set()
    await wait_until(lambda: client._ws.is_connected and not client._ws.is_degraded)
    await asyncio.sleep(0.3)  # well past the end of the grace period

    assert flips == []
    assert client.is_connected is True

    client.disconnect()
    await wait_until(lambda: client._ws._task is None)


async def test_disconnect_during_grace_cancels_the_pending_flag():
    stream = FakeStream(default=OSError("connection refused"))
    client = make_client(stream, startup_grace_secs=0.3, degraded_after_failures=2)
    loop = asyncio.get_running_loop()

    client.connect()
    first_connect = loop.time()
    await wait_until(lambda: client.is_connected and client._ws.is_degraded)
    client.disconnect()
    await wait_until(lambda: not client.is_connected and client._ws._task is None)

    await asyncio.sleep(first_connect + 0.2 - loop.time())
    client.connect()  # a fresh connection gets a fresh grace period
    second_connect = loop.time()
    await wait_until(lambda: client.is_connected and client._ws.is_degraded)

    # The first period has ended, the second has not: nothing is flagged yet.
    await asyncio.sleep(first_connect + 0.4 - loop.time())
    assert client.is_connected is True

    await wait_until(lambda: not client.is_connected, timeout=2.0)
    assert loop.time() - second_connect >= 0.3 - 0.005

    client.disconnect()
    await wait_until(lambda: client._ws._task is None)


async def test_second_connect_does_not_lose_the_flag(gate):
    stream = OutageStream(gate)
    client = make_client(stream, degraded_after_failures=2)

    client.connect()
    await wait_until(lambda: client.is_connected and client._ws.is_connected)
    stream.sockets[0].push(ConnectionResetError("connection reset by peer"))
    await wait_until(lambda: not client.is_connected)

    # connect() on a client whose stream is already running fails inside
    # ws.start(); it must not forget that the False is ours to undo.
    with pytest.raises(RuntimeError, match="already started"):
        await client._connect()

    gate.set()
    await wait_until(lambda: client.is_connected)

    client.disconnect()
    await wait_until(lambda: client._ws._task is None)
