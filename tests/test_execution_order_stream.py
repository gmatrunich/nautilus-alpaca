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
from nautilus_alpaca.providers import AlpacaInstrumentProvider
from nautilus_alpaca.websocket.trading import AlpacaTradingWebSocket
from tests.stream_fakes import FakeSocket
from tests.stream_fakes import FakeStream
from tests.stream_fakes import wait_until


class StubHttpClient:
    """REST is irrelevant here: the account call fails and is logged."""

    async def get_account(self):
        raise ConnectionError("no venue in tests")


class StubProvider(AlpacaInstrumentProvider):
    async def initialize(self, reload: bool = False) -> None:
        return None


def make_client(stream: FakeStream, **ws_kwargs) -> AlpacaExecutionClient:
    ws_kwargs.setdefault("reconnect_delay_initial_secs", 0.001)
    ws_kwargs.setdefault("reconnect_delay_max_secs", 0.004)
    ws = AlpacaTradingWebSocket("key", "secret", **ws_kwargs)
    ws._stream = stream
    clock = LiveClock()
    http = StubHttpClient()
    return AlpacaExecutionClient(
        loop=asyncio.get_running_loop(),
        http_client=http,
        trading_ws=ws,
        msgbus=MessageBus(trader_id=TraderId("TESTER-001"), clock=clock),
        cache=Cache(),
        clock=clock,
        instrument_provider=StubProvider(client=http),
        config=AlpacaExecClientConfig(api_key="key", api_secret="secret"),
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
