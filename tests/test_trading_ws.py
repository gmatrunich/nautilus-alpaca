"""Reconnect behaviour of ``AlpacaTradingWebSocket`` (the order stream)."""
from __future__ import annotations

import asyncio
import logging
import random

import pytest
from alpaca.trading.models import TradeUpdate

from nautilus_alpaca.websocket import trading as trading_module
from nautilus_alpaca.websocket.trading import AlpacaTradingWebSocket
from tests.stream_fakes import FakeSocket
from tests.stream_fakes import FakeStream
from tests.stream_fakes import FakeVenue
from tests.stream_fakes import trade_update_message
from tests.stream_fakes import wait_until


LOGGER = "nautilus_alpaca.websocket.trading"


def make_ws(stream: FakeStream | None = None, **kwargs) -> AlpacaTradingWebSocket:
    """A wrapper with test-sized delays, optionally driven by a fake stream."""
    kwargs.setdefault("reconnect_delay_initial_secs", 0.001)
    kwargs.setdefault("reconnect_delay_max_secs", 0.004)
    ws = AlpacaTradingWebSocket("key", "secret", **kwargs)
    if stream is not None:
        ws._stream = stream
    return ws


def failing_socket(error: BaseException | None = None) -> FakeSocket:
    """A connection which is accepted and then drops at once."""
    socket = FakeSocket()
    socket.push(error or ConnectionResetError("connection reset by peer"))
    return socket


def reconnect_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r
        for r in caplog.records
        if r.name == LOGGER and "websocket error, restarting" in r.getMessage()
    ]


async def noop_handler(update) -> None:
    return None


# ── Backoff ────────────────────────────────────────────────────────────────


def test_backoff_grows_exponentially_and_is_capped(monkeypatch):
    ws = make_ws(reconnect_delay_initial_secs=1.0, reconnect_delay_max_secs=60.0)

    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    ceilings = [ws._backoff_delay(n) for n in range(1, 11)]
    assert ceilings == [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0, 60.0, 60.0]

    monkeypatch.setattr(random, "uniform", lambda low, high: low)
    floors = [ws._backoff_delay(n) for n in range(1, 11)]
    assert floors == [c / 2 for c in ceilings]


def test_backoff_is_capped_for_any_failure_count(monkeypatch):
    ws = make_ws(reconnect_delay_initial_secs=1.0, reconnect_delay_max_secs=60.0)
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    # A week-long outage: must neither exceed the cap nor overflow a float.
    for failures in (64, 1_100, 1_000_000):
        assert ws._backoff_delay(failures) == 60.0


def test_backoff_jitter_stays_between_half_and_full_ceiling():
    ws = make_ws(reconnect_delay_initial_secs=1.0, reconnect_delay_max_secs=60.0)
    random.seed(77)
    for failures in range(1, 12):
        ceiling = min(60.0, 2.0 ** (failures - 1))
        samples = [ws._backoff_delay(failures) for _ in range(200)]
        assert all(ceiling / 2 <= s <= ceiling for s in samples)
        assert len(set(samples)) > 1  # actually jittered


@pytest.mark.parametrize(
    "kwargs",
    [
        {"reconnect_delay_initial_secs": 0.0},
        {"reconnect_delay_initial_secs": 5.0, "reconnect_delay_max_secs": 1.0},
        {"degraded_after_failures": 0},
        {"stable_after_secs": -1.0},
    ],
)
def test_invalid_settings_are_rejected(kwargs):
    with pytest.raises(ValueError):
        AlpacaTradingWebSocket("key", "secret", **kwargs)


async def test_reconnect_loop_waits_out_the_growing_backoff(monkeypatch, caplog):
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    stream = FakeStream(default=OSError("connection refused"))
    ws = make_ws(
        stream,
        reconnect_delay_initial_secs=0.001,
        reconnect_delay_max_secs=0.008,
        degraded_after_failures=100,
    )
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(noop_handler)
        await wait_until(lambda: stream.connect_calls >= 7)
        await ws.stop()

    records = reconnect_records(caplog)
    delays = [r.args[0] for r in records[:6]]
    failures = [r.args[1] for r in records[:6]]
    assert failures == [1, 2, 3, 4, 5, 6]
    assert delays == [0.001, 0.002, 0.004, 0.008, 0.008, 0.008]


async def test_dead_venue_is_not_hammered():
    # The loop this replaces retried as fast as the event loop allowed.
    stream = FakeStream(default=OSError("connection refused"))
    ws = make_ws(
        stream,
        reconnect_delay_initial_secs=0.1,
        reconnect_delay_max_secs=0.1,
    )
    await ws.start(noop_handler)
    await asyncio.sleep(0.3)
    await ws.stop()
    # Every wait is at least 0.05s (half the ceiling): 7 attempts at the most.
    assert 1 <= stream.connect_calls <= 7


# ── Logging ────────────────────────────────────────────────────────────────


async def test_each_failure_logs_one_line_without_traceback(caplog):
    stream = FakeStream(
        outcomes=[
            OSError("connection refused"),
            TimeoutError("timed out\nduring opening handshake"),
            ValueError("failed to authenticate"),
        ],
    )
    ws = make_ws(stream)
    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        await ws.start(noop_handler)
        await wait_until(lambda: ws.is_connected)
        await ws.stop()

    warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno >= logging.WARNING]
    assert len(warnings) == 3  # one per failed attempt, nothing else
    for record in warnings:
        assert record.exc_info is None
        assert "\n" not in record.getMessage()
        # The wording operators' log probes (and alpaca-py) use for this event.
        assert "websocket error, restarting" in record.getMessage()
    assert "OSError: connection refused" in warnings[0].getMessage()
    assert "TimeoutError: timed out during opening handshake" in warnings[1].getMessage()
    assert "ValueError: failed to authenticate" in warnings[2].getMessage()


# ── Degradation ────────────────────────────────────────────────────────────


async def test_degraded_after_n_failures_and_cleared_on_connect():
    gate = asyncio.Event()
    socket = FakeSocket()

    class GatedStream(FakeStream):
        async def _start_ws(self) -> None:
            if self.connect_calls >= 3:
                await gate.wait()  # hold the 4th attempt until the test looks
            await super()._start_ws()

    stream = GatedStream(outcomes=[OSError("refused")] * 3 + [socket])
    ws = make_ws(stream, degraded_after_failures=3)
    events: list[tuple[str, int]] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda n: events.append(("degraded", n)),
        on_recovered=lambda n: events.append(("recovered", n)),
    )
    await wait_until(lambda: events)

    assert events == [("degraded", 3)]
    assert ws.is_degraded is True
    assert ws.is_connected is False

    gate.set()
    await wait_until(lambda: ws.is_connected)

    assert events == [("degraded", 3), ("recovered", 3)]
    assert ws.is_degraded is False
    await ws.stop()


async def test_degradation_is_reported_once_per_outage():
    stream = FakeStream(default=OSError("refused"))
    ws = make_ws(stream, degraded_after_failures=2)
    degraded: list[int] = []

    await ws.start(noop_handler, on_degraded=degraded.append)
    await wait_until(lambda: stream.connect_calls >= 8)
    await ws.stop()

    assert degraded == [2]


async def test_fewer_than_n_failures_do_not_degrade():
    stream = FakeStream(outcomes=[OSError("refused")] * 2)
    ws = make_ws(stream, degraded_after_failures=3)
    events: list[tuple[str, int]] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda n: events.append(("degraded", n)),
        on_recovered=lambda n: events.append(("recovered", n)),
    )
    await wait_until(lambda: ws.is_connected)

    assert events == [("recovered", 2)]
    assert ws.is_degraded is False
    await ws.stop()


async def test_clean_first_connection_reports_nothing():
    stream = FakeStream()
    ws = make_ws(stream)
    events: list[str] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda n: events.append("degraded"),
        on_recovered=lambda n: events.append("recovered"),
    )
    await wait_until(lambda: ws.is_connected)
    await ws.stop()

    assert events == []


async def test_is_connected_tracks_the_session_not_the_task():
    release = asyncio.Event()
    socket = FakeSocket()

    class SlowStream(FakeStream):
        async def _start_ws(self) -> None:
            await release.wait()
            await super()._start_ws()

    stream = SlowStream(outcomes=[socket])
    ws = make_ws(stream, reconnect_delay_initial_secs=30.0, reconnect_delay_max_secs=30.0)

    await ws.start(noop_handler)
    await asyncio.sleep(0.01)
    # The loop task is alive but nothing is connected yet: this used to read True.
    assert ws._task is not None and not ws._task.done()
    assert ws.is_connected is False

    release.set()
    await wait_until(lambda: ws.is_connected)

    socket.push(ConnectionResetError("reset"))
    await wait_until(lambda: not ws.is_connected)
    assert not ws._task.done()  # still alive, waiting to retry

    await ws.stop()
    assert ws.is_connected is False


async def test_callback_errors_do_not_kill_the_loop():
    stream = FakeStream(outcomes=[OSError("refused")])
    ws = make_ws(stream, degraded_after_failures=1)

    def boom(failures: int) -> None:
        raise RuntimeError("listener bug")

    await ws.start(noop_handler, on_degraded=boom, on_recovered=boom)
    await wait_until(lambda: ws.is_connected)
    await ws.stop()


# ── Short sessions ─────────────────────────────────────────────────────────


async def test_sessions_dropped_at_once_keep_backing_off(caplog):
    # The venue accepts the connection and drops it straight away, forever.
    stream = FakeStream(default=failing_socket)
    ws = make_ws(stream, degraded_after_failures=3, stable_after_secs=30.0)
    degraded: list[int] = []

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(noop_handler, on_degraded=degraded.append)
        await wait_until(lambda: len(reconnect_records(caplog)) >= 5)
        await ws.stop()

    failures = [r.args[1] for r in reconnect_records(caplog)[:5]]
    assert failures == [1, 2, 3, 4, 5]  # never reset by the empty sessions
    assert degraded[0] == 3


async def test_session_which_delivered_an_update_resets_the_backoff(caplog):
    def working_then_dropped() -> FakeSocket:
        socket = FakeSocket()
        socket.push(trade_update_message())
        socket.push(ConnectionResetError("reset"))
        return socket

    stream = FakeStream(default=working_then_dropped)
    ws = make_ws(stream, degraded_after_failures=2, stable_after_secs=30.0)
    degraded: list[int] = []

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(noop_handler, on_degraded=degraded.append)
        await wait_until(lambda: len(reconnect_records(caplog)) >= 4)
        await ws.stop()

    failures = [r.args[1] for r in reconnect_records(caplog)[:4]]
    assert failures == [1, 1, 1, 1]
    assert degraded == []


async def test_long_enough_session_resets_the_backoff(caplog):
    stream = FakeStream(default=failing_socket)
    ws = make_ws(stream, degraded_after_failures=2, stable_after_secs=0.0)

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(noop_handler)
        await wait_until(lambda: len(reconnect_records(caplog)) >= 3)
        await ws.stop()

    assert [r.args[1] for r in reconnect_records(caplog)[:3]] == [1, 1, 1]


# ── stop() ─────────────────────────────────────────────────────────────────


async def test_stop_interrupts_the_wait_between_attempts():
    stream = FakeStream(default=OSError("refused"))
    ws = make_ws(stream, reconnect_delay_initial_secs=30.0, reconnect_delay_max_secs=30.0)

    await ws.start(noop_handler)
    await wait_until(lambda: stream.connect_calls == 1)
    await asyncio.sleep(0.01)  # now inside a wait of at least 15s
    task = ws._task
    assert task is not None and not task.done()

    loop = asyncio.get_running_loop()
    started = loop.time()
    await ws.stop()
    elapsed = loop.time() - started

    assert elapsed < 1.0
    assert task.done() and not task.cancelled()  # woke up, was not killed
    assert stream.connect_calls == 1
    assert ws.is_connected is False


async def test_stop_interrupts_a_connection_attempt_in_progress():
    class HangingStream(FakeStream):
        async def _start_ws(self) -> None:
            self.connect_calls += 1
            await asyncio.Event().wait()  # the venue never answers

    stream = HangingStream()
    ws = make_ws(stream)
    await ws.start(noop_handler)
    await wait_until(lambda: stream.connect_calls == 1)
    task = ws._task

    loop = asyncio.get_running_loop()
    started = loop.time()
    await ws.stop()

    assert loop.time() - started < 1.0
    assert task is not None and task.done() and not task.cancelled()


async def test_stop_closes_the_open_session_and_reports_nothing():
    socket = FakeSocket()
    stream = FakeStream(outcomes=[socket])
    ws = make_ws(stream, degraded_after_failures=1)
    events: list[str] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda n: events.append("degraded"),
        on_recovered=lambda n: events.append("recovered"),
    )
    await wait_until(lambda: ws.is_connected)
    await ws.stop()

    assert socket.closed is True
    assert stream._ws is None
    assert ws.is_connected is False
    assert events == []
    assert stream.connect_calls == 1  # stopping is not a reason to reconnect


async def test_no_state_is_reported_once_stop_was_called():
    closing = asyncio.Event()
    release = asyncio.Event()

    class SlowCloseStream(FakeStream):
        async def close(self) -> None:
            closing.set()
            await release.wait()
            await super().close()

    stream = SlowCloseStream(default=OSError("refused"))
    ws = make_ws(stream, degraded_after_failures=1)
    events: list[str] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda n: events.append("degraded"),
        on_recovered=lambda n: events.append("recovered"),
    )
    # The first attempt has failed and the loop is closing the socket; the
    # failure which would report degradation is yet to be accounted for.
    await closing.wait()
    stopping = asyncio.create_task(ws.stop())
    await asyncio.sleep(0)  # stop() has been called and waits for the loop
    release.set()
    await stopping

    assert events == []
    assert stream.connect_calls == 1


async def test_connection_attempt_times_out(monkeypatch, caplog):
    monkeypatch.setattr(trading_module, "_CONNECT_TIMEOUT_SECS", 0.02)

    class HangingOnceStream(FakeStream):
        async def _start_ws(self) -> None:
            if self.connect_calls == 0:
                self.connect_calls += 1
                await asyncio.Event().wait()
            await super()._start_ws()

    stream = HangingOnceStream()
    ws = make_ws(stream)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(noop_handler)
        await wait_until(lambda: ws.is_connected)
        await ws.stop()

    records = reconnect_records(caplog)
    assert len(records) == 1
    assert "TimeoutError" in records[0].getMessage()
    assert stream.connect_calls == 2


async def test_can_be_started_again_after_stop():
    stream = FakeStream()
    ws = make_ws(stream)

    await ws.start(noop_handler)
    await wait_until(lambda: ws.is_connected)
    with pytest.raises(RuntimeError):
        await ws.start(noop_handler)
    await ws.stop()
    await ws.stop()  # idempotent

    await ws.start(noop_handler)
    await wait_until(lambda: ws.is_connected)
    assert stream.connect_calls == 2
    await ws.stop()


# ── Message delivery ───────────────────────────────────────────────────────


async def test_handler_receives_updates_again_after_reconnect():
    first, second = FakeSocket(), FakeSocket()
    stream = FakeStream(outcomes=[first, second])
    ws = make_ws(stream)
    received: list[str] = []

    async def handler(update) -> None:
        received.append(update["order"]["client_order_id"])

    await ws.start(handler)
    first.push(trade_update_message("O-1"))
    await wait_until(lambda: received == ["O-1"])

    first.push(ConnectionResetError("connection reset by peer"))
    await wait_until(lambda: stream.connect_calls == 2 and ws.is_connected)
    assert first.closed is True

    second.push(trade_update_message("O-2"))
    await wait_until(lambda: received == ["O-1", "O-2"])
    await ws.stop()


async def test_bad_message_or_handler_error_keeps_the_connection(caplog):
    socket = FakeSocket()
    stream = FakeStream(outcomes=[socket])
    ws = make_ws(stream)
    received: list[str] = []

    async def handler(update) -> None:
        client_order_id = update["order"]["client_order_id"]
        if client_order_id == "O-BAD":
            raise RuntimeError("handler bug")
        received.append(client_order_id)

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(handler)
        socket.push("this is not json")
        socket.push(trade_update_message("O-BAD"))
        socket.push(trade_update_message("O-1"))
        await wait_until(lambda: received == ["O-1"])

    assert ws.is_connected is True
    assert stream.connect_calls == 1
    assert reconnect_records(caplog) == []
    await ws.stop()


# ── Against alpaca-py's real TradingStream and a local venue ───────────────


@pytest.fixture
async def venue():
    fake = FakeVenue()
    await fake.start()
    yield fake
    await fake.stop()


async def test_real_stream_resumes_updates_after_venue_outage(venue):
    ws = AlpacaTradingWebSocket(
        "key",
        "secret",
        url_override=venue.url,
        reconnect_delay_initial_secs=0.01,
        reconnect_delay_max_secs=0.05,
        degraded_after_failures=3,
    )
    received: list[TradeUpdate] = []
    events: list[str] = []

    async def handler(update: TradeUpdate) -> None:
        received.append(update)

    await ws.start(
        handler,
        on_degraded=lambda n: events.append("degraded"),
        on_recovered=lambda n: events.append("recovered"),
    )
    try:
        await wait_until(lambda: ws.is_connected and venue.connections)
        await venue.send_trade_update("O-1")
        await wait_until(lambda: len(received) == 1)

        await venue.stop()  # outage: connection dropped, new ones refused
        await wait_until(lambda: ws.is_degraded)
        assert ws.is_connected is False
        assert events == ["degraded"]

        await venue.start()  # venue is back on the same port
        await wait_until(lambda: ws.is_connected and venue.connections)
        assert ws.is_degraded is False
        assert events == ["degraded", "recovered"]

        await venue.send_trade_update("O-2")
        await wait_until(lambda: len(received) == 2)
    finally:
        await ws.stop()

    assert all(isinstance(update, TradeUpdate) for update in received)
    assert [update.order.client_order_id for update in received] == ["O-1", "O-2"]
    assert ws.is_connected is False


async def test_real_stream_backs_off_from_rate_limited_handshakes(venue, caplog):
    venue.reject_status = 429
    ws = AlpacaTradingWebSocket(
        "key",
        "secret",
        url_override=venue.url,
        reconnect_delay_initial_secs=0.01,
        reconnect_delay_max_secs=0.05,
        degraded_after_failures=3,
    )
    received: list[str] = []

    async def handler(update: TradeUpdate) -> None:
        received.append(update.order.client_order_id)

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(handler)
        try:
            await wait_until(lambda: ws.is_degraded)
            assert ws.is_connected is False
            records = reconnect_records(caplog)
            assert len(records) == venue.rejected >= 3  # one line per rejection
            assert all("429" in r.getMessage() and r.exc_info is None for r in records)

            venue.reject_status = None
            await wait_until(lambda: ws.is_connected and venue.connections)
            await venue.send_trade_update("O-1")
            await wait_until(lambda: received == ["O-1"])
        finally:
            await ws.stop()


async def test_real_stream_reconnects_after_a_dropped_connection(venue):
    ws = AlpacaTradingWebSocket(
        "key",
        "secret",
        url_override=venue.url,
        reconnect_delay_initial_secs=0.01,
        reconnect_delay_max_secs=0.05,
    )
    received: list[str] = []

    async def handler(update: TradeUpdate) -> None:
        received.append(update.order.client_order_id)

    await ws.start(handler)
    try:
        await wait_until(lambda: venue.accepted == 1 and ws.is_connected)
        await venue.drop_connections()
        await wait_until(lambda: venue.accepted == 2 and ws.is_connected)

        await venue.send_trade_update("O-AFTER")
        await wait_until(lambda: received == ["O-AFTER"])
    finally:
        await ws.stop()
    await wait_until(lambda: not venue.connections)  # the client closed its socket
