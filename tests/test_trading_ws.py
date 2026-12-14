"""Reconnect behaviour of ``AlpacaTradingWebSocket`` (the order stream)."""
from __future__ import annotations

import asyncio
import itertools
import logging
import random

import pytest
from alpaca.trading.models import TradeUpdate

from nautilus_alpaca.websocket import trading as trading_module
from nautilus_alpaca.websocket.trading import AlpacaTradingWebSocket
from tests.stream_fakes import (
    FakeSocket,
    FakeStream,
    FakeVenue,
    MuteVenue,
    trade_update_message,
    wait_until,
)

LOGGER = "nautilus_alpaca.websocket.trading"


def make_ws(stream: FakeStream | None = None, **kwargs) -> AlpacaTradingWebSocket:
    """A wrapper with test-sized delays, optionally driven by a fake stream."""
    kwargs.setdefault("reconnect_delay_initial_secs", 0.001)
    kwargs.setdefault("reconnect_delay_max_secs", 0.004)
    # Unless a test is about it, an open session counts as proven at once.
    kwargs.setdefault("stable_after_secs", 0.0)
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


def failures_reason(failures: int) -> str:
    """What ``on_degraded`` is told after ``failures`` failures in a row."""
    return f"{failures} consecutive connection failures"


async def test_suite_runs_on_the_loop_it_claims(request, event_loop_policy):
    # tests/conftest.py parametrises the loop; make sure that still takes.
    # Asking for the fixture keeps this test parametrised even if
    # pytest-asyncio stops consuming it, which is when it has to fail.
    assert request.node.name.endswith(("[asyncio]", "[uvloop]")), request.node.name
    loop_type = type(asyncio.get_running_loop())
    uses_uvloop = loop_type.__module__.startswith("uvloop")
    assert uses_uvloop == ("uvloop" in request.node.name), loop_type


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


async def test_reconnect_loop_logs_the_delay_it_is_about_to_wait(monkeypatch, caplog):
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


async def test_reconnect_loop_really_waits_between_attempts(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    loop = asyncio.get_running_loop()
    expected = [0.05, 0.1, 0.2, 0.2]  # doubling, then held at the cap
    slack = 0.005  # timer granularity

    async def measure() -> list[float]:
        attempts: list[float] = []

        class TimedStream(FakeStream):
            async def _start_ws(self) -> None:
                attempts.append(loop.time())
                await super()._start_ws()

        ws = make_ws(
            TimedStream(default=OSError("connection refused")),
            reconnect_delay_initial_secs=0.05,
            reconnect_delay_max_secs=0.2,
            degraded_after_failures=100,
        )
        await ws.start(noop_handler)
        await wait_until(lambda: len(attempts) >= 5)
        await ws.stop()
        return [later - earlier for earlier, later in itertools.pairwise(attempts[:5])]

    # Never shorter than the backoff. This holds on any machine.
    runs = [await measure()]
    assert all(g >= d - slack for g, d in zip(runs[0], expected, strict=True)), runs
    # ...and not much longer either (waiting twice the delays would take
    # 1.1s). A stalled machine can stretch a run, so one clean run in three
    # is enough for the upper bound.
    while sum(runs[-1]) >= 0.9 and len(runs) < 3:
        runs.append(await measure())
        assert all(g >= d - slack for g, d in zip(runs[-1], expected, strict=True)), runs
    assert sum(runs[-1]) < 0.9, runs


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


async def test_degraded_after_n_failures_and_cleared_by_the_next_session():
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

    assert events == [("degraded", failures_reason(3))]
    assert ws.is_degraded is True
    assert ws.is_connected is False

    gate.set()
    await wait_until(lambda: len(events) == 2)

    assert events == [("degraded", failures_reason(3)), ("recovered", 3)]
    assert ws.is_connected is True
    assert ws.is_degraded is False
    await ws.stop()


async def test_degradation_is_reported_once_per_outage():
    stream = FakeStream(default=OSError("refused"))
    ws = make_ws(stream, degraded_after_failures=2)
    degraded: list[str] = []

    await ws.start(noop_handler, on_degraded=degraded.append)
    await wait_until(lambda: stream.connect_calls >= 8)
    await ws.stop()

    assert degraded == [failures_reason(2)]


async def test_fewer_than_n_failures_do_not_degrade():
    stream = FakeStream(outcomes=[OSError("refused")] * 2)
    ws = make_ws(stream, degraded_after_failures=3)
    events: list[tuple[str, int]] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda n: events.append(("degraded", n)),
        on_recovered=lambda n: events.append(("recovered", n)),
    )
    await wait_until(lambda: events)

    assert events == [("recovered", 2)]
    assert ws.is_connected is True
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

    def boom(arg) -> None:
        raise RuntimeError("listener bug")

    await ws.start(noop_handler, on_degraded=boom, on_recovered=boom)
    await wait_until(lambda: ws.is_connected)
    await ws.stop()


# ── Short sessions ─────────────────────────────────────────────────────────


async def test_sessions_dropped_at_once_are_one_outage(caplog):
    # The venue accepts the connection and drops it straight away, forever.
    stream = FakeStream(default=failing_socket)
    ws = make_ws(stream, degraded_after_failures=3, stable_after_secs=30.0)
    events: list[tuple[str, int]] = []

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(
            noop_handler,
            on_degraded=lambda n: events.append(("degraded", n)),
            on_recovered=lambda n: events.append(("recovered", n)),
        )
        await wait_until(lambda: len(reconnect_records(caplog)) >= 8)
        assert ws.is_degraded is True
        await ws.stop()

    failures = [r.args[1] for r in reconnect_records(caplog)[:8]]
    assert failures == [1, 2, 3, 4, 5, 6, 7, 8]  # never reset by the empty sessions
    # Reported once: the handshakes which succeeded in between recover nothing.
    assert events == [("degraded", failures_reason(3))]
    warnings = [r for r in caplog.records if r.name == LOGGER and r.levelno >= logging.WARNING]
    assert len(warnings) == len(reconnect_records(caplog))  # still one line per attempt


async def test_trade_update_ends_the_outage_before_the_session_is_old():
    held = FakeSocket()
    stream = FakeStream(outcomes=[failing_socket, failing_socket, held])
    ws = make_ws(stream, degraded_after_failures=2, stable_after_secs=30.0)
    events: list[tuple[str, int]] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda n: events.append(("degraded", n)),
        on_recovered=lambda n: events.append(("recovered", n)),
    )
    await wait_until(lambda: stream.connect_calls == 3 and ws.is_connected)
    await asyncio.sleep(0.02)
    # Connected, but nothing has shown yet that this session is any better.
    assert events == [("degraded", failures_reason(2))]
    assert ws.is_degraded is True

    held.push(trade_update_message())
    await wait_until(lambda: len(events) == 2)

    assert events == [("degraded", failures_reason(2)), ("recovered", 2)]
    assert ws.is_degraded is False
    await ws.stop()


async def test_session_which_delivered_an_update_resets_the_backoff(caplog):
    def working_then_dropped() -> FakeSocket:
        socket = FakeSocket()
        socket.push(trade_update_message())
        socket.push(ConnectionResetError("reset"))
        return socket

    stream = FakeStream(default=working_then_dropped)
    ws = make_ws(stream, degraded_after_failures=2, stable_after_secs=30.0)
    degraded: list[str] = []

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(noop_handler, on_degraded=degraded.append)
        await wait_until(lambda: len(reconnect_records(caplog)) >= 4)
        await ws.stop()

    failures = [r.args[1] for r in reconnect_records(caplog)[:4]]
    assert failures == [1, 1, 1, 1]
    assert degraded == []


async def test_session_which_stayed_open_resets_the_backoff(caplog):
    stream = FakeStream()
    ws = make_ws(stream, degraded_after_failures=2, stable_after_secs=0.01)
    events: list[tuple[str, int]] = []

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(
            noop_handler,
            on_degraded=lambda n: events.append(("degraded", n)),
            on_recovered=lambda n: events.append(("recovered", n)),
        )
        for round_number in range(1, 4):
            await wait_until(lambda n=round_number: len(stream.sockets) == n and ws.is_connected)
            await asyncio.sleep(0.03)  # no update, but open longer than stable_after_secs
            stream.sockets[-1].push(ConnectionResetError("reset"))
            await wait_until(lambda n=round_number: len(reconnect_records(caplog)) == n)
        await ws.stop()

    assert [r.args[1] for r in reconnect_records(caplog)] == [1, 1, 1]
    assert [name for name, _ in events] == ["recovered", "recovered"]  # never degraded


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
    release = asyncio.Event()

    class FailsLateStream(FakeStream):
        async def _start_ws(self) -> None:
            self.connect_calls += 1
            await release.wait()
            raise OSError("refused")

    stream = FailsLateStream()
    ws = make_ws(stream, degraded_after_failures=1)
    events: list[str] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda n: events.append("degraded"),
        on_recovered=lambda n: events.append("recovered"),
    )
    await wait_until(lambda: stream.connect_calls == 1)
    # The attempt fails and stop() is called in the same breath: the loop
    # gets to account for the failure only after stop() has begun.
    release.set()
    await ws.stop()

    assert events == []
    assert stream.connect_calls == 1


async def test_stop_does_not_drain_buffered_updates():
    socket = FakeSocket()
    stream = FakeStream(outcomes=[socket])
    ws = make_ws(stream)
    received: list[str] = []
    stops: list[asyncio.Task] = []

    async def handler(update) -> None:
        received.append(update["order"]["client_order_id"])
        if not stops:
            stops.append(asyncio.create_task(ws.stop()))
            await asyncio.sleep(0.01)  # stop() is now waiting for this handler

    for client_order_id in ("O-1", "O-2", "O-3"):
        socket.push(trade_update_message(client_order_id))
    await ws.start(handler)
    await wait_until(lambda: stops and stops[0].done())

    assert received == ["O-1"]  # the update in hand was finished, no more read


async def test_stuck_handler_is_cancelled_and_cancelled_stop_propagates(monkeypatch):
    monkeypatch.setattr(trading_module, "_STOP_TIMEOUT_SECS", 0.05)
    socket = FakeSocket()
    stream = FakeStream(outcomes=[socket])
    ws = make_ws(stream)
    entered = asyncio.Event()

    async def handler(update) -> None:
        entered.set()
        await asyncio.Event().wait()  # never returns

    await ws.start(handler)
    socket.push(trade_update_message())
    await asyncio.wait_for(entered.wait(), timeout=5.0)
    task = ws._task

    # A stop() which is itself cancelled says so instead of returning normally.
    first = asyncio.create_task(ws.stop())
    await asyncio.sleep(0.01)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first

    # The next one finishes the job: the loop is cancelled after the timeout.
    await asyncio.wait_for(ws.stop(), timeout=5.0)
    assert task is not None and task.cancelled()
    assert socket.closed is True
    assert ws.is_connected is False


async def test_socket_which_will_not_close_is_aborted(monkeypatch):
    monkeypatch.setattr(trading_module, "_CLOSE_TIMEOUT_SECS", 0.02)
    aborted: list[bool] = []

    class Transport:
        def abort(self) -> None:
            aborted.append(True)

    class HangingCloseSocket(FakeSocket):
        transport = Transport()

        async def close(self) -> None:
            await asyncio.Event().wait()  # the closing handshake never completes

    first, second = HangingCloseSocket(), FakeSocket()
    stream = FakeStream(outcomes=[first, second])
    ws = make_ws(stream)

    await ws.start(noop_handler)
    await wait_until(lambda: ws.is_connected)
    first.push(ConnectionResetError("reset"))
    # The reconnect is not held up by the socket which refuses to close.
    await wait_until(lambda: stream.connect_calls == 2 and ws.is_connected, timeout=2.0)

    assert aborted == [True]
    assert stream._ws is second
    await ws.stop()


async def test_loop_which_dies_is_reported_as_degraded(caplog):
    socket = FakeSocket()
    stream = FakeStream(outcomes=[socket])
    ws = make_ws(stream)
    degraded: list[str] = []

    await ws.start(noop_handler, on_degraded=degraded.append)
    await wait_until(lambda: ws.is_connected)
    with caplog.at_level(logging.ERROR, logger=LOGGER):
        ws._task.cancel()  # anything but stop() ending the loop
        await wait_until(lambda: degraded)

    assert degraded == ["connection loop ended unexpectedly (cancelled)"]
    assert ws.is_connected is False
    assert ws.is_degraded is True
    assert socket.closed is True
    errors = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.ERROR]
    assert len(errors) == 1 and "ended unexpectedly" in errors[0].getMessage()
    await ws.stop()  # still stops cleanly, and silently
    assert len(degraded) == 1


@pytest.mark.parametrize("missing", ["_start_ws", "_dispatch", "_ws"])
def test_incompatible_alpaca_py_fails_at_construction(monkeypatch, missing):
    members = {
        "__init__": lambda self, **kwargs: None,
        "subscribe_trade_updates": lambda self, handler: None,
        "_start_ws": lambda self: None,
        "_dispatch": lambda self, msg: None,
        "_ws": None,
    }
    del members[missing]
    monkeypatch.setattr(trading_module, "TradingStream", type("Stream", (), members))

    with pytest.raises(RuntimeError, match=f"TradingStream lacks {missing}"):
        AlpacaTradingWebSocket("key", "secret")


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


# ── Sessions which prove nothing, cancellation from inside ─────────────────


async def test_silent_session_is_not_a_recovery():
    silent = FakeSocket(answers_pings=False)
    stream = FakeStream(outcomes=[OSError("refused"), OSError("refused"), silent])
    ws = make_ws(stream, degraded_after_failures=2, stable_after_secs=0.01)
    events: list[tuple[str, object]] = []

    await ws.start(
        noop_handler,
        on_degraded=lambda reason: events.append(("degraded", reason)),
        on_recovered=lambda n: events.append(("recovered", n)),
    )
    await wait_until(lambda: silent.pings == 1)  # old enough: asked for a sign of life
    await asyncio.sleep(0.05)

    # Connected, authenticated, and it answers nothing: still an outage.
    assert ws.is_connected is True
    assert ws.is_degraded is True
    assert events == [("degraded", failures_reason(2))]
    await ws.stop()


async def test_ended_session_cannot_prove_a_later_one(monkeypatch):
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    held = FakeSocket()
    stream = FakeStream(outcomes=[OSError("refused"), failing_socket, held])
    ws = make_ws(
        stream,
        reconnect_delay_initial_secs=0.2,
        reconnect_delay_max_secs=0.2,
        degraded_after_failures=1,
        stable_after_secs=0.3,
    )
    recovered: list[int] = []
    loop = asyncio.get_running_loop()

    await ws.start(noop_handler, on_recovered=recovered.append)
    await wait_until(lambda: stream.connect_calls == 2)
    second_session_opened = loop.time()  # and dropped at once
    await wait_until(lambda: stream.connect_calls == 3 and ws.is_connected)
    third_session_opened = loop.time()

    # 0.3s after the second session opened, the third is only 0.1s old.
    await asyncio.sleep(second_session_opened + 0.4 - loop.time())
    assert recovered == []
    assert ws.is_degraded is True

    await asyncio.sleep(max(0.0, third_session_opened + 0.4 - loop.time()))
    assert recovered == [2]
    await ws.stop()


async def test_cancellation_from_inside_a_handler_keeps_the_stream():
    socket = FakeSocket()
    stream = FakeStream(outcomes=[socket])
    ws = make_ws(stream)
    received: list[str] = []

    async def handler(update) -> None:
        client_order_id = update["order"]["client_order_id"]
        if client_order_id == "O-CANCELLED":
            raise asyncio.CancelledError  # e.g. an awaited future someone cancelled
        received.append(client_order_id)

    await ws.start(handler)
    socket.push(trade_update_message("O-CANCELLED"))
    socket.push(trade_update_message("O-1"))
    await wait_until(lambda: received == ["O-1"])

    assert ws.is_connected is True
    assert stream.connect_calls == 1
    await ws.stop()


async def test_attempt_cancelled_from_inside_is_one_more_failure(caplog):
    class CancelledOnceStream(FakeStream):
        async def _start_ws(self) -> None:
            if self.connect_calls == 0:
                self.connect_calls += 1
                raise asyncio.CancelledError
            await super()._start_ws()

    stream = CancelledOnceStream()
    ws = make_ws(stream)
    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(noop_handler)
        await wait_until(lambda: ws.is_connected)
        await ws.stop()

    assert stream.connect_calls == 2
    assert len(reconnect_records(caplog)) == 1


async def test_cancelling_the_loop_cancels_the_attempt_in_progress():
    seen: list[str] = []

    class SlowUnwindStream(FakeStream):
        async def _start_ws(self) -> None:
            self.connect_calls += 1
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                seen.append("cancelled")
                raise

    stream = SlowUnwindStream()
    ws = make_ws(stream)
    await ws.start(noop_handler)
    await wait_until(lambda: stream.connect_calls == 1)
    task = ws._task

    task.cancel()
    await wait_until(lambda: task.done())

    assert task.cancelled()
    assert seen == ["cancelled"]  # the attempt was not left running
    await ws.stop()


async def test_cancelling_the_loop_while_a_timed_out_attempt_unwinds(monkeypatch):
    monkeypatch.setattr(trading_module, "_CONNECT_TIMEOUT_SECS", 0.02)
    unwinding = asyncio.Event()

    class SlowUnwindStream(FakeStream):
        async def _start_ws(self) -> None:
            self.connect_calls += 1
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                unwinding.set()
                await asyncio.sleep(0.2)  # cleanup which takes a while
                raise

    stream = SlowUnwindStream()
    ws = make_ws(stream)
    await ws.start(noop_handler)
    await asyncio.wait_for(unwinding.wait(), timeout=5.0)  # the attempt timed out
    task = ws._task

    task.cancel()
    await wait_until(lambda: task.done())

    assert task.cancelled()  # not swallowed by the wait for the unwinding attempt
    assert stream.connect_calls == 1
    await ws.stop()


async def test_close_which_swallows_cancellation_is_still_bounded(monkeypatch):
    # What the legacy websockets client (alpaca-py 0.43.x) does: close()
    # swallows the CancelledError and keeps waiting for the peer, so a
    # wait_for() around it never times out.
    monkeypatch.setattr(trading_module, "_CLOSE_TIMEOUT_SECS", 0.05)
    aborted = asyncio.Event()

    class Transport:
        def abort(self) -> None:
            aborted.set()

    class LegacyLikeSocket(FakeSocket):
        transport = Transport()

        async def close(self) -> None:
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                pass
            await aborted.wait()  # only the abort ends it, as connection_lost does

    first, second = LegacyLikeSocket(), FakeSocket()
    stream = FakeStream(outcomes=[first, second])
    ws = make_ws(stream)

    await ws.start(noop_handler)
    await wait_until(lambda: ws.is_connected)
    first.push(ConnectionResetError("reset"))
    await wait_until(lambda: stream.connect_calls == 2 and ws.is_connected, timeout=2.0)

    assert aborted.is_set()
    assert stream._ws is second
    await ws.stop()


async def test_socket_whose_close_raises_is_dropped_and_aborted():
    aborted: list[bool] = []

    class Transport:
        def abort(self) -> None:
            aborted.append(True)

    class BrokenCloseSocket(FakeSocket):
        transport = Transport()

        async def close(self) -> None:
            raise OSError("broken pipe")

    first, second = BrokenCloseSocket(), FakeSocket()
    stream = FakeStream(outcomes=[first, second])
    ws = make_ws(stream)

    await ws.start(noop_handler)
    await wait_until(lambda: ws.is_connected)
    first.push(ConnectionResetError("reset"))
    await wait_until(lambda: stream.connect_calls == 2 and ws.is_connected)

    assert aborted == [True]
    assert stream._ws is second
    await ws.stop()
    assert stream._ws is None


# ── Against alpaca-py's real TradingStream and a local venue ───────────────


@pytest.fixture
async def venue():
    fake = FakeVenue()
    await fake.start()
    yield fake
    await fake.stop()


async def test_real_stream_resumes_updates_after_venue_outage(venue, caplog):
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
        assert events == ["degraded"]  # a handshake alone proves nothing yet

        # A trade_updates envelope that alpaca-py cannot parse must not
        # clear the outage or reset the retry count.
        failures = ws._failures
        await venue.connections[0].send('{"stream": "trade_updates", "data": {}}')
        await wait_until(lambda: "error handling trading stream message" in caplog.text)
        assert ws.is_degraded and ws._failures == failures
        assert events == ["degraded"]
        assert len(received) == 1

        await venue.send_trade_update("O-2")
        await wait_until(lambda: len(received) == 2)
        assert ws.is_degraded is False
        assert events == ["degraded", "recovered"]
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
        stable_after_secs=0.05,
    )
    received: list[str] = []

    async def handler(update: TradeUpdate) -> None:
        received.append(update.order.client_order_id)

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        await ws.start(handler)
        try:
            await wait_until(lambda: ws.is_degraded)
            assert ws.is_connected is False
            await asyncio.sleep(0.1)  # longer than stable_after_secs: nothing to prove
            assert ws.is_degraded is True
            # One line per rejection. The venue counts a rejection a moment
            # before the client logs it, so let the line for the latest one
            # arrive, then compare against a count taken afterwards.
            rejected = venue.rejected
            await wait_until(lambda: len(reconnect_records(caplog)) >= rejected)
            records = reconnect_records(caplog)
            assert 3 <= rejected <= len(records) <= venue.rejected
            assert all("429" in r.getMessage() and r.exc_info is None for r in records)

            venue.reject_status = None
            await wait_until(lambda: ws.is_connected and venue.connections)
            # No trade update yet: the session proves itself by staying open
            # and answering a real ping.
            await wait_until(lambda: not ws.is_degraded)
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


async def test_real_stream_is_not_held_up_by_a_venue_which_went_mute(monkeypatch, caplog):
    # The live incident shape: the front end accepts, nothing behind it
    # answers. Not the handshake, not the close frame.
    monkeypatch.setattr(trading_module, "_CONNECT_TIMEOUT_SECS", 0.2)
    monkeypatch.setattr(trading_module, "_CLOSE_TIMEOUT_SECS", 0.2)
    mute = MuteVenue()
    await mute.start()
    ws = AlpacaTradingWebSocket(
        "key",
        "secret",
        url_override=mute.url,
        reconnect_delay_initial_secs=0.01,
        reconnect_delay_max_secs=0.02,
        degraded_after_failures=3,
    )
    loop = asyncio.get_running_loop()
    started = loop.time()
    try:
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            await ws.start(noop_handler)
            # Three attempts cost 3 x (0.2 handshake + 0.2 close + backoff).
            # websockets' own close timeout is 10s per attempt.
            await wait_until(lambda: ws.is_degraded, timeout=6.0)
        elapsed = loop.time() - started
        assert elapsed < 4.0, elapsed
        assert mute.upgrades >= 3
        assert all("TimeoutError" in r.getMessage() for r in reconnect_records(caplog))
        # Each abandoned socket was really closed, not left to linger.
        await wait_until(lambda: mute.open_connections <= 1)

        stopping = loop.time()
        await ws.stop()
        assert loop.time() - stopping < 2.0
        await wait_until(lambda: mute.open_connections == 0)
    finally:
        await ws.stop()
        await mute.stop()
