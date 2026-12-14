"""Async wrapper around alpaca-py's TradingStream (order/trade updates).

The TradingStream broadcasts ``TradeUpdate`` events on order lifecycle
transitions (new, fill, partial_fill, canceled, replaced, …). Parsed events
are forwarded to a single user-supplied async handler.

The adapter owns the connection loop. alpaca-py's ``_run_forever()`` (as
pinned by live deployments, 0.43.x) reconnects with no backoff, never raises
and never reports that the stream is dead, so a venue outage turned into a
reconnect storm behind an ``is_connected`` that stayed true. Here every
failure waits out a capped exponential backoff with jitter, logs exactly one
line, and after ``degraded_after_failures`` consecutive failures the owner is
told the stream is degraded until a session proves itself again.

Only the stream's connection primitives are reused (``_start_ws()`` for
connect + authenticate + listen, ``_dispatch()`` for parsing and handler
dispatch), so the handshake and message parsing stay alpaca-py's.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
from collections.abc import Awaitable, Callable
from typing import Any

from alpaca.trading.models import TradeUpdate
from alpaca.trading.stream import TradingStream

log = logging.getLogger(__name__)


TradeUpdateHandler = Callable[[TradeUpdate], Awaitable[None]]
# Called once per outage, when the stream becomes degraded, with the reason
# in words ("5 consecutive connection failures").
DegradedCallback = Callable[[str], None]
# Called when a session proves itself after at least one failure, with the
# number of failures which preceded it.
RecoveredCallback = Callable[[int], None]

# Upper bound for one connect + authenticate + listen handshake. websockets
# already caps the opening handshake (10s by default) but the authentication
# reply is awaited with no timeout of its own.
_CONNECT_TIMEOUT_SECS = 20.0
# Upper bound for closing a socket. A venue which stopped answering never
# completes the closing handshake; past this the transport is aborted.
# Shorter than _STOP_TIMEOUT_SECS, so stop() does not have to cancel a loop
# which is only waiting for such a close.
_CLOSE_TIMEOUT_SECS = 3.0
# How long stop() waits for the run loop to wind down before cancelling it.
_STOP_TIMEOUT_SECS = 5.0

# The alpaca-py internals this module drives. Checked at construction so an
# incompatible alpaca-py fails loudly at start-up, not in a background task.
_REQUIRED_STREAM_METHODS = ("_start_ws", "_dispatch", "subscribe_trade_updates")
_REQUIRED_STREAM_ATTRIBUTES = ("_ws",)


class _StopRequested(Exception):
    """Raised inside the run loop when stop() interrupts a wait."""


class AlpacaTradingWebSocket:
    """Order-update stream with adapter-owned reconnects.

    Parameters
    ----------
    api_key, api_secret, paper, url_override
        Passed to alpaca-py's ``TradingStream`` unchanged.
    reconnect_delay_initial_secs : float, default 1.0
        Backoff base: the delay ceiling after the first consecutive failure.
        It doubles with every further failure.
    reconnect_delay_max_secs : float, default 30.0
        Cap for the backoff delay.
    degraded_after_failures : int, default 5
        Consecutive failures after which the stream is reported degraded.
    stable_after_secs : float, default 30.0
        A session proves itself by delivering a trade update, or by staying
        open this long and then answering a ping. Only then are the failure
        count and the degraded state cleared, so a venue which accepts
        connections and drops them at once (or accepts them and goes silent)
        is neither hammered at the initial delay nor reported as recovered.

    """

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        paper: bool = True,
        url_override: str | None = None,
        *,
        reconnect_delay_initial_secs: float = 1.0,
        reconnect_delay_max_secs: float = 30.0,
        degraded_after_failures: int = 5,
        stable_after_secs: float = 30.0,
    ) -> None:
        if reconnect_delay_initial_secs <= 0.0:
            raise ValueError("reconnect_delay_initial_secs must be positive")
        if reconnect_delay_max_secs < reconnect_delay_initial_secs:
            raise ValueError(
                "reconnect_delay_max_secs must be >= reconnect_delay_initial_secs",
            )
        if degraded_after_failures < 1:
            raise ValueError("degraded_after_failures must be >= 1")
        if stable_after_secs < 0.0:
            raise ValueError("stable_after_secs must be >= 0")

        self._stream = TradingStream(
            api_key=api_key,
            secret_key=api_secret,
            paper=paper,
            url_override=url_override,
            raw_data=False,
        )
        missing = [
            name
            for name in _REQUIRED_STREAM_METHODS
            if not callable(getattr(self._stream, name, None))
        ]
        missing += [
            name for name in _REQUIRED_STREAM_ATTRIBUTES if not hasattr(self._stream, name)
        ]
        if missing:
            raise RuntimeError(
                "unsupported alpaca-py version: TradingStream lacks "
                + ", ".join(missing),
            )
        self._delay_initial = float(reconnect_delay_initial_secs)
        self._delay_max = float(reconnect_delay_max_secs)
        self._degraded_after = int(degraded_after_failures)
        self._stable_after = float(stable_after_secs)

        self._task: asyncio.Task | None = None
        self._stop_event: asyncio.Event | None = None
        self._on_degraded: DegradedCallback | None = None
        self._on_recovered: RecoveredCallback | None = None
        self._started = False
        self._stopping = False
        self._connected = False
        self._session_proven = False
        self._degraded = False
        self._failures = 0

    @property
    def is_connected(self) -> bool:
        """True only while an authenticated session is open."""
        return self._connected

    @property
    def is_degraded(self) -> bool:
        """True from the Nth consecutive failure until a session proves itself."""
        return self._degraded

    # ── Lifecycle ──────────────────────────────────────────────────────────

    async def start(
        self,
        handler: TradeUpdateHandler,
        *,
        on_degraded: DegradedCallback | None = None,
        on_recovered: RecoveredCallback | None = None,
    ) -> None:
        """Register the handler and schedule the connection loop.

        Returns as soon as the loop is scheduled; the first connection is
        made in the background, exactly as before.
        """
        if self._started:
            raise RuntimeError("AlpacaTradingWebSocket already started")
        self._stream.subscribe_trade_updates(handler)
        self._on_degraded = on_degraded
        self._on_recovered = on_recovered
        self._stopping = False
        self._connected = False
        self._session_proven = False
        self._degraded = False
        self._failures = 0
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(
            self._run(self._stop_event),
            name="alpaca-trading-ws",
        )
        self._task.add_done_callback(self._on_loop_done)
        self._started = True

    async def stop(self) -> None:
        if not self._started:
            return
        # Set synchronously, before the first await: from here on the run
        # loop reports no further state changes to the owner.
        self._stopping = True
        if self._stop_event is not None:
            self._stop_event.set()
        task = self._task
        if task is not None:
            # asyncio.wait() neither cancels the loop when stop() itself is
            # cancelled nor raises what the loop raised.
            done, _ = await asyncio.wait({task}, timeout=_STOP_TIMEOUT_SECS)
            if not done:
                task.cancel()
                await asyncio.wait({task})
        # The loop closes its own socket on the way out; this only matters
        # when it had to be cancelled.
        await self._close_socket()
        self._started = False
        self._task = None
        self._connected = False
        self._degraded = False
        self._failures = 0
        self._on_degraded = None
        self._on_recovered = None

    # ── Connection loop ────────────────────────────────────────────────────

    def _backoff_delay(self, failures: int) -> float:
        """Delay before the retry which follows the ``failures``-th failure.

        Exponential in ``failures`` and capped at ``reconnect_delay_max_secs``,
        with jitter in the upper half of the range: the delay is never above
        the capped ceiling and never below half of it, so a rate-limiting
        venue is always given real time between attempts.
        """
        # Clamp the exponent: 2.0 ** n overflows a float long before a week
        # of outage is over, and the cap is reached within a few doublings.
        exponent = min(max(failures, 1) - 1, 32)
        ceiling = min(self._delay_max, self._delay_initial * (2.0**exponent))
        return ceiling * random.uniform(0.5, 1.0)

    async def _run(self, stop_event: asyncio.Event) -> None:
        stop_waiter = asyncio.ensure_future(stop_event.wait())
        try:
            while not stop_event.is_set():
                try:
                    await self._race_stop(
                        self._stream._start_ws(),
                        stop_waiter,
                        timeout=_CONNECT_TIMEOUT_SECS,
                    )
                except _StopRequested:
                    return
                except Exception as exc:
                    error: BaseException = exc
                else:
                    self._connected = True
                    self._session_proven = False
                    prover = asyncio.ensure_future(self._prove_when_stable(self._stream._ws))
                    prover.add_done_callback(_consume_outcome)
                    try:
                        ended_by = await self._consume(stop_waiter)
                    finally:
                        prover.cancel()
                        self._connected = False
                    if ended_by is None:
                        return  # stop requested
                    error = ended_by

                self._failures += 1
                delay = self._backoff_delay(self._failures)
                # One line per failure and no traceback. It keeps alpaca-py's
                # "websocket error, restarting" wording because operators'
                # log probes count those lines to detect stream churn.
                log.warning(
                    "trading stream websocket error, restarting connection "
                    "in %.1fs (consecutive failures: %d): %s",
                    delay,
                    self._failures,
                    _describe(error),
                )
                if self._failures >= self._degraded_after:
                    self._mark_degraded(f"{self._failures} consecutive connection failures")
                # Close whatever is left of the socket before waiting, so a
                # half-open session does not hold the account's single
                # trading-stream slot (the venue answers that with HTTP 429).
                await self._close_socket()
                # Interruptible wait: stop() ends it at once.
                await asyncio.wait({stop_waiter}, timeout=delay)
        finally:
            self._connected = False
            stop_waiter.cancel()
            await self._close_socket()

    async def _consume(self, stop_waiter: asyncio.Future[Any]) -> BaseException | None:
        """Dispatch messages until the connection fails or stop is requested.

        Returns the exception which ended the session, ``None`` when stop was
        requested.
        """
        ws: Any = self._stream._ws
        while True:
            if self._stopping:
                # Checked before every read: a stop finishes the message in
                # hand but does not drain whatever else is already buffered.
                return None
            try:
                raw = await self._race_stop(ws.recv(), stop_waiter)
            except _StopRequested:
                return None
            except Exception as exc:
                # Anything recv() raises means the connection is gone.
                return exc
            try:
                msg = json.loads(raw)
                # Only a successfully dispatched update proves recovery.
                # The SDK may reject a malformed trade_updates payload.
                await self._stream._dispatch(msg)
                if msg.get("stream") == "trade_updates":
                    self._mark_proven()
            except asyncio.CancelledError:
                if _cancel_requested():
                    raise
                # Raised from inside the handler (an awaited future someone
                # else cancelled), not a request to end this loop.
                log.exception("trading stream handler was cancelled from inside")
            except Exception:
                # A message we could not parse or a handler which raised says
                # nothing about the connection: report it and keep the socket.
                log.exception("error handling trading stream message")

    async def _prove_when_stable(self, ws: Any) -> None:
        """Prove a session which has stayed open for ``stable_after_secs``.

        Age alone proves little: a venue can accept a connection and then
        answer nothing. So the session must also answer a ping. If it never
        does, it stays unproven until websockets' keepalive ends it.
        """
        await asyncio.sleep(self._stable_after)
        ping = getattr(ws, "ping", None)
        if ping is not None:
            pong_waiter = await ping()
            await pong_waiter
        self._mark_proven()

    async def _race_stop(
        self,
        coro: Awaitable[Any],
        stop_waiter: asyncio.Future[Any],
        timeout: float | None = None,
    ) -> Any:
        """Await ``coro`` unless stop is requested (or ``timeout`` passes) first.

        A result which is ready at the same moment as the stop request wins,
        so a received message is never dropped.
        """
        task = asyncio.ensure_future(coro)
        # Retrieve the outcome even when nobody awaits the task again, so an
        # abandoned attempt cannot log "Task exception was never retrieved".
        task.add_done_callback(_consume_outcome)
        try:
            await asyncio.wait(
                {task, stop_waiter},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
        except BaseException:
            task.cancel()
            raise
        if task.done():
            if task.cancelled():
                # Not by us and not with us (that raises above): cancelled
                # from inside alpaca-py or websockets. A failed attempt, not
                # the end of the loop.
                raise ConnectionError("attempt was cancelled from inside")
            return task.result()
        task.cancel()
        # Let it unwind. asyncio.wait() does not raise the task's outcome, so
        # a cancellation of the run loop itself still propagates from here.
        await asyncio.wait({task})
        if stop_waiter.done():
            raise _StopRequested
        raise TimeoutError(f"no response within {timeout:g}s")

    async def _close_socket(self) -> None:
        """Close the stream's socket, within ``_CLOSE_TIMEOUT_SECS``.

        Never leaves a socket behind: if the closing handshake does not
        finish in time (or close() fails, or we are cancelled) the transport
        is aborted.
        """
        ws: Any = self._stream._ws
        if ws is None:
            return
        # Detach first. The stream must never see a dead socket, and a close
        # which lingers must not be able to clear the next connection (which
        # alpaca-py's own close() would do when it eventually returns).
        self._stream._ws = None
        # A task of its own, waited on but never awaited: the legacy
        # websockets client alpaca-py 0.43.x uses swallows cancellation
        # inside close(), so wait_for() around it would not time out.
        closer = asyncio.ensure_future(ws.close())
        closer.add_done_callback(_consume_outcome)
        try:
            await asyncio.wait({closer}, timeout=_CLOSE_TIMEOUT_SECS)
        finally:
            if not closer.done() or closer.cancelled() or closer.exception() is not None:
                closer.cancel()
                transport = getattr(ws, "transport", None)
                if transport is not None:
                    with contextlib.suppress(Exception):
                        transport.abort()

    # ── State reporting ────────────────────────────────────────────────────

    def _mark_proven(self) -> None:
        """The open session delivered a trade update, or stayed up and answered a ping.

        Clears the failure count and the degraded state. A handshake alone
        does not: a venue which accepts and drops connections would otherwise
        flip the state on every attempt.
        """
        if not self._connected or self._session_proven:
            return
        self._session_proven = True
        failures, self._failures = self._failures, 0
        self._degraded = False
        if failures == 0:
            return
        log.info("trading stream restored after %d failed attempt(s)", failures)
        self._notify(self._on_recovered, failures)

    def _mark_degraded(self, reason: str) -> None:
        if self._degraded:
            return
        self._degraded = True
        log.info("trading stream degraded: %s", reason)
        self._notify(self._on_degraded, reason)

    def _notify(self, callback: Callable[[Any], None] | None, arg: Any) -> None:
        if callback is None or self._stopping:
            return
        try:
            callback(arg)
        except Exception:
            log.exception("trading stream state callback raised")

    def _on_loop_done(self, task: asyncio.Task) -> None:
        """Report a run loop which ended without stop() being called.

        Nothing reconnects after that, so the owner must not keep believing
        the stream is healthy.
        """
        exc = None if task.cancelled() else task.exception()  # always retrieved
        if self._stopping or task is not self._task:
            return
        self._connected = False
        if task.cancelled():
            reason = "cancelled"
        else:
            reason = _describe(exc) if exc is not None else "returned"
        log.error("trading stream loop ended unexpectedly (%s); not reconnecting", reason)
        self._mark_degraded(f"connection loop ended unexpectedly ({reason})")


def _cancel_requested() -> bool:
    """Whether the current task itself was asked to cancel."""
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


def _consume_outcome(task: asyncio.Future[Any]) -> None:
    if not task.cancelled():
        task.exception()


def _describe(exc: BaseException) -> str:
    """One-line ``Type: message`` for an exception."""
    text = " ".join(str(exc).split())
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__
