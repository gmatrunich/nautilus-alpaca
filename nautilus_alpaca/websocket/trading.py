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
told the stream is degraded until a connection succeeds again.

Only the stream's connection primitives are reused (``_start_ws()`` for
connect + authenticate + listen, ``_dispatch()`` for parsing and handler
dispatch, ``close()``), so the handshake and message parsing stay alpaca-py's.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
from collections.abc import Awaitable
from collections.abc import Callable
from typing import Any

from alpaca.trading.models import TradeUpdate
from alpaca.trading.stream import TradingStream


log = logging.getLogger(__name__)


TradeUpdateHandler = Callable[[TradeUpdate], Awaitable[None]]
# Called once when the stream becomes degraded, with the number of consecutive
# failures so far.
DegradedCallback = Callable[[int], None]
# Called on every successful connection which follows at least one failure,
# with the number of failures it took.
RecoveredCallback = Callable[[int], None]

# Upper bound for one connect + authenticate + listen handshake. websockets
# already caps the opening handshake (10s by default) but the authentication
# reply is awaited with no timeout of its own.
_CONNECT_TIMEOUT_SECS = 30.0
# How long stop() waits for the run loop to wind down before cancelling it.
_STOP_TIMEOUT_SECS = 5.0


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
    reconnect_delay_max_secs : float, default 60.0
        Cap for the backoff delay.
    degraded_after_failures : int, default 5
        Consecutive failures after which the stream is reported degraded.
    stable_after_secs : float, default 30.0
        A session which delivered no trade update and ended sooner than this
        counts as one more failure instead of resetting the backoff, so a
        venue which accepts and immediately drops connections is not hammered
        at the initial delay.

    """

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        paper: bool = True,
        url_override: str | None = None,
        *,
        reconnect_delay_initial_secs: float = 1.0,
        reconnect_delay_max_secs: float = 60.0,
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
        self._degraded = False

    @property
    def is_connected(self) -> bool:
        """True only while an authenticated session is open."""
        return self._connected

    @property
    def is_degraded(self) -> bool:
        """True from the Nth consecutive failure until the next connection."""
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
        self._degraded = False
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(
            self._run(self._stop_event),
            name="alpaca-trading-ws",
        )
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
            try:
                await asyncio.wait_for(task, timeout=_STOP_TIMEOUT_SECS)
            except TimeoutError:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            except asyncio.CancelledError:
                if not task.done():
                    raise  # stop() itself was cancelled
            except Exception as exc:  # noqa: BLE001
                log.warning("trading stream loop ended with: %s", _describe(exc))
        # The loop closes its own socket on the way out; this only matters
        # when it had to be cancelled in the middle of doing so.
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._close_socket(), timeout=_STOP_TIMEOUT_SECS)
        self._stream._ws = None
        self._started = False
        self._task = None
        self._connected = False
        self._degraded = False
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
        loop = asyncio.get_running_loop()
        stop_waiter = asyncio.ensure_future(stop_event.wait())
        failures = 0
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
                except Exception as exc:  # noqa: BLE001
                    error: BaseException = exc
                else:
                    self._mark_connected(failures)
                    started_at = loop.time()
                    try:
                        ended_by, got_update = await self._consume(stop_waiter)
                    finally:
                        self._connected = False
                    if ended_by is None:
                        return  # stop requested
                    error = ended_by
                    if got_update or loop.time() - started_at >= self._stable_after:
                        failures = 0

                # Close whatever is left of the socket before waiting, so a
                # half-open session does not hold the account's single
                # trading-stream slot (the venue answers that with HTTP 429).
                await self._close_socket()
                failures += 1
                delay = self._backoff_delay(failures)
                # One line per failure and no traceback. It keeps alpaca-py's
                # "websocket error, restarting" wording because operators'
                # log probes count those lines to detect stream churn.
                log.warning(
                    "trading stream websocket error, restarting connection "
                    "in %.1fs (consecutive failures: %d): %s",
                    delay,
                    failures,
                    _describe(error),
                )
                if failures >= self._degraded_after:
                    self._mark_degraded(failures)
                # Interruptible wait: stop() ends it at once.
                await asyncio.wait({stop_waiter}, timeout=delay)
        finally:
            self._connected = False
            stop_waiter.cancel()
            await self._close_socket()

    async def _consume(
        self,
        stop_waiter: asyncio.Future[Any],
    ) -> tuple[BaseException | None, bool]:
        """Dispatch messages until the connection fails or stop is requested.

        Returns ``(error, got_update)``: the exception which ended the session
        (``None`` when stop was requested) and whether at least one trade
        update arrived.
        """
        ws: Any = self._stream._ws
        got_update = False
        while True:
            try:
                raw = await self._race_stop(ws.recv(), stop_waiter)
            except _StopRequested:
                return None, got_update
            except Exception as exc:  # noqa: BLE001
                # Anything recv() raises means the connection is gone.
                return exc, got_update
            try:
                msg = json.loads(raw)
                if msg.get("stream") == "trade_updates":
                    got_update = True
                await self._stream._dispatch(msg)
            except Exception:  # noqa: BLE001
                # A message we could not parse or a handler which raised says
                # nothing about the connection: report it and keep the socket.
                log.exception("error handling trading stream message")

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
            return task.result()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
        if stop_waiter.done():
            raise _StopRequested
        raise TimeoutError(f"no response within {timeout:.0f}s")

    async def _close_socket(self) -> None:
        try:
            await self._stream.close()
        except Exception as exc:  # noqa: BLE001
            log.debug("close() raised: %s", _describe(exc))
            # alpaca-py 0.43.x leaves the dead socket in place when its
            # close() raises; never let the next attempt see it.
            self._stream._ws = None

    # ── State reporting ────────────────────────────────────────────────────

    def _mark_connected(self, failures: int) -> None:
        self._connected = True
        self._degraded = False
        if failures == 0:
            return
        log.info("trading stream reconnected after %d failed attempt(s)", failures)
        self._notify(self._on_recovered, failures)

    def _mark_degraded(self, failures: int) -> None:
        if self._degraded:
            return
        self._degraded = True
        log.info("trading stream degraded after %d consecutive failures", failures)
        self._notify(self._on_degraded, failures)

    def _notify(self, callback: Callable[[int], None] | None, failures: int) -> None:
        if callback is None or self._stopping:
            return
        try:
            callback(failures)
        except Exception:  # noqa: BLE001
            log.exception("trading stream state callback raised")


def _consume_outcome(task: asyncio.Future[Any]) -> None:
    if not task.cancelled():
        task.exception()


def _describe(exc: BaseException) -> str:
    """One-line ``Type: message`` for an exception."""
    text = " ".join(str(exc).split())
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__
