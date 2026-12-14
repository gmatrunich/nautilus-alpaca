"""Run every async test on both event loops.

A NautilusTrader node installs uvloop, so that is the loop this code runs on
in production; the stock asyncio loop is what a plain script gets.
"""
from __future__ import annotations

import asyncio

import pytest


try:
    import uvloop
except ImportError:  # pragma: no cover - uvloop ships with nautilus_trader off Windows
    uvloop = None


@pytest.fixture(
    params=[
        "asyncio",
        pytest.param(
            "uvloop",
            marks=pytest.mark.skipif(uvloop is None, reason="uvloop not installed"),
        ),
    ],
)
def event_loop_policy(request: pytest.FixtureRequest) -> asyncio.AbstractEventLoopPolicy:
    if request.param == "uvloop":
        return uvloop.EventLoopPolicy()
    return asyncio.DefaultEventLoopPolicy()
