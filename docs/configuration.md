# Configuration reference

## Credentials

Credentials are resolved in this order:

1. `api_key` / `api_secret` passed explicitly to the config dataclass.
2. Environment variables.
   - Paper: `ALPACA_API_KEY`, `ALPACA_API_SECRET`
   - Live:  `ALPACA_LIVE_API_KEY`, `ALPACA_LIVE_API_SECRET`

If neither is provided, `load_credentials()` raises `RuntimeError`.

## `AlpacaDataClientConfig`

Extends `nautilus_trader.live.config.LiveDataClientConfig`.

| Field                       | Default        | Notes                                                                 |
| --------------------------- | -------------- | --------------------------------------------------------------------- |
| `api_key`, `api_secret`     | `None`         | If `None`, read from env. See above.                                  |
| `paper`                     | `True`         | Toggle paper vs live trading account.                                 |
| `stock_feed`                | `"iex"`        | One of `iex`, `sip`, `delayed_sip`, `otc`, `boats`, `overnight`.      |
| `crypto_feed`               | `"us"`         | Only `us` is exposed by Alpaca today.                                 |
| `option_feed`               | `"indicative"` | One of `opra`, `indicative`.                                          |
| `use_stock_stream`          | `True`         | Open the stock WebSocket on connect.                                  |
| `use_crypto_stream`         | `True`         | Open the crypto WebSocket on connect.                                 |
| `use_option_stream`         | `False`        | Options off by default to save on the OPRA feed cost.                 |
| `trading_url_override`      | `None`         | Override REST trading URL (mostly for tests).                         |
| `stock_ws_url_override`     | `None`         | Override stock WebSocket URL.                                         |
| `crypto_ws_url_override`    | `None`         | Override crypto WebSocket URL.                                        |
| `option_ws_url_override`    | `None`         | Override option WebSocket URL.                                        |
| `data_sandbox`              | `False`        | Point historical-data REST clients at Alpaca's sandbox.               |

## `AlpacaExecClientConfig`

Extends `nautilus_trader.live.config.LiveExecClientConfig`.

| Field                                     | Default | Notes                                                              |
| ----------------------------------------- | ------- | ------------------------------------------------------------------ |
| `api_key`, `api_secret`                   | `None`  | Same env resolution as data config.                                |
| `paper`                                   | `True`  | Paper vs live trading.                                             |
| `trading_url_override`                    | `None`  | Override REST trading URL.                                         |
| `trading_ws_url_override`                 | `None`  | Override `TradingStream` WebSocket URL.                            |
| `trading_ws_reconnect_delay_initial_secs` | `1.0`   | Order-stream reconnect backoff after the first failure.            |
| `trading_ws_reconnect_delay_max_secs`     | `30.0`  | Cap for the order-stream reconnect backoff.                        |
| `trading_ws_degraded_after_failures`      | `5`     | Consecutive failures after which the client reports disconnected.  |

### Order-stream reconnects

The adapter runs the order-stream (`TradingStream`) connection loop itself:

- Every failure (refused or timed-out connection, rejected handshake such as
  HTTP 429, failed authentication, dropped session) is followed by a wait
  before the next attempt. The wait doubles from
  `trading_ws_reconnect_delay_initial_secs` up to
  `trading_ws_reconnect_delay_max_secs`, with jitter between half and all of
  that value.
- One connection attempt is given 20 seconds for the whole handshake
  (connect, authenticate, listen).
- A session proves itself by delivering a trade update or by staying open
  for 30 seconds. That resets the backoff. A connection the venue accepts
  and drops straight away does not, and counts as one more failure.
- Each failure logs one `WARNING` line without a traceback, from the
  `nautilus_alpaca.websocket.trading` logger:
  `trading stream websocket error, restarting connection in 4.0s (consecutive failures: 3): OSError: ...`
- After `trading_ws_degraded_after_failures` failures in a row the execution
  client logs one `Order stream degraded` error and sets `is_connected` to
  `False`. With the defaults that is 7.5 to 15 seconds of backoff plus the time
  the five attempts themselves take: almost none when the venue refuses
  connections, up to 20 seconds each when it does not answer. The stream
  keeps retrying; the first session which proves itself sets `is_connected`
  back to `True` and logs `Order stream restored`.
- `is_connected` only reports this state. Nautilus reads it when a node
  starts and stops; REST order routing does not depend on it. It is `True`
  from `connect()` on, before the stream has made its first connection.
- With the default 30 second cap an outage keeps producing 68 to 240
  `websocket error, restarting` lines an hour, depending on how the venue
  fails. Lower counts follow from a higher cap, so check any log probe which
  alerts on the number of those lines before raising it. `Order stream
  degraded` is the more direct signal.

Trade updates emitted by the venue while the stream was down are not
replayed. Nautilus's order reconciliation covers that gap only if the
execution engine runs it periodically (`open_check_interval_secs`, off by
default in `LiveExecEngineConfig`).

## InstrumentProvider filters

Set `instrument_provider=InstrumentProviderConfig(filters={...})` (or pass
`filters=` to `load_all_async`/`load_ids_async`). Recognized keys:

| Key                            | Type                                | Default                      |
| ------------------------------ | ----------------------------------- | ---------------------------- |
| `asset_classes`                | iterable of `"us_equity" \| "crypto" \| "us_option"` | `{"us_equity", "crypto"}` |
| `underlying_symbols`           | `list[str]`                         | required when `us_option` is requested |
| `option_expiration_date_gte`   | `datetime.date`                     | `None`                       |
| `option_expiration_date_lte`   | `datetime.date`                     | `None`                       |
| `include_inactive`             | `bool`                              | `False`                      |

Options are never loaded in bulk across all underlyings — Alpaca exposes
hundreds of thousands of contracts, so you must pass either `load_ids` (for
specific OCC symbols) or `underlying_symbols` (to fetch a chain).

## Shared HTTP client and provider

The data and execution factories share a single `AlpacaHttpClient` per
credential set and a single `AlpacaInstrumentProvider` per
`InstrumentProviderConfig` instance. This means:

- Instruments loaded by the data side are visible to the execution side.
- Both sides hit Alpaca's REST API through one connection pool.

If you instantiate clients manually (not via factories), wire them with the
same `AlpacaHttpClient` and `AlpacaInstrumentProvider` to preserve this
behavior.
