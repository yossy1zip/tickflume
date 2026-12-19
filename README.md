# tickflume

A crypto market-data recorder and relay: merges public exchange WebSockets into local HTTP/WS/UDS feeds and daily zstd archives.

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![CI](https://github.com/yossy1zip/tickflume/actions/workflows/ci.yml/badge.svg)](https://github.com/yossy1zip/tickflume/actions/workflows/ci.yml)
[![Rust 2021](https://img.shields.io/badge/rust-2021%20edition-orange.svg)](https://www.rust-lang.org/)

```mermaid
flowchart LR
    subgraph Venues["Public exchange WebSockets"]
        HL["Hyperliquid"]
        BN["Binance Spot / Futures"]
        GMO["GMO Coin"]
        BF["bitFlyer"]
        CC["Coincheck"]
        LT["Lighter"]
        EX["Extended"]
    end

    subgraph Flume["tickflume (127.0.0.1)"]
        direction TB
        WS["WS sessions, heartbeat & book normalizer"]
        ST["In-memory book / BBO / trades state & /v1/budget"]
        REC["Daily zstd recorder (./rec/{venue}/YYYYMMDD.jsonl.zst)"]
        WS --> ST
        WS --> REC
    end

    subgraph Clients["Local bots & scripts"]
        HTTP["HTTP snapshots & budget (127.0.0.1:18791)"]
        SW["WS fanout (/stream on 127.0.0.1:18792)"]
        UDS["Optional Unix domain socket (NDJSON)"]
    end

    HL --> WS
    BN --> WS
    GMO --> WS
    BF --> WS
    CC --> WS
    LT --> WS
    EX --> WS
    ST --> HTTP
    ST --> SW
    ST --> UDS
```

## Why

Running several bots, monitors, and paper runners on the same host quickly multiplies redundant WebSocket connections. Each process opens its own sockets, rebuilds order books from scratch, handles exchange-specific reconnect quirks separately, and writes duplicate logs if you want replay data later.

`tickflume` collects public market-data WebSockets from Binance (`binance_spot`, `binance_fut`), GMO Coin (`gmo`), bitFlyer (`bitflyer`), Coincheck (`coincheck`), Hyperliquid (`hyperliquid`), Lighter (`lighter`), and Extended (`extended`) in one process. It keeps normalized order books, BBOs, and recent trades in memory, fans out filtered updates over loopback WebSocket or Unix domain sockets, serves snapshots over loopback HTTP, records raw frames to daily `.jsonl.zst` archives, and offers a shared `/v1/budget` endpoint so local processes on the same IP can coordinate upstream REST weight.

## Quick start

Requires Rust (2021 edition).

**1. Build**

```bash
cargo build --release
```

**2. Write a config and run**

```toml
# tickflume.toml
rec_root = "./rec"

[[venues]]
venue = "hyperliquid"
coins = ["BTC", "ETH"]

[[venues]]
venue = "binance_fut"
coins = ["BTCUSDT", "ETHUSDT"]
```

```bash
./target/release/tickflume serve --config tickflume.toml
```

**3. Read quotes or subscribe to a stream**

```bash
curl http://127.0.0.1:18791/v1/prices
curl "http://127.0.0.1:18791/v1/book?venue=hyperliquid&coin=BTC&depth=10"
```

## How it works

### Supported venues

| Venue key | Upstream public WS | Channels handled | Notes |
| --- | --- | --- | --- |
| `hyperliquid` | `wss://api.hyperliquid.xyz/ws` | `l2Book`, `bbo`, `trades`, `activeAssetCtx`, `allMids`, `allDexsAssetCtxs` | Splits subscriptions across `hl.max_connections`; discovers new perp listings from `allMids`; filters replayed trades on reconnect. |
| `binance_spot` | `wss://stream.binance.com:9443/stream` | `bookTicker`, `aggTrade`, `depth@100ms` | Fetches REST depth snapshots to bridge sequence numbers; rotates before the 24h connection limit. |
| `binance_fut` | `wss://fstream.binance.com/stream` | `bookTicker`, `aggTrade`, `depth@100ms` | Same snapshot bridge and sequence-gap handling as spot. |
| `gmo` | `wss://api.coin.z.com/ws/public/v1` | `ticker`, `orderbooks`, `trades` | Spaces subscribes via a local lock file (`GMO_WS_SUB_LOCK`); falls back to cached/static symbols during maintenance; records cumulative depth summaries for order books. |
| `bitflyer` | `wss://ws.lightstream.bitflyer.com/json-rpc` | `lightning_board_snapshot_<P>`, `lightning_board_<P>`, `lightning_ticker_<P>`, `lightning_executions_<P>` | JSON-RPC 2.0 subscriptions; seeds books from WS snapshots and removes zero-size levels on diffs; normalizes ticker to BBO and executions to trades. |
| `coincheck` | `wss://ws-api.coincheck.com/` | `<pair>-orderbook`, `<pair>-trades` | Fetches REST `/api/order_books` snapshots (configurable via `metadata_url`) and applies WS diffs (`"0"` removes levels); normalizes trade array batches. |
| `lighter` | `wss://mainnet.zklighter.elliot.ai/stream` | `order_book`, `trade` | Resolves `market_id` from public `orderBookDetails` and splits connections under the 100-subscription limit; skips historical `subscribed/trade` backfill. |
| `extended` | `wss://api.starknet.extended.exchange/stream.extended.exchange/v1` | `orderbooks`, `publicTrades` | Applies both absolute (`c`) and relative (`q`) book delta updates with sequence checks. |

### Daily zstd recording

Every raw upstream message (plus disconnect/reconnect markers) is appended as `[recv_ts, kind, payload]` JSON lines into `<rec_root>/<venue>/YYYYMMDD.jsonl.zst`, flushing a standalone zstd frame every 200 rows or 5 seconds under an exclusive file lock. On restart after an abrupt crash or power loss, `tickflume` scans frame boundaries, moves any truncated or zero-padded trailing bytes aside to `YYYYMMDD.incomplete.<timestamp>`, and resumes appending cleanly.

### Shared host rate budget (`/v1/budget`)

`/v1/budget/*` tracks a 60-second sliding weight window (hard cap `1050` weight/min) across five priority tiers (`0` highest to `4` lowest, ceilings `1050 / 900 / 780 / 600 / 420`) with optional upfront reservations and shared `429` cooldowns. Multiple processes sharing the same host IP can call `/v1/budget/acquire`, `/v1/budget/extra`, `/v1/budget/report_429`, and `/v1/budget/success` before making their own upstream REST calls so background jobs back off before higher-priority workers hit rate limits.

## Configuration

### CLI flags (`tickflume serve`)

| Flag | Default | Description |
| --- | --- | --- |
| `--config` | *(required)* | Path to a `.toml` or `.json` configuration file. |
| `--http` | `127.0.0.1:18791` | Loopback HTTP address for snapshots, stats, and `/v1/budget`. Non-loopback addresses are rejected. |
| `--stream-ws` | `127.0.0.1:18792` | Loopback WebSocket address serving `/stream`. Non-loopback addresses are rejected. |
| `--uds` | *(none)* | Optional Unix domain socket path for newline-delimited JSON streaming (`--uds-path` alias). |
| `--rec-root` | *(from config)* | Overrides `rec_root` from the config file. |
| `--user` | *(from config)* | Optional read-only Hyperliquid user address (`0x...`) for public account state streams. |
| `--workers` | `4` | Tokio worker thread count (also configurable via `TICKFLUME_WORKERS`). |

### Config file keys (TOML / JSON)

| Key | Default | Description |
| --- | --- | --- |
| `rec_root` | `./rec` | Root directory for daily `<venue>/YYYYMMDD.jsonl.zst` archives. |
| `hl_info_url` | `https://api.hyperliquid.xyz/info` | Hyperliquid `/info` endpoint used for `perpDexs` discovery and HTTP cache fallback (may point to a local `127.0.0.1` relay such as `hypersluice`). |
| `user` | *(none)* | Optional Hyperliquid user address for read-only account streams. |
| `hl.max_connections` | `4` | Maximum concurrent Hyperliquid WebSocket connections (`1..=8`). |
| `hl.max_subscriptions` | `800` | Process-wide Hyperliquid subscription cap (`1..=950`), including dynamic new-listing headroom. |
| `hl.ping_interval_s` | `25.0` | Heartbeat ping interval in seconds (`ping_timeout_s < ping_interval_s` and sum `< 60`). |
| `hl.ping_timeout_s` | `10.0` | Heartbeat pong timeout in seconds. |
| `hl.idle_timeout_s` | `50.0` | Reconnect if no frame arrives within this many seconds (`< 60`). |
| `hl.snapshot_trade_max_age_s` | *(none)* | Optional max exchange-timestamp age (seconds) for unseen trades in Hyperliquid's initial reconnect snapshot. |
| `venues[].venue` | *(required)* | One of `hyperliquid`, `binance_spot`, `binance_fut`, `gmo`, `bitflyer`, `coincheck`, `lighter`, `extended`. |
| `venues[].coins` | `[]` | Symbols to subscribe to (for `gmo`, empty subscribes to all public symbols; `bitflyer` uses product codes like `BTC_JPY`; `coincheck` uses lowercase pairs like `btc_jpy`). |
| `venues[].channels` | `["l2Book","bbo","trades","activeAssetCtx"]` | Per-coin channels (`hyperliquid`; `gmo`: `ticker`, `orderbooks`, `trades`; `bitflyer`: `board_snapshot`, `board`, `ticker`, `executions`; `coincheck`: `orderbook`, `trades`). |
| `venues[].extra_channels` | `{}` | Map of `channel -> [coins]` on Hyperliquid; duplicates with `coins` are merged. |
| `venues[].dexes` | `["main"]` | Hyperliquid dexes to include alongside discovered perp dexes. |
| `venues[].book_conns` | `1` | Optional redundant `orderbooks` connections for `gmo` (`1..=4`); extra connections are not recorded and older timestamps are dropped. |
| `venues[].url` | *(venue default)* | Optional override (must stay on the official public `wss://` host or `ws://127.0.0.1` for local testing). |
| `venues[].metadata_url` | *(venue default)* | Optional override for public REST depth/metadata (`binance_spot`, `binance_fut`, `coincheck`, `lighter`; `https://` official host or `http://127.0.0.1` for testing). |

### Environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `TICKFLUME_WORKERS` | `4` | Tokio worker thread count when `--workers` is not passed. |
| `GMO_SYMBOLS_CACHE` | `./gmo_symbols.txt` | Local cache file for GMO public symbols used if REST discovery fails during maintenance. |
| `GMO_WS_SUB_LOCK` | `./gmo-ws-subscribe.lock` | File lock path used to space GMO public WS subscribes by 1.1s across local processes. |

### HTTP endpoints (`--http`)

| Route | Description |
| --- | --- |
| `GET /v1/health` | Liveness and Hyperliquid WS connection status. |
| `GET /v1/stats` | Per-venue, per-stream, and per-connection counters, gaps, reconnects, and dropped snapshot trades. |
| `GET /v1/prices?venue=&coin=` | Latest bid, ask, mid, spread (bps), and staleness across connected venues. |
| `GET /v1/book?venue=<v>&coin=<c>&depth=20` | Current in-memory order book snapshot (falls back to BBO when `depth=1` and newer). |
| `GET /v1/trades?venue=<v>&coin=<c>&limit=100` | Most recent trades from the per-coin in-memory ring buffer (up to 500). |
| `GET /v1/<hl_resource>` | Cached Hyperliquid read-only resources (`mids`, `meta`, `funding`, `account_state`, `open_orders`, `fills`, `order_status`, `user_fees`, `spot_state`, `user_abstraction`) with singleflight REST fallback. |
| `GET /v1/budget/status` | Current 60-second weight usage, cooldown timestamp, and consecutive `429` count. |
| `POST /v1/budget/{acquire,extra,report_429,success}` | Coordinate shared same-IP REST weight across local processes. |

## Client examples

### curl

```bash
# Latest prices across all connected venues
curl http://127.0.0.1:18791/v1/prices

# Top 5 book levels and recent trades for BTC on Hyperliquid
curl "http://127.0.0.1:18791/v1/book?venue=hyperliquid&coin=BTC&depth=5"
curl "http://127.0.0.1:18791/v1/trades?venue=hyperliquid&coin=BTC&limit=10"

# Connection health and per-stream stats
curl http://127.0.0.1:18791/v1/stats

# Coordinate shared REST weight across local processes
curl -X POST http://127.0.0.1:18791/v1/budget/acquire \
  -H "Content-Type: application/json" \
  -d '{"weight":20,"priority":2,"reserve_weight":0}'
curl http://127.0.0.1:18791/v1/budget/status
```

### Python (WebSocket fanout)

Send one JSON subscribe message after connecting to `ws://127.0.0.1:18792/stream` (or send a newline-terminated JSON line on `--uds`):

```python
import asyncio
import json
import websockets

async def main():
    async with websockets.connect("ws://127.0.0.1:18792/stream") as ws:
        await ws.send(json.dumps({
            "op": "subscribe",
            "venue": "hyperliquid",
            "channels": ["bbo", "trades"],
            "coins": ["BTC", "ETH"],
        }))
        async for raw in ws:
            msg = json.loads(raw)
            if "dropped_n" in msg:
                print(f"lagged: dropped {msg['dropped_n']} frames")
                continue
            print(msg["venue"], msg["channel"], msg["coin"], msg["recv_ts"])

asyncio.run(main())
```

## FAQ

**Does `tickflume` bypass or increase exchange rate limits?**
No. It only distributes a single IP's official connection and rate-limit quota across local processes; it is not a tool for increasing or bypassing those limits.

**Can I submit orders or send authenticated/signed requests through `tickflume`?**
No. `tickflume` connects only to public market-data endpoints (plus optional read-only Hyperliquid user state streams when `--user` is set). Config validation rejects URLs containing credentials, query tokens, or private account paths, and no order placement or signing code exists in this crate.

**What is `/v1/budget` used for?**
It lets multiple processes running on the same IP share one 60-second upstream REST weight budget with priority tiers (`0..=4`) and synchronized `429` backoff, rather than each process independently exhausting the IP's quota.

**Why do `--http` and `--stream-ws` reject non-loopback addresses?**
`tickflume` has no built-in authentication or TLS, so both listeners bind only to `127.0.0.1` by design.

**How does `tickflume` recover if the host crashes mid-recording?**
Frames are flushed to `<rec_root>/<venue>/YYYYMMDD.jsonl.zst` every 200 rows or 5 seconds under an exclusive lock. On the next flush after a crash, any truncated or zero-padded trailing frame is moved to `YYYYMMDD.incomplete.<timestamp>` so the main `.jsonl.zst` archive stays readable.

## License

Dual-licensed under either of:

- MIT License ([LICENSE-MIT](LICENSE-MIT))
- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))

at your option.

## Related

- [hypersluice](https://github.com/yossy1zip/hypersluice) — Local HTTP sluice for Hyperliquid's read-only `/info` API with priority lanes, coalescing, caching, and a closed-candle store (pairs directly with `tickflume`'s `hl_info_url` option).
