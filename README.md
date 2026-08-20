# Trade + L1 book WebSocket server

Streams **every** BTC trade and best bid/ask update from connected exchanges to
WebSocket clients. Each outbound message carries **only** this server's receive
timestamp (no exchange timestamps).

## Client payload

Trade:

```json
{"timestamp":1710000000123,"exch":"binance","market":"spot","type":"trade","value":0.12}
```

Book (L1):

```json
{"timestamp":1710000000124,"exch":"binance","market":"perps","type":"book","value":{"bid":65000.1,"ask":65000.2}}
```

- `timestamp` — server wall-clock ms since epoch when the event was handled
- `exch` — `binance` | `bybit` | `okx` | `gate` | `bitget` | `kucoin`
- `market` — `spot` | `perps`
- `type` — `trade` | `book`
- `value` — signed BTC size for trades (buy +, sell −), or `{bid, ask}` prices for books

## Feeds

| Exchange | Markets | Trade stream | L1 book stream |
|----------|---------|--------------|----------------|
| Binance | spot, perps | `aggTrade` | `bookTicker` |
| Bybit | spot, perps | `publicTrade` | `orderbook.1` |
| OKX | spot, perps | `trades` | `bbo-tbt` |
| Bitget | spot, perps | `publicTrade` | `books1` |
| Gate | perps only | `futures.trades` | `futures.order_book` L1 `interval=0` |
| KuCoin | spot, perps | UTA `trade` | UTA `ticker` BBO |

## Run

```bash
cd rust_server
cargo run --release
```

```
ws://<host>:8765
```

Override bind: `BIND=127.0.0.1:8765 cargo run --release`

### AWS EC2

1. `cd rust_server && cargo build --release`
2. `cargo run --release` (listens on `0.0.0.0:8765` by default)
3. Security group: inbound TCP **8765**
4. Connect: `ws://<ec2-public-ip>:8765`

For production, terminate TLS (WSS) in front with nginx/Caddy.
