# Spot L1 book WebSocket server

Streams **spot** best bid/ask updates from connected exchanges to WebSocket
clients. No trades. No timestamps in the payload.

## Client payload

```json
{"exch":"binance","bid":65000.1,"ask":65000.2}
```

- `exch` — `binance` | `bybit` | `okx` | `bitget` | `kucoin`
- `bid` / `ask` — best prices

## Latency ping

Client → server:

```json
{"type":"ping","t":1710000000123}
```

Server replies immediately (other fields echoed):

```json
{"type":"pong","t":1710000000123}
```

Plain text `ping` → `pong` also works. Use RTT = local_now − `t` (or wall time around send/receive).

## Feeds (spot only)

| Exchange | L1 stream |
|----------|-----------|
| Binance | `bookTicker` |
| Bybit | `orderbook.1` |
| OKX | `bbo-tbt` |
| Bitget | `books1` |
| KuCoin | UTA `ticker` BBO |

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

## Record client

From the parent `taker` tree (or copy `record.py` next to the binary):

```bash
pip install websockets
python record.py
```

Connects to the server and appends under `server_data/{exch}_book.jsonl`
(local receive time stamped by the recorder). Files flush every 30 seconds.
