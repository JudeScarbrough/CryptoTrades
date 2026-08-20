use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::feeds::ws_util::{
    next_message_idle, run_with_reconnect, shared_write, SessionError, IDLE_TIMEOUT,
};
use crate::hub::{signed_qty, Hub};

const KUCOIN_FUTURES_CONTRACT_BTC: f64 = 0.001;

/// KuCoin UTA trade + ticker (BBO) on x-push.
pub async fn run_spot(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("kucoin_spot", move || {
        let hub = hub.clone();
        async move {
            session(
                &hub,
                "wss://x-push-spot.kucoin.com",
                "kucoin_spot",
                "SPOT",
                "spot",
                "BTC-USDT",
                1.0,
            )
            .await
        }
    })
    .await;
}

pub async fn run_futures(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("kucoin_futures", move || {
        let hub = hub.clone();
        async move {
            session(
                &hub,
                "wss://x-push-futures.kucoin.com",
                "kucoin_futures",
                "FUTURES",
                "perps",
                "XBTUSDTM",
                KUCOIN_FUTURES_CONTRACT_BTC,
            )
            .await
        }
    })
    .await;
}

async fn session(
    hub: &Arc<Hub>,
    url: &str,
    name: &str,
    trade_type: &str,
    market: &'static str,
    symbol: &str,
    qty_scale: f64,
) -> Result<(), SessionError> {
    let (ws, _) = connect_async(url).await?;
    tracing::info!("[{name}] connected");

    let (write, mut read) = ws.split();
    let write = shared_write(write);

    for channel in ["trade", "ticker"] {
        let sub = json!({
            "id": channel,
            "action": "SUBSCRIBE",
            "channel": channel,
            "tradeType": trade_type,
            "symbol": symbol,
        });
        write
            .lock()
            .await
            .send(Message::Text(sub.to_string().into()))
            .await?;
    }

    let mut ping_started = false;

    loop {
        let Some(msg) = next_message_idle(&write, &mut read, IDLE_TIMEOUT).await? else {
            break;
        };
        let text = match msg {
            Message::Text(t) => t.to_string(),
            Message::Binary(b) => std::str::from_utf8(&b)
                .map_err(|e| {
                    SessionError::Ws(tokio_tungstenite::tungstenite::Error::Io(
                        std::io::Error::new(std::io::ErrorKind::InvalidData, e),
                    ))
                })?
                .to_string(),
            _ => continue,
        };
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            SessionError::Ws(tokio_tungstenite::tungstenite::Error::Io(
                std::io::Error::new(std::io::ErrorKind::InvalidData, e),
            ))
        })?;

        if !ping_started
            && (v["message"].as_str() == Some("welcome") || v["data"].as_str() == Some("welcome"))
        {
            let ping_ms = v["pingInterval"].as_u64().unwrap_or(18_000);
            tracing::info!("[{name}] welcome, ping every {ping_ms}ms");
            let ping_secs = (ping_ms / 1000).max(1);
            let ping_write = Arc::clone(&write);
            tokio::spawn(async move {
                let mut iv = tokio::time::interval(Duration::from_secs(ping_secs));
                iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    iv.tick().await;
                    let ping = json!({"id": "ping", "type": "ping"});
                    if ping_write
                        .lock()
                        .await
                        .send(Message::Text(ping.to_string().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
            ping_started = true;
            continue;
        }

        if v["type"].as_str() == Some("pong") || v["result"].as_bool() == Some(true) {
            continue;
        }

        let t = v["T"].as_str().unwrap_or("");
        let d = &v["d"];
        if t.starts_with("trade.") {
            let qty = d["q"].as_str().and_then(|s| s.parse::<f64>().ok());
            let side = d["S"].as_str();
            if let (Some(qty), Some(side)) = (qty, side) {
                hub.trade(
                    "kucoin",
                    market,
                    signed_qty(qty * qty_scale, side.eq_ignore_ascii_case("buy")),
                );
            }
        } else if t.starts_with("ticker.") {
            // UTA ticker BBO fields vary: BP/AP, bestBid/bestAsk, bidPrice/askPrice.
            let bid = parse_px(d, &["BP", "bestBid", "bestBidPrice", "bidPrice", "b"]);
            let ask = parse_px(d, &["AP", "bestAsk", "bestAskPrice", "askPrice", "a"]);
            if let (Some(bid), Some(ask)) = (bid, ask) {
                hub.book("kucoin", market, bid, ask);
            }
        }
    }
    Ok(())
}

fn parse_px(d: &Value, keys: &[&str]) -> Option<f64> {
    for k in keys {
        if let Some(v) = d.get(*k) {
            if let Some(s) = v.as_str() {
                if let Ok(px) = s.parse::<f64>() {
                    return Some(px);
                }
            }
            if let Some(px) = v.as_f64() {
                return Some(px);
            }
        }
    }
    None
}
