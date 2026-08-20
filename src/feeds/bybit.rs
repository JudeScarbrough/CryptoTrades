use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::feeds::ws_util::{
    next_message_idle, run_with_reconnect, shared_write, spawn_text_pinger, SessionError,
    IDLE_TIMEOUT,
};
use crate::hub::{signed_qty, Hub};

/// Bybit publicTrade + orderbook.1 (10ms L1, fastest public BBO).
pub async fn run_spot(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("bybit_spot", move || {
        let hub = hub.clone();
        async move {
            session(
                &hub,
                "wss://stream.bybit.com/v5/public/spot",
                "spot",
                "bybit_spot",
            )
            .await
        }
    })
    .await;
}

pub async fn run_perp(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("bybit_perp", move || {
        let hub = hub.clone();
        async move {
            session(
                &hub,
                "wss://stream.bybit.com/v5/public/linear",
                "perps",
                "bybit_perp",
            )
            .await
        }
    })
    .await;
}

async fn session(
    hub: &Arc<Hub>,
    url: &str,
    market: &'static str,
    name: &str,
) -> Result<(), SessionError> {
    let (ws, _) = connect_async(url).await?;
    tracing::info!("[{name}] connected");

    let (write, mut read) = ws.split();
    let write = shared_write(write);
    let sub = r#"{"op":"subscribe","args":["publicTrade.BTCUSDT","orderbook.1.BTCUSDT"]}"#;
    write
        .lock()
        .await
        .send(Message::Text(sub.into()))
        .await?;
    spawn_text_pinger(Arc::clone(&write), Duration::from_secs(20), r#"{"op":"ping"}"#);

    // Local L1 for orderbook.1 deltas.
    let mut best_bid: Option<f64> = None;
    let mut best_ask: Option<f64> = None;

    loop {
        let Some(msg) = next_message_idle(&write, &mut read, IDLE_TIMEOUT).await? else {
            break;
        };
        let Message::Text(text) = msg else { continue };
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            SessionError::Ws(tokio_tungstenite::tungstenite::Error::Io(
                std::io::Error::new(std::io::ErrorKind::InvalidData, e),
            ))
        })?;
        if v["op"].as_str() == Some("pong") {
            continue;
        }
        let topic = v["topic"].as_str().unwrap_or("");
        if topic.starts_with("publicTrade.") {
            if let Some(data) = v["data"].as_array() {
                for item in data {
                    let qty = item["v"].as_str().and_then(|s| s.parse::<f64>().ok());
                    let side = item["S"].as_str();
                    if let (Some(qty), Some(side)) = (qty, side) {
                        hub.trade(
                            "bybit",
                            market,
                            signed_qty(qty, side.eq_ignore_ascii_case("buy")),
                        );
                    }
                }
            }
        } else if topic.starts_with("orderbook.1.") {
            let data = &v["data"];
            let msg_type = v["type"].as_str().unwrap_or("");
            if msg_type == "snapshot" {
                best_bid = None;
                best_ask = None;
            }
            if let Some(bids) = data["b"].as_array() {
                if let Some(level) = bids.first() {
                    if let Some(px) = level.get(0).and_then(|p| p.as_str()).and_then(|s| s.parse().ok())
                    {
                        let sz = level
                            .get(1)
                            .and_then(|p| p.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0);
                        if sz == 0.0 {
                            best_bid = None;
                        } else {
                            best_bid = Some(px);
                        }
                    }
                }
            }
            if let Some(asks) = data["a"].as_array() {
                if let Some(level) = asks.first() {
                    if let Some(px) = level.get(0).and_then(|p| p.as_str()).and_then(|s| s.parse().ok())
                    {
                        let sz = level
                            .get(1)
                            .and_then(|p| p.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0);
                        if sz == 0.0 {
                            best_ask = None;
                        } else {
                            best_ask = Some(px);
                        }
                    }
                }
            }
            if let (Some(bid), Some(ask)) = (best_bid, best_ask) {
                hub.book("bybit", market, bid, ask);
            }
        }
    }
    Ok(())
}
