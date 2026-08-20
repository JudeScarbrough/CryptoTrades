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

const OKX_PERP_DIVISOR: f64 = 100.0;

/// OKX trades + bbo-tbt (tick-by-tick L1) for spot and swap on one connection.
pub async fn run(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("okx", move || {
        let hub = hub.clone();
        async move { session(&hub).await }
    })
    .await;
}

async fn session(hub: &Arc<Hub>) -> Result<(), SessionError> {
    let url = "wss://ws.okx.com:8443/ws/v5/public";
    let (ws, _) = connect_async(url).await?;
    tracing::info!("[okx] connected");

    let (write, mut read) = ws.split();
    let write = shared_write(write);
    let sub = r#"{"op":"subscribe","args":[
        {"channel":"trades","instId":"BTC-USDT"},
        {"channel":"trades","instId":"BTC-USDT-SWAP"},
        {"channel":"bbo-tbt","instId":"BTC-USDT"},
        {"channel":"bbo-tbt","instId":"BTC-USDT-SWAP"}
    ]}"#;
    write
        .lock()
        .await
        .send(Message::Text(sub.into()))
        .await?;
    spawn_text_pinger(Arc::clone(&write), Duration::from_secs(20), "ping");

    loop {
        let Some(msg) = next_message_idle(&write, &mut read, IDLE_TIMEOUT).await? else {
            break;
        };
        let Message::Text(text) = msg else { continue };
        if text == "pong" {
            continue;
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            SessionError::Ws(tokio_tungstenite::tungstenite::Error::Io(
                std::io::Error::new(std::io::ErrorKind::InvalidData, e),
            ))
        })?;
        let channel = v["arg"]["channel"].as_str().unwrap_or("");
        let inst = v["arg"]["instId"].as_str().unwrap_or("");
        let market = if inst.ends_with("-SWAP") {
            "perps"
        } else {
            "spot"
        };
        let Some(data) = v["data"].as_array() else {
            continue;
        };

        if channel == "trades" {
            for item in data {
                let raw = item["sz"].as_str().and_then(|s| s.parse::<f64>().ok());
                let side = item["side"].as_str();
                if let (Some(raw), Some(side)) = (raw, side) {
                    let qty = if market == "perps" {
                        raw / OKX_PERP_DIVISOR
                    } else {
                        raw
                    };
                    hub.trade("okx", market, signed_qty(qty, side == "buy"));
                }
            }
        } else if channel == "bbo-tbt" {
            for item in data {
                let bid = item["bids"]
                    .as_array()
                    .and_then(|a| a.first())
                    .and_then(|lvl| lvl.get(0))
                    .and_then(|p| p.as_str())
                    .and_then(|s| s.parse::<f64>().ok());
                let ask = item["asks"]
                    .as_array()
                    .and_then(|a| a.first())
                    .and_then(|lvl| lvl.get(0))
                    .and_then(|p| p.as_str())
                    .and_then(|s| s.parse::<f64>().ok());
                if let (Some(bid), Some(ask)) = (bid, ask) {
                    hub.book("okx", market, bid, ask);
                }
            }
        }
    }
    Ok(())
}
