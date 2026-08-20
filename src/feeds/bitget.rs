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

/// Bitget publicTrade + books1 (1ms L1) for spot and usdt-futures.
pub async fn run(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("bitget", move || {
        let hub = hub.clone();
        async move { session(&hub).await }
    })
    .await;
}

async fn session(hub: &Arc<Hub>) -> Result<(), SessionError> {
    let url = "wss://ws.bitget.com/v3/ws/public";
    let (ws, _) = connect_async(url).await?;
    tracing::info!("[bitget] connected");

    let (write, mut read) = ws.split();
    let write = shared_write(write);
    let sub = r#"{"op":"subscribe","args":[
        {"instType":"spot","topic":"publicTrade","symbol":"BTCUSDT"},
        {"instType":"usdt-futures","topic":"publicTrade","symbol":"BTCUSDT"},
        {"instType":"spot","topic":"books1","symbol":"BTCUSDT"},
        {"instType":"usdt-futures","topic":"books1","symbol":"BTCUSDT"}
    ]}"#;
    write
        .lock()
        .await
        .send(Message::Text(sub.into()))
        .await?;
    spawn_text_pinger(Arc::clone(&write), Duration::from_secs(20), "ping");

    // books1 can update one side at a time.
    let mut spot_bbo = [None, None];
    let mut perp_bbo = [None, None];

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
        let inst = v["arg"]["instType"].as_str().unwrap_or("");
        let market = match inst {
            "spot" => "spot",
            "usdt-futures" => "perps",
            _ => continue,
        };
        let topic = v["arg"]["topic"].as_str().unwrap_or("");
        let Some(data) = v["data"].as_array() else {
            continue;
        };

        if topic == "publicTrade" {
            for item in data {
                let qty = item["v"].as_str().and_then(|s| s.parse::<f64>().ok());
                let side = item["S"].as_str();
                if let (Some(qty), Some(side)) = (qty, side) {
                    hub.trade(
                        "bitget",
                        market,
                        signed_qty(qty, side.eq_ignore_ascii_case("buy")),
                    );
                }
            }
        } else if topic == "books1" {
            let bbo = if market == "spot" {
                &mut spot_bbo
            } else {
                &mut perp_bbo
            };
            for item in data {
                if let Some(bids) = item["b"].as_array() {
                    if let Some(lvl) = bids.first() {
                        if let Some(px) = lvl.get(0).and_then(|p| p.as_str()).and_then(|s| s.parse().ok())
                        {
                            bbo[0] = Some(px);
                        }
                    }
                }
                if let Some(asks) = item["a"].as_array() {
                    if let Some(lvl) = asks.first() {
                        if let Some(px) = lvl.get(0).and_then(|p| p.as_str()).and_then(|s| s.parse().ok())
                        {
                            bbo[1] = Some(px);
                        }
                    }
                }
                if let (Some(bid), Some(ask)) = (bbo[0], bbo[1]) {
                    hub.book("bitget", market, bid, ask);
                }
            }
        }
    }
    Ok(())
}
