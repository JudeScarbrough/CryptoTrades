use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::feeds::ws_util::{
    next_message_idle, run_with_reconnect, shared_write, spawn_text_pinger, SessionError,
    IDLE_TIMEOUT,
};
use crate::hub::Hub;

/// OKX spot bbo-tbt (tick-by-tick L1).
pub async fn run_spot(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("okx_spot", move || {
        let hub = hub.clone();
        async move { session(&hub).await }
    })
    .await;
}

async fn session(hub: &Arc<Hub>) -> Result<(), SessionError> {
    let url = "wss://ws.okx.com:8443/ws/v5/public";
    let (ws, _) = connect_async(url).await?;
    tracing::info!("[okx_spot] connected");

    let (write, mut read) = ws.split();
    let write = shared_write(write);
    let sub = r#"{"op":"subscribe","args":[{"channel":"bbo-tbt","instId":"BTC-USDT"}]}"#;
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
        if v["arg"]["channel"].as_str() != Some("bbo-tbt") {
            continue;
        }
        let Some(data) = v["data"].as_array() else {
            continue;
        };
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
                hub.book("okx", bid, ask);
            }
        }
    }
    Ok(())
}
