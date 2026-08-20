use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::feeds::ws_util::{
    next_message_idle, run_with_reconnect, shared_write, spawn_protocol_pinger, SessionError,
    IDLE_TIMEOUT,
};
use crate::hub::Hub;

/// Binance spot bookTicker (fastest L1).
pub async fn run_spot(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("binance_spot", move || {
        let hub = hub.clone();
        async move { session(&hub).await }
    })
    .await;
}

async fn session(hub: &Arc<Hub>) -> Result<(), SessionError> {
    let url = "wss://data-stream.binance.vision/ws/btcusdt@bookTicker";
    let (ws, _) = connect_async(url).await?;
    tracing::info!("[binance_spot] connected");

    let (write, mut read) = ws.split();
    let write = shared_write(write);
    spawn_protocol_pinger(Arc::clone(&write), Duration::from_secs(20));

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
        let data = if v.get("data").is_some() {
            &v["data"]
        } else {
            &v
        };
        let bid = data["b"].as_str().and_then(|s| s.parse::<f64>().ok());
        let ask = data["a"].as_str().and_then(|s| s.parse::<f64>().ok());
        if let (Some(bid), Some(ask)) = (bid, ask) {
            hub.book("binance", bid, ask);
        }
    }
    Ok(())
}
