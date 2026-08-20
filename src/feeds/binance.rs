use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::feeds::ws_util::{
    next_message_idle, run_with_reconnect, shared_write, spawn_protocol_pinger, SessionError,
    IDLE_TIMEOUT,
};
use crate::hub::{signed_qty, Hub};

/// Binance spot: aggTrade + bookTicker (fastest L1).
pub async fn run_spot(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("binance_spot", move || {
        let hub = hub.clone();
        async move {
            session(
                &hub,
                "wss://data-stream.binance.vision/stream?streams=btcusdt@aggTrade/btcusdt@bookTicker",
                "spot",
                "binance_spot",
            )
            .await
        }
    })
    .await;
}

/// Binance USDS-M perp: aggTrade + bookTicker.
pub async fn run_perp(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("binance_perp", move || {
        let hub = hub.clone();
        async move {
            session(
                &hub,
                "wss://fstream.binance.com/stream?streams=btcusdt@aggTrade/btcusdt@bookTicker",
                "perps",
                "binance_perp",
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
        let stream = v["stream"].as_str().unwrap_or("");
        let data = if v.get("data").is_some() {
            &v["data"]
        } else {
            &v
        };

        if stream.ends_with("@aggTrade") || data.get("e").and_then(|e| e.as_str()) == Some("aggTrade")
        {
            let qty = data["q"].as_str().and_then(|s| s.parse::<f64>().ok());
            let is_maker = data["m"].as_bool();
            if let (Some(qty), Some(is_maker)) = (qty, is_maker) {
                hub.trade("binance", market, signed_qty(qty, !is_maker));
            }
        } else if stream.ends_with("@bookTicker")
            || data.get("u").is_some() && data.get("b").is_some() && data.get("a").is_some()
        {
            let bid = data["b"].as_str().and_then(|s| s.parse::<f64>().ok());
            let ask = data["a"].as_str().and_then(|s| s.parse::<f64>().ok());
            if let (Some(bid), Some(ask)) = (bid, ask) {
                hub.book("binance", market, bid, ask);
            }
        }
    }
    Ok(())
}
