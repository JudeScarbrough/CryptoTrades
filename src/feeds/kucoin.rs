use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::feeds::ws_util::{
    next_message_idle, run_with_reconnect, shared_write, SessionError, IDLE_TIMEOUT,
};
use crate::hub::Hub;

/// KuCoin spot UTA ticker BBO.
pub async fn run_spot(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("kucoin_spot", move || {
        let hub = hub.clone();
        async move { session(&hub).await }
    })
    .await;
}

async fn session(hub: &Arc<Hub>) -> Result<(), SessionError> {
    let url = "wss://x-push-spot.kucoin.com";
    let (ws, _) = connect_async(url).await?;
    tracing::info!("[kucoin_spot] connected");

    let (write, mut read) = ws.split();
    let write = shared_write(write);

    let sub = json!({
        "id": "ticker",
        "action": "SUBSCRIBE",
        "channel": "ticker",
        "tradeType": "SPOT",
        "symbol": "BTC-USDT",
    });
    write
        .lock()
        .await
        .send(Message::Text(sub.to_string().into()))
        .await?;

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
            tracing::info!("[kucoin_spot] welcome, ping every {ping_ms}ms");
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
        if !t.starts_with("ticker.") {
            continue;
        }
        let d = &v["d"];
        let bid = parse_px(d, &["BP", "bestBid", "bestBidPrice", "bidPrice", "b"]);
        let ask = parse_px(d, &["AP", "bestAsk", "bestAskPrice", "askPrice", "a"]);
        if let (Some(bid), Some(ask)) = (bid, ask) {
            hub.book("kucoin", bid, ask);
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
