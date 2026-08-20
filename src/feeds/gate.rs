use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::feeds::ws_util::{
    next_message_idle, run_with_reconnect, shared_write, spawn_protocol_pinger,
    spawn_text_pinger_dyn, SessionError, IDLE_TIMEOUT,
};
use crate::hub::Hub;

const GATE_CONTRACT_BTC: f64 = 0.0001;

fn gate_ping_payload() -> String {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    format!(r#"{{"time":{t},"channel":"futures.ping"}}"#)
}

fn parse_gate_side(side: Option<&Value>) -> Option<f64> {
    let arr = side?.as_array()?;
    let lvl = arr.first()?;
    if let Some(p) = lvl.get("p").and_then(|x| x.as_str()) {
        return p.parse().ok();
    }
    if let Some(p) = lvl.get(0).and_then(|x| x.as_str()) {
        return p.parse().ok();
    }
    lvl.get(0).and_then(|x| x.as_f64())
}

/// Gate USDT-M futures: trades + order_book L1 interval=0 (every change).
pub async fn run(hub: Arc<Hub>) {
    let hub = hub.clone();
    run_with_reconnect("gate_perp", move || {
        let hub = hub.clone();
        async move { session(&hub).await }
    })
    .await;
}

async fn session(hub: &Arc<Hub>) -> Result<(), SessionError> {
    let url = "wss://fx-ws.gateio.ws/v4/ws/usdt";
    let (ws, _) = connect_async(url).await?;
    tracing::info!("[gate_perp] connected");

    let (write, mut read) = ws.split();
    let write = shared_write(write);
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let sub_trades = format!(
        r#"{{"time":{t},"channel":"futures.trades","event":"subscribe","payload":["BTC_USDT"]}}"#
    );
    let sub_book = format!(
        r#"{{"time":{t},"channel":"futures.order_book","event":"subscribe","payload":["BTC_USDT","1","0"]}}"#
    );
    {
        let mut w = write.lock().await;
        w.send(Message::Text(sub_trades.into())).await?;
        w.send(Message::Text(sub_book.into())).await?;
    }
    spawn_text_pinger_dyn(Arc::clone(&write), Duration::from_secs(20), gate_ping_payload);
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
        let channel = v["channel"].as_str().unwrap_or("");
        if channel == "futures.pong" {
            continue;
        }
        if channel == "futures.trades" && v["event"].as_str() == Some("update") {
            if let Some(items) = v["result"].as_array() {
                for item in items {
                    if let Some(size) = item["size"].as_i64().map(|s| s as f64) {
                        hub.trade("gate", "perps", size * GATE_CONTRACT_BTC);
                    }
                }
            }
        } else if channel == "futures.order_book" {
            let result = &v["result"];
            let bid = parse_gate_side(result.get("bids"));
            let ask = parse_gate_side(result.get("asks"));
            if let (Some(bid), Some(ask)) = (bid, ask) {
                hub.book("gate", "perps", bid, ask);
            }
        }
    }
    Ok(())
}
