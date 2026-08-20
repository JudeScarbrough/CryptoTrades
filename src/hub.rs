use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::json;
use tokio::sync::broadcast;

/// Fan-out hub: each upstream event is serialized once and broadcast to clients.
pub struct Hub {
    tx: broadcast::Sender<Arc<str>>,
}

impl Hub {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self { tx }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<str>> {
        self.tx.subscribe()
    }

    pub fn trade(&self, exch: &str, market: &str, signed_btc: f64) {
        self.emit(json!({
            "timestamp": now_ms(),
            "exch": exch,
            "market": market,
            "type": "trade",
            "value": signed_btc,
        }));
    }

    pub fn book(&self, exch: &str, market: &str, bid: f64, ask: f64) {
        self.emit(json!({
            "timestamp": now_ms(),
            "exch": exch,
            "market": market,
            "type": "book",
            "value": { "bid": bid, "ask": ask },
        }));
    }

    fn emit(&self, value: serde_json::Value) {
        let text = value.to_string();
        let _ = self.tx.send(Arc::from(text));
    }
}

#[inline]
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Apply taker side: buy adds qty, sell subtracts qty.
#[inline]
pub fn signed_qty(qty_btc: f64, is_buy: bool) -> f64 {
    if is_buy {
        qty_btc
    } else {
        -qty_btc
    }
}
