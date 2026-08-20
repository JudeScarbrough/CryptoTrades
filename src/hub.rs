use std::sync::Arc;

use serde_json::json;
use tokio::sync::broadcast;

/// Fan-out hub: each L1 book update is serialized once and broadcast to clients.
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

    /// Spot L1 book: exchange name + best bid/ask only.
    pub fn book(&self, exch: &str, bid: f64, ask: f64) {
        let text = json!({
            "exch": exch,
            "bid": bid,
            "ask": ask,
        })
        .to_string();
        let _ = self.tx.send(Arc::from(text));
    }
}
