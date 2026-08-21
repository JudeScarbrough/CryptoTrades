use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;

use crate::hub::Hub;

/// If `text` is an app-level ping, return the pong payload to send back.
/// Supports plain `"ping"` and JSON `{"type":"ping", ...}` (other fields echoed).
fn app_pong(text: &str) -> Option<String> {
    let t = text.trim();
    if t.eq_ignore_ascii_case("ping") {
        return Some("pong".to_string());
    }
    let mut v: Value = serde_json::from_str(t).ok()?;
    if v.get("type").and_then(|x| x.as_str()) != Some("ping") {
        return None;
    }
    v["type"] = json!("pong");
    Some(v.to_string())
}

/// Accept clients and forward every hub event as a text WebSocket frame.
pub async fn run_client_server(
    bind: &str,
    hub: Arc<Hub>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!("client websocket listening on ws://{bind}");

    loop {
        let (stream, addr) = listener.accept().await?;
        let mut rx = hub.subscribe();
        tracing::info!("client connected from {addr}");
        tokio::spawn(async move {
            let ws = match tokio_tungstenite::accept_async(stream).await {
                Ok(ws) => ws,
                Err(e) => {
                    tracing::warn!("client ws handshake failed: {e}");
                    return;
                }
            };
            let (mut sink, mut stream) = ws.split();
            loop {
                tokio::select! {
                    msg = rx.recv() => {
                        match msg {
                            Ok(text) => {
                                if sink.send(Message::Text((&*text).into())).await.is_err() {
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(n)) => {
                                tracing::warn!("client {addr} lagged, skipped {n} messages");
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    incoming = stream.next() => {
                        match incoming {
                            Some(Ok(Message::Ping(data))) => {
                                if sink.send(Message::Pong(data)).await.is_err() {
                                    break;
                                }
                            }
                            Some(Ok(Message::Text(text))) => {
                                if let Some(pong) = app_pong(&text) {
                                    if sink.send(Message::Text(pong.into())).await.is_err() {
                                        break;
                                    }
                                }
                            }
                            Some(Ok(Message::Close(_))) | None => break,
                            Some(Ok(_)) => {}
                            Some(Err(_)) => break,
                        }
                    }
                }
            }
            tracing::info!("client disconnected from {addr}");
        });
    }
}
