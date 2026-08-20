use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message;

pub type WsWrite = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    Message,
>;
pub type WsRead = futures_util::stream::SplitStream<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
>;

/// Default: reconnect if no frame received within this window.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(90);

/// Exponential backoff for reconnects (1s → 60s cap).
pub struct ReconnectBackoff {
    delay: Duration,
}

impl ReconnectBackoff {
    pub fn new() -> Self {
        Self {
            delay: Duration::from_secs(1),
        }
    }

    pub fn reset(&mut self) {
        self.delay = Duration::from_secs(1);
    }

    pub async fn wait(&mut self) {
        tokio::time::sleep(self.delay).await;
        self.delay = (self.delay * 2).min(Duration::from_secs(60));
    }
}

impl Default for ReconnectBackoff {
    fn default() -> Self {
        Self::new()
    }
}

/// Run a feed session in a reconnect loop with exponential backoff.
/// Backoff resets if a session stayed up for at least 30 seconds.
pub async fn run_with_reconnect<F, Fut, E>(name: &str, mut session: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), E>>,
    E: std::fmt::Display,
{
    let mut backoff = ReconnectBackoff::new();
    loop {
        let started = Instant::now();
        match session().await {
            Ok(()) => tracing::warn!("[{name}] connection closed, reconnecting…"),
            Err(e) => tracing::warn!("[{name}] {e}, reconnecting…"),
        }
        if started.elapsed() >= Duration::from_secs(30) {
            backoff.reset();
        }
        backoff.wait().await;
    }
}

/// Wrap a split sink so callers can auto-pong while reading.
pub fn shared_write(write: WsWrite) -> Arc<tokio::sync::Mutex<WsWrite>> {
    Arc::new(tokio::sync::Mutex::new(write))
}

/// Read next non-ping frame, auto-replying to protocol-level pings from the server.
pub async fn next_message(
    write: &Arc<tokio::sync::Mutex<WsWrite>>,
    read: &mut WsRead,
) -> Result<Option<Message>, tokio_tungstenite::tungstenite::Error> {
    loop {
        let Some(msg) = read.next().await else {
            return Ok(None);
        };
        match msg? {
            Message::Ping(data) => {
                write.lock().await.send(Message::Pong(data)).await?;
            }
            other => return Ok(Some(other)),
        }
    }
}

/// Read with idle timeout — forces reconnect on silent dead connections.
pub async fn next_message_idle(
    write: &Arc<tokio::sync::Mutex<WsWrite>>,
    read: &mut WsRead,
    idle: Duration,
) -> Result<Option<Message>, SessionError> {
    match tokio::time::timeout(idle, next_message(write, read)).await {
        Ok(Ok(msg)) => Ok(msg),
        Ok(Err(e)) => Err(SessionError::Ws(e)),
        Err(_) => Err(SessionError::IdleTimeout(idle)),
    }
}

#[derive(Debug)]
pub enum SessionError {
    Ws(tokio_tungstenite::tungstenite::Error),
    IdleTimeout(Duration),
}

impl std::fmt::Display for SessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ws(e) => write!(f, "{e}"),
            Self::IdleTimeout(d) => write!(f, "no message for {d:?}"),
        }
    }
}

impl std::error::Error for SessionError {}

impl From<tokio_tungstenite::tungstenite::Error> for SessionError {
    fn from(e: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::Ws(e)
    }
}

/// Periodic application-level text ping (Bybit, OKX, Bitget, MEXC, KuCoin).
pub fn spawn_text_pinger(write: Arc<tokio::sync::Mutex<WsWrite>>, interval: Duration, payload: &'static str) {
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(interval);
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            iv.tick().await;
            if write
                .lock()
                .await
                .send(Message::Text(payload.into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });
}

/// Periodic application-level text ping with dynamic payload (Gate futures.ping).
pub fn spawn_text_pinger_dyn<F>(write: Arc<tokio::sync::Mutex<WsWrite>>, interval: Duration, payload: F)
where
    F: Fn() -> String + Send + Sync + 'static,
{
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(interval);
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            iv.tick().await;
            if write
                .lock()
                .await
                .send(Message::Text(payload().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });
}

/// Outbound WebSocket protocol ping (Binance/Gate keepalive supplement).
pub fn spawn_protocol_pinger(write: Arc<tokio::sync::Mutex<WsWrite>>, interval: Duration) {
    tokio::spawn(async move {
        let mut iv = tokio::time::interval(interval);
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            iv.tick().await;
            if write
                .lock()
                .await
                .send(Message::Ping(Vec::new().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });
}
