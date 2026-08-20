mod feeds;
mod hub;
mod publisher;

use std::sync::Arc;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let bind = std::env::var("BIND").unwrap_or_else(|_| "0.0.0.0:8765".to_string());
    // Large buffer: many venues push trades + L1 books at high rate.
    let hub = Arc::new(hub::Hub::new(65_536));

    feeds::spawn_all(Arc::clone(&hub));

    if let Err(e) = publisher::run_client_server(&bind, hub).await {
        tracing::error!("server error: {e}");
    }
}
