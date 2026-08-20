#[tokio::test]
async fn kucoin_spot_receives_trade() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{connect_async, tungstenite::Message};

    mod ws_util {
        include!("../src/feeds/ws_util.rs");
    }

    let url = "wss://x-push-spot.kucoin.com";
    let (ws, _) = connect_async(url).await.expect("connect");
    let (write, mut read) = ws.split();
    let write = ws_util::shared_write(write);
    let sub = r#"{"id":"1","action":"SUBSCRIBE","channel":"trade","tradeType":"SPOT","symbol":"BTC-USDT"}"#;
    write
        .lock()
        .await
        .send(Message::Text(sub.into()))
        .await
        .expect("sub");
    for _ in 0..10 {
        let msg = ws_util::next_message(&write, &mut read)
            .await
            .expect("read")
            .expect("frame");
        let text = match msg {
            Message::Text(t) => t.to_string(),
            Message::Binary(b) => String::from_utf8(b.to_vec()).expect("utf8"),
            _ => continue,
        };
        if text.contains("trade.SPOT") {
            return;
        }
    }
    panic!("no kucoin trade in 10 messages");
}
