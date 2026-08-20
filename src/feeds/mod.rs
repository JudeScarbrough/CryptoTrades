pub mod binance;
pub mod bitget;
pub mod bybit;
pub mod gate;
pub mod kucoin;
pub mod okx;
pub mod ws_util;

use std::sync::Arc;

use crate::hub::Hub;

pub fn spawn_all(hub: Arc<Hub>) {
    tokio::spawn(binance::run_spot(Arc::clone(&hub)));
    tokio::spawn(binance::run_perp(Arc::clone(&hub)));
    tokio::spawn(bybit::run_spot(Arc::clone(&hub)));
    tokio::spawn(bybit::run_perp(Arc::clone(&hub)));
    tokio::spawn(okx::run(Arc::clone(&hub)));
    tokio::spawn(bitget::run(Arc::clone(&hub)));
    tokio::spawn(gate::run(Arc::clone(&hub)));
    tokio::spawn(kucoin::run_spot(Arc::clone(&hub)));
    tokio::spawn(kucoin::run_futures(Arc::clone(&hub)));
}
