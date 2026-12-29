//! The relay as a program. It listens at `RELAY_ADDRESS` (`0.0.0.0:8788` when unset) and speaks plain
//! WebSocket: what it carries is TLS between the two machines already, and a gateway in front of it gives the
//! relay itself a certificate.

use std::time::Duration;

use alwith_runtime_ws::acp::ACP_KEEPALIVE;
use alwith_runtime_ws::relay::relay_router;

/// A machine that stands here says so every keepalive.
const SILENT: Duration = ACP_KEEPALIVE.saturating_mul(3);

#[tokio::main]
async fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let address = std::env::var("RELAY_ADDRESS").unwrap_or_else(|_| "0.0.0.0:8788".into());
    let listener = tokio::net::TcpListener::bind(&address).await.unwrap_or_else(|error| panic!("{address}: {error}"));
    log::info!("relay at {address}");
    axum::serve(listener, relay_router(SILENT))
        .with_graceful_shutdown(async { drop(tokio::signal::ctrl_c().await) })
        .await
        .expect("serve");
}
