#[cfg(unix)]
#[tokio::main]
async fn main() {
    let mut config = market_engine::server::ServerConfig::default();
    if let Some(path) = std::env::var_os("MARKET_ENGINE_SOCKET_PATH") {
        config.socket_path = path.into();
    }
    if let Err(error) = market_engine::server::run(config).await {
        eprintln!("market-engine stopped: {error}");
        std::process::exit(1);
    }
}

#[cfg(not(unix))]
fn main() {
    eprintln!("market-engine requires Unix domain sockets");
    std::process::exit(1);
}
