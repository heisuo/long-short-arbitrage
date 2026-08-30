#[cfg(unix)]
#[tokio::main]
async fn main() {
    use market_engine::server::{EvaluationMode, ServerConfig};

    let mut config = ServerConfig::default();
    if let Some(path) = std::env::var_os("MARKET_ENGINE_SOCKET_PATH") {
        config.socket_path = path.into();
    }
    if let Ok(raw) = std::env::var("MARKET_ENGINE_EVALUATION_MODE") {
        match EvaluationMode::parse(&raw) {
            Ok(mode) => config.evaluation_mode = mode,
            Err(error) => {
                eprintln!("invalid MARKET_ENGINE_EVALUATION_MODE={raw:?}: {error}");
                std::process::exit(2);
            }
        }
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
