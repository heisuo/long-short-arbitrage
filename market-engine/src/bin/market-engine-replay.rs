#[cfg(unix)]
use std::{env, path::PathBuf};

#[cfg(unix)]
fn argument(name: &str) -> Result<String, String> {
    let mut values = env::args().skip(1);
    while let Some(value) = values.next() {
        if value == name {
            return values
                .next()
                .ok_or_else(|| format!("missing value for {name}"));
        }
    }
    Err(format!("missing required argument {name}"))
}

#[cfg(unix)]
#[tokio::main]
async fn main() {
    let result = async {
        let snapshot = PathBuf::from(argument("--snapshot")?);
        let fixture = PathBuf::from(argument("--fixture")?);
        let speed = argument("--speed")?;
        let report = market_engine::server::run_offline_replay(&snapshot, &fixture, &speed, 16_384)
            .await
            .map_err(|error| error.to_string())?;
        serde_json::to_string(&report).map_err(|error| error.to_string())
    }
    .await;
    match result {
        Ok(output) => println!("{output}"),
        Err(error) => {
            eprintln!("market-engine replay failed: {error}");
            std::process::exit(2);
        }
    }
}

#[cfg(not(unix))]
fn main() {
    eprintln!("market-engine replay requires Unix");
    std::process::exit(2);
}
