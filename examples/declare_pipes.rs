//! Managed Pipes: declare forward, enrich, and rolling-window Pipes.

use std::env;
use whitewater::{Client, ReaderStart, Scoped};

#[tokio::main]
async fn main() -> Result<(), whitewater::SdkError> {
    let bases = env::var("WHITEWATER_ENDPOINTS")
        .unwrap_or_else(|_| {
            "http://localhost:7371,http://localhost:7372,http://localhost:7373".to_owned()
        })
        .split(',')
        .map(|b| b.trim().to_owned())
        .collect::<Vec<_>>();
    let api_key = env::var("WHITEWATER_API_KEY")
        .unwrap_or_else(|_| "whitewater-local-development-admin-key".to_owned());
    let client = Client::http(bases, api_key)?;

    let ops = client.create_domain("ops").await?;
    ops.create_feed("orders").await?;
    ops.create_feed("relayed").await?;
    ops.create_subscription("sub", "orders", Some(ReaderStart::Beginning))
        .await?;
    ops.define_forward_pipe("relay", "sub", Scoped::rel("relayed"))
        .await?;
    println!("declared pipe ops.relay");
    Ok(())
}
