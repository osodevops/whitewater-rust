//! Ephemeral tail fetch against a live Feed.

use std::env;
use whitewater::{Client, TemporaryFetch};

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

    let shop = client.create_domain("shop").await?;
    shop.create_feed("orders").await?;
    let page = shop
        .temporary_fetch(
            "orders",
            TemporaryFetch {
                limit: 32,
                tail: true,
                wait_ms: Some(1_000),
                ..TemporaryFetch::default()
            },
        )
        .await?;
    println!("fetched {} records", page.records.len());
    Ok(())
}
