//! Durable consumption: a named Reader owns an independent cursor on the Riverbed.

use std::env;
use whitewater::{Client, ReaderStart};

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
    let mut reader = shop
        .create_reader("orders")?
        .reader_id("audit")
        .reader_start_point(ReaderStart::Beginning)
        .max_page_size(64)
        .open()
        .await?;

    let page = reader.fetch(16).await?;
    for msg in &page.records {
        println!("{:?}", msg.value);
    }
    reader.ack().await?;
    reader.close().await?;
    Ok(())
}
