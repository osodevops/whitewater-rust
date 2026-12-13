//! Cooperative consumption: Subscription members claim work under epoch-fenced leases.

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

    let demo = client.create_domain("demo").await?;
    demo.create_feed("work").await?;
    demo.create_subscription("audit", "work", Some(ReaderStart::Beginning))
        .await?;

    let member = demo.member("audit").await?;
    println!("joined member {}", member.member_id());
    Ok(())
}
