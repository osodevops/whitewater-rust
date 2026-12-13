//! Two programmatic surfaces for resource management: WCL and typed commands.

use serde_json::json;
use std::env;
use whitewater::Client;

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

    client
        .wcl(
            "CREATE DOMAIN ops;              CREATE FEED ops.audit;              CREATE READER ops.audit.tail FROM ops.audit START AT BEGINNING;",
        )
        .await?;

    let results = client
        .commands(vec![json!({ "command": "show", "kind": "feeds" })])
        .await?;
    println!("executed {} commands", results.len());
    Ok(())
}
