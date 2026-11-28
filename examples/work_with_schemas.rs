//! End-to-end walkthrough of the Whitewater Schema Registry
//! (`whitewater.schema.registry`):
//!
//! - Associating JSON Schema, Avro, and Protobuf schemas with Feeds
//!   (key & message) and StateStores
//! - Automatic client-side validation on synchronous `append`,
//!   asynchronous `write`, and `StateStore::put_row` — showing where
//!   `SdkError::SchemaValidation` errors surface
//! - `BACKWARD`, `FORWARD`, and `FULL` schema evolution compatibility checks
//! - Sharing a schema across Feeds with read-only linked targets (`link_schema`)
//!
//! Run against a local Riverbed (ports 7371–7373):
//!
//!   WHITEWATER_ENDPOINTS=http://localhost:7371 cargo run --example work_with_schemas

use std::env;

use whitewater::{Client, SchemaCompatibility, SchemaTarget, SchemaType, SdkError, StateStoreSpec};

#[tokio::main]
async fn main() -> Result<(), SdkError> {
    let bases = env::var("WHITEWATER_ENDPOINTS")
        .unwrap_or_else(|_| {
            "http://localhost:7371,http://localhost:7372,http://localhost:7373".to_owned()
        })
        .split(',')
        .map(|base| base.trim().to_owned())
        .collect::<Vec<_>>();
    let api_key = env::var("WHITEWATER_API_KEY")
        .unwrap_or_else(|_| "whitewater-local-development-admin-key".to_owned());
    let client = Client::http(bases, api_key)?;

    let shop = client.create_domain("shop").await?;
    shop.create_feed("orders").await?;
    shop.create_feed("invoices").await?;
    let orders = shop.feed("orders")?;
    let customers = shop
        .define_state_store(StateStoreSpec::new("customers")?, None)
        .await?;

    // 1. Invalid schema definition is rejected immediately on registration
    if let Err(SdkError::SchemaValidation(violations)) = client
        .update_schema(
            "shop.orders",
            "{not-valid-json",
            SchemaTarget::Message,
            SchemaType::Json,
            None,
        )
        .await
    {
        println!("Caught invalid schema definition: {violations:?}");
    }

    // 2. Register JSON Schema on shop.orders (both Key and Message)
    client
        .update_schema(
            "shop.orders",
            r#"{"type":"string","pattern":"^ord-[0-9]+$"}"#,
            SchemaTarget::Key,
            SchemaType::Json,
            None,
        )
        .await?;
    let order_entry = client
        .update_schema(
            "shop.orders",
            r#"{"type":"object","required":["orderId","total"],"properties":{"orderId":{"type":"string"},"total":{"type":"number","minimum":0}}}"#,
            SchemaTarget::Message,
            SchemaType::Json,
            Some(SchemaCompatibility::Backward),
        )
        .await?;
    println!("Registered {} v{}", order_entry.key, order_entry.version);

    // 3. Produce valid & invalid records (sync append + async write)
    let writer = orders.writer("order-ingest").await?;
    writer
        .append(
            &"ord-100".to_owned(),
            &r#"{"orderId":"ord-100","total":49.95}"#.to_owned(),
        )
        .await?;

    if let Err(SdkError::SchemaValidation(violations)) = writer
        .append(
            &"ord-102".to_owned(),
            &r#"{"orderId":"ord-102","total":-5}"#.to_owned(),
        )
        .await
    {
        println!("Caught invalid message on append: {violations:?}");
    }

    if let Err(SdkError::SchemaValidation(violations)) = writer
        .write("ord-103".to_owned(), r#"{"orderId":"ord-103"}"#.to_owned())
        .await
    {
        println!("Caught invalid async write: {violations:?}");
    }
    let good_ack = writer
        .write(
            "ord-104".to_owned(),
            r#"{"orderId":"ord-104","total":120}"#.to_owned(),
        )
        .await?;
    println!("Valid async write committed: {}", good_ack.message_id);
    writer.close().await?;

    // 4. Avro schema on shop.invoices + BACKWARD / FORWARD / FULL compatibility
    let avro_v1 = r#"{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"}]}"#;
    client
        .update_schema(
            "shop.invoices",
            avro_v1,
            SchemaTarget::Message,
            SchemaType::Avro,
            Some(SchemaCompatibility::Backward),
        )
        .await?;

    let avro_add_req_no_default = r#"{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"},{"name":"currency","type":"string"}]}"#;
    let back_check = client
        .check_schema_compatibility(
            "shop.invoices",
            avro_add_req_no_default,
            SchemaTarget::Message,
            SchemaType::Avro,
        )
        .await?;
    println!(
        "Avro BACKWARD check (new required field without default): compatible={}",
        back_check.compatible
    );

    client
        .update_schema_compatibility(
            "shop.invoices",
            SchemaTarget::Message,
            SchemaCompatibility::Forward,
        )
        .await?;
    let avro_drop_amount =
        r#"{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"}]}"#;
    let fwd_check = client
        .check_schema_compatibility(
            "shop.invoices",
            avro_drop_amount,
            SchemaTarget::Message,
            SchemaType::Avro,
        )
        .await?;
    println!(
        "Avro FORWARD check (dropping required field): compatible={}",
        fwd_check.compatible
    );

    client
        .update_schema_compatibility(
            "shop.invoices",
            SchemaTarget::Message,
            SchemaCompatibility::Full,
        )
        .await?;
    let avro_good_v2 = r#"{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"},{"name":"currency","type":"string","default":"EUR"}]}"#;
    let inv_v2 = client
        .update_schema(
            "shop.invoices",
            avro_good_v2,
            SchemaTarget::Message,
            SchemaType::Avro,
            Some(SchemaCompatibility::Full),
        )
        .await?;
    println!("Evolved {} to v{}", inv_v2.key, inv_v2.version);

    // 5. Protobuf schema on StateStore shop.customers
    let proto_v1 =
        "syntax = \"proto3\";\nmessage Customer {\n  string id = 1;\n  string email = 2;\n  int32 tier = 3;\n}";
    client
        .update_schema(
            "shop.customers",
            proto_v1,
            SchemaTarget::Message,
            SchemaType::Protobuf,
            None,
        )
        .await?;
    customers
        .put_row(
            b"cust-1",
            br#"{"id":"cust-1","email":"alice@example.com","tier":2}"#,
            &[],
        )
        .await?;
    if let Err(SdkError::SchemaValidation(violations)) = customers
        .put_row(b"cust-2", br#"{"id":"cust-2","tier":"not-an-int"}"#, &[])
        .await
    {
        println!("Caught invalid StateStore::put_row payload: {violations:?}");
    }

    // 6. Read-only linked schema across feeds
    let audit = client.create_domain("audit").await?;
    audit.create_feed("orders").await?;
    let linked = client
        .link_schema(
            "shop.orders",
            SchemaTarget::Message,
            "audit.orders",
            SchemaTarget::Message,
        )
        .await?;
    println!(
        "Linked read-only schema {} -> {:?}",
        linked.key, linked.source_key
    );
    Ok(())
}
