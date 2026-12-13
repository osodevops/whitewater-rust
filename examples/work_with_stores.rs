//! Typed StateStore ergonomics: key/payload serialization + StoreKeySet + row metadata.

use std::collections::BTreeMap;
use std::env;

use serde::{Deserialize, Serialize};
use whitewater::{Client, Codec, StateStoreSpec, StoreKeyMap, StoreKeySet, TypedValue};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Employee {
    name: String,
    department: String,
    passport: String,
}

#[derive(Clone, Default)]
struct PassportKeySet(StoreKeyMap);

impl PassportKeySet {
    fn passport(mut self, v: impl Into<String>) -> Self {
        self.0.set("passport", v.into());
        self
    }
    fn department(mut self, v: impl Into<String>) -> Self {
        self.0.set("department", v.into());
        self
    }
    fn with(passport: impl Into<String>, department: impl Into<String>) -> Self {
        Self::default().passport(passport).department(department)
    }
}

impl StoreKeySet for PassportKeySet {
    fn to_named_postings(&self) -> Vec<(String, Vec<TypedValue>)> {
        self.0.to_named_postings()
    }
}

#[tokio::main]
async fn main() -> Result<(), whitewater::SdkError> {
    let bases = env::var("WHITEWATER_ENDPOINTS")
        .unwrap_or_else(|_| "http://localhost:7371".to_owned())
        .split(',')
        .map(|b| b.trim().to_owned())
        .collect::<Vec<_>>();
    let api_key = env::var("WHITEWATER_API_KEY")
        .unwrap_or_else(|_| "whitewater-local-development-admin-key".to_owned());
    let client = Client::http(bases, api_key)?;

    let accounts = client.create_domain("accounts").await?;
    let spec = StateStoreSpec::new("employees")?
        .add_unique_key("passport")?
        .add_non_unique_key("department")?;
    let raw = accounts.define_state_store(spec, None).await?;

    let store = accounts.store_with("employees", Codec::utf8(), Codec::<Employee>::json())?;
    store
        .put_keys(
            &"emp-1".to_owned(),
            &Employee {
                name: "alice".to_owned(),
                department: "eng".to_owned(),
                passport: "P111".to_owned(),
            },
            &PassportKeySet::with("P111", "eng"),
        )
        .await?;

    let mut meta = BTreeMap::new();
    meta.insert("trace".to_owned(), b"t-1".to_vec());
    raw.put_row_with_metadata(
        b"emp-1",
        br#"{"name":"alice","department":"eng","passport":"P111"}"#,
        &[],
        &meta,
    )
    .await?;

    let looked = raw.lookup_strict(b"emp-1").await?;
    if let Some(row) = looked.row {
        println!(
            "created={} updated={} updates={}",
            row.created_at_ns, row.updated_at_ns, row.update_count
        );
    }
    raw.clear().await?;
    accounts.drop_state_store("employees").await?;
    Ok(())
}
