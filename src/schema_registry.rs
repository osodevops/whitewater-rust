//! Client-side Schema Registry backed by the global replicated
//! `whitewater.schema.registry` StateStore.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::client::Client;
use crate::error::SdkError;
use crate::model::STANDARD;

pub const SCHEMA_STORE_DOMAIN: &str = "whitewater";
pub const SCHEMA_STORE_NAME: &str = "whitewater.schema.registry";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SchemaTarget {
    Key,
    Message,
}

impl SchemaTarget {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Message => "message",
        }
    }

    pub fn from_wire(raw: &str) -> Result<Self, SdkError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "key" | "k" => Ok(Self::Key),
            "message" | "value" | "val" | "msg" | "m" | "v" => Ok(Self::Message),
            _ => Err(SdkError::Refused(format!("unknown schema target: {raw}"))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum SchemaType {
    Json,
    Avro,
    Protobuf,
}

impl SchemaType {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Json => "JSON",
            Self::Avro => "AVRO",
            Self::Protobuf => "PROTOBUF",
        }
    }

    pub fn from_wire(raw: &str) -> Result<Self, SdkError> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "JSON" | "JSONSCHEMA" | "JSON_SCHEMA" => Ok(Self::Json),
            "AVRO" => Ok(Self::Avro),
            "PROTOBUF" | "PROTO" | "PROTO2" | "PROTO3" => Ok(Self::Protobuf),
            _ => Err(SdkError::Refused(format!("unknown schema type: {raw}"))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SchemaCompatibility {
    None,
    Backward,
    BackwardTransitive,
    Forward,
    ForwardTransitive,
    Full,
    FullTransitive,
}

impl SchemaCompatibility {
    pub fn wire(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Backward => "BACKWARD",
            Self::BackwardTransitive => "BACKWARD_TRANSITIVE",
            Self::Forward => "FORWARD",
            Self::ForwardTransitive => "FORWARD_TRANSITIVE",
            Self::Full => "FULL",
            Self::FullTransitive => "FULL_TRANSITIVE",
        }
    }

    pub fn from_wire(raw: &str) -> Self {
        match raw.trim().to_ascii_uppercase().as_str() {
            "NONE" => Self::None,
            "BACKWARD_TRANSITIVE" => Self::BackwardTransitive,
            "FORWARD" => Self::Forward,
            "FORWARD_TRANSITIVE" => Self::ForwardTransitive,
            "FULL" => Self::Full,
            "FULL_TRANSITIVE" => Self::FullTransitive,
            _ => Self::Backward,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaVersion {
    pub version: u32,
    pub schema_type: SchemaType,
    pub definition: String,
    pub created_at_ns: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaEntry {
    pub key: String,
    pub resource: String,
    pub target: SchemaTarget,
    pub schema_type: SchemaType,
    pub compatibility: SchemaCompatibility,
    pub version: u32,
    pub definition: String,
    pub updated_at_ns: i64,
    pub versions: Vec<SchemaVersion>,
    pub read_only: bool,
    pub source_key: Option<String>,
    pub source_cluster: Option<String>,
    pub linked_targets: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaCompatibilityResult {
    pub compatible: bool,
    pub messages: Vec<String>,
}

pub fn is_reserved_schema_store_name(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        SCHEMA_STORE_NAME | "schema.registry" | "schema-registry" | "whitewater.schema-registry"
    )
}

pub fn compose_registry_key(resource: &str, target: SchemaTarget) -> Result<String, SdkError> {
    let base = resource.trim().split('|').next().unwrap_or("").trim();
    if base.is_empty() || base.starts_with('.') || base.ends_with('.') {
        return Err(SdkError::Refused(format!(
            "invalid dotted name: '{resource}'"
        )));
    }
    Ok(format!("{base}|{}", target.wire()))
}

pub(crate) struct CachedSchemaSlot {
    pub(crate) entry: Option<SchemaEntry>,
    pub(crate) expires_at: Option<std::time::Instant>,
}

pub(crate) struct SchemaRegistryState {
    slot_cache: Mutex<HashMap<String, CachedSchemaSlot>>,
    writer_feeds: Mutex<HashMap<String, String>>,
    cache_ttl: Mutex<std::time::Duration>,
    lookup_count: std::sync::atomic::AtomicU64,
    store_ensured: std::sync::atomic::AtomicBool,
}

impl Default for SchemaRegistryState {
    fn default() -> Self {
        Self {
            slot_cache: Mutex::new(HashMap::new()),
            writer_feeds: Mutex::new(HashMap::new()),
            cache_ttl: Mutex::new(std::time::Duration::from_secs(300)),
            lookup_count: std::sync::atomic::AtomicU64::new(0),
            store_ensured: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

impl SchemaRegistryState {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn register_writer_feed(&self, writer: &str, feed: &str) {
        if let Ok(mut guard) = self.writer_feeds.lock() {
            guard.insert(writer.to_owned(), feed.to_owned());
        }
    }

    pub(crate) fn feed_for_writer(&self, writer: &str) -> Option<String> {
        self.writer_feeds.lock().ok()?.get(writer).cloned()
    }

    pub(crate) fn refresh_cache(&self) {
        if let Ok(mut guard) = self.slot_cache.lock() {
            guard.clear();
        }
    }
}

impl Client {
    pub(crate) async fn validate_resource_write(
        &self,
        resource: &str,
        key_bytes: &[u8],
        message_bytes: &[u8],
    ) -> Result<(), SdkError> {
        if resource.trim().is_empty() || is_reserved_schema_store_name(resource) {
            return Ok(());
        }
        let norm = resource.trim().split('|').next().unwrap_or("").trim();
        let mut violations = Vec::new();
        if !key_bytes.is_empty() {
            if let Some(entry) = self.resolve_schema_slot(norm, SchemaTarget::Key).await? {
                for err in validate_payload(entry.schema_type, &entry.definition, key_bytes) {
                    violations.push(format!("{norm}|key ({}): {err}", entry.schema_type.wire()));
                }
            }
        }
        if let Some(entry) = self
            .resolve_schema_slot(norm, SchemaTarget::Message)
            .await?
        {
            for err in validate_payload(entry.schema_type, &entry.definition, message_bytes) {
                violations.push(format!(
                    "{norm}|message ({}): {err}",
                    entry.schema_type.wire()
                ));
            }
        }
        if !violations.is_empty() {
            return Err(SdkError::SchemaValidation(violations));
        }
        Ok(())
    }

    pub fn set_schema_cache_ttl(&self, ttl: std::time::Duration) {
        if let Ok(mut guard) = self.schema_state.cache_ttl.lock() {
            *guard = ttl;
        }
        let cap_exp = std::time::Instant::now() + ttl;
        if let Ok(mut guard) = self.schema_state.slot_cache.lock() {
            for slot in guard.values_mut() {
                if let Some(exp) = slot.expires_at {
                    if exp > cap_exp {
                        slot.expires_at = Some(cap_exp);
                    }
                }
            }
        }
    }

    pub fn schema_lookup_count(&self) -> u64 {
        self.schema_state
            .lookup_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    async fn resolve_schema_slot(
        &self,
        resource: &str,
        target: SchemaTarget,
    ) -> Result<Option<SchemaEntry>, SdkError> {
        let reg_key = compose_registry_key(resource, target)?;
        let now = std::time::Instant::now();
        if let Ok(guard) = self.schema_state.slot_cache.lock() {
            if let Some(cached) = guard.get(&reg_key) {
                match (&cached.entry, cached.expires_at) {
                    (None, _) => return Ok(None),
                    (Some(entry), Some(exp)) if now < exp => return Ok(Some(entry.clone())),
                    _ => {}
                }
            }
        }
        let ttl = self
            .schema_state
            .cache_ttl
            .lock()
            .map(|g| *g)
            .unwrap_or(std::time::Duration::from_secs(300));
        let fetched = self.lookup_schema_direct(resource, target).await?;
        if let Ok(mut guard) = self.schema_state.slot_cache.lock() {
            guard.insert(
                reg_key,
                CachedSchemaSlot {
                    expires_at: fetched.as_ref().map(|_| now + ttl),
                    entry: fetched.clone(),
                },
            );
        }
        Ok(fetched)
    }

    pub async fn get_schema(
        &self,
        resource: &str,
        target: SchemaTarget,
    ) -> Result<Option<SchemaEntry>, SdkError> {
        self.lookup_schema_direct(resource, target).await
    }

    async fn lookup_schema_direct(
        &self,
        resource: &str,
        target: SchemaTarget,
    ) -> Result<Option<SchemaEntry>, SdkError> {
        let reg_key = compose_registry_key(resource, target)?;
        self.schema_state
            .lookup_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let res = self
            .call(
                "POST",
                "/v1/state-stores/lookup",
                Some(&json!({
                    "store": SCHEMA_STORE_NAME,
                    "key_base64": STANDARD.encode(reg_key.as_bytes()),
                    "strict": false,
                })),
            )
            .await;
        match res {
            Ok(body) => {
                if !body.get("found").and_then(Value::as_bool).unwrap_or(false) {
                    return Ok(None);
                }
                let Some(b64) = body.get("payload_base64").and_then(Value::as_str) else {
                    return Ok(None);
                };
                let Ok(bytes) = STANDARD.decode(b64) else {
                    return Ok(None);
                };
                let Ok(val) = serde_json::from_slice::<Value>(&bytes) else {
                    return Ok(None);
                };
                Ok(parse_entry_wire(&reg_key, &val))
            }
            Err(_) => Ok(None),
        }
    }

    pub async fn check_schema_compatibility(
        &self,
        resource: &str,
        definition: &str,
        target: SchemaTarget,
        schema_type: SchemaType,
    ) -> Result<SchemaCompatibilityResult, SdkError> {
        let Some(existing) = self.lookup_schema_direct(resource, target).await? else {
            let errs = validate_definition(schema_type, definition);
            return Ok(SchemaCompatibilityResult {
                compatible: errs.is_empty(),
                messages: errs,
            });
        };
        Ok(evaluate_compatibility(
            schema_type,
            definition,
            &existing.versions,
            existing.compatibility,
        ))
    }

    pub async fn update_schema(
        &self,
        resource: &str,
        definition: &str,
        target: SchemaTarget,
        schema_type: SchemaType,
        compatibility: Option<SchemaCompatibility>,
    ) -> Result<SchemaEntry, SdkError> {
        if is_reserved_schema_store_name(resource) {
            return Err(SdkError::Refused(format!(
                "{SCHEMA_STORE_NAME} is an internal system store"
            )));
        }
        let reg_key = compose_registry_key(resource, target)?;
        let norm_res = reg_key.split('|').next().unwrap_or("").to_owned();
        let def_errs = validate_definition(schema_type, definition);
        if !def_errs.is_empty() {
            return Err(SdkError::SchemaValidation(def_errs));
        }
        self.ensure_schema_store_exists().await?;
        let existing = self.lookup_schema_direct(&norm_res, target).await?;
        let now_ns = 0_i64;
        let next_entry = match existing {
            None => {
                let mode = compatibility.unwrap_or(SchemaCompatibility::Backward);
                let v1 = SchemaVersion {
                    version: 1,
                    schema_type,
                    definition: definition.to_owned(),
                    created_at_ns: now_ns,
                };
                SchemaEntry {
                    key: reg_key.clone(),
                    resource: norm_res,
                    target,
                    schema_type,
                    compatibility: mode,
                    version: 1,
                    definition: definition.to_owned(),
                    updated_at_ns: now_ns,
                    versions: vec![v1],
                    read_only: false,
                    source_key: None,
                    source_cluster: None,
                    linked_targets: Vec::new(),
                }
            }
            Some(cur) => {
                if cur.read_only {
                    return Err(SdkError::SchemaValidation(vec![format!(
                        "{reg_key} is a read-only linked schema — update the source schema instead"
                    )]));
                }
                let mode = compatibility.unwrap_or(cur.compatibility);
                if cur.schema_type == schema_type && cur.definition.trim() == definition.trim() {
                    SchemaEntry {
                        compatibility: mode,
                        ..cur
                    }
                } else {
                    let check =
                        evaluate_compatibility(schema_type, definition, &cur.versions, mode);
                    if !check.compatible {
                        return Err(SdkError::SchemaValidation(check.messages));
                    }
                    let next_v = cur.version + 1;
                    let mut versions = cur.versions.clone();
                    versions.push(SchemaVersion {
                        version: next_v,
                        schema_type,
                        definition: definition.to_owned(),
                        created_at_ns: now_ns,
                    });
                    SchemaEntry {
                        key: reg_key.clone(),
                        resource: norm_res,
                        target,
                        schema_type,
                        compatibility: mode,
                        version: next_v,
                        definition: definition.to_owned(),
                        updated_at_ns: now_ns,
                        versions,
                        read_only: false,
                        source_key: None,
                        source_cluster: None,
                        linked_targets: cur.linked_targets.clone(),
                    }
                }
            }
        };
        self.put_schema_entry(&reg_key, &next_entry).await?;
        for lk in &next_entry.linked_targets {
            let mut parts = lk.splitn(2, '|');
            let l_res = parts.next().unwrap_or("").to_owned();
            let l_targ = SchemaTarget::from_wire(parts.next().unwrap_or("message"))?;
            let copy = SchemaEntry {
                key: lk.clone(),
                resource: l_res,
                target: l_targ,
                read_only: true,
                source_key: Some(next_entry.key.clone()),
                source_cluster: None,
                linked_targets: Vec::new(),
                ..next_entry.clone()
            };
            self.put_schema_entry(lk, &copy).await?;
        }
        Ok(next_entry)
    }

    pub async fn update_schema_compatibility(
        &self,
        resource: &str,
        target: SchemaTarget,
        compatibility: SchemaCompatibility,
    ) -> Result<SchemaEntry, SdkError> {
        let reg_key = compose_registry_key(resource, target)?;
        let Some(existing) = self.lookup_schema_direct(resource, target).await? else {
            return Err(SdkError::Refused(format!("Schema not found for {reg_key}")));
        };
        let updated = SchemaEntry {
            compatibility,
            ..existing
        };
        let wire = serialize_entry_wire(&updated);
        let payload_bytes = serde_json::to_vec(&wire).unwrap_or_default();
        self.call(
            "POST",
            "/v1/state-stores/mutate",
            Some(&json!({
                "store": SCHEMA_STORE_NAME,
                "mutation_id": Uuid::new_v4().to_string(),
                "op": {
                    "kind": "put_row",
                    "key_base64": STANDARD.encode(reg_key.as_bytes()),
                    "payload_base64": STANDARD.encode(&payload_bytes),
                },
            })),
        )
        .await?;
        let ttl = self
            .schema_state
            .cache_ttl
            .lock()
            .map(|g| *g)
            .unwrap_or(std::time::Duration::from_secs(300));
        if let Ok(mut guard) = self.schema_state.slot_cache.lock() {
            guard.insert(
                reg_key,
                CachedSchemaSlot {
                    entry: Some(updated.clone()),
                    expires_at: Some(std::time::Instant::now() + ttl),
                },
            );
        }
        Ok(updated)
    }

    pub async fn link_schema(
        &self,
        source_resource: &str,
        source_target: SchemaTarget,
        linked_resource: &str,
        linked_target: SchemaTarget,
    ) -> Result<SchemaEntry, SdkError> {
        if is_reserved_schema_store_name(linked_resource) {
            return Err(SdkError::Refused(format!(
                "{SCHEMA_STORE_NAME} is an internal system store"
            )));
        }
        let source_key = compose_registry_key(source_resource, source_target)?;
        let linked_key = compose_registry_key(linked_resource, linked_target)?;
        let Some(owner) = self
            .lookup_schema_direct(source_resource, source_target)
            .await?
        else {
            return Err(SdkError::Refused(format!(
                "Source schema not found: {source_key}"
            )));
        };
        if owner.read_only {
            return Err(SdkError::SchemaValidation(vec![format!(
                "{source_key} is itself a read-only linked schema"
            )]));
        }
        self.ensure_schema_store_exists().await?;
        let mut next_targets = owner.linked_targets.clone();
        if !next_targets.contains(&linked_key) {
            next_targets.push(linked_key.clone());
        }
        let updated_owner = SchemaEntry {
            linked_targets: next_targets,
            ..owner
        };
        self.put_schema_entry(&source_key, &updated_owner).await?;
        let copy = SchemaEntry {
            key: linked_key.clone(),
            resource: linked_key.split('|').next().unwrap_or("").to_owned(),
            target: linked_target,
            read_only: true,
            source_key: Some(source_key),
            source_cluster: None,
            linked_targets: Vec::new(),
            ..updated_owner
        };
        self.put_schema_entry(&linked_key, &copy).await?;
        Ok(copy)
    }

    pub async fn replicate_schema_to(
        &self,
        target_client: &Client,
        source_cluster: &str,
        resource: &str,
        target: SchemaTarget,
    ) -> Result<SchemaEntry, SdkError> {
        let Some(entry) = self.get_schema(resource, target).await? else {
            return Err(SdkError::Refused(format!(
                "Schema not found for {resource}"
            )));
        };
        target_client.ensure_schema_store_exists().await?;
        let replica = SchemaEntry {
            read_only: true,
            source_key: Some(
                entry
                    .source_key
                    .clone()
                    .unwrap_or_else(|| entry.key.clone()),
            ),
            source_cluster: Some(source_cluster.to_owned()),
            linked_targets: Vec::new(),
            ..entry
        };
        target_client
            .put_schema_entry(&replica.key, &replica)
            .await?;
        Ok(replica)
    }

    async fn put_schema_entry(&self, reg_key: &str, entry: &SchemaEntry) -> Result<(), SdkError> {
        let wire = serialize_entry_wire(entry);
        let payload_bytes = serde_json::to_vec(&wire).unwrap_or_default();
        self.call(
            "POST",
            "/v1/state-stores/mutate",
            Some(&json!({
                "store": SCHEMA_STORE_NAME,
                "mutation_id": Uuid::new_v4().to_string(),
                "op": {
                    "kind": "put_row",
                    "key_base64": STANDARD.encode(reg_key.as_bytes()),
                    "payload_base64": STANDARD.encode(&payload_bytes),
                },
            })),
        )
        .await?;
        let ttl = self
            .schema_state
            .cache_ttl
            .lock()
            .map(|g| *g)
            .unwrap_or(std::time::Duration::from_secs(300));
        if let Ok(mut guard) = self.schema_state.slot_cache.lock() {
            guard.insert(
                reg_key.to_owned(),
                CachedSchemaSlot {
                    entry: Some(entry.clone()),
                    expires_at: Some(std::time::Instant::now() + ttl),
                },
            );
        }
        Ok(())
    }

    pub async fn remove_schema(
        &self,
        resource: &str,
        target: SchemaTarget,
    ) -> Result<bool, SdkError> {
        let reg_key = compose_registry_key(resource, target)?;
        let existing = self.lookup_schema_direct(resource, target).await?;
        if existing.is_none() {
            if let Ok(mut guard) = self.schema_state.slot_cache.lock() {
                guard.remove(&reg_key);
            }
            return Ok(false);
        }
        self.ensure_schema_store_exists().await?;
        self.call(
            "POST",
            "/v1/state-stores/mutate",
            Some(&json!({
                "store": SCHEMA_STORE_NAME,
                "mutation_id": Uuid::new_v4().to_string(),
                "op": {
                    "kind": "delete_row",
                    "key_base64": STANDARD.encode(reg_key.as_bytes()),
                },
            })),
        )
        .await?;
        if let Ok(mut guard) = self.schema_state.slot_cache.lock() {
            guard.remove(&reg_key);
        }
        Ok(true)
    }

    pub fn refresh_schemas(&self) {
        self.schema_state.refresh_cache();
    }

    async fn ensure_schema_store_exists(&self) -> Result<(), SdkError> {
        if self
            .schema_state
            .store_ensured
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }
        let _ = self
            .commands(vec![json!({
                "command": "create_domain",
                "name": SCHEMA_STORE_DOMAIN,
            })])
            .await;
        let _ = self
            .commands(vec![json!({
                "command": "define_state_store",
                "name": SCHEMA_STORE_NAME,
                "source": { "kind": "manual" },
                "named_keys": [],
            })])
            .await;
        self.schema_state
            .store_ensured
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(())
    }
}

fn parse_entry_wire(fallback_key: &str, val: &Value) -> Option<SchemaEntry> {
    let key = val
        .get("key")
        .and_then(Value::as_str)
        .unwrap_or(fallback_key);
    let mut parts = key.splitn(2, '|');
    let raw_res = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("message");
    let resource = val
        .get("resource")
        .and_then(Value::as_str)
        .unwrap_or(raw_res);
    let target = SchemaTarget::from_wire(
        val.get("target")
            .and_then(Value::as_str)
            .unwrap_or(raw_target),
    )
    .ok()?;
    let schema_type =
        SchemaType::from_wire(val.get("type").and_then(Value::as_str).unwrap_or("JSON")).ok()?;
    let compatibility = SchemaCompatibility::from_wire(
        val.get("compatibility")
            .and_then(Value::as_str)
            .unwrap_or("BACKWARD"),
    );
    let version = val
        .get("version")
        .and_then(Value::as_u64)
        .unwrap_or(1)
        .max(1) as u32;
    let definition = val
        .get("definition")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())?
        .to_owned();
    let updated_at_ns = val
        .get("updated_at_ns")
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);
    let mut versions = Vec::new();
    if let Some(arr) = val.get("versions").and_then(Value::as_array) {
        for item in arr {
            let v = item.get("version").and_then(Value::as_u64).unwrap_or(1) as u32;
            let t = item
                .get("type")
                .and_then(Value::as_str)
                .and_then(|s| SchemaType::from_wire(s).ok())
                .unwrap_or(schema_type);
            let def = item
                .get("definition")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let cns = item
                .get("created_at_ns")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            versions.push(SchemaVersion {
                version: v,
                schema_type: t,
                definition: def,
                created_at_ns: cns,
            });
        }
    }
    if versions.is_empty() {
        versions.push(SchemaVersion {
            version,
            schema_type,
            definition: definition.clone(),
            created_at_ns: updated_at_ns,
        });
    }
    let read_only = val
        .get("read_only")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let source_key = val
        .get("source_key")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let source_cluster = val
        .get("source_cluster")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let linked_targets = val
        .get("linked_targets")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let reg_key = compose_registry_key(resource, target).ok()?;
    Some(SchemaEntry {
        key: reg_key,
        resource: resource.to_owned(),
        target,
        schema_type,
        compatibility,
        version,
        definition,
        updated_at_ns,
        versions,
        read_only,
        source_key,
        source_cluster,
        linked_targets,
    })
}

fn serialize_entry_wire(entry: &SchemaEntry) -> Value {
    json!({
        "key": entry.key,
        "resource": entry.resource,
        "target": entry.target.wire(),
        "type": entry.schema_type.wire(),
        "compatibility": entry.compatibility.wire(),
        "version": entry.version,
        "definition": entry.definition,
        "updated_at_ns": entry.updated_at_ns.to_string(),
        "read_only": entry.read_only,
        "source_key": entry.source_key,
        "source_cluster": entry.source_cluster,
        "linked_targets": entry.linked_targets,
        "versions": entry.versions.iter().map(|v| json!({
            "version": v.version,
            "type": v.schema_type.wire(),
            "definition": v.definition,
            "created_at_ns": v.created_at_ns.to_string(),
        })).collect::<Vec<_>>(),
    })
}

fn validate_definition(schema_type: SchemaType, definition: &str) -> Vec<String> {
    let raw = definition.trim();
    if raw.is_empty() {
        return vec![format!(
            "{} schema definition must not be empty",
            schema_type.wire()
        )];
    }
    if schema_type == SchemaType::Protobuf {
        let mut issues = Vec::new();
        if !raw.contains("syntax") || (!raw.contains("proto3") && !raw.contains("proto2")) {
            issues.push("missing syntax declaration, e.g. syntax = \"proto3\";".to_owned());
        }
        if !raw.contains("message ") && !raw.contains("enum ") {
            issues.push("schema defines no 'message' or 'enum'".to_owned());
        }
        return issues;
    }
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Object(_)) => Vec::new(),
        Ok(_) => vec!["Schema definition must be a JSON object".to_owned()],
        Err(err) => vec![format!("Invalid JSON in schema definition: {err}")],
    }
}

fn validate_payload(schema_type: SchemaType, definition: &str, payload: &[u8]) -> Vec<String> {
    if payload.is_empty() {
        return vec!["payload is empty".to_owned()];
    }
    if schema_type == SchemaType::Protobuf {
        let text = String::from_utf8_lossy(payload);
        if !text.trim_start().starts_with('{') {
            return Vec::new();
        }
        let Ok(Value::Object(obj)) = serde_json::from_slice::<Value>(payload) else {
            return vec!["Invalid JSON for Protobuf payload".to_owned()];
        };
        let mut fields = HashMap::new();
        for line in definition.lines() {
            let trimmed = line.trim().trim_end_matches(';');
            if let Some((left, _num)) = trimmed.split_once('=') {
                let toks: Vec<&str> = left.split_whitespace().collect();
                if toks.len() >= 2 {
                    fields.insert(
                        toks[toks.len() - 1].to_owned(),
                        toks[toks.len() - 2].to_owned(),
                    );
                }
            }
        }
        let mut issues = Vec::new();
        for (k, v) in obj {
            let Some(ft) = fields.get(&k) else {
                issues.push(format!("unknown field '{k}'"));
                continue;
            };
            if ft.contains("int") && !v.is_i64() && !v.is_u64() {
                issues.push(format!("$.{k}: expected integer for {ft}"));
            } else if ft == "string" && !v.is_string() {
                issues.push(format!("$.{k}: expected string"));
            }
        }
        return issues;
    }
    let Ok(Value::Object(schema)) = serde_json::from_str::<Value>(definition) else {
        return Vec::new();
    };
    let val = match serde_json::from_slice::<Value>(payload) {
        Ok(v) => v,
        Err(_) => {
            if schema.get("type").and_then(Value::as_str) == Some("string") {
                Value::String(String::from_utf8_lossy(payload).into_owned())
            } else {
                return vec!["payload is not valid JSON".to_owned()];
            }
        }
    };
    let mut issues = Vec::new();
    if let Value::Object(obj) = &val {
        if let Some(fields) = schema.get("fields").and_then(Value::as_array) {
            let mut declared = std::collections::HashSet::new();
            for f in fields {
                let Some(fname) = f.get("name").and_then(Value::as_str) else {
                    continue;
                };
                declared.insert(fname.to_owned());
                let has_default = f.get("default").is_some();
                match obj.get(fname) {
                    None if !has_default => {
                        issues.push(format!("$: missing required Avro field '{fname}'"))
                    }
                    Some(v) => {
                        if let Some(ft) = f.get("type").and_then(Value::as_str) {
                            if (ft == "int" || ft == "long") && !v.is_i64() && !v.is_u64() {
                                issues.push(format!("$.{fname}: expected integer for {ft}"));
                            } else if ft == "string" && !v.is_string() {
                                issues.push(format!("$.{fname}: expected string"));
                            }
                        }
                    }
                    _ => {}
                }
            }
            for k in obj.keys() {
                if !declared.contains(k) {
                    issues.push(format!("$: undeclared Avro field '{k}'"));
                }
            }
        }
        if let Some(reqs) = schema.get("required").and_then(Value::as_array) {
            for r in reqs.iter().filter_map(Value::as_str) {
                if !obj.contains_key(r) {
                    issues.push(format!("$: missing required field '{r}'"));
                }
            }
        }
        if let Some(props) = schema.get("properties").and_then(Value::as_object) {
            for (k, ps) in props {
                if let Some(v) = obj.get(k) {
                    if let Some(min) = ps.get("minimum").and_then(Value::as_f64) {
                        if let Some(num) = v.as_f64() {
                            if num < min {
                                issues.push(format!("$.{k}: value {num} < minimum {min}"));
                            }
                        }
                    }
                }
            }
        }
    } else if schema.get("type").and_then(Value::as_str) == Some("object") {
        issues.push("$: expected type object".to_owned());
    }
    issues
}

fn evaluate_compatibility(
    candidate_type: SchemaType,
    candidate_def: &str,
    target_versions: &[SchemaVersion],
    mode: SchemaCompatibility,
) -> SchemaCompatibilityResult {
    let def_errs = validate_definition(candidate_type, candidate_def);
    if !def_errs.is_empty() {
        return SchemaCompatibilityResult {
            compatible: false,
            messages: def_errs,
        };
    }
    if mode == SchemaCompatibility::None || target_versions.is_empty() {
        return SchemaCompatibilityResult {
            compatible: true,
            messages: Vec::new(),
        };
    }
    let last = &target_versions[target_versions.len() - 1];
    if last.schema_type != candidate_type {
        return SchemaCompatibilityResult {
            compatible: false,
            messages: vec![format!(
                "schema type changed from {} to {}",
                last.schema_type.wire(),
                candidate_type.wire()
            )],
        };
    }
    let checks_back = matches!(
        mode,
        SchemaCompatibility::Backward
            | SchemaCompatibility::BackwardTransitive
            | SchemaCompatibility::Full
            | SchemaCompatibility::FullTransitive
    );
    let checks_fwd = matches!(
        mode,
        SchemaCompatibility::Forward
            | SchemaCompatibility::ForwardTransitive
            | SchemaCompatibility::Full
            | SchemaCompatibility::FullTransitive
    );
    let mut issues = Vec::new();
    if checks_back {
        issues.extend(check_backward_pair(
            candidate_type,
            candidate_def,
            &last.definition,
        ));
    }
    if checks_fwd {
        issues.extend(check_backward_pair(
            candidate_type,
            &last.definition,
            candidate_def,
        ));
    }
    SchemaCompatibilityResult {
        compatible: issues.is_empty(),
        messages: issues,
    }
}

fn check_backward_pair(stype: SchemaType, reader_def: &str, writer_def: &str) -> Vec<String> {
    let mut issues = Vec::new();
    if stype == SchemaType::Protobuf {
        let parse_nums = |src: &str| -> HashMap<String, String> {
            let mut m = HashMap::new();
            for line in src.lines() {
                let trimmed = line.trim().trim_end_matches(';');
                if let Some((left, num)) = trimmed.split_once('=') {
                    let toks: Vec<&str> = left.split_whitespace().collect();
                    if toks.len() >= 2 {
                        m.insert(num.trim().to_owned(), toks[toks.len() - 2].to_owned());
                    }
                }
            }
            m
        };
        let r = parse_nums(reader_def);
        let w = parse_nums(writer_def);
        for (num, rt) in r {
            if let Some(wt) = w.get(&num) {
                if wt != &rt {
                    issues.push(format!("field #{num} changed type from '{wt}' to '{rt}'"));
                }
            }
        }
        return issues;
    }
    if let (Ok(Value::Object(r)), Ok(Value::Object(w))) = (
        serde_json::from_str::<Value>(reader_def),
        serde_json::from_str::<Value>(writer_def),
    ) {
        if stype == SchemaType::Avro {
            if let Some(r_fields) = r.get("fields").and_then(Value::as_array) {
                let mut w_map = HashMap::new();
                if let Some(w_fields) = w.get("fields").and_then(Value::as_array) {
                    for wf in w_fields {
                        if let Some(n) = wf.get("name").and_then(Value::as_str) {
                            w_map.insert(n.to_owned(), wf);
                        }
                    }
                }
                for rf in r_fields {
                    let Some(rn) = rf.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    match w_map.get(rn) {
                        None if rf.get("default").is_none() => {
                            issues.push(format!("reader adds field '{rn}' without default"));
                        }
                        Some(wf) if rf.get("type") != wf.get("type") => {
                            issues.push(format!("field '{rn}' changed type"));
                        }
                        _ => {}
                    }
                }
            }
            return issues;
        }
        if let Some(r_reqs) = r.get("required").and_then(Value::as_array) {
            let w_reqs: Vec<&str> = w
                .get("required")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            for req in r_reqs.iter().filter_map(Value::as_str) {
                if !w_reqs.contains(&req) {
                    issues.push(format!("reader requires new field '{req}' without default"));
                }
            }
        }
    }
    issues
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::{Transport, TransportReply};
    use async_trait::async_trait;

    #[derive(Default)]
    struct FakeStoreTransport {
        rows: Mutex<HashMap<String, String>>,
    }

    #[async_trait]
    impl Transport for FakeStoreTransport {
        async fn request(
            &self,
            _base: &str,
            _method: &str,
            path: &str,
            body: Option<&Value>,
            _api_key: &str,
        ) -> Result<TransportReply, SdkError> {
            let b = body.cloned().unwrap_or(Value::Null);
            match path {
                "/v1/admin/commands" | "/v1/admin/wcl" => Ok(TransportReply {
                    status: 200,
                    body: json!({
                        "request_id": Uuid::new_v4().to_string(),
                        "revision": 1,
                        "results": [{ "data": { "session_epoch": 1 } }]
                    }),
                }),
                "/v1/state-stores/mutate" => {
                    let store = b.get("store").and_then(Value::as_str).unwrap_or("");
                    let op = b.get("op").cloned().unwrap_or(Value::Null);
                    let kind = op.get("kind").and_then(Value::as_str).unwrap_or("");
                    let key_b64 = op.get("key_base64").and_then(Value::as_str).unwrap_or("");
                    let map_key = format!("{store}:{key_b64}");
                    let mut rows = self.rows.lock().unwrap();
                    if kind == "put_row" {
                        let pay = op
                            .get("payload_base64")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        rows.insert(map_key, pay.to_owned());
                    } else if kind == "delete_row" {
                        rows.remove(&map_key);
                    }
                    Ok(TransportReply {
                        status: 200,
                        body: json!({
                            "store_id": Uuid::new_v4().to_string(),
                            "mutation_id": Uuid::new_v4().to_string(),
                            "sequence": 1,
                            "deduplicated": false
                        }),
                    })
                }
                "/v1/state-stores/lookup" => {
                    let store = b.get("store").and_then(Value::as_str).unwrap_or("");
                    let key_b64 = b.get("key_base64").and_then(Value::as_str).unwrap_or("");
                    let map_key = format!("{store}:{key_b64}");
                    let rows = self.rows.lock().unwrap();
                    if let Some(pay) = rows.get(&map_key) {
                        Ok(TransportReply {
                            status: 200,
                            body: json!({
                                "store_id": Uuid::new_v4().to_string(),
                                "found": true,
                                "payload_base64": pay,
                                "applied_seq": 1,
                                "committed_seq": 1,
                                "behind": false,
                                "served_by": "n1"
                            }),
                        })
                    } else {
                        Ok(TransportReply {
                            status: 200,
                            body: json!({
                                "store_id": Uuid::new_v4().to_string(),
                                "found": false,
                                "applied_seq": 1,
                                "committed_seq": 1,
                                "behind": false,
                                "served_by": "n1"
                            }),
                        })
                    }
                }
                "/v1/writers/append" => Ok(TransportReply {
                    status: 200,
                    body: json!({
                        "message_id": Uuid::new_v4().to_string(),
                        "cursor": "c1",
                        "deduplicated": false,
                        "durability": "majority"
                    }),
                }),
                _ => Ok(TransportReply {
                    status: 200,
                    body: json!({}),
                }),
            }
        }
    }

    #[test]
    fn reserved_store_names_and_registry_keys() {
        assert!(is_reserved_schema_store_name("whitewater.schema.registry"));
        assert!(is_reserved_schema_store_name("schema.registry"));
        assert!(is_reserved_schema_store_name("schema-registry"));
        assert!(!is_reserved_schema_store_name("orders.customers"));

        assert_eq!(
            compose_registry_key("orders.events", SchemaTarget::Message).unwrap(),
            "orders.events|message"
        );
        assert_eq!(
            compose_registry_key("orders.events", SchemaTarget::Key).unwrap(),
            "orders.events|key"
        );
    }

    #[tokio::test]
    async fn json_avro_protobuf_validation_and_backward_forward_full_compatibility() {
        let transport = Arc::new(FakeStoreTransport::default());
        let client = Client::new(transport, vec!["http://n1:7371".to_owned()], "k").unwrap();

        let ww = client.domain("whitewater").unwrap();
        assert!(ww.state_store("schema.registry").is_err());

        let avro_v1 = r#"{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"}]}"#;
        let e1 = client
            .update_schema(
                "billing.invoices",
                avro_v1,
                SchemaTarget::Message,
                SchemaType::Avro,
                Some(SchemaCompatibility::Backward),
            )
            .await
            .unwrap();
        assert_eq!(e1.version, 1);

        let add_req = r#"{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"},{"name":"currency","type":"string"}]}"#;
        assert!(
            !client
                .check_schema_compatibility(
                    "billing.invoices",
                    add_req,
                    SchemaTarget::Message,
                    SchemaType::Avro
                )
                .await
                .unwrap()
                .compatible
        );

        // Switch to FORWARD: adding required field succeeds, dropping 'amount' fails
        client
            .update_schema_compatibility(
                "billing.invoices",
                SchemaTarget::Message,
                SchemaCompatibility::Forward,
            )
            .await
            .unwrap();
        assert!(
            client
                .check_schema_compatibility(
                    "billing.invoices",
                    add_req,
                    SchemaTarget::Message,
                    SchemaType::Avro
                )
                .await
                .unwrap()
                .compatible
        );
        let drop_amount =
            r#"{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"}]}"#;
        assert!(
            !client
                .check_schema_compatibility(
                    "billing.invoices",
                    drop_amount,
                    SchemaTarget::Message,
                    SchemaType::Avro
                )
                .await
                .unwrap()
                .compatible
        );

        // Switch to FULL: adding field with default succeeds
        client
            .update_schema_compatibility(
                "billing.invoices",
                SchemaTarget::Message,
                SchemaCompatibility::Full,
            )
            .await
            .unwrap();
        let good_full = r#"{"type":"record","name":"Invoice","fields":[{"name":"id","type":"string"},{"name":"amount","type":"long"},{"name":"currency","type":"string","default":"EUR"}]}"#;
        let e2 = client
            .update_schema(
                "billing.invoices",
                good_full,
                SchemaTarget::Message,
                SchemaType::Avro,
                Some(SchemaCompatibility::Full),
            )
            .await
            .unwrap();
        assert_eq!(e2.version, 2);

        let billing = client.domain("billing").unwrap();
        let feed = billing.feed("invoices").unwrap();
        let writer = feed.writer("w1").await.unwrap();
        writer
            .append(
                &"k1".to_owned(),
                &r#"{"id":"inv-1","amount":500}"#.to_owned(),
            )
            .await
            .unwrap();
        assert!(matches!(
            writer
                .append(
                    &"k2".to_owned(),
                    &r#"{"id":"inv-2","amount":"bad"}"#.to_owned()
                )
                .await,
            Err(SdkError::SchemaValidation(_))
        ));
    }

    #[tokio::test]
    async fn cache_hit_and_ttl_expiry_refreshes_version() {
        let transport = Arc::new(FakeStoreTransport::default());
        let admin = Client::new(transport.clone(), vec!["http://n1:7371".to_owned()], "k").unwrap();
        let v1 = r#"{"type":"object","required":["host"],"properties":{"host":{"type":"string"},"cpu":{"type":"number"}}}"#;
        admin
            .update_schema(
                "ops.metrics",
                v1,
                SchemaTarget::Message,
                SchemaType::Json,
                Some(SchemaCompatibility::None),
            )
            .await
            .unwrap();

        let producer =
            Client::new(transport.clone(), vec!["http://n1:7371".to_owned()], "k").unwrap();
        producer.set_schema_cache_ttl(std::time::Duration::from_secs(60));
        let writer = producer
            .domain("ops")
            .unwrap()
            .feed("metrics")
            .unwrap()
            .writer("p1")
            .await
            .unwrap();

        let before = producer.schema_lookup_count();
        writer
            .append(&"k1".to_owned(), &r#"{"host":"n1"}"#.to_owned())
            .await
            .unwrap();
        let after_first = producer.schema_lookup_count();
        assert_eq!(after_first, before + 2);

        // Subsequent writes hit cache with 0 remote lookups
        writer
            .append(&"k2".to_owned(), &r#"{"host":"n2"}"#.to_owned())
            .await
            .unwrap();
        assert_eq!(producer.schema_lookup_count(), after_first);

        // Admin evolves schema to v2 requiring 'cpu'
        let v2 = r#"{"type":"object","required":["host","cpu"],"properties":{"host":{"type":"string"},"cpu":{"type":"number"}}}"#;
        admin
            .update_schema(
                "ops.metrics",
                v2,
                SchemaTarget::Message,
                SchemaType::Json,
                Some(SchemaCompatibility::None),
            )
            .await
            .unwrap();

        // Expire cache TTL so producer checks for newer version
        producer.set_schema_cache_ttl(std::time::Duration::ZERO);
        assert!(matches!(
            writer
                .append(&"k3".to_owned(), &r#"{"host":"n3"}"#.to_owned())
                .await,
            Err(SdkError::SchemaValidation(_))
        ));
        writer
            .append(&"k3".to_owned(), &r#"{"host":"n3","cpu":0.85}"#.to_owned())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn read_only_linked_targets_and_cross_cluster_replication() {
        let transport = Arc::new(FakeStoreTransport::default());
        let client = Client::new(transport, vec!["http://n1:7371".to_owned()], "k").unwrap();

        let v1 = r#"{"type":"object","required":["orderId"],"properties":{"orderId":{"type":"string"},"total":{"type":"number"}}}"#;
        client
            .update_schema(
                "common.order",
                v1,
                SchemaTarget::Message,
                SchemaType::Json,
                Some(SchemaCompatibility::None),
            )
            .await
            .unwrap();

        let linked = client
            .link_schema(
                "common.order",
                SchemaTarget::Message,
                "billing.orders",
                SchemaTarget::Message,
            )
            .await
            .unwrap();
        assert!(linked.read_only);
        assert_eq!(linked.source_key.as_deref(), Some("common.order|message"));

        assert!(matches!(
            client
                .update_schema(
                    "billing.orders",
                    v1,
                    SchemaTarget::Message,
                    SchemaType::Json,
                    None
                )
                .await,
            Err(SdkError::SchemaValidation(_))
        ));

        let v2 = r#"{"type":"object","required":["orderId","total"],"properties":{"orderId":{"type":"string"},"total":{"type":"number"}}}"#;
        client
            .update_schema(
                "common.order",
                v2,
                SchemaTarget::Message,
                SchemaType::Json,
                Some(SchemaCompatibility::None),
            )
            .await
            .unwrap();
        let after = client
            .get_schema("billing.orders", SchemaTarget::Message)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.version, 2);

        let dr_transport = Arc::new(FakeStoreTransport::default());
        let dr_client = Client::new(dr_transport, vec!["http://dr1:7371".to_owned()], "k").unwrap();
        let replica = client
            .replicate_schema_to(
                &dr_client,
                "prod-eu",
                "billing.orders",
                SchemaTarget::Message,
            )
            .await
            .unwrap();
        assert!(replica.read_only);
        assert_eq!(replica.source_cluster.as_deref(), Some("prod-eu"));
        assert_eq!(replica.version, 2);
        assert!(matches!(
            dr_client
                .update_schema(
                    "billing.orders",
                    v1,
                    SchemaTarget::Message,
                    SchemaType::Json,
                    None
                )
                .await,
            Err(SdkError::SchemaValidation(_))
        ));
    }
}
