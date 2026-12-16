# StateStore — coding guide

There is exactly one store: the **node-side StateStore** — durable,
RF3-replicated, Fjall-backed, and queryable from any Node. The SDK's
`Store<K, V>` and byte-level `StateStore` are facades over it: they hold
no rows, keep no local projection, serialize keys and payloads through
bound `Codec`s, and every operation is an HTTP call with freshness
evidence.

## Declaring

Stores live inside Domains like Feeds do — declare through the Domain
handle and every name resolves inside it:

```rust
use whitewater::{Client, StateStoreSpec};

let accounts = client.create_domain("accounts").await?;
let spec = StateStoreSpec::new("employees")?           // -> accounts.employees
    .add_unique_key("passport")?                       // unique: one row per value
    .add_non_unique_key("department")?;                // non-unique: value -> many rows

let store = accounts.define_state_store(spec, None).await?; // manual store
```

`add_unique_key`/`add_non_unique_key` record declaration intent used by
`define_state_store` — named keys are declared at creation; at most
`MAX_NAMED_KEYS` (10), unique or not. Adding a key to an existing store
has no effect server-side.

## Binding a typed facade

`domain.store::<K, V>(name)` binds `Codec`s so keys/values decode at the
boundary — `put_keys`/`get`/`find`/`find_by`/`get_or_default` are the
typed conveniences over the byte-level `StateStore`:

```rust
let typed = accounts.store::<String, Employee>("employees")?;
let raw   = accounts.state_store("employees")?;
```

**Simple primary keys only:** StateStore lookups (`lookup`, `put`,
`delete`, `iterate`) match on exact wire bytes, so primary keys are
constrained at compile time by the sealed `SimpleKey` trait (`String`,
`Vec<u8>`, `i64`, `i32`, `u64`, `u32`, `bool`, or `Uuid`) with a built-in
simple-key `Codec` (`Codec::utf8()`, `bytes()`, `i64()`, `i32()`,
`u64()`, `u32()`, `bool()`, `uuid()`). Structs and JSON/custom codecs are
refused as StateStore primary keys (structured object keys remain
supported on **Feed** keys).

`typed.view(simple_key_codec, other_value_codec)` (or `try_view`) rebinds
the same store under different codecs — no wire call.

### Schema codecs — protobuf and Avro

The Riverbed is bytes-only, so schema formats are a client-side
concern: pass `Codec::protobuf(...)`, `Codec::avro(...)`, or custom
`Codec::new(encode, decode)` when binding `domain.store_with(name, key_codec, value_codec)`.

## Writing & `StoreKeySet`

Wrap `StoreKeyMap` in a typed struct implementing `StoreKeySet` (or use
`StoreKeyMap::new()` / `put_with_key` directly):

```rust
use std::collections::BTreeMap;
use whitewater::{StoreKeyMap, StoreKeySet, TypedValue};

let typed_store = accounts.store::<String, Employee>("employees")?;
typed_store.put_with_key(&"emp-3".into(), &profile, "P333").await?;

// Optional row Metadata on byte-level StateStore:
let mut meta = BTreeMap::new();
meta.insert("trace".to_owned(), b"t-1".to_vec());
store.put_row_with_metadata(b"emp-1", b"{"name":"alice"}", &[], &meta).await?;

// Scope a stable idempotency identity over a retry sequence:
store.with_mutation_id(batch_id).put_row(b"emp-4", b"{"name":"bob"}", &[]).await?;
store.delete_row(b"emp-1").await?;
```

- `put_row` / `put_row_with_metadata` commits one journaled `put_row`
  through the store's RF3 quorum and returns a `MutationOutcome`.
- `named` values are **typed** `TypedValue`s: `Text`, `I64`, `Bool`,
  `Bytes`, `Null`. A `Vec` carries one typed value per posting component.
- Named values must match the store's declared keys — the server refuses
  undeclared names. `unique` claims arbitrate first-committed-wins by
  journal order.
- Mutations generate their idempotency identity per call; bind a stable
  one via `with_mutation_id(id)` (retry dedupes, different contents
  conflict).

## Reading

```rust
let outcome = store.lookup(b"emp-1").await?;
if let Some(row) = outcome.row {
    // row.key / row.payload: Vec<u8>
    // row.metadata: BTreeMap<String, Vec<u8>>
    // row.created_at_ns: i64 (Unix epoch ns when first created)
    // row.updated_at_ns: i64 (Unix epoch ns of last mutation)
    // row.update_count: u64 (monotonic write count, 1 on create)
}
// outcome.freshness: applied_seq / committed_seq / behind / served_by

let page = store
    .get_by("department", &[TypedValue::Text("eng".to_owned())])
    .await?;
```

`get_by` is the group/list lookup: one non-unique named value resolves
to **every** primary row carrying it. `lookup_strict` /
`ReadOpts::new().strict().wait(d)` bounded-wait for the replica's
applied journal to reach the committed frontier rather than answering
stale; non-strict reads still report `freshness.behind` honestly.

## Iterating

```rust
let page = store.iterate_opts(&ReadOpts::new().limit(256)).await?;
for row in &page.rows { /* primary-key order */ }
let next = page.next_key.as_deref();    // continuation, or None at end
// page.pinned_seq — journal position the page was pinned to
```

`iterate` pages `/v1/state-stores/iterate` — the same bounded, ordered
row set replica catch-up serves — so `pinned_seq` is the iteration's
freshness evidence.

## Lifecycle

```rust
store.clear().await?;                // one journaled ClearAll
store.sync().await?;                 // one catch-up pass on a feed-sourced store
store.rebuild().await?;              // replay retained history from zero
accounts.drop_state_store("employees").await?;
```

- `clear` empties the store as one durable, idempotent mutation;
  replicas sweep rows and postings in bounded batches.
- `drop_state_store` tombstones the definition — the name cannot be
  recreated and every data path refuses.
- Feed-sourced stores: `accounts.define_state_store(spec, Some("events".into()))`
  materializes committed Feed history.

### Feed-sourced named keys

Named keys on a feed-sourced store declare a projection — how each
committed source record maps to typed lookup values. Every key carries
an `Extractor`:

```rust
use whitewater::Extractor;

let spec = StateStoreSpec::new("tagged")?
    .add_unique_key_with("passport", Extractor::metadata("pp")?)?
    .add_non_unique_key_with("department", Extractor::json("$.dept")?)?;
accounts.define_state_store(spec, Some("events".into())).await?;
```

`Extractor::record_key()` reads the record's key,
`Extractor::metadata("pp")` a Metadata entry, `Extractor::json("$.dept")`
a dotted JSON-path over the payload.

### WCL and typed commands

Everything above is a convenience over the Control Plane's two doors.
WCL spells `DEFINE`, `DROP`, `DESCRIBE`, and `SHOW` for stores:

```rust
client.wcl("DEFINE STATESTORE accounts.employees KEYS department, passport UNIQUE;").await?;
client.wcl("DEFINE STATESTORE accounts.tagged FROM FEED accounts.events KEYS passport = METADATA 'pp' UNIQUE, department = JSON 'dept';").await?;
client.wcl("SHOW STATESTORES;").await?;
client.wcl("DESCRIBE STATESTORE accounts.employees;").await?;
client.wcl("DROP STATESTORE accounts.employees;").await?;
```

## What a StateStore facade is **not**

- **Not a local store** — there is no in-process copy to drift from
  the Nodes. Every read goes to a replica; freshness evidence tells
  you how current it was.
- **Not unique on non-unique keys** — `get_by` always returns a list.
- **Not a serializer of last resort** — Codecs are explicit per binding;
  the SDK never guesses a payload type from the bytes.

## Errors

| Where | Type | Meaning / remedy |
|---|---|---|
| `add_unique_key`/`add_non_unique_key` #11 / duplicate / blank | `SdkError::Refused` | Declaration contract (10-key bound, distinct names). |
| `define_state_store` spec + `source` + bare named keys | `SdkError::Refused` | Feed-sourced keys need an `Extractor` — checked before the call. |
| `define_state_store` manual spec + `Extractor` | `SdkError::Refused` | Extractors apply to feed-sourced stores only. |
| Undeclared named key / missing store | `SdkError::Refused` (400) | Server-side contract — fix the declaration. |
| `mutation_id` reused differently | `SdkError::Conflict` (409) | Retry with the original contents or a fresh ID. |
| No quorum / replica down | `SdkError::Unavailable` (503) | Retry — the journal needs a quorum to commit. |
| `strict` read can't catch up | `SdkError::IndexBehind` (409) | Bounded wait expired; retry or drop `strict`. |
