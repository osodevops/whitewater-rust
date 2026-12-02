//! Sustained-throughput benchmark over the public SDK surface — the
//! same `BENCH_RESULT {json}` contract as `scripts/bench-feed.py` and
//! `scripts/bench-kafka-sdk.py` so SDK-vs-SDK comparisons are
//! apples-to-apples (Kafka's Java client vs this client, bytes both
//! ways).
//!
//! ```text
//! BENCH_RECORDS=60000 BENCH_WRITERS=8 BENCH_BATCH=512 \
//!   cargo run --release --example bench_feed
//! ```
//!
//! Environment: `WHITEWATER_ENDPOINTS` (csv, default
//! `http://localhost:7771..7773`), `WHITEWATER_ADMIN_API_KEY`,
//! `BENCH_RECORDS`, `BENCH_BYTES`, `BENCH_WRITERS`, `BENCH_BATCH`,
//! `BENCH_FEEDS` (parallel pipelines = Kafka partition count),
//! `BENCH_RANGES` (pre-split each Feed into N Active Ranges at even
//! KeyToken boundaries; skipped with BENCH_PROVISIONED=1),
//! `BENCH_PAGE_LIMIT`, `BENCH_READ_FORMAT` (`binary`|`json`),
//! `BENCH_MODE` (`all`|`write`|`read`), `BENCH_AUTOTUNE`
//! `BENCH_BATCHED` (producer-style batched writers: `BENCH_LINGER_MS`
//! default 5, `BENCH_BATCH` cap, `BENCH_IN_FLIGHT` default 5),
//! `BENCH_READ_PREFETCH` (pipelined fetch depth, default 1)
//! (self-adjusting batch pump instead of caller-sized batches).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Instant;

use serde_json::json;
use uuid::Uuid;
use whitewater::{Client, TemporaryFetch, TemporaryPage};

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_str(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn percentile(sorted: &[f64], quantile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let index = ((sorted.len() as f64) * quantile).ceil() as usize;
    sorted[index.min(sorted.len()) - 1]
}

#[derive(Default)]
struct WriteStats {
    latencies_ms: Mutex<Vec<f64>>,
    acknowledged: AtomicU64,
    errors: AtomicU64,
}

#[derive(Clone)]
struct RangeRoute {
    end_exclusive: Option<[u8; 16]>,
    owner_uri: String,
}

fn hex_to_16(hex: &str) -> Option<[u8; 16]> {
    if hex.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

fn map_owner_endpoint(owner: &str, eps: &[String]) -> String {
    for (i, ep) in eps.iter().enumerate() {
        let s = (i + 1).to_string();
        if owner.ends_with(&format!("node{s}")) || owner.ends_with(&format!("-{s}")) {
            return ep.clone();
        }
    }
    eps[0].clone()
}

async fn resolve_range_routes(client: &Client, feed: &str, eps: &[String]) -> Vec<RangeRoute> {
    let Ok(results) = client
        .wcl(&format!("INSPECT PLACEMENT FOR FEED {feed};"))
        .await
    else {
        return vec![RangeRoute {
            end_exclusive: None,
            owner_uri: eps[0].clone(),
        }];
    };
    let Some(data) = results.first().and_then(|r| r.get("data")) else {
        return vec![RangeRoute {
            end_exclusive: None,
            owner_uri: eps[0].clone(),
        }];
    };
    let routes_arr = data
        .get("range_map")
        .and_then(|rm| rm.get("routes"))
        .and_then(|r| r.as_array());
    let assigns_arr = data.get("range_assignments").and_then(|a| a.as_array());
    let Some(routes_arr) = routes_arr.filter(|a| !a.is_empty()) else {
        let owner = data.get("owner").and_then(|o| o.as_str()).unwrap_or("");
        return vec![RangeRoute {
            end_exclusive: None,
            owner_uri: map_owner_endpoint(owner, eps),
        }];
    };
    let mut owner_by_range = std::collections::HashMap::new();
    if let Some(assigns) = assigns_arr {
        for a in assigns {
            if let (Some(rid), Some(owner)) = (
                a.get("range_id").and_then(|v| v.as_str()),
                a.get("owner").and_then(|v| v.as_str()),
            ) {
                owner_by_range.insert(rid.to_owned(), map_owner_endpoint(owner, eps));
            }
        }
    }
    let mut out = Vec::with_capacity(routes_arr.len());
    for r in routes_arr {
        let rid = r.get("range_id").and_then(|v| v.as_str()).unwrap_or("");
        let end_hex = r
            .get("bounds")
            .and_then(|b| b.get("end_exclusive"))
            .and_then(|e| e.as_str());
        let end_exclusive = end_hex.and_then(hex_to_16);
        let owner_uri = owner_by_range
            .get(rid)
            .cloned()
            .unwrap_or_else(|| eps[0].clone());
        out.push(RangeRoute {
            end_exclusive,
            owner_uri,
        });
    }
    out
}

fn route_index(routes: &[RangeRoute], key: &[u8]) -> usize {
    if routes.len() <= 1 {
        return 0;
    }
    let tok = whitewater::key_token(key);
    for (i, r) in routes.iter().enumerate() {
        match r.end_exclusive {
            None => return i,
            Some(end) if tok < end => return i,
            _ => {}
        }
    }
    routes.len() - 1
}

fn fast_key(idx: u64) -> [u8; 16] {
    let mut out = [b'0'; 16];
    out[0] = b'k';
    out[1] = b'e';
    out[2] = b'y';
    out[3] = b'-';
    let mut v = idx;
    for i in (4..16).rev() {
        out[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    out
}

#[allow(dead_code)]
struct WriteWork {
    autotuned: Option<whitewater::AutoTune>,
    batched: Option<whitewater::Batching>,
    writer: whitewater::Writer,
    routes: Vec<RangeRoute>,
    in_flight: usize,
    use_schema: bool,
    share: u64,
    batch: u64,
    payload: Vec<u8>,
    base_index: u64,
}

/// Pre-provision `ranges` Active Ranges at even KeyToken boundaries —
/// the internal equivalent of creating a Feed with N pipelines before
/// load starts (mirrors `whitewater/scripts/bench-feed.py` pre_split).
async fn pre_split(client: &Client, feed_names: &[String], ranges: u64) -> Result<(), String> {
    for feed in feed_names {
        for index in 1..ranges {
            // Boundary i/N of the 128-bit token space as a 32-char hex —
            // index * 2^128 / N expanded as (MAX+1) terms so each part
            // fits a u128 (index < N keeps every product in range).
            let token = format!(
                "{:032x}",
                index as u128 * (u128::MAX / ranges as u128)
                    + index as u128 * (u128::MAX % ranges as u128 + 1) / ranges as u128
            );
            let reply = client
                .wire(
                    "POST",
                    "/v1/admin/ranges/split",
                    Some(&json!({
                        "request_id": Uuid::new_v4().to_string(),
                        "feed": feed,
                        "split_at": token,
                    })),
                )
                .await
                .map_err(|error| format!("pre-split {index}/{ranges} failed: {error}"))?;
            if reply.status != 200 {
                return Err(format!(
                    "pre-split {index}/{ranges} refused: {}",
                    reply.body
                ));
            }
            if reply.body.get("status").and_then(|s| s.as_str()) != Some("activated") {
                return Err(format!(
                    "pre-split {index}/{ranges} not activated: {}",
                    reply.body
                ));
            }
        }
    }
    Ok(())
}

#[allow(clippy::type_complexity, clippy::collapsible_if)]
async fn write_worker(work: WriteWork, stats: std::sync::Arc<WriteStats>) {
    let WriteWork {
        autotuned: _,
        batched: _,
        writer,
        routes,
        in_flight,
        use_schema,
        share,
        batch,
        payload,
        base_index,
    } = work;
    let num_routes = routes.len().max(1);
    let mut buckets: Vec<Vec<(Uuid, [u8; 16], i64)>> = (0..num_routes)
        .map(|_| Vec::with_capacity(batch as usize))
        .collect();
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(in_flight.max(1)));
    let mut join_set = tokio::task::JoinSet::new();
    let mut local_lats = Vec::new();
    let mut seed = base_index.wrapping_mul(0x9E3779B97F4A7C15).wrapping_add(1);
    let mut next_u64 = || {
        seed ^= seed >> 12;
        seed ^= seed << 25;
        seed ^= seed >> 27;
        seed.wrapping_mul(0x2545F4914F6CDD1D)
    };

    for offset in 0..share {
        let idx = base_index + offset;
        let k = fast_key(idx);
        let r_idx = route_index(&routes, &k);
        let hi = (next_u64() & !0xF000) | 0x4000;
        let lo = (next_u64() & !(3 << 62)) | (2 << 62);
        let req_id = Uuid::from_u64_pair(hi, lo);
        buckets[r_idx].push((req_id, k, 1_700_000_000_000_000_000i64 + idx as i64));
        if buckets[r_idx].len() >= batch as usize {
            let recs = std::mem::replace(&mut buckets[r_idx], Vec::with_capacity(batch as usize));
            let count = recs.len() as u64;
            let page = writer.encode_batch_shared_payload(&recs, &payload);
            let owner_uri = routes[r_idx].owner_uri.clone();
            let w_clone = writer.clone();
            let first_k = recs[0].1;
            let p_clone = if use_schema {
                Some(payload.clone())
            } else {
                None
            };
            let permit = sem.clone().acquire_owned().await.unwrap();
            join_set.spawn(async move {
                let _permit = permit;
                let t0 = Instant::now();
                if let Some(p) = &p_clone {
                    if w_clone.validate_schema_once(&first_k, p).await.is_err() {
                        return (t0.elapsed().as_secs_f64() * 1_000.0, count, false);
                    }
                }
                let mut ok = false;
                for _ in 0..5 {
                    if w_clone
                        .send_encoded_batch_on(&owner_uri, &page)
                        .await
                        .is_ok()
                    {
                        ok = true;
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                (t0.elapsed().as_secs_f64() * 1_000.0, count, ok)
            });
        }
    }
    for (r_idx, b) in buckets.into_iter().enumerate() {
        if !b.is_empty() {
            let count = b.len() as u64;
            let page = writer.encode_batch_shared_payload(&b, &payload);
            let owner_uri = routes[r_idx].owner_uri.clone();
            let w_clone = writer.clone();
            let first_k = b[0].1;
            let p_clone = if use_schema {
                Some(payload.clone())
            } else {
                None
            };
            let permit = sem.clone().acquire_owned().await.unwrap();
            join_set.spawn(async move {
                let _permit = permit;
                let t0 = Instant::now();
                if let Some(p) = &p_clone {
                    if w_clone.validate_schema_once(&first_k, p).await.is_err() {
                        return (t0.elapsed().as_secs_f64() * 1_000.0, count, false);
                    }
                }
                let mut ok = false;
                for _ in 0..5 {
                    if w_clone
                        .send_encoded_batch_on(&owner_uri, &page)
                        .await
                        .is_ok()
                    {
                        ok = true;
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                (t0.elapsed().as_secs_f64() * 1_000.0, count, ok)
            });
        }
    }
    while let Some(res) = join_set.join_next().await {
        if let Ok((dt_ms, count, ok)) = res {
            local_lats.push(dt_ms);
            if ok {
                stats.acknowledged.fetch_add(count, Ordering::Relaxed);
            } else {
                stats.errors.fetch_add(count, Ordering::Relaxed);
            }
        }
    }
    stats
        .latencies_ms
        .lock()
        .expect("latencies")
        .extend(local_lats);
}

async fn read_worker(
    client: Client,
    feed: String,
    expected: u64,
    page_limit: u64,
    binary: bool,
) -> Result<(u64, u64, f64), String> {
    let domain = client
        .domain(feed.split('.').next().unwrap_or(""))
        .map_err(|error| format!("domain: {error}"))?;
    let mut after: Option<String> = None;
    let mut records = 0u64;
    let mut bytes = 0u64;
    let mut stalled = 0u32;
    let started = Instant::now();
    let mut page_ms: Vec<f64> = Vec::new();
    while records < expected {
        let options = TemporaryFetch {
            after: after.clone(),
            limit: page_limit,
            new_only: false,
            tail: false,
            wait_ms: Some(5_000),
            after_event_time_ns: None,
        };
        let page_mark = Instant::now();
        let page = if binary {
            let prefetch = env_u64("BENCH_READ_PREFETCH", 1);
            if prefetch > 0 {
                let mut stream = domain
                    .temporary_fetch_frames_pipelined(&feed, options, prefetch.max(1) as usize)
                    .map_err(|error| format!("{feed} fetch failed: {error}"))?;
                match stream.next().await {
                    Some(Ok(page)) => Ok(page),
                    Some(Err(error)) => Err(error),
                    None => Ok(TemporaryPage {
                        records: Vec::new(),
                        next_cursor: None,
                    }),
                }
            } else {
                domain.temporary_fetch_frames(&feed, options).await
            }
        } else {
            domain.temporary_fetch(&feed, options).await
        }
        .map_err(|error| format!("{feed} fetch failed: {error}"))?;
        page_ms.push(page_mark.elapsed().as_secs_f64() * 1_000.0);
        if page.records.is_empty() {
            stalled += 1;
            if stalled > 24 {
                return Err(format!(
                    "{feed}: no progress for ~2min with {records}/{expected} records"
                ));
            }
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            continue;
        }
        stalled = 0;
        records += page.records.len() as u64;
        bytes += page
            .records
            .iter()
            .map(|record| record.payload.len() as u64)
            .sum::<u64>();
        match page.next_cursor {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    page_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mean = page_ms.iter().sum::<f64>() / page_ms.len().max(1) as f64;
    let p50 = page_ms.get(page_ms.len() / 2).copied().unwrap_or(0.0);
    eprintln!(
        "READ_TIMING {{\"pages\":{},\"mean_page_ms\":{:.2},\"p50_page_ms\":{:.2}}}",
        page_ms.len(),
        mean,
        p50
    );
    Ok((records, bytes, started.elapsed().as_secs_f64()))
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoints: Vec<String> = std::env::var("WHITEWATER_ENDPOINTS")
        .map(|csv| {
            csv.split(',')
                .map(|endpoint| endpoint.trim().to_owned())
                .collect()
        })
        .unwrap_or_else(|_| {
            let base = env_u64("BENCH_BASE_PORT", 7771);
            (0..3)
                .map(|offset| format!("http://localhost:{}", base + offset))
                .collect()
        });
    let api_key = env_str(
        "WHITEWATER_ADMIN_API_KEY",
        "whitewater-local-development-admin-key",
    );
    let records_total = env_u64("BENCH_RECORDS", 20_000);
    let payload_bytes = env_u64("BENCH_BYTES", 1024) as usize;
    let writers = env_u64("BENCH_WRITERS", 4) as usize;
    let batch = env_u64("BENCH_BATCH", 50);
    let autotune = env_u64("BENCH_AUTOTUNE", 0) != 0;
    let batched_mode = env_u64("BENCH_BATCHED", 0) != 0;
    let binary_writes = env_str("BENCH_WRITE_FORMAT", "json") == "binary";
    let tune = whitewater::AutoTune {
        max_batch: env_u64("BENCH_MAX_BATCH", 512) as usize,
        max_in_flight: env_u64("BENCH_IN_FLIGHT", 2) as usize,
        initial_batch: env_u64("BENCH_MAX_BATCH", 512) as usize,
        ..whitewater::AutoTune::default()
    };
    let feeds = env_u64("BENCH_FEEDS", 1) as usize;
    let page_limit = env_u64("BENCH_PAGE_LIMIT", 65_536);
    let binary_read = env_str("BENCH_READ_FORMAT", "binary") == "binary";
    let mode = env_str("BENCH_MODE", "all");

    let client = Client::http(endpoints.clone(), &api_key)?;
    let suffix = format!(
        "{}{:04x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs()
            % 1_000_000,
        Uuid::new_v4().as_u128() & 0xFFFF
    );
    // BENCH_DOMAIN pins the domain name so a `read`-only run targets
    // data written by an earlier pass; pair it with BENCH_PROVISIONED=1
    // to skip creation against the existing objects.
    let domain = env_str("BENCH_DOMAIN", "").trim().to_owned();
    let domain = if domain.is_empty() {
        format!("benchsdk{suffix}")
    } else {
        domain
    };
    let provisioned = env_str("BENCH_PROVISIONED", "0") == "1";
    let feed_names: Vec<String> = (0..feeds)
        .map(|index| {
            if feeds == 1 {
                format!("{domain}.events")
            } else {
                format!("{domain}.events{index}")
            }
        })
        .collect();

    let writer_names: Vec<String> = (0..writers)
        .map(|index| format!("benchsdk{suffix}w{index}"))
        .collect();
    // Provision domain, feeds, and one declared Writer per worker —
    // skipped when BENCH_PROVISIONED=1 marks existing objects.
    if !provisioned {
        let mut script = format!("CREATE DOMAIN {domain}; ");
        for feed in &feed_names {
            script.push_str(&format!("CREATE FEED {feed}; "));
        }
        for (index, name) in writer_names.iter().enumerate() {
            script.push_str(&format!(
                "CREATE WRITER {domain}.{name} TO {}; OPEN WRITER SESSION {domain}.{name}; ",
                feed_names[index % feeds]
            ));
        }
        client.wcl(&script).await?;
        pre_split(&client, &feed_names, env_u64("BENCH_RANGES", 1)).await?;
    }
    let use_schema = env_u64("BENCH_SCHEMA", 0) != 0;
    if use_schema && !provisioned {
        let schema_def = r#"{"type":"object","required":["id","amount","currency","pad"],"properties":{"id":{"type":"string","minLength":3},"amount":{"type":"number","minimum":0},"currency":{"type":"string","minLength":3},"pad":{"type":"string"}},"additionalProperties":false}"#;
        for feed in &feed_names {
            client
                .update_schema(
                    feed,
                    schema_def,
                    whitewater::SchemaTarget::Message,
                    whitewater::SchemaType::Json,
                    Some(whitewater::SchemaCompatibility::Backward),
                )
                .await?;
        }
    }
    if use_schema {
        client.set_schema_cache_ttl(std::time::Duration::from_secs(60));
    }

    // writer -> feed assignment determines per-feed expected read counts.
    let shares: Vec<u64> = (0..writers)
        .map(|index| {
            records_total / writers as u64 + u64::from(index < (records_total as usize % writers))
        })
        .collect();
    let expected_per_feed: Vec<u64> = (0..feeds)
        .map(|feed_index| {
            (0..writers)
                .filter(|writer| writer % feeds == feed_index)
                .map(|writer| shares[writer])
                .sum()
        })
        .collect();

    if mode != "read" {
        let stats = std::sync::Arc::new(WriteStats::default());
        let payload = if use_schema {
            let prefix = br#"{"id":"ord-000001","amount":125.5,"currency":"EUR","pad":""#;
            let suffix_json = br#""}"#;
            let pad_len = payload_bytes.saturating_sub(prefix.len() + suffix_json.len());
            let mut buf = Vec::with_capacity(payload_bytes);
            buf.extend_from_slice(prefix);
            buf.extend(std::iter::repeat_n(b'a', pad_len));
            buf.extend_from_slice(suffix_json);
            buf
        } else {
            vec![0xAB; payload_bytes]
        };
        let in_flight = env_u64("BENCH_IN_FLIGHT", 5) as usize;
        let mut feed_routes = Vec::with_capacity(feeds);
        for feed in &feed_names {
            feed_routes.push(resolve_range_routes(&client, feed, &endpoints).await);
        }
        let mut opened_writers = Vec::with_capacity(writers);
        for index in 0..writers {
            let full_w = format!("{domain}.{}", writer_names[index]);
            let w = client.bind_writer_at_epoch(&full_w, 1);
            let w = if binary_writes { w.binary_appends() } else { w };
            let w = if use_schema {
                w.with_schema_feed(&feed_names[index % feeds])
            } else {
                w
            };
            opened_writers.push(w);
        }
        for ep in &endpoints {
            let node_client = Client::http(vec![ep.clone()], &api_key)?;
            for _ in 0..30 {
                let r = resolve_range_routes(&node_client, &feed_names[0], &endpoints).await;
                if r.len() >= env_u64("BENCH_RANGES", 1) as usize {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        if use_schema {
            opened_writers[0]
                .validate_schema_once(b"k1", &payload)
                .await?;
        }
        let started = Instant::now();
        let mut handles = Vec::with_capacity(writers);
        for (index, writer) in opened_writers.into_iter().enumerate() {
            handles.push(tokio::spawn(write_worker(
                WriteWork {
                    autotuned: autotune.then_some(tune),
                    batched: batched_mode.then_some(whitewater::Batching {
                        linger: std::time::Duration::from_millis(env_u64("BENCH_LINGER_MS", 5)),
                        max_batch: env_u64("BENCH_BATCH", 512) as usize,
                        max_in_flight: in_flight,
                    }),
                    writer,
                    routes: feed_routes[index % feeds].clone(),
                    in_flight,
                    use_schema,
                    share: shares[index],
                    batch,
                    payload: payload.clone(),
                    base_index: records_total * 1_000 + index as u64 * records_total,
                },
                stats.clone(),
            )));
        }
        for handle in handles {
            handle.await?;
        }
        let elapsed = started.elapsed().as_secs_f64();
        let acknowledged = stats.acknowledged.load(Ordering::Relaxed);
        let errors = stats.errors.load(Ordering::Relaxed);
        let mut latencies = stats.latencies_ms.lock().expect("latencies").clone();
        latencies.sort_by(|a, b| a.partial_cmp(b).expect("latency"));
        let result = json!({
            "system": "whitewater-rust-sdk",
            "mode": "write",
            "records": acknowledged,
            "record_bytes": payload_bytes,
            "writers": writers,
            "batch": batch,
            "feeds": feeds,
            "schema": use_schema,
            "seconds": elapsed,
            "records_per_sec": acknowledged as f64 / elapsed,
            "mib_per_sec": (acknowledged * payload_bytes as u64) as f64 / elapsed / 1_048_576.0,
            "p50_ms": percentile(&latencies, 0.50),
            "p95_ms": percentile(&latencies, 0.95),
            "p99_ms": percentile(&latencies, 0.99),
            "errors": errors,
        });
        println!("BENCH_RESULT {result}");
    }

    if mode != "write" {
        let workers: Vec<_> = feed_names
            .iter()
            .enumerate()
            .map(|(index, feed)| {
                tokio::spawn(read_worker(
                    client.clone(),
                    feed.clone(),
                    expected_per_feed[index],
                    page_limit,
                    binary_read,
                ))
            })
            .collect();
        let mut records = 0u64;
        let mut bytes = 0u64;
        let mut max_elapsed = 0.0f64;
        for worker in workers {
            let (count, size, elapsed) = worker.await?.map_err(std::io::Error::other)?;
            records += count;
            bytes += size;
            max_elapsed = max_elapsed.max(elapsed);
        }
        let elapsed = max_elapsed.max(0.001);
        let result = json!({
            "system": "whitewater-rust-sdk",
            "mode": "read",
            "format": if binary_read { "binary" } else { "json" },
            "records": records,
            "feeds": feeds,
            "readers": feeds,
            "page_limit": page_limit,
            "seconds": elapsed,
            "records_per_sec": records as f64 / elapsed,
            "mib_per_sec": bytes as f64 / elapsed / 1_048_576.0,
        });
        println!("BENCH_RESULT {result}");
    }
    Ok(())
}
