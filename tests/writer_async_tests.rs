//! FeedWriter::write()/write_event() — the always-async coalesced
//! write path. Mirrors the Java FeedWriter tests: per-record futures
//! resolve on majority commit, the pump coalesces queued writes into
//! append-batch commits, a stale epoch reopens and resubmits identical
//! request_ids, and a short-covering reply fails the batch whole.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use uuid::Uuid;

use whitewater::{Client, FeedEvent, SdkError, Transport, TransportReply};

/// Scripted transport: append-batch replies pop a queue, everything
/// else opens the writer session; falls back to one result per record.
struct WriteTransport {
    requests: Mutex<Vec<(String, String, Value)>>,
    batch_script: Mutex<VecDeque<(u16, Value)>>,
}

impl WriteTransport {
    fn new(script: Vec<(u16, Value)>) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            batch_script: Mutex::new(script.into()),
        })
    }

    fn batches(&self) -> Vec<Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, path, _)| path == "/v1/writers/append-batch")
            .map(|(_, _, body)| body.clone())
            .collect()
    }
}

#[async_trait]
impl Transport for WriteTransport {
    async fn request(
        &self,
        _base: &str,
        method: &str,
        path: &str,
        body: Option<&Value>,
        _api_key: &str,
    ) -> Result<TransportReply, SdkError> {
        let body = body.cloned().unwrap_or(Value::Null);
        self.requests
            .lock()
            .unwrap()
            .push((method.to_owned(), path.to_owned(), body.clone()));
        if path == "/v1/writers/append-batch" {
            if let Some((status, reply)) = self.batch_script.lock().unwrap().pop_front() {
                return Ok(TransportReply {
                    status,
                    body: reply,
                });
            }
            let records = body["records"].as_array().unwrap();
            let results: Vec<Value> = (0..records.len())
                .map(|i| {
                    json!({
                        "message_id": format!("00000000-0000-7000-8000-{:012}", i + 1),
                        "cursor": format!("c{}", i + 1),
                        "deduplicated": false,
                    })
                })
                .collect();
            return Ok(TransportReply {
                status: 200,
                body: json!({"results": results, "feedback": {}}),
            });
        }
        if path == "/v1/admin/wcl" {
            return Ok(TransportReply {
                status: 200,
                body: json!({"results": [{"data": {"session_epoch": 42}}]}),
            });
        }
        Ok(TransportReply {
            status: 200,
            body: json!({}),
        })
    }
}

fn client(transport: Arc<WriteTransport>) -> Client {
    Client::new(
        transport,
        vec!["http://node1".to_owned(), "http://node2".to_owned()],
        "test-key",
    )
    .expect("test client")
}

async fn writer(client: &Client) -> Arc<whitewater::FeedWriter<String, String>> {
    Arc::new(
        client
            .domain("orders")
            .unwrap()
            .feed("events")
            .unwrap()
            .writer("checkout")
            .await
            .expect("open writer"),
    )
}

#[tokio::test]
async fn write_coalesces_into_one_batch() {
    let transport = WriteTransport::new(vec![]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    let writer = Arc::new(writer.with_linger(Duration::from_millis(50)));
    let mut writes = Vec::new();
    for i in 0..3 {
        let writer = writer.clone();
        writes.push(tokio::spawn(async move {
            writer
                .write(format!("order-{i}"), format!("created-{i}"))
                .await
        }));
    }
    for write in writes {
        write.await.unwrap().unwrap();
    }
    let batches = transport.batches();
    assert_eq!(batches.len(), 1, "queued writes coalesced into one commit");
    let records = batches[0]["records"].as_array().unwrap();
    assert_eq!(records.len(), 3);
    for record in records {
        assert!(record["request_id"].is_string(), "stable request id pinned");
    }
    writer.close().await.unwrap();
}

#[tokio::test]
async fn write_splits_on_max_batch_records() {
    let transport = WriteTransport::new(vec![]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    let writer = Arc::new(
        writer
            .with_linger(Duration::from_secs(30))
            .with_max_batch_records(2),
    );
    let mut writes = Vec::new();
    for i in 0..3 {
        let writer = writer.clone();
        writes.push(tokio::spawn(async move {
            writer.write(format!("o-{i}"), "v".to_owned()).await
        }));
    }
    for write in writes {
        write.await.unwrap().unwrap();
    }
    let mut sizes: Vec<usize> = transport
        .batches()
        .iter()
        .map(|b| b["records"].as_array().unwrap().len())
        .collect();
    sizes.sort_unstable();
    assert_eq!(sizes, vec![1, 2]);
    writer.close().await.unwrap();
}

#[tokio::test]
async fn stale_epoch_reopens_and_resubmits_same_request_id() {
    let transport = WriteTransport::new(vec![(
        409,
        json!({"error": "fenced", "code": "stale_epoch"}),
    )]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    let outcome = writer
        .write("order-1".to_owned(), "v".to_owned())
        .await
        .unwrap();
    assert!(!outcome.message_id.is_nil());
    let batches = transport.batches();
    assert_eq!(batches.len(), 2, "resubmitted after reopen");
    let first = batches[0]["records"][0]["request_id"].as_str().unwrap();
    let second = batches[1]["records"][0]["request_id"].as_str().unwrap();
    assert_eq!(first, second, "stable request id survives the reopen");
    writer.close().await.unwrap();
}

#[tokio::test]
async fn unavailable_retries_then_succeeds() {
    let transport =
        WriteTransport::new(vec![(503, json!({"error": "down", "code": "unavailable"}))]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    writer
        .write("order-1".to_owned(), "v".to_owned())
        .await
        .unwrap();
    assert_eq!(transport.batches().len(), 2);
    writer.close().await.unwrap();
}

#[tokio::test]
async fn refusal_fails_every_pending_write() {
    let transport = WriteTransport::new(vec![
        (400, json!({"error": "bad", "code": "refused"})),
        (400, json!({"error": "bad", "code": "refused"})),
    ]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    let writer = Arc::new(writer.with_linger(Duration::from_millis(50)));
    let mut writes = Vec::new();
    for i in 0..2 {
        let writer = writer.clone();
        writes.push(tokio::spawn(async move {
            writer.write("o".to_owned(), format!("v{i}")).await
        }));
    }
    for write in writes {
        assert!(
            write.await.unwrap().is_err(),
            "refusal faults the pending write"
        );
    }
    writer.close().await.unwrap();
}

#[tokio::test]
async fn short_covering_reply_fails_the_batch() {
    let transport = WriteTransport::new(vec![(
        200,
        json!({
            "results": [{
                "message_id": "00000000-0000-7000-8000-000000000011",
                "cursor": "c1",
                "deduplicated": false
            }],
            "feedback": {}
        }),
    )]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    let writer = Arc::new(writer.with_linger(Duration::from_millis(50)));
    let mut writes = Vec::new();
    for i in 0..2 {
        let writer = writer.clone();
        writes.push(tokio::spawn(async move {
            writer.write("o".to_owned(), format!("v{i}")).await
        }));
    }
    for write in writes {
        let error = write.await.unwrap().unwrap_err();
        assert!(
            matches!(error, SdkError::Protocol(_)),
            "coverage mismatch surfaces Protocol, got {error:?}"
        );
    }
    writer.close().await.unwrap();
}

#[tokio::test]
async fn close_flushes_queued_writes() {
    let transport = WriteTransport::new(vec![]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    let writer = Arc::new(writer.with_linger(Duration::from_secs(30)));
    let pending = {
        let writer = writer.clone();
        tokio::spawn(async move { writer.write("order-1".to_owned(), "v".to_owned()).await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    writer.close().await.unwrap();
    let outcome = pending.await.unwrap().unwrap();
    assert!(!outcome.message_id.is_nil());
    assert_eq!(transport.batches().len(), 1, "close flushed the queue");
}

#[tokio::test]
async fn write_after_close_fails() {
    let transport = WriteTransport::new(vec![]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    writer.close().await.unwrap();
    let error = writer
        .write("o".to_owned(), "v".to_owned())
        .await
        .unwrap_err();
    assert!(matches!(error, SdkError::Refused(_)));
}

#[tokio::test]
async fn write_event_pins_request_id_and_metadata() {
    let transport = WriteTransport::new(vec![]);
    let client = client(transport.clone());
    let writer = writer(&client).await;
    let request_id = Uuid::new_v4();
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("source".to_owned(), b"api".to_vec());
    let mut event =
        FeedEvent::new("order-9".to_owned(), "created".to_owned()).with_request_id(request_id);
    event.metadata = metadata;
    writer.write_event(event).await.unwrap();
    let batches = transport.batches();
    let record = &batches[0]["records"][0];
    assert_eq!(record["request_id"], request_id.to_string());
    assert_eq!(
        record["metadata_base64"]["source"],
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"api")
    );
    writer.close().await.unwrap();
}
