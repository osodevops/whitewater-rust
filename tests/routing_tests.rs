//! Owner-direct routing by Node identity, typed `resource.exists`, and
//! the wire defaults a Writer picks per transport.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use uuid::Uuid;
use whitewater::{
    AppendItem, Client, HttpTransport, SdkError, Transport, TransportReply, DEFAULT_MAX_PAGE_SIZE,
};

/// Answers `/health` per base, OPEN WRITER SESSION with one range owned
/// by `owner`, and append-batch with one outcome per record — recording
/// which base each append-batch hit.
struct RoutedTransport {
    identities: Vec<(&'static str, &'static str)>,
    owner: &'static str,
    appends: Mutex<Vec<String>>,
}

#[async_trait]
impl Transport for RoutedTransport {
    async fn request(
        &self,
        base: &str,
        _method: &str,
        path: &str,
        body: Option<&Value>,
        _api_key: &str,
    ) -> Result<TransportReply, SdkError> {
        let reply = match path {
            "/health" => match self.identities.iter().find(|(b, _)| *b == base) {
                Some((_, id)) => json!({ "status": "ok", "storage_node_id": id }),
                None => json!({ "status": "ok" }),
            },
            "/v1/admin/wcl" => json!({ "results": [{ "data": {
                "session_epoch": 1,
                "route_epoch": 5,
                "range_routes": [{ "owner": self.owner, "end_exclusive": null }],
            }}]}),
            "/v1/writers/append-batch" => {
                self.appends.lock().unwrap().push(base.to_owned());
                let n = body
                    .and_then(|b| b.get("records"))
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len);
                let results: Vec<Value> = (0..n)
                    .map(|_| json!({ "message_id": Uuid::nil().to_string(), "cursor": "c", "deduplicated": false }))
                    .collect();
                json!({ "results": results, "feedback": { "route_epoch": 5 } })
            }
            "/v1/state-stores/lookup" => json!({ "found": false }),
            _ => json!({}),
        };
        Ok(TransportReply {
            status: 200,
            body: reply,
        })
    }
}

fn item(key: &str) -> AppendItem {
    AppendItem {
        request_id: Uuid::new_v4(),
        key: key.as_bytes().to_vec(),
        payload: b"v".to_vec(),
        event_time_ns: 1,
        metadata: BTreeMap::new(),
    }
}

fn client(transport: Arc<RoutedTransport>) -> Client {
    Client::new(
        transport,
        vec![
            "http://a".to_owned(),
            "http://b".to_owned(),
            "http://c".to_owned(),
        ],
        "test-key",
    )
    .expect("client")
}

#[tokio::test]
async fn range_owners_map_to_the_endpoint_reporting_that_identity() {
    let transport = Arc::new(RoutedTransport {
        identities: vec![
            ("http://a", "control-7"),
            ("http://b", "control-9"),
            ("http://c", "control-1"),
        ],
        owner: "control-9",
        appends: Mutex::new(Vec::new()),
    });
    let client = client(transport.clone());
    assert_eq!(
        client.endpoint_for_node("control-9").await.as_deref(),
        Some("http://b")
    );
    let writer = client
        .domain("orders")
        .unwrap()
        .writer("ingest")
        .await
        .unwrap();
    writer
        .append_items(&[item("k1"), item("k2")])
        .await
        .unwrap();
    assert_eq!(
        *transport.appends.lock().unwrap(),
        vec!["http://b".to_owned()]
    );
}

#[tokio::test]
async fn an_owner_no_endpoint_reports_is_never_guessed_from_its_name() {
    // "node3" would match the third base under name-suffix guessing.
    let transport = Arc::new(RoutedTransport {
        identities: vec![("http://a", "control-7"), ("http://b", "control-9")],
        owner: "whitewater-node3",
        appends: Mutex::new(Vec::new()),
    });
    let client = client(transport.clone());
    assert_eq!(client.endpoint_for_node("whitewater-node3").await, None);
    let writer = client
        .domain("orders")
        .unwrap()
        .writer("ingest")
        .await
        .unwrap();
    writer.append_items(&[item("k1")]).await.unwrap();
    assert_ne!(transport.appends.lock().unwrap()[0], "http://c");
}

#[test]
fn resource_exists_maps_to_a_typed_error() {
    let transport = Arc::new(RoutedTransport {
        identities: vec![],
        owner: "x",
        appends: Mutex::new(Vec::new()),
    });
    drop(transport);
    let error = whitewater_map_error_probe(
        400,
        json!({ "error": "resource already exists: Feed a.b", "code": "resource.exists" }),
    );
    assert!(matches!(error, SdkError::AlreadyExists(_)));
    let loose = whitewater_map_error_probe(400, json!({ "error": "acknowledgement exists" }));
    assert!(matches!(loose, SdkError::Refused(_)));
}

/// `map_error` is crate-private; drive it through a one-reply transport.
fn whitewater_map_error_probe(status: u16, body: Value) -> SdkError {
    struct One(Mutex<Option<(u16, Value)>>);
    #[async_trait]
    impl Transport for One {
        async fn request(
            &self,
            _: &str,
            _: &str,
            _: &str,
            _: Option<&Value>,
            _: &str,
        ) -> Result<TransportReply, SdkError> {
            let (status, body) = self.0.lock().unwrap().take().unwrap();
            Ok(TransportReply { status, body })
        }
    }
    let client = Client::new(
        Arc::new(One(Mutex::new(Some((status, body))))),
        vec!["http://a".into()],
        "k",
    )
    .unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(client.wcl("SHOW FEEDS;"))
        .unwrap_err()
}

#[test]
fn binary_appends_default_only_where_the_transport_speaks_them() {
    assert!(HttpTransport::new().unwrap().supports_binary_appends());
    let scripted = RoutedTransport {
        identities: vec![],
        owner: "x",
        appends: Mutex::new(Vec::new()),
    };
    assert!(
        !scripted.supports_binary_appends(),
        "custom transports keep JSON"
    );
    assert_eq!(DEFAULT_MAX_PAGE_SIZE, 1000);
}
