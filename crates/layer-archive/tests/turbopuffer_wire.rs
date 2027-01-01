//! Export through the real turbopuffer client, against a local server that
//! answers the three calls an export makes the way turbopuffer does.
//!
//! This is the path a namespace takes out of turbopuffer. Its strong scan
//! returns the `vector` column only when the projection names it and the
//! namespace's schema was read through `prepare_strong_scan` in the last
//! minute; a scan left to its default projection comes back without vectors.
mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::extract::{Path, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use common::FakeEngine;
use layer_archive::export::{export, ExportOptions};
use layer_archive::manifest;
use layer_archive::restore::{restore, RestoreOptions};
use layer_archive::runs::{new_run_id, Run, RunKind};
use layer_archive::ArchiveStore;
use serde_json::{json, Value};
use vectorstore_core::s3::MockS3Client;
use vectorstore_core::turbopuffer::{HttpTurbopufferClient, TurbopufferClient};

const NS: &str = "contracts";

#[derive(Default)]
struct Upstream {
    rows: BTreeMap<String, Value>,
    queries: Mutex<Vec<Value>>,
    metadata_reads: Mutex<usize>,
}

fn schema() -> Value {
    json!({
        "id": {"type": "string"},
        "title": {"type": "string", "full_text_search": true, "filterable": true},
        "pages": {"type": "uint", "filterable": true},
        "tags": {"type": "[]string", "filterable": true},
        "vector": {"type": "[4]f32", "ann": {"distance_metric": "cosine_distance"}},
    })
}

async fn get_schema(Path(_): Path<String>) -> Json<Value> {
    Json(schema())
}

async fn get_metadata(State(upstream): State<Arc<Upstream>>, Path(_): Path<String>) -> Json<Value> {
    *upstream.metadata_reads.lock().unwrap() += 1;
    Json(json!({
        "schema": schema(),
        "approx_row_count": upstream.rows.len(),
        "approx_logical_bytes": 1024,
        "index": {"status": "up-to-date"},
    }))
}

/// `rank_by: ["id", "asc"]` pages, projected as turbopuffer projects them.
async fn query(
    State(upstream): State<Arc<Upstream>>,
    Path(_): Path<String>,
    Json(body): Json<Value>,
) -> Json<Value> {
    upstream.queries.lock().unwrap().push(body.clone());
    let after = body["filters"][2].as_str().map(str::to_string);
    let top_k = body["top_k"].as_u64().unwrap() as usize;
    let rows: Vec<Value> = upstream
        .rows
        .iter()
        .filter(|(id, _)| after.as_ref().is_none_or(|after| *id > after))
        .take(top_k)
        .map(|(id, row)| {
            let mut out = serde_json::Map::new();
            out.insert("id".into(), json!(id));
            for (name, value) in row.as_object().unwrap() {
                let included = match &body["include_attributes"] {
                    Value::Array(names) => names.iter().any(|n| n == name),
                    Value::Bool(all) => *all,
                    _ => false,
                };
                if included {
                    out.insert(name.clone(), value.clone());
                }
            }
            Value::Object(out)
        })
        .collect();
    Json(json!({"rows": rows, "billing": {"billable_logical_bytes_queried": 1}}))
}

async fn turbopuffer(rows: usize) -> (HttpTurbopufferClient, Arc<Upstream>) {
    let upstream = Arc::new(Upstream {
        rows: (0..rows)
            .map(|i| {
                (
                    format!("doc-{i:04}"),
                    json!({
                        "title": format!("agreement {i}"),
                        "pages": i,
                        "tags": ["contract"],
                        "vector": [i as f32, 0.5, -0.25, 1.0],
                    }),
                )
            })
            .collect(),
        ..Upstream::default()
    });
    let app = Router::new()
        .route("/v1/namespaces/{namespace}/schema", get(get_schema))
        .route("/v2/namespaces/{namespace}/metadata", get(get_metadata))
        .route("/v2/namespaces/{namespace}/query", post(query))
        .with_state(upstream.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (
        HttpTurbopufferClient::new("tpuf_test_key", &format!("http://{address}")),
        upstream,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turbopuffer_namespace_exports_with_its_vectors() {
    let (client, upstream) = turbopuffer(250).await;
    let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://bucket/layer");
    let mut options = ExportOptions::new(NS);
    options.page_size = 100;
    let mut run = Run::new(
        &store,
        &new_run_id(RunKind::Export),
        RunKind::Export,
        NS,
        "tpuf",
    );
    let report = export(&store, &client, &options, &mut run).await.unwrap();
    assert_eq!(report.rows, 250);

    // The metric came from the schema, with no option given.
    let manifest = manifest::read(&store, NS).await.unwrap().unwrap().manifest;
    assert_eq!(manifest.schema.vectors["vector"].metric, "cosine_distance");
    assert_eq!(manifest.schema.attributes["pages"].wire_type, "uint");

    // Every page was a strong, id-ordered query that named every column,
    // `vector` included, after the schema was prepared.
    assert!(*upstream.metadata_reads.lock().unwrap() >= 1);
    let queries = upstream.queries.lock().unwrap().clone();
    assert_eq!(
        queries.len(),
        3,
        "two full pages and the short page that ends the scan"
    );
    for query in &queries {
        assert_eq!(query["rank_by"], json!(["id", "asc"]));
        assert_eq!(query["consistency"]["level"], "strong");
        let mut names: Vec<&str> = query["include_attributes"]
            .as_array()
            .expect("the projection is a list of names")
            .iter()
            .map(|name| name.as_str().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, ["pages", "tags", "title", "vector"]);
    }
    assert_eq!(queries[1]["filters"], json!(["id", "Gt", "doc-0099"]));

    // The archive holds the vectors: a restore into another engine has them.
    let target = Arc::new(FakeEngine::new());
    let options = RestoreOptions::new(NS, "luxir", "luxir");
    let mut run = Run::new(
        &store,
        &new_run_id(RunKind::Restore),
        RunKind::Restore,
        NS,
        "luxir",
    );
    let restored = restore(&store, target.clone(), &options, &mut run)
        .await
        .unwrap();
    assert_eq!(restored.rows, 250);
    assert!(restored.verification.passed);
    let rows = target.rows(NS);
    assert_eq!(rows["doc-0007"]["vector"], json!([7.0, 0.5, -0.25, 1.0]));
    assert_eq!(rows["doc-0249"]["pages"], 249);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_default_projection_carries_no_vectors() {
    // Why the export names its columns: the same client, asked for a strong
    // page without a projection, returns rows with the vector withheld.
    let (client, _) = turbopuffer(3).await;
    let page = client
        .scan_page_strong(NS, None, 10, None, None)
        .await
        .unwrap();
    assert_eq!(page.documents.len(), 3);
    assert!(page
        .documents
        .iter()
        .all(|d| !d.attributes.contains_key("vector")));
    assert!(page.documents[0].attributes.contains_key("title"));

    // And naming `vector` without preparing the schema is refused, not guessed.
    let names = vec!["title".to_string(), "vector".to_string()];
    let unprepared = client
        .scan_page_strong(NS, None, 10, None, Some(&names))
        .await;
    assert!(unprepared.is_err());
    client.prepare_strong_scan(NS).await.unwrap();
    let page = client
        .scan_page_strong(NS, None, 10, None, Some(&names))
        .await
        .unwrap();
    assert_eq!(
        page.documents[2].attributes["vector"],
        json!([2.0, 0.5, -0.25, 1.0])
    );
}
