use super::schema::{FieldKind, Scalar, Schema};
use super::*;

fn message(error: TurbopufferError) -> String {
    match error {
        TurbopufferError::Response(response) => String::from_utf8(response.body).unwrap(),
        error => error.to_string(),
    }
}

#[test]
fn names_round_trip_and_never_collide() {
    for ns in [
        "docs",
        "my_ns",
        "Scratch-lyr-88.v2",
        "_private",
        "a__b",
        "hx_6161",
        "lx_products",
        "main",
    ] {
        let collection = names::collection(ns).unwrap();
        assert!(!collection.contains("__"), "{collection}");
        assert!(!collection.starts_with('_'), "{collection}");
        assert!(collection
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'));
        assert_eq!(names::namespace(&collection).as_deref(), Some(ns));
    }
    assert!(names::namespace("lx_products").is_none());
    assert!(names::collection("lx_products").unwrap().starts_with("hx_"));
    assert!(names::valid_native_name(&"x".repeat(252)));
    assert!(!names::valid_native_name(&"x".repeat(253)));
    assert_eq!(names::collection("docs").unwrap(), "docs");
    assert!(names::namespace(META_COLLECTION).is_none());
    assert!(names::namespace(admin::PINNING_COLLECTION).is_none());
    let client = LuxirClient::new("http://127.0.0.1:1").unwrap();
    assert_eq!(
        client
            .url(Some(admin::PINNING_COLLECTION), "_update")
            .unwrap()
            .path(),
        "/collections/hevlayer__pinning/_update"
    );
    assert!(message(names::collection(&"x".repeat(129)).unwrap_err()).contains("namespace.name"));
    for attribute in [
        "title",
        "Title_2",
        "_hevlayer_parent_id",
        "with-dash",
        "hx_x",
        "x__y",
    ] {
        let field = names::field(attribute).unwrap();
        assert!(
            field.as_bytes()[0].is_ascii_alphabetic() && !field.contains("__"),
            "{field}"
        );
        assert_eq!(names::attribute(&field).as_deref(), Some(attribute));
    }
    assert!(names::attribute("title__fts").is_none());
    assert!(names::attribute("_version_").is_none());
}

#[test]
fn schema_maps_types_and_refuses_changes() {
    let fts = schema::wire_field(
        "body",
        &json!({"type":"string","full_text_search":true}),
        "cosine_distance",
    )
    .unwrap();
    let native = schema::native_field(&fts);
    assert_eq!(native["type"], "string");
    assert_eq!(native["stored"], true);
    assert_eq!(native["variants"]["fts"]["type"], "text");
    for (wire, metric) in [
        ("cosine_distance", "cosine"),
        ("dot_product", "ip"),
        ("euclidean_squared", "l2"),
    ] {
        let kind = schema::wire_field("v", &json!("[3]f32"), wire).unwrap();
        assert_eq!(
            kind,
            FieldKind::Vector {
                dims: 3,
                metric: metric.into(),
                precision: schema::Precision::F32,
                multi: false,
            }
        );
    }
    assert_eq!(
        schema::wire_field("tags", &json!({"type":"[]string"}), "cosine_distance").unwrap(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: true,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        }
    );
    for (wire, metric, precision) in [
        ("cosine_distance", "cosine", schema::Precision::F32),
        ("dot_product", "ip", schema::Precision::F16),
    ] {
        let typ = if precision == schema::Precision::F16 {
            "[][3]f16"
        } else {
            "[][3]f32"
        };
        let kind = schema::wire_field("mv", &json!({"type": typ}), wire).unwrap();
        assert_eq!(
            kind,
            FieldKind::Vector {
                dims: 3,
                metric: metric.into(),
                precision,
                multi: true,
            }
        );
    }
    for (definition, feature) in [
        (
            json!({"type":"uuid","full_text_search":true}),
            "schema.full_text_search",
        ),
        (
            json!({"type":"string","embed":{"model":"m"}}),
            "schema.embed",
        ),
        (
            json!({"type":"string","full_text_search":{"language":"german","stemming":true}}),
            "schema.full_text_search",
        ),
    ] {
        let error = message(schema::wire_field("f", &definition, "cosine_distance").unwrap_err());
        assert!(
            error.contains(&format!("UnsupportedByStore: luxir: {feature}")),
            "{definition}: {error}"
        );
    }
    let int = FieldKind::Scalar {
        scalar: Scalar::Int,
        multi: false,
        fts: false,
        fuzzy: false,
        filterable: true,
        text: schema::Text::default(),
    };
    let string = FieldKind::Scalar {
        scalar: Scalar::String,
        multi: false,
        fts: false,
        fuzzy: false,
        filterable: true,
        text: schema::Text::default(),
    };
    assert!(schema::compatible(&int, &int));
    assert!(!schema::compatible(&int, &string));
    assert_eq!(schema::infer("n", &json!(3), None).unwrap(), Some(int));
    assert!(schema::infer("vector", &json!([1.0, 2.0]), None).is_err());
    assert_eq!(schema::infer("x", &Value::Null, None).unwrap(), None);
}

#[test]
fn declared_types_round_trip_through_native_schema() {
    for (typ, value) in [
        ("string", json!("words")),
        ("int", json!(-7)),
        ("uint", json!(7)),
        ("float", json!(1.25)),
        ("bool", json!(true)),
        ("[]string", json!(["a", "b"])),
        ("[]int", json!([-7, 1])),
        ("[]uint", json!([7, 1])),
        ("[]float", json!([1, 1.25])),
        ("[]bool", json!([true, false, true])),
        ("[2]f32", json!([0.25, 0.75])),
    ] {
        let kind = schema::wire_field("field", &json!(typ), "cosine_distance").unwrap();
        let schema = Schema::from_native(&json!({
            "fields": {"field": schema::native_field(&kind)}
        }))
        .unwrap();
        assert_eq!(schema.fields["field"], kind);
        assert_eq!(schema.to_wire()["field"]["type"], typ);
        let native = wire::encode_doc(json!({"field": value}), &schema).unwrap();
        assert_eq!(wire::decode_doc(native, &schema)["field"], value);
    }
    let kind = schema::wire_field(
        "field",
        &json!({"type": "string", "filterable": false}),
        "cosine_distance",
    )
    .unwrap();
    assert_eq!(schema::native_field(&kind)["index"], "none");
}

#[tokio::test]
async fn query_shape_rejections_have_routes() {
    let client = LuxirClient::new("http://127.0.0.1:28181").unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(test_schema()));
    for (request, feature) in [
        (
            json!({"aggregate_by": {"n": ["Count"]}, "group_by": ["vector"]}),
            "aggregate_by",
        ),
        (
            json!({"limit": {"per": {"attributes": ["category"], "limit": 1}, "total": 2, "unknown": true}}),
            "unknown",
        ),
    ] {
        let path = "/v2/namespaces/test/query";
        let response = client
            .passthrough("POST", path, None, Some(request))
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 422, "{body}");
        assert_eq!(body["error"], "UnsupportedByStore");
        assert_eq!(body["store"], "luxir");
        assert_eq!(body["route"], "queryNamespace");
        assert_eq!(body["feature"], feature);
        assert_eq!(
            body["message"],
            format!("UnsupportedByStore: luxir: {feature}")
        );
    }
}

#[test]
fn metadata_idle_and_omitted_counters_are_stable() {
    for collection in [
        json!({}),
        json!({"shards":[{}, {"index":{"inverters_idle":4, "inverters_busy":0,
            "active_merges":0, "totals":{"segments":2,"committed_segments":2}}}]}),
    ] {
        let meta = parse_metadata_body(metadata_from_stats(&test_schema(), &collection, 0));
        assert_eq!(meta.index_status, IndexStatus::Stable);
        assert_eq!(meta.unindexed_bytes, Some(0));
        assert_eq!(
            meta.raw["index"],
            json!({"status":"up-to-date","unindexed_bytes":0})
        );
        assert_eq!(
            meta.raw["layer"]["indexing"],
            json!({
                "lexical":{"status":"up-to-date","active_inverters":0,"pending_merges":0,
                    "uncommitted_segments":0,"retained_delete_bytes":0},
                "vector":{"status":"up-to-date","builds_in_flight":0,"unindexed_docs":null}
            })
        );
    }
}

#[test]
fn metadata_each_writer_counter_independently_marks_lexical_updating() {
    for index in [
        json!({"inverters_busy":1}),
        json!({"inverters_flushing":1}),
        json!({"totals":{"segments":1}}),
        json!({"active_merges":1}),
        json!({"retained_delete_bytes":32}),
    ] {
        let collection = json!({"shards":[{"index":index}]});
        let meta = parse_metadata_body(metadata_from_stats(&test_schema(), &collection, 0));
        assert_eq!(meta.index_status, IndexStatus::Updating);
        assert_eq!(meta.unindexed_bytes, None);
        assert_eq!(
            meta.raw["index"],
            json!({"status":"updating","unindexed_bytes":null})
        );
        assert_eq!(
            meta.raw["layer"]["indexing"]["lexical"]["status"],
            "updating"
        );
        assert_eq!(
            meta.raw["layer"]["indexing"]["vector"]["status"],
            "up-to-date"
        );
    }
}

#[test]
fn metadata_sums_writer_activity_and_clamps_segment_lag_per_shard() {
    let collection = json!({"shards":[
        {"index":{"totals":{"segments":1,"committed_segments":3},"inverters_busy":2,
                  "active_merges":1,"retained_delete_bytes":8}},
        {"index":{"totals":{"segments":5,"committed_segments":2},"inverters_flushing":1,
                  "active_merges":2,"retained_delete_bytes":16}}
    ]});
    let raw = metadata_from_stats(&test_schema(), &collection, 0);
    assert_eq!(
        raw["layer"]["indexing"]["lexical"],
        json!({"status":"updating",
        "uncommitted_segments":3,"active_inverters":3,"pending_merges":3,"retained_delete_bytes":24})
    );
}

#[tokio::test]
async fn metadata_v1_and_head_report_vector_builds_independently() {
    use axum::{routing::get, Json, Router};
    let app = Router::new()
        .route(
            "/collections/test/_schema",
            get(|| async {
                Json(json!({"fields":{"vector":{"type":"vector","dims":2,"metric":"cosine"}}}))
            }),
        )
        .route(
            "/collections/test/_stats",
            get(|| async {
                Json(json!({"collections":[{"name":"test","shards":[{"index":{}}]}]}))
            }),
        )
        .route(
            "/_stats",
            get(|| async { Json(json!({"service":{"vector_build":{"in_flight":2,"ok":12}}})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let raw = client
        .wire("GET", "/v1/namespaces/test/metadata", None, None)
        .await
        .unwrap();
    let meta = client.head_namespace("test").await.unwrap();
    server.abort();
    assert_eq!(meta.raw, raw);
    assert_eq!(meta.index_status, IndexStatus::Updating);
    assert_eq!(meta.unindexed_bytes, None);
    assert_eq!(raw["index"]["status"], "updating");
    assert_eq!(raw["layer"]["indexing"]["lexical"]["status"], "up-to-date");
    assert_eq!(
        raw["layer"]["indexing"]["vector"],
        json!({
            "status":"updating","builds_in_flight":2,"unindexed_docs":null
        })
    );
}

#[test]
fn metadata_uses_live_docs_and_each_stored_vector_metric() {
    let schema = Schema::from_native(&json!({"fields": {
        "vector": {"type": "vector", "dims": 2, "metric": "cosine"},
        "other": {"type": "vector", "dims": 3, "metric": "ip"},
        "third": {"type": "vector", "dims": 4, "metric": "l2"},
        "label": {"type": "string"}
    }}))
    .unwrap();
    let metadata = metadata_from_stats(
        &schema,
        &json!({"totals": {"live_docs": 2, "committed_bytes": 64}}),
        0,
    );
    assert_eq!(metadata["approx_num_rows"], 2);
    assert_eq!(metadata["approx_row_count"], 2);
    assert_eq!(metadata["approx_logical_bytes"], 64);
    assert_eq!(metadata["index"]["status"], "up-to-date");
    assert_eq!(
        metadata["schema"]["vector"],
        json!({
            "type": "[2]f32", "ann": {"distance_metric": "cosine_distance"}
        })
    );
    assert_eq!(
        metadata["schema"]["other"]["ann"]["distance_metric"],
        "dot_product"
    );
    assert_eq!(
        metadata["schema"]["third"]["ann"]["distance_metric"],
        "euclidean_squared"
    );
    assert_eq!(metadata["schema"]["label"], schema.to_wire()["label"]);
    assert_eq!(schema.to_wire()["vector"]["ann"], true);
}

#[tokio::test]
async fn native_wire_rejections_have_routes() {
    let client = LuxirClient::new("http://127.0.0.1:28181").unwrap();
    for (method, path, route, feature) in [
        (
            "POST",
            "/v2/namespaces/test",
            "writeNamespace",
            "url_parameters",
        ),
        (
            "POST",
            "/v2/namespaces/test/query",
            "queryNamespace",
            "url_parameters",
        ),
        (
            "GET",
            "/v1/namespaces/test/schema",
            "getTurbopufferNamespaceSchema",
            "url_parameters",
        ),
    ] {
        let response = client
            .passthrough(method, path, Some("unsupported=1"), None)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 422);
        assert_eq!(body["store"], "luxir");
        assert_eq!(body["route"], route);
        assert_eq!(body["feature"], feature);
        assert_eq!(
            body["message"],
            format!("UnsupportedByStore: luxir: {feature}")
        );
    }
}

fn test_schema() -> Schema {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(
        "category".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "tags".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: true,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "vector".into(),
        FieldKind::Vector {
            dims: 2,
            metric: "cosine".into(),
            precision: schema::Precision::F32,
            multi: false,
        },
    );
    Schema {
        fields,
        id_uuid: false,
        array_eq: Default::default(),
    }
}

fn sort_test_schema() -> Schema {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(
        "score".into(),
        FieldKind::Scalar {
            scalar: Scalar::Int,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "category".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "vector".into(),
        FieldKind::Vector {
            dims: 2,
            metric: "cosine".into(),
            precision: schema::Precision::F32,
            multi: false,
        },
    );
    Schema {
        fields,
        id_uuid: false,
        array_eq: Default::default(),
    }
}

#[test]
fn filters_translate_or_name_their_feature() {
    let schema = test_schema();
    assert_eq!(
        filter::translate(&json!(["category", "Eq", "a"]), &schema).unwrap(),
        json!({"any_of":{"field":"category","values":["a"]}})
    );
    assert_eq!(
        filter::translate(&json!(["tags", "ContainsAny", ["x", "y"]]), &schema).unwrap(),
        json!({"any_of":{"field":"tags","values":["x","y"]}})
    );
    let not = filter::translate(&json!(["category", "NotIn", ["a"]]), &schema).unwrap();
    assert!(not["boolean"]["prohibited"].is_array(), "{not}");
    assert_eq!(
        filter::translate(&json!(["category", "Regex", "a.*"]), &schema).unwrap(),
        json!({"regex":{"field":"category__self","pattern":"a.*"}})
    );
    assert_eq!(
        filter::translate(&json!(["category", "IRegex", "a.*"]), &schema).unwrap(),
        json!({"regex":{"field":"category__self","pattern":"[aA].*"}})
    );
    for (filter, feature) in [
        (json!(["tags", "Eq", "x"]), "array_filters"),
        (json!(["category", "Contains", "x"]), "array_filters"),
        (json!(["vector", "Eq", 1]), "advanced_filters"),
    ] {
        let error = message(filter::translate(&filter, &schema).unwrap_err());
        assert!(
            error.contains(&format!("UnsupportedByStore: luxir: {feature}")),
            "{filter}: {error}"
        );
    }
}

#[test]
fn negated_knn_filters_search_every_live_document() {
    let schema = test_schema();
    let request = wire::top_docs(
        &json!({"rank_by":["vector","ANN",[1.0,0.0]],"top_k":2,"filters":["category","NotEq","a"]}),
        &schema,
    )
    .unwrap();
    assert!(wire::has_negated_knn(&request.body));
    let mut body = request.body;
    wire::widen_negated_knn(&mut body, 500);
    assert_eq!(body["query"]["knn"]["k"], 500);
    assert_eq!(body["query"]["knn"]["exact"], true);
    assert_eq!(body["limit"], 2);
    let positive = wire::top_docs(
        &json!({"rank_by":["vector","ANN",[1.0,0.0]],"filters":["category","Eq","a"]}),
        &schema,
    )
    .unwrap();
    assert!(!wire::has_negated_knn(&positive.body));
}

#[test]
fn query_keys_outside_the_contract_name_their_feature() {
    let schema = test_schema();
    for (body, feature) in [
        (
            json!({"rank_by":["vector","ANN",[1.0,0.0]],"cursor":"a"}),
            "search_after",
        ),
        (
            json!({"rank_by":["vector","ANN",[1.0,0.0]],"group_by":["category"]}),
            "aggregate_by",
        ),
        (
            json!({"rank_by":["vector","ANN",[[1.0,0.0]]]}),
            "multivector",
        ),
    ] {
        let error = message(wire::top_docs(&body, &schema).err().unwrap());
        assert!(
            error.contains(&format!("UnsupportedByStore: luxir: {feature}")),
            "{body}: {error}"
        );
    }
    // Sum/Max/Product are supported via ScoreCombination::parse in mod.rs;
    // top_docs still rejects after leg validation, but legs fail first here.
    let sum_err = wire::top_docs(&json!({"rank_by":["Sum",[["a","BM25","x"]]]}), &schema)
        .err()
        .unwrap();
    assert!(
        message(sum_err).contains("attribute 'a' is not full_text_search"),
        "Sum leg validation rejects invalid fields"
    );
    assert!(LuxirClient::new("http://secret@localhost/").is_err());
    assert!(LuxirClient::new("http://localhost:9400").is_ok());
}

#[test]
fn multivector_schema_infer_encode_and_query() {
    let mv_field =
        schema::wire_field("vectors", &json!({"type":"[][2]f32"}), "cosine_distance").unwrap();
    assert_eq!(
        mv_field,
        FieldKind::Vector {
            dims: 2,
            metric: "cosine".into(),
            precision: schema::Precision::F32,
            multi: true,
        }
    );
    let native = schema::native_field(&mv_field);
    assert_eq!(native["type"], "vector");
    assert_eq!(native["dims"], 2);
    assert_eq!(native["multi"], true);
    let schema_json =
        schema::native_schema([("vectors".into(), native.clone())].into_iter().collect());
    let parsed = Schema::from_native(&schema_json).unwrap();
    assert_eq!(parsed.fields["vectors"], mv_field);
    assert_eq!(parsed.to_wire()["vectors"]["type"], "[][2]f32");

    let inferred = schema::infer(
        "vectors",
        &json!([[0.1, 0.2], [0.3, 0.4]]),
        Some("cosine_distance"),
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        inferred,
        FieldKind::Vector {
            dims: 2,
            multi: true,
            ..
        }
    ));

    let mut fields = std::collections::BTreeMap::new();
    fields.insert("vectors".into(), mv_field.clone());
    let schema = Schema {
        fields,
        id_uuid: false,
        array_eq: Default::default(),
    };
    let doc =
        wire::encode_doc(json!({"id":"row","vectors":[[1.0,2.0],[3.0,4.0]]}), &schema).unwrap();
    assert_eq!(doc["vectors"], json!([[1.0, 2.0], [3.0, 4.0]]));

    assert!(wire::encode_doc(json!({"id":"row","vectors":[1.0,2.0]}), &schema).is_err());
    assert!(wire::encode_doc(json!({"id":"row","vectors":[[1.0,2.0],[3.0]]}), &schema).is_err());
    assert!(wire::encode_doc(json!({"id":"row","vectors":[]}), &schema).is_err());

    let request = wire::top_docs(
        &json!({"rank_by":["vectors","ANN",[[1.0,0.0]]],"top_k":5}),
        &schema,
    )
    .unwrap();
    assert_eq!(request.body["query"]["knn"]["query"], json!([1.0, 0.0]));
    assert_eq!(request.body["query"]["knn"]["field"], "vectors");
    assert!(request.extra_query_vectors.is_empty());
    assert!(matches!(
        request.score,
        wire::Score::Distance(wire::Metric::Cosine)
    ));

    let request = wire::top_docs(
        &json!({"rank_by":["vectors","ANN",[[1.0,0.0],[0.0,1.0]]],"top_k":5}),
        &schema,
    )
    .unwrap();
    assert_eq!(request.body["query"]["knn"]["query"], json!([1.0, 0.0]));
    assert_eq!(request.extra_query_vectors, vec![json!([0.0, 1.0])]);

    let err = wire::top_docs(
        &json!({"rank_by":["vectors","ANN",[1.0,0.0]],"top_k":5}),
        &schema,
    )
    .err()
    .unwrap();
    assert!(message(err).contains("invalid vector"));
}

#[test]
fn typed_ids_round_trip_and_preserve_integer_order() {
    let integers = [
        json!(i64::MIN),
        json!(-1),
        json!(0),
        json!(1),
        json!(u64::MAX),
    ];
    let keys = integers
        .iter()
        .map(|id| wire::row_id(id).unwrap())
        .collect::<Vec<_>>();
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    for (id, key) in integers.into_iter().zip(keys) {
        assert_eq!(wire::decode_id(json!(key)), id);
        let key_as_string = json!(key);
        let escaped_key = wire::row_id(&key_as_string).unwrap();
        assert_ne!(json!(escaped_key), key_as_string);
        assert_eq!(wire::decode_id(json!(escaped_key)), key_as_string);
    }
    assert_eq!(wire::row_id(&json!("1")).unwrap(), "1");
    assert_eq!(wire::decode_id(json!("1")), json!("1"));
    assert!(wire::row_id(&json!(1.5)).is_err());
}

#[test]
fn sdk_float32_write_vectors_infer_and_encode_as_vectors() {
    let encoded = json!("AACAPwAAAMA="); // [1.0, -2.0]
    let kind = schema::infer("vector", &encoded, Some("cosine_distance"))
        .unwrap()
        .unwrap();
    assert!(matches!(kind, FieldKind::Vector { dims: 2, .. }));
    let schema = Schema {
        fields: BTreeMap::from([("vector".into(), kind)]),
        id_uuid: false,
        array_eq: Default::default(),
    };
    let doc = wire::encode_doc(json!({"id":"row","vector":encoded}), &schema).unwrap();
    assert_eq!(doc["vector"], json!([1.0, -2.0]));
    for invalid in ["", "not base64", "AA==", "AACAfw==", "AADAfw=="] {
        assert!(wire::write_vector(&json!(invalid)).is_err(), "{invalid}");
    }
    assert!(wire::encode_doc(json!({"id":"row","vector":"AACAPw=="}), &schema).is_err());
}

#[test]
fn exact_knn_and_scalar_globs_translate() {
    let schema = test_schema();
    let request = wire::top_docs(
        &json!({"rank_by": ["vector", "kNN", [1.0, 0.0]],
            "limit": 2, "filters": ["category", "NotGlob", "a?"]}),
        &schema,
    )
    .unwrap();
    assert_eq!(request.body["query"]["knn"]["exact"], true);
    assert_eq!(
        request
            .body
            .pointer("/filter/0/boolean/prohibited/0/wildcard"),
        Some(&json!({"field":"category__self","pattern":"a?"}))
    );
    assert!(wire::has_negated_knn(&request.body));
    assert!(filter::translate(&json!(["tags", "Glob", "a*"]), &schema).is_err());
    assert!(filter::translate(&json!(["category", "ContainsAllTokens", "a"]), &schema).is_err());
}

#[test]
fn f16_schema_validation_and_hybrid_translation() {
    for ty in ["[0]f16", "[-1]f16", "[]f16", "[x]f16", "[4294967296]f16"] {
        let error = schema::wire_field("vector", &json!(ty), "cosine_distance").unwrap_err();
        assert!(message(error).contains("vector dimensions"), "{ty}");
    }
    for option in ["full_text_search", "ann", "filterable"] {
        let definition = json!({"type": "[1024]f16", option: option != "ann"});
        let error = schema::wire_field("vector", &definition, "cosine_distance").unwrap_err();
        assert!(message(error).contains("schema.vector_options"), "{option}");
    }

    let field =
        |name, definition| schema::wire_field(name, &definition, "cosine_distance").unwrap();
    let half = field("vector", json!({"type":"[1024]f16", "ann":true}));
    let full = field("other", json!("[1024]f32"));
    let text = field("title", json!({"type":"string","full_text_search":true}));
    let native = schema::native_schema(
        [
            ("vector".into(), schema::native_field(&half)),
            ("other".into(), schema::native_field(&full)),
            ("title".into(), schema::native_field(&text)),
        ]
        .into_iter()
        .collect(),
    );
    assert_eq!(native["fields"]["vector"]["type"], "vector");
    assert_eq!(native["fields"]["vector"]["dims"], 1024);
    let schema = Schema::from_native(&native).unwrap();
    assert_eq!(schema.fields["vector"], half);
    assert_eq!(schema.fields["other"], full);
    assert!(!schema::compatible(&half, &full));
    assert_eq!(
        schema.to_wire()["vector"],
        json!({"type":"[1024]f16","ann":true})
    );
    assert_eq!(schema.to_wire()["other"]["type"], "[1024]f32");
    assert_eq!(
        super::metadata_from_stats(&schema, &json!({}), 0)["schema"]["vector"]["type"],
        "[1024]f16"
    );

    let vector = json!(vec![0.375; 1024]);
    let row = json!({"id": "a", "vector": vector, "title": "search"});
    let doc = wire::encode_doc(row.clone(), &schema).unwrap();
    assert_eq!(doc["vector"], vector);
    assert_eq!(wire::decode_doc(doc, &schema), row);
    assert!(wire::encode_doc(json!({"id":"a","vector":[1.0]}), &schema).is_err());

    let (request, weights) = wire::fusion(
        &json!({
            "queries": [
                {"rank_by": ["vector", "ANN", vector], "limit": 5},
                {"rank_by": ["title", "BM25", "search"], "limit": 5}
            ],
            "rerank_by": ["RRF"]
        }),
        &schema,
    )
    .unwrap();
    assert_eq!(weights, None);
    let sources = &request["ops"]["hybrid"]["fusion"]["sources"];
    assert_eq!(
        sources["leg0"]["query"]["knn"],
        json!({"field":"vector","query":vector,"k":5})
    );
    assert_eq!(
        sources["leg1"]["query"]["match"],
        json!({"field":"title","val":"search"})
    );
}

#[test]
fn weighted_rrf_validates_arity_and_preserves_leg_limits() {
    let schema = test_schema();
    let mut query = json!({
        "queries": [
            {"rank_by": ["vector", "ANN", [1.0, 0.0]], "limit": 2},
            {"rank_by": ["vector", "kNN", [0.0, 1.0]], "limit": 17}
        ],
        "rerank_by": ["RRF", {"weights": [2, 0]}]
    });
    let (request, weights) = wire::fusion(&query, &schema).unwrap();
    assert_eq!(weights, Some(vec![2.0, 0.0]));
    let fusion = &request["ops"]["hybrid"]["fusion"];
    assert_eq!(fusion["limit"], 17);
    assert_eq!(fusion["sources"]["leg0"]["limit"], 2);
    assert_eq!(fusion["sources"]["leg1"]["limit"], 17);
    for invalid in [json!([1]), json!([0, 0]), json!([-1, 2]), json!([1, "2"])] {
        query["rerank_by"][1]["weights"] = invalid;
        assert!(wire::fusion(&query, &schema).is_err(), "{query}");
    }
}

#[test]
fn per_group_limit_preserves_rank_and_trims_internal_attributes() {
    let schema = test_schema();
    let body = json!({"limit":{"per":{"attributes":["category"],"limit":1},"total":3}});
    let limit = wire::PerGroupLimit::parse(&body, &schema).unwrap().unwrap();
    let rows = vec![
        json!({"id":"a","category":"red","$dist":0.1}),
        json!({"id":"b","category":"red","$dist":0.1}),
        json!({"id":"c","$dist":0.2}),
        json!({"id":"d","category":null,"$dist":0.3}),
        json!({"id":"e","category":"blue","$dist":0.4}),
        json!({"id":"f","category":"green","$dist":0.5}),
    ];
    assert_eq!(
        limit.select(rows, &[&"category".into()]),
        vec![
            json!({"id":"a","$dist":0.1}),
            json!({"id":"c","$dist":0.2}),
            json!({"id":"e","$dist":0.4})
        ],
    );
    assert!(limit.select(Vec::new(), &[]).is_empty());
    for spec in [
        json!({"per":{"attributes":[],"limit":1},"total":3}),
        json!({"per":{"attributes":["category","category"],"limit":1},"total":3}),
        json!({"per":{"attributes":["vector"],"limit":1},"total":3}),
        json!({"per":{"attributes":["category"],"limit":0},"total":3}),
        json!({"per":{"attributes":["category"],"limit":1}}),
    ] {
        assert!(wire::PerGroupLimit::parse(&json!({"limit":spec}), &schema).is_err());
    }
}

#[test]
fn grouping_expressions_separate_aliases_and_source_fields() {
    let groups = json!(["category", {"tag":["ForEachUnique","tags"]}]);
    assert_eq!(
        wire::group_by(Some(&groups)).unwrap(),
        vec![("category", "category", false), ("tag", "tags", true)],
    );
    for groups in [
        json!([]),
        json!([{"tag":["ForEachUnique",7]}]),
        json!([{"tag":["Count","tags"]}]),
    ] {
        assert!(wire::group_by(Some(&groups)).is_err());
    }
    assert!(wire::group_by(None).unwrap().is_empty());
}

#[test]
fn filtered_patch_requires_a_filter_and_forbids_ids_and_vectors() {
    let body =
        json!({"patch_by_filter":{"filters":["category","Eq","blue"],"patch":{"category":null}}});
    let (filters, patch) = wire::filtered_patch(&body).unwrap().unwrap();
    assert_eq!(filters, &json!(["category", "Eq", "blue"]));
    assert_eq!(patch, &json!({"category":null}));
    for spec in [
        json!({"patch":{"category":"blue"}}),
        json!({"filters":["And",[]],"patch":{}}),
        json!({"filters":["And",[]],"patch":{"id":"rename"}}),
        json!({"filters":["And",[]],"patch":{"vector":[1,2]}}),
    ] {
        assert!(wire::filtered_patch(&json!({"patch_by_filter":spec})).is_err());
    }
    assert!(wire::filtered_patch(&json!({"patch_by_filter":null}))
        .unwrap()
        .is_none());
}

#[test]
fn case_insensitive_glob_compiles_to_an_anchored_term_filter() {
    let schema = test_schema();
    let filter = filter::translate(
        &json!([
            "And",
            [
                ["category", "IGlob", r"*Gu?de\*.(x)"],
                ["category", "NotIGlob", "draft*"]
            ]
        ]),
        &schema,
    )
    .unwrap();
    assert_eq!(
        filter.pointer("/boolean/filter/0/regex/pattern").unwrap(),
        r".*[gG][uU].[dD][eE]\*\.\([xX]\)"
    );
    assert_eq!(
        filter
            .pointer("/boolean/filter/1/boolean/prohibited/0/regex/pattern")
            .unwrap(),
        "[dD][rR][aA][fF][tT].*"
    );
    assert!(filter::translate(&json!(["category", "IGlob", 7]), &schema).is_err());
}

#[tokio::test]
async fn foreach_unique_uses_filtered_facets_and_orders_alias_groups() {
    use axum::{routing::post, Json, Router};

    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            assert_eq!(
                request.pointer("/filter/0/any_of"),
                Some(&json!({"field":"category","values":["active"]})),
            );
            assert_eq!(
                request.pointer("/ops/g/field_facet/field"),
                Some(&json!("tags")),
            );
            Json(json!({"ops":{"g":{"buckets":[
                {"val":"beta","count":2},{"val":"alpha","count":1}
            ]}}}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let result = client
        .aggregate(
            "test",
            &test_schema(),
            &json!({
                "group_by":[{"tag":["ForEachUnique","tags"]}],
                "aggregate_by":{"count":["Count"]},
                "filters":["category","Eq","active"],
                "top_k":1
            }),
        )
        .await;
    server.abort();
    assert_eq!(
        result.unwrap(),
        json!({"aggregation_groups":[{"tag":"alpha","count":1}]}),
    );
}

#[tokio::test]
async fn filtered_writes_with_no_matches_do_not_submit_an_update() {
    use axum::{routing::post, Json, Router};

    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            assert_eq!(
                request.pointer("/filter/0/regex"),
                Some(&json!({"field":"category__self","pattern":"[aA][cC][tT].*"})),
            );
            assert_eq!(request["fields"], json!(["id"]));
            Json(json!({"docs":[]}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(test_schema()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    for body in [
        json!({"delete_by_filter":["category","IGlob","act*"]}),
        json!({"patch_by_filter":{"filters":["category","IGlob","act*"],"patch":{"category":"inactive"}}}),
    ] {
        let response = client.write("test", &body).await.unwrap();
        assert_eq!(response["rows_affected"], 0);
        assert_eq!(response["rows_patched"], 0);
        assert_eq!(response["rows_deleted"], 0);
    }
    server.abort();
}

#[tokio::test]
async fn independent_multi_query_overlaps_reads_and_keeps_leg_order() {
    use axum::{routing::post, Json, Router};
    use tokio::sync::Notify;

    let aggregate_arrived = Arc::new(Notify::new());
    let app = Router::new().route(
        "/collections/test/_search",
        post(move |Json(request): Json<Value>| {
            let aggregate_arrived = aggregate_arrived.clone();
            async move {
                if request["count_limit"] == -1 {
                    aggregate_arrived.notify_one();
                    Json(json!({"found": 3}))
                } else {
                    // A serial adapter cannot reach the aggregate while this read waits.
                    aggregate_arrived.notified().await;
                    assert_eq!(request["query"]["knn"]["exact"], true);
                    Json(json!({"docs": [{"id": "nearest"}]}))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let query = json!({"queries": [
        {"rank_by": ["vector", "kNN", [0.1, 0.2]], "top_k": 1},
        {"aggregate_by": {"count": ["Count"]}}
    ]});
    let schema = test_schema();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        client.multi_query("test", &schema, &query),
    )
    .await;
    server.abort();
    assert_eq!(
        result.expect("the independent reads must overlap").unwrap(),
        json!({"results": [
            {"rows": [{"id": "nearest"}]},
            {"aggregations": {"count": 3}}
        ]})
    );
}

#[tokio::test]
async fn tpufbench_flags_validate_on_write_and_query() {
    use axum::{
        routing::{get, post},
        Json, Router,
    };

    let app = Router::new()
        // Billing reads the collection's size after each query.
        .route(
            "/collections/test/_stats",
            get(|| async {
                Json(json!({"collections": [{"name": "test", "totals": {"live_docs": 1}}]}))
            }),
        )
        .route(
            "/collections/test/_update",
            post(|Json(request): Json<Value>| async move {
                assert!(request.get("disable_backpressure").is_none());
                assert_eq!(request["docs"].as_array().unwrap().len(), 1);
                Json(json!({}))
            }),
        )
        .route(
            "/collections/test/_search",
            post(|Json(request): Json<Value>| async move {
                assert!(request.get("disable_cache").is_none());
                if request.pointer("/query/knn").is_some() {
                    assert_eq!(request["query"]["knn"]["exact"], true);
                    assert_eq!(request["limit"], 10);
                    assert_eq!(request["filter"][0]["range"]["field"], "id");
                }
                Json(json!({"docs": [], "number": 1}))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(test_schema()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let write = json!({"upsert_rows": [{"id": 1, "vector": [0.1, 0.2]}]});
    let knn = json!({
        "rank_by": ["vector", "kNN", [0.1, 0.2]],
        "top_k": 10,
        "filters": ["id", "Gte", 0]
    });
    for (path, flag, request) in [
        ("/v2/namespaces/test", "disable_backpressure", write),
        ("/v2/namespaces/test/query", "disable_cache", knn.clone()),
        (
            "/v2/namespaces/test/query",
            "disable_cache",
            json!({"queries": vec![knn.clone(); 8]}),
        ),
        (
            "/v2/namespaces/test/query",
            "disable_cache",
            json!({"aggregate_by": {"count": ["Count"]}}),
        ),
        (
            "/v2/namespaces/test/query",
            "disable_cache",
            json!({
                "queries": [knn.clone()],
                "rerank_by": ["RRF"],
                "facets": {"category": {"field": "category", "top": 10}}
            }),
        ),
    ] {
        for flag_value in [
            json!(true),
            json!(false),
            Value::Null,
            json!("true"),
            json!(1),
            json!({}),
        ] {
            let mut body = request.clone();
            body[flag] = flag_value.clone();
            let response = client
                .passthrough("POST", path, None, Some(body))
                .await
                .unwrap();
            let expected = if flag_value.is_boolean() || flag_value.is_null() {
                200
            } else {
                400
            };
            let payload: Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(response.status, expected, "{request}: {payload}");
            if expected == 400 {
                assert_eq!(payload["error"], format!("{flag} must be a boolean"));
            } else if request["queries"]
                .as_array()
                .is_some_and(|legs| legs.len() == 8)
            {
                assert_eq!(payload["results"].as_array().unwrap().len(), 8);
            }
        }

        let mut body = request;
        body["unknown_tpufbench_key"] = json!(true);
        let response = client
            .passthrough("POST", path, None, Some(body))
            .await
            .unwrap();
        let payload: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 422, "{payload}");
        assert_eq!(payload["error"], "UnsupportedByStore");
        assert_eq!(payload["feature"], "unknown_tpufbench_key");
    }

    for (flag_value, expected) in [(json!(true), 200), (json!(false), 200), (json!([]), 400)] {
        let mut leg = knn.clone();
        leg["disable_cache"] = flag_value;
        let response = client
            .passthrough(
                "POST",
                "/v2/namespaces/test/query",
                None,
                Some(json!({"queries": vec![leg; 8]})),
            )
            .await
            .unwrap();
        assert_eq!(response.status, expected, "{:?}", response.body);
    }
    server.abort();
}

const UUID_A: &str = "ee1f7c89-a3aa-43c1-8941-c987ee03e7bc";

#[test]
fn uuid_attributes_validate_canonicalize_and_round_trip() {
    for (typ, value, stored) in [
        ("uuid", json!(UUID_A.to_uppercase()), json!(UUID_A)),
        (
            "[]uuid",
            json!([UUID_A.to_uppercase(), UUID_A]),
            json!([UUID_A, UUID_A]),
        ),
    ] {
        let kind = schema::wire_field("field", &json!(typ), "cosine_distance").unwrap();
        let native = schema::native_field(&kind);
        assert_eq!(native["type"], "string");
        assert!(native["variants"]["layer_uuid"].is_object(), "{native}");
        let schema = Schema::from_native(&json!({"fields": {"field": native}})).unwrap();
        assert_eq!(schema.fields["field"], kind);
        assert_eq!(schema.to_wire()["field"]["type"], typ);
        let doc = wire::encode_doc(json!({"id": 1, "field": value}), &schema).unwrap();
        assert_eq!(doc["field"], stored);
        assert_eq!(wire::decode_doc(doc, &schema)["field"], stored);
    }
    let schema = Schema::from_native(&json!({"fields": {"u": schema::native_field(
        &schema::wire_field("u", &json!("[]uuid"), "cosine_distance").unwrap())}}))
    .unwrap();
    for bad in [
        json!("not-a-uuid"),
        json!(7),
        json!([UUID_A, "x"]),
        json!(UUID_A),
    ] {
        assert!(
            wire::encode_doc(json!({"id": 1, "u": bad}), &schema).is_err(),
            "{bad}"
        );
    }
    // Filters compare uuids case-insensitively and refuse non-uuid values.
    let upper = UUID_A.to_uppercase();
    assert_eq!(
        filter::translate(&json!(["u", "ContainsAny", [upper]]), &schema).unwrap(),
        json!({"any_of":{"field":"u","values":[UUID_A]}})
    );
    assert!(filter::translate(&json!(["u", "Contains", "x"]), &schema).is_err());
}

#[test]
fn uuid_ids_are_typed_by_a_hidden_marker_and_canonicalized() {
    let native = json!({"fields": {
        "id": {"type": "id"},
        schema::ID_UUID_FIELD: {"type": "int", "index": "none"},
        "a": {"type": "string"},
    }});
    let schema = Schema::from_native(&native).unwrap();
    assert!(schema.id_uuid);
    assert!(!schema.fields.contains_key(schema::ID_UUID_FIELD));
    assert_eq!(schema.to_wire()["id"], json!({"type": "uuid"}));
    // A customer attribute of the marker's name is escaped, never confused.
    assert_ne!(
        names::field(schema::ID_UUID_FIELD).unwrap(),
        schema::ID_UUID_FIELD
    );
    assert_eq!(
        names::attribute(&names::field(schema::ID_UUID_FIELD).unwrap()).as_deref(),
        Some(schema::ID_UUID_FIELD)
    );
    let doc = wire::encode_doc(json!({"id": UUID_A.to_uppercase()}), &schema).unwrap();
    assert_eq!(doc["id"], UUID_A);
    assert!(wire::encode_doc(json!({"id": "row"}), &schema).is_err());
    assert!(wire::encode_doc(json!({"id": 5}), &schema).is_err());
    assert_eq!(
        filter::translate(&json!(["id", "In", [UUID_A.to_uppercase()]]), &schema).unwrap(),
        json!({"any_of":{"field":"id","values":[UUID_A]}})
    );
    assert!(filter::translate(&json!(["id", "Eq", "row"]), &schema).is_err());
    assert!(
        !Schema::from_native(&json!({"fields": {"id": {"type": "id"}}}))
            .unwrap()
            .id_uuid
    );
}

#[test]
fn limit_aliases_top_k_and_conflicts_are_rejected() {
    let schema = test_schema();
    let rank = json!(["vector", "ANN", [1.0, 0.0]]);
    let single = |extra: Value| {
        let mut body = json!({"rank_by": rank});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        wire::top_docs(&body, &schema)
    };
    assert_eq!(single(json!({"limit": 3})).unwrap().body["limit"], 3);
    assert_eq!(single(json!({"top_k": 4})).unwrap().body["limit"], 4);
    assert_eq!(
        single(json!({"limit": 3, "top_k": 3})).unwrap().body["limit"],
        3
    );
    assert_eq!(
        single(json!({"limit": 5, "top_k": null})).unwrap().body["limit"],
        5
    );
    for bad in [
        json!({"limit": 3, "top_k": 4}),
        json!({"limit": 0}),
        json!({"limit": "3"}),
    ] {
        assert!(single(bad.clone()).is_err(), "{bad}");
    }
    assert!(single(
        json!({"limit": {"per": {"attributes": ["category"], "limit": 1}, "total": 2}, "top_k": 2})
    )
    .is_err());

    let fused = |extra: Value| {
        let mut body = json!({"queries": [
            {"rank_by": rank, "limit": 2},
            {"rank_by": ["vector", "kNN", [0.0, 1.0]], "top_k": 6}
        ], "rerank_by": ["RRF", {"weights": [1, 1]}]});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        wire::fusion(&body, &schema)
    };
    let (request, _) = fused(json!({"limit": 9})).unwrap();
    assert_eq!(request["ops"]["hybrid"]["fusion"]["limit"], 9);
    let (request, _) = fused(json!({})).unwrap();
    assert_eq!(request["ops"]["hybrid"]["fusion"]["limit"], 6);
    assert!(fused(json!({"limit": 9, "top_k": 8})).is_err());
}

#[tokio::test]
async fn clone_namespace_copies_schema_docs_and_validates_errors() {
    use axum::{
        extract::Path,
        http::StatusCode,
        routing::{get, post},
        Json, Router,
    };
    use std::sync::Mutex as StdMutex;

    #[derive(Default)]
    struct MockState {
        created: Vec<Value>,
        updated: Vec<(String, Value)>,
        deleted: Vec<String>,
        fail_update_on_target: Option<String>,
    }

    let state = Arc::new(StdMutex::new(MockState::default()));
    let s1 = state.clone();
    let s2 = state.clone();
    let s3 = state.clone();
    let s4 = state.clone();

    let source_schema = json!({
        "schema": {
            "fields": {
                "id": {"type": "id"},
                "vector": {"type": "vector", "dims": 2, "metric": "cosine"},
                "title": {"type": "string", "stored": true},
                "flag": {"type": "int", "variants": {"layer_bool": {"type": "int", "index": "none", "column": false}}}
            }
        }
    });
    let encoded_int_id = wire::row_id(&json!(1)).unwrap();
    let doc1 = json!({"id": encoded_int_id, "vector": [1.0, 0.0], "title": "one", "flag": 1, "_score_": 1.0});
    let doc2 = json!({"id": "str-2", "vector": [0.0, 1.0], "title": "two", "flag": 0});

    let app = Router::new()
        .route(
            "/collections/{col}/_schema",
            get({
                let source_schema = source_schema.clone();
                move |Path(col): Path<String>| {
                    let source_schema = source_schema.clone();
                    async move {
                        match col.as_str() {
                            "src" | "nonempty" => (StatusCode::OK, Json(source_schema)),
                            _ => (
                                StatusCode::NOT_FOUND,
                                Json(json!({"error": {"kind": "not_found", "message": "missing"}})),
                            ),
                        }
                    }
                }
            }),
        )
        .route(
            "/collections/{col}/_stats",
            get(|Path(col): Path<String>| async move {
                let live = if col == "nonempty" { 5 } else { 0 };
                Json(json!({"collections": [{"name": col, "totals": {"live_docs": live, "bytes": 128}}]}))
            }),
        )
        .route(
            "/collections/_create",
            post(move |Json(body): Json<Value>| {
                let s = s1.clone();
                async move {
                    s.lock().unwrap().created.push(body);
                    (StatusCode::OK, Json(json!({"status": "ok"})))
                }
            }),
        )
        .route(
            "/collections/_delete",
            post(move |Json(body): Json<Value>| {
                let s = s2.clone();
                async move {
                    if let Some(name) = body["name"].as_str() {
                        s.lock().unwrap().deleted.push(name.to_owned());
                    }
                    (StatusCode::OK, Json(json!({"status": "ok"})))
                }
            }),
        )
        .route(
            "/collections/{col}/_search",
            post({
                let doc1 = doc1.clone();
                let doc2 = doc2.clone();
                move |Path(col): Path<String>, Json(_req): Json<Value>| {
                    let doc1 = doc1.clone();
                    let doc2 = doc2.clone();
                    async move {
                        assert_eq!(col, "src");
                        Json(json!({"docs": [doc1, doc2]}))
                    }
                }
            }),
        )
        .route(
            "/collections/{col}/_update",
            post(move |Path(col): Path<String>, Json(body): Json<Value>| {
                let s = s3.clone();
                async move {
                    let mut guard = s.lock().unwrap();
                    if guard.fail_update_on_target.as_deref() == Some(col.as_str()) {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(json!({"error": {"message": "injected write failure"}})),
                        );
                    }
                    guard.updated.push((col, body));
                    (StatusCode::OK, Json(json!({"status": "ok"})))
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // 1. copy_from_namespace (string form) succeeds and preserves integer/string IDs & bools
    let resp = client
        .passthrough(
            "POST",
            "/v2/namespaces/dst_copy",
            None,
            Some(json!({"copy_from_namespace": "src"})),
        )
        .await
        .unwrap();
    assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
    let body: Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(body["status"], "OK");
    assert_eq!(body["rows_affected"], 2);
    {
        let guard = s4.lock().unwrap();
        assert_eq!(guard.created.len(), 1);
        assert_eq!(guard.created[0]["name"], "dst_copy");
        assert_eq!(guard.updated.len(), 1);
        assert_eq!(guard.updated[0].0, "dst_copy");
        let docs = guard.updated[0].1["docs"].as_array().unwrap();
        assert_eq!(docs.len(), 2);
        assert_eq!(docs[0]["id"], encoded_int_id);
        assert_eq!(docs[0]["flag"], 1);
        assert!(docs[0].get("_score_").is_none());
        assert_eq!(docs[1]["id"], "str-2");
        assert_eq!(docs[1]["flag"], 0);
        assert!(guard.updated[0].1.get("commit").is_some());
    }

    // 2. branch_from_namespace (object form) succeeds
    let resp = client
        .passthrough(
            "POST",
            "/v2/namespaces/dst_branch",
            None,
            Some(json!({"branch_from_namespace": {"source_namespace": "src"}})),
        )
        .await
        .unwrap();
    assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));

    // 3. Missing source returns 404
    let resp = client
        .passthrough(
            "POST",
            "/v2/namespaces/dst_missing",
            None,
            Some(json!({"copy_from_namespace": "does_not_exist"})),
        )
        .await
        .unwrap();
    assert_eq!(resp.status, 404, "{}", String::from_utf8_lossy(&resp.body));

    // 4. Non-empty destination returns 400
    let resp = client
        .passthrough(
            "POST",
            "/v2/namespaces/nonempty",
            None,
            Some(json!({"copy_from_namespace": "src"})),
        )
        .await
        .unwrap();
    assert_eq!(resp.status, 400, "{}", String::from_utf8_lossy(&resp.body));

    // 5. Source == destination returns 400
    let resp = client
        .passthrough(
            "POST",
            "/v2/namespaces/src",
            None,
            Some(json!({"copy_from_namespace": "src"})),
        )
        .await
        .unwrap();
    assert_eq!(resp.status, 400, "{}", String::from_utf8_lossy(&resp.body));

    // 6. External copy_from_namespace (source_api_key / source_region) returns 422 UnsupportedByStore
    for ext in [
        json!({"copy_from_namespace": {"source_namespace": "src", "source_api_key": "tpuf_x"}}),
        json!({"copy_from_namespace": {"source_namespace": "src", "source_region": "gcp-us-central1"}}),
    ] {
        let resp = client
            .passthrough("POST", "/v2/namespaces/dst_ext", None, Some(ext))
            .await
            .unwrap();
        assert_eq!(resp.status, 422, "{}", String::from_utf8_lossy(&resp.body));
        let payload: Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(payload["error"], "UnsupportedByStore");
        assert_eq!(payload["feature"], "copy_from_namespace");
    }

    // 7. Mid-copy failure rolls back (deletes) the target collection
    s4.lock().unwrap().fail_update_on_target = Some("dst_fail".into());
    let resp = client
        .passthrough(
            "POST",
            "/v2/namespaces/dst_fail",
            None,
            Some(json!({"copy_from_namespace": "src"})),
        )
        .await
        .unwrap();
    assert_eq!(resp.status, 500, "{}", String::from_utf8_lossy(&resp.body));
    assert!(
        s4.lock().unwrap().deleted.contains(&"dst_fail".to_string()),
        "failed clone must delete the partially created target collection"
    );

    server.abort();
}

#[test]
fn field_sort_emits_single_clause_sort_on_the_wire() {
    let schema = sort_test_schema();
    let request =
        wire::top_docs(&json!({"rank_by": ["score", "desc"], "top_k": 5}), &schema).unwrap();
    assert_eq!(request.body["sort"], json!(["score__self desc"]));
    assert!(request.field_sort.is_some());
    let fs = request.field_sort.as_ref().unwrap();
    assert_eq!(fs.attribute, "score");
    assert_eq!(fs.direction, "desc");
    assert_eq!(fs.native_field, "score");

    let asc = wire::top_docs(&json!({"rank_by": ["score", "asc"], "top_k": 3}), &schema).unwrap();
    assert_eq!(asc.body["sort"], json!(["score__self asc"]));
    assert!(asc.field_sort.is_some());
}

#[test]
fn id_sort_is_unchanged() {
    let schema = sort_test_schema();
    for dir in ["asc", "desc"] {
        let request =
            wire::top_docs(&json!({"rank_by": ["id", dir], "top_k": 5}), &schema).unwrap();
        assert_eq!(request.body["sort"], format!("id {dir}"));
        assert!(request.field_sort.is_none());
    }
}

#[test]
fn interior_ties_sorted_by_id_ascending() {
    let fs = wire::FieldSort {
        attribute: "score".into(),
        direction: "desc".into(),
        native_field: "score".into(),
        added_to_fields: false,
    };
    let mut rows = vec![
        json!({"id": "c", "score": 100}),
        json!({"id": "a", "score": 100}),
        json!({"id": "b", "score": 90}),
        json!({"id": "d", "score": 90}),
        json!({"id": "e", "score": 80}),
    ];
    let boundary = wire::sort_interior_ties(&mut rows, &fs, 10);
    assert!(boundary.is_none(), "fewer than limit rows: no boundary tie");
    assert_eq!(rows[0]["id"], "a");
    assert_eq!(rows[1]["id"], "c");
    assert_eq!(rows[2]["id"], "b");
    assert_eq!(rows[3]["id"], "d");
    assert_eq!(rows[4]["id"], "e");
}

#[test]
fn boundary_tie_detected_when_last_row_shares_sort_key() {
    let fs = wire::FieldSort {
        attribute: "score".into(),
        direction: "desc".into(),
        native_field: "score".into(),
        added_to_fields: false,
    };
    let mut rows = vec![
        json!({"id": "a", "score": 100}),
        json!({"id": "d", "score": 80}),
        json!({"id": "b", "score": 80}),
    ];
    let boundary = wire::sort_interior_ties(&mut rows, &fs, 3);
    assert_eq!(boundary, Some(json!(80)), "boundary tie at score=80");
    assert_eq!(rows[1]["id"], "b");
    assert_eq!(rows[2]["id"], "d");
}

#[test]
fn no_boundary_tie_when_last_sort_key_is_unique() {
    let fs = wire::FieldSort {
        attribute: "score".into(),
        direction: "desc".into(),
        native_field: "score".into(),
        added_to_fields: false,
    };
    let mut rows = vec![
        json!({"id": "a", "score": 100}),
        json!({"id": "b", "score": 90}),
        json!({"id": "c", "score": 80}),
    ];
    let boundary = wire::sort_interior_ties(&mut rows, &fs, 3);
    assert!(boundary.is_none());
}

#[test]
fn merge_boundary_refinement_replaces_tied_rows_with_id_ordered() {
    let fs = wire::FieldSort {
        attribute: "score".into(),
        direction: "desc".into(),
        native_field: "score".into(),
        added_to_fields: false,
    };
    let main_rows = vec![
        json!({"id": "a", "score": 100}),
        json!({"id": "d", "score": 80}),
        json!({"id": "z", "score": 80}),
    ];
    let refinement_rows = vec![
        json!({"id": "b", "score": 80}),
        json!({"id": "d", "score": 80}),
        json!({"id": "x", "score": 80}),
        json!({"id": "z", "score": 80}),
    ];
    let merged = wire::merge_boundary_refinement(main_rows, refinement_rows, &fs, &json!(80), 3);
    assert_eq!(merged.len(), 3);
    assert_eq!(merged[0]["id"], "a");
    assert_eq!(merged[1]["id"], "b");
    assert_eq!(merged[2]["id"], "d");
}

#[test]
fn sort_field_stripped_from_response_when_excluded_by_include_attributes() {
    let schema = sort_test_schema();
    let request =
        wire::top_docs(&json!({"rank_by": ["score", "desc"], "top_k": 3}), &schema).unwrap();
    let fs = request.field_sort.as_ref().unwrap();
    assert!(
        fs.added_to_fields,
        "score should be added since include_attributes is not set"
    );
    assert!(
        request.body["fields"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "score"),
        "score must be in fields for tie detection"
    );

    let mut rows = vec![
        json!({"id": "a", "score": 100}),
        json!({"id": "b", "score": 90}),
    ];
    wire::strip_added_sort_field(&mut rows, fs);
    assert!(rows[0].get("score").is_none(), "score should be stripped");
    assert!(rows[1].get("score").is_none());
    assert_eq!(rows[0]["id"], "a");
}

#[test]
fn sort_field_kept_when_caller_includes_it() {
    let schema = sort_test_schema();
    let request = wire::top_docs(
        &json!({
            "rank_by": ["score", "desc"],
            "top_k": 3,
            "include_attributes": ["score", "category"],
        }),
        &schema,
    )
    .unwrap();
    let fs = request.field_sort.as_ref().unwrap();
    assert!(
        !fs.added_to_fields,
        "score was already requested, should not be marked as added"
    );

    let mut rows = vec![json!({"id": "a", "score": 100})];
    wire::strip_added_sort_field(&mut rows, fs);
    assert_eq!(rows[0]["score"], 100, "score must be preserved");
}

#[tokio::test]
async fn field_sort_fast_path_with_boundary_refinement() {
    use axum::{routing::post, Json, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let call_count = Arc::new(AtomicUsize::new(0));
    let cc = call_count.clone();

    let app = Router::new().route(
        "/collections/test/_search",
        post(move |Json(request): Json<Value>| {
            let cc = cc.clone();
            async move {
                let call = cc.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    assert_eq!(
                        request["sort"],
                        json!(["score__self desc"]),
                        "first call must use single-clause sort"
                    );
                    Json(json!({"docs": [
                        {"id": "a", "score": 100},
                        {"id": "d", "score": 80},
                        {"id": "z", "score": 80},
                    ]}))
                } else {
                    assert_eq!(request["sort"], "id", "refinement must sort by id");
                    assert_eq!(
                        request.pointer("/filter/0/any_of"),
                        Some(&json!({"field": "score", "values": [80]})),
                        "refinement must filter to boundary value"
                    );
                    Json(json!({"docs": [
                        {"id": "b", "score": 80},
                        {"id": "d", "score": 80},
                        {"id": "x", "score": 80},
                        {"id": "z", "score": 80},
                    ]}))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(sort_test_schema()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let response = client
        .query_ranked_rows(
            "test",
            &sort_test_schema(),
            &json!({"rank_by": ["score", "desc"], "top_k": 3}),
        )
        .await
        .unwrap();
    server.abort();

    let rows = response["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["id"], "a");
    assert_eq!(rows[1]["id"], "b");
    assert_eq!(rows[2]["id"], "d");
    assert!(
        rows[0].get("score").is_none(),
        "score must be stripped (not in include_attributes)"
    );
    assert_eq!(
        call_count.load(Ordering::SeqCst),
        2,
        "must issue exactly one refinement query"
    );
}

#[tokio::test]
async fn field_sort_no_refinement_when_no_boundary_ties() {
    use axum::{routing::post, Json, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let call_count = Arc::new(AtomicUsize::new(0));
    let cc = call_count.clone();

    let app = Router::new().route(
        "/collections/test/_search",
        post(move |Json(request): Json<Value>| {
            let cc = cc.clone();
            async move {
                cc.fetch_add(1, Ordering::SeqCst);
                assert_eq!(request["sort"], json!(["score__self desc"]));
                Json(json!({"docs": [
                    {"id": "b", "score": 100},
                    {"id": "a", "score": 100},
                ]}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(sort_test_schema()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let response = client
        .query_ranked_rows(
            "test",
            &sort_test_schema(),
            &json!({"rank_by": ["score", "desc"], "top_k": 5}),
        )
        .await
        .unwrap();
    server.abort();

    let rows = response["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], "a", "interior ties must be sorted by id asc");
    assert_eq!(rows[1]["id"], "b");
    assert_eq!(
        call_count.load(Ordering::SeqCst),
        1,
        "no refinement query needed"
    );
}

fn fts_schema() -> Schema {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(
        "title".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: true,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "category".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "vector".into(),
        FieldKind::Vector {
            dims: 2,
            metric: "cosine".into(),
            precision: schema::Precision::F32,
            multi: false,
        },
    );
    Schema {
        fields,
        id_uuid: false,
        array_eq: Default::default(),
    }
}

#[test]
fn bm25_last_as_prefix_translates_to_regex_prefix() {
    let schema = fts_schema();
    let request = wire::top_docs(
        &json!({"rank_by":["title","BM25","hello wor",{"last_as_prefix":true}],"top_k":5}),
        &schema,
    )
    .unwrap();
    let query = &request.body["query"];
    let filter_parts = query["boolean"]["filter"].as_array().unwrap();
    assert_eq!(filter_parts.len(), 2);
    assert_eq!(
        filter_parts[0]["match"]["val"],
        json!("hello"),
        "exact tokens use match with 'and'"
    );
    assert_eq!(filter_parts[0]["match"]["operator"], json!("and"));
    assert!(
        filter_parts[1]["regex"]["pattern"]
            .as_str()
            .unwrap()
            .starts_with("wor"),
        "last token becomes a regex prefix"
    );

    let single = wire::top_docs(
        &json!({"rank_by":["title","BM25","hel",{"last_as_prefix":true}],"top_k":5}),
        &schema,
    )
    .unwrap();
    assert!(
        single.body["query"]["regex"]["pattern"]
            .as_str()
            .unwrap()
            .starts_with("hel"),
        "single-token prefix"
    );

    let plain = wire::top_docs(
        &json!({"rank_by":["title","BM25","hello"],"top_k":5}),
        &schema,
    )
    .unwrap();
    assert_eq!(
        plain.body["query"]["match"]["val"],
        json!("hello"),
        "plain BM25 without last_as_prefix"
    );
}

#[test]
fn facets_on_ranked_query_adds_ops() {
    let schema = fts_schema();
    let request = wire::top_docs(
        &json!({
            "rank_by":["vector","ANN",[1.0,0.0]],
            "top_k":10,
            "facets":{"cat":{"field":"category","top":5}}
        }),
        &schema,
    )
    .unwrap();
    let ops = request.body["ops"]["cat"]["field_facet"].clone();
    assert_eq!(ops["field"], json!("category"));
    assert_eq!(ops["limit"], json!(5));
}

#[test]
fn combine_scores_operations() {
    assert_eq!(wire::combine_scores("Sum", &[1.0, 2.0, 3.0]), 6.0);
    assert_eq!(wire::combine_scores("Max", &[1.0, 5.0, 3.0]), 5.0);
    assert_eq!(wire::combine_scores("Product", &[2.0, 3.0, 4.0]), 24.0);
}

#[test]
fn score_combination_parse_validates_legs() {
    let schema = fts_schema();
    let combo = wire::ScoreCombination::parse(
        &json!({"rank_by":["Sum",[["vector","ANN",[1.0,0.0]],["title","BM25","hello"]]],"top_k":5}),
        &schema,
    )
    .unwrap();
    assert!(combo.is_some());
    let combo = combo.unwrap();
    assert_eq!(combo.op, "Sum");
    assert_eq!(combo.legs.len(), 2);

    let not_combo = wire::ScoreCombination::parse(
        &json!({"rank_by":["vector","ANN",[1.0,0.0]],"top_k":5}),
        &schema,
    )
    .unwrap();
    assert!(not_combo.is_none(), "plain ANN is not a combination");

    let error = wire::ScoreCombination::parse(&json!({"rank_by":["Sum",[]],"top_k":5}), &schema);
    assert!(error.is_err(), "empty legs rejected");
}

#[test]
fn regex_filter_accepts_scalar_and_array_strings() {
    let schema = test_schema();
    assert!(
        filter::translate(&json!(["category", "Regex", "a.*"]), &schema).is_ok(),
        "Regex on string field succeeds"
    );
    assert!(
        filter::translate(&json!(["tags", "Regex", "a.*"]), &schema).is_ok(),
        "Regex on multi-valued field succeeds"
    );
    assert!(
        filter::translate(&json!(["vector", "Regex", "a.*"]), &schema).is_err(),
        "Regex on vector field fails"
    );
    let iregex = filter::translate(&json!(["category", "IRegex", "Hello"]), &schema).unwrap();
    let pattern = iregex["regex"]["pattern"].as_str().unwrap();
    assert!(
        pattern.contains("[hH]") && pattern.contains("[eE]"),
        "IRegex wraps alpha chars: {pattern}"
    );
}

#[tokio::test]
async fn score_combination_query_combines_legs() {
    use axum::{routing::post, Json, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let call_count = Arc::new(AtomicUsize::new(0));
    let cc = call_count.clone();
    let app = Router::new().route(
        "/collections/test/_search",
        post(move |Json(request): Json<Value>| {
            let cc = cc.clone();
            async move {
                cc.fetch_add(1, Ordering::SeqCst);
                if request["query"].get("knn").is_some() {
                    Json(json!({"docs": [
                        {"id": "a", "_score_": 0.9},
                        {"id": "b", "_score_": 0.5},
                    ]}))
                } else if request["query"].get("match").is_some() {
                    Json(json!({"docs": [
                        {"id": "a", "_score_": 2.0},
                        {"id": "c", "_score_": 3.0},
                    ]}))
                } else {
                    Json(json!({"docs": [
                        {"id": "a", "title": "hello", "category": "x"},
                        {"id": "b", "title": "world", "category": "y"},
                        {"id": "c", "title": "test", "category": "z"},
                    ]}))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(fts_schema()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let response = client
        .query_ranked_rows(
            "test",
            &fts_schema(),
            &json!({
                "rank_by": ["Sum", [["vector", "ANN", [1.0, 0.0]], ["title", "BM25", "hello"]]],
                "top_k": 10,
            }),
        )
        .await
        .unwrap();
    server.abort();

    let rows = response["rows"].as_array().unwrap();
    assert!(rows.len() >= 2, "got {} rows", rows.len());
    let first_id = rows[0]["id"].as_str().unwrap();
    assert_eq!(first_id, "c", "c has highest combined score (0 + 3 = 3)");
    let second_id = rows[1]["id"].as_str().unwrap();
    assert_eq!(second_id, "a", "a has second (0.1 + 2 = 2.1)");
}

fn agg_schema() -> Schema {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(
        "price".into(),
        FieldKind::Scalar {
            scalar: Scalar::Double,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "qty".into(),
        FieldKind::Scalar {
            scalar: Scalar::Int,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "category".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "tags".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: true,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "active".into(),
        FieldKind::Scalar {
            scalar: Scalar::Bool,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "vector".into(),
        FieldKind::Vector {
            dims: 2,
            metric: "cosine".into(),
            precision: schema::Precision::F32,
            multi: false,
        },
    );
    Schema {
        fields,
        id_uuid: false,
        array_eq: Default::default(),
    }
}

#[test]
fn aggregate_type_validation_rejects_unsupported_fields() {
    let schema = agg_schema();
    let client = LuxirClient::new("http://127.0.0.1:28181").unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(schema.clone()));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    let reject = |body: Value| {
        let result = rt.block_on(client.aggregate("test", &schema, &body));
        let err = result.unwrap_err();
        message(err)
    };
    // Avg rejects non-numeric
    assert!(reject(json!({"aggregate_by": {"a": ["Avg", "category"]}})).contains("aggregate_by"));
    // Avg rejects multi
    assert!(reject(json!({"aggregate_by": {"a": ["Avg", "tags"]}})).contains("aggregate_by"));
    // Avg rejects vector
    assert!(reject(json!({"aggregate_by": {"a": ["Avg", "vector"]}})).contains("aggregate_by"));
    // Min rejects multi
    assert!(reject(json!({"aggregate_by": {"a": ["Min", "tags"]}})).contains("aggregate_by"));
    // Max rejects vector
    assert!(reject(json!({"aggregate_by": {"a": ["Max", "vector"]}})).contains("aggregate_by"));
    // Distinct rejects vector
    assert!(
        reject(json!({"aggregate_by": {"a": ["Distinct", "vector"]}})).contains("aggregate_by")
    );
    // Unknown attribute
    assert!(reject(json!({"aggregate_by": {"a": ["Avg", "missing"]}})).contains("unknown"));
    // Avg on bool
    assert!(reject(json!({"aggregate_by": {"a": ["Avg", "active"]}})).contains("aggregate_by"));
}

#[tokio::test]
async fn aggregate_avg_min_max_distinct_ungrouped() {
    use axum::{routing::post, Json, Router};

    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            assert_eq!(request["count_limit"], -1);
            let ops = request.get("ops").cloned().unwrap_or(json!({}));
            assert_eq!(ops.as_object().unwrap().len(), 4, "four expr_ops");
            let mut response_ops = Map::new();
            for (key, op) in ops.as_object().unwrap() {
                let expr = op["expr_op"]["expr"].as_str().unwrap();
                let value = if expr.starts_with("avg(") {
                    json!(2.5)
                } else if expr.starts_with("min(") {
                    json!(1)
                } else if expr.starts_with("max(") {
                    json!(10)
                } else if expr.starts_with("cardinality(") {
                    json!(3)
                } else {
                    panic!("unexpected expr: {expr}")
                };
                response_ops.insert(key.clone(), value);
            }
            Json(json!({"found": 3, "ops": response_ops}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let result = client
        .aggregate(
            "test",
            &agg_schema(),
            &json!({
                "aggregate_by": {
                    "avg_price": ["Avg", "price"],
                    "min_qty": ["Min", "qty"],
                    "max_qty": ["Max", "qty"],
                    "uniq_cat": ["Distinct", "category"]
                }
            }),
        )
        .await;
    server.abort();
    let response = result.unwrap();
    assert_eq!(response["aggregations"]["avg_price"], 2.5);
    assert_eq!(response["aggregations"]["min_qty"], 1);
    assert_eq!(response["aggregations"]["max_qty"], 10);
    assert_eq!(response["aggregations"]["uniq_cat"], 3);
}

#[tokio::test]
async fn aggregate_null_omission_avg_min_max_and_zero_distinct() {
    use axum::{routing::post, Json, Router};

    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(_request): Json<Value>| async move {
            Json(json!({
                "found": 0,
                "ops": {"o0": Value::Null, "o1": Value::Null, "o2": Value::Null, "o3": Value::Null}
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let result = client
        .aggregate(
            "test",
            &agg_schema(),
            &json!({
                "aggregate_by": {
                    "count": ["Count"],
                    "avg_price": ["Avg", "price"],
                    "min_qty": ["Min", "qty"],
                    "max_qty": ["Max", "qty"],
                    "uniq": ["Distinct", "category"]
                }
            }),
        )
        .await;
    server.abort();
    let response = result.unwrap();
    let agg = &response["aggregations"];
    assert_eq!(agg["count"], 0);
    assert!(agg.get("avg_price").is_none(), "Avg omitted on all null");
    assert!(agg.get("min_qty").is_none(), "Min omitted on all null");
    assert!(agg.get("max_qty").is_none(), "Max omitted on all null");
    assert_eq!(agg["uniq"], 0, "Distinct returns 0 on empty");
}

#[tokio::test]
async fn aggregate_count_distinct_alias() {
    use axum::{routing::post, Json, Router};

    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            let expr = request["ops"]["o0"]["expr_op"]["expr"]
                .as_str()
                .unwrap()
                .to_owned();
            assert!(
                expr.starts_with("cardinality("),
                "CountDistinct maps to cardinality"
            );
            Json(json!({"found": 5, "ops": {"o0": 3}}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let result = client
        .aggregate(
            "test",
            &agg_schema(),
            &json!({"aggregate_by": {"n": ["CountDistinct", "category"]}}),
        )
        .await;
    server.abort();
    assert_eq!(result.unwrap()["aggregations"]["n"], 3);
}

#[tokio::test]
async fn aggregate_min_max_preserves_types() {
    use axum::{routing::post, Json, Router};

    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            let ops = request.get("ops").cloned().unwrap_or(json!({}));
            let mut response_ops = Map::new();
            for (key, op) in ops.as_object().unwrap() {
                let expr = op["expr_op"]["expr"].as_str().unwrap();
                let value = if expr.contains("price") && expr.starts_with("min(") {
                    json!(1.5)
                } else if expr.contains("price") && expr.starts_with("max(") {
                    json!(9.9)
                } else if expr.contains("category") && expr.starts_with("min(") {
                    json!("apple")
                } else if expr.contains("category") && expr.starts_with("max(") {
                    json!("zebra")
                } else if expr.contains("active") && expr.starts_with("min(") {
                    json!(0)
                } else if expr.contains("active") && expr.starts_with("max(") {
                    json!(1)
                } else {
                    json!(null)
                };
                response_ops.insert(key.clone(), value);
            }
            Json(json!({"found": 2, "ops": response_ops}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let result = client
        .aggregate(
            "test",
            &agg_schema(),
            &json!({
                "aggregate_by": {
                    "min_price": ["Min", "price"],
                    "max_price": ["Max", "price"],
                    "min_cat": ["Min", "category"],
                    "max_cat": ["Max", "category"],
                    "min_active": ["Min", "active"],
                    "max_active": ["Max", "active"]
                }
            }),
        )
        .await;
    server.abort();
    let agg = &result.unwrap()["aggregations"];
    assert_eq!(agg["min_price"], 1.5, "float preserved");
    assert_eq!(agg["max_price"], 9.9);
    assert_eq!(agg["min_cat"], "apple", "string preserved");
    assert_eq!(agg["max_cat"], "zebra");
    assert_eq!(agg["min_active"], false, "bool: 0 -> false");
    assert_eq!(agg["max_active"], true, "bool: 1 -> true");
}

#[tokio::test]
async fn aggregate_grouped_with_avg_and_distinct() {
    use axum::{routing::post, Json, Router};

    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            let has_facet = request.pointer("/ops/g/field_facet").is_some();
            if has_facet {
                let ops_obj = request["ops"]["g"]["field_facet"]["ops"]
                    .as_object()
                    .unwrap();
                let mut bucket_a = json!({"val": "a", "count": 2});
                let mut bucket_b = json!({"val": "b", "count": 2});
                for (key, op) in ops_obj {
                    let expr = op["expr_op"]["expr"].as_str().unwrap();
                    if expr.starts_with("avg(") {
                        bucket_a[key] = json!(3.0);
                        bucket_b[key] = json!(7.0);
                    } else if expr.starts_with("cardinality(") {
                        bucket_a[key] = json!(2);
                        bucket_b[key] = json!(1);
                    }
                }
                Json(json!({
                    "found": 4,
                    "ops": {"g": {"buckets": [bucket_a, bucket_b]}}
                }))
            } else {
                Json(json!({"found": 0}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let result = client
        .aggregate(
            "test",
            &agg_schema(),
            &json!({
                "aggregate_by": {
                    "avg_price": ["Avg", "price"],
                    "uniq": ["Distinct", "category"]
                },
                "group_by": ["category"]
            }),
        )
        .await;
    server.abort();
    let groups = result.unwrap()["aggregation_groups"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0]["category"], "a");
    assert_eq!(groups[0]["avg_price"], 3.0);
    assert_eq!(groups[0]["uniq"], 2);
    assert_eq!(groups[1]["category"], "b");
    assert_eq!(groups[1]["avg_price"], 7.0);
    assert_eq!(groups[1]["uniq"], 1);
}

#[tokio::test]
async fn aggregate_grouped_null_omission_in_buckets() {
    use axum::{routing::post, Json, Router};

    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            let has_facet = request.pointer("/ops/g/field_facet").is_some();
            if has_facet {
                let ops_obj = request["ops"]["g"]["field_facet"]["ops"]
                    .as_object()
                    .unwrap();
                let avg_key = ops_obj
                    .keys()
                    .find(|k| {
                        ops_obj[*k]["expr_op"]["expr"]
                            .as_str()
                            .unwrap()
                            .starts_with("avg(")
                    })
                    .unwrap()
                    .clone();
                let mut bucket_a = json!({"val": "a", "count": 2});
                bucket_a[&avg_key] = json!(5.0);
                let mut bucket_b = json!({"val": "b", "count": 1});
                bucket_b[&avg_key] = Value::Null;
                Json(json!({
                    "found": 3,
                    "ops": {"g": {"buckets": [bucket_a, bucket_b]}}
                }))
            } else {
                Json(json!({"found": 0}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let result = client
        .aggregate(
            "test",
            &agg_schema(),
            &json!({
                "aggregate_by": {"avg_price": ["Avg", "price"]},
                "group_by": ["category"]
            }),
        )
        .await;
    server.abort();
    let groups = result.unwrap()["aggregation_groups"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0]["category"], "a");
    assert_eq!(groups[0]["avg_price"], 5.0);
    assert_eq!(groups[1]["category"], "b");
    assert!(
        groups[1].get("avg_price").is_none(),
        "null avg omitted in group bucket"
    );
}

#[test]
fn distinct_allows_multi_valued_fields() {
    let schema = agg_schema();
    let client = LuxirClient::new("http://127.0.0.1:28181").unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(schema.clone()));
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = rt.block_on(client.aggregate(
        "test",
        &schema,
        &json!({"aggregate_by": {"n": ["Distinct", "tags"]}}),
    ));
    // Luxir isn't reachable, so this fails at the HTTP level, not validation
    assert!(result.is_err());
    let err = message(result.unwrap_err());
    assert!(
        !err.contains("aggregate_by") && !err.contains("UnsupportedByStore"),
        "Distinct on multi-valued field must pass validation: {err}"
    );
}

// --- Board #87 P0 items 3-7 -------------------------------------------------

fn p0_schema() -> Schema {
    let mut schema = agg_schema();
    for (name, scalar, multi) in [("ts", Scalar::Date, false), ("flags", Scalar::Bool, true)] {
        schema.fields.insert(
            name.into(),
            FieldKind::Scalar {
                scalar,
                multi,
                fts: false,
                fuzzy: false,
                filterable: true,
                text: Default::default(),
            },
        );
    }
    schema
}

async fn serve(app: axum::Router) -> (LuxirClient, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (client, server)
}

/// Item 4: `[]bool` declares, infers, stores as multi-valued 0/1 ints with
/// the bool marker variant, and reads back as booleans.
#[test]
fn bool_arrays_declare_infer_and_store_as_int() {
    let declared = schema::wire_field("flags", &json!("[]bool"), "cosine_distance").unwrap();
    let expected = FieldKind::Scalar {
        scalar: Scalar::Bool,
        multi: true,
        fts: false,
        fuzzy: false,
        filterable: true,
        text: Default::default(),
    };
    assert_eq!(declared, expected);
    assert_eq!(
        schema::infer("flags", &json!([true, null, false]), None).unwrap(),
        Some(expected.clone())
    );
    assert!(schema::infer("flags", &json!([true, 1]), None).is_err());
    let native = schema::native_field(&declared);
    assert_eq!(native["type"], "int");
    // Array mode keeps the written order and repeats (set mode would sort).
    assert_eq!(native["multi"], "array");
    assert!(native["variants"].get("layer_bool").is_some(), "{native}");
    let schema = p0_schema();
    let doc = wire::encode_doc(json!({"id": "a", "flags": [true, false]}), &schema).unwrap();
    assert_eq!(doc["flags"], json!([1, 0]));
    assert_eq!(
        wire::decode_doc(doc, &schema)["flags"],
        json!([true, false])
    );
    assert!(wire::encode_doc(json!({"id": "a", "flags": [1]}), &schema).is_err());
}

/// Items 4 and 6: bool literals cast to the stored 0/1 on bool and []bool
/// attributes; against another type they are a 400 type mismatch.
#[test]
fn bool_filter_literals_cast_to_stored_ints() {
    let schema = p0_schema();
    let translate = |f: Value| filter::translate(&f, &schema);
    assert_eq!(
        translate(json!(["active", "Eq", true])).unwrap(),
        json!({"any_of":{"field":"active","values":[1]}})
    );
    assert_eq!(
        translate(json!(["active", "In", [false]])).unwrap(),
        json!({"any_of":{"field":"active","values":[0]}})
    );
    assert_eq!(
        translate(json!(["flags", "Contains", true])).unwrap(),
        json!({"any_of":{"field":"flags","values":[1]}})
    );
    assert_eq!(
        translate(json!(["flags", "ContainsAny", [true, false]])).unwrap(),
        json!({"any_of":{"field":"flags","values":[1, 0]}})
    );
    let not = translate(json!(["flags", "NotContains", false])).unwrap();
    assert_eq!(
        not.pointer("/boolean/prohibited/0"),
        Some(&json!({"any_of":{"field":"flags","values":[0]}}))
    );
    assert!(
        message(translate(json!(["flags", "Eq", true])).unwrap_err())
            .contains("UnsupportedByStore: luxir: array_filters")
    );
    for mismatch in [
        json!(["category", "Eq", true]),
        json!(["qty", "In", [true]]),
        json!(["tags", "Contains", false]),
    ] {
        let TurbopufferError::Response(response) = translate(mismatch.clone()).unwrap_err() else {
            panic!("{mismatch}: expected a response error");
        };
        assert_eq!(response.status, 400, "{mismatch}");
        let body = String::from_utf8(response.body).unwrap();
        assert!(body.contains("require a bool"), "{mismatch}: {body}");
    }
}

/// Item 5: query vectors accept the base64 write encoding, and
/// `vector_encoding: "base64"` returns result vectors base64-encoded.
#[test]
fn query_vectors_accept_base64_and_validate_encoding() {
    let schema = test_schema();
    // [1.0, 0.0] as little-endian float32.
    let request = wire::top_docs(
        &json!({"rank_by":["vector","ANN","AACAPwAAAAA="],"vector_encoding":"base64"}),
        &schema,
    )
    .unwrap();
    assert_eq!(request.body["query"]["knn"]["query"], json!([1.0, 0.0]));
    for encoding in [json!("float"), Value::Null] {
        wire::top_docs(
            &json!({"rank_by":["vector","ANN",[1.0,0.0]],"vector_encoding":encoding}),
            &schema,
        )
        .unwrap();
    }
    for bad in [json!("hex"), json!(true)] {
        let error = message(
            wire::top_docs(
                &json!({"rank_by":["vector","ANN",[1.0,0.0]],"vector_encoding":bad}),
                &schema,
            )
            .err()
            .unwrap(),
        );
        assert!(error.contains("vector_encoding must be"), "{error}");
    }
    let error = message(
        wire::top_docs(&json!({"rank_by":["vector","ANN","AAAA"]}), &schema)
            .err()
            .unwrap(),
    );
    assert!(error.contains("invalid base64 float32 vector"), "{error}");
    let mut rows = vec![
        json!({"id": 1, "vector": [1.0, 0.0], "category": "a"}),
        json!({"id": 2}),
    ];
    wire::encode_row_vectors(&mut rows, &schema);
    assert_eq!(rows[0]["vector"], "AACAPwAAAAA=");
    assert_eq!(rows[0]["category"], "a");
    assert_eq!(rows[1], json!({"id": 2}));
}

#[tokio::test]
async fn base64_vector_encoding_applies_to_ranked_and_multi_query_rows() {
    use axum::{routing::post, Json, Router};
    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            assert!(request.get("vector_encoding").is_none(), "{request}");
            Json(json!({"docs": [{"id": "a", "vector": [1.0, 0.0], "_score_": 1.0}]}))
        }),
    );
    let (client, server) = serve(app).await;
    let schema = test_schema();
    let ranked = client
        .query_ranked_rows(
            "test",
            &schema,
            &json!({"rank_by":["vector","ANN",[1.0,0.0]],"include_attributes":["vector"],"vector_encoding":"base64"}),
        )
        .await
        .unwrap();
    assert_eq!(ranked["rows"][0]["vector"], "AACAPwAAAAA=");
    let float = client
        .query_ranked_rows(
            "test",
            &schema,
            &json!({"rank_by":["vector","ANN",[1.0,0.0]],"include_attributes":["vector"]}),
        )
        .await
        .unwrap();
    assert_eq!(float["rows"][0]["vector"], json!([1.0, 0.0]));
    let multi = client
        .multi_query(
            "test",
            &schema,
            &json!({"vector_encoding":"base64","queries":[
                {"rank_by":["vector","ANN","AACAPwAAAAA="],"include_attributes":true}
            ]}),
        )
        .await
        .unwrap();
    server.abort();
    assert_eq!(multi["results"][0]["rows"][0]["vector"], "AACAPwAAAAA=");
}

/// Item 3: datetime and bool group keys facet natively (Luxir field_facet
/// enumerates int and date values); keys sort natively and return in wire
/// form.
#[tokio::test]
async fn group_by_datetime_and_bool_use_native_facets() {
    use axum::{routing::post, Json, Router};
    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            let Some(field) = request.pointer("/ops/g/field_facet/field").cloned() else {
                // The missing-key supplementary query.
                return Json(json!({"found": 0}));
            };
            let buckets = if field == "ts" {
                json!([{"val": 1_700_000_000_000i64, "count": 2}, {"val": 1_600_000_000_000i64, "count": 1}])
            } else {
                assert_eq!(field, "active");
                json!([{"val": 1, "count": 2}, {"val": 0, "count": 1}])
            };
            Json(json!({"found": 3, "ops": {"g": {"buckets": buckets}}}))
        }),
    );
    let (client, server) = serve(app).await;
    let schema = p0_schema();
    let by_date = client
        .aggregate(
            "test",
            &schema,
            &json!({"aggregate_by": {"n": ["Count"]}, "group_by": ["ts"]}),
        )
        .await
        .unwrap();
    let by_bool = client
        .aggregate(
            "test",
            &schema,
            &json!({"aggregate_by": {"n": ["Count"]}, "group_by": ["active"]}),
        )
        .await
        .unwrap();
    server.abort();
    assert_eq!(
        by_date,
        json!({"aggregation_groups": [
            {"ts": "2020-09-13T12:26:40Z", "n": 1},
            {"ts": "2023-11-14T22:13:20Z", "n": 2}
        ]})
    );
    assert_eq!(
        by_bool,
        json!({"aggregation_groups": [{"active": false, "n": 1}, {"active": true, "n": 2}]})
    );
}

/// Item 3: Luxir cannot facet a double field, so float group keys group the
/// matching rows in the gateway with the same aggregates and null handling.
#[tokio::test]
async fn group_by_float_groups_matching_rows_in_the_gateway() {
    use axum::{routing::post, Json, Router};
    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(request): Json<Value>| async move {
            assert!(request.get("ops").is_none(), "no facet: {request}");
            assert_eq!(request["sort"], "id");
            assert_eq!(
                request.pointer("/filter/0/range"),
                Some(&json!({"field":"qty","gt":0}))
            );
            let fields = request["fields"].as_array().unwrap();
            assert!(fields.contains(&json!("price")) && fields.contains(&json!("qty")));
            Json(json!({"found": 4, "docs": [
                {"id": "a", "price": 1.5, "qty": 2},
                {"id": "b", "price": 1.5, "qty": 3},
                {"id": "c", "qty": 7},
                {"id": "d", "price": 0.5, "qty": 1}
            ]}))
        }),
    );
    let (client, server) = serve(app).await;
    let response = client
        .aggregate(
            "test",
            &p0_schema(),
            &json!({
                "aggregate_by": {
                    "n": ["Count"],
                    "total": ["Sum", "qty"],
                    "mean": ["Avg", "qty"],
                    "low": ["Min", "qty"],
                    "high": ["Max", "qty"],
                    "kinds": ["Distinct", "qty"]
                },
                "group_by": ["price"],
                "filters": ["qty", "Gt", 0]
            }),
        )
        .await;
    server.abort();
    assert_eq!(
        response.unwrap(),
        json!({"aggregation_groups": [
            {"price": null, "n": 1, "total": 7, "mean": 7.0, "low": 7, "high": 7, "kinds": 1},
            {"price": 0.5, "n": 1, "total": 1, "mean": 1.0, "low": 1, "high": 1, "kinds": 1},
            {"price": 1.5, "n": 2, "total": 5, "mean": 2.5, "low": 2, "high": 3, "kinds": 2}
        ]})
    );
}

#[tokio::test]
async fn group_by_float_refuses_more_rows_than_the_scan_limit() {
    use axum::{routing::post, Json, Router};
    let app = Router::new().route(
        "/collections/test/_search",
        post(|Json(_request): Json<Value>| async move {
            Json(json!({"found": GROUP_SCAN_LIMIT + 1, "docs": []}))
        }),
    );
    let (client, server) = serve(app).await;
    let error = client
        .aggregate(
            "test",
            &p0_schema(),
            &json!({"aggregate_by": {"n": ["Count"]}, "group_by": ["price"]}),
        )
        .await
        .unwrap_err();
    server.abort();
    assert!(message(error).contains("UnsupportedByStore: luxir: aggregate_by.group_scan_limit"));
}

/// Item 7: `return_affected_ids` lists the wire ids behind each `rows_*`
/// count; without it the response is unchanged.
#[tokio::test]
async fn write_returns_affected_ids() {
    use axum::{routing::post, Json, Router};
    let app = Router::new()
        .route(
            "/collections/test/_update",
            post(|Json(request): Json<Value>| async move {
                assert!(request.get("return_affected_ids").is_none(), "{request}");
                Json(json!({}))
            }),
        )
        .route(
            "/collections/test/_search",
            post(|Json(request): Json<Value>| async move {
                if request.pointer("/query/any_of").is_some() {
                    // fetch_raw for patch_rows: only "x" is stored.
                    Json(json!({"docs": [{"id": "x", "category": "old"}]}))
                } else {
                    // matching_ids for delete_by_filter.
                    Json(json!({"docs": [{"id": "f1"}, {"id": "f2"}]}))
                }
            }),
        );
    let (client, server) = serve(app).await;
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(test_schema()));
    let body = json!({
        "upsert_rows": [{"id": 1, "category": "a"}, {"id": "b", "category": "b"}],
        "patch_rows": [{"id": "x", "category": "new"}, {"id": "missing", "category": "new"}],
        "deletes": [3],
        "return_affected_ids": true
    });
    let response = client.write("test", &body).await.unwrap();
    assert_eq!(response["upserted_ids"], json!([1, "b"]));
    assert_eq!(response["patched_ids"], json!(["x"]));
    assert_eq!(response["deleted_ids"], json!([3]));
    assert_eq!(response["rows_affected"], 4);

    let filtered = client
        .write(
            "test",
            &json!({"delete_by_filter": ["category", "Eq", "old"], "return_affected_ids": true}),
        )
        .await
        .unwrap();
    assert_eq!(filtered["deleted_ids"], json!(["f1", "f2"]));
    assert_eq!(filtered["upserted_ids"], json!([]));
    assert_eq!(filtered["patched_ids"], json!([]));

    let plain = client
        .write(
            "test",
            &json!({"deletes": [3], "return_affected_ids": false}),
        )
        .await
        .unwrap();
    assert!(plain.get("deleted_ids").is_none(), "{plain}");
    let error = client
        .write(
            "test",
            &json!({"deletes": [3], "return_affected_ids": "yes"}),
        )
        .await
        .unwrap_err();
    server.abort();
    assert!(message(error).contains("return_affected_ids must be a boolean"));
}

// --- Fuzzy support ----------------------------------------------------------

fn fuzzy_schema() -> Schema {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(
        "company_name".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: false,
            fuzzy: true,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    fields.insert(
        "vector".into(),
        FieldKind::Vector {
            dims: 2,
            metric: "cosine".into(),
            precision: schema::Precision::F32,
            multi: false,
        },
    );
    Schema {
        fields,
        id_uuid: false,
        array_eq: Default::default(),
    }
}

#[test]
fn fuzzy_schema_wire_field_roundtrip() {
    let kind = schema::wire_field(
        "company_name",
        &json!({"type":"string","fuzzy":true}),
        "cosine_distance",
    )
    .unwrap();
    assert_eq!(
        kind,
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: false,
            fuzzy: true,
            filterable: true,
            text: schema::Text::default(),
        }
    );
    let native = schema::native_field(&kind);
    assert_eq!(native["type"], "string");
    assert!(native["variants"].get("fuzzy_cs").is_some(), "{native}");
    assert!(native["variants"].get("fuzzy_ci").is_some(), "{native}");
    assert_eq!(native["defaults"]["search"], "fuzzy_ci");
    assert_eq!(
        native["variants"]["fuzzy_cs"]["analyzer"]["tokenizer"],
        "unicode_word"
    );
    assert_eq!(
        native["variants"]["fuzzy_ci"]["analyzer"]["filters"],
        json!(["lowercase"])
    );
    let schema = Schema::from_native(&json!({"fields":{"company_name": native}})).unwrap();
    assert!(schema.is_fuzzy("company_name"));
    let wire = schema.to_wire();
    assert_eq!(wire["company_name"]["fuzzy"], json!(true));
}

#[test]
fn fuzzy_rejects_non_string_types() {
    let err = schema::wire_field("n", &json!({"type":"int","fuzzy":true}), "cosine_distance")
        .unwrap_err();
    assert!(
        message(err).contains("fuzzy is only valid on string"),
        "fuzzy on int should fail"
    );
}

#[test]
fn fuzzy_compatible_allows_upgrade() {
    let without = FieldKind::Scalar {
        scalar: Scalar::String,
        multi: false,
        fts: false,
        fuzzy: false,
        filterable: true,
        text: schema::Text::default(),
    };
    let with = FieldKind::Scalar {
        scalar: Scalar::String,
        multi: false,
        fts: false,
        fuzzy: true,
        filterable: true,
        text: schema::Text::default(),
    };
    assert!(
        schema::compatible(&with, &without),
        "existing fuzzy is compatible with a write that does not declare fuzzy"
    );
    assert!(
        !schema::compatible(&without, &with),
        "adding fuzzy to an existing non-fuzzy field is not compatible"
    );
}

#[test]
fn fuzzy_filter_single_token() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "turbopufer", {
        "max_edit_distance": [{"min_query_chars": 6, "distance": 1}],
        "case_sensitive": false
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    assert_eq!(result["fuzzy"]["field"], "company_name__fuzzy_ci");
    assert_eq!(result["fuzzy"]["term"], "turbopufer");
    assert_eq!(result["fuzzy"]["max_edits"], 1);
    assert_eq!(result["fuzzy"]["prefix_length"], 0);
}

#[test]
fn fuzzy_filter_multi_token_ands_clauses() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "turbo pufer", {
        "max_edit_distance": [{"min_query_chars": 6, "distance": 1}],
        "case_sensitive": false
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    let clauses = result["boolean"]["filter"].as_array().unwrap();
    assert_eq!(clauses.len(), 2);
    assert_eq!(clauses[0]["fuzzy"]["term"], "turbo");
    assert_eq!(clauses[0]["fuzzy"]["field"], "company_name__fuzzy_ci");
    assert_eq!(clauses[1]["fuzzy"]["term"], "pufer");
}

#[test]
fn fuzzy_filter_distance_ladder() {
    let schema = fuzzy_schema();
    let rules = json!([
        {"min_query_chars": 6, "distance": 1},
        {"min_query_chars": 9, "distance": 2}
    ]);
    let f = json!(["company_name", "Fuzzy", "hi", {
        "max_edit_distance": rules
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    assert!(
        result["boolean"]["prohibited"].is_array(),
        "2-char query below threshold returns none(), got {result}"
    );

    let f2 = json!(["company_name", "Fuzzy", "helloo", {
        "max_edit_distance": rules
    }]);
    let result2 = filter::translate(&f2, &schema).unwrap();
    assert_eq!(
        result2["fuzzy"]["max_edits"], 1,
        "6-char query gets distance 1"
    );

    let f3 = json!(["company_name", "Fuzzy", "turbopufer", {
        "max_edit_distance": rules
    }]);
    let result3 = filter::translate(&f3, &schema).unwrap();
    assert_eq!(
        result3["fuzzy"]["max_edits"], 2,
        "10-char query gets distance 2"
    );
}

#[test]
fn fuzzy_filter_rejects_distance_above_two() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "test", {
        "max_edit_distance": [{"min_query_chars": 3, "distance": 3}]
    }]);
    assert!(filter::translate(&f, &schema).is_err());
}

#[test]
fn fuzzy_filter_rejects_invalid_min_query_chars() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "test", {
        "max_edit_distance": [{"min_query_chars": 2, "distance": 1}]
    }]);
    let err = filter::translate(&f, &schema).unwrap_err();
    assert!(message(err).contains("min_query_chars must be >= 3"));
}

#[test]
fn fuzzy_filter_rejects_non_fuzzy_attribute() {
    let mut schema = fuzzy_schema();
    schema.fields.insert(
        "category".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    let f = json!(["category", "Fuzzy", "test", {
        "max_edit_distance": [{"min_query_chars": 3, "distance": 1}]
    }]);
    assert!(filter::translate(&f, &schema).is_err());
}

#[test]
fn fuzzy_rank_by_produces_constant_score() {
    let schema = fuzzy_schema();
    let request = wire::top_docs(
        &json!({
            "rank_by": ["company_name", "Fuzzy", "turbopufer", {
                "max_edit_distance": [{"min_query_chars": 6, "distance": 1}],
                "case_sensitive": false
            }],
            "top_k": 5
        }),
        &schema,
    )
    .unwrap();
    let query = &request.body["query"];
    assert_eq!(query["constant_score"]["score"], 1.0);
    let inner = &query["constant_score"]["query"];
    assert_eq!(inner["fuzzy"]["field"], "company_name__fuzzy_ci");
    assert_eq!(inner["fuzzy"]["term"], "turbopufer");
    assert_eq!(inner["fuzzy"]["max_edits"], 1);
}

#[test]
fn fuzzy_filter_below_threshold_returns_none() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "ab", {
        "max_edit_distance": [{"min_query_chars": 6, "distance": 1}]
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    assert!(
        result["boolean"]["prohibited"].is_array(),
        "query shorter than every min_query_chars returns none(), got {result}"
    );
}

#[test]
fn fuzzy_filter_largest_min_query_chars_rule_wins() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "turbopufer", {
        "max_edit_distance": [
            {"min_query_chars": 3, "distance": 0},
            {"min_query_chars": 6, "distance": 1},
            {"min_query_chars": 9, "distance": 2}
        ]
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    assert_eq!(
        result["fuzzy"]["max_edits"], 2,
        "10-char query picks the rule with min_query_chars=9 (distance=2), not min_query_chars=3"
    );
}

#[test]
fn fuzzy_filter_case_sensitive_false_lowercases_term() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "TurboPufer", {
        "max_edit_distance": [{"min_query_chars": 6, "distance": 1}],
        "case_sensitive": false
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    assert_eq!(result["fuzzy"]["field"], "company_name__fuzzy_ci");
    assert_eq!(
        result["fuzzy"]["term"], "turbopufer",
        "uppercase query term should be lowercased for fuzzy_ci variant"
    );
}

#[test]
fn fuzzy_filter_case_sensitive_true_preserves_term() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "TurboPufer", {
        "max_edit_distance": [{"min_query_chars": 6, "distance": 1}]
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    assert_eq!(result["fuzzy"]["field"], "company_name__fuzzy_cs");
    assert_eq!(
        result["fuzzy"]["term"], "TurboPufer",
        "case_sensitive default true: term is preserved"
    );
}

#[test]
fn fuzzy_filter_multi_word_resolves_once_from_full_query() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "turbopufer inc", {
        "max_edit_distance": [{"min_query_chars": 6, "distance": 1}],
        "case_sensitive": false
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    let clauses = result["boolean"]["filter"].as_array().unwrap();
    assert_eq!(clauses.len(), 2);
    assert_eq!(
        clauses[0]["fuzzy"]["max_edits"], 1,
        "14-char full query meets min 6"
    );
    assert_eq!(
        clauses[1]["fuzzy"]["max_edits"], 1,
        "short token 'inc' still gets distance from full query"
    );
    assert_eq!(clauses[1]["fuzzy"]["term"], "inc");
}

#[test]
fn fuzzy_filter_array_string_attribute() {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(
        "tags".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: true,
            fts: false,
            fuzzy: true,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    let schema = Schema {
        fields,
        id_uuid: false,
        array_eq: Default::default(),
    };
    let f = json!(["tags", "Fuzzy", "turbopufer", {
        "max_edit_distance": [{"min_query_chars": 6, "distance": 1}],
        "case_sensitive": false
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    assert_eq!(result["fuzzy"]["field"], "tags__fuzzy_ci");
    assert_eq!(result["fuzzy"]["max_edits"], 1);
}

#[test]
fn fuzzy_filter_diacritics_cost_one_edit() {
    let schema = fuzzy_schema();
    let f = json!(["company_name", "Fuzzy", "München", {
        "max_edit_distance": [{"min_query_chars": 3, "distance": 0}]
    }]);
    let result = filter::translate(&f, &schema).unwrap();
    assert_eq!(result["fuzzy"]["field"], "company_name__fuzzy_cs");
    assert_eq!(
        result["fuzzy"]["term"], "München",
        "diacritics are preserved (not folded), so ü vs u costs 1 edit at search time"
    );
}

#[test]
fn fuzzy_rank_by_glob_produces_constant_score() {
    let mut schema = fuzzy_schema();
    schema.fields.insert(
        "name".into(),
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    let request = wire::top_docs(
        &json!({
            "rank_by": ["name", "Glob", "*turbo*"],
            "top_k": 5
        }),
        &schema,
    )
    .unwrap();
    let query = &request.body["query"];
    assert_eq!(query["constant_score"]["score"], 1.0);
}

#[test]
fn fuzzy_rank_by_sum_product_glob_fuzzy() {
    let schema = fuzzy_schema();
    let body = json!({
        "rank_by": ["Sum", [
            ["Product", 3, ["company_name", "Glob", "*turbopufer*"]],
            ["company_name", "Fuzzy", "turbopufer", {
                "max_edit_distance": [{"min_query_chars": 6, "distance": 1}],
                "case_sensitive": false
            }]
        ]],
        "top_k": 10
    });
    let combo = wire::ScoreCombination::parse(&body, &schema).unwrap();
    assert!(
        combo.is_some(),
        "Sum([Product(3, Glob), Fuzzy]) should parse"
    );
    let combo = combo.unwrap();
    assert_eq!(combo.op, "Sum");
    assert_eq!(combo.legs.len(), 2);
    assert_eq!(combo.legs[0].weight, 3.0);
    assert_eq!(combo.legs[1].weight, 1.0);
    let glob_query = &combo.legs[0].body["query"];
    assert_eq!(glob_query["constant_score"]["score"], 1.0);
    let fuzzy_query = &combo.legs[1].body["query"];
    assert_eq!(fuzzy_query["constant_score"]["score"], 1.0);
}

#[test]
fn glob_rejects_non_string_types() {
    let err =
        schema::wire_field("n", &json!({"type":"int","glob":true}), "cosine_distance").unwrap_err();
    assert!(
        message(err).contains("glob is only valid on string"),
        "glob on int should fail"
    );
}

#[test]
fn glob_accepts_string_type() {
    let kind = schema::wire_field(
        "name",
        &json!({"type":"string","glob":true}),
        "cosine_distance",
    )
    .unwrap();
    assert!(matches!(
        kind,
        FieldKind::Scalar {
            scalar: Scalar::String,
            ..
        }
    ));
}

#[test]
fn fuzzy_and_glob_schema_accepted() {
    let kind = schema::wire_field(
        "company_name",
        &json!({"type":"string","fuzzy":true,"glob":true}),
        "cosine_distance",
    )
    .unwrap();
    assert!(matches!(
        kind,
        FieldKind::Scalar {
            scalar: Scalar::String,
            fuzzy: true,
            ..
        }
    ));
}

#[test]
fn fuzzy_array_string_schema_roundtrip() {
    let kind = schema::wire_field(
        "tags",
        &json!({"type":"[]string","fuzzy":true}),
        "cosine_distance",
    )
    .unwrap();
    assert!(matches!(
        kind,
        FieldKind::Scalar {
            scalar: Scalar::String,
            multi: true,
            fuzzy: true,
            ..
        }
    ));
    let native = schema::native_field(&kind);
    assert!(native["variants"].get("fuzzy_cs").is_some());
    assert!(native["variants"].get("fuzzy_ci").is_some());
}

// --- P1a: text search and filter gaps ------------------------------------

fn p1a_schema() -> Schema {
    let definitions = json!({
        "name": {"type": "string", "fuzzy": true, "glob": true},
        "title": {"type": "string", "full_text_search": {
            "language": "english", "stemming": true, "remove_stopwords": true, "case_sensitive": false
        }},
        "category": {"type": "string"},
        "tags": {"type": "[]string"},
        "scores": {"type": "[]float"},
        "ids": {"type": "[]uuid"},
        "vector": {"type": "[2]f32"},
    });
    let mut schema = Schema::default();
    for (name, definition) in definitions.as_object().unwrap() {
        let kind = schema::wire_field(name, definition, "cosine_distance").unwrap();
        if schema::wants_array_eq(&kind) {
            schema.array_eq.insert(name.clone());
        }
        schema.fields.insert(name.clone(), kind);
    }
    schema
}

#[test]
fn fts_options_map_to_luxir_analyzers_and_round_trip() {
    let kind = schema::wire_field(
        "title",
        &json!({"type":"string","full_text_search":{"language":"english","stemming":true,"remove_stopwords":true,"case_sensitive":false}}),
        "cosine_distance",
    )
    .unwrap();
    let native = schema::native_field(&kind);
    let analyzer = &native["variants"]["fts"]["analyzer"];
    assert_eq!(analyzer["tokenizer"], "unicode_word");
    let filters = analyzer["filters"].as_array().unwrap();
    assert_eq!(filters[0], "lowercase");
    assert_eq!(filters[1]["name"], "stop");
    assert!(filters[1]["params"]["words"]
        .as_array()
        .unwrap()
        .contains(&json!("the")));
    assert_eq!(filters[2], "kstem");
    // Persisted and read back, the options survive and compare equal.
    let parsed = Schema::from_native(&json!({"fields": {"title": native}})).unwrap();
    assert_eq!(parsed.fields["title"], kind);
    assert!(schema::compatible(&parsed.fields["title"], &kind));
    assert_eq!(
        parsed.to_wire()["title"]["full_text_search"],
        json!({"case_sensitive":false,"ascii_folding":false,"stemming":true,"remove_stopwords":true})
    );
    // Case-sensitive, accent-folding, no stemming: no lowercase, fold only.
    let sensitive = schema::wire_field(
        "tags",
        &json!({"type":"[]string","full_text_search":{"case_sensitive":true,"ascii_folding":true}}),
        "cosine_distance",
    )
    .unwrap();
    assert_eq!(
        schema::native_field(&sensitive)["variants"]["fts"]["analyzer"],
        json!({"tokenizer":"unicode_word","filters":["fold"]})
    );
    // `true` keeps the established analyzer and wire shape.
    let plain = schema::wire_field(
        "body",
        &json!({"type":"string","full_text_search":true}),
        "cosine_distance",
    )
    .unwrap();
    assert_eq!(
        schema::native_field(&plain)["variants"]["fts"]["analyzer"],
        schema::text_analyzer()
    );
    let plain_parsed =
        Schema::from_native(&json!({"fields": {"body": schema::native_field(&plain)}})).unwrap();
    assert_eq!(plain_parsed.to_wire()["body"]["full_text_search"], true);
    // A different analyzer on an existing attribute is a type change.
    assert!(!schema::compatible(&plain, &kind));
    assert!(!schema::compatible(&kind, &plain));
    // Defaults Luxir cannot vary are accepted only at turbopuffer's values.
    for accepted in [
        json!({"k1": 1.2, "b": 0.75, "max_token_length": 39, "tokenizer": "word_v3"}),
        json!({"language": "french"}),
    ] {
        schema::wire_field(
            "t",
            &json!({"type":"string","full_text_search":accepted}),
            "cosine_distance",
        )
        .unwrap();
    }
    for rejected in [
        json!({"k1": 2.0}),
        json!({"b": 0.5}),
        json!({"tokenizer": "pre_tokenized_array"}),
        json!({"max_token_length": 100}),
        json!({"language": "french", "stemming": true}),
        json!({"unknown": true}),
    ] {
        let error = message(
            schema::wire_field(
                "t",
                &json!({"type":"string","full_text_search":rejected}),
                "cosine_distance",
            )
            .unwrap_err(),
        );
        assert!(
            error.contains("UnsupportedByStore: luxir: schema.full_text_search"),
            "{rejected}: {error}"
        );
    }
}

#[test]
fn documented_glob_and_fuzzy_score_combination_parses_with_weights() {
    let schema = p1a_schema();
    let combo = wire::ScoreCombination::parse(
        &json!({"rank_by": ["Sum", [
            ["Product", 3, ["name", "Glob", "*turbopufer*"]],
            ["name", "Fuzzy", "turbopufer", {"max_edit_distance": [{"min_query_chars": 6, "distance": 1}], "case_sensitive": false}],
        ]], "limit": 10}),
        &schema,
    )
    .unwrap()
    .unwrap();
    assert_eq!(combo.op, "Sum");
    assert_eq!(
        combo.legs.iter().map(|leg| leg.weight).collect::<Vec<_>>(),
        vec![3.0, 1.0]
    );
    assert_eq!(
        combo.legs[0].body["query"],
        json!({"constant_score":{"query":{"wildcard":{"field":"name__self","pattern":"*turbopufer*"}},"score":1.0}})
    );
    assert_eq!(
        combo.legs[1].body["query"]["constant_score"]["query"]["fuzzy"]["max_edits"],
        1
    );
    // The documented weighted BM25 shape: Product(weight, leg) inside Sum.
    let weighted = wire::ScoreCombination::parse(
        &json!({"rank_by": ["Sum", [
            ["Product", 3, ["title", "BM25", "python beginner"]],
            ["Product", 2, ["title", "BM25", "python"]],
            ["title", "BM25", "beginner"],
        ]]}),
        &schema,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        weighted
            .legs
            .iter()
            .map(|leg| leg.weight)
            .collect::<Vec<_>>(),
        vec![3.0, 2.0, 1.0]
    );
    // A top-level weighted leg is one scaled score.
    let single = wire::ScoreCombination::parse(
        &json!({"rank_by": ["Product", 2, ["title", "BM25", "python"]]}),
        &schema,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        (
            single.op.as_str(),
            single.legs.iter().map(|leg| leg.weight).collect::<Vec<_>>()
        ),
        ("Sum", vec![2.0])
    );
    // The legacy Product of legs is unchanged.
    let product = wire::ScoreCombination::parse(
        &json!({"rank_by": ["Product", [["title", "BM25", "a"], ["title", "BM25", "b"]]]}),
        &schema,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        (
            product.op.as_str(),
            product
                .legs
                .iter()
                .map(|leg| leg.weight)
                .collect::<Vec<_>>()
        ),
        ("Product", vec![1.0, 1.0])
    );
    assert!(wire::ScoreCombination::parse(
        &json!({"rank_by": ["Product", 2, ["Sum", [["title", "BM25", "a"]]]]}),
        &schema,
    )
    .is_err());
}

#[test]
fn glob_character_classes_and_alternation_become_anchored_regex() {
    let schema = p1a_schema();
    let pattern = |glob: &str| filter::glob_regex(glob).unwrap();
    assert_eq!(pattern("a[bc]*"), "a[bc].*");
    assert_eq!(pattern("[!a-c]?"), "[^a-c].");
    assert_eq!(pattern("[^x]"), "[^x]");
    assert_eq!(pattern("{foo,ba?}.txt"), "(foo|ba.)\\.txt");
    assert_eq!(pattern("{a,{b,c}}"), "(a|(b|c))");
    assert_eq!(pattern("x,y"), "x,y");
    assert_eq!(pattern("[]a]"), "[\\]a]");
    assert_eq!(pattern("\\[lit\\]"), "\\[lit\\]");
    assert_eq!(pattern("a+b(c)"), "a\\+b\\(c\\)");
    for bad in ["a[bc", "{a,b", "a\\"] {
        assert!(filter::glob_regex(bad).is_err(), "{bad}");
    }
    assert_eq!(
        filter::translate(&json!(["category", "Glob", "[ab]*"]), &schema).unwrap(),
        json!({"regex":{"field":"category__self","pattern":"[ab].*"}})
    );
    assert_eq!(
        filter::translate(&json!(["category", "IGlob", "{x,y}z"]), &schema).unwrap(),
        json!({"regex":{"field":"category__self","pattern":"(x|y)z","case_insensitive":true}})
    );
    let not = filter::translate(&json!(["category", "NotGlob", "[ab]*"]), &schema).unwrap();
    assert_eq!(
        not["boolean"]["prohibited"][0]["regex"]["pattern"],
        "[ab].*"
    );
    // Plain wildcards keep the wildcard query.
    assert_eq!(
        filter::translate(&json!(["category", "Glob", "a*"]), &schema).unwrap(),
        json!({"wildcard":{"field":"category__self","pattern":"a*"}})
    );
}

#[test]
fn regex_filters_match_any_element_of_string_arrays() {
    let schema = p1a_schema();
    assert_eq!(
        filter::translate(&json!(["tags", "Regex", "py.*"]), &schema).unwrap(),
        json!({"regex":{"field":"tags__self","pattern":"py.*"}})
    );
    assert_eq!(
        filter::translate(&json!(["tags", "IRegex", "py"]), &schema).unwrap(),
        json!({"regex":{"field":"tags__self","pattern":"[pP][yY]"}})
    );
    let error = message(filter::translate(&json!(["scores", "Regex", "1"]), &schema).unwrap_err());
    assert!(
        error.contains("UnsupportedByStore: luxir: regex_filters"),
        "{error}"
    );
}

#[test]
fn array_eq_and_in_compare_whole_arrays_through_the_hash_field() {
    let schema = p1a_schema();
    let hash =
        |items: Value, scalar: Scalar| schema::array_hash(items.as_array().unwrap(), &scalar);
    let ab = hash(json!(["a", "b"]), Scalar::String);
    assert_ne!(ab, hash(json!(["b", "a"]), Scalar::String), "order matters");
    assert_ne!(
        ab,
        hash(json!(["a", "b", "b"]), Scalar::String),
        "repeats matter"
    );
    assert_eq!(
        hash(json!([1, 2.5]), Scalar::Double),
        hash(json!([1.0, 2.5]), Scalar::Double)
    );
    assert_eq!(
        hash(json!(["2020-01-01T00:00:00Z"]), Scalar::Date),
        hash(json!([1577836800000i64]), Scalar::Date)
    );
    let upper = "550E8400-E29B-41D4-A716-446655440000";
    assert_eq!(
        hash(json!([upper]), Scalar::Uuid),
        hash(json!([upper.to_lowercase()]), Scalar::Uuid)
    );
    assert_eq!(
        filter::translate(&json!(["tags", "Eq", ["a", "b"]]), &schema).unwrap(),
        json!({"any_of":{"field":"hx_q_tags","values":[ab]}})
    );
    let within = filter::translate(&json!(["tags", "In", [["a", "b"], []]]), &schema).unwrap();
    assert_eq!(
        within["any_of"]["values"],
        json!([ab, hash(json!([]), Scalar::String)])
    );
    let not = filter::translate(&json!(["tags", "NotEq", ["a", "b"]]), &schema).unwrap();
    assert_eq!(
        not["boolean"]["prohibited"][0]["any_of"]["field"],
        "hx_q_tags"
    );
    assert_eq!(
        filter::translate(&json!(["tags", "In", []]), &schema).unwrap(),
        json!({"boolean":{"filter":[{"all":true}],"prohibited":[{"all":true}]}})
    );
    // Null equality is still attribute absence.
    let null = filter::translate(&json!(["tags", "Eq", null]), &schema).unwrap();
    assert_eq!(
        null["boolean"]["prohibited"][0],
        json!({"exists":{"field":"tags"}})
    );
    for filter in [
        json!(["tags", "Eq", "a"]),
        json!(["tags", "In", ["a"]]),
        json!(["tags", "Lt", "a"]),
    ] {
        let error = message(filter::translate(&filter, &schema).unwrap_err());
        assert!(
            error.contains("UnsupportedByStore: luxir: array_filters"),
            "{filter}: {error}"
        );
    }
    // Writes store the same hash the filter compares.
    let doc = wire::encode_doc(
        json!({"id": "1", "tags": ["a", "b"], "scores": [1, 2.5], "category": "x"}),
        &schema,
    )
    .unwrap();
    assert_eq!(doc["hx_q_tags"], json!(ab));
    assert_eq!(
        doc["hx_q_scores"],
        json!(hash(json!([1.0, 2.5]), Scalar::Double))
    );
    assert!(doc.get("hx_q_category").is_none());
    // A legacy array (no hash field) writes no hash and keeps its 422.
    let mut legacy = schema.clone();
    legacy.array_eq.remove("tags");
    let doc = wire::encode_doc(json!({"id": "1", "tags": ["a"]}), &legacy).unwrap();
    assert!(doc.get("hx_q_tags").is_none());
    assert!(filter::translate(&json!(["tags", "Eq", ["a"]]), &legacy).is_err());
}

#[test]
fn array_hash_fields_are_created_with_arrays_and_hidden_from_the_wire() {
    let tags = schema::wire_field("tags", &json!({"type":"[]string"}), "cosine_distance").unwrap();
    assert!(schema::wants_array_eq(&tags));
    let hidden = schema::wire_field(
        "tags",
        &json!({"type":"[]string","filterable":false}),
        "cosine_distance",
    )
    .unwrap();
    assert!(!schema::wants_array_eq(&hidden));
    assert_eq!(schema::array_eq_field("tags"), "hx_q_tags");
    assert!(names::attribute("hx_q_tags").is_none());
    // `names::field` never produces the prefix, whatever the attribute.
    for attribute in ["hx_q_tags", "q_tags", "hx_", "Q"] {
        assert!(
            !names::field(attribute).unwrap().starts_with("hx_q"),
            "{attribute}"
        );
    }
    let parsed = Schema::from_native(&json!({"fields": {
        "tags": schema::native_field(&tags),
        "hx_q_tags": schema::array_eq_native(),
        "old": schema::native_field(&tags),
        "hx_q_gone": schema::array_eq_native(),
    }}))
    .unwrap();
    assert!(parsed.array_eq.contains("tags"));
    assert!(!parsed.array_eq.contains("old"));
    assert!(!parsed.array_eq.contains("gone"));
    assert_eq!(
        parsed.fields.keys().collect::<Vec<_>>(),
        vec!["old", "tags"]
    );
    assert!(parsed.to_wire().get("hx_q_tags").is_none());
}

#[test]
fn large_negated_knn_pages_are_deepened_only_for_plain_searches() {
    let schema = p1a_schema();
    let request = wire::top_docs(
        &json!({"rank_by":["vector","ANN",[1.0,0.0]],"top_k":3,"filters":["category","NotEq","a"]}),
        &schema,
    )
    .unwrap();
    assert_eq!(wire::negated_knn_page(&request.body), Some(3));
    let positive = wire::top_docs(
        &json!({"rank_by":["vector","ANN",[1.0,0.0]],"filters":["category","Eq","a"]}),
        &schema,
    )
    .unwrap();
    assert_eq!(wire::negated_knn_page(&positive.body), None);
    let faceted = wire::top_docs(
        &json!({"rank_by":["vector","ANN",[1.0,0.0]],"filters":["Not",["category","Eq","a"]],
            "facets":{"c":{"field":"category"}}}),
        &schema,
    )
    .unwrap();
    assert_eq!(wire::negated_knn_page(&faceted.body), None);
}

#[tokio::test]
async fn negated_knn_above_the_exact_limit_grows_k_until_the_page_fills() {
    use axum::{
        routing::{get, post},
        Json, Router,
    };
    use std::sync::Mutex;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = seen.clone();
    let app = Router::new()
        .route(
            "/collections/test/_search",
            post(move |Json(request): Json<Value>| {
                let record = record.clone();
                async move {
                    let k = request["query"]["knn"]["k"].as_u64().unwrap();
                    record
                        .lock()
                        .unwrap()
                        .push((k, request["query"]["knn"]["exact"].clone()));
                    // Post-candidate negation: one surviving row per 8
                    // candidates, at most `limit` of them.
                    let survivors = (k / 8).min(request["limit"].as_u64().unwrap());
                    let docs: Vec<Value> = (0..survivors)
                        .map(|i| json!({"id": format!("d{i}")}))
                        .collect();
                    Json(json!({"docs": docs}))
                }
            }),
        )
        .route(
            "/collections/test/_stats",
            get(|| async {
                Json(json!({"collections":[{"name":"test","totals":{"live_docs":1_000_000}}]}))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let schema = p1a_schema();
    let request = wire::top_docs(
        &json!({"rank_by":["vector","kNN",[1.0,0.0]],"top_k":10,"filters":["Not",["category","Eq","a"]]}),
        &schema,
    )
    .unwrap();
    let response = client.search("test", request.body).await.unwrap();
    server.abort();
    assert_eq!(response["docs"].as_array().unwrap().len(), 10);
    let seen = seen.lock().unwrap().clone();
    // 40 -> 160 candidates; the kNN stays exact on every pass.
    assert_eq!(seen, vec![(40, json!(true)), (160, json!(true))]);
}

/// A mock Luxir that answers `_search` with `search` and records every
/// `_search` and `_update` body.
async fn mock_luxir(
    search: impl Fn(&Value) -> Value + Clone + Send + Sync + 'static,
) -> (
    LuxirClient,
    Arc<Mutex<Vec<Value>>>,
    Arc<Mutex<Vec<Value>>>,
    tokio::task::JoinHandle<()>,
) {
    use axum::{routing::post, Json, Router};
    let searches = Arc::new(Mutex::new(Vec::new()));
    let updates = Arc::new(Mutex::new(Vec::new()));
    let (seen_searches, seen_updates) = (searches.clone(), updates.clone());
    let app = Router::new()
        .route(
            "/collections/test/_search",
            post(move |Json(request): Json<Value>| {
                let search = search.clone();
                let seen = seen_searches.clone();
                async move {
                    seen.lock().unwrap().push(request.clone());
                    Json(search(&request))
                }
            }),
        )
        .route(
            "/collections/test/_update",
            post(move |Json(request): Json<Value>| {
                let seen = seen_updates.clone();
                async move {
                    seen.lock().unwrap().push(request);
                    Json(json!({}))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let mut schema = test_schema();
    schema.fields.insert(
        "version".into(),
        FieldKind::Scalar {
            scalar: Scalar::Int,
            multi: false,
            fts: false,
            fuzzy: false,
            filterable: true,
            text: schema::Text::default(),
        },
    );
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(schema));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (client, searches, updates, server)
}

#[tokio::test]
async fn conditional_writes_follow_turbopuffer_missing_row_rules() {
    // Stored: "a" (version 2) and numeric id 7 (version 9).
    let stored = [
        json!({"id": "a", "version": 2, "category": "x"}),
        json!({"id": wire::row_id(&json!(7)).unwrap(), "version": 9}),
    ];
    let (client, searches, updates, server) = mock_luxir(move |request| {
        let wanted: Vec<Value> = request
            .pointer("/query/any_of/values")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        json!({"docs": stored.iter().filter(|d| wanted.contains(&d["id"])).cloned().collect::<Vec<_>>()})
    })
    .await;

    // Upserts: "a" passes (2 < 3), 7 fails (9 !< 4), "new" is missing and
    // is upserted unconditionally.
    let response = client
        .write(
            "test",
            &json!({
                "upsert_rows": [
                    {"id": "a", "version": 3},
                    {"id": 7, "version": 4},
                    {"id": "new", "version": 1}
                ],
                "upsert_condition": ["version", "Lt", {"$ref_new": "version"}]
            }),
        )
        .await
        .unwrap();
    assert_eq!(response["rows_upserted"], 2, "{response}");
    let written: Vec<Value> = updates.lock().unwrap()[0]["docs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|doc| doc["id"].clone())
        .collect();
    assert_eq!(written, vec![json!("a"), json!("new")]);
    // The numeric id was read with its native encoding.
    assert!(searches.lock().unwrap()[0]
        .pointer("/query/any_of/values")
        .unwrap()
        .as_array()
        .unwrap()
        .contains(&json!(wire::row_id(&json!(7)).unwrap())));

    // Deletes: a missing id is skipped without evaluating; $ref_new is null.
    let response = client
        .write(
            "test",
            &json!({"deletes": ["a", 7, "missing"], "delete_condition": ["Or", [["version", "Gte", 9], ["category", "Eq", {"$ref_new": "category"}]]]}),
        )
        .await
        .unwrap();
    assert_eq!(response["rows_deleted"], 1, "{response}");
    assert_eq!(
        updates.lock().unwrap()[1]["delete_ids"],
        json!([wire::row_id(&json!(7)).unwrap()])
    );

    // Patches: a missing id is skipped, a failing row is skipped; nothing to write.
    let response = client
        .write(
            "test",
            &json!({"patch_rows": [{"id": "missing", "version": 1}, {"id": "a", "version": 1}], "patch_condition": ["version", "Lt", {"$ref_new": "version"}]}),
        )
        .await
        .unwrap();
    assert_eq!(response["rows_patched"], 0, "{response}");
    assert_eq!(updates.lock().unwrap().len(), 2, "no update submitted");

    // A malformed condition is a 400 before anything is written.
    let error = client
        .write(
            "test",
            &json!({"deletes": ["a"], "delete_condition": ["version", "Nope", 1]}),
        )
        .await
        .unwrap_err();
    assert!(message(error).contains("invalid write condition"));
    assert_eq!(updates.lock().unwrap().len(), 2);
    server.abort();
}

#[tokio::test]
async fn multi_query_facets_count_every_leg_candidate() {
    let (client, searches, _, server) = mock_luxir(|request| {
        if request.pointer("/query/any_of").is_some() {
            json!({"docs": [], "ops": {"cats": {"buckets": [{"val": "x", "count": 3}]}}})
        } else if request.pointer("/query/knn").is_some() {
            json!({"docs": [{"id": "a", "_score": 0.9}, {"id": "b", "_score": 0.8}]})
        } else {
            json!({"docs": [{"id": "b", "_score": 2.0}, {"id": "c", "_score": 1.0}]})
        }
    })
    .await;
    let schema = client.existing_schema("test").await.unwrap();
    // Standalone legs: facets over the union of returned rows.
    let body = json!({
        "queries": [
            {"rank_by": ["vector", "ANN", [1.0, 0.0]], "top_k": 2},
            {"rank_by": ["vector", "ANN", [0.0, 1.0]], "top_k": 2, "filters": ["category", "Eq", "x"]}
        ],
        "facets": {"cats": {"field": "category", "top": 5}}
    });
    let out = client.multi_query("test", &schema, &body).await.unwrap();
    assert_eq!(out["results"].as_array().unwrap().len(), 2, "{out}");
    assert_eq!(out["facets"]["cats"]["buckets"][0]["count"], 3, "{out}");
    let facet_request = searches
        .lock()
        .unwrap()
        .iter()
        .find(|r| r.pointer("/query/any_of").is_some())
        .cloned()
        .unwrap();
    assert_eq!(
        facet_request["query"]["any_of"]["values"],
        json!(["a", "b"])
    );
    assert_eq!(facet_request["limit"], 0);
    assert_eq!(
        facet_request["ops"]["cats"],
        json!({"field_facet": {"field": "category", "limit": 5}})
    );

    // Weighted RRF: zero-weight legs still contribute facet candidates.
    searches.lock().unwrap().clear();
    let body = json!({
        "queries": [
            {"rank_by": ["vector", "ANN", [1.0, 0.0]], "limit": 2},
            {"rank_by": ["vector", "ANN", [0.0, 1.0]], "limit": 2}
        ],
        "rerank_by": ["RRF", {"weights": [1, 0]}],
        "facets": {"cats": {"field": "category"}}
    });
    let out = client.multi_query("test", &schema, &body).await.unwrap();
    assert_eq!(out["rows"].as_array().unwrap().len(), 2, "{out}");
    assert_eq!(out["facets"]["cats"]["buckets"][0]["val"], "x", "{out}");
    assert_eq!(
        searches.lock().unwrap().len(),
        3,
        "two legs and one facet read"
    );

    // No candidates: empty buckets without a facet read.
    server.abort();
    let (client, searches, _, server) = mock_luxir(|_| json!({"docs": []})).await;
    let body = json!({
        "queries": [{"rank_by": ["vector", "ANN", [1.0, 0.0]], "top_k": 2}],
        "facets": {"cats": {"field": "category"}}
    });
    let out = client.multi_query("test", &schema, &body).await.unwrap();
    assert_eq!(out["facets"], json!({"cats": {"buckets": []}}));
    assert_eq!(searches.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn explain_query_reports_each_native_request() {
    let (client, _, _, server) =
        mock_luxir(|_| json!({"docs": [{"id": "a", "_score": 0.5}]})).await;
    let out = client
        .explain_query(
            "test",
            &json!({"rank_by": ["vector", "ANN", [1.0, 0.0]], "top_k": 1}),
        )
        .await
        .unwrap();
    let plan = out["plan_text"].as_str().unwrap();
    assert!(plan.contains("1 native request(s)"), "{plan}");
    assert!(plan.contains("POST /collections/test/_search"), "{plan}");
    assert!(plan.contains("\"knn\""), "{plan}");
    // Invalid queries keep their error.
    assert!(client
        .explain_query("test", &json!({"rank_by": ["nope", "ANN", [1.0]]}))
        .await
        .is_err());
    server.abort();
}

#[tokio::test]
async fn recall_compares_ann_with_exact_knn() {
    let (client, searches, _, server) = mock_luxir(|request| {
        if request["sort"] == "id" {
            return json!({"docs": [
                {"id": "a", "vector": [1.0, 0.0]},
                {"id": "b", "vector": [0.0, 1.0]}
            ]});
        }
        let exact = request
            .pointer("/query/knn/exact")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if exact {
            json!({"docs": [{"id": "a", "_score": 1.0}, {"id": "b", "_score": 0.5}]})
        } else {
            json!({"docs": [{"id": "a", "_score": 1.0}, {"id": "c", "_score": 0.4}]})
        }
    })
    .await;
    let out = client
        .recall("test", &json!({"num": 2, "top_k": 2}))
        .await
        .unwrap();
    assert_eq!(out["avg_recall"], 0.5, "{out}");
    assert_eq!(out["avg_exhaustive_count"], 2.0, "{out}");
    assert_eq!(out["avg_ann_count"], 2.0, "{out}");
    assert!(out.get("ground_truth").is_none());
    assert_eq!(
        searches.lock().unwrap().len(),
        5,
        "sample + 2 x (ann, exact)"
    );

    let out = client
        .recall(
            "test",
            &json!({"rank_by": ["vector", "ANN", [1.0, 0.0]], "top_k": 2, "include_ground_truth": true}),
        )
        .await
        .unwrap();
    assert_eq!(out["ground_truth"][0]["query_vector"], json!([1.0, 0.0]));
    assert_eq!(
        out["ground_truth"][0]["nearest_neighbors"][0]["id"], "a",
        "{out}"
    );
    for bad in [
        json!({"num": 2, "rank_by": ["vector", "ANN", [1.0, 0.0]]}),
        json!({"rank_by": ["category", "BM25", "x"]}),
        json!({"num": 0}),
        json!({"unknown": 1}),
    ] {
        assert!(client.recall("test", &bad).await.is_err(), "{bad}");
    }
    server.abort();
}

/// Luxir can lose its volume under a running gateway. Once it reports the
/// collection missing, the next write must create it again.
#[tokio::test]
async fn a_lost_collection_drops_its_cached_schema() {
    use axum::{http::StatusCode, routing::get, Json, Router};

    let missing = || async {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error": {"kind": "collection_not_found", "message": "gone"}})),
        )
    };
    let app = Router::new()
        .route("/collections/test/_stats", get(missing))
        .route("/collections/test/_schema", get(missing));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LuxirClient::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    client
        .schemas
        .lock()
        .unwrap()
        .insert("test".into(), Arc::new(test_schema()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    assert!(client.schema("test").await.unwrap().is_some(), "cached");
    let error = client.head_namespace("test").await.unwrap_err();
    assert!(error.is_not_found(), "{error}");
    assert!(client.schema("test").await.unwrap().is_none(), "stale");
    server.abort();
}
