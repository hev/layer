package hevlayer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCollectionRequests(t *testing.T) {
    mux := http.NewServeMux()
    mux.HandleFunc("/collections/products/_update", func(w http.ResponseWriter, r *http.Request) {
        var body map[string]json.RawMessage
        if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" ||
            json.NewDecoder(r.Body).Decode(&body) != nil {
            t.Error("expected a JSON collection update")
        }
        if string(body["docs"]) != `[{"id":"one"}]` || string(body["delete_ids"]) != `["old"]` ||
            string(body["commit"]) != "{}" {
            t.Errorf("unexpected update body: %s", body)
        }
        _, _ = w.Write([]byte(`{"status":"ok","commit":"test:2"}`))
    })
    mux.HandleFunc("/collections/products/_search", func(w http.ResponseWriter, r *http.Request) {
        var body map[string]json.RawMessage
        if r.Method != "POST" || r.Header.Get("Accept") != "application/json" ||
            json.NewDecoder(r.Body).Decode(&body) != nil || string(body["limit"]) != "0" {
            t.Errorf("unexpected search: %s %s %s", r.Method, r.Header, body)
        }
        _, _ = w.Write([]byte(`[{"found":1},{"found":2}]`))
    })
    server := httptest.NewServer(mux)
    defer server.Close()
    client := NewClient(WithBaseURL(server.URL))
    ctx := context.Background()
    update, err := client.UpdateCollection(ctx, "products", &UpdateCollectionRequest{
        Docs: []CollectionDocument{{"id": "one"}}, DeleteIds: []string{"old"}, Commit: &CollectionCommit{},
    })
    if err != nil || update.Status != "ok" {
        t.Fatalf("update = %v, %v", update, err)
    }
    limit := int64(0)
    result, err := client.SearchCollectionWithPerf(ctx, "products", &SearchCollectionRequest{Limit: &limit})
    if err != nil {
        t.Fatal(err)
    }
    if batches, ok := result.Data.([]interface{}); !ok || len(batches) != 2 {
        t.Fatalf("search result = %#v", result.Data)
    }
}

func TestGitWireTypes(t *testing.T) {
    server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        var body map[string]interface{}
        if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
            t.Error(err)
            return
        }
        if r.Method != http.MethodPost || body["version"] != float64(1) {
            t.Error("Git wire requires POST and a numeric version")
        }
        w.Header().Set("Content-Type", "application/json")
        switch r.URL.Path {
        case "/v2/git/snapshots", "/v2/git/revisions":
            if body["complete"] != true {
                t.Error("Git publication requires a boolean completeness flag")
            }
            _ = json.NewEncoder(w).Encode(map[string]interface{}{"version": 1, "generation": 3, "accepted_files": 0})
        case "/v2/git/search":
            _ = json.NewEncoder(w).Encode(map[string]interface{}{"version": 1, "results": []GitSearchHit{}, "versions_complete": false})
        default:
            t.Error("unexpected Git route")
        }
    }))
    defer server.Close()
    client := NewClient(WithBaseURL(server.URL))
    ctx := context.Background()
    snapshot, err := client.PublishGitSnapshot(ctx, &GitSnapshotRequest{Version: 1, Complete: true, Files: []GitFile{}})
    if err != nil || snapshot.Version != 1 || snapshot.Generation != 3 {
        t.Fatalf("unexpected Git snapshot response: %#v %v", snapshot, err)
    }
    revisions, err := client.PublishGitRevisions(ctx, &GitRevisionSet{Version: 1, Complete: true, Revisions: []GitRevision{}})
    if err != nil || revisions.Version != 1 || revisions.AcceptedFiles != 0 {
        t.Fatalf("unexpected Git revisions response: %#v %v", revisions, err)
    }
    search, err := client.SearchGit(ctx, &GitSearchRequest{Version: 1, Query: "fixture"})
    if err != nil || search.Version != 1 || search.VersionsComplete {
        t.Fatalf("unexpected Git search response: %#v %v", search, err)
    }
}

func TestLatestRelationTypedContract(t *testing.T) {
    server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
        if r.Method != http.MethodPost || r.URL.Path != "/v2/namespaces/ns/aggregate" {t.Fatalf("unexpected route: %s %s",r.Method,r.URL.Path)}
        var body LatestRelationRequest
        if err := json.NewDecoder(r.Body).Decode(&body); err != nil {t.Fatal(err)}
        if body.Grouped["daily"].PageSize != 10 || len(body.Grouped["daily"].GroupBy) != 1 || body.LatestBy.Key[0] != "entity" || body.Scan.Consistency != "observed" || body.Scan.MaxRows != 20000 {t.Fatalf("unexpected latest plan: %#v",body)}
        w.Header().Set("Content-Type","application/json")
        _, _ = w.Write([]byte(`{"grouped":{"daily":{"groups":[],"complete":true,"total_groups":0,"relation":{"complete":true,"scope":"executor","read_boundary":"observed_pages","consistency":"observed_scan"},"binding":"test","selected_rows":0,"expanded_instances":0}},"aggregations":{"n":10007},"relation":{"complete":true,"consistency":"observed","read_boundary":"observed_pages","source_rows":20014,"source_pages":21,"source_bytes":1000,"selected_rows":10007,"matching_rows":10007,"plan":"bounded_source_scan"}}`))
    }))
    defer server.Close()
    client := NewClient(WithBaseURL(server.URL))
    got,err := client.AggregateLatest(context.Background(),"ns",&LatestRelationRequest{
        LatestBy:LatestBy{Key:[]string{"entity"},OrderBy:[]LatestWinnerOrder{{Field:"version",Direction:"desc",Nulls:"last"}}},
        Scan:LatestScanBudget{MaxRows:20000,MaxBytes:1000000,Consistency:"observed"},
        AggregateBy:map[string]interface{}{"n":[]interface{}{"Count"}},
        Grouped:map[string]LatestGroupedPlan{"daily":{GroupBy:[]LatestGroupDimension{LatestGroupDimensionUtcDay{Kind:"utc_day",Field:"day"}},Metrics:map[string]LatestGroupMetric{"n":LatestGroupMetricCount{Kind:"count"}},PageSize:10}},
    })
    if err != nil {t.Fatal(err)}
    if !got.Grouped["daily"].Relation.Complete || !got.Grouped["daily"].Complete || got.Aggregations["n"] != float64(10007) || !got.Relation.Complete || got.Relation.Consistency != "observed" {t.Fatalf("bad compact response: %#v",got)}
}

func TestNamespaceMetadataFieldStatsParams(t *testing.T) {
	ctx := context.Background()
	queries := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		layer := map[string]interface{}{}
		if r.URL.Query().Get("field_stats") == "true" {
			layer["field_stats"] = map[string]interface{}{"rows": 2, "fields": map[string]interface{}{"kind": map[string]interface{}{"missing": 0, "distinct": map[string]interface{}{"value": 1, "quality": "exact"}, "state": "exact"}}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"id": "ns", "schema": map[string]interface{}{}, "approx_logical_bytes": 0, "approx_row_count": 2, "created_at": "now", "updated_at": "now", "layer": layer})
	}))
	defer server.Close()
	client := NewClient(WithBaseURL(server.URL), WithAPIKey("test-token"))
	plain, err := client.GetNamespaceMetadata(ctx, "ns", nil)
	if err != nil {
		t.Fatal(err)
	}
	if plain.Layer.FieldStats.Fields != nil {
		t.Fatalf("field stats present without the parameter: %#v", plain.Layer)
	}
	stats, err := client.GetNamespaceMetadata(ctx, "ns", &GetNamespaceMetadataParams{FieldStats: true, FieldStatsTop: 5})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Layer.FieldStats.Fields["kind"].State != "exact" {
		t.Fatalf("missing field stats: %#v", stats.Layer)
	}
	if len(queries) != 2 || queries[0] != "" || queries[1] != "field_stats=true&field_stats_top=5" {
		t.Fatalf("unexpected queries: %#v", queries)
	}
}

func TestClientCoreOperations(t *testing.T) {
	ctx := context.Background()
	seen := map[string]bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Fatalf("missing bearer token: %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v2/namespaces":
			seen["list"] = true
			if r.URL.Query().Get("prefix") != "shop-" {
				t.Fatalf("missing prefix query: %s", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"namespaces": []map[string]interface{}{{"name": "shop-products", "row_count": 10}},
				"next_cursor": nil,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/namespaces/ns/query":
			var body map[string]interface{}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if rankBy, ok := body["rank_by"].([]interface{}); ok && len(rankBy) > 0 && rankBy[0] == "vectors" {
				seen["queryMultivectorNamespace"] = true
			} else {
				seen["queryNamespace"] = true
				if r.Header.Get("x-hevlayer-search-query") != "boots" {
					t.Fatalf("missing search query header: %q", r.Header.Get("x-hevlayer-search-query"))
				}
				if r.Header.Get("x-hevlayer-tags") != "app:shop,surface:store" {
					t.Fatalf("unexpected tags header: %q", r.Header.Get("x-hevlayer-tags"))
				}
			}
			w.Header().Set("x-layer-stable-as-of", "42")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"rows": []map[string]interface{}{{"id": "doc-1", "$dist": 0.1, "title": "Boot"}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/namespaces/ns":
			var body map[string]interface{}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if patchColumns, ok := body["patch_columns"].(map[string]interface{}); ok {
				seen["patchColumns"] = true
				ids, _ := patchColumns["id"].([]interface{})
				tags, _ := patchColumns["tags"].([]interface{})
				if len(ids) != 2 || len(tags) != 2 {
					t.Fatalf("unexpected patch columns body: %#v", patchColumns)
				}
			} else if body["upsert_rows"] == nil {
				t.Fatalf("write namespace body missing upsert_rows: %#v", body)
			} else {
				rows := body["upsert_rows"].([]interface{})
				row := rows[0].(map[string]interface{})
				if _, hasVectors := row["vectors"]; hasVectors {
					seen["writeMultivectorNamespace"] = true
				} else {
					seen["writeNamespace"] = true
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": "OK", "message": "written", "rows_affected": 1, "billing": map[string]interface{}{}})
		case r.Method == http.MethodDelete && r.URL.Path == "/v2/namespaces/shop-products":
			seen["deleteNamespace"] = true
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": "OK", "message": "deleted"})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/pipelines":
			seen["createPipelineConflict"] = true
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"error": "conflict", "message": "exists"})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/pipelines":
			seen["listPipelines"] = true
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"pipelines": []map[string]interface{}{{"id": "p1", "target_namespace": "ns", "distance_metric": "cosine", "created_at": "2026-06-07T18:21:04Z"}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/pipelines/p1/documents/stage":
			seen["completeDocuments"] = true
			var body SetDocumentsStageRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if body.Stage != "indexed" || body.FromStage != "embedding" || body.WorkerID != "w1" {
				t.Fatalf("unexpected stage body: %#v", body)
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"pipeline_id": "p1", "stage": "indexed", "updated": 2})
		case r.Method == http.MethodPut && r.URL.Path == "/v2/pipelines/p1/documents/doc-1/vectors":
			var body PutVectorsRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if len(body.Vectors) != 1 {
				t.Fatalf("unexpected vector body: %#v", body)
			}
			switch body.Vectors[0].ID {
			case "doc-1:chunk-1":
				seen["writeSingleVector"] = true
			case "doc-1:multi-1":
				seen["writeSingleMultivector"] = true
				if len(body.Vectors[0].Vectors) != 2 || body.Vectors[0].Vectors[1][1] != 0.4 {
					t.Fatalf("unexpected multivector body: %#v", body)
				}
			default:
				t.Fatalf("unexpected vector id: %#v", body)
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": "ok", "message": "vector"})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/namespaces/ns/warm":
			seen["warmNamespace"] = true
			if r.URL.Query().Get("page_size") != "42" {
				t.Fatalf("missing warm page_size query: %s", r.URL.RawQuery)
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"id": "warm-1", "namespace": "ns", "status": "completed", "progress": 1, "documents_scanned": 10, "created_at": "2026-06-07T18:21:04Z"})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/namespaces/ns/scans":
			seen["createScan"] = true
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"id": "scan-1", "namespace": "ns", "status": "running", "progress": 0, "documents_scanned": 0, "created_at": "2026-06-07T18:21:04Z", "source": "stored"})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/namespaces/ns/scans/scan-1":
			seen["getScan"] = true
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"id": "scan-1", "namespace": "ns", "status": "completed", "progress": 1, "documents_scanned": 10, "created_at": "2026-06-07T18:21:04Z", "source": "stored"})
		case r.Method == http.MethodPost && r.URL.Path == "/v2/udfs":
			seen["createUdf"] = true
			_ = json.NewEncoder(w).Encode(udfPayload())
		case r.Method == http.MethodGet && r.URL.Path == "/v2/udfs/product-tags":
			seen["getUdf"] = true
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"udf": udfPayload(), "status": udfStatusPayload(0)})
		case r.Method == http.MethodGet && r.URL.Path == "/v2/udfs/product-tags/status":
			seen["status"] = true
			_ = json.NewEncoder(w).Encode(udfStatusPayload(1))
		case r.Method == http.MethodPost && r.URL.Path == "/v2/udfs/product-tags/discover":
			seen["discover"] = true
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"udf_id": "product-tags", "enqueued": 0, "namespaces": []string{"shop-products"}})
		case r.Method == http.MethodDelete && r.URL.Path == "/v2/udfs/product-tags":
			seen["deleteUdf"] = true
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": "OK", "message": "deleted"})
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()

	client := NewClient(WithBaseURL(server.URL), WithAPIKey("test-token"))
	listed, err := client.ListNamespaces(ctx, &ListNamespacesParams{Prefix: "shop-"})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Namespaces) != 1 || listed.Namespaces[0].Name != "shop-products" {
		t.Fatalf("unexpected namespace list: %#v", listed)
	}
	query, err := client.QueryNamespaceWithPerf(
		ctx,
		"ns",
		&QueryRequest{Vector: []float64{0.1, 0.2}, TopK: 1, IncludeAttributes: []string{"title"}},
		WithSearchQuery(" boots "),
		WithSearchTags([]string{"surface:store", "app:shop", "surface:store"}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if query.Perf.CacheStatus != "" || query.Data.Rows[0]["id"] != "doc-1" || query.Data.StableAsOf != 42 {
		t.Fatalf("unexpected query response: %#v", query)
	}
	write, err := client.WriteNamespace(ctx, "ns", TurbopufferWriteRequest{"upsert_rows": []map[string]interface{}{{"id": "doc-1", "vector": []float64{0.1, 0.2}}}})
	if err != nil {
		t.Fatal(err)
	}
	if write.Status != "OK" || write.RowsAffected != 1 {
		t.Fatalf("unexpected write response: %#v", write)
	}
	mvWrite, err := client.WriteNamespace(ctx, "ns", TurbopufferWriteRequest{"upsert_rows": []map[string]interface{}{{"id": "doc-mv", "vectors": [][]float64{{0.1, 0.2}, {0.3, 0.4}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if mvWrite.Status != "OK" {
		t.Fatalf("unexpected multivector write response: %#v", mvWrite)
	}
	mvQuery, err := client.QueryNamespace(ctx, "ns", &QueryRequest{RankBy: []interface{}{"vectors", "ANN", []interface{}{[]float64{0.1, 0.2}, []float64{0.3, 0.4}}}, TopK: 1})
	if err != nil {
		t.Fatal(err)
	}
	if mvQuery.Rows[0]["id"] != "doc-1" {
		t.Fatalf("unexpected multivector query response: %#v", mvQuery)
	}
	if _, err := client.DeleteNamespace(ctx, "shop-products"); err != nil {
		t.Fatal(err)
	}
	pipeline, err := client.EnsurePipeline(ctx, &CreatePipelineRequest{ID: "p1", TargetNamespace: "ns"})
	if err != nil {
		t.Fatal(err)
	}
	if pipeline.ID != "p1" {
		t.Fatalf("unexpected ensured pipeline: %#v", pipeline)
	}
	completed, err := client.CompleteDocuments(ctx, "p1", []string{"doc-1", "doc-2"}, &DocumentStageOptions{FromStage: "embedding", WorkerID: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	if completed.Updated != 2 {
		t.Fatalf("unexpected complete response: %#v", completed)
	}
	if _, err := client.WriteSingleVector(ctx, "p1", "doc-1", VectorEntry{ID: "doc-1:chunk-1", Vector: []float64{0.3, 0.4}, Attributes: map[string]interface{}{"kind": "review"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.WriteSingleMultivector(ctx, "p1", "doc-1", "doc-1:multi-1", [][]float64{{0.1, 0.2}, {0.3, 0.4}}, map[string]interface{}{"kind": "late"}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.PatchColumns(ctx, "ns", []string{"doc-1", "doc-2"}, map[string][]interface{}{"tags": []interface{}{[]interface{}{"durable"}, []interface{}{"soft"}}, "tags_v": []interface{}{"v1", "v1"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.WarmNamespace(ctx, "ns", &WarmCacheParams{PageSize: 42}); err != nil {
		t.Fatal(err)
	}
	scan, err := client.Scan(ctx, "ns", &CreateScanRequest{}, &ScanWaitOptions{InitialDelay: 1})
	if err != nil {
		t.Fatal(err)
	}
	if scan.ID != "scan-1" || scan.Status != "completed" {
		t.Fatalf("unexpected scan: %#v", scan)
	}
	if _, err := client.ListSearchHistory(ctx, "ns", &ListSearchHistoryParams{Tag: []string{"bad,tag"}}); err == nil {
		t.Fatal("invalid search-history tag should fail before request")
	}
	if _, err := client.CreateUdf(ctx, &CreateUdfRequest{ID: "product-tags", Spec: testUdfSpec()}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetUdf(ctx, "product-tags"); err != nil {
		t.Fatal(err)
	}
	status, err := client.GetUdfStatus(ctx, "product-tags")
	if err != nil {
		t.Fatal(err)
	}
	if status.Discovery.SweepsCompleted != 1 {
		t.Fatalf("expected discovery sweep count, got %#v", status.Discovery)
	}
	if _, err := client.DiscoverUdf(ctx, "product-tags", &UdfDiscoverRequest{PageSize: 100}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.DeleteUdf(ctx, "product-tags"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"list", "queryNamespace", "queryMultivectorNamespace", "writeNamespace", "writeMultivectorNamespace", "deleteNamespace", "createPipelineConflict", "listPipelines", "completeDocuments", "writeSingleVector", "writeSingleMultivector", "patchColumns", "warmNamespace", "createScan", "getScan", "createUdf", "getUdf", "status", "discover", "deleteUdf"} {
		if !seen[key] {
			t.Fatalf("operation %s was not exercised", key)
		}
	}
}

func testUdfSpec() UdfSpec {
	return UdfSpec{
		TargetNamespaces: []string{"shop-products"},
		Inputs: []string{"id", "title"},
		Version: "v1",
		Worker: UdfWorkerSpec{BatchSize: 16, TimeoutSeconds: 30},
		Schedule: UdfScheduleSpec{DiscoveryIntervalSeconds: 300, LeaseSeconds: 120, MaxInFlightBatches: 4, MaxConcurrentScans: 1},
		Retry: UdfRetrySpec{MaxAttempts: 6, InitialBackoffSeconds: 5, MaxBackoffSeconds: 300},
		Triggers: []UdfTrigger{"discovery"},
	}
}

func udfPayload() map[string]interface{} {
	return map[string]interface{}{
		"id": "product-tags",
		"spec": testUdfSpec(),
		"paused": false,
		"created_at": "2026-06-07T18:21:04Z",
		"updated_at": "2026-06-07T18:21:04Z",
	}
}

func udfStatusPayload(sweeps int) map[string]interface{} {
	return map[string]interface{}{
		"udf_id": "product-tags",
		"paused": false,
		"active_namespaces": []string{"shop-products"},
		"discovery": map[string]interface{}{"sweeps_completed": sweeps, "last_completed_at": "2026-06-07T18:21:04Z"},
		"counts": map[string]int{"pending": 0},
		"pending_count": 0,
		"processing_count": 0,
		"failed_count": 0,
		"indexed_rate_per_min": 0.0,
		"rate_window_seconds": 300,
	}
}

func TestConditionalWrites(t *testing.T) {
	ctx := context.Background()
	var lastBody map[string]interface{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v2/namespaces/ns" {
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&lastBody); err != nil {
			t.Fatal(err)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"status": "OK", "rows_affected": 1,
			"billing": map[string]interface{}{},
		})
	}))
	defer server.Close()
	client := NewClient(WithBaseURL(server.URL), WithAPIKey("test-key"))

	// upsert_condition with $ref_new.
	_, err := client.WriteNamespace(ctx, "ns", TurbopufferWriteRequest{
		"upsert_rows":      []map[string]interface{}{{"id": "r1", "version": 3}},
		"upsert_condition": []interface{}{"version", "Lt", map[string]interface{}{"$ref_new": "version"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if lastBody["upsert_condition"] == nil {
		t.Fatal("upsert_condition not in request body")
	}

	// patch_condition.
	_, err = client.WriteNamespace(ctx, "ns", TurbopufferWriteRequest{
		"patch_rows":      []map[string]interface{}{{"id": "r1", "version": 10}},
		"patch_condition": []interface{}{"version", "Lt", map[string]interface{}{"$ref_new": "version"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if lastBody["patch_condition"] == nil {
		t.Fatal("patch_condition not in request body")
	}

	// delete_condition.
	_, err = client.WriteNamespace(ctx, "ns", TurbopufferWriteRequest{
		"deletes":          []interface{}{"r1", "r2"},
		"delete_condition": []interface{}{"version", "Gte", 5},
	})
	if err != nil {
		t.Fatal(err)
	}
	if lastBody["delete_condition"] == nil {
		t.Fatal("delete_condition not in request body")
	}
}
