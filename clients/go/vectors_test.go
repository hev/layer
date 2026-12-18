package hevlayer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestDenseVectors(t *testing.T) {
	pair := []float32{1, -2}
	arrayWrite := TurbopufferWriteRequest{
		"schema":         map[string]any{"vector": map[string]any{"type": "[2]f32[]", "ann": true}},
		"upsert_columns": map[string]any{"vector": [][]float32{pair}},
	}
	if !reflect.DeepEqual(prepareWrite(arrayWrite), arrayWrite) {
		t.Fatal("explicit vector array type must override the default vector field")
	}
	const encoded = "AACAPwAAAMA="
	if EncodeVector(pair) != encoded {
		t.Fatal("unexpected f32 encoding")
	}
	for dtype, data := range map[string]string{"": encoded, "f32": encoded, "f16": "ADwAwA==", "i8": "Af4="} {
		got, err := DecodeVector(data, dtype)
		if err != nil || !reflect.DeepEqual(got, pair) {
			t.Fatalf("%s: %v %v", dtype, got, err)
		}
	}
	schema := map[string]any{"a": map[string]any{"ann": true}, "b": map[string]any{"ann": map[string]any{}}, "tags": map[string]any{"ann": false}, "many": map[string]any{"ann": true, "type": "[2]f32[]"}}
	row := map[string]any{"vector": pair, "a": []float64{1, -2}, "b": []any{1, -2.0}, "tags": pair, "many": pair}
	columns := map[string]any{"vector": []any{pair, nil, []float32{}, encoded, [][]float32{pair}}, "a": [][]float32{pair}, "b": []any{1, -2}, "tags": [][]float32{pair}, "many": [][]float32{pair}}
	body := TurbopufferWriteRequest{"schema": schema, "upsert_rows": []map[string]any{row, {"vector": [][]float32{pair}}, {"vector": encoded}}, "upsert_columns": columns, "patch_rows": []any{map[string]any{"vector": pair}}, "patch_columns": map[string]any{"a": [][]float32{pair}}}
	before, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]any
	if err := json.Unmarshal(before, &want); err != nil {
		t.Fatal(err)
	}
	first := want["upsert_rows"].([]any)[0].(map[string]any)
	first["vector"], first["a"], first["b"] = encoded, encoded, encoded
	for _, name := range []string{"vector", "a"} {
		want["upsert_columns"].(map[string]any)[name].([]any)[0] = encoded
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got map[string]any
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("unexpected write: %#v (%v)", got, err)
		}
		w.Write([]byte(`{"status":"OK","rows_affected":1,"billing":{}}`))
	}))
	defer server.Close()
	client := NewClient(WithBaseURL(server.URL), WithAPIKey("test"))
	if _, err := client.WriteNamespace(context.Background(), "ns", body); err != nil {
		t.Fatal(err)
	}
	if _, err := client.WriteNamespaceWithPerf(context.Background(), "ns", body); err != nil {
		t.Fatal(err)
	}
	if after, err := json.Marshal(body); err != nil || string(before) != string(after) {
		t.Fatal("write mutated caller input")
	}
}
