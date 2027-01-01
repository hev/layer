# Layer gateway

> Generated from `hev/layer-pro`; [report issues](https://github.com/hev/layer/issues). Edits land upstream.

Layer Community Edition runs on your machine with Docker Compose: the gateway,
the Luxir search engine, a CPU embedding service and MinIO object storage. You
need Docker, Git and `curl`. No account, license or API key.

See [Agent skills](skills/README.md) for installation and the
[store capability matrix](skills/hevlayer-search-app/store-capabilities.md)
before choosing query features. Send queries to the gateway for ranking,
fusion and facet counts. If it returns `422 UnsupportedByStore`, choose a
supported query or store instead of rescoring a partial page in the app.

## Start

```sh
git clone https://github.com/hev/layer.git
cd layer
docker compose up -d --wait
curl --fail http://localhost:8080/health
```

The gateway listens on `localhost:8080`. `layer up` in the
[CLI](skills/hevlayer-layer-cli/SKILL.md) starts the same stack without a clone.
The MinIO console is at `http://localhost:9001` (user `layer`, password
`layer-local-dev`). To use your turbopuffer account instead of the bundled
Luxir, see [setup](docs/setup.md). See the
[CE quickstart](https://hevlayer.com/docs/ce/quickstart).

## Write

The first write creates the namespace.

```sh
curl --fail-with-body http://localhost:8080/v2/namespaces/products \
  -H 'Content-Type: application/json' \
  -d '{
    "distance_metric": "cosine_distance",
    "schema": {"title": {"type": "string", "full_text_search": true}},
    "upsert_rows": [
      {"id": "earbuds", "title": "wireless earbuds", "vector": [1, 0, 0]},
      {"id": "speaker", "title": "portable speaker", "vector": [0, 1, 0]}
    ]
  }'
```

## Query

```sh
curl --fail-with-body http://localhost:8080/v2/namespaces/products/query \
  -H 'Content-Type: application/json' \
  -d '{"rank_by": ["vector", "ANN", [1, 0, 0]], "top_k": 1, "include_attributes": true}'
```

The first row has `id: "earbuds"` and `$dist: 0`.

## Stop

```sh
docker compose down
```

Your data stays in Docker volumes for the next start.

[CE docs](https://hevlayer.com/docs/ce) ·
[Telemetry](docs/telemetry.md) ·
[Business Source License 1.1](LICENSE) · [Trademarks](TRADEMARKS.md)
