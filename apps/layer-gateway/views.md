# Hosting layer-ui from the gateway

Set `LAYER_VIEWS_FILE` to a YAML or JSON file, or set `LAYER_VIEWS_JSON` to
an inline JSON array. The gateway validates definitions at startup. Restart
it to deploy changes. Without either setting there are no Views.

```yaml
- namespace: products
  name: catalog
  modes:
    keyword: title
    semantic: description
    hybrid:
      field: title
      embedding_field: description
  default_mode: hybrid
  fixed_filters:
    - {field: published, op: Eq, value: true}
  allowed_filters: [brand, year]
  max_limit: 25
  max_window: 1000
  result:
    fields: [title, thumbnail, url]
    title: title
    image: thumbnail
    source: url
  ui:
    layout: list
    palette: turbopuffer
    appearance: dark
    fields:
      brand: {listPresentation: choices}
```

The example requires full-text search on `title` and an embedding profile on
`description`. The equivalent mode names are `BM25`, `ANN` and `HYBRID`.
A single field binding for hybrid uses that field for both legs. The gateway
resolves the embedding model from the configured field. The first mode sent
to the client is the default. Results include the ID and projected fields.
The title, image and source must be projected fields or the ID.

Point the page at the gateway using the runtime's API base.

```html
<meta name="layer-ui-api-base" content="/layer/v0/namespaces/products/views/catalog">
```

All three operations accept POST with JSON and a bearer credential.

- `bootstrap` also supports GET. It exposes the configured fields and any
  available namespace-wide cardinality profiles. Profiles can describe
  rows outside the fixed filters. Only expose fields whose aggregate
  statistics can be shared with the audience.
- `query` accepts `{"query":"shoe","field":"title","mode":"HYBRID","filters":[],"limit":10,"offset":0}`.
  Ranked pages must fit in the window (default 1000, maximum 10000).
  Hybrid search fuses both ordered windows using reciprocal rank fusion.
  For browsing, send an empty query and pass the returned `after` ID on
  the next request. The maximum query limit defaults to 100.
- `values` accepts `{"facet":"brand","filters":[],"valueQuery":"ac","limit":100,"offset":0}`.
  It counts groups under the other filters, retaining every fixed predicate.
  Text retrieval does not affect these counts. The gateway searches up to
  10000 groups, sorts by label and caps each page at `max_limit`.
  `total` counts matching options in that set. `truncated` signals that
  the group cap was reached and more options may exist.

Predicates use `{"field":"year","op":"Gte","value":"2024"}`. Supported
operators are Eq, NotEq, Gt, Gte, Lt, Lte, In and NotIn. Supply fixed
filter values in their native store types. The gateway converts client
numeric strings using the namespace schema.

## Browser credentials

Use gateway key authentication. A declared key with
`scopes: ["view:products/catalog"]` grants only this runtime. Pro also
accepts the exact scope in a minted key's layer or vectorstore entitlement.
Store selection and namespace restrictions still apply. A normal namespace
reader can use its Views. Keep broader keys and upstream credentials off
the page. Open proxy mode provides no access isolation.

For short-lived Pro bearer tokens, configure `LAYER_VIEW_PUBLIC_KEY` with
the unpadded base64url encoding of a dedicated 32-byte Ed25519 public key.
Use a separate signing service to issue PASETO v4.public tokens with JSON
footer `{"kid":"view"}`, empty implicit assertion and a JSON payload such
as `{"scopes":["view:products/catalog"],"exp":"2027-01-01T00:00:00Z"}`.
Use a short future expiry and optionally supply an RFC 3339 `nbf`.
This verifier grants only exact View operations.
