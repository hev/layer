# Agent guide

This repository ships agent skills. If your harness reads a skill directory,
install them and stop reading here:

```sh
scripts/install-skills.sh          # → ${CODEX_HOME:-~/.codex}/skills
```

Claude Code needs nothing — `.claude/skills/` already links to `skills/`.

| Skill | Use it for |
| --- | --- |
| `skills/hevlayer-search-app` | Building a search application on Layer. Start here. |
| `skills/hevlayer-docs` | Answering Layer questions from the docs. |
| `skills/hevlayer-layer-cli` | Driving the `layer` CLI. |

If your harness has no skill directory, paste the body of the relevant
`SKILL.md` below this line. The files are written to work either way.

## Orientation

Layer is a turbopuffer-shaped gateway: one HTTP API in front of the store
that holds the data. Community Edition runs it on your turbopuffer account.

```sh
export TURBOPUFFER_API_KEY="tpuf_..."
docker compose up -d --wait
curl --fail http://localhost:8080/health
```

The gateway exits at startup if `TURBOPUFFER_API_KEY` is unset. The same key
is the gateway bearer token: send `Authorization: Bearer $TURBOPUFFER_API_KEY`.

## The one rule

**The gateway owns retrieval.** Ranking, fusion, tokenization, typo tolerance,
facet counting, and query routing happen inside it. An application posts a
query and renders the response. Writing reciprocal-rank fusion, a tokenizer, a
BM25 implementation, or a client-side rescoring pass means the request shape is
wrong or the feature is genuinely unsupported — not that it should be
reimplemented here.

Before using a wire feature, check
`skills/hevlayer-search-app/store-capabilities.md`. A `no` there means the
gateway returns `422 UnsupportedByStore`, which is a declared gap, not a bug.

## Layout

- `apps/layer-gateway` — the standalone gateway binary and library.
- `apps/layer-cli` — the `layer` CLI, including the `install` lifecycle.
- `crates/vectorstore-core` — vector-store clients, routing, and wire types.
- `crates/metrics-catalog` — public metric catalog metadata.
- `infra/terraform`, `infra/helm/layer` — the AWS footprint and Helm chart.
- `skills/` — the agent skills described above.

## Reference

- Layer docs: <https://hevlayer.com/docs>, plain text at
  <https://hevlayer.com/docs/ce/llms.txt> and
  <https://hevlayer.com/docs/ce/llms-full.txt>
- The wire itself (request and response shapes, including the
  turbopuffer-compatible subset): <https://hevlayer.com/docs/api/query>,
  <https://hevlayer.com/docs/api/write> and the plain-text corpus above
