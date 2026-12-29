use super::*;
use layer_sql::{AnnInput, Rank};
use std::collections::BTreeMap;

pub(super) fn stages(rank: &Rank, out: &mut Vec<&'static str>) {
    match rank {
        Rank::Bm25 { .. }
        | Rank::Ann {
            input: AnnInput::Vector(_),
            ..
        } => {}
        Rank::Ann { .. } => out.push("embed"),
        Rank::Profile { .. } => out.push("profile"),
        Rank::Rrf { legs, .. } => {
            for leg in legs {
                stages(leg, out)
            }
            out.push("rrf")
        }
        Rank::Weighted(terms) => {
            for (_, leg) in terms {
                stages(leg, out)
            }
            out.push("weighted")
        }
        Rank::Rerank { input, .. } => {
            stages(input, out);
            out.push("rerank")
        }
    }
}

// Recursion follows the parsed expression, so each nested fusion or rerank
// sees its own candidate pool, without an offset applied to individual legs.
pub(super) async fn retrieve(
    ctx: &query::Context,
    state: &AppState,
    schema: &Value,
    base: &Value,
    rank: &Rank,
    depth: u32,
    window: u32,
) -> Result<Vec<Value>, AppError> {
    let mut body = base.clone();
    body["limit"] = json!(depth);
    match rank {
        Rank::Bm25 { field, query, opts } => {
            let mut tuple = vec![json!(field), json!("BM25"), json!(query)];
            if let Some(opts) = opts {
                tuple.push(json!(opts))
            }
            body["rank_by"] = Value::Array(tuple);
        }
        Rank::Ann { field, input } => {
            let value = match input {
                AnnInput::Vector(v) => json!(v),
                AnnInput::Embed { query, model: None } => json!(["Embed", query]),
                AnnInput::Embed {
                    query,
                    model: Some(model),
                } => json!(["Embed",query,{"model":model}]),
            };
            body["rank_by"] = json!([field, "ANN", value]);
        }
        Rank::Profile { name, query } => {
            body["profile"] = json!(name);
            body["query"] = json!(query);
        }
        Rank::Rerank {
            input,
            query,
            model,
            top_n,
        } => {
            let pool = top_n.unwrap_or(depth.max(50).min(window).into());
            if pool == 0
                || pool > window.into()
                || model
                    .as_ref()
                    .is_some_and(|m| m != state.search.rerank.model())
                || query.trim().is_empty()
            {
                return Err(AppError::Validation(
                    "expected configured rerank model, query and top_n within max_window".into(),
                ));
            }
            let mut rows = Box::pin(retrieve(
                ctx,
                state,
                schema,
                base,
                input,
                pool as u32,
                window,
            ))
            .await?;
            ctx.rerank_rows(query, &mut rows, Some(schema)).await?;
            rows.truncate(depth as usize);
            return Ok(rows);
        }
        Rank::Rrf { legs, k } => {
            let mut bodies = Vec::with_capacity(legs.len());
            for leg in legs {
                let rows = Box::pin(retrieve(ctx, state, schema, base, leg, depth, window)).await?;
                bodies.push(Value::Object(Params::from_iter([(
                    "rows".into(),
                    Value::Array(rows),
                )])));
            }
            let mut rows = vectorstore_core::turbopuffer::rrf_fuse(
                &bodies,
                k.unwrap_or(60) as f64,
                &vec![1.; legs.len()],
            );
            rows.truncate(depth as usize);
            return Ok(rows);
        }
        Rank::Weighted(terms) => {
            let mut combined = BTreeMap::new();
            for (weight, leg) in terms {
                let rows = Box::pin(retrieve(ctx, state, schema, base, leg, depth, window)).await?;
                for row in rows {
                    let score = weight
                        * row["$score"]
                            .as_f64()
                            .ok_or_else(|| AppError::Upstream("missing retrieval score".into()))?;
                    let id = vectorstore_core::models::id_from_wire(&row["id"])
                        .ok_or_else(|| AppError::Upstream("invalid retrieval id".into()))?;
                    let (_, sum) = combined.entry(id).or_insert((row, 0.));
                    *sum += score;
                }
            }
            let mut hits: Vec<_> = combined.into_values().collect();
            hits.sort_by(|a, b| b.1.total_cmp(&a.1));
            return Ok(hits
                .into_iter()
                .take(depth as usize)
                .map(|(mut row, score)| {
                    row["$score"] = json!(score);
                    row
                })
                .collect());
        }
    }
    let mut rows = ctx.page(body, schema).await?.rows;
    for row in &mut rows {
        if row["$score"].is_null() {
            // ANN returns distances (lower is better), BM25 returns relevance.
            if let Some(d) = row["$dist"].as_f64() {
                row["$score"] = json!(if matches!(rank, Rank::Ann { .. }) {
                    1. - d
                } else {
                    d
                })
            }
        }
    }
    Ok(rows)
}
