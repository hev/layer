//! Standalone before/after microbench: `cargo run --release -p vectorstore-core --example filter_batch_bench`
//! "scalar" = `matches_filter` per row (revalidates + re-parses every time); "batch" = `PreparedFilter` + `matches_filter_batch`.
use serde_json::{json, Value};
use std::time::Instant;
use vectorstore_core::latest_relation::{matches_filter, matches_filter_batch, PreparedFilter};

fn main() {
    let rows: Vec<Value> = (0..200_000u64)
        .map(|i| json!({"id": i, "tags": [format!("t{}", i % 50), format!("t{}", (i * 7) % 50)], "s": format!("t{}", i % 50)}))
        .collect();
    let targets: Vec<Value> = (0..64).map(|i| json!(format!("t{}", i))).collect();
    let cases = [
        ("In(64)", json!(["s", "In", targets.clone()])),
        ("ContainsAny(64)", json!(["tags", "ContainsAny", targets])),
        (
            "And/Or",
            json!([
                "And",
                [
                    ["id", "Gt", 10],
                    ["Or", [["s", "Eq", "t1"], ["id", "Lt", 1000]]]
                ]
            ]),
        ),
    ];
    for (name, f) in cases {
        let best = |mut run: Box<dyn FnMut() -> usize>| {
            (0..7)
                .map(|_| {
                    let t = Instant::now();
                    let n = run();
                    (t.elapsed(), n)
                })
                .min()
                .unwrap()
        };
        let (ts, ns) = best(Box::new(|| {
            rows.iter()
                .filter(|r| matches_filter(r, &f).unwrap())
                .count()
        }));
        let mut out = Vec::new();
        let prepared = PreparedFilter::new(&f).unwrap();
        let (tb, nb) = best(Box::new(|| {
            let mut n = 0;
            for c in rows.chunks(1024) {
                matches_filter_batch(c, &prepared, &mut out).unwrap();
                n += out.iter().filter(|b| **b).count();
            }
            n
        }));
        assert_eq!(ns, nb);
        println!(
            "{name}: scalar {ts:?} batch {tb:?} speedup {:.2}x ({ns} matches)",
            ts.as_secs_f64() / tb.as_secs_f64()
        );
    }
}
