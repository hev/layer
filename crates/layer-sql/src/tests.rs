use super::*;
use serde_json::json;

fn params() -> Params {
    json!({"1":3,"q":"cats","v":[1,-0.5],"opts":{"k1":1.2},"n":10,"status":"live","bad":{},"empty":[],"mixed":[1,"oops"]}).as_object().unwrap().clone()
}
fn select(sql: &str) -> SelectPlan {
    match parse(sql, &params()) {
        Ok(Statement::Select(p)) => p,
        r => panic!("{sql}: {r:?}"),
    }
}
fn rejected(sql: &str) {
    let r = parse(sql, &params());
    assert!(
        matches!(&r,Err(SqlError::UnsupportedSql{message,hint}) if !message.is_empty()&&!hint.is_empty()),
        "{sql}: {r:?}"
    );
}
#[test]
fn predicates() {
    use Filter::*;
    use Op::*;
    let c = || "x".to_owned();
    let not = |f| Not(Box::new(f));
    for (sql, expected) in [
        ("= $status", Compare(c(), Eq, json!("live"))),
        ("!= 1", Compare(c(), Ne, json!(1))),
        ("<> true", Compare(c(), Ne, json!(true))),
        ("< -1", Compare(c(), Lt, json!(-1))),
        ("<= 2", Compare(c(), Le, json!(2))),
        ("> $1", Compare(c(), Gt, json!(3))),
        (">= 1.2", Compare(c(), Ge, json!(1.2))),
        ("like 'a%'", Compare(c(), Like, json!("a%"))),
        ("gLoB 'a*'", Compare(c(), Glob, json!("a*"))),
        ("~ $q", Compare(c(), Regex, json!("cats"))),
        ("contains $q", Compare(c(), Contains, json!("cats"))),
        (
            "NOT /* x */ CONTAINS 3",
            not(Compare(c(), Contains, json!(3))),
        ),
        ("is null", IsNull(c())),
        ("is not null", not(IsNull(c()))),
        ("between $1 and 9", Between(c(), json!(3), json!(9))),
        ("in (1, $1)", In(c(), vec![json!(1), json!(3)])),
        ("not in ('x')", not(In(c(), vec![json!("x")]))),
    ] {
        assert_eq!(
            select(&format!("select * from t where x {sql}")).filter,
            Some(expected),
            "{sql}"
        )
    }
}
#[test]
fn precedence_and_token_boundaries() {
    use Filter::*;
    let p=select("select * from \"My Table\" where not (a is null or b is null) and c contains 'NOT CONTAINS ; $q' -- glob");
    assert!(p.omit_vectors);
    assert_eq!(p.namespace, "My Table");
    assert_eq!(
        p.filter,
        Some(And(
            Box::new(Not(Box::new(Or(
                Box::new(IsNull("a".into())),
                Box::new(IsNull("b".into()))
            )))),
            Box::new(Compare(
                "c".into(),
                Op::Contains,
                json!("NOT CONTAINS ; $q")
            ))
        ))
    );
}
#[test]
fn grouping_and_sorting() {
    let p=select("select a as category,b,count(*) as n,count(x),sum(x),min(x),max(x),avg(x) from docs group by a,b order by a asc,b desc limit $n offset $1");
    assert!(!p.omit_vectors);
    assert_eq!(p.group_by, ["a", "b"]);
    assert_eq!(p.projection[0].alias.as_deref(), Some("category"));
    assert_eq!(p.projection[2].expr, ProjectionExpr::CountAll);
    for (item, op) in p.projection[3..].iter().zip([
        Aggregate::Count,
        Aggregate::Sum,
        Aggregate::Min,
        Aggregate::Max,
        Aggregate::Avg,
    ]) {
        assert_eq!(item.expr, ProjectionExpr::Aggregate(op, "x".into()))
    }
    assert_eq!(
        p.order_by,
        Order::Attributes(vec![
            SortKey {
                column: "a".into(),
                descending: false
            },
            SortKey {
                column: "b".into(),
                descending: true
            }
        ])
    );
    assert_eq!((p.limit, p.offset), (Some(10), 3));
}
#[test]
fn weighted_and_projected() {
    let p=select("select score() as s,profile('fast',$q) as relevance from docs order by 0.25 * bm25(body,$q,$opts) + 0.75 * ann(vec,$v) desc");
    assert_eq!(p.projection[0].expr, ProjectionExpr::Score);
    assert_eq!(
        p.projection[1].expr,
        ProjectionExpr::Rank(Rank::Profile {
            name: "fast".into(),
            query: "cats".into()
        })
    );
    assert_eq!(
        p.order_by,
        Order::Ranked(Rank::Weighted(vec![
            (
                0.25,
                Rank::Bm25 {
                    field: "body".into(),
                    query: "cats".into(),
                    opts: Some(params()["opts"].as_object().unwrap().clone())
                }
            ),
            (
                0.75,
                Rank::Ann {
                    field: "vec".into(),
                    input: AnnInput::Vector(vec![1., -0.5])
                }
            )
        ]))
    );
    assert_eq!(
        json!(p.explain())["fusion"],
        json!({"kind":"weighted","weights":[0.25,0.75]})
    );
}
#[test]
fn introspection() {
    assert_eq!(
        parse("show tables;", &params()).unwrap(),
        Statement::ShowTables
    );
    for sql in ["DESCRIBE docs", "desc \"docs\""] {
        assert_eq!(
            parse(sql, &params()).unwrap(),
            Statement::Describe {
                namespace: "docs".into()
            }
        )
    }
    let Statement::Explain(p)=parse("explain select * from docs where active=true order by rerank(rrf(bm25(title,$q),ann(v,embed($q,'small')),profile('fast',$q),60),$q,'cross',$n) limit 5 offset 1",&params()).unwrap() else{panic!()};
    assert_eq!(
        json!(p.explain()),
        json!({"namespace":"docs","mode":"ranked","legs":[{"kind":"bm25","field":"title"},{"kind":"ann","field":"v","embed":true},{"kind":"profile","name":"fast"}],"fusion":{"kind":"rrf","k":60},"rerank":{"model":"cross","top_n":10},"filter_pushdown":true,"pagination_mode":"rank_window","limit":5,"offset":1})
    );
}
#[test]
fn ranked_window() {
    let sql =
        "select * from docs order by rerank(rrf(bm25(x,$q),ann(v,embed($q))),$q) limit $n offset ";
    select(&format!("{sql}990"));
    for offset in [991, u64::MAX] {
        assert_eq!(
            parse(&format!("{sql}{offset}"), &params()),
            Err(SqlError::RankOffsetExceeded {
                limit: 10,
                offset,
                max_window: 1000
            })
        )
    }
    assert!(matches!(
        parse_with_options(&format!("{sql}0"), &params(), Options { max_window: 9 }),
        Err(SqlError::RankOffsetExceeded { .. })
    ));
    select("select * from docs order by id limit 1001 offset 50");
}
#[test]
fn bad_bindings() {
    for tail in [
        "where x=$missing",
        "where x=$bad",
        "where x like $1",
        "limit $q",
        "offset $v",
        "order by bm25(x,$1)",
        "order by bm25(x,$q,$v)",
        "order by ann(x,$q)",
        "order by ann(x,$empty)",
        "order by ann(x,$mixed)",
        "order by ann(x,embed($q,$1))",
        "order by rerank(profile('p',$q),$q,'m',$q)",
    ] {
        let r = parse(&format!("select * from t {tail}"), &params());
        assert!(
            matches!(r, Err(SqlError::InvalidParams(_))),
            "{tail}: {r:?}"
        )
    }
}
#[test]
fn outside_v0() {
    for sql in [
        "",
        "select 1",
        "insert into t values (1)",
        "update t set a=1",
        "delete from t",
        "drop table t",
        "select * from t; select * from u",
        "show tables; delete from t",
        "describe a.b",
        "explain analyze select * from t",
        "with a as (select * from t) select * from a",
        "select * from a,b",
        "select * from a join b on a.id=b.id",
        "select * from (select * from t) a",
        "select (select x from b) from a",
        "select * from t where exists(select x from b where b.x=t.x)",
        "select * from t where x in (select x from b)",
        "select * into u from t",
        "select distinct x from t",
        "select * from t union select * from b",
        "select * from t for update",
        "select count(distinct x) from t",
        "select sum(*) from t",
        "select sum(x) over () from t",
        "select * from t having true",
        "select * from t where x @> 'a'",
        "select * from t order by bm25(x,'q'),id",
        "select * from t order by rrf(bm25(x,'q'),60)",
        "select * from t order by ann(v,'text')",
        "select * from t limit -1",
    ] {
        rejected(sql)
    }
}
#[test]
fn response_parity() {
    let cols = [
        Column {
            name: "id".into(),
            data_type: "int".into(),
        },
        Column {
            name: "tags".into(),
            data_type: "array".into(),
        },
    ];
    let rows = vec![vec![json!(1), json!(["a"])], vec![json!(2), Value::Null]];
    let row = ResultFormat::default()
        .serialize_rows(&cols, rows.clone())
        .unwrap();
    let col = ResultFormat::Columnar.serialize_rows(&cols, rows).unwrap();
    assert_eq!(row["columns"], json!(cols));
    for i in 0..2 {
        for k in ["name", "type"] {
            assert_eq!(row["columns"][i][k], col["columns"][i][k])
        }
        for j in 0..2 {
            assert_eq!(row["rows"][j][i], col["columns"][i]["values"][j])
        }
    }
    for fmt in [ResultFormat::Rows, ResultFormat::Columnar] {
        assert!(fmt.serialize_rows(&cols, vec![vec![]]).is_err());
        assert!(fmt.serialize_rows(&cols, vec![]).is_ok());
    }
}

#[test]
fn rank_alias_and_nested_fusion() {
    let sql="select rrf(profile('a',$q),rrf(profile('b',$q),profile('c',$q),5),10) as relevance from t order by relevance desc";
    let plan = select(sql);
    let explain = json!(plan.explain());
    assert_eq!(explain["fusion"]["k"], 10);
    assert_eq!(explain["legs"][1]["fusion"]["k"], 5);
    assert!(matches!(
        parse(&format!("{sql} offset 1001"), &params()),
        Err(SqlError::RankOffsetExceeded { .. })
    ));
}

#[test]
fn normalized_sql_extensions() {
    for sql in [
        "select all x from t",
        "select id label from t",
        "select * from t limit all",
        "select * from t offset 2 rows",
    ] {
        rejected(sql)
    }
}

#[test]
fn order_by_score_uses_one_projected_rank_and_checks_window() {
    let sql = "select id,bm25(title,$q) as relevance from docs order by score() desc";
    assert!(matches!(
        select(sql).order_by,
        Order::Ranked(Rank::Bm25 { .. })
    ));
    assert!(matches!(
        parse(&format!("{sql} limit 1 offset 1000"), &params()),
        Err(SqlError::RankOffsetExceeded { .. })
    ));
    rejected("select * from docs order by score()");
    rejected("select bm25(title,$q),ann(vec,$v) from docs order by score()");
}
