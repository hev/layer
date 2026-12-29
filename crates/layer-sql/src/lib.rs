//! Layer SQL v0. Call [`parse`] with JSON bindings keyed by "1", "q", etc.
//! No catalog access or execution is required. Names and column types are
//! resolved by the executor. Scalar comparisons accept JSON scalars. ANN
//! vectors must be nonempty numeric arrays. BM25 options are JSON objects
//! supplied by parameter or a quoted JSON literal.
//!
//! Ranking is determined by ORDER BY, including a projected rank alias.
//! A missing LIMIT stays unset. Only the explicit offset and limit count
//! toward [`Options::max_window`].
//!
//! ```
//! use layer_sql::{parse, Params, Statement};
//! let mut params = Params::new();
//! params.insert("q".into(), "cats".into());
//! let sql = "EXPLAIN SELECT * FROM docs ORDER BY BM25(title, $q) LIMIT 5";
//! let Statement::Explain(plan) = parse(sql, &params)? else { unreachable!() };
//! assert_eq!(serde_json::to_value(plan.explain())?["mode"], "ranked");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
mod lower;
mod rank;
mod response;
pub use lower::{parse, parse_with_options};
pub use response::*;
use serde::Serialize;
use serde_json::{Map, Value};

pub type Params = Map<String, Value>;
#[derive(Debug, thiserror::Error, PartialEq)]
pub enum SqlError {
    #[error("{message}. {hint}")]
    UnsupportedSql { message: String, hint: String },
    #[error("invalid parameters: {0}")]
    InvalidParams(String),
    #[error("ranked offset {offset} plus limit {limit} exceeds {max_window}")]
    RankOffsetExceeded {
        offset: u64,
        limit: u64,
        max_window: u64,
    },
}
type Result<T> = std::result::Result<T, SqlError>;
fn unsupported(message: impl Into<String>) -> SqlError {
    SqlError::UnsupportedSql {
        message: message.into(),
        hint: "Use one v0 SELECT from a single namespace, EXPLAIN SELECT, SHOW TABLES or DESCRIBE"
            .into(),
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Options {
    pub max_window: u64,
}
impl Default for Options {
    fn default() -> Self {
        Self { max_window: 1000 }
    }
}

#[derive(Debug, PartialEq)]
pub enum Statement {
    ShowTables,
    Describe { namespace: String },
    Select(SelectPlan),
    Explain(SelectPlan),
}
#[derive(Debug, PartialEq)]
pub struct SelectPlan {
    pub namespace: String,
    pub omit_vectors: bool,
    pub projection: Vec<Projection>,
    pub filter: Option<Filter>,
    pub group_by: Vec<String>,
    pub order_by: Order,
    pub limit: Option<u64>,
    pub offset: u64,
}
#[derive(Debug, PartialEq)]
pub struct Projection {
    pub expr: ProjectionExpr,
    pub alias: Option<String>,
}
#[derive(Debug, PartialEq)]
pub enum ProjectionExpr {
    Star,
    Column(String),
    Score,
    CountAll,
    Aggregate(Aggregate, String),
    Rank(Rank),
}
#[derive(Debug, PartialEq)]
pub enum Aggregate {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}
#[derive(Debug, PartialEq)]
pub enum Order {
    Unordered,
    Attributes(Vec<SortKey>),
    Ranked(Rank),
}
#[derive(Debug, PartialEq)]
pub struct SortKey {
    pub column: String,
    pub descending: bool,
}

#[derive(Debug, PartialEq)]
pub enum Filter {
    And(Box<Filter>, Box<Filter>),
    Or(Box<Filter>, Box<Filter>),
    Not(Box<Filter>),
    Compare(String, Op, Value),
    In(String, Vec<Value>),
    Between(String, Value, Value),
    IsNull(String),
}
#[derive(Debug, PartialEq)]
pub enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Like,
    Glob,
    Regex,
    Contains,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Rank {
    Bm25 {
        field: String,
        query: String,
        opts: Option<Params>,
    },
    Ann {
        field: String,
        input: AnnInput,
    },
    Profile {
        name: String,
        query: String,
    },
    Rrf {
        legs: Vec<Rank>,
        k: Option<u64>,
    },
    Weighted(Vec<(f64, Rank)>),
    Rerank {
        input: Box<Rank>,
        query: String,
        model: Option<String>,
        top_n: Option<u64>,
    },
}
#[derive(Debug, Clone, PartialEq)]
pub enum AnnInput {
    Vector(Vec<f64>),
    Embed {
        query: String,
        model: Option<String>,
    },
}

/// Describes execution without echoing bound queries or vectors.
#[derive(Debug, Serialize)]
pub struct ExplainPlan<'a> {
    pub namespace: &'a str,
    pub mode: &'static str,
    #[serde(flatten)]
    pub retrieval: Retrieval<'a>,
    pub filter_pushdown: bool,
    pub pagination_mode: &'static str,
    pub limit: Option<u64>,
    pub offset: u64,
}
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Leg<'a> {
    Group(Retrieval<'a>),
    Bm25 { field: &'a str },
    Ann { field: &'a str, embed: bool },
    Profile { name: &'a str },
}
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Fusion {
    Rrf { k: Option<u64> },
    Weighted { weights: Vec<f64> },
}
#[derive(Debug, Serialize)]
pub struct Rerank<'a> {
    pub model: Option<&'a str>,
    pub top_n: Option<u64>,
}
impl SelectPlan {
    pub fn explain(&self) -> ExplainPlan<'_> {
        let mut plan = ExplainPlan {
            namespace: &self.namespace,
            mode: "scan",
            retrieval: Retrieval::default(),
            filter_pushdown: self.filter.is_some(),
            pagination_mode: "offset",
            limit: self.limit,
            offset: self.offset,
        };
        match &self.order_by {
            Order::Ranked(rank) => {
                plan.mode = "ranked";
                plan.pagination_mode = "rank_window";
                plan.retrieval.visit(rank);
            }
            Order::Attributes(_) => plan.mode = "attribute",
            Order::Unordered => {}
        }
        plan
    }
}
#[derive(Debug, Default, Serialize)]
pub struct Retrieval<'a> {
    pub legs: Vec<Leg<'a>>,
    pub fusion: Option<Fusion>,
    pub rerank: Option<Rerank<'a>>,
}
impl<'a> Retrieval<'a> {
    fn add_leg(&mut self, rank: &'a Rank) {
        if matches!(
            rank,
            Rank::Rrf { .. } | Rank::Weighted(_) | Rank::Rerank { .. }
        ) {
            let mut group = Self::default();
            group.visit(rank);
            self.legs.push(Leg::Group(group));
        } else {
            self.visit(rank);
        }
    }
    fn visit(&mut self, rank: &'a Rank) {
        match rank {
            Rank::Bm25 { field, .. } => self.legs.push(Leg::Bm25 { field }),
            Rank::Ann { field, input } => self.legs.push(Leg::Ann {
                field,
                embed: matches!(input, AnnInput::Embed { .. }),
            }),
            Rank::Profile { name, .. } => self.legs.push(Leg::Profile { name }),
            Rank::Rrf { legs, k } => {
                self.fusion = Some(Fusion::Rrf { k: *k });
                for leg in legs {
                    self.add_leg(leg)
                }
            }
            Rank::Weighted(terms) => {
                self.fusion = Some(Fusion::Weighted {
                    weights: terms.iter().map(|t| t.0).collect(),
                });
                for (_, leg) in terms {
                    self.add_leg(leg)
                }
            }
            Rank::Rerank {
                input,
                model,
                top_n,
                ..
            } => {
                self.rerank = Some(Rerank {
                    model: model.as_deref(),
                    top_n: *top_n,
                });
                if matches!(input.as_ref(), Rank::Rerank { .. }) {
                    self.add_leg(input)
                } else {
                    self.visit(input)
                }
            }
        }
    }
}
#[cfg(test)]
mod tests;
