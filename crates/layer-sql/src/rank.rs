use super::*;
use lower::{column, name, unnest, Bindings};
use sqlparser::ast::{BinaryOperator as B, Expr, FunctionArg, FunctionArgExpr, FunctionArguments};

fn function_args(e: &Expr) -> Result<(String, &[FunctionArg])> {
    let Expr::Function(f) = unnest(e) else {
        return Err(unsupported("Expected function"));
    };
    let FunctionArguments::List(args) = &f.args else {
        return Err(unsupported("Expected argument list"));
    };
    if f.uses_odbc_syntax
        || f.parameters != FunctionArguments::None
        || f.filter.is_some()
        || f.null_treatment.is_some()
        || f.over.is_some()
        || !f.within_group.is_empty()
        || args.duplicate_treatment.is_some()
        || !args.clauses.is_empty()
    {
        return Err(unsupported("Function modifiers"));
    }
    let function = name(&f.name)?.to_ascii_uppercase();
    Ok((function, &args.args))
}

fn call(e: &Expr) -> Result<(String, Vec<&Expr>)> {
    let (function, args) = function_args(e)?;
    let args = args
        .iter()
        .map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e),
            _ => Err(unsupported("Invalid function argument")),
        })
        .collect::<Result<_>>()?;
    Ok((function, args))
}

impl Bindings<'_> {
    pub(crate) fn project(&self, e: &Expr) -> Result<ProjectionExpr> {
        use ProjectionExpr::*;
        match unnest(e) {
            Expr::Identifier(i) => Ok(Column(i.value.clone())),
            Expr::Function(_) => {
                let (function, args) = function_args(e)?;
                match (function.as_str(), args) {
                    ("SCORE", []) => Ok(Score),
                    ("COUNT", [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]) => Ok(CountAll),
                    (
                        "COUNT" | "SUM" | "MIN" | "MAX" | "AVG",
                        [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))],
                    ) => {
                        let op = match function.as_str() {
                            "COUNT" => crate::Aggregate::Count,
                            "SUM" => crate::Aggregate::Sum,
                            "MIN" => crate::Aggregate::Min,
                            "MAX" => crate::Aggregate::Max,
                            _ => crate::Aggregate::Avg,
                        };
                        Ok(Aggregate(op, column(arg)?))
                    }
                    _ => self.rank(e).map(Rank),
                }
            }
            _ => self.rank(e).map(Rank),
        }
    }
    pub(crate) fn rank(&self, e: &Expr) -> Result<Rank> {
        if matches!(unnest(e), Expr::BinaryOp { op: B::Plus, .. }) {
            let mut terms = vec![];
            self.terms(e, &mut terms)?;
            return Ok(Rank::Weighted(terms));
        }
        let (function, args) = call(e)?;
        let args = args.as_slice();
        match (function.as_str(), args) {
            ("BM25", [field, query, ..]) if args.len() <= 3 => {
                let opts = args
                    .get(2)
                    .map(|e| {
                        self.typed(e, "options object", |v| match v {
                            Value::Object(map) => Some(map.clone()),
                            Value::String(s) if !placeholder(e) => serde_json::from_str(s).ok(),
                            _ => None,
                        })
                    })
                    .transpose()?;
                Ok(Rank::Bm25 {
                    field: column(field)?,
                    query: self.string(query)?,
                    opts,
                })
            }
            ("ANN", [field, input]) => {
                let input = if placeholder(input) {
                    AnnInput::Vector(self.typed(input, "nonempty numeric vector", |v| {
                        let values = v.as_array()?;
                        if values.is_empty() {
                            return None;
                        }
                        values.iter().map(Value::as_f64).collect()
                    })?)
                } else {
                    let (function, args) = call(input)?;
                    if function != "EMBED" || !(1..=2).contains(&args.len()) {
                        return Err(unsupported("Expected EMBED or vector parameter"));
                    }
                    AnnInput::Embed {
                        query: self.string(args[0])?,
                        model: args.get(1).map(|e| self.string(e)).transpose()?,
                    }
                };
                Ok(Rank::Ann {
                    field: column(field)?,
                    input,
                })
            }
            ("PROFILE", [name, query]) => Ok(Rank::Profile {
                name: self.string(name)?,
                query: self.string(query)?,
            }),
            ("RRF", [_, _, ..]) => {
                let (legs, k) = match args.split_last() {
                    Some((last, legs)) if matches!(unnest(last), Expr::Value(_)) => {
                        (legs, Some(self.uint(last)?))
                    }
                    _ => (args, None),
                };
                if legs.len() < 2 {
                    return Err(unsupported("RRF needs at least two legs"));
                }
                Ok(Rank::Rrf {
                    legs: legs.iter().map(|e| self.rank(e)).collect::<Result<_>>()?,
                    k,
                })
            }
            ("RERANK", [input, query, ..]) if args.len() <= 4 => Ok(Rank::Rerank {
                input: Box::new(self.rank(input)?),
                query: self.string(query)?,
                model: args.get(2).map(|e| self.string(e)).transpose()?,
                top_n: args.get(3).map(|e| self.uint(e)).transpose()?,
            }),
            _ => Err(unsupported(format!(
                "Unsupported function or argument count: {function}"
            ))),
        }
    }
    fn terms(&self, e: &Expr, terms: &mut Vec<(f64, Rank)>) -> Result<()> {
        match unnest(e) {
            Expr::BinaryOp {
                op: B::Plus,
                left,
                right,
            } => {
                self.terms(left, terms)?;
                self.terms(right, terms)
            }
            Expr::BinaryOp {
                op: B::Multiply,
                left,
                right,
            } => {
                terms.push((
                    self.typed(left, "numeric weight", Value::as_f64)?,
                    self.rank(right)?,
                ));
                Ok(())
            }
            _ => Err(unsupported("Expected weight * retrieval expression")),
        }
    }
}
fn placeholder(e: &Expr) -> bool {
    matches!(unnest(e),Expr::Value(v) if matches!(v.value,sqlparser::ast::Value::Placeholder(_)))
}
