use super::*;
use sqlparser::{
    ast::{self, BinaryOperator as B, Expr, UnaryOperator as U},
    dialect::PostgreSqlDialect,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};

pub fn parse(sql: &str, params: &Params) -> Result<Statement> {
    parse_with_options(sql, params, Options::default())
}

fn word(t: Option<&Token>, name: &str) -> bool {
    matches!(t,Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(name))
}

pub fn parse_with_options(sql: &str, params: &Params, options: Options) -> Result<Statement> {
    let dialect = PostgreSqlDialect {};
    let mut tokens = Tokenizer::new(&dialect, sql)
        .tokenize()
        .map_err(|e| unsupported(e.to_string()))?;
    tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
    if tokens.last() == Some(&Token::SemiColon) {
        tokens.pop();
    }
    if tokens.contains(&Token::SemiColon) {
        return Err(unsupported("Multiple statements"));
    }
    if tokens.len() == 2 {
        if word(tokens.first(), "SHOW") && word(tokens.get(1), "TABLES") {
            return Ok(Statement::ShowTables);
        }
        if word(tokens.first(), "DESC") || word(tokens.first(), "DESCRIBE") {
            if let Token::Word(w) = &tokens[1] {
                return Ok(Statement::Describe {
                    namespace: w.value.clone(),
                });
            }
        }
    }
    let explain = word(tokens.first(), "EXPLAIN");
    if explain {
        tokens.remove(0);
    }
    if !word(tokens.first(), "SELECT") {
        return Err(unsupported("Expected SELECT"));
    }
    // sqlparser normalizes SELECT ALL and LIMIT ALL away. Neither is v0.
    if tokens.windows(2).any(|pair| {
        (word(pair.first(), "SELECT") || word(pair.first(), "LIMIT")) && word(pair.last(), "ALL")
    }) {
        return Err(unsupported("Explicit ALL is unsupported"));
    }
    let explicit_aliases = tokens.iter().filter(|t| word(Some(t), "AS")).count();
    // PostgreSQL gives custom operators comparison-like precedence. Only
    // translate infix words following a column, never string or comment text.
    for i in 1..tokens.len() {
        let contains = word(tokens.get(i), "CONTAINS");
        if !contains && !word(tokens.get(i), "GLOB") {
            continue;
        }
        let negated = contains && word(tokens.get(i - 1), "NOT") && i >= 2;
        let lhs = i - 1 - usize::from(negated);
        if !matches!(tokens[lhs], Token::Word(_) | Token::RParen)
            || ["SELECT", "FROM", "WHERE", "AND", "OR", "BY", "AS", "NOT"]
                .iter()
                .any(|w| word(tokens.get(lhs), w))
        {
            continue;
        }
        if negated {
            tokens[i - 1] = Token::Whitespace(sqlparser::tokenizer::Whitespace::Space);
        }
        tokens[i] = Token::CustomBinaryOperator(
            if negated {
                "NOT CONTAINS"
            } else if contains {
                "CONTAINS"
            } else {
                "GLOB"
            }
            .into(),
        );
    }
    let mut parser = Parser::new(&dialect).with_tokens(tokens);
    let query = parser
        .parse_query()
        .map_err(|e| unsupported(e.to_string()))?;
    if parser.peek_token().token != Token::EOF {
        return Err(unsupported("Unexpected trailing SQL"));
    }
    let plan = Bindings(params).select(&query, options)?;
    if explicit_aliases != plan.projection.iter().filter(|p| p.alias.is_some()).count() {
        return Err(unsupported("Use AS for projection aliases"));
    }
    Ok(if explain {
        Statement::Explain(plan)
    } else {
        Statement::Select(plan)
    })
}

pub(crate) fn name(n: &ast::ObjectName) -> Result<String> {
    match n.0.as_slice() {
        [ast::ObjectNamePart::Identifier(i)] => Ok(i.value.clone()),
        _ => Err(unsupported("Expected a single identifier")),
    }
}
pub(crate) fn unnest(mut e: &Expr) -> &Expr {
    while let Expr::Nested(inner) = e {
        e = inner
    }
    e
}
pub(crate) fn column(e: &Expr) -> Result<String> {
    if let Expr::Identifier(i) = unnest(e) {
        Ok(i.value.clone())
    } else {
        Err(unsupported("Expected column"))
    }
}
pub(crate) struct Bindings<'a>(&'a Params);
impl Bindings<'_> {
    fn select(&self, q: &ast::Query, options: Options) -> Result<SelectPlan> {
        use ast::*;
        let SetExpr::Select(s) = q.body.as_ref() else {
            return Err(unsupported("Expected a simple SELECT"));
        };
        if q.with.is_some()
            || q.fetch.is_some()
            || !q.locks.is_empty()
            || q.for_clause.is_some()
            || q.settings.is_some()
            || q.format_clause.is_some()
            || !q.pipe_operators.is_empty()
            || s.distinct.is_some()
            || s.select_modifiers.is_some()
            || s.top.is_some()
            || s.exclude.is_some()
            || s.into.is_some()
            || !s.lateral_views.is_empty()
            || s.prewhere.is_some()
            || !s.connect_by.is_empty()
            || !s.cluster_by.is_empty()
            || !s.distribute_by.is_empty()
            || !s.sort_by.is_empty()
            || s.having.is_some()
            || !s.named_window.is_empty()
            || s.qualify.is_some()
            || s.value_table_mode.is_some()
            || s.optimizer_hint.is_some()
        {
            return Err(unsupported("Unsupported SELECT clause"));
        }
        let [table] = s.from.as_slice() else {
            return Err(unsupported("Expected exactly one namespace"));
        };
        let TableFactor::Table {
            name: ns,
            alias: None,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
            sample: None,
            index_hints,
        } = &table.relation
        else {
            return Err(unsupported("Expected a plain namespace"));
        };
        if !table.joins.is_empty()
            || !with_hints.is_empty()
            || !partitions.is_empty()
            || !index_hints.is_empty()
        {
            return Err(unsupported("Joins and table modifiers"));
        }
        let namespace = name(ns)?;
        let mut projection = vec![];
        let mut omit_vectors = false;
        for item in &s.projection {
            let (expr, alias) = match item {
                SelectItem::Wildcard(w)
                    if s.projection.len() == 1 && *w == WildcardAdditionalOptions::default() =>
                {
                    omit_vectors = true;
                    (ProjectionExpr::Star, None)
                }
                SelectItem::UnnamedExpr(e) => (self.project(e)?, None),
                SelectItem::ExprWithAlias { expr, alias } => {
                    (self.project(expr)?, Some(alias.value.clone()))
                }
                _ => return Err(unsupported("Invalid projection")),
            };
            projection.push(Projection { expr, alias })
        }
        let filter = s.selection.as_ref().map(|e| self.filter(e)).transpose()?;
        let GroupByExpr::Expressions(groups, mods) = &s.group_by else {
            return Err(unsupported("GROUP BY ALL"));
        };
        if !mods.is_empty() {
            return Err(unsupported("GROUP BY modifiers"));
        }
        let group_by = groups.iter().map(column).collect::<Result<_>>()?;
        let order_by = self.order(q.order_by.as_ref(), &projection)?;
        let (limit, offset) = match &q.limit_clause {
            None => (None, 0),
            Some(LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) if limit_by.is_empty()
                && offset.as_ref().is_none_or(|o| o.rows == OffsetRows::None) =>
            {
                (
                    limit.as_ref().map(|e| self.uint(e)).transpose()?,
                    offset
                        .as_ref()
                        .map(|o| self.uint(&o.value))
                        .transpose()?
                        .unwrap_or(0),
                )
            }
            _ => return Err(unsupported("Invalid pagination")),
        };
        let max_window = options.max_window;
        if matches!(order_by, Order::Ranked(_))
            && (offset > max_window || limit.unwrap_or(0) > max_window - offset)
        {
            return Err(SqlError::RankOffsetExceeded {
                offset,
                limit: limit.unwrap_or(0),
                max_window,
            });
        }
        Ok(SelectPlan {
            namespace,
            omit_vectors,
            projection,
            filter,
            group_by,
            order_by,
            limit,
            offset,
        })
    }

    fn order(&self, order_by: Option<&ast::OrderBy>, projection: &[Projection]) -> Result<Order> {
        use ast::{OrderBy, OrderByKind};
        Ok(match order_by {
            None => Order::Unordered,
            Some(OrderBy {
                kind: OrderByKind::Expressions(items),
                interpolate: None,
            }) => {
                let mut keys = vec![];
                let mut ranked = None;
                for item in items {
                    if item.with_fill.is_some() || item.options.nulls_first.is_some() {
                        return Err(unsupported("Sort modifiers"));
                    }
                    // A rank alias takes the same path through window validation
                    // and EXPLAIN as the corresponding inline expression.
                    let rank = if let Ok(column) = column(&item.expr) {
                        let alias = projection
                            .iter()
                            .find(|p| p.alias.as_deref() == Some(&column));
                        if let Some(Projection {
                            expr: ProjectionExpr::Rank(rank),
                            ..
                        }) = alias
                        {
                            rank.clone()
                        } else {
                            keys.push(SortKey {
                                column,
                                descending: item.options.asc == Some(false),
                            });
                            continue;
                        }
                    } else {
                        match self.project(&item.expr)? {
                            ProjectionExpr::Rank(rank) => rank,
                            ProjectionExpr::Score => {
                                // SCORE has no query of its own. Bind it before checking
                                // the ranked window just like a projected rank alias.
                                let mut ranks = projection.iter().filter_map(|p| match &p.expr {
                                    ProjectionExpr::Rank(rank) => Some(rank),
                                    _ => None,
                                });
                                match (ranks.next(), ranks.next()) {
                                    (Some(rank), None) => rank.clone(),
                                    _ => {
                                        return Err(unsupported(
                                            "ORDER BY SCORE() needs one projected rank expression",
                                        ))
                                    }
                                }
                            }
                            _ => return Err(unsupported("Expected a rank expression")),
                        }
                    };
                    if items.len() != 1 || item.options.asc == Some(true) {
                        return Err(unsupported(
                            "Use one descending rank expression or attribute ordering",
                        ));
                    }
                    ranked = Some(rank);
                }
                ranked.map_or(Order::Attributes(keys), Order::Ranked)
            }
            _ => return Err(unsupported("Invalid ordering")),
        })
    }

    pub(crate) fn value(&self, e: &Expr) -> Result<Value> {
        use ast::Value as V;
        match unnest(e) {
            Expr::Value(v) => match &v.value {
                V::Placeholder(p) => {
                    let key = p
                        .strip_prefix('$')
                        .filter(|k| !k.is_empty())
                        .ok_or_else(|| unsupported("Expected $ parameter"))?;
                    if key.starts_with(|c: char| c.is_ascii_digit())
                        && (key.starts_with('0') || !key.bytes().all(|b| b.is_ascii_digit()))
                    {
                        return Err(unsupported("Invalid positional parameter"));
                    }
                    self.0
                        .get(key)
                        .or_else(|| self.0.get(p))
                        .cloned()
                        .ok_or_else(|| SqlError::InvalidParams(format!("Missing {p}")))
                }
                V::SingleQuotedString(s) => Ok(Value::String(s.clone())),
                V::Boolean(b) => Ok(Value::Bool(*b)),
                V::Number(n, false) => n
                    .parse::<serde_json::Number>()
                    .map(Value::Number)
                    .map_err(|_| unsupported("Invalid number")),
                V::Null => Ok(Value::Null),
                _ => Err(unsupported("Invalid literal")),
            },
            Expr::UnaryOp { op: U::Minus, expr } if matches!(expr.as_ref(),Expr::Value(v) if matches!(v.value,V::Number(..))) => {
                format!("-{expr}")
                    .parse::<serde_json::Number>()
                    .map(Value::Number)
                    .map_err(|_| unsupported("Invalid number"))
            }
            _ => Err(unsupported("Expected literal or parameter")),
        }
    }
    pub(crate) fn typed<T>(
        &self,
        e: &Expr,
        expected: &str,
        convert: impl FnOnce(&Value) -> Option<T>,
    ) -> Result<T> {
        convert(&self.value(e)?).ok_or_else(|| {
            let msg = format!("Expected {expected} for {e}");
            if matches!(unnest(e),Expr::Value(v) if matches!(v.value,ast::Value::Placeholder(_))) {
                SqlError::InvalidParams(msg)
            } else {
                unsupported(msg)
            }
        })
    }
    pub(crate) fn uint(&self, e: &Expr) -> Result<u64> {
        self.typed(e, "unsigned integer", Value::as_u64)
    }
    pub(crate) fn string(&self, e: &Expr) -> Result<String> {
        self.typed(e, "string", |v| v.as_str().map(String::from))
    }
    fn scalar(&self, e: &Expr) -> Result<Value> {
        self.typed(e, "scalar", |v| {
            (!v.is_array() && !v.is_object()).then(|| v.clone())
        })
    }
    fn filter(&self, e: &Expr) -> Result<Filter> {
        use Filter::*;
        fn negate(f: Filter, n: bool) -> Filter {
            if n {
                Not(Box::new(f))
            } else {
                f
            }
        }
        let sub = |e| self.filter(e).map(Box::new);
        Ok(match unnest(e) {
            Expr::UnaryOp { op: U::Not, expr } => Not(sub(expr)?),
            Expr::BinaryOp { left, op, right } => match op {
                B::And => And(sub(left)?, sub(right)?),
                B::Or => Or(sub(left)?, sub(right)?),
                _ => {
                    let field = column(left)?;
                    let op = match op {
                        B::Eq => Op::Eq,
                        B::NotEq => Op::Ne,
                        B::Lt => Op::Lt,
                        B::LtEq => Op::Le,
                        B::Gt => Op::Gt,
                        B::GtEq => Op::Ge,
                        B::PGRegexMatch => Op::Regex,
                        B::Custom(s) if s == "GLOB" => Op::Glob,
                        B::Custom(s) if s == "CONTAINS" || s == "NOT CONTAINS" => {
                            return Ok(negate(
                                Compare(field, Op::Contains, self.scalar(right)?),
                                s == "NOT CONTAINS",
                            ))
                        }
                        _ => return Err(unsupported("Unknown comparison")),
                    };
                    let value = if matches!(op, Op::Glob | Op::Regex) {
                        Value::String(self.string(right)?)
                    } else {
                        self.scalar(right)?
                    };
                    Compare(field, op, value)
                }
            },
            Expr::Like {
                negated: false,
                any: false,
                expr,
                pattern,
                escape_char: None,
            } => Compare(
                column(expr)?,
                Op::Like,
                Value::String(self.string(pattern)?),
            ),
            Expr::InList {
                expr,
                list,
                negated,
            } if !list.is_empty() => negate(
                In(
                    column(expr)?,
                    list.iter().map(|e| self.scalar(e)).collect::<Result<_>>()?,
                ),
                *negated,
            ),
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => Between(column(expr)?, self.scalar(low)?, self.scalar(high)?),
            Expr::IsNull(expr) => IsNull(column(expr)?),
            Expr::IsNotNull(expr) => negate(IsNull(column(expr)?), true),
            _ => return Err(unsupported("Invalid WHERE expression")),
        })
    }
}
