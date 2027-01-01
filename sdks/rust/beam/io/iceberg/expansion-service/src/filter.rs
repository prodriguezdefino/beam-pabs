/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! The SQL `filter` of an Iceberg read, as an Iceberg predicate.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt::Display;

use iceberg::expr::{Predicate, Reference};
use iceberg::spec::Datum;
use sqlparser::ast::{
    BinaryOperator, DataType, Expr, TimezoneInfo, UnaryOperator, Value, ValueWithSpan,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

/// Parses a SQL boolean expression into a predicate. The expression can use `=`, `!=`, `<>`,
/// `<`, `<=`, `>`, `>=`, `AND`, `OR`, `NOT`, bare boolean columns, `IS [NOT] NULL`,
/// `IS [NOT] NAN`, `= NaN`, `!= NaN`, `[NOT] IN (...)`, a prefix `LIKE 'abc%'`, and `DATE`,
/// `TIME` and `TIMESTAMP` typed literals. Each comparison has one column and one literal.
///
/// As in SQL, a null column does not match a comparison, `IN`, `NOT IN`, `LIKE`, `NOT LIKE`,
/// `IS [NOT] NAN`, or bare boolean. Negation with `NOT` keeps this rule.
///
/// # Errors
///
/// Fails if the expression does not parse or uses another form.
pub fn parse_filter(sql: &str) -> Result<Predicate, String> {
    let invalid = |e: &dyn Display| format!("Invalid filter '{sql}': {e}");
    let tokens = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e| invalid(&e))?;
    let mut parser =
        Parser::new(&GenericDialect {}).with_tokens_with_locations(rewrite_is_nan(tokens));
    let expr = parser.parse_expr().map_err(|e| invalid(&e))?;
    let next = parser.peek_token().token;
    if next != Token::EOF {
        return Err(invalid(&format!("unexpected '{next}'")));
    }
    predicate(&expr, false).map_err(|e| invalid(&e))
}

fn is_unquoted_keyword(token: &Token, keyword: Keyword) -> bool {
    matches!(
        token,
        Token::Word(word) if word.quote_style.is_none() && word.keyword == keyword
    )
}

fn is_unquoted_nan_token(token: &Token) -> bool {
    matches!(
        token,
        Token::Word(word) if word.quote_style.is_none() && word.value.eq_ignore_ascii_case("nan")
    )
}

fn next_non_whitespace(tokens: &VecDeque<TokenWithSpan>, start: usize) -> Option<usize> {
    tokens
        .iter()
        .enumerate()
        .skip(start)
        .find_map(|(idx, tok)| (!matches!(tok.token, Token::Whitespace(_))).then_some(idx))
}

/// Rewrites unquoted `IS [NOT] NAN` token sequences into `= NaN` or `!= NaN` so `sqlparser`
/// parses them with normal comparison precedence.
fn rewrite_is_nan(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let mut pending = VecDeque::from(tokens);
    let mut out = Vec::with_capacity(pending.len());
    while let Some(first) = pending.pop_front() {
        if is_unquoted_keyword(&first.token, Keyword::IS)
            && let Some(next_idx) = next_non_whitespace(&pending, 0)
        {
            if is_unquoted_nan_token(&pending[next_idx].token) {
                pending.drain(..next_idx);
                if let Some(nan_tok) = pending.pop_front() {
                    out.push(TokenWithSpan {
                        token: Token::Eq,
                        span: first.span,
                    });
                    out.push(nan_tok);
                    continue;
                }
            } else if is_unquoted_keyword(&pending[next_idx].token, Keyword::NOT)
                && let Some(nan_idx) = next_non_whitespace(&pending, next_idx + 1)
                && is_unquoted_nan_token(&pending[nan_idx].token)
            {
                pending.drain(..nan_idx);
                if let Some(nan_tok) = pending.pop_front() {
                    out.push(TokenWithSpan {
                        token: Token::Neq,
                        span: first.span,
                    });
                    out.push(nan_tok);
                    continue;
                }
            }
        }
        out.push(first);
    }
    out
}

fn is_nan_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Nested(inner) => is_nan_expr(inner),
        Expr::Identifier(ident) => {
            ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("nan")
        }
        _ => false,
    }
}

#[derive(Clone, Copy)]
enum Comparison {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl Comparison {
    fn from_sql(op: &BinaryOperator, reversed: bool) -> Result<Self, String> {
        match (op, reversed) {
            (BinaryOperator::Eq, _) => Ok(Self::Eq),
            (BinaryOperator::NotEq, _) => Ok(Self::NotEq),
            (BinaryOperator::Lt, false) | (BinaryOperator::Gt, true) => Ok(Self::Lt),
            (BinaryOperator::LtEq, false) | (BinaryOperator::GtEq, true) => Ok(Self::LtEq),
            (BinaryOperator::Gt, false) | (BinaryOperator::Lt, true) => Ok(Self::Gt),
            (BinaryOperator::GtEq, false) | (BinaryOperator::LtEq, true) => Ok(Self::GtEq),
            (other, _) => Err(format!("the operator '{other}' is not supported")),
        }
    }

    fn invert(self) -> Self {
        match self {
            Self::Eq => Self::NotEq,
            Self::NotEq => Self::Eq,
            Self::Lt => Self::GtEq,
            Self::LtEq => Self::Gt,
            Self::Gt => Self::LtEq,
            Self::GtEq => Self::Lt,
        }
    }
}

/// Guards an Iceberg predicate that evaluates to true on null so SQL three-valued logic
/// drops null rows. Iceberg drops this guard when binding to a required column.
fn non_null(column: &str, pred: Predicate) -> Predicate {
    Reference::new(column).is_not_null().and(pred)
}

/// Converts `expr` into an Iceberg predicate in negation normal form. Pushing `NOT` down to
/// leaves maps SQL `UNKNOWN` to false even inside negated expressions.
fn predicate(expr: &Expr, negated: bool) -> Result<Predicate, String> {
    match expr {
        Expr::Nested(inner) => predicate(inner, negated),
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) if !is_nan_expr(expr) => {
            Ok(Reference::new(column_name(expr)?).equal_to(Datum::bool(!negated)))
        }
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => predicate(expr, !negated),
        Expr::BinaryOp { left, op, right } => binary(left, op, right, negated),
        Expr::IsNull(column) => {
            let column = Reference::new(column_name(column)?);
            Ok(if negated {
                column.is_not_null()
            } else {
                column.is_null()
            })
        }
        Expr::IsNotNull(column) => {
            let column = Reference::new(column_name(column)?);
            Ok(if negated {
                column.is_null()
            } else {
                column.is_not_null()
            })
        }
        Expr::InList {
            expr,
            list,
            negated: list_negated,
        } => {
            let name = column_name(expr)?;
            let column = Reference::new(&name);
            let values = list.iter().map(literal).collect::<Result<Vec<_>, _>>()?;
            Ok(if *list_negated ^ negated {
                non_null(&name, column.is_not_in(values))
            } else {
                column.is_in(values)
            })
        }
        Expr::Like {
            negated: like_negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => like(&column_name(expr)?, pattern, *like_negated ^ negated),
        other => Err(format!("'{other}' is not supported")),
    }
}

fn binary(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    negated: bool,
) -> Result<Predicate, String> {
    match op {
        BinaryOperator::And => {
            let left = predicate(left, negated)?;
            let right = predicate(right, negated)?;
            return Ok(if negated {
                left.or(right)
            } else {
                left.and(right)
            });
        }
        BinaryOperator::Or => {
            let left = predicate(left, negated)?;
            let right = predicate(right, negated)?;
            return Ok(if negated {
                left.and(right)
            } else {
                left.or(right)
            });
        }
        _ => {}
    }
    if is_nan_expr(left) || is_nan_expr(right) {
        return nan_comparison(left, op, right, negated);
    }
    // A literal on the left reverses the comparison: `5 < id` is `id > 5`.
    let (name, value, reversed) = match (column_name(left), column_name(right)) {
        (Ok(column), Err(_)) => (column, literal(right)?, false),
        (Err(_), Ok(column)) => (column, literal(left)?, true),
        (Ok(_), Ok(_)) | (Err(_), Err(_)) => {
            return Err("a comparison needs one column and one literal".to_string());
        }
    };
    let cmp = Comparison::from_sql(op, reversed)?;
    let cmp = if negated { cmp.invert() } else { cmp };
    let column = Reference::new(&name);
    Ok(match cmp {
        Comparison::Eq => column.equal_to(value),
        Comparison::NotEq => non_null(&name, column.not_equal_to(value)),
        Comparison::Lt => non_null(&name, column.less_than(value)),
        Comparison::LtEq => non_null(&name, column.less_than_or_equal_to(value)),
        Comparison::Gt => non_null(&name, column.greater_than(value)),
        Comparison::GtEq => non_null(&name, column.greater_than_or_equal_to(value)),
    })
}

fn nan_comparison(
    left: &Expr,
    op: &BinaryOperator,
    right: &Expr,
    negated: bool,
) -> Result<Predicate, String> {
    let ((Ok(name), Err(_)) | (Err(_), Ok(name))) = (column_name(left), column_name(right)) else {
        return Err("a comparison needs one column and one literal".to_string());
    };
    let column = Reference::new(&name);
    let is_eq = match op {
        BinaryOperator::Eq => true,
        BinaryOperator::NotEq => false,
        other => return Err(format!("NaN does not support the operator '{other}'")),
    };
    Ok(if is_eq ^ negated {
        column.is_nan()
    } else {
        non_null(&name, column.is_not_nan())
    })
}

/// `LIKE` with no wildcard is `=`, and with one trailing `%` it is a prefix match.
fn like(name: &str, pattern: &Expr, negated: bool) -> Result<Predicate, String> {
    let Expr::Value(ValueWithSpan {
        value: Value::SingleQuotedString(pattern),
        ..
    }) = pattern
    else {
        return Err(format!("the LIKE pattern '{pattern}' is not a string"));
    };
    let column = Reference::new(name);
    if pattern.contains('_') {
        return Err(format!("the wildcard '_' in '{pattern}' is not supported"));
    }
    match pattern.strip_suffix('%') {
        None if !pattern.contains('%') => Ok(if negated {
            non_null(name, column.not_equal_to(Datum::string(pattern)))
        } else {
            column.equal_to(Datum::string(pattern))
        }),
        Some(prefix) if !prefix.is_empty() && !prefix.contains('%') => Ok(if negated {
            non_null(name, column.not_starts_with(Datum::string(prefix)))
        } else {
            column.starts_with(Datum::string(prefix))
        }),
        Some(_) | None => Err(format!(
            "the LIKE pattern '{pattern}' is not supported: use a prefix such as 'abc%'"
        )),
    }
}

fn column_name(expr: &Expr) -> Result<String, String> {
    match expr {
        Expr::Identifier(ident)
            if !(ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("nan")) =>
        {
            Ok(ident.value.clone())
        }
        Expr::CompoundIdentifier(parts) => Ok(parts
            .iter()
            .map(|part| part.value.as_str())
            .collect::<Vec<_>>()
            .join(".")),
        Expr::Nested(inner) => column_name(inner),
        other => Err(format!("'{other}' is not a column")),
    }
}

fn literal(expr: &Expr) -> Result<Datum, String> {
    match expr {
        Expr::Nested(inner) => literal(inner),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(ValueWithSpan {
                value: Value::Number(number, _),
                ..
            }) => number_literal(&format!("-{number}")),
            other => Err(format!("'-{other}' is not a number")),
        },
        Expr::Value(ValueWithSpan { value, .. }) => match value {
            Value::Number(number, _) => number_literal(number),
            Value::SingleQuotedString(text) => Ok(Datum::string(text)),
            Value::Boolean(flag) => Ok(Datum::bool(*flag)),
            other => Err(format!("the literal '{other}' is not supported")),
        },
        Expr::TypedString { data_type, value } => typed_literal(data_type, value),
        other => Err(format!("'{other}' is not a literal")),
    }
}

fn typed_literal(data_type: &DataType, value: &Value) -> Result<Datum, String> {
    let Value::SingleQuotedString(text) = value else {
        return Err(format!(
            "the literal '{data_type} {value}' is not supported"
        ));
    };
    match data_type {
        DataType::Date => {
            Datum::date_from_str(text).map_err(|e| format!("invalid DATE literal '{text}': {e}"))
        }
        DataType::Time(None, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            Datum::time_from_str(text).map_err(|e| format!("invalid TIME literal '{text}': {e}"))
        }
        DataType::Timestamp(None, tz) => timestamp_literal(text, *tz),
        other => Err(format!("the literal type '{other}' is not supported")),
    }
}

fn timestamp_literal(text: &str, tz: TimezoneInfo) -> Result<Datum, String> {
    let normalized = match text.split_once(' ') {
        Some((date, time)) => Cow::Owned(format!("{date}T{time}")),
        None => Cow::Borrowed(text),
    };
    let has_tz = normalized
        .split_once(['T', 't'])
        .is_some_and(|(_, time)| time.contains(['Z', 'z', '+', '-']));
    let parse_tz = || {
        Datum::timestamptz_from_str(normalized.as_ref())
            .map_err(|e| format!("invalid TIMESTAMP literal '{text}': {e}"))
    };
    let parse_naive = || {
        Datum::timestamp_from_str(normalized.as_ref())
            .map_err(|e| format!("invalid TIMESTAMP literal '{text}': {e}"))
    };
    match tz {
        TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => parse_tz(),
        TimezoneInfo::WithoutTimeZone => parse_naive(),
        TimezoneInfo::None if has_tz => parse_tz(),
        TimezoneInfo::None => parse_naive(),
    }
}

/// An integer literal is a `long`, and a literal with a fraction or an exponent a `double`.
fn number_literal(number: &str) -> Result<Datum, String> {
    if number.contains(['.', 'e', 'E']) {
        number
            .parse::<f64>()
            .map(Datum::double)
            .map_err(|e| format!("'{number}': {e}"))
    } else {
        number
            .parse::<i64>()
            .map(Datum::long)
            .map_err(|e| format!("'{number}': {e}"))
    }
}
