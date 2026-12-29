//! DuckDB の出力列名に合わせるための式の表示。

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::aggregate::AggregateFunction;
use crate::ast::{
    AggregateArgument, Expr, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunction,
};
use crate::literal::Literal;
use crate::operator::UnaryOp;
use crate::schema::TableSchema;

/// 式を DuckDB の式表現に近い形で表示する。
pub fn format_expr(expr: &Expr, schema: &TableSchema) -> String {
    match expr {
        Expr::Column { name, .. } => resolved_column_name(schema, &name.value).to_string(),
        Expr::Literal { literal, .. } => format_literal(literal),
        Expr::List { elements, .. } => {
            let formatted: Vec<String> = elements
                .iter()
                .map(|element| format_expr(element, schema))
                .collect();
            format!("list_value({})", formatted.join(", "))
        }
        Expr::CurrentTime { kind, .. } => format!("{}()", kind.expression_name()),
        Expr::Unary { op, expr, .. } => match op {
            UnaryOp::Not => format!("(NOT {})", format_expr(expr, schema)),
            UnaryOp::Neg => format!("(-{})", format_expr(expr, schema)),
            UnaryOp::Plus => format!("(+{})", format_expr(expr, schema)),
        },
        Expr::Binary {
            op, left, right, ..
        } => format!(
            "({} {} {})",
            format_expr(left, schema),
            op.symbol(),
            format_expr(right, schema)
        ),
        Expr::IsNull { expr, negated, .. } => {
            let operator = if *negated { "IS NOT NULL" } else { "IS NULL" };
            format!("({} {})", format_expr(expr, schema), operator)
        }
        Expr::InList {
            expr,
            list,
            negated,
            ..
        } => {
            let operator = if *negated { "NOT IN" } else { "IN" };
            let mut items = String::new();
            for (index, item) in list.iter().enumerate() {
                if index > 0 {
                    items.push_str(", ");
                }
                items.push_str(&format_expr(item, schema));
            }
            format!("({} {} ({}))", format_expr(expr, schema), operator, items)
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
            ..
        } => {
            let operator = if *negated { "NOT BETWEEN" } else { "BETWEEN" };
            format!(
                "({} {} {} AND {})",
                format_expr(expr, schema),
                operator,
                format_expr(low, schema),
                format_expr(high, schema)
            )
        }
        Expr::Aggregate {
            name,
            function,
            argument,
            distinct,
            filter,
            ..
        } => {
            if *function == AggregateFunction::Count && matches!(argument, AggregateArgument::Star)
            {
                let mut text = String::from("count_star()");
                if let Some(filter) = filter {
                    text.push_str(" FILTER (WHERE ");
                    text.push_str(&format_expr(filter, schema));
                    text.push(')');
                }
                return text;
            }
            let argument = match argument {
                AggregateArgument::Star => String::from("*"),
                AggregateArgument::Exprs(exprs) => {
                    let mut text = String::new();
                    for (index, expr) in exprs.iter().enumerate() {
                        if index > 0 {
                            text.push_str(", ");
                        }
                        text.push_str(&format_expr(expr, schema));
                    }
                    text
                }
            };
            let mut text = format!(
                "{}({}{})",
                name.value,
                if *distinct { "DISTINCT " } else { "" },
                argument
            );
            if let Some(filter) = filter {
                text.push_str(" FILTER (WHERE ");
                text.push_str(&format_expr(filter, schema));
                text.push(')');
            }
            text
        }
        Expr::Parenthesized { expr, .. } => format!("({})", format_expr(expr, schema)),
        Expr::Cast {
            expr,
            data_type,
            try_cast,
            ..
        } => {
            let function = if *try_cast { "TRY_CAST" } else { "CAST" };
            format!("{function}({} AS {})", format_expr(expr, schema), data_type)
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
            ..
        } => {
            let mut text = String::from("CASE");
            if let Some(operand) = operand {
                text.push(' ');
                text.push_str(&format_expr(operand, schema));
            }
            for (condition, result) in branches {
                text.push_str(" WHEN ");
                text.push_str(&format_expr(condition, schema));
                text.push_str(" THEN ");
                text.push_str(&format_expr(result, schema));
            }
            if let Some(else_expr) = else_expr {
                text.push_str(" ELSE ");
                text.push_str(&format_expr(else_expr, schema));
            }
            text.push_str(" END");
            text
        }
        Expr::Coalesce { arguments, .. } => {
            let mut text = String::from("coalesce(");
            for (index, argument) in arguments.iter().enumerate() {
                if index > 0 {
                    text.push_str(", ");
                }
                text.push_str(&format_expr(argument, schema));
            }
            text.push(')');
            text
        }
        Expr::Function {
            function,
            arguments,
            ..
        } => {
            let mut text = String::from(function.name());
            text.push('(');
            for (index, argument) in arguments.iter().enumerate() {
                if index > 0 {
                    text.push_str(", ");
                }
                text.push_str(&format_expr(argument, schema));
            }
            text.push(')');
            text
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
            ..
        } => {
            let operator = match (*case_insensitive, *negated) {
                (true, true) => "NOT ILIKE",
                (true, false) => "ILIKE",
                (false, true) => "NOT LIKE",
                (false, false) => "LIKE",
            };
            format!(
                "({} {} {})",
                format_expr(expr, schema),
                operator,
                format_expr(pattern, schema)
            )
        }
        Expr::Subquery { .. } => String::from("(subquery)"),
        Expr::InSubquery { expr, negated, .. } => {
            let operator = if *negated { "NOT IN" } else { "IN" };
            format!("({} {} (subquery))", format_expr(expr, schema), operator)
        }
        Expr::Exists { .. } => String::from("exists(subquery)"),
        Expr::Window {
            function,
            arguments,
            partition_by,
            order_by,
            frame,
            ..
        } => {
            let mut text = String::new();
            if *function == WindowFunction::CountStar {
                text.push_str("count(*)");
            } else {
                text.push_str(function.name());
                text.push('(');
                for (index, argument) in arguments.iter().enumerate() {
                    if index > 0 {
                        text.push_str(", ");
                    }
                    text.push_str(&format_expr(argument, schema));
                }
                text.push(')');
            }
            text.push_str(" OVER (");
            if !partition_by.is_empty() {
                text.push_str("PARTITION BY ");
                for (index, expr) in partition_by.iter().enumerate() {
                    if index > 0 {
                        text.push_str(", ");
                    }
                    text.push_str(&format_expr(expr, schema));
                }
            }
            if !order_by.is_empty() {
                if !partition_by.is_empty() {
                    text.push(' ');
                }
                text.push_str("ORDER BY ");
                for (index, order) in order_by.iter().enumerate() {
                    if index > 0 {
                        text.push_str(", ");
                    }
                    text.push_str(&format_expr(&order.expr, schema));
                    if order.descending {
                        text.push_str(" DESC");
                    }
                    match order.nulls_first {
                        Some(true) => text.push_str(" NULLS FIRST"),
                        Some(false) => text.push_str(" NULLS LAST"),
                        None => {}
                    }
                }
            }
            if let Some(frame) = frame {
                text.push(' ');
                text.push_str(&format_window_frame(frame));
            }
            text.push(')');
            text
        }
    }
}

/// ウィンドウフレームを表示する。
fn format_window_frame(frame: &WindowFrame) -> String {
    let units = match frame.units {
        WindowFrameUnits::Rows => "ROWS",
        WindowFrameUnits::Range => "RANGE",
        WindowFrameUnits::Groups => "GROUPS",
    };
    format!(
        "{units} BETWEEN {} AND {}",
        format_window_frame_bound(frame.start),
        format_window_frame_bound(frame.end)
    )
}

/// ウィンドウフレームの端を表示する。
fn format_window_frame_bound(bound: WindowFrameBound) -> String {
    match bound {
        WindowFrameBound::UnboundedPreceding => String::from("UNBOUNDED PRECEDING"),
        WindowFrameBound::Preceding(offset) => format!("{offset} PRECEDING"),
        WindowFrameBound::CurrentRow => String::from("CURRENT ROW"),
        WindowFrameBound::Following(offset) => format!("{offset} FOLLOWING"),
        WindowFrameBound::UnboundedFollowing => String::from("UNBOUNDED FOLLOWING"),
    }
}

/// リテラルを表示する。
fn format_literal(literal: &Literal) -> String {
    match literal {
        Literal::Null => String::from("NULL"),
        Literal::Boolean(true) => String::from("true"),
        Literal::Boolean(false) => String::from("false"),
        Literal::Integer { value, .. } => value.to_string(),
        Literal::Decimal(decimal) => decimal.to_string(),
        Literal::Float(value) => format!("{value:?}"),
        Literal::String(value) => format_string(value),
        // DuckDB は型リテラルの出力カラム名を CAST(...) の形にする。
        Literal::Timestamp(value) => format!(
            "CAST('{}' AS TIMESTAMP)",
            crate::time::format_timestamp(*value)
        ),
        Literal::Timestamptz(value) => format!(
            "CAST('{}' AS TIMESTAMPTZ)",
            crate::time::format_timestamptz(*value)
        ),
        Literal::Date(value) => {
            format!("CAST('{}' AS DATE)", crate::time::format_date(*value))
        }
        Literal::Time(value) => {
            format!("CAST('{}' AS TIME)", crate::time::format_time(*value))
        }
        // DuckDB は文字列から作った INTERVAL リテラルの出力カラム名を CAST(...) の形にする。
        Literal::Interval(value) => format!("CAST('{value}' AS INTERVAL)"),
    }
}

/// 文字列リテラルを表示する。
fn format_string(value: &str) -> String {
    let mut result = String::new();
    result.push('\'');
    for ch in value.chars() {
        if ch == '\'' {
            result.push('\'');
            result.push('\'');
        } else {
            result.push(ch);
        }
    }
    result.push('\'');
    result
}

/// スキーマのカラム名を大小文字を無視して探す。
fn resolved_column_name<'a>(schema: &'a TableSchema, name: &'a str) -> &'a str {
    let mut found: Option<&'a str> = None;
    for column in &schema.columns {
        if column.name.eq_ignore_ascii_case(name) {
            if found.is_some() {
                return name;
            }
            found = Some(column.name.as_str());
        }
    }
    found.unwrap_or(name)
}

#[cfg(test)]
mod tests {
    use alloc::string::String;
    use alloc::vec;

    use super::format_expr;
    use crate::ast::{SelectExpr, Statement};
    use crate::parser::parse;
    use crate::schema::{ColumnDef, TableSchema};
    use crate::types::Type;

    fn schema() -> TableSchema {
        TableSchema {
            name: String::from("events"),
            columns: vec![
                ColumnDef {
                    name: String::from("id"),
                    data_type: Type::Int64,
                    nullable: false,
                },
                ColumnDef {
                    name: String::from("flag"),
                    data_type: Type::Boolean,
                    nullable: true,
                },
                ColumnDef {
                    name: String::from("kind"),
                    data_type: Type::Varchar,
                    nullable: false,
                },
            ],
        }
    }

    fn first_expr(source: &str) -> crate::ast::Expr {
        let statement = parse(source).expect("解析できる");
        let Statement::Select(select) = statement;
        let item = select.select_list.first().expect("選択リストがある");
        match &item.expr {
            SelectExpr::Expr(expr) => expr.clone(),
            other => panic!("式ではない: {other:?}"),
        }
    }

    #[test]
    fn formats_columns_and_literals() {
        // カラムとリテラルを表示する
        let schema = schema();
        assert_eq!(
            format_expr(&first_expr("SELECT id FROM events"), &schema),
            "id",
            "カラム名"
        );
        assert_eq!(
            format_expr(&first_expr("SELECT 1 FROM events"), &schema),
            "1",
            "整数リテラル"
        );
        assert_eq!(
            format_expr(&first_expr("SELECT 'it''s' FROM events"), &schema),
            "'it''s'",
            "文字列リテラル"
        );
        assert_eq!(
            format_expr(&first_expr("SELECT DATE '2024-05-19' FROM events"), &schema),
            "CAST('2024-05-19' AS DATE)",
            "DATE リテラル"
        );
        assert_eq!(
            format_expr(
                &first_expr("SELECT TIME '12:34:56.789123' FROM events"),
                &schema
            ),
            "CAST('12:34:56.789123' AS TIME)",
            "TIME リテラル"
        );
    }

    #[test]
    fn formats_expressions_and_aggregates() {
        // 式と集計を表示する
        let schema = schema();
        assert_eq!(
            format_expr(&first_expr("SELECT id + 1 FROM events"), &schema),
            "(id + 1)",
            "加算"
        );
        assert_eq!(
            format_expr(&first_expr("SELECT NOT flag FROM events"), &schema),
            "(NOT flag)",
            "論理否定"
        );
        assert_eq!(
            format_expr(&first_expr("SELECT -id FROM events"), &schema),
            "(-id)",
            "符号反転"
        );
        assert_eq!(
            format_expr(&first_expr("SELECT id IN (1, 2) FROM events"), &schema),
            "(id IN (1, 2))",
            "IN"
        );
        assert_eq!(
            format_expr(
                &first_expr("SELECT id BETWEEN 1 AND 2 FROM events"),
                &schema
            ),
            "(id BETWEEN 1 AND 2)",
            "BETWEEN"
        );
        assert_eq!(
            format_expr(&first_expr("SELECT count(*) FROM events"), &schema),
            "count_star()",
            "count(*)"
        );
        assert_eq!(
            format_expr(&first_expr("SELECT sum(id) FROM events"), &schema),
            "sum(id)",
            "sum"
        );
        assert_eq!(
            format_expr(
                &first_expr("SELECT arg_max(kind, value) FROM events"),
                &schema
            ),
            "arg_max(kind, value)",
            "arg_max"
        );
        assert_eq!(
            format_expr(
                &first_expr("SELECT CAST(id AS VARCHAR) FROM events"),
                &schema
            ),
            "CAST(id AS VARCHAR)",
            "CAST"
        );
        assert_eq!(
            format_expr(
                &first_expr("SELECT TRY_CAST(id AS VARCHAR) FROM events"),
                &schema
            ),
            "TRY_CAST(id AS VARCHAR)",
            "TRY_CAST"
        );
    }
}
