//! 論理プランの最適化。
//!
//! v1 では、テーブルから読むカラムを問い合わせに必要なカラムだけに絞る。
//! スキャン層は、最適化後の [`LogicalPlan::Scan`] の `columns` を見て、Parquet から
//! 読むカラムを決める。
//!
//! 最適化は 1 回だけ呼ぶ。ただし、同じプランに対して繰り返し呼んでも結果は変わらない。

use alloc::vec::Vec;

use crate::plan::{BoundExpr, LogicalPlan, QueryPlan, collect_subquery_plans};

/// テーブルから読むカラムを、問い合わせに必要なカラムだけに絞る。
///
/// `Scan.columns` はテーブルのスキーマにおけるカラムの位置の並びである。最適化の
/// 前後で、スキャンより上の式の [`BoundExpr::Column`] は、スキャンが出力するカラムの
/// 位置を指す。この関数は、参照されていないカラムをスキャンから外し、式の位置を
/// 詰め直す。
///
/// 集計の上にある式 (HAVING と集計後の射影) は集計の出力を参照するため、スキャンの
/// カラムを詰め直しても位置は変わらない。集計より下の式 (WHERE と GROUP BY と集計の
/// 引数) だけを詰め直す。
pub fn optimize(plan: &QueryPlan) -> QueryPlan {
    let mut subquery_plans = Vec::new();
    collect_subquery_plans(&plan.plan, &mut subquery_plans);
    if contains_join(&plan.plan)
        || contains_set_operation(&plan.plan)
        || contains_subquery(&plan.plan)
        || contains_window(&plan.plan)
        || !subquery_plans.is_empty()
    {
        // v1 では JOIN、集合演算、サブクエリを含むプランのカラム枝刈りは行わない
        return plan.clone();
    }
    let mut required = Vec::new();
    collect_required(&plan.plan, &mut required);
    required.sort_unstable();
    required.dedup();

    let mut new_columns = Vec::new();
    // 元の位置から、詰め直した後の位置への対応
    let mut remap = Vec::new();
    if let Some(columns) = scan_columns(&plan.plan) {
        remap.resize(columns.len(), 0);
        for (old_position, column) in columns.iter().enumerate() {
            if required.binary_search(&old_position).is_ok() {
                remap[old_position] = new_columns.len();
                new_columns.push(*column);
            }
        }
    }

    let rewritten = rewrite_plan(&plan.plan, &new_columns, &remap);
    QueryPlan {
        plan: rewritten,
        output_columns: plan.output_columns.clone(),
    }
}

/// スキャンが出力するカラムの位置のうち、式が参照するものを集める。
///
/// 式がスキャンの出力を参照しているかどうかは、その式を持つ節の入力に集計が
/// 含まれるかどうかで決まる。
fn collect_required(plan: &LogicalPlan, required: &mut Vec<usize>) {
    match plan {
        LogicalPlan::Scan { .. } => {}
        LogicalPlan::Filter { input, predicate } => {
            if !contains_aggregate(input) {
                collect_expr(predicate, required);
            }
            collect_required(input, required);
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            for expr in group_by {
                collect_expr(expr, required);
            }
            for aggregate in aggregates {
                if let Some(argument) = &aggregate.argument {
                    collect_expr(argument, required);
                }
            }
            collect_required(input, required);
        }
        LogicalPlan::Having { input, .. } => collect_required(input, required),
        LogicalPlan::Project {
            input, expressions, ..
        } => {
            if !contains_aggregate(input) {
                for expr in expressions {
                    collect_expr(expr, required);
                }
            }
            collect_required(input, required);
        }
        LogicalPlan::Distinct { input } | LogicalPlan::Sort { input, .. } => {
            collect_required(input, required);
        }
        LogicalPlan::Limit { input, .. } => collect_required(input, required),
        LogicalPlan::Join { .. } | LogicalPlan::SetOperation { .. } => {}
        LogicalPlan::Subquery { input } => collect_required(input, required),
        LogicalPlan::Window { input, .. } => collect_required(input, required),
    }
}

/// プランに含まれるスキャンのカラムを返す。
fn scan_columns(plan: &LogicalPlan) -> Option<&[usize]> {
    match plan {
        LogicalPlan::Scan { columns, .. } => Some(columns),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => scan_columns(input),
        LogicalPlan::Join { .. } | LogicalPlan::SetOperation { .. } => None,
        LogicalPlan::Subquery { input } => scan_columns(input),
        LogicalPlan::Window { input, .. } => scan_columns(input),
    }
}

/// 式が参照するカラムの位置を集める。
fn collect_expr(expr: &BoundExpr, required: &mut Vec<usize>) {
    match expr {
        BoundExpr::Column { index, .. } => required.push(*index),
        BoundExpr::Literal { .. } => {}
        BoundExpr::Cast { expr, .. } | BoundExpr::Unary { expr, .. } => {
            collect_expr(expr, required);
        }
        BoundExpr::IsNull { expr, .. } => collect_expr(expr, required),
        BoundExpr::Binary { left, right, .. } => {
            collect_expr(left, required);
            collect_expr(right, required);
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr(expr, required);
            for item in list {
                collect_expr(item, required);
            }
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            collect_expr(expr, required);
            collect_expr(low, required);
            collect_expr(high, required);
        }
        BoundExpr::Aggregate { argument, .. } => {
            if let Some(argument) = argument {
                collect_expr(argument, required);
            }
        }
        BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } => {}
        BoundExpr::InSubquery { expr, .. } => collect_expr(expr, required),
        BoundExpr::Window { .. } => {}
    }
}

/// プランに集計が含まれるかどうかを返す。
fn contains_aggregate(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Scan { .. } => false,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => contains_aggregate(input),
        LogicalPlan::Aggregate { .. } | LogicalPlan::Having { .. } => true,
        LogicalPlan::Join { left, right, .. } => {
            contains_aggregate(left) || contains_aggregate(right)
        }
        LogicalPlan::SetOperation { left, right, .. } => {
            contains_aggregate(left) || contains_aggregate(right)
        }
        LogicalPlan::Subquery { input } => contains_aggregate(input),
        LogicalPlan::Window { input, .. } => contains_aggregate(input),
    }
}

/// プランに JOIN が含まれるかどうかを返す。
fn contains_join(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Join { .. } => true,
        LogicalPlan::Scan { .. } => false,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => contains_join(input),
        LogicalPlan::SetOperation { left, right, .. } => {
            contains_join(left) || contains_join(right)
        }
        LogicalPlan::Subquery { input } => contains_join(input),
        LogicalPlan::Window { input, .. } => contains_join(input),
    }
}

/// プランに集合演算が含まれるかどうかを返す。
fn contains_set_operation(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::SetOperation { .. } => true,
        LogicalPlan::Scan { .. } => false,
        LogicalPlan::Join { left, right, .. } => {
            contains_set_operation(left) || contains_set_operation(right)
        }
        LogicalPlan::Subquery { input } => contains_set_operation(input),
        LogicalPlan::Window { input, .. } => contains_set_operation(input),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => contains_set_operation(input),
    }
}

/// プランに派生テーブルのサブクエリが含まれるかどうかを返す。
fn contains_subquery(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Subquery { .. } => true,
        LogicalPlan::Scan { .. } => false,
        LogicalPlan::Join { left, right, .. } | LogicalPlan::SetOperation { left, right, .. } => {
            contains_subquery(left) || contains_subquery(right)
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => contains_subquery(input),
        LogicalPlan::Window { input, .. } => contains_subquery(input),
    }
}

/// プランにウィンドウ関数が含まれるかどうかを返す。
fn contains_window(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Window { .. } => true,
        LogicalPlan::Scan { .. } => false,
        LogicalPlan::Join { left, right, .. } | LogicalPlan::SetOperation { left, right, .. } => {
            contains_window(left) || contains_window(right)
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Subquery { input } => contains_window(input),
    }
}

/// スキャンのカラムと、式のカラムの位置を詰め直す。
fn rewrite_plan(plan: &LogicalPlan, new_columns: &[usize], remap: &[usize]) -> LogicalPlan {
    match plan {
        LogicalPlan::Scan { table, .. } => LogicalPlan::Scan {
            table: table.clone(),
            columns: new_columns.to_vec(),
        },
        LogicalPlan::Filter { input, predicate } => LogicalPlan::Filter {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
            predicate: if contains_aggregate(input) {
                predicate.clone()
            } else {
                rewrite_expr(predicate, remap)
            },
        },
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => LogicalPlan::Aggregate {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
            group_by: group_by
                .iter()
                .map(|expr| rewrite_expr(expr, remap))
                .collect(),
            aggregates: aggregates
                .iter()
                .map(|aggregate| crate::plan::AggregateCall {
                    function: aggregate.function,
                    argument: aggregate
                        .argument
                        .as_ref()
                        .map(|argument| rewrite_expr(argument, remap)),
                    data_type: aggregate.data_type,
                })
                .collect(),
        },
        LogicalPlan::Having { input, predicate } => LogicalPlan::Having {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
            predicate: predicate.clone(),
        },
        LogicalPlan::Project {
            input,
            expressions,
            visible,
        } => LogicalPlan::Project {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
            expressions: if contains_aggregate(input) {
                expressions.clone()
            } else {
                expressions
                    .iter()
                    .map(|expr| rewrite_expr(expr, remap))
                    .collect()
            },
            visible: *visible,
        },
        LogicalPlan::Distinct { input } => LogicalPlan::Distinct {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
        },
        LogicalPlan::Sort { input, keys } => LogicalPlan::Sort {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
            keys: keys.clone(),
        },
        LogicalPlan::Limit {
            input,
            limit,
            offset,
        } => LogicalPlan::Limit {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
            limit: *limit,
            offset: *offset,
        },
        LogicalPlan::Join {
            left,
            right,
            join_type,
            condition,
        } => LogicalPlan::Join {
            left: alloc::boxed::Box::new(rewrite_plan(left, new_columns, remap)),
            right: alloc::boxed::Box::new(rewrite_plan(right, new_columns, remap)),
            join_type: *join_type,
            condition: condition.clone(),
        },
        LogicalPlan::SetOperation {
            left,
            right,
            operator,
            all,
        } => LogicalPlan::SetOperation {
            left: alloc::boxed::Box::new(rewrite_plan(left, new_columns, remap)),
            right: alloc::boxed::Box::new(rewrite_plan(right, new_columns, remap)),
            operator: *operator,
            all: *all,
        },
        LogicalPlan::Subquery { input } => LogicalPlan::Subquery {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
        },
        LogicalPlan::Window { input, windows } => LogicalPlan::Window {
            input: alloc::boxed::Box::new(rewrite_plan(input, new_columns, remap)),
            windows: windows.clone(),
        },
    }
}

/// 式のカラムの位置を詰め直す。
fn rewrite_expr(expr: &BoundExpr, remap: &[usize]) -> BoundExpr {
    match expr {
        BoundExpr::Column { index, data_type } => BoundExpr::Column {
            index: remap[*index],
            data_type: *data_type,
        },
        BoundExpr::Literal { value } => BoundExpr::Literal {
            value: value.clone(),
        },
        BoundExpr::Cast { expr, to } => BoundExpr::Cast {
            expr: alloc::boxed::Box::new(rewrite_expr(expr, remap)),
            to: *to,
        },
        BoundExpr::Binary {
            op,
            left,
            right,
            result,
        } => BoundExpr::Binary {
            op: *op,
            left: alloc::boxed::Box::new(rewrite_expr(left, remap)),
            right: alloc::boxed::Box::new(rewrite_expr(right, remap)),
            result: *result,
        },
        BoundExpr::Unary { op, expr, result } => BoundExpr::Unary {
            op: *op,
            expr: alloc::boxed::Box::new(rewrite_expr(expr, remap)),
            result: *result,
        },
        BoundExpr::IsNull { expr, negated } => BoundExpr::IsNull {
            expr: alloc::boxed::Box::new(rewrite_expr(expr, remap)),
            negated: *negated,
        },
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => BoundExpr::InList {
            expr: alloc::boxed::Box::new(rewrite_expr(expr, remap)),
            list: list.iter().map(|item| rewrite_expr(item, remap)).collect(),
            negated: *negated,
        },
        BoundExpr::Between {
            expr,
            low,
            high,
            negated,
        } => BoundExpr::Between {
            expr: alloc::boxed::Box::new(rewrite_expr(expr, remap)),
            low: alloc::boxed::Box::new(rewrite_expr(low, remap)),
            high: alloc::boxed::Box::new(rewrite_expr(high, remap)),
            negated: *negated,
        },
        BoundExpr::Aggregate {
            index,
            function,
            argument,
            data_type,
        } => BoundExpr::Aggregate {
            index: *index,
            function: *function,
            argument: argument
                .as_ref()
                .map(|argument| alloc::boxed::Box::new(rewrite_expr(argument, remap))),
            data_type: *data_type,
        },
        BoundExpr::Subquery {
            plan,
            data_type,
            span,
        } => BoundExpr::Subquery {
            plan: plan.clone(),
            data_type: *data_type,
            span: *span,
        },
        BoundExpr::InSubquery {
            expr,
            plan,
            negated,
            span,
        } => BoundExpr::InSubquery {
            expr: alloc::boxed::Box::new(rewrite_expr(expr, remap)),
            plan: plan.clone(),
            negated: *negated,
            span: *span,
        },
        BoundExpr::Exists { plan, span } => BoundExpr::Exists {
            plan: plan.clone(),
            span: *span,
        },
        BoundExpr::Window { index, data_type } => BoundExpr::Window {
            index: *index,
            data_type: *data_type,
        },
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::String;
    use alloc::vec;

    use super::optimize;
    use crate::binder::bind;
    use crate::parser::parse;
    use crate::plan::{BoundExpr, LogicalPlan, QueryPlan};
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
                    name: String::from("kind"),
                    data_type: Type::Varchar,
                    nullable: false,
                },
                ColumnDef {
                    name: String::from("value"),
                    data_type: Type::Int32,
                    nullable: true,
                },
            ],
        }
    }

    fn plan(sql: &str) -> QueryPlan {
        let statement = parse(sql).expect("解析できる");
        bind(&schema(), &statement).expect("束縛できる")
    }

    /// プランをたどって最初のスキャンのカラムを返す。
    fn scan_columns(plan: &LogicalPlan) -> &[usize] {
        match plan {
            LogicalPlan::Scan { columns, .. } => columns,
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Aggregate { input, .. }
            | LogicalPlan::Having { input, .. }
            | LogicalPlan::Project { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => scan_columns(input),
            LogicalPlan::Subquery { input } => scan_columns(input),
            LogicalPlan::Window { input, .. } => scan_columns(input),
            LogicalPlan::Join { .. } => panic!("JOIN を含むプランは枝刈りしない"),
            LogicalPlan::SetOperation { .. } => panic!("集合演算を含むプランは枝刈りしない"),
        }
    }

    #[test]
    fn prunes_unused_columns() {
        // 参照されないカラムをスキャンから外す
        let result = optimize(&plan("SELECT id FROM events"));
        assert_eq!(scan_columns(&result.plan), &[0], "id だけを読む");
        match &result.plan {
            LogicalPlan::Project { expressions, .. } => {
                assert_eq!(
                    expressions[0],
                    BoundExpr::Column {
                        index: 0,
                        data_type: Type::Int64
                    },
                    "射影の位置を詰め直す"
                );
            }
            other => panic!("Project ではない: {other:?}"),
        }
        assert_eq!(result.output_columns.len(), 1, "出力列は保つ");
    }

    #[test]
    fn prunes_with_where_and_remaps_positions() {
        // WHERE と射影の両方から必要なカラムを集め、位置を詰め直す
        let result = optimize(&plan("SELECT value FROM events WHERE id > 1"));
        assert_eq!(scan_columns(&result.plan), &[0, 2], "id と value を読む");
        match &result.plan {
            LogicalPlan::Project {
                input, expressions, ..
            } => {
                assert_eq!(
                    expressions[0],
                    BoundExpr::Column {
                        index: 1,
                        data_type: Type::Int32
                    },
                    "value は 2 番目になる"
                );
                match &**input {
                    LogicalPlan::Filter { predicate, .. } => match predicate {
                        BoundExpr::Binary { left, .. } => {
                            assert_eq!(
                                **left,
                                BoundExpr::Column {
                                    index: 0,
                                    data_type: Type::Int64
                                },
                                "id は 1 番目になる"
                            );
                        }
                        other => panic!("Binary ではない: {other:?}"),
                    },
                    other => panic!("Filter ではない: {other:?}"),
                }
            }
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn prunes_aggregate_arguments_and_group_keys() {
        // 集計の引数と GROUP BY のキーだけを読む
        let result = optimize(&plan("SELECT kind, count(*) FROM events GROUP BY kind"));
        assert_eq!(scan_columns(&result.plan), &[1], "kind だけを読む");
        match &result.plan {
            LogicalPlan::Project { input, .. } => match &**input {
                LogicalPlan::Aggregate {
                    group_by,
                    aggregates,
                    ..
                } => {
                    assert_eq!(
                        group_by[0],
                        BoundExpr::Column {
                            index: 0,
                            data_type: Type::Varchar
                        },
                        "GROUP BY の位置を詰め直す"
                    );
                    assert!(aggregates[0].argument.is_none(), "count(*) は引数なし");
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }

        let result = optimize(&plan("SELECT count(value) FROM events"));
        assert_eq!(scan_columns(&result.plan), &[2], "value だけを読む");
        match &result.plan {
            LogicalPlan::Project { input, .. } => match &**input {
                LogicalPlan::Aggregate { aggregates, .. } => {
                    assert_eq!(
                        aggregates[0].argument,
                        Some(BoundExpr::Column {
                            index: 0,
                            data_type: Type::Int32
                        }),
                        "集計の引数を詰め直す"
                    );
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn keeps_hidden_order_columns() {
        // ORDER BY の隠しカラムも読む
        let result = optimize(&plan("SELECT kind FROM events ORDER BY id"));
        assert_eq!(scan_columns(&result.plan), &[0, 1], "id と kind を読む");
        match &result.plan {
            LogicalPlan::Sort { keys, input } => {
                assert_eq!(keys[0].column_index, 1, "隠しカラムを参照する");
                match &**input {
                    LogicalPlan::Project { expressions, .. } => {
                        assert_eq!(
                            expressions[0],
                            BoundExpr::Column {
                                index: 1,
                                data_type: Type::Varchar
                            },
                            "kind の位置"
                        );
                        assert_eq!(
                            expressions[1],
                            BoundExpr::Column {
                                index: 0,
                                data_type: Type::Int64
                            },
                            "id の位置"
                        );
                    }
                    other => panic!("Project ではない: {other:?}"),
                }
            }
            other => panic!("Sort ではない: {other:?}"),
        }
    }

    #[test]
    fn keeps_having_and_aggregate_output_positions() {
        // 集計より上の式は集計の出力を参照するため、位置を変えない
        let result = optimize(&plan(
            "SELECT id, sum(value) FROM events GROUP BY id HAVING sum(value) > 1",
        ));
        assert_eq!(scan_columns(&result.plan), &[0, 2], "id と value を読む");
        match &result.plan {
            LogicalPlan::Project { input, .. } => match &**input {
                LogicalPlan::Having { predicate, input } => {
                    match predicate {
                        BoundExpr::Binary { left, .. } => {
                            assert!(
                                matches!(**left, BoundExpr::Column { index: 1, .. }),
                                "sum(value) の集計出力を参照する"
                            );
                        }
                        other => panic!("Binary ではない: {other:?}"),
                    }
                    match &**input {
                        LogicalPlan::Aggregate { group_by, .. } => {
                            assert_eq!(
                                group_by[0],
                                BoundExpr::Column {
                                    index: 0,
                                    data_type: Type::Int64
                                },
                                "GROUP BY の id"
                            );
                        }
                        other => panic!("Aggregate ではない: {other:?}"),
                    }
                }
                other => panic!("Having ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn optimize_is_idempotent() {
        // 2 回呼んでも結果が変わらない
        let original = plan("SELECT value FROM events WHERE id > 1 ORDER BY id");
        let once = optimize(&original);
        let twice = optimize(&once);
        assert_eq!(once, twice, "繰り返しても同じ");
    }

    #[test]
    fn count_star_needs_no_columns() {
        // count(*) はカラムを読まない
        let result = optimize(&plan("SELECT count(*) FROM events"));
        assert_eq!(scan_columns(&result.plan), &[], "カラムを読まない");
    }
}
