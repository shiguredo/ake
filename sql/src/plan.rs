//! 束縛済みの式と論理プラン。

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use crate::aggregate::AggregateFunction;
use crate::ast::WindowFunction;
use crate::operator::{BinaryOp, UnaryOp};
use crate::span::Span;
use crate::types::Type;
use crate::value::Value;

/// 束縛済みの式。
#[derive(Debug, Clone, PartialEq)]
pub enum BoundExpr {
    /// 入力のカラム参照。
    Column {
        /// 入力の中での位置。
        index: usize,
        /// カラムの型。
        data_type: Type,
    },
    /// リテラル。
    Literal {
        /// 値。
        value: Value,
    },
    /// 型変換。
    Cast {
        /// 変換する式。
        expr: Box<BoundExpr>,
        /// 変換先の型。
        to: Type,
    },
    /// 二項演算。
    Binary {
        /// 演算子。
        op: BinaryOp,
        /// 左のオペランド。
        left: Box<BoundExpr>,
        /// 右のオペランド。
        right: Box<BoundExpr>,
        /// 結果の型。
        result: Type,
    },
    /// 単項演算。
    Unary {
        /// 演算子。
        op: UnaryOp,
        /// オペランド。
        expr: Box<BoundExpr>,
        /// 結果の型。
        result: Type,
    },
    /// NULL かどうかの判定。
    IsNull {
        /// 判定する式。
        expr: Box<BoundExpr>,
        /// NOT が付いたかどうか。
        negated: bool,
    },
    /// IN の判定。
    InList {
        /// 判定する式。
        expr: Box<BoundExpr>,
        /// 値の一覧。
        list: Vec<BoundExpr>,
        /// NOT が付いたかどうか。
        negated: bool,
    },
    /// BETWEEN の判定。
    Between {
        /// 判定する式。
        expr: Box<BoundExpr>,
        /// 下限。
        low: Box<BoundExpr>,
        /// 上限。
        high: Box<BoundExpr>,
        /// NOT が付いたかどうか。
        negated: bool,
    },
    /// 集計関数の呼び出し。
    ///
    /// binder の途中でだけ現れる。集計の計画を組み立てた後は、集計結果の
    /// カラム参照に置き換える。
    Aggregate {
        /// 集計の一覧の中での位置。
        index: usize,
        /// 集計関数。
        function: AggregateFunction,
        /// 引数。`count(*)` の場合は `None`。
        argument: Option<Box<BoundExpr>>,
        /// 結果の型。
        data_type: Type,
    },
    /// スカラーサブクエリ。
    Subquery {
        /// サブクエリのプラン。
        plan: Box<QueryPlan>,
        /// 結果の型。
        data_type: Type,
        /// 式の範囲。
        span: Span,
    },
    /// IN のサブクエリ。
    InSubquery {
        /// 左の式。
        expr: Box<BoundExpr>,
        /// サブクエリのプラン。
        plan: Box<QueryPlan>,
        /// NOT が付いたかどうか。
        negated: bool,
        /// 式の範囲。
        span: Span,
    },
    /// EXISTS のサブクエリ。
    Exists {
        /// サブクエリのプラン。
        plan: Box<QueryPlan>,
        /// 式の範囲。
        span: Span,
    },
    /// ウィンドウ関数の結果の参照。
    ///
    /// binder の途中でだけ現れる。ウィンドウの計画を組み立てた後は、
    /// ウィンドウが出力するカラム参照に置き換える。
    Window {
        /// ウィンドウの一覧の中での位置。
        index: usize,
        /// 結果の型。
        data_type: Type,
    },
}

impl BoundExpr {
    /// 式の型を返す。
    pub fn data_type(&self) -> Type {
        match self {
            Self::Column { data_type, .. }
            | Self::Binary {
                result: data_type, ..
            }
            | Self::Unary {
                result: data_type, ..
            }
            | Self::Aggregate { data_type, .. } => *data_type,
            Self::Literal { value } => value.data_type(),
            Self::Cast { to, .. } => *to,
            Self::Subquery { data_type, .. } => *data_type,
            Self::IsNull { .. }
            | Self::InList { .. }
            | Self::Between { .. }
            | Self::InSubquery { .. }
            | Self::Exists { .. } => Type::Boolean,
            Self::Window { data_type, .. } => *data_type,
        }
    }
}

/// 集計の呼び出し。
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateCall {
    /// 集計関数。
    pub function: AggregateFunction,
    /// 引数。`count(*)` の場合は `None`。
    pub argument: Option<BoundExpr>,
    /// 結果の型。
    pub data_type: Type,
}

/// ウィンドウ関数の呼び出し。
#[derive(Debug, Clone, PartialEq)]
pub struct WindowCall {
    /// 関数。
    pub function: WindowFunction,
    /// 引数。lag と lead では、1 つ目が値で、2 つ目があれば既定値である。
    pub arguments: Vec<BoundExpr>,
    /// PARTITION BY の式。
    pub partition_by: Vec<BoundExpr>,
    /// ORDER BY の並び。
    pub order_by: Vec<WindowOrder>,
    /// 結果の型。
    pub data_type: Type,
    /// lag と lead のオフセット。
    pub offset: Option<usize>,
}

/// ウィンドウの ORDER BY の要素。
#[derive(Debug, Clone, PartialEq)]
pub struct WindowOrder {
    /// 並び替える式。
    pub expr: BoundExpr,
    /// 降順かどうか。
    pub descending: bool,
    /// NULL を先にするかどうか。
    pub nulls_first: bool,
}

/// 並び替えのキー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortKey {
    /// Project の出力の中でのカラム位置。
    pub column_index: usize,
    /// 降順かどうか。
    pub descending: bool,
    /// NULL を先にするかどうか。
    pub nulls_first: bool,
}

/// 論理プラン。
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalPlan {
    /// テーブルのスキャン。
    Scan {
        /// テーブル名。
        table: String,
        /// 読むカラムの位置。
        columns: Vec<usize>,
        /// ファイルの枝刈りに使う条件。スキャンの出力カラムを参照する。
        ///
        /// 実行時には使わない。スキャン層が統計情報から読むファイルを絞るときに使う。
        predicate: Option<BoundExpr>,
    },
    /// 2 つの入力を結合する。
    Join {
        /// 左の入力。
        left: Box<LogicalPlan>,
        /// 右の入力。
        right: Box<LogicalPlan>,
        /// 結合の種類。
        join_type: JoinType,
        /// 結合の条件。CROSS JOIN では `None`。
        condition: Option<BoundExpr>,
    },
    /// 2 つの入力を集合演算でまとめる。
    SetOperation {
        /// 左の入力。
        left: Box<LogicalPlan>,
        /// 右の入力。
        right: Box<LogicalPlan>,
        /// 演算の種類。
        operator: SetOperator,
        /// ALL を指定したかどうか。
        all: bool,
    },
    /// 派生テーブル。内側のプランの結果をそのまま出力する。
    Subquery {
        /// 内側のプラン。
        input: Box<LogicalPlan>,
    },
    /// ウィンドウ関数を計算し、入力のカラムの後ろに結果を追加する。
    Window {
        /// 入力。
        input: Box<LogicalPlan>,
        /// ウィンドウ関数の一覧。
        windows: Vec<WindowCall>,
    },
    /// WHERE のフィルタ。
    Filter {
        /// 入力。
        input: Box<LogicalPlan>,
        /// 条件。
        predicate: BoundExpr,
    },
    /// GROUP BY と集計。
    Aggregate {
        /// 入力。
        input: Box<LogicalPlan>,
        /// グループ化の式。
        group_by: Vec<BoundExpr>,
        /// 集計の一覧。
        aggregates: Vec<AggregateCall>,
    },
    /// HAVING のフィルタ。
    Having {
        /// 入力。
        input: Box<LogicalPlan>,
        /// 条件。
        predicate: BoundExpr,
    },
    /// 射影。
    Project {
        /// 入力。
        input: Box<LogicalPlan>,
        /// 出力する式。先頭の `visible` 個が利用者に見える。
        expressions: Vec<BoundExpr>,
        /// 利用者に見えるカラムの数。
        visible: usize,
    },
    /// DISTINCT。
    Distinct {
        /// 入力。
        input: Box<LogicalPlan>,
    },
    /// 並び替え。
    Sort {
        /// 入力。
        input: Box<LogicalPlan>,
        /// 並び替えのキー。
        keys: Vec<SortKey>,
    },
    /// LIMIT と OFFSET。
    Limit {
        /// 入力。
        input: Box<LogicalPlan>,
        /// 行数の上限。
        limit: Option<usize>,
        /// 読み飛ばす行数。
        offset: usize,
    },
}

/// 結合の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    /// INNER JOIN。
    Inner,
    /// LEFT JOIN。
    Left,
    /// RIGHT JOIN。
    Right,
    /// FULL JOIN。
    Full,
    /// CROSS JOIN。
    Cross,
}

/// 集合演算の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOperator {
    /// UNION。
    Union,
    /// INTERSECT。
    Intersect,
    /// EXCEPT。
    Except,
}

/// 結果のカラム。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputColumn {
    /// カラム名。
    pub name: String,
    /// カラムの型。
    pub data_type: Type,
}

/// 束縛済みのクエリ。
#[derive(Debug, Clone, PartialEq)]
pub struct QueryPlan {
    /// 実行する論理プラン。
    pub plan: LogicalPlan,
    /// 結果のカラム。
    pub output_columns: Vec<OutputColumn>,
}

/// プランの中の式に含まれるサブクエリのプランをすべて集める。
///
/// サブクエリの中にさらにサブクエリがある場合も含める。
pub fn collect_subquery_plans<'a>(plan: &'a LogicalPlan, plans: &mut Vec<&'a QueryPlan>) {
    match plan {
        LogicalPlan::Scan { .. } => {}
        LogicalPlan::Join {
            left,
            right,
            condition,
            ..
        } => {
            collect_subquery_plans(left, plans);
            collect_subquery_plans(right, plans);
            if let Some(condition) = condition {
                collect_expr_subquery_plans(condition, plans);
            }
        }
        LogicalPlan::SetOperation { left, right, .. } => {
            collect_subquery_plans(left, plans);
            collect_subquery_plans(right, plans);
        }
        LogicalPlan::Subquery { input } => collect_subquery_plans(input, plans),
        LogicalPlan::Window { input, windows } => {
            collect_subquery_plans(input, plans);
            for window in windows {
                for expr in &window.arguments {
                    collect_expr_subquery_plans(expr, plans);
                }
                for expr in &window.partition_by {
                    collect_expr_subquery_plans(expr, plans);
                }
                for order in &window.order_by {
                    collect_expr_subquery_plans(&order.expr, plans);
                }
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            collect_subquery_plans(input, plans);
            collect_expr_subquery_plans(predicate, plans);
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            collect_subquery_plans(input, plans);
            for expr in group_by {
                collect_expr_subquery_plans(expr, plans);
            }
            for aggregate in aggregates {
                if let Some(argument) = &aggregate.argument {
                    collect_expr_subquery_plans(argument, plans);
                }
            }
        }
        LogicalPlan::Having { input, predicate } => {
            collect_subquery_plans(input, plans);
            collect_expr_subquery_plans(predicate, plans);
        }
        LogicalPlan::Project {
            input, expressions, ..
        } => {
            collect_subquery_plans(input, plans);
            for expr in expressions {
                collect_expr_subquery_plans(expr, plans);
            }
        }
        LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => collect_subquery_plans(input, plans),
    }
}

/// 式に含まれるサブクエリのプランを集める。
fn collect_expr_subquery_plans<'a>(expr: &'a BoundExpr, plans: &mut Vec<&'a QueryPlan>) {
    match expr {
        BoundExpr::Subquery { plan, .. } | BoundExpr::Exists { plan, .. } => {
            plans.push(plan);
            collect_subquery_plans(&plan.plan, plans);
        }
        BoundExpr::InSubquery { expr, plan, .. } => {
            collect_expr_subquery_plans(expr, plans);
            plans.push(plan);
            collect_subquery_plans(&plan.plan, plans);
        }
        BoundExpr::Column { .. } | BoundExpr::Literal { .. } | BoundExpr::Window { .. } => {}
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => collect_expr_subquery_plans(expr, plans),
        BoundExpr::Binary { left, right, .. } => {
            collect_expr_subquery_plans(left, plans);
            collect_expr_subquery_plans(right, plans);
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr_subquery_plans(expr, plans);
            for item in list {
                collect_expr_subquery_plans(item, plans);
            }
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            collect_expr_subquery_plans(expr, plans);
            collect_expr_subquery_plans(low, plans);
            collect_expr_subquery_plans(high, plans);
        }
        BoundExpr::Aggregate { argument, .. } => {
            if let Some(argument) = argument {
                collect_expr_subquery_plans(argument, plans);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::BoundExpr;
    use crate::types::Type;
    use crate::value::Value;

    #[test]
    fn bound_expr_reports_its_type() {
        // 束縛済みの式が自分の型を返す
        let column = BoundExpr::Column {
            index: 0,
            data_type: Type::Int64,
        };
        assert_eq!(column.data_type(), Type::Int64, "カラムの型");
        let literal = BoundExpr::Literal {
            value: Value::Boolean(true),
        };
        assert_eq!(literal.data_type(), Type::Boolean, "リテラルの型");
        let cast = BoundExpr::Cast {
            expr: alloc::boxed::Box::new(column),
            to: Type::Float64,
        };
        assert_eq!(cast.data_type(), Type::Float64, "変換後の型");
    }
}
