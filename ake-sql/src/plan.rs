//! 束縛済みの式と論理プラン。

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use crate::aggregate::AggregateFunction;
use crate::ast::{WindowFrame, WindowFunction};
use crate::function::ScalarFunction;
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
    /// 外側の問い合わせのカラム参照。
    OuterColumn {
        /// 外側の深さ。0 が直近の外側である。
        level: usize,
        /// 外側の行の中での位置。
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
        /// 変換できない値を NULL にするかどうか。
        try_cast: bool,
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
        /// 引数。`count(*)` の場合は空。
        arguments: Vec<BoundExpr>,
        /// 重複を除いて集計するかどうか。
        distinct: bool,
        /// 集計する行の条件。
        filter: Option<Box<BoundExpr>>,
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
    /// CASE 式。
    Case {
        /// 条件と結果の組。
        branches: Vec<(BoundExpr, BoundExpr)>,
        /// ELSE の結果。
        else_expr: Option<Box<BoundExpr>>,
        /// 結果の型。
        data_type: Type,
    },
    /// COALESCE 式。
    Coalesce {
        /// 引数。
        arguments: Vec<BoundExpr>,
        /// 結果の型。
        data_type: Type,
    },
    /// スカラー関数の呼び出し。
    Function {
        /// 関数。
        function: ScalarFunction,
        /// 引数。
        arguments: Vec<BoundExpr>,
        /// 結果の型。
        data_type: Type,
    },
    /// パターン一致。
    Like {
        /// 判定する式。
        expr: Box<BoundExpr>,
        /// パターン。
        pattern: Box<BoundExpr>,
        /// NOT が付いたかどうか。
        negated: bool,
        /// 大文字小文字を無視するかどうか。
        case_insensitive: bool,
    },
}

impl BoundExpr {
    /// 式の型を返す。
    pub fn data_type(&self) -> Type {
        match self {
            Self::Column { data_type, .. }
            | Self::OuterColumn { data_type, .. }
            | Self::Binary {
                result: data_type, ..
            }
            | Self::Unary {
                result: data_type, ..
            }
            | Self::Aggregate { data_type, .. } => *data_type,
            Self::Case { data_type, .. }
            | Self::Coalesce { data_type, .. }
            | Self::Function { data_type, .. } => *data_type,
            Self::Literal { value } => value.data_type(),
            Self::Cast { to, .. } => *to,
            Self::Subquery { data_type, .. } => *data_type,
            Self::IsNull { .. }
            | Self::InList { .. }
            | Self::Between { .. }
            | Self::InSubquery { .. }
            | Self::Exists { .. } => Type::Boolean,
            Self::Like { .. } => Type::Boolean,
            Self::Window { data_type, .. } => *data_type,
        }
    }
}

/// 式のカラム位置を、指定した関数で写す。
///
/// サブクエリのプランは複製するだけで、中をたどらない。
pub(crate) fn map_expr_columns<F: Fn(usize) -> usize>(expr: &BoundExpr, map: &F) -> BoundExpr {
    match expr {
        BoundExpr::Column { index, data_type } => BoundExpr::Column {
            index: map(*index),
            data_type: *data_type,
        },
        BoundExpr::OuterColumn {
            level,
            index,
            data_type,
        } => BoundExpr::OuterColumn {
            level: *level,
            index: *index,
            data_type: *data_type,
        },
        BoundExpr::Literal { value } => BoundExpr::Literal {
            value: value.clone(),
        },
        BoundExpr::Cast { expr, to, try_cast } => BoundExpr::Cast {
            expr: Box::new(map_expr_columns(expr, map)),
            to: *to,
            try_cast: *try_cast,
        },
        BoundExpr::Binary {
            op,
            left,
            right,
            result,
        } => BoundExpr::Binary {
            op: *op,
            left: Box::new(map_expr_columns(left, map)),
            right: Box::new(map_expr_columns(right, map)),
            result: *result,
        },
        BoundExpr::Unary { op, expr, result } => BoundExpr::Unary {
            op: *op,
            expr: Box::new(map_expr_columns(expr, map)),
            result: *result,
        },
        BoundExpr::IsNull { expr, negated } => BoundExpr::IsNull {
            expr: Box::new(map_expr_columns(expr, map)),
            negated: *negated,
        },
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => BoundExpr::InList {
            expr: Box::new(map_expr_columns(expr, map)),
            list: list
                .iter()
                .map(|item| map_expr_columns(item, map))
                .collect(),
            negated: *negated,
        },
        BoundExpr::Between {
            expr,
            low,
            high,
            negated,
        } => BoundExpr::Between {
            expr: Box::new(map_expr_columns(expr, map)),
            low: Box::new(map_expr_columns(low, map)),
            high: Box::new(map_expr_columns(high, map)),
            negated: *negated,
        },
        BoundExpr::Aggregate {
            index,
            function,
            arguments,
            distinct,
            filter,
            data_type,
        } => BoundExpr::Aggregate {
            index: *index,
            function: *function,
            arguments: arguments
                .iter()
                .map(|argument| map_expr_columns(argument, map))
                .collect(),
            distinct: *distinct,
            filter: filter
                .as_ref()
                .map(|filter| Box::new(map_expr_columns(filter, map))),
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
            expr: Box::new(map_expr_columns(expr, map)),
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
        BoundExpr::Case {
            branches,
            else_expr,
            data_type,
        } => BoundExpr::Case {
            branches: branches
                .iter()
                .map(|(condition, result)| {
                    (
                        map_expr_columns(condition, map),
                        map_expr_columns(result, map),
                    )
                })
                .collect(),
            else_expr: else_expr
                .as_ref()
                .map(|else_expr| Box::new(map_expr_columns(else_expr, map))),
            data_type: *data_type,
        },
        BoundExpr::Coalesce {
            arguments,
            data_type,
        } => BoundExpr::Coalesce {
            arguments: arguments
                .iter()
                .map(|argument| map_expr_columns(argument, map))
                .collect(),
            data_type: *data_type,
        },
        BoundExpr::Function {
            function,
            arguments,
            data_type,
        } => BoundExpr::Function {
            function: *function,
            arguments: arguments
                .iter()
                .map(|argument| map_expr_columns(argument, map))
                .collect(),
            data_type: *data_type,
        },
        BoundExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => BoundExpr::Like {
            expr: Box::new(map_expr_columns(expr, map)),
            pattern: Box::new(map_expr_columns(pattern, map)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
    }
}

/// 集計の呼び出し。
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateCall {
    /// 集計関数。
    pub function: AggregateFunction,
    /// 引数。`count(*)` の場合は空。
    pub arguments: Vec<BoundExpr>,
    /// 重複を除いて集計するかどうか。
    pub distinct: bool,
    /// 集計する行の条件。
    pub filter: Option<Box<BoundExpr>>,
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
    /// フレームの指定。`None` の場合は既定のフレームを使う。
    pub frame: Option<Box<WindowFrame>>,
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
        /// このスキャンが読む行数の上限。
        ///
        /// 並び替えや集計、フィルタがない経路で `LIMIT` と `OFFSET` から決まる。
        /// スキャン層が読むファイルを絞るときに使う。実行時には使わない。
        row_limit: Option<usize>,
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
        /// 重複の判定に使う入力カラムの位置。
        ///
        /// `None` の場合はすべてのカラムで重複を判定する通常の DISTINCT である。
        /// `Some` の場合は指定したカラムだけで重複を判定し、入力のカラムはそのまま
        /// 出力する。
        keys: Option<Vec<usize>>,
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
                for argument in &aggregate.arguments {
                    collect_expr_subquery_plans(argument, plans);
                }
                if let Some(filter) = &aggregate.filter {
                    collect_expr_subquery_plans(filter, plans);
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
        LogicalPlan::Distinct { input, .. }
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
        BoundExpr::Column { .. }
        | BoundExpr::OuterColumn { .. }
        | BoundExpr::Literal { .. }
        | BoundExpr::Window { .. } => {}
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
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            for argument in arguments {
                collect_expr_subquery_plans(argument, plans);
            }
            if let Some(filter) = filter {
                collect_expr_subquery_plans(filter, plans);
            }
        }
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            for (condition, result) in branches {
                collect_expr_subquery_plans(condition, plans);
                collect_expr_subquery_plans(result, plans);
            }
            if let Some(else_expr) = else_expr {
                collect_expr_subquery_plans(else_expr, plans);
            }
        }
        BoundExpr::Coalesce { arguments, .. } => {
            for argument in arguments {
                collect_expr_subquery_plans(argument, plans);
            }
        }
        BoundExpr::Function { arguments, .. } => {
            for argument in arguments {
                collect_expr_subquery_plans(argument, plans);
            }
        }
        BoundExpr::Like { expr, pattern, .. } => {
            collect_expr_subquery_plans(expr, plans);
            collect_expr_subquery_plans(pattern, plans);
        }
    }
}

/// プランが外側の行のカラムを参照するかどうかを返す。
pub fn plan_contains_outer_column(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Scan { predicate, .. } => {
            predicate.as_ref().is_some_and(expr_contains_outer_column)
        }
        LogicalPlan::Join {
            left,
            right,
            condition,
            ..
        } => {
            plan_contains_outer_column(left)
                || plan_contains_outer_column(right)
                || condition.as_ref().is_some_and(expr_contains_outer_column)
        }
        LogicalPlan::SetOperation { left, right, .. } => {
            plan_contains_outer_column(left) || plan_contains_outer_column(right)
        }
        LogicalPlan::Subquery { input } => plan_contains_outer_column(input),
        LogicalPlan::Window { input, windows } => {
            plan_contains_outer_column(input)
                || windows.iter().any(|call| {
                    call.arguments.iter().any(expr_contains_outer_column)
                        || call.partition_by.iter().any(expr_contains_outer_column)
                        || call
                            .order_by
                            .iter()
                            .any(|order| expr_contains_outer_column(&order.expr))
                })
        }
        LogicalPlan::Filter { input, predicate } => {
            plan_contains_outer_column(input) || expr_contains_outer_column(predicate)
        }
        LogicalPlan::Aggregate {
            input,
            group_by,
            aggregates,
        } => {
            plan_contains_outer_column(input)
                || group_by.iter().any(expr_contains_outer_column)
                || aggregates.iter().any(|aggregate| {
                    aggregate.arguments.iter().any(expr_contains_outer_column)
                        || aggregate
                            .filter
                            .as_deref()
                            .is_some_and(expr_contains_outer_column)
                })
        }
        LogicalPlan::Having { input, predicate } => {
            plan_contains_outer_column(input) || expr_contains_outer_column(predicate)
        }
        LogicalPlan::Project {
            input, expressions, ..
        } => {
            plan_contains_outer_column(input) || expressions.iter().any(expr_contains_outer_column)
        }
        LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => plan_contains_outer_column(input),
    }
}

/// 式が外側の行のカラムを参照するかどうかを返す。
fn expr_contains_outer_column(expr: &BoundExpr) -> bool {
    match expr {
        BoundExpr::OuterColumn { .. } => true,
        BoundExpr::Column { .. } | BoundExpr::Literal { .. } | BoundExpr::Window { .. } => false,
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => expr_contains_outer_column(expr),
        BoundExpr::Binary { left, right, .. } => {
            expr_contains_outer_column(left) || expr_contains_outer_column(right)
        }
        BoundExpr::InList { expr, list, .. } => {
            expr_contains_outer_column(expr) || list.iter().any(expr_contains_outer_column)
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            expr_contains_outer_column(expr)
                || expr_contains_outer_column(low)
                || expr_contains_outer_column(high)
        }
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            arguments.iter().any(expr_contains_outer_column)
                || filter.as_deref().is_some_and(expr_contains_outer_column)
        }
        BoundExpr::Subquery { plan, .. } | BoundExpr::Exists { plan, .. } => {
            plan_contains_outer_column(&plan.plan)
        }
        BoundExpr::InSubquery { expr, plan, .. } => {
            expr_contains_outer_column(expr) || plan_contains_outer_column(&plan.plan)
        }
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            branches.iter().any(|(condition, result)| {
                expr_contains_outer_column(condition) || expr_contains_outer_column(result)
            }) || else_expr.as_deref().is_some_and(expr_contains_outer_column)
        }
        BoundExpr::Coalesce { arguments, .. } => arguments.iter().any(expr_contains_outer_column),
        BoundExpr::Function { arguments, .. } => arguments.iter().any(expr_contains_outer_column),
        BoundExpr::Like { expr, pattern, .. } => {
            expr_contains_outer_column(expr) || expr_contains_outer_column(pattern)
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
            try_cast: false,
        };
        assert_eq!(cast.data_type(), Type::Float64, "変換後の型");
    }
}
