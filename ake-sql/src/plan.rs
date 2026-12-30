//! 束縛済みの式と論理プラン。

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use crate::aggregate::AggregateFunction;
use crate::ast::{WindowFrame, WindowFunction};
use crate::function::ScalarFunction;
use crate::operator::{BinaryOp, UnaryOp};
use crate::span::Span;
use crate::types::{ListElement, Type};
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
    /// リストのリテラル。
    List {
        /// 要素の式。
        elements: Vec<BoundExpr>,
        /// 要素型。
        element_type: ListElement,
        /// 結果の型。
        data_type: Type,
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
            Self::List { data_type, .. } => *data_type,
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
        BoundExpr::List {
            elements,
            element_type,
            data_type,
        } => BoundExpr::List {
            elements: elements
                .iter()
                .map(|element| map_expr_columns(element, map))
                .collect(),
            element_type: *element_type,
            data_type: *data_type,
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

/// 結合の側。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinSide {
    /// 左側。
    Left,
    /// 右側。
    Right,
}

/// 式が参照するカラムが、左側だけか右側だけかを返す。
///
/// カラムを 1 つも参照しない式と、左右両方を参照する式は `None` を返す。
pub(crate) fn expr_side(expr: &BoundExpr, left_len: usize) -> Option<JoinSide> {
    let mut seen_left = false;
    let mut seen_right = false;
    if !collect_expr_side(expr, left_len, &mut seen_left, &mut seen_right) {
        return None;
    }
    match (seen_left, seen_right) {
        (true, false) => Some(JoinSide::Left),
        (false, true) => Some(JoinSide::Right),
        _ => None,
    }
}

/// 式が参照するカラムを、左右に分けて記録する。
///
/// サブクエリやウィンドウなど、結合のキーに使えない式を含む場合は `false` を返す。
fn collect_expr_side(
    expr: &BoundExpr,
    left_len: usize,
    seen_left: &mut bool,
    seen_right: &mut bool,
) -> bool {
    match expr {
        BoundExpr::Column { index, .. } => {
            if *index < left_len {
                *seen_left = true;
            } else {
                *seen_right = true;
            }
            true
        }
        BoundExpr::Literal { .. } => true,
        BoundExpr::List { elements, .. } => elements
            .iter()
            .all(|element| collect_expr_side(element, left_len, seen_left, seen_right)),
        BoundExpr::Cast { expr, .. } | BoundExpr::Unary { expr, .. } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
        }
        BoundExpr::IsNull { expr, .. } => collect_expr_side(expr, left_len, seen_left, seen_right),
        BoundExpr::Binary { left, right, .. } => {
            collect_expr_side(left, left_len, seen_left, seen_right)
                && collect_expr_side(right, left_len, seen_left, seen_right)
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
                && list
                    .iter()
                    .all(|item| collect_expr_side(item, left_len, seen_left, seen_right))
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
                && collect_expr_side(low, left_len, seen_left, seen_right)
                && collect_expr_side(high, left_len, seen_left, seen_right)
        }
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            let mut valid = true;
            for argument in arguments {
                valid = collect_expr_side(argument, left_len, seen_left, seen_right) && valid;
            }
            if let Some(filter) = filter {
                valid = collect_expr_side(filter, left_len, seen_left, seen_right) && valid;
            }
            valid
        }
        BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } => true,
        BoundExpr::InSubquery { expr, .. } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
        }
        BoundExpr::Window { .. } | BoundExpr::OuterColumn { .. } => true,
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            let mut valid = true;
            for (condition, result) in branches {
                valid = collect_expr_side(condition, left_len, seen_left, seen_right)
                    && collect_expr_side(result, left_len, seen_left, seen_right)
                    && valid;
            }
            if let Some(else_expr) = else_expr {
                valid = collect_expr_side(else_expr, left_len, seen_left, seen_right) && valid;
            }
            valid
        }
        BoundExpr::Coalesce { arguments, .. } => {
            let mut valid = true;
            for argument in arguments {
                valid = collect_expr_side(argument, left_len, seen_left, seen_right) && valid;
            }
            valid
        }
        BoundExpr::Function { arguments, .. } => {
            let mut valid = true;
            for argument in arguments {
                valid = collect_expr_side(argument, left_len, seen_left, seen_right) && valid;
            }
            valid
        }
        BoundExpr::Like { expr, pattern, .. } => {
            collect_expr_side(expr, left_len, seen_left, seen_right)
                && collect_expr_side(pattern, left_len, seen_left, seen_right)
        }
    }
}

/// ASOF JOIN の ON 条件から取り出したキー。
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AsofJoinKeys {
    /// 等値条件の左右の式。
    pub(crate) equalities: Vec<(BoundExpr, BoundExpr)>,
    /// 不等値条件の左右の式と演算子。左の式は左側、右の式は右側を参照する。
    pub(crate) inequality: (BoundExpr, BoundExpr, BinaryOp),
}

/// ASOF JOIN の ON 条件を解釈した結果のエラー。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AsofJoinConditionError {
    /// 不等号の条件がない。
    MissingInequality,
    /// 不等号の条件が 2 つ以上ある。
    MultipleInequalities,
    /// 等値と不等値以外の条件を含む。
    Unsupported,
}

impl AsofJoinConditionError {
    /// 利用者に見せる英語のメッセージを返す。
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::MissingInequality => "ASOF JOIN requires an inequality condition",
            Self::MultipleInequalities => "ASOF JOIN has multiple inequality conditions",
            Self::Unsupported => "unsupported ASOF JOIN condition",
        }
    }
}

/// ASOF JOIN の ON 条件を、等値条件と 1 つの不等値条件へ分解する。
///
/// 条件は `AND` で結ばれた、左右どちらか一方だけを参照する 2 つの式の比較でなければ
/// ならない。不等値条件はちょうど 1 つ必要で、等値条件は 0 個以上を許可する。右側の
/// 式のカラム位置は、右側の入力の中での位置へ写す。
pub(crate) fn asof_join_condition(
    condition: &BoundExpr,
    left_len: usize,
) -> Result<AsofJoinKeys, AsofJoinConditionError> {
    let mut conjuncts = Vec::new();
    collect_conjuncts(condition, &mut conjuncts);
    let mut equalities = Vec::new();
    let mut inequality = None;
    for conjunct in conjuncts {
        let BoundExpr::Binary {
            op, left, right, ..
        } = conjunct
        else {
            return Err(AsofJoinConditionError::Unsupported);
        };
        let normalized = match (expr_side(left, left_len), expr_side(right, left_len)) {
            (Some(JoinSide::Left), Some(JoinSide::Right)) => {
                Some((left.as_ref(), right.as_ref(), *op))
            }
            (Some(JoinSide::Right), Some(JoinSide::Left)) => {
                Some((right.as_ref(), left.as_ref(), reverse_comparison(*op)))
            }
            _ => None,
        };
        let Some((left_expr, right_expr, op)) = normalized else {
            return Err(AsofJoinConditionError::Unsupported);
        };
        match op {
            BinaryOp::Eq => {
                let right_expr = map_expr_columns(right_expr, &|index| index - left_len);
                equalities.push((left_expr.clone(), right_expr));
            }
            BinaryOp::Lt | BinaryOp::Lte | BinaryOp::Gt | BinaryOp::Gte => {
                if inequality.is_some() {
                    return Err(AsofJoinConditionError::MultipleInequalities);
                }
                let right_expr = map_expr_columns(right_expr, &|index| index - left_len);
                inequality = Some((left_expr.clone(), right_expr, op));
            }
            _ => return Err(AsofJoinConditionError::Unsupported),
        }
    }
    let inequality = inequality.ok_or(AsofJoinConditionError::MissingInequality)?;
    Ok(AsofJoinKeys {
        equalities,
        inequality,
    })
}

/// `AND` で結ばれた条件を、演算子の一覧へ分解する。
fn collect_conjuncts<'a>(expr: &'a BoundExpr, out: &mut Vec<&'a BoundExpr>) {
    if let BoundExpr::Binary {
        op: BinaryOp::And,
        left,
        right,
        ..
    } = expr
    {
        collect_conjuncts(left, out);
        collect_conjuncts(right, out);
    } else {
        out.push(expr);
    }
}

/// 比較の左右を入れ替えたときの演算子を返す。
fn reverse_comparison(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::Lte => BinaryOp::Gte,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::Gte => BinaryOp::Lte,
        other => other,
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
    /// テーブルを読まない行の入力。
    Values {
        /// 行の式。各行は同じ数の式を持つ。
        rows: Vec<Vec<BoundExpr>>,
        /// カラムの型。
        data_types: Vec<Type>,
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
    /// 入力の行ごとにリストの要素を展開する。
    ///
    /// 出力は入力のカラムの後ろに要素のカラムを 1 つ追加し、WITH ORDINALITY を
    /// 指定した場合はさらに 1 始まりの BIGINT のカラムを追加する。
    Unnest {
        /// 入力。
        input: Box<LogicalPlan>,
        /// 展開するリストの式。入力のカラムを参照する。
        expression: BoundExpr,
        /// 要素型。
        element_type: ListElement,
        /// WITH ORDINALITY を付けたかどうか。
        ordinality: bool,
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
    /// ASOF INNER JOIN。
    AsofInner,
    /// ASOF LEFT JOIN。
    AsofLeft,
}

impl JoinType {
    /// ASOF JOIN かどうかを返す。
    pub(crate) fn is_asof(self) -> bool {
        matches!(self, Self::AsofInner | Self::AsofLeft)
    }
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
        LogicalPlan::Values { rows, .. } => {
            for row in rows {
                for expr in row {
                    collect_expr_subquery_plans(expr, plans);
                }
            }
        }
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
        LogicalPlan::Unnest {
            input, expression, ..
        } => {
            collect_subquery_plans(input, plans);
            collect_expr_subquery_plans(expression, plans);
        }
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
        BoundExpr::List { elements, .. } => {
            for element in elements {
                collect_expr_subquery_plans(element, plans);
            }
        }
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
        LogicalPlan::Values { rows, .. } => rows
            .iter()
            .any(|row| row.iter().any(expr_contains_outer_column)),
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
        LogicalPlan::Unnest {
            input, expression, ..
        } => plan_contains_outer_column(input) || expr_contains_outer_column(expression),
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
        BoundExpr::List { elements, .. } => elements.iter().any(expr_contains_outer_column),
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
