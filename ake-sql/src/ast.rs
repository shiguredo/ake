//! SQL の構文木。
//!
//! パーサーが作り、binder が読む。型検査や名前解決は行わない。

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;

use crate::aggregate::AggregateFunction;
use crate::function::ScalarFunction;
use crate::literal::Literal;
use crate::operator::{BinaryOp, UnaryOp};
use crate::span::Span;
use crate::types::Type;

/// SQL の文。
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// SELECT 文。
    Select(SelectStatement),
}

/// SELECT 文。
#[derive(Debug, Clone, PartialEq)]
pub struct SelectStatement {
    /// DISTINCT を指定したかどうか。
    pub distinct: bool,
    /// DISTINCT ON の式。空でなければ DISTINCT ON である。
    pub distinct_on: Vec<Expr>,
    /// 選択リスト。
    pub select_list: Vec<SelectItem>,
    /// FROM のテーブル。
    pub from: TableFactor,
    /// FROM の結合。
    pub joins: Vec<Join>,
    /// WITH 句の CTE。
    pub ctes: Vec<Cte>,
    /// 同じ優先順位の集合演算。左から順に適用する。
    pub set_operations: Vec<SetOperation>,
    /// WHERE の条件。
    pub where_clause: Option<Expr>,
    /// GROUP BY の式。
    pub group_by: Vec<Expr>,
    /// GROUP BY ALL を指定したかどうか。
    pub group_by_all: bool,
    /// HAVING の条件。
    pub having: Option<Expr>,
    /// QUALIFY の条件。
    pub qualify: Option<Expr>,
    /// ORDER BY の並び。
    pub order_by: Vec<OrderByExpr>,
    /// ORDER BY ALL の指定。指定時は `order_by` が空になる。
    pub order_by_all: Option<OrderByAll>,
    /// LIMIT の式。
    pub limit: Option<Expr>,
    /// OFFSET の式。
    pub offset: Option<Expr>,
    /// 文全体の範囲。
    pub span: Span,
}

/// 集合演算。
#[derive(Debug, Clone, PartialEq)]
pub struct SetOperation {
    /// 演算の種類。
    pub operator: SetOperationKind,
    /// ALL を指定したかどうか。
    pub all: bool,
    /// 右側の SELECT。INTERSECT の連鎖など、より優先順位の高い演算を持つ。
    pub select: Box<SelectStatement>,
    /// 演算の範囲。
    pub span: Span,
}

/// 集合演算の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOperationKind {
    /// UNION。
    Union,
    /// INTERSECT。
    Intersect,
    /// EXCEPT。
    Except,
}

/// ウィンドウ関数。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFunction {
    /// row_number。
    RowNumber,
    /// rank。
    Rank,
    /// dense_rank。
    DenseRank,
    /// count(*)。
    CountStar,
    /// 集計関数をウィンドウ関数として使う。
    Aggregate(AggregateFunction),
    /// lag。
    Lag,
    /// lead。
    Lead,
    /// first_value。
    FirstValue,
    /// last_value。
    LastValue,
}

impl WindowFunction {
    /// 関数名からウィンドウ関数を返す。
    pub fn from_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("row_number") {
            Some(Self::RowNumber)
        } else if name.eq_ignore_ascii_case("rank") {
            Some(Self::Rank)
        } else if name.eq_ignore_ascii_case("dense_rank") {
            Some(Self::DenseRank)
        } else if name.eq_ignore_ascii_case("lag") {
            Some(Self::Lag)
        } else if name.eq_ignore_ascii_case("lead") {
            Some(Self::Lead)
        } else if name.eq_ignore_ascii_case("first_value") {
            Some(Self::FirstValue)
        } else if name.eq_ignore_ascii_case("last_value") {
            Some(Self::LastValue)
        } else {
            AggregateFunction::from_name(name).map(Self::Aggregate)
        }
    }

    /// 関数名を返す。
    pub fn name(self) -> &'static str {
        match self {
            Self::RowNumber => "row_number",
            Self::Rank => "rank",
            Self::DenseRank => "dense_rank",
            Self::CountStar => "count",
            Self::Aggregate(function) => function.name(),
            Self::Lag => "lag",
            Self::Lead => "lead",
            Self::FirstValue => "first_value",
            Self::LastValue => "last_value",
        }
    }
}

/// ウィンドウフレームの単位。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameUnits {
    /// 行数。
    Rows,
    /// 並び替えの値の範囲。
    Range,
    /// ピアグループの数。
    Groups,
}

/// ウィンドウフレームの端。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowFrameBound {
    /// パーティションの先頭。
    UnboundedPreceding,
    /// 現在行から指定した行数または値だけ前。
    Preceding(u64),
    /// 現在行。
    CurrentRow,
    /// 現在行から指定した行数または値だけ後。
    Following(u64),
    /// パーティションの末尾。
    UnboundedFollowing,
}

/// ウィンドウフレーム。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowFrame {
    /// フレームの単位。
    pub units: WindowFrameUnits,
    /// フレームの始まり。
    pub start: WindowFrameBound,
    /// フレームの終わり。
    pub end: WindowFrameBound,
}

/// CTE。
#[derive(Debug, Clone, PartialEq)]
pub struct Cte {
    /// CTE の名前。
    pub name: Ident,
    /// 出力カラムの別名。
    pub columns: Vec<Ident>,
    /// CTE の SELECT。
    pub select: Box<SelectStatement>,
    /// CTE の範囲。
    pub span: Span,
}

/// 選択リストの要素。
#[derive(Debug, Clone, PartialEq)]
pub struct SelectItem {
    /// 選択する式。
    pub expr: SelectExpr,
    /// 別名。
    pub alias: Option<Alias>,
    /// 要素の範囲。
    pub span: Span,
}

/// 選択リストの式。
#[derive(Debug, Clone, PartialEq)]
pub enum SelectExpr {
    /// すべてのカラム。
    Wildcard,
    /// テーブルのすべてのカラム。
    QualifiedWildcard(Ident),
    /// 通常の式。
    Expr(Expr),
}

/// FROM のテーブル参照。
#[derive(Debug, Clone, PartialEq)]
pub enum TableFactor {
    /// テーブル。
    Table(TableRef),
    /// FROM のない SELECT が使う 1 行の入力。
    SingleRow {
        /// 参照の範囲。
        span: Span,
    },
    /// VALUES の行。
    Values {
        /// 行の式。各行は同じ数の式を持つ。
        rows: Vec<Vec<Expr>>,
        /// テーブルの別名。
        alias: Option<Alias>,
        /// 出力カラムの別名。
        columns: Vec<Ident>,
        /// 参照の範囲。
        span: Span,
    },
    /// 派生テーブル。
    Subquery {
        /// 内側の SELECT。
        select: Box<SelectStatement>,
        /// 別名。
        alias: Option<Alias>,
        /// 参照の範囲。
        span: Span,
    },
    /// UNPIVOT の対象。
    ///
    /// 簡易 UNPIVOT 文を SELECT に変換するときに使う。出力は ON に指定しない
    /// カラム、NAME カラム、VALUE カラムの順になる。
    Unpivot {
        /// 展開する元のテーブル参照。
        source: Box<TableFactor>,
        /// 展開するカラムの名前。
        on: Vec<Ident>,
        /// NAME カラムの名前。
        name_column: Ident,
        /// VALUE カラムの名前。
        value_column: Ident,
        /// 参照の範囲。
        span: Span,
    },
    /// UNNEST の対象。
    ///
    /// 左側の入力の行ごとに、リストの要素を 1 行ずつ出力する。テーブル関数の
    /// `UNNEST` としてだけ使う。
    Unnest {
        /// 展開するリストの式。
        expression: Expr,
        /// テーブルの別名。
        alias: Option<Alias>,
        /// 出力カラムの別名。
        columns: Vec<Ident>,
        /// WITH ORDINALITY を付けたかどうか。
        with_ordinality: bool,
        /// 参照の範囲。
        span: Span,
    },
    /// PIVOT の対象。
    ///
    /// `ON` のカラムの値ごとに集計結果を列へ並べる。`IN` を明示した値だけを
    /// 対象にし、値の自動検出は行わない。
    Pivot {
        /// 集計する元のテーブル参照。
        source: Box<TableFactor>,
        /// ピボットするカラム。
        on: Ident,
        /// ピボットする値とその別名。
        values: Vec<PivotValue>,
        /// 集計の一覧。
        aggregates: Vec<PivotAggregate>,
        /// 明示した GROUP BY の式。空の場合は ON と集計で使わないカラムでグループ化する。
        group_by: Vec<Expr>,
        /// テーブルの別名。
        alias: Option<Alias>,
        /// 参照の範囲。
        span: Span,
    },
}

impl TableFactor {
    /// 別名を返す。
    pub fn alias(&self) -> Option<&Alias> {
        match self {
            Self::Table(table) => table.alias.as_ref(),
            Self::SingleRow { .. } => None,
            Self::Values { alias, .. } => alias.as_ref(),
            Self::Subquery { alias, .. } => alias.as_ref(),
            Self::Unpivot { .. } => None,
            Self::Unnest { alias, .. } => alias.as_ref(),
            Self::Pivot { alias, .. } => alias.as_ref(),
        }
    }

    /// 参照の範囲を返す。
    pub fn span(&self) -> Span {
        match self {
            Self::Table(table) => table.span,
            Self::SingleRow { span } => *span,
            Self::Values { span, .. } => *span,
            Self::Subquery { span, .. } => *span,
            Self::Unpivot { span, .. } => *span,
            Self::Unnest { span, .. } => *span,
            Self::Pivot { span, .. } => *span,
        }
    }
}

/// PIVOT の `IN` に並べる値。
#[derive(Debug, Clone, PartialEq)]
pub struct PivotValue {
    /// 値の式。定数として束縛する。
    pub expr: Expr,
    /// 出力カラム名の別名。
    pub alias: Option<Alias>,
    /// 値の範囲。
    pub span: Span,
}

/// PIVOT の集計。
#[derive(Debug, Clone, PartialEq)]
pub struct PivotAggregate {
    /// 集計関数の呼び出し。
    pub expr: Expr,
    /// 出力カラム名の別名。
    pub alias: Option<Alias>,
    /// 集計の範囲。
    pub span: Span,
}

/// FROM のテーブル。
#[derive(Debug, Clone, PartialEq)]
pub struct TableRef {
    /// テーブル名。
    pub name: Ident,
    /// テーブルの別名。
    pub alias: Option<Alias>,
    /// テーブル参照の範囲。
    pub span: Span,
}

/// FROM の結合。
#[derive(Debug, Clone, PartialEq)]
pub struct Join {
    /// 結合の種類。
    pub kind: JoinKind,
    /// 結合するテーブル。
    pub table: TableFactor,
    /// ON の条件。
    pub condition: Option<Expr>,
    /// USING のカラム。
    pub using: Vec<Ident>,
    /// NATURAL JOIN かどうか。
    pub natural: bool,
    /// ASOF JOIN かどうか。
    pub asof: bool,
    /// 結合の範囲。
    pub span: Span,
}

/// 結合の種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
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

/// 識別子。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ident {
    /// 引用符を外した名前。
    pub value: String,
    /// 引用符で囲まれていたかどうか。
    pub quoted: bool,
    /// 範囲。
    pub span: Span,
}

/// 別名。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alias {
    /// 別名の文字列。
    pub value: String,
    /// 範囲。
    pub span: Span,
}

/// ORDER BY の要素。
#[derive(Debug, Clone, PartialEq)]
pub struct OrderByExpr {
    /// 並び替える式。
    pub expr: Expr,
    /// 降順かどうか。
    pub descending: bool,
    /// NULL を先にするかどうか。省略時は NULL を後ろにする。
    pub nulls_first: Option<bool>,
    /// 要素の範囲。
    pub span: Span,
}

/// ORDER BY ALL の指定。
///
/// ALL は出力カラムを左から右へすべて並び替える。式としての並びは持たない。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderByAll {
    /// 降順かどうか。
    pub descending: bool,
    /// NULL を先にするかどうか。省略時は NULL を後ろにする。
    pub nulls_first: Option<bool>,
    /// 指定の範囲。
    pub span: Span,
}

/// 式。
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// カラム参照。
    Column {
        /// テーブルの修飾。
        qualifier: Option<Ident>,
        /// カラム名。
        name: Ident,
        /// 式の範囲。
        span: Span,
    },
    /// リテラル。
    Literal {
        /// リテラル。
        literal: Literal,
        /// 式の範囲。
        span: Span,
    },
    /// リストのリテラル。
    List {
        /// 要素の式。
        elements: Vec<Expr>,
        /// 式の範囲。
        span: Span,
    },
    /// 現在時刻を返す式。
    CurrentTime {
        /// 現在時刻の種類。
        kind: CurrentTimeKind,
        /// 式の範囲。
        span: Span,
    },
    /// 単項演算。
    Unary {
        /// 演算子。
        op: UnaryOp,
        /// オペランド。
        expr: Box<Expr>,
        /// 式の範囲。
        span: Span,
    },
    /// 二項演算。
    Binary {
        /// 演算子。
        op: BinaryOp,
        /// 左のオペランド。
        left: Box<Expr>,
        /// 右のオペランド。
        right: Box<Expr>,
        /// 式の範囲。
        span: Span,
    },
    /// NULL かどうかの判定。
    IsNull {
        /// 判定する式。
        expr: Box<Expr>,
        /// NOT が付いたかどうか。
        negated: bool,
        /// 式の範囲。
        span: Span,
    },
    /// IN の判定。
    InList {
        /// 判定する式。
        expr: Box<Expr>,
        /// 値の一覧。
        list: Vec<Expr>,
        /// NOT が付いたかどうか。
        negated: bool,
        /// 式の範囲。
        span: Span,
    },
    /// BETWEEN の判定。
    Between {
        /// 判定する式。
        expr: Box<Expr>,
        /// 下限。
        low: Box<Expr>,
        /// 上限。
        high: Box<Expr>,
        /// NOT が付いたかどうか。
        negated: bool,
        /// 式の範囲。
        span: Span,
    },
    /// 集計関数の呼び出し。
    Aggregate {
        /// 書かれた関数名。
        name: Ident,
        /// 集計関数。
        function: AggregateFunction,
        /// 引数。
        argument: AggregateArgument,
        /// 重複を除いて集計するかどうか。
        distinct: bool,
        /// 集計する行の条件。
        filter: Option<Box<Expr>>,
        /// 式の範囲。
        span: Span,
    },
    /// 括弧で囲まれた式。
    Parenthesized {
        /// 内側の式。
        expr: Box<Expr>,
        /// 式の範囲。
        span: Span,
    },
    /// スカラーサブクエリ。
    Subquery {
        /// 内側の SELECT。
        select: Box<SelectStatement>,
        /// 式の範囲。
        span: Span,
    },
    /// IN のサブクエリ。
    InSubquery {
        /// 左の式。
        expr: Box<Expr>,
        /// 内側の SELECT。
        select: Box<SelectStatement>,
        /// NOT が付いたかどうか。
        negated: bool,
        /// 式の範囲。
        span: Span,
    },
    /// EXISTS のサブクエリ。
    Exists {
        /// 内側の SELECT。
        select: Box<SelectStatement>,
        /// 式の範囲。
        span: Span,
    },
    /// ウィンドウ関数。
    Window {
        /// 関数。
        function: WindowFunction,
        /// 引数。
        arguments: Vec<Expr>,
        /// PARTITION BY の式。
        partition_by: Vec<Expr>,
        /// ORDER BY の並び。
        order_by: Vec<OrderByExpr>,
        /// フレームの指定。
        frame: Option<WindowFrame>,
        /// 式の範囲。
        span: Span,
    },
    /// 型変換。
    Cast {
        /// 変換する式。
        expr: Box<Expr>,
        /// 変換先の型。
        data_type: Type,
        /// 変換できない値を NULL にするかどうか。
        try_cast: bool,
        /// 式の範囲。
        span: Span,
    },
    /// CASE 式。
    Case {
        /// 単純 CASE の対象。検索 CASE では `None`。
        operand: Option<Box<Expr>>,
        /// WHEN の条件と THEN の結果の組。
        branches: Vec<(Expr, Expr)>,
        /// ELSE の結果。
        else_expr: Option<Box<Expr>>,
        /// 式の範囲。
        span: Span,
    },
    /// COALESCE 式。
    Coalesce {
        /// 引数。
        arguments: Vec<Expr>,
        /// 式の範囲。
        span: Span,
    },
    /// スカラー関数の呼び出し。
    Function {
        /// 関数。
        function: ScalarFunction,
        /// 引数。
        arguments: Vec<Expr>,
        /// 式の範囲。
        span: Span,
    },
    /// パターン一致。
    Like {
        /// 判定する式。
        expr: Box<Expr>,
        /// パターン。
        pattern: Box<Expr>,
        /// NOT が付いたかどうか。
        negated: bool,
        /// 大文字小文字を無視するかどうか。
        case_insensitive: bool,
        /// 式の範囲。
        span: Span,
    },
}

impl Expr {
    /// 式の範囲を返す。
    pub fn span(&self) -> Span {
        match self {
            Self::Column { span, .. }
            | Self::Literal { span, .. }
            | Self::List { span, .. }
            | Self::CurrentTime { span, .. }
            | Self::Unary { span, .. }
            | Self::Binary { span, .. }
            | Self::IsNull { span, .. }
            | Self::InList { span, .. }
            | Self::Between { span, .. }
            | Self::Aggregate { span, .. }
            | Self::Parenthesized { span, .. }
            | Self::Subquery { span, .. }
            | Self::InSubquery { span, .. }
            | Self::Exists { span, .. }
            | Self::Window { span, .. }
            | Self::Cast { span, .. }
            | Self::Case { span, .. }
            | Self::Coalesce { span, .. }
            | Self::Function { span, .. }
            | Self::Like { span, .. } => *span,
        }
    }
}

/// 現在時刻を返す式の種類。
///
/// 同じ時刻でも、DuckDB は関数名や裸の識別子によって異なる型を返す。関数の
/// 出力カラム名を DuckDB に合わせるため、別名ごとに種類を分けている。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CurrentTimeKind {
    /// 裸の `current_timestamp`。
    Timestamp,
    /// `now()`。
    Now,
    /// `transaction_timestamp()`。
    TransactionTimestamp,
    /// `get_current_timestamp()`。
    GetCurrentTimestamp,
    /// 裸の `current_date`。
    Date,
    /// `current_date()`。
    CurrentDate,
    /// `today()`。
    Today,
    /// 裸の `localtimestamp`。
    LocalTimestamp,
    /// `current_localtimestamp()`。
    CurrentLocalTimestamp,
    /// 裸の `localtime`。
    LocalTime,
    /// `current_localtime()`。
    CurrentLocalTime,
}

impl CurrentTimeKind {
    /// 関数名から現在時刻の種類を返す。
    ///
    /// 大文字小文字を無視する。カッコを伴う関数だけを対象にし、裸の識別子は
    /// [`CurrentTimeKind::from_bare_name`] で解決する。
    pub fn from_function_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("now") {
            Some(Self::Now)
        } else if name.eq_ignore_ascii_case("transaction_timestamp") {
            Some(Self::TransactionTimestamp)
        } else if name.eq_ignore_ascii_case("get_current_timestamp") {
            Some(Self::GetCurrentTimestamp)
        } else if name.eq_ignore_ascii_case("current_date") {
            Some(Self::CurrentDate)
        } else if name.eq_ignore_ascii_case("today") {
            Some(Self::Today)
        } else if name.eq_ignore_ascii_case("current_localtimestamp") {
            Some(Self::CurrentLocalTimestamp)
        } else if name.eq_ignore_ascii_case("current_localtime") {
            Some(Self::CurrentLocalTime)
        } else {
            None
        }
    }

    /// 裸の識別子から現在時刻の種類を返す。
    ///
    /// テーブルのカラム名と一致する場合は、カラム参照が優先される。この解決は
    /// binder が行う。
    pub fn from_bare_name(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("current_timestamp") {
            Some(Self::Timestamp)
        } else if name.eq_ignore_ascii_case("current_date") {
            Some(Self::Date)
        } else if name.eq_ignore_ascii_case("localtimestamp") {
            Some(Self::LocalTimestamp)
        } else if name.eq_ignore_ascii_case("localtime") {
            Some(Self::LocalTime)
        } else {
            None
        }
    }

    /// 式の表示に使う名前を返す。関数の場合はカッコを付けずに返す。
    pub fn expression_name(self) -> &'static str {
        match self {
            Self::Timestamp => "current_timestamp",
            Self::Now => "now",
            Self::TransactionTimestamp => "transaction_timestamp",
            Self::GetCurrentTimestamp => "get_current_timestamp",
            Self::Date => "current_date",
            Self::CurrentDate => "current_date",
            Self::Today => "today",
            Self::LocalTimestamp => "localtimestamp",
            Self::CurrentLocalTimestamp => "current_localtimestamp",
            Self::LocalTime => "localtime",
            Self::CurrentLocalTime => "current_localtime",
        }
    }

    /// この式が返す型を返す。
    pub fn data_type(self) -> Type {
        match self {
            Self::Timestamp
            | Self::Now
            | Self::TransactionTimestamp
            | Self::GetCurrentTimestamp => Type::Timestamptz,
            Self::Date | Self::CurrentDate | Self::Today => Type::Date,
            Self::LocalTimestamp | Self::CurrentLocalTimestamp => Type::Timestamp,
            Self::LocalTime | Self::CurrentLocalTime => Type::Time,
        }
    }
}

/// 集計関数の引数。
#[derive(Debug, Clone, PartialEq)]
pub enum AggregateArgument {
    /// `*`。
    Star,
    /// 式の一覧。
    Exprs(Vec<Expr>),
}

#[cfg(test)]
mod tests {
    use super::{Expr, Ident};
    use crate::span::Span;

    #[test]
    fn expr_reports_its_span() {
        // 式が自分の範囲を返す
        let span = Span::new(0, 1);
        let expr = Expr::Column {
            qualifier: None,
            name: Ident {
                value: "a".into(),
                quoted: false,
                span,
            },
            span,
        };
        assert_eq!(expr.span(), span, "カラム参照の範囲");
    }
}
