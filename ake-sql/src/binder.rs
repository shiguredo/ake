//! SQL の名前解決と型検査。
//!
//! パーサーが作った unbound AST を受け取り、テーブルのスキーマと突き合わせて
//! 束縛済みの式と論理プランを作る。型の規則は DuckDB に合わせ、対応しない型や
//! 変換は拒否する。

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;

use crate::aggregate::AggregateFunction;
use crate::ast::{
    AggregateArgument, Alias, CurrentTimeKind, Expr, Ident, JoinKind, OrderByAll, OrderByExpr,
    PivotAggregate, PivotValue, SelectExpr, SelectStatement, SetOperation, SetOperationKind,
    Statement, TableFactor, TableRef, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowFunction,
};
use crate::cast::{self, TypeError};
use crate::display::format_expr;
use crate::function::ScalarFunction;
use crate::interval;
use crate::literal::Literal;
use crate::operator::BinaryOp;
use crate::plan::{
    AggregateCall, BoundExpr, JoinType, LogicalPlan, OutputColumn, QueryPlan, SetOperator, SortKey,
    WindowCall, WindowOrder, asof_join_condition, plan_contains_outer_column,
};
use crate::schema::{ColumnDef, TableSchema};
use crate::span::Span;
use crate::time::{DatePartSpec, strptime_format_is_timestamptz};
use crate::types::{ListElement, Type};
use crate::value::Value;

/// 束縛のエラーの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindErrorKind {
    /// テーブルまたは別名が見つからない。
    UnknownTable,
    /// カラムが見つからない。
    UnknownColumn,
    /// カラムが曖昧である。
    AmbiguousColumn,
    /// 型が合わない。
    Type,
    /// 未対応。
    Unsupported,
    /// 集計の使い方が誤っている。
    Aggregate,
    /// GROUP BY の規則に反する。
    GroupBy,
    /// 序数が範囲外。
    OrdinalOutOfRange,
    /// 別名が曖昧である。
    AmbiguousAlias,
    /// GROUP BY も集計もない HAVING。
    HavingWithoutAggregate,
    /// LIMIT または OFFSET が不正。
    Limit,
}

/// 束縛のエラー。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindError {
    /// エラーの種類。
    pub kind: BindErrorKind,
    /// エラーの範囲。
    pub span: Span,
    /// エラーの説明。
    pub message: String,
}

impl BindError {
    /// エラーを作る。
    fn new(kind: BindErrorKind, span: Span, message: impl Into<String>) -> Self {
        Self {
            kind,
            span,
            message: message.into(),
        }
    }

    /// 型のエラーから作る。
    fn from_type(error: TypeError, span: Span) -> Self {
        Self::new(BindErrorKind::Type, span, error.to_string())
    }

    /// 共通型がないエラーを作る。
    fn no_common_type(span: Span, left: Type, right: Type) -> Self {
        Self::new(
            BindErrorKind::Type,
            span,
            format!("no common type: left={left}, right={right}"),
        )
    }
}

impl fmt::Display for BindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl core::error::Error for BindError {}

/// 文を束縛する。
pub fn bind<'a>(schema: &'a TableSchema, statement: &'a Statement) -> Result<QueryPlan, BindError> {
    bind_with_now(schema, statement, None)
}

/// 現在時刻を渡して文を束縛する。
///
/// `now_micros` は UTC の 1970-01-01 00:00:00 からのマイクロ秒である。現在時刻を
/// 使う式を含む文で `None` を渡すと束縛エラーになる。1 つの文の中では同じ時刻を
/// 使う。
pub fn bind_with_now<'a>(
    schema: &'a TableSchema,
    statement: &'a Statement,
    now_micros: Option<i64>,
) -> Result<QueryPlan, BindError> {
    bind_catalog_with_now(core::slice::from_ref(schema), statement, now_micros)
}

/// 複数のテーブルを持つカタログに対して文を束縛する。
pub fn bind_catalog<'a>(
    catalog: &'a [TableSchema],
    statement: &'a Statement,
) -> Result<QueryPlan, BindError> {
    bind_catalog_with_now(catalog, statement, None)
}

/// 現在時刻を渡して、複数のテーブルを持つカタログに対して文を束縛する。
pub fn bind_catalog_with_now<'a>(
    catalog: &'a [TableSchema],
    statement: &'a Statement,
    now_micros: Option<i64>,
) -> Result<QueryPlan, BindError> {
    match statement {
        Statement::Select(select) => Binder::new(catalog, now_micros).bind_select(select),
    }
}

/// 式を束縛するときの文脈。
#[derive(Debug, Clone, Copy)]
struct BindContext {
    /// 集計を許すかどうか。
    allow_aggregates: bool,
    /// 集計の引数の中にいるかどうか。
    in_aggregate: bool,
    /// ウィンドウ関数を許すかどうか。
    allow_windows: bool,
}

/// SELECT の式を束縛する文脈。
const SELECT_CONTEXT: BindContext = BindContext {
    allow_aggregates: true,
    in_aggregate: false,
    allow_windows: true,
};

/// WHERE や GROUP BY の式を束縛する文脈。
const FILTER_CONTEXT: BindContext = BindContext {
    allow_aggregates: false,
    in_aggregate: false,
    allow_windows: false,
};

/// 集計の引数を束縛する文脈。
const AGGREGATE_ARGUMENT_CONTEXT: BindContext = BindContext {
    allow_aggregates: false,
    in_aggregate: true,
    allow_windows: false,
};

/// HAVING の式を束縛する文脈。
const HAVING_CONTEXT: BindContext = BindContext {
    allow_aggregates: true,
    in_aggregate: false,
    allow_windows: false,
};

/// ORDER BY の式を束縛する文脈。
const ORDER_CONTEXT: BindContext = BindContext {
    allow_aggregates: true,
    in_aggregate: false,
    allow_windows: false,
};

/// ウィンドウ関数の引数と PARTITION BY と ORDER BY を束縛する文脈。
///
/// 集計後の結果に対するウィンドウ関数を扱うため、集計を許す。ウィンドウの
/// 中にウィンドウは書けない。
const WINDOW_ARGUMENT_CONTEXT: BindContext = BindContext {
    allow_aggregates: true,
    in_aggregate: false,
    allow_windows: false,
};

/// 束縛済みの選択リストの要素。
#[derive(Debug, Clone)]
struct BoundSelectItem {
    /// 束縛済みの式。
    expr: BoundExpr,
    /// 出力するカラム名。
    output_name: String,
    /// 別名。
    alias: Option<String>,
    /// 要素の範囲。
    span: Span,
}

/// ORDER BY のキー。
#[derive(Debug, Clone)]
enum OrderKey {
    /// 選択リストの出力カラム。
    Output(usize),
    /// 選択リストにない式。
    Expression(BoundExpr),
}

/// 束縛済みの ORDER BY の要素。
#[derive(Debug, Clone)]
struct BoundOrderKey {
    /// キー。
    key: OrderKey,
    /// 降順かどうか。
    descending: bool,
    /// NULL を先にするかどうか。
    nulls_first: bool,
    /// 要素の範囲。
    span: Span,
}

/// スコープの 1 カラム。
#[derive(Debug, Clone)]
struct ScopeColumn {
    /// テーブル名または別名。
    qualifier: String,
    /// カラム名。
    name: String,
    /// カラムの型。
    data_type: Type,
    /// NULL を許容するかどうか。
    nullable: bool,
}

/// FROM で見えるカラムの並び。
#[derive(Debug, Clone, Default)]
struct Scope {
    /// カラムの並び。
    columns: Vec<ScopeColumn>,
}

impl Scope {
    /// 別のスコープのカラムを後ろへ加える。
    fn extend(&mut self, other: Scope) {
        self.columns.extend(other.columns);
    }

    /// 式の表示に使うスキーマを作る。
    fn table_schema(&self) -> TableSchema {
        TableSchema {
            name: String::new(),
            columns: self
                .columns
                .iter()
                .map(|column| ColumnDef {
                    name: column.name.clone(),
                    data_type: column.data_type,
                    nullable: column.nullable,
                })
                .collect(),
        }
    }
}

/// スコープ内のカラム解決の結果。
enum ColumnResolution {
    /// 見つかった位置。
    Found(usize),
    /// カラムが見つからない。
    NotFound,
    /// 修飾子に対応するテーブルまたは別名がない。
    QualifierNotFound,
}

/// スコープの中からカラムを探す。
fn resolve_in_scope(
    scope: &Scope,
    qualifier: Option<&Ident>,
    name: &Ident,
    span: Span,
) -> Result<ColumnResolution, BindError> {
    if let Some(qualifier) = qualifier
        && !scope
            .columns
            .iter()
            .any(|column| column.qualifier.eq_ignore_ascii_case(&qualifier.value))
    {
        return Ok(ColumnResolution::QualifierNotFound);
    }
    let mut found = None;
    for (index, column) in scope.columns.iter().enumerate() {
        if !column.name.eq_ignore_ascii_case(&name.value) {
            continue;
        }
        if let Some(qualifier) = qualifier
            && !column.qualifier.eq_ignore_ascii_case(&qualifier.value)
        {
            continue;
        }
        if found.is_some() {
            return Err(BindError::new(
                BindErrorKind::AmbiguousColumn,
                span,
                format!("column is ambiguous: {}", name.value),
            ));
        }
        found = Some(index);
    }
    Ok(match found {
        Some(index) => ColumnResolution::Found(index),
        None => ColumnResolution::NotFound,
    })
}

/// CTE の束縛結果。
#[derive(Debug, Clone)]
struct CteBinding {
    /// CTE の名前。
    name: String,
    /// CTE のプラン。
    plan: LogicalPlan,
    /// CTE の出力カラム。
    columns: Vec<OutputColumn>,
}

/// PIVOT の集計を束縛した結果。
struct PivotAggregateInfo {
    /// 集計関数。
    function: AggregateFunction,
    /// 集計の引数。
    arguments: Vec<BoundExpr>,
    /// 重複を除くかどうか。
    distinct: bool,
    /// 利用者が書いた FILTER。
    filter: Option<Box<BoundExpr>>,
    /// 結果型。
    data_type: Type,
    /// 出力カラム名の別名。
    alias: Option<String>,
    /// 別名がない場合に出力カラム名へ使う集計の表示。
    display_name: String,
}

/// 束縛の状態。
struct Binder<'a> {
    /// テーブルのスキーマの一覧。
    catalog: &'a [TableSchema],
    /// 参照できる CTE。
    ctes: Vec<CteBinding>,
    /// FROM で見えるカラム。
    scope: Scope,
    /// 外側の問い合わせで見えるカラム。直近の外側から順に並ぶ。
    outer_scopes: Vec<Scope>,
    /// 集計の一覧。
    aggregates: Vec<AggregateCall>,
    /// ウィンドウ関数の一覧。
    windows: Vec<WindowCall>,
    /// 選択リストの別名。QUALIFY と DISTINCT ON の束縛中だけ使う。
    select_aliases: Vec<(String, BoundExpr)>,
    /// 選択リストの別名とテーブルのカラムのどちらを優先するか。
    select_alias_mode: SelectAliasMode,
    /// クエリで使う現在時刻。UTC の 1970-01-01 00:00:00 からのマイクロ秒。
    now_micros: Option<i64>,
}

/// 選択リストの別名とテーブルのカラムの優先順位。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SelectAliasMode {
    /// 別名を使わない。
    None,
    /// 別名をテーブルのカラムより優先する。
    Prefer,
    /// テーブルのカラムがなければ別名を使う。
    Fallback,
}

impl<'a> Binder<'a> {
    /// 束縛の状態を作る。
    fn new(catalog: &'a [TableSchema], now_micros: Option<i64>) -> Self {
        Self {
            catalog,
            ctes: Vec::new(),
            scope: Scope::default(),
            outer_scopes: Vec::new(),
            aggregates: Vec::new(),
            windows: Vec::new(),
            select_aliases: Vec::new(),
            select_alias_mode: SelectAliasMode::None,
            now_micros,
        }
    }

    /// SELECT 文を束縛する。
    fn bind_select(&mut self, select: &'a SelectStatement) -> Result<QueryPlan, BindError> {
        if select.ctes.is_empty() {
            return self.bind_select_body(select);
        }
        let saved = self.ctes.len();
        let result = self.bind_with_ctes(select);
        self.ctes.truncate(saved);
        result
    }

    /// WITH 句の CTE を束縛してから本体を束縛する。
    fn bind_with_ctes(&mut self, select: &'a SelectStatement) -> Result<QueryPlan, BindError> {
        for cte in &select.ctes {
            let mut plan = self.bind_select(&cte.select)?;
            if !cte.columns.is_empty() {
                if cte.columns.len() != plan.output_columns.len() {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        cte.span,
                        format!(
                            "CTE column count mismatch: cte={}, columns={}, query={}",
                            cte.name.value,
                            cte.columns.len(),
                            plan.output_columns.len()
                        ),
                    ));
                }
                for (column, alias) in plan.output_columns.iter_mut().zip(&cte.columns) {
                    column.name = alias.value.clone();
                }
            }
            plan.plan = project_visible(plan.plan, &plan.output_columns);
            self.ctes.push(CteBinding {
                name: cte.name.value.clone(),
                plan: plan.plan,
                columns: plan.output_columns,
            });
        }
        self.bind_select_body(select)
    }

    /// 集合演算と本体を束縛する。
    fn bind_select_body(&mut self, select: &'a SelectStatement) -> Result<QueryPlan, BindError> {
        if select.set_operations.is_empty() {
            return self.bind_single_select(select, true);
        }
        let left = self.bind_single_select(select, false)?;
        // DISTINCT ON などで隠したカラムは集合演算の出力に含めない
        let mut plan = project_visible(left.plan, &left.output_columns);
        let mut output_columns = left.output_columns;
        for operation in &select.set_operations {
            plan = self.bind_set_operation(plan, &mut output_columns, operation)?;
        }
        let order_by = if let Some(order_by_all) = &select.order_by_all {
            order_by_all_keys(output_columns.len(), order_by_all)
        } else {
            self.bind_set_order_by(&select.order_by, &output_columns)?
        };
        let mut sort_keys = Vec::new();
        for order in &order_by {
            let column_index = match &order.key {
                OrderKey::Output(index) => *index,
                OrderKey::Expression(_) => {
                    return Err(BindError::new(
                        BindErrorKind::Unsupported,
                        order.span,
                        "ORDER BY expression is not supported for a set operation",
                    ));
                }
            };
            sort_keys.push(SortKey {
                column_index,
                descending: order.descending,
                nulls_first: order.nulls_first,
            });
        }
        if !sort_keys.is_empty() {
            plan = LogicalPlan::Sort {
                input: Box::new(plan),
                keys: sort_keys,
            };
        }
        let limit = select
            .limit
            .as_ref()
            .map(|expr| extract_limit(expr, "LIMIT"))
            .transpose()?;
        let offset = select
            .offset
            .as_ref()
            .map(|expr| extract_limit(expr, "OFFSET"))
            .transpose()?
            .unwrap_or(0);
        if limit.is_some() || offset > 0 {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                limit,
                offset,
            };
        }
        Ok(QueryPlan {
            plan,
            output_columns,
        })
    }

    /// 1 つの SELECT を束縛する。
    ///
    /// `apply_tail` が false の場合は、ORDER BY と LIMIT と OFFSET を無視する。
    /// 集合演算のオペランドを束縛するときに使う。
    fn bind_single_select(
        &mut self,
        select: &'a SelectStatement,
        apply_tail: bool,
    ) -> Result<QueryPlan, BindError> {
        // 集合演算のオペランドごとに集計を数え直す
        self.aggregates.clear();
        self.windows.clear();
        let mut plan = self.bind_from(select)?;
        let select_items = self.bind_select_list(select)?;
        // QUALIFY と DISTINCT ON の束縛中だけ、選択リストの別名を参照できるようにする
        let select_aliases: Vec<(String, BoundExpr)> = select_items
            .iter()
            .filter_map(|item| {
                item.alias
                    .as_ref()
                    .map(|alias| (alias.clone(), item.expr.clone()))
            })
            .collect();
        let where_expr = if let Some(expr) = &select.where_clause {
            let predicate = self.bind_expr(expr, FILTER_CONTEXT)?;
            require_boolean(&predicate, expr.span(), "WHERE")?;
            Some(predicate)
        } else {
            None
        };
        let group_by = if select.group_by_all {
            self.bind_group_by_all(&select_items)?
        } else {
            self.bind_group_by(&select.group_by, &select_items)?
        };
        let having = if let Some(expr) = &select.having {
            let predicate = self.bind_expr(expr, HAVING_CONTEXT)?;
            require_boolean(&predicate, expr.span(), "HAVING")?;
            Some((predicate, expr.span()))
        } else {
            None
        };
        let qualify = if let Some(expr) = &select.qualify {
            let saved_aliases =
                core::mem::replace(&mut self.select_aliases, select_aliases.clone());
            let saved_mode =
                core::mem::replace(&mut self.select_alias_mode, SelectAliasMode::Fallback);
            let bound = self.bind_expr(expr, SELECT_CONTEXT);
            self.select_aliases = saved_aliases;
            self.select_alias_mode = saved_mode;
            let predicate = bound?;
            require_boolean(&predicate, expr.span(), "QUALIFY")?;
            Some((predicate, expr.span()))
        } else {
            None
        };
        let distinct_on = if select.distinct_on.is_empty() {
            Vec::new()
        } else {
            let saved_aliases =
                core::mem::replace(&mut self.select_aliases, select_aliases.clone());
            let saved_mode =
                core::mem::replace(&mut self.select_alias_mode, SelectAliasMode::Prefer);
            let bound = self.bind_distinct_on(&select.distinct_on, &select_items);
            self.select_aliases = saved_aliases;
            self.select_alias_mode = saved_mode;
            bound?
        };
        // DuckDB 2.0.1 と同じく、QUALIFY には選択リストか QUALIFY 自身に
        // ウィンドウ関数が必要である。
        if let Some((predicate, span)) = &qualify
            && !select_items.iter().any(|item| contains_window(&item.expr))
            && !contains_window(predicate)
        {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                *span,
                "QUALIFY requires a window function in the select list or QUALIFY",
            ));
        }
        let order_by = if apply_tail {
            if let Some(order_by_all) = &select.order_by_all {
                order_by_all_keys(select_items.len(), order_by_all)
            } else {
                self.bind_order_by(&select.order_by, &select_items, select.distinct)?
            }
        } else {
            Vec::new()
        };
        // GROUP BY ALL でキーが空でも、HAVING があれば 1 つのグループとして
        // 集計する。DuckDB 2.0.1 と同じ挙動である。
        let is_aggregate = !group_by.is_empty()
            || !self.aggregates.is_empty()
            || (select.group_by_all && having.is_some());
        if having.is_some() && !is_aggregate {
            let span = having
                .as_ref()
                .map(|(_, span)| *span)
                .unwrap_or(select.span);
            return Err(BindError::new(
                BindErrorKind::HavingWithoutAggregate,
                span,
                "HAVING requires GROUP BY or an aggregate",
            ));
        }
        if is_aggregate {
            let mut correlated = false;
            for item in &select_items {
                if group_by.iter().any(|group| group == &item.expr) {
                    continue;
                }
                if expr_has_post_aggregation_correlation(&item.expr) {
                    correlated = true;
                    break;
                }
            }
            if !correlated {
                for call in &self.windows {
                    if call
                        .arguments
                        .iter()
                        .any(expr_has_post_aggregation_correlation)
                        || call
                            .partition_by
                            .iter()
                            .any(expr_has_post_aggregation_correlation)
                        || call
                            .order_by
                            .iter()
                            .any(|order| expr_has_post_aggregation_correlation(&order.expr))
                    {
                        correlated = true;
                        break;
                    }
                }
            }
            if !correlated
                && let Some((predicate, _)) = &having
                && expr_has_post_aggregation_correlation(predicate)
            {
                correlated = true;
            }
            if !correlated
                && let Some((predicate, _)) = &qualify
                && expr_has_post_aggregation_correlation(predicate)
            {
                correlated = true;
            }
            if !correlated {
                for expr in &distinct_on {
                    if !group_by.iter().any(|group| group == expr)
                        && expr_has_post_aggregation_correlation(expr)
                    {
                        correlated = true;
                        break;
                    }
                }
            }
            if !correlated {
                for order in &order_by {
                    if let OrderKey::Expression(expr) = &order.key
                        && !group_by.iter().any(|group| group == expr)
                        && expr_has_post_aggregation_correlation(expr)
                    {
                        correlated = true;
                        break;
                    }
                }
            }
            if correlated {
                return Err(BindError::new(
                    BindErrorKind::Unsupported,
                    select.span,
                    "correlated subquery in a grouped expression is not supported",
                ));
            }
        }
        let limit = if apply_tail {
            select
                .limit
                .as_ref()
                .map(|expr| extract_limit(expr, "LIMIT"))
                .transpose()?
        } else {
            None
        };
        let offset = if apply_tail {
            select
                .offset
                .as_ref()
                .map(|expr| extract_limit(expr, "OFFSET"))
                .transpose()?
                .unwrap_or(0)
        } else {
            0
        };

        if let Some(predicate) = where_expr {
            plan = LogicalPlan::Filter {
                input: Box::new(plan),
                predicate,
            };
        }
        if is_aggregate {
            plan = LogicalPlan::Aggregate {
                input: Box::new(plan),
                group_by: group_by.clone(),
                aggregates: self.aggregates.clone(),
            };
            if let Some((predicate, span)) = &having {
                let predicate = self.rewrite_grouped(predicate, &group_by, *span)?;
                plan = LogicalPlan::Having {
                    input: Box::new(plan),
                    predicate,
                };
            }
        }
        if !self.windows.is_empty() {
            let windows = if is_aggregate {
                let mut rewritten = Vec::new();
                for call in &self.windows {
                    let mut arguments = Vec::new();
                    for argument in &call.arguments {
                        arguments.push(self.rewrite_grouped(argument, &group_by, select.span)?);
                    }
                    let mut partition_by = Vec::new();
                    for expression in &call.partition_by {
                        partition_by.push(self.rewrite_grouped(
                            expression,
                            &group_by,
                            select.span,
                        )?);
                    }
                    let mut order_by = Vec::new();
                    for order in &call.order_by {
                        order_by.push(WindowOrder {
                            expr: self.rewrite_grouped(&order.expr, &group_by, select.span)?,
                            descending: order.descending,
                            nulls_first: order.nulls_first,
                        });
                    }
                    rewritten.push(WindowCall {
                        function: call.function,
                        arguments,
                        partition_by,
                        order_by,
                        frame: call.frame.clone(),
                        data_type: call.data_type,
                        offset: call.offset,
                    });
                }
                rewritten
            } else {
                self.windows.clone()
            };
            plan = LogicalPlan::Window {
                input: Box::new(plan),
                windows,
            };
        }
        let base_width = if is_aggregate {
            group_by.len() + self.aggregates.len()
        } else {
            self.scope.columns.len()
        };
        if let Some((predicate, span)) = &qualify {
            let predicate = if is_aggregate {
                self.rewrite_grouped(predicate, &group_by, *span)?
            } else {
                predicate.clone()
            };
            let predicate = if self.windows.is_empty() {
                predicate
            } else {
                self.rewrite_windows(&predicate, base_width, *span)?
            };
            plan = LogicalPlan::Filter {
                input: Box::new(plan),
                predicate,
            };
        }
        let mut project_expressions = Vec::new();
        for item in &select_items {
            let expr = if is_aggregate {
                let grouped = self.rewrite_grouped(&item.expr, &group_by, item.span)?;
                if self.windows.is_empty() {
                    grouped
                } else {
                    self.rewrite_windows(&grouped, base_width, item.span)?
                }
            } else if self.windows.is_empty() {
                item.expr.clone()
            } else {
                self.rewrite_windows(&item.expr, base_width, item.span)?
            };
            project_expressions.push(expr);
        }
        let visible = project_expressions.len();
        // DISTINCT ON の式は、選択リストの式と同じように集計後とウィンドウの
        // 書き換えを行ってから、既存の射影式と一致すればその位置を再利用する。
        let mut distinct_on_keys = Vec::new();
        for expr in &distinct_on {
            let rewritten = if is_aggregate {
                self.rewrite_grouped(expr, &group_by, select.span)?
            } else {
                expr.clone()
            };
            let rewritten = if self.windows.is_empty() {
                rewritten
            } else {
                self.rewrite_windows(&rewritten, base_width, select.span)?
            };
            let index = match project_expressions
                .iter()
                .position(|existing| existing == &rewritten)
            {
                Some(index) => index,
                None => {
                    let index = project_expressions.len();
                    project_expressions.push(rewritten);
                    index
                }
            };
            distinct_on_keys.push(index);
        }
        let mut sort_keys = Vec::new();
        for order in &order_by {
            let column_index = match &order.key {
                OrderKey::Output(index) => *index,
                OrderKey::Expression(expr) => {
                    let rewritten = if is_aggregate {
                        self.rewrite_grouped(expr, &group_by, order.span)?
                    } else {
                        expr.clone()
                    };
                    let index = project_expressions.len();
                    project_expressions.push(rewritten);
                    index
                }
            };
            sort_keys.push(SortKey {
                column_index,
                descending: order.descending,
                nulls_first: order.nulls_first,
            });
        }
        plan = LogicalPlan::Project {
            input: Box::new(plan),
            expressions: project_expressions,
            visible,
        };
        if select.distinct {
            // 通常の DISTINCT は全カラムで重複を判定してから並び替える
            plan = LogicalPlan::Distinct {
                input: Box::new(plan),
                keys: None,
            };
            if !sort_keys.is_empty() {
                plan = LogicalPlan::Sort {
                    input: Box::new(plan),
                    keys: sort_keys,
                };
            }
        } else {
            // DISTINCT ON は並び替えてから各グループの先頭行を選ぶ
            if !sort_keys.is_empty() {
                plan = LogicalPlan::Sort {
                    input: Box::new(plan),
                    keys: sort_keys,
                };
            }
            if !distinct_on_keys.is_empty() {
                plan = LogicalPlan::Distinct {
                    input: Box::new(plan),
                    keys: Some(distinct_on_keys),
                };
            }
        }
        if limit.is_some() || offset > 0 {
            plan = LogicalPlan::Limit {
                input: Box::new(plan),
                limit,
                offset,
            };
        }
        let output_columns = select_items
            .iter()
            .map(|item| OutputColumn {
                name: item.output_name.clone(),
                data_type: item.expr.data_type(),
            })
            .collect();
        Ok(QueryPlan {
            plan,
            output_columns,
        })
    }

    /// 集合演算の右側を束縛し、左右の型をそろえたプランを作る。
    fn bind_set_operation(
        &mut self,
        left: LogicalPlan,
        left_columns: &mut [OutputColumn],
        operation: &'a SetOperation,
    ) -> Result<LogicalPlan, BindError> {
        let right = self.bind_select(&operation.select)?;
        if left_columns.len() != right.output_columns.len() {
            return Err(BindError::new(
                BindErrorKind::Type,
                operation.span,
                format!(
                    "set operation column count mismatch: left={}, right={}",
                    left_columns.len(),
                    right.output_columns.len()
                ),
            ));
        }
        let mut common_types = Vec::with_capacity(left_columns.len());
        for (left_column, right_column) in left_columns.iter().zip(&right.output_columns) {
            let common = cast::common_type(left_column.data_type, right_column.data_type)
                .ok_or_else(|| {
                    BindError::no_common_type(
                        operation.span,
                        left_column.data_type,
                        right_column.data_type,
                    )
                })?;
            common_types.push(common);
        }
        let left_plan = cast_plan_columns(left, left_columns, &common_types);
        let right_plan = cast_plan_columns(
            project_visible(right.plan, &right.output_columns),
            &right.output_columns,
            &common_types,
        );
        for (column, common) in left_columns.iter_mut().zip(&common_types) {
            column.data_type = *common;
        }
        Ok(LogicalPlan::SetOperation {
            left: Box::new(left_plan),
            right: Box::new(right_plan),
            operator: set_operator_of(operation.operator),
            all: operation.all,
        })
    }

    /// 集合演算の ORDER BY を束縛する。
    ///
    /// 出力カラムの名前と序数だけを受け付ける。
    fn bind_set_order_by(
        &mut self,
        expressions: &[OrderByExpr],
        output_columns: &[OutputColumn],
    ) -> Result<Vec<BoundOrderKey>, BindError> {
        let mut keys = Vec::new();
        for order in expressions {
            let key = if let Some(value) = integer_literal_value(&order.expr) {
                let index =
                    ordinal_index(value, output_columns.len(), order.expr.span(), "ORDER BY")?;
                OrderKey::Output(index)
            } else if let Expr::Column {
                qualifier: None,
                name,
                ..
            } = &order.expr
            {
                let mut found = None;
                for (index, column) in output_columns.iter().enumerate() {
                    if !column.name.eq_ignore_ascii_case(&name.value) {
                        continue;
                    }
                    if found.is_some() {
                        return Err(BindError::new(
                            BindErrorKind::AmbiguousColumn,
                            order.expr.span(),
                            format!("column is ambiguous: {}", name.value),
                        ));
                    }
                    found = Some(index);
                }
                let index = found.ok_or_else(|| {
                    BindError::new(
                        BindErrorKind::UnknownColumn,
                        name.span,
                        format!("column not found: {}", name.value),
                    )
                })?;
                OrderKey::Output(index)
            } else {
                return Err(BindError::new(
                    BindErrorKind::Unsupported,
                    order.expr.span(),
                    "ORDER BY on a set operation must be a column name or an ordinal",
                ));
            };
            keys.push(BoundOrderKey {
                key,
                descending: order.descending,
                nulls_first: order.nulls_first.unwrap_or(false),
                span: order.span,
            });
        }
        Ok(keys)
    }

    /// FROM を束縛し、ベースのプランとスコープを作る。
    fn bind_from(&mut self, select: &'a SelectStatement) -> Result<LogicalPlan, BindError> {
        let (mut plan, mut scope) = self.bind_table_factor(&select.from)?;
        for join in &select.joins {
            if matches!(&join.table, TableFactor::Unnest { .. }) {
                if join.kind != JoinKind::Cross
                    || join.condition.is_some()
                    || join.asof
                    || join.natural
                    || !join.using.is_empty()
                {
                    return Err(BindError::new(
                        BindErrorKind::Unsupported,
                        join.span,
                        "UNNEST JOIN supports only a comma or CROSS JOIN without ON",
                    ));
                }
                let (new_plan, new_scope) = self.bind_unnest(&join.table, plan, &scope)?;
                plan = new_plan;
                scope = new_scope;
                continue;
            }
            let join_type = if join.asof {
                match join.kind {
                    JoinKind::Inner => JoinType::AsofInner,
                    JoinKind::Left => JoinType::AsofLeft,
                    _ => {
                        return Err(BindError::new(
                            BindErrorKind::Unsupported,
                            join.span,
                            "ASOF JOIN supports only INNER and LEFT",
                        ));
                    }
                }
            } else {
                join_type_of(join.kind)
            };
            let (right_plan, right_scope) = self.bind_table_factor(&join.table)?;
            let mut combined = scope.clone();
            combined.extend(right_scope);
            let condition = if join.natural {
                return Err(BindError::new(
                    BindErrorKind::Unsupported,
                    join.span,
                    "NATURAL JOIN is not supported",
                ));
            } else if !join.using.is_empty() {
                return Err(BindError::new(
                    BindErrorKind::Unsupported,
                    join.span,
                    "JOIN USING is not supported",
                ));
            } else if let Some(expr) = &join.condition {
                let saved = core::mem::replace(&mut self.scope, combined.clone());
                let bound = self.bind_expr(expr, FILTER_CONTEXT);
                self.scope = saved;
                let bound = bound?;
                require_boolean(&bound, expr.span(), "JOIN ON")?;
                Some(bound)
            } else if join.kind == JoinKind::Cross {
                None
            } else {
                return Err(BindError::new(
                    BindErrorKind::Unsupported,
                    join.span,
                    "JOIN condition is missing",
                ));
            };
            if join.asof {
                let Some(condition) = &condition else {
                    return Err(BindError::new(
                        BindErrorKind::Unsupported,
                        join.span,
                        "JOIN condition is missing",
                    ));
                };
                if let Err(error) = asof_join_condition(condition, scope.columns.len()) {
                    return Err(BindError::new(
                        BindErrorKind::Unsupported,
                        join.span,
                        error.message(),
                    ));
                }
            }
            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(right_plan),
                join_type,
                condition,
            };
            scope = combined;
        }
        self.scope = scope;
        Ok(plan)
    }

    /// FROM のテーブル参照を束縛する。
    fn bind_table_factor(
        &mut self,
        factor: &'a TableFactor,
    ) -> Result<(LogicalPlan, Scope), BindError> {
        match factor {
            TableFactor::Table(table) if let Some(binding) = self.find_cte(&table.name.value) => {
                let qualifier = table
                    .alias
                    .as_ref()
                    .map_or(table.name.value.as_str(), |alias| alias.value.as_str());
                let columns = binding
                    .columns
                    .iter()
                    .map(|column| ScopeColumn {
                        qualifier: qualifier.to_string(),
                        name: column.name.clone(),
                        data_type: column.data_type,
                        nullable: true,
                    })
                    .collect();
                Ok((
                    LogicalPlan::Subquery {
                        input: Box::new(binding.plan),
                    },
                    Scope { columns },
                ))
            }
            TableFactor::Table(table) => self.bind_table_ref(table),
            TableFactor::SingleRow { .. } => Ok((
                LogicalPlan::Values {
                    rows: vec![Vec::new()],
                    data_types: Vec::new(),
                },
                Scope {
                    columns: Vec::new(),
                },
            )),
            TableFactor::Values {
                rows,
                alias,
                columns,
                span,
            } => self.bind_values(rows, alias.as_ref(), columns, *span),
            TableFactor::Subquery { select, alias, .. } => {
                let inner = self.bind_subquery(select, false)?;
                let QueryPlan {
                    plan,
                    output_columns,
                } = inner;
                let qualifier = alias
                    .as_ref()
                    .map(|alias| alias.value.clone())
                    .unwrap_or_default();
                let columns = output_columns
                    .iter()
                    .map(|column| ScopeColumn {
                        qualifier: qualifier.clone(),
                        name: column.name.clone(),
                        data_type: column.data_type,
                        nullable: true,
                    })
                    .collect();
                let plan = project_visible(plan, &output_columns);
                Ok((
                    LogicalPlan::Subquery {
                        input: Box::new(plan),
                    },
                    Scope { columns },
                ))
            }
            TableFactor::Unpivot {
                source,
                on,
                name_column,
                value_column,
                span,
            } => self.bind_unpivot(source, on, name_column, value_column, *span),
            TableFactor::Pivot {
                source,
                on,
                values,
                aggregates,
                group_by,
                alias,
                span: _,
            } => self.bind_pivot(source, on, values, aggregates, group_by, alias.as_ref()),
            TableFactor::Unnest { span, .. } => Err(BindError::new(
                BindErrorKind::Unsupported,
                *span,
                "UNNEST requires a preceding table",
            )),
        }
    }

    /// UNNEST のテーブル因子を、左側の入力に接続して束縛する。
    fn bind_unnest(
        &mut self,
        factor: &'a TableFactor,
        input_plan: LogicalPlan,
        input_scope: &Scope,
    ) -> Result<(LogicalPlan, Scope), BindError> {
        let TableFactor::Unnest {
            expression,
            alias,
            columns,
            with_ordinality,
            span,
        } = factor
        else {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                factor.span(),
                "UNNEST table factor is invalid",
            ));
        };
        let saved = core::mem::replace(&mut self.scope, input_scope.clone());
        let bound = self.bind_expr(expression, FILTER_CONTEXT);
        self.scope = saved;
        let bound = bound?;
        let data_type = bound.data_type();
        let Type::List(element_type) = data_type else {
            return Err(BindError::new(
                BindErrorKind::Type,
                expression.span(),
                format!("UNNEST requires a list: actual={data_type}"),
            ));
        };
        let output_count = 1 + usize::from(*with_ordinality);
        if columns.len() > output_count {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                *span,
                "too many UNNEST column aliases",
            ));
        }
        let qualifier = alias
            .as_ref()
            .map(|alias| alias.value.clone())
            .unwrap_or_default();
        let element_name = columns
            .first()
            .map(|column| column.value.clone())
            .unwrap_or_else(|| String::from("unnest"));
        let mut scope = input_scope.clone();
        scope.columns.push(ScopeColumn {
            qualifier: qualifier.clone(),
            name: element_name,
            data_type: element_type.to_type(),
            nullable: true,
        });
        if *with_ordinality {
            let ordinality_name = columns
                .get(1)
                .map(|column| column.value.clone())
                .unwrap_or_else(|| String::from("ordinality"));
            scope.columns.push(ScopeColumn {
                qualifier,
                name: ordinality_name,
                data_type: Type::Int64,
                nullable: false,
            });
        }
        Ok((
            LogicalPlan::Unnest {
                input: Box::new(input_plan),
                expression: bound,
                element_type,
                ordinality: *with_ordinality,
            },
            scope,
        ))
    }

    /// UNPIVOT の対象を束縛する。
    ///
    /// ON のカラムごとに、NULL でない行だけを残して 1 つの射影を作り、
    /// それらを UNION ALL で連結する。出力は ON に指定しないカラム、
    /// NAME カラム、VALUE カラムの順になる。
    fn bind_unpivot(
        &mut self,
        source: &'a TableFactor,
        on: &'a [Ident],
        name_column: &'a Ident,
        value_column: &'a Ident,
        span: Span,
    ) -> Result<(LogicalPlan, Scope), BindError> {
        let (source_plan, source_scope) = self.bind_table_factor(source)?;
        let mut on_indices = Vec::with_capacity(on.len());
        for column in on {
            match resolve_in_scope(&source_scope, None, column, column.span)? {
                ColumnResolution::Found(index) => on_indices.push((column, index)),
                ColumnResolution::NotFound => {
                    return Err(BindError::new(
                        BindErrorKind::UnknownColumn,
                        column.span,
                        format!("UNPIVOT column not found: {}", column.value),
                    ));
                }
                ColumnResolution::QualifierNotFound => {
                    return Err(BindError::new(
                        BindErrorKind::UnknownTable,
                        column.span,
                        format!("unknown table or alias: {}", column.value),
                    ));
                }
            }
        }
        let Some((_, first_index)) = on_indices.first() else {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                span,
                "UNPIVOT requires at least one column",
            ));
        };
        let mut common_type = source_scope.columns[*first_index].data_type;
        for (column, index) in on_indices.iter().skip(1) {
            let data_type = source_scope.columns[*index].data_type;
            let Some(common) = cast::common_type(common_type, data_type) else {
                return Err(BindError::new(
                    BindErrorKind::Type,
                    column.span,
                    format!(
                        "UNPIVOT columns have no common type: left={common_type}, right={data_type}"
                    ),
                ));
            };
            common_type = common;
        }
        let identity: Vec<usize> = (0..source_scope.columns.len())
            .filter(|index| !on_indices.iter().any(|(_, selected)| selected == index))
            .collect();
        let mut existing_names: Vec<String> = identity
            .iter()
            .map(|index| source_scope.columns[*index].name.clone())
            .collect();
        let name_name = unique_column_name(&name_column.value, &mut existing_names);
        let value_name = unique_column_name(&value_column.value, &mut existing_names);

        let mut branches = Vec::with_capacity(on_indices.len());
        for (_, index) in &on_indices {
            let source_column = &source_scope.columns[*index];
            let predicate = BoundExpr::IsNull {
                expr: Box::new(BoundExpr::Column {
                    index: *index,
                    data_type: source_column.data_type,
                }),
                negated: true,
            };
            let filtered = LogicalPlan::Filter {
                input: Box::new(source_plan.clone()),
                predicate,
            };
            let mut expressions = Vec::with_capacity(identity.len() + 2);
            for identity_index in &identity {
                let identity_column = &source_scope.columns[*identity_index];
                expressions.push(BoundExpr::Column {
                    index: *identity_index,
                    data_type: identity_column.data_type,
                });
            }
            expressions.push(BoundExpr::Literal {
                value: Value::Varchar(source_column.name.clone()),
            });
            let value = BoundExpr::Column {
                index: *index,
                data_type: source_column.data_type,
            };
            let value = if source_column.data_type == common_type {
                value
            } else {
                BoundExpr::Cast {
                    expr: Box::new(value),
                    to: common_type,
                    try_cast: false,
                }
            };
            expressions.push(value);
            branches.push(LogicalPlan::Project {
                input: Box::new(filtered),
                expressions,
                visible: identity.len() + 2,
            });
        }
        let mut branches = branches.into_iter();
        let mut plan = branches.next().expect("UNPIVOT は 1 つ以上のカラムを持つ");
        for branch in branches {
            plan = LogicalPlan::SetOperation {
                left: Box::new(plan),
                right: Box::new(branch),
                operator: SetOperator::Union,
                all: true,
            };
        }
        let mut columns = Vec::with_capacity(identity.len() + 2);
        for index in &identity {
            let column = &source_scope.columns[*index];
            columns.push(ScopeColumn {
                qualifier: String::new(),
                name: column.name.clone(),
                data_type: column.data_type,
                nullable: column.nullable,
            });
        }
        columns.push(ScopeColumn {
            qualifier: String::new(),
            name: name_name,
            data_type: Type::Varchar,
            nullable: false,
        });
        columns.push(ScopeColumn {
            qualifier: String::new(),
            name: value_name,
            data_type: common_type,
            nullable: false,
        });
        Ok((plan, Scope { columns }))
    }

    /// PIVOT の対象を束縛する。
    ///
    /// ON のカラムと集計で使わないカラム、または明示した GROUP BY で
    /// グループ化し、ON の値ごとに FILTER 付きの集計を作る。IN を明示した
    /// 値だけを列にする。
    fn bind_pivot(
        &mut self,
        source: &'a TableFactor,
        on: &'a Ident,
        values: &'a [PivotValue],
        aggregates: &'a [PivotAggregate],
        group_by: &'a [Expr],
        alias: Option<&'a Alias>,
    ) -> Result<(LogicalPlan, Scope), BindError> {
        let (source_plan, source_scope) = self.bind_table_factor(source)?;
        let on_index = match resolve_in_scope(&source_scope, None, on, on.span)? {
            ColumnResolution::Found(index) => index,
            ColumnResolution::NotFound => {
                return Err(BindError::new(
                    BindErrorKind::UnknownColumn,
                    on.span,
                    format!("PIVOT column not found: {}", on.value),
                ));
            }
            ColumnResolution::QualifierNotFound => {
                return Err(BindError::new(
                    BindErrorKind::UnknownTable,
                    on.span,
                    format!("unknown table or alias: {}", on.value),
                ));
            }
        };
        let on_type = source_scope.columns[on_index].data_type;

        // IN の値はカラムを参照しない定数式として束縛し、ON のカラムの型へそろえる。
        let saved_scope = core::mem::take(&mut self.scope);
        let saved_outer_scopes = core::mem::take(&mut self.outer_scopes);
        let saved_aggregates = core::mem::take(&mut self.aggregates);
        let saved_windows = core::mem::take(&mut self.windows);
        let mut bound_values = Vec::with_capacity(values.len());
        let mut bind_result: Result<(), BindError> = Ok(());
        for value in values {
            match self.bind_expr(&value.expr, FILTER_CONTEXT) {
                Ok(bound) => match cast_explicit_to(bound, on_type, value.span) {
                    Ok(bound) => {
                        let name = value
                            .alias
                            .as_ref()
                            .map(|alias| alias.value.clone())
                            .unwrap_or_else(|| pivot_value_name(&value.expr));
                        bound_values.push((bound, name));
                    }
                    Err(error) => {
                        bind_result = Err(error);
                        break;
                    }
                },
                Err(error) => {
                    bind_result = Err(error);
                    break;
                }
            }
        }
        self.scope = saved_scope;
        self.outer_scopes = saved_outer_scopes;
        self.aggregates = saved_aggregates;
        self.windows = saved_windows;
        bind_result?;

        // 集計は元のテーブルのスコープで束縛し、あとで値ごとの FILTER を足す。
        let saved_scope = core::mem::replace(&mut self.scope, source_scope.clone());
        let saved_outer_scopes = core::mem::take(&mut self.outer_scopes);
        let saved_aggregates = core::mem::take(&mut self.aggregates);
        let saved_windows = core::mem::take(&mut self.windows);
        let mut aggregate_infos = Vec::with_capacity(aggregates.len());
        let mut bind_result: Result<(), BindError> = Ok(());
        for aggregate in aggregates {
            match self.bind_expr(&aggregate.expr, HAVING_CONTEXT) {
                Ok(BoundExpr::Aggregate {
                    function,
                    arguments,
                    distinct,
                    filter,
                    data_type,
                    ..
                }) => {
                    aggregate_infos.push(PivotAggregateInfo {
                        function,
                        arguments,
                        distinct,
                        filter,
                        data_type,
                        alias: aggregate.alias.as_ref().map(|alias| alias.value.clone()),
                        display_name: format_expr(&aggregate.expr, &source_scope.table_schema()),
                    });
                }
                Ok(_) => {
                    bind_result = Err(BindError::new(
                        BindErrorKind::Type,
                        aggregate.expr.span(),
                        "PIVOT USING requires an aggregate expression",
                    ));
                    break;
                }
                Err(error) => {
                    bind_result = Err(error);
                    break;
                }
            }
        }
        self.scope = saved_scope;
        self.outer_scopes = saved_outer_scopes;
        self.aggregates = saved_aggregates;
        self.windows = saved_windows;
        bind_result?;

        let (group_exprs, group_names) = if group_by.is_empty() {
            // ON のカラムと集計の引数で使わないカラムをグループキーにする。
            let mut excluded = vec![false; source_scope.columns.len()];
            excluded[on_index] = true;
            for info in &aggregate_infos {
                for argument in &info.arguments {
                    let mut columns = Vec::new();
                    collect_bound_columns(argument, &mut columns);
                    for index in columns {
                        if let Some(slot) = excluded.get_mut(index) {
                            *slot = true;
                        }
                    }
                }
            }
            let mut exprs = Vec::new();
            let mut names = Vec::new();
            for (index, column) in source_scope.columns.iter().enumerate() {
                if excluded[index] {
                    continue;
                }
                exprs.push(BoundExpr::Column {
                    index,
                    data_type: column.data_type,
                });
                names.push(column.name.clone());
            }
            (exprs, names)
        } else {
            let saved_scope = core::mem::replace(&mut self.scope, source_scope.clone());
            let saved_outer_scopes = core::mem::take(&mut self.outer_scopes);
            let saved_aggregates = core::mem::take(&mut self.aggregates);
            let saved_windows = core::mem::take(&mut self.windows);
            let mut exprs = Vec::new();
            let mut names = Vec::new();
            let mut bind_result: Result<(), BindError> = Ok(());
            for expr in group_by {
                match self.bind_expr(expr, FILTER_CONTEXT) {
                    Ok(bound) => {
                        let name = match &bound {
                            BoundExpr::Column { index, .. } => {
                                source_scope.columns[*index].name.clone()
                            }
                            _ => format_expr(expr, &source_scope.table_schema()),
                        };
                        exprs.push(bound);
                        names.push(name);
                    }
                    Err(error) => {
                        bind_result = Err(error);
                        break;
                    }
                }
            }
            self.scope = saved_scope;
            self.outer_scopes = saved_outer_scopes;
            self.aggregates = saved_aggregates;
            self.windows = saved_windows;
            bind_result?;
            (exprs, names)
        };

        let qualifier = alias.map(|alias| alias.value.clone()).unwrap_or_default();
        let mut existing_names = Vec::new();
        let mut output_group_names = Vec::new();
        for name in &group_names {
            output_group_names.push(unique_column_name(name, &mut existing_names));
        }
        let mut aggregate_calls = Vec::new();
        let mut pivot_columns = Vec::new();
        for (value, value_name) in &bound_values {
            for info in &aggregate_infos {
                let pivot_filter = BoundExpr::Binary {
                    op: BinaryOp::IsNotDistinctFrom,
                    left: Box::new(BoundExpr::Column {
                        index: on_index,
                        data_type: on_type,
                    }),
                    right: Box::new(value.clone()),
                    result: Type::Boolean,
                };
                let filter = match &info.filter {
                    Some(filter) => BoundExpr::Binary {
                        op: BinaryOp::And,
                        left: filter.clone(),
                        right: Box::new(pivot_filter),
                        result: Type::Boolean,
                    },
                    None => pivot_filter,
                };
                aggregate_calls.push(AggregateCall {
                    function: info.function,
                    arguments: info.arguments.clone(),
                    distinct: info.distinct,
                    filter: Some(Box::new(filter)),
                    data_type: info.data_type,
                });
                let suffix = if let Some(alias) = &info.alias {
                    Some(alias.clone())
                } else if aggregate_infos.len() == 1 {
                    None
                } else {
                    Some(info.display_name.clone())
                };
                let base = match suffix {
                    Some(suffix) => format!("{value_name}_{suffix}"),
                    None => value_name.clone(),
                };
                let name = unique_column_name(&base, &mut existing_names);
                pivot_columns.push((name, info.data_type));
            }
        }
        let mut columns = Vec::with_capacity(output_group_names.len() + pivot_columns.len());
        for (name, expr) in output_group_names.iter().zip(&group_exprs) {
            columns.push(ScopeColumn {
                qualifier: qualifier.clone(),
                name: name.clone(),
                data_type: expr.data_type(),
                nullable: true,
            });
        }
        for (name, data_type) in pivot_columns {
            columns.push(ScopeColumn {
                qualifier: qualifier.clone(),
                name,
                data_type,
                nullable: true,
            });
        }
        let plan = LogicalPlan::Aggregate {
            input: Box::new(source_plan),
            group_by: group_exprs,
            aggregates: aggregate_calls,
        };
        Ok((plan, Scope { columns }))
    }

    /// VALUES の行を束縛し、Values プランとスコープを作る。
    fn bind_values(
        &mut self,
        rows: &'a [Vec<Expr>],
        alias: Option<&'a Alias>,
        columns: &'a [Ident],
        span: Span,
    ) -> Result<(LogicalPlan, Scope), BindError> {
        let Some(first_row) = rows.first() else {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                span,
                "VALUES requires at least one row",
            ));
        };
        let column_count = first_row.len();
        if column_count == 0 {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                span,
                "VALUES requires at least one column",
            ));
        }
        if !columns.is_empty() && columns.len() != column_count {
            return Err(BindError::new(
                BindErrorKind::Type,
                span,
                format!(
                    "VALUES column alias count mismatch: aliases={}, columns={column_count}",
                    columns.len()
                ),
            ));
        }
        // VALUES の式は外側のカラムを参照できない。集計とウィンドウも書けない。
        let saved_scope = core::mem::take(&mut self.scope);
        let saved_outer_scopes = core::mem::take(&mut self.outer_scopes);
        let saved_aggregates = core::mem::take(&mut self.aggregates);
        let saved_windows = core::mem::take(&mut self.windows);
        let mut bound_rows = Vec::with_capacity(rows.len());
        let mut bind_result: Result<(), BindError> = Ok(());
        for row in rows {
            if row.len() != column_count {
                bind_result = Err(BindError::new(
                    BindErrorKind::Type,
                    row.first().map(Expr::span).unwrap_or(span),
                    format!(
                        "VALUES row column count mismatch: expected={column_count}, actual={}",
                        row.len()
                    ),
                ));
                break;
            }
            let mut bound_row = Vec::with_capacity(row.len());
            for expr in row {
                match self.bind_expr(expr, FILTER_CONTEXT) {
                    Ok(bound) => bound_row.push(bound),
                    Err(error) => {
                        bind_result = Err(error);
                        break;
                    }
                }
            }
            if bind_result.is_err() {
                break;
            }
            bound_rows.push(bound_row);
        }
        self.scope = saved_scope;
        self.outer_scopes = saved_outer_scopes;
        self.aggregates = saved_aggregates;
        self.windows = saved_windows;
        bind_result?;

        let mut data_types = Vec::with_capacity(column_count);
        for column_index in 0..column_count {
            let mut common = bound_rows[0][column_index].data_type();
            for row in bound_rows.iter().skip(1) {
                let data_type = row[column_index].data_type();
                let Some(next) = cast::common_type(common, data_type) else {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        span,
                        format!(
                            "VALUES columns have no common type: left={common}, right={data_type}"
                        ),
                    ));
                };
                common = next;
            }
            data_types.push(common);
        }
        let mut casted_rows = Vec::with_capacity(bound_rows.len());
        for row in bound_rows {
            let mut casted_row = Vec::with_capacity(row.len());
            for (expr, data_type) in row.into_iter().zip(&data_types) {
                casted_row.push(cast_explicit_to(expr, *data_type, span)?);
            }
            casted_rows.push(casted_row);
        }
        let qualifier = alias.map(|alias| alias.value.clone()).unwrap_or_default();
        let names: Vec<String> = if columns.is_empty() {
            (0..column_count)
                .map(|index| format!("col{index}"))
                .collect()
        } else {
            columns.iter().map(|column| column.value.clone()).collect()
        };
        let scope_columns = names
            .iter()
            .zip(&data_types)
            .map(|(name, data_type)| ScopeColumn {
                qualifier: qualifier.clone(),
                name: name.clone(),
                data_type: *data_type,
                nullable: true,
            })
            .collect();
        Ok((
            LogicalPlan::Values {
                rows: casted_rows,
                data_types,
            },
            Scope {
                columns: scope_columns,
            },
        ))
    }

    /// 名前から CTE を探す。
    fn find_cte(&self, name: &str) -> Option<CteBinding> {
        self.ctes
            .iter()
            .rev()
            .find(|cte| cte.name.eq_ignore_ascii_case(name))
            .cloned()
    }

    /// サブクエリの SELECT を、独立した binder で束縛する。
    ///
    /// `allow_outer` が true の場合は、外側の問い合わせのカラムを参照できる。
    /// FROM の派生テーブルは外側を参照できないため false にする。
    fn bind_subquery(
        &mut self,
        select: &'a SelectStatement,
        allow_outer: bool,
    ) -> Result<QueryPlan, BindError> {
        let mut binder = Binder::new(self.catalog, self.now_micros);
        binder.ctes = self.ctes.clone();
        if allow_outer {
            let mut outer_scopes = Vec::with_capacity(self.outer_scopes.len() + 1);
            outer_scopes.push(self.scope.clone());
            outer_scopes.extend(self.outer_scopes.iter().cloned());
            binder.outer_scopes = outer_scopes;
        }
        binder.bind_select(select)
    }

    /// テーブル参照を束縛し、スキャンとスコープを作る。
    fn bind_table_ref(&self, table_ref: &TableRef) -> Result<(LogicalPlan, Scope), BindError> {
        let schema = self
            .catalog
            .iter()
            .find(|schema| schema.name.eq_ignore_ascii_case(&table_ref.name.value))
            .ok_or_else(|| {
                BindError::new(
                    BindErrorKind::UnknownTable,
                    table_ref.name.span,
                    format!("unknown table: {}", table_ref.name.value),
                )
            })?;
        let qualifier = table_ref
            .alias
            .as_ref()
            .map_or(schema.name.as_str(), |alias| alias.value.as_str());
        let columns = schema
            .columns
            .iter()
            .map(|column| ScopeColumn {
                qualifier: qualifier.to_string(),
                name: column.name.clone(),
                data_type: column.data_type,
                nullable: column.nullable,
            })
            .collect();
        let plan = LogicalPlan::Scan {
            table: schema.name.clone(),
            columns: (0..schema.columns.len()).collect(),
            predicate: None,
            row_limit: None,
        };
        Ok((plan, Scope { columns }))
    }

    /// 選択リストを束縛する。
    fn bind_select_list(
        &mut self,
        select: &'a SelectStatement,
    ) -> Result<Vec<BoundSelectItem>, BindError> {
        let mut items = Vec::new();
        for item in &select.select_list {
            match &item.expr {
                SelectExpr::Wildcard => {
                    if matches!(select.from, TableFactor::SingleRow { .. }) {
                        return Err(BindError::new(
                            BindErrorKind::Unsupported,
                            item.span,
                            "wildcard requires a FROM clause",
                        ));
                    }
                    self.expand_wildcard(None, item.span, &mut items)?;
                }
                SelectExpr::QualifiedWildcard(qualifier) => {
                    self.expand_wildcard(Some(&qualifier.value), item.span, &mut items)?;
                }
                SelectExpr::Expr(expr) => {
                    let bound = self.bind_expr(expr, SELECT_CONTEXT)?;
                    let output_name = if let Some(alias) = &item.alias {
                        alias.value.clone()
                    } else {
                        self.output_name_of(expr, &bound)
                    };
                    let alias = item.alias.as_ref().map(|alias| alias.value.clone());
                    items.push(BoundSelectItem {
                        expr: bound,
                        output_name,
                        alias,
                        span: item.span,
                    });
                }
            }
        }
        if items.is_empty() {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                select.span,
                "select list is empty",
            ));
        }
        Ok(items)
    }

    /// すべてのカラムを選択リストへ展開する。
    fn expand_wildcard(
        &self,
        qualifier: Option<&str>,
        span: Span,
        items: &mut Vec<BoundSelectItem>,
    ) -> Result<(), BindError> {
        if let Some(qualifier) = qualifier
            && !self
                .scope
                .columns
                .iter()
                .any(|column| column.qualifier.eq_ignore_ascii_case(qualifier))
        {
            return Err(BindError::new(
                BindErrorKind::UnknownTable,
                span,
                format!("unknown table or alias: {qualifier}"),
            ));
        }
        for (index, column) in self.scope.columns.iter().enumerate() {
            if let Some(qualifier) = qualifier
                && !column.qualifier.eq_ignore_ascii_case(qualifier)
            {
                continue;
            }
            items.push(BoundSelectItem {
                expr: BoundExpr::Column {
                    index,
                    data_type: column.data_type,
                },
                output_name: column.name.clone(),
                alias: None,
                span,
            });
        }
        Ok(())
    }

    /// 式の出力カラム名を返す。
    fn output_name_of(&self, expr: &Expr, bound: &BoundExpr) -> String {
        match (expr, bound) {
            (Expr::Column { .. }, BoundExpr::Column { index, .. }) => {
                self.scope.columns[*index].name.clone()
            }
            _ => format_expr(expr, &self.scope.table_schema()),
        }
    }

    /// GROUP BY の式を束縛する。
    fn bind_group_by(
        &mut self,
        expressions: &'a [Expr],
        select_items: &[BoundSelectItem],
    ) -> Result<Vec<BoundExpr>, BindError> {
        let mut group_by = Vec::new();
        for expr in expressions {
            let bound = self.bind_group_by_expr(expr, select_items)?;
            if contains_aggregate(&bound) {
                return Err(BindError::new(
                    BindErrorKind::Aggregate,
                    expr.span(),
                    "aggregate is not allowed in GROUP BY",
                ));
            }
            if contains_window(&bound) {
                return Err(BindError::new(
                    BindErrorKind::Unsupported,
                    expr.span(),
                    "window function is not allowed in GROUP BY",
                ));
            }
            if !group_by.iter().any(|existing| existing == &bound) {
                group_by.push(bound);
            }
        }
        Ok(group_by)
    }

    /// GROUP BY ALL のグループキーを選択リストから作る。
    ///
    /// DuckDB 2.0.1 と同じく、集計の外でカラムを参照する選択リストの式を
    /// すべてグループキーにする。定数式はキーにしない。集計と非集計のカラムが
    /// 混ざった式と、カラムを参照するウィンドウ式は拒否する。
    fn bind_group_by_all(
        &self,
        select_items: &[BoundSelectItem],
    ) -> Result<Vec<BoundExpr>, BindError> {
        let mut group_by = Vec::new();
        for item in select_items {
            if contains_window(&item.expr) {
                if expr_references_column(&item.expr, &self.windows, true) {
                    return Err(BindError::new(
                        BindErrorKind::Unsupported,
                        item.span,
                        "GROUP BY ALL cannot group on a window expression",
                    ));
                }
                continue;
            }
            if contains_aggregate(&item.expr) {
                if expr_references_column(&item.expr, &self.windows, false) {
                    return Err(BindError::new(
                        BindErrorKind::GroupBy,
                        item.span,
                        "GROUP BY ALL cannot mix aggregates with non-aggregated columns",
                    ));
                }
                continue;
            }
            if expr_references_column(&item.expr, &self.windows, false)
                && !group_by.iter().any(|existing| existing == &item.expr)
            {
                group_by.push(item.expr.clone());
            }
        }
        Ok(group_by)
    }

    /// GROUP BY の式 1 つを束縛する。
    fn bind_group_by_expr(
        &mut self,
        expr: &'a Expr,
        select_items: &[BoundSelectItem],
    ) -> Result<BoundExpr, BindError> {
        if let Some(value) = integer_literal_value(expr) {
            let index = ordinal_index(value, select_items.len(), expr.span(), "GROUP BY")?;
            return Ok(select_items[index].expr.clone());
        }
        if let Expr::Column {
            qualifier: None,
            name,
            ..
        } = expr
        {
            match self.resolve_column(None, name, expr.span()) {
                Ok(index) => {
                    let data_type = self.scope.columns[index].data_type;
                    return Ok(BoundExpr::Column { index, data_type });
                }
                Err(error) if error.kind == BindErrorKind::UnknownColumn => {
                    if let Some(index) =
                        self.select_alias_index(&name.value, select_items, expr.span())?
                    {
                        return Ok(select_items[index].expr.clone());
                    }
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        }
        self.bind_expr(expr, FILTER_CONTEXT)
    }

    /// ORDER BY の式を束縛する。
    fn bind_order_by(
        &mut self,
        expressions: &'a [OrderByExpr],
        select_items: &[BoundSelectItem],
        distinct: bool,
    ) -> Result<Vec<BoundOrderKey>, BindError> {
        let mut keys = Vec::new();
        for order in expressions {
            let key = if let Some(value) = integer_literal_value(&order.expr) {
                let index =
                    ordinal_index(value, select_items.len(), order.expr.span(), "ORDER BY")?;
                OrderKey::Output(index)
            } else if let Expr::Column {
                qualifier: None,
                name,
                ..
            } = &order.expr
            {
                if let Some(index) =
                    self.select_alias_index(&name.value, select_items, order.expr.span())?
                {
                    OrderKey::Output(index)
                } else {
                    self.bind_order_expression(&order.expr, select_items, distinct)?
                }
            } else {
                self.bind_order_expression(&order.expr, select_items, distinct)?
            };
            keys.push(BoundOrderKey {
                key,
                descending: order.descending,
                nulls_first: order.nulls_first.unwrap_or(false),
                span: order.span,
            });
        }
        Ok(keys)
    }

    /// DISTINCT ON の式を束縛する。
    ///
    /// 整数リテラルは選択リストの序数として扱い、それ以外は選択リストの別名を
    /// 参照できる式として束縛する。
    fn bind_distinct_on(
        &mut self,
        expressions: &'a [Expr],
        select_items: &[BoundSelectItem],
    ) -> Result<Vec<BoundExpr>, BindError> {
        let mut keys = Vec::new();
        for expr in expressions {
            if let Some(value) = integer_literal_value(expr) {
                let index = ordinal_index(value, select_items.len(), expr.span(), "DISTINCT ON")?;
                keys.push(select_items[index].expr.clone());
                continue;
            }
            keys.push(self.bind_expr(expr, SELECT_CONTEXT)?);
        }
        Ok(keys)
    }

    /// ORDER BY の式を束縛する。
    fn bind_order_expression(
        &mut self,
        expr: &'a Expr,
        select_items: &[BoundSelectItem],
        distinct: bool,
    ) -> Result<OrderKey, BindError> {
        let bound = self.bind_expr(expr, ORDER_CONTEXT)?;
        if let Some(index) = select_items.iter().position(|item| item.expr == bound) {
            return Ok(OrderKey::Output(index));
        }
        if distinct {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                expr.span(),
                "ORDER BY expression must appear in the select list when DISTINCT is used",
            ));
        }
        Ok(OrderKey::Expression(bound))
    }

    /// 選択リストの別名から位置を探す。
    fn select_alias_index(
        &self,
        name: &str,
        select_items: &[BoundSelectItem],
        span: Span,
    ) -> Result<Option<usize>, BindError> {
        let mut found = None;
        for (index, item) in select_items.iter().enumerate() {
            if let Some(alias) = &item.alias
                && alias.eq_ignore_ascii_case(name)
            {
                if found.is_some() {
                    return Err(BindError::new(
                        BindErrorKind::AmbiguousAlias,
                        span,
                        format!("alias is ambiguous: {name}"),
                    ));
                }
                found = Some(index);
            }
        }
        Ok(found)
    }

    /// 選択リストの別名から束縛済みの式を探す。
    ///
    /// QUALIFY と DISTINCT ON の束縛中だけ別名が登録されている。同じ名前の
    /// 別名が複数ある場合は曖昧として拒否する。
    fn resolve_select_alias(&self, name: &str, span: Span) -> Result<Option<BoundExpr>, BindError> {
        let mut found = None;
        for (alias, expr) in &self.select_aliases {
            if !alias.eq_ignore_ascii_case(name) {
                continue;
            }
            if found.is_some() {
                return Err(BindError::new(
                    BindErrorKind::AmbiguousAlias,
                    span,
                    format!("alias is ambiguous: {name}"),
                ));
            }
            found = Some(expr.clone());
        }
        Ok(found)
    }

    /// カラム参照を解決する。
    fn resolve_column(
        &self,
        qualifier: Option<&Ident>,
        name: &Ident,
        span: Span,
    ) -> Result<usize, BindError> {
        match resolve_in_scope(&self.scope, qualifier, name, span)? {
            ColumnResolution::Found(index) => Ok(index),
            ColumnResolution::NotFound => Err(BindError::new(
                BindErrorKind::UnknownColumn,
                name.span,
                format!("column not found: {}", name.value),
            )),
            ColumnResolution::QualifierNotFound => {
                let (span, table) = match qualifier {
                    Some(qualifier) => (qualifier.span, qualifier.value.as_str()),
                    None => (name.span, name.value.as_str()),
                };
                Err(BindError::new(
                    BindErrorKind::UnknownTable,
                    span,
                    format!("unknown table or alias: {table}"),
                ))
            }
        }
    }

    /// 外側のスコープからカラムを解決する。
    fn resolve_outer_column(
        &self,
        qualifier: Option<&Ident>,
        name: &Ident,
        span: Span,
    ) -> Result<Option<(usize, usize, Type)>, BindError> {
        for (level, scope) in self.outer_scopes.iter().enumerate() {
            match resolve_in_scope(scope, qualifier, name, span)? {
                ColumnResolution::Found(index) => {
                    let data_type = scope.columns[index].data_type;
                    return Ok(Some((level, index, data_type)));
                }
                ColumnResolution::QualifierNotFound => continue,
                ColumnResolution::NotFound => {
                    if qualifier.is_some() {
                        return Err(BindError::new(
                            BindErrorKind::UnknownColumn,
                            name.span,
                            format!("column not found: {}", name.value),
                        ));
                    }
                }
            }
        }
        Ok(None)
    }

    /// 式を束縛する。
    fn bind_expr(&mut self, expr: &'a Expr, context: BindContext) -> Result<BoundExpr, BindError> {
        match expr {
            Expr::Column {
                qualifier,
                name,
                span,
            } => {
                // DISTINCT ON では、修飾なしの名前が選択リストの別名に一致すれば
                // テーブルのカラムより別名を優先する。
                if qualifier.is_none()
                    && self.select_alias_mode == SelectAliasMode::Prefer
                    && let Some(alias) = self.resolve_select_alias(&name.value, *span)?
                {
                    return use_select_alias(alias, context, *span);
                }
                match self.resolve_column(qualifier.as_ref(), name, *span) {
                    Ok(index) => {
                        let data_type = self.scope.columns[index].data_type;
                        Ok(BoundExpr::Column { index, data_type })
                    }
                    Err(error)
                        if error.kind == BindErrorKind::UnknownTable
                            || (error.kind == BindErrorKind::UnknownColumn
                                && qualifier.is_none()) =>
                    {
                        // QUALIFY ではテーブルのカラムを優先し、見つからない場合だけ
                        // 選択リストの別名を使う。
                        if qualifier.is_none()
                            && self.select_alias_mode == SelectAliasMode::Fallback
                            && let Some(alias) = self.resolve_select_alias(&name.value, *span)?
                        {
                            return use_select_alias(alias, context, *span);
                        }
                        // 裸の current_timestamp などは、外側のカラムより優先する。
                        // 同じ名前のカラムが今のスコープにある場合は、上のカラム解決で
                        // 先に選ばれている。
                        if qualifier.is_none()
                            && let Some(kind) = CurrentTimeKind::from_bare_name(&name.value)
                        {
                            return self.current_time_literal(kind, *span);
                        }
                        match self.resolve_outer_column(qualifier.as_ref(), name, *span)? {
                            Some((level, index, data_type)) => Ok(BoundExpr::OuterColumn {
                                level,
                                index,
                                data_type,
                            }),
                            None => Err(error),
                        }
                    }
                    Err(error) => Err(error),
                }
            }
            Expr::Literal { literal, span } => self.bind_literal(literal, *span),
            Expr::List { elements, span } => {
                let mut bound = Vec::with_capacity(elements.len());
                for element in elements {
                    bound.push(self.bind_expr(element, context)?);
                }
                if bound.is_empty() {
                    return Ok(BoundExpr::List {
                        elements: bound,
                        element_type: ListElement::Null,
                        data_type: Type::List(ListElement::Null),
                    });
                }
                let (bound, common) = self.cast_operands_to_common(bound, *span)?;
                let Some(element_type) = ListElement::from_type(common) else {
                    return Err(BindError::new(
                        BindErrorKind::Unsupported,
                        *span,
                        "nested lists are not supported",
                    ));
                };
                Ok(BoundExpr::List {
                    elements: bound,
                    element_type,
                    data_type: Type::List(element_type),
                })
            }
            Expr::CurrentTime { kind, span } => self.current_time_literal(*kind, *span),
            Expr::Unary { op, expr, span } => {
                let inner = self.bind_expr(expr, context)?;
                let result = cast::unary_result_type(*op, inner.data_type())
                    .map_err(|error| BindError::from_type(error, *span))?;
                Ok(BoundExpr::Unary {
                    op: *op,
                    expr: Box::new(inner),
                    result,
                })
            }
            Expr::Binary {
                op,
                left,
                right,
                span,
            } => {
                let left = self.bind_expr(left, context)?;
                let right = self.bind_expr(right, context)?;
                self.bind_binary(*op, left, right, *span)
            }
            Expr::IsNull { expr, negated, .. } => {
                let inner = self.bind_expr(expr, context)?;
                Ok(BoundExpr::IsNull {
                    expr: Box::new(inner),
                    negated: *negated,
                })
            }
            Expr::InList {
                expr,
                list,
                negated,
                span,
            } => {
                let mut operands = Vec::new();
                operands.push(self.bind_expr(expr, context)?);
                for item in list {
                    operands.push(self.bind_expr(item, context)?);
                }
                let (operands, _common) = self.cast_operands_to_common(operands, *span)?;
                let mut iter = operands.into_iter();
                let Some(expr) = iter.next() else {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        "missing IN expression",
                    ));
                };
                let list = iter.collect();
                Ok(BoundExpr::InList {
                    expr: Box::new(expr),
                    list,
                    negated: *negated,
                })
            }
            Expr::Between {
                expr,
                low,
                high,
                negated,
                span,
            } => {
                let operands = vec![
                    self.bind_expr(expr, context)?,
                    self.bind_expr(low, context)?,
                    self.bind_expr(high, context)?,
                ];
                let (operands, _common) = self.cast_operands_to_common(operands, *span)?;
                let mut iter = operands.into_iter();
                let Some(expr) = iter.next() else {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        "missing BETWEEN expression",
                    ));
                };
                let Some(low) = iter.next() else {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        "missing BETWEEN lower bound",
                    ));
                };
                let Some(high) = iter.next() else {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        "missing BETWEEN upper bound",
                    ));
                };
                Ok(BoundExpr::Between {
                    expr: Box::new(expr),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated: *negated,
                })
            }
            Expr::Aggregate {
                function,
                argument,
                distinct,
                filter,
                span,
                ..
            } => {
                if context.in_aggregate {
                    return Err(BindError::new(
                        BindErrorKind::Aggregate,
                        *span,
                        "nested aggregate is not allowed",
                    ));
                }
                if !context.allow_aggregates {
                    return Err(BindError::new(
                        BindErrorKind::Aggregate,
                        *span,
                        "aggregate is not allowed here",
                    ));
                }
                let (mut arguments, argument_types) = match argument {
                    AggregateArgument::Star => {
                        if *function != AggregateFunction::Count {
                            return Err(BindError::new(
                                BindErrorKind::Aggregate,
                                *span,
                                format!("only count(*) accepts *: {}", function.name()),
                            ));
                        }
                        (Vec::new(), Vec::new())
                    }
                    AggregateArgument::Exprs(exprs) => {
                        let mut bound = Vec::new();
                        for expr in exprs {
                            bound.push(self.bind_expr(expr, AGGREGATE_ARGUMENT_CONTEXT)?);
                        }
                        let types = bound.iter().map(|argument| argument.data_type()).collect();
                        (bound, types)
                    }
                };
                let data_type = function
                    .return_type(&argument_types)
                    .map_err(|error| BindError::from_type(error, *span))?;
                normalize_aggregate_arguments(*function, &mut arguments, *span)?;
                if *distinct && arguments.is_empty() {
                    return Err(BindError::new(
                        BindErrorKind::Aggregate,
                        *span,
                        "DISTINCT is not allowed with *",
                    ));
                }
                let filter_expr = match filter {
                    Some(filter) => {
                        let bound = self.bind_expr(filter, AGGREGATE_ARGUMENT_CONTEXT)?;
                        require_boolean(&bound, filter.span(), "FILTER")?;
                        Some(bound)
                    }
                    None => None,
                };
                let index = self.aggregate_index(
                    *function,
                    &arguments,
                    data_type,
                    *distinct,
                    filter_expr.as_ref(),
                );
                Ok(BoundExpr::Aggregate {
                    index,
                    function: *function,
                    arguments,
                    distinct: *distinct,
                    filter: filter_expr.map(Box::new),
                    data_type,
                })
            }
            Expr::Subquery { select, span } => {
                let plan = self.bind_subquery(select, true)?;
                if plan.output_columns.len() != 1 {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        "scalar subquery must return exactly one column",
                    ));
                }
                let data_type = plan.output_columns[0].data_type;
                let plan = wrap_query_plan_visible(plan);
                Ok(BoundExpr::Subquery {
                    plan: Box::new(plan),
                    data_type,
                    span: *span,
                })
            }
            Expr::InSubquery {
                expr,
                select,
                negated,
                span,
            } => {
                let left = self.bind_expr(expr, context)?;
                let inner = self.bind_subquery(select, true)?;
                if inner.output_columns.len() != 1 {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        "IN subquery must return exactly one column",
                    ));
                }
                let right_type = inner.output_columns[0].data_type;
                let common = cast::common_type(left.data_type(), right_type).ok_or_else(|| {
                    BindError::no_common_type(*span, left.data_type(), right_type)
                })?;
                let left = cast_expr_to(left, common);
                let inner = cast_query_plan_column(inner, common);
                Ok(BoundExpr::InSubquery {
                    expr: Box::new(left),
                    plan: Box::new(inner),
                    negated: *negated,
                    span: *span,
                })
            }
            Expr::Exists { select, span } => {
                let plan = self.bind_subquery(select, true)?;
                let plan = wrap_query_plan_visible(plan);
                Ok(BoundExpr::Exists {
                    plan: Box::new(plan),
                    span: *span,
                })
            }
            Expr::Window {
                function,
                arguments,
                partition_by,
                order_by,
                frame,
                span,
            } => {
                if !context.allow_windows {
                    return Err(BindError::new(
                        BindErrorKind::Unsupported,
                        *span,
                        "window function is not allowed here",
                    ));
                }
                self.bind_window(
                    *function,
                    arguments,
                    partition_by,
                    order_by,
                    frame.as_ref(),
                    *span,
                )
            }
            Expr::Cast {
                expr,
                data_type,
                try_cast,
                span,
            } => {
                let inner = self.bind_expr(expr, context)?;
                if !cast::explicit_cast(inner.data_type(), *data_type) {
                    return Err(BindError::from_type(
                        cast::TypeError::UnsupportedExplicitCast {
                            from: inner.data_type(),
                            to: *data_type,
                        },
                        *span,
                    ));
                }
                Ok(BoundExpr::Cast {
                    expr: Box::new(inner),
                    to: *data_type,
                    try_cast: *try_cast,
                })
            }
            Expr::Case {
                operand,
                branches,
                else_expr,
                span,
            } => {
                let operand_span = operand.as_ref().map(|operand| operand.span());
                let operand = match operand {
                    Some(operand) => Some(self.bind_expr(operand, context)?),
                    None => None,
                };
                let mut conditions = Vec::new();
                let mut results = Vec::new();
                for (condition_expr, result_expr) in branches {
                    let condition = match &operand {
                        Some(operand) => {
                            let when_value = self.bind_expr(condition_expr, context)?;
                            let condition_span = match operand_span {
                                Some(operand_span) => {
                                    Span::new(operand_span.start(), condition_expr.span().end())
                                }
                                None => condition_expr.span(),
                            };
                            self.bind_binary(
                                BinaryOp::Eq,
                                operand.clone(),
                                when_value,
                                condition_span,
                            )?
                        }
                        None => {
                            let condition = self.bind_expr(condition_expr, context)?;
                            require_boolean(&condition, condition_expr.span(), "CASE WHEN")?;
                            condition
                        }
                    };
                    conditions.push(condition);
                    results.push(self.bind_expr(result_expr, context)?);
                }
                let has_else = else_expr.is_some();
                if let Some(else_expr) = else_expr {
                    results.push(self.bind_expr(else_expr, context)?);
                } else {
                    results.push(BoundExpr::Literal { value: Value::Null });
                }
                let (mut casted, data_type) = self.cast_operands_to_common(results, *span)?;
                let else_expr = if has_else {
                    casted.pop().map(Box::new)
                } else {
                    casted.pop();
                    None
                };
                Ok(BoundExpr::Case {
                    branches: conditions.into_iter().zip(casted).collect(),
                    else_expr,
                    data_type,
                })
            }
            Expr::Coalesce { arguments, span } => {
                if arguments.is_empty() {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        "COALESCE requires at least one argument",
                    ));
                }
                let mut bound = Vec::new();
                for argument in arguments {
                    bound.push(self.bind_expr(argument, context)?);
                }
                let (arguments, data_type) = self.cast_operands_to_common(bound, *span)?;
                Ok(BoundExpr::Coalesce {
                    arguments,
                    data_type,
                })
            }
            Expr::Function {
                function,
                arguments,
                span,
            } => {
                let mut bound = Vec::new();
                for argument in arguments {
                    bound.push(self.bind_expr(argument, context)?);
                }
                // time_bucket の幅は文字列リテラルを INTERVAL へ暗黙変換する。
                // DuckDB は VARCHAR の列や明示キャストを変換しないため、リテラルだけを扱う。
                if *function == ScalarFunction::TimeBucket {
                    let width_literal = match bound.first() {
                        Some(BoundExpr::Literal {
                            value: Value::Varchar(text),
                        }) => Some(text.clone()),
                        _ => None,
                    };
                    if let Some(text) = width_literal {
                        let parsed = interval::parse_interval(&text).map_err(|error| {
                            BindError::new(
                                BindErrorKind::Type,
                                *span,
                                format!("time_bucket width is not a valid interval: {error}"),
                            )
                        })?;
                        bound[0] = BoundExpr::Literal {
                            value: Value::Interval(parsed),
                        };
                    }
                }
                // time_bucket の 3 引数目が文字列リテラルで、2 引数目が DATE か
                // TIMESTAMP の場合は、offset と origin のどちらにも解釈できて
                // DuckDB と同じく曖昧になる。TIMESTAMPTZ ならタイムゾーンに一意に決まる。
                if *function == ScalarFunction::TimeBucket && bound.len() == 3 {
                    let timestamp_like =
                        matches!(bound[1].data_type(), Type::Date | Type::Timestamp);
                    let modifier_literal = matches!(
                        &bound[2],
                        BoundExpr::Literal {
                            value: Value::Varchar(_)
                        }
                    );
                    if timestamp_like && modifier_literal {
                        return Err(BindError::new(
                            BindErrorKind::Type,
                            *span,
                            "time_bucket modifier is ambiguous for a string literal",
                        ));
                    }
                }
                let argument_types: Vec<Type> =
                    bound.iter().map(|argument| argument.data_type()).collect();
                let mut data_type = function
                    .return_type(&argument_types)
                    .map_err(|error| BindError::from_type(error, *span))?;
                validate_scalar_function_arguments(*function, &bound, *span)?;
                // time_bucket の origin は DATE / TIMESTAMP / TIMESTAMPTZ を混ぜられる。
                // 結果型とオペランドの型をそろえるため、共通型へ変換してから実行する。
                if *function == ScalarFunction::TimeBucket && bound.len() == 3 {
                    let origin_like =
                        |ty: Type| matches!(ty, Type::Date | Type::Timestamp | Type::Timestamptz);
                    if origin_like(bound[1].data_type()) && origin_like(bound[2].data_type()) {
                        let time_arg = bound.remove(1);
                        let origin_arg = bound.remove(1);
                        bound.insert(1, cast_to(time_arg, data_type, *span)?);
                        bound.insert(2, cast_to(origin_arg, data_type, *span)?);
                    } else if matches!(bound[1].data_type(), Type::Date | Type::Timestamp)
                        && bound[2].data_type() == Type::Varchar
                    {
                        // DATE と TIMESTAMP に VARCHAR の 3 引数目を渡した場合は、
                        // タイムゾーンを適用するため TIMESTAMPTZ へ変換する。
                        let time_arg = bound.remove(1);
                        bound.insert(1, cast_to(time_arg, data_type, *span)?);
                    }
                }
                // date_diff と date_sub は DATE と TIMESTAMP 系を混ぜられる。
                // 混ぜた場合は TIMESTAMP 系の共通型へ変換してから実行する。
                if matches!(
                    *function,
                    ScalarFunction::DateDiff | ScalarFunction::DateSub
                ) && bound.len() == 3
                {
                    let target = match (bound[1].data_type(), bound[2].data_type()) {
                        (Type::Date, Type::Timestamp) | (Type::Timestamp, Type::Date) => {
                            Some(Type::Timestamp)
                        }
                        (Type::Date, Type::Timestamptz) | (Type::Timestamptz, Type::Date) => {
                            Some(Type::Timestamptz)
                        }
                        _ => None,
                    };
                    if let Some(target) = target {
                        let start = bound.remove(1);
                        let end = bound.remove(1);
                        bound.insert(1, cast_to(start, target, *span)?);
                        bound.insert(2, cast_to(end, target, *span)?);
                    }
                }
                // strptime は書式の内容で戻り値型が TIMESTAMP と TIMESTAMPTZ に分かれる。
                // DuckDB は書式が定数式であることを要求するが、Ake は文字列リテラルと
                // NULL だけを受け付け、書式の内容を束縛時に確認する。
                if matches!(
                    function,
                    ScalarFunction::Strptime | ScalarFunction::TryStrptime
                ) && let Some(Some(format)) = bound.get(1).and_then(bound_string_constant)
                    && strptime_format_is_timestamptz(format).unwrap_or(false)
                {
                    data_type = Type::Timestamptz;
                }
                // DuckDB の date_part は part が文字列リテラルなら、epoch と julian を除いて
                // BIGINT を返す。それ以外の part は DOUBLE を返す。
                let part_returns_integer = *function == ScalarFunction::DatePart
                    && bound
                        .first()
                        .and_then(bound_string_literal_value)
                        .and_then(DatePartSpec::from_name)
                        .is_some_and(DatePartSpec::returns_integer);
                let function = BoundExpr::Function {
                    function: *function,
                    arguments: bound,
                    data_type,
                };
                if part_returns_integer {
                    return Ok(BoundExpr::Cast {
                        expr: Box::new(function),
                        to: Type::Int64,
                        try_cast: false,
                    });
                }
                Ok(function)
            }
            Expr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
                span,
            } => {
                let expr = self.bind_expr(expr, context)?;
                let pattern = self.bind_expr(pattern, context)?;
                if !matches!(expr.data_type(), Type::Varchar | Type::Null) {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        format!("LIKE requires a string on the left: {}", expr.data_type()),
                    ));
                }
                if !matches!(pattern.data_type(), Type::Varchar | Type::Null) {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        *span,
                        format!("LIKE requires a string pattern: {}", pattern.data_type()),
                    ));
                }
                Ok(BoundExpr::Like {
                    expr: Box::new(expr),
                    pattern: Box::new(pattern),
                    negated: *negated,
                    case_insensitive: *case_insensitive,
                })
            }
            Expr::Parenthesized { expr, .. } => self.bind_expr(expr, context),
        }
    }

    /// ウィンドウ関数を束縛する。
    fn bind_window(
        &mut self,
        function: WindowFunction,
        arguments: &'a [Expr],
        partition_by: &'a [Expr],
        order_by: &'a [OrderByExpr],
        frame: Option<&WindowFrame>,
        span: Span,
    ) -> Result<BoundExpr, BindError> {
        let (bound_arguments, data_type, offset) = match function {
            WindowFunction::RowNumber
            | WindowFunction::Rank
            | WindowFunction::DenseRank
            | WindowFunction::CountStar => (Vec::new(), Type::Int64, None),
            WindowFunction::Aggregate(aggregate) => {
                let expected = aggregate.argument_count();
                if arguments.len() != expected {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        span,
                        format!("window aggregate requires {expected} arguments"),
                    ));
                }
                let mut bound_arguments = Vec::new();
                for argument in arguments {
                    bound_arguments.push(self.bind_expr(argument, WINDOW_ARGUMENT_CONTEXT)?);
                }
                let argument_types: Vec<Type> = bound_arguments
                    .iter()
                    .map(|argument| argument.data_type())
                    .collect();
                let data_type = aggregate
                    .return_type(&argument_types)
                    .map_err(|error| BindError::from_type(error, span))?;
                normalize_aggregate_arguments(aggregate, &mut bound_arguments, span)?;
                (bound_arguments, data_type, None)
            }
            WindowFunction::Lag | WindowFunction::Lead => {
                let Some(value_expr) = arguments.first() else {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        span,
                        "window function requires a value argument",
                    ));
                };
                let value = self.bind_expr(value_expr, WINDOW_ARGUMENT_CONTEXT)?;
                let offset = if let Some(offset_expr) = arguments.get(1) {
                    let offset = integer_literal_value(offset_expr).ok_or_else(|| {
                        BindError::new(
                            BindErrorKind::Type,
                            offset_expr.span(),
                            "window offset must be a non-negative integer literal",
                        )
                    })?;
                    if offset < 0 {
                        return Err(BindError::new(
                            BindErrorKind::Type,
                            offset_expr.span(),
                            "window offset must not be negative",
                        ));
                    }
                    usize::try_from(offset).map_err(|_| {
                        BindError::new(
                            BindErrorKind::Type,
                            offset_expr.span(),
                            "window offset is too large",
                        )
                    })?
                } else {
                    1
                };
                let (value, default, data_type) = if let Some(default_expr) = arguments.get(2) {
                    let default = self.bind_expr(default_expr, WINDOW_ARGUMENT_CONTEXT)?;
                    let common = cast::common_type(value.data_type(), default.data_type())
                        .ok_or_else(|| {
                            BindError::no_common_type(span, value.data_type(), default.data_type())
                        })?;
                    (
                        cast_expr_to(value, common),
                        Some(cast_expr_to(default, common)),
                        common,
                    )
                } else {
                    let data_type = value.data_type();
                    (value, None, data_type)
                };
                let mut bound_arguments = vec![value];
                if let Some(default) = default {
                    bound_arguments.push(default);
                }
                (bound_arguments, data_type, Some(offset))
            }
            WindowFunction::FirstValue | WindowFunction::LastValue => {
                let Some(value_expr) = arguments.first() else {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        span,
                        "window function requires a value argument",
                    ));
                };
                let value = self.bind_expr(value_expr, WINDOW_ARGUMENT_CONTEXT)?;
                let data_type = value.data_type();
                (vec![value], data_type, None)
            }
        };
        let mut bound_partition = Vec::new();
        for expr in partition_by {
            bound_partition.push(self.bind_expr(expr, WINDOW_ARGUMENT_CONTEXT)?);
        }
        let mut bound_order = Vec::new();
        for order in order_by {
            let expr = self.bind_expr(&order.expr, WINDOW_ARGUMENT_CONTEXT)?;
            bound_order.push(WindowOrder {
                expr,
                descending: order.descending,
                nulls_first: order.nulls_first.unwrap_or(false),
            });
        }
        let index = self.windows.len();
        if let Some(frame) = frame {
            validate_window_frame(frame, &bound_order, span)?;
        }
        self.windows.push(WindowCall {
            function,
            arguments: bound_arguments,
            partition_by: bound_partition,
            order_by: bound_order,
            frame: frame.cloned().map(Box::new),
            data_type,
            offset,
        });
        Ok(BoundExpr::Window { index, data_type })
    }

    /// リテラルを束縛する。
    fn bind_literal(&self, literal: &Literal, span: Span) -> Result<BoundExpr, BindError> {
        let value = match literal {
            Literal::Null => Value::Null,
            Literal::Boolean(value) => Value::Boolean(*value),
            Literal::Integer { value, natural } => match natural {
                Type::Int32 => Value::Int32(i32::try_from(*value).map_err(|_| {
                    BindError::new(
                        BindErrorKind::Type,
                        span,
                        "integer literal does not fit INTEGER",
                    )
                })?),
                Type::Int64 => Value::Int64(i64::try_from(*value).map_err(|_| {
                    BindError::new(
                        BindErrorKind::Type,
                        span,
                        "integer literal does not fit BIGINT",
                    )
                })?),
                Type::Int128 => Value::Int128(*value),
                _ => {
                    return Err(BindError::new(
                        BindErrorKind::Type,
                        span,
                        "integer literal has an invalid natural type",
                    ));
                }
            },
            Literal::Decimal(decimal) => Value::Decimal(*decimal),
            Literal::Float(value) => Value::Float64(*value),
            Literal::String(value) => Value::Varchar(value.clone()),
            Literal::Timestamp(value) => Value::Timestamp(*value),
            Literal::Timestamptz(value) => Value::Timestamptz(*value),
            Literal::Date(value) => Value::Date(*value),
            Literal::Time(value) => Value::Time(*value),
            Literal::Interval(value) => Value::Interval(*value),
        };
        Ok(BoundExpr::Literal { value })
    }

    /// 現在時刻の式をリテラルへ束縛する。
    ///
    /// 時計を持たないため、時刻は `bind_with_now` で渡されたものだけを使う。
    /// 時刻が渡されていない場合は束縛エラーにする。
    fn current_time_literal(
        &self,
        kind: CurrentTimeKind,
        span: Span,
    ) -> Result<BoundExpr, BindError> {
        let Some(now_micros) = self.now_micros else {
            return Err(BindError::new(
                BindErrorKind::Unsupported,
                span,
                "current time is not available",
            ));
        };
        let value = match kind.data_type() {
            Type::Timestamptz => Value::Timestamptz(now_micros),
            Type::Timestamp => Value::Timestamp(now_micros),
            Type::Date => {
                Value::Date(crate::time::date_from_micros(now_micros).map_err(|error| {
                    BindError::new(
                        BindErrorKind::Type,
                        span,
                        format!("current time is out of date range: {error}"),
                    )
                })?)
            }
            Type::Time => Value::Time(crate::time::time_from_micros(now_micros)),
            _ => {
                return Err(BindError::new(
                    BindErrorKind::Unsupported,
                    span,
                    "unsupported current time type",
                ));
            }
        };
        Ok(BoundExpr::Literal { value })
    }

    /// 二項演算を束縛する。
    fn bind_binary(
        &mut self,
        op: BinaryOp,
        left: BoundExpr,
        right: BoundExpr,
        span: Span,
    ) -> Result<BoundExpr, BindError> {
        let mut operands = [left, right];
        adapt_integer_literals(&mut operands);
        let [left, right] = operands;
        if op.is_comparison() {
            let (left, right, _common) = self.cast_pair_to_common(left, right, span)?;
            return Ok(BoundExpr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
                result: Type::Boolean,
            });
        }
        let types = cast::binary_operation_types(op, left.data_type(), right.data_type())
            .map_err(|error| BindError::from_type(error, span))?;
        let left = cast_to(left, types.left, span)?;
        let right = cast_to(right, types.right, span)?;
        Ok(BoundExpr::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
            result: types.result,
        })
    }

    /// 2 つのオペランドを共通型へ変換する。
    fn cast_pair_to_common(
        &self,
        left: BoundExpr,
        right: BoundExpr,
        span: Span,
    ) -> Result<(BoundExpr, BoundExpr, Type), BindError> {
        let left_type = left.data_type();
        let right_type = right.data_type();
        let common = cast::common_type(left_type, right_type)
            .ok_or_else(|| BindError::no_common_type(span, left_type, right_type))?;
        let left = cast_to(left, common, span)?;
        let right = cast_to(right, common, span)?;
        Ok((left, right, common))
    }

    /// 複数のオペランドを共通型へ変換する。
    fn cast_operands_to_common(
        &self,
        mut operands: Vec<BoundExpr>,
        span: Span,
    ) -> Result<(Vec<BoundExpr>, Type), BindError> {
        adapt_integer_literals(&mut operands);
        let mut common = None;
        for operand in &operands {
            let data_type = operand.data_type();
            common = match common {
                None => Some(data_type),
                Some(current) => match cast::common_type(current, data_type) {
                    Some(next) => Some(next),
                    None => return Err(BindError::no_common_type(span, current, data_type)),
                },
            };
        }
        let common = common
            .ok_or_else(|| BindError::new(BindErrorKind::Type, span, "no operands to compare"))?;
        let mut casted = Vec::new();
        for operand in operands {
            casted.push(cast_to(operand, common, span)?);
        }
        Ok((casted, common))
    }

    /// 集計の位置を返す。同じ集計は再利用する。
    fn aggregate_index(
        &mut self,
        function: AggregateFunction,
        arguments: &[BoundExpr],
        data_type: Type,
        distinct: bool,
        filter: Option<&BoundExpr>,
    ) -> usize {
        if let Some(index) = self.aggregates.iter().position(|call| {
            call.function == function
                && call.arguments.as_slice() == arguments
                && call.data_type == data_type
                && call.distinct == distinct
                && call.filter.as_deref() == filter
        }) {
            return index;
        }
        let index = self.aggregates.len();
        self.aggregates.push(AggregateCall {
            function,
            arguments: arguments.to_vec(),
            distinct,
            filter: filter.cloned().map(Box::new),
            data_type,
        });
        index
    }

    /// 集計の出力を参照する式へ書き換える。
    fn rewrite_grouped(
        &self,
        expr: &BoundExpr,
        group_by: &[BoundExpr],
        span: Span,
    ) -> Result<BoundExpr, BindError> {
        if let Some(index) = group_by.iter().position(|group| group == expr) {
            return Ok(BoundExpr::Column {
                index,
                data_type: expr.data_type(),
            });
        }
        match expr {
            BoundExpr::Aggregate {
                index, data_type, ..
            } => Ok(BoundExpr::Column {
                index: group_by.len() + *index,
                data_type: *data_type,
            }),
            BoundExpr::Column { index, .. } => Err(BindError::new(
                BindErrorKind::GroupBy,
                span,
                format!(
                    "column must appear in GROUP BY or be part of an aggregate: {}",
                    self.scope.columns[*index].name
                ),
            )),
            BoundExpr::Literal { .. } => Ok(expr.clone()),
            BoundExpr::List {
                elements,
                element_type,
                data_type,
            } => Ok(BoundExpr::List {
                elements: elements
                    .iter()
                    .map(|element| self.rewrite_grouped(element, group_by, span))
                    .collect::<Result<Vec<_>, _>>()?,
                element_type: *element_type,
                data_type: *data_type,
            }),
            BoundExpr::Cast { expr, to, try_cast } => Ok(BoundExpr::Cast {
                expr: Box::new(self.rewrite_grouped(expr, group_by, span)?),
                to: *to,
                try_cast: *try_cast,
            }),
            BoundExpr::Binary {
                op,
                left,
                right,
                result,
            } => Ok(BoundExpr::Binary {
                op: *op,
                left: Box::new(self.rewrite_grouped(left, group_by, span)?),
                right: Box::new(self.rewrite_grouped(right, group_by, span)?),
                result: *result,
            }),
            BoundExpr::Unary { op, expr, result } => Ok(BoundExpr::Unary {
                op: *op,
                expr: Box::new(self.rewrite_grouped(expr, group_by, span)?),
                result: *result,
            }),
            BoundExpr::IsNull { expr, negated } => Ok(BoundExpr::IsNull {
                expr: Box::new(self.rewrite_grouped(expr, group_by, span)?),
                negated: *negated,
            }),
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => {
                let expr = Box::new(self.rewrite_grouped(expr, group_by, span)?);
                let mut rewritten = Vec::new();
                for item in list {
                    rewritten.push(self.rewrite_grouped(item, group_by, span)?);
                }
                Ok(BoundExpr::InList {
                    expr,
                    list: rewritten,
                    negated: *negated,
                })
            }
            BoundExpr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let expr = Box::new(self.rewrite_grouped(expr, group_by, span)?);
                let low = Box::new(self.rewrite_grouped(low, group_by, span)?);
                let high = Box::new(self.rewrite_grouped(high, group_by, span)?);
                Ok(BoundExpr::Between {
                    expr,
                    low,
                    high,
                    negated: *negated,
                })
            }
            BoundExpr::OuterColumn { .. }
            | BoundExpr::Subquery { .. }
            | BoundExpr::Exists { .. }
            | BoundExpr::Window { .. } => Ok(expr.clone()),
            BoundExpr::InSubquery {
                expr,
                plan,
                negated,
                span,
            } => Ok(BoundExpr::InSubquery {
                expr: Box::new(self.rewrite_grouped(expr, group_by, *span)?),
                plan: plan.clone(),
                negated: *negated,
                span: *span,
            }),
            BoundExpr::Case {
                branches,
                else_expr,
                data_type,
            } => {
                let mut rewritten = Vec::new();
                for (condition, result) in branches {
                    rewritten.push((
                        self.rewrite_grouped(condition, group_by, span)?,
                        self.rewrite_grouped(result, group_by, span)?,
                    ));
                }
                let else_expr = match else_expr {
                    Some(else_expr) => {
                        Some(Box::new(self.rewrite_grouped(else_expr, group_by, span)?))
                    }
                    None => None,
                };
                Ok(BoundExpr::Case {
                    branches: rewritten,
                    else_expr,
                    data_type: *data_type,
                })
            }
            BoundExpr::Coalesce {
                arguments,
                data_type,
            } => {
                let mut rewritten = Vec::new();
                for argument in arguments {
                    rewritten.push(self.rewrite_grouped(argument, group_by, span)?);
                }
                Ok(BoundExpr::Coalesce {
                    arguments: rewritten,
                    data_type: *data_type,
                })
            }
            BoundExpr::Function {
                function,
                arguments,
                data_type,
            } => {
                let mut rewritten = Vec::new();
                for argument in arguments {
                    rewritten.push(self.rewrite_grouped(argument, group_by, span)?);
                }
                Ok(BoundExpr::Function {
                    function: *function,
                    arguments: rewritten,
                    data_type: *data_type,
                })
            }
            BoundExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => Ok(BoundExpr::Like {
                expr: Box::new(self.rewrite_grouped(expr, group_by, span)?),
                pattern: Box::new(self.rewrite_grouped(pattern, group_by, span)?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            }),
        }
    }

    /// ウィンドウ関数の結果を、ウィンドウが出力するカラム参照へ書き換える。
    fn rewrite_windows(
        &self,
        expr: &BoundExpr,
        base: usize,
        span: Span,
    ) -> Result<BoundExpr, BindError> {
        match expr {
            BoundExpr::Window { index, data_type } => Ok(BoundExpr::Column {
                index: base + *index,
                data_type: *data_type,
            }),
            BoundExpr::Column { .. }
            | BoundExpr::OuterColumn { .. }
            | BoundExpr::Literal { .. } => Ok(expr.clone()),
            BoundExpr::List {
                elements,
                element_type,
                data_type,
            } => Ok(BoundExpr::List {
                elements: elements
                    .iter()
                    .map(|element| self.rewrite_windows(element, base, span))
                    .collect::<Result<Vec<_>, _>>()?,
                element_type: *element_type,
                data_type: *data_type,
            }),
            BoundExpr::Cast { expr, to, try_cast } => Ok(BoundExpr::Cast {
                expr: Box::new(self.rewrite_windows(expr, base, span)?),
                to: *to,
                try_cast: *try_cast,
            }),
            BoundExpr::Binary {
                op,
                left,
                right,
                result,
            } => Ok(BoundExpr::Binary {
                op: *op,
                left: Box::new(self.rewrite_windows(left, base, span)?),
                right: Box::new(self.rewrite_windows(right, base, span)?),
                result: *result,
            }),
            BoundExpr::Unary { op, expr, result } => Ok(BoundExpr::Unary {
                op: *op,
                expr: Box::new(self.rewrite_windows(expr, base, span)?),
                result: *result,
            }),
            BoundExpr::IsNull { expr, negated } => Ok(BoundExpr::IsNull {
                expr: Box::new(self.rewrite_windows(expr, base, span)?),
                negated: *negated,
            }),
            BoundExpr::InList {
                expr,
                list,
                negated,
            } => {
                let expr = Box::new(self.rewrite_windows(expr, base, span)?);
                let mut rewritten = Vec::new();
                for item in list {
                    rewritten.push(self.rewrite_windows(item, base, span)?);
                }
                Ok(BoundExpr::InList {
                    expr,
                    list: rewritten,
                    negated: *negated,
                })
            }
            BoundExpr::Between {
                expr,
                low,
                high,
                negated,
            } => Ok(BoundExpr::Between {
                expr: Box::new(self.rewrite_windows(expr, base, span)?),
                low: Box::new(self.rewrite_windows(low, base, span)?),
                high: Box::new(self.rewrite_windows(high, base, span)?),
                negated: *negated,
            }),
            BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } => Ok(expr.clone()),
            BoundExpr::InSubquery {
                expr,
                plan,
                negated,
                span: inner_span,
            } => Ok(BoundExpr::InSubquery {
                expr: Box::new(self.rewrite_windows(expr, base, span)?),
                plan: plan.clone(),
                negated: *negated,
                span: *inner_span,
            }),
            BoundExpr::Aggregate { .. } => Err(BindError::new(
                BindErrorKind::Unsupported,
                span,
                "window function with aggregate is not supported",
            )),
            BoundExpr::Case {
                branches,
                else_expr,
                data_type,
            } => {
                let mut rewritten = Vec::new();
                for (condition, result) in branches {
                    rewritten.push((
                        self.rewrite_windows(condition, base, span)?,
                        self.rewrite_windows(result, base, span)?,
                    ));
                }
                let else_expr = match else_expr {
                    Some(else_expr) => Some(Box::new(self.rewrite_windows(else_expr, base, span)?)),
                    None => None,
                };
                Ok(BoundExpr::Case {
                    branches: rewritten,
                    else_expr,
                    data_type: *data_type,
                })
            }
            BoundExpr::Coalesce {
                arguments,
                data_type,
            } => {
                let mut rewritten = Vec::new();
                for argument in arguments {
                    rewritten.push(self.rewrite_windows(argument, base, span)?);
                }
                Ok(BoundExpr::Coalesce {
                    arguments: rewritten,
                    data_type: *data_type,
                })
            }
            BoundExpr::Function {
                function,
                arguments,
                data_type,
            } => {
                let mut rewritten = Vec::new();
                for argument in arguments {
                    rewritten.push(self.rewrite_windows(argument, base, span)?);
                }
                Ok(BoundExpr::Function {
                    function: *function,
                    arguments: rewritten,
                    data_type: *data_type,
                })
            }
            BoundExpr::Like {
                expr,
                pattern,
                negated,
                case_insensitive,
            } => Ok(BoundExpr::Like {
                expr: Box::new(self.rewrite_windows(expr, base, span)?),
                pattern: Box::new(self.rewrite_windows(pattern, base, span)?),
                negated: *negated,
                case_insensitive: *case_insensitive,
            }),
        }
    }
}

/// ORDER BY ALL の並びを、出力カラムすべてのキーにする。
fn order_by_all_keys(column_count: usize, order_by_all: &OrderByAll) -> Vec<BoundOrderKey> {
    (0..column_count)
        .map(|index| BoundOrderKey {
            key: OrderKey::Output(index),
            descending: order_by_all.descending,
            nulls_first: order_by_all.nulls_first.unwrap_or(false),
            span: order_by_all.span,
        })
        .collect()
}

/// 既存のカラム名と重複しない名前を返す。
///
/// DuckDB の UNPIVOT と同じく、重複する場合は `_1`、`_2` のように連番を付ける。
fn unique_column_name(base: &str, existing: &mut Vec<String>) -> String {
    let mut name = String::from(base);
    if existing
        .iter()
        .any(|other| other.eq_ignore_ascii_case(&name))
    {
        let mut suffix = 1usize;
        loop {
            name = format!("{base}_{suffix}");
            if !existing
                .iter()
                .any(|other| other.eq_ignore_ascii_case(&name))
            {
                break;
            }
            suffix += 1;
        }
    }
    existing.push(name.clone());
    name
}

/// PIVOT の値から出力カラム名を作る。
///
/// 文字列リテラルは引用符を外した値そのものを名前にする。それ以外は
/// 式の表示を名前にする。
fn pivot_value_name(expr: &Expr) -> String {
    if let Expr::Literal {
        literal: Literal::String(value),
        ..
    } = expr
    {
        return value.clone();
    }
    format_expr(
        expr,
        &TableSchema {
            name: String::new(),
            columns: Vec::new(),
        },
    )
}

/// 式が参照するカラムの位置を集める。
fn collect_bound_columns(expr: &BoundExpr, columns: &mut Vec<usize>) {
    match expr {
        BoundExpr::Column { index, .. } => columns.push(*index),
        BoundExpr::OuterColumn { .. } | BoundExpr::Literal { .. } | BoundExpr::Window { .. } => {}
        BoundExpr::List { elements, .. } => {
            for element in elements {
                collect_bound_columns(element, columns);
            }
        }
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => collect_bound_columns(expr, columns),
        BoundExpr::Binary { left, right, .. } => {
            collect_bound_columns(left, columns);
            collect_bound_columns(right, columns);
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_bound_columns(expr, columns);
            for item in list {
                collect_bound_columns(item, columns);
            }
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            collect_bound_columns(expr, columns);
            collect_bound_columns(low, columns);
            collect_bound_columns(high, columns);
        }
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            for argument in arguments {
                collect_bound_columns(argument, columns);
            }
            if let Some(filter) = filter {
                collect_bound_columns(filter, columns);
            }
        }
        BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } => {}
        BoundExpr::InSubquery { expr, .. } => collect_bound_columns(expr, columns),
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            for (condition, result) in branches {
                collect_bound_columns(condition, columns);
                collect_bound_columns(result, columns);
            }
            if let Some(else_expr) = else_expr {
                collect_bound_columns(else_expr, columns);
            }
        }
        BoundExpr::Coalesce { arguments, .. } | BoundExpr::Function { arguments, .. } => {
            for argument in arguments {
                collect_bound_columns(argument, columns);
            }
        }
        BoundExpr::Like { expr, pattern, .. } => {
            collect_bound_columns(expr, columns);
            collect_bound_columns(pattern, columns);
        }
    }
}

/// 式がカラムを参照するかどうかを返す。
///
/// `include_aggregates` が false の場合は集計関数の中をたどらない。集計の外に
/// あるカラム参照だけを見るときに使う。ウィンドウ関数は `windows` の定義を
/// たどり、引数と PARTITION BY と ORDER BY を確認する。
fn expr_references_column(
    expr: &BoundExpr,
    windows: &[WindowCall],
    include_aggregates: bool,
) -> bool {
    match expr {
        BoundExpr::Column { .. } | BoundExpr::OuterColumn { .. } => true,
        BoundExpr::Literal { .. } | BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } => false,
        BoundExpr::List { elements, .. } => elements
            .iter()
            .any(|element| expr_references_column(element, windows, include_aggregates)),
        BoundExpr::Window { index, .. } => windows.get(*index).is_some_and(|call| {
            call.arguments
                .iter()
                .any(|argument| expr_references_column(argument, windows, true))
                || call
                    .partition_by
                    .iter()
                    .any(|partition| expr_references_column(partition, windows, true))
                || call
                    .order_by
                    .iter()
                    .any(|order| expr_references_column(&order.expr, windows, true))
        }),
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            include_aggregates
                && (arguments
                    .iter()
                    .any(|argument| expr_references_column(argument, windows, include_aggregates))
                    || filter.as_deref().is_some_and(|filter| {
                        expr_references_column(filter, windows, include_aggregates)
                    }))
        }
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => {
            expr_references_column(expr, windows, include_aggregates)
        }
        BoundExpr::Binary { left, right, .. } => {
            expr_references_column(left, windows, include_aggregates)
                || expr_references_column(right, windows, include_aggregates)
        }
        BoundExpr::InList { expr, list, .. } => {
            expr_references_column(expr, windows, include_aggregates)
                || list
                    .iter()
                    .any(|item| expr_references_column(item, windows, include_aggregates))
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            expr_references_column(expr, windows, include_aggregates)
                || expr_references_column(low, windows, include_aggregates)
                || expr_references_column(high, windows, include_aggregates)
        }
        BoundExpr::InSubquery { expr, .. } => {
            expr_references_column(expr, windows, include_aggregates)
        }
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            branches.iter().any(|(condition, result)| {
                expr_references_column(condition, windows, include_aggregates)
                    || expr_references_column(result, windows, include_aggregates)
            }) || else_expr.as_deref().is_some_and(|else_expr| {
                expr_references_column(else_expr, windows, include_aggregates)
            })
        }
        BoundExpr::Coalesce { arguments, .. } => arguments
            .iter()
            .any(|argument| expr_references_column(argument, windows, include_aggregates)),
        BoundExpr::Function { arguments, .. } => arguments
            .iter()
            .any(|argument| expr_references_column(argument, windows, include_aggregates)),
        BoundExpr::Like { expr, pattern, .. } => {
            expr_references_column(expr, windows, include_aggregates)
                || expr_references_column(pattern, windows, include_aggregates)
        }
    }
}

/// 選択リストの別名を、その文脈で使えるか確かめて返す。
fn use_select_alias(
    alias: BoundExpr,
    context: BindContext,
    span: Span,
) -> Result<BoundExpr, BindError> {
    if contains_aggregate(&alias) {
        if context.in_aggregate {
            return Err(BindError::new(
                BindErrorKind::Aggregate,
                span,
                "nested aggregate is not allowed",
            ));
        }
        if !context.allow_aggregates {
            return Err(BindError::new(
                BindErrorKind::Aggregate,
                span,
                "aggregate is not allowed here",
            ));
        }
    }
    if contains_window(&alias) && !context.allow_windows {
        return Err(BindError::new(
            BindErrorKind::Unsupported,
            span,
            "window function is not allowed here",
        ));
    }
    Ok(alias)
}

/// 式が集計を含むかどうかを返す。
fn contains_aggregate(expr: &BoundExpr) -> bool {
    match expr {
        BoundExpr::Aggregate { .. } => true,
        BoundExpr::Column { .. } | BoundExpr::OuterColumn { .. } | BoundExpr::Literal { .. } => {
            false
        }
        BoundExpr::List { elements, .. } => elements.iter().any(contains_aggregate),
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => contains_aggregate(expr),
        BoundExpr::Binary { left, right, .. } => {
            contains_aggregate(left) || contains_aggregate(right)
        }
        BoundExpr::InList { expr, list, .. } => {
            contains_aggregate(expr) || list.iter().any(contains_aggregate)
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => contains_aggregate(expr) || contains_aggregate(low) || contains_aggregate(high),
        BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } | BoundExpr::Window { .. } => false,
        BoundExpr::InSubquery { expr, .. } => contains_aggregate(expr),
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            branches.iter().any(|(condition, result)| {
                contains_aggregate(condition) || contains_aggregate(result)
            }) || else_expr.as_deref().is_some_and(contains_aggregate)
        }
        BoundExpr::Coalesce { arguments, .. } => arguments.iter().any(contains_aggregate),
        BoundExpr::Function { arguments, .. } => arguments.iter().any(contains_aggregate),
        BoundExpr::Like { expr, pattern, .. } => {
            contains_aggregate(expr) || contains_aggregate(pattern)
        }
    }
}

/// ウィンドウのフレーム指定が対応する範囲かどうかを確かめる。
fn validate_window_frame(
    frame: &WindowFrame,
    order_by: &[WindowOrder],
    span: Span,
) -> Result<(), BindError> {
    let has_offset = matches!(
        frame.start,
        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
    ) || matches!(
        frame.end,
        WindowFrameBound::Preceding(_) | WindowFrameBound::Following(_)
    );
    if frame.units == WindowFrameUnits::Range && has_offset {
        if order_by.len() != 1 {
            return Err(BindError::new(
                BindErrorKind::Type,
                span,
                "RANGE with an offset requires exactly one ORDER BY expression",
            ));
        }
        let data_type = order_by[0].expr.data_type();
        if !matches!(
            data_type,
            Type::Int32 | Type::Int64 | Type::Int128 | Type::Float32 | Type::Float64
        ) {
            return Err(BindError::new(
                BindErrorKind::Type,
                span,
                format!(
                    "RANGE with an offset requires an integer or floating point ORDER BY expression: {data_type}"
                ),
            ));
        }
    }
    Ok(())
}

/// 式がウィンドウ関数を含むかどうかを返す。
fn contains_window(expr: &BoundExpr) -> bool {
    match expr {
        BoundExpr::Window { .. } => true,
        BoundExpr::Column { .. } | BoundExpr::OuterColumn { .. } | BoundExpr::Literal { .. } => {
            false
        }
        BoundExpr::List { elements, .. } => elements.iter().any(contains_window),
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => contains_window(expr),
        BoundExpr::Binary { left, right, .. } => contains_window(left) || contains_window(right),
        BoundExpr::InList { expr, list, .. } => {
            contains_window(expr) || list.iter().any(contains_window)
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => contains_window(expr) || contains_window(low) || contains_window(high),
        BoundExpr::Aggregate {
            arguments, filter, ..
        } => {
            arguments.iter().any(contains_window) || filter.as_deref().is_some_and(contains_window)
        }
        BoundExpr::Subquery { .. } | BoundExpr::Exists { .. } => false,
        BoundExpr::InSubquery { expr, .. } => contains_window(expr),
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            branches
                .iter()
                .any(|(condition, result)| contains_window(condition) || contains_window(result))
                || else_expr.as_deref().is_some_and(contains_window)
        }
        BoundExpr::Coalesce { arguments, .. } => arguments.iter().any(contains_window),
        BoundExpr::Function { arguments, .. } => arguments.iter().any(contains_window),
        BoundExpr::Like { expr, pattern, .. } => contains_window(expr) || contains_window(pattern),
    }
}

/// 集計後の式に、外側の行を参照するサブクエリが含まれるかどうかを返す。
///
/// 集計関数の引数と `FILTER` は集計前に評価するため、その中は対象にしない。
fn expr_has_post_aggregation_correlation(expr: &BoundExpr) -> bool {
    match expr {
        BoundExpr::Subquery { plan, .. } | BoundExpr::Exists { plan, .. } => {
            plan_contains_outer_column(&plan.plan)
        }
        BoundExpr::InSubquery { expr, plan, .. } => {
            expr_has_post_aggregation_correlation(expr) || plan_contains_outer_column(&plan.plan)
        }
        BoundExpr::Aggregate { .. } => false,
        BoundExpr::Column { .. }
        | BoundExpr::OuterColumn { .. }
        | BoundExpr::Literal { .. }
        | BoundExpr::Window { .. } => false,
        BoundExpr::List { elements, .. } => {
            elements.iter().any(expr_has_post_aggregation_correlation)
        }
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => expr_has_post_aggregation_correlation(expr),
        BoundExpr::Binary { left, right, .. } => {
            expr_has_post_aggregation_correlation(left)
                || expr_has_post_aggregation_correlation(right)
        }
        BoundExpr::InList { expr, list, .. } => {
            expr_has_post_aggregation_correlation(expr)
                || list.iter().any(expr_has_post_aggregation_correlation)
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => {
            expr_has_post_aggregation_correlation(expr)
                || expr_has_post_aggregation_correlation(low)
                || expr_has_post_aggregation_correlation(high)
        }
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            branches.iter().any(|(condition, result)| {
                expr_has_post_aggregation_correlation(condition)
                    || expr_has_post_aggregation_correlation(result)
            }) || else_expr
                .as_ref()
                .is_some_and(|else_expr| expr_has_post_aggregation_correlation(else_expr))
        }
        BoundExpr::Coalesce { arguments, .. } => {
            arguments.iter().any(expr_has_post_aggregation_correlation)
        }
        BoundExpr::Function { arguments, .. } => {
            arguments.iter().any(expr_has_post_aggregation_correlation)
        }
        BoundExpr::Like { expr, pattern, .. } => {
            expr_has_post_aggregation_correlation(expr)
                || expr_has_post_aggregation_correlation(pattern)
        }
    }
}

/// 式が整数リテラルなら値を返す。
fn integer_literal_value(expr: &Expr) -> Option<i128> {
    match expr {
        Expr::Literal {
            literal: Literal::Integer { value, .. },
            ..
        } => Some(*value),
        _ => None,
    }
}

/// 束縛済みの式が整数リテラルなら値を返す。
fn bound_integer_literal_value(expr: &BoundExpr) -> Option<i128> {
    match expr {
        BoundExpr::Literal {
            value: Value::Int32(value),
        } => Some(i128::from(*value)),
        BoundExpr::Literal {
            value: Value::Int64(value),
        } => Some(i128::from(*value)),
        BoundExpr::Literal {
            value: Value::Int128(value),
        } => Some(*value),
        _ => None,
    }
}

/// 束縛済みの式が文字列リテラルなら値を返す。
fn bound_string_literal_value(expr: &BoundExpr) -> Option<&str> {
    match expr {
        BoundExpr::Literal {
            value: Value::Varchar(value),
        } => Some(value.as_str()),
        _ => None,
    }
}

/// 束縛済みの式が文字列リテラルまたは NULL の定数なら値を返す。
///
/// 外側の `None` は定数とみなせないことを表し、`Some(None)` は NULL を表す。
fn bound_string_constant(expr: &BoundExpr) -> Option<Option<&str>> {
    match expr {
        BoundExpr::Literal {
            value: Value::Varchar(value),
        } => Some(Some(value.as_str())),
        BoundExpr::Literal { value: Value::Null } => Some(None),
        // 文字列リテラルや NULL を VARCHAR へキャストしたものは、同じ値として扱える。
        BoundExpr::Cast {
            expr,
            to: Type::Varchar,
            ..
        } => bound_string_constant(expr),
        _ => None,
    }
}

/// 集計関数の引数に、束縛時に確かめられる条件があれば検査する。
///
/// 分位点の位置は数値のリテラルで、-1 から 1 の範囲でなければならない。負の位置は
/// DuckDB と同じく残したまま渡し、実行時に読み替える。`string_agg` は区切り文字が
/// 定数式であることを確かめ、第 1 引数を `VARCHAR` へ明示的に変換する。
fn normalize_aggregate_arguments(
    function: AggregateFunction,
    arguments: &mut [BoundExpr],
    span: Span,
) -> Result<(), BindError> {
    match function {
        AggregateFunction::QuantileCont | AggregateFunction::QuantileDisc => {
            let Some(position_expr) = arguments.get_mut(1) else {
                return Ok(());
            };
            let Some(position) = quantile_position_literal(position_expr) else {
                return Err(BindError::new(
                    BindErrorKind::Type,
                    span,
                    "quantile position must be a numeric literal",
                ));
            };
            if !(-1.0..=1.0).contains(&position) {
                return Err(BindError::new(
                    BindErrorKind::Type,
                    span,
                    "quantile position must be between -1 and 1",
                ));
            }
            *position_expr = BoundExpr::Literal {
                value: Value::Float64(position),
            };
            Ok(())
        }
        AggregateFunction::StringAgg => {
            let Some(separator) = arguments.get(1) else {
                return Ok(());
            };
            if !matches!(separator.data_type(), Type::Varchar | Type::Null) {
                return Err(BindError::new(
                    BindErrorKind::Type,
                    span,
                    "string_agg separator must be VARCHAR",
                ));
            }
            if !expr_is_constant(separator) {
                return Err(BindError::new(
                    BindErrorKind::Type,
                    span,
                    "string_agg separator must be a constant expression",
                ));
            }
            // DuckDB と同じく、第 1 引数は VARCHAR へ変換してから連結する。
            let value =
                core::mem::replace(&mut arguments[0], BoundExpr::Literal { value: Value::Null });
            arguments[0] = cast_explicit_to(value, Type::Varchar, span)?;
            Ok(())
        }
        _ => Ok(()),
    }
}

/// 分位点の位置として使える数値リテラルを返す。
///
/// 符号の反転と単項プラスだけを認める。列や一般の式は受け付けない。
fn quantile_position_literal(expr: &BoundExpr) -> Option<f64> {
    match expr {
        BoundExpr::Literal { value } => match value {
            Value::Int32(value) => Some(f64::from(*value)),
            Value::Int64(value) => Some(*value as f64),
            Value::Int128(value) => Some(*value as f64),
            Value::Float32(value) => Some(f64::from(*value)),
            Value::Float64(value) => Some(*value),
            Value::Decimal(value) => Some(value.to_f64()),
            _ => None,
        },
        BoundExpr::Unary {
            op: crate::operator::UnaryOp::Neg,
            expr,
            ..
        } => quantile_position_literal(expr).map(|value| -value),
        BoundExpr::Unary {
            op: crate::operator::UnaryOp::Plus,
            expr,
            ..
        } => quantile_position_literal(expr),
        _ => None,
    }
}

fn validate_scalar_function_arguments(
    function: ScalarFunction,
    arguments: &[BoundExpr],
    span: Span,
) -> Result<(), BindError> {
    match function {
        ScalarFunction::RegexpExtract => {
            let Some(group) = arguments.get(2) else {
                return Ok(());
            };
            if matches!(group.data_type(), Type::Int32 | Type::Int64 | Type::Int128)
                && bound_integer_literal_value(group).is_none()
            {
                return Err(BindError::new(
                    BindErrorKind::Type,
                    span,
                    "regexp_extract group must be an integer literal",
                ));
            }
        }
        ScalarFunction::Strftime => {
            if arguments.len() != 2 {
                return Ok(());
            }
            let is_datetime =
                |ty: Type| matches!(ty, Type::Timestamp | Type::Timestamptz | Type::Date);
            // 日時がどちらの引数かによって、書式の位置が決まる。
            let format_index = match (arguments[0].data_type(), arguments[1].data_type()) {
                (first, _) if is_datetime(first) => 1,
                (_, second) if is_datetime(second) => 0,
                // 型なし NULL は日時の側として解決できる。
                (Type::Null, Type::Varchar) => 1,
                (Type::Varchar, Type::Null) => 0,
                _ => return Ok(()),
            };
            if !expr_is_constant(&arguments[format_index]) {
                return Err(BindError::new(
                    BindErrorKind::Type,
                    span,
                    "strftime format must be a constant expression",
                ));
            }
        }
        ScalarFunction::Strptime | ScalarFunction::TryStrptime => {
            if arguments.len() != 2 {
                return Ok(());
            }
            // 書式は戻り値型の決定に使うため、文字列リテラルまたは NULL だけを受け付ける。
            if bound_string_constant(&arguments[1]).is_none() {
                return Err(BindError::new(
                    BindErrorKind::Type,
                    span,
                    format!(
                        "{} format must be a string literal or NULL",
                        function.name()
                    ),
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

/// 式がカラムや集計、ウィンドウ、サブクエリを参照しない定数式かどうかを返す。
///
/// `strftime` のように書式が定数であることを要求する関数の検査に使う。
fn expr_is_constant(expr: &BoundExpr) -> bool {
    match expr {
        BoundExpr::Literal { .. } => true,
        BoundExpr::Column { .. }
        | BoundExpr::OuterColumn { .. }
        | BoundExpr::Aggregate { .. }
        | BoundExpr::Subquery { .. }
        | BoundExpr::InSubquery { .. }
        | BoundExpr::Exists { .. }
        | BoundExpr::Window { .. } => false,
        BoundExpr::List { elements, .. } => elements.iter().all(expr_is_constant),
        BoundExpr::Cast { expr, .. }
        | BoundExpr::Unary { expr, .. }
        | BoundExpr::IsNull { expr, .. } => expr_is_constant(expr),
        BoundExpr::Binary { left, right, .. } => expr_is_constant(left) && expr_is_constant(right),
        BoundExpr::InList { expr, list, .. } => {
            expr_is_constant(expr) && list.iter().all(expr_is_constant)
        }
        BoundExpr::Between {
            expr, low, high, ..
        } => expr_is_constant(expr) && expr_is_constant(low) && expr_is_constant(high),
        BoundExpr::Case {
            branches,
            else_expr,
            ..
        } => {
            branches
                .iter()
                .all(|(condition, result)| expr_is_constant(condition) && expr_is_constant(result))
                && else_expr.as_deref().is_none_or(expr_is_constant)
        }
        BoundExpr::Coalesce { arguments, .. } | BoundExpr::Function { arguments, .. } => {
            arguments.iter().all(expr_is_constant)
        }
        BoundExpr::Like { expr, pattern, .. } => {
            expr_is_constant(expr) && expr_is_constant(pattern)
        }
    }
}

/// 序数を 0 始まりの位置にする。
fn ordinal_index(value: i128, len: usize, span: Span, clause: &str) -> Result<usize, BindError> {
    if value < 1 || value > len as i128 {
        return Err(BindError::new(
            BindErrorKind::OrdinalOutOfRange,
            span,
            format!("{clause} ordinal is out of range: {value}"),
        ));
    }
    usize::try_from(value - 1).map_err(|_| {
        BindError::new(
            BindErrorKind::OrdinalOutOfRange,
            span,
            "ordinal is too large",
        )
    })
}

/// 整数リテラルを相手の型に合わせる。
fn adapt_integer_literals(operands: &mut [BoundExpr]) {
    let Some(base) = common_type_of_non_integer_literals(operands) else {
        return;
    };
    for operand in operands {
        if let Some((adapted, _)) = try_adapt_integer_literal(operand.clone(), base) {
            *operand = adapted;
        }
    }
}

/// 整数リテラル以外のオペランドの共通型を返す。
fn common_type_of_non_integer_literals(operands: &[BoundExpr]) -> Option<Type> {
    let mut base = None;
    for operand in operands {
        if bound_integer_literal_value(operand).is_some() {
            continue;
        }
        let data_type = operand.data_type();
        base = match base {
            None => Some(data_type),
            Some(current) => cast::common_type(current, data_type),
        };
        base?;
    }
    base
}

/// 整数リテラルを対象の型に合わせる。
fn try_adapt_integer_literal(expr: BoundExpr, target: Type) -> Option<(BoundExpr, Type)> {
    let value = bound_integer_literal_value(&expr)?;
    match target {
        Type::Int32 => i32::try_from(value).ok().map(|value| {
            (
                BoundExpr::Literal {
                    value: Value::Int32(value),
                },
                Type::Int32,
            )
        }),
        Type::Int64 => i64::try_from(value).ok().map(|value| {
            (
                BoundExpr::Literal {
                    value: Value::Int64(value),
                },
                Type::Int64,
            )
        }),
        Type::Int128 => Some((
            BoundExpr::Literal {
                value: Value::Int128(value),
            },
            Type::Int128,
        )),
        Type::Float32 => Some((
            BoundExpr::Literal {
                value: Value::Float32(value as f32),
            },
            Type::Float32,
        )),
        Type::Float64 => Some((
            BoundExpr::Literal {
                value: Value::Float64(value as f64),
            },
            Type::Float64,
        )),
        _ => None,
    }
}

/// 式を対象の型へ変換する。
fn cast_to(expr: BoundExpr, target: Type, span: Span) -> Result<BoundExpr, BindError> {
    let from = expr.data_type();
    if from == target {
        return Ok(expr);
    }
    if !cast::implicit_cast(from, target) {
        return Err(BindError::new(
            BindErrorKind::Type,
            span,
            format!("cannot cast {from} to {target}"),
        ));
    }
    Ok(BoundExpr::Cast {
        expr: Box::new(expr),
        to: target,
        try_cast: false,
    })
}

/// 式を対象の型へ明示的に変換する。
fn cast_explicit_to(expr: BoundExpr, target: Type, span: Span) -> Result<BoundExpr, BindError> {
    let from = expr.data_type();
    if from == target {
        return Ok(expr);
    }
    if !cast::explicit_cast(from, target) {
        return Err(BindError::new(
            BindErrorKind::Type,
            span,
            format!("cannot cast {from} to {target}"),
        ));
    }
    Ok(BoundExpr::Cast {
        expr: Box::new(expr),
        to: target,
        try_cast: false,
    })
}

/// 述語が真偽値または NULL かどうかを確かめる。
fn join_type_of(kind: JoinKind) -> JoinType {
    match kind {
        JoinKind::Inner => JoinType::Inner,
        JoinKind::Left => JoinType::Left,
        JoinKind::Right => JoinType::Right,
        JoinKind::Full => JoinType::Full,
        JoinKind::Cross => JoinType::Cross,
    }
}

/// 集合演算の種類をプランの種類へ変換する。
fn set_operator_of(kind: SetOperationKind) -> SetOperator {
    match kind {
        SetOperationKind::Union => SetOperator::Union,
        SetOperationKind::Intersect => SetOperator::Intersect,
        SetOperationKind::Except => SetOperator::Except,
    }
}

/// 集合演算のオペランドのカラムを共通型へ変換する。
fn cast_plan_columns(
    plan: LogicalPlan,
    columns: &[OutputColumn],
    target_types: &[Type],
) -> LogicalPlan {
    let needs_cast = columns
        .iter()
        .zip(target_types)
        .any(|(column, target)| column.data_type != *target);
    if !needs_cast {
        return plan;
    }
    let expressions = columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let column_expr = BoundExpr::Column {
                index,
                data_type: column.data_type,
            };
            if column.data_type == target_types[index] {
                column_expr
            } else {
                BoundExpr::Cast {
                    expr: Box::new(column_expr),
                    to: target_types[index],
                    try_cast: false,
                }
            }
        })
        .collect();
    LogicalPlan::Project {
        input: Box::new(plan),
        expressions,
        visible: columns.len(),
    }
}

/// サブクエリのプランを、見えるカラムだけを出力するように包む。
fn wrap_query_plan_visible(mut plan: QueryPlan) -> QueryPlan {
    plan.plan = project_visible(plan.plan, &plan.output_columns);
    plan
}

/// サブクエリの 1 カラムを指定の型へ変換する。
fn cast_query_plan_column(plan: QueryPlan, target: Type) -> QueryPlan {
    let QueryPlan {
        plan: logical,
        mut output_columns,
    } = plan;
    let from = output_columns[0].data_type;
    let logical = project_visible(logical, &output_columns);
    if from == target {
        return QueryPlan {
            plan: logical,
            output_columns,
        };
    }
    output_columns[0].data_type = target;
    let cast = BoundExpr::Cast {
        expr: Box::new(BoundExpr::Column {
            index: 0,
            data_type: from,
        }),
        to: target,
        try_cast: false,
    };
    QueryPlan {
        plan: LogicalPlan::Project {
            input: Box::new(logical),
            expressions: vec![cast],
            visible: 1,
        },
        output_columns,
    }
}

/// プランの先頭から、指定したカラムだけを出力する射影を被せる。
fn project_visible(plan: LogicalPlan, columns: &[OutputColumn]) -> LogicalPlan {
    let expressions = columns
        .iter()
        .enumerate()
        .map(|(index, column)| BoundExpr::Column {
            index,
            data_type: column.data_type,
        })
        .collect();
    LogicalPlan::Project {
        input: Box::new(plan),
        expressions,
        visible: columns.len(),
    }
}

/// 式の型が合わない場合にキャストする。
fn cast_expr_to(expr: BoundExpr, target: Type) -> BoundExpr {
    if expr.data_type() == target {
        expr
    } else {
        BoundExpr::Cast {
            expr: Box::new(expr),
            to: target,
            try_cast: false,
        }
    }
}

fn require_boolean(expr: &BoundExpr, span: Span, clause: &str) -> Result<(), BindError> {
    let data_type = expr.data_type();
    if matches!(data_type, Type::Boolean | Type::Null) {
        Ok(())
    } else {
        Err(BindError::new(
            BindErrorKind::Type,
            span,
            format!("{clause} predicate must be boolean: {data_type}"),
        ))
    }
}

/// LIMIT または OFFSET の値を取り出す。
fn extract_limit(expr: &Expr, name: &str) -> Result<usize, BindError> {
    match expr {
        Expr::Literal {
            literal: Literal::Integer { value, .. },
            span,
        } => {
            if *value < 0 {
                return Err(BindError::new(
                    BindErrorKind::Limit,
                    *span,
                    format!("{name} must not be negative: {value}"),
                ));
            }
            Ok(usize::try_from(*value).unwrap_or(usize::MAX))
        }
        other => Err(BindError::new(
            BindErrorKind::Unsupported,
            other.span(),
            format!("{name} expression must be an integer literal"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use alloc::string::String;
    use alloc::vec;
    use alloc::vec::Vec;

    use super::{BindError, BindErrorKind, bind};
    use crate::aggregate::AggregateFunction;
    use crate::operator::BinaryOp;
    use crate::parser::parse;
    use crate::plan::{BoundExpr, LogicalPlan, QueryPlan};
    use crate::schema::{ColumnDef, TableSchema};
    use crate::types::Type;
    use crate::value::Value;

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
                ColumnDef {
                    name: String::from("score"),
                    data_type: Type::Float32,
                    nullable: true,
                },
                ColumnDef {
                    name: String::from("flag"),
                    data_type: Type::Boolean,
                    nullable: true,
                },
                ColumnDef {
                    name: String::from("big"),
                    data_type: Type::Int64,
                    nullable: true,
                },
            ],
        }
    }

    fn plan(source: &str) -> QueryPlan {
        let schema = schema();
        let statement = parse(source).expect("解析できる");
        bind(&schema, &statement).expect("束縛できる")
    }

    fn bind_error(source: &str) -> BindError {
        let schema = schema();
        let statement = parse(source).expect("解析できる");
        bind(&schema, &statement).expect_err("束縛できない")
    }

    fn error_kind(source: &str) -> BindErrorKind {
        bind_error(source).kind
    }

    #[test]
    fn binds_a_simple_select() {
        // 単純な選択を束縛する
        let result = plan("SELECT id, kind FROM events");
        assert_eq!(result.output_columns.len(), 2, "2 列");
        assert_eq!(result.output_columns[0].name, "id", "1 列目の名前");
        assert_eq!(
            result.output_columns[0].data_type,
            Type::Int64,
            "1 列目の型"
        );
        assert_eq!(result.output_columns[1].name, "kind", "2 列目の名前");
        assert_eq!(
            result.output_columns[1].data_type,
            Type::Varchar,
            "2 列目の型"
        );
        match result.plan {
            LogicalPlan::Project {
                expressions,
                visible,
                ..
            } => {
                assert_eq!(visible, 2, "見える列は 2");
                assert_eq!(expressions.len(), 2, "式は 2");
                assert!(
                    matches!(
                        expressions[0],
                        BoundExpr::Column {
                            index: 0,
                            data_type: Type::Int64
                        }
                    ),
                    "id の参照"
                );
                assert!(
                    matches!(
                        expressions[1],
                        BoundExpr::Column {
                            index: 1,
                            data_type: Type::Varchar
                        }
                    ),
                    "kind の参照"
                );
            }
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn expands_wildcards() {
        // * と t.* を展開する
        let result = plan("SELECT * FROM events");
        let names: Vec<&str> = result
            .output_columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        assert_eq!(
            names,
            vec!["id", "kind", "value", "score", "flag", "big"],
            "すべてのカラムを順に展開する"
        );
        let result = plan("SELECT e.* FROM events AS e");
        assert_eq!(result.output_columns.len(), 6, "別名付きの * も展開する");
        assert_eq!(
            error_kind("SELECT x.* FROM events AS e"),
            BindErrorKind::UnknownTable,
            "未知の別名を拒否する"
        );
    }

    #[test]
    fn resolves_table_qualifiers() {
        // テーブル名と別名でカラムを解決する
        assert_eq!(
            plan("SELECT events.id FROM events").output_columns[0].name,
            "id",
            "テーブル名で修飾する"
        );
        assert_eq!(
            plan("SELECT e.id FROM events AS e").output_columns[0].name,
            "id",
            "別名で修飾する"
        );
        assert_eq!(
            error_kind("SELECT events.id FROM events AS e"),
            BindErrorKind::UnknownTable,
            "別名を付けたら元のテーブル名は使えない"
        );
        assert_eq!(
            error_kind("SELECT id FROM other"),
            BindErrorKind::UnknownTable,
            "未知のテーブルを拒否する"
        );
    }

    #[test]
    fn rejects_unknown_and_ambiguous_columns() {
        // 未知のカラムと大小文字だけが違うカラムを拒否する
        assert_eq!(
            error_kind("SELECT missing FROM events"),
            BindErrorKind::UnknownColumn,
            "未知のカラム"
        );
        let schema = TableSchema {
            name: String::from("t"),
            columns: vec![
                ColumnDef {
                    name: String::from("a"),
                    data_type: Type::Int32,
                    nullable: false,
                },
                ColumnDef {
                    name: String::from("A"),
                    data_type: Type::Int32,
                    nullable: false,
                },
            ],
        };
        let statement = parse("SELECT a FROM t").expect("解析できる");
        let error = bind(&schema, &statement).expect_err("束縛できない");
        assert_eq!(error.kind, BindErrorKind::AmbiguousColumn, "曖昧なカラム");
        let statement = parse("SELECT * FROM t").expect("解析できる");
        let result = bind(&schema, &statement).expect("束縛できる");
        assert_eq!(result.output_columns.len(), 2, "* は両方を返す");
    }

    #[test]
    fn uses_aliases_and_output_names() {
        // 別名と式の出力名を確かめる
        let result = plan("SELECT id AS x, kind AS \"K\" FROM events");
        assert_eq!(result.output_columns[0].name, "x", "別名");
        assert_eq!(result.output_columns[1].name, "K", "引用符付きの別名");
        let result = plan("SELECT id + 1 FROM events");
        assert_eq!(result.output_columns[0].name, "(id + 1)", "式の出力名");
        assert_eq!(result.output_columns[0].data_type, Type::Int64, "式の型");
        let result = plan("SELECT value + 1, count(*) FROM events GROUP BY value + 1");
        let names: Vec<&str> = result
            .output_columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        assert_eq!(
            names,
            vec!["(value + 1)", "count_star()"],
            "式と集計の出力名"
        );
    }

    #[test]
    fn binds_group_by_and_aggregates() {
        // GROUP BY と集計を束縛する
        let result =
            plan("SELECT kind, count(*) AS n, sum(big) AS total FROM events GROUP BY kind");
        assert_eq!(result.output_columns.len(), 3, "3 列");
        assert_eq!(result.output_columns[0].name, "kind", "1 列目");
        assert_eq!(
            result.output_columns[0].data_type,
            Type::Varchar,
            "1 列目の型"
        );
        assert_eq!(result.output_columns[1].name, "n", "2 列目");
        assert_eq!(
            result.output_columns[1].data_type,
            Type::Int64,
            "2 列目の型"
        );
        assert_eq!(result.output_columns[2].name, "total", "3 列目");
        assert_eq!(
            result.output_columns[2].data_type,
            Type::Int128,
            "3 列目の型"
        );
        match result.plan {
            LogicalPlan::Project {
                expressions, input, ..
            } => {
                assert_eq!(expressions.len(), 3, "式は 3");
                assert!(
                    matches!(
                        expressions[0],
                        BoundExpr::Column {
                            index: 0,
                            data_type: Type::Varchar
                        }
                    ),
                    "グループキーの参照"
                );
                assert!(
                    matches!(
                        expressions[1],
                        BoundExpr::Column {
                            index: 1,
                            data_type: Type::Int64
                        }
                    ),
                    "count(*) の参照"
                );
                assert!(
                    matches!(
                        expressions[2],
                        BoundExpr::Column {
                            index: 2,
                            data_type: Type::Int128
                        }
                    ),
                    "sum(big) の参照"
                );
                match *input {
                    LogicalPlan::Aggregate {
                        group_by,
                        aggregates,
                        ..
                    } => {
                        assert_eq!(group_by.len(), 1, "グループキーは 1");
                        assert_eq!(aggregates.len(), 2, "集計は 2");
                        assert_eq!(
                            aggregates[0].function,
                            AggregateFunction::Count,
                            "1 つ目の集計"
                        );
                        assert_eq!(aggregates[0].data_type, Type::Int64, "count の型");
                        assert_eq!(
                            aggregates[1].function,
                            AggregateFunction::Sum,
                            "2 つ目の集計"
                        );
                        assert_eq!(aggregates[1].data_type, Type::Int128, "sum の型");
                    }
                    other => panic!("Aggregate ではない: {other:?}"),
                }
            }
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn binds_having_and_order_by() {
        // HAVING と ORDER BY を束縛する
        let result = plan(
            "SELECT kind, count(*) AS n FROM events GROUP BY kind HAVING count(*) > 1 ORDER BY n DESC LIMIT 10 OFFSET 5",
        );
        assert_eq!(result.output_columns.len(), 2, "2 列");
        match result.plan {
            LogicalPlan::Limit {
                limit,
                offset,
                input,
            } => {
                assert_eq!(limit, Some(10), "LIMIT");
                assert_eq!(offset, 5, "OFFSET");
                match *input {
                    LogicalPlan::Sort { keys, input } => {
                        assert_eq!(keys.len(), 1, "並び替えのキーは 1");
                        assert_eq!(keys[0].column_index, 1, "n を並び替える");
                        assert!(keys[0].descending, "降順");
                        assert!(!keys[0].nulls_first, "NULLS LAST が既定");
                        match *input {
                            LogicalPlan::Project { input, visible, .. } => {
                                assert_eq!(visible, 2, "見える列は 2");
                                match *input {
                                    LogicalPlan::Having { predicate, .. } => {
                                        assert!(
                                            matches!(
                                                predicate,
                                                BoundExpr::Binary {
                                                    op: BinaryOp::Gt,
                                                    left,
                                                    right,
                                                    result: Type::Boolean
                                                } if matches!(
                                                    *left,
                                                    BoundExpr::Column {
                                                        index: 1,
                                                        data_type: Type::Int64
                                                    }
                                                ) && matches!(
                                                    *right,
                                                    BoundExpr::Literal {
                                                        value: Value::Int64(1)
                                                    }
                                                )
                                            ),
                                            "count(*) > 1"
                                        );
                                    }
                                    other => panic!("Having ではない: {other:?}"),
                                }
                            }
                            other => panic!("Project ではない: {other:?}"),
                        }
                    }
                    other => panic!("Sort ではない: {other:?}"),
                }
            }
            other => panic!("Limit ではない: {other:?}"),
        }
    }

    #[test]
    fn binds_hidden_order_expressions() {
        // 選択リストにない ORDER BY の式を隠しカラムにする
        let result = plan("SELECT kind FROM events ORDER BY id");
        assert_eq!(result.output_columns.len(), 1, "出力は 1 列");
        match result.plan {
            LogicalPlan::Sort { keys, input } => {
                assert_eq!(keys.len(), 1, "並び替えのキーは 1");
                assert_eq!(keys[0].column_index, 1, "隠しカラムを参照する");
                match *input {
                    LogicalPlan::Project {
                        expressions,
                        visible,
                        ..
                    } => {
                        assert_eq!(visible, 1, "見える列は 1");
                        assert_eq!(expressions.len(), 2, "隠しカラムを含めて 2");
                        assert!(
                            matches!(
                                expressions[1],
                                BoundExpr::Column {
                                    index: 0,
                                    data_type: Type::Int64
                                }
                            ),
                            "id の隠しカラム"
                        );
                    }
                    other => panic!("Project ではない: {other:?}"),
                }
            }
            other => panic!("Sort ではない: {other:?}"),
        }
    }

    #[test]
    fn resolves_order_by_aliases_and_ordinals() {
        // ORDER BY の別名と序数を解決する
        let result = plan("SELECT kind AS k FROM events ORDER BY k");
        match result.plan {
            LogicalPlan::Sort { keys, .. } => {
                assert_eq!(keys[0].column_index, 0, "別名 k")
            }
            other => panic!("Sort ではない: {other:?}"),
        }
        let result = plan("SELECT kind AS k FROM events ORDER BY 1");
        match result.plan {
            LogicalPlan::Sort { keys, .. } => {
                assert_eq!(keys[0].column_index, 0, "序数 1")
            }
            other => panic!("Sort ではない: {other:?}"),
        }
        assert_eq!(
            error_kind("SELECT kind AS k FROM events ORDER BY 2"),
            BindErrorKind::OrdinalOutOfRange,
            "範囲外の序数"
        );
    }

    #[test]
    fn resolves_group_by_aliases_and_ordinals() {
        // GROUP BY の別名と序数を解決する
        let result = plan("SELECT kind AS k, count(*) FROM events GROUP BY k");
        match result.plan {
            LogicalPlan::Project { input, .. } => match *input {
                LogicalPlan::Aggregate { group_by, .. } => {
                    assert_eq!(group_by.len(), 1, "別名 k でグループ化する")
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
        let result = plan("SELECT kind AS k, count(*) FROM events GROUP BY 1");
        match result.plan {
            LogicalPlan::Project { input, .. } => match *input {
                LogicalPlan::Aggregate { group_by, .. } => {
                    assert_eq!(group_by.len(), 1, "序数 1 でグループ化する")
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
        assert_eq!(
            error_kind("SELECT kind AS k, count(*) FROM events GROUP BY 2"),
            BindErrorKind::Aggregate,
            "集計を GROUP BY の序数にすると拒否する"
        );
        assert_eq!(
            error_kind("SELECT kind AS k, count(*) FROM events GROUP BY 3"),
            BindErrorKind::OrdinalOutOfRange,
            "範囲外の序数"
        );
    }

    #[test]
    fn rejects_group_by_violations() {
        // GROUP BY の規則に反する式を拒否する
        assert_eq!(
            error_kind("SELECT id FROM events GROUP BY kind"),
            BindErrorKind::GroupBy,
            "グループ化されていないカラム"
        );
        assert!(
            plan("SELECT id + 1 FROM events GROUP BY id + 1")
                .output_columns
                .len()
                == 1,
            "同じ式なら許す"
        );
        assert_eq!(
            error_kind("SELECT id FROM events GROUP BY id + 1"),
            BindErrorKind::GroupBy,
            "式の一部のカラムだけでは許さない"
        );
        assert_eq!(
            error_kind("SELECT id + 2 FROM events GROUP BY id + 1"),
            BindErrorKind::GroupBy,
            "別の式は許さない"
        );
    }

    #[test]
    fn rejects_having_without_group_or_aggregate() {
        // GROUP BY も集計もない HAVING を拒否する
        assert_eq!(
            error_kind("SELECT id FROM events HAVING id > 1"),
            BindErrorKind::HavingWithoutAggregate,
            "HAVING だけでは拒否する"
        );
    }

    #[test]
    fn rejects_distinct_order_by_outside_select() {
        // DISTINCT で選択リストにない ORDER BY を拒否する
        assert_eq!(
            error_kind("SELECT DISTINCT kind FROM events ORDER BY id"),
            BindErrorKind::Unsupported,
            "選択リストにない式"
        );
        assert!(
            plan("SELECT DISTINCT kind FROM events ORDER BY kind")
                .output_columns
                .len()
                == 1,
            "選択リストにある式は許す"
        );
    }

    #[test]
    fn rejects_nested_aggregates() {
        // 入れ子の集計を拒否する
        assert_eq!(
            error_kind("SELECT sum(count(*)) FROM events"),
            BindErrorKind::Aggregate,
            "入れ子の集計"
        );
    }

    #[test]
    fn rejects_non_boolean_predicates() {
        // 真偽値でない述語を拒否する
        assert_eq!(
            error_kind("SELECT id FROM events WHERE value"),
            BindErrorKind::Type,
            "WHERE の型"
        );
        assert_eq!(
            error_kind("SELECT count(*) FROM events HAVING count(*)"),
            BindErrorKind::Type,
            "HAVING の型"
        );
    }

    #[test]
    fn adapts_integer_literals() {
        // 整数リテラルを相手の型に合わせる
        assert_eq!(
            plan("SELECT value + 1 FROM events").output_columns[0].data_type,
            Type::Int32,
            "INTEGER と INTEGER"
        );
        assert_eq!(
            plan("SELECT score + 1 FROM events").output_columns[0].data_type,
            Type::Float32,
            "FLOAT と整数リテラル"
        );
        assert_eq!(
            plan("SELECT value + 2147483648 FROM events").output_columns[0].data_type,
            Type::Int64,
            "INTEGER を超えるリテラル"
        );
        assert_eq!(
            plan("SELECT value + 1.5e0 FROM events").output_columns[0].data_type,
            Type::Float64,
            "DOUBLE と整数リテラル"
        );
        assert_eq!(
            plan("SELECT value + 1.5 FROM events").output_columns[0].data_type,
            Type::Decimal {
                precision: 12,
                scale: 1,
            },
            "INTEGER と DECIMAL の加算は DECIMAL"
        );
    }

    #[test]
    fn compares_with_decimal_literals() {
        // DECIMAL リテラルとの比較を束縛する
        let result = plan("SELECT value = 1.5 FROM events");
        assert_eq!(
            result.output_columns[0].data_type,
            Type::Boolean,
            "比較の型"
        );
        let result = plan("SELECT id BETWEEN 1.5 AND 2.5 FROM events");
        assert_eq!(
            result.output_columns[0].data_type,
            Type::Boolean,
            "BETWEEN の型"
        );
    }

    #[test]
    fn accepts_decimal_results() {
        // DECIMAL を結果型にする
        assert_eq!(
            plan("SELECT 1.5 FROM events").output_columns[0].data_type,
            Type::Decimal {
                precision: 2,
                scale: 1,
            },
            "DECIMAL リテラルを選択する"
        );
        assert_eq!(
            plan("SELECT 1.5 AS x FROM events").output_columns[0].data_type,
            Type::Decimal {
                precision: 2,
                scale: 1,
            },
            "別名付きの DECIMAL を選択する"
        );
        assert_eq!(
            plan("SELECT 1.5 = 1.5 FROM events").output_columns[0].data_type,
            Type::Boolean,
            "比較は BOOLEAN"
        );
        assert_eq!(
            plan("SELECT 1.5 / 2 FROM events").output_columns[0].data_type,
            Type::Float64,
            "除算は DOUBLE"
        );
        assert_eq!(
            plan("SELECT avg(1.5) FROM events").output_columns[0].data_type,
            Type::Float64,
            "avg は DOUBLE"
        );
        assert_eq!(
            plan("SELECT count(1.5) FROM events").output_columns[0].data_type,
            Type::Int64,
            "count は BIGINT"
        );
        assert_eq!(
            plan("SELECT 1.5 IS NULL FROM events").output_columns[0].data_type,
            Type::Boolean,
            "IS NULL は BOOLEAN"
        );
    }

    #[test]
    fn binds_boolean_logic_and_null() {
        // 真偽値の論理と NULL を束縛する
        assert!(
            plan("SELECT id FROM events WHERE flag")
                .output_columns
                .len()
                == 1,
            "真偽値カラム"
        );
        assert!(
            plan("SELECT id FROM events WHERE NOT flag")
                .output_columns
                .len()
                == 1,
            "論理否定"
        );
        assert!(
            plan("SELECT id FROM events WHERE flag IS NULL")
                .output_columns
                .len()
                == 1,
            "IS NULL"
        );
        assert!(
            plan("SELECT id FROM events WHERE flag AND value > 1")
                .output_columns
                .len()
                == 1,
            "論理積"
        );
        assert_eq!(
            error_kind("SELECT id FROM events WHERE flag AND value"),
            BindErrorKind::Type,
            "真偽値でないオペランド"
        );
    }

    #[test]
    fn binds_in_and_between() {
        // IN と BETWEEN を束縛する
        assert!(
            plan("SELECT id FROM events WHERE kind IN ('a', 'b')")
                .output_columns
                .len()
                == 1,
            "文字列の IN"
        );
        assert!(
            plan("SELECT id FROM events WHERE id IN (1, 2)")
                .output_columns
                .len()
                == 1,
            "整数の IN"
        );
        assert!(
            plan("SELECT id FROM events WHERE score IN (1, 2)")
                .output_columns
                .len()
                == 1,
            "FLOAT の IN"
        );
        assert!(
            plan("SELECT id FROM events WHERE id BETWEEN 1 AND 2")
                .output_columns
                .len()
                == 1,
            "BETWEEN"
        );
        assert_eq!(
            error_kind("SELECT id FROM events WHERE kind IN (1, 2)"),
            BindErrorKind::Type,
            "共通型がない IN"
        );
    }

    #[test]
    fn binds_aggregate_types() {
        // 集計の返り値型を確かめる
        let result = plan(
            "SELECT count(*), sum(value), sum(score), avg(value), min(value), max(kind), sum(flag) FROM events",
        );
        let types: Vec<Type> = result
            .output_columns
            .iter()
            .map(|column| column.data_type)
            .collect();
        assert_eq!(
            types,
            vec![
                Type::Int64,
                Type::Int128,
                Type::Float64,
                Type::Float64,
                Type::Int32,
                Type::Varchar,
                Type::Int128
            ],
            "集計の型"
        );
        assert_eq!(
            plan("SELECT sum(1.5) FROM events").output_columns[0].data_type,
            Type::Decimal {
                precision: 38,
                scale: 1,
            },
            "DECIMAL の sum は 38 桁の DECIMAL"
        );
        assert_eq!(
            plan("SELECT avg(1.5) FROM events").output_columns[0].data_type,
            Type::Float64,
            "DECIMAL の avg は DOUBLE"
        );
    }

    #[test]
    fn deduplicates_aggregates() {
        // 同じ集計を再利用する
        let result = plan("SELECT count(*) AS a, count(*) AS b FROM events");
        match result.plan {
            LogicalPlan::Project { input, .. } => match *input {
                LogicalPlan::Aggregate { aggregates, .. } => {
                    assert_eq!(aggregates.len(), 1, "同じ集計は 1 つ")
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
        let result = plan("SELECT count(*) AS n FROM events HAVING count(*) > 1");
        match result.plan {
            LogicalPlan::Project { input, .. } => match *input {
                LogicalPlan::Having { input, .. } => match *input {
                    LogicalPlan::Aggregate { aggregates, .. } => {
                        assert_eq!(aggregates.len(), 1, "HAVING と共有する")
                    }
                    other => panic!("Aggregate ではない: {other:?}"),
                },
                other => panic!("Having ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn binds_arg_max_and_arg_min_with_multiple_arguments() {
        // arg_max と arg_min は arg の型を結果型にし、引数の一覧で集計を再利用する
        let result = plan(
            "SELECT arg_max(kind, value), argmax(kind, value), arg_max(kind, flag), arg_min(id, value), min_by(id, value) FROM events",
        );
        assert_eq!(
            result.output_columns[0].data_type,
            Type::Varchar,
            "arg_max は arg の型を返す"
        );
        assert_eq!(
            result.output_columns[1].data_type,
            Type::Varchar,
            "argmax は arg_max と同じ型を返す"
        );
        assert_eq!(
            result.output_columns[2].data_type,
            Type::Varchar,
            "val が異なる arg_max も arg の型を返す"
        );
        assert_eq!(
            result.output_columns[3].data_type,
            Type::Int64,
            "arg_min は arg の型を返す"
        );
        assert_eq!(
            result.output_columns[4].data_type,
            Type::Int64,
            "min_by は arg_min と同じ型を返す"
        );
        match result.plan {
            LogicalPlan::Project { input, .. } => match *input {
                LogicalPlan::Aggregate { aggregates, .. } => {
                    assert_eq!(
                        aggregates.len(),
                        3,
                        "引数の一覧が同じ集計は再利用し、異なる集計は分ける"
                    );
                    assert_eq!(
                        aggregates[0].function,
                        AggregateFunction::ArgMax,
                        "1 つ目は arg_max"
                    );
                    assert_eq!(aggregates[0].arguments.len(), 2, "arg_max は 2 引数");
                    assert_eq!(
                        aggregates[1].function,
                        AggregateFunction::ArgMax,
                        "2 つ目は val が異なる arg_max"
                    );
                    assert_eq!(aggregates[1].arguments.len(), 2, "arg_max は 2 引数");
                    assert_eq!(
                        aggregates[2].function,
                        AggregateFunction::ArgMin,
                        "3 つ目は arg_min"
                    );
                    assert_eq!(aggregates[2].arguments.len(), 2, "arg_min は 2 引数");
                }
                other => panic!("Aggregate ではない: {other:?}"),
            },
            other => panic!("Project ではない: {other:?}"),
        }
    }

    #[test]
    fn accepts_decimal_arg_max_and_arg_min() {
        // arg_max と arg_min は arg と val に DECIMAL を使える
        for source in [
            "SELECT arg_max(1.5, value) FROM events",
            "SELECT arg_max(kind, 1.5) FROM events",
            "SELECT arg_min(1.5, value) FROM events",
            "SELECT arg_min(kind, 1.5) FROM events",
        ] {
            let result = plan(source);
            assert_eq!(
                result.output_columns.len(),
                1,
                "DECIMAL の引数を束縛できる: {source}"
            );
        }
    }

    #[test]
    fn checks_limit_and_offset() {
        // LIMIT と OFFSET を確かめる
        let result = plan("SELECT id FROM events LIMIT 10");
        match result.plan {
            LogicalPlan::Limit { limit, offset, .. } => {
                assert_eq!(limit, Some(10), "LIMIT");
                assert_eq!(offset, 0, "OFFSET は 0");
            }
            other => panic!("Limit ではない: {other:?}"),
        }
        let result = plan("SELECT id FROM events OFFSET 5");
        match result.plan {
            LogicalPlan::Limit { limit, offset, .. } => {
                assert_eq!(limit, None, "LIMIT なし");
                assert_eq!(offset, 5, "OFFSET");
            }
            other => panic!("Limit ではない: {other:?}"),
        }
        assert_eq!(
            error_kind("SELECT id FROM events LIMIT 1 + 1"),
            BindErrorKind::Unsupported,
            "式の LIMIT は未対応"
        );
        assert_eq!(
            error_kind("SELECT id FROM events LIMIT -1"),
            BindErrorKind::Limit,
            "負の LIMIT"
        );
    }

    #[test]
    fn binds_quoted_identifiers() {
        // 引用符付きの識別子を束縛する
        let result = plan("SELECT \"id\" FROM \"events\"");
        assert_eq!(result.output_columns[0].name, "id", "引用符を外す");
    }
}
