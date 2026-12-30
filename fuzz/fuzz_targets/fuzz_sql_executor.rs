//! `ake-sql` の実行のパニック安全性を検証する。
//!
//! 構造を持った入力から、スキーマ、テーブルの行、SQL を組み立て、
//! parse → bind → optimize → execute を順に実行する。解析、束縛、実行のいずれで
//! エラーになってもパニックしないことと、実行できた結果のカラムの値の数が行数と
//! 一致することを確かめる。あわせて、任意の SQL 文字列も同じスキーマと行に対して
//! 実行する。
//!
//! 最適化後のスキャンは問い合わせに必要なカラムだけを読むため、このターゲットは
//! スキャン層として振る舞い、最適化後の `LogicalPlan::Scan` の `columns` に合わせて
//! 入力のバッチを射影してから execute に渡す。

#![no_main]

use std::fmt::Write as _;

use ake_sql::batch::Batch;
use ake_sql::binder::bind;
use ake_sql::decimal::Decimal;
use ake_sql::executor::execute;
use ake_sql::interval::Interval;
use ake_sql::optimize::optimize;
use ake_sql::parser::parse;
use ake_sql::plan::{LogicalPlan, QueryPlan};
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

/// fuzz 入力。
#[derive(Debug, Arbitrary)]
struct FuzzInput {
    /// テーブルのカラムの定義。
    columns: Vec<ColumnSpec>,
    /// テーブルの行。各行はカラムの定義と同じ長さに揃えられる。
    rows: Vec<Vec<CellInput>>,
    /// 構造から組み立てる問い合わせ。
    query: QuerySpec,
    /// 任意の SQL 文字列。構造から組み立てる問い合わせとは別に実行する。
    raw_sql: String,
}

/// カラムの定義の入力。
#[derive(Debug, Arbitrary)]
struct ColumnSpec {
    /// データ型を選ぶための番号。
    type_index: u8,
    /// NULL を許容するかどうか。
    nullable: bool,
}

/// 1 つのセルの入力。
///
/// どの型のカラムにも使えるよう、型ごとの値をすべて持つ。カラムの型に応じて
/// 対応する値だけを使う。
#[derive(Debug, Default, Clone, Arbitrary)]
struct CellInput {
    /// NULL にするかどうか。NULL を許容しないカラムでは無視する。
    null: bool,
    /// 真偽値。
    boolean: bool,
    /// 整数。INTEGER では下位 32 bit、HUGEINT では符号拡張して使う。
    integer: i64,
    /// 浮動小数点数。
    float: f64,
    /// 文字列。
    text: String,
    /// バイト列。
    bytes: Vec<u8>,
}

/// 構造から組み立てる問い合わせ。
#[derive(Debug, Arbitrary)]
struct QuerySpec {
    /// DISTINCT を指定するかどうか。
    distinct: bool,
    /// 選択リスト。空の場合は `*` にする。
    select_list: Vec<SelectItemSpec>,
    /// WHERE の条件。
    filter: Option<PredicateSpec>,
    /// GROUP BY のカラム番号。
    group_by: Vec<u8>,
    /// HAVING の条件。
    having: Option<PredicateSpec>,
    /// ORDER BY の並び。
    order_by: Vec<OrderSpec>,
    /// LIMIT の値。
    limit: Option<u32>,
    /// OFFSET の値。
    offset: Option<u32>,
}

/// 選択リストの要素の入力。
#[derive(Debug, Arbitrary)]
enum SelectItemSpec {
    /// すべてのカラム。
    Wildcard,
    /// カラム参照。
    Column(u8),
    /// リテラル。
    Literal(LiteralSpec),
    /// 単項演算。
    Unary {
        /// 演算子を選ぶための番号。
        op: u8,
        /// オペランド。
        operand: OperandSpec,
    },
    /// 二項演算。
    Binary {
        /// 演算子を選ぶための番号。
        op: u8,
        /// 左のオペランド。
        left: OperandSpec,
        /// 右のオペランド。
        right: OperandSpec,
    },
    /// 集計関数の呼び出し。
    Aggregate(AggregateSpec),
    /// NULL かどうかの判定。
    IsNull {
        /// 判定するカラムの番号。
        column: u8,
        /// NOT を付けるかどうか。
        negated: bool,
    },
    /// IN の判定。
    InList {
        /// 判定するカラムの番号。
        column: u8,
        /// 値の一覧。
        list: Vec<LiteralSpec>,
        /// NOT を付けるかどうか。
        negated: bool,
    },
    /// BETWEEN の判定。
    Between {
        /// 判定するカラムの番号。
        column: u8,
        /// 下限。
        low: LiteralSpec,
        /// 上限。
        high: LiteralSpec,
        /// NOT を付けるかどうか。
        negated: bool,
    },
}

/// 式のオペランドの入力。
#[derive(Debug, Arbitrary)]
enum OperandSpec {
    /// カラム参照。
    Column(u8),
    /// リテラル。
    Literal(LiteralSpec),
}

/// リテラルの入力。
#[derive(Debug, Arbitrary)]
enum LiteralSpec {
    /// NULL。
    Null,
    /// 真偽値。
    Boolean(bool),
    /// 整数。
    Integer(i64),
    /// 浮動小数点数。
    Float(f64),
    /// 文字列。
    Text(String),
}

/// 集計関数の呼び出しの入力。
#[derive(Debug, Arbitrary)]
enum AggregateSpec {
    /// `count(*)`。
    CountStar,
    /// `count(expr)`。
    Count(OperandSpec),
    /// `sum(expr)`。
    Sum(OperandSpec),
    /// `min(expr)`。
    Min(OperandSpec),
    /// `max(expr)`。
    Max(OperandSpec),
    /// `avg(expr)`。
    Avg(OperandSpec),
}

/// WHERE や HAVING の条件の入力。
#[derive(Debug, Arbitrary)]
enum PredicateSpec {
    /// 単一の条件。
    Simple(SimplePredicate),
    /// 2 つの条件を論理演算子でつないだ条件。
    Combined {
        /// 論理演算子。
        op: LogicalOpSpec,
        /// 左の条件。
        left: SimplePredicate,
        /// 右の条件。
        right: SimplePredicate,
    },
}

/// 論理演算子の入力。
#[derive(Debug, Arbitrary)]
enum LogicalOpSpec {
    /// 論理積。
    And,
    /// 論理和。
    Or,
}

/// 単一の条件の入力。
#[derive(Debug, Arbitrary)]
enum SimplePredicate {
    /// カラムとリテラルの比較。
    Comparison {
        /// 比較するカラムの番号。
        column: u8,
        /// 比較演算子を選ぶための番号。
        op: u8,
        /// 比較する値。
        value: LiteralSpec,
    },
    /// NULL かどうかの判定。
    IsNull {
        /// 判定するカラムの番号。
        column: u8,
        /// NOT を付けるかどうか。
        negated: bool,
    },
    /// BETWEEN の判定。
    Between {
        /// 判定するカラムの番号。
        column: u8,
        /// 下限。
        low: LiteralSpec,
        /// 上限。
        high: LiteralSpec,
        /// NOT を付けるかどうか。
        negated: bool,
    },
    /// IN の判定。
    InList {
        /// 判定するカラムの番号。
        column: u8,
        /// 値の一覧。
        list: Vec<LiteralSpec>,
        /// NOT を付けるかどうか。
        negated: bool,
    },
    /// 真偽値カラムの判定。
    Truth {
        /// 判定するカラムの番号。
        column: u8,
        /// NOT を付けるかどうか。
        negated: bool,
    },
}

/// ORDER BY の 1 キーの入力。
#[derive(Debug, Arbitrary)]
struct OrderSpec {
    /// 並び替えるカラムの番号。
    column: u8,
    /// 降順にするかどうか。
    descending: bool,
    /// NULL の扱い。`None` の場合は指定しない。
    nulls_first: Option<bool>,
}

/// 二項演算子の SQL での表記。
///
/// 先頭 6 個が比較演算子で、比較の条件ではこの範囲だけを使う。
const BINARY_OP_SYMBOLS: [&str; 14] = [
    "=", "<>", "<", "<=", ">", ">=", "AND", "OR", "+", "-", "*", "/", "//", "%",
];

/// 単項演算子の SQL での表記。
const UNARY_OP_SYMBOLS: [&str; 3] = ["NOT", "-", "+"];

/// 番号からカラムの型を選ぶ。
///
/// DECIMAL は桁数とスケールを固定し、どの行の値でも作りやすくしている。
fn column_type(index: u8) -> Type {
    match index % 9 {
        0 => Type::Boolean,
        1 => Type::Int32,
        2 => Type::Int64,
        3 => Type::Int128,
        4 => Type::Float32,
        5 => Type::Float64,
        6 => Type::Decimal {
            precision: 10,
            scale: 2,
        },
        7 => Type::Varchar,
        _ => Type::Binary,
    }
}

/// カラムの定義からスキーマを組み立てる。
fn build_schema(columns: &[ColumnSpec]) -> TableSchema {
    TableSchema {
        name: String::from("t"),
        columns: columns
            .iter()
            .enumerate()
            .map(|(index, spec)| ColumnDef {
                name: format!("c{index}"),
                data_type: column_type(spec.type_index),
                nullable: spec.nullable,
            })
            .collect(),
    }
}

/// カラムの型に合わせて、セルの入力から値を組み立てる。
///
/// NULL を許容しないカラムでは、入力の `null` を無視して非 NULL の値を作る。
fn cell_value(cell: &CellInput, data_type: Type, nullable: bool) -> Value {
    if nullable && cell.null {
        return Value::Null;
    }
    match data_type {
        Type::Boolean => Value::Boolean(cell.boolean),
        Type::Int32 => Value::Int32(cell.integer as i32),
        Type::Int64 => Value::Int64(cell.integer),
        Type::Int128 => Value::Int128(i128::from(cell.integer)),
        Type::Float32 => Value::Float32(cell.float as f32),
        Type::Float64 => Value::Float64(cell.float),
        Type::Decimal { precision, scale } => {
            // 桁数に収まるよう、生成した整数を桁数の範囲へ折り返す
            let limit = 10i128.pow(u32::from(precision));
            let value = i128::from(cell.integer).rem_euclid(limit);
            Value::Decimal(
                Decimal::new(value, precision, scale)
                    .expect("桁数の範囲に収めた値なので小数を作れる"),
            )
        }
        Type::Varchar => Value::Varchar(cell.text.clone()),
        Type::Binary => Value::Binary(cell.bytes.clone()),
        Type::Timestamp => Value::Timestamp(cell.integer),
        Type::Timestamptz => Value::Timestamptz(cell.integer),
        Type::Date => Value::Date(cell.integer as i32),
        Type::Time => {
            // TIME は 24:00:00 までの範囲へ折り返す。
            Value::Time(cell.integer.rem_euclid(86_400_000_001))
        }
        Type::Interval => {
            // 構造化入力の型選択では INTERVAL を生成しないが、網羅性のために扱う。
            Value::Interval(Interval::new(
                cell.integer as i32,
                cell.integer as i32,
                cell.integer,
            ))
        }
        Type::Null => Value::Null,
        Type::List(_) => {
            // 構造化入力の型選択では LIST を生成しないが、網羅性のために扱う。
            Value::Null
        }
    }
}

/// 行の入力から、スキーマに一致する行の値を組み立てる。
///
/// 行がカラムの数より短い場合は既定のセルで埋め、長い場合は先頭からカラムの数だけ使う。
fn build_rows(schema: &TableSchema, rows: &[Vec<CellInput>]) -> Vec<Vec<Value>> {
    rows.iter()
        .map(|row| {
            schema
                .columns
                .iter()
                .enumerate()
                .map(|(index, column)| {
                    let cell = row.get(index).cloned().unwrap_or_default();
                    cell_value(&cell, column.data_type, column.nullable)
                })
                .collect()
        })
        .collect()
}

/// カラムの番号からカラム名を作る。
fn column_name(index: u8, column_count: usize) -> String {
    format!("c{}", usize::from(index) % column_count)
}

/// リテラルを SQL の表記に書き出す。
fn render_literal(literal: &LiteralSpec, sql: &mut String) {
    match literal {
        LiteralSpec::Null => sql.push_str("NULL"),
        LiteralSpec::Boolean(value) => sql.push_str(if *value { "TRUE" } else { "FALSE" }),
        LiteralSpec::Integer(value) => {
            let _ = write!(sql, "{value}");
        }
        LiteralSpec::Float(value) => {
            // NaN と無限大は SQL のリテラルにできないため、0 に置き換える
            let value = if value.is_finite() { *value } else { 0.0 };
            let _ = write!(sql, "{value:?}");
        }
        LiteralSpec::Text(value) => {
            // SQL の文字列リテラルでは、単一引用符を 2 つ並べてエスケープする
            sql.push('\'');
            sql.push_str(&value.replace('\'', "''"));
            sql.push('\'');
        }
    }
}

/// 値の一覧を SQL の表記に書き出す。
fn render_literal_list(list: &[LiteralSpec], sql: &mut String) {
    if list.is_empty() {
        // 空の IN リストは構文エラーになるため、NULL を 1 つ入れて構文を保つ
        sql.push_str("NULL");
        return;
    }
    for (index, literal) in list.iter().enumerate() {
        if index > 0 {
            sql.push_str(", ");
        }
        render_literal(literal, sql);
    }
}

/// オペランドを SQL の表記に書き出す。
fn render_operand(operand: &OperandSpec, column_count: usize, sql: &mut String) {
    match operand {
        OperandSpec::Column(index) => sql.push_str(&column_name(*index, column_count)),
        OperandSpec::Literal(literal) => render_literal(literal, sql),
    }
}

/// 集計関数の呼び出しを SQL の表記に書き出す。
fn render_aggregate(aggregate: &AggregateSpec, column_count: usize, sql: &mut String) {
    match aggregate {
        AggregateSpec::CountStar => sql.push_str("count(*)"),
        AggregateSpec::Count(argument) => {
            sql.push_str("count(");
            render_operand(argument, column_count, sql);
            sql.push(')');
        }
        AggregateSpec::Sum(argument) => {
            sql.push_str("sum(");
            render_operand(argument, column_count, sql);
            sql.push(')');
        }
        AggregateSpec::Min(argument) => {
            sql.push_str("min(");
            render_operand(argument, column_count, sql);
            sql.push(')');
        }
        AggregateSpec::Max(argument) => {
            sql.push_str("max(");
            render_operand(argument, column_count, sql);
            sql.push(')');
        }
        AggregateSpec::Avg(argument) => {
            sql.push_str("avg(");
            render_operand(argument, column_count, sql);
            sql.push(')');
        }
    }
}

/// 選択リストの要素を SQL の表記に書き出す。
fn render_select_item(item: &SelectItemSpec, column_count: usize, sql: &mut String) {
    match item {
        SelectItemSpec::Wildcard => sql.push('*'),
        SelectItemSpec::Column(index) => sql.push_str(&column_name(*index, column_count)),
        SelectItemSpec::Literal(literal) => render_literal(literal, sql),
        SelectItemSpec::Unary { op, operand } => {
            sql.push('(');
            sql.push_str(UNARY_OP_SYMBOLS[usize::from(*op) % UNARY_OP_SYMBOLS.len()]);
            sql.push(' ');
            render_operand(operand, column_count, sql);
            sql.push(')');
        }
        SelectItemSpec::Binary { op, left, right } => {
            sql.push('(');
            render_operand(left, column_count, sql);
            sql.push(' ');
            sql.push_str(BINARY_OP_SYMBOLS[usize::from(*op) % BINARY_OP_SYMBOLS.len()]);
            sql.push(' ');
            render_operand(right, column_count, sql);
            sql.push(')');
        }
        SelectItemSpec::Aggregate(aggregate) => render_aggregate(aggregate, column_count, sql),
        SelectItemSpec::IsNull { column, negated } => {
            sql.push('(');
            sql.push_str(&column_name(*column, column_count));
            if *negated {
                sql.push_str(" IS NOT NULL");
            } else {
                sql.push_str(" IS NULL");
            }
            sql.push(')');
        }
        SelectItemSpec::InList {
            column,
            list,
            negated,
        } => {
            sql.push('(');
            sql.push_str(&column_name(*column, column_count));
            if *negated {
                sql.push_str(" NOT IN (");
            } else {
                sql.push_str(" IN (");
            }
            render_literal_list(list, sql);
            sql.push_str("))");
        }
        SelectItemSpec::Between {
            column,
            low,
            high,
            negated,
        } => {
            sql.push('(');
            sql.push_str(&column_name(*column, column_count));
            if *negated {
                sql.push_str(" NOT BETWEEN ");
            } else {
                sql.push_str(" BETWEEN ");
            }
            render_literal(low, sql);
            sql.push_str(" AND ");
            render_literal(high, sql);
            sql.push(')');
        }
    }
}

/// 単一の条件を SQL の表記に書き出す。
fn render_simple_predicate(predicate: &SimplePredicate, column_count: usize, sql: &mut String) {
    match predicate {
        SimplePredicate::Comparison { column, op, value } => {
            sql.push('(');
            sql.push_str(&column_name(*column, column_count));
            sql.push(' ');
            // 比較の条件では、先頭の 6 個の比較演算子だけを使う
            sql.push_str(BINARY_OP_SYMBOLS[usize::from(*op) % 6]);
            sql.push(' ');
            render_literal(value, sql);
            sql.push(')');
        }
        SimplePredicate::IsNull { column, negated } => {
            sql.push('(');
            sql.push_str(&column_name(*column, column_count));
            if *negated {
                sql.push_str(" IS NOT NULL");
            } else {
                sql.push_str(" IS NULL");
            }
            sql.push(')');
        }
        SimplePredicate::Between {
            column,
            low,
            high,
            negated,
        } => {
            sql.push('(');
            sql.push_str(&column_name(*column, column_count));
            if *negated {
                sql.push_str(" NOT BETWEEN ");
            } else {
                sql.push_str(" BETWEEN ");
            }
            render_literal(low, sql);
            sql.push_str(" AND ");
            render_literal(high, sql);
            sql.push(')');
        }
        SimplePredicate::InList {
            column,
            list,
            negated,
        } => {
            sql.push('(');
            sql.push_str(&column_name(*column, column_count));
            if *negated {
                sql.push_str(" NOT IN (");
            } else {
                sql.push_str(" IN (");
            }
            render_literal_list(list, sql);
            sql.push_str("))");
        }
        SimplePredicate::Truth { column, negated } => {
            sql.push('(');
            if *negated {
                sql.push_str("NOT ");
            }
            sql.push_str(&column_name(*column, column_count));
            sql.push(')');
        }
    }
}

/// WHERE や HAVING の条件を SQL の表記に書き出す。
fn render_predicate(predicate: &PredicateSpec, column_count: usize, sql: &mut String) {
    match predicate {
        PredicateSpec::Simple(simple) => render_simple_predicate(simple, column_count, sql),
        PredicateSpec::Combined { op, left, right } => {
            sql.push('(');
            render_simple_predicate(left, column_count, sql);
            sql.push(' ');
            sql.push_str(match op {
                LogicalOpSpec::And => "AND",
                LogicalOpSpec::Or => "OR",
            });
            sql.push(' ');
            render_simple_predicate(right, column_count, sql);
            sql.push(')');
        }
    }
}

/// 構造から SQL の文字列を組み立てる。
fn build_query(query: &QuerySpec, column_count: usize) -> String {
    let mut sql = String::from("SELECT ");
    if query.distinct {
        sql.push_str("DISTINCT ");
    }
    if query.select_list.is_empty() {
        sql.push('*');
    } else {
        for (index, item) in query.select_list.iter().enumerate() {
            if index > 0 {
                sql.push_str(", ");
            }
            render_select_item(item, column_count, &mut sql);
        }
    }
    sql.push_str(" FROM t");
    if let Some(filter) = &query.filter {
        sql.push_str(" WHERE ");
        render_predicate(filter, column_count, &mut sql);
    }
    if !query.group_by.is_empty() {
        sql.push_str(" GROUP BY ");
        for (index, column) in query.group_by.iter().enumerate() {
            if index > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&column_name(*column, column_count));
        }
    }
    if let Some(having) = &query.having {
        sql.push_str(" HAVING ");
        render_predicate(having, column_count, &mut sql);
    }
    if !query.order_by.is_empty() {
        sql.push_str(" ORDER BY ");
        for (index, order) in query.order_by.iter().enumerate() {
            if index > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&column_name(order.column, column_count));
            if order.descending {
                sql.push_str(" DESC");
            }
            match order.nulls_first {
                Some(true) => sql.push_str(" NULLS FIRST"),
                Some(false) => sql.push_str(" NULLS LAST"),
                None => {}
            }
        }
    }
    if let Some(limit) = query.limit {
        let _ = write!(sql, " LIMIT {limit}");
    }
    if let Some(offset) = query.offset {
        let _ = write!(sql, " OFFSET {offset}");
    }
    sql
}

/// 最適化後のプランから、スキャンが読むカラムの位置を取り出す。
fn scan_columns(plan: &LogicalPlan) -> Option<&[usize]> {
    match plan {
        LogicalPlan::Scan { columns, .. } => Some(columns),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Having { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Distinct { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Unnest { input, .. } => scan_columns(input),
        LogicalPlan::Join { .. } | LogicalPlan::SetOperation { .. } => None,
        LogicalPlan::Subquery { input } => scan_columns(input),
        LogicalPlan::Window { input, .. } => scan_columns(input),
        LogicalPlan::Values { .. } => None,
    }
}

/// 1 つの SQL を、parse → bind → optimize → execute の順に実行する。
///
/// どの段階のエラーでも、その Display と Debug の文字列化でパニックしないことを
/// 確かめる。実行できた場合は、結果のカラムの値の数が行数と一致することと、
/// 結果の Debug 表現でもパニックしないことを確かめる。
fn run_query(schema: &TableSchema, input: &Batch, sql: &str) {
    let statement = match parse(sql) {
        Ok(statement) => statement,
        Err(error) => {
            // エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる
            let _ = format!("{error} {error:?}");
            return;
        }
    };
    let plan = match bind(schema, &statement) {
        Ok(plan) => plan,
        Err(error) => {
            // エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる
            let _ = format!("{error} {error:?}");
            return;
        }
    };
    let optimized: QueryPlan = optimize(&plan);
    // スキャン層として振る舞い、最適化後のスキャンが読むカラムに合わせて入力を射影する
    let columns = scan_columns(&optimized.plan).expect("束縛したプランにはスキャンが含まれる");
    let projected = match input.select_columns(columns) {
        Ok(batch) => batch,
        Err(error) => {
            // エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる
            let _ = format!("{error} {error:?}");
            return;
        }
    };
    match execute(&optimized, vec![projected]) {
        Ok(result) => {
            // 結果のカラムの値の数が行数と一致することを確かめる
            for column in &result.columns {
                assert_eq!(
                    column.values.len(),
                    result.row_count,
                    "結果のカラムの値の数が行数と一致する"
                );
            }
            // 結果の Debug 表現でもパニックしないことを確かめる
            let _ = format!("{result:?}");
        }
        Err(error) => {
            // エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる
            let _ = format!("{error} {error:?}");
        }
    }
}

fuzz_target!(|input: FuzzInput| {
    let schema = build_schema(&input.columns);
    let rows = build_rows(&schema, &input.rows);
    let data_types: Vec<Type> = schema
        .columns
        .iter()
        .map(|column| column.data_type)
        .collect();
    let batch = Batch::from_rows(rows, &data_types).expect("組み立てた行はスキーマに一致する");

    // 構造を持った入力から組み立てた問い合わせを実行する。
    // カラムが無い場合はカラムを参照できないため、任意の SQL 文字列だけを実行する。
    if !schema.columns.is_empty() {
        let sql = build_query(&input.query, schema.columns.len());
        run_query(&schema, &batch, &sql);
    }
    // 任意の SQL 文字列も、同じスキーマと行に対して実行する
    run_query(&schema, &batch, &input.raw_sql);
});
