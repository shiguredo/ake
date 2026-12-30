//! `ake-sql` の WebAssembly バインディング。
//!
//! JavaScript から SQL と Iceberg のスナップショットの入力を受け取り、SQL を実行して
//! 列指向の結果を返す。ファイルの読み取りは行わず、呼び出し側がバイト列を渡す。

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::string::{String, ToString};
use std::vec::Vec;

use ake_sql::ast::{AggregateArgument, Expr, SelectExpr, SelectStatement, Statement, TableFactor};
use ake_sql::executor::{QueryInput, StreamingQuery, execute_with_tables, is_streamable_plan};
use ake_sql::parser::parse;
use ake_sql::plan::QueryPlan;
use ake_sql::types::Type;
use ake_sql::value::Value;
use ake_sql_iceberg::{
    DataFile, DeleteFile, FileStatistics, ScanColumn, ScanLimits, ScanSchema, Scanner, TableScanner,
};
use nojson::{JsonParseError, JsonValueKind, RawJson, RawJsonValue};
use wasm_bindgen::JsError;
use wasm_bindgen::prelude::wasm_bindgen;

/// JSON の値の型に使う別名。
type JsonValue<'text, 'raw> = RawJsonValue<'text, 'raw>;

/// エラーを JavaScript の `Error` にする。
fn js_error(error: impl core::fmt::Display) -> JsError {
    JsError::new(&error.to_string())
}

/// エラーを文字列にする。
fn text_error(error: impl core::fmt::Display) -> String {
    error.to_string()
}

/// オブジェクトから必須の項目を取り出す。
fn member<'text, 'raw>(
    object: JsonValue<'text, 'raw>,
    key: &str,
) -> Result<JsonValue<'text, 'raw>, String> {
    object
        .to_member(key)
        .map_err(text_error)?
        .required()
        .map_err(text_error)
}

/// オブジェクトから必須の項目を取り出し、型を変換する。
fn get<'text, 'raw, Output>(object: JsonValue<'text, 'raw>, key: &str) -> Result<Output, String>
where
    Output: TryFrom<JsonValue<'text, 'raw>, Error = JsonParseError>,
{
    member(object, key)?.try_into().map_err(text_error)
}

/// オブジェクトから省略可能な項目を取り出す。
///
/// 項目がない場合と、値が JSON の `null` の場合に `None` を返す。
fn optional<'text, 'raw>(
    object: JsonValue<'text, 'raw>,
    key: &str,
) -> Result<Option<JsonValue<'text, 'raw>>, String> {
    let Some(value) = object.to_member(key).map_err(text_error)?.optional() else {
        return Ok(None);
    };
    if value.kind() == JsonValueKind::Null {
        return Ok(None);
    }
    Ok(Some(value))
}

/// SQL が参照するテーブルの名前を取り出す。
fn query_table_name_of(sql: &str) -> Result<String, String> {
    let statement = parse(sql).map_err(text_error)?;
    let Statement::Select(select) = statement;
    collect_query_table_names(&select)
        .into_iter()
        .next()
        .ok_or_else(|| String::from("the query has no table"))
}

/// SQL が参照するテーブルの名前を返す。
#[wasm_bindgen(js_name = queryTableName)]
pub fn query_table_name(sql: &str) -> Result<String, JsError> {
    query_table_name_of(sql).map_err(js_error)
}

/// テーブル名を重複を除いて集める。
fn push_table_name(names: &mut Vec<String>, seen: &mut BTreeSet<String>, name: &str) {
    if seen.insert(name.to_ascii_lowercase()) {
        names.push(name.to_string());
    }
}

/// テーブル参照が参照するテーブルの名前を集める。
fn collect_table_factor_names(
    factor: &TableFactor,
    cte_names: &BTreeSet<String>,
    names: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    match factor {
        TableFactor::Table(table) => {
            if !cte_names.contains(&table.name.value.to_ascii_lowercase()) {
                push_table_name(names, seen, &table.name.value);
            }
        }
        TableFactor::SingleRow { .. } => {}
        TableFactor::Values { rows, .. } => {
            for row in rows {
                for expr in row {
                    collect_expr_table_names(expr, cte_names, names, seen);
                }
            }
        }
        TableFactor::Subquery { select, .. } => {
            collect_select_table_names(select, cte_names, names, seen);
        }
        TableFactor::Unpivot { source, .. } => {
            collect_table_factor_names(source, cte_names, names, seen);
        }
        TableFactor::Unnest { expression, .. } => {
            collect_expr_table_names(expression, cte_names, names, seen);
        }
        TableFactor::Pivot {
            source,
            values,
            aggregates,
            group_by,
            ..
        } => {
            collect_table_factor_names(source, cte_names, names, seen);
            for value in values {
                collect_expr_table_names(&value.expr, cte_names, names, seen);
            }
            for aggregate in aggregates {
                collect_expr_table_names(&aggregate.expr, cte_names, names, seen);
            }
            for expr in group_by {
                collect_expr_table_names(expr, cte_names, names, seen);
            }
        }
    }
}

/// 式が参照するテーブルの名前を集める。
fn collect_expr_table_names(
    expr: &Expr,
    cte_names: &BTreeSet<String>,
    names: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    match expr {
        Expr::Subquery { select, .. } | Expr::Exists { select, .. } => {
            collect_select_table_names(select, cte_names, names, seen);
        }
        Expr::InSubquery { expr, select, .. } => {
            collect_expr_table_names(expr, cte_names, names, seen);
            collect_select_table_names(select, cte_names, names, seen);
        }
        Expr::Column { .. } | Expr::Literal { .. } | Expr::CurrentTime { .. } => {}
        Expr::List { elements, .. } => {
            for element in elements {
                collect_expr_table_names(element, cte_names, names, seen);
            }
        }
        Expr::Unary { expr, .. } | Expr::Parenthesized { expr, .. } => {
            collect_expr_table_names(expr, cte_names, names, seen);
        }
        Expr::Binary { left, right, .. } => {
            collect_expr_table_names(left, cte_names, names, seen);
            collect_expr_table_names(right, cte_names, names, seen);
        }
        Expr::IsNull { expr, .. } => collect_expr_table_names(expr, cte_names, names, seen),
        Expr::InList { expr, list, .. } => {
            collect_expr_table_names(expr, cte_names, names, seen);
            for item in list {
                collect_expr_table_names(item, cte_names, names, seen);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            collect_expr_table_names(expr, cte_names, names, seen);
            collect_expr_table_names(low, cte_names, names, seen);
            collect_expr_table_names(high, cte_names, names, seen);
        }
        Expr::Aggregate { argument, .. } => {
            if let AggregateArgument::Exprs(exprs) = argument {
                for expr in exprs {
                    collect_expr_table_names(expr, cte_names, names, seen);
                }
            }
        }
        Expr::Window {
            arguments,
            partition_by,
            order_by,
            ..
        } => {
            for expr in arguments {
                collect_expr_table_names(expr, cte_names, names, seen);
            }
            for expr in partition_by {
                collect_expr_table_names(expr, cte_names, names, seen);
            }
            for order in order_by {
                collect_expr_table_names(&order.expr, cte_names, names, seen);
            }
        }
        Expr::Cast { expr, .. } => {
            collect_expr_table_names(expr, cte_names, names, seen);
        }
        Expr::Case {
            operand,
            branches,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                collect_expr_table_names(operand, cte_names, names, seen);
            }
            for (condition, result) in branches {
                collect_expr_table_names(condition, cte_names, names, seen);
                collect_expr_table_names(result, cte_names, names, seen);
            }
            if let Some(else_expr) = else_expr {
                collect_expr_table_names(else_expr, cte_names, names, seen);
            }
        }
        Expr::Coalesce { arguments, .. } => {
            for argument in arguments {
                collect_expr_table_names(argument, cte_names, names, seen);
            }
        }
        Expr::Function { arguments, .. } => {
            for argument in arguments {
                collect_expr_table_names(argument, cte_names, names, seen);
            }
        }
        Expr::Like { expr, pattern, .. } => {
            collect_expr_table_names(expr, cte_names, names, seen);
            collect_expr_table_names(pattern, cte_names, names, seen);
        }
    }
}

/// SELECT が参照するテーブルの名前を、重複を除いて集める。
fn collect_select_table_names(
    select: &SelectStatement,
    cte_names: &BTreeSet<String>,
    names: &mut Vec<String>,
    seen: &mut BTreeSet<String>,
) {
    collect_table_factor_names(&select.from, cte_names, names, seen);
    for join in &select.joins {
        collect_table_factor_names(&join.table, cte_names, names, seen);
        if let Some(condition) = &join.condition {
            collect_expr_table_names(condition, cte_names, names, seen);
        }
    }
    for item in &select.select_list {
        if let SelectExpr::Expr(expr) = &item.expr {
            collect_expr_table_names(expr, cte_names, names, seen);
        }
    }
    if let Some(expr) = &select.where_clause {
        collect_expr_table_names(expr, cte_names, names, seen);
    }
    for expr in &select.group_by {
        collect_expr_table_names(expr, cte_names, names, seen);
    }
    if let Some(expr) = &select.having {
        collect_expr_table_names(expr, cte_names, names, seen);
    }
    for expr in &select.distinct_on {
        collect_expr_table_names(expr, cte_names, names, seen);
    }
    if let Some(expr) = &select.qualify {
        collect_expr_table_names(expr, cte_names, names, seen);
    }
    for order in &select.order_by {
        collect_expr_table_names(&order.expr, cte_names, names, seen);
    }
    for operation in &select.set_operations {
        collect_select_table_names(&operation.select, cte_names, names, seen);
    }
}

/// SQL が参照するテーブルの名前を、重複を除いて集める。
fn collect_query_table_names(select: &SelectStatement) -> Vec<String> {
    let mut names = Vec::new();
    let mut seen = BTreeSet::new();
    let mut cte_names = BTreeSet::new();
    for cte in &select.ctes {
        collect_select_table_names(&cte.select, &cte_names, &mut names, &mut seen);
        cte_names.insert(cte.name.value.to_ascii_lowercase());
    }
    collect_select_table_names(select, &cte_names, &mut names, &mut seen);
    names
}

/// SQL が参照するテーブルの名前を、重複を除いて返す。
#[wasm_bindgen(js_name = queryTableNames)]
pub fn query_table_names(sql: &str) -> Result<Vec<String>, JsError> {
    let statement = parse(sql).map_err(js_error)?;
    let Statement::Select(select) = statement;
    Ok(collect_query_table_names(&select))
}

/// SELECT に JOIN またはカンマ結合があるかどうかを返す。
fn select_has_join(select: &SelectStatement) -> bool {
    if !select.joins.is_empty() {
        return true;
    }
    select
        .set_operations
        .iter()
        .any(|operation| select_has_join(&operation.select))
}

/// SQL に JOIN またはカンマ結合があるかどうかを返す。
#[wasm_bindgen(js_name = queryHasJoin)]
pub fn query_has_join(sql: &str) -> Result<bool, JsError> {
    let statement = parse(sql).map_err(js_error)?;
    let Statement::Select(select) = statement;
    Ok(select_has_join(&select))
}

/// テーブル参照がサブクエリかどうかを返す。
fn table_factor_contains_subquery(factor: &TableFactor) -> bool {
    match factor {
        TableFactor::Subquery { .. } => true,
        TableFactor::Table(_) => false,
        TableFactor::SingleRow { .. } => false,
        TableFactor::Values { rows, .. } => rows
            .iter()
            .any(|row| row.iter().any(expr_contains_subquery)),
        TableFactor::Unpivot { source, .. } => table_factor_contains_subquery(source),
        TableFactor::Unnest { expression, .. } => expr_contains_subquery(expression),
        TableFactor::Pivot {
            source,
            values,
            aggregates,
            group_by,
            ..
        } => {
            table_factor_contains_subquery(source)
                || values
                    .iter()
                    .any(|value| expr_contains_subquery(&value.expr))
                || aggregates
                    .iter()
                    .any(|aggregate| expr_contains_subquery(&aggregate.expr))
                || group_by.iter().any(expr_contains_subquery)
        }
    }
}

/// 式がサブクエリを含むかどうかを返す。
fn expr_contains_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Subquery { .. } | Expr::InSubquery { .. } | Expr::Exists { .. } => true,
        Expr::Column { .. } | Expr::Literal { .. } | Expr::CurrentTime { .. } => false,
        Expr::List { elements, .. } => elements.iter().any(expr_contains_subquery),
        Expr::Unary { expr, .. } | Expr::Parenthesized { expr, .. } => expr_contains_subquery(expr),
        Expr::Binary { left, right, .. } => {
            expr_contains_subquery(left) || expr_contains_subquery(right)
        }
        Expr::IsNull { expr, .. } => expr_contains_subquery(expr),
        Expr::InList { expr, list, .. } => {
            expr_contains_subquery(expr) || list.iter().any(expr_contains_subquery)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            expr_contains_subquery(expr)
                || expr_contains_subquery(low)
                || expr_contains_subquery(high)
        }
        Expr::Aggregate { argument, .. } => match argument {
            AggregateArgument::Exprs(exprs) => exprs.iter().any(expr_contains_subquery),
            AggregateArgument::Star => false,
        },
        Expr::Window {
            arguments,
            partition_by,
            order_by,
            ..
        } => {
            arguments.iter().any(expr_contains_subquery)
                || partition_by.iter().any(expr_contains_subquery)
                || order_by
                    .iter()
                    .any(|order| expr_contains_subquery(&order.expr))
        }
        Expr::Cast { expr, .. } => expr_contains_subquery(expr),
        Expr::Case {
            operand,
            branches,
            else_expr,
            ..
        } => {
            operand.as_deref().is_some_and(expr_contains_subquery)
                || branches.iter().any(|(condition, result)| {
                    expr_contains_subquery(condition) || expr_contains_subquery(result)
                })
                || else_expr.as_deref().is_some_and(expr_contains_subquery)
        }
        Expr::Coalesce { arguments, .. } => arguments.iter().any(expr_contains_subquery),
        Expr::Function { arguments, .. } => arguments.iter().any(expr_contains_subquery),
        Expr::Like { expr, pattern, .. } => {
            expr_contains_subquery(expr) || expr_contains_subquery(pattern)
        }
    }
}

/// SELECT がサブクエリを含むかどうかを返す。
fn select_contains_subquery(select: &SelectStatement) -> bool {
    if table_factor_contains_subquery(&select.from) {
        return true;
    }
    for join in &select.joins {
        if table_factor_contains_subquery(&join.table) {
            return true;
        }
        if join.condition.as_ref().is_some_and(expr_contains_subquery) {
            return true;
        }
    }
    for item in &select.select_list {
        if let SelectExpr::Expr(expr) = &item.expr
            && expr_contains_subquery(expr)
        {
            return true;
        }
    }
    if select
        .where_clause
        .as_ref()
        .is_some_and(expr_contains_subquery)
        || select.group_by.iter().any(expr_contains_subquery)
        || select.having.as_ref().is_some_and(expr_contains_subquery)
        || select.distinct_on.iter().any(expr_contains_subquery)
        || select.qualify.as_ref().is_some_and(expr_contains_subquery)
        || select
            .order_by
            .iter()
            .any(|order| expr_contains_subquery(&order.expr))
    {
        return true;
    }
    select
        .set_operations
        .iter()
        .any(|operation| select_contains_subquery(&operation.select))
}

/// SQL がサブクエリを含むかどうかを返す。
#[wasm_bindgen(js_name = queryHasSubquery)]
pub fn query_has_subquery(sql: &str) -> Result<bool, JsError> {
    let statement = parse(sql).map_err(js_error)?;
    let Statement::Select(select) = statement;
    Ok(select_contains_subquery(&select))
}

/// SQL が WITH 句を含むかどうかを返す。
#[wasm_bindgen(js_name = queryHasCte)]
pub fn query_has_cte(sql: &str) -> Result<bool, JsError> {
    let statement = parse(sql).map_err(js_error)?;
    let Statement::Select(select) = statement;
    Ok(!select.ctes.is_empty())
}

/// スナップショットの入力を読む。
fn parse_request(input: JsonValue<'_, '_>) -> Result<Scanner, String> {
    let sql: String = get(input, "sql")?;
    let schema = parse_schema(member(input, "schema")?)?;
    let data_files = parse_data_files(member(input, "dataFiles")?)?;
    let delete_files = parse_delete_files(member(input, "deleteFiles")?)?;
    let limits = parse_limits(member(input, "limits")?)?;
    let now_micros = parse_now_micros(input)?;
    let statement = parse(&sql).map_err(text_error)?;
    let plan = ake_sql::binder::bind_with_now(&schema.table_schema(), &statement, now_micros)
        .map_err(text_error)?;
    Scanner::new(&schema, &plan, data_files, delete_files, limits).map_err(text_error)
}

/// リクエストの `nowMs` を UTC のマイクロ秒へ変換する。
///
/// `nowMs` はエポックからのミリ秒で、省略できる。省略した場合は `None` を返し、
/// 現在時刻を使う SQL は束縛エラーになる。小数部はマイクロ秒へ丸める。
fn parse_now_micros(input: JsonValue<'_, '_>) -> Result<Option<i64>, String> {
    let Some(value) = optional(input, "nowMs")? else {
        return Ok(None);
    };
    let now_ms: f64 = value.try_into().map_err(text_error)?;
    if !now_ms.is_finite() {
        return Err(format!(
            "invalid nowMs: expected a finite number, actual={now_ms}"
        ));
    }
    let micros = (now_ms * 1000.0).round();
    // i64::MAX を f64 にすると 2^63 になるため、上限は 2^63 と厳密に比べる。
    if !micros.is_finite()
        || micros < -9_223_372_036_854_775_808.0
        || micros >= 9_223_372_036_854_775_808.0
    {
        return Err(format!(
            "invalid nowMs: converted value is out of range, actual={now_ms}"
        ));
    }
    Ok(Some(micros as i64))
}

/// スキーマの JSON を読む。
fn parse_schema(input: JsonValue<'_, '_>) -> Result<ScanSchema, String> {
    let table_name: String = get(input, "table")?;
    let mut columns = Vec::new();
    for column in member(input, "columns")?.to_array().map_err(text_error)? {
        let name: String = get(column, "name")?;
        let kind: String = get(column, "type")?;
        let nullable: bool = get(column, "nullable")?;
        let field_id: i32 = get(column, "fieldId")?;
        if field_id <= 0 {
            return Err(format!(
                "invalid iceberg field id: column={name}, fieldId={field_id}"
            ));
        }
        let data_type = match kind.as_str() {
            "boolean" => Type::Boolean,
            "int32" => Type::Int32,
            "int64" => Type::Int64,
            "float32" => Type::Float32,
            "float64" => Type::Float64,
            "string" => Type::Varchar,
            "binary" => Type::Binary,
            // ストレージと Iceberg の timestamp カラムは UTC の instant である。
            // SQL では naive な TIMESTAMP と区別するため、TIMESTAMPTZ として扱う。
            "timestamp" | "timestamptz" => Type::Timestamptz,
            // 保存層の DATE と TIME は、そのまま SQL の DATE と TIME として読む。
            "date" => Type::Date,
            "time" => Type::Time,
            _ => {
                return Err(format!(
                    "unsupported SQL column type: column={name}, type={kind}"
                ));
            }
        };
        columns.push(ScanColumn {
            name,
            field_id,
            data_type,
            nullable,
        });
    }
    Ok(ScanSchema {
        table_name,
        columns,
    })
}

/// データファイルの JSON を読む。
fn parse_data_files(input: JsonValue<'_, '_>) -> Result<Vec<DataFile>, String> {
    let mut files = Vec::new();
    for entry in input.to_array().map_err(text_error)? {
        let relative_path: String = get(entry, "relativePath")?;
        let record_count_text: String = get(entry, "recordCount")?;
        let record_count = record_count_text.parse::<u64>().map_err(|_| {
            format!(
                "invalid data file record count: path={relative_path}, recordCount={record_count_text}"
            )
        })?;
        let statistics = optional(entry, "statistics")?
            .map(parse_file_statistics)
            .transpose()?;
        files.push(DataFile {
            relative_path,
            record_count,
            statistics,
        });
    }
    Ok(files)
}

/// データファイルの統計情報の JSON を読む。
fn parse_file_statistics(input: JsonValue<'_, '_>) -> Result<FileStatistics, String> {
    let mut statistics = FileStatistics::default();
    if let Some(bounds) = optional(input, "lowerBounds")? {
        statistics.lower_bounds = parse_bounds(bounds)?;
    }
    if let Some(bounds) = optional(input, "upperBounds")? {
        statistics.upper_bounds = parse_bounds(bounds)?;
    }
    if let Some(counts) = optional(input, "valueCounts")? {
        statistics.value_counts = parse_counts(counts)?;
    }
    if let Some(counts) = optional(input, "nullValueCounts")? {
        statistics.null_value_counts = parse_counts(counts)?;
    }
    Ok(statistics)
}

/// field ID ごとの境界の JSON を読む。
fn parse_bounds(input: JsonValue<'_, '_>) -> Result<BTreeMap<i32, Vec<u8>>, String> {
    let mut bounds = BTreeMap::new();
    for (key, value) in input.to_object().map_err(text_error)? {
        let key: String = key.try_into().map_err(text_error)?;
        let field_id = key
            .parse::<i32>()
            .map_err(|_| format!("invalid statistics field id: fieldId={key}"))?;
        let hex: String = value.try_into().map_err(text_error)?;
        bounds.insert(field_id, decode_hex(&hex)?);
    }
    Ok(bounds)
}

/// field ID ごとの個数の JSON を読む。
fn parse_counts(input: JsonValue<'_, '_>) -> Result<BTreeMap<i32, u64>, String> {
    let mut counts = BTreeMap::new();
    for (key, value) in input.to_object().map_err(text_error)? {
        let key: String = key.try_into().map_err(text_error)?;
        let field_id = key
            .parse::<i32>()
            .map_err(|_| format!("invalid statistics field id: fieldId={key}"))?;
        let text: String = value.try_into().map_err(text_error)?;
        let count = text
            .parse::<u64>()
            .map_err(|_| format!("invalid statistics count: fieldId={field_id}, count={text}"))?;
        counts.insert(field_id, count);
    }
    Ok(counts)
}

/// 16 進数の文字列をバイト列へ戻す。
fn decode_hex(text: &str) -> Result<Vec<u8>, String> {
    if !text.len().is_multiple_of(2) {
        return Err(format!(
            "statistics bound is not valid hex: length={}",
            text.len()
        ));
    }
    let mut bytes = Vec::with_capacity(text.len() / 2);
    let (chunks, _) = text.as_bytes().as_chunks::<2>();
    for chunk in chunks {
        let high = hex_digit(chunk[0])?;
        let low = hex_digit(chunk[1])?;
        bytes.push((high << 4) | low);
    }
    Ok(bytes)
}

/// 16 進数の 1 文字を数値へ変換する。
fn hex_digit(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(String::from("statistics bound is not valid hex")),
    }
}

/// 削除ファイルの JSON を読む。
fn parse_delete_files(input: JsonValue<'_, '_>) -> Result<Vec<DeleteFile>, String> {
    let mut files = Vec::new();
    for entry in input.to_array().map_err(text_error)? {
        let puffin_relative_path: String = get(entry, "puffinRelativePath")?;
        let content_offset_text: String = get(entry, "contentOffset")?;
        let content_length_text: String = get(entry, "contentSizeInBytes")?;
        let referenced_data_file: String = get(entry, "referencedDataFile")?;
        let cardinality_text: String = get(entry, "cardinality")?;
        let content_offset = content_offset_text.parse::<u64>().map_err(|_| {
            format!(
                "invalid deletion vector offset: path={puffin_relative_path}, offset={content_offset_text}"
            )
        })?;
        let content_length = content_length_text.parse::<u64>().map_err(|_| {
            format!(
                "invalid deletion vector length: path={puffin_relative_path}, length={content_length_text}"
            )
        })?;
        let cardinality = cardinality_text.parse::<u64>().map_err(|_| {
            format!(
                "invalid deletion vector cardinality: path={puffin_relative_path}, cardinality={cardinality_text}"
            )
        })?;
        files.push(DeleteFile {
            puffin_relative_path,
            content_offset,
            content_length,
            referenced_data_file,
            cardinality,
        });
    }
    Ok(files)
}

/// 読み取りの上限の JSON を読む。
fn parse_limits(input: JsonValue<'_, '_>) -> Result<ScanLimits, String> {
    let max_rows: f64 = get(input, "maxRows")?;
    let max_bytes: f64 = get(input, "maxBytes")?;
    let max_page_bytes: f64 = get(input, "maxPageBytes")?;
    Ok(ScanLimits {
        max_rows: to_limit(max_rows, "maxRows")?,
        max_bytes: to_limit(max_bytes, "maxBytes")?,
        max_page_bytes: to_limit(max_page_bytes, "maxPageBytes")?,
    })
}

/// JavaScript の数値を、0 以上のプラットフォームの上限内の整数にする。
fn to_limit(value: f64, name: &str) -> Result<usize, String> {
    if !value.is_finite() || value < 0.0 || value.fract() != 0.0 || value > usize::MAX as f64 {
        return Err(format!(
            "invalid {name}: expected a non-negative integer within the platform limit, actual={value}"
        ));
    }
    Ok(value as usize)
}

/// SQL を実行するための状態。
///
/// コンストラクタで SQL を解析してプランを立て、ファイルを追加しながらスキャンする。
#[wasm_bindgen]
pub struct SqlQuery {
    /// スキャナ。実行すると `None` になる。
    scanner: Option<Scanner>,
    /// 単一テーブルのクエリをバッチごとに実行する状態。
    ///
    /// ストリーミングできないプランの場合は `None` で、従来の実行方法を使う。
    streaming: Option<StreamingQuery>,
}

#[wasm_bindgen]
impl SqlQuery {
    /// スナップショットの入力と SQL から、クエリを組み立てる。
    ///
    /// `request` は次の形の JSON である。
    ///
    /// ```text
    /// {
    ///   "sql": "SELECT ... FROM events",
    ///   "schema": {"table": "events", "columns": [...]},
    ///   "dataFiles": [...],
    ///   "deleteFiles": [...],
    ///   "nowMs": 1717245296789.123,
    ///   "limits": {"maxRows": 1000000, "maxBytes": 268435456, "maxPageBytes": 16777216}
    /// }
    /// ```
    ///
    /// `nowMs` は省略できる。指定しない場合、`current_timestamp` や `now()` を
    /// 使うクエリは束縛エラーになる。
    #[wasm_bindgen(constructor)]
    pub fn new(request: &str) -> Result<SqlQuery, JsError> {
        let json = RawJson::parse(request).map_err(js_error)?;
        let scanner = parse_request(json.value()).map_err(js_error)?;
        let plan = scanner.plan().clone();
        let streaming = if is_streamable_plan(&plan.plan) {
            Some(StreamingQuery::new(&plan, scanner.projection().to_vec()).map_err(js_error)?)
        } else {
            None
        };
        Ok(SqlQuery {
            scanner: Some(scanner),
            streaming,
        })
    }

    /// 読み取る対象のデータファイルの相対パスを返す。
    #[wasm_bindgen(js_name = pendingDataFiles)]
    pub fn pending_data_files(&self) -> Vec<String> {
        self.scanner
            .as_ref()
            .map_or_default(Scanner::pending_data_files)
    }

    /// 読み込む必要がある Puffin ファイルの相対パスを返す。
    #[wasm_bindgen(js_name = pendingPuffinFiles)]
    pub fn pending_puffin_files(&self) -> Vec<String> {
        self.scanner
            .as_ref()
            .map_or_default(Scanner::pending_puffin_files)
    }

    /// Puffin ファイルを読み、削除ベクターの位置を記録する。
    #[wasm_bindgen(js_name = addPuffin)]
    pub fn add_puffin(&mut self, path: &str, bytes: &[u8]) -> Result<(), JsError> {
        let scanner = self
            .scanner
            .as_mut()
            .ok_or_else(|| JsError::new("query has already been executed"))?;
        scanner.add_puffin(path, bytes).map_err(js_error)
    }

    /// データファイルを読み、削除ベクターを適用してバッチに加える。
    #[wasm_bindgen(js_name = addDataFile)]
    pub fn add_data_file(&mut self, path: &str, bytes: &[u8]) -> Result<(), JsError> {
        let scanner = self
            .scanner
            .as_mut()
            .ok_or_else(|| JsError::new("query has already been executed"))?;
        if let Some(streaming) = self.streaming.as_mut() {
            let batch = scanner.add_data_file_batch(path, bytes).map_err(js_error)?;
            streaming.push(batch).map_err(js_error)
        } else {
            scanner.add_data_file(path, bytes).map_err(js_error)
        }
    }

    /// LIMIT に達して、これ以上データファイルを読まなくてよいかどうかを返す。
    #[wasm_bindgen(js_name = isDone)]
    pub fn is_done(&self) -> bool {
        self.streaming.as_ref().is_some_and(StreamingQuery::is_done)
    }

    /// スキャンしたバッチを実行し、結果を返す。
    pub fn execute(&mut self) -> Result<SqlResult, JsError> {
        let scanner = self
            .scanner
            .take()
            .ok_or_else(|| JsError::new("query has already been executed"))?;
        if let Some(mut streaming) = self.streaming.take() {
            if !streaming.is_done() {
                // スキャン層はファイルがない場合も射影した型の空のバッチを返す。
                // それを渡して、演算子の列の型を確定させる。
                for batch in scanner.finish().map_err(js_error)? {
                    streaming.push(batch).map_err(js_error)?;
                }
            }
            let result = streaming.finish().map_err(js_error)?;
            return SqlResult::new(result);
        }
        let table = scanner.table_name().to_string();
        let projection = scanner.projection().to_vec();
        let plan = scanner.plan().clone();
        let batches = scanner.finish().map_err(js_error)?;
        let result = execute_with_tables(
            &plan,
            QueryInput::single_with_projection(table, batches, projection),
        )
        .map_err(js_error)?;
        SqlResult::new(result)
    }
}

/// 複数テーブルのクエリの入力。
struct TableInput {
    /// テーブルのスキーマ。
    schema: ScanSchema,
    /// データファイル。
    data_files: Vec<DataFile>,
    /// 削除ファイル。
    delete_files: Vec<DeleteFile>,
}

/// 複数テーブルのクエリを組み立てた結果。
struct MultiTableRequest {
    /// 最適化済みのプラン。
    plan: QueryPlan,
    /// テーブルごとのスキャナ。
    scanners: BTreeMap<String, TableScanner>,
    /// テーブルごとの射影。
    projections: BTreeMap<String, Vec<usize>>,
}

/// 複数テーブルのクエリを組み立てる。
fn parse_multi_request(input: JsonValue<'_, '_>) -> Result<MultiTableRequest, String> {
    let sql: String = get(input, "sql")?;
    let limits = parse_limits(member(input, "limits")?)?;
    let now_micros = parse_now_micros(input)?;
    let mut tables = Vec::new();
    for entry in member(input, "tables")?.to_array().map_err(text_error)? {
        let schema = parse_schema(entry)?;
        let data_files = parse_data_files(member(entry, "dataFiles")?)?;
        let delete_files = parse_delete_files(member(entry, "deleteFiles")?)?;
        tables.push(TableInput {
            schema,
            data_files,
            delete_files,
        });
    }
    let statement = parse(&sql).map_err(text_error)?;
    let catalog: Vec<_> = tables
        .iter()
        .map(|table| table.schema.table_schema())
        .collect();
    let plan = ake_sql::binder::bind_catalog_with_now(&catalog, &statement, now_micros)
        .map_err(text_error)?;
    let optimized = ake_sql::optimize::optimize_plan(&plan);
    let projections = optimized.table_projections;
    let predicates = optimized.table_predicates;
    let row_limits = optimized.table_row_limits;
    let plan = optimized.plan;
    let mut scanners = BTreeMap::new();
    for table in tables {
        let name = table.schema.table_name.clone();
        let (projected, data_files, delete_files, predicate) = match projections.get(&name) {
            Some(projected) => (
                projected.clone(),
                table.data_files,
                table.delete_files,
                predicates
                    .get(&name)
                    .and_then(|predicate| predicate.as_ref())
                    .cloned(),
            ),
            None => (
                (0..table.schema.columns.len()).collect(),
                Vec::new(),
                Vec::new(),
                None,
            ),
        };
        let row_limit = row_limits.get(&name).copied().flatten();
        let scanner = TableScanner::new(
            &table.schema,
            projected,
            predicate.as_ref(),
            row_limit,
            data_files,
            delete_files,
            limits,
        )
        .map_err(text_error)?;
        scanners.insert(name, scanner);
    }
    Ok(MultiTableRequest {
        plan,
        scanners,
        projections,
    })
}

/// 複数のテーブルを読むクエリ。
#[wasm_bindgen]
pub struct MultiTableQuery {
    /// 最適化済みのプラン。
    plan: QueryPlan,
    /// テーブルごとのスキャナ。
    scanners: BTreeMap<String, TableScanner>,
    /// テーブルごとの射影。
    projections: BTreeMap<String, Vec<usize>>,
    /// すでに実行したかどうか。
    executed: bool,
}

#[wasm_bindgen]
impl MultiTableQuery {
    /// スナップショットの入力と SQL から、複数テーブルのクエリを組み立てる。
    #[wasm_bindgen(constructor)]
    pub fn new(request: &str) -> Result<MultiTableQuery, JsError> {
        let json = RawJson::parse(request).map_err(js_error)?;
        let request = parse_multi_request(json.value()).map_err(js_error)?;
        Ok(MultiTableQuery {
            plan: request.plan,
            scanners: request.scanners,
            projections: request.projections,
            executed: false,
        })
    }

    /// 読み取る対象のデータファイルの相対パスを返す。
    #[wasm_bindgen(js_name = pendingDataFiles)]
    pub fn pending_data_files(&self, table: &str) -> Result<Vec<String>, JsError> {
        let scanner = self
            .scanners
            .get(table)
            .ok_or_else(|| JsError::new(&format!("unknown table: table={table}")))?;
        Ok(scanner.pending_data_files())
    }

    /// 読み込む必要がある Puffin ファイルの相対パスを返す。
    #[wasm_bindgen(js_name = pendingPuffinFiles)]
    pub fn pending_puffin_files(&self, table: &str) -> Result<Vec<String>, JsError> {
        let scanner = self
            .scanners
            .get(table)
            .ok_or_else(|| JsError::new(&format!("unknown table: table={table}")))?;
        Ok(scanner.pending_puffin_files())
    }

    /// Puffin ファイルを読み、削除ベクターの位置を記録する。
    #[wasm_bindgen(js_name = addPuffin)]
    pub fn add_puffin(&mut self, table: &str, path: &str, bytes: &[u8]) -> Result<(), JsError> {
        let scanner = self
            .scanners
            .get_mut(table)
            .ok_or_else(|| JsError::new(&format!("unknown table: table={table}")))?;
        scanner.add_puffin(path, bytes).map_err(js_error)
    }

    /// データファイルを読み、削除ベクターを適用してバッチに加える。
    #[wasm_bindgen(js_name = addDataFile)]
    pub fn add_data_file(&mut self, table: &str, path: &str, bytes: &[u8]) -> Result<(), JsError> {
        let scanner = self
            .scanners
            .get_mut(table)
            .ok_or_else(|| JsError::new(&format!("unknown table: table={table}")))?;
        scanner.add_data_file(path, bytes).map_err(js_error)
    }

    /// スキャンしたバッチを実行し、結果を返す。
    pub fn execute(&mut self) -> Result<SqlResult, JsError> {
        if self.executed {
            return Err(JsError::new("query has already been executed"));
        }
        self.executed = true;
        let scanners = std::mem::take(&mut self.scanners);
        let projections = std::mem::take(&mut self.projections);
        let mut tables = BTreeMap::new();
        for (table, scanner) in scanners {
            let batches = scanner.finish().map_err(js_error)?;
            tables.insert(table, batches);
        }
        let result = execute_with_tables(
            &self.plan,
            QueryInput::with_projections(tables, projections),
        )
        .map_err(js_error)?;
        SqlResult::new(result)
    }
}

/// 結果の 1 カラム。
struct SqlResultColumn {
    /// カラム名。
    name: String,
    /// カラムの型。
    data_type: Type,
    /// 行ごとの値。
    values: Vec<Value>,
    /// 行ごとの有効フラグ。NULL がなければ `None`。
    validity: Option<Vec<u8>>,
    /// BINARY カラムの、値ごとの長さ。
    binary_lengths: Option<Vec<u32>>,
}

/// SQL の実行結果。
#[wasm_bindgen]
pub struct SqlResult {
    /// 行数。
    row_count: usize,
    /// カラムの並び。
    columns: Vec<SqlResultColumn>,
}

impl SqlResult {
    /// SQL エンジンの結果から作る。
    fn new(result: ake_sql::executor::QueryResult) -> Result<Self, JsError> {
        let mut columns = Vec::with_capacity(result.columns.len());
        for column in result.columns {
            let validity = if column.values.iter().any(Value::is_null) {
                Some(
                    column
                        .values
                        .iter()
                        .map(|value| u8::from(!value.is_null()))
                        .collect(),
                )
            } else {
                None
            };
            let binary_lengths = if column.data_type == Type::Binary {
                let mut lengths = Vec::with_capacity(column.values.len());
                for value in &column.values {
                    let length = match value {
                        Value::Binary(bytes) => u32::try_from(bytes.len()).map_err(|_| {
                            JsError::new("binary value is too large for the JavaScript boundary")
                        })?,
                        _ => 0,
                    };
                    lengths.push(length);
                }
                Some(lengths)
            } else {
                None
            };
            columns.push(SqlResultColumn {
                name: column.name,
                data_type: column.data_type,
                values: column.values,
                validity,
                binary_lengths,
            });
        }
        Ok(Self {
            row_count: result.row_count,
            columns,
        })
    }

    /// 添字のカラムを取り出す。
    fn column(&self, index: usize) -> Result<&SqlResultColumn, JsError> {
        self.columns
            .get(index)
            .ok_or_else(|| column_index_error(index, self.columns.len()))
    }

    /// 添字のカラムを可変参照で取り出す。
    fn column_mut(&mut self, index: usize) -> Result<&mut SqlResultColumn, JsError> {
        let columns = self.columns.len();
        self.columns
            .get_mut(index)
            .ok_or_else(|| column_index_error(index, columns))
    }

    /// 添字のカラムの値を取り出す。
    fn take_values(&mut self, index: usize, expected: Type) -> Result<Vec<Value>, JsError> {
        let column = self.column_mut(index)?;
        if column.data_type != expected {
            return Err(unexpected_column_type(expected, column.data_type));
        }
        Ok(std::mem::take(&mut column.values))
    }

    /// 添字のカラムの値を取り出し、行ごとに変換する。
    ///
    /// NULL の行には `null_value` を入れる。値の型がカラムの型と合わない場合は
    /// エラーにする。
    fn take_column_rows<T: Clone>(
        &mut self,
        index: usize,
        expected: Type,
        null_value: T,
        convert: impl Fn(Value) -> Result<T, JsError>,
    ) -> Result<Vec<T>, JsError> {
        let values = self.take_values(index, expected)?;
        let mut output = Vec::with_capacity(values.len());
        for value in values {
            match value {
                Value::Null => output.push(null_value.clone()),
                other => output.push(convert(other)?),
            }
        }
        Ok(output)
    }
}

#[wasm_bindgen]
impl SqlResult {
    /// 行数を返す。
    #[wasm_bindgen(js_name = rowCount)]
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// カラムの数を返す。
    #[wasm_bindgen(js_name = columnCount)]
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// カラム名を返す。
    #[wasm_bindgen(js_name = columnName)]
    pub fn column_name(&self, index: usize) -> Result<String, JsError> {
        Ok(self.column(index)?.name.clone())
    }

    /// カラムの型を返す。
    #[wasm_bindgen(js_name = columnType)]
    pub fn column_type(&self, index: usize) -> Result<String, JsError> {
        let data_type = self.column(index)?.data_type;
        let name = match data_type {
            Type::Boolean => "boolean",
            Type::Int32 => "int32",
            Type::Int64 => "int64",
            Type::Int128 => "int128",
            Type::Float32 => "float32",
            Type::Float64 => "float64",
            Type::Decimal { .. } => "decimal",
            Type::Varchar => "string",
            Type::Binary => "binary",
            Type::Timestamp => "timestamp",
            Type::Timestamptz => "timestamptz",
            Type::Date => "date",
            Type::Time => "time",
            Type::Interval => "interval",
            Type::List(_) => "list",
            Type::Null => "null",
        };
        Ok(String::from(name))
    }

    /// カラムの有効フラグを取り出す。
    ///
    /// NULL が 1 つもない場合は `None` を返す。
    #[wasm_bindgen(js_name = takeColumnValidity)]
    pub fn take_column_validity(&mut self, index: usize) -> Result<Option<Vec<u8>>, JsError> {
        Ok(self.column_mut(index)?.validity.take())
    }

    /// 真偽値のカラムを取り出す。
    #[wasm_bindgen(js_name = takeColumnBoolean)]
    pub fn take_column_boolean(&mut self, index: usize) -> Result<Vec<u8>, JsError> {
        self.take_column_rows(index, Type::Boolean, 0, |value| match value {
            Value::Boolean(value) => Ok(u8::from(value)),
            other => Err(unexpected_value(&other)),
        })
    }

    /// 32 bit 整数のカラムを取り出す。
    #[wasm_bindgen(js_name = takeColumnInt32)]
    pub fn take_column_int32(&mut self, index: usize) -> Result<Vec<i32>, JsError> {
        self.take_column_rows(index, Type::Int32, 0, |value| match value {
            Value::Int32(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// 64 bit 整数のカラムを取り出す。
    #[wasm_bindgen(js_name = takeColumnInt64)]
    pub fn take_column_int64(&mut self, index: usize) -> Result<Vec<i64>, JsError> {
        self.take_column_rows(index, Type::Int64, 0, |value| match value {
            Value::Int64(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// naive な timestamp のカラムを取り出す。
    ///
    /// 値はエポックからのマイクロ秒である。NULL の行には 0 を入れ、
    /// [`SqlResult::take_column_validity`] の有効フラグで区別する。
    #[wasm_bindgen(js_name = takeColumnTimestamp)]
    pub fn take_column_timestamp(&mut self, index: usize) -> Result<Vec<i64>, JsError> {
        self.take_column_rows(index, Type::Timestamp, 0, |value| match value {
            Value::Timestamp(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// UTC の instant を表す timestamptz のカラムを取り出す。
    ///
    /// 値はエポックからのマイクロ秒である。NULL の行には 0 を入れ、
    /// [`SqlResult::take_column_validity`] の有効フラグで区別する。
    #[wasm_bindgen(js_name = takeColumnTimestamptz)]
    pub fn take_column_timestamptz(&mut self, index: usize) -> Result<Vec<i64>, JsError> {
        self.take_column_rows(index, Type::Timestamptz, 0, |value| match value {
            Value::Timestamptz(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// 日付のカラムを取り出す。
    ///
    /// 値は 1970-01-01 からの日数である。NULL の行には 0 を入れ、
    /// [`SqlResult::take_column_validity`] の有効フラグで区別する。
    #[wasm_bindgen(js_name = takeColumnDate)]
    pub fn take_column_date(&mut self, index: usize) -> Result<Vec<i32>, JsError> {
        self.take_column_rows(index, Type::Date, 0, |value| match value {
            Value::Date(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// 時刻のカラムを取り出す。
    ///
    /// 値は真夜中からのマイクロ秒である。NULL の行には 0 を入れ、
    /// [`SqlResult::take_column_validity`] の有効フラグで区別する。
    #[wasm_bindgen(js_name = takeColumnTime)]
    pub fn take_column_time(&mut self, index: usize) -> Result<Vec<i64>, JsError> {
        self.take_column_rows(index, Type::Time, 0, |value| match value {
            Value::Time(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// 時間間隔のカラムを取り出す。
    ///
    /// 値は DuckDB の INTERVAL 表記の文字列である。NULL の行には空文字列を入れ、
    /// [`SqlResult::take_column_validity`] の有効フラグで区別する。
    #[wasm_bindgen(js_name = takeColumnInterval)]
    pub fn take_column_interval(&mut self, index: usize) -> Result<Vec<String>, JsError> {
        self.take_column_rows(index, Type::Interval, String::new(), |value| match value {
            Value::Interval(value) => Ok(value.to_string()),
            other => Err(unexpected_value(&other)),
        })
    }

    /// 128 bit 整数のカラムを取り出す。
    ///
    /// JavaScript の BigInt へ変換できるよう、10 進の文字列で返す。
    #[wasm_bindgen(js_name = takeColumnInt128)]
    pub fn take_column_int128(&mut self, index: usize) -> Result<Vec<String>, JsError> {
        self.take_column_rows(
            index,
            Type::Int128,
            String::from("0"),
            |value| match value {
                Value::Int128(value) => Ok(value.to_string()),
                other => Err(unexpected_value(&other)),
            },
        )
    }

    /// DECIMAL のカラムを取り出す。
    ///
    /// 値はスケールを保った 10 進の文字列で返す。NULL の行には空文字列を入れ、
    /// [`SqlResult::take_column_validity`] の有効フラグで区別する。
    #[wasm_bindgen(js_name = takeColumnDecimal)]
    pub fn take_column_decimal(&mut self, index: usize) -> Result<Vec<String>, JsError> {
        let column = self.column_mut(index)?;
        if !column.data_type.is_decimal() {
            return Err(JsError::new(&format!(
                "unexpected column type: expected=decimal, actual={}",
                column.data_type
            )));
        }
        let values = std::mem::take(&mut column.values);
        let mut output = Vec::with_capacity(values.len());
        for value in values {
            match value {
                Value::Null => output.push(String::new()),
                Value::Decimal(decimal) => output.push(decimal.to_string()),
                other => return Err(unexpected_value(&other)),
            }
        }
        Ok(output)
    }

    /// リストのカラムを取り出す。
    ///
    /// 値は JSON の配列の文字列で返す。NULL の行には空文字列を入れ、
    /// [`SqlResult::take_column_validity`] の有効フラグで区別する。
    #[wasm_bindgen(js_name = takeColumnList)]
    pub fn take_column_list(&mut self, index: usize) -> Result<Vec<String>, JsError> {
        let column = self.column_mut(index)?;
        if !matches!(column.data_type, Type::List(_)) {
            return Err(JsError::new(&format!(
                "unexpected column type: expected=list, actual={}",
                column.data_type
            )));
        }
        let values = std::mem::take(&mut column.values);
        let mut output = Vec::with_capacity(values.len());
        for value in values {
            match value {
                Value::Null => output.push(String::new()),
                value @ Value::List { .. } => {
                    let text = ake_sql::value::list_to_json(&value)
                        .ok_or_else(|| JsError::new("invalid list value"))?;
                    output.push(text);
                }
                other => return Err(unexpected_value(&other)),
            }
        }
        Ok(output)
    }

    /// 32 bit 浮動小数点のカラムを取り出す。
    #[wasm_bindgen(js_name = takeColumnFloat32)]
    pub fn take_column_float32(&mut self, index: usize) -> Result<Vec<f32>, JsError> {
        self.take_column_rows(index, Type::Float32, 0.0, |value| match value {
            Value::Float32(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// 64 bit 浮動小数点のカラムを取り出す。
    #[wasm_bindgen(js_name = takeColumnFloat64)]
    pub fn take_column_float64(&mut self, index: usize) -> Result<Vec<f64>, JsError> {
        self.take_column_rows(index, Type::Float64, 0.0, |value| match value {
            Value::Float64(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// 文字列のカラムを取り出す。
    #[wasm_bindgen(js_name = takeColumnString)]
    pub fn take_column_string(&mut self, index: usize) -> Result<Vec<String>, JsError> {
        self.take_column_rows(index, Type::Varchar, String::new(), |value| match value {
            Value::Varchar(value) => Ok(value),
            other => Err(unexpected_value(&other)),
        })
    }

    /// バイト列のカラムを取り出す。
    ///
    /// 値の本体を連結して返す。値ごとの長さは
    /// [`SqlResult::take_column_binary_lengths`] で取り出す。
    #[wasm_bindgen(js_name = takeColumnBinary)]
    pub fn take_column_binary(&mut self, index: usize) -> Result<Vec<u8>, JsError> {
        let values = self.take_values(index, Type::Binary)?;
        let mut output = Vec::new();
        for value in values {
            match value {
                Value::Binary(bytes) => output.extend_from_slice(&bytes),
                Value::Null => {}
                other => return Err(unexpected_value(&other)),
            }
        }
        Ok(output)
    }

    /// バイト列のカラムの、値ごとの長さを取り出す。
    #[wasm_bindgen(js_name = takeColumnBinaryLengths)]
    pub fn take_column_binary_lengths(&mut self, index: usize) -> Result<Vec<u32>, JsError> {
        let column = self.column_mut(index)?;
        if column.data_type != Type::Binary {
            return Err(unexpected_column_type(Type::Binary, column.data_type));
        }
        column
            .binary_lengths
            .take()
            .ok_or_else(|| JsError::new("binary lengths have already been taken"))
    }
}

/// カラムの位置が範囲外であることを表すエラーを作る。
fn column_index_error(index: usize, count: usize) -> JsError {
    JsError::new(&format!(
        "column index is out of range: index={index}, columns={count}"
    ))
}

/// カラムの型が期待と違うことを表すエラーを作る。
fn unexpected_column_type(expected: Type, actual: Type) -> JsError {
    JsError::new(&format!(
        "unexpected column type: expected={expected}, actual={actual}"
    ))
}

/// 値の型が期待と違うことを表すエラーを作る。
fn unexpected_value(value: &Value) -> JsError {
    JsError::new(&format!(
        "unexpected value type: actual={}",
        value.data_type()
    ))
}

#[cfg(test)]
mod tests {
    use std::string::String;
    use std::vec;
    use std::vec::Vec;

    use ake_sql::decimal::Decimal;
    use ake_sql::interval::Interval;
    use ake_sql::types::{ListElement, Type};
    use ake_sql::value::Value;
    use nojson::RawJson;

    use super::{
        SqlResult, SqlResultColumn, parse_now_micros, parse_schema, query_has_subquery,
        query_table_names,
    };

    fn table_names(sql: &str) -> Vec<String> {
        match query_table_names(sql) {
            Ok(names) => names,
            Err(_) => panic!("テーブル名を集められる: {sql}"),
        }
    }

    fn has_subquery(sql: &str) -> bool {
        match query_has_subquery(sql) {
            Ok(value) => value,
            Err(_) => panic!("サブクエリの有無を判定できる: {sql}"),
        }
    }

    #[test]
    fn table_names_include_unpivot_source() {
        // UNPIVOT の元のテーブルと、元の派生テーブルが参照するテーブルを集める
        assert_eq!(
            table_names("UNPIVOT sales ON jan, feb INTO NAME month VALUE amount"),
            vec![String::from("sales")],
            "UNPIVOT の元のテーブル名"
        );
        assert_eq!(
            table_names("UNPIVOT (SELECT * FROM events) ON kind INTO NAME n VALUE v"),
            vec![String::from("events")],
            "UNPIVOT の元の派生テーブルのテーブル名"
        );
    }

    #[test]
    fn subquery_detection_follows_unpivot_source() {
        // UNPIVOT の元が派生テーブルの場合だけサブクエリを含むと判定する
        assert!(
            !has_subquery("UNPIVOT sales ON jan INTO NAME month VALUE amount"),
            "テーブルだけの UNPIVOT はサブクエリを含まない"
        );
        assert!(
            has_subquery("UNPIVOT (SELECT * FROM sales) ON jan INTO NAME month VALUE amount"),
            "派生テーブルの UNPIVOT はサブクエリを含む"
        );
    }

    #[test]
    fn table_names_include_values_and_pivot_sources() {
        // FROM のない SELECT と VALUES はテーブル名を持たない
        assert!(
            table_names("SELECT 1 AS one").is_empty(),
            "FROM のない SELECT はテーブル名を持たない"
        );
        assert!(
            table_names("SELECT * FROM (VALUES (1), (2)) AS t(x)").is_empty(),
            "テーブル因子の VALUES はテーブル名を持たない"
        );
        // VALUES と PIVOT の中のサブクエリと元のテーブルは集める
        assert_eq!(
            table_names("SELECT * FROM (VALUES ((SELECT count(*) FROM events))) AS t(x)"),
            vec![String::from("events")],
            "VALUES の中のサブクエリのテーブル名"
        );
        assert_eq!(
            table_names("PIVOT events ON kind IN ('audio') USING sum(value)"),
            vec![String::from("events")],
            "簡易 PIVOT の元のテーブル名"
        );
        assert_eq!(
            table_names("SELECT * FROM events PIVOT (sum(value) FOR kind IN ('audio'))"),
            vec![String::from("events")],
            "テーブル節の PIVOT の元のテーブル名"
        );
    }

    #[test]
    fn subquery_detection_follows_values_and_pivot_sources() {
        // FROM のない SELECT と VALUES と PIVOT のサブクエリ判定
        assert!(
            !has_subquery("SELECT 1"),
            "FROM のない SELECT はサブクエリを含まない"
        );
        assert!(
            has_subquery("SELECT (SELECT 1)"),
            "FROM のない SELECT の中のサブクエリ"
        );
        assert!(
            has_subquery("SELECT * FROM (VALUES ((SELECT 1))) AS t(x)"),
            "VALUES の中のサブクエリ"
        );
        assert!(
            !has_subquery("PIVOT events ON kind IN ('audio') USING sum(value)"),
            "テーブルだけの PIVOT はサブクエリを含まない"
        );
        assert!(
            has_subquery("PIVOT (SELECT * FROM events) ON kind IN ('audio') USING sum(value)"),
            "派生テーブルの PIVOT はサブクエリを含む"
        );
    }

    #[test]
    fn multi_table_query_executes_without_tables() {
        // テーブルを読まないクエリは 0 テーブルの複数テーブル経路で実行できる
        let request = r#"{"sql":"SELECT 1 AS one","tables":[],"limits":{"maxRows":1000,"maxBytes":1048576,"maxPageBytes":1048576}}"#;
        let json = RawJson::parse(request).expect("JSON を解析できる");
        let parsed = super::parse_multi_request(json.value()).expect("クエリを組み立てられる");
        let result = ake_sql::executor::execute_with_tables(
            &parsed.plan,
            ake_sql::executor::QueryInput::with_projections(
                std::collections::BTreeMap::new(),
                parsed.projections,
            ),
        )
        .expect("テーブルなしで実行できる");
        assert_eq!(result.row_count, 1, "1 行");
        assert_eq!(result.columns[0].name, String::from("one"), "カラム名");
        assert_eq!(result.columns[0].values, vec![Value::Int32(1)], "値");
    }

    #[test]
    fn schema_maps_storage_timestamp_to_timestamptz() {
        // ストレージと Iceberg の timestamp は UTC の instant なので、SQL では TIMESTAMPTZ として扱う
        let json = RawJson::parse(
            r#"{"table":"events","columns":[{"name":"recorded_at","type":"timestamp","nullable":true,"fieldId":1}]}"#,
        )
        .expect("スキーマの JSON を解析できる");
        let schema = parse_schema(json.value()).expect("timestamp のスキーマを受け付ける");
        assert_eq!(
            schema.columns[0].data_type,
            Type::Timestamptz,
            "ストレージの timestamp は TIMESTAMPTZ に写す"
        );

        // "timestamptz" も同じ型として受け付ける
        let json = RawJson::parse(
            r#"{"table":"events","columns":[{"name":"recorded_at","type":"timestamptz","nullable":true,"fieldId":1}]}"#,
        )
        .expect("スキーマの JSON を解析できる");
        let schema = parse_schema(json.value()).expect("timestamptz のスキーマを受け付ける");
        assert_eq!(
            schema.columns[0].data_type,
            Type::Timestamptz,
            "timestamptz は TIMESTAMPTZ に写す"
        );
    }

    #[test]
    fn timestamp_columns_report_types_and_values() {
        // naive な timestamp と UTC の instant を表す timestamptz を、それぞれの型名と
        // マイクロ秒の値で取り出す。NULL の行は 0 にし、有効フラグで区別する
        let mut result = SqlResult {
            row_count: 2,
            columns: vec![
                SqlResultColumn {
                    name: String::from("recorded_at"),
                    data_type: Type::Timestamp,
                    values: vec![Value::Timestamp(1_500_000), Value::Null],
                    validity: Some(vec![1, 0]),
                    binary_lengths: None,
                },
                SqlResultColumn {
                    name: String::from("observed_at"),
                    data_type: Type::Timestamptz,
                    values: vec![
                        Value::Timestamptz(-2_000_000),
                        Value::Timestamptz(3_000_000),
                    ],
                    validity: None,
                    binary_lengths: None,
                },
            ],
        };
        let timestamp_type = match result.column_type(0) {
            Ok(value) => value,
            Err(_) => panic!("timestamp の型名を取り出せる"),
        };
        assert_eq!(
            timestamp_type,
            String::from("timestamp"),
            "naive な日時は timestamp と報告する"
        );
        let timestamptz_type = match result.column_type(1) {
            Ok(value) => value,
            Err(_) => panic!("timestamptz の型名を取り出せる"),
        };
        assert_eq!(
            timestamptz_type,
            String::from("timestamptz"),
            "UTC の instant は timestamptz と報告する"
        );
        let timestamp_values = match result.take_column_timestamp(0) {
            Ok(values) => values,
            Err(_) => panic!("timestamp の値を取り出せる"),
        };
        assert_eq!(
            timestamp_values,
            vec![1_500_000, 0],
            "timestamp のマイクロ秒を返し、NULL の行は 0 にする"
        );
        let timestamptz_values = match result.take_column_timestamptz(1) {
            Ok(values) => values,
            Err(_) => panic!("timestamptz の値を取り出せる"),
        };
        assert_eq!(
            timestamptz_values,
            vec![-2_000_000, 3_000_000],
            "timestamptz のマイクロ秒を返す"
        );
    }

    #[test]
    fn schema_maps_date_and_time_to_sql_types() {
        // 保存層の DATE と TIME を SQL でも同じ型として読む
        let json = RawJson::parse(
            r#"{"table":"events","columns":[{"name":"day","type":"date","nullable":true,"fieldId":1},{"name":"clock","type":"time","nullable":true,"fieldId":2}]}"#,
        )
        .expect("スキーマの JSON を解析できる");
        let schema = parse_schema(json.value()).expect("date と time のスキーマを受け付ける");
        assert_eq!(
            schema.columns[0].data_type,
            Type::Date,
            "date は DATE に写す"
        );
        assert_eq!(
            schema.columns[1].data_type,
            Type::Time,
            "time は TIME に写す"
        );
    }

    #[test]
    fn date_and_time_columns_report_types_and_values() {
        // DATE は 1970-01-01 からの日数、TIME は真夜中からのマイクロ秒で取り出す。
        // NULL の行は 0 にし、有効フラグで区別する
        let mut result = SqlResult {
            row_count: 2,
            columns: vec![
                SqlResultColumn {
                    name: String::from("day"),
                    data_type: Type::Date,
                    values: vec![Value::Date(19_732), Value::Null],
                    validity: Some(vec![1, 0]),
                    binary_lengths: None,
                },
                SqlResultColumn {
                    name: String::from("clock"),
                    data_type: Type::Time,
                    values: vec![Value::Time(45_296_789_123), Value::Time(0)],
                    validity: None,
                    binary_lengths: None,
                },
            ],
        };
        assert_eq!(
            result.column_type(0).expect("date の型名を取り出せる"),
            String::from("date"),
            "DATE は date と報告する"
        );
        assert_eq!(
            result.column_type(1).expect("time の型名を取り出せる"),
            String::from("time"),
            "TIME は time と報告する"
        );
        assert_eq!(
            result.take_column_date(0).expect("date の値を取り出せる"),
            vec![19_732, 0],
            "date の日数を返し、NULL の行は 0 にする"
        );
        assert_eq!(
            result.take_column_time(1).expect("time の値を取り出せる"),
            vec![45_296_789_123, 0],
            "time のマイクロ秒を返す"
        );
    }

    #[test]
    fn interval_columns_report_type_and_string_values() {
        // INTERVAL は DuckDB の表記の文字列として取り出す。NULL の行は空文字列にする
        let mut result = SqlResult {
            row_count: 2,
            columns: vec![SqlResultColumn {
                name: String::from("delta"),
                data_type: Type::Interval,
                values: vec![Value::Interval(Interval::new(1, 2, 3)), Value::Null],
                validity: Some(vec![1, 0]),
                binary_lengths: None,
            }],
        };
        assert_eq!(
            result.column_type(0).expect("interval の型名を取り出せる"),
            String::from("interval"),
            "INTERVAL は interval と報告する"
        );
        assert_eq!(
            result
                .take_column_interval(0)
                .expect("interval の値を取り出せる"),
            vec![
                String::from("1 month 2 days 00:00:00.000003"),
                String::new()
            ],
            "INTERVAL の表記を返し、NULL の行は空文字列にする"
        );
    }

    #[test]
    fn decimal_columns_report_type_and_string_values() {
        // DECIMAL はスケールを保った文字列として取り出す。NULL の行は空文字列にする
        let mut result = SqlResult {
            row_count: 2,
            columns: vec![SqlResultColumn {
                name: String::from("rate"),
                data_type: Type::Decimal {
                    precision: 4,
                    scale: 2,
                },
                values: vec![
                    Value::Decimal(Decimal::from_text("12.50").expect("小数として解釈できる")),
                    Value::Null,
                ],
                validity: Some(vec![1, 0]),
                binary_lengths: None,
            }],
        };
        assert_eq!(
            result.column_type(0).expect("decimal の型名を取り出せる"),
            String::from("decimal"),
            "DECIMAL は decimal と報告する"
        );
        assert_eq!(
            result
                .take_column_decimal(0)
                .expect("decimal の値を取り出せる"),
            vec![String::from("12.50"), String::new()],
            "DECIMAL の表記を返し、NULL の行は空文字列にする"
        );
    }

    #[test]
    fn list_columns_report_type_and_json_values() {
        // LIST は JSON の配列の文字列として取り出す。NULL の行は空文字列にする
        let mut result = SqlResult {
            row_count: 2,
            columns: vec![SqlResultColumn {
                name: String::from("tags"),
                data_type: Type::List(ListElement::Varchar),
                values: vec![
                    Value::List {
                        element_type: ListElement::Varchar,
                        values: vec![Value::Varchar(String::from("a")), Value::Null],
                    },
                    Value::Null,
                ],
                validity: Some(vec![1, 0]),
                binary_lengths: None,
            }],
        };
        assert_eq!(
            result.column_type(0).expect("list の型名を取り出せる"),
            String::from("list"),
            "LIST は list と報告する"
        );
        assert_eq!(
            result.take_column_list(0).expect("list の値を取り出せる"),
            vec![String::from("[\"a\",null]"), String::new()],
            "LIST を JSON の配列で返し、NULL の行は空文字列にする"
        );
    }

    #[test]
    fn request_now_ms_is_optional_and_rounds_to_microseconds() {
        let json = RawJson::parse("{}").expect("空の JSON を解析できる");
        assert_eq!(
            parse_now_micros(json.value()),
            Ok(None),
            "nowMs がなければ現在時刻は注入しない"
        );
        let json = RawJson::parse(r#"{"nowMs":1717245296789.123}"#)
            .expect("nowMs を含む JSON を解析できる");
        assert_eq!(
            parse_now_micros(json.value()),
            Ok(Some(1_717_245_296_789_123)),
            "nowMs をマイクロ秒へ丸める"
        );
        let json = RawJson::parse(r#"{"nowMs":null}"#).expect("null の JSON を解析できる");
        assert_eq!(
            parse_now_micros(json.value()),
            Ok(None),
            "nowMs が null なら注入しない"
        );
        for source in [
            r#"{"nowMs":"1717245296789"}"#,
            r#"{"nowMs":-1e300}"#,
            r#"{"nowMs":1e300}"#,
        ] {
            let json = RawJson::parse(source).expect("JSON を解析できる");
            assert!(
                parse_now_micros(json.value()).is_err(),
                "不正な nowMs を拒否する: {source}"
            );
        }
    }
}
