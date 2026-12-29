//! DuckDB 2.0.1 をオラクルにして Ake SQL の結果を突き合わせるテストヘルパー。
//!
//! Ake SQL は DuckDB-Wasm 互換 SQL の一部を実装している。`docs/SQL.md` に記載した
//! 既知の差異を除き、同じスキーマ、同じ行、同じ SQL に対して DuckDB と同じ列名、
//! 型、行順、値を返す必要がある。ここでは DuckDB CLI を呼び出して結果を JSON で
//! 受け取り、Ake の実行結果と比べる。DuckDB が無い環境ではテストをスキップし、
//! 環境変数 `AKE_REQUIRE_DUCKDB` がある場合はテストを失敗にする。

#[path = "batch.rs"]
mod batch;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use ake_sql::batch::Batch;
use ake_sql::binder::bind_catalog;
use ake_sql::executor::QueryResult;
use ake_sql::parser::parse;
use ake_sql::schema::TableSchema;
use ake_sql::types::Type;
use ake_sql::value::Value;
use nojson::{JsonValueKind, RawJsonOwned, RawJsonValue};

/// DuckDB CLI の期待するバージョン。
const DUCKDB_VERSION: &str = "v2.0.1";

/// 1 日のマイクロ秒数。
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// 差分テストに渡すテーブルのスキーマと行。
pub struct TestTable {
    /// テーブルのスキーマ。
    schema: TableSchema,
    /// テーブルの行。1 バッチだけを持つ。
    batch: Batch,
}

impl TestTable {
    /// スキーマと 1 バッチの行からテーブルを作る。
    pub fn new(schema: TableSchema, batch: Batch) -> Self {
        Self { schema, batch }
    }
}

/// DuckDB の `DESCRIBE` が返す 1 列分の情報。
struct DuckColumn {
    /// 列名。
    name: String,
    /// DuckDB の型名。
    type_name: String,
}

/// DuckDB CLI が使えるかどうかを返す。
///
/// テストの並列実行で何度も `--version` を起動しないよう、最初の結果を保持する。
/// 環境変数 `AKE_REQUIRE_DUCKDB` が設定されている場合は、DuckDB CLI が使えない
/// ときやバージョンが違うときにテストを失敗にする。
pub fn available() -> bool {
    static AVAILABLE: OnceLock<bool> = OnceLock::new();
    *AVAILABLE.get_or_init(|| {
        let required = std::env::var_os("AKE_REQUIRE_DUCKDB").is_some();
        let output = match Command::new("duckdb").arg("--version").output() {
            Ok(output) if output.status.success() => output,
            _ => {
                if required {
                    panic!(
                        "DuckDB CLI が見つからない。AKE_REQUIRE_DUCKDB が設定されているためテストを失敗にする"
                    );
                }
                eprintln!("DuckDB CLI が見つからないため、DuckDB 差分テストをスキップする");
                return false;
            }
        };
        let version = String::from_utf8_lossy(&output.stdout).into_owned();
        let first = version.split_whitespace().next().unwrap_or("");
        if first != DUCKDB_VERSION {
            if required {
                panic!("DuckDB CLI のバージョンが {DUCKDB_VERSION} ではない: {version}");
            }
            eprintln!(
                "DuckDB CLI のバージョンが {DUCKDB_VERSION} ではないため、DuckDB 差分テストをスキップする: {version}"
            );
            return false;
        }
        eprintln!("DuckDB CLI {DUCKDB_VERSION} をオラクルにして差分テストを実行する");
        true
    })
}

/// 複数の SQL について、Ake と DuckDB の結果が一致することを確かめる。
///
/// テーブルは毎回作成し直す。SQL ごとに DuckDB CLI を起動して、`DESCRIBE` で
/// 列名と型を、本体のクエリで値を取り出す。列名、型、行数、行順、値をすべて比べる。
pub fn assert_queries_match(tables: &[TestTable], sqls: &[&str]) {
    if !available() {
        return;
    }
    let init_sql = create_sql(tables);
    for sql in sqls {
        let expected = run_ake(tables, sql);
        let (duck_columns, data_json) = run_duckdb(&init_sql, sql);
        assert_eq!(
            expected.columns.len(),
            duck_columns.len(),
            "列数が一致する\nSQL: {sql}"
        );
        for (index, (column, duck_column)) in expected.columns.iter().zip(&duck_columns).enumerate()
        {
            assert_eq!(
                column.name, duck_column.name,
                "列 {index} の名前が一致する\nSQL: {sql}\nAke: {}\nDuckDB: {}",
                column.name, duck_column.name
            );
            assert_eq!(
                column.data_type.to_string(),
                duck_column.type_name,
                "列 {index} の型が一致する\nSQL: {sql}\nAke: {}\nDuckDB: {}",
                column.data_type,
                duck_column.type_name
            );
        }
        let data_types: Vec<Type> = expected
            .columns
            .iter()
            .map(|column| column.data_type)
            .collect();
        let rows = parse_rows(&data_json, &duck_columns, &data_types, sql);
        assert_eq!(
            rows.len(),
            expected.row_count,
            "行数が一致する\nSQL: {sql}\nDuckDB: {} 行\nAke: {} 行",
            rows.len(),
            expected.row_count
        );
        for (row_index, row) in rows.iter().enumerate() {
            for (column_index, actual) in row.iter().enumerate() {
                let expected_value = &expected.columns[column_index].values[row_index];
                let context = format!(
                    "SQL: {sql}\n行: {row_index}\n列: {}",
                    duck_columns[column_index].name
                );
                assert_value_matches(expected_value, actual, &data_types[column_index], &context);
            }
        }
    }
}

/// Ake で SQL を実行する。入力の分割とストリーミングの一致もここで確かめる。
fn run_ake(tables: &[TestTable], sql: &str) -> QueryResult {
    let catalog: Vec<TableSchema> = tables.iter().map(|table| table.schema.clone()).collect();
    let inputs: BTreeMap<String, Vec<Batch>> = tables
        .iter()
        .map(|table| (table.schema.name.clone(), vec![table.batch.clone()]))
        .collect();
    let statement = parse(sql).expect("Ake が SQL を解析できる");
    let plan = bind_catalog(&catalog, &statement).expect("Ake が SQL を束縛できる");
    batch::execute(&plan, inputs, sql).unwrap_or_else(|error| {
        panic!("Ake が SQL を実行できる\nSQL: {sql}\nerror: {error}");
    })
}

/// テーブルを作る SQL と行を入れる SQL を組み立てる。
fn create_sql(tables: &[TestTable]) -> String {
    let mut sql = String::from("SET TimeZone='UTC';\n");
    for table in tables {
        write!(sql, "CREATE TABLE \"{}\" (", table.schema.name)
            .expect("String への書き込みは失敗しない");
        for (index, column) in table.schema.columns.iter().enumerate() {
            if index > 0 {
                sql.push_str(", ");
            }
            write!(
                sql,
                "\"{}\" {}",
                column.name,
                duckdb_type(&column.data_type)
            )
            .expect("String への書き込みは失敗しない");
        }
        sql.push_str(");\n");
        for row_index in 0..table.batch.num_rows {
            let values = table
                .batch
                .row(row_index)
                .expect("バッチの範囲内の行を取り出せる");
            write!(sql, "INSERT INTO \"{}\" VALUES (", table.schema.name)
                .expect("String への書き込みは失敗しない");
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&duckdb_literal(value));
            }
            sql.push_str(");\n");
        }
    }
    sql
}

/// Ake の型に対応する DuckDB の型名を返す。
fn duckdb_type(data_type: &Type) -> String {
    match data_type {
        Type::Decimal { precision, scale } => format!("DECIMAL({precision}, {scale})"),
        other => other.to_string(),
    }
}

/// Ake の値を DuckDB の SQL リテラルにする。
fn duckdb_literal(value: &Value) -> String {
    match value {
        Value::Null => String::from("NULL"),
        Value::Boolean(value) => String::from(if *value { "true" } else { "false" }),
        Value::Int32(value) => value.to_string(),
        Value::Int64(value) => value.to_string(),
        Value::Int128(value) => format!("CAST('{value}' AS HUGEINT)"),
        Value::Float32(value) => duckdb_float_literal(f64::from(*value), "FLOAT"),
        Value::Float64(value) => duckdb_float_literal(*value, "DOUBLE"),
        Value::Decimal(decimal) => format!(
            "CAST('{decimal}' AS DECIMAL({}, {}))",
            decimal.precision(),
            decimal.scale()
        ),
        Value::List { values, .. } => {
            // DuckDB のリストリテラルで書く。空のリストも列の型に合わせて解釈される
            let mut literal = String::from("[");
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    literal.push_str(", ");
                }
                literal.push_str(&duckdb_literal(value));
            }
            literal.push(']');
            literal
        }
        Value::Varchar(value) => format!("'{}'", value.replace('\'', "''")),
        Value::Binary(bytes) => {
            let mut hex = String::new();
            for byte in bytes {
                write!(hex, "{byte:02X}").expect("String への書き込みは失敗しない");
            }
            format!("from_hex('{hex}')")
        }
        Value::Timestamp(micros) => format!("TIMESTAMP '{}'", format_timestamp(*micros)),
        Value::Timestamptz(micros) => format!("TIMESTAMPTZ '{}'", format_timestamptz(*micros)),
        Value::Date(days) => format!("DATE '{}'", format_date(i64::from(*days))),
        Value::Time(micros) => format!("TIME '{}'", format_time(*micros)),
        Value::Interval(interval) => format!("INTERVAL '{interval}'"),
    }
}

/// 浮動小数点の値を DuckDB の SQL リテラルにする。
///
/// NaN、無限大、負のゼロは数値リテラルとして書けないため、文字列からキャストする。
fn duckdb_float_literal(value: f64, type_name: &str) -> String {
    if value.is_nan() {
        return format!("CAST('NaN' AS {type_name})");
    }
    if value.is_infinite() {
        let sign = if value < 0.0 { "-" } else { "" };
        return format!("CAST('{sign}inf' AS {type_name})");
    }
    if value == 0.0 && value.is_sign_negative() {
        return format!("CAST('-0.0' AS {type_name})");
    }
    format!("{value}")
}

/// DuckDB で初期化 SQL と対象の SQL を実行し、列情報と結果の JSON を返す。
fn run_duckdb(init_sql: &str, sql: &str) -> (Vec<DuckColumn>, String) {
    // DESCRIBE を先に実行して列名と型を取り、次に対象の SQL の値を取り出す
    let script = format!("{init_sql}\nDESCRIBE {sql};\n{sql};\n");
    let mut child = Command::new("duckdb")
        .args(["-json", "-bail"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("DuckDB CLI を起動できる");
    {
        let stdin = child.stdin.as_mut().expect("DuckDB CLI の標準入力がある");
        stdin
            .write_all(script.as_bytes())
            .expect("DuckDB CLI に SQL を書き込める");
    }
    let output = child.wait_with_output().expect("DuckDB CLI の終了を待てる");
    assert!(
        output.status.success(),
        "DuckDB が SQL を実行できる\nSQL: {sql}\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("DuckDB の出力は UTF-8");
    let results = split_json_results(&stdout);
    assert_eq!(
        results.len(),
        2,
        "DuckDB の出力は DESCRIBE と結果の 2 つ\nSQL: {sql}\nstdout: {stdout}"
    );
    let columns = parse_describe(&results[0]);
    (columns, results[1].clone())
}

/// DuckDB が複数のクエリ結果を連結して出した JSON の配列を、結果ごとに分ける。
///
/// DuckDB はクエリごとに `[...]` の形の JSON 配列を出力する。文字列の中の括弧は
/// 無視し、トップレベルの配列の終わりで区切る。
fn split_json_results(text: &str) -> Vec<String> {
    let mut results = Vec::new();
    let mut start: Option<usize> = None;
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for (index, ch) in text.char_indices() {
        let Some(start_index) = start else {
            if ch == '[' {
                start = Some(index);
                depth = 1;
            }
            continue;
        };
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }
        match ch {
            '"' => in_string = true,
            '[' => depth += 1,
            ']' => {
                depth -= 1;
                if depth == 0 {
                    results.push(text[start_index..=index].to_string());
                    start = None;
                }
            }
            _ => {}
        }
    }
    assert!(
        start.is_none(),
        "DuckDB の出力の JSON 配列が閉じていない: {text}"
    );
    results
}

/// `DESCRIBE` の JSON を列名と型の一覧にする。
fn parse_describe(json_text: &str) -> Vec<DuckColumn> {
    let json = RawJsonOwned::parse(json_text).expect("DuckDB の DESCRIBE の JSON を解析できる");
    let root = json.value();
    let mut columns = Vec::new();
    for item in root.to_array().expect("DESCRIBE の結果は配列") {
        let name = item
            .to_member("column_name")
            .expect("DESCRIBE に column_name がある")
            .required()
            .expect("column_name の値がある")
            .to_unquoted_string_str()
            .expect("column_name は文字列")
            .into_owned();
        let type_name = item
            .to_member("column_type")
            .expect("DESCRIBE に column_type がある")
            .required()
            .expect("column_type の値がある")
            .to_unquoted_string_str()
            .expect("column_type は文字列")
            .into_owned();
        columns.push(DuckColumn { name, type_name });
    }
    columns
}

/// DuckDB の結果の JSON を Ake の値の行に変換する。
fn parse_rows(
    json_text: &str,
    columns: &[DuckColumn],
    data_types: &[Type],
    sql: &str,
) -> Vec<Vec<Value>> {
    let json = RawJsonOwned::parse(json_text).expect("DuckDB の結果の JSON を解析できる");
    let root = json.value();
    let mut rows = Vec::new();
    for (row_index, item) in root.to_array().expect("DuckDB の結果は配列").enumerate() {
        let mut row = Vec::new();
        for (column, data_type) in columns.iter().zip(data_types) {
            let value = item
                .to_member(&column.name)
                .expect("DuckDB の結果に列がある")
                .required()
                .expect("DuckDB の結果に列の値がある");
            let context = format!("SQL: {sql}\n行: {row_index}\n列: {}", column.name);
            row.push(convert_value(value, data_type, &context));
        }
        rows.push(row);
    }
    rows
}

/// DuckDB の JSON の値を Ake の値に変換する。
///
/// INTERVAL は DuckDB の文字列表現と Ake の `Interval` の表示形式を比べるため、
/// 文字列のまま `Value::Varchar` に入れる。
fn convert_value(value: RawJsonValue, data_type: &Type, context: &str) -> Value {
    if value.kind().is_null() {
        return Value::Null;
    }
    match data_type {
        Type::Null => Value::Null,
        Type::Boolean => Value::Boolean(
            value
                .as_boolean_str()
                .unwrap_or_else(|error| panic!("DuckDB の BOOLEAN を読める: {context}\n{error}"))
                .parse()
                .unwrap_or_else(|error| {
                    panic!("DuckDB の BOOLEAN を解釈できる: {context}\n{error}")
                }),
        ),
        Type::Int32 => Value::Int32(
            value
                .as_integer_str()
                .unwrap_or_else(|error| panic!("DuckDB の INTEGER を読める: {context}\n{error}"))
                .parse()
                .unwrap_or_else(|error| {
                    panic!("DuckDB の INTEGER を解釈できる: {context}\n{error}")
                }),
        ),
        Type::Int64 => Value::Int64(
            value
                .as_integer_str()
                .unwrap_or_else(|error| panic!("DuckDB の BIGINT を読める: {context}\n{error}"))
                .parse()
                .unwrap_or_else(|error| {
                    panic!("DuckDB の BIGINT を解釈できる: {context}\n{error}")
                }),
        ),
        Type::Int128 => {
            // HUGEINT は JSON では文字列になる。数値で来る場合にも対応する
            let text = match value.kind() {
                JsonValueKind::String => value
                    .to_unquoted_string_str()
                    .unwrap_or_else(|error| {
                        panic!("DuckDB の HUGEINT の文字列を読める: {context}\n{error}")
                    })
                    .into_owned(),
                _ => String::from(value.as_raw_str()),
            };
            Value::Int128(text.parse().unwrap_or_else(|error| {
                panic!("DuckDB の HUGEINT を解釈できる: {context}\n{error}")
            }))
        }
        Type::Float32 => {
            let number: f64 = value
                .as_number_str()
                .unwrap_or_else(|error| panic!("DuckDB の FLOAT を読める: {context}\n{error}"))
                .parse()
                .unwrap_or_else(|error| panic!("DuckDB の FLOAT を解釈できる: {context}\n{error}"));
            Value::Float32(number as f32)
        }
        Type::Float64 => {
            let number: f64 = value
                .as_number_str()
                .unwrap_or_else(|error| panic!("DuckDB の DOUBLE を読める: {context}\n{error}"))
                .parse()
                .unwrap_or_else(|error| {
                    panic!("DuckDB の DOUBLE を解釈できる: {context}\n{error}")
                });
            Value::Float64(number)
        }
        Type::Decimal { .. } => panic!("差分テストでは DECIMAL を結果型にしない: {context}"),
        Type::Varchar => Value::Varchar(
            value
                .to_unquoted_string_str()
                .unwrap_or_else(|error| panic!("DuckDB の VARCHAR を読める: {context}\n{error}"))
                .into_owned(),
        ),
        Type::Binary => {
            let text = value
                .to_unquoted_string_str()
                .unwrap_or_else(|error| panic!("DuckDB の BLOB を読める: {context}\n{error}"));
            Value::Binary(parse_blob(&text))
        }
        Type::Timestamp => {
            let text = value
                .to_unquoted_string_str()
                .unwrap_or_else(|error| panic!("DuckDB の TIMESTAMP を読める: {context}\n{error}"));
            Value::Timestamp(parse_timestamp(&text))
        }
        Type::Timestamptz => {
            let text = value.to_unquoted_string_str().unwrap_or_else(|error| {
                panic!("DuckDB の TIMESTAMPTZ を読める: {context}\n{error}")
            });
            Value::Timestamptz(parse_timestamptz(&text))
        }
        Type::Date => {
            let text = value
                .to_unquoted_string_str()
                .unwrap_or_else(|error| panic!("DuckDB の DATE を読める: {context}\n{error}"));
            Value::Date(parse_date(&text))
        }
        Type::Time => {
            let text = value
                .to_unquoted_string_str()
                .unwrap_or_else(|error| panic!("DuckDB の TIME を読める: {context}\n{error}"));
            Value::Time(parse_time(&text))
        }
        Type::Interval => {
            let text = value
                .to_unquoted_string_str()
                .unwrap_or_else(|error| panic!("DuckDB の INTERVAL を読める: {context}\n{error}"));
            Value::Varchar(text.into_owned())
        }
        Type::List(element_type) => {
            // リストは JSON の配列になる。要素を要素型に合わせて変換する
            let element = element_type.to_type();
            let mut values = Vec::new();
            for item in value
                .to_array()
                .unwrap_or_else(|error| panic!("DuckDB の LIST を読める: {context}\n{error}"))
            {
                values.push(convert_value(item, &element, context));
            }
            Value::List {
                element_type: *element_type,
                values,
            }
        }
    }
}

/// Ake の値と DuckDB から変換した値が同じであることを確かめる。
fn assert_value_matches(expected: &Value, actual: &Value, data_type: &Type, context: &str) {
    if expected.is_null() {
        assert!(
            actual.is_null(),
            "NULL の値が一致する: {context}\nexpected={expected:?}\nactual={actual:?}"
        );
        return;
    }
    if matches!(data_type, Type::Interval) {
        let expected_text = match expected {
            Value::Interval(interval) => interval.to_string(),
            other => panic!("Ake の結果が INTERVAL ではない: {context}\nexpected={other:?}"),
        };
        let actual_text = match actual {
            Value::Varchar(text) => text.as_str(),
            other => panic!("DuckDB の INTERVAL の文字列を期待した: {context}\nactual={other:?}"),
        };
        assert_eq!(
            actual_text, expected_text,
            "INTERVAL の値が一致する: {context}"
        );
        return;
    }
    assert_eq!(actual, expected, "値が一致する: {context}");
}

/// 1970-01-01 からの日数を、年、月、日に変換する。
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    (year, month as u32, day as u32)
}

/// 年、月、日を 1970-01-01 からの日数に変換する。
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * i64::from(mp) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// 日数を `YYYY-MM-DD` の形にする。
fn format_date(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// マイクロ秒を `HH:MM:SS[.ffffff]` の形にする。
fn format_time(micros: i64) -> String {
    let negative = micros < 0;
    let abs = micros.unsigned_abs();
    let hour = abs / 3_600_000_000;
    let minute = (abs % 3_600_000_000) / 60_000_000;
    let second = (abs % 60_000_000) / 1_000_000;
    let fraction = abs % 1_000_000;
    let mut text = String::new();
    if negative {
        text.push('-');
    }
    write!(text, "{hour:02}:{minute:02}:{second:02}").expect("String への書き込みは失敗しない");
    if fraction != 0 {
        let digits = format!("{fraction:06}");
        text.push('.');
        text.push_str(digits.trim_end_matches('0'));
    }
    text
}

/// マイクロ秒を `YYYY-MM-DD HH:MM:SS[.ffffff]` の形にする。
fn format_timestamp(micros: i64) -> String {
    let days = micros.div_euclid(MICROS_PER_DAY);
    let time = micros.rem_euclid(MICROS_PER_DAY);
    format!("{} {}", format_date(days), format_time(time))
}

/// マイクロ秒を `YYYY-MM-DD HH:MM:SS[.ffffff]+00` の形にする。
fn format_timestamptz(micros: i64) -> String {
    format!("{}+00", format_timestamp(micros))
}

/// 小数秒の文字列をマイクロ秒にする。
fn parse_fraction(text: &str) -> i64 {
    assert!(!text.is_empty(), "小数秒は 1 桁以上");
    assert!(text.len() <= 6, "小数秒は 6 桁以下: {text}");
    let mut value: i64 = text.parse().expect("小数秒は整数");
    for _ in text.len()..6 {
        value *= 10;
    }
    value
}

/// `YYYY-MM-DD` の文字列を 1970-01-01 からの日数にする。
fn parse_date(text: &str) -> i32 {
    let mut parts = text.split('-');
    let year: i64 = parts.next().expect("年がある").parse().expect("年は整数");
    let month: u32 = parts.next().expect("月がある").parse().expect("月は整数");
    let day: u32 = parts.next().expect("日がある").parse().expect("日は整数");
    assert!(parts.next().is_none(), "日付は年-月-日の形: {text}");
    assert!((1..=9999).contains(&year), "年は 1 から 9999: {text}");
    let days = days_from_civil(year, month, day);
    i32::try_from(days).expect("日数が DATE の範囲に収まる")
}

/// `HH:MM:SS[.ffffff]` の文字列を真夜中からのマイクロ秒にする。
fn parse_time(text: &str) -> i64 {
    let mut parts = text.split(':');
    let hour: i64 = parts.next().expect("時がある").parse().expect("時は整数");
    let minute: i64 = parts.next().expect("分がある").parse().expect("分は整数");
    let seconds = parts.next().expect("秒がある");
    assert!(parts.next().is_none(), "時刻は時:分:秒の形: {text}");
    let (second, fraction) = match seconds.split_once('.') {
        Some((second, fraction)) => (
            second.parse::<i64>().expect("秒は整数"),
            parse_fraction(fraction),
        ),
        None => (seconds.parse::<i64>().expect("秒は整数"), 0),
    };
    assert!((0..=24).contains(&hour), "時は 0 から 24: {text}");
    assert!((0..60).contains(&minute), "分は 0 から 59: {text}");
    assert!((0..60).contains(&second), "秒は 0 から 59: {text}");
    ((hour * 60 + minute) * 60 + second) * 1_000_000 + fraction
}

/// `YYYY-MM-DD HH:MM:SS[.ffffff]` の文字列をマイクロ秒にする。
fn parse_timestamp(text: &str) -> i64 {
    let (date, time) = text
        .split_once(' ')
        .expect("日付と時刻が空白で区切られている");
    i64::from(parse_date(date)) * MICROS_PER_DAY + parse_time(time)
}

/// `YYYY-MM-DD HH:MM:SS[.ffffff]+00` の文字列を UTC のマイクロ秒にする。
fn parse_timestamptz(text: &str) -> i64 {
    let text = text.strip_suffix("+00").expect("TIMESTAMPTZ の末尾は +00");
    parse_timestamp(text)
}

/// DuckDB の BLOB の文字列をバイト列にする。
///
/// DuckDB は印字可能な ASCII をそのまま、それ以外のバイトを `\xHH` の形で出力する。
fn parse_blob(text: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut chars = text.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            let marker = chars.next().expect("エスケープの後に文字がある");
            assert_eq!(marker, 'x', "BLOB のエスケープは \\xHH 形式: {text}");
            let high = chars
                .next()
                .expect("16 進の上位桁がある")
                .to_digit(16)
                .expect("16 進の上位桁");
            let low = chars
                .next()
                .expect("16 進の下位桁がある")
                .to_digit(16)
                .expect("16 進の下位桁");
            bytes.push((high * 16 + low) as u8);
        } else {
            let mut buffer = [0u8; 4];
            bytes.extend_from_slice(ch.encode_utf8(&mut buffer).as_bytes());
        }
    }
    bytes
}
