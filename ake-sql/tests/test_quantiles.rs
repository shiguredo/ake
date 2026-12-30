//! 分位点集計の統合テスト。
//!
//! `median`、`quantile_cont`、`quantile_disc` と別名 `quantile` の結果、型、
//! 修飾子、エラーを確かめる。

use ake_sql::batch::Batch;
use ake_sql::binder::{BindErrorKind, bind};
use ake_sql::executor::{QueryResult, execute};
use ake_sql::parser::parse;
use ake_sql::schema::{ColumnDef, TableSchema};
use ake_sql::types::Type;
use ake_sql::value::Value;

fn schema() -> TableSchema {
    TableSchema {
        name: String::from("nums"),
        columns: vec![
            ColumnDef {
                name: String::from("group_name"),
                data_type: Type::Varchar,
                nullable: false,
            },
            ColumnDef {
                name: String::from("x"),
                data_type: Type::Int32,
                nullable: true,
            },
            ColumnDef {
                name: String::from("f"),
                data_type: Type::Float32,
                nullable: true,
            },
        ],
    }
}

fn input() -> Batch {
    Batch::from_rows(
        vec![
            vec![
                Value::Varchar(String::from("a")),
                Value::Int32(1),
                Value::Float32(1.0),
            ],
            vec![
                Value::Varchar(String::from("a")),
                Value::Int32(2),
                Value::Float32(2.0),
            ],
            vec![
                Value::Varchar(String::from("a")),
                Value::Int32(3),
                Value::Float32(3.0),
            ],
            vec![
                Value::Varchar(String::from("a")),
                Value::Int32(4),
                Value::Float32(4.0),
            ],
            vec![
                Value::Varchar(String::from("b")),
                Value::Int32(10),
                Value::Float32(10.0),
            ],
            vec![
                Value::Varchar(String::from("b")),
                Value::Int32(20),
                Value::Float32(20.0),
            ],
            vec![
                Value::Varchar(String::from("b")),
                Value::Int32(30),
                Value::Float32(30.0),
            ],
            vec![Value::Varchar(String::from("c")), Value::Null, Value::Null],
            vec![Value::Varchar(String::from("c")), Value::Null, Value::Null],
        ],
        &[Type::Varchar, Type::Int32, Type::Float32],
    )
    .expect("バッチを作れる")
}

fn run(sql: &str) -> QueryResult {
    let statement = parse(sql).expect("解析できる");
    let plan = bind(&schema(), &statement).expect("束縛できる");
    execute(&plan, vec![input()]).expect("実行できる")
}

fn bind_error(sql: &str) -> BindErrorKind {
    let statement = parse(sql).expect("解析できる");
    bind(&schema(), &statement).expect_err("束縛できない").kind
}

fn assert_column(result: &QueryResult, index: usize, expected: &[Value]) {
    assert_eq!(
        result.columns[index].values, expected,
        "カラム {index} の値が一致する"
    );
}

#[test]
fn median_and_quantiles_compute_grouped_values() {
    // グループごとに中央値と分位点を計算する
    let result = run(
        "SELECT group_name, median(x), quantile_cont(x, 0.25), quantile_disc(x, 0.5), quantile(x, 0.5) \
         FROM nums GROUP BY group_name ORDER BY group_name",
    );
    assert_eq!(
        result.columns[1].data_type,
        Type::Float64,
        "整数の median は DOUBLE"
    );
    assert_eq!(
        result.columns[2].data_type,
        Type::Float64,
        "整数の quantile_cont は DOUBLE"
    );
    assert_eq!(
        result.columns[3].data_type,
        Type::Int32,
        "整数の quantile_disc は引数の型"
    );
    assert_eq!(
        result.columns[4].data_type,
        Type::Int32,
        "quantile は quantile_disc と同じ型"
    );
    assert_column(
        &result,
        1,
        &[Value::Float64(2.5), Value::Float64(20.0), Value::Null],
    );
    assert_column(
        &result,
        2,
        &[Value::Float64(1.75), Value::Float64(15.0), Value::Null],
    );
    assert_column(
        &result,
        3,
        &[Value::Int32(2), Value::Int32(20), Value::Null],
    );
    assert_column(
        &result,
        4,
        &[Value::Int32(2), Value::Int32(20), Value::Null],
    );
}

#[test]
fn quantiles_support_negative_and_boundary_positions() {
    // 負の位置は上位からの位置として読み替え、0 と 1 は両端を返す
    let result = run(
        "SELECT quantile_cont(x, -0.25), quantile_disc(x, -0.5), quantile_disc(x, 0), quantile_disc(x, 1), quantile_cont(x, 0), quantile_cont(x, 1) \
         FROM nums WHERE group_name = 'a'",
    );
    assert_column(&result, 0, &[Value::Float64(3.25)]);
    assert_column(&result, 1, &[Value::Int32(3)]);
    assert_column(&result, 2, &[Value::Int32(1)]);
    assert_column(&result, 3, &[Value::Int32(4)]);
    assert_column(&result, 4, &[Value::Float64(1.0)]);
    assert_column(&result, 5, &[Value::Float64(4.0)]);
}

#[test]
fn quantiles_support_float_and_modifiers() {
    // FLOAT の結果型、DISTINCT、FILTER、空の入力
    let result = run(
        "SELECT median(f), quantile_cont(DISTINCT x, 0.5), quantile_cont(x, 0.5) FILTER (WHERE x > 1) \
         FROM nums WHERE group_name = 'a'",
    );
    assert_eq!(
        result.columns[0].data_type,
        Type::Float32,
        "FLOAT の median は FLOAT"
    );
    assert_eq!(
        result.columns[1].data_type,
        Type::Float64,
        "DISTINCT の quantile_cont は DOUBLE"
    );
    assert_column(&result, 0, &[Value::Float32(2.5)]);
    assert_column(&result, 1, &[Value::Float64(2.5)]);
    assert_column(&result, 2, &[Value::Float64(3.0)]);

    let result = run("SELECT median(x) FROM nums WHERE x > 100");
    assert_eq!(result.row_count, 1, "GROUP BY なしの空の入力は 1 行");
    assert_column(&result, 0, &[Value::Null]);
    let result = run("SELECT group_name, median(x) FROM nums WHERE x > 100 GROUP BY group_name");
    assert_eq!(result.row_count, 0, "GROUP BY ありの空の入力は 0 行");
}

#[test]
fn quantiles_reject_invalid_arguments() {
    // 位置は数値リテラルで -1 から 1、引数は数値型に限る
    for source in [
        "SELECT quantile_cont(x, x) FROM nums",
        "SELECT quantile_cont(x, 1.5) FROM nums",
        "SELECT quantile_cont(x, -1.5) FROM nums",
        "SELECT quantile_cont(x, NULL) FROM nums",
        "SELECT quantile_cont(group_name, 0.5) FROM nums",
        "SELECT quantile_cont(x, '0.5') FROM nums",
        "SELECT median(group_name) FROM nums",
        "SELECT median(1.5) FROM nums",
    ] {
        assert_eq!(
            bind_error(source),
            BindErrorKind::Type,
            "不正な分位点の引数を拒否する: {source}"
        );
    }
}

#[test]
fn quantile_windows_compute_frames() {
    // 移動フレームと既定フレームで分位点を計算する
    let result = run(
        "SELECT group_name, x, median(x) OVER (PARTITION BY group_name ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS m, quantile_cont(x, 0.5) OVER (PARTITION BY group_name ORDER BY x ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS qc, quantile_disc(x, 0.5) OVER (PARTITION BY group_name ORDER BY x ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS qd FROM nums ORDER BY group_name, x",
    );
    assert_eq!(
        result.columns[2].data_type,
        Type::Float64,
        "整数の median は DOUBLE"
    );
    assert_eq!(
        result.columns[4].data_type,
        Type::Int32,
        "整数の quantile_disc は引数の型"
    );
    assert_column(
        &result,
        2,
        &[
            Value::Float64(1.0),
            Value::Float64(1.5),
            Value::Float64(2.5),
            Value::Float64(3.5),
            Value::Float64(10.0),
            Value::Float64(15.0),
            Value::Float64(25.0),
            Value::Null,
            Value::Null,
        ],
    );
    assert_column(
        &result,
        3,
        &[
            Value::Float64(1.0),
            Value::Float64(1.5),
            Value::Float64(2.0),
            Value::Float64(3.0),
            Value::Float64(10.0),
            Value::Float64(15.0),
            Value::Float64(20.0),
            Value::Null,
            Value::Null,
        ],
    );
    assert_column(
        &result,
        4,
        &[
            Value::Int32(1),
            Value::Int32(1),
            Value::Int32(2),
            Value::Int32(3),
            Value::Int32(10),
            Value::Int32(10),
            Value::Int32(20),
            Value::Null,
            Value::Null,
        ],
    );

    // ORDER BY だけの既定フレームは、先頭から現在行までを含む
    let result = run(
        "SELECT group_name, x, median(x) OVER (PARTITION BY group_name ORDER BY x) AS m FROM nums ORDER BY group_name, x",
    );
    assert_column(
        &result,
        2,
        &[
            Value::Float64(1.0),
            Value::Float64(1.5),
            Value::Float64(2.0),
            Value::Float64(2.5),
            Value::Float64(10.0),
            Value::Float64(15.0),
            Value::Float64(20.0),
            Value::Null,
            Value::Null,
        ],
    );

    // ORDER BY のないウィンドウはパーティション全体を対象にする
    let result = run(
        "SELECT group_name, quantile_cont(x, 0.5) OVER (PARTITION BY group_name) AS q FROM nums ORDER BY group_name, x",
    );
    assert_column(
        &result,
        1,
        &[
            Value::Float64(2.5),
            Value::Float64(2.5),
            Value::Float64(2.5),
            Value::Float64(2.5),
            Value::Float64(20.0),
            Value::Float64(20.0),
            Value::Float64(20.0),
            Value::Null,
            Value::Null,
        ],
    );
}

#[test]
fn quantile_window_handles_large_partition() {
    // 大きなパーティションの移動フレームでも Fenwick 木の経路で計算できる
    let schema = TableSchema {
        name: String::from("large"),
        columns: vec![
            ColumnDef {
                name: String::from("id"),
                data_type: Type::Int64,
                nullable: false,
            },
            ColumnDef {
                name: String::from("x"),
                data_type: Type::Int32,
                nullable: true,
            },
        ],
    };
    let rows: Vec<Vec<Value>> = (0..20_000)
        .map(|index| vec![Value::Int64(index), Value::Int32(index as i32)])
        .collect();
    let batch = Batch::from_rows(rows, &[Type::Int64, Type::Int32]).expect("バッチを作れる");
    let statement = parse(
        "SELECT id, median(x) OVER (ORDER BY id ROWS BETWEEN 999 PRECEDING AND CURRENT ROW) AS m FROM large ORDER BY id",
    )
    .expect("解析できる");
    let plan = bind(&schema, &statement).expect("束縛できる");
    let result = execute(&plan, vec![batch]).expect("実行できる");
    assert_eq!(result.row_count, 20_000, "行数");
    assert_eq!(
        result.columns[1].values[999],
        Value::Float64(499.5),
        "1000 行の中央値"
    );
    assert_eq!(
        result.columns[1].values[19_999],
        Value::Float64(19_499.5),
        "末尾の 1000 行の中央値"
    );
}
