//! `ake` の Parquet のエンコーダーのパニック安全性を検証する。
//!
//! 任意のスキーマ・設定・操作の並びでパニックせず、回収したバイト数が常にエンコーダーの
//! 報告するオフセットと一致することを確かめる。スキーマに合わないバッチが、状態を変えずに
//! 拒否されることも確かめる。

#![no_main]

use ake::parquet::column::{Column, ColumnBatch, VariantValue};
use ake::parquet::compression::Compression;
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::error::Error;
use ake::parquet::schema::{DataType, Field, Schema};
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

/// fuzz 入力のカラム 1 つ分の値。
///
/// スキーマと合わないデータ型や行数のバッチも意図的に作れるよう、スキーマとは独立に持つ。
#[derive(Debug, Arbitrary)]
enum FuzzValues {
    Boolean(Vec<bool>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Float32(Vec<f32>),
    Float64(Vec<f64>),
    Binary(Vec<Vec<u8>>),
    String(Vec<String>),
    /// Variant のメタデータと値の組。エンコーダーは中身を解釈しないため、任意のバイト列を渡す
    Variant(Vec<(Vec<u8>, Vec<u8>)>),
    Timestamp(Vec<i64>),
    Date(Vec<i32>),
    Time(Vec<i64>),
}

/// fuzz 入力のカラム 1 つ分のデータ。
#[derive(Debug, Arbitrary)]
struct FuzzColumn {
    values: FuzzValues,
    /// 行ごとの有効フラグ。値の個数と合わないものも含まれる
    validity: Option<Vec<bool>>,
}

/// fuzz 入力の操作。
#[derive(Debug, Arbitrary)]
enum Operation {
    Append(Vec<FuzzColumn>),
    FlushRowGroup,
    Drain,
    Finish,
}

/// fuzz 入力。
#[derive(Debug, Arbitrary)]
struct FuzzInput {
    /// カラムごとの (名前、データ型の番号、NULL を許容するか)
    fields: Vec<(String, u8, bool)>,
    statistics: bool,
    zstd: bool,
    max_row_group_bytes: u16,
    operations: Vec<Operation>,
}

/// 番号からデータ型を選ぶ。
fn data_type(code: u8) -> DataType {
    match code % 10 {
        0 => DataType::Boolean,
        1 => DataType::Int32,
        2 => DataType::Int64,
        3 => DataType::Float32,
        4 => DataType::Float64,
        5 => DataType::Binary,
        6 => DataType::String,
        7 => DataType::Variant,
        8 => DataType::Date,
        9 => DataType::Time,
        _ => DataType::Timestamp,
    }
}

/// 操作の結果を `Option` にする。
///
/// 失敗していた場合は、エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる。
fn checked<T>(result: Result<T, Error>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(error) => {
            let _ = format!("{error} {error:?}");
            None
        }
    }
}

/// fuzz 入力のカラムを、エンコーダーへ渡すカラムにする。有効フラグの個数が合わなければ `None`。
fn column(input: FuzzColumn) -> Option<Column> {
    let column = match input.values {
        FuzzValues::Boolean(values) => Column::boolean(values),
        FuzzValues::Int32(values) => Column::int32(values),
        FuzzValues::Int64(values) => Column::int64(values),
        FuzzValues::Float32(values) => Column::float32(values),
        FuzzValues::Float64(values) => Column::float64(values),
        FuzzValues::Binary(values) => Column::binary(values),
        FuzzValues::String(values) => Column::string(values),
        FuzzValues::Timestamp(values) => Column::timestamp(values),
        FuzzValues::Date(values) => Column::date(values),
        FuzzValues::Time(values) => Column::time(values),
        FuzzValues::Variant(values) => Column::variant(
            values
                .into_iter()
                .map(|(metadata, value)| VariantValue::from_encoded(metadata, value))
                .collect(),
        ),
    };
    match input.validity {
        None => Some(column),
        Some(validity) => checked(column.with_validity(validity)),
    }
}

fuzz_target!(|input: FuzzInput| {
    let fields = input
        .fields
        .into_iter()
        .map(|(name, code, nullable)| {
            if nullable {
                Field::nullable(name, data_type(code))
            } else {
                Field::new(name, data_type(code))
            }
        })
        .collect();
    let Some(schema) = checked(Schema::new(fields)) else {
        return;
    };
    let options = EncoderOptions {
        statistics: input.statistics,
        compression: if input.zstd {
            Compression::Zstd
        } else {
            Compression::Uncompressed
        },
        max_row_group_bytes: usize::from(input.max_row_group_bytes),
    };
    let mut encoder = ParquetEncoder::new(schema, options);
    let mut drained = 0u64;

    for operation in input.operations {
        match operation {
            Operation::Append(columns) => {
                let Some(columns) = columns.into_iter().map(column).collect::<Option<Vec<_>>>()
                else {
                    continue;
                };
                let Some(batch) = checked(ColumnBatch::new(columns)) else {
                    continue;
                };
                let rows = encoder.buffered_rows();
                let bytes = encoder.buffered_bytes();
                if checked(encoder.append_batch(&batch)).is_none() {
                    assert_eq!(encoder.buffered_rows(), rows);
                    assert_eq!(encoder.buffered_bytes(), bytes);
                }
            }
            Operation::FlushRowGroup => {
                checked(encoder.flush_row_group());
            }
            Operation::Drain => {
                assert_eq!(encoder.bytes_drained(), drained);
                drained += encoder.drain().len() as u64;
            }
            Operation::Finish => {
                checked(encoder.finish());
            }
        }
        assert!(encoder.bytes_drained() <= encoder.bytes_written());
        // Debug 出力の組み立てでもパニックしない
        let _ = format!("{encoder:?}");
    }
    drained += encoder.drain().len() as u64;
    assert_eq!(drained, encoder.bytes_written());
});
