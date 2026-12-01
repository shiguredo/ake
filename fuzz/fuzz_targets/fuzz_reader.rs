//! `ake` の Parquet の Reader のパニック安全性を検証する。
//!
//! 任意のバイト列と、正しいファイルの一部を書き換えたバイト列を読ませて、パニックしない
//! ことを確かめる。あわせて、読めた Row Group は必ずスキーマに合っており、同じスキーマの
//! エンコーダーが受け付けることを確かめる。行数の上限を超えるメモリを確保しないことは、
//! Fuzzer のメモリの上限で確かめられる。

#![no_main]

use ake::parquet::column::{Column, ColumnBatch, VariantValue};
use ake::parquet::compression::Compression;
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

/// 読んでよい行数の上限。これを超える Row Group は、読まずに拒否されなければならない。
const MAX_ROWS: usize = 4096;

/// fuzz 入力の 1 行。
#[derive(Debug, Arbitrary)]
struct FuzzRow {
    id: i64,
    text: String,
    /// 文字列と Variant に値があるかどうか
    valid: bool,
    /// Variant のメタデータ。エンコーダーは中身を解釈しないため、任意のバイト列を渡す
    metadata: Vec<u8>,
    /// Variant の値
    value: Vec<u8>,
}

/// fuzz 入力。
#[derive(Debug, Arbitrary)]
enum FuzzInput {
    /// 任意のバイト列を読ませる
    Raw(Vec<u8>),
    /// 正しいファイルを作り、その一部を書き換えてから読ませる
    Mutated {
        rows: Vec<FuzzRow>,
        /// 何行ごとに Row Group を区切るか
        rows_per_group: u8,
        zstd: bool,
        /// 書き換える (位置、値) の並び。位置はファイルの長さで折り返す
        patches: Vec<(u32, u8)>,
        /// 末尾から切り落とすバイト数
        truncate: u16,
    },
}

/// 行の並びから、正しいファイルを作る。
fn build(rows: &[FuzzRow], rows_per_group: u8, zstd: bool) -> Vec<u8> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64),
        Field::nullable("text", DataType::String),
        Field::new("flag", DataType::Boolean),
        Field::nullable("payload", DataType::Variant),
    ])
    .expect("スキーマは正しい");
    let options = EncoderOptions {
        compression: if zstd {
            Compression::Zstd
        } else {
            Compression::Uncompressed
        },
        ..EncoderOptions::default()
    };
    let mut encoder = ParquetEncoder::new(schema, options);
    for group in rows.chunks(usize::from(rows_per_group).max(1)) {
        let validity: Vec<bool> = group.iter().map(|row| row.valid).collect();
        let batch = ColumnBatch::new(vec![
            Column::int64(group.iter().map(|row| row.id).collect()),
            Column::string(group.iter().map(|row| row.text.clone()).collect())
                .with_validity(validity.clone())
                .expect("有効フラグの個数は一致している"),
            Column::boolean(group.iter().map(|row| row.id % 2 == 0).collect()),
            Column::variant(
                group
                    .iter()
                    .map(|row| VariantValue::from_encoded(row.metadata.clone(), row.value.clone()))
                    .collect(),
            )
            .with_validity(validity)
            .expect("有効フラグの個数は一致している"),
        ])
        .expect("バッチは正しい");
        encoder.append_batch(&batch).expect("追加できる");
        encoder.flush_row_group().expect("確定できる");
    }
    encoder.finish().expect("終了できる");
    encoder.drain()
}

/// バイト列を読ませる。読めた Row Group を、同じスキーマのエンコーダーへ渡す。
fn read(bytes: &[u8]) {
    let reader = match ParquetReader::new(bytes) {
        Ok(reader) => reader,
        Err(error) => {
            // エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる
            let _ = format!("{error} {error:?}");
            return;
        }
    };
    let _ = format!("{reader:?}");
    let mut encoder = ParquetEncoder::new(reader.schema().clone(), EncoderOptions::default());
    for index in 0..reader.num_row_groups() {
        match reader.read_row_group(index, MAX_ROWS) {
            Ok(batch) => {
                assert!(batch.num_rows() <= MAX_ROWS);
                let appended = encoder.append_batch(&batch);
                assert!(
                    appended.is_ok(),
                    "batch does not match the schema of its own file: {appended:?}"
                );
                // 読んだ分を溜め込まないよう、Row Group ごとに書き出して捨てる
                encoder.flush_row_group().expect("確定できる");
                let _ = encoder.drain();
            }
            Err(error) => {
                let _ = format!("{error} {error:?}");
            }
        }
    }
}

fuzz_target!(|input: FuzzInput| {
    match input {
        FuzzInput::Raw(bytes) => read(&bytes),
        FuzzInput::Mutated {
            rows,
            rows_per_group,
            zstd,
            patches,
            truncate,
        } => {
            let mut bytes = build(&rows, rows_per_group, zstd);
            // 書き換える前のファイルは、必ず読める
            assert!(ParquetReader::new(&bytes).is_ok());
            for (position, value) in patches {
                let position = position as usize % bytes.len();
                bytes[position] = value;
            }
            let len = bytes.len().saturating_sub(usize::from(truncate));
            read(&bytes[..len]);
        }
    }
});
