//! `ake` の JSON を行として取り込む処理のパニック安全性を検証する。
//!
//! 任意のテキストと任意のカラムの対応でパニックしないことを確かめる。あわせて、
//! 拒否した行がバッチに残らないことと、取り込んだ行から作ったバッチを、対応から得た
//! スキーマのエンコーダーが受け付けることを確かめる。

#![no_main]

use ake::json::{JsonColumn, JsonMapping, JsonType, TimestampFormat};
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

/// fuzz 入力。
#[derive(Debug, Arbitrary)]
struct FuzzInput {
    /// 型付きのカラムごとの (値を探すキー、データ型の番号、NULL を許容するか)
    columns: Vec<(String, u8, bool)>,
    /// 行として取り込むテキスト
    texts: Vec<String>,
}

/// 番号からデータ型を選ぶ。
fn json_type(index: u8) -> JsonType {
    match index % 7 {
        0 => JsonType::Boolean,
        1 => JsonType::Int64,
        2 => JsonType::Float64,
        3 => JsonType::String,
        4 => JsonType::Timestamp(TimestampFormat::Rfc3339),
        5 => JsonType::Timestamp(TimestampFormat::UnixSeconds),
        _ => JsonType::Timestamp(TimestampFormat::UnixMillis),
    }
}

fuzz_target!(|input: FuzzInput| {
    // カラム名は重複しないように付ける。キーは任意であり、重複していてもよい
    let columns = input
        .columns
        .into_iter()
        .enumerate()
        .map(|(index, (key, type_index, nullable))| {
            let name = format!("column{index}");
            if nullable {
                JsonColumn::nullable(name, key, json_type(type_index))
            } else {
                JsonColumn::new(name, key, json_type(type_index))
            }
        })
        .collect();
    let mapping = JsonMapping::new(columns, "payload")
        .expect("never fails: column names are generated without duplicates");

    let mut batch = mapping.batch();
    let mut accepted = 0;
    for text in &input.texts {
        match batch.push(text) {
            Ok(()) => accepted += 1,
            Err(error) => {
                // エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる
                let _ = format!("{error} {error:?}");
            }
        }
        // 拒否した行はバッチに残らない
        assert_eq!(batch.num_rows(), accepted);
    }

    let batch = batch.finish();
    assert_eq!(batch.num_rows(), accepted);
    let mut encoder = ParquetEncoder::new(mapping.schema().clone(), EncoderOptions::default());
    let appended = encoder.append_batch(&batch);
    assert!(
        appended.is_ok(),
        "batch does not match the mapping schema: {appended:?}"
    );
});
