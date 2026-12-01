//! `encoder` モジュールのエラーパスと状態遷移を検証する単体テスト。
//!
//! 正常系の出力内容 (読み戻した値や統計情報の一致) は PBT の役割であり、ここでは扱わない。

use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::error::Error;
use ake::parquet::schema::{DataType, Field, Schema};

/// `sequence` (INT64) と `kind` (STRING) の 2 カラムを持つエンコーダーを作る。
fn new_encoder(options: EncoderOptions) -> ParquetEncoder {
    let schema = Schema::new(vec![
        Field::new("sequence", DataType::Int64),
        Field::new("kind", DataType::String),
    ])
    .expect("スキーマは正しい");
    ParquetEncoder::new(schema, options)
}

/// 上のスキーマに合う 1 行のバッチを作る。
fn one_row_batch() -> ColumnBatch {
    ColumnBatch::new(vec![
        Column::int64(vec![1]),
        Column::string(vec!["audio".to_string()]),
    ])
    .expect("バッチは正しい")
}

/// カラム数がスキーマと異なるバッチは拒否され、エンコーダーの状態は変化しない。
#[test]
fn column_count_mismatch_is_rejected() {
    let mut encoder = new_encoder(EncoderOptions::default());
    let batch = ColumnBatch::new(vec![Column::int64(vec![1])]).expect("バッチは正しい");
    assert_eq!(
        encoder.append_batch(&batch),
        Err(Error::ColumnCountMismatch {
            expected: 2,
            actual: 1,
        })
    );
    assert_eq!(encoder.buffered_rows(), 0, "拒否したバッチの行が残っている");
    assert_eq!(
        encoder.buffered_bytes(),
        0,
        "拒否したバッチのサイズが残っている"
    );
}

/// データ型がスキーマと異なるバッチは拒否され、エンコーダーの状態は変化しない。
///
/// 先頭のカラムは正しく 2 番目だけが誤っているため、先頭のカラムだけが
/// 追加されてしまっていないことも確認する。
#[test]
fn column_type_mismatch_is_rejected() {
    let mut encoder = new_encoder(EncoderOptions::default());
    let batch = ColumnBatch::new(vec![
        Column::int64(vec![1]),
        Column::binary(vec![b"audio".to_vec()]),
    ])
    .expect("バッチは正しい");
    assert_eq!(
        encoder.append_batch(&batch),
        Err(Error::ColumnTypeMismatch {
            index: 1,
            expected: DataType::String,
            actual: DataType::Binary,
        })
    );
    assert_eq!(encoder.buffered_rows(), 0, "拒否したバッチの行が残っている");

    // 状態が壊れていなければ、正しいバッチを追加して最後まで書き出せる
    encoder
        .append_batch(&one_row_batch())
        .expect("正しいバッチは追加できる");
    encoder.finish().expect("終了できる");
}

/// Row Group の概算サイズが上限を超える追加は拒否され、Row Group を確定すれば再び追加できる。
#[test]
fn row_group_size_limit_is_enforced() {
    let schema =
        Schema::new(vec![Field::new("sequence", DataType::Int64)]).expect("スキーマは正しい");
    let options = EncoderOptions {
        max_row_group_bytes: 64,
        ..EncoderOptions::default()
    };
    let mut encoder = ParquetEncoder::new(schema, options);

    // 8 バイト x 8 行で上限ちょうどまでは追加できる
    let full = ColumnBatch::new(vec![Column::int64(vec![0; 8])]).expect("バッチは正しい");
    encoder
        .append_batch(&full)
        .expect("上限ちょうどは追加できる");
    assert_eq!(encoder.buffered_bytes(), 64);

    // 1 行でも超えると拒否され、バッファは変化しない
    let one = ColumnBatch::new(vec![Column::int64(vec![0])]).expect("バッチは正しい");
    assert_eq!(
        encoder.append_batch(&one),
        Err(Error::RowGroupTooLarge {
            size: 72,
            limit: 64,
        })
    );
    assert_eq!(encoder.buffered_rows(), 8, "拒否したバッチの行が増えている");

    // Row Group を確定すればバッファが空になり、再び追加できる
    encoder.flush_row_group().expect("Row Group を確定できる");
    assert_eq!(encoder.buffered_bytes(), 0);
    encoder.append_batch(&one).expect("確定後は追加できる");
}

/// `finish()` 後は追加・確定・再度の終了がすべて拒否され、回収だけができる。
#[test]
fn operations_after_finish_are_rejected() {
    let mut encoder = new_encoder(EncoderOptions::default());
    encoder
        .append_batch(&one_row_batch())
        .expect("バッチを追加できる");
    encoder.finish().expect("終了できる");
    let written = encoder.bytes_written();

    assert_eq!(encoder.append_batch(&one_row_batch()), Err(Error::Finished));
    assert_eq!(encoder.flush_row_group(), Err(Error::Finished));
    assert_eq!(encoder.finish(), Err(Error::Finished));
    assert_eq!(
        encoder.bytes_written(),
        written,
        "拒否した操作でバイト列が生成されている"
    );

    // 終了後も Footer を含む残りのバイト列を回収でき、2 回目の回収は空になる
    let bytes = encoder.drain();
    assert_eq!(bytes.len() as u64, written);
    assert!(
        encoder.drain().is_empty(),
        "回収済みのバイト列が再び返された"
    );
}

/// NULL を許容しないカラムに NULL の行を含むバッチは拒否され、エンコーダーの状態は変化しない。
///
/// 有効フラグがすべて true であれば、NULL を許容しないカラムにも追加できる。
#[test]
fn null_in_non_nullable_column_is_rejected() {
    let schema = Schema::new(vec![
        Field::nullable("rtt", DataType::Int64),
        Field::new("sequence", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());

    let with_null = Column::int64(vec![1, 2])
        .with_validity(vec![true, false])
        .expect("個数が一致している");
    let batch = ColumnBatch::new(vec![with_null.clone(), with_null]).expect("バッチは正しい");
    assert_eq!(
        encoder.append_batch(&batch),
        Err(Error::UnexpectedNull { index: 1 })
    );
    assert_eq!(encoder.buffered_rows(), 0, "拒否したバッチの行が残っている");

    let all_valid = Column::int64(vec![1, 2])
        .with_validity(vec![true, true])
        .expect("個数が一致している");
    let nullable = Column::int64(vec![0, 0])
        .with_validity(vec![false, false])
        .expect("個数が一致している");
    let batch = ColumnBatch::new(vec![nullable, all_valid]).expect("バッチは正しい");
    encoder
        .append_batch(&batch)
        .expect("NULL のない有効フラグは受け付けられる");
    encoder.finish().expect("終了できる");
}
