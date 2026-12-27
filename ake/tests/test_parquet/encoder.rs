//! `encoder` モジュールのエラーパスと状態遷移を検証する単体テスト。
//!
//! 正常系の出力内容 (読み戻した値や統計情報の一致) は PBT の役割であり、ここでは扱わない。

use ake::parquet::column::{Column, ColumnBatch, VariantValue};
use ake::parquet::compression::Compression;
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

/// 日付と時刻は、同じ物理型の整数とは別のデータ型として扱う。
#[test]
fn date_and_time_are_distinct_from_integers() {
    let schema = Schema::new(vec![
        Field::new("day", DataType::Int32),
        Field::new("clock", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());

    // INT32 のカラムに日付を渡すと、日付として拒否される
    let batch = ColumnBatch::new(vec![Column::date(vec![0]), Column::int64(vec![0])])
        .expect("バッチは正しい");
    assert_eq!(
        encoder.append_batch(&batch),
        Err(Error::ColumnTypeMismatch {
            index: 0,
            expected: DataType::Int32,
            actual: DataType::Date,
        }),
        "INT32 のカラムに日付を受け付けた"
    );

    // INT64 のカラムに時刻を渡すと、時刻として拒否される
    let batch = ColumnBatch::new(vec![Column::int32(vec![0]), Column::time(vec![0])])
        .expect("バッチは正しい");
    assert_eq!(
        encoder.append_batch(&batch),
        Err(Error::ColumnTypeMismatch {
            index: 1,
            expected: DataType::Int64,
            actual: DataType::Time,
        }),
        "INT64 のカラムに時刻を受け付けた"
    );

    // 拒否したバッチの行は残っていない
    assert_eq!(encoder.buffered_rows(), 0, "拒否したバッチの行が残っている");
}

/// ローグループの概算サイズが上限を超える追加は拒否され、ローグループを確定すれば再び追加できる。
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

    // ローグループを確定すればバッファが空になり、再び追加できる
    encoder.flush_row_group().expect("ローグループを確定できる");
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

/// Variant の値を 1 つ作る。
///
/// キーを持たないメタデータと、短い文字列 1 つ分の Value からなる。このテストは
/// バイト列の中身を解釈しないため、正しい Variant Binary Encoding であることだけを
/// 意識して組み立てる。
fn variant_value(text: &str) -> VariantValue {
    // キーを持たないメタデータ (バージョン 1、辞書の要素数 0、先頭のオフセット 0)
    let metadata = vec![0x01, 0x00, 0x00];
    // 短い文字列 (基本型 1)。長さをヘッダーに持つ
    let mut value = vec![((text.len() as u8) << 2) | 0x01];
    value.extend_from_slice(text.as_bytes());
    VariantValue::from_encoded(metadata, value)
}

/// 借用版と所有版で同じ内容を追加するための、3 行のバッチを作る。
///
/// `note_validity` と `tag_validity` が `Some` のカラムだけが有効フラグを持つ。
/// 有効フラグを持つカラムと持たないカラムを混ぜることで、カラムを追加するときの
/// 有効フラグの 4 通りの連結 (None/None、Some/Some、Some/None、None/Some) を通す。
fn mixed_batch(
    offset: i64,
    note_validity: Option<Vec<bool>>,
    tag_validity: Option<Vec<bool>>,
) -> ColumnBatch {
    let id = Column::int64((0..3).map(|index| offset + index).collect());
    let note = Column::string(
        (0..3)
            .map(|index| format!("note-{offset}-{index}"))
            .collect(),
    );
    let note = match note_validity {
        None => note,
        Some(validity) => note
            .with_validity(validity)
            .expect("有効フラグの個数は一致する"),
    };
    let tag = Column::variant(vec![
        variant_value("a"),
        variant_value("bb"),
        variant_value("ccc"),
    ]);
    let tag = match tag_validity {
        None => tag,
        Some(validity) => tag
            .with_validity(validity)
            .expect("有効フラグの個数は一致する"),
    };
    ColumnBatch::new(vec![id, note, tag]).expect("バッチは正しい")
}

/// 同じ内容の別々のバッチを借用版と所有版で処理し、出力バイト列が完全に一致する。
///
/// 統計情報の有無と圧縮方式の 4 通りの組み合わせで、NULL を許容する文字列と Variant を
/// 含む 2 つのローグループを書き出す。追加のたびにエンコーダーの状態と回収したバイト列も
/// 突き合わせ、行グループを変化させる処理が同じであることを確かめる。
#[test]
fn append_batch_owned_matches_borrowed_output() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64),
        Field::nullable("note", DataType::String),
        Field::nullable("tag", DataType::Variant),
    ])
    .expect("スキーマは正しい");
    // 2 番目のバッチの後にローグループを確定する。note は None/None、None/Some、Some/None を、
    // tag は None/None、None/Some、Some/Some、Some/None を通る。4 通りの連結は 2 つの
    // カラムを合わせて網羅される
    let batches = [
        mixed_batch(0, None, Some(vec![false, true, true])),
        mixed_batch(
            100,
            Some(vec![false, true, true]),
            Some(vec![true, true, true]),
        ),
        mixed_batch(200, Some(vec![true, true, true]), None),
        mixed_batch(300, None, Some(vec![true, false, false])),
        mixed_batch(400, Some(vec![true, false, false]), None),
    ];
    let options_cases = [
        EncoderOptions {
            statistics: true,
            compression: Compression::Zstd,
            ..EncoderOptions::default()
        },
        EncoderOptions {
            statistics: false,
            compression: Compression::Zstd,
            ..EncoderOptions::default()
        },
        EncoderOptions {
            statistics: true,
            compression: Compression::Uncompressed,
            ..EncoderOptions::default()
        },
        EncoderOptions {
            statistics: false,
            compression: Compression::Uncompressed,
            ..EncoderOptions::default()
        },
    ];
    for options in options_cases {
        let mut borrowed = ParquetEncoder::new(schema.clone(), options);
        let mut owned = ParquetEncoder::new(schema.clone(), options);
        let mut borrowed_file = Vec::new();
        let mut owned_file = Vec::new();
        for (index, batch) in batches.iter().enumerate() {
            borrowed
                .append_batch(batch)
                .expect("借用版にバッチを追加できる");
            owned
                .append_batch_owned(batch.clone())
                .expect("所有版にバッチを追加できる");
            assert_eq!(
                owned.buffered_rows(),
                borrowed.buffered_rows(),
                "バッファリングしている行数が一致しない"
            );
            assert_eq!(
                owned.buffered_bytes(),
                borrowed.buffered_bytes(),
                "バッファリングしているサイズが一致しない"
            );
            assert_eq!(
                owned.bytes_written(),
                borrowed.bytes_written(),
                "書き出したバイト数が一致しない"
            );
            let borrowed_bytes = borrowed.drain();
            let owned_bytes = owned.drain();
            assert_eq!(owned_bytes, borrowed_bytes, "回収したバイト列が一致しない");
            borrowed_file.extend(borrowed_bytes);
            owned_file.extend(owned_bytes);
            if index == 1 {
                borrowed
                    .flush_row_group()
                    .expect("借用版のローグループを確定できる");
                owned
                    .flush_row_group()
                    .expect("所有版のローグループを確定できる");
                assert_eq!(
                    owned.num_row_groups(),
                    borrowed.num_row_groups(),
                    "確定したローグループの数が一致しない"
                );
            }
        }
        borrowed.finish().expect("借用版を終了できる");
        owned.finish().expect("所有版を終了できる");
        assert_eq!(
            owned.num_row_groups(),
            borrowed.num_row_groups(),
            "確定したローグループの数が一致しない"
        );
        let borrowed_tail = borrowed.drain();
        let owned_tail = owned.drain();
        assert_eq!(owned_tail, borrowed_tail, "Footer のバイト列が一致しない");
        borrowed_file.extend(borrowed_tail);
        owned_file.extend(owned_tail);
        assert_eq!(owned.buffered_rows(), 0, "終了した所有版に行が残っている");
        assert_eq!(
            owned_file, borrowed_file,
            "借用版と所有版で出力バイト列が一致しない: options={options:?}"
        );
        assert_eq!(
            owned.bytes_written(),
            borrowed.bytes_written(),
            "終了時に書き出したバイト数が一致しない"
        );
    }
}

/// 所有版でも借用版と同じ検証が働き、拒否したバッチはエンコーダーの状態を変えない。
#[test]
fn append_batch_owned_is_validated_like_borrowed() {
    let mut encoder = new_encoder(EncoderOptions::default());

    // カラム数がスキーマと異なるバッチは、借用版と同じエラーで拒否される
    let wrong_count = ColumnBatch::new(vec![Column::int64(vec![1])]).expect("バッチは正しい");
    assert_eq!(
        encoder.append_batch_owned(wrong_count),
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

    // 正しいバッチは追加でき、`finish()` 済みのエンコーダーへの追加は拒否される
    encoder
        .append_batch_owned(one_row_batch())
        .expect("正しいバッチは追加できる");
    encoder.finish().expect("終了できる");
    let written = encoder.bytes_written();
    assert_eq!(
        encoder.append_batch_owned(one_row_batch()),
        Err(Error::Finished)
    );
    assert_eq!(
        encoder.bytes_written(),
        written,
        "拒否した操作でバイト列が生成されている"
    );
}
