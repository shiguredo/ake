//! VARIANT の Shredding の往復を検証する単体テスト。
//!
//! 根拠: Apache Parquet Format の VariantShredding.md "Value Shredding" / "Objects"。
//! 仕様の表にある値の組み合わせを、そのまま入力にしている。
//!
//! 書き出したファイルの形が仕様どおりであることは、同じスキーマで読み戻せることに加えて、
//! Footer に残る Shredding の定義でも確かめている。

use ake::parquet::column::{Column, ColumnBatch, Values, VariantValue};
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::reader::{ParquetReader, read_footer};
use ake::parquet::schema::{DataType, Field, Schema, VariantShreddedField, VariantShredding};
use ake::parquet::variant::{self, Variant};

/// フィールドの並びから、Shredding の定義を作る。
fn define(fields: &[(&str, DataType)]) -> VariantShredding {
    VariantShredding::new(
        fields
            .iter()
            .map(|(name, data_type)| VariantShreddedField::new(*name, *data_type))
            .collect(),
    )
    .expect("Shredding の定義は正しい")
}

/// 仕様の例に合わせた、`event_type` (文字列) と `event_ts` (整数) の Shredding である。
fn event_shredding() -> VariantShredding {
    define(&[
        ("event_type", DataType::String),
        ("event_ts", DataType::Int64),
    ])
}

/// JSON のテキストを Variant の値にする。
fn json(text: &str) -> Variant {
    ake::json::parse(text).expect("テストの入力は正しい JSON である")
}

/// 2 つの Variant が同じ値であることを、エンコードしたバイト列で確かめる。
///
/// オブジェクトのキーの並びは値の同一性に影響しないため、正規化した表現で比べる。
fn assert_same(expected: &Variant, actual: &Variant, message: &str) {
    let expected = variant::encode(expected).expect("期待する値をエンコードできる");
    let actual = variant::encode(actual).expect("実際の値をエンコードできる");
    assert_eq!(
        actual.metadata(),
        expected.metadata(),
        "{message}: metadata"
    );
    assert_eq!(actual.value(), expected.value(), "{message}: value");
}

/// VARIANT のカラム 1 つを持つファイルを書き、そのバイト列を返す。
///
/// `values` の要素が `None` の行は NULL として書く。NULL を含む場合は、カラムを
/// NULL を許容するものにする。
fn write_file(shredding: Option<&VariantShredding>, values: &[Option<Variant>]) -> Vec<u8> {
    let nullable = values.iter().any(Option::is_none);
    let mut field = if nullable {
        Field::nullable("event", DataType::Variant)
    } else {
        Field::new("event", DataType::Variant)
    };
    if let Some(shredding) = shredding {
        field = field
            .with_variant_shredding(shredding.clone())
            .expect("VARIANT のカラムに Shredding を指定できる");
    }
    let schema = Schema::new(vec![field]).expect("スキーマは正しい");
    let encoded: Vec<VariantValue> = values
        .iter()
        .map(|value| match value {
            // NULL の行の値は保存されないため、内容は問われない
            None => VariantValue::from_encoded(Vec::new(), Vec::new()),
            Some(value) => match shredding {
                Some(shredding) => variant::encode_shredded(value, shredding),
                None => variant::encode(value),
            }
            .expect("Variant をエンコードできる"),
        })
        .collect();
    let column = Column::variant(encoded);
    let column = if nullable {
        column
            .with_validity(values.iter().map(Option::is_some).collect())
            .expect("有効フラグは値の個数と一致する")
    } else {
        column
    };
    let batch = ColumnBatch::new(vec![column]).expect("バッチは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    encoder.append_batch(&batch).expect("バッチを追加できる");
    encoder.finish().expect("エンコーダーを終了できる");
    encoder.drain()
}

/// 書き出したファイルを読み戻し、行ごとの Variant の値を返す。
///
/// NULL の行は `None` になる。
fn read_values(bytes: &[u8], rows: usize) -> Vec<Option<Variant>> {
    let reader = ParquetReader::new(bytes).expect("書き出したファイルを読み戻せる");
    let batch = reader
        .read_row_group(0, rows)
        .expect("ローグループを読める");
    let column = batch
        .columns()
        .first()
        .expect("VARIANT のカラムが 1 つある");
    let Values::Variant(values) = column.values() else {
        panic!("VARIANT のカラムとして読み戻せる");
    };
    let validity = column.validity();
    values
        .iter()
        .enumerate()
        .map(|(row, value)| {
            if validity.is_some_and(|validity| !validity[row]) {
                return None;
            }
            Some(variant::decode(value.metadata(), value.value()).expect("Variant を復号できる"))
        })
        .collect()
}

/// 仕様の表にあるオブジェクトの Shredding の例を、書き出して読み戻すと元の値になる。
///
/// 行は仕様の表の並びに合わせている。仕様の `event_ts` は時刻であるが、Ake は時刻を
/// Variant の値として持たないため、ここでは整数のフィールドとして確かめている。
#[test]
fn object_shredding_round_trips_the_specification_examples() {
    let values = [
        // すべてのフィールドを Shredding したオブジェクト
        Some(json(r#"{"event_type":"noop","event_ts":1729794114937}"#)),
        // 一部のフィールドだけを Shredding したオブジェクト
        Some(json(
            r#"{"event_type":"login","event_ts":1729794146402,"email":"user@example.com"}"#,
        )),
        // Shredding したフィールドを 1 つも持たないオブジェクト
        Some(json(r#"{"error_msg":"malformed: unexpected token"}"#)),
        // オブジェクトではない値
        Some(json(r#""malformed: not an object""#)),
        // Shredding したフィールドを 1 つだけ持つオブジェクト
        Some(json(r#"{"event_ts":1729794240241,"click":"_button"}"#)),
        // フィールドは存在するが、値が null である
        Some(json(r#"{"event_type":null,"event_ts":1729794954163}"#)),
        // フィールドは存在するが、Shredding した型と違う型である
        Some(json(r#"{"event_type":"noop","event_ts":"2024-10-24"}"#)),
        // フィールドを持たないオブジェクト
        Some(json(r#"{}"#)),
        // null
        Some(Variant::Null),
        // グループが NULL の行
        None,
    ];
    let bytes = write_file(Some(&event_shredding()), &values);
    let decoded = read_values(&bytes, values.len());
    for (row, (input, output)) in values.iter().zip(&decoded).enumerate() {
        match (input, output) {
            (None, None) => {}
            (Some(input), Some(output)) => assert_same(
                input,
                output,
                &format!("Shredding した値を書き戻すと元の値になる: row={row}"),
            ),
            _ => panic!("Shredding した値を書き戻すと NULL の有無も同じになる: row={row}"),
        }
    }
}

/// Shredding を指定しない VARIANT は、これまでどおり `metadata` と `value` だけで読み書きできる。
#[test]
fn unshredded_variant_round_trips() {
    let values = [
        Some(json(r#"{"event_type":"noop","event_ts":1729794114937}"#)),
        Some(json(r#"{"event_type":"login","email":"user@example.com"}"#)),
        Some(Variant::Null),
        None,
    ];
    let bytes = write_file(None, &values);
    let decoded = read_values(&bytes, values.len());
    for (row, (input, output)) in values.iter().zip(&decoded).enumerate() {
        match (input, output) {
            (None, None) => {}
            (Some(input), Some(output)) => assert_same(
                input,
                output,
                &format!("Shredding しない値を書き戻すと元の値になる: row={row}"),
            ),
            _ => panic!("Shredding しない値を書き戻すと NULL の有無も同じになる: row={row}"),
        }
    }
}

/// 型ごとの Shredding が、対応する Variant の値だけを `typed_value` へ切り出す。
///
/// 整数と浮動小数点数は別の型として扱う。`number` の Shredding は浮動小数点数のため、
/// 整数の値は Shredding されず、`value` に Variant として残る。どちらの行も読み戻すと
/// 元の値になる。
#[test]
fn each_type_is_shredded_by_its_own_variant_type() {
    let shredding = define(&[
        ("flag", DataType::Boolean),
        ("count", DataType::Int64),
        ("ratio", DataType::Float64),
        ("name", DataType::String),
    ]);
    let values = [
        Some(json(r#"{"flag":true,"count":12,"ratio":0.5,"name":"a"}"#)),
        // 整数は浮動小数点数の `typed_value` では表現しないため、`value` に残る
        Some(json(r#"{"flag":false,"count":-1,"ratio":2,"name":""}"#)),
        // 型がすべて違うため、すべて `value` に Variant として残る
        Some(json(
            r#"{"flag":"true","count":"12","ratio":false,"name":1}"#,
        )),
        // 一部のフィールドだけを持つ
        Some(json(r#"{"ratio":1.5}"#)),
    ];
    let bytes = write_file(Some(&shredding), &values);
    let decoded = read_values(&bytes, values.len());
    for (row, (input, output)) in values.iter().zip(&decoded).enumerate() {
        assert_same(
            input.as_ref().expect("NULL ではない"),
            output.as_ref().expect("NULL ではない"),
            &format!("型ごとの Shredding を書き戻すと元の値になる: row={row}"),
        );
    }
}

/// 単一のプリミティブのフィールドだけを Shredding しても、往復できる。
///
/// 仕様の "Value Shredding" の例 (long の `typed_value` を 1 つだけ持つ) に合わせている。
#[test]
fn single_primitive_field_round_trips() {
    let shredding = define(&[("measurement", DataType::Int64)]);
    let values = [
        // 34 は `typed_value` に書かれる
        Some(json(r#"{"measurement":34}"#)),
        // null は `value` に Variant の null として書かれる
        Some(json(r#"{"measurement":null}"#)),
        // 文字列は型が違うため `value` に Variant として書かれる
        Some(json(r#"{"measurement":"n/a"}"#)),
        // 100 は `typed_value` に書かれる
        Some(json(r#"{"measurement":100}"#)),
        // フィールドがない
        Some(json(r#"{"other":1}"#)),
    ];
    let bytes = write_file(Some(&shredding), &values);
    let decoded = read_values(&bytes, values.len());
    for (row, (input, output)) in values.iter().zip(&decoded).enumerate() {
        assert_same(
            input.as_ref().expect("NULL ではない"),
            output.as_ref().expect("NULL ではない"),
            &format!("単一のフィールドの Shredding を書き戻すと元の値になる: row={row}"),
        );
    }
}

/// Footer に、Shredding の定義が残る。
///
/// 同じテーブルのファイルが同じ定義を持つことを、書き直すときに確かめられるようにする。
#[test]
fn footer_records_the_shredding_definition() {
    let shredding = event_shredding();
    let values = [Some(json(r#"{"event_type":"noop","event_ts":1}"#))];
    let bytes = write_file(Some(&shredding), &values);
    let footer = read_footer(&bytes, bytes.len() as u64, usize::MAX).expect("Footer を読める");
    let field = footer
        .schema()
        .fields()
        .first()
        .expect("VARIANT のカラムが 1 つある");
    assert_eq!(
        field.variant_shredding(),
        Some(&shredding),
        "Footer のスキーマに Shredding の定義が残る",
    );
    // Shredding しないファイルには定義がない
    let bytes = write_file(None, &values);
    let footer = read_footer(&bytes, bytes.len() as u64, usize::MAX).expect("Footer を読める");
    assert_eq!(
        footer.schema().fields()[0].variant_shredding(),
        None,
        "Shredding しないファイルには定義がない",
    );
}

/// 同じ値でも、Shredding の定義を変えると読み戻した値は変わらない。
///
/// 仕様は、ファイルごとに Shredding の定義が違ってよいとしている。
#[test]
fn different_shredding_definitions_keep_the_same_values() {
    let values = [Some(json(
        r#"{"a":1,"b":"x","c":true,"d":{"e":[1,2]},"f":null}"#,
    ))];
    for shredding in [
        define(&[("a", DataType::Int64), ("b", DataType::String)]),
        define(&[("c", DataType::Boolean), ("d", DataType::String)]),
        define(&[("f", DataType::String)]),
    ] {
        let bytes = write_file(Some(&shredding), &values);
        let decoded = read_values(&bytes, values.len());
        assert_same(
            values[0].as_ref().expect("NULL ではない"),
            decoded[0].as_ref().expect("NULL ではない"),
            &format!(
                "Shredding の定義が違っても元の値に戻る: fields={:?}",
                shredding
                    .fields()
                    .iter()
                    .map(|field| field.name())
                    .collect::<Vec<_>>(),
            ),
        );
    }
}

/// Shredding の定義に合わない値は、バッチの追加の時点で拒否される。
///
/// 書き出すときまで気づかないと、追加した行を失ってしまう。
#[test]
fn values_that_do_not_match_the_shredding_are_rejected() {
    let shredding = event_shredding();
    let field = Field::new("event", DataType::Variant)
        .with_variant_shredding(shredding)
        .expect("VARIANT のカラムに Shredding を指定できる");
    let schema = Schema::new(vec![field]).expect("スキーマは正しい");
    // Shredding しない値は、Shredding するカラムへ渡せない
    let value = variant::encode(&json(r#"{"event_type":"noop"}"#)).expect("エンコードできる");
    let batch = ColumnBatch::new(vec![Column::variant(vec![value])]).expect("バッチは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    let error = encoder
        .append_batch(&batch)
        .expect_err("Shredding の定義に合わない値は拒否される");
    assert_eq!(
        error,
        ake::parquet::error::Error::VariantShreddingMismatch {
            expected: 2,
            actual: 0,
        },
        "Shredding したフィールドの数の違いを報告する",
    );
}

/// 1 バイトを書き換えた Shredding されたファイルを読んでも、パニックしない。
///
/// 入力は信頼できないものとして扱うため、壊れたファイルはエラーにするか、読めたとしても
/// 値が変わるだけに留める。
#[test]
fn corrupted_shredded_files_never_panic() {
    let values = [Some(json(
        r#"{"event_type":"noop","event_ts":1729794114937,"other":[1,"x",null],"nested":{"ok":false,"n":2}}"#,
    ))];
    let file = write_file(Some(&event_shredding()), &values);
    for position in 0..file.len() {
        for value in [
            0x00,
            0x01,
            0x7F,
            0x80,
            0xFF,
            file[position] ^ 0x01,
            file[position] ^ 0x10,
        ] {
            let mut broken = file.clone();
            broken[position] = value;
            // エラーになるか、読めたとしても値が変わるだけであり、パニックしない
            if let Ok(reader) = ParquetReader::new(&broken) {
                let _ = reader.read_row_group(0, 16);
            }
        }
    }
}
