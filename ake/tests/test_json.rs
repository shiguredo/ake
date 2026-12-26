//! `json` モジュールのエラーパスと境界を検証する単体テスト。
//!
//! 正しい JSON が同じ値の Variant になることと、行として取り込んだ値がカラムに正しく入る
//! ことは、Property-Based Testing で確かめている。

use ake::error::Error;
use ake::json::{self, JsonColumn, JsonMapping, JsonType, TimestampFormat};
use ake::parquet::column::Values;
use ake::parquet::schema::DataType;
use ake::parquet::variant::Variant;

/// 整数は、符号付き 64 bit の範囲では整数に、その外側では 38 桁まで 10 進数になる。
///
/// 浮動小数点数を経由すると丸められる 53 bit 超の整数も、原文のまま保たれる。
#[test]
fn integers_keep_their_exact_value() {
    let cases = [
        ("9007199254740993", Variant::Integer(9_007_199_254_740_993)),
        ("9223372036854775807", Variant::Integer(i64::MAX)),
        ("-9223372036854775808", Variant::Integer(i64::MIN)),
        (
            "9223372036854775808",
            Variant::Decimal {
                unscaled: i128::from(i64::MAX) + 1,
                scale: 0,
            },
        ),
        (
            "-9223372036854775809",
            Variant::Decimal {
                unscaled: i128::from(i64::MIN) - 1,
                scale: 0,
            },
        ),
        (
            "99999999999999999999999999999999999999",
            Variant::Decimal {
                unscaled: 10i128.pow(38) - 1,
                scale: 0,
            },
        ),
        (
            "-99999999999999999999999999999999999999",
            Variant::Decimal {
                unscaled: -(10i128.pow(38) - 1),
                scale: 0,
            },
        ),
        // 負のゼロは、整数としてはゼロと区別されない
        ("-0", Variant::Integer(0)),
    ];
    for (text, expected) in cases {
        assert_eq!(json::parse(text), Ok(expected), "入力: {text}");
    }
}

/// 保存できる範囲を超える数値は、丸めずに拒否される。
#[test]
fn numbers_out_of_range_are_rejected() {
    for text in [
        // 39 桁の整数
        "100000000000000000000000000000000000000",
        "-100000000000000000000000000000000000000",
        // 符号付き 128 bit にも収まらない整数
        "1000000000000000000000000000000000000000000000000",
        // 有限の浮動小数点数に収まらない値
        "1e400",
        "-1.5e309",
    ] {
        assert_eq!(
            json::parse(text),
            Err(Error::JsonNumberOutOfRange { position: 0 }),
            "入力: {text}"
        );
    }
    // 位置は、範囲を超えた数値の先頭を指す
    assert_eq!(
        json::parse(r#"{"a": [1, 1e400]}"#),
        Err(Error::JsonNumberOutOfRange { position: 10 })
    );
}

/// 同じキーを 2 つ以上持つオブジェクトは、どちらかを捨てずに拒否される。
#[test]
fn duplicate_keys_are_rejected() {
    assert_eq!(
        json::parse(r#"{"status": 200, "path": "/", "status": 404}"#),
        Err(Error::DuplicateJsonKey {
            position: 0,
            key: "status".to_string()
        })
    );
    // エスケープの書き方が違っても、同じ文字列のキーは重複である
    assert_eq!(
        json::parse(r#"[{"a": 1, "\u0061": 2}]"#),
        Err(Error::DuplicateJsonKey {
            position: 1,
            key: "a".to_string()
        })
    );
    // 別のオブジェクトが同じキーを持つことは、重複ではない
    json::parse(r#"[{"a": 1}, {"a": 2}]"#).expect("別のオブジェクトの同じキーは受け付けられる");
}

/// JSON として正しくないテキストと、深すぎる入れ子は拒否される。
#[test]
fn invalid_json_is_rejected() {
    for text in ["", "{", "[1,]", "nul", "01", "1 2", "\"\\x\"", "{\"a\" 1}"] {
        assert!(
            matches!(json::parse(text), Err(Error::InvalidJson { .. })),
            "入力: {text}"
        );
    }
    // 入れ子は 128 段まで受け付けられる
    let nested = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
    json::parse(&nested(128)).expect("128 段の入れ子は受け付けられる");
    assert!(matches!(
        json::parse(&nested(129)),
        Err(Error::InvalidJson { .. })
    ));
}

/// 型付きのカラムを 1 つだけ持つ対応を作る。
fn single_column(column: JsonColumn) -> JsonMapping {
    JsonMapping::new(vec![column], "payload").expect("カラム名は重複していない")
}

/// スキーマは、型付きのカラムが指定した順に並び、最後に VARIANT のカラムが並ぶ。
#[test]
fn schema_lists_typed_columns_before_the_payload() {
    let mapping = JsonMapping::new(
        vec![
            JsonColumn::new(
                "event_time",
                "time",
                JsonType::Timestamp(TimestampFormat::Rfc3339),
            ),
            JsonColumn::nullable("status", "status", JsonType::Int64),
        ],
        "payload",
    )
    .expect("カラム名は重複していない");
    let fields: Vec<(&str, DataType, bool)> = mapping
        .schema()
        .fields()
        .iter()
        .map(|field| (field.name(), field.data_type(), field.is_nullable()))
        .collect();
    assert_eq!(
        fields,
        [
            ("event_time", DataType::Timestamp, false),
            ("status", DataType::Int64, true),
            ("payload", DataType::Variant, false),
        ]
    );
}

/// カラム名が重複する対応は作れない。VARIANT のカラムの名前との重複も同じである。
#[test]
fn duplicate_column_names_are_rejected() {
    let column = || JsonColumn::new("value", "a", JsonType::Int64);
    assert!(matches!(
        JsonMapping::new(vec![column(), column()], "payload"),
        Err(Error::Parquet { .. })
    ));
    assert!(matches!(
        JsonMapping::new(vec![column()], "value"),
        Err(Error::Parquet { .. })
    ));
}

/// NULL を許容しないカラムでは、キーがない行も値が null の行もエラーになる。
/// NULL を許容するカラムでは、どちらも NULL になる。
#[test]
fn missing_values_follow_the_column_nullability() {
    let required = single_column(JsonColumn::new("status", "code", JsonType::Int64));
    for text in [r#"{}"#, r#"{"code": null}"#, r#"{"CODE": 200}"#] {
        assert_eq!(
            required.batch().push(text),
            Err(Error::JsonValueMissing {
                column: "status".to_string(),
                key: "code".to_string(),
            }),
            "入力: {text}"
        );
    }

    let nullable = single_column(JsonColumn::nullable("status", "code", JsonType::Int64));
    let mut batch = nullable.batch();
    batch.push(r#"{}"#).expect("キーがない行は NULL になる");
    batch
        .push(r#"{"code": null}"#)
        .expect("null の行は NULL になる");
    batch
        .push(r#"{"code": 200}"#)
        .expect("値のある行は取り込める");
    let batch = batch.finish();
    assert_eq!(
        batch.columns()[0].validity(),
        Some([false, false, true].as_slice())
    );
}

/// 値の種類がカラムのデータ型に合わない行は、NULL を許容するカラムでもエラーになる。
#[test]
fn type_mismatch_is_rejected_even_for_nullable_columns() {
    let cases = [
        (JsonType::Boolean, r#"{"v": 1}"#),
        (JsonType::Boolean, r#"{"v": "true"}"#),
        // 整数のカラムは、小数点や指数を含む数値を受け付けない
        (JsonType::Int64, r#"{"v": 1.0}"#),
        (JsonType::Int64, r#"{"v": 1e2}"#),
        (JsonType::Int64, r#"{"v": "1"}"#),
        (JsonType::Float64, r#"{"v": "1.5"}"#),
        (JsonType::Float64, r#"{"v": true}"#),
        (JsonType::String, r#"{"v": 1}"#),
        (JsonType::String, r#"{"v": ["a"]}"#),
        // 時刻は、指定した表記に対応する種類の値だけを受け付ける
        (
            JsonType::Timestamp(TimestampFormat::Rfc3339),
            r#"{"v": 1764547200}"#,
        ),
        (
            JsonType::Timestamp(TimestampFormat::UnixSeconds),
            r#"{"v": "2026-12-01T00:00:00Z"}"#,
        ),
        (
            JsonType::Timestamp(TimestampFormat::UnixMillis),
            r#"{"v": "1764547200123"}"#,
        ),
        (
            JsonType::Timestamp(TimestampFormat::UnixMillis),
            r#"{"v": {}}"#,
        ),
    ];
    for (json_type, text) in cases {
        for column in [
            JsonColumn::new("value", "v", json_type),
            JsonColumn::nullable("value", "v", json_type),
        ] {
            assert_eq!(
                single_column(column).batch().push(text),
                Err(Error::JsonTypeMismatch {
                    column: "value".to_string(),
                    position: 6,
                }),
                "データ型: {json_type:?}、入力: {text}"
            );
        }
    }
}

/// 型付きのカラムへ写す数値が、カラムのデータ型の範囲を超えている行は拒否される。
///
/// VARIANT のカラムには 64 bit を超える整数も入るが、型付きのカラムでは丸めずに拒否する。
#[test]
fn typed_numbers_out_of_range_are_rejected() {
    let cases = [
        (JsonType::Int64, r#"{"v": 9223372036854775808}"#),
        (JsonType::Int64, r#"{"v": -9223372036854775809}"#),
        // 整数として書かれた値でも、有限の浮動小数点数に収まらなければ拒否する
        (
            JsonType::Float64,
            &format!(r#"{{"v": 1{}}}"#, "0".repeat(400)),
        ),
    ];
    for (json_type, text) in cases {
        // 400 桁の整数は、Variant へ変換する段階で先に拒否される。位置は同じである
        assert_eq!(
            single_column(JsonColumn::new("value", "v", json_type))
                .batch()
                .push(text),
            Err(Error::JsonNumberOutOfRange { position: 6 }),
            "データ型: {json_type:?}"
        );
    }
}

/// 時刻として解釈できない値は拒否される。
#[test]
fn invalid_timestamps_are_rejected() {
    let cases = [
        (TimestampFormat::Rfc3339, r#"{"v": "2026-12-01 00:00:00"}"#),
        (TimestampFormat::Rfc3339, r#"{"v": "2026-02-30T00:00:00Z"}"#),
        (TimestampFormat::Rfc3339, r#"{"v": ""}"#),
        // マイクロ秒にすると符号付き 64 bit に収まらない
        (TimestampFormat::UnixSeconds, r#"{"v": 9223372036855}"#),
        (TimestampFormat::UnixMillis, r#"{"v": 1e16}"#),
    ];
    for (format, text) in cases {
        assert_eq!(
            single_column(JsonColumn::new("at", "v", JsonType::Timestamp(format)))
                .batch()
                .push(text),
            Err(Error::InvalidJsonTimestamp {
                column: "at".to_string(),
                position: 6,
            }),
            "表記: {format:?}、入力: {text}"
        );
    }
}

/// 型付きのカラムがある場合、オブジェクトではないテキストは拒否される。
/// 型付きのカラムがなければ、どの種類の値も取り込める。
#[test]
fn non_object_is_rejected_only_when_columns_are_mapped() {
    let mapped = single_column(JsonColumn::nullable("value", "v", JsonType::Int64));
    for text in ["[1]", "1", r#""text""#, "null", " true"] {
        assert!(
            matches!(mapped.batch().push(text), Err(Error::JsonNotObject { .. })),
            "入力: {text}"
        );
    }

    let unmapped = JsonMapping::new(Vec::new(), "payload").expect("カラム名は重複していない");
    let mut batch = unmapped.batch();
    for text in ["[1]", "1", r#""text""#, "null", "true", "{}"] {
        batch.push(text).expect("どの種類の値も取り込める");
    }
    assert_eq!(batch.finish().num_rows(), 6);
}

/// エラーになった行はバッチに残らず、その前後の行は取り込まれる。
///
/// 複数のカラムのうち後ろのカラムで失敗しても、前のカラムにだけ値が入ることはない。
#[test]
fn rejected_row_leaves_the_batch_unchanged() {
    let mapping = JsonMapping::new(
        vec![
            JsonColumn::new("name", "name", JsonType::String),
            JsonColumn::new("count", "count", JsonType::Int64),
        ],
        "payload",
    )
    .expect("カラム名は重複していない");
    let mut batch = mapping.batch();
    batch
        .push(r#"{"name": "a", "count": 1}"#)
        .expect("正しい行は取り込める");
    for text in [
        // 後ろのカラムで失敗する
        r#"{"name": "b", "count": "many"}"#,
        r#"{"name": "b"}"#,
        // JSON として正しくない
        r#"{"name": "b", "count": 2"#,
        // キーが重複している
        r#"{"name": "b", "count": 2, "count": 3}"#,
    ] {
        batch.push(text).expect_err("正しくない行は拒否される");
        assert_eq!(batch.num_rows(), 1, "入力: {text}");
    }
    batch
        .push(r#"{"name": "c", "count": 3}"#)
        .expect("エラーの後も続けて取り込める");

    let batch = batch.finish();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(
        batch.columns()[0].values(),
        &Values::String(vec!["a".to_string(), "c".to_string()])
    );
    assert_eq!(batch.columns()[1].values(), &Values::Int64(vec![1, 3]));
}
