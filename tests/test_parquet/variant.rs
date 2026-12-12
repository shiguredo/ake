//! `variant` モジュールのエラーパスと境界を検証する単体テスト。
//!
//! エンコード結果が正しく読み戻せることは、Property-Based Testing で確かめている。

use ake::parquet::error::Error;
use ake::parquet::variant::{self, MAX_DEPTH, Variant};

/// 配列を `depth` 段入れ子にした値を作る。最も内側は null である。
fn nested_arrays(depth: usize) -> Variant {
    let mut value = Variant::Null;
    for _ in 0..depth {
        value = Variant::Array(vec![value]);
    }
    value
}

/// オブジェクトを `depth` 段入れ子にした値を作る。最も内側は null である。
fn nested_objects(depth: usize) -> Variant {
    let mut value = Variant::Null;
    for _ in 0..depth {
        value = Variant::Object(vec![("k".to_string(), value)]);
    }
    value
}

/// 同じキーを 2 つ以上持つオブジェクトは、入れ子の内側にあっても拒否される。
#[test]
fn duplicate_keys_are_rejected() {
    let duplicated = Variant::Object(vec![
        ("status".to_string(), Variant::Integer(200)),
        ("path".to_string(), Variant::Null),
        ("status".to_string(), Variant::Integer(404)),
    ]);
    assert_eq!(
        variant::encode(&duplicated),
        Err(Error::DuplicateVariantKey {
            key: "status".to_string()
        })
    );

    // 別のオブジェクトが同じキーを持つことは、重複ではない
    let shared = Variant::Array(vec![
        Variant::Object(vec![("status".to_string(), Variant::Integer(200))]),
        Variant::Object(vec![("status".to_string(), Variant::Integer(404))]),
    ]);
    variant::encode(&shared).expect("別のオブジェクトの同じキーは受け付けられる");

    let inner = Variant::Array(vec![Variant::Object(vec![(
        "outer".to_string(),
        duplicated,
    )])]);
    assert_eq!(
        variant::encode(&inner),
        Err(Error::DuplicateVariantKey {
            key: "status".to_string()
        })
    );
}

/// 入れ子は上限の深さまで受け付けられ、1 段でも超えると拒否される。
#[test]
fn nesting_deeper_than_limit_is_rejected() {
    variant::encode(&nested_arrays(MAX_DEPTH)).expect("上限の深さの配列は受け付けられる");
    variant::encode(&nested_objects(MAX_DEPTH)).expect("上限の深さのオブジェクトは受け付けられる");
    for value in [nested_arrays(MAX_DEPTH + 1), nested_objects(MAX_DEPTH + 1)] {
        assert_eq!(
            variant::encode(&value),
            Err(Error::VariantTooDeep { limit: MAX_DEPTH })
        );
    }
}

/// 10 進数は、小数点以下 38 桁・全体 38 桁まで受け付けられ、それを超えると拒否される。
#[test]
fn decimal_out_of_range_is_rejected() {
    let max = 10i128.pow(38) - 1;
    for unscaled in [max, -max] {
        variant::encode(&Variant::Decimal {
            unscaled,
            scale: 38,
        })
        .expect("38 桁の 10 進数は受け付けられる");
    }
    for (unscaled, scale) in [
        (max + 1, 0),
        (-max - 1, 0),
        (i128::MIN, 0),
        (1, 39),
        (0, 255),
    ] {
        assert_eq!(
            variant::encode(&Variant::Decimal { unscaled, scale }),
            Err(Error::VariantDecimalOutOfRange { scale }),
            "unscaled={unscaled}, scale={scale}"
        );
    }
}

/// エンコードした値を読み戻せる。
#[test]
fn encoded_values_are_decoded() {
    let long = "x".repeat(70);
    let value = Variant::Object(vec![
        ("a".to_string(), Variant::Integer(-7)),
        (
            "b".to_string(),
            Variant::Array(vec![
                Variant::String(long.clone()),
                Variant::Boolean(true),
                Variant::Null,
            ]),
        ),
        (
            "c".to_string(),
            Variant::Decimal {
                unscaled: -12345,
                scale: 2,
            },
        ),
        ("d".to_string(), Variant::Double(1.5)),
        ("e".to_string(), Variant::String("short".to_string())),
    ]);
    let encoded = variant::encode(&value).expect("エンコードできる");
    assert_eq!(
        variant::decode(encoded.metadata(), encoded.value()),
        Ok(value.clone())
    );
    assert_eq!(
        variant::to_json(&value),
        format!(r#"{{"a":-7,"b":["{long}",true,null],"c":-123.45,"d":1.5,"e":"short"}}"#)
    );
}

/// JSON の文字列は、必要な文字をエスケープして書く。
#[test]
fn strings_are_escaped_in_json() {
    assert_eq!(
        variant::to_json(&Variant::String("a\"b\\c\n\t\u{1}".to_string())),
        r#""a\"b\\c\n\t\u0001""#
    );
}

/// 壊れたバイト列は、値を読めないエラーになる。
#[test]
fn malformed_bytes_are_rejected() {
    let encoded = variant::encode(&Variant::Integer(1)).expect("エンコードできる");
    assert!(variant::decode(&[], &[]).is_err());
    assert!(variant::decode(encoded.metadata(), &encoded.value()[..1]).is_err());
}
