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

/// 整列済みの辞書のメタデータを作る。offset は 1 バイトで書く。
fn metadata_of(keys: &[&str]) -> Vec<u8> {
    let mut metadata = vec![
        // header: version=1、sorted_strings=1、offset_size_minus_one=0 (offset は 1 バイト)
        0x11,
        keys.len() as u8,
    ];
    let mut offset = 0u8;
    metadata.push(offset);
    for key in keys {
        offset += key.len() as u8;
        metadata.push(offset);
    }
    for key in keys {
        metadata.extend_from_slice(key.as_bytes());
    }
    metadata
}

/// フィールド ID と offset と本体のバイト列から、オブジェクトの値を作る。
///
/// 要素数は 255 以下、フィールド ID と offset は 1 バイトである。
fn object_value(field_ids: &[u8], offsets: &[u8], body: &[u8]) -> Vec<u8> {
    let mut value = vec![
        // value_metadata: basic_type=2 (object)、is_large=0、field_id_size=1、offset_size=1
        0x02,
        field_ids.len() as u8,
    ];
    value.extend_from_slice(field_ids);
    value.extend_from_slice(offsets);
    value.extend_from_slice(body);
    value
}

/// offset と本体のバイト列から、配列の値を作る。
///
/// 要素数は 255 以下、offset は 1 バイトである。
fn array_value(offsets: &[u8], body: &[u8]) -> Vec<u8> {
    let mut value = vec![
        // value_metadata: basic_type=3 (array)、is_large=0、offset_size=1
        0x03,
        (offsets.len() - 1) as u8,
    ];
    value.extend_from_slice(offsets);
    value.extend_from_slice(body);
    value
}

/// 壊れた Variant のバイト列を表すエラーを作る。
fn invalid(reason: &'static str) -> Error {
    Error::InvalidFile { reason }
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

/// オブジェクトの field_offset は単調に増加しなくてよい。
///
/// 根拠: Apache Parquet Format の VariantEncoding.md "Object field ID order and uniqueness"。
/// オブジェクトの field_id と field_offset はフィールド名の辞書順に並ぶが、値そのものは
/// 任意の順序で置けるため、field_offset は昇順にならない。
#[test]
fn object_offsets_may_not_be_monotonic() {
    let metadata = metadata_of(&["a", "b"]);
    // フィールド "a" の値 (null) を後ろに、フィールド "b" の値 (true) を前に置く。
    // offset は "a" が 1、"b" が 0 となり、単調に増加しない
    let value = object_value(&[0, 1], &[1, 0, 2], &[0x04, 0x00]);
    assert_eq!(
        variant::decode(&metadata, &value),
        Ok(Variant::Object(vec![
            ("a".to_string(), Variant::Null),
            ("b".to_string(), Variant::Boolean(true)),
        ]))
    );

    // 値の長さが異なっても、offset から値の終わりまでを個別に読める。
    // 本体の並びは "b" (true)、"c" (1 バイトの文字列 "x")、"a" (null) であり、
    // offset は "a" が 3、"b" が 0、"c" が 1 になる
    let metadata = metadata_of(&["a", "b", "c"]);
    let value = object_value(&[0, 1, 2], &[3, 0, 1, 4], &[0x04, 0x05, b'x', 0x00]);
    assert_eq!(
        variant::decode(&metadata, &value),
        Ok(Variant::Object(vec![
            ("a".to_string(), Variant::Null),
            ("b".to_string(), Variant::Boolean(true)),
            ("c".to_string(), Variant::String("x".to_string())),
        ]))
    );

    // 入れ子のオブジェクトでも、非単調な offset を読める。
    // 外側の "x" の値が、内側の非単調なオブジェクトである
    let metadata = metadata_of(&["a", "b", "x"]);
    let inner = object_value(&[0, 1], &[1, 0, 2], &[0x04, 0x00]);
    let value = object_value(&[2], &[0, inner.len() as u8], &inner);
    assert_eq!(
        variant::decode(&metadata, &value),
        Ok(Variant::Object(vec![(
            "x".to_string(),
            Variant::Object(vec![
                ("a".to_string(), Variant::Null),
                ("b".to_string(), Variant::Boolean(true)),
            ]),
        )]))
    );
}

/// オブジェクトの offset が値の並びの範囲を外れる、または値の範囲が重なる場合は拒否する。
#[test]
fn invalid_object_offsets_are_rejected() {
    let metadata = metadata_of(&["a", "b"]);
    let expected = invalid("invalid variant object offsets");

    // 値の並び (2 バイト) を超える位置を指す offset
    assert_eq!(
        variant::decode(&metadata, &object_value(&[0, 1], &[0, 3, 2], &[0x00, 0x00])),
        Err(expected.clone())
    );
    // 最後の offset が値の並びの長さと一致しない
    assert_eq!(
        variant::decode(&metadata, &object_value(&[0, 1], &[0, 0, 1], &[0x00, 0x00])),
        Err(expected.clone())
    );
    // 2 つの値が同じ位置から始まり、範囲が重なる
    assert_eq!(
        variant::decode(&metadata, &object_value(&[0, 1], &[0, 0, 2], &[0x00, 0x00])),
        Err(expected.clone())
    );
    // 1 つ目の値 (2 バイトの文字列 "\0") の途中から 2 つ目の値が始まり、範囲が重なる
    assert_eq!(
        variant::decode(&metadata, &object_value(&[0, 1], &[0, 1, 2], &[0x05, 0x00])),
        Err(expected.clone())
    );
    // 値の並びに隙間がある
    assert_eq!(
        variant::decode(
            &metadata,
            &object_value(&[0, 1], &[0, 2, 3], &[0x00, 0x00, 0x00])
        ),
        Err(expected.clone())
    );
    // 空のオブジェクトに値の並びがある
    assert_eq!(
        variant::decode(&metadata, &[0x02, 0x00, 0x01, 0x00]),
        Err(expected)
    );
}

/// 辞書の offset は単調に増加しなければならない。
#[test]
fn dictionary_offsets_must_be_monotonic() {
    // 辞書 ["a", "b"] の offset を [1, 0, 2] にして、後ろから前に戻す。
    // 最後の offset はデータの長さと一致するが、単調ではない
    let metadata = vec![0x11, 0x02, 0x01, 0x00, 0x02, b'a', b'b'];
    assert_eq!(
        variant::decode(&metadata, &[0x00]),
        Err(invalid("invalid variant dictionary offsets"))
    );
}

/// 配列の offset は単調に増加し、先頭の要素の offset は 0 でなければならない。
#[test]
fn array_offsets_must_be_monotonic() {
    // 空の辞書と、offset を [0, 2, 1] にした 2 要素の配列。
    // 最後の offset は本体 (1 バイト) の長さと一致するが、途中で前に戻る
    let metadata = metadata_of(&[]);
    let value = array_value(&[0, 2, 1], &[0x00]);
    assert_eq!(
        variant::decode(&metadata, &value),
        Err(invalid("invalid variant container offsets"))
    );

    // 単調ではあるが、先頭の要素が本体の先頭から始まらない
    let value = array_value(&[1, 2], &[0x00, 0x00]);
    assert_eq!(
        variant::decode(&metadata, &value),
        Err(invalid("invalid variant container offsets"))
    );
}
