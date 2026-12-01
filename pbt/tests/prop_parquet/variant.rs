//! `ake` の `parquet::variant` モジュールの Property-Based Testing。
//!
//! エンコードした Variant を Apache 公式の実装で読み戻し、エンコードする前の値と突き合わせる。

use std::cell::Cell as Counter;
use std::collections::BTreeSet;

use ake::parquet::variant::{self, Variant};
use parquet_variant::{Variant as Decoded, VariantMetadata};

/// 配列とオブジェクトを入れ子にする深さの上限。
///
/// 深さの上限そのもの (128) は単体テストで確かめる。ここでは値の組み合わせを広く試すため、
/// 浅く抑えて木の大きさを小さく保つ。
const MAX_SAMPLE_DEPTH: usize = 4;

/// 値の種類の重み (null・真偽値・整数・10 進数・浮動小数点数・文字列・配列・オブジェクト)。
///
/// 配列とオブジェクトを多めにして、入れ子とキーの辞書が十分に現れるようにしている。
const KIND_WEIGHTS: [u32; 8] = [1, 1, 3, 2, 1, 3, 3, 4];

/// 10 の累乗を返す。
fn pow10(exponent: u32) -> i128 {
    10i128.pow(exponent)
}

/// 整数を生成する。幅 (8 / 16 / 32 / 64 bit) が切り替わる境界を意図的に混ぜる。
fn sample_integer(ctx: &mut noprop::TestCaseContext) -> i64 {
    let boundaries = [
        0,
        i64::from(i8::MIN),
        i64::from(i8::MIN) - 1,
        i64::from(i8::MAX),
        i64::from(i8::MAX) + 1,
        i64::from(i16::MIN),
        i64::from(i16::MIN) - 1,
        i64::from(i16::MAX),
        i64::from(i16::MAX) + 1,
        i64::from(i32::MIN),
        i64::from(i32::MIN) - 1,
        i64::from(i32::MAX),
        i64::from(i32::MAX) + 1,
        i64::MIN,
        i64::MAX,
    ];
    noprop::sample_with_boundaries(
        ctx,
        &boundaries,
        noprop::Ratio::one_nth(2),
        noprop::sample_i64,
    )
}

/// 10 進数の、小数点を取り除いた整数を生成する。
///
/// 幅 (4 / 8 / 16 バイト) が切り替わる 9 桁・18 桁の境界と、表現できる上限の 38 桁を混ぜる。
fn sample_unscaled(ctx: &mut noprop::TestCaseContext) -> i128 {
    // 任意の桁数の値。上位と下位を別々に生成して 38 桁に収める
    let high = i128::from(noprop::sample_u64(ctx));
    let low = i128::from(noprop::sample_u64(ctx));
    let arbitrary = ((high << 64) | low).rem_euclid(pow10(38));
    let magnitude = noprop::sample_choice(
        ctx,
        &[
            0,
            1,
            pow10(9) - 1,
            pow10(9),
            pow10(18) - 1,
            pow10(18),
            pow10(38) - 1,
            arbitrary,
        ],
    );
    if noprop::sample_bool(ctx) {
        magnitude
    } else {
        -magnitude
    }
}

/// 文字列を生成する。短い形式と長い形式が切り替わる 63 バイトの境界を混ぜる。
///
/// 境界を正確に踏めるよう、境界の長さでは 1 文字 1 バイトの ASCII だけを使う。
fn sample_text(ctx: &mut noprop::TestCaseContext) -> String {
    match noprop::sample_usize_in(ctx, 0..=4) {
        0 => "a".repeat(63),
        1 => "a".repeat(64),
        2 => "a".repeat(noprop::sample_usize_in(ctx, 65..=400)),
        _ => {
            let len = noprop::sample_usize_in(ctx, 0..=12);
            noprop::sample_string(ctx, len)
        }
    }
}

/// オブジェクトのキーを、重複なく `count` 個生成する。
///
/// 短い文字列から選ぶことで、別のオブジェクトと同じキーが現れやすくする
/// (辞書がキーを共有することを確かめるため)。
fn sample_keys(ctx: &mut noprop::TestCaseContext, count: usize) -> Vec<String> {
    let mut keys = BTreeSet::new();
    let mut serial = 0usize;
    while keys.len() < count {
        let key = match noprop::sample_usize_in(ctx, 0..=3) {
            0 => noprop::sample_choice(ctx, &["", "a", "b", "id", "time", "値"]).to_string(),
            1 => {
                let len = noprop::sample_usize_in(ctx, 0..=3);
                noprop::sample_string(ctx, len)
            }
            // 必ず新しいキーになるよう、通し番号を使う
            _ => {
                serial += 1;
                format!("k{serial}")
            }
        };
        keys.insert(key);
    }
    // 生成した順序 (辞書順ではない) で使うため、並びをずらす
    let mut keys: Vec<String> = keys.into_iter().collect();
    let shift = noprop::sample_usize_in(ctx, 0..=keys.len().saturating_sub(1));
    keys.rotate_left(shift);
    keys
}

/// 配列またはオブジェクトの要素数を生成する。
///
/// 要素数を 1 バイトで書ける上限 (255) の前後は、木が大きくなりすぎないよう
/// 入れ子の最も浅い位置でだけ選ぶ。
fn sample_len(ctx: &mut noprop::TestCaseContext, depth: usize) -> usize {
    if depth == 0 && noprop::sample_ratio(ctx, noprop::Ratio::one_nth(8)) {
        noprop::sample_choice(ctx, &[255, 256, 300])
    } else {
        noprop::sample_usize_in(ctx, 0..=4)
    }
}

/// Variant の値を生成する。
///
/// `depth` は、この値を囲んでいる配列とオブジェクトの数である。
fn sample_variant(ctx: &mut noprop::TestCaseContext, depth: usize) -> Variant {
    let mut weights = KIND_WEIGHTS;
    if depth >= MAX_SAMPLE_DEPTH {
        // これ以上は入れ子にしない
        weights[6] = 0;
        weights[7] = 0;
    }
    match noprop::sample_weighted_index(ctx, &weights) {
        0 => Variant::Null,
        1 => Variant::Boolean(noprop::sample_bool(ctx)),
        2 => Variant::Integer(sample_integer(ctx)),
        3 => Variant::Decimal {
            unscaled: sample_unscaled(ctx),
            scale: noprop::sample_choice(ctx, &[0, 1, 2, 9, 18, 37, 38]),
        },
        4 => Variant::Double(noprop::sample_with_boundaries(
            ctx,
            &[f64::NAN, 0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY],
            noprop::Ratio::one_nth(4),
            |ctx| f64::from_bits(noprop::sample_u64(ctx)),
        )),
        5 => Variant::String(sample_text(ctx)),
        6 => {
            let len = sample_len(ctx, depth);
            // 要素数の多い配列は、要素を小さな値にして木を小さく保つ
            Variant::Array(
                (0..len)
                    .map(|_| {
                        if len > 4 {
                            Variant::Integer(sample_integer(ctx))
                        } else {
                            sample_variant(ctx, depth + 1)
                        }
                    })
                    .collect(),
            )
        }
        _ => {
            let len = sample_len(ctx, depth);
            let keys = sample_keys(ctx, len);
            Variant::Object(
                keys.into_iter()
                    .map(|key| {
                        let value = if len > 4 {
                            Variant::Integer(sample_integer(ctx))
                        } else {
                            sample_variant(ctx, depth + 1)
                        };
                        (key, value)
                    })
                    .collect(),
            )
        }
    }
}

/// 値に現れるすべてのキーを集める。
fn collect_keys(value: &Variant, keys: &mut BTreeSet<String>) {
    match value {
        Variant::Array(elements) => elements
            .iter()
            .for_each(|element| collect_keys(element, keys)),
        Variant::Object(fields) => {
            for (key, field) in fields {
                keys.insert(key.clone());
                collect_keys(field, keys);
            }
        }
        _ => {}
    }
}

/// 10 進数の精度を返す。絶対値の桁数 (0 は 1 桁) と、小数点以下の桁数の大きいほうである。
///
/// 対応する Parquet の DECIMAL 型は、小数点以下の桁数が精度を超えることを許さない。
fn precision(unscaled: i128, scale: u8) -> u32 {
    unscaled
        .unsigned_abs()
        .checked_ilog10()
        .map_or(1, |log| log + 1)
        .max(u32::from(scale))
}

/// 読み戻した値が、エンコードする前の値と一致することを確かめる。
///
/// 値だけでなく、選ばれた形式 (整数と 10 進数の幅、文字列の短い形式と長い形式) も確かめる。
fn assert_matches(expected: &Variant, actual: &Decoded<'_, '_>) {
    match (expected, actual) {
        (Variant::Null, Decoded::Null) => {}
        (Variant::Boolean(true), Decoded::BooleanTrue) => {}
        (Variant::Boolean(false), Decoded::BooleanFalse) => {}
        // 整数は、値が収まる最小の幅で書かれている
        (Variant::Integer(expected), Decoded::Int8(actual)) => {
            assert_eq!(*expected, i64::from(*actual));
        }
        (Variant::Integer(expected), Decoded::Int16(actual)) => {
            assert!(
                i8::try_from(*expected).is_err(),
                "8 bit に収まる整数が 16 bit で書かれた"
            );
            assert_eq!(*expected, i64::from(*actual));
        }
        (Variant::Integer(expected), Decoded::Int32(actual)) => {
            assert!(
                i16::try_from(*expected).is_err(),
                "16 bit に収まる整数が 32 bit で書かれた"
            );
            assert_eq!(*expected, i64::from(*actual));
        }
        (Variant::Integer(expected), Decoded::Int64(actual)) => {
            assert!(
                i32::try_from(*expected).is_err(),
                "32 bit に収まる整数が 64 bit で書かれた"
            );
            assert_eq!(expected, actual);
        }
        // 10 進数は、精度に応じた幅で書かれている
        (Variant::Decimal { unscaled, scale }, Decoded::Decimal4(actual)) => {
            assert!(precision(*unscaled, *scale) <= 9);
            assert_eq!(
                (*unscaled, *scale),
                (i128::from(actual.integer()), actual.scale())
            );
        }
        (Variant::Decimal { unscaled, scale }, Decoded::Decimal8(actual)) => {
            assert!((10..=18).contains(&precision(*unscaled, *scale)));
            assert_eq!(
                (*unscaled, *scale),
                (i128::from(actual.integer()), actual.scale())
            );
        }
        (Variant::Decimal { unscaled, scale }, Decoded::Decimal16(actual)) => {
            assert!((19..=38).contains(&precision(*unscaled, *scale)));
            assert_eq!((*unscaled, *scale), (actual.integer(), actual.scale()));
        }
        // NaN や符号付きゼロも区別できるよう、ビット列で比べる
        (Variant::Double(expected), Decoded::Double(actual)) => {
            assert_eq!(expected.to_bits(), actual.to_bits());
        }
        (Variant::String(expected), Decoded::ShortString(actual)) => {
            assert!(
                expected.len() <= 63,
                "63 バイトを超える文字列が短い形式で書かれた"
            );
            assert_eq!(expected, actual.as_str());
        }
        (Variant::String(expected), Decoded::String(actual)) => {
            assert!(
                expected.len() > 63,
                "63 バイト以下の文字列が長い形式で書かれた"
            );
            assert_eq!(expected, actual);
        }
        (Variant::Array(expected), Decoded::List(actual)) => {
            assert_eq!(expected.len(), actual.len());
            for (expected, actual) in expected.iter().zip(actual.iter()) {
                assert_matches(expected, &actual);
            }
        }
        (Variant::Object(expected), Decoded::Object(actual)) => {
            // フィールドはキーの辞書順に並んでいる
            let mut sorted: Vec<&(String, Variant)> = expected.iter().collect();
            sorted.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
            assert_eq!(sorted.len(), actual.len());
            for ((key, expected), (actual_key, actual)) in sorted.into_iter().zip(actual.iter()) {
                assert_eq!(key, actual_key);
                assert_matches(expected, &actual);
            }
        }
        (expected, actual) => panic!("値の種類が一致しない: {expected:?} と {actual:?}"),
    }
}

/// エンコードした Variant を公式の実装が読め、エンコードする前の値に戻る。
///
/// - メタデータと値が、公式の実装の完全な検証を通る
/// - 値と、選ばれた形式 (整数と 10 進数の幅、文字列の形式) が期待どおりである
/// - メタデータの辞書が、値に現れるすべてのキーを辞書順に重複なく並べたものである
#[test]
fn prop_encoded_variant_roundtrips_through_official_decoder() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let large_containers = Counter::new(0usize);
    let shared_keys = Counter::new(0usize);
    let empty_dictionaries = Counter::new(0usize);
    let nested = Counter::new(0usize);

    runner.run(512, |ctx| {
        let value = sample_variant(ctx, 0);
        let encoded = variant::encode(&value)?;

        let metadata = VariantMetadata::try_new(encoded.metadata())?;
        let mut keys = BTreeSet::new();
        collect_keys(&value, &mut keys);
        let dictionary: Vec<&str> = metadata.iter().collect();
        // BTreeSet<String> は、バイト列の辞書順に並ぶ
        let expected_dictionary: Vec<&str> = keys.iter().map(String::as_str).collect();
        assert_eq!(dictionary, expected_dictionary);
        assert!(metadata.is_sorted(), "辞書が整列済みと記録されていない");

        let decoded = Decoded::try_new(encoded.metadata(), encoded.value())?;
        assert_matches(&value, &decoded);

        // 到達の計数
        let mut key_uses = 0usize;
        let mut containers_over_255 = false;
        let mut depth_over_one = false;
        let mut stack = vec![(&value, 0usize)];
        while let Some((value, depth)) = stack.pop() {
            match value {
                Variant::Array(elements) => {
                    containers_over_255 |= elements.len() > 255;
                    depth_over_one |= depth >= 1;
                    stack.extend(elements.iter().map(|element| (element, depth + 1)));
                }
                Variant::Object(fields) => {
                    containers_over_255 |= fields.len() > 255;
                    depth_over_one |= depth >= 1;
                    key_uses += fields.len();
                    stack.extend(fields.iter().map(|(_, field)| (field, depth + 1)));
                }
                _ => {}
            }
        }
        if containers_over_255 {
            large_containers.set(large_containers.get() + 1);
        }
        if key_uses > keys.len() {
            shared_keys.set(shared_keys.get() + 1);
        }
        if keys.is_empty() {
            empty_dictionaries.set(empty_dictionaries.get() + 1);
        }
        if depth_over_one {
            nested.set(nested.get() + 1);
        }
        Ok(())
    })?;

    for (name, count) in [
        (
            "要素数が 255 を超える配列またはオブジェクト",
            &large_containers,
        ),
        ("複数のオブジェクトが同じキーを持つ値", &shared_keys),
        ("キーを持たない値", &empty_dictionaries),
        ("入れ子になった配列またはオブジェクト", &nested),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}
