//! `ake` の `json` モジュールの Property-Based Testing。
//!
//! Variant の値を JSON のテキストに書き出し、それを変換した結果が元の値に戻ることを確かめる。
//! また、JSON のテキストを行として取り込んだバッチが、期待するカラムの値を持つことを確かめる。

use std::cell::Cell as Counter;
use std::collections::BTreeSet;
use std::fmt::Write as _;

use ake::json::{self, JsonColumn, JsonMapping, JsonType, TimestampFormat};
use ake::parquet::variant::{self, Variant};
use ake::timestamp;
use pbt::parquet_reader::{self, Cell};

/// 配列とオブジェクトを入れ子にする深さの上限。
///
/// 深さの上限そのもの (128) は単体テストで確かめる。
const MAX_SAMPLE_DEPTH: usize = 4;

/// 値の種類の重み (null・真偽値・整数・64 bit を超える整数・浮動小数点数・文字列・配列・
/// オブジェクト)。
const KIND_WEIGHTS: [u32; 8] = [1, 1, 3, 2, 2, 3, 3, 4];

/// JSON のテキストから得られる形の Variant の値を生成する。
///
/// 10 進数は、符号付き 64 bit に収まらない整数 (小数点以下の桁数が 0) だけを生成する。
/// 浮動小数点数は有限の値だけを生成する。
fn sample_variant(ctx: &mut noprop::TestCaseContext, depth: usize) -> Variant {
    let mut weights = KIND_WEIGHTS;
    if depth >= MAX_SAMPLE_DEPTH {
        weights[6] = 0;
        weights[7] = 0;
    }
    match noprop::sample_weighted_index(ctx, &weights) {
        0 => Variant::Null,
        1 => Variant::Boolean(noprop::sample_bool(ctx)),
        2 => Variant::Integer(noprop::sample_with_boundaries(
            ctx,
            // 浮動小数点数を経由すると丸められる 53 bit の前後を含める
            &[
                0,
                -1,
                i64::MIN,
                i64::MAX,
                9_007_199_254_740_992,
                9_007_199_254_740_993,
            ],
            noprop::Ratio::one_nth(2),
            noprop::sample_i64,
        )),
        3 => {
            // 符号付き 64 bit の外側で、38 桁以下の整数
            let high = i128::from(noprop::sample_u64(ctx));
            let low = i128::from(noprop::sample_u64(ctx));
            let limit = 10i128.pow(38) - 1;
            let outside = i128::from(i64::MAX) + 1;
            let arbitrary = outside + ((high << 64) | low).rem_euclid(limit - outside + 1);
            let magnitude = noprop::sample_choice(ctx, &[outside, limit, arbitrary]);
            // 負の側は、64 bit の最小値より 1 小さい値から始まる
            let unscaled = if noprop::sample_bool(ctx) {
                magnitude
            } else {
                -magnitude - 1
            };
            Variant::Decimal {
                unscaled: unscaled.clamp(-limit, limit),
                scale: 0,
            }
        }
        4 => {
            let value = noprop::sample_with_boundaries(
                ctx,
                &[
                    0.0,
                    -0.0,
                    1.5,
                    f64::MIN_POSITIVE,
                    f64::MAX,
                    f64::MIN,
                    5e-324,
                ],
                noprop::Ratio::one_nth(3),
                |ctx| f64::from_bits(noprop::sample_u64(ctx)),
            );
            // JSON は NaN と無限大を表現できない
            Variant::Double(if value.is_finite() { value } else { 0.25 })
        }
        5 => {
            let len = noprop::sample_usize_in(ctx, 0..=12);
            Variant::String(noprop::sample_string(ctx, len))
        }
        6 => {
            let len = noprop::sample_usize_in(ctx, 0..=4);
            Variant::Array((0..len).map(|_| sample_variant(ctx, depth + 1)).collect())
        }
        _ => {
            let len = noprop::sample_usize_in(ctx, 0..=4);
            let mut keys = BTreeSet::new();
            while keys.len() < len {
                let key_len = noprop::sample_usize_in(ctx, 0..=4);
                keys.insert(noprop::sample_string(ctx, key_len));
            }
            // 辞書順ではない並びにする (フィールドがテキストの順に並ぶことを確かめるため)
            let mut keys: Vec<String> = keys.into_iter().collect();
            keys.reverse();
            Variant::Object(
                keys.into_iter()
                    .map(|key| (key, sample_variant(ctx, depth + 1)))
                    .collect(),
            )
        }
    }
}

/// 文字列を JSON の文字列として書き出す。
///
/// 引用符・逆スラッシュ・制御文字をエスケープする。`escape_all` の場合は、ASCII 以外の文字も
/// `\uXXXX` (基本多言語面の外はサロゲートペア) で書く。
fn write_string(out: &mut String, text: &str, escape_all: bool) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            character if u32::from(character) < 0x20 || (escape_all && !character.is_ascii()) => {
                let mut units = [0u16; 2];
                for unit in character.encode_utf16(&mut units) {
                    write!(out, "\\u{unit:04x}").expect("String への書き込みは失敗しない");
                }
            }
            character => out.push(character),
        }
    }
    out.push('"');
}

/// 値を JSON のテキストとして書き出す。
///
/// `spaced` の場合は区切りの前後に空白と改行を入れ、`escape_all` の場合は ASCII 以外の文字を
/// エスケープして書く。どちらも、変換の結果を変えてはならない。
fn write_json(out: &mut String, value: &Variant, spaced: bool, escape_all: bool) {
    let gap = if spaced { " \n\t" } else { "" };
    match value {
        Variant::Null => out.push_str("null"),
        Variant::Boolean(value) => out.push_str(if *value { "true" } else { "false" }),
        Variant::Integer(value) => write!(out, "{value}").expect("String への書き込みは失敗しない"),
        Variant::Decimal { unscaled, .. } => {
            write!(out, "{unscaled}").expect("String への書き込みは失敗しない");
        }
        // Debug の表記は、必ず小数点または指数を含み、読み戻すと同じビット列になる
        Variant::Double(value) => {
            write!(out, "{value:?}").expect("String への書き込みは失敗しない")
        }
        Variant::String(value) => write_string(out, value, escape_all),
        Variant::Array(elements) => {
            out.push('[');
            for (index, element) in elements.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(gap);
                write_json(out, element, spaced, escape_all);
            }
            out.push_str(gap);
            out.push(']');
        }
        Variant::Object(fields) => {
            out.push('{');
            for (index, (key, field)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(gap);
                write_string(out, key, escape_all);
                out.push_str(gap);
                out.push(':');
                out.push_str(gap);
                write_json(out, field, spaced, escape_all);
            }
            out.push_str(gap);
            out.push('}');
        }
    }
}

/// 2 つの値が一致することを確かめる。浮動小数点数は、符号付きゼロも区別できるようビット列で比べる。
fn assert_same(expected: &Variant, actual: &Variant) {
    match (expected, actual) {
        (Variant::Double(expected), Variant::Double(actual)) => {
            assert_eq!(expected.to_bits(), actual.to_bits());
        }
        (Variant::Array(expected), Variant::Array(actual)) => {
            assert_eq!(expected.len(), actual.len());
            for (expected, actual) in expected.iter().zip(actual) {
                assert_same(expected, actual);
            }
        }
        (Variant::Object(expected), Variant::Object(actual)) => {
            assert_eq!(expected.len(), actual.len());
            for ((expected_key, expected), (actual_key, actual)) in expected.iter().zip(actual) {
                assert_eq!(expected_key, actual_key);
                assert_same(expected, actual);
            }
        }
        (expected, actual) => assert_eq!(expected, actual),
    }
}

/// JSON に書き出した値を変換すると、元の値に戻る。
///
/// - 整数は、64 bit に収まるものも収まらないものも、桁を失わない
/// - 浮動小数点数は、同じビット列に戻る
/// - 文字列とキーは、エスケープの書き方によらず同じ文字列になる
/// - オブジェクトのフィールドは、テキストに現れた順に並ぶ
/// - 空白の入れ方は結果を変えない
#[test]
fn prop_json_text_converts_back_to_the_same_value() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let big_integers = Counter::new(0usize);
    let escaped = Counter::new(0usize);
    let nested_objects = Counter::new(0usize);

    runner.run(512, |ctx| {
        let value = sample_variant(ctx, 0);
        let spaced = noprop::sample_bool(ctx);
        let escape_all = noprop::sample_bool(ctx);
        let mut text = String::new();
        write_json(&mut text, &value, spaced, escape_all);

        let converted = json::parse(&text)?;
        assert_same(&value, &converted);

        if text.contains("\\u") {
            escaped.set(escaped.get() + 1);
        }
        let mut stack = vec![(&value, 0usize)];
        let mut has_big_integer = false;
        let mut has_nested_object = false;
        while let Some((value, depth)) = stack.pop() {
            match value {
                Variant::Decimal { .. } => has_big_integer = true,
                Variant::Array(elements) => {
                    stack.extend(elements.iter().map(|element| (element, depth + 1)));
                }
                Variant::Object(fields) => {
                    has_nested_object |= depth >= 1 && !fields.is_empty();
                    stack.extend(fields.iter().map(|(_, field)| (field, depth + 1)));
                }
                _ => {}
            }
        }
        if has_big_integer {
            big_integers.set(big_integers.get() + 1);
        }
        if has_nested_object {
            nested_objects.set(nested_objects.get() + 1);
        }
        Ok(())
    })?;

    for (name, count) in [
        ("64 bit に収まらない整数", &big_integers),
        ("\\u でエスケープした文字列", &escaped),
        ("入れ子になったオブジェクト", &nested_objects),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}

/// 型付きのカラムのデータ型の候補。
const JSON_TYPES: [JsonType; 7] = [
    JsonType::Boolean,
    JsonType::Int64,
    JsonType::Float64,
    JsonType::String,
    JsonType::Timestamp(TimestampFormat::Rfc3339),
    JsonType::Timestamp(TimestampFormat::UnixSeconds),
    JsonType::Timestamp(TimestampFormat::UnixMillis),
];

/// 秒またはミリ秒を表す数値のテキストを生成する。
///
/// 整数だけの表記と、小数つきの表記の両方を含む。
fn sample_unix_number(ctx: &mut noprop::TestCaseContext) -> String {
    let mut text = String::new();
    if noprop::sample_bool(ctx) {
        text.push('-');
    }
    write!(
        text,
        "{}",
        noprop::sample_u64_in(ctx, 0..=2_000_000_000_000)
    )
    .expect("String への書き込みは失敗しない");
    let fraction_len = noprop::sample_usize_in(ctx, 0..=9);
    if fraction_len > 0 {
        text.push('.');
        for _ in 0..fraction_len {
            text.push(char::from(b'0' + noprop::sample_u8_in(ctx, 0..=9)));
        }
    }
    text
}

/// 型付きのカラムへ写す値を 1 つ生成し、JSON のテキストと、カラムに入るはずの値を返す。
///
/// 時刻は、表記から時刻への変換そのものを別の Property-Based Testing で確かめている。
/// ここでは、JSON の値が指定した表記の変換へ正しく渡されることを確かめるため、
/// 公開されている変換の結果を期待値にする。
fn sample_typed(
    ctx: &mut noprop::TestCaseContext,
    json_type: JsonType,
    escape_all: bool,
) -> (String, Cell) {
    match json_type {
        JsonType::Boolean => {
            let value = noprop::sample_bool(ctx);
            (value.to_string(), Cell::Boolean(value))
        }
        JsonType::Int64 => {
            let value = noprop::sample_with_boundaries(
                ctx,
                &[0, -1, i64::MIN, i64::MAX, 9_007_199_254_740_993],
                noprop::Ratio::one_nth(2),
                noprop::sample_i64,
            );
            (value.to_string(), Cell::Int64(value))
        }
        JsonType::Float64 => {
            if noprop::sample_bool(ctx) {
                // 整数として書かれた数値も、浮動小数点数のカラムへ写せる。
                // 53 bit を超える整数は、最も近い浮動小数点数に丸められる
                let value = noprop::sample_with_boundaries(
                    ctx,
                    &[0, -1, i64::MIN, i64::MAX, 9_007_199_254_740_993],
                    noprop::Ratio::one_nth(2),
                    noprop::sample_i64,
                );
                (value.to_string(), Cell::Float64((value as f64).to_bits()))
            } else {
                let value = f64::from_bits(noprop::sample_u64(ctx));
                let value = if value.is_finite() { value } else { -0.0 };
                (format!("{value:?}"), Cell::Float64(value.to_bits()))
            }
        }
        JsonType::String => {
            let len = noprop::sample_usize_in(ctx, 0..=12);
            let value = noprop::sample_string(ctx, len);
            let mut text = String::new();
            write_string(&mut text, &value, escape_all);
            (text, Cell::String(value))
        }
        JsonType::Timestamp(TimestampFormat::Rfc3339) => {
            let value = format!(
                "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}{}",
                noprop::sample_u16_in(ctx, 0..=9999),
                noprop::sample_u8_in(ctx, 1..=12),
                noprop::sample_u8_in(ctx, 1..=28),
                noprop::sample_u8_in(ctx, 0..=23),
                noprop::sample_u8_in(ctx, 0..=59),
                noprop::sample_u8_in(ctx, 0..=59),
                noprop::sample_u16_in(ctx, 0..=999),
                noprop::sample_choice(ctx, &["Z", "+09:00", "-08:30"]),
            );
            let micros = timestamp::from_rfc3339(&value).expect("生成した表記は正しい");
            (format!("\"{value}\""), Cell::Timestamp(micros))
        }
        JsonType::Timestamp(TimestampFormat::UnixSeconds) => {
            let text = sample_unix_number(ctx);
            let micros = timestamp::from_unix_seconds(&text).expect("生成した数値は範囲に収まる");
            (text, Cell::Timestamp(micros))
        }
        JsonType::Timestamp(TimestampFormat::UnixMillis) => {
            let text = sample_unix_number(ctx);
            let micros = timestamp::from_unix_millis(&text).expect("生成した数値は範囲に収まる");
            (text, Cell::Timestamp(micros))
        }
    }
}

/// 重複しないキーを `count` 個生成する。
fn sample_keys(ctx: &mut noprop::TestCaseContext, count: usize) -> Vec<String> {
    let mut keys = BTreeSet::new();
    while keys.len() < count {
        let len = noprop::sample_usize_in(ctx, 0..=4);
        keys.insert(noprop::sample_string(ctx, len));
    }
    keys.into_iter().collect()
}

/// JSON のテキストを行として取り込むと、型付きのカラムと VARIANT のカラムに期待する値が入る。
///
/// - 型付きのカラムには、対応するキーの値が、カラムのデータ型で入る
/// - NULL を許容するカラムは、キーがない行と値が null の行で NULL になる
/// - VARIANT のカラムには、テキストの全体を変換した値が入る。型付きのカラムへ写した値も残る
/// - キーの並び順、エスケープの書き方、対応のないキーの有無は、結果を変えない
#[test]
fn prop_json_rows_fill_typed_columns_and_payload() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let absent_keys = Counter::new(0usize);
    let null_values = Counter::new(0usize);
    let unmapped_members = Counter::new(0usize);
    let escaped_keys = Counter::new(0usize);

    runner.run(256, |ctx| {
        let column_count = noprop::sample_usize_in(ctx, 0..=5);
        let extra_count = noprop::sample_usize_in(ctx, 0..=3);
        // 型付きのカラムへ写すキーと、対応のないキーは、互いに重複しない
        let mut keys = sample_keys(ctx, column_count + extra_count);
        let extra_keys = keys.split_off(column_count);
        let columns: Vec<JsonColumn> = keys
            .iter()
            .enumerate()
            .map(|(index, key)| {
                let json_type = noprop::sample_choice(ctx, &JSON_TYPES);
                let name = format!("column {index}");
                if noprop::sample_bool(ctx) {
                    JsonColumn::nullable(name, key.as_str(), json_type)
                } else {
                    JsonColumn::new(name, key.as_str(), json_type)
                }
            })
            .collect();
        let mapping = JsonMapping::new(columns.clone(), "payload")?;

        let rows = noprop::sample_usize_in(ctx, 1..=6);
        let mut batch = mapping.batch();
        let mut expected: Vec<Vec<Option<Cell>>> = vec![Vec::new(); columns.len()];
        let mut expected_payload = Vec::new();
        for _ in 0..rows {
            let escape_all = noprop::sample_bool(ctx);
            // メンバーごとの (キー, 値のテキスト)
            let mut members: Vec<(&str, String)> = Vec::new();
            for (column, cells) in columns.iter().zip(&mut expected) {
                // NULL を許容するカラムでは、キーを省いた行と、値が null の行も作る
                let presence = if column.is_nullable() {
                    noprop::sample_weighted_index(ctx, &[3, 1, 1])
                } else {
                    0
                };
                match presence {
                    0 => {
                        let (text, cell) = sample_typed(ctx, column.json_type(), escape_all);
                        members.push((column.key(), text));
                        cells.push(Some(cell));
                    }
                    1 => {
                        absent_keys.set(absent_keys.get() + 1);
                        cells.push(None);
                    }
                    _ => {
                        null_values.set(null_values.get() + 1);
                        members.push((column.key(), "null".to_string()));
                        cells.push(None);
                    }
                }
            }
            for key in &extra_keys {
                if noprop::sample_bool(ctx) {
                    let mut text = String::new();
                    write_json(&mut text, &sample_variant(ctx, 1), false, escape_all);
                    members.push((key.as_str(), text));
                    unmapped_members.set(unmapped_members.get() + 1);
                }
            }
            // キーの並び順は結果を変えない
            let rotation = noprop::sample_usize_in(ctx, 0..=members.len());
            members.rotate_left(rotation);

            let mut text = String::from("{");
            for (index, (key, value)) in members.iter().enumerate() {
                if index > 0 {
                    text.push(',');
                }
                write_string(&mut text, key, escape_all);
                text.push(':');
                text.push_str(value);
            }
            text.push('}');
            if text.contains("\\u") {
                escaped_keys.set(escaped_keys.get() + 1);
            }

            batch.push(&text)?;
            let payload = variant::encode(&json::parse(&text)?)?;
            expected_payload.push(Some(Cell::Variant {
                metadata: payload.metadata().to_vec(),
                value: payload.value().to_vec(),
            }));
        }

        assert_eq!(batch.num_rows(), rows);
        let batch = batch.finish();
        assert_eq!(batch.num_rows(), rows);
        assert_eq!(batch.columns().len(), columns.len() + 1);
        for ((column, cells), definition) in batch.columns().iter().zip(&expected).zip(&columns) {
            assert_eq!(&parquet_reader::cells(column), cells);
            // NULL を許容しないカラムは、有効フラグを持たない
            assert_eq!(column.validity().is_some(), definition.is_nullable());
        }
        let payload = batch.columns().last().expect("VARIANT のカラムは必ずある");
        assert_eq!(parquet_reader::cells(payload), expected_payload);
        Ok(())
    })?;

    for (name, count) in [
        ("キーを省いた行", &absent_keys),
        ("値が null の行", &null_values),
        ("対応のないキー", &unmapped_members),
        ("\\u でエスケープしたテキスト", &escaped_keys),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}
