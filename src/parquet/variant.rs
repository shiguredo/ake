//! Variant の値を Variant Binary Encoding でエンコードする。
//!
//! JSON のように行ごとに形の異なる値を、VARIANT のカラムへ書く 2 つのバイト列
//! (メタデータと値) にする。メタデータはオブジェクトのキーの辞書であり、値はその辞書の
//! 位置でキーを参照する。
//!
//! 根拠: Apache Parquet Format の VariantEncoding.md。
//! コメント中の用語 (`basic_type` / `value_header` / `is_large` など) はこの文書に従う。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::collections::BTreeSet;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::parquet::column::VariantValue;
use crate::parquet::error::Error;

/// 受け付ける、配列とオブジェクトの入れ子の深さの上限。
///
/// エンコードは値の木を再帰してたどるため、際限なく深い入力でスタックを使い切らないよう
/// 上限を設ける。仕様は深さを制限していない。
pub const MAX_DEPTH: usize = 128;

/// `basic_type` の値 (VariantEncoding.md "Encoding types" の Variant basic types)。
const BASIC_PRIMITIVE: u8 = 0;
const BASIC_SHORT_STRING: u8 = 1;
const BASIC_OBJECT: u8 = 2;
const BASIC_ARRAY: u8 = 3;

/// プリミティブ型の ID (VariantEncoding.md "Encoding types" の Variant primitive types)。
const PRIMITIVE_NULL: u8 = 0;
const PRIMITIVE_TRUE: u8 = 1;
const PRIMITIVE_FALSE: u8 = 2;
const PRIMITIVE_INT8: u8 = 3;
const PRIMITIVE_INT16: u8 = 4;
const PRIMITIVE_INT32: u8 = 5;
const PRIMITIVE_INT64: u8 = 6;
const PRIMITIVE_DOUBLE: u8 = 7;
const PRIMITIVE_DECIMAL4: u8 = 8;
const PRIMITIVE_DECIMAL8: u8 = 9;
const PRIMITIVE_DECIMAL16: u8 = 10;
const PRIMITIVE_STRING: u8 = 16;

/// メタデータのヘッダーに書く、仕様のバージョン。
const METADATA_VERSION: u8 = 1;

/// メタデータのヘッダーの、辞書が整列済みで重複がないことを表すビット。
const METADATA_SORTED_STRINGS: u8 = 1 << 4;

/// 短い形式で書ける文字列の最大の長さ (バイト)。長さをヘッダーの 6 bit に持つ。
const SHORT_STRING_MAX_LEN: usize = 63;

/// 要素数を 1 バイトで書ける最大の要素数。これを超えると `is_large` を立てて 4 バイトで書く。
const SMALL_CONTAINER_MAX_LEN: usize = 255;

/// 10 進数の `scale` と精度 (桁数) の上限。
const DECIMAL_MAX_SCALE: u8 = 38;
const DECIMAL_MAX_PRECISION: u32 = 38;

/// 10 進数を 4 バイト / 8 バイトで書ける精度の上限 (VariantEncoding.md の Decimal table)。
const DECIMAL4_MAX_PRECISION: u32 = 9;
const DECIMAL8_MAX_PRECISION: u32 = 18;

/// エンコードする前の Variant の値。
///
/// JSON の値に対応する種類だけを持つ。
#[derive(Debug, Clone, PartialEq)]
pub enum Variant {
    /// null。
    Null,
    /// 真偽値。
    Boolean(bool),
    /// 符号付き 64 bit に収まる整数。値が収まる最小の幅で保存する。
    Integer(i64),
    /// 10 進数。値は `unscaled × 10^(-scale)` である。
    ///
    /// 符号付き 64 bit に収まらない整数は、`scale` を 0 にして表す。
    /// `scale` は 38 以下、`unscaled` の絶対値は 10 進数で 38 桁以下でなければならない。
    Decimal {
        /// 小数点を取り除いた整数。
        unscaled: i128,
        /// 小数点以下の桁数。
        scale: u8,
    },
    /// 64 bit 浮動小数点数。
    Double(f64),
    /// UTF-8 文字列。
    String(String),
    /// 値の並び。
    Array(Vec<Variant>),
    /// キーと値の組の並び。
    ///
    /// 並びの順序は保存されない (エンコードするとキーの順に並ぶ)。
    /// 同じキーを 2 つ以上含んではならない。
    Object(Vec<(String, Variant)>),
}

/// Variant の値をエンコードする。
///
/// メタデータの辞書には、値に現れるすべてのキーを、符号なしバイト列の辞書順に重複なく並べる。
///
/// 以下の場合はエラーを返す。
///
/// - オブジェクトが同じキーを 2 つ以上持っている ([`Error::DuplicateVariantKey`])
/// - 配列とオブジェクトの入れ子が [`MAX_DEPTH`] を超えている ([`Error::VariantTooDeep`])
/// - 10 進数が表現できる範囲を超えている ([`Error::VariantDecimalOutOfRange`])
/// - 文字列・配列・オブジェクト・辞書の大きさが 32 bit に収まらない ([`Error::VariantTooLarge`])
pub fn encode(value: &Variant) -> Result<VariantValue, Error> {
    // BTreeSet は str をバイト列の辞書順に並べるため、そのまま整列済みの辞書になる
    let mut keys = BTreeSet::new();
    collect_keys(value, 0, &mut keys)?;
    let dictionary: Vec<&str> = keys.into_iter().collect();

    let metadata = encode_metadata(&dictionary)?;
    let mut encoded = Vec::new();
    encode_value(value, &dictionary, &mut encoded)?;
    Ok(VariantValue::from_encoded(metadata, encoded))
}

/// 値に現れるすべてのキーを集める。入れ子の深さもここで確かめる。
///
/// `depth` は、この値を囲んでいる配列とオブジェクトの数である。
fn collect_keys<'a>(
    value: &'a Variant,
    depth: usize,
    keys: &mut BTreeSet<&'a str>,
) -> Result<(), Error> {
    match value {
        Variant::Null
        | Variant::Boolean(_)
        | Variant::Integer(_)
        | Variant::Decimal { .. }
        | Variant::Double(_)
        | Variant::String(_) => Ok(()),
        Variant::Array(elements) => {
            if depth >= MAX_DEPTH {
                return Err(Error::VariantTooDeep { limit: MAX_DEPTH });
            }
            for element in elements {
                collect_keys(element, depth + 1, keys)?;
            }
            Ok(())
        }
        Variant::Object(fields) => {
            if depth >= MAX_DEPTH {
                return Err(Error::VariantTooDeep { limit: MAX_DEPTH });
            }
            for (key, field) in fields {
                keys.insert(key);
                collect_keys(field, depth + 1, keys)?;
            }
            Ok(())
        }
    }
}

/// 整列済みで重複のない辞書から、メタデータをエンコードする。
///
/// ヘッダー、辞書の要素数、`要素数 + 1` 個のオフセット、キーのバイト列の順に並べる。
/// 要素数とオフセットは、最大の値が収まる最小のバイト数 (1 から 4) で書く。
fn encode_metadata(dictionary: &[&str]) -> Result<Vec<u8>, Error> {
    let total_len: usize = dictionary.iter().map(|key| key.len()).sum();
    let offset_size = unsigned_size(total_len.max(dictionary.len()))?;

    let mut out = Vec::new();
    out.push(METADATA_VERSION | METADATA_SORTED_STRINGS | ((offset_size as u8 - 1) << 6));
    write_unsigned(&mut out, dictionary.len(), offset_size);
    let mut offset = 0;
    write_unsigned(&mut out, offset, offset_size);
    for key in dictionary {
        offset += key.len();
        write_unsigned(&mut out, offset, offset_size);
    }
    for key in dictionary {
        out.extend_from_slice(key.as_bytes());
    }
    Ok(out)
}

/// 値をエンコードし、`out` の末尾へ追記する。
///
/// `dictionary` は、値に現れるすべてのキーを含む整列済みの辞書でなければならない。
/// 入れ子の深さは [`collect_keys`] で確かめ済みであることを前提とする。
fn encode_value(value: &Variant, dictionary: &[&str], out: &mut Vec<u8>) -> Result<(), Error> {
    match value {
        Variant::Null => out.push(primitive_header(PRIMITIVE_NULL)),
        Variant::Boolean(true) => out.push(primitive_header(PRIMITIVE_TRUE)),
        Variant::Boolean(false) => out.push(primitive_header(PRIMITIVE_FALSE)),
        Variant::Integer(value) => encode_integer(*value, out),
        Variant::Decimal { unscaled, scale } => encode_decimal(*unscaled, *scale, out)?,
        Variant::Double(value) => {
            out.push(primitive_header(PRIMITIVE_DOUBLE));
            out.extend_from_slice(&value.to_le_bytes());
        }
        Variant::String(value) => encode_string(value, out)?,
        Variant::Array(elements) => {
            // 要素を順にエンコードし、要素ごとの開始位置を控える
            let mut body = Vec::new();
            let mut offsets = Vec::new();
            for element in elements {
                offsets.push(body.len());
                encode_value(element, dictionary, &mut body)?;
            }
            offsets.push(body.len());

            let offset_size = unsigned_size(body.len())?;
            let is_large = elements.len() > SMALL_CONTAINER_MAX_LEN;
            // array_header: (is_large << 2 | field_offset_size_minus_one)
            let header = (u8::from(is_large) << 2) | (offset_size as u8 - 1);
            out.push((header << 2) | BASIC_ARRAY);
            write_len(out, elements.len(), is_large)?;
            for offset in offsets {
                write_unsigned(out, offset, offset_size);
            }
            out.extend_from_slice(&body);
        }
        Variant::Object(fields) => {
            // フィールド ID とオフセットは、キーの辞書順に並べなければならない。
            // 値もその順に書くため、オフセットは昇順になる
            let mut sorted: Vec<(&str, &Variant)> = fields
                .iter()
                .map(|(key, field)| (key.as_str(), field))
                .collect();
            sorted.sort_by(|left, right| left.0.cmp(right.0));
            if let Some(pair) = sorted.windows(2).find(|pair| pair[0].0 == pair[1].0) {
                return Err(Error::DuplicateVariantKey {
                    key: pair[0].0.to_string(),
                });
            }

            let mut body = Vec::new();
            let mut offsets = Vec::new();
            let mut field_ids = Vec::new();
            for (key, field) in sorted {
                let field_id = dictionary
                    .binary_search(&key)
                    .expect("never fails: the dictionary contains every key of the value");
                field_ids.push(field_id);
                offsets.push(body.len());
                encode_value(field, dictionary, &mut body)?;
            }
            offsets.push(body.len());

            // 辞書の位置は昇順に並ぶため、最後のフィールド ID が最大である
            let field_id_size = unsigned_size(field_ids.last().copied().unwrap_or(0))?;
            let offset_size = unsigned_size(body.len())?;
            let is_large = fields.len() > SMALL_CONTAINER_MAX_LEN;
            // object_header: (is_large << 4 | field_id_size_minus_one << 2
            //                 | field_offset_size_minus_one)
            let header = (u8::from(is_large) << 4)
                | ((field_id_size as u8 - 1) << 2)
                | (offset_size as u8 - 1);
            out.push((header << 2) | BASIC_OBJECT);
            write_len(out, fields.len(), is_large)?;
            for field_id in field_ids {
                write_unsigned(out, field_id, field_id_size);
            }
            for offset in offsets {
                write_unsigned(out, offset, offset_size);
            }
            out.extend_from_slice(&body);
        }
    }
    Ok(())
}

/// 整数を、値が収まる最小の幅のプリミティブ型でエンコードする。
///
/// 幅の違う整数は同じ値として扱われる (VariantEncoding.md の Equivalence Class)。
fn encode_integer(value: i64, out: &mut Vec<u8>) {
    if let Ok(value) = i8::try_from(value) {
        out.push(primitive_header(PRIMITIVE_INT8));
        out.extend_from_slice(&value.to_le_bytes());
    } else if let Ok(value) = i16::try_from(value) {
        out.push(primitive_header(PRIMITIVE_INT16));
        out.extend_from_slice(&value.to_le_bytes());
    } else if let Ok(value) = i32::try_from(value) {
        out.push(primitive_header(PRIMITIVE_INT32));
        out.extend_from_slice(&value.to_le_bytes());
    } else {
        out.push(primitive_header(PRIMITIVE_INT64));
        out.extend_from_slice(&value.to_le_bytes());
    }
}

/// 10 進数を、精度に応じた幅のプリミティブ型でエンコードする。
///
/// `scale` の 1 バイトに続けて、`unscaled` をリトルエンディアンで書く。
/// 精度が 9 桁以下なら 4 バイト、18 桁以下なら 8 バイト、38 桁以下なら 16 バイトである。
///
/// 精度には、`unscaled` の桁数と `scale` の大きいほうを使う。対応する Parquet の DECIMAL 型は
/// `scale` が精度を超えることを許さないため、桁数だけで幅を選ぶと、`0.0000000001` のように
/// 小数点以下の桁数が多い値を Reader が拒否する。
fn encode_decimal(unscaled: i128, scale: u8, out: &mut Vec<u8>) -> Result<(), Error> {
    // 絶対値の桁数。0 は 1 桁として数える
    let digits = unscaled
        .unsigned_abs()
        .checked_ilog10()
        .map_or(1, |log| log + 1);
    if scale > DECIMAL_MAX_SCALE || digits > DECIMAL_MAX_PRECISION {
        return Err(Error::VariantDecimalOutOfRange { scale });
    }
    let precision = digits.max(u32::from(scale));
    if precision <= DECIMAL4_MAX_PRECISION {
        let unscaled =
            i32::try_from(unscaled).expect("never fails: a value of at most 9 digits fits in i32");
        out.push(primitive_header(PRIMITIVE_DECIMAL4));
        out.push(scale);
        out.extend_from_slice(&unscaled.to_le_bytes());
    } else if precision <= DECIMAL8_MAX_PRECISION {
        let unscaled =
            i64::try_from(unscaled).expect("never fails: a value of at most 18 digits fits in i64");
        out.push(primitive_header(PRIMITIVE_DECIMAL8));
        out.push(scale);
        out.extend_from_slice(&unscaled.to_le_bytes());
    } else {
        out.push(primitive_header(PRIMITIVE_DECIMAL16));
        out.push(scale);
        out.extend_from_slice(&unscaled.to_le_bytes());
    }
    Ok(())
}

/// 文字列をエンコードする。
///
/// 63 バイト以下なら、長さをヘッダーに持つ短い形式にする。それより長い場合は、
/// リトルエンディアン 4 バイトの長さに続けてバイト列を書く。
fn encode_string(value: &str, out: &mut Vec<u8>) -> Result<(), Error> {
    if value.len() <= SHORT_STRING_MAX_LEN {
        out.push(((value.len() as u8) << 2) | BASIC_SHORT_STRING);
    } else {
        let len =
            u32::try_from(value.len()).map_err(|_| Error::VariantTooLarge { size: value.len() })?;
        out.push(primitive_header(PRIMITIVE_STRING));
        out.extend_from_slice(&len.to_le_bytes());
    }
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

/// プリミティブ型の `value_metadata` (プリミティブ型の ID と基本型 0) を返す。
fn primitive_header(primitive_type: u8) -> u8 {
    (primitive_type << 2) | BASIC_PRIMITIVE
}

/// 配列またはオブジェクトの要素数を書く。`is_large` なら 4 バイト、そうでなければ 1 バイトである。
fn write_len(out: &mut Vec<u8>, len: usize, is_large: bool) -> Result<(), Error> {
    if is_large {
        let len = u32::try_from(len).map_err(|_| Error::VariantTooLarge { size: len })?;
        out.extend_from_slice(&len.to_le_bytes());
    } else {
        // is_large でない場合、要素数は 255 以下である
        out.push(len as u8);
    }
    Ok(())
}

/// 符号なし整数を書くのに必要な最小のバイト数 (1 から 4) を返す。
///
/// 32 bit に収まらない場合は [`Error::VariantTooLarge`] を返す。
fn unsigned_size(value: usize) -> Result<usize, Error> {
    match value {
        0..=0xFF => Ok(1),
        0x100..=0xFFFF => Ok(2),
        0x1_0000..=0xFF_FFFF => Ok(3),
        _ if u32::try_from(value).is_ok() => Ok(4),
        _ => Err(Error::VariantTooLarge { size: value }),
    }
}

/// 符号なし整数を、リトルエンディアンの `size` バイトで書く。
///
/// `value` は `size` バイトに収まっていなければならない ([`unsigned_size`] で求めた大きさを渡す)。
fn write_unsigned(out: &mut Vec<u8>, value: usize, size: usize) {
    out.extend_from_slice(&(value as u64).to_le_bytes()[..size]);
}
