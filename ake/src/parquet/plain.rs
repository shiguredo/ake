//! PLAIN Encoding でカラムの値をエンコードし、復号する。
//!
//! NULL の行の値はエンコードしない。値のある行だけを、行の順に並べる。
//!
//! 根拠: Apache Parquet Format の Encodings.md "Plain: (PLAIN = 0)"。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::parquet::column::{Column, Values};
use crate::parquet::error::Error;

/// 可変長の値の前に置く長さフィールドのバイト数。
const LENGTH_PREFIX_LEN: usize = 4;

/// バイト列の並びを PLAIN でエンコードしたときのバイト数を返す。
///
/// `validity` がある場合は、値のある行だけを数える。
pub(crate) fn byte_array_encoded_len(values: &[Vec<u8>], validity: Option<&[bool]>) -> usize {
    let mut total = 0;
    for_each_valid(values, validity, |value| {
        total += LENGTH_PREFIX_LEN + value.len();
    });
    total
}

/// バイト列の並びを PLAIN でエンコードし、`out` の末尾へ追記する。
///
/// `validity` がある場合は、値のある行だけを書く。
/// 追記されるバイト数は [`byte_array_encoded_len`] の値と一致する。
///
/// # Panics
///
/// 長さが 32 bit に収まらないバイト列が含まれる場合はパニックする。
/// エンコーダーがローグループのサイズを制限しているため、そのような値は渡されない。
pub(crate) fn encode_byte_arrays(values: &[Vec<u8>], validity: Option<&[bool]>, out: &mut Vec<u8>) {
    for_each_valid(values, validity, |value| {
        encode_byte_array(value, out);
    });
}

/// カラムの値のある行を PLAIN でエンコードしたときのバイト数を返す。
///
/// # Panics
///
/// Variant のカラムを渡した場合はパニックする。Variant は複数の葉のカラムに分けて書くため、
/// 葉ごとにバイト列や値のカラムを作ること。
pub(crate) fn encoded_len(column: &Column) -> usize {
    let validity = column.validity();
    let valid_rows = column.len() - column.null_count();
    match column.values() {
        // 1 値 1 bit で詰めるため、8 値ごとに 1 バイトへ切り上げる
        Values::Boolean(_) => valid_rows.div_ceil(8),
        Values::Int32(_) | Values::Float32(_) | Values::Date(_) => valid_rows * 4,
        Values::Int64(_) | Values::Float64(_) | Values::Timestamp(_) | Values::Time(_) => {
            valid_rows * 8
        }
        Values::Binary(values) => {
            let mut total = 0;
            for_each_valid(values, validity, |value| {
                total += LENGTH_PREFIX_LEN + value.len();
            });
            total
        }
        Values::String(values) => {
            let mut total = 0;
            for_each_valid(values, validity, |value| {
                total += LENGTH_PREFIX_LEN + value.len();
            });
            total
        }
        Values::Variant(_) => {
            unreachable!("never happens: a variant column is encoded per leaf column")
        }
    }
}

/// カラムの値のある行を PLAIN でエンコードし、`out` の末尾へ追記する。
///
/// 追記されるバイト数は [`encoded_len`] の値と一致する。
///
/// # Panics
///
/// 長さが 32 bit に収まらない可変長の値が含まれる場合はパニックする。
/// エンコーダーがローグループのサイズを制限しているため、そのような値は渡されない。
///
/// Variant のカラムを渡した場合もパニックする。Variant は複数の葉のカラムに分けて書くため、
/// 葉ごとにバイト列や値のカラムを作ること。
pub(crate) fn encode(column: &Column, out: &mut Vec<u8>) {
    let validity = column.validity();
    match column.values() {
        Values::Boolean(values) => {
            // 先頭の値を最下位ビットとして 1 バイトに 8 値ずつ詰める
            let mut byte = 0u8;
            let mut bits = 0;
            for_each_valid(values, validity, |value| {
                byte |= u8::from(*value) << bits;
                bits += 1;
                if bits == 8 {
                    out.push(byte);
                    byte = 0;
                    bits = 0;
                }
            });
            if bits > 0 {
                out.push(byte);
            }
        }
        Values::Int32(values) | Values::Date(values) => {
            for_each_valid(values, validity, |value| {
                out.extend_from_slice(&value.to_le_bytes());
            });
        }
        // 時刻は、マイクロ秒の 64 bit 整数としてそのまま書く
        Values::Int64(values) | Values::Timestamp(values) | Values::Time(values) => {
            for_each_valid(values, validity, |value| {
                out.extend_from_slice(&value.to_le_bytes());
            });
        }
        Values::Float32(values) => {
            for_each_valid(values, validity, |value| {
                out.extend_from_slice(&value.to_le_bytes());
            });
        }
        Values::Float64(values) => {
            for_each_valid(values, validity, |value| {
                out.extend_from_slice(&value.to_le_bytes());
            });
        }
        Values::Binary(values) => {
            for_each_valid(values, validity, |value| encode_byte_array(value, out));
        }
        Values::String(values) => {
            for_each_valid(values, validity, |value| {
                encode_byte_array(value.as_bytes(), out);
            });
        }
        Values::Variant(_) => {
            unreachable!("never happens: a variant column is encoded per leaf column")
        }
    }
}

/// 値のある行の値だけを、行の順に 1 つずつ関数へ渡す。
///
/// 有効フラグがない場合は、すべての行の値を渡す。
pub(crate) fn for_each_valid<T>(
    values: &[T],
    validity: Option<&[bool]>,
    mut visit: impl FnMut(&T),
) {
    match validity {
        None => {
            for value in values {
                visit(value);
            }
        }
        Some(validity) => {
            for (value, valid) in values.iter().zip(validity) {
                if *valid {
                    visit(value);
                }
            }
        }
    }
}

/// 可変長の値を「リトルエンディアン 4 バイトの長さ + データ本体」の形式で追記する。
fn encode_byte_array(value: &[u8], out: &mut Vec<u8>) {
    let len = u32::try_from(value.len())
        .expect("never fails: the row group size limit keeps every value within 32 bits");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(value);
}

/// 値のバイト列が途中で終わっていることを表すエラーを作る。
fn truncated() -> Error {
    Error::InvalidFile {
        reason: "page values are truncated",
    }
}

/// `bytes` の `*position` から `len` バイトを取り出し、位置を進める。
fn take<'a>(bytes: &'a [u8], position: &mut usize, len: usize) -> Result<&'a [u8], Error> {
    let end = position.checked_add(len).ok_or_else(truncated)?;
    let value = bytes.get(*position..end).ok_or_else(truncated)?;
    *position = end;
    Ok(value)
}

/// 固定長の値を 1 つ取り出す。
fn take_array<const N: usize>(bytes: &[u8], position: &mut usize) -> Result<[u8; N], Error> {
    let value = take(bytes, position, N)?;
    Ok(value
        .try_into()
        .expect("never fails: the slice has exactly N bytes"))
}

/// 「リトルエンディアン 4 バイトの長さ + データ本体」の形式の値を 1 つ取り出す。
fn take_byte_array<'a>(bytes: &'a [u8], position: &mut usize) -> Result<&'a [u8], Error> {
    let len = u32::from_le_bytes(take_array(bytes, position)?);
    let len = usize::try_from(len).map_err(|_| truncated())?;
    take(bytes, position, len)
}

/// PLAIN でエンコードされたページの値を復号し、行ごとの値を `values` の末尾へ追加する。
///
/// `bytes` には値のある行の値だけが並んでいる。`validity` が `None` の場合は、すべての行に
/// 値がある。NULL の行には、保存されない仮の値 (ゼロや空のバイト列) を追加する。
/// `validity` の長さは `num_values` と一致していなければならない。
///
/// 復号する型は `values` の種類で決まる。Variant の葉のカラムは、バイト列や
/// Shredding した `typed_value` のデータ型として復号する。
///
/// 以下の場合はエラーを返す。このとき `values` に追加した分は取り除かない。
///
/// - バイト列が途中で終わっている、または値を読み終えた後のバイトが残っている
/// - 文字列が UTF-8 として正しくない
///
/// # Panics
///
/// `values` が Variant の場合はパニックする。Variant は複数の葉のカラムに分かれているため、
/// それぞれをバイト列として復号すること。
pub(crate) fn decode(
    values: &mut Values,
    bytes: &[u8],
    validity: Option<&[bool]>,
    num_values: usize,
) -> Result<(), Error> {
    let is_valid = |row: usize| validity.is_none_or(|validity| validity[row]);
    let mut position = 0;
    match values {
        Values::Boolean(out) => {
            // 先頭の値を最下位ビットとして、1 バイトに 8 値ずつ詰められている
            let mut bit = 0usize;
            for row in 0..num_values {
                if is_valid(row) {
                    let byte = *bytes.get(bit / 8).ok_or_else(truncated)?;
                    out.push((byte >> (bit % 8)) & 1 == 1);
                    bit += 1;
                } else {
                    out.push(false);
                }
            }
            position = bit.div_ceil(8);
        }
        Values::Int32(out) | Values::Date(out) => {
            for row in 0..num_values {
                out.push(if is_valid(row) {
                    i32::from_le_bytes(take_array(bytes, &mut position)?)
                } else {
                    0
                });
            }
        }
        Values::Int64(out) | Values::Timestamp(out) | Values::Time(out) => {
            for row in 0..num_values {
                out.push(if is_valid(row) {
                    i64::from_le_bytes(take_array(bytes, &mut position)?)
                } else {
                    0
                });
            }
        }
        Values::Float32(out) => {
            for row in 0..num_values {
                out.push(if is_valid(row) {
                    f32::from_le_bytes(take_array(bytes, &mut position)?)
                } else {
                    0.0
                });
            }
        }
        Values::Float64(out) => {
            for row in 0..num_values {
                out.push(if is_valid(row) {
                    f64::from_le_bytes(take_array(bytes, &mut position)?)
                } else {
                    0.0
                });
            }
        }
        Values::Binary(out) => {
            for row in 0..num_values {
                out.push(if is_valid(row) {
                    take_byte_array(bytes, &mut position)?.to_vec()
                } else {
                    Vec::new()
                });
            }
        }
        Values::String(out) => {
            for row in 0..num_values {
                out.push(if is_valid(row) {
                    let value = take_byte_array(bytes, &mut position)?;
                    core::str::from_utf8(value)
                        .map_err(|_| Error::InvalidFile {
                            reason: "string value is not valid utf-8",
                        })?
                        .to_string()
                } else {
                    String::new()
                });
            }
        }
        Values::Variant(_) => {
            unreachable!("never happens: a variant column is decoded per leaf column")
        }
    }
    if position != bytes.len() {
        return Err(Error::InvalidFile {
            reason: "page has bytes left after its values",
        });
    }
    Ok(())
}
