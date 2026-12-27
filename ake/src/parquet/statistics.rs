//! Column Chunk 単位の統計情報 (NULL の個数と Min / Max) を求める。
//!
//! 根拠: Apache Parquet Format の `parquet.thrift` (`Statistics` / `ColumnOrder`)。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::vec::Vec;

use crate::parquet::column::{Column, Values};
use crate::parquet::plain::for_each_valid;

/// 統計情報として記録する可変長の値の最大長 (バイト)。
///
/// Min / Max のどちらかがこの長さを超える場合は、その Column Chunk の Min / Max を記録しない。
/// 統計情報は Footer の生成まで保持し続けるため、長い値をそのまま記録すると
/// ローグループの数に比例してメモリ使用量と Footer が膨らんでしまう。
const MAX_VALUE_LEN: usize = 64;

/// PLAIN でエンコードした最小値と最大値。
///
/// 可変長の値は長さフィールドを付けず、データ本体だけを保持する。
#[derive(Debug, Clone)]
pub(crate) struct MinMax {
    /// 最小値。
    pub(crate) min: Vec<u8>,
    /// 最大値。
    pub(crate) max: Vec<u8>,
}

/// Column Chunk 1 つ分の統計情報。
#[derive(Debug, Clone)]
pub(crate) struct Statistics {
    /// NULL の行数。
    pub(crate) null_count: u64,
    /// 最小値と最大値。求められない場合は `None`。
    pub(crate) min_max: Option<MinMax>,
}

/// カラムの統計情報を求める。
///
/// NULL の行は Min / Max の対象にしない。
/// 値の比較は Parquet が物理型と論理型ごとに定める順序 (`TypeDefinedOrder`) に従う。
///
/// 以下の場合は Min / Max を求められない。
///
/// - 値のある行が 1 つもない
/// - 浮動小数点数のカラムで、値のある行がすべて NaN である
/// - 可変長のカラムで、最小値または最大値が長すぎる
/// - Variant のカラムである (エンコード済みのバイト列の大小は、値の大小を表さない)
///
/// Shredding した `typed_value` の葉のカラムは、Variant ではなく対応する Parquet の型の
/// カラムであるため、値の順序で Min / Max を求められる。
pub(crate) fn compute(column: &Column) -> Statistics {
    let validity = column.validity();
    let min_max = match column.values() {
        // false < true の順序で比較する
        Values::Boolean(values) => ordered_min_max(values, validity).map(|(min, max)| MinMax {
            min: [u8::from(min)].to_vec(),
            max: [u8::from(max)].to_vec(),
        }),
        // 符号付き整数として比較する
        Values::Int32(values) | Values::Date(values) => {
            ordered_min_max(values, validity).map(|(min, max)| MinMax {
                min: min.to_le_bytes().to_vec(),
                max: max.to_le_bytes().to_vec(),
            })
        }
        // 時刻と日付の順序は、符号付き整数としての順序である
        // (LogicalTypes.md の TIMESTAMP / TIME / DATE の Sort Order)
        Values::Int64(values) | Values::Timestamp(values) | Values::Time(values) => {
            ordered_min_max(values, validity).map(|(min, max)| MinMax {
                min: min.to_le_bytes().to_vec(),
                max: max.to_le_bytes().to_vec(),
            })
        }
        Values::Float32(values) => float32_min_max(values, validity),
        Values::Float64(values) => float64_min_max(values, validity),
        // 符号なしバイト列の辞書順で比較する。UTF-8 文字列もバイト列として比較する
        Values::Binary(values) => byte_array_min_max(values, validity, Vec::as_slice),
        Values::String(values) => byte_array_min_max(values, validity, |value| value.as_bytes()),
        Values::Variant(_) => None,
    };
    Statistics {
        null_count: column.null_count() as u64,
        min_max,
    }
}

/// カラムの NULL の個数だけを求める。
///
/// Variant の `metadata` と `value` のように、エンコード済みのバイト列の大小が値の大小を
/// 表さないカラムの統計情報に使う。Min / Max は書かない。
pub(crate) fn null_count_only(column: &Column) -> Statistics {
    Statistics {
        null_count: column.null_count() as u64,
        min_max: None,
    }
}

/// 全順序を持つ値の、値のある行の中での最小値と最大値を求める。
fn ordered_min_max<T: Copy + Ord>(values: &[T], validity: Option<&[bool]>) -> Option<(T, T)> {
    let mut range: Option<(T, T)> = None;
    for_each_valid(values, validity, |value| {
        range = Some(match range {
            None => (*value, *value),
            Some((min, max)) => (min.min(*value), max.max(*value)),
        });
    });
    range
}

/// 32 bit 浮動小数点数の、値のある行の中での最小値と最大値を求める。
///
/// `parquet.thrift` の `ColumnOrder` が定める書き込み時の規則に従う。
///
/// - NaN は Min / Max に含めない
/// - 最小値がゼロの場合は符号によらず `-0.0` を記録する
/// - 最大値がゼロの場合は符号によらず `+0.0` を記録する
fn float32_min_max(values: &[f32], validity: Option<&[bool]>) -> Option<MinMax> {
    let mut range: Option<(f32, f32)> = None;
    for_each_valid(values, validity, |value| {
        let value = *value;
        if value.is_nan() {
            return;
        }
        range = Some(match range {
            None => (value, value),
            Some((min, max)) => (
                if value < min { value } else { min },
                if value > max { value } else { max },
            ),
        });
    });
    let (min, max) = range?;
    let min = if min == 0.0 { -0.0 } else { min };
    let max = if max == 0.0 { 0.0 } else { max };
    Some(MinMax {
        min: min.to_le_bytes().to_vec(),
        max: max.to_le_bytes().to_vec(),
    })
}

/// 64 bit 浮動小数点数の、値のある行の中での最小値と最大値を求める。
///
/// 規則は [`float32_min_max`] と同じである。
fn float64_min_max(values: &[f64], validity: Option<&[bool]>) -> Option<MinMax> {
    let mut range: Option<(f64, f64)> = None;
    for_each_valid(values, validity, |value| {
        let value = *value;
        if value.is_nan() {
            return;
        }
        range = Some(match range {
            None => (value, value),
            Some((min, max)) => (
                if value < min { value } else { min },
                if value > max { value } else { max },
            ),
        });
    });
    let (min, max) = range?;
    let min = if min == 0.0 { -0.0 } else { min };
    let max = if max == 0.0 { 0.0 } else { max };
    Some(MinMax {
        min: min.to_le_bytes().to_vec(),
        max: max.to_le_bytes().to_vec(),
    })
}

/// 可変長の値の、値のある行の中での最小値と最大値を求める。
///
/// `as_bytes` は値をバイト列として取り出す関数である。
/// 最小値または最大値が [`MAX_VALUE_LEN`] を超える場合は `None` を返す。
fn byte_array_min_max<T>(
    values: &[T],
    validity: Option<&[bool]>,
    as_bytes: impl Fn(&T) -> &[u8],
) -> Option<MinMax> {
    let mut range: Option<(&[u8], &[u8])> = None;
    match validity {
        None => {
            for value in values {
                range = Some(widen(range, as_bytes(value)));
            }
        }
        Some(validity) => {
            for (value, valid) in values.iter().zip(validity) {
                if *valid {
                    range = Some(widen(range, as_bytes(value)));
                }
            }
        }
    }
    let (min, max) = range?;
    if min.len() > MAX_VALUE_LEN || max.len() > MAX_VALUE_LEN {
        return None;
    }
    Some(MinMax {
        min: min.to_vec(),
        max: max.to_vec(),
    })
}

/// これまでの最小値と最大値の範囲を、新しい値を含むように広げる。
fn widen<'a>(range: Option<(&'a [u8], &'a [u8])>, value: &'a [u8]) -> (&'a [u8], &'a [u8]) {
    match range {
        None => (value, value),
        Some((min, max)) => (min.min(value), max.max(value)),
    }
}
