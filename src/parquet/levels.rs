//! Definition Level を RLE / Bit-Packing Hybrid でエンコードし、復号する。
//!
//! Definition Level は、値が NULL かどうかと、NULL を許容する親がどこまで存在するかを
//! 表す。フラットなスキーマの NULL を許容するカラムでは、行ごとに 0 (NULL) か 1 (値がある)
//! のどちらかであり、ビット幅は 1 である。VARIANT を Shredding したカラムでは、
//! グループの階層だけ Definition Level が深くなり、最大値は 3 になる。
//!
//! 根拠: Apache Parquet Format の Encodings.md
//! "Run Length Encoding / Bit-Packing Hybrid (RLE = 3)"。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::vec::Vec;

use crate::parquet::error::Error;
use crate::parquet::varint;

/// Data Page (V1) で Definition Level の前に置く、長さフィールドのバイト数。
const LENGTH_PREFIX_LEN: usize = 4;

/// Bit-Packed Run の 1 グループに含まれる値の個数。
const GROUP_SIZE: usize = 8;

/// Definition Level の最大値から、1 値を表すのに必要なビット幅 (1 から 8) を返す。
///
/// ビット幅は、最大値を含む値の個数 (`max_def + 1`) を表せる最小のビット数である。
/// 最大値が 0 の場合は、値が 1 つしかないため 1 ビットとする。
pub(crate) fn bit_width(max_def: u8) -> u8 {
    let width = u8::BITS - max_def.leading_zeros();
    u8::try_from(width.max(1)).expect("never fails: a bit width is at most 8")
}

/// Definition Level を RLE / Bit-Packing Hybrid でエンコードし、`out` の末尾へ追記する。
///
/// Data Page (V1) の形式に合わせて、先頭にリトルエンディアン 4 バイトでエンコード後の
/// 長さを置く。
///
/// `max_def` は Definition Level の最大値であり、`levels` の要素はこれ以下でなければ
/// ならない。
///
/// すべての値が同じ場合は RLE Run 1 つに、そうでない場合は Bit-Packed Run 1 つにする。
/// 値のある行と NULL の行が細かく混ざる並びを Bit-Packed Run にしておけば、1 行あたり
/// ビット幅を超えることはない。
///
/// # Panics
///
/// エンコード後の長さが 32 bit に収まらない場合はパニックする。
/// エンコーダーがローグループのサイズを制限しているため、そのような入力は渡されない。
pub(crate) fn encode_definition_levels(levels: &[u8], max_def: u8, out: &mut Vec<u8>) {
    debug_assert!(levels.iter().all(|level| *level <= max_def));
    let width = bit_width(max_def);
    let length_position = out.len();
    out.extend_from_slice(&[0; LENGTH_PREFIX_LEN]);
    let start = out.len();

    let first = levels.first().copied().unwrap_or(0);
    if levels.iter().all(|level| *level == first) {
        // RLE Run: ヘッダーは「繰り返し回数 << 1」、続けて値を必要なバイト数で書く
        varint::write(out, (levels.len() as u64) << 1);
        out.extend_from_slice(&first.to_le_bytes()[..value_bytes(width)]);
    } else {
        // Bit-Packed Run: ヘッダーは「(グループ数 << 1) | 1」、続けて 8 値ずつ
        // 最下位ビットから詰めたバイトを並べる。最後のグループの余りは 0 で埋める
        let groups = levels.len().div_ceil(GROUP_SIZE);
        varint::write(out, ((groups as u64) << 1) | 1);
        let mut buffer = 0u64;
        let mut bits = 0u32;
        let mut index = 0;
        for _ in 0..groups {
            for _ in 0..GROUP_SIZE {
                let level = levels.get(index).copied().unwrap_or(0);
                index += 1;
                buffer |= u64::from(level) << bits;
                bits += u32::from(width);
                while bits >= 8 {
                    out.push((buffer & 0xFF) as u8);
                    buffer >>= 8;
                    bits -= 8;
                }
            }
        }
        debug_assert_eq!(bits, 0);
    }

    let length = u32::try_from(out.len() - start)
        .expect("never fails: the row group size limit keeps the level data within 32 bits");
    out[length_position..start].copy_from_slice(&length.to_le_bytes());
}

/// Definition Level を表すのに、1 値あたり何バイト使うかを返す。
///
/// ビット幅は 8 以下であるため、常に 1 バイトになる。
fn value_bytes(width: u8) -> usize {
    usize::from(width).div_ceil(8)
}

/// Definition Level が正しくないことを表すエラーを作る。
fn malformed() -> Error {
    Error::InvalidFile {
        reason: "definition levels are malformed",
    }
}

/// Data Page (V1) の先頭にある Definition Level を復号し、行ごとの値を `levels` の末尾へ
/// 追加する。読んだバイト数 (長さフィールドを含む) を返す。
///
/// `num_values` は、ページが持つ行数である。`max_def` は Definition Level の最大値であり、
/// ビット幅と、値として許される上限を決める。RLE Run と Bit-Packed Run が、どのような
/// 並びで何個あってもよい。
///
/// 以下の場合はエラーを返す。このとき `levels` に追加した分は取り除かない。
///
/// - バイト列が途中で終わっている
/// - 値が `max_def` を超えている
/// - Run が表す行数が `num_values` に足りない、または RLE Run が `num_values` を超えている
/// - 長さフィールドが示す範囲に、`num_values` 行を表し終えた後のバイトが残っている
pub(crate) fn decode_definition_levels(
    bytes: &[u8],
    num_values: usize,
    max_def: u8,
    levels: &mut Vec<u8>,
) -> Result<usize, Error> {
    let width = bit_width(max_def);
    let prefix = bytes.get(..LENGTH_PREFIX_LEN).ok_or_else(malformed)?;
    let length = u32::from_le_bytes(
        prefix
            .try_into()
            .expect("never fails: the slice has exactly four bytes"),
    );
    let length = usize::try_from(length).map_err(|_| malformed())?;
    let end = LENGTH_PREFIX_LEN
        .checked_add(length)
        .ok_or_else(malformed)?;
    let data = bytes.get(LENGTH_PREFIX_LEN..end).ok_or_else(malformed)?;

    let mut position = 0;
    let mut remaining = num_values;
    while remaining > 0 {
        let header = varint::read(data, &mut position).ok_or_else(malformed)?;
        let count = usize::try_from(header >> 1).map_err(|_| malformed())?;
        if header & 1 == 0 {
            // RLE Run: 続く `value_bytes` バイトの値を count 回繰り返す
            let size = value_bytes(width);
            let run_end = position.checked_add(size).ok_or_else(malformed)?;
            let run = data.get(position..run_end).ok_or_else(malformed)?;
            position = run_end;
            let value = run[0];
            if value > max_def || count > remaining {
                return Err(malformed());
            }
            for _ in 0..count {
                levels.push(value);
            }
            remaining -= count;
        } else {
            // Bit-Packed Run: count グループ (1 グループ 8 値) が、1 値 `width` ビットで続く。
            // 最後のグループは、行数を超える分が 0 で埋められている
            let run_length = count
                .checked_mul(usize::from(width))
                .ok_or_else(malformed)?;
            let run_end = position.checked_add(run_length).ok_or_else(malformed)?;
            let run = data.get(position..run_end).ok_or_else(malformed)?;
            position = run_end;
            let values = count.checked_mul(GROUP_SIZE).ok_or_else(malformed)?;
            for index in 0..values {
                if remaining == 0 {
                    break;
                }
                let level = packed_value(run, index * usize::from(width), width)?;
                if level > max_def {
                    return Err(malformed());
                }
                levels.push(level);
                remaining -= 1;
            }
        }
    }
    if position != data.len() {
        return Err(malformed());
    }
    Ok(end)
}

/// Bit-Packed Run の、`bit` ビット目から `width` ビットを読む。
///
/// 値は最下位ビットから詰められており、バイトをまたいでよい。
fn packed_value(run: &[u8], bit: usize, width: u8) -> Result<u8, Error> {
    let mut value = 0u8;
    for offset in 0..usize::from(width) {
        let position = bit + offset;
        let byte = *run.get(position / 8).ok_or_else(malformed)?;
        value |= ((byte >> (position % 8)) & 1) << offset;
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    // 1 ビットの Definition Level を往復できることを確かめる
    #[test]
    fn one_bit_levels_round_trip() {
        let levels = alloc::vec![1, 0, 1, 1, 0, 0, 0, 1, 1, 0];
        let mut encoded = Vec::new();
        encode_definition_levels(&levels, 1, &mut encoded);
        let mut decoded = Vec::new();
        let consumed = decode_definition_levels(&encoded, levels.len(), 1, &mut decoded)
            .expect("1 ビットの Definition Level を復号できる");
        assert_eq!(consumed, encoded.len());
        assert_eq!(decoded, levels);
    }

    // 3 段階の Definition Level を、ビット幅 2 で往復できることを確かめる
    #[test]
    fn two_bit_levels_round_trip() {
        let levels = alloc::vec![2, 1, 2, 2, 0, 3, 2, 1, 3, 2, 0];
        let mut encoded = Vec::new();
        encode_definition_levels(&levels, 3, &mut encoded);
        let mut decoded = Vec::new();
        let consumed = decode_definition_levels(&encoded, levels.len(), 3, &mut decoded)
            .expect("ビット幅 2 の Definition Level を復号できる");
        assert_eq!(consumed, encoded.len());
        assert_eq!(decoded, levels);
    }

    // すべて同じ値の並びが RLE Run で往復できることを確かめる
    #[test]
    fn repeated_levels_round_trip() {
        let levels = alloc::vec![2; 300];
        let mut encoded = Vec::new();
        encode_definition_levels(&levels, 2, &mut encoded);
        let mut decoded = Vec::new();
        decode_definition_levels(&encoded, levels.len(), 2, &mut decoded)
            .expect("RLE Run の Definition Level を復号できる");
        assert_eq!(decoded, levels);
    }

    // 最大値を超える値を持つ Definition Level を拒否することを確かめる
    #[test]
    fn rejects_levels_above_max() {
        let mut encoded = Vec::new();
        encode_definition_levels(&[3], 3, &mut encoded);
        // 最大値を 1 として復号すると、値 3 は範囲外になる
        let mut decoded = Vec::new();
        assert!(decode_definition_levels(&encoded, 1, 1, &mut decoded).is_err());
    }

    // 途中で切れた Definition Level を拒否することを確かめる
    #[test]
    fn rejects_truncated_levels() {
        let mut encoded = Vec::new();
        encode_definition_levels(&[1, 0, 1, 1], 1, &mut encoded);
        encoded.truncate(encoded.len() - 1);
        let mut decoded = Vec::new();
        assert!(decode_definition_levels(&encoded, 4, 1, &mut decoded).is_err());
    }
}
