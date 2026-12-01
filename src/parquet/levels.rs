//! Definition Level を RLE / Bit-Packing Hybrid でエンコードし、復号する。
//!
//! フラットなスキーマの NULL を許容するカラムでは、Definition Level は行ごとに
//! 0 (NULL) か 1 (値がある) のどちらかであり、ビット幅は 1 である。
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

/// 行ごとの有効フラグを Definition Level としてエンコードし、`out` の末尾へ追記する。
///
/// Data Page (V1) の形式に合わせて、先頭にリトルエンディアン 4 バイトでエンコード後の
/// 長さを置く。
///
/// すべての行が同じ値の場合は RLE Run 1 つに、そうでない場合は Bit-Packed Run 1 つにする。
/// 値のある行と NULL の行が細かく混ざる並びを Bit-Packed Run にしておけば、1 行あたり
/// 1 bit を超えることはない。
///
/// # Panics
///
/// エンコード後の長さが 32 bit に収まらない場合はパニックする。
/// エンコーダーが Row Group のサイズを制限しているため、そのような入力は渡されない。
pub(crate) fn encode_definition_levels(validity: &[bool], out: &mut Vec<u8>) {
    let length_position = out.len();
    out.extend_from_slice(&[0; LENGTH_PREFIX_LEN]);
    let start = out.len();

    let first = validity.first().copied().unwrap_or(true);
    if validity.iter().all(|valid| *valid == first) {
        // RLE Run: ヘッダーは「繰り返し回数 << 1」、続けて値を 1 バイトで書く
        varint::write(out, (validity.len() as u64) << 1);
        out.push(u8::from(first));
    } else {
        // Bit-Packed Run: ヘッダーは「(グループ数 << 1) | 1」、続けて 8 値ずつ
        // 最下位ビットから詰めたバイトを並べる。最後のグループの余りは 0 で埋める
        let groups = validity.len().div_ceil(GROUP_SIZE);
        varint::write(out, ((groups as u64) << 1) | 1);
        for group in validity.chunks(GROUP_SIZE) {
            let mut byte = 0u8;
            for (bit, valid) in group.iter().enumerate() {
                byte |= u8::from(*valid) << bit;
            }
            out.push(byte);
        }
    }

    let length = u32::try_from(out.len() - start)
        .expect("never fails: the row group size limit keeps the level data within 32 bits");
    out[length_position..start].copy_from_slice(&length.to_le_bytes());
}

/// Definition Level が正しくないことを表すエラーを作る。
fn malformed() -> Error {
    Error::InvalidFile {
        reason: "definition levels are malformed",
    }
}

/// Data Page (V1) の先頭にある Definition Level を復号し、行ごとの有効フラグを
/// `validity` の末尾へ追加する。読んだバイト数 (長さフィールドを含む) を返す。
///
/// `num_values` は、ページが持つ行数である。ビット幅は 1 であり、値は 0 (NULL) か
/// 1 (値がある) でなければならない。RLE Run と Bit-Packed Run が、どのような並びで
/// 何個あってもよい。
///
/// 以下の場合はエラーを返す。このとき `validity` に追加した分は取り除かない。
///
/// - バイト列が途中で終わっている
/// - 値が 1 を超えている
/// - Run が表す行数が `num_values` に足りない、または RLE Run が `num_values` を超えている
/// - 長さフィールドが示す範囲に、`num_values` 行を表し終えた後のバイトが残っている
pub(crate) fn decode_definition_levels(
    bytes: &[u8],
    num_values: usize,
    validity: &mut Vec<bool>,
) -> Result<usize, Error> {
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
            // RLE Run: 続く 1 バイトの値を count 回繰り返す
            let value = *data.get(position).ok_or_else(malformed)?;
            position += 1;
            if value > 1 || count > remaining {
                return Err(malformed());
            }
            for _ in 0..count {
                validity.push(value == 1);
            }
            remaining -= count;
        } else {
            // Bit-Packed Run: count グループ (1 グループ 8 値) が、1 値 1 bit で続く。
            // 最後のグループは、行数を超える分が 0 で埋められている
            let run_end = position.checked_add(count).ok_or_else(malformed)?;
            let run = data.get(position..run_end).ok_or_else(malformed)?;
            position = run_end;
            for byte in run {
                for bit in 0..GROUP_SIZE {
                    if remaining == 0 {
                        break;
                    }
                    validity.push((byte >> bit) & 1 == 1);
                    remaining -= 1;
                }
            }
        }
    }
    if position != data.len() {
        return Err(malformed());
    }
    Ok(end)
}
