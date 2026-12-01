//! 可変長のバイト列のカラムを、辞書エンコーディングでエンコードし、復号する。
//!
//! Variant の `metadata` のカラムに使う。`metadata` はキーの辞書であり、同じ形の値が続く
//! 限り、すべての行で同じバイト列になる。辞書エンコーディングでは、異なるバイト列を
//! 辞書ページに 1 回ずつ書き、Data Page には行ごとの辞書の中での位置 (番号) だけを書く。
//!
//! 番号は RLE / Bit-Packing Hybrid で書く。このエンコーダーは RLE Run だけを使う。
//! 同じ番号が続く並びは、長さによらず数バイトになる。番号が 1 行ごとに変わる並びでは
//! Bit-Packed Run より大きくなるが、その場合は辞書エンコーディングを使わない
//! (エンコードした結果が PLAIN より小さくなるときだけ使う)。
//!
//! 根拠: Apache Parquet Format の Encodings.md
//! "Dictionary Encoding (PLAIN_DICTIONARY = 2 and RLE_DICTIONARY = 8)" と
//! "Run Length Encoding / Bit-Packing Hybrid (RLE = 3)"。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::collections::BTreeMap;
use alloc::vec::Vec;

use crate::parquet::error::Error;
use crate::parquet::varint;

/// PLAIN でエンコードした可変長の値の前に置く、長さフィールドのバイト数。
const LENGTH_PREFIX_LEN: usize = 4;

/// 番号のビット幅の上限。
///
/// 根拠: Encodings.md "Dictionary Encoding" の "max bit width = 32"。
const MAX_BIT_WIDTH: u8 = 32;

/// カラムの値から作った辞書と、行ごとの番号。
pub(crate) struct Dictionary<'a> {
    /// 辞書の値。最初に現れた順に並ぶ。
    entries: Vec<&'a [u8]>,
    /// 値のある行ごとの、辞書の中での位置。
    indices: Vec<u32>,
}

impl<'a> Dictionary<'a> {
    /// 値のある行の値の並びから、辞書を作る。
    ///
    /// # Panics
    ///
    /// 異なる値の個数が 32 bit に収まらない場合はパニックする。
    /// エンコーダーが Row Group のサイズを制限しているため、そのような入力は渡されない。
    pub(crate) fn build(values: impl Iterator<Item = &'a [u8]>) -> Self {
        let mut entries: Vec<&'a [u8]> = Vec::new();
        let mut indices = Vec::new();
        let mut positions: BTreeMap<&'a [u8], u32> = BTreeMap::new();
        // 直前の行と同じ値が続くことが多いため、先に直前の値と比べる
        let mut previous: Option<(&'a [u8], u32)> = None;
        for value in values {
            let index = match previous {
                Some((bytes, index)) if bytes == value => index,
                _ => *positions.entry(value).or_insert_with(|| {
                    let index = u32::try_from(entries.len()).expect(
                        "never fails: the row group size limit keeps the entry count within 32 bits",
                    );
                    entries.push(value);
                    index
                }),
            };
            previous = Some((value, index));
            indices.push(index);
        }
        Self { entries, indices }
    }

    /// 辞書の値の個数を返す。
    pub(crate) fn num_entries(&self) -> usize {
        self.entries.len()
    }

    /// 辞書ページの本体 (辞書の値を PLAIN でエンコードしたもの) のバイト数を返す。
    pub(crate) fn entries_len(&self) -> usize {
        self.entries
            .iter()
            .map(|entry| LENGTH_PREFIX_LEN + entry.len())
            .sum()
    }

    /// 辞書ページの本体を `out` の末尾へ追記する。
    ///
    /// 追記されるバイト数は [`Dictionary::entries_len`] の値と一致する。
    ///
    /// # Panics
    ///
    /// 長さが 32 bit に収まらない値が含まれる場合はパニックする。
    /// エンコーダーが Row Group のサイズを制限しているため、そのような値は渡されない。
    pub(crate) fn encode_entries(&self, out: &mut Vec<u8>) {
        for entry in &self.entries {
            let len = u32::try_from(entry.len())
                .expect("never fails: the row group size limit keeps every value within 32 bits");
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(entry);
        }
    }

    /// Data Page に書く番号の並びをエンコードしたときのバイト数を返す。
    pub(crate) fn indices_len(&self) -> usize {
        let value_len = usize::from(bit_width(self.entries.len()).div_ceil(8));
        let mut total = 1;
        for_each_run(&self.indices, |_, run_len| {
            total += varint_len(run_header(run_len)) + value_len;
        });
        total
    }

    /// Data Page に書く番号の並びを `out` の末尾へ追記する。
    ///
    /// 先頭にビット幅を 1 バイトで書き、続けて RLE Run を並べる。追記されるバイト数は
    /// [`Dictionary::indices_len`] の値と一致する。
    pub(crate) fn encode_indices(&self, out: &mut Vec<u8>) {
        let width = bit_width(self.entries.len());
        let value_len = usize::from(width.div_ceil(8));
        out.push(width);
        for_each_run(&self.indices, |index, run_len| {
            // RLE Run: ヘッダーは「繰り返し回数 << 1」、続けて値を、ビット幅を
            // バイト単位に切り上げた長さのリトルエンディアンで書く
            varint::write(out, run_header(run_len));
            out.extend_from_slice(&index.to_le_bytes()[..value_len]);
        });
    }
}

/// 辞書の値の個数から、番号のビット幅を求める。
///
/// 最大の番号 (個数 - 1) を表せる最小の幅である。値が 1 つ以下でも 1 とする。
/// 幅が 0 の並びを読めない実装を避けるためである。
fn bit_width(num_entries: usize) -> u8 {
    let max_index = u32::try_from(num_entries.saturating_sub(1))
        .expect("never fails: the entry count was checked to fit in 32 bits");
    let width = u32::BITS - max_index.leading_zeros();
    // 幅は 32 以下であり、u8 に収まる
    (width as u8).max(1)
}

/// RLE Run のヘッダーの値を返す。
fn run_header(run_len: usize) -> u64 {
    (run_len as u64) << 1
}

/// 可変長整数 (ULEB128) にしたときのバイト数を返す。
fn varint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

/// 同じ番号が続く区間ごとに、番号と区間の長さを関数へ渡す。
fn for_each_run(indices: &[u32], mut visit: impl FnMut(u32, usize)) {
    let mut rest = indices;
    while let Some(first) = rest.first().copied() {
        let run_len = rest.iter().take_while(|index| **index == first).count();
        visit(first, run_len);
        rest = &rest[run_len..];
    }
}

/// 番号の並びが正しくないことを表すエラーを作る。
fn malformed() -> Error {
    Error::InvalidFile {
        reason: "dictionary indices are malformed",
    }
}

/// Data Page に書かれた番号の並びを復号し、`count` 個の番号を返す。
///
/// `bytes` は、番号の並びだけを過不足なく含んでいなければならない。
///
/// 以下の場合はエラーを返す。
///
/// - バイト列が途中で終わっている、または番号を読み終えた後のバイトが残っている
///   ([`Error::InvalidFile`])
/// - ビット幅が上限を超えている、または Run の長さが残りの個数と合わない
///   ([`Error::InvalidFile`])
/// - Bit-Packed Run が含まれている ([`Error::UnsupportedFile`])。このエンコーダーは書かない
pub(crate) fn decode_indices(bytes: &[u8], count: usize) -> Result<Vec<u32>, Error> {
    let (width, runs) = bytes.split_first().ok_or_else(malformed)?;
    if *width > MAX_BIT_WIDTH {
        return Err(malformed());
    }
    let value_len = usize::from(width.div_ceil(8));
    let mut indices = Vec::new();
    let mut position = 0;
    while indices.len() < count {
        let header = varint::read(runs, &mut position).ok_or_else(malformed)?;
        if header & 1 == 1 {
            return Err(Error::UnsupportedFile {
                reason: "dictionary indices use a bit-packed run",
            });
        }
        // 長さ 0 の Run が続くと読み進められなくなるため、拒否する
        let run_len = usize::try_from(header >> 1)
            .ok()
            .filter(|run_len| *run_len > 0 && *run_len <= count - indices.len())
            .ok_or_else(malformed)?;
        let end = position.checked_add(value_len).ok_or_else(malformed)?;
        let value = runs.get(position..end).ok_or_else(malformed)?;
        position = end;
        let mut index = [0u8; 4];
        index[..value_len].copy_from_slice(value);
        let index = u32::from_le_bytes(index);
        // 繰り返しの回数は、呼び出し側が上限を確かめた行数以下である
        indices.resize(indices.len() + run_len, index);
    }
    if position != runs.len() {
        return Err(malformed());
    }
    Ok(indices)
}

/// 辞書ページの本体を復号し、辞書の値を返す。
///
/// `bytes` は、`num_entries` 個の値だけを過不足なく含んでいなければならない。
/// そうでない場合は [`Error::InvalidFile`] を返す。
pub(crate) fn decode_entries(bytes: &[u8], num_entries: usize) -> Result<Vec<&[u8]>, Error> {
    let invalid = || Error::InvalidFile {
        reason: "dictionary page is malformed",
    };
    let mut entries = Vec::new();
    let mut rest = bytes;
    // 値を 1 つ読むたびに 4 バイト以上を消費するため、個数が大きすぎる場合は途中で失敗する
    for _ in 0..num_entries {
        let (len, after) = rest
            .split_first_chunk::<LENGTH_PREFIX_LEN>()
            .ok_or_else(invalid)?;
        let len = usize::try_from(u32::from_le_bytes(*len)).map_err(|_| invalid())?;
        let entry = after.get(..len).ok_or_else(invalid)?;
        entries.push(entry);
        rest = &after[len..];
    }
    if !rest.is_empty() {
        return Err(invalid());
    }
    Ok(entries)
}
