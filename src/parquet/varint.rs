//! 符号なし整数を可変長整数 (ULEB128) でエンコードし、復号する。
//!
//! Thrift Compact Protocol と、Parquet の RLE / Bit-Packing Hybrid のヘッダーで使う。
//!
//! 根拠: Apache Thrift の "Thrift Compact protocol encoding" (doc/specs/thrift-compact-protocol.md)
//! の "Integer encoding" と、Apache Parquet Format の Encodings.md
//! "Run Length Encoding / Bit-Packing Hybrid (RLE = 3)"。どちらも将来変更される可能性はある。

use alloc::vec::Vec;

/// 符号なし整数を可変長整数 (ULEB128) にして、`out` の末尾へ追記する。
///
/// 下位の 7 bit から順に 1 バイトずつ書き、続きがあるバイトは最上位ビットを立てる。
/// 64 bit の値は最大で 10 バイトになる。
pub(crate) fn write(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// `bytes` の `*position` から可変長整数 (ULEB128) を 1 つ読み、読んだ分だけ位置を進める。
///
/// 途中でバイト列が終わる場合と、値が 64 bit に収まらない場合は `None` を返す。
pub(crate) fn read(bytes: &[u8], position: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *bytes.get(*position)?;
        *position += 1;
        let payload = u64::from(byte & 0x7F);
        // 10 バイト目に入るのは最上位の 1 bit だけである
        if shift == 63 && payload > 1 {
            return None;
        }
        value |= payload << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}
