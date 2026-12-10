//! Apache Avro の Object Container File (OCF) を、Iceberg の manifest を書くために
//! 必要な範囲で実装する。
//!
//! 根拠: Apache Avro Specification 1.12.0 の "Object Container Files" 節と
//! "Binary Encoding" 節。仕様はバージョン付きだが、将来変更される可能性はある。
//!
//! この実装は汎用の Avro 実装ではない。Iceberg の manifest と manifest list を書くために、
//! 次の制限を置いている。
//!
//! - codec は null のみであり、圧縮しない
//! - レコードは呼び出し側がバイナリ表現にしたものを連結するだけで、スキーマから
//!   汎用に値を組み立てない
//! - スキーマは呼び出し側が渡す固定のものである

use alloc::vec::Vec;

/// Avro のバイナリ表現を組み立てるバッファ。
///
/// Avro の int と long は同じ可変長整数 (zigzag) の表現を使う。
#[derive(Debug, Default)]
pub(crate) struct AvroBuffer {
    /// 組み立てたバイト列。
    bytes: Vec<u8>,
}

impl AvroBuffer {
    /// バイト列をそのまま書く。
    pub(crate) fn write_bytes(&mut self, value: &[u8]) {
        self.bytes.extend_from_slice(value);
    }

    /// Avro の long を zigzag 符号化して書く。
    ///
    /// 符号付き 64 bit の値を、最下位ビットに符号を移した符号なし 64 bit の値にしてから、
    /// 7 bit ずつ可変長で書く。
    pub(crate) fn write_long(&mut self, value: i64) {
        // zigzag は (値 << 1) ^ (値 >> 63) であり、負の値では絶対値のビット反転になる。
        // シフトは符号なしで行い、符号拡張した最上位ビットとの排他的論理和を取る。
        let mut remaining = ((value as u64) << 1) ^ ((value >> 63) as u64);
        while remaining > 0x7f {
            self.bytes.push((remaining as u8 & 0x7f) | 0x80);
            remaining >>= 7;
        }
        self.bytes.push(remaining as u8);
    }

    /// Avro の int を書く。int と long は同じ可変長整数の表現を使う。
    pub(crate) fn write_int(&mut self, value: i32) {
        self.write_long(i64::from(value));
    }

    /// Avro の string を書く。長さは UTF-8 にしたときのバイト数である。
    pub(crate) fn write_string(&mut self, value: &str) {
        self.write_sized(value.as_bytes());
    }

    /// union の null を書く。union の先頭が null であるスキーマだけで使う。
    /// Avro の boolean を書く。
    pub(crate) fn write_boolean(&mut self, value: bool) {
        self.write_bytes(&[u8::from(value)]);
    }

    pub(crate) fn write_null(&mut self) {
        self.write_long(0);
    }

    /// Avro の array を書き始める。要素は呼び出し側が続けて書く。
    pub(crate) fn write_array_start(&mut self, count: usize) {
        // 長さは i64 で書く。スライスやコレクションの長さは isize の範囲に収まるため、
        // i64 を超えることはない
        self.write_long(i64::try_from(count).expect("collection length always fits in i64"));
    }

    /// Avro の array を書き終える。要素のあとに 0 を書く。
    pub(crate) fn write_array_end(&mut self) {
        self.write_long(0);
    }

    /// 書き込んだ内容をバイト列にする。
    pub(crate) fn into_vec(self) -> Vec<u8> {
        self.bytes
    }

    /// 長さを書いてからバイト列を書く。
    fn write_sized(&mut self, value: &[u8]) {
        // 長さは i64 で書く。スライスの長さは isize の範囲に収まるため、i64 を超えない
        self.write_long(i64::try_from(value.len()).expect("slice length always fits in i64"));
        self.write_bytes(value);
    }
}

/// OCF に書く内容。
#[derive(Debug)]
pub(crate) struct ObjectContainerFile<'a> {
    /// OCF のヘッダーに書く Avro スキーマ。
    pub(crate) schema: &'a str,
    /// OCF のヘッダーに書く追加のメタデータ。並び順のまま書く。
    pub(crate) metadata: &'a [(&'a str, &'a str)],
    /// ブロックに書くレコード。それぞれが Avro のバイナリ表現である。
    pub(crate) records: &'a [Vec<u8>],
    /// ブロックの区切りに使う 16 バイトの同期マーカー。
    pub(crate) sync: &'a [u8; 16],
}

/// OCF のヘッダーのメタデータを書く。
///
/// Avro の map は、要素数の符号付き可変長整数、キーと値の並び、0 の順に書く。
/// 値の型は bytes だが、表現は string と同じ長さ付きのバイト列である。
fn write_metadata(buffer: &mut AvroBuffer, metadata: &[(&str, &str)]) {
    buffer.write_array_start(metadata.len());
    for (key, value) in metadata {
        buffer.write_string(key);
        buffer.write_string(value);
    }
    buffer.write_array_end();
}

/// OCF を組み立てる。
///
/// ヘッダーは magic、メタデータ、同期マーカーである。その後に、レコード数とブロックの
/// バイト数を持つブロックを 1 つ書き、最後に同期マーカーをもう一度書く。
///
/// レコードが 0 件でも、0 件のブロック (レコード数 0、バイト数 0、同期マーカー) を書く。
/// Avro の仕様はデータブロックを「1 つ以上」と定めており、0 件のファイルはヘッダーだけでも
/// よいが、既存の読み手 (DuckDB と E2E) との互換を優先して、書き出し済みの形式を保つ。
pub(crate) fn write_object_container_file(container: &ObjectContainerFile<'_>) -> Vec<u8> {
    let mut output = AvroBuffer::default();
    // magic は "Obj" とバージョン 1 である。長さは書かない
    output.write_bytes(b"Obj\x01");
    // avro.schema と avro.codec はヘッダーに必ず書く。呼び出し側のメタデータを先に置き、
    // それらのキーが重複した場合でも読み手が後勝ちで解釈できるようにする
    let mut metadata = container.metadata.to_vec();
    metadata.push(("avro.schema", container.schema));
    metadata.push(("avro.codec", "null"));
    write_metadata(&mut output, &metadata);
    output.write_bytes(container.sync);
    // レコードは 1 つのブロックにまとめる
    let mut block = AvroBuffer::default();
    for record in container.records {
        block.write_bytes(record);
    }
    let block = block.into_vec();
    // ブロックのレコード数とバイト数は、array の要素数ではなく単なる long である
    output.write_long(
        i64::try_from(container.records.len()).expect("record count always fits in i64"),
    );
    output.write_long(i64::try_from(block.len()).expect("block length always fits in i64"));
    output.write_bytes(&block);
    output.write_bytes(container.sync);
    output.into_vec()
}

#[cfg(test)]
mod tests {
    use super::{AvroBuffer, ObjectContainerFile, write_object_container_file};
    use alloc::collections::BTreeMap;
    use alloc::string::String;
    use alloc::vec;

    /// zigzag 符号化された long を 1 つ読み、値と読んだバイト数を返す。
    fn decode_long(bytes: &[u8]) -> (i64, usize) {
        let mut shift = 0;
        let mut value: u64 = 0;
        for (index, byte) in bytes.iter().enumerate() {
            value |= u64::from(byte & 0x7f) << shift;
            // 最上位ビットが 0 なら、このバイトが最後である
            if byte & 0x80 == 0 {
                let value = ((value >> 1) as i64) ^ -((value & 1) as i64);
                return (value, index + 1);
            }
            shift += 7;
        }
        panic!("Avro の long が途中で終わっている");
    }

    #[test]
    fn long_uses_zigzag_variable_length_encoding() {
        // 根拠: Apache Avro Specification 1.12.0 の "Binary Encoding" 節にある例と、
        // 64 bit の両端の値
        let cases = [
            (0i64, vec![0x00]),
            (-1, vec![0x01]),
            (1, vec![0x02]),
            (-2, vec![0x03]),
            (2, vec![0x04]),
            (-64, vec![0x7f]),
            (64, vec![0x80, 0x01]),
            (
                i64::MAX,
                vec![0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
            ),
            (
                i64::MIN,
                vec![0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
            ),
        ];
        for (value, expected) in cases {
            let mut buffer = AvroBuffer::default();
            buffer.write_long(value);
            let bytes = buffer.into_vec();
            assert_eq!(bytes, expected, "long の表現が仕様と違う: 値={value}");
            assert_eq!(
                decode_long(&bytes),
                (value, bytes.len()),
                "long を読み戻せない: 値={value}"
            );
        }
    }

    #[test]
    fn string_length_is_the_utf8_byte_length() {
        // Avro の string の長さは、文字数ではなく UTF-8 にしたときのバイト数である
        let mut buffer = AvroBuffer::default();
        buffer.write_string("あa");
        // 長さの 4 は zigzag で 8 になる
        assert_eq!(
            buffer.into_vec(),
            vec![0x08, 0xe3, 0x81, 0x82, 0x61],
            "string の長さが UTF-8 のバイト数になっていない"
        );
    }

    #[test]
    fn container_file_has_header_and_one_block() {
        let sync = [0x5a; 16];
        let records = vec![vec![0x02], vec![0x04]];
        let bytes = write_object_container_file(&ObjectContainerFile {
            schema: "long",
            metadata: &[("key", "value")],
            records: &records,
            sync: &sync,
        });

        // 先頭は magic の "Obj" とバージョン 1 である
        assert_eq!(&bytes[..4], b"Obj\x01", "magic が違う");
        let mut offset = 4;
        // ヘッダーのメタデータは map であり、キーと値の並びのあとに 0 を書く。
        // 渡した key に加えて avro.schema と avro.codec が必ず入る
        let (count, read) = decode_long(&bytes[offset..]);
        assert_eq!(count, 3, "メタデータの要素数が違う");
        offset += read;
        let mut metadata = BTreeMap::new();
        for _ in 0..count {
            let (length, read) = decode_long(&bytes[offset..]);
            offset += read;
            let key = String::from(
                core::str::from_utf8(&bytes[offset..offset + length as usize])
                    .expect("キーが UTF-8 でない"),
            );
            offset += length as usize;
            let (length, read) = decode_long(&bytes[offset..]);
            offset += read;
            let value = String::from(
                core::str::from_utf8(&bytes[offset..offset + length as usize])
                    .expect("値が UTF-8 でない"),
            );
            offset += length as usize;
            metadata.insert(key, value);
        }
        let (end, read) = decode_long(&bytes[offset..]);
        offset += read;
        assert_eq!(end, 0, "メタデータの終端の 0 が無い");
        assert_eq!(metadata.get("key").map(String::as_str), Some("value"));
        assert_eq!(
            metadata.get("avro.schema").map(String::as_str),
            Some("long")
        );
        assert_eq!(metadata.get("avro.codec").map(String::as_str), Some("null"));
        // ヘッダーのあとに同期マーカーがある
        assert_eq!(
            &bytes[offset..offset + 16],
            &sync,
            "ヘッダーの同期マーカーが違う"
        );
        offset += 16;
        // ブロックはレコード数、バイト数、レコードの連結、同期マーカーの順である
        let (record_count, read) = decode_long(&bytes[offset..]);
        offset += read;
        assert_eq!(record_count, 2, "ブロックのレコード数が違う");
        let (block_length, read) = decode_long(&bytes[offset..]);
        offset += read;
        assert_eq!(block_length, 2, "ブロックのバイト数が違う");
        assert_eq!(
            &bytes[offset..offset + 2],
            &[0x02, 0x04],
            "ブロックの内容が違う"
        );
        offset += 2;
        assert_eq!(
            &bytes[offset..offset + 16],
            &sync,
            "ブロックの同期マーカーが違う"
        );
        offset += 16;
        assert_eq!(offset, bytes.len(), "OCF の後ろに余分なバイトがある");
    }
}
