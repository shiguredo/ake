//! `reader` モジュールのエラーパスを検証する単体テスト。
//!
//! 書いたファイルが同じ内容として読み戻せることは、Property-Based Testing で確かめている。

use ake::parquet::column::{Column, ColumnBatch, VariantValue};
use ake::parquet::compression::Compression;
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::error::Error;
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};

/// `value` (INT64) と、NULL を許容する `label` (STRING) を持つ、3 行の小さなファイルを作る。
fn small_file(compression: Compression) -> Vec<u8> {
    let schema = Schema::new(vec![
        Field::new("value", DataType::Int64),
        Field::nullable("label", DataType::String),
    ])
    .expect("スキーマは正しい");
    let options = EncoderOptions {
        compression,
        ..EncoderOptions::default()
    };
    let mut encoder = ParquetEncoder::new(schema, options);
    let label = Column::string(vec!["a".to_string(), String::new(), "ccc".to_string()])
        .with_validity(vec![true, false, true])
        .expect("有効フラグは正しい");
    let batch =
        ColumnBatch::new(vec![Column::int64(vec![1, 2, 3]), label]).expect("バッチは正しい");
    encoder.append_batch(&batch).expect("追加できる");
    encoder.finish().expect("終了できる");
    encoder.drain()
}

/// 辞書の値として書かれる、Variant のメタデータ。同じ形の値は、同じメタデータを持つ。
const METADATA: [u8; 6] = [0x01, 0x01, 0x00, 0x01, b'k', 0x00];

/// `payload` (VARIANT) を持つ、3 行の小さなファイルを作る。
///
/// 3 行のメタデータが同じであるため、`metadata` のカラムは辞書エンコーディングになる。
/// 辞書ページは値を 1 つ持ち、Data Page は「ビット幅 1、長さ 3 の RLE Run、番号 0」になる。
fn dictionary_file(compression: Compression) -> Vec<u8> {
    let schema =
        Schema::new(vec![Field::new("payload", DataType::Variant)]).expect("スキーマは正しい");
    let options = EncoderOptions {
        compression,
        ..EncoderOptions::default()
    };
    let mut encoder = ParquetEncoder::new(schema, options);
    let values = (0..3u8)
        .map(|value| VariantValue::from_encoded(METADATA.to_vec(), vec![0x0C, value]))
        .collect();
    let batch = ColumnBatch::new(vec![Column::variant(values)]).expect("バッチは正しい");
    encoder.append_batch(&batch).expect("追加できる");
    encoder.finish().expect("終了できる");
    encoder.drain()
}

/// ファイルを読み、すべての Row Group を読み終えられるかどうかを返す。
fn read_all(bytes: &[u8]) -> Result<u64, Error> {
    let reader = ParquetReader::new(bytes)?;
    let mut rows = 0;
    for index in 0..reader.num_row_groups() {
        rows += reader.read_row_group(index, 1024)?.num_rows() as u64;
    }
    assert_eq!(rows, reader.num_rows(), "読んだ行数が Footer と一致しない");
    Ok(rows)
}

/// バイト列の中から、並びが最初に現れる位置を探す。
fn find(bytes: &[u8], pattern: &[u8]) -> usize {
    bytes
        .windows(pattern.len())
        .position(|window| window == pattern)
        .expect("探している並びがファイルにある")
}

/// 短すぎるバイト列と、Magic Bytes のないバイト列は拒否される。
#[test]
fn short_input_and_missing_magic_are_rejected() {
    for bytes in [&b""[..], b"PAR1", b"PAR1PAR1", b"PAR1\0\0\0PAR1"] {
        assert_eq!(
            ParquetReader::new(bytes).err(),
            Some(Error::InvalidFile {
                reason: "file is too short"
            }),
            "入力: {bytes:?}"
        );
    }
    let file = small_file(Compression::Uncompressed);
    for position in [0, file.len() - 1] {
        let mut broken = file.clone();
        broken[position] ^= 0xFF;
        assert_eq!(
            ParquetReader::new(&broken).err(),
            Some(Error::InvalidFile {
                reason: "file does not start and end with the magic bytes"
            })
        );
    }
}

/// Footer の長さがファイルに収まらない場合は拒否される。
#[test]
fn footer_length_must_fit_in_the_file() {
    let mut file = small_file(Compression::Uncompressed);
    let length_position = file.len() - 8;
    // データ本体の先頭の Magic Bytes まで含む長さと、ファイルより長い長さ
    for length in [(length_position - 3) as u32, u32::MAX] {
        file[length_position..length_position + 4].copy_from_slice(&length.to_le_bytes());
        assert_eq!(
            ParquetReader::new(&file).err(),
            Some(Error::InvalidFile {
                reason: "footer length exceeds the file size"
            })
        );
    }
    // Row Group のないファイルは、Footer がデータ本体の直後から始まる。これは読める
    let schema = Schema::new(vec![Field::new("value", DataType::Int64)]).expect("スキーマは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    encoder.finish().expect("終了できる");
    assert_eq!(read_all(&encoder.drain()), Ok(0));
}

/// 途中で切れたファイルは、どこで切れていても拒否される。
#[test]
fn truncated_files_are_rejected() {
    for compression in [Compression::Uncompressed, Compression::Zstd] {
        let file = small_file(compression);
        assert_eq!(read_all(&file), Ok(3));
        for len in 0..file.len() {
            assert!(
                read_all(&file[..len]).is_err(),
                "{len} バイトで切れたファイルが読めてしまった"
            );
        }
        // 末尾に余分なバイトが付いたファイルも、Footer の位置がずれるため読めない
        let mut longer = file.clone();
        longer.push(0);
        assert!(read_all(&longer).is_err());
    }
}

/// どの 1 バイトを書き換えても、パニックせず、エラーか読み出しの結果を返す。
///
/// 書き換えた結果が正しいファイルになることもある (値のバイトを書き換えた場合など)。
/// ここでは、壊れた入力で止まらないことだけを確かめる。
#[test]
fn single_byte_corruption_never_panics() {
    let files = [Compression::Uncompressed, Compression::Zstd]
        .into_iter()
        .flat_map(|compression| [small_file(compression), dictionary_file(compression)]);
    for file in files {
        let mut rejected = 0usize;
        for position in 0..file.len() {
            for value in [
                0x00,
                0x01,
                0x7F,
                0x80,
                0xFF,
                file[position] ^ 0x01,
                file[position] ^ 0x10,
            ] {
                let mut broken = file.clone();
                broken[position] = value;
                if read_all(&broken).is_err() {
                    rejected += 1;
                }
            }
        }
        // ほとんどの書き換えは、矛盾として検出される
        assert!(
            rejected > file.len(),
            "検出された書き換えが少なすぎる: {rejected}"
        );
    }
}

/// このエンコーダーが書かない形のファイルは、中身を推測して読まずに拒否される。
#[test]
fn unsupported_shapes_are_rejected() {
    let file = small_file(Compression::Uncompressed);
    let unsupported = |reason: &'static str| Err(Error::UnsupportedFile { reason });

    // ページの種類: 最初のページヘッダーは、先頭の Magic Bytes の直後にある。
    // フィールド 1 (type) の値を、DATA_PAGE (0) から DATA_PAGE_V2 (3) にする
    let mut broken = file.clone();
    assert_eq!(
        &broken[4..6],
        [0x15, 0x00],
        "ページヘッダーの先頭が想定と違う"
    );
    broken[5] = 0x06;
    assert_eq!(read_all(&broken), unsupported("page type is not supported"));

    // ページの種類とヘッダーの食い違い: 種類だけを DICTIONARY_PAGE (2) にすると、
    // Data Page のヘッダーを持つ辞書ページになる
    let mut broken = file.clone();
    broken[5] = 0x04;
    assert_eq!(
        read_all(&broken),
        Err(Error::InvalidFile {
            reason: "page header does not match its page type"
        })
    );

    // エンコーディング: Data Page のヘッダーの encoding を、PLAIN (0) から
    // DELTA_BINARY_PACKED (5) にする。num_values は 3 (ZigZag で 6) である
    let mut broken = file.clone();
    let position = find(
        &broken,
        &[0x2C, 0x15, 0x06, 0x15, 0x00, 0x15, 0x06, 0x15, 0x06],
    );
    broken[position + 4] = 0x0A;
    assert_eq!(
        read_all(&broken),
        unsupported("page encoding is not supported")
    );

    // 圧縮方式: Column Chunk のメタデータで、カラム名 "value" の直後にある codec を、
    // UNCOMPRESSED (0) から SNAPPY (1) にする
    let mut broken = file.clone();
    let position = find(
        &broken,
        &[0x19, 0x18, 0x05, b'v', b'a', b'l', b'u', b'e', 0x15, 0x00],
    );
    broken[position + 9] = 0x02;
    assert_eq!(
        read_all(&broken),
        unsupported("compression codec is not supported")
    );

    // 知らないフィールド: Footer のメタデータの末尾に、フィールド 8 (暗号化の方式) を
    // 中身のない構造体として足す。メタデータの長さも 2 バイト増やす
    let mut broken = file.clone();
    let length_position = broken.len() - 8;
    let length = u32::from_le_bytes(
        broken[length_position..length_position + 4]
            .try_into()
            .expect("長さフィールドは 4 バイトである"),
    );
    assert_eq!(
        broken[length_position - 1],
        0x00,
        "メタデータが STOP で終わっていない"
    );
    broken.splice(length_position - 1..length_position - 1, [0x1C, 0x00]);
    let length_position = length_position + 2;
    broken[length_position..length_position + 4].copy_from_slice(&(length + 2).to_le_bytes());
    assert_eq!(
        read_all(&broken),
        unsupported("file metadata has a field this reader does not support")
    );
}

/// Zstandard のページが壊れている場合は拒否される。
#[test]
fn corrupted_zstandard_page_is_rejected() {
    let file = small_file(Compression::Zstd);
    // Zstandard のフレームは Magic Number (0xFD2FB528) で始まる。これを壊す
    let position = find(&file, &[0x28, 0xB5, 0x2F, 0xFD]);
    let mut broken = file.clone();
    broken[position] = 0x29;
    assert_eq!(
        read_all(&broken),
        Err(Error::InvalidFile {
            reason: "page is not valid zstandard data"
        })
    );
}

/// 辞書エンコーディングのページの、番号の並びが正しくない場合は拒否される。
#[test]
fn malformed_dictionary_indices_are_rejected() {
    let file = dictionary_file(Compression::Uncompressed);
    assert_eq!(read_all(&file), Ok(3));

    // 辞書ページの本体は、長さ (4 バイト) とメタデータである。その後ろにある Data Page の
    // 本体は「ビット幅 1、ヘッダー 6 (長さ 3 の RLE Run)、番号 0」の 3 バイトである
    let entries = find(&file, &METADATA);
    let indices = entries + METADATA.len() + find(&file[entries + METADATA.len()..], &[1, 6, 0]);
    let patched = |offset: usize, value: u8| {
        let mut broken = file.clone();
        broken[indices + offset] = value;
        read_all(&broken)
    };
    let invalid = |reason: &'static str| Err(Error::InvalidFile { reason });

    // 辞書にない番号
    assert_eq!(patched(2, 1), invalid("dictionary index is out of range"));
    // 上限を超えるビット幅
    assert_eq!(patched(0, 33), invalid("dictionary indices are malformed"));
    // 行数より長い Run と、長さ 0 の Run
    assert_eq!(patched(1, 8), invalid("dictionary indices are malformed"));
    assert_eq!(patched(1, 0), invalid("dictionary indices are malformed"));
    // 行数より短い Run。続きの Run がない
    assert_eq!(patched(1, 4), invalid("dictionary indices are malformed"));
    // このエンコーダーが書かない Bit-Packed Run
    assert_eq!(
        patched(1, 7),
        Err(Error::UnsupportedFile {
            reason: "dictionary indices use a bit-packed run"
        })
    );

    // 辞書の値の長さを 1 つ大きくすると、辞書ページの中に収まらなくなる
    let mut broken = file.clone();
    broken[entries - 4] += 1;
    assert_eq!(read_all(&broken), invalid("dictionary page is malformed"));
}
