//! `reader` モジュールのエラーパスを検証する単体テスト。
//!
//! 書いたファイルが同じ内容として読み戻せることは、Property-Based Testing で確かめている。

use ake::parquet::column::{Column, ColumnBatch, Values, VariantValue};
use ake::parquet::compression::Compression;
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::error::Error;
use ake::parquet::reader::{ParquetReader, ReadLimits, read_footer};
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

/// ファイルを読み、すべてのローグループを読み終えられるかどうかを返す。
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
    // ローグループのないファイルは、Footer がデータ本体の直後から始まる。これは読める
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

/// 複数のローグループと、NULL を許容するカラムを持つファイルを作る。
///
/// 2 行ずつのローグループを 3 つ持ち、`value` は 0, 1, 10, 11, 20, 21、
/// `label` は g0, h0, g1, NULL, g2, h2 になる。
fn multi_row_group_file() -> Vec<u8> {
    let schema = Schema::new(vec![
        Field::new("value", DataType::Int64),
        Field::nullable("label", DataType::String),
    ])
    .expect("スキーマは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    for group in 0..3i64 {
        let label = Column::string(vec![format!("g{group}"), format!("h{group}")])
            .with_validity(vec![true, group != 1])
            .expect("有効フラグは正しい");
        let batch = ColumnBatch::new(vec![Column::int64(vec![group * 10, group * 10 + 1]), label])
            .expect("バッチは正しい");
        encoder.append_batch(&batch).expect("追加できる");
        encoder.flush_row_group().expect("ローグループを確定できる");
    }
    encoder.finish().expect("終了できる");
    encoder.drain()
}

/// Footer だけを読むと、行数、行グループ数、スキーマが返る。
#[test]
fn footer_is_read_from_the_tail() {
    let file = multi_row_group_file();
    let info = read_footer(&file, file.len() as u64, 1024 * 1024).expect("Footer を読める");
    assert_eq!(info.num_rows(), 6);
    assert_eq!(info.num_row_groups(), 3);
    assert_eq!(info.row_group_rows(), &[2, 2, 2]);
    assert_eq!(info.schema().fields().len(), 2);
    assert!(info.footer_bytes() > 0);

    // Footer のメタデータと末尾の 8 バイトだけでも読める
    let footer_start = file.len() - 8 - info.footer_bytes();
    let from_tail = read_footer(&file[footer_start..], file.len() as u64, 1024 * 1024)
        .expect("末尾だけからも Footer を読める");
    assert_eq!(from_tail.num_rows(), info.num_rows());
    assert_eq!(from_tail.footer_bytes(), info.footer_bytes());

    // 末尾 8 バイトだけでは、Footer のメタデータが含まれない
    let tail = &file[file.len() - 8..];
    assert_eq!(
        read_footer(tail, file.len() as u64, 1024 * 1024).err(),
        Some(Error::InvalidFile {
            reason: "footer is not in the tail"
        })
    );

    // Footer のサイズの上限を超える
    assert_eq!(
        read_footer(&file, file.len() as u64, 1).err(),
        Some(Error::FooterSizeLimitExceeded {
            size: info.footer_bytes(),
            limit: 1,
        })
    );

    // ファイルの長さが実際より短い
    assert_eq!(
        read_footer(&file, file.len() as u64 - 1, 1024 * 1024).err(),
        Some(Error::InvalidFile {
            reason: "tail is longer than the file"
        })
    );

    // ファイル全体を渡した場合は、先頭と末尾の Magic Bytes を確かめる
    let mut broken = file.clone();
    broken[0] ^= 0xFF;
    assert_eq!(
        read_footer(&broken, broken.len() as u64, 1024 * 1024).err(),
        Some(Error::InvalidFile {
            reason: "file does not start with the magic bytes"
        })
    );
}

/// Footer の読み取りで、境界ごとのエラーを返す。
#[test]
fn footer_errors_are_reported() {
    let file = multi_row_group_file();

    // ファイル全体が 12 バイト未満
    assert_eq!(
        read_footer(&[], 11, 1024 * 1024).err(),
        Some(Error::InvalidFile {
            reason: "file is too short"
        })
    );

    // tail が Footer の末尾 8 バイトを含まない
    assert_eq!(
        read_footer(b"PAR1", 1024, 1024 * 1024).err(),
        Some(Error::InvalidFile {
            reason: "footer is not in the tail"
        })
    );

    // 末尾の Magic Bytes が壊れている
    let mut broken = file.clone();
    let last = broken.len() - 1;
    broken[last] ^= 0xFF;
    assert_eq!(
        read_footer(&broken, broken.len() as u64, 1024 * 1024).err(),
        Some(Error::InvalidFile {
            reason: "file does not end with the magic bytes"
        })
    );

    // 末尾の 8 バイトが指す Footer がファイルより大きい
    let mut broken = file.clone();
    let length_position = broken.len() - 8;
    let too_long = (broken.len() - 8) as u32;
    broken[length_position..length_position + 4].copy_from_slice(&too_long.to_le_bytes());
    assert_eq!(
        read_footer(&broken, broken.len() as u64, 1024 * 1024).err(),
        Some(Error::InvalidFile {
            reason: "footer length exceeds the file size"
        })
    );

    // 上限が 0 の場合は、Footer を読む前に拒否する
    assert_eq!(
        read_footer(&file, file.len() as u64, 0).err(),
        Some(Error::FooterSizeLimitExceeded {
            size: read_footer(&file, file.len() as u64, 1024 * 1024)
                .expect("Footer を読める")
                .footer_bytes(),
            limit: 0,
        })
    );
}

/// Reader の構築時にも Footer のサイズを制限できる。
#[test]
fn reader_can_limit_footer_size() {
    let file = multi_row_group_file();
    let footer_bytes = read_footer(&file, file.len() as u64, 1024 * 1024)
        .expect("Footer を読める")
        .footer_bytes();
    assert_eq!(
        ParquetReader::new_with_footer_limit(&file, 1).err(),
        Some(Error::FooterSizeLimitExceeded {
            size: footer_bytes,
            limit: 1,
        })
    );
    assert!(ParquetReader::new(&file).is_ok());
}

/// 指定したカラムだけが、要求した順に読み出される。
#[test]
fn columns_are_projected_in_the_requested_order() {
    let file = multi_row_group_file();
    let reader = ParquetReader::new(&file).expect("読める");
    let limits = ReadLimits::new(10, 1024 * 1024, 1024 * 1024);
    let batch = reader
        .read_columns(&["label", "value"], &limits)
        .expect("読み出せる");
    assert_eq!(batch.num_rows, 6);
    assert!(!batch.truncated);
    assert_eq!(batch.columns.len(), 2);
    assert_eq!(batch.columns[0].name, "label");
    assert_eq!(batch.columns[0].data_type, DataType::String);
    assert!(batch.columns[0].nullable);
    assert_eq!(
        batch.columns[0].values,
        Values::String(vec![
            "g0".to_string(),
            "h0".to_string(),
            "g1".to_string(),
            String::new(),
            "g2".to_string(),
            "h2".to_string(),
        ])
    );
    assert_eq!(
        batch.columns[0].validity,
        Some(vec![true, true, true, false, true, true])
    );
    assert_eq!(batch.columns[1].name, "value");
    assert_eq!(
        batch.columns[1].values,
        Values::Int64(vec![0, 1, 10, 11, 20, 21])
    );
    assert_eq!(batch.columns[1].validity, None);

    // 同じ名前を複数回指定しても、最初の 1 つだけが返る
    let batch = reader
        .read_columns(&["value", "value"], &limits)
        .expect("読み出せる");
    assert_eq!(batch.columns.len(), 1);
}

/// Variant のカラムも、射影の対象にできる。
#[test]
fn variant_columns_can_be_projected() {
    let file = dictionary_file(Compression::Uncompressed);
    let reader = ParquetReader::new(&file).expect("読める");
    let limits = ReadLimits::new(10, 1024 * 1024, 1024 * 1024);
    let batch = reader
        .read_columns(&["payload"], &limits)
        .expect("読み出せる");
    assert_eq!(batch.columns.len(), 1);
    assert_eq!(batch.columns[0].data_type, DataType::Variant);
    assert_eq!(
        batch.columns[0].values,
        Values::Variant(
            (0..3u8)
                .map(|value| VariantValue::from_encoded(METADATA.to_vec(), vec![0x0C, value]))
                .collect()
        )
    );
}

/// 行数の上限に達すると、ローグループの境界で打ち切られる。
#[test]
fn rows_are_truncated_at_row_group_boundaries() {
    let file = multi_row_group_file();
    let reader = ParquetReader::new(&file).expect("読める");

    // 1 つのローグループが 2 行なので、4 行まで読める
    let batch = reader
        .read_columns(&["value"], &ReadLimits::new(4, 1024 * 1024, 1024 * 1024))
        .expect("読み出せる");
    assert_eq!(batch.num_rows, 4);
    assert!(batch.truncated);
    assert_eq!(batch.columns[0].values, Values::Int64(vec![0, 1, 10, 11]));

    // 1 行だけの上限では、最初のローグループも読まない
    let batch = reader
        .read_columns(&["value"], &ReadLimits::new(1, 1024 * 1024, 1024 * 1024))
        .expect("読み出せる");
    assert_eq!(batch.num_rows, 0);
    assert!(batch.truncated);
    assert!(batch.columns[0].values.is_empty());

    // 上限がファイルの行数と同じなら、打ち切られない
    let batch = reader
        .read_columns(&["value"], &ReadLimits::new(6, 1024 * 1024, 1024 * 1024))
        .expect("読み出せる");
    assert_eq!(batch.num_rows, 6);
    assert!(!batch.truncated);
}

/// カラムを 1 つも指定しない場合は、ページを読まずに行数だけを返す。
#[test]
fn empty_column_selection_reads_no_pages() {
    let file = multi_row_group_file();
    let reader = ParquetReader::new(&file).expect("読める");
    // 1 つの行グループは 2 行なので、5 行の上限でも 4 行で止まる
    let batch = reader
        .read_columns(&[], &ReadLimits::new(5, 0, 0))
        .expect("読み出せる");
    assert_eq!(batch.num_rows, 4);
    assert!(batch.truncated);
    assert!(batch.columns.is_empty());
}

/// 存在しないカラム名は拒否される。
#[test]
fn unknown_column_is_rejected() {
    let file = multi_row_group_file();
    let reader = ParquetReader::new(&file).expect("読める");
    assert_eq!(
        reader
            .read_columns(&["missing"], &ReadLimits::default())
            .err(),
        Some(Error::UnknownColumn {
            name: "missing".to_string()
        })
    );
}

/// ページの展開後のサイズが上限を超える場合は、展開せずに拒否される。
#[test]
fn page_size_limit_is_enforced() {
    let file = multi_row_group_file();
    let reader = ParquetReader::new(&file).expect("読める");
    let error = reader
        .read_columns(&["value"], &ReadLimits::new(10, 1024 * 1024, 1))
        .expect_err("拒否される");
    assert!(
        matches!(error, Error::PageTooLarge { limit: 1, .. }),
        "実際のエラー={error:?}"
    );
}

/// 辞書ページの展開後のサイズも、max_page_bytes で制限される。
#[test]
fn dictionary_page_size_limit_is_enforced() {
    let file = dictionary_file(Compression::Uncompressed);
    let reader = ParquetReader::new(&file).expect("読める");
    let error = reader
        .read_columns(&["payload"], &ReadLimits::new(10, 1024 * 1024, 1))
        .expect_err("拒否される");
    assert!(
        matches!(error, Error::PageTooLarge { limit: 1, .. }),
        "実際のエラー={error:?}"
    );
}

/// 辞書の増幅は、行数分を確保する前に予算で拒否される。
#[test]
fn dictionary_amplification_is_rejected() {
    let schema =
        Schema::new(vec![Field::new("payload", DataType::Variant)]).expect("スキーマは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    let metadata = vec![0u8; 8 * 1024];
    let values = (0..2_000)
        .map(|value| VariantValue::from_encoded(metadata.clone(), vec![0x0C, value as u8]))
        .collect();
    let batch = ColumnBatch::new(vec![Column::variant(values)]).expect("バッチは正しい");
    encoder.append_batch(&batch).expect("追加できる");
    encoder.finish().expect("終了できる");
    let file = encoder.drain();
    let reader = ParquetReader::new(&file).expect("読める");

    // 辞書ページは 8 KiB で maxPageBytes には収まるが、2,000 行分を複写すると
    // maxDecodedBytes を大きく超える。複写前に拒否されることを確かめる
    let error = reader
        .read_columns(&["payload"], &ReadLimits::new(2_000, 1024, 1024 * 1024))
        .expect_err("拒否される");
    assert!(
        matches!(error, Error::DecodedBytesLimitExceeded { limit: 1024 }),
        "実際のエラー={error:?}"
    );
}

/// 辞書の予算は、実際に参照されたエントリの長さで数える。
///
/// 最大エントリ長を全行に掛けると、1 行だけ長いメタデータを持つファイルを
/// 不当に拒否してしまう。
#[test]
fn dictionary_budget_uses_actual_referenced_entries() {
    let schema =
        Schema::new(vec![Field::new("payload", DataType::Variant)]).expect("スキーマは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    let large = vec![0u8; 8 * 1024];
    let small = vec![0u8; 10];
    let values = (0..2_001)
        .map(|index| {
            VariantValue::from_encoded(
                if index == 0 {
                    large.clone()
                } else {
                    small.clone()
                },
                vec![0x0C, index as u8],
            )
        })
        .collect();
    let batch = ColumnBatch::new(vec![Column::variant(values)]).expect("バッチは正しい");
    encoder.append_batch(&batch).expect("追加できる");
    encoder.finish().expect("終了できる");
    let file = encoder.drain();
    let reader = ParquetReader::new(&file).expect("読める");

    // 実際の推定値は 1 MiB 未満である。最大エントリ長を全行に掛けると約 15.6 MiB を
    // 超えるため、このテストは予算の過大評価を検出する
    let batch = reader
        .read_columns(
            &["payload"],
            &ReadLimits::new(2_001, 1024 * 1024, 1024 * 1024),
        )
        .expect("上限内なので読める");
    assert_eq!(batch.num_rows, 2_001);
    assert_eq!(batch.columns[0].values.len(), 2_001);
}

/// 展開したバイト数の合計が上限を超える場合は、展開せずに拒否される。
#[test]
fn decoded_bytes_limit_is_enforced() {
    let file = multi_row_group_file();
    let reader = ParquetReader::new(&file).expect("読める");
    let error = reader
        .read_columns(&["value"], &ReadLimits::new(10, 1, 1024 * 1024))
        .expect_err("拒否される");
    assert!(
        matches!(error, Error::DecodedBytesLimitExceeded { limit: 1 }),
        "実際のエラー={error:?}"
    );
}

/// Variant の後ろにあるスカラーのカラムも、正しい Column Chunk から読める。
#[test]
fn scalar_after_variant_can_be_projected() {
    let schema = Schema::new(vec![
        Field::new("payload", DataType::Variant),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    let payload = vec![
        VariantValue::from_encoded(METADATA.to_vec(), vec![0x0C, 0]),
        VariantValue::from_encoded(METADATA.to_vec(), vec![0x0C, 1]),
    ];
    let batch = ColumnBatch::new(vec![Column::variant(payload), Column::int64(vec![7, 8])])
        .expect("バッチは正しい");
    encoder.append_batch(&batch).expect("追加できる");
    encoder.finish().expect("終了できる");
    let file = encoder.drain();

    let reader = ParquetReader::new(&file).expect("読める");
    let batch = reader
        .read_columns(&["value"], &ReadLimits::new(10, 1024 * 1024, 1024 * 1024))
        .expect("読み出せる");
    assert_eq!(batch.columns.len(), 1);
    assert_eq!(batch.columns[0].name, "value");
    assert_eq!(batch.columns[0].values, Values::Int64(vec![7, 8]));
}

/// 展開後のバイト数ではなく、値の管理領域も含めて上限を数える。
///
/// 短い文字列を大量に持つファイルは、ページのバイト数が小さくても、`String` の
/// 管理領域とヒープの確保でメモリを使う。
#[test]
fn decoded_bytes_limit_counts_string_overhead_across_row_groups() {
    let schema =
        Schema::new(vec![Field::nullable("label", DataType::String)]).expect("スキーマは正しい");
    let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
    for _ in 0..2 {
        let values = (0..100).map(|_| "a".to_string()).collect();
        let batch = ColumnBatch::new(vec![Column::string(values)]).expect("バッチは正しい");
        encoder.append_batch(&batch).expect("追加できる");
        encoder.flush_row_group().expect("ローグループを確定できる");
    }
    encoder.finish().expect("終了できる");
    let file = encoder.drain();
    let reader = ParquetReader::new(&file).expect("読める");

    // 1 グループ分のページは 1 KiB 未満だが、String の管理領域を含めると 2 グループで
    // 5 KiB 程度になる。1 グループは通り、2 グループ目で上限を超える値を指定する
    let error = reader
        .read_columns(&["label"], &ReadLimits::new(1_000, 3_000, 1024 * 1024))
        .expect_err("上限を超える");
    assert!(
        matches!(error, Error::DecodedBytesLimitExceeded { limit: 3_000 }),
        "実際のエラー={error:?}"
    );
}

/// NULL を許容するカラムは、0 行でも空の有効フラグを持つ。
#[test]
fn nullable_column_has_validity_for_zero_rows() {
    let file = multi_row_group_file();
    let reader = ParquetReader::new(&file).expect("読める");
    let batch = reader
        .read_columns(&["label"], &ReadLimits::new(1, 1024 * 1024, 1024 * 1024))
        .expect("読み出せる");
    assert_eq!(batch.num_rows, 0);
    assert!(batch.truncated);
    assert_eq!(batch.columns[0].validity, Some(Vec::new()));
}
