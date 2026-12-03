//! このエンコーダーが書いた Parquet ファイルを読み戻す。
//!
//! 読めるのは、[`crate::parquet::encoder::ParquetEncoder`] が書く形のファイルだけである。
//! 小さなファイルをまとめて書き直すために使うものであり、任意の Parquet ファイルを読む
//! 汎用の Reader ではない。対応していない形のファイルは、中身を推測して読まずに
//! [`Error::UnsupportedFile`] で拒否する。
//!
//! 対応している形は次のとおり。
//!
//! - フラットなスキーマと、VARIANT のグループ (Shredding なし)
//! - Data Page (V1)、PLAIN エンコーディング、Definition Level は RLE / Bit-Packing Hybrid
//! - 圧縮は Zstandard またはなし
//!
//! 入力は信頼できないものとして扱う。壊れたファイルや、途中で切れたファイルを渡しても
//! パニックせず、エラーを返す。使うメモリは、ファイルの大きさと、呼び出し側が指定する
//! 行数の上限で決まる。
//!
//! 根拠: Apache Parquet Format の README.md "File format" と `parquet.thrift`。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::vec::Vec;

use shiguredo_zstd::decoder::{Decoder as ZstdDecoder, RECOMMENDED_MAX_WINDOW_SIZE};
use shiguredo_zstd::error::Error as ZstdError;

use crate::parquet::column::{Column, ColumnBatch, Values, VariantValue};
use crate::parquet::compression::Compression;
use crate::parquet::dictionary;
use crate::parquet::error::Error;
use crate::parquet::format::{self, ChunkInfo, FileInfo, PageInfo, PageKind, ValueEncoding};
use crate::parquet::levels;
use crate::parquet::plain;
use crate::parquet::schema::{DataType, Schema};

/// Footer の末尾にある、メタデータの長さフィールドのバイト数。
const FOOTER_LENGTH_LEN: usize = 4;

/// 内容が矛盾していることを表すエラーを作る。
fn invalid(reason: &'static str) -> Error {
    Error::InvalidFile { reason }
}

/// 葉のカラム 1 つ分を読み戻した結果。
struct Leaf {
    /// 行ごとの値。NULL の行には、保存されない仮の値が入っている。
    values: Values,
    /// 行ごとの有効フラグ。Definition Level を持たないカラムでは `None`。
    validity: Option<Vec<bool>>,
}

/// メモリ上にある Parquet ファイルを読む Reader。
///
/// ファイルの全体をバイト列として受け取り、Row Group ごとにカラム単位のバッチへ戻す。
pub struct ParquetReader<'a> {
    bytes: &'a [u8],
    /// データ本体が終わる位置 (Footer のメタデータが始まる位置)。
    data_end: usize,
    info: FileInfo,
}

impl<'a> ParquetReader<'a> {
    /// ファイルの全体から Reader を作る。
    ///
    /// Footer を読み、スキーマと Row Group の位置を確かめる。データ本体はまだ読まない。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - Parquet ファイルとして正しくない、または内容が矛盾している ([`Error::InvalidFile`])
    /// - このエンコーダーが書かない形のファイルである ([`Error::UnsupportedFile`])
    pub fn new(bytes: &'a [u8]) -> Result<Self, Error> {
        let magic_len = format::MAGIC.len();
        // 最小のファイルは、先頭の Magic Bytes、長さフィールド、末尾の Magic Bytes からなる
        let footer_start = bytes
            .len()
            .checked_sub(FOOTER_LENGTH_LEN + magic_len)
            .filter(|start| *start >= magic_len)
            .ok_or_else(|| invalid("file is too short"))?;
        if bytes[..magic_len] != format::MAGIC || bytes[bytes.len() - magic_len..] != format::MAGIC
        {
            return Err(invalid("file does not start and end with the magic bytes"));
        }
        let length = u32::from_le_bytes(
            bytes[footer_start..footer_start + FOOTER_LENGTH_LEN]
                .try_into()
                .expect("never fails: the slice has exactly four bytes"),
        );
        let data_end = usize::try_from(length)
            .ok()
            .and_then(|length| footer_start.checked_sub(length))
            .filter(|start| *start >= magic_len)
            .ok_or_else(|| invalid("footer length exceeds the file size"))?;
        let info = format::read_file_metadata(&bytes[data_end..footer_start])?;

        // Column Chunk がデータ本体の範囲に収まっていることを、読む前に確かめる
        for row_group in &info.row_groups {
            for chunk in &row_group.chunks {
                chunk_range(chunk, data_end)?;
            }
        }
        Ok(Self {
            bytes,
            data_end,
            info,
        })
    }

    /// スキーマを返す。
    pub fn schema(&self) -> &Schema {
        &self.info.schema
    }

    /// 総行数を返す。
    pub fn num_rows(&self) -> u64 {
        self.info.num_rows
    }

    /// Row Group の数を返す。
    pub fn num_row_groups(&self) -> usize {
        self.info.row_groups.len()
    }

    /// Row Group を 1 つ読み、カラム単位のバッチにする。
    ///
    /// バッチのカラムは、スキーマと同じ並びである。NULL を許容するカラムは、NULL の行が
    /// なくても有効フラグを持つ。NULL の行の値は保存されていないため、仮の値になる。
    ///
    /// `max_rows` は、読んでよい行数の上限である。行数に比例したメモリを使うため、
    /// 壊れたファイルや悪意のあるファイルで大量のメモリを確保しないよう、呼び出し側が決める。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - `index` が Row Group の数以上である ([`Error::RowGroupOutOfRange`])
    /// - Row Group の行数が `max_rows` を超えている ([`Error::TooManyRows`])
    /// - ページが壊れている、または内容が Footer と矛盾している ([`Error::InvalidFile`])
    /// - このエンコーダーが書かない形のページである ([`Error::UnsupportedFile`])
    pub fn read_row_group(&self, index: usize, max_rows: usize) -> Result<ColumnBatch, Error> {
        let row_group = self
            .info
            .row_groups
            .get(index)
            .ok_or(Error::RowGroupOutOfRange {
                index,
                count: self.info.row_groups.len(),
            })?;
        let rows = usize::try_from(row_group.num_rows)
            .ok()
            .filter(|rows| *rows <= max_rows)
            .ok_or(Error::TooManyRows {
                rows: row_group.num_rows,
                limit: max_rows,
            })?;

        let mut decompressor = ZstdDecoder::new();
        // ページの展開サイズとは別に、フレームが要求するウィンドウサイズも制限する
        decompressor.set_max_window_size(RECOMMENDED_MAX_WINDOW_SIZE);
        let mut chunks = row_group.chunks.iter();
        let mut next_leaf = |values: Values, nullable: bool| {
            let chunk = chunks
                .next()
                .expect("never fails: the footer was checked to have one chunk per leaf column");
            self.read_leaf(chunk, values, nullable, rows, &mut decompressor)
        };

        let mut columns = Vec::new();
        for field in self.info.schema.fields() {
            let nullable = field.is_nullable();
            let leaf = match field.data_type() {
                DataType::Boolean => next_leaf(Values::Boolean(Vec::new()), nullable)?,
                DataType::Int32 => next_leaf(Values::Int32(Vec::new()), nullable)?,
                DataType::Int64 => next_leaf(Values::Int64(Vec::new()), nullable)?,
                DataType::Float32 => next_leaf(Values::Float32(Vec::new()), nullable)?,
                DataType::Float64 => next_leaf(Values::Float64(Vec::new()), nullable)?,
                DataType::Binary => next_leaf(Values::Binary(Vec::new()), nullable)?,
                DataType::String => next_leaf(Values::String(Vec::new()), nullable)?,
                DataType::Timestamp => next_leaf(Values::Timestamp(Vec::new()), nullable)?,
                DataType::Variant => {
                    // Variant は metadata と value の 2 つの葉のカラムに分かれている。
                    // どちらもグループの中の必須のカラムであり、Definition Level は
                    // グループが NULL かどうかだけを表すため、2 つのカラムで一致する
                    let metadata = next_leaf(Values::Binary(Vec::new()), nullable)?;
                    let value = next_leaf(Values::Binary(Vec::new()), nullable)?;
                    if metadata.validity != value.validity {
                        return Err(invalid("variant leaf columns disagree on null rows"));
                    }
                    let (Values::Binary(metadata_values), Values::Binary(value_values)) =
                        (metadata.values, value.values)
                    else {
                        unreachable!("never happens: variant leaf columns are read as binary");
                    };
                    Leaf {
                        values: Values::Variant(
                            metadata_values
                                .into_iter()
                                .zip(value_values)
                                .map(|(metadata, value)| {
                                    VariantValue::from_encoded(metadata, value)
                                })
                                .collect(),
                        ),
                        validity: metadata.validity,
                    }
                }
            };
            let column = Column::new(leaf.values);
            columns.push(match leaf.validity {
                Some(validity) => column
                    .with_validity(validity)
                    .expect("never fails: one validity flag is read per value"),
                None => column,
            });
        }
        Ok(ColumnBatch::new(columns)
            .expect("never fails: every column was read with the same row count"))
    }

    /// 葉のカラムの Column Chunk を 1 つ読む。
    ///
    /// `values` は、復号する型を決める空の並びである。`rows` 行を読み終えた時点で、
    /// Column Chunk のバイト列をちょうど使い切っていなければならない。
    fn read_leaf(
        &self,
        chunk: &ChunkInfo,
        mut values: Values,
        nullable: bool,
        rows: usize,
        decompressor: &mut ZstdDecoder,
    ) -> Result<Leaf, Error> {
        let (start, end) = chunk_range(chunk, self.data_end)?;
        let mut rest = &self.bytes[start..end];
        let mut validity = nullable.then(Vec::new);
        let mut read_rows = 0;
        let mut body = Vec::new();

        // 辞書ページは、Column Chunk の先頭に 1 つだけある。辞書の値は、ページのバイト列を
        // 指したまま持つ。圧縮されている場合は、伸長した結果を持ち続ける
        let mut dictionary_body = Vec::new();
        let dictionary = match chunk.dictionary_page_offset {
            None => None,
            Some(_) => {
                let page = format::read_page_header(rest)?;
                if page.kind != PageKind::Dictionary {
                    return Err(invalid(
                        "column chunk does not start with its dictionary page",
                    ));
                }
                let compressed = page_body(rest, &page)?;
                rest = &rest[page.header_len + page.compressed_size..];
                // 辞書ページの直後から、Data Page が始まっていなければならない
                let data_start = end - rest.len();
                if u64::try_from(data_start).ok() != Some(chunk.data_page_offset) {
                    return Err(invalid("data page does not follow the dictionary page"));
                }
                let entries = decompress(
                    chunk.compression,
                    compressed,
                    &page,
                    decompressor,
                    &mut dictionary_body,
                )?;
                Some(dictionary::decode_entries(entries, page.num_values)?)
            }
        };

        while read_rows < rows {
            let page = format::read_page_header(rest)?;
            let PageKind::Data(encoding) = page.kind else {
                return Err(invalid(
                    "column chunk has a dictionary page after its first page",
                ));
            };
            // 行のないページが続くと読み進められなくなるため、拒否する
            if page.num_values == 0 {
                return Err(invalid("page has no values"));
            }
            if page.num_values > rows - read_rows {
                return Err(invalid("pages have more values than the row count"));
            }
            let compressed = page_body(rest, &page)?;
            rest = &rest[page.header_len + page.compressed_size..];
            let page_body = decompress(
                chunk.compression,
                compressed,
                &page,
                decompressor,
                &mut body,
            )?;

            // NULL を許容するカラムでは、値の前に Definition Level が置かれている
            let (levels_len, page_validity) = match validity.as_mut() {
                Some(validity) => {
                    let before = validity.len();
                    let consumed =
                        levels::decode_definition_levels(page_body, page.num_values, validity)?;
                    (consumed, Some(&validity[before..]))
                }
                None => (0, None),
            };
            match encoding {
                ValueEncoding::Plain => plain::decode(
                    &mut values,
                    &page_body[levels_len..],
                    page_validity,
                    page.num_values,
                )?,
                ValueEncoding::Dictionary => {
                    let entries = dictionary
                        .as_deref()
                        .ok_or_else(|| invalid("dictionary-encoded page has no dictionary page"))?;
                    // 辞書エンコーディングで書くのは、可変長のバイト列のカラムだけである
                    let Values::Binary(out) = &mut values else {
                        return Err(Error::UnsupportedFile {
                            reason: "dictionary encoding is only supported for binary columns",
                        });
                    };
                    decode_dictionary_page(
                        out,
                        entries,
                        &page_body[levels_len..],
                        page_validity,
                        page.num_values,
                    )?;
                }
            }
            read_rows += page.num_values;
        }
        if !rest.is_empty() {
            return Err(invalid("column chunk has bytes left after its pages"));
        }
        Ok(Leaf { values, validity })
    }
}

/// ページヘッダーに続く、圧縮後のページ本体を取り出す。
fn page_body<'a>(bytes: &'a [u8], page: &PageInfo) -> Result<&'a [u8], Error> {
    bytes
        .get(page.header_len..)
        .and_then(|after_header| after_header.get(..page.compressed_size))
        .ok_or_else(|| invalid("page body exceeds the column chunk"))
}

/// ページ本体を、圧縮前のバイト列にする。
///
/// 圧縮されている場合は `buffer` へ伸長し、その中身を返す。
fn decompress<'a>(
    compression: Compression,
    compressed: &'a [u8],
    page: &PageInfo,
    decompressor: &mut ZstdDecoder,
    buffer: &'a mut Vec<u8>,
) -> Result<&'a [u8], Error> {
    match compression {
        Compression::Uncompressed => {
            if page.compressed_size != page.uncompressed_size {
                return Err(invalid("uncompressed page sizes disagree"));
            }
            Ok(compressed)
        }
        Compression::Zstd => {
            buffer.clear();
            decompressor
                .decompress(compressed, buffer, page.uncompressed_size)
                .map_err(|error| match error {
                    ZstdError::OutputTooLarge => invalid("page is larger than its header says"),
                    _ => invalid("page is not valid zstandard data"),
                })?;
            if buffer.len() != page.uncompressed_size {
                return Err(invalid("page is smaller than its header says"));
            }
            Ok(buffer.as_slice())
        }
    }
}

/// 辞書エンコーディングのページの値を復号し、行ごとの値を `out` の末尾へ追加する。
///
/// `bytes` には、値のある行の番号だけが並んでいる。NULL の行には、空のバイト列を追加する。
fn decode_dictionary_page(
    out: &mut Vec<Vec<u8>>,
    entries: &[&[u8]],
    bytes: &[u8],
    validity: Option<&[bool]>,
    num_values: usize,
) -> Result<(), Error> {
    let valid_rows = validity.map_or(num_values, |validity| {
        validity.iter().filter(|valid| **valid).count()
    });
    let mut indices = dictionary::decode_indices(bytes, valid_rows)?.into_iter();
    for row in 0..num_values {
        if validity.is_none_or(|validity| validity[row]) {
            let index = indices
                .next()
                .expect("never fails: one index was decoded per row that has a value");
            let entry = usize::try_from(index)
                .ok()
                .and_then(|index| entries.get(index))
                .ok_or_else(|| invalid("dictionary index is out of range"))?;
            out.push(entry.to_vec());
        } else {
            out.push(Vec::new());
        }
    }
    Ok(())
}

impl core::fmt::Debug for ParquetReader<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        // ファイルの中身は巨大になりうるため、要約だけを出力する
        f.debug_struct("ParquetReader")
            .field("file_bytes", &self.bytes.len())
            .field("schema", &self.info.schema)
            .field("num_rows", &self.info.num_rows)
            .field("num_row_groups", &self.info.row_groups.len())
            .finish_non_exhaustive()
    }
}

/// Column Chunk が占めるバイト列の範囲を返す。
///
/// 範囲がデータ本体 (先頭の Magic Bytes の後から、Footer のメタデータの前まで) に
/// 収まっていない場合はエラーを返す。
fn chunk_range(chunk: &ChunkInfo, data_end: usize) -> Result<(usize, usize), Error> {
    let out_of_range = || invalid("column chunk is outside the data area");
    // 辞書ページがある場合は、それが Column Chunk の先頭である
    let first_page = chunk
        .dictionary_page_offset
        .unwrap_or(chunk.data_page_offset);
    let start = usize::try_from(first_page).map_err(|_| out_of_range())?;
    let size = usize::try_from(chunk.compressed_size).map_err(|_| out_of_range())?;
    let end = start.checked_add(size).ok_or_else(out_of_range)?;
    if start < format::MAGIC.len() || end > data_end {
        return Err(out_of_range());
    }
    Ok((start, end))
}
