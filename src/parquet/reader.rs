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

use alloc::string::{String, ToString};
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

/// 読み出しの既定の行数の上限。
pub const DEFAULT_MAX_ROWS: usize = 1_000_000;

/// 読み出しの既定の、展開後のバイト数の上限。
pub const DEFAULT_MAX_DECODED_BYTES: usize = 256 * 1024 * 1024;

/// 読み出しの既定の、1 ページの展開後のバイト数の上限。
pub const DEFAULT_MAX_PAGE_BYTES: usize = 16 * 1024 * 1024;

/// ファイルを読むときの上限。
///
/// 壊れたファイルや悪意のあるファイルで、大量のメモリを確保しないために使う。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadLimits {
    /// 読み出す行数の上限。
    ///
    /// [`ParquetReader::read_columns`] は行グループの境界で打ち切る。1 つの行グループが
    /// この値を超える場合は、その行グループを読まずに打ち切る。
    pub max_rows: usize,
    /// 1 つのファイルで読み出した値が占める推定バイト数の合計の上限。
    ///
    /// ページの展開後のサイズではなく、文字列やバイト列の管理領域も含む
    /// [`Values::estimated_bytes`] で数える。
    pub max_decoded_bytes: usize,
    /// 1 ページの展開後のバイト数の上限。
    pub max_page_bytes: usize,
}

impl ReadLimits {
    /// 上限を指定して作る。
    pub const fn new(max_rows: usize, max_decoded_bytes: usize, max_page_bytes: usize) -> Self {
        Self {
            max_rows,
            max_decoded_bytes,
            max_page_bytes,
        }
    }
}

impl Default for ReadLimits {
    fn default() -> Self {
        Self::new(
            DEFAULT_MAX_ROWS,
            DEFAULT_MAX_DECODED_BYTES,
            DEFAULT_MAX_PAGE_BYTES,
        )
    }
}

/// Footer から読み取ったメタデータ。
///
/// データ本体は読まない。[`read_footer`] で作る。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FooterInfo {
    /// スキーマ。
    schema: Schema,
    /// 総行数。
    num_rows: u64,
    /// 行グループの数。
    num_row_groups: usize,
    /// 行グループごとの行数。
    row_group_rows: Vec<u64>,
    /// Footer のメタデータのバイト数。
    footer_bytes: usize,
}

impl FooterInfo {
    /// スキーマを返す。
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// 総行数を返す。
    pub fn num_rows(&self) -> u64 {
        self.num_rows
    }

    /// 行グループの数を返す。
    pub fn num_row_groups(&self) -> usize {
        self.num_row_groups
    }

    /// 行グループごとの行数を返す。
    pub fn row_group_rows(&self) -> &[u64] {
        &self.row_group_rows
    }

    /// Footer のメタデータのバイト数を返す。
    pub fn footer_bytes(&self) -> usize {
        self.footer_bytes
    }
}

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

/// 射影して読み出したカラム 1 つ分。
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectedColumn {
    /// カラム名。
    pub name: String,
    /// データ型。
    pub data_type: DataType,
    /// NULL を許容するかどうか。
    pub nullable: bool,
    /// 行ごとの値。NULL の行にも要素は存在するが、内容は保存されていない。
    pub values: Values,
    /// 行ごとの有効フラグ。`None` はすべての行に値があることを表す。
    pub validity: Option<Vec<bool>>,
}

impl ProjectedColumn {
    /// 行数を返す。
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// 行が 1 つもない場合に `true` を返す。
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

/// 射影して読み出したカラムの集まり。
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectedBatch {
    /// 読み出したカラム。要求した順に並ぶ。
    pub columns: Vec<ProjectedColumn>,
    /// 読み出した行数。
    pub num_rows: usize,
    /// 行数の上限に達して、残りの行グループを読まなかったかどうか。
    pub truncated: bool,
}

/// メモリ上にある Parquet ファイルを読む Reader。
///
/// ファイルの全体をバイト列として受け取り、ローグループごとにカラム単位のバッチへ戻す。
pub struct ParquetReader<'a> {
    bytes: &'a [u8],
    /// データ本体が終わる位置 (Footer のメタデータが始まる位置)。
    data_end: usize,
    info: FileInfo,
}

impl<'a> ParquetReader<'a> {
    /// ファイルの全体から Reader を作る。
    ///
    /// Footer を読み、スキーマとローグループの位置を確かめる。データ本体はまだ読まない。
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

    /// ローグループの数を返す。
    pub fn num_row_groups(&self) -> usize {
        self.info.row_groups.len()
    }

    /// ローグループを 1 つ読み、カラム単位のバッチにする。
    ///
    /// バッチのカラムは、スキーマと同じ並びである。NULL を許容するカラムは、NULL の行が
    /// なくても有効フラグを持つ。NULL の行の値は保存されていないため、仮の値になる。
    ///
    /// `max_rows` は、読んでよい行数の上限である。行数に比例したメモリを使うため、
    /// 壊れたファイルや悪意のあるファイルで大量のメモリを確保しないよう、呼び出し側が決める。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - `index` がローグループの数以上である ([`Error::RowGroupOutOfRange`])
    /// - ローグループの行数が `max_rows` を超えている ([`Error::TooManyRows`])
    /// - ページが壊れている、または内容が Footer と矛盾している ([`Error::InvalidFile`])
    /// - このエンコーダーが書かない形のページである ([`Error::UnsupportedFile`])
    pub fn read_row_group(&self, index: usize, max_rows: usize) -> Result<ColumnBatch, Error> {
        let limits = ReadLimits::new(max_rows, usize::MAX, usize::MAX);
        let mut used_bytes = 0;
        let batch =
            self.read_row_group_selected(index, Selection::All, &limits, &mut used_bytes)?;
        let columns = batch
            .columns
            .into_iter()
            .map(|column| {
                let output = Column::new(column.values);
                match column.validity {
                    Some(validity) => output.with_validity(validity),
                    None => Ok(output),
                }
            })
            .collect::<Result<Vec<_>, Error>>()?;
        ColumnBatch::new(columns)
    }

    /// 指定したカラムだけを、すべてのローグループから読み出す。
    ///
    /// 返すカラムは、`columns` で指定した順に並ぶ。同じ名前が複数回指定された場合は、
    /// 最初の 1 つだけを返す。存在しない名前を指定した場合は
    /// [`Error::UnknownColumn`] を返す。
    ///
    /// `limits.max_rows` に達した場合は、行グループの境界で打ち切る。
    /// そのとき `ProjectedBatch::truncated` が `true` になる。
    ///
    /// `limits.max_page_bytes` は、ページを展開する前に確かめる。上限を超えるページが
    /// ある場合は、そのページを展開せずにエラーを返す。
    ///
    /// `limits.max_decoded_bytes` は、読み出した値が占める推定バイト数の合計で確かめる。
    pub fn read_columns(
        &self,
        columns: &[&str],
        limits: &ReadLimits,
    ) -> Result<ProjectedBatch, Error> {
        let fields = self.info.schema.fields();
        let mut indices = Vec::with_capacity(columns.len());
        for name in columns {
            let index = fields
                .iter()
                .position(|field| field.name() == *name)
                .ok_or_else(|| Error::UnknownColumn {
                    name: (*name).to_string(),
                })?;
            if !indices.contains(&index) {
                indices.push(index);
            }
        }

        // カラムを 1 つも指定しない場合は、ページを読まずに行数だけを返す。
        // 行数の数え方は、カラムを読む場合と同じく、行グループの境界で揃える。
        if indices.is_empty() {
            let mut num_rows = 0usize;
            let mut truncated = false;
            for row_group in &self.info.row_groups {
                let rows = usize::try_from(row_group.num_rows).map_err(|_| Error::TooManyRows {
                    rows: row_group.num_rows,
                    limit: limits.max_rows,
                })?;
                let Some(next_rows) = num_rows.checked_add(rows) else {
                    truncated = true;
                    break;
                };
                if next_rows > limits.max_rows {
                    truncated = true;
                    break;
                }
                num_rows = next_rows;
            }
            return Ok(ProjectedBatch {
                columns: Vec::new(),
                num_rows,
                truncated,
            });
        }

        let mut accumulated = Vec::with_capacity(indices.len());
        for index in &indices {
            let field = &fields[*index];
            accumulated.push(ProjectedColumn {
                name: field.name().to_string(),
                data_type: field.data_type(),
                nullable: field.is_nullable(),
                values: Values::empty(field.data_type()),
                validity: None,
            });
        }

        let mut num_rows = 0usize;
        let mut truncated = false;
        let mut used_bytes = 0;
        for index in 0..self.info.row_groups.len() {
            let row_group_rows =
                usize::try_from(self.info.row_groups[index].num_rows).map_err(|_| {
                    Error::TooManyRows {
                        rows: self.info.row_groups[index].num_rows,
                        limit: limits.max_rows,
                    }
                })?;
            let Some(next_rows) = num_rows.checked_add(row_group_rows) else {
                truncated = true;
                break;
            };
            if next_rows > limits.max_rows {
                truncated = true;
                break;
            }
            let batch = self.read_row_group_selected(
                index,
                Selection::Fields(&indices),
                limits,
                &mut used_bytes,
            )?;
            for (target, source) in accumulated.iter_mut().zip(batch.columns) {
                append_projected(target, source);
            }
            num_rows = next_rows;
        }

        Ok(ProjectedBatch {
            columns: accumulated,
            num_rows,
            truncated,
        })
    }

    /// 指定したローグループから、選択したカラムだけを読み出す。
    fn read_row_group_selected(
        &self,
        index: usize,
        selection: Selection<'_>,
        limits: &ReadLimits,
        used_bytes: &mut usize,
    ) -> Result<ProjectedBatch, Error> {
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
            .filter(|rows| *rows <= limits.max_rows)
            .ok_or(Error::TooManyRows {
                rows: row_group.num_rows,
                limit: limits.max_rows,
            })?;

        let fields = self.info.schema.fields();
        let chunk_starts = column_chunk_starts(&self.info.schema);
        let indices: Vec<usize> = match selection {
            Selection::All => (0..fields.len()).collect(),
            Selection::Fields(indices) => indices.to_vec(),
        };

        let mut decompressor = ZstdDecoder::new();
        // ページの展開サイズとは別に、フレームが要求するウィンドウサイズも制限する
        decompressor.set_max_window_size(RECOMMENDED_MAX_WINDOW_SIZE);
        let mut columns = Vec::with_capacity(indices.len());
        for field_index in indices {
            let field = fields
                .get(field_index)
                .ok_or_else(|| invalid("column index is out of range"))?;
            let chunk_start = *chunk_starts
                .get(field_index)
                .ok_or_else(|| invalid("column chunk index is out of range"))?;
            let nullable = field.is_nullable();
            let leaf = match field.data_type() {
                DataType::Boolean => self.read_leaf_at(
                    &row_group.chunks,
                    chunk_start,
                    Values::Boolean(Vec::new()),
                    nullable,
                    rows,
                    &mut decompressor,
                    limits,
                )?,
                DataType::Int32 => self.read_leaf_at(
                    &row_group.chunks,
                    chunk_start,
                    Values::Int32(Vec::new()),
                    nullable,
                    rows,
                    &mut decompressor,
                    limits,
                )?,
                DataType::Int64 => self.read_leaf_at(
                    &row_group.chunks,
                    chunk_start,
                    Values::Int64(Vec::new()),
                    nullable,
                    rows,
                    &mut decompressor,
                    limits,
                )?,
                DataType::Float32 => self.read_leaf_at(
                    &row_group.chunks,
                    chunk_start,
                    Values::Float32(Vec::new()),
                    nullable,
                    rows,
                    &mut decompressor,
                    limits,
                )?,
                DataType::Float64 => self.read_leaf_at(
                    &row_group.chunks,
                    chunk_start,
                    Values::Float64(Vec::new()),
                    nullable,
                    rows,
                    &mut decompressor,
                    limits,
                )?,
                DataType::Binary => self.read_leaf_at(
                    &row_group.chunks,
                    chunk_start,
                    Values::Binary(Vec::new()),
                    nullable,
                    rows,
                    &mut decompressor,
                    limits,
                )?,
                DataType::String => self.read_leaf_at(
                    &row_group.chunks,
                    chunk_start,
                    Values::String(Vec::new()),
                    nullable,
                    rows,
                    &mut decompressor,
                    limits,
                )?,
                DataType::Timestamp => self.read_leaf_at(
                    &row_group.chunks,
                    chunk_start,
                    Values::Timestamp(Vec::new()),
                    nullable,
                    rows,
                    &mut decompressor,
                    limits,
                )?,
                DataType::Variant => {
                    // Variant は metadata と value の 2 つの葉のカラムに分かれている。
                    // どちらもグループの中の必須のカラムであり、Definition Level は
                    // グループが NULL かどうかだけを表すため、2 つのカラムで一致する
                    let metadata = self.read_leaf_at(
                        &row_group.chunks,
                        chunk_start,
                        Values::Binary(Vec::new()),
                        nullable,
                        rows,
                        &mut decompressor,
                        limits,
                    )?;
                    let value = self.read_leaf_at(
                        &row_group.chunks,
                        chunk_start + 1,
                        Values::Binary(Vec::new()),
                        nullable,
                        rows,
                        &mut decompressor,
                        limits,
                    )?;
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
            consume_values_budget(&leaf.values, leaf.validity.as_deref(), limits, used_bytes)?;
            columns.push(ProjectedColumn {
                name: field.name().to_string(),
                data_type: field.data_type(),
                nullable,
                values: leaf.values,
                validity: leaf.validity,
            });
        }

        Ok(ProjectedBatch {
            columns,
            num_rows: rows,
            truncated: false,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "読み取りの文脈を 1 か所にまとめて渡すため"
    )]
    fn read_leaf_at(
        &self,
        chunks: &[ChunkInfo],
        index: usize,
        values: Values,
        nullable: bool,
        rows: usize,
        decompressor: &mut ZstdDecoder,
        limits: &ReadLimits,
    ) -> Result<Leaf, Error> {
        let chunk = chunks
            .get(index)
            .ok_or_else(|| invalid("column chunk is out of range"))?;
        self.read_leaf(chunk, values, nullable, rows, decompressor, limits)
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
        limits: &ReadLimits,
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
                check_page_size(&page, limits)?;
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
            check_page_size(&page, limits)?;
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

/// 読み出すカラムの選択。
#[derive(Debug, Clone, Copy)]
enum Selection<'a> {
    /// スキーマのすべてのカラム。
    All,
    /// 指定した位置のカラム。
    Fields(&'a [usize]),
}

/// スキーマのカラムごとの、最初の Column Chunk の位置を返す。
///
/// Variant は 2 つの葉のカラムを持つため、1 つ分ではなく 2 つ分進める。
fn column_chunk_starts(schema: &Schema) -> Vec<usize> {
    let mut starts = Vec::with_capacity(schema.fields().len());
    let mut next = 0;
    for field in schema.fields() {
        starts.push(next);
        next += match field.data_type() {
            DataType::Variant => 2,
            _ => 1,
        };
    }
    starts
}

/// 射影したカラムの末尾へ、次のローグループのカラムを追加する。
fn append_projected(target: &mut ProjectedColumn, source: ProjectedColumn) {
    let rows = target.values.len();
    let source_rows = source.values.len();
    target.values.extend_owned(source.values);
    match (&mut target.validity, source.validity) {
        (None, None) => {}
        (Some(validity), Some(mut other)) => validity.append(&mut other),
        (Some(validity), None) => validity.resize(rows + source_rows, true),
        (None, Some(mut other)) => {
            let mut validity = Vec::new();
            validity.resize(rows, true);
            validity.append(&mut other);
            target.validity = Some(validity);
        }
    }
}

/// ページを展開する前に、展開後のサイズが上限に収まることを確かめる。
fn check_page_size(page: &PageInfo, limits: &ReadLimits) -> Result<(), Error> {
    if page.uncompressed_size > limits.max_page_bytes {
        return Err(Error::PageTooLarge {
            size: page.uncompressed_size,
            limit: limits.max_page_bytes,
        });
    }
    Ok(())
}

/// 読み出した値が占める推定バイト数を、ファイル全体の上限へ足す。
///
/// ページの展開後のサイズではなく、`Vec<String>` や `Vec<Vec<u8>>` の管理領域も含む
/// [`Values::estimated_bytes`] を使う。ページの上限だけでは、短い値が多数ある場合の
/// メモリ量を抑えられないためである。
fn consume_values_budget(
    values: &Values,
    validity: Option<&[bool]>,
    limits: &ReadLimits,
    used_bytes: &mut usize,
) -> Result<(), Error> {
    let bytes = values
        .estimated_bytes()
        .saturating_add(validity.map_or(0, <[bool]>::len));
    *used_bytes = used_bytes
        .checked_add(bytes)
        .ok_or(Error::DecodedBytesLimitExceeded {
            limit: limits.max_decoded_bytes,
        })?;
    if *used_bytes > limits.max_decoded_bytes {
        return Err(Error::DecodedBytesLimitExceeded {
            limit: limits.max_decoded_bytes,
        });
    }
    Ok(())
}

/// ファイル末尾の `tail` と、ファイル全体の長さから Footer を読む。
///
/// `tail` はファイルの末尾のバイト列で、少なくとも末尾 8 バイトと Footer のメタデータを
/// 含む必要がある。ファイル全体を渡してもよい。`tail` がファイルの先頭を含む場合は、
/// 先頭の Magic Bytes も確かめる。
///
/// `max_footer_bytes` は、Footer のメタデータのバイト数の上限である。上限を超える場合は
/// [`Error::FooterSizeLimitExceeded`] を返す。
///
/// この関数はデータ本体を読まない。返す行数とスキーマは Footer の値である。
pub fn read_footer(
    tail: &[u8],
    file_len: u64,
    max_footer_bytes: usize,
) -> Result<FooterInfo, Error> {
    let magic_len = format::MAGIC.len();
    let trailer_len = FOOTER_LENGTH_LEN + magic_len;
    let file_len = usize::try_from(file_len).map_err(|_| invalid("file is too large"))?;
    if file_len < magic_len * 2 + FOOTER_LENGTH_LEN {
        return Err(invalid("file is too short"));
    }
    if tail.len() < trailer_len {
        return Err(invalid("footer is not in the tail"));
    }
    if tail[tail.len() - magic_len..] != format::MAGIC {
        return Err(invalid("file does not end with the magic bytes"));
    }
    let tail_start = file_len
        .checked_sub(tail.len())
        .ok_or_else(|| invalid("tail is longer than the file"))?;
    if tail_start == 0 && tail[..magic_len] != format::MAGIC {
        return Err(invalid("file does not start with the magic bytes"));
    }
    let length_position = tail.len() - trailer_len;
    let footer_len = usize::try_from(u32::from_le_bytes(
        tail[length_position..length_position + FOOTER_LENGTH_LEN]
            .try_into()
            .expect("never fails: the slice has exactly four bytes"),
    ))
    .expect("never fails: u32 fits in usize");
    if footer_len > max_footer_bytes {
        return Err(Error::FooterSizeLimitExceeded {
            size: footer_len,
            limit: max_footer_bytes,
        });
    }
    let footer_start = file_len
        .checked_sub(trailer_len)
        .and_then(|end| end.checked_sub(footer_len))
        .filter(|start| *start >= magic_len)
        .ok_or_else(|| invalid("footer length exceeds the file size"))?;
    let metadata_start = footer_start
        .checked_sub(tail_start)
        .ok_or_else(|| invalid("footer is not in the tail"))?;
    let metadata_end = tail.len() - trailer_len;
    let metadata = tail
        .get(metadata_start..metadata_end)
        .ok_or_else(|| invalid("footer is not in the tail"))?;
    let info = format::read_file_metadata(metadata)?;

    // Column Chunk がデータ本体の範囲に収まっていることを、読む前に確かめる
    for row_group in &info.row_groups {
        for chunk in &row_group.chunks {
            chunk_range(chunk, footer_start)?;
        }
    }
    Ok(FooterInfo {
        schema: info.schema,
        num_rows: info.num_rows,
        num_row_groups: info.row_groups.len(),
        row_group_rows: info
            .row_groups
            .iter()
            .map(|row_group| row_group.num_rows)
            .collect(),
        footer_bytes: footer_len,
    })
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
