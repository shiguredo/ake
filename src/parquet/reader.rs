//! このエンコーダーが書いた Parquet ファイルを読み戻す。
//!
//! push で行リネージを除くために、Footer のカラム ID を書き換えたバイト列も組み立てる。
//!
//! 読めるのは、[`crate::parquet::encoder::ParquetEncoder`] が書く形のファイルだけである。
//! 小さなファイルをまとめて書き直すために使うものであり、任意の Parquet ファイルを読む
//! 汎用の Reader ではない。対応していない形のファイルは、中身を推測して読まずに
//! [`Error::UnsupportedFile`] で拒否する。
//!
//! 対応している形は次のとおり。
//!
//! - フラットなスキーマと、VARIANT のグループ
//!   - Shredding は、オブジェクトのトップレベルのフィールドを `typed_value` へ切り出した形に
//!     対応する。根拠: Apache Parquet Format の VariantShredding.md "Objects"
//!   - 配列と、オブジェクトの入れ子の Shredding には対応しない
//! - Data Page (V1)、PLAIN エンコーディング、Definition Level は RLE / Bit-Packing Hybrid
//! - 圧縮は Zstandard またはなし
//!
//! 入力は信頼できないものとして扱う。壊れたファイルや、途中で切れたファイルを渡しても
//! パニックせず、エラーを返す。`read_columns` が使うメモリは、ファイルの大きさと
//! [`ReadLimits`] の 3 つの上限で決まる。`read_row_group` は 1 ページ 1.5 GiB、
//! 1 ローグループ 3 GiB を上限とする。
//!
//! 根拠: Apache Parquet Format の README.md "File format" と `parquet.thrift`。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::string::{String, ToString};
use alloc::vec::Vec;

use shiguredo_zstd::decoder::{Decoder as ZstdDecoder, RECOMMENDED_MAX_WINDOW_SIZE};
use shiguredo_zstd::error::Error as ZstdError;

use crate::parquet::column::{Column, ColumnBatch, ShreddedScalar, Values, VariantValue};
use crate::parquet::compression::Compression;
use crate::parquet::dictionary;
use crate::parquet::error::Error;
use crate::parquet::format::{self, ChunkInfo, FileInfo, PageInfo, PageKind, ValueEncoding};
use crate::parquet::levels;
use crate::parquet::plain;
use crate::parquet::schema::{DataType, Field, Schema, VariantShredding};
use crate::parquet::statistics::{MinMax, Statistics};
use crate::parquet::variant::{self, Variant};
use crate::row_lineage;

/// Footer の末尾にある、メタデータの長さフィールドのバイト数。
const FOOTER_LENGTH_LEN: usize = 4;

/// 読み出しの既定の行数の上限。
pub const DEFAULT_MAX_ROWS: usize = 1_000_000;

/// 読み出しの既定の、展開後のバイト数の上限。
pub const DEFAULT_MAX_DECODED_BYTES: usize = 256 * 1024 * 1024;

/// 読み出しの既定の、1 ページの展開後のバイト数の上限。
pub const DEFAULT_MAX_PAGE_BYTES: usize = 16 * 1024 * 1024;

/// `read_row_group` が 1 ページに許す展開後のバイト数の上限。
///
/// エンコーダーは 1 GiB のローグループを上限に書き、ページはその 9 / 8 倍程度まで
/// 大きくなり得る。1.5 GiB はその上限より大きく、i32 のページサイズ上限 (約 2 GiB)
/// より小さいため、正常なファイルを通しつつ巨大なページを拒否できる。
const ROW_GROUP_PAGE_BYTES_LIMIT: usize = 1536 * 1024 * 1024;

/// `read_row_group` が 1 つのローグループに許す推定バイト数の上限。
///
/// エンコーダーの 1 GiB のローグループ上限に対し、値の管理領域と辞書の複写分を
/// 見込んで 3 倍まで許す。
const ROW_GROUP_DECODED_BYTES_LIMIT: usize = 3 * 1024 * 1024 * 1024;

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
    /// 1 回の読み出しで読み出す値が占める推定バイト数の上限。
    ///
    /// ページの展開後のサイズではなく、文字列やバイト列の管理領域も含む
    /// `Values::estimated_bytes` で数える。
    ///
    /// [`ParquetReader::read_columns`] では全ローグループの合計、
    /// `read_row_group` ではそのローグループ分を数える。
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
    /// 行グループごとの、最初のページが始まるファイル内のオフセット。
    row_group_offsets: Vec<u64>,
    /// カラムごとの統計情報。スキーマの葉のカラムと同じ並びであり、Variant の子は含まない。
    columns: Vec<ColumnStatistics>,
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

    /// 行グループごとの、最初のページのファイル内オフセットを返す。
    pub fn row_group_offsets(&self) -> &[u64] {
        &self.row_group_offsets
    }

    /// カラムごとの統計情報を返す。
    pub fn column_statistics(&self) -> &[ColumnStatistics] {
        &self.columns
    }

    /// Footer のメタデータのバイト数を返す。
    pub fn footer_bytes(&self) -> usize {
        self.footer_bytes
    }
}

/// Footer から読み取った、カラム 1 つ分の統計情報。
///
/// 複数のローグループの統計をまとめたものである。最小値と最大値は Parquet の
/// `Statistics` に書かれた、PLAIN でエンコードしたバイト列である。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnStatistics {
    /// カラムのパス。フラットなスキーマではカラム名 1 つである。
    path: Vec<String>,
    /// 全ローグループの合計の、圧縮後のバイト数。
    compressed_size: u64,
    /// 値の数 (NULL を含む)。
    num_values: u64,
    /// NULL の数。1 つでも書いていないローグループがあれば `None`。
    null_count: Option<u64>,
    /// 最小値。求められない場合は `None`。
    min_value: Option<Vec<u8>>,
    /// 最大値。求められない場合は `None`。
    max_value: Option<Vec<u8>>,
}

impl ColumnStatistics {
    /// カラムのパスを返す。
    pub fn path(&self) -> &[String] {
        &self.path
    }

    /// 全ローグループの合計の、圧縮後のバイト数を返す。
    pub fn compressed_size(&self) -> u64 {
        self.compressed_size
    }

    /// 値の数 (NULL を含む) を返す。
    pub fn num_values(&self) -> u64 {
        self.num_values
    }

    /// NULL の数を返す。分からない場合は `None`。
    pub fn null_count(&self) -> Option<u64> {
        self.null_count
    }

    /// 最小値を返す。
    pub fn min_value(&self) -> Option<&[u8]> {
        self.min_value.as_deref()
    }

    /// 最大値を返す。
    pub fn max_value(&self) -> Option<&[u8]> {
        self.max_value.as_deref()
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
    /// 行ごとの Definition Level。Definition Level を持たないカラムでは `None`。
    levels: Option<Vec<u8>>,
    /// Definition Level の最大値。NULL を許容する親の数である。
    max_def: u8,
}

impl Leaf {
    /// 行に値があるかどうかを表す有効フラグを返す。
    ///
    /// Definition Level を持たないカラムは、すべての行に値があるため `None` を返す。
    fn validity(&self) -> Option<Vec<bool>> {
        self.levels
            .as_ref()
            .map(|levels| levels.iter().map(|level| *level == self.max_def).collect())
    }

    /// 行に値があるかどうかを返す。
    fn present(&self, row: usize) -> bool {
        self.levels
            .as_ref()
            .is_none_or(|levels| levels[row] == self.max_def)
    }

    /// この葉が占める推定バイト数を返す。
    fn estimated_bytes(&self) -> usize {
        self.values
            .estimated_bytes()
            .saturating_add(self.levels.as_ref().map_or(0, Vec::len))
    }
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
    /// Footer のメタデータのサイズは制限しない。信頼できない入力では
    /// [`ParquetReader::new_with_footer_limit`] を使う。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - Parquet ファイルとして正しくない、または内容が矛盾している ([`Error::InvalidFile`])
    /// - このエンコーダーが書かない形のファイルである ([`Error::UnsupportedFile`])
    pub fn new(bytes: &'a [u8]) -> Result<Self, Error> {
        Self::new_with_footer_limit(bytes, usize::MAX)
    }

    /// Footer のメタデータのサイズの上限を指定して Reader を作る。
    ///
    /// 上限を超える場合は [`Error::FooterSizeLimitExceeded`] を返す。
    pub fn new_with_footer_limit(bytes: &'a [u8], max_footer_bytes: usize) -> Result<Self, Error> {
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
        let footer_bytes =
            usize::try_from(length).map_err(|_| invalid("footer length does not fit in usize"))?;
        if footer_bytes > max_footer_bytes {
            return Err(Error::FooterSizeLimitExceeded {
                size: footer_bytes,
                limit: max_footer_bytes,
            });
        }
        let data_end = footer_start
            .checked_sub(footer_bytes)
            .filter(|start| *start >= magic_len)
            .ok_or_else(|| invalid("footer length exceeds the file size"))?;
        let info = format::read_file_metadata(&bytes[data_end..footer_start])?;

        // Column Chunk がデータ本体の範囲に収まっていることを、読む前に確かめる
        for row_group in &info.row_groups {
            for chunk in &row_group.chunks {
                chunk_range(chunk, data_end as u64)?;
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
    /// - 1 ページが 1.5 GiB、または読み出した値の推定バイト数が 3 GiB を超えている
    ///   ([`Error::PageTooLarge`] / [`Error::DecodedBytesLimitExceeded`])
    /// - このエンコーダーが書かない形のページである ([`Error::UnsupportedFile`])
    pub fn read_row_group(&self, index: usize, max_rows: usize) -> Result<ColumnBatch, Error> {
        let limits = ReadLimits::new(
            max_rows,
            ROW_GROUP_DECODED_BYTES_LIMIT,
            ROW_GROUP_PAGE_BYTES_LIMIT,
        );
        self.read_row_group_with_limits(index, &limits)
    }

    /// 上限を指定して、ローグループを 1 つ読む。
    ///
    /// [`ParquetReader::read_row_group`] と同じだが、メモリの上限を呼び出し側が決められる。
    ///
    /// `limits.max_rows` を超える行グループは、打ち切らずに
    /// [`Error::TooManyRows`] を返す。上限の適用単位は 1 ローグループである。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - `index` がローグループの数以上である ([`Error::RowGroupOutOfRange`])
    /// - ローグループの行数が `limits.max_rows` を超えている ([`Error::TooManyRows`])
    /// - ページが壊れている、または内容が Footer と矛盾している ([`Error::InvalidFile`])
    /// - 1 ページが `limits.max_page_bytes`、または読み出した値の推定バイト数が
    ///   `limits.max_decoded_bytes` を超えている
    ///   ([`Error::PageTooLarge`] / [`Error::DecodedBytesLimitExceeded`])
    /// - このエンコーダーが書かない形のページである ([`Error::UnsupportedFile`])
    fn read_row_group_with_limits(
        &self,
        index: usize,
        limits: &ReadLimits,
    ) -> Result<ColumnBatch, Error> {
        let mut used_bytes = 0;
        let batch = self.read_row_group_selected(index, Selection::All, limits, &mut used_bytes)?;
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
                validity: field.is_nullable().then(Vec::new),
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
        let mut context = LeafReadContext {
            decompressor: &mut decompressor,
            limits,
            base_bytes: *used_bytes,
        };
        let mut columns = Vec::with_capacity(indices.len());
        for field_index in indices {
            let field = fields
                .get(field_index)
                .ok_or_else(|| invalid("column index is out of range"))?;
            let chunk_start = *chunk_starts
                .get(field_index)
                .ok_or_else(|| invalid("column chunk index is out of range"))?;
            let nullable = field.is_nullable();
            context.base_bytes = *used_bytes;
            match field.data_type() {
                // VARIANT は複数の葉のカラムに分かれており、Shredding する場合は
                // `typed_value` のグループの下にも葉がある
                DataType::Variant => {
                    let (values, validity) = self.read_variant_column(
                        &row_group.chunks,
                        chunk_start,
                        field,
                        rows,
                        *used_bytes,
                        &mut context,
                    )?;
                    let validity_bytes = validity.as_ref().map_or(0, Vec::len);
                    consume_values_budget(&values, validity_bytes, limits, used_bytes)?;
                    columns.push(ProjectedColumn {
                        name: field.name().to_string(),
                        data_type: DataType::Variant,
                        nullable,
                        values,
                        validity,
                    });
                }
                data_type => {
                    let chunk = row_group
                        .chunks
                        .get(chunk_start)
                        .ok_or_else(|| invalid("column chunk is out of range"))?;
                    let leaf = self.read_leaf(
                        chunk,
                        Values::empty(data_type),
                        u8::from(nullable),
                        rows,
                        &mut context,
                    )?;
                    let validity_bytes = leaf.levels.as_ref().map_or(0, Vec::len);
                    let validity = leaf.validity();
                    consume_values_budget(&leaf.values, validity_bytes, limits, used_bytes)?;
                    columns.push(ProjectedColumn {
                        name: field.name().to_string(),
                        data_type,
                        nullable,
                        values: leaf.values,
                        validity,
                    });
                }
            }
        }

        Ok(ProjectedBatch {
            columns,
            num_rows: rows,
            truncated: false,
        })
    }

    /// VARIANT のカラムを 1 つ読み、`value` と `typed_value` から値を組み立てる。
    ///
    /// `chunk_start` は、このカラムの最初の葉の Column Chunk の位置である。`used_bytes` は、
    /// このカラムを読む前に読み出していた推定バイト数である。
    ///
    /// 返す値は Shredding を解いた Variant の値であり、グループが NULL の行には
    /// Variant の null が入る。
    fn read_variant_column(
        &self,
        chunks: &[ChunkInfo],
        chunk_start: usize,
        field: &Field,
        rows: usize,
        used_bytes: usize,
        context: &mut LeafReadContext<'_>,
    ) -> Result<(Values, Option<Vec<bool>>), Error> {
        let shredding = field.variant_shredding();
        let group_def = u8::from(field.is_nullable());
        // `value` は、Shredding する場合だけ任意である
        let value_max_def = group_def + u8::from(shredding.is_some());
        // Shredding したフィールドの葉は、`typed_value` のグループの分だけ深い
        let shredded_max_def = group_def + 2;

        let chunk = |offset: usize| -> Result<&ChunkInfo, Error> {
            let index = chunk_start
                .checked_add(offset)
                .ok_or_else(|| invalid("column chunk index is out of range"))?;
            chunks
                .get(index)
                .ok_or_else(|| invalid("column chunk is out of range"))
        };

        let mut base = used_bytes;
        context.base_bytes = base;
        let metadata = self.read_leaf(
            chunk(0)?,
            Values::Binary(Vec::new()),
            group_def,
            rows,
            context,
        )?;
        base = checked_leaf_bytes(base, &metadata, context.limits)?;

        context.base_bytes = base;
        let value = self.read_leaf(
            chunk(1)?,
            Values::Binary(Vec::new()),
            value_max_def,
            rows,
            context,
        )?;
        base = checked_leaf_bytes(base, &value, context.limits)?;

        let mut shredded = Vec::new();
        if let Some(shredding) = shredding {
            shredded.reserve(shredding.fields().len());
            for (index, shredded_field) in shredding.fields().iter().enumerate() {
                let value_offset = 2 + index * 2;
                context.base_bytes = base;
                let field_value = self.read_leaf(
                    chunk(value_offset)?,
                    Values::Binary(Vec::new()),
                    shredded_max_def,
                    rows,
                    context,
                )?;
                base = checked_leaf_bytes(base, &field_value, context.limits)?;
                context.base_bytes = base;
                let typed_value = self.read_leaf(
                    chunk(value_offset + 1)?,
                    Values::empty(shredded_field.data_type()),
                    shredded_max_def,
                    rows,
                    context,
                )?;
                base = checked_leaf_bytes(base, &typed_value, context.limits)?;
                shredded.push(ShreddedLeaves {
                    value: field_value,
                    typed: typed_value,
                });
            }
        }
        let validity = metadata.validity();
        let values = reconstruct_variant(metadata, value, shredded, shredding, rows)?;
        Ok((Values::Variant(values), validity))
    }

    /// 葉のカラムの Column Chunk を 1 つ読む。
    ///
    /// `values` は、復号する型を決める空の並びである。`max_def` は Definition Level の
    /// 最大値であり、0 の場合は Definition Level を持たない。`rows` 行を読み終えた時点で、
    /// Column Chunk のバイト列をちょうど使い切っていなければならない。
    fn read_leaf(
        &self,
        chunk: &ChunkInfo,
        mut values: Values,
        max_def: u8,
        rows: usize,
        context: &mut LeafReadContext<'_>,
    ) -> Result<Leaf, Error> {
        let (start, end) = chunk_range(chunk, self.data_end as u64)?;
        let start = usize::try_from(start)
            .map_err(|_| invalid("column chunk is too large for this platform"))?;
        let end = usize::try_from(end)
            .map_err(|_| invalid("column chunk is too large for this platform"))?;
        let mut rest = &self.bytes[start..end];
        let mut levels = (max_def > 0).then(Vec::new);
        let mut read_rows = 0;
        let mut values_bytes = 0;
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
                check_page_size(&page, context.limits)?;
                let dictionary_estimate = page.uncompressed_size.saturating_add(
                    page.num_values
                        .saturating_mul(core::mem::size_of::<&[u8]>()),
                );
                check_decoded_bytes(
                    context.base_bytes,
                    0,
                    0,
                    dictionary_estimate,
                    context.limits.max_decoded_bytes,
                )?;
                let entries = decompress(
                    chunk.compression,
                    compressed,
                    &page,
                    context.decompressor,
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
            check_page_size(&page, context.limits)?;
            let validity_estimate = if max_def > 0 { page.num_values } else { 0 };
            let page_estimate = values
                .page_estimated_bytes(page.num_values, page.uncompressed_size)
                .saturating_add(validity_estimate);
            check_decoded_bytes(
                context.base_bytes,
                values_bytes,
                levels.as_ref().map_or(0, Vec::len),
                page_estimate,
                context.limits.max_decoded_bytes,
            )?;
            let page_body = decompress(
                chunk.compression,
                compressed,
                &page,
                context.decompressor,
                &mut body,
            )?;

            // Definition Level を持つカラムでは、値の前に Definition Level が置かれている
            let (levels_len, page_validity, validity_bytes) = match levels.as_mut() {
                Some(levels) => {
                    let before = levels.len();
                    let consumed = levels::decode_definition_levels(
                        page_body,
                        page.num_values,
                        max_def,
                        levels,
                    )?;
                    let validity: Vec<bool> = levels[before..]
                        .iter()
                        .map(|level| *level == max_def)
                        .collect();
                    (consumed, Some(validity), levels.len())
                }
                None => (0, None, 0),
            };
            let values_start = values.len();
            match encoding {
                ValueEncoding::Plain => plain::decode(
                    &mut values,
                    &page_body[levels_len..],
                    page_validity.as_deref(),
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
                        page_validity.as_deref(),
                        page.num_values,
                        DictionaryBudget {
                            base_bytes: context.base_bytes,
                            values_bytes,
                            validity_bytes,
                            max_decoded_bytes: context.limits.max_decoded_bytes,
                        },
                    )?;
                }
            }
            values_bytes = values_bytes.saturating_add(values.estimated_bytes_since(values_start));
            check_decoded_bytes(
                context.base_bytes,
                values_bytes,
                validity_bytes,
                0,
                context.limits.max_decoded_bytes,
            )?;
            read_rows += page.num_values;
        }
        if !rest.is_empty() {
            return Err(invalid("column chunk has bytes left after its pages"));
        }
        Ok(Leaf {
            values,
            levels,
            max_def,
        })
    }
}

/// Shredding したフィールド 1 つ分の、読み出した葉。
struct ShreddedLeaves {
    /// フィールドの `value` の葉。
    value: Leaf,
    /// フィールドの `typed_value` の葉。
    typed: Leaf,
}

/// 葉のカラムが占める推定バイト数を足し、読み出しの上限を超えないことを確かめる。
fn checked_leaf_bytes(base: usize, leaf: &Leaf, limits: &ReadLimits) -> Result<usize, Error> {
    base.checked_add(leaf.estimated_bytes())
        .filter(|total| *total <= limits.max_decoded_bytes)
        .ok_or(Error::DecodedBytesLimitExceeded {
            limit: limits.max_decoded_bytes,
        })
}

/// `typed_value` の葉の、`row` 行目の値を取り出す。
///
/// 値がない行の内容は使わない。
///
/// # Panics
///
/// `values` が Shredding した `typed_value` のデータ型ではない場合はパニックする。
/// スキーマから同じデータ型の葉を作っているため、そのような値は渡されない。
fn typed_scalar_at(values: &Values, row: usize) -> ShreddedScalar {
    match values {
        Values::Boolean(values) => ShreddedScalar::Boolean(values[row]),
        Values::Int64(values) => ShreddedScalar::Int64(values[row]),
        Values::Float64(values) => ShreddedScalar::Float64(values[row]),
        Values::String(values) => ShreddedScalar::String(values[row].clone()),
        _ => unreachable!("never happens: a shredded value column has a primitive type"),
    }
}

/// Shredding された VARIANT の葉のカラムから、元の Variant の値を組み立てる。
///
/// 根拠: Apache Parquet Format の VariantShredding.md "Reconstructing a Shredded Variant"。
///
/// 組み立てた値は、スキーマの Shredding の定義に従って
/// [`variant::encode_shredded`] でエンコードし直す。こうすることで、Shredding の定義が
/// 同じファイルを書き直すときに、同じ形の値をそのまま渡せる。
///
/// 以下の場合はエラーを返す。
///
/// - `value` と `typed_value` のどちらも持つフィールドがある
/// - 部分的に Shredding した `value` がオブジェクトではない
/// - Shredding したフィールドの葉が、`typed_value` のグループの有無で食い違っている
fn reconstruct_variant(
    metadata: Leaf,
    value: Leaf,
    shredded: Vec<ShreddedLeaves>,
    shredding: Option<&VariantShredding>,
    rows: usize,
) -> Result<Vec<VariantValue>, Error> {
    let Leaf {
        values: Values::Binary(metadata_values),
        levels: metadata_levels,
        max_def: metadata_max_def,
    } = metadata
    else {
        unreachable!("never happens: the variant metadata leaf is a binary column");
    };
    let Leaf {
        values: Values::Binary(value_values),
        levels: value_levels,
        max_def: value_max_def,
    } = value
    else {
        unreachable!("never happens: the variant value leaf is a binary column");
    };
    let group_def = metadata_max_def;
    // Shredding したフィールドの `value` は、行の位置で引けるように持っておく
    let mut field_values = Vec::with_capacity(shredded.len());
    let mut typed_leaves = Vec::with_capacity(shredded.len());
    for leaves in shredded {
        let ShreddedLeaves { value, typed } = leaves;
        let Leaf {
            values: Values::Binary(values),
            levels,
            max_def,
        } = value
        else {
            unreachable!("never happens: a shredded variant value leaf is a binary column");
        };
        field_values.push((values, levels, max_def));
        typed_leaves.push(typed);
    }

    let mut metadata_values = metadata_values.into_iter();
    let mut value_values = value_values.into_iter();
    // Shredding したフィールドの葉の Definition Level を、行の位置で引く
    let field_level = |index: usize, row: usize| -> Option<u8> {
        field_values[index].1.as_ref().map(|levels| levels[row])
    };
    let mut values = Vec::with_capacity(rows);
    for row in 0..rows {
        let metadata = metadata_values
            .next()
            .expect("never fails: the leaf has one value per row");
        let value_bytes = value_values
            .next()
            .expect("never fails: the leaf has one value per row");
        // グループが NULL の行は、値が保存されていない。仕様どおり Variant の null を返す
        let group_present = metadata_levels
            .as_ref()
            .is_none_or(|levels| levels[row] == group_def);
        if !group_present {
            values.push(variant::encode(&Variant::Null)?);
            continue;
        }
        let value_present = value_levels
            .as_ref()
            .is_none_or(|levels| levels[row] == value_max_def);
        let Some(shredding) = shredding else {
            // Shredding しない VARIANT は、`value` に全体が入っている
            if value_present {
                values.push(VariantValue::from_encoded(metadata, value_bytes));
            } else {
                values.push(variant::encode(&Variant::Null)?);
            }
            continue;
        };
        // `typed_value` のグループがあるかどうかは、Shredding したフィールドの葉の
        // Definition Level で分かる。フィールドの葉は、`typed_value` のグループが
        // 存在する行では、その分だけ深い Definition Level を持つ
        let typed_group_def = group_def + 1;
        let typed_group_present = field_level(0, row).is_some_and(|level| level >= typed_group_def);
        for index in 0..shredding.fields().len() {
            if field_level(index, row)
                .is_some_and(|level| (level >= typed_group_def) != typed_group_present)
            {
                return Err(invalid(
                    "shredded variant leaves disagree on the typed value group",
                ));
            }
        }
        if !typed_group_present {
            // オブジェクトではない値は、`value` に全体が入っている
            if value_present {
                values.push(VariantValue::from_encoded(metadata, value_bytes));
            } else {
                values.push(variant::encode(&Variant::Null)?);
            }
            continue;
        }
        // オブジェクトである。Shredding したフィールドと、`value` に残したフィールドを合わせる
        let mut fields: Vec<(String, Variant)> = Vec::new();
        for (index, shredded_field) in shredding.fields().iter().enumerate() {
            let field_bytes = &field_values[index].0[row];
            let field_present =
                field_level(index, row).is_some_and(|level| level == field_values[index].2);
            let typed_present = typed_leaves[index].present(row);
            match (field_present, typed_present) {
                (true, true) => {
                    return Err(invalid(
                        "shredded variant field has both value and typed_value",
                    ));
                }
                // フィールドが存在しない
                (false, false) => continue,
                // 型が一致しない値は、`value` に Variant として入っている
                (true, false) => {
                    let field = variant::decode(metadata.as_slice(), field_bytes)?;
                    fields.push((shredded_field.name().to_string(), field));
                }
                // 型が一致した値は、`typed_value` に入っている
                (false, true) => {
                    let scalar = typed_scalar_at(&typed_leaves[index].values, row);
                    fields.push((
                        shredded_field.name().to_string(),
                        variant::from_shredded_scalar(&scalar),
                    ));
                }
            }
        }
        // `value` に残したフィールドを足す。Shredding したフィールドと同じキーがあれば、
        // 再エンコードのときに重複したキーとして拒否される
        if value_present {
            let partial = variant::decode(metadata.as_slice(), &value_bytes)?;
            let Variant::Object(rest) = partial else {
                return Err(invalid("partially shredded variant value is not an object"));
            };
            fields.extend(rest);
        }
        let object = Variant::Object(fields);
        values.push(
            variant::encode_shredded(&object, shredding)
                .map_err(|_| invalid("shredded variant value cannot be encoded"))?,
        );
    }
    Ok(values)
}

/// 読み出すカラムの選択。
#[derive(Debug, Clone, Copy)]
enum Selection<'a> {
    /// スキーマのすべてのカラム。
    All,
    /// 指定した位置のカラム。
    Fields(&'a [usize]),
}

/// 葉のカラムを読むときの文脈。
///
/// 展開器・上限・すでに読み出したバイト数をまとめて渡し、引数の数を抑える。
struct LeafReadContext<'a> {
    /// ページの展開に使う。
    decompressor: &'a mut ZstdDecoder,
    /// 読み取りの上限。
    limits: &'a ReadLimits,
    /// この葉を読む前に読み出していた推定バイト数。
    base_bytes: usize,
}

/// スキーマのカラムごとの、最初の Column Chunk の位置を返す。
///
/// VARIANT は Shredding の定義に応じて複数の葉のカラムを持つため、その数だけ進める。
fn column_chunk_starts(schema: &Schema) -> Vec<usize> {
    let mut starts = Vec::with_capacity(schema.fields().len());
    let mut next = 0;
    for field in schema.fields() {
        starts.push(next);
        next += format::leaf_count(field);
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
/// `validity_bytes` は、Definition Level の並びが占めるバイト数である。
///
/// ページの展開後のサイズではなく、`Vec<String>` や `Vec<Vec<u8>>` の管理領域も含む
/// [`Values::estimated_bytes`] を使う。ページの上限だけでは、短い値が多数ある場合の
/// メモリ量を抑えられないためである。
fn consume_values_budget(
    values: &Values,
    validity_bytes: usize,
    limits: &ReadLimits,
    used_bytes: &mut usize,
) -> Result<(), Error> {
    let bytes = values.estimated_bytes().saturating_add(validity_bytes);
    check_decoded_bytes(*used_bytes, bytes, 0, 0, limits.max_decoded_bytes)?;
    *used_bytes += bytes;
    Ok(())
}

/// 読み出した値の合計が、指定した上限に収まることを確かめる。
fn check_decoded_bytes(
    base_bytes: usize,
    values_bytes: usize,
    validity_bytes: usize,
    additional_bytes: usize,
    limit: usize,
) -> Result<(), Error> {
    base_bytes
        .checked_add(values_bytes)
        .and_then(|total| total.checked_add(validity_bytes))
        .and_then(|total| total.checked_add(additional_bytes))
        .filter(|total| *total <= limit)
        .map(|_| ())
        .ok_or(Error::DecodedBytesLimitExceeded { limit })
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
    let magic_len_u64 = magic_len as u64;
    let trailer_len_u64 = trailer_len as u64;
    if file_len < magic_len_u64 * 2 + FOOTER_LENGTH_LEN as u64 {
        return Err(invalid("file is too short"));
    }
    if tail.len() < trailer_len {
        return Err(invalid("footer is not in the tail"));
    }
    if tail[tail.len() - magic_len..] != format::MAGIC {
        return Err(invalid("file does not end with the magic bytes"));
    }
    let tail_start = file_len
        .checked_sub(tail.len() as u64)
        .ok_or_else(|| invalid("tail is longer than the file"))?;
    if tail_start == 0 && tail[..magic_len] != format::MAGIC {
        return Err(invalid("file does not start with the magic bytes"));
    }
    let length_position = tail.len() - trailer_len;
    let footer_len = u64::from(u32::from_le_bytes(
        tail[length_position..length_position + FOOTER_LENGTH_LEN]
            .try_into()
            .expect("never fails: the slice has exactly four bytes"),
    ));
    if footer_len > max_footer_bytes as u64 {
        return Err(Error::FooterSizeLimitExceeded {
            size: usize::try_from(footer_len).unwrap_or(usize::MAX),
            limit: max_footer_bytes,
        });
    }
    let footer_start = file_len
        .checked_sub(trailer_len_u64)
        .and_then(|end| end.checked_sub(footer_len))
        .filter(|start| *start >= magic_len_u64)
        .ok_or_else(|| invalid("footer length exceeds the file size"))?;
    let metadata_start = footer_start
        .checked_sub(tail_start)
        .and_then(|start| usize::try_from(start).ok())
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
    let columns = aggregate_columns(&info.schema, &info.row_groups)?;
    Ok(FooterInfo {
        schema: info.schema,
        num_rows: info.num_rows,
        num_row_groups: info.row_groups.len(),
        row_group_rows: info
            .row_groups
            .iter()
            .map(|row_group| row_group.num_rows)
            .collect(),
        row_group_offsets: info
            .row_groups
            .iter()
            .map(|row_group| {
                row_group
                    .chunks
                    .iter()
                    .map(|chunk| {
                        chunk
                            .dictionary_page_offset
                            .unwrap_or(chunk.data_page_offset)
                    })
                    .min()
                    .unwrap_or(0)
            })
            .collect(),
        columns,
        footer_bytes: usize::try_from(footer_len).unwrap_or(usize::MAX),
    })
}

/// ローグループごとの統計を、カラムごとの統計にまとめる
///
/// フラットなカラムだけを対象にする。Variant の子のカラムは Iceberg のスキーマの
/// カラムに対応しないため、含めない。
fn aggregate_columns(
    schema: &Schema,
    row_groups: &[format::RowGroupInfo],
) -> Result<Vec<ColumnStatistics>, Error> {
    let paths = format::leaf_paths(schema);
    let mut columns = Vec::new();
    for (index, path) in paths.iter().enumerate() {
        if path.len() != 1 {
            continue;
        }
        let [name] = path.as_slice() else {
            continue;
        };
        let Some(field) = schema.fields().iter().find(|field| field.name() == name) else {
            return Err(invalid("column path does not match the schema"));
        };
        let data_type = field.data_type();
        let mut compressed_size = 0u64;
        let mut num_values = 0u64;
        let mut null_count = Some(0u64);
        let mut min_value: Option<Vec<u8>> = None;
        let mut max_value: Option<Vec<u8>> = None;
        let mut bounds_known = true;
        for row_group in row_groups {
            let chunk = &row_group.chunks[index];
            compressed_size = compressed_size
                .checked_add(chunk.compressed_size)
                .ok_or_else(|| invalid("column sizes overflow"))?;
            num_values = num_values
                .checked_add(chunk.num_values)
                .ok_or_else(|| invalid("column value counts overflow"))?;
            let Some(statistics) = &chunk.statistics else {
                null_count = None;
                bounds_known = false;
                continue;
            };
            null_count = match (null_count, statistics.null_count) {
                (Some(total), Some(count)) => total.checked_add(count),
                _ => None,
            };
            match (&statistics.min_value, &statistics.max_value) {
                (Some(min), Some(max)) => {
                    min_value = Some(smaller_value(data_type, min_value, min)?);
                    max_value = Some(larger_value(data_type, max_value, max)?);
                }
                _ => bounds_known = false,
            }
        }
        columns.push(ColumnStatistics {
            path: path.clone(),
            compressed_size,
            num_values,
            null_count,
            min_value: if bounds_known { min_value } else { None },
            max_value: if bounds_known { max_value } else { None },
        });
    }
    Ok(columns)
}

/// 2 つの統計の値を、データ型に応じた順序で比べる
fn compare_values(
    data_type: DataType,
    left: &[u8],
    right: &[u8],
) -> Result<core::cmp::Ordering, Error> {
    match data_type {
        // false < true の順序で比べる
        DataType::Boolean => Ok(left.cmp(right)),
        // 符号付き整数として比べる
        DataType::Int32 => {
            Ok(i32::from_le_bytes(fixed(left)?).cmp(&i32::from_le_bytes(fixed(right)?)))
        }
        // 時刻は、符号付き整数としての順序で比べる
        DataType::Int64 | DataType::Timestamp => {
            Ok(i64::from_le_bytes(fixed(left)?).cmp(&i64::from_le_bytes(fixed(right)?)))
        }
        // 浮動小数点数は全順序で比べる
        DataType::Float32 => Ok(f32::from_bits(u32::from_le_bytes(fixed(left)?))
            .total_cmp(&f32::from_bits(u32::from_le_bytes(fixed(right)?)))),
        DataType::Float64 => Ok(f64::from_bits(u64::from_le_bytes(fixed(left)?))
            .total_cmp(&f64::from_bits(u64::from_le_bytes(fixed(right)?)))),
        // 符号なしのバイト列として比べる
        DataType::Binary | DataType::String => Ok(left.cmp(right)),
        DataType::Variant => Err(invalid("variant columns have no statistics")),
    }
}

/// 固定長の値のバイト列を、決まった長さの配列にする
fn fixed<const N: usize>(bytes: &[u8]) -> Result<[u8; N], Error> {
    bytes
        .try_into()
        .map_err(|_| invalid("column statistics value has an invalid length"))
}

/// 候補のほうが小さければ、候補を返す
fn smaller_value(
    data_type: DataType,
    current: Option<Vec<u8>>,
    candidate: &[u8],
) -> Result<Vec<u8>, Error> {
    match current {
        None => Ok(candidate.to_vec()),
        Some(value) => {
            if compare_values(data_type, candidate, &value)? == core::cmp::Ordering::Less {
                Ok(candidate.to_vec())
            } else {
                Ok(value)
            }
        }
    }
}

/// 候補のほうが大きければ、候補を返す
fn larger_value(
    data_type: DataType,
    current: Option<Vec<u8>>,
    candidate: &[u8],
) -> Result<Vec<u8>, Error> {
    match current {
        None => Ok(candidate.to_vec()),
        Some(value) => {
            if compare_values(data_type, candidate, &value)? == core::cmp::Ordering::Greater {
                Ok(candidate.to_vec())
            } else {
                Ok(value)
            }
        }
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

/// 辞書ページの値を複写する前に確かめる、予算の内訳。
struct DictionaryBudget {
    /// この葉より前に読み出していた推定バイト数。
    base_bytes: usize,
    /// この葉の、ここまでの値の推定バイト数。
    values_bytes: usize,
    /// この葉の、ここまでの有効フラグのバイト数。
    validity_bytes: usize,
    /// 1 ファイルで読み出してよい推定バイト数。
    max_decoded_bytes: usize,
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
    budget: DictionaryBudget,
) -> Result<(), Error> {
    let valid_rows = validity.map_or(num_values, |validity| {
        validity.iter().filter(|valid| **valid).count()
    });
    let indices = dictionary::decode_indices(bytes, valid_rows)?;
    // 辞書の 1 エントリは 1 ページのサイズまで許されるが、行数分だけ複写すると
    // ページのサイズをはるかに超える。番号を復号した時点で、実際に複写する量を
    // 求めてから上限を確かめる。番号の並び自体も一時的に確保するため、その分も数える
    let mut additional_bytes = num_values
        .saturating_mul(core::mem::size_of::<Vec<u8>>())
        .saturating_add(indices.len().saturating_mul(core::mem::size_of::<u32>()));
    for index in &indices {
        let entry = usize::try_from(*index)
            .ok()
            .and_then(|index| entries.get(index))
            .ok_or_else(|| invalid("dictionary index is out of range"))?;
        additional_bytes = additional_bytes.saturating_add(entry.len());
    }
    check_decoded_bytes(
        budget.base_bytes,
        budget.values_bytes,
        budget.validity_bytes,
        additional_bytes,
        budget.max_decoded_bytes,
    )?;
    let mut indices = indices.into_iter();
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
fn chunk_range(chunk: &ChunkInfo, data_end: u64) -> Result<(u64, u64), Error> {
    let out_of_range = || invalid("column chunk is outside the data area");
    // 辞書ページがある場合は、それが Column Chunk の先頭である
    let first_page = chunk
        .dictionary_page_offset
        .unwrap_or(chunk.data_page_offset);
    let end = first_page
        .checked_add(chunk.compressed_size)
        .ok_or_else(out_of_range)?;
    if first_page < format::MAGIC.len() as u64 || end > data_end {
        return Err(out_of_range());
    }
    Ok((first_page, end))
}

/// Ake の書き出す統計情報を、値を再集計せずに Footer へ移す。
fn retained_statistics(stats: format::ChunkStatistics) -> Result<Statistics, Error> {
    let null_count = stats
        .null_count
        .ok_or_else(|| invalid("column statistics lack null count"))?;
    let min_max = match (stats.min_value, stats.max_value) {
        (Some(min), Some(max)) => Some(MinMax { min, max }),
        (None, None) => None,
        _ => return Err(invalid("column statistics lack one bound")),
    };
    Ok(Statistics {
        null_count,
        min_max,
    })
}

/// ローカルの行 ID と更新番号は追加先のテーブルでは意味を持たない。各ローグループの
/// 末尾から予約列のページを外し、残すページの位置とローグループのサイズを更新する。
/// 根拠: Apache Iceberg Table Spec v3 "Row Lineage" の新規行の継承規則。
/// 将来変更される可能性がある。
pub(super) fn without_row_lineage(
    metadata: &[u8],
    data_end: u64,
) -> Result<super::PushFileLayout, Error> {
    let info = format::read_file_metadata(metadata)?;
    let retained = info
        .schema
        .fields()
        .strip_suffix(&row_lineage::fields())
        .ok_or_else(|| invalid("row lineage columns do not match the expected schema suffix"))?;
    let schema = Schema::new(retained.to_vec())?;
    // VARIANT が複数の葉を持つので、トップレベルの列数で区切らない。
    let keep: usize = retained.iter().map(format::leaf_count).sum();
    let compression = info
        .row_groups
        .first()
        .and_then(|group| group.chunks.first())
        .map_or(Compression::Uncompressed, |chunk| chunk.compression);
    let mut ranges = Vec::new();
    let mut groups = Vec::new();
    let mut cursor = format::MAGIC.len() as u64;
    let mut copy_from = 0;
    let mut removed = 0;
    for group in info.row_groups {
        let mut columns = Vec::new();
        let mut uncompressed = 0u64;
        for (index, chunk) in group.chunks.into_iter().enumerate() {
            let (start, end) = chunk_range(&chunk, data_end)?;
            // Ake は先頭の Magic Bytes から Footer 直前まで隙間なく順に書く。
            // 重複や範囲外のページがある場合に、別の列のバイト列を送信してはならない。
            if start != cursor || !(start..end).contains(&chunk.data_page_offset) {
                return Err(invalid(
                    "column chunks do not match the expected page layout",
                ));
            }
            cursor = end;
            if index >= keep {
                if index == keep {
                    ranges.push(copy_from..start);
                }
                removed += end - start;
                continue;
            }
            if chunk.compression != compression {
                return Err(invalid(
                    "retained columns have different compression codecs",
                ));
            }
            // 圧縮後の合計は配置の検証で data_end 以下と分かる。圧縮前は別に検証する。
            uncompressed = uncompressed
                .checked_add(chunk.uncompressed_size)
                .filter(|size| i64::try_from(*size).is_ok())
                .ok_or_else(|| invalid("row group uncompressed size overflows"))?;
            columns.push(format::ColumnChunkMeta {
                dictionary_page_offset: chunk.dictionary_page_offset.map(|offset| offset - removed),
                data_page_offset: chunk.data_page_offset - removed,
                compressed_size: chunk.compressed_size,
                uncompressed_size: chunk.uncompressed_size,
                statistics: chunk.statistics.map(retained_statistics).transpose()?,
            });
        }
        copy_from = cursor;
        groups.push(format::RowGroupMeta {
            num_rows: group.num_rows,
            columns,
        });
    }
    if cursor != data_end {
        return Err(invalid("column chunks do not end at the footer"));
    }
    if groups.is_empty() {
        // 行がないファイルにも先頭の Magic Bytes が必要になる。
        ranges.push(0..cursor);
    }
    let mut metadata = Vec::new();
    format::write_file_metadata(&mut metadata, &schema, compression, &groups);
    Ok(super::PushFileLayout { ranges, metadata })
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use super::*;

    /// Footer の統計情報は、ローグループをまたいでカラムごとにまとめられる。
    #[test]
    fn footer_aggregates_column_statistics_across_row_groups() {
        use crate::parquet::column::{Column, ColumnBatch};
        use crate::parquet::encoder::{EncoderOptions, ParquetEncoder};
        use crate::parquet::schema::Field;

        let schema = Schema::new(vec![
            Field::new("value", DataType::Int64),
            Field::new("name", DataType::String),
        ])
        .expect("スキーマは正しい");
        let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
        for (value, name) in [(7i64, "c"), (-3, "a")] {
            let batch = ColumnBatch::new(vec![
                Column::int64(vec![value]),
                Column::string(vec![name.to_string()]),
            ])
            .expect("バッチは正しい");
            encoder.append_batch(&batch).expect("追加できる");
            // 1 行ごとにローグループを確定させ、まとめる対象を作る
            encoder.flush_row_group().expect("確定できる");
        }
        encoder.finish().expect("終了できる");
        let bytes = encoder.drain();
        let info = read_footer(&bytes, bytes.len() as u64, bytes.len()).expect("読める");

        assert_eq!(info.num_row_groups(), 2);
        // 行グループの開始オフセットは、ファイルの先頭から昇順に並ぶ
        let offsets = info.row_group_offsets();
        assert_eq!(offsets.len(), 2);
        assert!(offsets[0] >= 4, "Magic Bytes の後ろから始まる");
        assert!(offsets[0] < offsets[1]);
        assert!(offsets[1] < bytes.len() as u64);
        let columns = info.column_statistics();
        assert_eq!(columns.len(), 2);
        // 整数のカラムは、符号付きの順序で最小値と最大値をまとめる
        assert_eq!(columns[0].path(), ["value".to_string()]);
        assert_eq!(columns[0].num_values(), 2);
        assert_eq!(columns[0].null_count(), Some(0));
        assert_eq!(
            columns[0].min_value(),
            Some((-3i64).to_le_bytes().as_slice())
        );
        assert_eq!(columns[0].max_value(), Some(7i64.to_le_bytes().as_slice()));
        // 文字列のカラムは、バイト列の辞書順で最小値と最大値をまとめる
        assert_eq!(columns[1].path(), ["name".to_string()]);
        assert_eq!(columns[1].min_value(), Some(b"a".as_slice()));
        assert_eq!(columns[1].max_value(), Some(b"c".as_slice()));
    }

    /// 統計情報を書かない設定では、NULL の個数も最小値も最大値もない。
    #[test]
    fn footer_has_no_statistics_when_disabled() {
        use crate::parquet::column::{Column, ColumnBatch};
        use crate::parquet::encoder::{EncoderOptions, ParquetEncoder};
        use crate::parquet::schema::Field;

        let schema =
            Schema::new(vec![Field::new("value", DataType::Int64)]).expect("スキーマは正しい");
        let mut encoder = ParquetEncoder::new(
            schema,
            EncoderOptions {
                statistics: false,
                ..Default::default()
            },
        );
        let batch = ColumnBatch::new(vec![Column::int64(vec![1, 2])]).expect("バッチは正しい");
        encoder.append_batch(&batch).expect("追加できる");
        encoder.finish().expect("終了できる");
        let bytes = encoder.drain();
        let info = read_footer(&bytes, bytes.len() as u64, bytes.len()).expect("読める");

        let columns = info.column_statistics();
        assert_eq!(columns.len(), 1);
        assert_eq!(columns[0].num_values(), 2);
        assert_eq!(columns[0].null_count(), None);
        assert_eq!(columns[0].min_value(), None);
        assert_eq!(columns[0].max_value(), None);
    }

    /// 全 NULL のローグループを含むカラムは、NULL の個数を足し、最小値と最大値を落とす。
    #[test]
    fn footer_statistics_merge_null_counts_across_row_groups() {
        use crate::parquet::column::{Column, ColumnBatch};
        use crate::parquet::encoder::{EncoderOptions, ParquetEncoder};
        use crate::parquet::schema::Field;

        let schema = Schema::new(vec![
            Field::new("value", DataType::Int64),
            Field::nullable("maybe", DataType::Int64),
        ])
        .expect("スキーマは正しい");
        let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
        let first = ColumnBatch::new(vec![
            Column::int64(vec![1]),
            Column::int64(vec![0])
                .with_validity(vec![false])
                .expect("有効フラグの個数は一致している"),
        ])
        .expect("バッチは正しい");
        encoder.append_batch(&first).expect("追加できる");
        encoder.flush_row_group().expect("確定できる");
        let second = ColumnBatch::new(vec![
            Column::int64(vec![2]),
            Column::int64(vec![5])
                .with_validity(vec![true])
                .expect("有効フラグの個数は一致している"),
        ])
        .expect("バッチは正しい");
        encoder.append_batch(&second).expect("追加できる");
        encoder.finish().expect("終了できる");
        let bytes = encoder.drain();
        let info = read_footer(&bytes, bytes.len() as u64, bytes.len()).expect("読める");

        let columns = info.column_statistics();
        assert_eq!(columns[1].num_values(), 2);
        assert_eq!(columns[1].null_count(), Some(1));
        assert!(columns[1].min_value().is_none());
        assert!(columns[1].max_value().is_none());
    }

    /// NaN だけのローグループを含むカラムは、最小値と最大値を落とす。
    #[test]
    fn footer_statistics_drop_bounds_for_all_nan_row_groups() {
        use crate::parquet::column::{Column, ColumnBatch};
        use crate::parquet::encoder::{EncoderOptions, ParquetEncoder};
        use crate::parquet::schema::Field;

        let schema =
            Schema::new(vec![Field::new("value", DataType::Float64)]).expect("スキーマは正しい");
        let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
        encoder
            .append_batch(
                &ColumnBatch::new(vec![Column::float64(vec![f64::NAN])]).expect("バッチは正しい"),
            )
            .expect("追加できる");
        encoder.flush_row_group().expect("確定できる");
        encoder
            .append_batch(
                &ColumnBatch::new(vec![Column::float64(vec![1.0])]).expect("バッチは正しい"),
            )
            .expect("追加できる");
        encoder.finish().expect("終了できる");
        let bytes = encoder.drain();
        let info = read_footer(&bytes, bytes.len() as u64, bytes.len()).expect("読める");

        let columns = info.column_statistics();
        assert_eq!(columns[0].num_values(), 2);
        assert_eq!(columns[0].null_count(), Some(0));
        assert!(columns[0].min_value().is_none());
        assert!(columns[0].max_value().is_none());
    }

    /// 4 GiB を超えるオフセットでも、範囲の計算を usize に丸めずに行う。
    #[test]
    fn chunk_range_accepts_offsets_above_four_gibibytes() {
        let base = 1u64 << 32;
        let chunk = ChunkInfo {
            compression: Compression::Uncompressed,
            dictionary_page_offset: Some(base),
            data_page_offset: base + 10,
            uncompressed_size: 20,
            compressed_size: 20,
            num_values: 1,
            statistics: None,
        };
        assert_eq!(chunk_range(&chunk, base + 100), Ok((base, base + 20)));
    }

    /// 辞書の複写前検査は、大きなエントリを 1 つも複写せずにエラーを返す。
    #[test]
    fn dictionary_page_budget_is_checked_before_copying() {
        let entry = [0u8; 8 * 1024];
        let entries: [&[u8]; 1] = [&entry];
        // ビット幅 1、長さ 2 の RLE Run で、どちらも辞書の 0 番を指す
        let indices = [0x01, 0x04, 0x00];
        let mut out = Vec::new();
        let error = decode_dictionary_page(
            &mut out,
            &entries,
            &indices,
            None,
            2,
            DictionaryBudget {
                base_bytes: 0,
                values_bytes: 0,
                validity_bytes: 0,
                max_decoded_bytes: 1024,
            },
        )
        .expect_err("上限を超える");
        assert!(
            matches!(error, Error::DecodedBytesLimitExceeded { limit: 1024 }),
            "実際のエラー={error:?}"
        );
        assert!(out.is_empty(), "予算を超えた辞書の値を複写してはいけない");
    }

    /// 4 GiB を超える Column Chunk のオフセットでも Footer を読める。
    #[test]
    fn read_footer_accepts_offsets_above_four_gibibytes() {
        let base = 1u64 << 32;
        let schema = Schema::new(vec![crate::parquet::schema::Field::new(
            "value",
            DataType::Int64,
        )])
        .expect("スキーマは正しい");
        let row_group = format::RowGroupMeta {
            num_rows: 1,
            columns: vec![format::ColumnChunkMeta {
                dictionary_page_offset: None,
                data_page_offset: base,
                uncompressed_size: 10,
                compressed_size: 10,
                statistics: None,
            }],
        };
        let mut footer = Vec::new();
        format::write_file_metadata(
            &mut footer,
            &schema,
            Compression::Uncompressed,
            &[row_group],
        );
        let mut tail = footer.clone();
        tail.extend_from_slice(&(footer.len() as u32).to_le_bytes());
        tail.extend_from_slice(&format::MAGIC);

        let file_len = base + 100 + tail.len() as u64;
        let info = read_footer(&tail, file_len, 1024 * 1024).expect("Footer を読める");
        assert_eq!(info.num_rows(), 1);
        assert_eq!(info.row_group_rows(), &[1]);
    }
}

#[cfg(test)]
mod row_lineage_tests {
    use super::{ParquetReader, read_footer};
    use crate::parquet::column::{Column, ColumnBatch};
    use crate::parquet::encoder::{EncoderOptions, ParquetEncoder};
    use crate::parquet::schema::{DataType, Field, Schema};
    use crate::row_lineage;
    use alloc::vec;

    /// 行リネージの予約 field ID を持つ Parquet を、そのまま読み戻せる。
    #[test]
    fn reserved_row_lineage_field_ids_round_trip() {
        let [row_id, last_updated] = row_lineage::fields();
        assert!(row_lineage::is_field(&row_id));
        assert!(row_lineage::is_field(&last_updated));
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64),
            row_id,
            last_updated,
        ])
        .expect("スキーマは正しい");
        let mut encoder = ParquetEncoder::new(schema.clone(), EncoderOptions::default());
        let batch = ColumnBatch::new(vec![
            Column::int64(vec![10]),
            Column::int64(vec![0]),
            Column::int64(vec![1]),
        ])
        .expect("バッチは正しい");
        encoder.append_batch(&batch).expect("追加できる");
        encoder.finish().expect("終了できる");
        let bytes = encoder.drain();

        let footer = read_footer(&bytes, bytes.len() as u64, bytes.len()).expect("Footer を読める");
        let fields = footer.schema().fields();
        assert_eq!(fields.len(), 3);
        assert_eq!(fields[1].field_id(), Some(row_lineage::ROW_ID_FIELD_ID));
        assert_eq!(
            fields[2].field_id(),
            Some(row_lineage::LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID)
        );

        let reader = ParquetReader::new(&bytes).expect("Parquet を読める");
        let read = reader.read_row_group(0, 10).expect("行グループを読める");
        assert_eq!(read.num_rows(), 1);
        assert_eq!(read.columns().len(), 3);
    }
}

#[cfg(test)]
mod rewrite_tests {
    use super::{ParquetReader, read_footer};
    use crate::parquet::column::{Column, ColumnBatch};
    use crate::parquet::encoder::{EncoderOptions, ParquetEncoder};
    use crate::parquet::schema::{DataType, Field, Schema};
    use crate::parquet::{format, plan_push_file, rewrite_footer_field_ids};
    use crate::row_lineage;
    use alloc::string::ToString;
    use alloc::vec;

    /// Footer の field ID を書き換えても、データ本体と統計情報は変わらず読める。
    #[test]
    fn rewrite_field_ids_updates_footer_without_moving_data() {
        let [row_id, last_updated] = row_lineage::fields();
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64).with_field_id(1),
            Field::new("label", DataType::String).with_field_id(2),
            Field::new("_ake_partition_start", DataType::Timestamp).with_field_id(1_000_000),
            row_id,
            last_updated,
        ])
        .expect("スキーマは正しい");
        let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
        let batch = ColumnBatch::new(vec![
            Column::int64(vec![7]),
            Column::string(vec!["seven".to_string()]),
            Column::timestamp(vec![123]),
            Column::int64(vec![0])
                .with_validity(vec![true])
                .expect("行 ID の配列長が一致する"),
            Column::int64(vec![1])
                .with_validity(vec![true])
                .expect("更新番号の配列長が一致する"),
        ])
        .expect("バッチは正しい");
        encoder.append_batch(&batch).expect("追加できる");
        encoder.finish().expect("終了できる");
        let mut bytes = encoder.drain();

        let footer_length = u32::from_le_bytes(
            bytes[bytes.len() - 8..bytes.len() - 4]
                .try_into()
                .expect("Footer の長さは 4 バイトである"),
        ) as usize;
        let metadata_start = bytes.len() - 8 - footer_length;
        // 旧版で作られたファイルを想定し、変換時の実装名で created_by が上書きされないか確かめる。
        let end = bytes.len() - 8;
        let metadata = &mut bytes[metadata_start..end];
        let creator = metadata
            .windows(12)
            .position(|window| window == b"ake version ")
            .expect("作成元がある");
        metadata[creator..creator + 3].copy_from_slice(b"old");
        // 先頭 2 列は ID を交換する。末尾追加前のファイルには対応表の 3 列目がない。
        let local = [1, 2, 1_000_001, 1_000_000];
        let remote = [2, 1, 42, 30];
        let new_metadata = rewrite_footer_field_ids(metadata, &local, &remote)
            .expect("Footer の field ID を書き換えられる");
        assert!(new_metadata.len() < metadata.len());
        assert_eq!(
            rewrite_footer_field_ids(&new_metadata, &remote, &local).expect("元の ID に戻せる"),
            metadata,
            "ID 以外のフィールドはバイト単位で一致する"
        );
        let mut rewritten = bytes[..metadata_start].to_vec();
        rewritten.extend_from_slice(&new_metadata);
        rewritten.extend_from_slice(&(new_metadata.len() as u32).to_le_bytes());
        rewritten.extend_from_slice(&format::MAGIC);

        let footer =
            read_footer(&rewritten, rewritten.len() as u64, rewritten.len()).expect("読める");
        let fields = footer.schema().fields();
        assert_eq!(fields[0].field_id(), Some(2));
        assert_eq!(fields[1].field_id(), Some(1));
        assert_eq!(fields[2].field_id(), Some(30));
        // 物理ファイルにだけある行リネージ用の予約列は対応表に含めず、ID も変えない。
        assert_eq!(fields[3].field_id(), Some(row_lineage::ROW_ID_FIELD_ID));
        assert_eq!(
            fields[4].field_id(),
            Some(row_lineage::LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID)
        );
        // 行数と統計情報は変わらない
        assert_eq!(footer.num_rows(), 1);
        assert_eq!(
            footer.column_statistics()[0].min_value(),
            Some(7i64.to_le_bytes().as_slice())
        );
        // 変更後の ID と並び順が違っても、データ本体をそのまま読める。
        let reader = ParquetReader::new(&rewritten).expect("Parquet を読める");
        let read = reader.read_row_group(0, 10).expect("行グループを読める");
        assert_eq!(read, batch);
    }

    /// 予約列の欠落や順序の不整合を見逃すと、送信すべき列を誤って取り除き得る。
    /// ID を変更しない場合でも、不完全な末尾は拒否する。
    #[test]
    fn push_rejects_invalid_lineage_columns() {
        let [row_id, updated] = row_lineage::fields();
        let id = Field::new("id", DataType::Int64).with_field_id(1);
        for fields in [
            vec![id.clone(), row_id.clone()],
            vec![id.clone(), updated.clone(), row_id.clone()],
            vec![row_id, updated, id],
        ] {
            let schema = Schema::new(fields).expect("汎用のスキーマとしては正しい");
            let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
            encoder.finish().expect("空のファイルも書ける");
            let bytes = encoder.drain();
            assert!(plan_push_file(&bytes[4..bytes.len() - 8], 4, &[1], &[1]).is_err());
        }
    }

    /// 汎用の Parquet では ID のない列をそのまま書き、列位置で ID を補わない。
    #[test]
    fn omitted_field_ids_do_not_collide_with_explicit_ids() {
        // 2 列目を列位置で採番すると、先頭の列に指定した ID と衝突する。
        // 通常の列と、グループとして書く VARIANT の両方で未指定のままにする。
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64).with_field_id(2),
            Field::nullable("label", DataType::String),
            Field::new("payload", DataType::Variant),
        ])
        .expect("スキーマは正しい");
        let mut encoder = ParquetEncoder::new(schema.clone(), EncoderOptions::default());
        encoder.finish().expect("空のファイルも書ける");
        let bytes = encoder.drain();
        let footer = read_footer(&bytes, bytes.len() as u64, bytes.len()).expect("Footer を読める");
        assert_eq!(footer.schema().fields(), schema.fields());
    }

    /// 実ファイルに現れない列も含め、対応表全体で正の一意な ID が必要である。
    #[test]
    fn rewrite_rejects_invalid_mappings() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64).with_field_id(1)])
            .expect("スキーマは正しい");
        let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
        encoder.finish().expect("空のファイルも書ける");
        let bytes = encoder.drain();
        // 行のないファイルでは先頭の Magic Bytes の直後が Footer になる。
        let metadata = &bytes[4..bytes.len() - 8];
        assert!(rewrite_footer_field_ids(metadata, &[1], &[7]).is_ok());
        for (local, remote) in [
            (vec![], vec![]),
            (vec![1], vec![7, 8]),
            (vec![1, 1], vec![7, 8]),
            (vec![1, 2], vec![7, 7]),
            (vec![1, 0], vec![7, 8]),
            (vec![1], vec![-1]),
            (vec![1], vec![2_147_483_448]),
            (vec![1, row_lineage::ROW_ID_FIELD_ID], vec![7, 8]),
            (vec![2], vec![7]),
        ] {
            assert!(
                rewrite_footer_field_ids(metadata, &local, &remote).is_err(),
                "不正な対応表を拒否する: {local:?} → {remote:?}"
            );
        }
    }
}
