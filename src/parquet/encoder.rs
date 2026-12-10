//! カラムバッチを Parquet のバイト列へ逐次エンコードする。

use alloc::vec::Vec;

use shiguredo_zstd::encoder::append_frame;

use crate::parquet::column::{Column, ColumnBatch, Values, VariantValue};
use crate::parquet::compression::Compression;
use crate::parquet::dictionary::Dictionary;
use crate::parquet::error::Error;
use crate::parquet::format::{self, ColumnChunkMeta, RowGroupMeta, ValueEncoding};
use crate::parquet::levels;
use crate::parquet::plain::{self, VariantPart};
use crate::parquet::schema::{DataType, Schema};
use crate::parquet::statistics::{self, Statistics};

/// パーティションの開始時刻を繰り返す、INT64 のカラムを作る。
fn partition_start_column(partition_start_ms: u64, rows: usize) -> Column {
    let value = i64::try_from(partition_start_ms).unwrap_or(i64::MAX);
    Column::int64(core::iter::repeat_n(value, rows).collect())
}

/// 未確定のローグループとしてバッファリングできる概算サイズの上限 (バイト)。
///
/// Parquet はページのサイズとページ内の値の個数を符号付き 32 bit 整数 (最大約 2 GiB) で
/// 表現する。ローグループ全体の概算サイズを 1 GiB 以下に抑えておけば、その一部である
/// ページのサイズ・値の個数・個々の値の長さが 32 bit の範囲を超えることはない。
///
/// 上限を 2 GiB ではなく 1 GiB としているのは、ページが概算サイズより大きくなることが
/// あるためである。圧縮しても縮まないデータでは、圧縮後のページがフレームとブロックの
/// ヘッダーの分だけ大きくなる。NULL を許容するカラムでは、Definition Level の分
/// (最大で「行数 / 8 + 十数バイト」) が加わる。有効フラグを持つバッチと持たないバッチが
/// 混ざると、この分は概算サイズに数えられていないことがある。行数は概算サイズ以下なので、
/// 圧縮前のページは概算サイズの 9 / 8 倍に十数バイトを足した大きさを超えない。
///
/// 根拠: Apache Parquet Format の `parquet.thrift`
/// (`PageHeader.uncompressed_page_size` / `PageHeader.compressed_page_size` /
/// `DataPageHeader.num_values` は i32)。フォーマットは将来変更される可能性がある。
const ROW_GROUP_BYTES_HARD_LIMIT: usize = 1 << 30;

/// エンコーダーの動作設定。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncoderOptions {
    /// ローグループ単位のカラム統計情報 (Min / Max) を生成するかどうか。
    ///
    /// 既定値は `true`。
    pub statistics: bool,
    /// ページの圧縮方式。
    ///
    /// 既定値は [`Compression::Zstd`]。
    pub compression: Compression,
    /// 未確定のローグループとしてバッファリングできる概算サイズの上限 (バイト)。
    ///
    /// 上限を超える追加は [`Error::RowGroupTooLarge`] で拒否される。
    /// 1 GiB を超える値を指定した場合は 1 GiB として扱う
    /// (Parquet がページのサイズを符号付き 32 bit 整数で表現するため)。
    ///
    /// 既定値は 1 GiB。
    pub max_row_group_bytes: usize,
}

impl Default for EncoderOptions {
    fn default() -> Self {
        Self {
            statistics: true,
            compression: Compression::Zstd,
            max_row_group_bytes: ROW_GROUP_BYTES_HARD_LIMIT,
        }
    }
}

/// Sans I/O な Streaming Parquet Encoder。
///
/// 1 つのエンコーダーが 1 つの Parquet ファイルに対応する。
/// 生成したバイト列はエンコーダー内部の出力バッファに溜まり、[`ParquetEncoder::drain`] で
/// 回収するまで保持される。回収したバイト列を先頭から順に連結したものが Parquet ファイルになる。
///
/// 出力は Seek を必要としない Single-pass で、回収済みのバイト列を後から書き換えることはない。
///
/// ファイルは以下の構造になる。
///
/// ```text
/// PAR1
/// ローグループ 0 (葉のカラムごとに Data Page を 1 つずつ。辞書を使うカラムは、その前に辞書ページ)
/// ローグループ 1
/// ...
/// File Metadata
/// Metadata Length
/// PAR1
/// ```
pub struct ParquetEncoder {
    schema: Schema,
    statistics: bool,
    compression: Compression,
    max_row_group_bytes: usize,
    /// 未確定のローグループとして保持しているカラムデータ。スキーマと同じ並びである。
    row_group: Vec<Column>,
    buffered_rows: usize,
    buffered_bytes: usize,
    /// 確定済みのローグループのメタデータ。Footer を生成するために保持し続ける。
    row_groups: Vec<RowGroupMeta>,
    /// 未回収の出力バイト列。
    output: Vec<u8>,
    bytes_drained: u64,
    finished: bool,
}

impl ParquetEncoder {
    /// スキーマと設定からエンコーダーを作る。
    ///
    /// 作成した時点でファイル先頭の Magic Bytes (`PAR1`) が出力バッファに入る。
    pub fn new(schema: Schema, options: EncoderOptions) -> Self {
        let row_group = empty_columns(&schema);
        Self {
            schema,
            statistics: options.statistics,
            compression: options.compression,
            max_row_group_bytes: options.max_row_group_bytes.min(ROW_GROUP_BYTES_HARD_LIMIT),
            row_group,
            buffered_rows: 0,
            buffered_bytes: 0,
            row_groups: Vec::new(),
            output: format::MAGIC.to_vec(),
            bytes_drained: 0,
            finished: false,
        }
    }

    /// バッチを未確定のローグループに追加する。
    ///
    /// この時点ではエンコードを行わず、バイト列も出力されない。
    /// エラーを返した場合、エンコーダーの状態は変化しない。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - `finish()` 済みである ([`Error::Finished`])
    /// - バッチのカラム数がスキーマと一致しない ([`Error::ColumnCountMismatch`])
    /// - バッチのカラムのデータ型がスキーマと一致しない ([`Error::ColumnTypeMismatch`])
    /// - NULL を許容しないカラムに NULL の行が含まれている ([`Error::UnexpectedNull`])
    /// - 追加するとローグループの概算サイズが上限を超える ([`Error::RowGroupTooLarge`])
    pub fn append_batch(&mut self, batch: &ColumnBatch) -> Result<(), Error> {
        // エラー時に状態を変化させないため、検証をすべて終えてから追加する
        let size = self.validate_batch(batch)?;
        for (buffered, column) in self.row_group.iter_mut().zip(batch.columns()) {
            buffered.append(column);
        }
        self.buffered_rows += batch.num_rows();
        self.buffered_bytes = size;
        Ok(())
    }

    /// バッチの所有権を受け取り、未確定のローグループに追加する。
    ///
    /// 意味とエラーは [`ParquetEncoder::append_batch`] と同じである。追加した値を
    /// 複写せずに移すため、可変長の値のデータ本体を複写しない。
    ///
    /// エラーを返した場合、エンコーダーの状態は変化しない。渡したバッチは破棄される。
    pub fn append_batch_owned(&mut self, batch: ColumnBatch) -> Result<(), Error> {
        // エラー時に状態を変化させないため、検証をすべて終えてから追加する
        let size = self.validate_batch(&batch)?;
        let num_rows = batch.num_rows();
        for (buffered, column) in self.row_group.iter_mut().zip(batch.into_columns()) {
            buffered.append_owned(column);
        }
        self.buffered_rows += num_rows;
        self.buffered_bytes = size;
        Ok(())
    }

    /// バッチの末尾に、パーティションの開始時刻の列を付けて追加する。
    ///
    /// スキーマの最後のカラムは INT64 でなければならない。バッチのカラム数は、スキーマの
    /// カラム数より 1 つ少ない。エラーを返した場合、エンコーダーの状態は変化しない。
    pub fn append_batch_with_partition_start(
        &mut self,
        batch: &ColumnBatch,
        partition_start_ms: u64,
    ) -> Result<(), Error> {
        let expected_columns = self.partition_batch_columns()?;
        let rows = batch.num_rows();
        let extra_bytes = rows.saturating_mul(8);
        let size = self.validate_batch_columns(batch, expected_columns, extra_bytes)?;
        for (buffered, column) in self.row_group.iter_mut().zip(batch.columns()) {
            buffered.append(column);
        }
        self.append_partition_column(partition_start_ms, rows);
        self.buffered_rows += rows;
        self.buffered_bytes = size;
        Ok(())
    }

    /// バッチの所有権を受け取り、末尾にパーティションの開始時刻の列を付けて追加する。
    ///
    /// 意味とエラーは [`ParquetEncoder::append_batch_with_partition_start`] と同じである。
    pub fn append_batch_owned_with_partition_start(
        &mut self,
        batch: ColumnBatch,
        partition_start_ms: u64,
    ) -> Result<(), Error> {
        let expected_columns = self.partition_batch_columns()?;
        let rows = batch.num_rows();
        let extra_bytes = rows.saturating_mul(8);
        let size = self.validate_batch_columns(&batch, expected_columns, extra_bytes)?;
        for (buffered, column) in self.row_group.iter_mut().zip(batch.into_columns()) {
            buffered.append_owned(column);
        }
        self.append_partition_column(partition_start_ms, rows);
        self.buffered_rows += rows;
        self.buffered_bytes = size;
        Ok(())
    }

    /// パーティションの開始時刻の列を追加できるスキーマか確かめ、バッチのカラム数を返す。
    fn partition_batch_columns(&self) -> Result<usize, Error> {
        let fields = self.schema.fields();
        let Some(last) = fields.last() else {
            return Err(Error::ColumnCountMismatch {
                expected: 1,
                actual: 0,
            });
        };
        if last.data_type() != DataType::Int64 {
            return Err(Error::ColumnTypeMismatch {
                index: fields.len() - 1,
                expected: DataType::Int64,
                actual: last.data_type(),
            });
        }
        Ok(fields.len() - 1)
    }

    /// パーティションの開始時刻の列を、未確定のローグループの末尾へ追加する。
    fn append_partition_column(&mut self, partition_start_ms: u64, rows: usize) {
        if let Some(buffered) = self.row_group.last_mut() {
            buffered.append(&partition_start_column(partition_start_ms, rows));
        }
    }

    /// バッチを未確定のローグループに追加できるか検証し、追加後の概算サイズを返す。
    ///
    /// [`ParquetEncoder::append_batch`] と [`ParquetEncoder::append_batch_owned`] の
    /// 共通処理である。エラーを返した場合、エンコーダーの状態は変化しない。
    fn validate_batch(&self, batch: &ColumnBatch) -> Result<usize, Error> {
        self.validate_batch_columns(batch, self.schema.fields().len(), 0)
    }

    /// 指定したカラム数までの検証を行い、追加分の概算バイト数を足したサイズを返す。
    fn validate_batch_columns(
        &self,
        batch: &ColumnBatch,
        expected_columns: usize,
        extra_bytes: usize,
    ) -> Result<usize, Error> {
        self.ensure_open()?;

        let fields = self.schema.fields();
        let columns = batch.columns();
        if columns.len() != expected_columns {
            return Err(Error::ColumnCountMismatch {
                expected: expected_columns,
                actual: columns.len(),
            });
        }
        let mut batch_bytes = extra_bytes;
        for (index, (field, column)) in fields.iter().zip(columns).enumerate() {
            if column.data_type() != field.data_type() {
                return Err(Error::ColumnTypeMismatch {
                    index,
                    expected: field.data_type(),
                    actual: column.data_type(),
                });
            }
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(Error::UnexpectedNull { index });
            }
            batch_bytes = batch_bytes.saturating_add(column.estimated_bytes());
        }
        let size = self.buffered_bytes.saturating_add(batch_bytes);
        if size > self.max_row_group_bytes {
            return Err(Error::RowGroupTooLarge {
                size,
                limit: self.max_row_group_bytes,
            });
        }
        Ok(size)
    }

    /// 未確定のローグループをエンコードし、出力バッファへ書き出す。
    ///
    /// バッファリングしている行がない場合は何もしない (空のローグループは生成しない)。
    ///
    /// `finish()` 済みの場合は [`Error::Finished`] を返す。
    pub fn flush_row_group(&mut self) -> Result<(), Error> {
        self.ensure_open()?;
        if self.buffered_rows == 0 {
            return Ok(());
        }

        let columns = core::mem::replace(&mut self.row_group, empty_columns(&self.schema));
        let num_rows = self.buffered_rows;
        self.buffered_rows = 0;
        self.buffered_bytes = 0;

        // どのカラムも 1 値あたり 1 バイト以上として概算サイズに数えているため、
        // 行数はローグループのサイズ上限 (1 GiB 以下) を超えない
        let num_values = to_page_i32(num_rows);

        let mut chunks = Vec::new();
        // カラムを 1 つずつ消費し、エンコードし終えたカラムのメモリを順に解放する
        for (index, column) in columns.into_iter().enumerate() {
            // NULL を許容するカラムでは、NULL の行がなくても値の前に Definition Level を置く。
            // 許容しないカラムには置かない
            let mut definition_levels = Vec::new();
            if self.schema.fields()[index].is_nullable() {
                match column.validity() {
                    Some(validity) => {
                        levels::encode_definition_levels(validity, &mut definition_levels);
                    }
                    None => {
                        let validity = alloc::vec![true; column.len()];
                        levels::encode_definition_levels(&validity, &mut definition_levels);
                    }
                }
            }
            let with_statistics = self.statistics;
            let compute_statistics = || with_statistics.then(|| statistics::compute(&column));
            match column.values() {
                Values::Variant(values) => {
                    // Variant は metadata と value の 2 つの葉のカラムとして、この順に書く。
                    // どちらもグループの中の必須のカラムなので、Definition Level は
                    // グループが NULL かどうかだけを表し、2 つのカラムで同じになる
                    let validity = column.validity();
                    chunks.push(self.write_variant_metadata(
                        num_values,
                        &definition_levels,
                        values,
                        validity,
                        compute_statistics(),
                    ));
                    chunks.push(self.write_plain_chunk(
                        num_values,
                        &definition_levels,
                        plain::variant_encoded_len(values, validity, VariantPart::Value),
                        |out| plain::encode_variant(values, validity, VariantPart::Value, out),
                        compute_statistics(),
                    ));
                }
                _ => {
                    let chunk = self.write_plain_chunk(
                        num_values,
                        &definition_levels,
                        plain::encoded_len(&column),
                        |out| plain::encode(&column, out),
                        compute_statistics(),
                    );
                    chunks.push(chunk);
                }
            }
        }
        self.row_groups.push(RowGroupMeta {
            num_rows: num_rows as u64,
            columns: chunks,
        });
        Ok(())
    }

    /// Variant の `metadata` のカラムを書き出し、その Column Chunk のメタデータを返す。
    ///
    /// `metadata` はキーの辞書であり、同じ形の値が続く限り、すべての行で同じバイト列になる。
    /// 辞書エンコーディングのほうが小さくなる場合は、異なるバイト列を辞書ページに 1 回ずつ
    /// 書き、Data Page には行ごとの番号だけを書く。行ごとにキーが違うなどで小さくならない
    /// 場合は、PLAIN で書く。
    fn write_variant_metadata(
        &mut self,
        num_values: i32,
        definition_levels: &[u8],
        values: &[VariantValue],
        validity: Option<&[bool]>,
        statistics: Option<Statistics>,
    ) -> ColumnChunkMeta {
        let plain_len = plain::variant_encoded_len(values, validity, VariantPart::Metadata);
        // 値のある行の metadata だけを、行の順に並べる
        let metadata = values
            .iter()
            .enumerate()
            .filter(|(row, _)| validity.is_none_or(|validity| validity[*row]))
            .map(|(_, value)| value.metadata());
        let dictionary = Dictionary::build(metadata);
        let entries_len = dictionary.entries_len();
        let indices_len = dictionary.indices_len();
        // ページヘッダーが 1 つ増える分は数えない。差が数バイトになるのは、数行しかない場合だけである
        if entries_len + indices_len >= plain_len {
            return self.write_plain_chunk(
                num_values,
                definition_levels,
                plain_len,
                |out| plain::encode_variant(values, validity, VariantPart::Metadata, out),
                statistics,
            );
        }

        // 辞書の値の個数は、値のある行数以下である
        let num_entries = to_page_i32(dictionary.num_entries());
        let dictionary_page = self.write_page(
            &[],
            entries_len,
            |out| dictionary.encode_entries(out),
            |out, uncompressed, compressed| {
                format::write_dictionary_page_header(out, num_entries, uncompressed, compressed);
            },
        );
        let data_page = self.write_page(
            definition_levels,
            indices_len,
            |out| dictionary.encode_indices(out),
            |out, uncompressed, compressed| {
                format::write_data_page_header(
                    out,
                    num_values,
                    ValueEncoding::Dictionary,
                    uncompressed,
                    compressed,
                );
            },
        );
        ColumnChunkMeta {
            dictionary_page_offset: Some(dictionary_page.offset),
            data_page_offset: data_page.offset,
            uncompressed_size: dictionary_page.uncompressed_size + data_page.uncompressed_size,
            compressed_size: dictionary_page.compressed_size + data_page.compressed_size,
            statistics,
        }
    }

    /// 葉のカラム 1 つ分を、PLAIN の Data Page 1 つとして出力バッファへ書き出し、
    /// その Column Chunk のメタデータを返す。
    ///
    /// - `num_values`: NULL の行も含めた行数
    /// - `definition_levels`: エンコード済みの Definition Level。持たないカラムでは空である
    /// - `values_len`: `encode_values` が書き出すバイト数
    /// - `encode_values`: 値のある行を PLAIN でエンコードして追記する関数
    fn write_plain_chunk(
        &mut self,
        num_values: i32,
        definition_levels: &[u8],
        values_len: usize,
        encode_values: impl FnOnce(&mut Vec<u8>),
        statistics: Option<Statistics>,
    ) -> ColumnChunkMeta {
        let page = self.write_page(
            definition_levels,
            values_len,
            encode_values,
            |out, uncompressed, compressed| {
                format::write_data_page_header(
                    out,
                    num_values,
                    ValueEncoding::Plain,
                    uncompressed,
                    compressed,
                );
            },
        );
        ColumnChunkMeta {
            dictionary_page_offset: None,
            data_page_offset: page.offset,
            uncompressed_size: page.uncompressed_size,
            compressed_size: page.compressed_size,
            statistics,
        }
    }

    /// ページを 1 つ出力バッファへ書き出し、その位置とサイズを返す。
    ///
    /// - `prefix`: ページ本体の先頭に置くバイト列 (Definition Level)。ない場合は空である
    /// - `values_len`: `encode_values` が書き出すバイト数
    /// - `encode_values`: ページ本体の残りを追記する関数
    /// - `write_header`: ページヘッダーを追記する関数。圧縮前と圧縮後の、ページ本体の
    ///   バイト数を受け取る
    fn write_page(
        &mut self,
        prefix: &[u8],
        values_len: usize,
        encode_values: impl FnOnce(&mut Vec<u8>),
        write_header: impl FnOnce(&mut Vec<u8>, i32, i32),
    ) -> PageSizes {
        let offset = self.bytes_written();
        let start = self.output.len();

        // エンコード後のサイズは概算サイズを大きく超えることはなく、概算サイズは 1 GiB 以下である
        let uncompressed_page_size = prefix.len() + values_len;
        let compressed_page_size = match self.compression {
            Compression::Uncompressed => {
                // ページヘッダーに本体のサイズを書く必要があるため、サイズを先に求めてから
                // ヘッダーと本体を出力バッファへ直接書き出す (値用の一時バッファを作らない)
                let page_size = to_page_i32(uncompressed_page_size);
                write_header(&mut self.output, page_size, page_size);
                self.output.extend_from_slice(prefix);
                encode_values(&mut self.output);
                uncompressed_page_size
            }
            Compression::Zstd => {
                // 圧縮後のサイズは圧縮してみるまで分からないため、ページ本体を
                // 一時バッファへエンコードし、圧縮結果も一時バッファで受ける
                let mut body = prefix.to_vec();
                encode_values(&mut body);
                let body_len = body.len();
                let mut compressed = Vec::new();
                // フレームにはページヘッダーの伸長サイズを重複して書かず、任意のチェックサムも省く
                append_frame(&body, &mut compressed)
                    .expect("never fails: encoding without a dictionary cannot fail");
                // 縮まないデータでも増えるのはヘッダーの分だけであり、
                // 圧縮前が 1 GiB 程度までなので圧縮後も i32 に収まる
                write_header(
                    &mut self.output,
                    to_page_i32(body_len),
                    to_page_i32(compressed.len()),
                );
                self.output.extend_from_slice(&compressed);
                compressed.len()
            }
        };
        // 書き出したバイト数からページ本体を除いた残りがページヘッダーの長さである
        let compressed_size = self.output.len() - start;
        let header_len = compressed_size - compressed_page_size;
        PageSizes {
            offset,
            uncompressed_size: (header_len + uncompressed_page_size) as u64,
            compressed_size: compressed_size as u64,
        }
    }

    /// 未回収の出力バイト列を返し、出力バッファを空にする。
    ///
    /// 返したバイト列の所有権は呼び出し側に移り、エンコーダーはそのメモリを保持しない。
    /// 返すバイト列のファイル内での絶対オフセットは、呼び出す直前の
    /// [`ParquetEncoder::bytes_drained`] の値である。
    ///
    /// 未回収のバイト列がない場合は空の `Vec` を返す。`finish()` 後も呼び出せる。
    pub fn drain(&mut self) -> Vec<u8> {
        let bytes = core::mem::take(&mut self.output);
        self.bytes_drained += bytes.len() as u64;
        bytes
    }

    /// 残りの行をローグループとして確定し、Footer を生成してエンコードを終了する。
    ///
    /// 生成した Footer は出力バッファに入るため、呼び出し後に [`ParquetEncoder::drain`] で
    /// 回収する必要がある。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - `finish()` 済みである ([`Error::Finished`])
    /// - Footer のメタデータが大きすぎる ([`Error::FooterTooLarge`])
    ///
    /// [`Error::FooterTooLarge`] を返した場合、Footer は出力されず、エンコーダーは
    /// 終了していない状態のままになる。ただし残りの行はローグループとして確定済みになる。
    pub fn finish(&mut self) -> Result<(), Error> {
        self.flush_row_group()?;

        let start = self.output.len();
        format::write_file_metadata(
            &mut self.output,
            &self.schema,
            self.compression,
            &self.row_groups,
        );
        let metadata_len = self.output.len() - start;
        // Footer の長さフィールドは 4 バイトであり、符号付きとして解釈する Reader もある
        let Ok(length) = i32::try_from(metadata_len) else {
            // Footer を何も出力しなかった状態へ戻す
            self.output.truncate(start);
            return Err(Error::FooterTooLarge { size: metadata_len });
        };
        self.output.extend_from_slice(&length.to_le_bytes());
        self.output.extend_from_slice(&format::MAGIC);
        self.finished = true;
        Ok(())
    }

    /// 未確定のローグループとしてバッファリングしている行数を返す。
    pub fn buffered_rows(&self) -> usize {
        self.buffered_rows
    }

    /// 未確定のローグループとしてバッファリングしているデータの概算サイズ (バイト) を返す。
    ///
    /// メモリ上の表現に基づく概算であり、エンコード後のサイズとは一致しない。
    /// 圧縮する前のローグループのデータ本体は、おおむねこの値以下になる。
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    /// これまでに生成した出力バイト列の総量を返す。
    ///
    /// 未回収のバイト列を含む。次に生成されるバイト列のファイル内での絶対オフセットに等しい。
    pub fn bytes_written(&self) -> u64 {
        self.bytes_drained + self.output.len() as u64
    }

    /// これまでに [`ParquetEncoder::drain`] で回収したバイト列の総量を返す。
    ///
    /// 次に回収されるバイト列のファイル内での絶対オフセットに等しい。
    pub fn bytes_drained(&self) -> u64 {
        self.bytes_drained
    }

    /// 確定済みのローグループの数を返す。
    pub fn num_row_groups(&self) -> usize {
        self.row_groups.len()
    }

    /// バッチの追加とローグループの確定を受け付けられる状態であることを確認する。
    fn ensure_open(&self) -> Result<(), Error> {
        if self.finished {
            return Err(Error::Finished);
        }
        Ok(())
    }
}

impl core::fmt::Debug for ParquetEncoder {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        // バッファリングしているデータ本体は巨大になりうるため、要約だけを出力する
        f.debug_struct("ParquetEncoder")
            .field("schema", &self.schema)
            .field("compression", &self.compression)
            .field("buffered_rows", &self.buffered_rows)
            .field("buffered_bytes", &self.buffered_bytes)
            .field("bytes_written", &self.bytes_written())
            .field("bytes_drained", &self.bytes_drained)
            .field("num_row_groups", &self.row_groups.len())
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

/// 書き出したページ 1 つ分の、位置とサイズ。
struct PageSizes {
    /// ページヘッダーが始まる、ファイル内での絶対オフセット。
    offset: u64,
    /// ページヘッダーと圧縮前のページ本体を合わせたバイト数。
    uncompressed_size: u64,
    /// ページヘッダーと圧縮後のページ本体を合わせたバイト数。
    compressed_size: u64,
}

/// ページのサイズや値の個数を、ページヘッダーに書く 32 bit 符号付き整数にする。
///
/// # Panics
///
/// 値が 32 bit 符号付き整数に収まらない場合はパニックする。
/// ローグループのサイズを 1 GiB 以下に制限しているため発生しない。
fn to_page_i32(value: usize) -> i32 {
    i32::try_from(value)
        .expect("never fails: the row group size limit keeps page sizes and counts within i32")
}

/// スキーマと同じ並びで、行を 1 つも持たないカラムを作る。
fn empty_columns(schema: &Schema) -> Vec<Column> {
    schema
        .fields()
        .iter()
        .map(|field| Column::empty(field.data_type()))
        .collect()
}
