//! カラムバッチを Parquet のバイト列へ逐次エンコードする。

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use shiguredo_zstd::encoder::append_frame;

use crate::parquet::column::{
    Column, ColumnBatch, ShreddedScalar, ShreddedVariant, Values, VariantValue,
};
use crate::parquet::compression::Compression;
use crate::parquet::dictionary::Dictionary;
use crate::parquet::error::Error;
use crate::parquet::format::{self, ColumnChunkMeta, RowGroupMeta, ValueEncoding};
use crate::parquet::levels;
use crate::parquet::plain;
use crate::parquet::schema::{DataType, Schema, VariantShredding};
use crate::parquet::statistics::{self, Statistics};

/// パーティションの開始時刻を繰り返す、timestamp のカラムを作る。
fn partition_start_column(partition_start_ms: u64, rows: usize) -> Column {
    let micros = i64::try_from(partition_start_ms)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000);
    Column::timestamp(core::iter::repeat_n(micros, rows).collect())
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
    /// - Shredding する VARIANT のカラムに、スキーマの Shredding の定義と一致しない値が
    ///   含まれている ([`Error::VariantShreddingMismatch`] /
    ///   [`Error::VariantShreddingDefinitionMismatch`])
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
        if last.data_type() != DataType::Timestamp {
            return Err(Error::ColumnTypeMismatch {
                index: fields.len() - 1,
                expected: DataType::Timestamp,
                actual: last.data_type(),
            });
        }
        Ok(fields.len() - 1)
    }

    /// バッチを、パーティションの開始時刻の列を付けて追加できるかだけを確かめる。
    ///
    /// エンコーダーの状態は変化させない。分割したバッチをまとめて検証してから追加する
    /// ために使う。
    pub(crate) fn validate_append_with_partition_start(
        &self,
        batch: &ColumnBatch,
    ) -> Result<(), Error> {
        let expected_columns = self.partition_batch_columns()?;
        let extra_bytes = batch.num_rows().saturating_mul(8);
        self.validate_batch_columns(batch, expected_columns, extra_bytes)
            .map(|_| ())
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
            if let Some(shredding) = field.variant_shredding() {
                validate_shredded_variant(column, shredding)?;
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

        // カラムごとのスキーマの情報を先に取り出す。書き出す関数は `&mut self` を借りるため、
        // スキーマを借りたままにはできない
        let layouts: Vec<(bool, Option<VariantShredding>)> = self
            .schema
            .fields()
            .iter()
            .map(|field| (field.is_nullable(), field.variant_shredding().cloned()))
            .collect();

        let mut chunks = Vec::new();
        // カラムを 1 つずつ消費し、エンコードし終えたカラムのメモリを順に解放する
        for (column, (nullable, shredding)) in columns.into_iter().zip(layouts) {
            let with_statistics = self.statistics;
            let group_def = u8::from(nullable);
            if matches!(column.values(), Values::Variant(_)) {
                // Variant は複数の葉のカラムに分かれており、Shredding の定義によって
                // 葉の数と Definition Level の深さが変わる
                let statistics = with_statistics.then(|| statistics::compute(&column));
                let (values, validity) = column.into_parts();
                let Values::Variant(values) = values else {
                    unreachable!("never happens: the column is a variant column");
                };
                match shredding {
                    None => {
                        chunks.extend(self.write_unshredded_variant(
                            num_values, group_def, values, validity, statistics,
                        ));
                    }
                    Some(shredding) => {
                        chunks.extend(self.write_shredded_variant(
                            num_values, group_def, values, validity, &shredding,
                        )?);
                    }
                }
                continue;
            }
            // NULL を許容するカラムでは、NULL の行がなくても値の前に Definition Level を置く。
            // 許容しないカラムには置かない
            let mut definition_levels = Vec::new();
            if nullable {
                let rows = column.len();
                let levels: Vec<u8> = match column.validity() {
                    Some(validity) => validity.iter().map(|valid| u8::from(*valid)).collect(),
                    None => alloc::vec![1; rows],
                };
                levels::encode_definition_levels(&levels, group_def, &mut definition_levels);
            }
            let chunk = self.write_plain_chunk(
                num_values,
                &definition_levels,
                plain::encoded_len(&column),
                |out| plain::encode(&column, out),
                with_statistics.then(|| statistics::compute(&column)),
            );
            chunks.push(chunk);
        }
        self.row_groups.push(RowGroupMeta {
            num_rows: num_rows as u64,
            columns: chunks,
        });
        Ok(())
    }

    /// Shredding しない VARIANT のカラムを、`metadata` と `value` の 2 つの葉として書き出す。
    ///
    /// どちらもグループの中の必須のカラムなので、Definition Level はグループが NULL か
    /// どうかだけを表し、2 つのカラムで同じになる。
    fn write_unshredded_variant(
        &mut self,
        num_values: i32,
        group_def: u8,
        values: Vec<VariantValue>,
        validity: Option<Vec<bool>>,
        statistics: Option<Statistics>,
    ) -> Vec<ColumnChunkMeta> {
        let mut definition_levels = Vec::new();
        if group_def > 0 {
            let levels: Vec<u8> = match &validity {
                Some(validity) => validity.iter().map(|valid| u8::from(*valid)).collect(),
                None => alloc::vec![group_def; values.len()],
            };
            levels::encode_definition_levels(&levels, group_def, &mut definition_levels);
        }
        let mut metadata_values = Vec::with_capacity(values.len());
        let mut value_values = Vec::with_capacity(values.len());
        for value in values {
            let (metadata, value, _) = value.into_parts();
            metadata_values.push(metadata);
            value_values.push(value);
        }
        let validity = validity.as_deref();
        // `metadata` はキーの辞書であり、同じ形の値が続く限り、すべての行で同じバイト列になる。
        // 辞書エンコーディングのほうが小さくなる場合は、辞書ページに 1 回ずつ書く
        vec![
            self.write_variant_metadata(
                num_values,
                &definition_levels,
                &metadata_values,
                validity,
                statistics.clone(),
            ),
            self.write_plain_chunk(
                num_values,
                &definition_levels,
                plain::byte_array_encoded_len(&value_values, validity),
                |out| plain::encode_byte_arrays(&value_values, validity, out),
                statistics,
            ),
        ]
    }

    /// Shredding した VARIANT のカラムを、`metadata`、`value`、`typed_value` の葉として
    /// 書き出す。
    ///
    /// 根拠: Apache Parquet Format の VariantShredding.md "Value Shredding" / "Objects"。
    ///
    /// 葉は `metadata`、`value`、そして Shredding したフィールドごとの `value` と
    /// `typed_value` の順に並ぶ。Definition Level の最大値は、NULL を許容する親の数で決まる。
    ///
    /// 値がスキーマの Shredding の定義と一致しない場合は
    /// [`Error::VariantShreddingMismatch`] または
    /// [`Error::VariantShreddingDefinitionMismatch`] を返す。
    ///
    /// 値はバッチを追加するときに検証済みであるため、この関数は通常ここへ到達しない。
    /// 検証を通らずに値が入り込んだ場合でも、誤った型や名前で書き出さないためにここでも
    /// 定義を確かめる。
    fn write_shredded_variant(
        &mut self,
        num_values: i32,
        group_def: u8,
        values: Vec<VariantValue>,
        validity: Option<Vec<bool>>,
        shredding: &VariantShredding,
    ) -> Result<Vec<ColumnChunkMeta>, Error> {
        let rows = values.len();
        let validity = validity.unwrap_or_else(|| alloc::vec![true; rows]);
        let expected = shredding.fields().len();
        // `value` の葉は任意であり、`typed_value` のグループも任意である
        let value_max_def = group_def + 1;
        let typed_group_def = group_def + 1;
        // Shredding したフィールドの葉は、`typed_value` のグループとフィールドの葉の分だけ深い
        let shredded_max_def = group_def + 2;

        let mut metadata_leaf = BinaryLeafBuilder::default();
        let mut value_leaf = BinaryLeafBuilder::default();
        let mut shredded_leaves: Vec<(BinaryLeafBuilder, TypedLeafBuilder)> = shredding
            .fields()
            .iter()
            .map(|field| {
                (
                    BinaryLeafBuilder::default(),
                    TypedLeafBuilder::new(field.data_type()),
                )
            })
            .collect();

        for (row, value) in values.into_iter().enumerate() {
            let (metadata, encoded, shredded) = value.into_parts();
            // グループが NULL の行は、どの葉も Definition Level を 0 にする
            if !validity[row] {
                metadata_leaf.push(None, 0, 0);
                value_leaf.push(None, 0, 0);
                for (field_value, typed_value) in &mut shredded_leaves {
                    field_value.push(None, 0, 0);
                    typed_value.push(None, 0, 0);
                }
                continue;
            }
            metadata_leaf.push(Some(metadata), group_def, group_def);
            match shredded {
                // オブジェクトではない値は、`value` に全体を書き、`typed_value` のグループを
                // 持たない
                Some(ShreddedVariant::NotObject) => {
                    value_leaf.push(Some(encoded), value_max_def, group_def);
                    for (field_value, typed_value) in &mut shredded_leaves {
                        field_value.push(None, shredded_max_def, group_def);
                        typed_value.push(None, shredded_max_def, group_def);
                    }
                }
                Some(ShreddedVariant::Object {
                    shredding: value_shredding,
                    object,
                    fields,
                }) => {
                    // バッチの追加時に検証済みだが、ここでも定義を確かめる。
                    // 値の型がスキーマのフィールドの型と違うまま `typed_value` へ
                    // 書き出さないようにするためである
                    validate_shredding_definition(&value_shredding, shredding)?;
                    if fields.len() != expected {
                        return Err(Error::VariantShreddingMismatch {
                            expected,
                            actual: fields.len(),
                        });
                    }
                    // オブジェクトのフィールドをすべて Shredding した行では、`value` が NULL になる
                    value_leaf.push(object, value_max_def, group_def);
                    for ((field_value, typed_value), field) in
                        shredded_leaves.iter_mut().zip(fields)
                    {
                        // フィールドが存在しない場合は、`value` と `typed_value` の
                        // どちらも NULL にする
                        field_value.push(field.value, shredded_max_def, typed_group_def);
                        typed_value.push(field.typed_value, shredded_max_def, typed_group_def);
                    }
                }
                // Shredding の定義に従っていない値は、バッチの追加で拒否済みである
                None => {
                    return Err(Error::VariantShreddingMismatch {
                        expected,
                        actual: 0,
                    });
                }
            }
        }

        let mut chunks = Vec::with_capacity(2 + expected * 2);
        // `metadata` は辞書エンコーディングを使える
        let (metadata_levels, metadata_column) = metadata_leaf.into_parts();
        let mut definition_levels = Vec::new();
        if group_def > 0 {
            levels::encode_definition_levels(&metadata_levels, group_def, &mut definition_levels);
        }
        let Values::Binary(metadata_values) = metadata_column.values() else {
            unreachable!("never happens: the metadata leaf is a binary column");
        };
        chunks.push(
            self.write_variant_metadata(
                num_values,
                &definition_levels,
                metadata_values,
                metadata_column.validity(),
                self.statistics
                    .then(|| statistics::null_count_only(&metadata_column)),
            ),
        );
        // トップレベルの `value`。エンコード済みのバイト列の大小は値の大小を表さないため、
        // Min / Max は書かずに NULL の個数だけを書く
        let (levels, column) = value_leaf.into_parts();
        let value_statistics = self
            .statistics
            .then(|| statistics::null_count_only(&column));
        chunks.push(self.write_leaf_column(
            num_values,
            value_max_def,
            levels,
            column,
            value_statistics,
        ));
        for (field_value, typed_value) in shredded_leaves {
            let (levels, column) = field_value.into_parts();
            let field_statistics = self
                .statistics
                .then(|| statistics::null_count_only(&column));
            chunks.push(self.write_leaf_column(
                num_values,
                shredded_max_def,
                levels,
                column,
                field_statistics,
            ));
            // `typed_value` は対応する Parquet の型のカラムであるため、Min / Max も書ける
            let (levels, column) = typed_value.into_parts();
            let typed_statistics = self.statistics.then(|| statistics::compute(&column));
            chunks.push(self.write_leaf_column(
                num_values,
                shredded_max_def,
                levels,
                column,
                typed_statistics,
            ));
        }
        Ok(chunks)
    }

    /// 葉のカラム 1 つ分を、PLAIN の Data Page 1 つとして出力バッファへ書き出す。
    ///
    /// `max_def` が 0 の葉は Definition Level を持たない。`levels` の長さは、値の個数と
    /// 一致していなければならない。
    fn write_leaf_column(
        &mut self,
        num_values: i32,
        max_def: u8,
        levels: Vec<u8>,
        column: Column,
        statistics: Option<Statistics>,
    ) -> ColumnChunkMeta {
        let mut definition_levels = Vec::new();
        if max_def > 0 {
            levels::encode_definition_levels(&levels, max_def, &mut definition_levels);
        }
        self.write_plain_chunk(
            num_values,
            &definition_levels,
            plain::encoded_len(&column),
            |out| plain::encode(&column, out),
            statistics,
        )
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
        values: &[Vec<u8>],
        validity: Option<&[bool]>,
        statistics: Option<Statistics>,
    ) -> ColumnChunkMeta {
        let plain_len = plain::byte_array_encoded_len(values, validity);
        // 値のある行の metadata だけを、行の順に並べる
        let metadata = values
            .iter()
            .enumerate()
            .filter(|(row, _)| validity.is_none_or(|validity| validity[*row]))
            .map(|(_, value)| value.as_slice());
        let dictionary = Dictionary::build(metadata);
        let entries_len = dictionary.entries_len();
        let indices_len = dictionary.indices_len();
        // ページヘッダーが 1 つ増える分は数えない。差が数バイトになるのは、数行しかない場合だけである
        if entries_len + indices_len >= plain_len {
            return self.write_plain_chunk(
                num_values,
                definition_levels,
                plain_len,
                |out| plain::encode_byte_arrays(values, validity, out),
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

/// バッチの VARIANT の値が、スキーマの Shredding の定義に合っているか確かめる。
///
/// 合っていない値は、ローグループを書き出すときに初めて分かる。ここで拒否しておけば、
/// 追加した行を失わずに呼び出し側へエラーを返せる。フィールドの数だけでなく、
/// フィールドの名前・型・順序もスキーマの定義と一致することを確かめる。
fn validate_shredded_variant(column: &Column, shredding: &VariantShredding) -> Result<(), Error> {
    let Values::Variant(values) = column.values() else {
        return Ok(());
    };
    let expected = shredding.fields().len();
    let validity = column.validity();
    for (row, value) in values.iter().enumerate() {
        // グループが NULL の行の値は保存されないため、内容を問わない
        if !validity.is_none_or(|validity| validity[row]) {
            continue;
        }
        match value.shredded() {
            // Shredding の定義に従っていない値である
            None => {
                return Err(Error::VariantShreddingMismatch {
                    expected,
                    actual: 0,
                });
            }
            // オブジェクトではない値は、`typed_value` を持たない
            Some(ShreddedVariant::NotObject) => {}
            Some(ShreddedVariant::Object {
                shredding: value_shredding,
                ..
            }) => {
                validate_shredding_definition(value_shredding, shredding)?;
            }
        }
    }
    Ok(())
}

/// 値が持つ Shredding の定義が、スキーマの定義と一致するか確かめる。
///
/// フィールドの数が違う場合は [`Error::VariantShreddingMismatch`] を返す。数は同じで、
/// 名前・型・順序のいずれかが違う場合は
/// [`Error::VariantShreddingDefinitionMismatch`] を返す。順序の違いは、同じ位置にある
/// フィールドの名前か型の違いとして見つかる。
fn validate_shredding_definition(
    actual: &VariantShredding,
    expected: &VariantShredding,
) -> Result<(), Error> {
    let expected_fields = expected.fields();
    let actual_fields = actual.fields();
    if actual_fields.len() != expected_fields.len() {
        return Err(Error::VariantShreddingMismatch {
            expected: expected_fields.len(),
            actual: actual_fields.len(),
        });
    }
    for (index, (expected_field, actual_field)) in
        expected_fields.iter().zip(actual_fields).enumerate()
    {
        if expected_field.name() != actual_field.name()
            || expected_field.data_type() != actual_field.data_type()
        {
            return Err(Error::VariantShreddingDefinitionMismatch {
                index,
                expected_name: String::from(expected_field.name()),
                actual_name: String::from(actual_field.name()),
                expected_type: expected_field.data_type(),
                actual_type: actual_field.data_type(),
            });
        }
    }
    Ok(())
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

/// 組み立て中の、バイト列の葉のカラム 1 つ分の値。
#[derive(Debug, Default)]
struct BinaryLeafBuilder {
    /// 行ごとの値。NULL の行には、保存されない空のバイト列が入る。
    values: Vec<Vec<u8>>,
    /// 行ごとの有効フラグ。
    validity: Vec<bool>,
    /// 行ごとの Definition Level。
    levels: Vec<u8>,
}

impl BinaryLeafBuilder {
    /// 1 行分の値を追加する。
    ///
    /// `value` があれば Definition Level を `present_level` に、なければ `absent_level` にする。
    fn push(&mut self, value: Option<Vec<u8>>, present_level: u8, absent_level: u8) {
        let present = value.is_some();
        self.levels
            .push(if present { present_level } else { absent_level });
        self.validity.push(present);
        self.values.push(value.unwrap_or_default());
    }

    /// 組み立てた Definition Level とカラムを返す。
    fn into_parts(self) -> (Vec<u8>, Column) {
        let column = Column::new(Values::Binary(self.values))
            .with_validity(self.validity)
            .expect("never fails: every value has one validity flag");
        (self.levels, column)
    }
}

/// 組み立て中の、`typed_value` の葉のカラム 1 つ分の値。
#[derive(Debug)]
struct TypedLeafBuilder {
    /// 行ごとの値。NULL の行には、保存されない仮の値が入る。
    values: Values,
    /// 行ごとの有効フラグ。
    validity: Vec<bool>,
    /// 行ごとの Definition Level。
    levels: Vec<u8>,
}

impl TypedLeafBuilder {
    /// データ型から、値を持たない組み立てを作る。
    fn new(data_type: DataType) -> Self {
        Self {
            values: Values::empty(data_type),
            validity: Vec::new(),
            levels: Vec::new(),
        }
    }

    /// 1 行分の値を追加する。
    ///
    /// `value` があれば Definition Level を `present_level` に、なければ `absent_level` にする。
    fn push(&mut self, value: Option<ShreddedScalar>, present_level: u8, absent_level: u8) {
        let present = value.is_some();
        self.levels
            .push(if present { present_level } else { absent_level });
        self.validity.push(present);
        push_shredded_scalar(&mut self.values, value.as_ref());
    }

    /// 組み立てた Definition Level とカラムを返す。
    fn into_parts(self) -> (Vec<u8>, Column) {
        let column = Column::new(self.values)
            .with_validity(self.validity)
            .expect("never fails: every value has one validity flag");
        (self.levels, column)
    }
}

/// `typed_value` に書く値を、データ型に合う並びへ追加する。
///
/// `value` が `None` の行には、保存されない仮の値を置く。
///
/// # Panics
///
/// 値のデータ型が並びのデータ型と一致しない場合はパニックする。
/// [`ShreddedScalar`] は `encode_shredded` が値に持たせた Shredding の定義に合わせて
/// 作る。バッチを追加するときの検証で、その定義がスキーマの定義と一致することを
/// 確かめているため、一致しない値は渡されない。
fn push_shredded_scalar(values: &mut Values, value: Option<&ShreddedScalar>) {
    match (values, value) {
        (Values::Boolean(out), Some(ShreddedScalar::Boolean(value))) => out.push(*value),
        (Values::Boolean(out), None) => out.push(false),
        (Values::Int64(out), Some(ShreddedScalar::Int64(value))) => out.push(*value),
        (Values::Int64(out), None) => out.push(0),
        (Values::Float64(out), Some(ShreddedScalar::Float64(value))) => out.push(*value),
        (Values::Float64(out), None) => out.push(0.0),
        (Values::String(out), Some(ShreddedScalar::String(value))) => out.push(value.clone()),
        (Values::String(out), None) => out.push(String::new()),
        _ => unreachable!("never happens: a shredded value has the data type of its own field"),
    }
}
