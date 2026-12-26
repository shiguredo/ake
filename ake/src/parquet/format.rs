//! Parquet のメタデータ (ページヘッダーと Footer) を書き出し、読み戻す。
//!
//! 読み戻すのは、このモジュールが書き出す形のメタデータだけである。このモジュールが
//! 書かないフィールドを持つメタデータは、対応していないものとして拒否する。意味の分からない
//! フィールドを読み飛ばすと、書き直したときにその情報を黙って失うためである。
//! ただし統計情報 (Statistics) は未知のフィールドを読み飛ばす。行リネージを外して Footer を
//! 再生成する際は、このモジュールが書く統計情報だけを引き継ぐ。
//!
//! 根拠: Apache Parquet Format の `parquet.thrift`。
//! コメント中の構造体名・フィールド名・フィールド番号・enum の値はこの定義に従う。
//! フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::ops::Range;

use crate::iceberg::schema::MAX_FIELD_ID;
use crate::parquet::compression::Compression;
use crate::parquet::error::Error;
use crate::parquet::schema::{DataType, Field, Schema, VariantShreddedField, VariantShredding};
use crate::parquet::statistics::Statistics;
use crate::parquet::thrift::{ThriftReader, ThriftType, ThriftWriter};
use crate::row_lineage;

/// ファイルの先頭と末尾に置く Magic Bytes。
pub(crate) const MAGIC: [u8; 4] = *b"PAR1";

/// `FileMetaData.version` に書くフォーマットのバージョン。
const FORMAT_VERSION: i32 = 1;

/// `FileMetaData.created_by` に書く、このファイルを生成した実装の名前。
///
/// `<実装名> version <バージョン>` という形式は Reader が実装ごとの差異を
/// 吸収するために解釈することがあるため、慣習に合わせている。
const CREATED_BY: &str = concat!("ake version ", env!("CARGO_PKG_VERSION"));

/// スキーマのルート要素の名前。
const ROOT_SCHEMA_NAME: &str = "schema";

/// Parquet の物理型 (`Type`)。
///
/// 値は `parquet.thrift` が定める enum の値である。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PhysicalType {
    /// 1 bit の真偽値。
    Boolean = 0,
    /// 32 bit 符号付き整数。
    Int32 = 1,
    /// 64 bit 符号付き整数。
    Int64 = 2,
    /// IEEE 754 の 32 bit 浮動小数点数。
    Float = 4,
    /// IEEE 754 の 64 bit 浮動小数点数。
    Double = 5,
    /// 可変長のバイト列。
    ByteArray = 6,
}

impl PhysicalType {
    /// enum の値から物理型を得る。このモジュールが書かない物理型には `None` を返す。
    fn from_value(value: i32) -> Option<Self> {
        [
            Self::Boolean,
            Self::Int32,
            Self::Int64,
            Self::Float,
            Self::Double,
            Self::ByteArray,
        ]
        .into_iter()
        .find(|physical_type| *physical_type as i32 == value)
    }
}

/// `FieldRepetitionType::REQUIRED` の値。
const REPETITION_REQUIRED: i32 = 0;

/// `FieldRepetitionType::OPTIONAL` の値。
const REPETITION_OPTIONAL: i32 = 1;

/// `ConvertedType::UTF8` の値。
const CONVERTED_TYPE_UTF8: i32 = 0;

/// `ConvertedType::DATE` の値。
const CONVERTED_TYPE_DATE: i32 = 6;

/// `ConvertedType::TIME_MICROS` の値。
const CONVERTED_TYPE_TIME_MICROS: i32 = 8;

/// `ConvertedType::TIMESTAMP_MICROS` の値。
const CONVERTED_TYPE_TIMESTAMP_MICROS: i32 = 10;

/// `Encoding::PLAIN` の値。
const ENCODING_PLAIN: i32 = 0;

/// `Encoding::RLE` の値。
const ENCODING_RLE: i32 = 3;

/// `Encoding::RLE_DICTIONARY` の値。
const ENCODING_RLE_DICTIONARY: i32 = 8;

/// `CompressionCodec::UNCOMPRESSED` の値。
const CODEC_UNCOMPRESSED: i32 = 0;

/// `CompressionCodec::ZSTD` の値。
const CODEC_ZSTD: i32 = 6;

/// `PageType::DATA_PAGE` の値。
const PAGE_TYPE_DATA_PAGE: i32 = 0;

/// `PageType::DICTIONARY_PAGE` の値。
const PAGE_TYPE_DICTIONARY_PAGE: i32 = 2;

/// Data Page の値のエンコーディング。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueEncoding {
    /// 値をそのまま並べる (`PLAIN`)。
    Plain,
    /// 辞書の中での位置を並べる (`RLE_DICTIONARY`)。値は辞書ページにある。
    Dictionary,
}

impl ValueEncoding {
    /// `Encoding` の値を返す。
    fn value(self) -> i32 {
        match self {
            ValueEncoding::Plain => ENCODING_PLAIN,
            ValueEncoding::Dictionary => ENCODING_RLE_DICTIONARY,
        }
    }
}

/// Variant のグループが持つ、`metadata` と `value` の名前。この順に並べる。
///
/// 根拠: Apache Parquet Format の VariantEncoding.md "Variant in Parquet"。
const VARIANT_CHILDREN: [&str; 2] = ["metadata", "value"];

/// Variant のグループが Shredding する場合に持つ、`typed_value` グループの名前。
///
/// 根拠: Apache Parquet Format の VariantShredding.md "Value Shredding"。
const VARIANT_TYPED_VALUE: &str = "typed_value";

/// Shredding したフィールドのグループが持つ、`value` と `typed_value` の名前。
///
/// 根拠: Apache Parquet Format の VariantShredding.md "Objects"。
const VARIANT_SHREDDED_CHILDREN: [&str; 2] = ["value", "typed_value"];

/// `VariantType.specification_version` に書く、Variant の仕様のバージョン。
///
/// 根拠: Apache Parquet Format の VariantEncoding.md "Metadata encoding"
/// (メタデータのヘッダーの `version` は常に 1 である)。
const VARIANT_SPECIFICATION_VERSION: i8 = 1;

/// 確定済みの Column Chunk 1 つ分のメタデータ。
pub(crate) struct ColumnChunkMeta {
    /// 辞書ページのページヘッダーが始まる、ファイル内での絶対オフセット。
    ///
    /// 辞書エンコーディングを使わない場合は `None`。辞書ページは Data Page の直前にある。
    pub(crate) dictionary_page_offset: Option<u64>,
    /// Data Page のページヘッダーが始まる、ファイル内での絶対オフセット。
    pub(crate) data_page_offset: u64,
    /// すべてのページの、ページヘッダーと圧縮前のページ本体を合わせたバイト数。
    pub(crate) uncompressed_size: u64,
    /// すべてのページの、ページヘッダーと圧縮後のページ本体を合わせたバイト数。
    ///
    /// ファイルに実際に書き出した Column Chunk のバイト数である。
    pub(crate) compressed_size: u64,
    /// 統計情報。生成しない設定の場合は `None`。
    pub(crate) statistics: Option<Statistics>,
}

impl ColumnChunkMeta {
    /// Column Chunk の最初のページが始まる、ファイル内での絶対オフセットを返す。
    fn start_offset(&self) -> u64 {
        self.dictionary_page_offset.unwrap_or(self.data_page_offset)
    }
}

/// 確定済みのローグループ 1 つ分のメタデータ。
pub(crate) struct RowGroupMeta {
    /// 行数。
    pub(crate) num_rows: u64,
    /// スキーマと同じ並びの Column Chunk。
    pub(crate) columns: Vec<ColumnChunkMeta>,
}

/// Data Page (V1) のページヘッダー (`PageHeader`) を `out` の末尾へ追記する。
///
/// スキーマがフラットであるため、ページの本体に Repetition Level は含まれない。
/// NULL を許容するカラムでは値の前に Definition Level が置かれ、許容しないカラムでは
/// 値だけが並ぶ。`num_values` は NULL の行も含めた行数である。
///
/// サイズはどちらもページヘッダーを含まない本体のバイト数である。
/// 圧縮しない場合は同じ値を渡す。
pub(crate) fn write_data_page_header(
    out: &mut Vec<u8>,
    num_values: i32,
    encoding: ValueEncoding,
    uncompressed_page_size: i32,
    compressed_page_size: i32,
) {
    let mut writer = ThriftWriter::new(out);
    writer.begin_struct();
    // 1: required PageType type
    writer.field_i32(1, PAGE_TYPE_DATA_PAGE);
    // 2: required i32 uncompressed_page_size
    writer.field_i32(2, uncompressed_page_size);
    // 3: required i32 compressed_page_size
    writer.field_i32(3, compressed_page_size);
    // 5: optional DataPageHeader data_page_header
    writer.field_struct(5);
    {
        // 1: required i32 num_values
        writer.field_i32(1, num_values);
        // 2: required Encoding encoding
        writer.field_i32(2, encoding.value());
        // 3: required Encoding definition_level_encoding
        // 4: required Encoding repetition_level_encoding
        // Level を持たないカラムでも必須フィールドのため、他の実装と同じく RLE を書く
        writer.field_i32(3, ENCODING_RLE);
        writer.field_i32(4, ENCODING_RLE);
    }
    writer.end_struct();
    writer.end_struct();
}

/// 辞書ページのページヘッダー (`PageHeader`) を `out` の末尾へ追記する。
///
/// `num_values` は辞書の値の個数である。辞書の値は PLAIN でエンコードする。
/// サイズはどちらもページヘッダーを含まない本体のバイト数である。
///
/// 根拠: Apache Parquet Format の `parquet.thrift` の `DictionaryPageHeader` と、
/// Encodings.md "Dictionary Encoding (PLAIN_DICTIONARY = 2 and RLE_DICTIONARY = 8)"
/// (新しいファイルでは、辞書ページに `PLAIN` を、Data Page に `RLE_DICTIONARY` を書く)。
pub(crate) fn write_dictionary_page_header(
    out: &mut Vec<u8>,
    num_values: i32,
    uncompressed_page_size: i32,
    compressed_page_size: i32,
) {
    let mut writer = ThriftWriter::new(out);
    writer.begin_struct();
    // 1: required PageType type
    writer.field_i32(1, PAGE_TYPE_DICTIONARY_PAGE);
    // 2: required i32 uncompressed_page_size
    writer.field_i32(2, uncompressed_page_size);
    // 3: required i32 compressed_page_size
    writer.field_i32(3, compressed_page_size);
    // 7: optional DictionaryPageHeader dictionary_page_header
    writer.field_struct(7);
    {
        // 1: required i32 num_values
        writer.field_i32(1, num_values);
        // 2: required Encoding encoding
        writer.field_i32(2, ENCODING_PLAIN);
    }
    writer.end_struct();
    writer.end_struct();
}

/// Footer のメタデータ (`FileMetaData`) を `out` の末尾へ追記する。
///
/// メタデータに続く長さフィールドと Magic Bytes は書かない。
pub(crate) fn write_file_metadata(
    out: &mut Vec<u8>,
    schema: &Schema,
    compression: Compression,
    row_groups: &[RowGroupMeta],
) {
    let fields = schema.fields();
    let mut writer = ThriftWriter::new(out);
    writer.begin_struct();

    // 1: required i32 version
    writer.field_i32(1, FORMAT_VERSION);

    // 2: required list<SchemaElement> schema
    // ルート要素に続けて、カラムを深さ優先の順に並べる。
    // Variant のカラムだけはグループであり、グループの要素に続けて子の要素を並べる
    let schema_elements: usize = fields.iter().map(schema_element_count).sum();
    writer.field_list(2, ThriftType::Struct, 1 + schema_elements);
    writer.begin_struct();
    {
        // ルート要素は type と repetition_type を持たない
        // 4: required string name
        writer.field_binary(4, ROOT_SCHEMA_NAME.as_bytes());
        // 5: optional i32 num_children
        writer.field_i32(5, to_i32(fields.len()));
    }
    writer.end_struct();
    for field in fields {
        let repetition = if field.is_nullable() {
            REPETITION_OPTIONAL
        } else {
            REPETITION_REQUIRED
        };
        // Iceberg のテーブルでは登録時に確定した ID が渡される。汎用の Parquet では
        // 列位置で補うと明示した ID と衝突し得るため、未指定なら書かない。
        if field.data_type() == DataType::Variant {
            write_variant_schema(
                &mut writer,
                field.name(),
                repetition,
                field.field_id(),
                field.variant_shredding(),
            );
            continue;
        }
        writer.begin_struct();
        // 1: optional Type type
        writer.field_i32(1, physical_type(field.data_type()) as i32);
        // 3: optional FieldRepetitionType repetition_type
        writer.field_i32(3, repetition);
        // 4: required string name
        writer.field_binary(4, field.name().as_bytes());
        // 6: optional ConvertedType converted_type
        // logicalType を解釈しない古い Reader のために両方を書く
        if field.data_type() == DataType::String {
            writer.field_i32(6, CONVERTED_TYPE_UTF8);
        }
        if field.data_type() == DataType::Timestamp {
            writer.field_i32(6, CONVERTED_TYPE_TIMESTAMP_MICROS);
        }
        if field.data_type() == DataType::Date {
            writer.field_i32(6, CONVERTED_TYPE_DATE);
        }
        if field.data_type() == DataType::Time {
            writer.field_i32(6, CONVERTED_TYPE_TIME_MICROS);
        }
        // 9: optional i32 field_id
        if let Some(id) = field.field_id() {
            writer.field_i32(9, id);
        }
        if field.data_type() == DataType::String {
            // 10: optional LogicalType logicalType
            writer.field_struct(10);
            {
                // union LogicalType の 1: StringType STRING (中身のない構造体)
                writer.field_struct(1);
                writer.end_struct();
            }
            writer.end_struct();
        }
        if field.data_type() == DataType::Timestamp {
            // 10: optional LogicalType logicalType
            writer.field_struct(10);
            {
                // union LogicalType の 8: TimestampType TIMESTAMP
                writer.field_struct(8);
                {
                    // 1: required bool isAdjustedToUTC (UTC に正規化済みの時刻である)
                    writer.field_bool(1, true);
                    // 2: required TimeUnit unit
                    writer.field_struct(2);
                    {
                        // union TimeUnit の 2: MicroSeconds MICROS (中身のない構造体)
                        writer.field_struct(2);
                        writer.end_struct();
                    }
                    writer.end_struct();
                }
                writer.end_struct();
            }
            writer.end_struct();
        }
        if field.data_type() == DataType::Date {
            // 10: optional LogicalType logicalType
            writer.field_struct(10);
            {
                // union LogicalType の 6: DateType DATE (中身のない構造体)
                writer.field_struct(6);
                writer.end_struct();
            }
            writer.end_struct();
        }
        if field.data_type() == DataType::Time {
            // 10: optional LogicalType logicalType
            writer.field_struct(10);
            {
                // union LogicalType の 7: TimeType TIME
                writer.field_struct(7);
                {
                    // 1: required bool isAdjustedToUTC (UTC に正規化しない時刻である)
                    writer.field_bool(1, false);
                    // 2: required TimeUnit unit
                    writer.field_struct(2);
                    {
                        // union TimeUnit の 2: MicroSeconds MICROS (中身のない構造体)
                        writer.field_struct(2);
                        writer.end_struct();
                    }
                    writer.end_struct();
                }
                writer.end_struct();
            }
            writer.end_struct();
        }
        writer.end_struct();
    }

    // 3: required i64 num_rows
    let num_rows: u64 = row_groups.iter().map(|row_group| row_group.num_rows).sum();
    writer.field_i64(3, to_i64(num_rows));

    // 4: required list<RowGroup> row_groups
    writer.field_list(4, ThriftType::Struct, row_groups.len());
    for row_group in row_groups {
        write_row_group(&mut writer, schema, compression, row_group);
    }

    // 6: optional string created_by
    writer.field_binary(6, CREATED_BY.as_bytes());

    // 7: optional list<ColumnOrder> column_orders
    // これを書かないと、Reader は Statistics の min_value / max_value を信用しない。
    // 葉のカラムごとに 1 つずつ並べる
    let leaf_count = leaves(schema).len();
    writer.field_list(7, ThriftType::Struct, leaf_count);
    for _ in 0..leaf_count {
        writer.begin_struct();
        {
            // union ColumnOrder の 1: TypeDefinedOrder TYPE_ORDER (中身のない構造体)
            writer.field_struct(1);
            writer.end_struct();
        }
        writer.end_struct();
    }

    writer.end_struct();
}

/// ローグループのメタデータ (`RowGroup`) をリストの要素として書く。
fn write_row_group(
    writer: &mut ThriftWriter<'_>,
    schema: &Schema,
    compression: Compression,
    row_group: &RowGroupMeta,
) {
    let uncompressed_size: u64 = row_group
        .columns
        .iter()
        .map(|column| column.uncompressed_size)
        .sum();
    let compressed_size: u64 = row_group
        .columns
        .iter()
        .map(|column| column.compressed_size)
        .sum();
    let codec = match compression {
        Compression::Uncompressed => CODEC_UNCOMPRESSED,
        Compression::Zstd => CODEC_ZSTD,
    };

    writer.begin_struct();

    // 1: required list<ColumnChunk> columns
    // Column Chunk は葉のカラムごとに 1 つあり、スキーマの葉のカラムと同じ順に並んでいる
    writer.field_list(1, ThriftType::Struct, row_group.columns.len());
    let mut chunks = row_group.columns.iter();
    for leaf in leaves(schema) {
        let chunk = chunks
            .next()
            .expect("never fails: a row group has one column chunk per leaf column");
        write_column_chunk(
            writer,
            leaf.physical_type,
            &leaf.path,
            codec,
            row_group.num_rows,
            chunk,
        );
    }

    // 2: required i64 total_byte_size
    writer.field_i64(2, to_i64(uncompressed_size));
    // 3: required i64 num_rows
    writer.field_i64(3, to_i64(row_group.num_rows));
    if let Some(first) = row_group.columns.first() {
        // 5: optional i64 file_offset (ローグループの最初のページの位置)
        writer.field_i64(5, to_i64(first.start_offset()));
    }
    // 6: optional i64 total_compressed_size
    writer.field_i64(6, to_i64(compressed_size));

    writer.end_struct();
}

/// Column Chunk のメタデータ (`ColumnChunk`) をリストの要素として書く。
///
/// `path` は、ルートの直下からこの葉のカラムまでの名前の並びである。
fn write_column_chunk(
    writer: &mut ThriftWriter<'_>,
    physical_type: PhysicalType,
    path: &[String],
    codec: i32,
    num_rows: u64,
    chunk: &ColumnChunkMeta,
) {
    writer.begin_struct();
    // 2: required i64 file_offset
    // 非推奨のフィールドであり、ColumnMetaData を Footer の外に書かない場合は 0 とする
    writer.field_i64(2, 0);
    // 3: optional ColumnMetaData meta_data
    writer.field_struct(3);
    {
        // 1: required Type type
        writer.field_i32(1, physical_type as i32);
        // 2: required list<Encoding> encodings
        // RLE は Level のエンコーディングとしてページヘッダーに書いているため含める。
        // 辞書エンコーディングを使う場合、PLAIN は辞書ページのエンコーディングである
        let dictionary = chunk.dictionary_page_offset.is_some();
        writer.field_list(2, ThriftType::I32, if dictionary { 3 } else { 2 });
        writer.i32(ENCODING_PLAIN);
        writer.i32(ENCODING_RLE);
        if dictionary {
            writer.i32(ENCODING_RLE_DICTIONARY);
        }
        // 3: required list<string> path_in_schema
        writer.field_list(3, ThriftType::Binary, path.len());
        for name in path {
            writer.binary(name.as_bytes());
        }
        // 4: required CompressionCodec codec
        writer.field_i32(4, codec);
        // 5: required i64 num_values (NULL の行も数えるため、行数と等しい)
        writer.field_i64(5, to_i64(num_rows));
        // 6: required i64 total_uncompressed_size
        writer.field_i64(6, to_i64(chunk.uncompressed_size));
        // 7: required i64 total_compressed_size
        writer.field_i64(7, to_i64(chunk.compressed_size));
        // 9: required i64 data_page_offset
        writer.field_i64(9, to_i64(chunk.data_page_offset));
        if let Some(offset) = chunk.dictionary_page_offset {
            // 11: optional i64 dictionary_page_offset
            writer.field_i64(11, to_i64(offset));
        }
        if let Some(statistics) = &chunk.statistics {
            // 12: optional Statistics statistics
            writer.field_struct(12);
            // 3: optional i64 null_count
            writer.field_i64(3, to_i64(statistics.null_count));
            if let Some(min_max) = &statistics.min_max {
                // 5: optional binary max_value
                writer.field_binary(5, &min_max.max);
                // 6: optional binary min_value
                writer.field_binary(6, &min_max.min);
            }
            writer.end_struct();
        }
    }
    writer.end_struct();
    writer.end_struct();
}

/// Variant のカラムのスキーマ要素を、リストの要素として書く。
///
/// VARIANT 論理型を付けたグループの要素に続けて、BYTE_ARRAY である `metadata` と
/// `value` の要素を書く。Shredding する場合は、続けて `typed_value` のグループと、
/// 切り出すフィールドごとのグループを書く。
///
/// 根拠: Apache Parquet Format の VariantEncoding.md "Variant in Parquet"、
/// VariantShredding.md "Value Shredding" / "Objects" と、
/// `parquet.thrift` の `LogicalType` / `VariantType`。
fn write_variant_schema(
    writer: &mut ThriftWriter<'_>,
    name: &str,
    repetition: i32,
    field_id: Option<i32>,
    shredding: Option<&VariantShredding>,
) {
    // Shredding する場合は `typed_value` のグループが増える
    let children = VARIANT_CHILDREN.len() + usize::from(shredding.is_some());
    writer.begin_struct();
    {
        // グループの要素は type を持たない
        // 3: optional FieldRepetitionType repetition_type
        writer.field_i32(3, repetition);
        // 4: required string name
        writer.field_binary(4, name.as_bytes());
        // 5: optional i32 num_children
        writer.field_i32(5, to_i32(children));
        // 9: optional i32 field_id
        if let Some(id) = field_id {
            writer.field_i32(9, id);
        }
        // 10: optional LogicalType logicalType
        writer.field_struct(10);
        {
            // union LogicalType の 16: VariantType VARIANT
            writer.field_struct(16);
            // 1: optional i8 specification_version
            writer.field_i8(1, VARIANT_SPECIFICATION_VERSION);
            writer.end_struct();
        }
        writer.end_struct();
    }
    writer.end_struct();
    // `metadata` は常に必須である
    write_variant_binary_leaf(writer, VARIANT_CHILDREN[0], REPETITION_REQUIRED);
    // `value` は、Shredding する場合は NULL になり得るため任意である
    let value_repetition = match shredding {
        None => REPETITION_REQUIRED,
        Some(_) => REPETITION_OPTIONAL,
    };
    write_variant_binary_leaf(writer, VARIANT_CHILDREN[1], value_repetition);
    let Some(shredding) = shredding else {
        return;
    };
    // `typed_value` のグループ。値がオブジェクトではない行では NULL になるため任意である
    writer.begin_struct();
    // グループの要素は type を持たない
    // 3: optional FieldRepetitionType repetition_type
    writer.field_i32(3, REPETITION_OPTIONAL);
    // 4: required string name
    writer.field_binary(4, VARIANT_TYPED_VALUE.as_bytes());
    // 5: optional i32 num_children
    writer.field_i32(5, to_i32(shredding.fields().len()));
    writer.end_struct();
    for field in shredding.fields() {
        // フィールドのグループは必須である。フィールドが存在しない場合は、中の
        // `value` と `typed_value` をどちらも NULL にする
        writer.begin_struct();
        // 3: optional FieldRepetitionType repetition_type
        writer.field_i32(3, REPETITION_REQUIRED);
        // 4: required string name
        writer.field_binary(4, field.name().as_bytes());
        // 5: optional i32 num_children
        writer.field_i32(5, to_i32(VARIANT_SHREDDED_CHILDREN.len()));
        writer.end_struct();
        // フィールドの `value` は、型が一致しない値を Variant として書くため任意である
        write_variant_binary_leaf(writer, VARIANT_SHREDDED_CHILDREN[0], REPETITION_OPTIONAL);
        // フィールドの `typed_value` は、型が一致する値を書くため任意である
        writer.begin_struct();
        // 1: optional Type type
        writer.field_i32(1, physical_type(field.data_type()) as i32);
        // 3: optional FieldRepetitionType repetition_type
        writer.field_i32(3, REPETITION_OPTIONAL);
        // 4: required string name
        writer.field_binary(4, VARIANT_SHREDDED_CHILDREN[1].as_bytes());
        if field.data_type() == DataType::String {
            // 6: optional ConvertedType converted_type
            writer.field_i32(6, CONVERTED_TYPE_UTF8);
        }
        if field.data_type() == DataType::String {
            // 10: optional LogicalType logicalType
            writer.field_struct(10);
            {
                // union LogicalType の 1: StringType STRING (中身のない構造体)
                writer.field_struct(1);
                writer.end_struct();
            }
            writer.end_struct();
        }
        writer.end_struct();
    }
}

/// BYTE_ARRAY の葉のカラムのスキーマ要素を、リストの要素として書く。
fn write_variant_binary_leaf(writer: &mut ThriftWriter<'_>, name: &str, repetition: i32) {
    writer.begin_struct();
    // 1: optional Type type
    writer.field_i32(1, PhysicalType::ByteArray as i32);
    // 3: optional FieldRepetitionType repetition_type
    writer.field_i32(3, repetition);
    // 4: required string name
    writer.field_binary(4, name.as_bytes());
    writer.end_struct();
}

/// スキーマ要素 (`SchemaElement`) のうち、カラム 1 つ分が占める個数を返す。
///
/// グループは、それ自身に加えて子の要素も占める。
fn schema_element_count(field: &Field) -> usize {
    match field.data_type() {
        // VARIANT のグループは、`metadata` と `value` を持ち、Shredding する場合は
        // `typed_value` のグループと、切り出すフィールドごとのグループを持つ
        DataType::Variant => {
            let shredded = field.variant_shredding().map_or_default(|shredding| {
                1 + shredding.fields().len() * (1 + VARIANT_SHREDDED_CHILDREN.len())
            });
            1 + VARIANT_CHILDREN.len() + shredded
        }
        DataType::Boolean
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Binary
        | DataType::String
        | DataType::Timestamp
        | DataType::Date
        | DataType::Time => 1,
    }
}

/// データ型の葉のカラムに対応する Parquet の物理型を返す。
///
/// Variant は、`metadata` と `value` のどちらの葉のカラムもバイト列である。
fn physical_type(data_type: DataType) -> PhysicalType {
    match data_type {
        DataType::Boolean => PhysicalType::Boolean,
        DataType::Int32 | DataType::Date => PhysicalType::Int32,
        // 時刻は論理型で区別し、物理型は 64 bit 整数と共通である
        DataType::Int64 | DataType::Timestamp | DataType::Time => PhysicalType::Int64,
        DataType::Float32 => PhysicalType::Float,
        DataType::Float64 => PhysicalType::Double,
        // 文字列と Variant は論理型で区別し、物理型はバイト列と共通である
        DataType::Binary | DataType::String | DataType::Variant => PhysicalType::ByteArray,
    }
}

/// 個数を Thrift の 32 bit 整数にする。
///
/// # Panics
///
/// 値が 32 bit 符号付き整数に収まらない場合はパニックする。
/// メモリ上に保持できる個数の範囲では発生しない。
fn to_i32(value: usize) -> i32 {
    i32::try_from(value).expect("never fails: counts held in memory fit in i32")
}

/// オフセット・サイズ・行数を Thrift の 64 bit 整数にする。
///
/// # Panics
///
/// 値が 64 bit 符号付き整数に収まらない場合はパニックする。
/// 現実に生成できるバイト数や行数の範囲では発生しない。
fn to_i64(value: u64) -> i64 {
    i64::try_from(value).expect("never fails: offsets, sizes and row counts fit in i64")
}

/// 読み戻した、葉のカラムの Column Chunk 1 つ分の情報。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChunkInfo {
    /// ページの圧縮方式。
    pub(crate) compression: Compression,
    /// 辞書ページのページヘッダーが始まる、ファイル内での絶対オフセット。ない場合は `None`。
    pub(crate) dictionary_page_offset: Option<u64>,
    /// 最初の Data Page のページヘッダーが始まる、ファイル内での絶対オフセット。
    pub(crate) data_page_offset: u64,
    /// ページヘッダーと圧縮前のページ本体を合わせたバイト数。Footer の再生成に使う。
    pub(crate) uncompressed_size: u64,
    /// すべてのページの、ページヘッダーと圧縮後のページ本体を合わせたバイト数。
    pub(crate) compressed_size: u64,
    /// 値の数 (NULL を含む)。
    pub(crate) num_values: u64,
    /// 統計情報。書かれていない場合は `None`。
    pub(crate) statistics: Option<ChunkStatistics>,
}

/// Column Chunk の統計情報 (`Statistics`) のうち、Iceberg の manifest に使う値。
///
/// 根拠: Apache Parquet Format の `parquet.thrift` (`Statistics`)。
/// 最小値と最大値は PLAIN でエンコードしたバイト列であり、物理型ごとの順序で比べる。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ChunkStatistics {
    /// NULL の行数。書かれていない場合は `None`。
    pub(crate) null_count: Option<u64>,
    /// 最小値。書かれていない場合は `None`。
    pub(crate) min_value: Option<Vec<u8>>,
    /// 最大値。書かれていない場合は `None`。
    pub(crate) max_value: Option<Vec<u8>>,
}

/// 読み戻したローグループ 1 つ分の情報。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RowGroupInfo {
    /// 行数。
    pub(crate) num_rows: u64,
    /// スキーマの葉のカラムと同じ並びの Column Chunk。
    pub(crate) chunks: Vec<ChunkInfo>,
}

/// 読み戻した Footer のメタデータ。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileInfo {
    /// スキーマ。
    pub(crate) schema: Schema,
    /// 総行数。
    pub(crate) num_rows: u64,
    /// ローグループの並び。
    pub(crate) row_groups: Vec<RowGroupInfo>,
}

/// 読み戻したページの種類。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PageKind {
    /// Data Page (V1)。値のエンコーディングを持つ。
    Data(ValueEncoding),
    /// 辞書ページ。
    Dictionary,
}

/// 読み戻したページヘッダーの情報。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PageInfo {
    /// ページの種類。
    pub(crate) kind: PageKind,
    /// ページヘッダーのバイト数。
    pub(crate) header_len: usize,
    /// Data Page では NULL の行も含めた行数、辞書ページでは辞書の値の個数。
    pub(crate) num_values: usize,
    /// 圧縮前のページ本体のバイト数。
    pub(crate) uncompressed_size: usize,
    /// 圧縮後のページ本体のバイト数。
    pub(crate) compressed_size: usize,
}

/// 葉のカラム 1 つ分の、スキーマから決まる情報。
struct Leaf {
    /// ルートの直下からこの葉のカラムまでの名前の並び。
    path: Vec<String>,
    /// 物理型。
    physical_type: PhysicalType,
}

/// 内容が矛盾していることを表すエラーを作る。
fn invalid(reason: &'static str) -> Error {
    Error::InvalidFile { reason }
}

/// 対応していない形であることを表すエラーを作る。
fn unsupported(reason: &'static str) -> Error {
    Error::UnsupportedFile { reason }
}

/// 論理型のうち、このモジュールが書くもの。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogicalType {
    /// UTF-8 文字列。
    String,
    /// 1970-01-01 からの日数。
    Date,
    /// UTC に正規化しない、マイクロ秒の時刻。
    TimeMicros,
    /// UTC に正規化した、マイクロ秒の時刻。
    TimestampMicros,
    /// Variant。
    Variant,
}

/// 読み戻したスキーマ要素 (`SchemaElement`)。
struct SchemaElement {
    physical_type: Option<i32>,
    repetition: Option<i32>,
    name: String,
    num_children: Option<i32>,
    converted_type: Option<i32>,
    /// ID とその可変長整数のバイト範囲。push では値だけを差し替える。
    field_id: Option<(i32, Range<usize>)>,
    logical_type: Option<LogicalType>,
}

/// 読み戻した Column Chunk のメタデータ。スキーマと照合する前の内容である。
struct RawChunk {
    physical_type: i32,
    path: Vec<String>,
    codec: i32,
    num_values: i64,
    uncompressed_size: i64,
    compressed_size: i64,
    data_page_offset: i64,
    dictionary_page_offset: Option<i64>,
    statistics: Option<ChunkStatistics>,
}

/// 読み戻したローグループのメタデータ。スキーマと照合する前の内容である。
struct RawRowGroup {
    num_rows: i64,
    chunks: Vec<RawChunk>,
}

/// 構造体が、フィールドを 1 つも持たずに終わることを確かめる。
fn expect_empty_struct(reader: &mut ThriftReader<'_>) -> Result<(), Error> {
    match reader.next_field()? {
        None => Ok(()),
        Some(_) => Err(unsupported(
            "metadata has a field this reader does not support",
        )),
    }
}

/// サイズや個数を表す値を、符号なし整数にする。負の値は正しくない。
fn to_u64(value: i64) -> Result<u64, Error> {
    u64::try_from(value).map_err(|_| invalid("metadata has a negative size or count"))
}

/// サイズや個数を表す値を、メモリ上の大きさとして扱える整数にする。
fn to_usize(value: i32) -> Result<usize, Error> {
    usize::try_from(value).map_err(|_| invalid("page header has a negative size or count"))
}

/// 論理型 (`LogicalType` の union) を読む。フィールドである構造体を読み始めた直後に呼ぶ。
fn read_logical_type(reader: &mut ThriftReader<'_>) -> Result<LogicalType, Error> {
    let Some((id, field_type)) = reader.next_field()? else {
        return Err(invalid("logical type is empty"));
    };
    let logical_type = match id {
        // 1: StringType STRING (中身のない構造体)
        1 => {
            reader.field_struct(field_type)?;
            expect_empty_struct(reader)?;
            LogicalType::String
        }
        // 6: DateType DATE (中身のない構造体)
        6 => {
            reader.field_struct(field_type)?;
            expect_empty_struct(reader)?;
            LogicalType::Date
        }
        // 7: TimeType TIME
        7 => {
            reader.field_struct(field_type)?;
            let mut adjusted_to_utc = None;
            let mut micros = false;
            while let Some((id, field_type)) = reader.next_field()? {
                match id {
                    // 1: required bool isAdjustedToUTC
                    1 => adjusted_to_utc = Some(reader.bool(field_type)?),
                    // 2: required TimeUnit unit
                    2 => {
                        reader.field_struct(field_type)?;
                        let Some((unit, field_type)) = reader.next_field()? else {
                            return Err(invalid("time unit is empty"));
                        };
                        reader.field_struct(field_type)?;
                        expect_empty_struct(reader)?;
                        expect_empty_struct(reader)?;
                        // union TimeUnit の 2: MicroSeconds MICROS
                        micros = unit == 2;
                    }
                    _ => {
                        return Err(unsupported(
                            "metadata has a field this reader does not support",
                        ));
                    }
                }
            }
            if adjusted_to_utc != Some(false) || !micros {
                return Err(unsupported(
                    "time is not in microseconds without utc adjustment",
                ));
            }
            LogicalType::TimeMicros
        }
        // 8: TimestampType TIMESTAMP
        8 => {
            reader.field_struct(field_type)?;
            let mut adjusted_to_utc = None;
            let mut micros = false;
            while let Some((id, field_type)) = reader.next_field()? {
                match id {
                    // 1: required bool isAdjustedToUTC
                    1 => adjusted_to_utc = Some(reader.bool(field_type)?),
                    // 2: required TimeUnit unit
                    2 => {
                        reader.field_struct(field_type)?;
                        let Some((unit, field_type)) = reader.next_field()? else {
                            return Err(invalid("time unit is empty"));
                        };
                        reader.field_struct(field_type)?;
                        expect_empty_struct(reader)?;
                        expect_empty_struct(reader)?;
                        // union TimeUnit の 2: MicroSeconds MICROS
                        micros = unit == 2;
                    }
                    _ => {
                        return Err(unsupported(
                            "metadata has a field this reader does not support",
                        ));
                    }
                }
            }
            if adjusted_to_utc != Some(true) || !micros {
                return Err(unsupported(
                    "timestamp is not in microseconds adjusted to utc",
                ));
            }
            LogicalType::TimestampMicros
        }
        // 16: VariantType VARIANT
        16 => {
            reader.field_struct(field_type)?;
            while let Some((id, field_type)) = reader.next_field()? {
                match id {
                    // 1: optional i8 specification_version
                    1 => {
                        if reader.i8(field_type)? != VARIANT_SPECIFICATION_VERSION {
                            return Err(unsupported("variant specification version is not 1"));
                        }
                    }
                    _ => {
                        return Err(unsupported(
                            "metadata has a field this reader does not support",
                        ));
                    }
                }
            }
            LogicalType::Variant
        }
        _ => return Err(unsupported("logical type is not supported")),
    };
    // union であるため、メンバーは 1 つだけである
    expect_empty_struct(reader)?;
    Ok(logical_type)
}

/// スキーマ要素 (`SchemaElement`) を読む。
fn read_schema_element(reader: &mut ThriftReader<'_>) -> Result<SchemaElement, Error> {
    let mut element = SchemaElement {
        physical_type: None,
        repetition: None,
        name: String::new(),
        num_children: None,
        converted_type: None,
        field_id: None,
        logical_type: None,
    };
    let mut has_name = false;
    reader.begin_struct();
    while let Some((id, field_type)) = reader.next_field()? {
        match id {
            // 1: optional Type type
            1 => element.physical_type = Some(reader.i32(field_type)?),
            // 3: optional FieldRepetitionType repetition_type
            3 => element.repetition = Some(reader.i32(field_type)?),
            // 4: required string name
            4 => {
                let name = reader.binary(field_type)?;
                element.name = core::str::from_utf8(name)
                    .map_err(|_| invalid("column name is not valid utf-8"))?
                    .to_string();
                has_name = true;
            }
            // 5: optional i32 num_children
            5 => element.num_children = Some(reader.i32(field_type)?),
            // 6: optional ConvertedType converted_type
            6 => element.converted_type = Some(reader.i32(field_type)?),
            // 9: optional i32 field_id
            9 => {
                if element.field_id.is_some() {
                    return Err(invalid("schema element has multiple field ids"));
                }
                let start = reader.position();
                let id = reader.i32(field_type)?;
                element.field_id = Some((id, start..reader.position()));
            }
            // 10: optional LogicalType logicalType
            10 => {
                reader.field_struct(field_type)?;
                element.logical_type = Some(read_logical_type(reader)?);
            }
            // type_length、scale、precision などは書かない
            _ => {
                return Err(unsupported(
                    "schema has a field this reader does not support",
                ));
            }
        }
    }
    if !has_name {
        return Err(invalid("schema element has no name"));
    }
    Ok(element)
}

/// スキーマ要素の繰り返しの種類から、NULL を許容するかどうかを得る。
fn nullable(element: &SchemaElement) -> Result<bool, Error> {
    match element.repetition {
        Some(REPETITION_REQUIRED) => Ok(false),
        Some(REPETITION_OPTIONAL) => Ok(true),
        Some(_) => Err(unsupported("repeated columns are not supported")),
        None => Err(invalid("column has no repetition type")),
    }
}

/// 葉のカラムのスキーマ要素から、データ型を得る。
fn leaf_data_type(element: &SchemaElement) -> Result<DataType, Error> {
    let physical_type = element
        .physical_type
        .ok_or_else(|| invalid("leaf column has no physical type"))?;
    let physical_type = PhysicalType::from_value(physical_type)
        .ok_or_else(|| unsupported("physical type is not supported"))?;
    match (physical_type, element.logical_type, element.converted_type) {
        (PhysicalType::Boolean, None, None) => Ok(DataType::Boolean),
        (PhysicalType::Int32, None, None) => Ok(DataType::Int32),
        (PhysicalType::Int64, None, None) => Ok(DataType::Int64),
        (PhysicalType::Float, None, None) => Ok(DataType::Float32),
        (PhysicalType::Double, None, None) => Ok(DataType::Float64),
        (PhysicalType::ByteArray, None, None) => Ok(DataType::Binary),
        // 新旧の注釈は、どちらも書かれているか、新しいほうだけが書かれている
        (PhysicalType::ByteArray, Some(LogicalType::String), None | Some(CONVERTED_TYPE_UTF8)) => {
            Ok(DataType::String)
        }
        (
            PhysicalType::Int64,
            Some(LogicalType::TimestampMicros),
            None | Some(CONVERTED_TYPE_TIMESTAMP_MICROS),
        ) => Ok(DataType::Timestamp),
        (PhysicalType::Int32, Some(LogicalType::Date), None | Some(CONVERTED_TYPE_DATE)) => {
            Ok(DataType::Date)
        }
        (
            PhysicalType::Int64,
            Some(LogicalType::TimeMicros),
            None | Some(CONVERTED_TYPE_TIME_MICROS),
        ) => Ok(DataType::Time),
        _ => Err(unsupported("column type annotation is not supported")),
    }
}

/// スキーマ要素の並びの先頭を 1 つ取り、残りを `elements` に残す。
fn next_element<'e>(elements: &mut &'e [SchemaElement]) -> Result<&'e SchemaElement, Error> {
    let Some((element, rest)) = elements.split_first() else {
        return Err(invalid("schema has fewer elements than its child count"));
    };
    *elements = rest;
    Ok(element)
}

/// バイト列の葉のカラムのスキーマ要素を確かめる。
fn expect_binary_leaf(
    element: &SchemaElement,
    name: &str,
    repetition: i32,
    reason: &'static str,
) -> Result<(), Error> {
    if element.name != name
        || element.physical_type != Some(PhysicalType::ByteArray as i32)
        || element.repetition != Some(repetition)
        || element.num_children.is_some()
        || element.converted_type.is_some()
        || element.logical_type.is_some()
    {
        return Err(unsupported(reason));
    }
    Ok(())
}

/// VARIANT のグループの子のスキーマ要素を読み、Shredding の定義を返す。
///
/// `elements` は、グループの要素を読み終えた位置から始まる並びである。読み終えた位置まで
/// 進める。Shredding しない場合は `None` を返す。
///
/// 根拠: Apache Parquet Format の VariantShredding.md "Value Shredding" / "Objects"。
///
/// 以下の場合は、この Reader が対応していない形として拒否する。
///
/// - `metadata` と `value` 以外の子を持つ
/// - `metadata` が必須のバイト列ではない
/// - Shredding する場合に `value` が任意のバイト列ではない、または Shredding しない
///   場合に `value` が必須のバイト列ではない
/// - `typed_value` の下の形が、仕様のオブジェクトの Shredding と違う
fn parse_variant_group(
    element: &SchemaElement,
    elements: &mut &[SchemaElement],
) -> Result<Option<VariantShredding>, Error> {
    let children = element
        .num_children
        .ok_or_else(|| invalid("variant group has no child count"))?;
    if children != 2 && children != 3 {
        return Err(unsupported("variant group has an unsupported child count"));
    }
    let metadata = next_element(elements)?;
    expect_binary_leaf(
        metadata,
        VARIANT_CHILDREN[0],
        REPETITION_REQUIRED,
        "variant group has an unsupported metadata column",
    )?;
    let value = next_element(elements)?;
    // Shredding する場合、オブジェクトのフィールドをすべて切り出した行では `value` が
    // NULL になるため、`value` は任意である
    let value_repetition = match children {
        2 => REPETITION_REQUIRED,
        _ => REPETITION_OPTIONAL,
    };
    expect_binary_leaf(
        value,
        VARIANT_CHILDREN[1],
        value_repetition,
        "variant group has an unsupported value column",
    )?;
    if children == 2 {
        return Ok(None);
    }

    let typed_value = next_element(elements)?;
    let fields = typed_value
        .num_children
        .ok_or_else(|| invalid("variant typed value group has no child count"))?;
    if typed_value.name != VARIANT_TYPED_VALUE
        || typed_value.physical_type.is_some()
        || typed_value.repetition != Some(REPETITION_OPTIONAL)
        || typed_value.converted_type.is_some()
        || typed_value.logical_type.is_some()
        || fields <= 0
    {
        return Err(unsupported("variant typed value group is not supported"));
    }
    let mut shredded = Vec::new();
    for _ in 0..fields {
        let group = next_element(elements)?;
        let group_children = group
            .num_children
            .ok_or_else(|| invalid("shredded variant field has no child count"))?;
        if group.name.is_empty()
            || group.physical_type.is_some()
            || group.repetition != Some(REPETITION_REQUIRED)
            || group.converted_type.is_some()
            || group.logical_type.is_some()
            || group_children != VARIANT_SHREDDED_CHILDREN.len() as i32
        {
            return Err(unsupported("shredded variant field is not supported"));
        }
        let field_value = next_element(elements)?;
        expect_binary_leaf(
            field_value,
            VARIANT_SHREDDED_CHILDREN[0],
            REPETITION_OPTIONAL,
            "shredded variant field has an unsupported value column",
        )?;
        let typed = next_element(elements)?;
        if typed.name != VARIANT_SHREDDED_CHILDREN[1]
            || typed.repetition != Some(REPETITION_OPTIONAL)
            || typed.num_children.is_some()
        {
            return Err(unsupported(
                "shredded variant field has an unsupported typed value column",
            ));
        }
        shredded.push(VariantShreddedField::new(
            group.name.as_str(),
            shredded_leaf_data_type(typed)?,
        ));
    }
    VariantShredding::new(shredded)
        .map(Some)
        .map_err(|_| unsupported("invalid variant shredding definition"))
}

/// Shredding した `typed_value` のスキーマ要素から、データ型を得る。
///
/// 対応するのは、Variant のプリミティブ型のうち、値の木へ戻せる型だけである。
/// 時刻は Variant のプリミティブ型として表現しないため、対応しない。
fn shredded_leaf_data_type(element: &SchemaElement) -> Result<DataType, Error> {
    let physical_type = element
        .physical_type
        .and_then(PhysicalType::from_value)
        .ok_or_else(|| unsupported("shredded variant value has no supported physical type"))?;
    match (physical_type, element.logical_type, element.converted_type) {
        (PhysicalType::Boolean, None, None) => Ok(DataType::Boolean),
        (PhysicalType::Int64, None, None) => Ok(DataType::Int64),
        (PhysicalType::Double, None, None) => Ok(DataType::Float64),
        (PhysicalType::ByteArray, Some(LogicalType::String), None | Some(CONVERTED_TYPE_UTF8)) => {
            Ok(DataType::String)
        }
        _ => Err(unsupported("shredded variant value type is not supported")),
    }
}

/// スキーマを組み立て、変換時だけトップレベルの各列の ID とバイト範囲を記録する。
fn build_schema(
    elements: &[SchemaElement],
    mut ids: Option<&mut Vec<(i32, Range<usize>)>>,
) -> Result<Schema, Error> {
    let Some((root, mut rest)) = elements.split_first() else {
        return Err(invalid("schema has no root element"));
    };
    if root.physical_type.is_some() || root.logical_type.is_some() || root.converted_type.is_some()
    {
        return Err(invalid("schema root must be a plain group"));
    }
    let columns = root
        .num_children
        .ok_or_else(|| invalid("schema root has no child count"))?;

    let mut fields = Vec::new();
    let mut seen_field_ids = BTreeSet::new();
    for _ in 0..columns {
        let Some((element, tail)) = rest.split_first() else {
            return Err(invalid("schema has fewer elements than its child count"));
        };
        rest = tail;
        if let Some((field_id, range)) = &element.field_id {
            // 列の追加後やカタログでの再採番後は、並び順と ID が一致するとは限らない。
            if *field_id <= 0 {
                return Err(invalid("schema field id must be positive"));
            }
            if !seen_field_ids.insert(field_id) {
                return Err(invalid("schema field ids are not unique"));
            }
            if let Some(ids) = &mut ids {
                ids.push((*field_id, range.clone()));
            }
        } else if ids.is_some() {
            return Err(unsupported("expected a field id for each top-level column"));
        }
        let nullable = nullable(element)?;
        let mut shredding = None;
        let data_type = if element.num_children.is_some() {
            // グループは、VARIANT 論理型を付けた VARIANT のグループだけを受け付ける
            if element.physical_type.is_some()
                || element.converted_type.is_some()
                || element.logical_type != Some(LogicalType::Variant)
            {
                return Err(unsupported(
                    "nested columns other than variant are not supported",
                ));
            }
            shredding = parse_variant_group(element, &mut rest)?;
            DataType::Variant
        } else {
            leaf_data_type(element)?
        };
        let field = if nullable {
            Field::nullable(element.name.as_str(), data_type)
        } else {
            Field::new(element.name.as_str(), data_type)
        };
        let field = match shredding {
            Some(shredding) => field
                .with_variant_shredding(shredding)
                .map_err(|_| unsupported("invalid variant shredding definition"))?,
            None => field,
        };
        // 列の位置と一致しても、明示された ID は省略しない。スキーマを広げた後の
        // 書き直しや manifest の統計で、位置と独立した同じ ID を使うためである。
        fields.push(match element.field_id {
            Some((field_id, _)) => field.with_field_id(field_id),
            None => field,
        });
    }
    if !rest.is_empty() {
        return Err(invalid("schema has more elements than its child count"));
    }
    Schema::new(fields).map_err(|_| invalid("schema is empty or has invalid column names"))
}

/// Column Chunk のメタデータ (`ColumnChunk`) を、リストの要素として読む。
fn read_column_chunk(reader: &mut ThriftReader<'_>) -> Result<RawChunk, Error> {
    let mut chunk = None;
    reader.begin_struct();
    while let Some((id, field_type)) = reader.next_field()? {
        match id {
            // 2: required i64 file_offset (非推奨のフィールドであり、使わない)
            2 => {
                reader.i64(field_type)?;
            }
            // 3: optional ColumnMetaData meta_data
            3 => {
                reader.field_struct(field_type)?;
                chunk = Some(read_column_metadata(reader)?);
            }
            // 別のファイルへの参照、索引、暗号化などは書かない
            _ => {
                return Err(unsupported(
                    "column chunk has a field this reader does not support",
                ));
            }
        }
    }
    chunk.ok_or_else(|| invalid("column chunk has no metadata"))
}

/// Column Chunk のメタデータ (`ColumnMetaData`) を読む。フィールドである構造体を
/// 読み始めた直後に呼ぶ。
fn read_column_metadata(reader: &mut ThriftReader<'_>) -> Result<RawChunk, Error> {
    let mut physical_type = None;
    let mut path = None;
    let mut codec = None;
    let mut num_values = None;
    let mut uncompressed_size = None;
    let mut compressed_size = None;
    let mut data_page_offset = None;
    let mut dictionary_page_offset = None;
    let mut statistics = None;
    while let Some((id, field_type)) = reader.next_field()? {
        match id {
            // 1: required Type type
            1 => physical_type = Some(reader.i32(field_type)?),
            // 2: required list<Encoding> encodings
            // ページごとのエンコーディングはページヘッダーで確かめるため、ここでは使わない
            2 => {
                for _ in 0..reader.list(field_type, ThriftType::I32)? {
                    reader.i32_element()?;
                }
            }
            // 3: required list<string> path_in_schema
            3 => {
                let mut names = Vec::new();
                for _ in 0..reader.list(field_type, ThriftType::Binary)? {
                    let name = reader.binary_element()?;
                    names.push(
                        core::str::from_utf8(name)
                            .map_err(|_| invalid("column path is not valid utf-8"))?
                            .to_string(),
                    );
                }
                path = Some(names);
            }
            // 4: required CompressionCodec codec
            4 => codec = Some(reader.i32(field_type)?),
            // 5: required i64 num_values
            5 => num_values = Some(reader.i64(field_type)?),
            // 6: required i64 total_uncompressed_size
            6 => uncompressed_size = Some(reader.i64(field_type)?),
            // 7: required i64 total_compressed_size
            7 => compressed_size = Some(reader.i64(field_type)?),
            // 9: required i64 data_page_offset
            9 => data_page_offset = Some(reader.i64(field_type)?),
            // 11: optional i64 dictionary_page_offset
            11 => dictionary_page_offset = Some(reader.i64(field_type)?),
            // 12: optional Statistics statistics
            12 => statistics = Some(read_statistics(reader, field_type)?),
            // 索引ページ、Bloom Filter などは書かない
            _ => {
                return Err(unsupported(
                    "column metadata has a field this reader does not support",
                ));
            }
        }
    }
    let missing = || invalid("column metadata lacks a required field");
    Ok(RawChunk {
        physical_type: physical_type.ok_or_else(missing)?,
        path: path.ok_or_else(missing)?,
        codec: codec.ok_or_else(missing)?,
        num_values: num_values.ok_or_else(missing)?,
        uncompressed_size: uncompressed_size.ok_or_else(missing)?,
        compressed_size: compressed_size.ok_or_else(missing)?,
        data_page_offset: data_page_offset.ok_or_else(missing)?,
        dictionary_page_offset,
        statistics,
    })
}

/// Column Chunk の統計情報 (`Statistics`) を読む。
///
/// フィールドである構造体を読み始めた直後に呼ぶ。非推奨の `min` / `max` しかない
/// 場合は、そちらを使う。
fn read_statistics(
    reader: &mut ThriftReader<'_>,
    field_type: u8,
) -> Result<ChunkStatistics, Error> {
    reader.field_struct(field_type)?;
    let mut max = None;
    let mut min = None;
    let mut null_count = None;
    let mut max_value = None;
    let mut min_value = None;
    while let Some((id, field_type)) = reader.next_field()? {
        match id {
            // 1: optional binary max (非推奨)
            1 => max = Some(reader.binary(field_type)?.to_vec()),
            // 2: optional binary min (非推奨)
            2 => min = Some(reader.binary(field_type)?.to_vec()),
            // 3: optional i64 null_count
            3 => null_count = Some(reader.i64(field_type)?),
            // 4: optional i64 distinct_count (使わない)
            4 => {
                reader.i64(field_type)?;
            }
            // 5: optional binary max_value
            5 => max_value = Some(reader.binary(field_type)?.to_vec()),
            // 6: optional binary min_value
            6 => min_value = Some(reader.binary(field_type)?.to_vec()),
            // 7: optional bool is_max_value_exact
            // 8: optional bool is_min_value_exact
            // 値の比較には使わない
            7 | 8 => {
                reader.bool(field_type)?;
            }
            // 将来追加されるフィールドは読み飛ばす
            _ => reader.skip(field_type)?,
        }
    }
    let null_count = match null_count {
        Some(value) => Some(to_u64(value)?),
        None => None,
    };
    Ok(ChunkStatistics {
        null_count,
        min_value: min_value.or(min),
        max_value: max_value.or(max),
    })
}

/// ローグループのメタデータ (`RowGroup`) を、リストの要素として読む。
fn read_row_group(reader: &mut ThriftReader<'_>) -> Result<RawRowGroup, Error> {
    let mut chunks = None;
    let mut num_rows = None;
    reader.begin_struct();
    while let Some((id, field_type)) = reader.next_field()? {
        match id {
            // 1: required list<ColumnChunk> columns
            1 => {
                let mut list = Vec::new();
                for _ in 0..reader.list(field_type, ThriftType::Struct)? {
                    list.push(read_column_chunk(reader)?);
                }
                chunks = Some(list);
            }
            // 3: required i64 num_rows
            3 => num_rows = Some(reader.i64(field_type)?),
            // 2: required i64 total_byte_size
            // 5: optional i64 file_offset
            // 6: optional i64 total_compressed_size
            // どれも Column Chunk のメタデータから分かるため、使わない
            2 | 5 | 6 => {
                reader.i64(field_type)?;
            }
            // 並び順の情報などは書かない
            _ => {
                return Err(unsupported(
                    "row group has a field this reader does not support",
                ));
            }
        }
    }
    let missing = || invalid("row group lacks a required field");
    Ok(RawRowGroup {
        num_rows: num_rows.ok_or_else(missing)?,
        chunks: chunks.ok_or_else(missing)?,
    })
}

/// スキーマの葉のカラムを、Column Chunk が並ぶ順に列挙する。
///
/// VARIANT のカラムは、`metadata`、`value`、そして Shredding する場合は
/// `typed_value` のグループの下の葉を、この順に並べる。
fn leaves(schema: &Schema) -> Vec<Leaf> {
    let mut leaves = Vec::new();
    for field in schema.fields() {
        let name = field.name();
        // グループではないカラムは、それ自身が葉である
        if field.data_type() != DataType::Variant {
            leaves.push(Leaf {
                path: alloc::vec![name.to_string()],
                physical_type: physical_type(field.data_type()),
            });
            continue;
        }
        // VARIANT のグループは、`metadata` と `value` の 2 つの葉を持つ
        for child in VARIANT_CHILDREN {
            leaves.push(Leaf {
                path: alloc::vec![name.to_string(), child.to_string()],
                physical_type: PhysicalType::ByteArray,
            });
        }
        let Some(shredding) = field.variant_shredding() else {
            continue;
        };
        for shredded in shredding.fields() {
            let typed_physical = physical_type(shredded.data_type());
            leaves.push(Leaf {
                path: alloc::vec![
                    name.to_string(),
                    VARIANT_TYPED_VALUE.to_string(),
                    shredded.name().to_string(),
                    VARIANT_SHREDDED_CHILDREN[0].to_string(),
                ],
                physical_type: PhysicalType::ByteArray,
            });
            leaves.push(Leaf {
                path: alloc::vec![
                    name.to_string(),
                    VARIANT_TYPED_VALUE.to_string(),
                    shredded.name().to_string(),
                    VARIANT_SHREDDED_CHILDREN[1].to_string(),
                ],
                physical_type: typed_physical,
            });
        }
    }
    leaves
}

/// スキーマの葉のカラムのパスを、Column Chunk が並ぶ順に返す。
pub(crate) fn leaf_paths(schema: &Schema) -> Vec<Vec<String>> {
    leaves(schema).into_iter().map(|leaf| leaf.path).collect()
}

/// カラム 1 つが持つ葉のカラムの数を返す。
pub(crate) fn leaf_count(field: &Field) -> usize {
    let shredded = field
        .variant_shredding()
        .map_or_default(|shredding| shredding.fields().len() * VARIANT_SHREDDED_CHILDREN.len());
    match field.data_type() {
        DataType::Variant => VARIANT_CHILDREN.len() + shredded,
        DataType::Boolean
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Binary
        | DataType::String
        | DataType::Timestamp
        | DataType::Date
        | DataType::Time => 1,
    }
}

/// ローグループのメタデータをスキーマと照合し、読み出しに使う情報にする。
fn check_row_group(leaves: &[Leaf], raw: &RawRowGroup) -> Result<RowGroupInfo, Error> {
    if raw.chunks.len() != leaves.len() {
        return Err(invalid(
            "row group does not have one column chunk per leaf column",
        ));
    }
    let num_rows = to_u64(raw.num_rows)?;
    let mut chunks = Vec::new();
    for (leaf, chunk) in leaves.iter().zip(&raw.chunks) {
        if chunk.physical_type != leaf.physical_type as i32
            || !chunk
                .path
                .iter()
                .map(String::as_str)
                .eq(leaf.path.iter().map(String::as_str))
        {
            return Err(invalid("column chunk does not match the schema"));
        }
        // スキーマがフラットであるため、値の個数は NULL の行も含めた行数と等しい
        let num_values = to_u64(chunk.num_values)?;
        if num_values != num_rows {
            return Err(invalid(
                "column chunk value count differs from the row count",
            ));
        }
        if chunk
            .statistics
            .as_ref()
            .and_then(|statistics| statistics.null_count)
            .is_some_and(|count| count > num_values)
        {
            return Err(invalid("column statistics have more nulls than values"));
        }
        let compression = match chunk.codec {
            CODEC_UNCOMPRESSED => Compression::Uncompressed,
            CODEC_ZSTD => Compression::Zstd,
            _ => return Err(unsupported("compression codec is not supported")),
        };
        chunks.push(ChunkInfo {
            compression,
            dictionary_page_offset: chunk.dictionary_page_offset.map(to_u64).transpose()?,
            data_page_offset: to_u64(chunk.data_page_offset)?,
            uncompressed_size: to_u64(chunk.uncompressed_size)?,
            compressed_size: to_u64(chunk.compressed_size)?,
            num_values,
            statistics: chunk.statistics.clone(),
        });
    }
    Ok(RowGroupInfo { num_rows, chunks })
}

/// Footer のメタデータ (`FileMetaData`) を読む。
///
/// `metadata` は、メタデータのバイト列だけを過不足なく含んでいなければならない。
pub(crate) fn read_file_metadata(metadata: &[u8]) -> Result<FileInfo, Error> {
    read_file_metadata_with_ids(metadata, None)
}

/// 通常の読み戻しと ID の変換で、同じ検証を行う。ID の位置は変換時にだけ記録する。
fn read_file_metadata_with_ids(
    metadata: &[u8],
    ids: Option<&mut Vec<(i32, Range<usize>)>>,
) -> Result<FileInfo, Error> {
    let mut reader = ThriftReader::new(metadata);
    let mut elements = None;
    let mut num_rows = None;
    let mut raw_row_groups = None;
    reader.begin_struct();
    while let Some((id, field_type)) = reader.next_field()? {
        match id {
            // 1: required i32 version (書き込んだ実装が従ったバージョンであり、使わない)
            1 => {
                reader.i32(field_type)?;
            }
            // 2: required list<SchemaElement> schema
            2 => {
                if elements.is_some() {
                    return Err(invalid("file metadata has multiple schemas"));
                }
                let mut list = Vec::new();
                for _ in 0..reader.list(field_type, ThriftType::Struct)? {
                    list.push(read_schema_element(&mut reader)?);
                }
                elements = Some(list);
            }
            // 3: required i64 num_rows
            3 => num_rows = Some(reader.i64(field_type)?),
            // 4: required list<RowGroup> row_groups
            4 => {
                let mut list = Vec::new();
                for _ in 0..reader.list(field_type, ThriftType::Struct)? {
                    list.push(read_row_group(&mut reader)?);
                }
                raw_row_groups = Some(list);
            }
            // 6: optional string created_by
            // 7: optional list<ColumnOrder> column_orders
            // 読み取りには使わない。ID の変換では元のバイト列のまま残す。
            6 | 7 => reader.skip(field_type)?,
            // キーと値のメタデータ、暗号化などは書かない
            _ => {
                return Err(unsupported(
                    "file metadata has a field this reader does not support",
                ));
            }
        }
    }
    if reader.position() != metadata.len() {
        return Err(invalid("footer has bytes left after its metadata"));
    }
    let missing = || invalid("file metadata lacks a required field");
    let schema = build_schema(&elements.ok_or_else(missing)?, ids)?;
    let num_rows = to_u64(num_rows.ok_or_else(missing)?)?;

    let leaves = leaves(&schema);
    let mut row_groups = Vec::new();
    let mut total_rows = 0u64;
    for raw in &raw_row_groups.ok_or_else(missing)? {
        let row_group = check_row_group(&leaves, raw)?;
        total_rows = total_rows
            .checked_add(row_group.num_rows)
            .ok_or_else(|| invalid("row counts overflow"))?;
        row_groups.push(row_group);
    }
    if total_rows != num_rows {
        return Err(invalid(
            "row group row counts do not add up to the file row count",
        ));
    }
    drop(leaves);
    Ok(FileInfo {
        schema,
        num_rows,
        row_groups,
    })
}

/// Footer のメタデータ (`FileMetaData`) のスキーマに書かれた field ID を変換する。
///
/// Footer 全体を生成し直すと、統計情報の未知のフィールドや `created_by` が失われる。
/// `SchemaElement.field_id` の可変長整数だけを書き換え、残りは元のバイト列を使う。
/// 戻り値の第 2 要素は、行リネージの予約列を含むかどうかである。
pub(crate) fn rewrite_field_ids(
    metadata: &[u8],
    from_ids: &[i32],
    to_ids: &[i32],
) -> Result<(Vec<u8>, bool), Error> {
    if from_ids.len() != to_ids.len() {
        return Err(invalid("field id mapping lengths differ"));
    }
    if from_ids.is_empty() {
        return Err(invalid("field id mapping is empty"));
    }
    let mut mapping = BTreeMap::new();
    let mut targets = BTreeSet::new();
    for (&from, &to) in from_ids.iter().zip(to_ids) {
        if !(1..=MAX_FIELD_ID).contains(&from) || !(1..=MAX_FIELD_ID).contains(&to) {
            return Err(invalid(
                "field id mapping contains a reserved or non-positive id",
            ));
        }
        if mapping.insert(from, to).is_some() {
            return Err(invalid("field id mapping has duplicate source ids"));
        }
        if !targets.insert(to) {
            return Err(invalid("field id mapping has duplicate target ids"));
        }
    }
    // Ake はトップレベルの各カラムだけに ID を書く。VARIANT の子要素には書かない。
    let mut ids = Vec::new();
    let info = read_file_metadata_with_ids(metadata, Some(&mut ids))?;
    let mut out = Vec::new();
    let mut start = 0;
    for (field, (old_id, range)) in info.schema.fields().iter().zip(ids) {
        // コンパクションで追加した行リネージの予約列はテーブルのスキーマにはない。
        // 元のバイト列を残すので、これらの列は対応表に含めない。
        if matches!(
            (field.name(), old_id),
            (row_lineage::ROW_ID, row_lineage::ROW_ID_FIELD_ID)
                | (
                    row_lineage::LAST_UPDATED_SEQUENCE_NUMBER,
                    row_lineage::LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID
                )
        ) {
            continue;
        }
        let new_id = mapping
            .get(&old_id)
            .ok_or_else(|| unsupported("schema field has no field id mapping"))?;
        if *new_id == old_id {
            continue;
        }
        out.extend_from_slice(&metadata[start..range.start]);
        ThriftWriter::new(&mut out).i32(*new_id);
        start = range.end;
    }
    out.extend_from_slice(&metadata[start..]);
    Ok((out, info.schema.fields().iter().any(row_lineage::is_field)))
}

/// `bytes` の先頭にあるページヘッダー (`PageHeader`) を読む。
///
/// 読めるのは、Data Page (V1) と辞書ページのヘッダーだけである。
pub(crate) fn read_page_header(bytes: &[u8]) -> Result<PageInfo, Error> {
    let mut reader = ThriftReader::new(bytes);
    let mut page_type = None;
    let mut uncompressed_size = None;
    let mut compressed_size = None;
    let mut data_page = None;
    let mut dictionary_page = None;
    reader.begin_struct();
    while let Some((id, field_type)) = reader.next_field()? {
        match id {
            // 1: required PageType type
            1 => page_type = Some(reader.i32(field_type)?),
            // 2: required i32 uncompressed_page_size
            2 => uncompressed_size = Some(reader.i32(field_type)?),
            // 3: required i32 compressed_page_size
            3 => compressed_size = Some(reader.i32(field_type)?),
            // 5: optional DataPageHeader data_page_header
            5 => {
                reader.field_struct(field_type)?;
                let mut num_values = None;
                let mut encodings = [None; 3];
                while let Some((id, field_type)) = reader.next_field()? {
                    match id {
                        // 1: required i32 num_values
                        1 => num_values = Some(reader.i32(field_type)?),
                        // 2: required Encoding encoding
                        // 3: required Encoding definition_level_encoding
                        // 4: required Encoding repetition_level_encoding
                        2..=4 => encodings[(id - 2) as usize] = Some(reader.i32(field_type)?),
                        // ページごとの統計情報は書かない
                        _ => {
                            return Err(unsupported(
                                "data page header has a field this reader does not support",
                            ));
                        }
                    }
                }
                let encoding = match encodings {
                    [Some(ENCODING_PLAIN), Some(ENCODING_RLE), Some(ENCODING_RLE)] => {
                        ValueEncoding::Plain
                    }
                    [
                        Some(ENCODING_RLE_DICTIONARY),
                        Some(ENCODING_RLE),
                        Some(ENCODING_RLE),
                    ] => ValueEncoding::Dictionary,
                    _ => return Err(unsupported("page encoding is not supported")),
                };
                data_page = Some((num_values, encoding));
            }
            // 7: optional DictionaryPageHeader dictionary_page_header
            7 => {
                reader.field_struct(field_type)?;
                let mut num_values = None;
                let mut encoding = None;
                while let Some((id, field_type)) = reader.next_field()? {
                    match id {
                        // 1: required i32 num_values
                        1 => num_values = Some(reader.i32(field_type)?),
                        // 2: required Encoding encoding
                        2 => encoding = Some(reader.i32(field_type)?),
                        // 並べ替え済みかどうかは書かない
                        _ => {
                            return Err(unsupported(
                                "dictionary page header has a field this reader does not support",
                            ));
                        }
                    }
                }
                if encoding != Some(ENCODING_PLAIN) {
                    return Err(unsupported("dictionary page encoding is not supported"));
                }
                dictionary_page = Some(num_values);
            }
            // チェックサム、Data Page V2 などは書かない
            _ => {
                return Err(unsupported(
                    "page header has a field this reader does not support",
                ));
            }
        }
    }
    let missing = || invalid("page header lacks a required field");
    // ページの種類と、持っているヘッダーが合っていなければならない
    let (kind, num_values) = match (page_type, data_page, dictionary_page) {
        (Some(PAGE_TYPE_DATA_PAGE), Some((num_values, encoding)), None) => {
            (PageKind::Data(encoding), num_values)
        }
        (Some(PAGE_TYPE_DICTIONARY_PAGE), None, Some(num_values)) => {
            (PageKind::Dictionary, num_values)
        }
        (Some(PAGE_TYPE_DATA_PAGE | PAGE_TYPE_DICTIONARY_PAGE), None, None) => {
            return Err(missing());
        }
        (Some(PAGE_TYPE_DATA_PAGE | PAGE_TYPE_DICTIONARY_PAGE), _, _) => {
            return Err(invalid("page header does not match its page type"));
        }
        _ => return Err(unsupported("page type is not supported")),
    };
    Ok(PageInfo {
        kind,
        header_len: reader.position(),
        num_values: to_usize(num_values.ok_or_else(missing)?)?,
        uncompressed_size: to_usize(uncompressed_size.ok_or_else(missing)?)?,
        compressed_size: to_usize(compressed_size.ok_or_else(missing)?)?,
    })
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use super::*;

    /// ルートのスキーマ要素を作る
    fn root(columns: i32) -> SchemaElement {
        SchemaElement {
            physical_type: None,
            repetition: None,
            name: "schema".to_string(),
            num_children: Some(columns),
            converted_type: None,
            field_id: None,
            logical_type: None,
        }
    }

    /// INT32 の必須カラムのスキーマ要素を作る
    fn int32_column(name: &str, field_id: Option<i32>) -> SchemaElement {
        SchemaElement {
            physical_type: Some(PhysicalType::Int32 as i32),
            repetition: Some(REPETITION_REQUIRED),
            name: name.to_string(),
            num_children: None,
            converted_type: None,
            field_id: field_id.map(|id| (id, 0..0)),
            logical_type: None,
        }
    }

    /// 物理型と注釈を指定した、必須カラムのスキーマ要素を作る
    fn annotated_column(
        physical_type: PhysicalType,
        logical_type: Option<LogicalType>,
        converted_type: Option<i32>,
    ) -> SchemaElement {
        SchemaElement {
            physical_type: Some(physical_type as i32),
            repetition: Some(REPETITION_REQUIRED),
            name: "value".to_string(),
            num_children: None,
            converted_type,
            field_id: None,
            logical_type,
        }
    }

    /// 日付と時刻の注釈を、想定した組み合わせだけ受け付ける。
    #[test]
    fn date_and_time_annotations_must_match_the_expected_shape() {
        // 日付は DATE 論理型と DATE ConvertedType の両方が付いていること
        assert_eq!(
            leaf_data_type(&annotated_column(
                PhysicalType::Int32,
                Some(LogicalType::Date),
                Some(CONVERTED_TYPE_DATE),
            )),
            Ok(DataType::Date)
        );
        // 古い注釈だけの DATE は、このモジュールが書く形ではないため受け付けない
        assert_eq!(
            leaf_data_type(&annotated_column(
                PhysicalType::Int32,
                None,
                Some(CONVERTED_TYPE_DATE),
            )),
            Err(unsupported("column type annotation is not supported"))
        );
        // 別の ConvertedType が付いた DATE は受け付けない
        assert_eq!(
            leaf_data_type(&annotated_column(
                PhysicalType::Int32,
                Some(LogicalType::Date),
                Some(CONVERTED_TYPE_UTF8),
            )),
            Err(unsupported("column type annotation is not supported"))
        );

        // 時刻は TIME 論理型と TIME_MICROS ConvertedType の組み合わせを受け付ける
        assert_eq!(
            leaf_data_type(&annotated_column(
                PhysicalType::Int64,
                Some(LogicalType::TimeMicros),
                Some(CONVERTED_TYPE_TIME_MICROS),
            )),
            Ok(DataType::Time)
        );
        // 新しい注釈だけが付いている場合も受け付ける
        assert_eq!(
            leaf_data_type(&annotated_column(
                PhysicalType::Int64,
                Some(LogicalType::TimeMicros),
                None,
            )),
            Ok(DataType::Time)
        );
        // 別の ConvertedType が付いた TIME は受け付けない
        assert_eq!(
            leaf_data_type(&annotated_column(
                PhysicalType::Int64,
                Some(LogicalType::TimeMicros),
                Some(CONVERTED_TYPE_UTF8),
            )),
            Err(unsupported("column type annotation is not supported"))
        );
    }

    /// カラムの field ID は、位置と違っても読む。ただし正で、重複してはならない。
    #[test]
    fn schema_field_ids_are_read_and_must_be_unique() {
        // カラムの位置に依存せず、離れた値の field ID もそのまま読める。
        let elements = vec![
            root(2),
            int32_column("a", Some(1)),
            int32_column("b", Some(1_000_000)),
        ];
        let schema = build_schema(&elements, None).expect("読める");
        assert_eq!(schema.fields()[0].field_id(), Some(1));
        assert_eq!(schema.fields()[1].field_id(), Some(1_000_000));

        // field ID の重複は拒否する
        let elements = vec![
            root(2),
            int32_column("a", Some(1)),
            int32_column("b", Some(1)),
        ];
        assert_eq!(
            build_schema(&elements, None),
            Err(invalid("schema field ids are not unique"))
        );

        // 正でない field ID は拒否する
        let elements = vec![root(1), int32_column("a", Some(0))];
        assert_eq!(
            build_schema(&elements, None),
            Err(invalid("schema field id must be positive"))
        );

        // field ID がないファイルは、明示 ID があるファイルと区別する
        let elements = vec![root(2), int32_column("a", None), int32_column("b", None)];
        let schema = build_schema(&elements, None).expect("ID がなくても読める");
        assert_eq!(schema.fields()[0].field_id(), None);
    }

    /// ID のない列を、ルート要素の ID で補って変換してはいけない。
    #[test]
    fn rewrite_requires_top_level_field_ids() {
        let mut metadata = Vec::new();
        let mut writer = ThriftWriter::new(&mut metadata);
        writer.begin_struct();
        writer.field_i32(1, FORMAT_VERSION);
        writer.field_list(2, ThriftType::Struct, 2);
        writer.begin_struct();
        writer.field_binary(4, ROOT_SCHEMA_NAME.as_bytes());
        writer.field_i32(5, 1);
        writer.field_i32(9, 1);
        writer.end_struct();
        writer.begin_struct();
        writer.field_i32(1, PhysicalType::Int32 as i32);
        writer.field_i32(3, REPETITION_REQUIRED);
        writer.field_binary(4, b"id");
        writer.end_struct();
        writer.field_i64(3, 0);
        writer.field_list(4, ThriftType::Struct, 0);
        writer.end_struct();
        // 通常の読み取りでは位置により列を特定できるが、書き換え先の ID は存在しない。
        assert!(read_file_metadata(&metadata).is_ok());
        assert!(rewrite_field_ids(&metadata, &[1], &[7]).is_err());
    }
}
