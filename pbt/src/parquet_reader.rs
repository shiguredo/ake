//! 生成した Parquet のバイト列を、Apache 公式の `parquet` クレートの Reader で読み戻す。

use ake::parquet::column::{Column, Values};
use bytes::Bytes;
use parquet::basic::{Compression, ConvertedType, LogicalType, PageType, TimeUnit};
use parquet::file::reader::{FileReader, RowGroupReader, SerializedFileReader};
use parquet::file::statistics::Statistics;
use parquet::record::{Field, Row};

/// 比較用のセルの値。
///
/// 浮動小数点数は NaN や符号付きゼロも区別して比較できるよう、ビット列で保持する。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cell {
    /// 真偽値。
    Boolean(bool),
    /// 32 bit 符号付き整数。
    Int32(i32),
    /// 64 bit 符号付き整数。
    Int64(i64),
    /// 32 bit 浮動小数点数のビット列。
    Float32(u32),
    /// 64 bit 浮動小数点数のビット列。
    Float64(u64),
    /// バイト列。
    Binary(Vec<u8>),
    /// UTF-8 文字列。
    String(String),
    /// 時刻。UTC の 1970-01-01T00:00:00 からのマイクロ秒。
    Timestamp(i64),
    /// 日付。1970-01-01 からの日数。
    Date(i32),
    /// 時刻。真夜中からのマイクロ秒。
    Time(i64),
    /// Variant。エンコード済みのメタデータと値をそのまま保持する。
    Variant {
        /// エンコード済みのメタデータ。
        metadata: Vec<u8>,
        /// エンコード済みの値。
        value: Vec<u8>,
    },
}

/// 読み戻した Column Chunk 1 つ分の統計情報。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkStatistics {
    /// NULL の行数。
    pub null_count: Option<u64>,
    /// PLAIN でエンコードした最小値と最大値。記録されていない場合は `None`。
    pub min_max: Option<(Vec<u8>, Vec<u8>)>,
}

/// 読み戻した、ローグループの中のカラム 1 つ分の情報。
///
/// Variant のカラムは 2 つの葉のカラム (`metadata` と `value`) の Column Chunk からなる。
/// 統計情報・圧縮方式・Data Page の数は、2 つの Column Chunk で一致していることを
/// 確かめたうえで、1 つ分として保持する。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// 行ごとの値。NULL の行は `None`。
    pub cells: Vec<Option<Cell>>,
    /// 統計情報。記録されていない場合は `None`。
    pub statistics: Option<ChunkStatistics>,
    /// Zstandard で圧縮されているかどうか。
    pub zstd: bool,
    /// 葉のカラムの Column Chunk 1 つあたりの、Data Page の数。
    pub data_pages: usize,
    /// 辞書ページを持つかどうか。
    ///
    /// 辞書ページを持てるのは、Variant のグループの `metadata` のカラムだけである。
    pub dictionary: bool,
}

/// 読み戻した Parquet ファイル。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParquetFile {
    /// カラム名の並び。
    pub column_names: Vec<String>,
    /// カラムごとの、NULL を許容するかどうか。
    pub nullable: Vec<bool>,
    /// Footer に記録されている総行数。
    pub num_rows: u64,
    /// ローグループごとの、カラムの並び。
    pub row_groups: Vec<Vec<Chunk>>,
}

/// カラムのデータを、行ごとの比較用の値にする。
pub fn cells(column: &Column) -> Vec<Option<Cell>> {
    let all: Vec<Cell> = match column.values() {
        Values::Boolean(values) => values.iter().map(|value| Cell::Boolean(*value)).collect(),
        Values::Int32(values) => values.iter().map(|value| Cell::Int32(*value)).collect(),
        Values::Int64(values) => values.iter().map(|value| Cell::Int64(*value)).collect(),
        Values::Float32(values) => values
            .iter()
            .map(|value| Cell::Float32(value.to_bits()))
            .collect(),
        Values::Float64(values) => values
            .iter()
            .map(|value| Cell::Float64(value.to_bits()))
            .collect(),
        Values::Binary(values) => values
            .iter()
            .map(|value| Cell::Binary(value.clone()))
            .collect(),
        Values::String(values) => values
            .iter()
            .map(|value| Cell::String(value.clone()))
            .collect(),
        Values::Timestamp(values) => values.iter().map(|value| Cell::Timestamp(*value)).collect(),
        Values::Date(values) => values.iter().map(|value| Cell::Date(*value)).collect(),
        Values::Time(values) => values.iter().map(|value| Cell::Time(*value)).collect(),
        Values::Variant(values) => values
            .iter()
            .map(|value| Cell::Variant {
                metadata: value.metadata().to_vec(),
                value: value.value().to_vec(),
            })
            .collect(),
    };
    match column.validity() {
        None => all.into_iter().map(Some).collect(),
        Some(validity) => all
            .into_iter()
            .zip(validity)
            .map(|(cell, valid)| valid.then_some(cell))
            .collect(),
    }
}

/// Variant のグループとして読み戻した行を、比較用の値にする。
///
/// グループが `metadata` と `value` をこの順に持つバイト列の組でない場合はエラーを返す。
fn variant_cell(group: &Row) -> Result<Cell, Box<dyn std::error::Error>> {
    let fields: Vec<(&String, &Field)> = group.get_column_iter().collect();
    match fields.as_slice() {
        [
            (metadata_name, Field::Bytes(metadata)),
            (value_name, Field::Bytes(value)),
        ] if metadata_name.as_str() == "metadata" && value_name.as_str() == "value" => {
            Ok(Cell::Variant {
                metadata: metadata.data().to_vec(),
                value: value.data().to_vec(),
            })
        }
        other => Err(format!("Variant のグループの形が想定と違う: {other:?}").into()),
    }
}

/// 葉のカラムの Column Chunk 1 つ分を調べた結果。
#[derive(Debug, Clone, PartialEq, Eq)]
struct LeafSummary {
    statistics: Option<ChunkStatistics>,
    zstd: bool,
    data_pages: usize,
    dictionary: bool,
}

/// 葉のカラムの Column Chunk 1 つ分を調べ、統計情報・圧縮方式・Data Page の数と、
/// 辞書ページを持つかどうかを返す。
///
/// 辞書ページは、Column Chunk の最初のページとしてだけ受け付ける。
fn inspect_leaf(
    row_group: &dyn RowGroupReader,
    leaf_index: usize,
    rows: usize,
) -> Result<LeafSummary, Box<dyn std::error::Error>> {
    let chunk = row_group.metadata().column(leaf_index);
    let mut data_pages = 0;
    let mut dictionary = false;
    for (index, page) in row_group.get_column_page_reader(leaf_index)?.enumerate() {
        let page = page?;
        if index == 0 && page.page_type() == PageType::DICTIONARY_PAGE {
            dictionary = true;
            continue;
        }
        if page.page_type() != PageType::DATA_PAGE {
            return Err(format!("想定していない種類のページ: {:?}", page.page_type()).into());
        }
        if page.num_values() as usize != rows {
            return Err("ページの値の個数が行数と一致しない".into());
        }
        data_pages += 1;
    }
    let statistics = chunk.statistics().map(|statistics| ChunkStatistics {
        null_count: statistics.null_count_opt(),
        min_max: min_max(statistics),
    });
    let zstd = match chunk.compression() {
        Compression::UNCOMPRESSED => false,
        Compression::ZSTD(_) => true,
        other => return Err(format!("想定していない圧縮方式: {other:?}").into()),
    };
    // 辞書ページの有無は、Footer の記録と一致していなければならない
    if chunk.dictionary_page_offset().is_some() != dictionary {
        return Err("辞書ページの有無が Footer と一致しない".into());
    }
    Ok(LeafSummary {
        statistics,
        zstd,
        data_pages,
        dictionary,
    })
}

/// Parquet のバイト列を読み戻す。
///
/// Reader が受け付けない場合や、想定していない型の値が含まれる場合はエラーを返す。
/// グループのカラムは、VARIANT 論理型が付いていて、必須の `metadata` と `value` を
/// この順に持つものだけを受け付ける。時刻のカラムは、TIMESTAMP 論理型 (UTC に正規化済み、
/// 単位はマイクロ秒) と、古い Reader 向けの TIMESTAMP_MICROS の両方が付いているものだけを
/// 受け付ける。日付は DATE 論理型と DATE ConvertedType、時刻は UTC に正規化しない
/// マイクロ秒の TIME 論理型と TIME_MICROS ConvertedType の両方が付いているものだけを
/// 受け付ける。
pub fn read(bytes: Vec<u8>) -> Result<ParquetFile, Box<dyn std::error::Error>> {
    let reader = SerializedFileReader::new(Bytes::from(bytes))?;
    let metadata = reader.metadata();
    let schema = metadata.file_metadata().schema_descr();
    let top_level = schema.root_schema().get_fields();
    let column_names: Vec<String> = top_level
        .iter()
        .map(|field| field.name().to_string())
        .collect();
    let nullable: Vec<bool> = top_level.iter().map(|field| field.is_optional()).collect();

    // 最上位のカラムごとの、葉のカラムの数。グループでなければ 1 である
    let mut leaf_counts = Vec::new();
    for field in top_level {
        if !field.is_group() {
            let info = field.get_basic_info();
            let logical_timestamp = match info.logical_type_ref() {
                Some(LogicalType::Timestamp(timestamp)) => {
                    timestamp.is_adjusted_to_u_t_c && timestamp.unit == TimeUnit::MICROS
                }
                _ => false,
            };
            let any_timestamp = matches!(info.logical_type_ref(), Some(LogicalType::Timestamp(_)))
                || matches!(
                    info.converted_type(),
                    ConvertedType::TIMESTAMP_MICROS | ConvertedType::TIMESTAMP_MILLIS
                );
            // 時刻の注釈が付いているなら、新旧の注釈がどちらも想定どおりであること
            if any_timestamp
                && !(logical_timestamp && info.converted_type() == ConvertedType::TIMESTAMP_MICROS)
            {
                return Err(format!("時刻の注釈が想定と違う: {}", field.name()).into());
            }
            // 日付は DATE 論理型と DATE ConvertedType の両方が付いていること
            let logical_date = matches!(info.logical_type_ref(), Some(LogicalType::Date));
            let any_date = logical_date || info.converted_type() == ConvertedType::DATE;
            if any_date && !(logical_date && info.converted_type() == ConvertedType::DATE) {
                return Err(format!("日付の注釈が想定と違う: {}", field.name()).into());
            }
            // 時刻は、UTC に正規化しないマイクロ秒の TIME 論理型と TIME_MICROS の両方が付いていること
            let logical_time = match info.logical_type_ref() {
                Some(LogicalType::Time(time)) => {
                    !time.is_adjusted_to_u_t_c && time.unit == TimeUnit::MICROS
                }
                _ => false,
            };
            let any_time = matches!(info.logical_type_ref(), Some(LogicalType::Time(_)))
                || info.converted_type() == ConvertedType::TIME_MICROS;
            if any_time && !(logical_time && info.converted_type() == ConvertedType::TIME_MICROS) {
                return Err(format!("時刻の注釈が想定と違う: {}", field.name()).into());
            }
            leaf_counts.push(1);
            continue;
        }
        if !matches!(
            field.get_basic_info().logical_type_ref(),
            Some(LogicalType::Variant(_))
        ) {
            return Err(format!("VARIANT 論理型のないグループ: {}", field.name()).into());
        }
        let children: Vec<(&str, bool, bool)> = field
            .get_fields()
            .iter()
            .map(|child| (child.name(), child.is_group(), child.is_optional()))
            .collect();
        if children != [("metadata", false, false), ("value", false, false)] {
            return Err(format!("Variant のグループの子が想定と違う: {children:?}").into());
        }
        leaf_counts.push(children.len());
    }
    if leaf_counts.iter().sum::<usize>() != schema.num_columns() {
        return Err("葉のカラムの数がスキーマと一致しない".into());
    }

    let mut row_groups = Vec::new();
    for index in 0..reader.num_row_groups() {
        let row_group = reader.get_row_group(index)?;
        let mut columns: Vec<Vec<Option<Cell>>> = vec![Vec::new(); column_names.len()];
        for row in row_group.get_row_iter(None)? {
            let row = row?;
            for (cells, (_, field)) in columns.iter_mut().zip(row.get_column_iter()) {
                cells.push(match field {
                    Field::Null => None,
                    Field::Bool(value) => Some(Cell::Boolean(*value)),
                    Field::Int(value) => Some(Cell::Int32(*value)),
                    Field::Long(value) => Some(Cell::Int64(*value)),
                    Field::Float(value) => Some(Cell::Float32(value.to_bits())),
                    Field::Double(value) => Some(Cell::Float64(value.to_bits())),
                    Field::Bytes(value) => Some(Cell::Binary(value.data().to_vec())),
                    Field::Str(value) => Some(Cell::String(value.clone())),
                    Field::TimestampMicros(value) => Some(Cell::Timestamp(*value)),
                    Field::Date(value) => Some(Cell::Date(*value)),
                    Field::TimeMicros(value) => Some(Cell::Time(*value)),
                    Field::Group(group) => Some(variant_cell(group)?),
                    other => return Err(format!("想定していない型の値: {other:?}").into()),
                });
            }
        }
        if row_group.metadata().num_rows() as usize != columns.first().map_or_default(Vec::len) {
            return Err("ローグループの行数がメタデータと一致しない".into());
        }

        let mut chunks = Vec::new();
        let mut leaf_index = 0;
        for (cells, leaf_count) in columns.into_iter().zip(&leaf_counts) {
            let first = inspect_leaf(row_group.as_ref(), leaf_index, cells.len())?;
            // 辞書ページを持てるのは、グループの最初の葉のカラム (metadata) だけである
            if first.dictionary && *leaf_count == 1 {
                return Err("グループではないカラムが辞書ページを持っている".into());
            }
            // グループのカラムでは、残りの葉のカラムも、辞書ページを持たないことを除いて、
            // 最初の葉のカラムと一致していること
            let without_dictionary = LeafSummary {
                dictionary: false,
                ..first.clone()
            };
            for offset in 1..*leaf_count {
                let other = inspect_leaf(row_group.as_ref(), leaf_index + offset, cells.len())?;
                if other != without_dictionary {
                    return Err("グループの葉のカラムの Column Chunk が一致しない".into());
                }
            }
            leaf_index += leaf_count;
            chunks.push(Chunk {
                cells,
                statistics: first.statistics,
                zstd: first.zstd,
                data_pages: first.data_pages,
                dictionary: first.dictionary,
            });
        }
        row_groups.push(chunks);
    }

    Ok(ParquetFile {
        column_names,
        nullable,
        num_rows: metadata.file_metadata().num_rows() as u64,
        row_groups,
    })
}

/// 統計情報から、PLAIN でエンコードした最小値と最大値を取り出す。
fn min_max(statistics: &Statistics) -> Option<(Vec<u8>, Vec<u8>)> {
    match statistics {
        Statistics::Boolean(values) => values
            .min_opt()
            .zip(values.max_opt())
            .map(|(min, max)| (vec![u8::from(*min)], vec![u8::from(*max)])),
        Statistics::Int32(values) => values
            .min_opt()
            .zip(values.max_opt())
            .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec())),
        Statistics::Int64(values) => values
            .min_opt()
            .zip(values.max_opt())
            .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec())),
        Statistics::Float(values) => values
            .min_opt()
            .zip(values.max_opt())
            .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec())),
        Statistics::Double(values) => values
            .min_opt()
            .zip(values.max_opt())
            .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec())),
        Statistics::ByteArray(values) => values
            .min_opt()
            .zip(values.max_opt())
            .map(|(min, max)| (min.data().to_vec(), max.data().to_vec())),
        Statistics::Int96(_) | Statistics::FixedLenByteArray(_) => None,
    }
}

/// 比較用の値の並びから、エンコーダーが記録するはずの最小値と最大値を求める。
///
/// 値は Parquet が物理型と論理型ごとに定める順序で比較する。
/// 値のある行がない場合、浮動小数点数がすべて NaN の場合、可変長の最小値または最大値が
/// 64 バイトを超える場合、Variant の場合は `None` を返す。
pub fn expected_min_max(cells: &[Option<Cell>]) -> Option<(Vec<u8>, Vec<u8>)> {
    let present: Vec<&Cell> = cells.iter().flatten().collect();
    match present.first()? {
        Cell::Boolean(_) => {
            let values = present
                .iter()
                .map(|cell| matches!(cell, Cell::Boolean(true)));
            let min = values.clone().min()?;
            let max = values.max()?;
            Some((vec![u8::from(min)], vec![u8::from(max)]))
        }
        Cell::Int32(_) | Cell::Date(_) => {
            let values = present.iter().filter_map(|cell| match cell {
                Cell::Int32(value) | Cell::Date(value) => Some(*value),
                _ => None,
            });
            let min = values.clone().min()?;
            let max = values.max()?;
            Some((min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
        }
        // 時刻の順序は、符号付き整数としての順序である
        Cell::Int64(_) | Cell::Timestamp(_) | Cell::Time(_) => {
            let values = present.iter().filter_map(|cell| match cell {
                Cell::Int64(value) | Cell::Timestamp(value) | Cell::Time(value) => Some(*value),
                _ => None,
            });
            let min = values.clone().min()?;
            let max = values.max()?;
            Some((min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
        }
        Cell::Float32(_) => {
            let values: Vec<f32> = present
                .iter()
                .filter_map(|cell| match cell {
                    Cell::Float32(bits) => Some(f32::from_bits(*bits)),
                    _ => None,
                })
                .filter(|value| !value.is_nan())
                .collect();
            let mut min = values.iter().copied().reduce(f32::min)?;
            let mut max = values.iter().copied().reduce(f32::max)?;
            // ゼロの符号は、最小値では負、最大値では正に揃えて記録される
            if min == 0.0 {
                min = -0.0;
            }
            if max == 0.0 {
                max = 0.0;
            }
            Some((min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
        }
        Cell::Float64(_) => {
            let values: Vec<f64> = present
                .iter()
                .filter_map(|cell| match cell {
                    Cell::Float64(bits) => Some(f64::from_bits(*bits)),
                    _ => None,
                })
                .filter(|value| !value.is_nan())
                .collect();
            let mut min = values.iter().copied().reduce(f64::min)?;
            let mut max = values.iter().copied().reduce(f64::max)?;
            if min == 0.0 {
                min = -0.0;
            }
            if max == 0.0 {
                max = 0.0;
            }
            Some((min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
        }
        Cell::Binary(_) | Cell::String(_) => {
            let values = present.iter().map(|cell| match cell {
                Cell::Binary(value) => value.as_slice(),
                Cell::String(value) => value.as_bytes(),
                _ => &[],
            });
            let min = values.clone().min()?;
            let max = values.max()?;
            if min.len() > 64 || max.len() > 64 {
                return None;
            }
            Some((min.to_vec(), max.to_vec()))
        }
        // エンコード済みのバイト列の大小は値の大小を表さないため、記録されない
        Cell::Variant { .. } => None,
    }
}
