//! push で送る Parquet のデータ本体と Footer を組み立てる。
//!
//! 行リネージの予約列を外して別の Iceberg テーブルへ新規追加するファイルを、
//! ページの配置を検証しながら作り直す。読み戻しの [`super::reader::ParquetReader`] とは
//! 責務を分け、ここでは変換に必要な Footer の読み書きだけを扱う。

use alloc::vec::Vec;

use crate::parquet::compression::Compression;
use crate::parquet::error::Error;
use crate::parquet::format;
use crate::parquet::schema::Schema;
use crate::parquet::statistics::{MinMax, Statistics};
use crate::row_lineage;

use super::reader::chunk_range;

/// 内容が矛盾していることを表すエラーを作る。
fn invalid(reason: &'static str) -> Error {
    Error::InvalidFile { reason }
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

/// 行リネージを除かないファイルでも、列チャンクが先頭から Footer まで隙間なく並ぶか確かめる
///
/// `without_row_lineage` はページを切り詰めるため配置を厳密に検証する。行リネージが
/// 無いファイルでも、`data_end` が実際の Footer の開始位置と違えば、破損したページを
/// 送信してしまうため、同じ配置検証を行う。
pub(super) fn validate_push_layout(metadata: &[u8], data_end: u64) -> Result<(), Error> {
    let info = format::read_file_metadata(metadata)?;
    let mut cursor = format::MAGIC.len() as u64;
    for group in info.row_groups {
        for chunk in group.chunks {
            let (start, end) = chunk_range(&chunk, data_end)?;
            if start != cursor || !(start..end).contains(&chunk.data_page_offset) {
                return Err(invalid(
                    "column chunks do not match the expected page layout",
                ));
            }
            cursor = end;
        }
    }
    if cursor != data_end {
        return Err(invalid("column chunks do not end at the footer"));
    }
    Ok(())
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
    use super::*;
    use crate::parquet::compression::Compression;
    use crate::parquet::format::ChunkInfo;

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
}
