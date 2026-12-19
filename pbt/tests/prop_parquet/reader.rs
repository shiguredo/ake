//! `ake` の `parquet::reader` モジュールの Property-Based Testing。
//!
//! エンコーダーが書いたファイルを Reader で読み戻し、追加した内容と一致することを確かめる。
//! 読み戻した内容を書き直したファイルも、公式の Reader で同じ内容として読めることを確かめる。

use std::cell::Cell as Counter;

use ake::iceberg::schema::MAX_FIELD_ID;
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::compression::Compression;
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::error::Error;
use ake::parquet::reader::{ParquetReader, ReadLimits, read_footer};
use ake::parquet::schema::{DataType, Field, Schema};
use ake::parquet::{plan_push_file, rewrite_footer_field_ids};
use pbt::parquet_reader::{self, Cell};

use super::encoder::{sample_batch, sample_field};

/// 操作の重み (追加・ローグループの確定)。
const OPERATION_WEIGHTS: [u32; 2] = [3, 1];

/// バッチのカラムごとの値を、行ごとの比較用の値として `cells` の末尾へ足す。
fn extend_cells(cells: &mut [Vec<Option<Cell>>], batch: &ColumnBatch) {
    for (cells, column) in cells.iter_mut().zip(batch.columns()) {
        cells.extend(parquet_reader::cells(column));
    }
}

/// 射影して読み出したカラムを、比較用のセルの並びにする。
fn projected_cells(column: &ake::parquet::reader::ProjectedColumn) -> Vec<Option<Cell>> {
    let output = match &column.validity {
        Some(validity) => Column::new(column.values.clone())
            .with_validity(validity.clone())
            .expect("射影した有効フラグの長さは値の長さと一致する"),
        None => Column::new(column.values.clone()),
    };
    parquet_reader::cells(&output)
}

/// 正の field ID を ZigZag 符号化した際に、可変長整数の長さが変わる境界を並べ替える。
/// 根拠: Apache Thrift の "Thrift Compact protocol encoding" の整数型の符号化規則。
/// 将来の改訂で変更される可能性がある。
fn sample_ids(ctx: &mut noprop::TestCaseContext) -> [i32; 10] {
    let mut ids = [
        1,
        63,
        64,
        8191,
        8192,
        1_048_575,
        1_048_576,
        134_217_727,
        134_217_728,
        MAX_FIELD_ID,
    ];
    for index in 1..ids.len() {
        let other = noprop::sample_usize_in(ctx, 0..=index);
        ids.swap(index, other);
    }
    ids
}

/// 交換や長さの増減を含む ID の変換と逆変換で、Footer 全体が元のバイト列に戻る。
/// 送信用に行リネージを外す場合は、送信先の ID で最初から予約列を含めずに書いた
/// ファイルと一致する。複数ローグループにまたがる辞書ページのオフセットと統計も比較する。
#[test]
fn prop_rewrite_footer_field_ids() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);
    runner.run(256, |ctx| {
        let from = sample_ids(ctx);
        let to = sample_ids(ctx);
        // 列追加前のファイルにはない ID も対応表に残す。
        let count = noprop::sample_usize_in(ctx, 1..=from.len() - 1);
        let mut local = vec![Field::nullable("payload", DataType::Variant).with_field_id(from[0])];
        for (index, &id) in from.iter().take(count).enumerate().skip(1) {
            local.push(sample_field(ctx, index).with_field_id(id));
        }
        let remote = Schema::new(
            local
                .iter()
                .cloned()
                .zip(to)
                .map(|(field, id)| field.with_field_id(id))
                .collect(),
        )?;
        // Apache Iceberg Table Spec v3 "Metadata Columns" の予約 ID。将来変更される可能性がある。
        local.push(Field::nullable("_row_id", DataType::Int64).with_field_id(2_147_483_540));
        local.push(
            Field::nullable("_last_updated_sequence_number", DataType::Int64)
                .with_field_id(2_147_483_539),
        );
        let options = EncoderOptions {
            statistics: noprop::sample_bool(ctx),
            compression: noprop::sample_choice(
                ctx,
                &[Compression::Zstd, Compression::Uncompressed],
            ),
            ..EncoderOptions::default()
        };
        let mut encoder = ParquetEncoder::new(Schema::new(local.clone())?, options);
        let mut expected = ParquetEncoder::new(remote, options);
        for _ in 0..noprop::sample_usize_in(ctx, 0..=4) {
            let batch = sample_batch(ctx, &local)?;
            encoder.append_batch(&batch)?;
            expected.append_batch(&ColumnBatch::new(batch.columns()[..count].to_vec())?)?;
            encoder.flush_row_group()?;
            expected.flush_row_group()?;
        }
        encoder.finish()?;
        expected.finish()?;
        let bytes = encoder.drain();
        let footer = read_footer(&bytes, bytes.len() as u64, bytes.len())?;
        let start = bytes.len() - 8 - footer.footer_bytes();
        let metadata = &bytes[start..bytes.len() - 8];
        let rewritten = rewrite_footer_field_ids(metadata, &from, &to)?;
        assert_eq!(rewrite_footer_field_ids(&rewritten, &to, &from)?, metadata);

        // 予約列を除去する際に、ページの切り詰めや末尾の余分なデータを受け付けない。
        assert!(plan_push_file(metadata, start as u64 - 1, &from, &to).is_err());
        assert!(plan_push_file(metadata, start as u64 + 1, &from, &to).is_err());
        let plan =
            plan_push_file(metadata, start as u64, &from, &to)?.expect("行リネージを取り除く");
        let mut pushed = Vec::new();
        for range in plan.ranges {
            pushed.extend_from_slice(
                &bytes[usize::try_from(range.start)?..usize::try_from(range.end)?],
            );
        }
        pushed.extend_from_slice(&plan.metadata);
        pushed.extend_from_slice(&u32::try_from(plan.metadata.len())?.to_le_bytes());
        pushed.extend_from_slice(b"PAR1");
        assert_eq!(pushed, expected.drain());
        Ok(())
    })?;
    Ok(())
}

/// エンコーダーが書いたファイルを読み戻すと、追加した内容に戻る。
///
/// - スキーマ (カラム名、データ型、NULL を許容するかどうか) が一致する
/// - ローグループの区切りと、行ごとの値と NULL が一致する。浮動小数点数は NaN や符号付きゼロも
///   同じビット列に戻る
/// - NULL を許容するカラムは有効フラグを持ち、許容しないカラムは持たない
/// - 行数の上限をローグループの行数より小さくすると、読まずに拒否する
/// - 読み戻した内容を 1 つのローグループとして書き直したファイルを、公式の Reader が
///   同じ内容として読める
#[test]
fn prop_reader_restores_what_the_encoder_wrote() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let empty_files = Counter::new(0usize);
    let multi_row_group_files = Counter::new(0usize);
    let zstd_files = Counter::new(0usize);
    let uncompressed_files = Counter::new(0usize);
    let null_chunks = Counter::new(0usize);
    let variant_chunks = Counter::new(0usize);
    let rewritten_files = Counter::new(0usize);

    runner.run(256, |ctx| {
        // カラム数 16 は、Footer のリストの長さが 1 バイトに収まらなくなる境界を越える
        let column_count =
            noprop::sample_with_boundaries(ctx, &[1, 16], noprop::Ratio::one_nth(5), |ctx| {
                noprop::sample_usize_in(ctx, 1..=5)
            });
        // ID を省略する列と、列位置に依存しない ID を明示する列を混ぜる。
        let fields: Vec<Field> = (0..column_count)
            .map(|index| {
                let field = sample_field(ctx, index);
                if noprop::sample_bool(ctx) {
                    let id = i32::try_from(column_count - index).expect("カラム数は 16 以下");
                    field.with_field_id(id)
                } else {
                    field
                }
            })
            .collect();
        let schema = Schema::new(fields.clone())?;
        let options = EncoderOptions {
            statistics: noprop::sample_bool(ctx),
            compression: noprop::sample_choice(
                ctx,
                &[Compression::Zstd, Compression::Uncompressed],
            ),
            ..EncoderOptions::default()
        };
        let mut encoder = ParquetEncoder::new(schema.clone(), options);

        // ローグループごとの、カラムごとの値
        let mut expected: Vec<Vec<Vec<Option<Cell>>>> = Vec::new();
        let mut current: Vec<Vec<Option<Cell>>> = vec![Vec::new(); fields.len()];
        let steps = noprop::sample_usize_in(ctx, 0..=8);
        for _ in 0..steps {
            if noprop::sample_weighted_index(ctx, &OPERATION_WEIGHTS) == 0 {
                let batch = sample_batch(ctx, &fields)?;
                encoder.append_batch(&batch)?;
                extend_cells(&mut current, &batch);
            } else {
                encoder.flush_row_group()?;
                // 行のないローグループは書かれない
                if !current[0].is_empty() {
                    expected.push(std::mem::replace(
                        &mut current,
                        vec![Vec::new(); fields.len()],
                    ));
                }
            }
        }
        encoder.finish()?;
        if !current[0].is_empty() {
            expected.push(current);
        }
        let bytes = encoder.drain();

        let reader = ParquetReader::new(&bytes)?;
        // ID の有無と値を含め、書いたスキーマがそのまま戻る。
        assert_eq!(reader.schema(), &schema);
        assert_eq!(reader.num_row_groups(), expected.len());
        let total_rows: usize = expected.iter().map(|row_group| row_group[0].len()).sum();
        assert_eq!(reader.num_rows(), total_rows as u64);

        // Footer だけを読んでも、Reader と同じスキーマと行グループの行数になる
        let footer = read_footer(&bytes, bytes.len() as u64, 1024 * 1024)?;
        assert_eq!(footer.schema(), reader.schema());
        assert_eq!(footer.num_rows(), reader.num_rows());
        let expected_rows: Vec<u64> = expected
            .iter()
            .map(|row_group| row_group[0].len() as u64)
            .collect();
        assert_eq!(footer.row_group_rows(), expected_rows.as_slice());
        let footer_start = bytes.len() - 8 - footer.footer_bytes();
        let footer_from_tail =
            read_footer(&bytes[footer_start..], bytes.len() as u64, 1024 * 1024)?;
        assert_eq!(footer_from_tail, footer);

        // 読み戻した内容を、1 つのローグループとして書き直す
        let mut rewriter = ParquetEncoder::new(reader.schema().clone(), options);
        for (index, expected_columns) in expected.iter().enumerate() {
            let rows = expected_columns[0].len();
            // 行数の上限が足りなければ、読まずに拒否する
            assert_eq!(
                reader.read_row_group(index, rows - 1).err(),
                Some(Error::TooManyRows {
                    rows: rows as u64,
                    limit: rows - 1
                })
            );
            let batch = reader.read_row_group(index, rows)?;
            assert_eq!(batch.num_rows(), rows);
            assert_eq!(batch.columns().len(), fields.len());
            for ((column, cells), field) in
                batch.columns().iter().zip(expected_columns).zip(&fields)
            {
                assert_eq!(
                    &parquet_reader::cells(column),
                    cells,
                    "値が一致しない: {}",
                    field.name()
                );
                assert_eq!(column.validity().is_some(), field.is_nullable());
                if cells.iter().any(Option::is_none) {
                    null_chunks.set(null_chunks.get() + 1);
                }
                if field.data_type() == DataType::Variant && cells.iter().any(Option::is_some) {
                    variant_chunks.set(variant_chunks.get() + 1);
                }
            }
            rewriter.append_batch(&batch)?;
        }
        // 存在しないローグループは読めない
        assert_eq!(
            reader.read_row_group(expected.len(), usize::MAX).err(),
            Some(Error::RowGroupOutOfRange {
                index: expected.len(),
                count: expected.len()
            })
        );

        // 射影して読んだカラムが、全カラムを読んだ結果と一致する
        if !fields.is_empty() {
            let selected = if fields.len() == 1 {
                vec![0]
            } else {
                vec![0, fields.len() - 1]
            };
            let names: Vec<&str> = selected.iter().map(|index| fields[*index].name()).collect();
            let limits = ReadLimits::new(total_rows, usize::MAX, usize::MAX);
            let projected = reader.read_columns(&names, &limits)?;
            assert_eq!(projected.num_rows, total_rows);
            assert!(!projected.truncated);
            assert_eq!(projected.columns.len(), selected.len());
            for (column, field_index) in projected.columns.iter().zip(&selected) {
                assert_eq!(column.name, fields[*field_index].name());
                let merged: Vec<Option<Cell>> = expected
                    .iter()
                    .flat_map(|row_group| row_group[*field_index].iter().cloned())
                    .collect();
                assert_eq!(
                    projected_cells(column),
                    merged,
                    "射影して読んだ値が一致しない: {}",
                    column.name
                );
            }
        }

        // 書き直したファイルを、公式の Reader が同じ内容として読める
        rewriter.finish()?;
        let rewritten = parquet_reader::read(rewriter.drain())?;
        assert_eq!(rewritten.num_rows, total_rows as u64);
        assert_eq!(rewritten.row_groups.len(), usize::from(total_rows > 0));
        for (index, field) in fields.iter().enumerate() {
            let merged: Vec<Option<Cell>> = expected
                .iter()
                .flat_map(|row_group| row_group[index].iter().cloned())
                .collect();
            if let Some(row_group) = rewritten.row_groups.first() {
                assert_eq!(
                    row_group[index].cells,
                    merged,
                    "書き直した値が一致しない: {}",
                    field.name()
                );
            }
        }
        if total_rows > 0 && expected.len() >= 2 {
            rewritten_files.set(rewritten_files.get() + 1);
        }

        match expected.len() {
            0 => empty_files.set(empty_files.get() + 1),
            1 => {}
            _ => multi_row_group_files.set(multi_row_group_files.get() + 1),
        }
        match options.compression {
            Compression::Zstd => zstd_files.set(zstd_files.get() + 1),
            Compression::Uncompressed => uncompressed_files.set(uncompressed_files.get() + 1),
        }
        Ok(())
    })?;

    for (name, count) in [
        ("ローグループのないファイル", &empty_files),
        ("複数のローグループを持つファイル", &multi_row_group_files),
        ("Zstandard で圧縮したファイル", &zstd_files),
        ("圧縮していないファイル", &uncompressed_files),
        ("NULL を含むカラム", &null_chunks),
        ("値を持つ Variant のカラム", &variant_chunks),
        (
            "複数のローグループを 1 つにまとめた書き直し",
            &rewritten_files,
        ),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}
