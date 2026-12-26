//! `ake` の `parquet::encoder` モジュールの Property-Based Testing。
//!
//! 生成した Parquet を Apache 公式の Reader で読み戻し、追加した行と突き合わせる。

use std::cell::Cell as Counter;

use ake::parquet::column::{Column, ColumnBatch, Values, VariantValue};
use ake::parquet::compression::Compression;
use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
use ake::parquet::schema::{DataType, Field, Schema};
use pbt::parquet_reader::{self, Cell};

/// 対応しているすべてのデータ型。
const DATA_TYPES: [DataType; 11] = [
    DataType::Boolean,
    DataType::Int32,
    DataType::Int64,
    DataType::Float32,
    DataType::Float64,
    DataType::Binary,
    DataType::String,
    DataType::Variant,
    DataType::Timestamp,
    DataType::Date,
    DataType::Time,
];

/// 操作の重み (追加・ローグループの確定・回収)。
///
/// 複数のローグループを持つファイルと、ローグループの合間の回収の両方が十分に現れるよう、
/// 追加をやや多めにしている。
const OPERATION_WEIGHTS: [u32; 3] = [5, 2, 2];

/// NULL を許容するカラムの、有効フラグの与え方の重み
/// (有効フラグなし・すべて値あり・すべて NULL・混在)。
///
/// Definition Level のエンコードは「すべて同じ値」と「混在」で分岐するため、
/// どちらも十分に現れるようにしている。
const VALIDITY_WEIGHTS: [u32; 4] = [2, 1, 2, 5];

/// 浮動小数点数のカラムの値の選び方の重み (全域・ゼロ以下だけ・ゼロ以上だけ)。
///
/// 統計情報は、最小値のゼロを `-0.0` に、最大値のゼロを `+0.0` に揃えて記録する。
/// この規則が結果に現れるのは、最大値が `-0.0` になる場合と最小値が `+0.0` になる場合だけで
/// あり、全域から選ぶだけではほとんど現れない。そのため、片側に偏った値だけを持つ
/// カラムを一定の割合で生成する。
const FLOAT_MODE_WEIGHTS: [u32; 3] = [6, 1, 1];

/// スキーマのカラム 1 つ分の定義を生成する。
pub(super) fn sample_field(ctx: &mut noprop::TestCaseContext, index: usize) -> Field {
    let data_type = noprop::sample_choice(ctx, &DATA_TYPES);
    let name = format!("column {index}.値");
    if noprop::sample_bool(ctx) {
        Field::nullable(name, data_type)
    } else {
        Field::new(name, data_type)
    }
}

/// 片側に偏った浮動小数点数を生成する。
///
/// `non_positive` が `true` の場合はゼロ以下の値を返し、ゼロは `-0.0` だけにする。
/// `false` の場合はゼロ以上の値を返し、ゼロは `+0.0` だけにする。どちらも NaN を含む。
fn sample_one_sided_float(ctx: &mut noprop::TestCaseContext, non_positive: bool) -> f64 {
    if non_positive {
        noprop::sample_choice(ctx, &[f64::NAN, -0.0, -1.5, f64::NEG_INFINITY])
    } else {
        noprop::sample_choice(ctx, &[f64::NAN, 0.0, 1.5, f64::INFINITY])
    }
}

/// Variant の値を 1 つ生成する。
///
/// このテストが確かめるのは、エンコード済みのメタデータと値が、VARIANT のグループの
/// 2 つのカラムとしてそのまま保存されることである。バイト列の中身は解釈されないが、
/// Variant Binary Encoding として正しい値を手で組み立てて渡す。
///
/// 根拠: Apache Parquet Format の VariantEncoding.md。
fn sample_variant(ctx: &mut noprop::TestCaseContext) -> VariantValue {
    // キーを持たないメタデータ (バージョン 1、辞書の要素数 0、先頭のオフセット 0)
    let empty_metadata = vec![0x01, 0x00, 0x00];
    // UTF-8 として正しい文字列になるよう、ASCII の小文字だけを使う
    let text = |ctx: &mut noprop::TestCaseContext, len: usize| -> Vec<u8> {
        noprop::sample_bytes_vec(ctx, len)
            .into_iter()
            .map(|byte| b'a' + byte % 26)
            .collect()
    };
    match noprop::sample_usize_in(ctx, 0..=5) {
        // null (基本型 0、プリミティブ型 0)
        0 => VariantValue::from_encoded(empty_metadata, vec![0x00]),
        // true (基本型 0、プリミティブ型 1)
        1 => VariantValue::from_encoded(empty_metadata, vec![0x01 << 2]),
        // int8 (基本型 0、プリミティブ型 3)。値は 1 バイト
        2 => {
            let mut value = vec![0x03 << 2];
            value.extend(noprop::sample_bytes_vec(ctx, 1));
            VariantValue::from_encoded(empty_metadata, value)
        }
        // 短い文字列 (基本型 1)。長さ 0 から 63 をヘッダーに持つ
        3 => {
            let len = noprop::sample_usize_in(ctx, 0..=63);
            let mut value = vec![((len as u8) << 2) | 0x01];
            value.extend(text(ctx, len));
            VariantValue::from_encoded(empty_metadata, value)
        }
        // 文字列 (基本型 0、プリミティブ型 16)。リトルエンディアン 4 バイトの長さを持つ
        4 => {
            let len = noprop::sample_usize_in(ctx, 64..=200);
            let mut value = vec![0x10 << 2];
            value.extend((len as u32).to_le_bytes());
            value.extend(text(ctx, len));
            VariantValue::from_encoded(empty_metadata, value)
        }
        // オブジェクト {"a": int8}。メタデータは整列済みの辞書 ["a"] を持つ。
        // 値は、要素数 1、フィールド ID 0、オフセット 0 と 2、int8 の値の順に並ぶ
        _ => {
            let metadata = vec![0x11, 0x01, 0x00, 0x01, b'a'];
            let mut value = vec![0x02, 0x01, 0x00, 0x00, 0x02, 0x03 << 2];
            value.extend(noprop::sample_bytes_vec(ctx, 1));
            VariantValue::from_encoded(metadata, value)
        }
    }
}

/// 指定したデータ型と行数の値の並びを生成する。
///
/// 整数は範囲の両端を、浮動小数点数は NaN・符号付きゼロ・無限大を、可変長の値は
/// 空と、統計情報に記録する上限 (64 バイト) の前後を、それぞれ意図的に混ぜる。
/// 浮動小数点数は、[`FLOAT_MODE_WEIGHTS`] の割合で片側に偏った値だけにする。
fn sample_values(ctx: &mut noprop::TestCaseContext, data_type: DataType, rows: usize) -> Values {
    let boundary = noprop::Ratio::one_nth(4);
    match data_type {
        DataType::Boolean => Values::Boolean((0..rows).map(|_| noprop::sample_bool(ctx)).collect()),
        DataType::Int32 => Values::Int32(
            (0..rows)
                .map(|_| {
                    noprop::sample_with_boundaries(
                        ctx,
                        &[i32::MIN, -1, 0, 1, i32::MAX],
                        boundary,
                        noprop::sample_i32,
                    )
                })
                .collect(),
        ),
        DataType::Int64 => Values::Int64(
            (0..rows)
                .map(|_| {
                    noprop::sample_with_boundaries(
                        ctx,
                        &[i64::MIN, -1, 0, 1, i64::MAX],
                        boundary,
                        noprop::sample_i64,
                    )
                })
                .collect(),
        ),
        DataType::Timestamp => Values::Timestamp(
            (0..rows)
                .map(|_| {
                    noprop::sample_with_boundaries(
                        ctx,
                        &[i64::MIN, -1, 0, 1, i64::MAX],
                        boundary,
                        noprop::sample_i64,
                    )
                })
                .collect(),
        ),
        DataType::Date => Values::Date(
            (0..rows)
                .map(|_| {
                    noprop::sample_with_boundaries(
                        ctx,
                        &[i32::MIN, -1, 0, 1, i32::MAX],
                        boundary,
                        noprop::sample_i32,
                    )
                })
                .collect(),
        ),
        DataType::Time => Values::Time(
            (0..rows)
                .map(|_| {
                    noprop::sample_with_boundaries(
                        ctx,
                        &[0, 1, 86_399_999_999, i64::MAX],
                        boundary,
                        noprop::sample_i64,
                    )
                })
                .collect(),
        ),
        DataType::Float32 => {
            let mode = noprop::sample_weighted_index(ctx, &FLOAT_MODE_WEIGHTS);
            Values::Float32(
                (0..rows)
                    .map(|_| match mode {
                        0 => noprop::sample_with_boundaries(
                            ctx,
                            &[f32::NAN, 0.0, -0.0, f32::INFINITY, f32::NEG_INFINITY],
                            boundary,
                            |ctx| f32::from_bits(noprop::sample_u32(ctx)),
                        ),
                        // 64 bit から 32 bit への変換は、NaN・ゼロの符号・無限大を保つ
                        1 => sample_one_sided_float(ctx, true) as f32,
                        _ => sample_one_sided_float(ctx, false) as f32,
                    })
                    .collect(),
            )
        }
        DataType::Float64 => {
            let mode = noprop::sample_weighted_index(ctx, &FLOAT_MODE_WEIGHTS);
            Values::Float64(
                (0..rows)
                    .map(|_| match mode {
                        0 => noprop::sample_with_boundaries(
                            ctx,
                            &[f64::NAN, 0.0, -0.0, f64::INFINITY, f64::NEG_INFINITY],
                            boundary,
                            |ctx| f64::from_bits(noprop::sample_u64(ctx)),
                        ),
                        1 => sample_one_sided_float(ctx, true),
                        _ => sample_one_sided_float(ctx, false),
                    })
                    .collect(),
            )
        }
        DataType::Binary => Values::Binary(
            (0..rows)
                .map(|_| {
                    let len =
                        noprop::sample_with_boundaries(ctx, &[0, 64, 65, 200], boundary, |ctx| {
                            noprop::sample_usize_in(ctx, 0..=20)
                        });
                    noprop::sample_bytes_vec(ctx, len)
                })
                .collect(),
        ),
        DataType::String => Values::String(
            (0..rows)
                .map(|_| {
                    let len = noprop::sample_with_boundaries(ctx, &[0, 30], boundary, |ctx| {
                        noprop::sample_usize_in(ctx, 0..=8)
                    });
                    noprop::sample_string(ctx, len)
                })
                .collect(),
        ),
        DataType::Variant => Values::Variant((0..rows).map(|_| sample_variant(ctx)).collect()),
    }
}

/// スキーマに合うバッチを生成する。
///
/// NULL を許容しないカラムには有効フラグを付けない。
pub(super) fn sample_batch(
    ctx: &mut noprop::TestCaseContext,
    fields: &[Field],
) -> noprop::TestResult<ColumnBatch> {
    let rows =
        noprop::sample_with_boundaries(ctx, &[0, 1, 8, 9, 64], noprop::Ratio::one_nth(4), |ctx| {
            noprop::sample_usize_in(ctx, 0..=64)
        });
    let mut columns = Vec::new();
    for field in fields {
        let column = Column::new(sample_values(ctx, field.data_type(), rows));
        if !field.is_nullable() {
            columns.push(column);
            continue;
        }
        let validity = match noprop::sample_weighted_index(ctx, &VALIDITY_WEIGHTS) {
            0 => None,
            1 => Some(vec![true; rows]),
            2 => Some(vec![false; rows]),
            _ => Some(
                (0..rows)
                    .map(|_| noprop::sample_ratio(ctx, noprop::Ratio::new(2, 3)))
                    .collect(),
            ),
        };
        columns.push(match validity {
            None => column,
            Some(validity) => column.with_validity(validity)?,
        });
    }
    Ok(ColumnBatch::new(columns)?)
}

/// 浮動小数点数の Column Chunk で、ゼロの符号を揃える規則が結果に現れるかどうかを返す。
///
/// 戻り値は (最小値のゼロが `-0.0` に揃えられる、最大値のゼロが `+0.0` に揃えられる) である。
/// 最小値がゼロで値の中に `-0.0` がない場合と、最大値がゼロで値の中に `+0.0` がない場合が
/// 該当する。この場合、規則を実装していなければ記録される値のビット列が変わる。
/// 浮動小数点数ではない Column Chunk は、どちらも `false` である。
fn zero_sign_normalized(cells: &[Option<Cell>]) -> (bool, bool) {
    // 32 bit から 64 bit への変換は、ゼロの符号と大小関係を保つ
    let values: Vec<f64> = cells
        .iter()
        .flatten()
        .filter_map(|cell| match cell {
            Cell::Float32(bits) => Some(f64::from(f32::from_bits(*bits))),
            Cell::Float64(bits) => Some(f64::from_bits(*bits)),
            _ => None,
        })
        .filter(|value| !value.is_nan())
        .collect();
    let has_positive_zero = values
        .iter()
        .any(|value| *value == 0.0 && value.is_sign_positive());
    let has_negative_zero = values
        .iter()
        .any(|value| *value == 0.0 && value.is_sign_negative());
    let has_zero = has_positive_zero || has_negative_zero;
    let min_is_zero = has_zero && values.iter().all(|value| *value >= 0.0);
    let max_is_zero = has_zero && values.iter().all(|value| *value <= 0.0);
    (
        min_is_zero && !has_negative_zero,
        max_is_zero && !has_positive_zero,
    )
}

/// Variant のカラムの `metadata` を、辞書エンコーディングにしたほうが PLAIN より小さく
/// なるかどうかを返す。
///
/// 実装とは別に、仕様の式から求める。辞書ページは異なる `metadata` を 1 回ずつ持ち、
/// Data Page は、ビット幅の 1 バイトと、同じ番号が続く区間ごとの RLE Run を持つ。
fn metadata_dictionary_is_smaller(cells: &[Option<Cell>]) -> bool {
    let metadata: Vec<&[u8]> = cells
        .iter()
        .flatten()
        .map(|cell| match cell {
            Cell::Variant { metadata, .. } => metadata.as_slice(),
            other => panic!("Variant のカラムに、Variant ではない値がある: {other:?}"),
        })
        .collect();
    let plain: usize = metadata.iter().map(|bytes| 4 + bytes.len()).sum();

    let mut entries: Vec<&[u8]> = Vec::new();
    for bytes in &metadata {
        if !entries.contains(bytes) {
            entries.push(bytes);
        }
    }
    let entries_len: usize = entries.iter().map(|bytes| 4 + bytes.len()).sum();
    // 最大の番号を表せるビット幅 (1 以上) を、バイト単位に切り上げる
    let max_index = entries.len().saturating_sub(1) as u32;
    let value_len = (max_index.bit_width().max(1) as usize).div_ceil(8);
    let mut indices_len = 1;
    for run in metadata.chunk_by(|left, right| left == right) {
        // ヘッダーは「繰り返し回数 << 1」の可変長整数である
        let header = (run.len() as u64) << 1;
        let header_len = header.bit_width().max(1).div_ceil(7) as usize;
        indices_len += header_len + value_len;
    }
    entries_len + indices_len < plain
}

/// 逐次回収した出力が、追加した行をそのまま含む正しい Parquet ファイルになる。
///
/// - 回収したバイト列を連結したものを公式の Reader が読め、値・NULL・行の順序・
///   ローグループの区切りが追加した内容と一致する
/// - 回収のタイミングを変えても、出力のバイト列は変わらない
/// - バッチを借用して追加しても、所有権ごと渡して追加しても、出力のバイト列は変わらない
/// - 回収したバイト数が、エンコーダーの報告するオフセットと常に一致する
/// - ローグループごとの統計情報 (NULL の個数と Min / Max) が、そのローグループの値と一致する
/// - 辞書ページを持つのは、Variant の `metadata` を辞書にしたほうが小さくなる Column Chunk だけである
#[test]
fn prop_streamed_output_roundtrips_through_official_reader() -> noprop::TestResult {
    let seed = noprop::seed_from_env_or_time("AKE_PBT_SEED")?;
    let mut runner = noprop::Runner::new(seed);

    // 以下の計数は、対象の領域に実際に到達して検証できたことを確かめるためのものである
    let empty_files = Counter::new(0usize);
    let multi_row_group_files = Counter::new(0usize);
    let mid_stream_drains = Counter::new(0usize);
    let mixed_null_chunks = Counter::new(0usize);
    let all_null_chunks = Counter::new(0usize);
    let all_valid_nullable_chunks = Counter::new(0usize);
    let checked_min_max = Counter::new(0usize);
    let absent_min_max = Counter::new(0usize);
    let normalized_zero_min_chunks = Counter::new(0usize);
    let normalized_zero_max_chunks = Counter::new(0usize);
    let zstd_files = Counter::new(0usize);
    let uncompressed_files = Counter::new(0usize);
    let many_column_files = Counter::new(0usize);
    let variant_chunks = Counter::new(0usize);
    let dictionary_chunks = Counter::new(0usize);
    let plain_variant_chunks = Counter::new(0usize);
    let timestamp_chunks = Counter::new(0usize);
    let date_chunks = Counter::new(0usize);
    let time_chunks = Counter::new(0usize);

    runner.run(256, |ctx| {
        // カラム数 16 は、Footer のリストの長さが 1 バイトに収まらなくなる境界を越える
        let column_count =
            noprop::sample_with_boundaries(ctx, &[1, 16], noprop::Ratio::one_nth(5), |ctx| {
                noprop::sample_usize_in(ctx, 1..=5)
            });
        let fields: Vec<Field> = (0..column_count)
            .map(|index| sample_field(ctx, index))
            .collect();
        let options = EncoderOptions {
            statistics: noprop::sample_ratio(ctx, noprop::Ratio::new(3, 4)),
            compression: noprop::sample_choice(
                ctx,
                &[Compression::Zstd, Compression::Uncompressed],
            ),
            ..EncoderOptions::default()
        };
        // 逐次回収する借用版と、最後にまとめて回収する所有版
        let mut encoder = ParquetEncoder::new(Schema::new(fields.clone())?, options);
        let mut reference = ParquetEncoder::new(Schema::new(fields.clone())?, options);

        let mut file = Vec::new();
        let mut expected: Vec<Vec<Vec<Option<Cell>>>> = Vec::new();
        let mut pending: Vec<Vec<Option<Cell>>> = vec![Vec::new(); column_count];
        let mut drained_after_row_group = false;

        let steps =
            noprop::sample_with_boundaries(ctx, &[0, 1, 24], noprop::Ratio::one_nth(5), |ctx| {
                noprop::sample_usize_in(ctx, 0..=24)
            });
        for _ in 0..steps {
            match noprop::sample_weighted_index(ctx, &OPERATION_WEIGHTS) {
                0 => {
                    let batch = sample_batch(ctx, &fields)?;
                    for (cells, column) in pending.iter_mut().zip(batch.columns()) {
                        cells.extend(parquet_reader::cells(column));
                    }
                    encoder.append_batch(&batch)?;
                    // 所有権ごと渡す経路でも、同じ内容のバイト列になることを確かめる
                    reference.append_batch_owned(batch.clone())?;
                }
                1 => {
                    encoder.flush_row_group()?;
                    reference.flush_row_group()?;
                    if !pending[0].is_empty() {
                        expected.push(std::mem::replace(
                            &mut pending,
                            vec![Vec::new(); column_count],
                        ));
                    }
                }
                _ => {
                    assert_eq!(encoder.bytes_drained(), file.len() as u64);
                    let bytes = encoder.drain();
                    if !bytes.is_empty() && !expected.is_empty() {
                        drained_after_row_group = true;
                    }
                    file.extend(bytes);
                    assert_eq!(encoder.bytes_drained(), encoder.bytes_written());
                }
            }
            assert_eq!(encoder.buffered_rows(), pending[0].len());
            assert_eq!(encoder.num_row_groups(), expected.len());
        }
        encoder.finish()?;
        reference.finish()?;
        if !pending[0].is_empty() {
            expected.push(pending);
        }
        file.extend(encoder.drain());
        assert!(
            encoder.drain().is_empty(),
            "回収済みのバイト列が再び返された"
        );
        assert_eq!(file.len() as u64, encoder.bytes_written());
        assert_eq!(
            file,
            reference.drain(),
            "借用版と所有版、または回収のタイミングで出力が変わった"
        );

        let parquet = parquet_reader::read(file)?;
        let names: Vec<&str> = fields.iter().map(Field::name).collect();
        assert_eq!(parquet.column_names, names);
        let nullable: Vec<bool> = fields.iter().map(Field::is_nullable).collect();
        assert_eq!(parquet.nullable, nullable);
        let total_rows: usize = expected.iter().map(|row_group| row_group[0].len()).sum();
        assert_eq!(parquet.num_rows, total_rows as u64);
        assert_eq!(parquet.row_groups.len(), expected.len());

        for (row_group, expected_columns) in parquet.row_groups.iter().zip(&expected) {
            for ((chunk, cells), field) in row_group.iter().zip(expected_columns).zip(&fields) {
                assert_eq!(&chunk.cells, cells, "値が一致しない: {}", field.name());
                assert_eq!(chunk.data_pages, 1);
                assert_eq!(chunk.zstd, options.compression == Compression::Zstd);

                if field.data_type() == DataType::Variant && cells.iter().any(Option::is_some) {
                    variant_chunks.set(variant_chunks.get() + 1);
                }
                // 辞書ページを持つのは、Variant の metadata を辞書にしたほうが小さくなる場合だけである
                let dictionary =
                    field.data_type() == DataType::Variant && metadata_dictionary_is_smaller(cells);
                assert_eq!(
                    chunk.dictionary,
                    dictionary,
                    "辞書ページの有無が想定と違う: {}",
                    field.name()
                );
                if dictionary {
                    dictionary_chunks.set(dictionary_chunks.get() + 1);
                } else if field.data_type() == DataType::Variant
                    && cells.iter().any(Option::is_some)
                {
                    plain_variant_chunks.set(plain_variant_chunks.get() + 1);
                }
                if field.data_type() == DataType::Timestamp && cells.iter().any(Option::is_some) {
                    timestamp_chunks.set(timestamp_chunks.get() + 1);
                }
                if field.data_type() == DataType::Date && cells.iter().any(Option::is_some) {
                    date_chunks.set(date_chunks.get() + 1);
                }
                if field.data_type() == DataType::Time && cells.iter().any(Option::is_some) {
                    time_chunks.set(time_chunks.get() + 1);
                }
                let nulls = cells.iter().filter(|cell| cell.is_none()).count();
                if field.is_nullable() {
                    if nulls == cells.len() {
                        all_null_chunks.set(all_null_chunks.get() + 1);
                    } else if nulls == 0 {
                        all_valid_nullable_chunks.set(all_valid_nullable_chunks.get() + 1);
                    } else {
                        mixed_null_chunks.set(mixed_null_chunks.get() + 1);
                    }
                }

                let Some(statistics) = &chunk.statistics else {
                    assert!(!options.statistics, "統計情報が記録されていない");
                    continue;
                };
                assert!(options.statistics, "無効にした統計情報が記録されている");
                assert_eq!(statistics.null_count, Some(nulls as u64));
                let expected_min_max = parquet_reader::expected_min_max(cells);
                assert_eq!(
                    statistics.min_max,
                    expected_min_max,
                    "Min / Max が一致しない: {}",
                    field.name()
                );
                if expected_min_max.is_some() {
                    checked_min_max.set(checked_min_max.get() + 1);
                } else {
                    absent_min_max.set(absent_min_max.get() + 1);
                }
                let (normalized_min, normalized_max) = zero_sign_normalized(cells);
                if normalized_min {
                    normalized_zero_min_chunks.set(normalized_zero_min_chunks.get() + 1);
                }
                if normalized_max {
                    normalized_zero_max_chunks.set(normalized_zero_max_chunks.get() + 1);
                }
            }
        }

        if expected.is_empty() {
            empty_files.set(empty_files.get() + 1);
        }
        if expected.len() >= 2 {
            multi_row_group_files.set(multi_row_group_files.get() + 1);
        }
        if drained_after_row_group {
            mid_stream_drains.set(mid_stream_drains.get() + 1);
        }
        if column_count >= 16 {
            many_column_files.set(many_column_files.get() + 1);
        }
        match options.compression {
            Compression::Zstd => zstd_files.set(zstd_files.get() + 1),
            Compression::Uncompressed => uncompressed_files.set(uncompressed_files.get() + 1),
        }
        Ok(())
    })?;

    // 見逃す確率の見積もり (256 ケース):
    // - 空のファイル: 操作 0 回が 1/15 以上で現れる。見逃しは (14/15)^256 ≈ 2e-8
    // - カラム数 16: 1/10 で現れる。見逃しは (9/10)^256 ≈ 2e-12
    // - ゼロの符号を揃えた Column Chunk: 片側に偏った値だけのカラムが、統計情報を記録する
    //   ローグループに単独で入ったときに現れる。8 つのシードで計測したところ、最小値・最大値
    //   ともに 256 ケース中 15 ケース以上 (1 ケースあたり 1/18 以上) で現れた。
    //   見逃しは (17/18)^256 ≈ 4e-7 以下
    // - それ以外は 1 ケースあたり 1/4 以上で現れるため、見逃しは (3/4)^256 ≈ 1e-32 以下
    for (name, count) in [
        ("ローグループのないファイル", &empty_files),
        (
            "metadata を辞書にした Variant の Column Chunk",
            &dictionary_chunks,
        ),
        (
            "metadata を PLAIN で書いた Variant の Column Chunk",
            &plain_variant_chunks,
        ),
        ("複数のローグループを持つファイル", &multi_row_group_files),
        ("ローグループの合間の回収", &mid_stream_drains),
        ("値と NULL が混在する Column Chunk", &mixed_null_chunks),
        ("すべて NULL の Column Chunk", &all_null_chunks),
        (
            "NULL を許容するが NULL のない Column Chunk",
            &all_valid_nullable_chunks,
        ),
        ("Min / Max の検証", &checked_min_max),
        ("Min / Max が記録されないことの検証", &absent_min_max),
        (
            "最小値のゼロを -0.0 に揃えた Column Chunk",
            &normalized_zero_min_chunks,
        ),
        (
            "最大値のゼロを +0.0 に揃えた Column Chunk",
            &normalized_zero_max_chunks,
        ),
        ("Zstandard で圧縮したファイル", &zstd_files),
        ("圧縮しないファイル", &uncompressed_files),
        ("カラム数 16 のファイル", &many_column_files),
        ("値を持つ Variant のカラム", &variant_chunks),
        ("値を持つ時刻のカラム", &timestamp_chunks),
        ("値を持つ日付のカラム", &date_chunks),
        ("値を持つ時刻型のカラム", &time_chunks),
    ] {
        assert!(count.get() > 0, "{name}に一度も到達していない\n{runner}");
    }
    Ok(())
}
