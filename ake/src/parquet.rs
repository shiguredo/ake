//! Sans I/O な Streaming Parquet Encoder。
//!
//! カラム単位のバッチを受け取り、Apache Parquet のバイト列を先頭から順に生成する。
//! ファイル操作などの I/O は一切行わず、生成したバイト列は [`encoder::ParquetEncoder::drain`]
//! で呼び出し側が回収して任意のストレージへ書き込む。
//!
//! ローグループを確定するたびにバイト列を回収できるため、ファイル全体をメモリ上に
//! 保持する必要がない。回収済みのデータ本体はエンコーダーから解放され、Footer の生成に
//! 必要なメタデータだけが保持される。
//!
//! エンジンがセグメントを書くために使う。Parquet のエンコードは自前で実装しており、
//! Zstandard の圧縮と伸長にだけ `shiguredo_zstd` を使う。
//!
//! [`reader::ParquetReader`] は、このエンコーダーが書いたファイルを読み戻す。小さなファイルを
//! まとめて書き直すためのものであり、任意の Parquet ファイルを読む汎用の Reader ではない。
//!
//! # 対応範囲
//!
//! - データ型: BOOLEAN / INT32 / INT64 / FLOAT / DOUBLE / BYTE_ARRAY / STRING / TIMESTAMP /
//!   DATE / TIME / VARIANT
//!   - TIMESTAMP は、UTC に正規化したマイクロ秒を INT64 として書く
//!   - DATE は、1970-01-01 からの日数を INT32 として書く
//!   - TIME は、真夜中からのマイクロ秒を UTC に正規化せず INT64 として書く
//! - フラットなスキーマ。カラムごとに NULL を許容するか (OPTIONAL / REQUIRED) を指定できる
//!   - VARIANT のカラムだけは、`metadata` と `value` を持つグループとして書く
//!   - [`schema::Field::with_variant_shredding`] を指定すると、トップレベルのオブジェクトの
//!     フィールドを `typed_value` へ切り出す (Shredding)。
//!     根拠: Apache Parquet Format の VariantShredding.md
//!   - [`variant::encode`] は、値の木から VARIANT のカラムへ渡すバイト列を作る。
//!     Shredding するカラムへは [`variant::encode_shredded`] を使う
//! - エンコーディング: PLAIN
//! - 圧縮: Zstandard (既定) / なし
//! - ローグループ単位のカラム統計情報 (NULL の個数と Min / Max)
//!
//! # 例
//!
//! ```
//! use ake::parquet::column::{Column, ColumnBatch};
//! use ake::parquet::encoder::{EncoderOptions, ParquetEncoder};
//! use ake::parquet::schema::{DataType, Field, Schema};
//!
//! let schema = Schema::new(vec![
//!     Field::new("sequence", DataType::Int64),
//!     Field::new("clock_drift", DataType::Float64),
//! ])?;
//! let mut encoder = ParquetEncoder::new(schema, EncoderOptions::default());
//!
//! // 呼び出し側のストレージに見立てたバイト列
//! let mut storage = Vec::new();
//!
//! let batch = ColumnBatch::new(vec![
//!     Column::int64(vec![1, 2, 3]),
//!     Column::float64(vec![0.1, 0.2, 0.3]),
//! ])?;
//! encoder.append_batch(&batch)?;
//!
//! // ローグループを確定し、生成されたバイト列を回収する
//! encoder.flush_row_group()?;
//! storage.extend(encoder.drain());
//!
//! // Footer を生成し、残りのバイト列を回収する
//! encoder.finish()?;
//! storage.extend(encoder.drain());
//!
//! assert_eq!(&storage[..4], b"PAR1");
//! assert_eq!(&storage[storage.len() - 4..], b"PAR1");
//! assert_eq!(storage.len() as u64, encoder.bytes_written());
//! # Ok::<(), ake::parquet::error::Error>(())
//! ```

use alloc::vec::Vec;
use core::ops::Range;

pub mod column;
pub mod compression;
mod dictionary;
pub mod encoder;
pub mod error;
mod format;
mod levels;
mod plain;
mod push;
pub mod reader;
pub mod schema;
mod statistics;
mod thrift;
pub mod variant;
mod varint;

/// Parquet の Footer メタデータに書かれた field ID を変換する。
///
/// `metadata` は Ake が書いた Footer のメタデータだけを含む。返したメタデータの後ろに
/// 新しいバイト数と Magic Bytes を付けて元の Footer と置き換える。ページは移動しない。
///
/// `from_ids` と `to_ids` は空でない同じ長さの配列とし、同じ位置の ID を対応付ける。
/// それぞれに正の一意な非予約 ID を指定する。列の追加前に書いたファイルにはない ID を
/// 含んでもよい。行リネージの予約列は変換せず、他の列にはすべて変換先が必要である。
///
/// 対応表がこの条件に合わない場合、トップレベルの列に ID がない場合、または Footer が
/// 壊れているか Ake が対応していない形式の場合はエラーを返す。
pub fn rewrite_footer_field_ids(
    metadata: &[u8],
    from_ids: &[i32],
    to_ids: &[i32],
) -> Result<Vec<u8>, error::Error> {
    let (rewritten, _) = format::rewrite_field_ids(metadata, from_ids, to_ids)?;
    Ok(rewritten)
}

/// push で送信する Parquet のデータ本体と Footer の組み立て方。
pub struct PushFileLayout {
    /// 先頭の Magic Bytes と残すページ。元ファイルの半開区間をこの順に連結する。
    pub ranges: Vec<Range<u64>>,
    /// 連結したデータの後に置く Footer メタデータ。長さと Magic Bytes は含めない。
    pub metadata: Vec<u8>,
}

/// Ake が書いた Parquet を別の Iceberg テーブルに新規追加するための変換を計画する。
///
/// `data_end` は元ファイルの Footer メタデータの開始位置である。他の引数と対応表の
/// 条件は [`rewrite_footer_field_ids`] と同じ。変換が不要な場合は `None` を返す。
/// 実体化した行リネージは列 ID が同じ場合も取り除き、追加先で継承させる。
///
/// ID の変換に失敗した場合に加え、予約列が Ake の末尾 2 列と一致しない場合や、
/// 行リネージの有無を問わずページの配置とサイズが不正な場合にもエラーを返す。
pub fn plan_push_file(
    metadata: &[u8],
    data_end: u64,
    from_ids: &[i32],
    to_ids: &[i32],
) -> Result<Option<PushFileLayout>, error::Error> {
    if data_end < format::MAGIC.len() as u64 || i64::try_from(data_end).is_err() {
        return Err(error::Error::InvalidFile {
            reason: "invalid footer offset",
        });
    }
    let (rewritten, has_lineage) = format::rewrite_field_ids(metadata, from_ids, to_ids)?;
    if has_lineage {
        return push::without_row_lineage(&rewritten, data_end).map(Some);
    }
    push::validate_push_layout(&rewritten, data_end)?;
    if rewritten == metadata {
        return Ok(None);
    }
    Ok(Some(PushFileLayout {
        ranges: core::iter::once(0..data_end).collect(),
        metadata: rewritten,
    }))
}
