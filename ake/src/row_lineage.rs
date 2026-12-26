//! Iceberg v3 の行リネージ (row lineage) で使う予約カラム。

use crate::parquet::schema::{DataType, Field};

/// 行ごとの一意な ID を持つカラムの名前。
pub(crate) const ROW_ID: &str = "_row_id";
/// 行を最後に更新したシーケンス番号を持つカラムの名前。
pub(crate) const LAST_UPDATED_SEQUENCE_NUMBER: &str = "_last_updated_sequence_number";

/// `_row_id` の予約 field ID。
pub(crate) const ROW_ID_FIELD_ID: i32 = 2_147_483_540;
/// `_last_updated_sequence_number` の予約 field ID。
pub(crate) const LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID: i32 = 2_147_483_539;

/// 行リネージの予約カラムを、出力スキーマの末尾へ追加する。
pub(crate) fn fields() -> [Field; 2] {
    [
        Field::nullable(ROW_ID, DataType::Int64).with_field_id(ROW_ID_FIELD_ID),
        Field::nullable(LAST_UPDATED_SEQUENCE_NUMBER, DataType::Int64)
            .with_field_id(LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID),
    ]
}

/// 行リネージの予約カラムかどうかを返す。
pub(crate) fn is_field(field: &Field) -> bool {
    field.name() == ROW_ID || field.name() == LAST_UPDATED_SEQUENCE_NUMBER
}
