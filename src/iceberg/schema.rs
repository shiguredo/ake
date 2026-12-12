//! Parquet のカラム定義から、Iceberg v3 のスキーマと partition spec を組み立てる。
//!
//! 根拠: Apache Iceberg Table Spec の "Schemas and Data Types" 節と "Partitioning" 節。
//! バージョン 3 のテーブルだけを扱い、カラムの並び順をそのまま field ID にする。
//! Ake はカラムを末尾に追加するだけなので、既存のカラムの field ID は変わらない。
//! パーティション用のカラムの field ID は固定し、カラムの追加で変わらないようにする。
//! スキーマの内容が変わると schema ID も変わる。仕様はバージョン付きだが、将来変更される
//! 可能性はある。
//!
//! パーティションは、受け付けた時刻の開始位置を持つ `_ake_partition_start` の時間 transform
//! (`year`、`month`、`hour`、`day`) か、ユーザーの Int64 カラムの identity transform である。
//! ユーザーのカラムの後ろに、パーティション用のカラムを 1 つ足す。identity transform でも
//! このカラムは残す。データファイルの形をパーティションの種類によらず同じにするためである。

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use nojson::{JsonParseError, RawJsonValue};

use crate::parquet::schema::{DataType, Field, Schema};

/// パーティションを表すカラムの名前。Parquet の Footer と同じ名前を使う。
pub(crate) const PARTITION_COLUMN_NAME: &str = "_ake_partition_start";

/// パーティション自体の field ID。partition spec の field ID と揃える。
pub(crate) const PARTITION_FIELD_ID: i32 = 1000;

/// パーティション用のカラムの field ID。
///
/// カラムを追加しても変わらないよう、ユーザーのカラムと重ならない大きな値にする。
pub(crate) const PARTITION_COLUMN_ID: i32 = 1_000_000;

/// パーティションの transform。
///
/// Ake は受け付けた時刻の開始位置をパーティションのソースにする時間 transform と、
/// ユーザーの Int64 カラムの値をそのまま使う identity transform を使う。
/// 任意幅のパーティションは Iceberg の仕様で表せないため使わない。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionTransform {
    /// 1970 年からの年数。
    Year,
    /// 1970-01 からの月数。
    Month,
    /// 1 時間ごとのパーティション。
    Hour,
    /// 1 日ごとのパーティション。
    Day,
    /// ソースの値をそのまま使うパーティション。
    Identity,
}

impl PartitionTransform {
    /// 設定や境界で使う名前を返す。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Year => "year",
            Self::Month => "month",
            Self::Hour => "hour",
            Self::Day => "day",
            Self::Identity => "identity",
        }
    }

    /// 名前から transform を返す。未対応の名前は `None`。
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "year" => Some(Self::Year),
            "month" => Some(Self::Month),
            "hour" => Some(Self::Hour),
            "day" => Some(Self::Day),
            "identity" => Some(Self::Identity),
            _ => None,
        }
    }

    /// identity transform かどうかを返す。
    pub fn is_identity(self) -> bool {
        matches!(self, Self::Identity)
    }

    /// パーティションの開始時刻 (エポックミリ秒) から、Iceberg の partition 値を返す。
    ///
    /// identity transform は時刻を使わないため `None` を返す。
    pub fn time_value(self, partition_start_ms: i64) -> Option<i64> {
        let day = partition_start_ms.div_euclid(86_400_000);
        Some(match self {
            Self::Hour => partition_start_ms.div_euclid(3_600_000),
            Self::Day => day,
            Self::Month => {
                let (year, month) = civil_year_month(day);
                (year - 1970) * 12 + (month - 1)
            }
            Self::Year => civil_year_month(day).0 - 1970,
            Self::Identity => return None,
        })
    }
}

/// Iceberg の partition spec の、Ake が使う 1 フィールド分。
///
/// ソースはユーザーのカラムの field ID か、時間 transform の合成 timestamp カラムの
/// field ID である。パーティションのフィールド名は、identity transform ではソースの
/// カラム名、時間 transform では合成カラムの名前を使う。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    /// ソースの field ID。
    pub source_id: i32,
    /// 変換。
    pub transform: PartitionTransform,
    /// partition spec に書くフィールド名。
    pub name: String,
}

impl PartitionSpec {
    /// 受け付けた時刻の開始位置を使う時間 transform の spec を作る。
    pub fn time(transform: PartitionTransform) -> Self {
        Self {
            source_id: PARTITION_COLUMN_ID,
            transform,
            name: PARTITION_COLUMN_NAME.to_string(),
        }
    }

    /// ユーザーのカラムの Int64 値を使う identity transform の spec を作る。
    pub fn identity(source_id: i32, name: &str) -> Self {
        Self {
            source_id,
            transform: PartitionTransform::Identity,
            name: name.to_string(),
        }
    }

    /// identity transform の spec かどうかを返す。
    pub fn is_identity(&self) -> bool {
        self.transform.is_identity()
    }
}

/// 1970-01-01 からの日数から、暦の年と月を返す。
///
/// うるう年を扱うため、固定のミリ秒では年・月を求められない。Howard Hinnant の
/// civil_from_days と同じ計算で、負の日数 (1970 年より前) も扱う。
fn civil_year_month(days: i64) -> (i64, i64) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let year_of_era = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let month_prime = (5 * doy + 2) / 153;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    };
    let year = if month <= 2 {
        year_of_era + 1
    } else {
        year_of_era
    };
    (year, month)
}

/// Iceberg のデータ型の名前を返す。
fn iceberg_type_name(data_type: DataType) -> &'static str {
    match data_type {
        DataType::Boolean => "boolean",
        DataType::Int32 => "int",
        DataType::Int64 => "long",
        DataType::Float32 => "float",
        DataType::Float64 => "double",
        DataType::Binary => "binary",
        DataType::String => "string",
        DataType::Timestamp => "timestamptz",
        DataType::Variant => "variant",
    }
}

/// Iceberg のデータ型の名前を、Parquet のカラムの型に戻す。
fn parquet_data_type(name: &str) -> Option<DataType> {
    match name {
        "boolean" => Some(DataType::Boolean),
        "int" => Some(DataType::Int32),
        "long" => Some(DataType::Int64),
        "float" => Some(DataType::Float32),
        "double" => Some(DataType::Float64),
        "binary" => Some(DataType::Binary),
        "string" => Some(DataType::String),
        "timestamptz" => Some(DataType::Timestamp),
        "variant" => Some(DataType::Variant),
        _ => None,
    }
}

/// スキーマの内容から、テーブル内で一意な schema ID を作る。
///
/// 同じスキーマからは同じ ID を作る。カラムを追加すると ID が変わるため、過去の版の
/// metadata.json と混ざらない。ハッシュを使うため、ID の順序に意味はない。
pub(crate) fn schema_id(fields: &[Field]) -> i32 {
    fn mix(mut hash: u32, bytes: &[u8]) -> u32 {
        for byte in bytes {
            hash ^= u32::from(*byte);
            hash = hash.wrapping_mul(0x0100_0193);
        }
        hash
    }
    let mut hash: u32 = 0x811c_9dc5;
    for field in fields {
        hash = mix(hash, field.name().as_bytes());
        hash = mix(hash, iceberg_type_name(field.data_type()).as_bytes());
        hash = mix(hash, &[u8::from(field.is_nullable())]);
    }
    hash = mix(hash, PARTITION_COLUMN_NAME.as_bytes());
    // 0 は未設定と区別しにくいため使わない
    let id = (hash & 0x7fff_ffff) as i32;
    if id == 0 { 1 } else { id }
}

/// ユーザーのカラム定義と、パーティション用のカラムを並べた Iceberg のスキーマを作る。
pub(crate) fn schema_json(fields: &[Field]) -> String {
    let schema_id = schema_id(fields);
    nojson::json(|f| {
        f.object(|o| {
            o.member("type", "struct")?;
            o.member("schema-id", schema_id)?;
            o.member(
                "fields",
                nojson::array(|a| {
                    for (index, field) in fields.iter().enumerate() {
                        a.element(nojson::object(|f| {
                            f.member("id", index + 1)?;
                            f.member("name", field.name())?;
                            f.member("required", !field.is_nullable())?;
                            f.member("type", iceberg_type_name(field.data_type()))
                        }))?;
                    }
                    a.element(nojson::object(|f| {
                        f.member("id", PARTITION_COLUMN_ID)?;
                        f.member("name", PARTITION_COLUMN_NAME)?;
                        f.member("required", false)?;
                        f.member("type", "timestamptz")
                    }))
                }),
            )
        })
    })
    .to_string()
}

/// manifest と metadata.json に書く、partition spec の fields 配列を作る。
pub(crate) fn partition_fields_json(partition: &PartitionSpec) -> String {
    nojson::json(|f| {
        f.array(|a| {
            a.element(nojson::object(|o| {
                o.member("source-id", partition.source_id)?;
                o.member("field-id", PARTITION_FIELD_ID)?;
                o.member("name", partition.name.as_str())?;
                o.member("transform", partition.transform.as_str())
            }))
        })
    })
    .to_string()
}

/// Parquet の field ID とカラム名の対応表を作る。
///
/// Iceberg の `schema.name-mapping.default` プロパティに JSON 文字列として入れる。
/// Parquet の field ID が正しくても、名前で読む実装との互換性のために入れておく。
pub(crate) fn name_mapping_json(fields: &[Field]) -> String {
    nojson::json(|f| {
        f.array(|a| {
            for (index, field) in fields.iter().enumerate() {
                a.element(nojson::object(|o| {
                    o.member("field-id", index + 1)?;
                    o.member("names", nojson::array(|names| names.element(field.name())))
                }))?;
            }
            a.element(nojson::object(|o| {
                o.member("field-id", PARTITION_COLUMN_ID)?;
                o.member(
                    "names",
                    nojson::array(|names| names.element(PARTITION_COLUMN_NAME)),
                )
            }))
        })
    })
    .to_string()
}

/// JSON の値の並びから、ユーザーのカラム定義を読み取る。
///
/// 最後のパーティション用カラムは除いて返す。field ID は 1 から順に並んでいることを確かめる。
pub(crate) fn parse_fields(fields: RawJsonValue<'_, '_>) -> Result<Vec<Field>, String> {
    let entries: Vec<RawJsonValue<'_, '_>> = fields
        .to_array()
        .map_err(|error| format!("invalid iceberg schema: {error}"))?
        .collect();
    // 最後の 1 つは、Ake が付けるパーティション用のカラムである
    let (partition, user_fields) = entries
        .split_last()
        .ok_or("invalid iceberg schema: fields are empty")?;
    let partition_name: String = required(*partition, "name")?;
    let partition_type: String = required(*partition, "type")?;
    let partition_required: bool = required(*partition, "required")?;
    if partition_name != PARTITION_COLUMN_NAME
        || partition_type != "timestamptz"
        || partition_required
    {
        return Err(String::from(
            "invalid iceberg schema: the last field is not the Ake partition column",
        ));
    }
    let partition_id: i64 = required(*partition, "id")?;
    if partition_id != i64::from(PARTITION_COLUMN_ID) {
        return Err(format!(
            "invalid iceberg schema: the partition column has an unexpected field id: actual={partition_id}"
        ));
    }
    let mut result = Vec::new();
    for (index, entry) in user_fields.iter().enumerate() {
        let id: i64 = required(*entry, "id")?;
        if id != i64::try_from(index + 1).map_err(text_error)? {
            return Err(format!(
                "invalid iceberg schema: field ids must be sequential, index={}, actual={id}",
                index + 1
            ));
        }
        let name: String = required(*entry, "name")?;
        let required_flag: bool = required(*entry, "required")?;
        let type_name: String = required(*entry, "type")?;
        let data_type = parquet_data_type(&type_name)
            .ok_or_else(|| format!("unsupported iceberg column type: type={type_name}"))?;
        result.push(if required_flag {
            Field::new(name, data_type)
        } else {
            Field::nullable(name, data_type)
        });
    }
    // カラム名の重複と空文字列は、スキーマの組み立てで拒否する
    let schema = Schema::new(result).map_err(text_error)?;
    Ok(schema.fields().to_vec())
}

/// JSON の値から必須の項目を読む。
fn required<'text, 'raw, Value>(
    value: RawJsonValue<'text, 'raw>,
    key: &str,
) -> Result<Value, String>
where
    Value: TryFrom<RawJsonValue<'text, 'raw>, Error = JsonParseError>,
{
    let member = value
        .to_member(key)
        .map_err(|error| format!("invalid iceberg schema: {error}"))?;
    member
        .required()
        .and_then(Value::try_from)
        .map_err(|error| format!("invalid iceberg schema: {error}"))
}

/// エラーを文字列にする。
fn text_error(error: impl core::fmt::Display) -> String {
    error.to_string()
}

#[cfg(test)]
mod tests {
    use super::{
        PARTITION_COLUMN_ID, PARTITION_COLUMN_NAME, PartitionSpec, PartitionTransform,
        name_mapping_json, parse_fields, partition_fields_json, schema_id, schema_json,
    };
    use crate::parquet::schema::{DataType, Field};
    use alloc::format;
    use alloc::vec;
    use alloc::vec::Vec;
    use nojson::RawJson;

    fn user_fields() -> Vec<Field> {
        vec![
            Field::new("id", DataType::Int32),
            Field::nullable("label", DataType::String),
        ]
    }

    /// ユーザーのカラムの後ろに、パーティション用のカラムを足す。
    #[test]
    fn schema_json_appends_the_partition_column() {
        let schema = schema_json(&user_fields());
        assert_eq!(
            schema,
            format!(
                "{{\"type\":\"struct\",\"schema-id\":{},\"fields\":[{{\"id\":1,\"name\":\"id\",\"required\":true,\"type\":\"int\"}},{{\"id\":2,\"name\":\"label\",\"required\":false,\"type\":\"string\"}},{{\"id\":{PARTITION_COLUMN_ID},\"name\":\"_ake_partition_start\",\"required\":false,\"type\":\"timestamptz\"}}]}}",
                schema_id(&user_fields())
            )
        );
    }

    /// スキーマの内容が変わると schema ID も変わる。
    #[test]
    fn schema_id_changes_when_a_column_is_added() {
        let base = user_fields();
        let mut extended = base.clone();
        extended.push(Field::new("extra", DataType::Int32));
        assert_eq!(schema_id(&base), schema_id(&user_fields()));
        assert_ne!(schema_id(&base), schema_id(&extended));
    }

    /// パーティションの field ID と変換は固定である。
    #[test]
    fn partition_fields_use_standard_transform() {
        assert_eq!(
            partition_fields_json(&PartitionSpec::time(PartitionTransform::Hour)),
            format!(
                "[{{\"source-id\":{PARTITION_COLUMN_ID},\"field-id\":1000,\"name\":\"_ake_partition_start\",\"transform\":\"hour\"}}]"
            )
        );
        assert_eq!(
            partition_fields_json(&PartitionSpec::time(PartitionTransform::Day)),
            format!(
                "[{{\"source-id\":{PARTITION_COLUMN_ID},\"field-id\":1000,\"name\":\"_ake_partition_start\",\"transform\":\"day\"}}]"
            )
        );
        assert_eq!(
            partition_fields_json(&PartitionSpec::time(PartitionTransform::Month)),
            format!(
                "[{{\"source-id\":{PARTITION_COLUMN_ID},\"field-id\":1000,\"name\":\"_ake_partition_start\",\"transform\":\"month\"}}]"
            )
        );
        assert_eq!(
            partition_fields_json(&PartitionSpec::time(PartitionTransform::Year)),
            format!(
                "[{{\"source-id\":{PARTITION_COLUMN_ID},\"field-id\":1000,\"name\":\"_ake_partition_start\",\"transform\":\"year\"}}]"
            )
        );
    }

    /// identity transform の partition spec は、ソースのカラムの field ID と名前を使う。
    #[test]
    fn identity_partition_fields_use_the_source_column() {
        assert_eq!(
            partition_fields_json(&PartitionSpec::identity(2, "kind")),
            "[{\"source-id\":2,\"field-id\":1000,\"name\":\"kind\",\"transform\":\"identity\"}]"
        );
        assert!(PartitionSpec::identity(2, "kind").is_identity());
        assert!(!PartitionSpec::time(PartitionTransform::Day).is_identity());
    }

    /// 時間 transform の partition 値は、Iceberg の仕様どおりの単位になる。
    #[test]
    fn partition_values_follow_iceberg_time_transforms() {
        // 1970-01-01T00:00:00Z
        assert_eq!(PartitionTransform::Hour.time_value(0), Some(0));
        assert_eq!(PartitionTransform::Day.time_value(0), Some(0));
        assert_eq!(PartitionTransform::Month.time_value(0), Some(0));
        assert_eq!(PartitionTransform::Year.time_value(0), Some(0));
        // 1970-02-01T00:00:00Z (31 日)
        let february = 31 * 86_400_000;
        assert_eq!(PartitionTransform::Hour.time_value(february), Some(744));
        assert_eq!(PartitionTransform::Day.time_value(february), Some(31));
        assert_eq!(PartitionTransform::Month.time_value(february), Some(1));
        // 1971-01-01T00:00:00Z (365 日)
        let year_1971 = 365 * 86_400_000;
        assert_eq!(PartitionTransform::Year.time_value(year_1971), Some(1));
        assert_eq!(PartitionTransform::Month.time_value(year_1971), Some(12));
        // 2000-03-01T00:00:00Z。うるう年の 2 月を挟んでも月がずれない
        let march_2000 = 11_017 * 86_400_000;
        assert_eq!(PartitionTransform::Day.time_value(march_2000), Some(11_017));
        assert_eq!(PartitionTransform::Year.time_value(march_2000), Some(30));
        assert_eq!(PartitionTransform::Month.time_value(march_2000), Some(362));
        // identity transform は時刻を使わない
        assert_eq!(PartitionTransform::Identity.time_value(0), None);
    }

    /// 名前の対応表は、全カラムの field ID と名前を並べる。
    #[test]
    fn name_mapping_lists_every_column() {
        assert_eq!(
            name_mapping_json(&user_fields()),
            format!(
                "[{{\"field-id\":1,\"names\":[\"id\"]}},{{\"field-id\":2,\"names\":[\"label\"]}},{{\"field-id\":{PARTITION_COLUMN_ID},\"names\":[\"_ake_partition_start\"]}}]"
            )
        );
    }

    /// 書き出したスキーマを読み直すと、ユーザーのカラムだけが戻る。
    #[test]
    fn parse_fields_round_trips_the_user_columns() {
        let schema = schema_json(&user_fields());
        let json = RawJson::parse(&schema).expect("テストの JSON は正しい");
        let fields = parse_fields(
            json.value()
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields は必須である"),
        )
        .expect("読み直せる");
        assert_eq!(fields, user_fields());
        assert_eq!(fields.last().map(Field::name), Some("label"));
        assert_ne!(fields.last().map(Field::name), Some(PARTITION_COLUMN_NAME));
    }

    /// 最後のカラムがパーティション用でなければ拒否する。
    #[test]
    fn parse_fields_rejects_missing_partition_column() {
        let json =
            RawJson::parse(r#"{"fields":[{"id":1,"name":"id","required":true,"type":"int"}]}"#)
                .expect("テストの JSON は正しい");
        let error = parse_fields(
            json.value()
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields は必須である"),
        )
        .expect_err("パーティションのカラムが無い");
        assert_eq!(
            error,
            "invalid iceberg schema: the last field is not the Ake partition column"
        );
    }

    /// パーティション用カラムの field ID が想定と違えば拒否する。
    #[test]
    fn parse_fields_rejects_unexpected_partition_field_id() {
        let json = RawJson::parse(
            r#"{"fields":[{"id":1,"name":"id","required":true,"type":"int"},{"id":5,"name":"_ake_partition_start","required":false,"type":"timestamptz"}]}"#,
        )
        .expect("テストの JSON は正しい");
        let error = parse_fields(
            json.value()
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields は必須である"),
        )
        .expect_err("field ID が 2 ではない");
        assert!(
            error.contains("the partition column has an unexpected field id"),
            "実際のエラー: {error}"
        );
    }
}
