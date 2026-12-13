//! Parquet のカラム定義から、Iceberg v3 のスキーマと partition spec を組み立てる。
//!
//! 根拠: Apache Iceberg Table Spec の "Schemas and Data Types" 節と "Partitioning" 節。
//! バージョン 3 のテーブルだけを扱い、カラムの並び順をそのまま field ID にする。
//! Ake はカラムを末尾に追加するだけなので、既存のカラムの field ID は変わらない。
//! パーティション用のカラムの field ID は固定し、カラムの追加で変わらないようにする。
//! スキーマの内容が変わると schema ID も変わる。仕様はバージョン付きだが、将来変更される
//! 可能性はある。
//!
//! パーティションのフィールドは、受け付けた時刻の開始位置を持つ `_ake_partition_start` の
//! 時間 transform (`month`、`hour`、`day`) か、ユーザーのカラムを使う値 transform
//! (`identity`、`bucket[N]`、`void`) である。1 つ以上のフィールドを並べた
//! partition spec を作り、フィールドの field ID は 1000 から連番で振る。identity transform の
//! ソースは Int64 か String のカラムであり、ほかの値 transform のソースは Int64 のカラムで
//! ある。ユーザーのカラムの後ろに、パーティション用のカラムを 1 つ足す。値 transform でも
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

/// transform のパラメータ (`bucket[N]` の N) の上限。
///
/// Iceberg の仕様では 32 bit の符号付き整数として扱う。上限を超えると、bucket の結果が
/// `int` に収まらなくなるため受け付けない。
pub const MAX_TRANSFORM_PARAMETER: u32 = i32::MAX as u32;

/// 1 時間のミリ秒。hour transform のウィンドウの幅である。
pub(crate) const HOUR_MS: u64 = 3_600_000;

/// 1 日のミリ秒。day transform のウィンドウの幅である。
pub(crate) const DAY_MS: u64 = 86_400_000;

/// パーティションのフィールドの、Iceberg のデータ型。
///
/// manifest の partition フィールドの Avro の型と、manifest list の partition summary の
/// 境界のバイト数を、この型で決める。値 transform のパーティションのフィールドは、NULL の
/// パーティションを表せるように nullable な union にする。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionValueKind {
    /// Avro の `int`。時間 transform と bucket transform が使う。
    Int,
    /// Avro の `long`。Int64 の identity transform が使う。
    Long,
    /// Avro の `string`。String の identity transform が使う。
    String,
    /// Avro の `["null", "long"]`。void transform が使う。
    Void,
}

/// パーティションの transform。
///
/// Ake は受け付けた時刻の開始位置をパーティションのソースにする時間 transform と、
/// ユーザーのカラムを使う値 transform (`identity`、`bucket[N]`、`void`) を
/// 使う。identity transform のソースは Int64 か String のカラムであり、ほかの値 transform の
/// ソースは Int64 のカラムである。任意幅の時間パーティションは Iceberg の仕様で表せないため
/// 使わない。
///
/// 根拠: Apache Iceberg Table Spec の "Partition Transforms" 節。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionTransform {
    /// 1970-01 からの月数。
    Month,
    /// 1 時間ごとのパーティション。
    Hour,
    /// 1 日ごとのパーティション。
    Day,
    /// ソースの値をそのまま使うパーティション。
    Identity,
    /// ソースの値のハッシュを N で割った余りを使うパーティション。
    Bucket(u32),
    /// 常に null を返すパーティション。パーティションを実質的に無効にする。
    Void,
}

impl PartitionTransform {
    /// 設定や Iceberg のメタデータで使う名前を返す。
    ///
    /// パラメータを持つ transform は `bucket[N]` の形になる。
    pub fn name(self) -> String {
        match self {
            Self::Month => String::from("month"),
            Self::Hour => String::from("hour"),
            Self::Day => String::from("day"),
            Self::Identity => String::from("identity"),
            Self::Bucket(buckets) => format!("bucket[{buckets}]"),
            Self::Void => String::from("void"),
        }
    }

    /// 名前から transform を返す。未対応の名前と、正しくないパラメータは `None`。
    ///
    /// パラメータは 1 以上 [`MAX_TRANSFORM_PARAMETER`] 以下であり、先頭に 0 を付けない
    /// 10 進表記だけを受け付ける。同じ transform に複数の名前があると、partition spec の
    /// 照合で取り違えるためである。
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "month" => Some(Self::Month),
            "hour" => Some(Self::Hour),
            "day" => Some(Self::Day),
            "identity" => Some(Self::Identity),
            "void" => Some(Self::Void),
            _ => {
                if let Some(parameter) = transform_parameter(name, "bucket") {
                    return parse_transform_parameter(parameter).map(Self::Bucket);
                }
                None
            }
        }
    }

    /// identity transform かどうかを返す。
    pub fn is_identity(self) -> bool {
        matches!(self, Self::Identity)
    }

    /// 受け付けた時刻を使う時間 transform かどうかを返す。
    pub fn is_time(self) -> bool {
        matches!(self, Self::Month | Self::Hour | Self::Day)
    }

    /// ユーザーのカラムを使う値 transform かどうかを返す。
    pub fn is_user_column(self) -> bool {
        matches!(self, Self::Identity | Self::Bucket(_) | Self::Void)
    }

    /// 時間 transform のウィンドウの開始時刻 (エポックミリ秒) を返す。
    ///
    /// hour は 1 時間、day は 1 日、month は暦の 1 か月 (UTC) の開始時刻になる。月の長さは
    /// 28 日から 31 日まで変わるため、ウィンドウの幅を掛けるのではなく暦から求める。
    /// 時間 transform ではない場合は `None` を返す。
    ///
    /// Ake の内部のパーティションキーは、この開始時刻を持つ。Iceberg の partition 値は、
    /// この開始時刻を [`PartitionTransform::time_value`] に通した値と一致する。
    pub fn time_window_start(self, wall_ms: u64) -> Option<u64> {
        match self {
            Self::Hour => Some(wall_ms - wall_ms % HOUR_MS),
            Self::Day => Some(wall_ms - wall_ms % DAY_MS),
            Self::Month => {
                let days = i64::try_from(wall_ms / DAY_MS).ok()?;
                let (year, month) = civil_year_month(days);
                let first_day = civil_days(year, month, 1);
                u64::try_from(first_day).ok()?.checked_mul(DAY_MS)
            }
            Self::Identity | Self::Bucket(_) | Self::Void => None,
        }
    }

    /// 時間 transform のウィンドウの終了時刻 (次のウィンドウの開始時刻) を返す。
    ///
    /// 保持期間は、ウィンドウの終了から保持期間以上が過ぎたパーティションを丸ごと落とす。
    /// `start_ms` は [`PartitionTransform::time_window_start`] が返す値でなければならない。
    /// 時間 transform ではない場合と、開始時刻が u64 に収まらない場合は `None` を返す。
    pub fn time_window_end(self, start_ms: u64) -> Option<u64> {
        match self {
            Self::Hour => Some(start_ms.saturating_add(HOUR_MS)),
            Self::Day => Some(start_ms.saturating_add(DAY_MS)),
            Self::Month => {
                let days = i64::try_from(start_ms / DAY_MS).ok()?;
                let (year, month) = civil_year_month(days);
                let (next_year, next_month) = if month == 12 {
                    (year + 1, 1)
                } else {
                    (year, month + 1)
                };
                let next_day = civil_days(next_year, next_month, 1);
                u64::try_from(next_day).ok()?.checked_mul(DAY_MS)
            }
            Self::Identity | Self::Bucket(_) | Self::Void => None,
        }
    }

    /// 時間 transform のウィンドウの最小の長さ (ミリ秒) を返す。
    ///
    /// 保持期間がパーティションの幅より短いと、アクティブなパーティションを除いた直後に
    /// 削除されるデータが生まれる。月の長さは 28 日から 31 日まで変わるため、最小の 28 日を
    /// 単位として扱う。時間 transform ではない場合は `None` を返す。
    pub fn minimum_window_ms(self) -> Option<u64> {
        match self {
            Self::Hour => Some(HOUR_MS),
            Self::Day => Some(DAY_MS),
            // 2 月は 28 日である
            Self::Month => Some(28 * DAY_MS),
            Self::Identity | Self::Bucket(_) | Self::Void => None,
        }
    }

    /// パーティションの開始時刻 (エポックミリ秒) から、Iceberg の partition 値を返す。
    ///
    /// 時間 transform ではない場合は `None` を返す。
    pub fn time_value(self, partition_start_ms: i64) -> Option<i64> {
        let day = partition_start_ms.div_euclid(86_400_000);
        Some(match self {
            Self::Hour => partition_start_ms.div_euclid(3_600_000),
            Self::Day => day,
            Self::Month => {
                let (year, month) = civil_year_month(day);
                (year - 1970) * 12 + (month - 1)
            }
            Self::Identity | Self::Bucket(_) | Self::Void => return None,
        })
    }

    /// partition spec に書くフィールド名を返す。
    ///
    /// 時間 transform は合成カラムの名前、値 transform はソースのカラム名に transform を
    /// 表す接尾辞を付けた名前になる。時間 transform では `column` を使わない。
    pub fn partition_field_name(self, column: &str) -> String {
        match self {
            Self::Identity => String::from(column),
            Self::Bucket(_) => format!("{column}_bucket"),
            Self::Void => format!("{column}_void"),
            Self::Month | Self::Hour | Self::Day => String::from(PARTITION_COLUMN_NAME),
        }
    }
}

/// `name[parameter]` の形から、角括弧の中身を取り出す。
fn transform_parameter<'a>(name: &'a str, transform: &str) -> Option<&'a str> {
    name.strip_prefix(transform)?
        .strip_prefix('[')?
        .strip_suffix(']')
}

/// transform のパラメータを読む。
///
/// 先頭に 0 を付けない 1 以上の 10 進表記で、[`MAX_TRANSFORM_PARAMETER`] 以下だけを
/// 受け付ける。
fn parse_transform_parameter(parameter: &str) -> Option<u32> {
    if parameter.is_empty()
        || !parameter.bytes().all(|byte| byte.is_ascii_digit())
        || (parameter.len() > 1 && parameter.starts_with('0'))
    {
        return None;
    }
    let value: u32 = parameter.parse().ok()?;
    (value > 0 && value <= MAX_TRANSFORM_PARAMETER).then_some(value)
}

/// Iceberg の partition spec の、Ake が使う 1 フィールド分。
///
/// ソースはユーザーのカラムの field ID か、時間 transform の合成 timestamp カラムの
/// field ID である。パーティションのフィールド名は、identity transform ではソースの
/// カラム名、時間 transform では合成カラムの名前を使う。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionField {
    /// ソースの field ID。
    pub source_id: i32,
    /// 変換。
    pub transform: PartitionTransform,
    /// partition spec に書くフィールド名。
    pub name: String,
    /// パーティションのフィールドの Iceberg のデータ型。
    ///
    /// identity transform は、ソースのカラムの型 (Int64 は `long`、String は `string`) に
    /// なる。ほかの transform は transform だけで決まる。値 transform のソースのカラムが
    /// NULL の行は、この型の値ではなく null を持つ。
    pub value_kind: PartitionValueKind,
}

impl PartitionField {
    /// 受け付けた時刻の開始位置を使う時間 transform のフィールドを作る。
    pub fn time(transform: PartitionTransform) -> Self {
        Self {
            source_id: PARTITION_COLUMN_ID,
            transform,
            name: PARTITION_COLUMN_NAME.to_string(),
            value_kind: PartitionValueKind::Int,
        }
    }

    /// ユーザーのカラムの値を使う値 transform のフィールドを作る。
    ///
    /// `column` はソースのカラム名であり、partition spec に書くフィールド名は transform に
    /// 合わせて決める。`source_type` はソースのカラムの型であり、identity transform の
    /// パーティションの型を決める。identity transform では Int64 か String、ほかの値
    /// transform では Int64 でなければならない。
    pub fn user_column(
        source_id: i32,
        column: &str,
        transform: PartitionTransform,
        source_type: DataType,
    ) -> Self {
        Self {
            source_id,
            transform,
            name: transform.partition_field_name(column),
            value_kind: value_kind_of(transform, source_type),
        }
    }

    /// ユーザーのカラムの Int64 値を使う identity transform のフィールドを作る。
    pub fn identity(source_id: i32, column: &str) -> Self {
        Self::user_column(
            source_id,
            column,
            PartitionTransform::Identity,
            DataType::Int64,
        )
    }

    /// ユーザーのカラムの String 値を使う identity transform のフィールドを作る。
    pub fn string_identity(source_id: i32, column: &str) -> Self {
        Self::user_column(
            source_id,
            column,
            PartitionTransform::Identity,
            DataType::String,
        )
    }

    /// ユーザーのカラムの Int64 値を使う bucket transform のフィールドを作る。
    pub fn bucket(source_id: i32, column: &str, buckets: u32) -> Self {
        Self::user_column(
            source_id,
            column,
            PartitionTransform::Bucket(buckets),
            DataType::Int64,
        )
    }

    /// ユーザーのカラムの Int64 値を使う void transform のフィールドを作る。
    pub fn void(source_id: i32, column: &str) -> Self {
        Self::user_column(source_id, column, PartitionTransform::Void, DataType::Int64)
    }

    /// identity transform のフィールドかどうかを返す。
    pub fn is_identity(&self) -> bool {
        self.transform.is_identity()
    }

    /// ユーザーのカラムを使う値 transform のフィールドかどうかを返す。
    pub fn uses_user_column(&self) -> bool {
        self.transform.is_user_column()
    }

    /// パーティションのフィールドの Iceberg のデータ型を返す。
    pub fn value_kind(&self) -> PartitionValueKind {
        self.value_kind
    }

    /// パーティションのフィールドが NULL を取り得るかどうかを返す。
    ///
    /// 値 transform のソースのカラムは NULL を許容するため、パーティションのフィールドを
    /// `["null", ...]` の union にする。時間 transform のソースは Ake が受け付けた時刻から
    /// 作る合成カラムであり、NULL にならないため union にしない。
    ///
    /// 根拠: Apache Iceberg Table Spec の "Manifests" 節。partition の tuple のフィールドは
    /// optional であり、NULL のパーティションは null として書く。仕様はバージョン付きだが、
    /// 将来変更される可能性がある。
    pub fn partition_field_is_nullable(&self) -> bool {
        self.transform.is_user_column()
    }

    /// 値 transform の結果として NULL のパーティションを持ち得るかどうかを返す。
    ///
    /// void transform はすべての行を 1 つのパーティションへ送るため、transform の結果として
    /// NULL のパーティションを持つのは identity / bucket だけである。
    pub fn has_null_partition(&self) -> bool {
        matches!(
            self.transform,
            PartitionTransform::Identity | PartitionTransform::Bucket(_)
        )
    }
}

/// Iceberg の partition spec。
///
/// 1 つ以上のフィールドからなる。フィールドの並び順が、manifest の partition タプルの並び順と
/// manifest list の要約の並び順である。単一フィールドの指定は、1 フィールドの spec として
/// 扱う。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    /// パーティションのフィールド。空にはならない。
    fields: Vec<PartitionField>,
}

impl PartitionSpec {
    /// フィールドの並びから spec を作る。
    ///
    /// パーティションのフィールド名は、partition spec の中で一意にする。identity transform は
    /// ソースのカラム名、ほかの値 transform はカラム名に transform を表す接尾辞を付けた名前、
    /// 時間 transform は合成カラムの名前になる。名前が重複する場合は、transform の名前を
    /// さらに付けて区別する。
    pub fn new(fields: Vec<PartitionField>) -> Self {
        debug_assert!(
            !fields.is_empty(),
            "never happens: a partition spec has at least one field"
        );
        let mut used = alloc::collections::BTreeSet::new();
        let fields = fields
            .into_iter()
            .map(|mut field| {
                field.name = unique_field_name(&field.name, field.transform, &mut used);
                field
            })
            .collect();
        Self { fields }
    }

    /// 受け付けた時刻の開始位置を使う時間 transform 1 つで分ける spec を作る。
    pub fn time(transform: PartitionTransform) -> Self {
        Self::new(alloc::vec![PartitionField::time(transform)])
    }

    /// ユーザーのカラムの値を使う値 transform 1 つで分ける spec を作る。
    pub fn user_column(
        source_id: i32,
        column: &str,
        transform: PartitionTransform,
        source_type: DataType,
    ) -> Self {
        Self::new(alloc::vec![PartitionField::user_column(
            source_id,
            column,
            transform,
            source_type,
        )])
    }

    /// ユーザーのカラムの Int64 値を使う identity transform の spec を作る。
    pub fn identity(source_id: i32, column: &str) -> Self {
        Self::new(alloc::vec![PartitionField::identity(source_id, column)])
    }

    /// ユーザーのカラムの String 値を使う identity transform の spec を作る。
    pub fn string_identity(source_id: i32, column: &str) -> Self {
        Self::new(alloc::vec![PartitionField::string_identity(
            source_id, column,
        )])
    }

    /// ユーザーのカラムの Int64 値を使う bucket transform の spec を作る。
    pub fn bucket(source_id: i32, column: &str, buckets: u32) -> Self {
        Self::new(alloc::vec![PartitionField::bucket(
            source_id, column, buckets,
        )])
    }

    /// ユーザーのカラムの Int64 値を使う void transform の spec を作る。
    pub fn void(source_id: i32, column: &str) -> Self {
        Self::new(alloc::vec![PartitionField::void(source_id, column)])
    }

    /// パーティションのフィールドの並びを返す。
    pub fn fields(&self) -> &[PartitionField] {
        &self.fields
    }

    /// 単一フィールドの spec かどうかを返す。
    pub fn is_single_field(&self) -> bool {
        self.fields.len() == 1
    }

    /// 単一フィールドの spec のフィールドを返す。複数フィールドでは `None` を返す。
    pub fn single(&self) -> Option<&PartitionField> {
        match self.fields.as_slice() {
            [field] => Some(field),
            _ => None,
        }
    }

    /// すべてのフィールドが identity transform の spec かどうかを返す。
    pub fn is_identity(&self) -> bool {
        self.fields.iter().all(PartitionField::is_identity)
    }

    /// ユーザーのカラムを使うフィールドを含む spec かどうかを返す。
    pub fn uses_user_column(&self) -> bool {
        self.fields.iter().any(PartitionField::uses_user_column)
    }

    /// 単一フィールドの spec の、パーティションのフィールドの Iceberg のデータ型を返す。
    ///
    /// 複数フィールドの spec では、フィールドごとに型が違い得るため、この関数ではなく
    /// [`PartitionSpec::fields`] の各フィールドの [`PartitionField::value_kind`] を使う。
    pub fn value_kind(&self) -> PartitionValueKind {
        self.fields[0].value_kind
    }

    /// 単一フィールドの spec の、パーティションのフィールドが NULL を取り得るかどうかを返す。
    pub fn partition_field_is_nullable(&self) -> bool {
        self.fields[0].partition_field_is_nullable()
    }

    /// 単一フィールドの spec の、値 transform の結果として NULL を持ち得るかどうかを返す。
    pub fn has_null_partition(&self) -> bool {
        self.fields[0].has_null_partition()
    }
}

/// partition spec の中で一意な、パーティションのフィールド名を返す。
///
/// 名前が重複する場合は transform の名前を付け、それでも重複する場合はフィールドの位置を
/// 付ける。Avro のフィールド名に使える文字だけになるように、transform の名前からは
/// 角括弧を外す。
fn unique_field_name(
    base: &str,
    transform: PartitionTransform,
    used: &mut alloc::collections::BTreeSet<String>,
) -> String {
    if used.insert(base.to_string()) {
        return base.to_string();
    }
    let suffixed = format!("{base}_{}", transform_suffix(transform));
    if used.insert(suffixed.clone()) {
        return suffixed;
    }
    let mut index = 2;
    loop {
        let candidate = format!("{base}_{index}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        index += 1;
    }
}

/// transform の名前を、Avro のフィールド名に使える形にしたものを返す。
///
/// `bucket[16]` は `bucket_16` になる。
fn transform_suffix(transform: PartitionTransform) -> String {
    let mut suffix = String::new();
    for character in transform.name().chars() {
        match character {
            '[' => suffix.push('_'),
            ']' => {}
            other => suffix.push(other),
        }
    }
    suffix
}

/// ソースのカラムの型から、パーティションのフィールドの Iceberg のデータ型を決める。
///
/// 時間 transform は `int`、bucket transform は `int`、void transform は null になる。
/// identity transform はソースの型をそのまま使うため、
/// Int64 は `long`、String は `string` になる。
fn value_kind_of(transform: PartitionTransform, source_type: DataType) -> PartitionValueKind {
    match transform {
        PartitionTransform::Month
        | PartitionTransform::Hour
        | PartitionTransform::Day
        | PartitionTransform::Bucket(_) => PartitionValueKind::Int,
        PartitionTransform::Identity => match source_type {
            DataType::String => PartitionValueKind::String,
            _ => PartitionValueKind::Long,
        },
        PartitionTransform::Void => PartitionValueKind::Void,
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

/// 暦の年・月・日から、1970-01-01 からの日数を返す。
///
/// [`civil_year_month`] の逆の計算であり、Howard Hinnant の days_from_civil と同じ計算で、
/// 1970 年より前の日付も扱う。
fn civil_days(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_prime = if month > 2 { month - 3 } else { month + 9 };
    let day_of_year = (153 * month_prime + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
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
///
/// field ID は [`PARTITION_FIELD_ID`] から始まる連番である。フィールドの並び順は spec の
/// 並び順と同じであり、manifest の partition タプルの並び順と一致する。
#[cfg(test)]
pub(crate) fn partition_fields_json(partition: &PartitionSpec) -> String {
    partition_fields_json_with_offset(partition, PARTITION_FIELD_ID)
}

/// 先頭の field ID を指定して、partition spec の fields 配列を作る。
///
/// partition spec を変えたテーブルでは、履歴の spec ごとにフィールドの field ID が重ならない
/// ようにする。Iceberg の partition field ID はテーブル全体で一意であり、`last-partition-id`
/// は履歴のすべてのフィールドの最大の ID である。Ake は spec ID の昇順に、それぞれの spec の
/// フィールドの数だけ ID を進める。
pub(crate) fn partition_fields_json_with_offset(
    partition: &PartitionSpec,
    first_field_id: i32,
) -> String {
    nojson::json(|f| {
        f.array(|a| {
            for (index, field) in partition.fields().iter().enumerate() {
                a.element(nojson::object(|o| {
                    o.member("source-id", field.source_id)?;
                    o.member(
                        "field-id",
                        first_field_id
                            + i32::try_from(index)
                                .expect("never fails: a partition spec has few fields"),
                    )?;
                    o.member("name", field.name.as_str())?;
                    o.member("transform", field.transform.name())
                }))?;
            }
            Ok(())
        })
    })
    .to_string()
}

/// spec の履歴の、各 spec の先頭の partition field ID を返す。
///
/// spec ID の昇順に、前の spec までのフィールドの数だけ ID を進める。
pub(crate) fn first_partition_field_ids(specs: &[PartitionSpec]) -> Vec<i32> {
    let mut next = PARTITION_FIELD_ID;
    let mut ids = Vec::with_capacity(specs.len());
    for spec in specs {
        ids.push(next);
        next += i32::try_from(spec.fields().len())
            .expect("never fails: a partition spec has few fields");
    }
    ids
}

/// spec の履歴の、最後の partition field ID を返す。
///
/// 履歴が空の場合は `None` を返す。
pub(crate) fn last_partition_field_id(specs: &[PartitionSpec]) -> Option<i32> {
    let total: i32 = specs
        .iter()
        .map(|spec| {
            i32::try_from(spec.fields().len())
                .expect("never fails: a partition spec has few fields")
        })
        .sum();
    (total > 0).then_some(PARTITION_FIELD_ID + total - 1)
}

/// metadata.json に書く、partition spec の履歴を返す。
///
/// spec ID は履歴の添字である。それぞれの spec の fields は、テーブル全体で一意な
/// partition field ID を持つ。
pub(crate) fn partition_specs_json(specs: &[PartitionSpec]) -> String {
    let first_field_ids = first_partition_field_ids(specs);
    nojson::json(|f| {
        f.array(|a| {
            for (spec_id, (spec, first_field_id)) in specs.iter().zip(&first_field_ids).enumerate()
            {
                let fields = partition_fields_json_with_offset(spec, *first_field_id);
                let fields = nojson::RawJson::parse(&fields)
                    .expect("never fails: generated partition fields JSON");
                a.element(nojson::object(|o| {
                    o.member(
                        "spec-id",
                        i32::try_from(spec_id).expect("never fails: few specs"),
                    )?;
                    o.member("fields", &fields)
                }))?;
            }
            Ok(())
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
        MAX_TRANSFORM_PARAMETER, PARTITION_COLUMN_ID, PARTITION_COLUMN_NAME, PartitionSpec,
        PartitionTransform, PartitionValueKind, name_mapping_json, parse_fields,
        partition_fields_json, schema_id, schema_json,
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

    /// String の identity transform の spec は、パーティションの型が string になる。
    #[test]
    fn string_identity_partition_uses_the_string_value_kind() {
        let spec = PartitionSpec::string_identity(2, "kind");
        assert_eq!(
            partition_fields_json(&spec),
            "[{\"source-id\":2,\"field-id\":1000,\"name\":\"kind\",\"transform\":\"identity\"}]"
        );
        assert_eq!(spec.value_kind(), PartitionValueKind::String);
        // Int64 の identity transform は long のままである
        assert_eq!(
            PartitionSpec::identity(2, "kind").value_kind(),
            PartitionValueKind::Long
        );
        // ほかの transform の型も変えない
        assert_eq!(
            PartitionSpec::time(PartitionTransform::Hour).value_kind(),
            PartitionValueKind::Int
        );
        assert_eq!(
            PartitionSpec::bucket(2, "kind", 16).value_kind(),
            PartitionValueKind::Int
        );
        assert_eq!(
            PartitionSpec::void(2, "kind").value_kind(),
            PartitionValueKind::Void
        );
    }

    /// bucket / void の partition spec は、transform の名前とソースを使う。
    #[test]
    fn value_partition_fields_use_the_transform_name() {
        assert_eq!(
            partition_fields_json(&PartitionSpec::bucket(2, "kind", 16)),
            "[{\"source-id\":2,\"field-id\":1000,\"name\":\"kind_bucket\",\"transform\":\"bucket[16]\"}]"
        );
        assert_eq!(
            partition_fields_json(&PartitionSpec::void(2, "kind")),
            "[{\"source-id\":2,\"field-id\":1000,\"name\":\"kind_void\",\"transform\":\"void\"}]"
        );
        assert!(PartitionSpec::bucket(2, "kind", 16).uses_user_column());
        assert!(PartitionSpec::void(2, "kind").uses_user_column());
        assert!(!PartitionSpec::void(2, "kind").is_identity());
    }

    /// 値 transform のパーティションのフィールドだけが NULL を取り得る。
    #[test]
    fn only_value_partition_fields_accept_null() {
        // 時間 transform のソースは Ake が作る合成カラムであり、NULL にならない
        assert!(!PartitionSpec::time(PartitionTransform::Hour).partition_field_is_nullable());
        assert!(!PartitionSpec::time(PartitionTransform::Hour).has_null_partition());
        for spec in [
            PartitionSpec::identity(2, "kind"),
            PartitionSpec::string_identity(2, "kind"),
            PartitionSpec::bucket(2, "kind", 16),
            PartitionSpec::void(2, "kind"),
        ] {
            assert!(
                spec.partition_field_is_nullable(),
                "値 transform のパーティションのフィールドが NULL を取り得ない: transform={}",
                spec.fields()[0].transform.name()
            );
        }
        // void transform はすべての行を 1 つのパーティションへ送るため、NULL のパーティションを
        // transform の結果としては持たない
        assert!(!PartitionSpec::void(2, "kind").has_null_partition());
        for spec in [
            PartitionSpec::identity(2, "kind"),
            PartitionSpec::string_identity(2, "kind"),
            PartitionSpec::bucket(2, "kind", 16),
        ] {
            assert!(
                spec.has_null_partition(),
                "NULL の行を受けるパーティションを持つ transform ではない: transform={}",
                spec.fields()[0].transform.name()
            );
        }
    }

    /// transform の名前は、パラメータを含めて往復し、正しくない名前は受け付けない。
    #[test]
    fn transform_names_round_trip() {
        for transform in [
            PartitionTransform::Month,
            PartitionTransform::Hour,
            PartitionTransform::Day,
            PartitionTransform::Identity,
            PartitionTransform::Bucket(1),
            PartitionTransform::Bucket(16),
            PartitionTransform::Bucket(MAX_TRANSFORM_PARAMETER),
            PartitionTransform::Void,
        ] {
            let name = transform.name();
            assert_eq!(PartitionTransform::from_name(&name), Some(transform));
        }

        // パラメータは 1 以上の正規の 10 進表記だけを受け付ける
        for invalid in [
            "bucket[0]",
            "bucket[00]",
            "bucket[01]",
            "bucket[-1]",
            "bucket[1.5]",
            "bucket[]",
            "bucket[4294967296]",
            "bucket[16",
            "bucket16]",
            "Bucket[16]",
            "year",
            "truncate[8]",
            "voids",
        ] {
            assert_eq!(
                PartitionTransform::from_name(invalid),
                None,
                "不正な名前を受け入れた: name={invalid}"
            );
        }
    }

    /// 時間 transform の partition 値は、Iceberg の仕様どおりの単位になる。
    #[test]
    fn partition_values_follow_iceberg_time_transforms() {
        // 1970-01-01T00:00:00Z
        assert_eq!(PartitionTransform::Hour.time_value(0), Some(0));
        assert_eq!(PartitionTransform::Day.time_value(0), Some(0));
        assert_eq!(PartitionTransform::Month.time_value(0), Some(0));
        // 1970-02-01T00:00:00Z (31 日)
        let february = 31 * 86_400_000;
        assert_eq!(PartitionTransform::Hour.time_value(february), Some(744));
        assert_eq!(PartitionTransform::Day.time_value(february), Some(31));
        assert_eq!(PartitionTransform::Month.time_value(february), Some(1));
        // 1971-01-01T00:00:00Z (365 日)
        let january_1971 = 365 * 86_400_000;
        assert_eq!(PartitionTransform::Month.time_value(january_1971), Some(12));
        // 2000-03-01T00:00:00Z。うるう年の 2 月を挟んでも月がずれない
        let march_2000 = 11_017 * 86_400_000;
        assert_eq!(PartitionTransform::Day.time_value(march_2000), Some(11_017));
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
