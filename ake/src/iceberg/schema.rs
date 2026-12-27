//! Parquet のカラム定義から、Iceberg v3 のスキーマと partition spec を組み立てる。
//!
//! 根拠: Apache Iceberg Table Spec の "Schemas and Data Types" 節と "Partitioning" 節。
//! 新規テーブルで field ID をすべて省略すると、ユーザーのカラム、パーティション用の
//! カラムの順に 1 から採番する。一部だけ指定する場合の規則は [`resolve_field_ids`] を参照。
//! 既存のテーブルでは metadata.json の field ID をそのまま使い、末尾に追加するカラムに
//! だけ最大値の次から採番する。カラムの並び順と field ID の大小は一致するとは限らない。
//! スキーマの内容が変わると schema ID も変わる。仕様はバージョン付きだが、将来変更される
//! 可能性はある。
//!
//! パーティションのフィールドは、受け付けた時刻の開始位置を持つ `_ake_partition_start` の
//! 時間 transform (`month`、`hour`、`day`) か、ユーザーのカラムを使う値 transform
//! (`identity`、`bucket[N]`、`void`) である。1 つ以上のフィールドを並べた
//! partition spec を作り、フィールドの field ID は指定しない場合 1000 から振る。identity transform の
//! ソースは Int64 か String のカラムであり、ほかの値 transform のソースは Int64 のカラムで
//! ある。ユーザーのカラムの後ろに、パーティション用のカラムを 1 つ足す。値 transform でも
//! このカラムは残す。データファイルの形をパーティションの種類によらず同じにするためである。
//!
//! partition spec のフィールド名は、ユーザーのカラム名ではなく field ID から作る
//! (`_ake_partition_<field-id>`)。Avro の識別子規則 (`[A-Za-z_][A-Za-z0-9_]*`) を満たさない
//! カラム名 (非 ASCII やハイフンを含む名前) を、そのまま manifest に書かないためである。
//! field ID は spec の履歴全体で共有し、同じソースと transform のフィールドは既存の ID を
//! 再利用する。Iceberg の仕様では、テーブル全体で partition field ID を一意にし、同じ
//! フィールドには同じ ID を使う。

use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use nojson::{JsonParseError, RawJsonValue};

use crate::parquet::schema::{DataType, Field, Schema};

/// パーティションを表すカラムの名前。Parquet の Footer と同じ名前を使う。
pub(crate) const PARTITION_COLUMN_NAME: &str = "_ake_partition_start";

/// データファイルのパーティション用カラムと行リネージ用のカラムは、ユーザー列に含めない。
pub(crate) fn is_reserved_column_name(name: &str) -> bool {
    name.eq_ignore_ascii_case(PARTITION_COLUMN_NAME)
        || name.eq_ignore_ascii_case(crate::row_lineage::ROW_ID)
        || name.eq_ignore_ascii_case(crate::row_lineage::LAST_UPDATED_SEQUENCE_NUMBER)
}

/// パーティション自体の field ID。partition spec の field ID と揃える。
pub(crate) const PARTITION_FIELD_ID: i32 = 1000;

/// ユーザーカラムとパーティション用カラムに割り当てられる field ID の上限。
///
/// Apache Iceberg Table Spec の "Reserved Field IDs" 節では、符号付き 32 bit 整数の
/// 上端 200 個を `_row_id` などのメタデータ用に予約している。
pub const MAX_FIELD_ID: i32 = i32::MAX - 200;

/// ユーザーのカラムとパーティション用カラムの ID が確定したテーブルスキーマ。
///
/// [`resolve_field_ids`] で作る。パーティション用カラムを含め、すべての ID が
/// 1 以上 [`MAX_FIELD_ID`] 以下で、重複しない。カラム順と ID 順は一致するとは限らない。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSchema {
    fields: Vec<Field<i32>>,
    partition_column_id: i32,
}

impl ResolvedSchema {
    /// パーティション用カラムを除いたユーザーのカラムを、入力した順で返す。
    pub fn fields(&self) -> &[Field<i32>] {
        &self.fields
    }

    /// パーティション用カラム `_ake_partition_start` の field ID を返す。
    ///
    /// 時間 transform の `source-id` に使う。partition spec の `field-id` とは別である。
    pub fn partition_column_id(&self) -> i32 {
        self.partition_column_id
    }

    /// パーティション用カラムを含めた field ID の最大値を返す。
    ///
    /// Ake はカラムを削除しないため、この値が `last-column-id` になる。
    pub fn last_column_id(&self) -> i32 {
        self.fields
            .iter()
            .map(Field::field_id)
            .fold(self.partition_column_id, i32::max)
    }
}

/// ユーザーのカラムとパーティション用カラムの field ID を決める。
///
/// `previous` が `None` なら、`partition_column_id` を含め、明示された ID を先にすべて
/// 確保する。未指定のユーザーカラムはその最大値の次から、すべて未指定なら 1 から
/// カラム順に採番する。パーティション用カラムが未指定なら最後に採番する。
///
/// `previous` がある場合は、既存のユーザーカラムとパーティション用カラムの ID を
/// 引き継ぐ。末尾に追加するカラムは左から順に、そこまでの最大 ID を超える ID を
/// 明示するか、省略して最大 ID の次を使う。例えば前の最大値が 30 のとき、40 を指定し、
/// 次を省略すると 41 になる。先に省略してから 31 を指定すると重複するため拒否する。
///
/// 既存のカラムとの照合には Iceberg の論理定義を使う。VARIANT の切り出し定義など
/// Parquet の物理表現は `schema` から取り込み、ここでは変更の有無を検証しない。
///
/// 次の場合はエラーを返す。
///
/// - ID が 1 以上 [`MAX_FIELD_ID`] 以下でない、重複する、または採番できる ID がない
/// - ユーザーカラム名が `_ake_partition_start`、`_row_id`、`_last_updated_sequence_number`
///   のいずれかに ASCII の大文字と小文字を区別せずに一致する
/// - 既存のカラムを削除するか、名前、型、NULL の許容、並び、または ID を変える
/// - パーティション用カラムの ID を変えるか、追加するカラムの ID がそれまでの最大値以下である
pub fn resolve_field_ids(
    schema: Schema,
    mut partition_column_id: Option<i32>,
    previous: Option<&ResolvedSchema>,
) -> Result<ResolvedSchema, String> {
    // 明示された ID を先に検証する。新規テーブルで一部だけが明示されている場合は
    // 後ろのカラムとの衝突を避けるため、明示された最大値の次から採番する。
    let mut maximum = validate_field_ids(schema.fields(), partition_column_id)?;
    let mut fields = schema.into_fields().into_iter();
    let mut result = Vec::with_capacity(fields.len());
    if let Some(previous) = previous {
        if !is_append_only(previous.fields(), fields.as_slice()) {
            return Err(String::from(
                "iceberg schema does not match the previous snapshot",
            ));
        }
        let previous_partition_id = previous.partition_column_id();
        if let Some(id) = partition_column_id
            && id != previous_partition_id
        {
            return Err(format!(
                "iceberg partition column field id cannot change: expected={previous_partition_id}, actual={id}"
            ));
        }
        partition_column_id = Some(previous_partition_id);
        maximum = previous.last_column_id();
        for (old, new) in previous.fields().iter().zip(&mut fields) {
            let id = old.field_id();
            if let Some(actual) = new.field_id()
                && actual != id
            {
                return Err(format!(
                    "iceberg field id cannot change: name={}, expected={id}, actual={actual}",
                    old.name()
                ));
            }
            // 物理表現の設定は今回の入力に従い、既存のスキーマからは ID だけを引き継ぐ
            result.push(new.map_id(id));
        }
    }

    for field in fields {
        let id = match field.field_id() {
            Some(id) if previous.is_some() && id <= maximum => {
                return Err(format!(
                    "added iceberg field id must exceed the current maximum: name={}, id={id}, maximum={maximum}",
                    field.name()
                ));
            }
            Some(id) => id,
            None => next_id(maximum)?,
        };
        result.push(field.map_id(id));
        maximum = maximum.max(id);
    }
    let partition_column_id = match partition_column_id {
        Some(id) => id,
        None => next_id(maximum)?,
    };
    Ok(ResolvedSchema {
        fields: result,
        partition_column_id,
    })
}

/// field ID が省略されていても、既存のカラムの定義と並びが変わっていないか判定する。
pub(crate) fn is_append_only<Id: Copy>(previous: &[Field<i32>], fields: &[Field<Id>]) -> bool {
    previous.len() <= fields.len()
        && previous.iter().zip(fields).all(|(old, new)| {
            old.name() == new.name()
                && old.data_type() == new.data_type()
                && old.is_nullable() == new.is_nullable()
        })
}

fn next_id(id: i32) -> Result<i32, String> {
    if id >= MAX_FIELD_ID {
        return Err(String::from("iceberg field ids are exhausted"));
    }
    Ok(id + 1)
}

/// パーティション用カラムも含めて明示された ID が正の値で重複しないことを確かめ、最大値を返す。
fn validate_field_ids(fields: &[Field], partition_column_id: Option<i32>) -> Result<i32, String> {
    let mut used = BTreeSet::new();
    if let Some(id) = partition_column_id {
        if !(1..=MAX_FIELD_ID).contains(&id) {
            return Err(format!(
                "invalid iceberg partition column field id: id={id}"
            ));
        }
        used.insert(id);
    }
    for field in fields {
        if is_reserved_column_name(field.name()) {
            return Err(format!(
                "iceberg column name is reserved: name={}",
                field.name()
            ));
        }
        let Some(id) = field.field_id() else { continue };
        if !(1..=MAX_FIELD_ID).contains(&id) {
            return Err(format!(
                "invalid iceberg field id: name={}, id={id}",
                field.name()
            ));
        }
        if !used.insert(id) {
            return Err(format!(
                "iceberg field ids are not unique: name={}, id={id}",
                field.name()
            ));
        }
    }
    Ok(used.last().copied().unwrap_or(0))
}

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
/// field ID である。パーティションのフィールド名は field ID から決めるため、この構造体は
/// 名前を持たない。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionField {
    /// ソースの field ID。
    pub source_id: i32,
    /// 変換。
    pub transform: PartitionTransform,
    /// パーティションのフィールドの Iceberg のデータ型。
    ///
    /// identity transform は、ソースのカラムの型 (Int64 は `long`、String は `string`) に
    /// なる。ほかの transform は transform だけで決まる。値 transform のソースのカラムが
    /// NULL の行は、この型の値ではなく null を持つ。
    pub value_kind: PartitionValueKind,
}

impl PartitionField {
    /// 受け付けた時刻の開始位置を使う時間 transform のフィールドを作る。
    ///
    /// テストで使う。実際のテーブルでは、パーティション用カラムの field ID を
    /// [`PartitionField::time_with_source_id`] に渡す。
    #[cfg(test)]
    pub fn time(transform: PartitionTransform) -> Self {
        Self::time_with_source_id(transform, PARTITION_COLUMN_ID)
    }

    /// 指定したソースの field ID を使う時間 transform のフィールドを作る。
    ///
    /// `transform` は `Month`、`Hour`、`Day` のいずれか、`source_id` は
    /// [`ResolvedSchema::partition_column_id`] とする。ここでは検証せず、時間 transform の
    /// `source_id` がパーティション用カラムと異なる場合はスナップショットの生成時に拒否する。
    pub fn time_with_source_id(transform: PartitionTransform, source_id: i32) -> Self {
        Self {
            source_id,
            transform,
            value_kind: PartitionValueKind::Int,
        }
    }

    /// ユーザーのカラムの値を使う値 transform のフィールドを作る。
    ///
    /// `source_type` はソースのカラムの型であり、identity transform のパーティションの型を
    /// 決める。identity transform では Int64 か String、ほかの値 transform では Int64 で
    /// なければならない。
    pub fn user_column(
        source_id: i32,
        transform: PartitionTransform,
        source_type: DataType,
    ) -> Self {
        Self {
            source_id,
            transform,
            value_kind: value_kind_of(transform, source_type),
        }
    }

    /// ユーザーのカラムの Int64 値を使う identity transform のフィールドを作る。
    pub fn identity(source_id: i32) -> Self {
        Self::user_column(source_id, PartitionTransform::Identity, DataType::Int64)
    }

    /// ユーザーのカラムの String 値を使う identity transform のフィールドを作る。
    pub fn string_identity(source_id: i32) -> Self {
        Self::user_column(source_id, PartitionTransform::Identity, DataType::String)
    }

    /// ユーザーのカラムの Int64 値を使う bucket transform のフィールドを作る。
    pub fn bucket(source_id: i32, buckets: u32) -> Self {
        Self::user_column(
            source_id,
            PartitionTransform::Bucket(buckets),
            DataType::Int64,
        )
    }

    /// ユーザーのカラムの Int64 値を使う void transform のフィールドを作る。
    pub fn void(source_id: i32) -> Self {
        Self::user_column(source_id, PartitionTransform::Void, DataType::Int64)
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
/// 扱う。パーティションのフィールド名と field ID は spec 単体では決まらず、履歴全体で共有する
/// ため、`partition_field_ids` が決める。
///
/// エンジンが行の振り分けに使う [`crate::partition::PartitionSpec`] とは別の型である。
/// こちらは Iceberg のメタデータに書く layout であり、ソースのカラムの型から partition 値の
/// 型まで決める。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionLayout {
    /// パーティションのフィールド。空にはならない。
    fields: Vec<PartitionField>,
}

impl PartitionLayout {
    /// フィールドの並びから spec を作る。
    pub fn new(fields: Vec<PartitionField>) -> Self {
        debug_assert!(
            !fields.is_empty(),
            "never happens: a partition spec has at least one field"
        );
        Self { fields }
    }

    /// フィールドの並びを検証してから spec を作る。
    ///
    /// フィールドは 1 つ以上 [`crate::partition_path::MAX_PARTITION_FIELDS`] 以下であり、
    /// 受け付けた時刻を使う時間 transform のフィールドは 1 つまでである。同じソースと
    /// transform の組を 2 回書くと、partition field ID と Avro のフィールド名が重複した
    /// 仕様違反の metadata になるため拒否する。
    pub fn try_new(fields: Vec<PartitionField>) -> Result<Self, String> {
        // 空の並びも検証で拒否するため、`new` の debug_assert を通さずに組み立てる
        let layout = Self { fields };
        validate_partition_layout(&layout)?;
        Ok(layout)
    }

    /// 受け付けた時刻の開始位置を使う時間 transform 1 つで分ける spec を作る。
    ///
    /// テストで使う。実際のテーブルでは、ソースの field ID を指定する。
    #[cfg(test)]
    pub fn time(transform: PartitionTransform) -> Self {
        Self::time_with_source_id(transform, PARTITION_COLUMN_ID)
    }

    /// パーティション用カラムの field ID を指定して時間 transform 1 つの spec を作る。
    ///
    /// `source_id` には列の位置ではなく [`ResolvedSchema::partition_column_id`] を渡す。
    /// 引数の条件と検証のタイミングは [`PartitionField::time_with_source_id`] と同じである。
    pub fn time_with_source_id(transform: PartitionTransform, source_id: i32) -> Self {
        Self::new(alloc::vec![PartitionField::time_with_source_id(
            transform, source_id
        )])
    }

    /// ユーザーのカラムの値を使う値 transform 1 つで分ける spec を作る。
    pub fn user_column(
        source_id: i32,
        transform: PartitionTransform,
        source_type: DataType,
    ) -> Self {
        Self::new(alloc::vec![PartitionField::user_column(
            source_id,
            transform,
            source_type,
        )])
    }

    /// ユーザーのカラムの Int64 値を使う identity transform の spec を作る。
    pub fn identity(source_id: i32) -> Self {
        Self::new(alloc::vec![PartitionField::identity(source_id)])
    }

    /// ユーザーのカラムの String 値を使う identity transform の spec を作る。
    pub fn string_identity(source_id: i32) -> Self {
        Self::new(alloc::vec![PartitionField::string_identity(source_id)])
    }

    /// ユーザーのカラムの Int64 値を使う bucket transform の spec を作る。
    pub fn bucket(source_id: i32, buckets: u32) -> Self {
        Self::new(alloc::vec![PartitionField::bucket(source_id, buckets)])
    }

    /// ユーザーのカラムの Int64 値を使う void transform の spec を作る。
    pub fn void(source_id: i32) -> Self {
        Self::new(alloc::vec![PartitionField::void(source_id)])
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
    /// [`PartitionLayout::fields`] の各フィールドの [`PartitionField::value_kind`] を使う。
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

/// partition spec 1 つ分のフィールドが、Iceberg の metadata.json に書ける形か確かめる。
///
/// 同じソースと transform の組を 2 回書くと、履歴全体で共有する partition field ID が
/// 重複し、Avro のフィールド名も重複する。時間 transform を 2 つ以上書くと、リテンションが
/// どのウィンドウで期限切れを判定するか決められない。どちらも metadata の仕様違反になるため、
/// 公開 API から組み立てる前に拒否する。
fn validate_partition_layout(partition: &PartitionLayout) -> Result<(), String> {
    let fields = partition.fields();
    if fields.is_empty() {
        return Err(String::from(
            "an iceberg partition spec requires at least one field",
        ));
    }
    if fields.len() > crate::partition_path::MAX_PARTITION_FIELDS {
        return Err(format!(
            "an iceberg partition spec has too many fields: fields={}",
            fields.len()
        ));
    }
    if fields
        .iter()
        .filter(|field| !field.uses_user_column())
        .count()
        > 1
    {
        return Err(String::from(
            "an iceberg partition spec allows at most one time transform",
        ));
    }
    for (index, field) in fields.iter().enumerate() {
        // Rust の呼び出し元は名前のパースを経ずに Bucket を組み立てられる。
        if let PartitionTransform::Bucket(count) = field.transform
            && !(1..=MAX_TRANSFORM_PARAMETER).contains(&count)
        {
            return Err(format!(
                "invalid iceberg bucket count: expected=1..={MAX_TRANSFORM_PARAMETER}, actual={count}"
            ));
        }
        if fields[..index].iter().any(|previous| {
            previous.source_id == field.source_id && previous.transform == field.transform
        }) {
            return Err(format!(
                "an iceberg partition spec has a duplicate field: source-id={}, transform={}",
                field.source_id,
                field.transform.name()
            ));
        }
    }
    Ok(())
}

/// partition spec の履歴をすべて検証する。source-id は列の位置ではなく、スキーマの
/// field ID を指す。時間 transform のソースはパーティション用カラムだけに限る。
pub(crate) fn validate_partition_layouts(
    partitions: &[PartitionLayout],
    schema: &ResolvedSchema,
) -> Result<(), String> {
    let partition_column_id = schema.partition_column_id();
    if partitions.is_empty() {
        return Err(String::from(
            "an iceberg partition spec history requires at least one spec",
        ));
    }
    for partition in partitions {
        validate_partition_layout(partition)?;
        for field in partition.fields() {
            let expected = if field.transform.is_time() {
                if field.source_id != partition_column_id {
                    return Err(format!(
                        "iceberg time transform must use the partition column: expected={partition_column_id}, actual={}",
                        field.source_id
                    ));
                }
                PartitionValueKind::Int
            } else {
                let source = schema
                    .fields()
                    .iter()
                    .find(|source| source.field_id() == field.source_id)
                    .ok_or_else(|| {
                        format!(
                            "unknown iceberg partition source-id: id={}",
                            field.source_id
                        )
                    })?;
                let actual = source.data_type();
                if actual != DataType::Int64 && !(field.is_identity() && actual == DataType::String)
                {
                    let supported = if field.is_identity() {
                        "Int64 or String"
                    } else {
                        "Int64"
                    };
                    return Err(format!(
                        "unsupported iceberg partition source type: source-id={}, transform={}, expected={supported}, actual={actual:?}",
                        field.source_id,
                        field.transform.name()
                    ));
                }
                value_kind_of(field.transform, actual)
            };
            // manifest の Avro 型には宣言値を使うため、ソースと transform による結果型と照合する。
            if field.value_kind != expected {
                return Err(format!(
                    "invalid iceberg partition value kind: source-id={}, transform={}, expected={expected:?}, actual={:?}",
                    field.source_id,
                    field.transform.name(),
                    field.value_kind
                ));
            }
        }
    }
    Ok(())
}

/// partition spec に書く、パーティションのフィールド名の接頭辞。
const PARTITION_FIELD_NAME_PREFIX: &str = "_ake_partition_";

/// field ID から、partition spec に書くパーティションのフィールド名を作る。
///
/// 名前は `_ake_partition_<field-id>` であり、Avro の識別子規則
/// (`[A-Za-z_][A-Za-z0-9_]*`) を満たす。field ID はテーブル全体で一意であるため、名前も
/// 一意になる。ユーザーのカラム名 (非 ASCII やハイフンを含み得る) を Avro の名前として
/// 書かないため、この形にする。
pub(crate) fn partition_field_name(field_id: i32) -> String {
    format!("{PARTITION_FIELD_NAME_PREFIX}{field_id}")
}

/// spec の履歴の、各 spec のパーティションの field ID を返す。
///
/// Iceberg の仕様では、partition field ID はテーブル全体で一意であり、同じフィールド
/// (source-id と transform の組) には同じ ID を使う。履歴を spec ID の昇順にたどり、
/// 既に現れた組にはその ID を再利用し、新しい組だけ [`PARTITION_FIELD_ID`] から順に
/// 採番する。`last-partition-id` は、割り当てた ID の最大値である。
pub(crate) fn partition_field_ids(specs: &[PartitionLayout]) -> PartitionFieldIds {
    let mut assigned: alloc::collections::BTreeMap<(i32, String), i32> =
        alloc::collections::BTreeMap::new();
    let mut next = PARTITION_FIELD_ID;
    let mut per_spec = Vec::new();
    for spec in specs {
        let mut field_ids = Vec::new();
        for field in spec.fields() {
            let key = (field.source_id, field.transform.name());
            let field_id = match assigned.get(&key) {
                Some(field_id) => *field_id,
                None => {
                    let field_id = next;
                    next = next
                        .checked_add(1)
                        .expect("never fails: partition field ids fit in i32");
                    assigned.insert(key, field_id);
                    field_id
                }
            };
            field_ids.push(field_id);
        }
        per_spec.push(field_ids);
    }
    PartitionFieldIds { per_spec }
}

/// 指定した spec ごとの field ID を使って、partition spec の履歴を作る。
///
/// リモートカタログの partition spec をそのまま使う場合に使う。field ID は正の値で
/// 重複してはならない。spec の数と field の数が一致しない場合はエラーを返す。
pub(crate) fn partition_field_ids_explicit(
    specs: &[PartitionLayout],
    per_spec: Vec<Vec<i32>>,
) -> Result<PartitionFieldIds, String> {
    if specs.len() != per_spec.len() {
        return Err(String::from(
            "iceberg partition field ids must have one entry per spec",
        ));
    }
    let mut seen = BTreeSet::new();
    for (spec, field_ids) in specs.iter().zip(&per_spec) {
        if spec.fields().len() != field_ids.len() {
            return Err(String::from(
                "iceberg partition field ids must match the number of partition fields",
            ));
        }
        for field_id in field_ids {
            if *field_id <= 0 {
                return Err(format!("invalid iceberg partition field id: id={field_id}"));
            }
            if !seen.insert(*field_id) {
                return Err(format!(
                    "iceberg partition field ids are not unique: id={field_id}"
                ));
            }
        }
    }
    Ok(PartitionFieldIds { per_spec })
}

/// spec の履歴の、spec ごとの partition field ID。
pub(crate) struct PartitionFieldIds {
    /// spec ID の昇順に並ぶ、spec ごとの field ID。
    per_spec: Vec<Vec<i32>>,
}

impl PartitionFieldIds {
    /// 指定した spec の field ID を返す。
    pub(crate) fn of(&self, spec_id: usize) -> &[i32] {
        self.per_spec
            .get(spec_id)
            .expect("never fails: the spec id is an index of the history")
    }

    /// spec ID の昇順に並ぶ、spec ごとの field ID を返す。
    pub(crate) fn per_spec(&self) -> &[Vec<i32>] {
        &self.per_spec
    }

    /// 履歴のすべてのフィールドの、最大の field ID を返す。履歴が空なら `None`。
    pub(crate) fn last(&self) -> Option<i32> {
        self.per_spec.iter().flatten().max().copied()
    }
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
        DataType::Date => "date",
        DataType::Time => "time",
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
        "date" => Some(DataType::Date),
        "time" => Some(DataType::Time),
        "variant" => Some(DataType::Variant),
        _ => None,
    }
}

/// スキーマの内容から schema ID を作る。
///
/// 同じ論理定義からは同じ ID を作る。ハッシュを使うため ID の順序に意味はなく、
/// 保持する異なるスキーマと ID が衝突した場合はスナップショットの生成時に拒否する。
pub(crate) fn schema_id<Id: Copy>(fields: &[Field<Id>]) -> i32 {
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

/// テストの既定のスキーマで使う、パーティション用カラムの field ID。
#[cfg(test)]
pub(crate) const PARTITION_COLUMN_ID: i32 = 3;

/// テストで使うカラム定義からテーブルのスキーマを作る。
#[cfg(test)]
pub(crate) fn test_schema(fields: &[Field]) -> ResolvedSchema {
    let schema = Schema::new(fields.to_vec()).expect("スキーマは正しい");
    resolve_field_ids(schema, None, None).expect("テスト用の ID を決められる")
}

/// テスト用のユーザーのカラム定義と、パーティション用のカラムを並べたスキーマを作る。
#[cfg(test)]
pub(crate) fn schema_json(fields: &[Field]) -> String {
    schema_json_with_ids(&test_schema(fields), schema_id(fields))
}

/// 確定したカラムの ID と指定されたスキーマ ID で Iceberg のスキーマを作る。
pub(crate) fn schema_json_with_ids(schema: &ResolvedSchema, schema_id: i32) -> String {
    nojson::json(|f| {
        f.object(|o| {
            o.member("type", "struct")?;
            o.member("schema-id", schema_id)?;
            o.member(
                "fields",
                nojson::array(|a| {
                    for field in schema.fields() {
                        a.element(nojson::object(|f| {
                            f.member("id", field.field_id())?;
                            f.member("name", field.name())?;
                            f.member("required", !field.is_nullable())?;
                            f.member("type", iceberg_type_name(field.data_type()))
                        }))?;
                    }
                    a.element(nojson::object(|f| {
                        f.member("id", schema.partition_column_id())?;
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
/// `field_ids` は spec のフィールドの並びと同じ順の field ID である。フィールド名は field ID
/// から決める。フィールドの並び順は spec の並び順と同じであり、manifest の partition タプルの
/// 並び順と一致する。
pub(crate) fn partition_fields_json_with_ids(
    partition: &PartitionLayout,
    field_ids: &[i32],
) -> String {
    debug_assert_eq!(
        partition.fields().len(),
        field_ids.len(),
        "never happens: every partition field has a field id"
    );
    nojson::json(|f| {
        f.array(|a| {
            for (field, field_id) in partition.fields().iter().zip(field_ids) {
                a.element(nojson::object(|o| {
                    o.member("source-id", field.source_id)?;
                    o.member("field-id", *field_id)?;
                    o.member("name", partition_field_name(*field_id))?;
                    o.member("transform", field.transform.name())
                }))?;
            }
            Ok(())
        })
    })
    .to_string()
}

/// テスト用に、spec 1 つ分の fields 配列を、履歴の先頭の spec として作る。
#[cfg(test)]
pub(crate) fn partition_fields_json(partition: &PartitionLayout) -> String {
    let field_ids = partition_field_ids(core::slice::from_ref(partition));
    partition_fields_json_with_ids(partition, field_ids.of(0))
}

/// metadata.json に書く、partition spec の履歴を返す。
///
/// spec ID は履歴の添字である。それぞれの spec の fields は、テーブル全体で一意な
/// partition field ID を持つ。
#[cfg(test)]
pub(crate) fn partition_specs_json(specs: &[PartitionLayout]) -> String {
    let field_ids = partition_field_ids(specs);
    partition_specs_json_with_field_ids(specs, &field_ids)
}

/// 指定した partition field ID を使って、metadata.json に書く partition spec の履歴を返す。
pub(crate) fn partition_specs_json_with_field_ids(
    specs: &[PartitionLayout],
    field_ids: &PartitionFieldIds,
) -> String {
    nojson::json(|f| {
        f.array(|a| {
            for (spec_id, (spec, spec_field_ids)) in
                specs.iter().zip(field_ids.per_spec()).enumerate()
            {
                let fields = partition_fields_json_with_ids(spec, spec_field_ids);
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
#[cfg(test)]
pub(crate) fn name_mapping_json(fields: &[Field]) -> String {
    name_mapping_json_with_ids(&test_schema(fields))
}

/// パーティション用カラムを含む確定した ID で、名前の対応表を作る。
pub(crate) fn name_mapping_json_with_ids(schema: &ResolvedSchema) -> String {
    nojson::json(|f| {
        f.array(|a| {
            for field in schema.fields() {
                a.element(nojson::object(|o| {
                    o.member("field-id", field.field_id())?;
                    o.member("names", nojson::array(|names| names.element(field.name())))
                }))?;
            }
            a.element(nojson::object(|o| {
                o.member("field-id", schema.partition_column_id())?;
                o.member(
                    "names",
                    nojson::array(|names| names.element(PARTITION_COLUMN_NAME)),
                )
            }))
        })
    })
    .to_string()
}

/// JSON の値の並びから、ユーザーのカラム定義とパーティション用カラムの field ID を読む。
///
/// 最後のパーティション用カラムは除いて返す。ユーザーのカラムの field ID は、記録された
/// 値をそのまま返す。並びは field ID の順と一致している必要はない。
pub(crate) fn parse_fields(fields: RawJsonValue<'_, '_>) -> Result<ResolvedSchema, String> {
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
    let partition_column_id = i32::try_from(partition_id).map_err(|_| {
        format!("invalid iceberg schema: invalid partition column field id: id={partition_id}")
    })?;
    let mut result = Vec::new();
    for (index, entry) in user_fields.iter().enumerate() {
        let id: i64 = required(*entry, "id")?;
        let id = i32::try_from(id).map_err(|_| {
            format!(
                "invalid iceberg schema: invalid field id: index={}, id={id}",
                index + 1
            )
        })?;
        let name: String = required(*entry, "name")?;
        let required_flag: bool = required(*entry, "required")?;
        let type_name: String = required(*entry, "type")?;
        let data_type = parquet_data_type(&type_name)
            .ok_or_else(|| format!("unsupported iceberg column type: type={type_name}"))?;
        let field = if required_flag {
            Field::new(name, data_type)
        } else {
            Field::nullable(name, data_type)
        };
        result.push(field.with_field_id(id));
    }
    resolve_field_ids(
        Schema::new(result).map_err(text_error)?,
        Some(partition_column_id),
        None,
    )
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
        MAX_FIELD_ID, MAX_TRANSFORM_PARAMETER, PARTITION_COLUMN_ID, PARTITION_COLUMN_NAME,
        PartitionField, PartitionLayout, PartitionTransform, PartitionValueKind, name_mapping_json,
        name_mapping_json_with_ids, parse_fields, partition_field_ids,
        partition_field_ids_explicit, partition_field_name, partition_fields_json,
        partition_specs_json_with_field_ids, resolve_field_ids, schema_id, schema_json,
        schema_json_with_ids, test_schema, validate_field_ids,
    };
    use crate::parquet::schema::{DataType, Field, Schema};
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

    fn input(fields: &[Field]) -> Schema {
        Schema::new(fields.to_vec()).expect("テストのカラム定義は正しい")
    }

    /// Iceberg のメタデータ用に予約された範囲は、指定しても自動採番でも使えない。
    /// 一方、予約範囲の直前の ID まで使ったテーブルを開き直すことはできる。
    #[test]
    fn field_ids_stop_before_the_reserved_range() {
        let fields = user_fields();
        let last = 2_147_483_447;
        assert_eq!(MAX_FIELD_ID, last);
        for id in [i32::MIN, -1, 0, last + 1, i32::MAX] {
            let invalid = [fields[0].clone().with_field_id(id)];
            assert!(resolve_field_ids(input(&invalid), Some(1), None).is_err());
            assert!(resolve_field_ids(input(&fields), Some(id), None).is_err());
            // 確定済みのスキーマからは不正な ID を出力できないので、入力を直接作る。
            let text = format!(
                r#"{{"fields":[{{"id":{id},"name":"id","required":true,"type":"int"}},{{"id":1,"name":"_ake_partition_start","required":false,"type":"timestamptz"}}]}}"#
            );
            let json = RawJson::parse(&text).expect("JSON は正しい");
            let entries = json
                .value()
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields が必須である");
            assert!(
                parse_fields(entries).is_err(),
                "予約または不正な ID を読み込んだ: id={id}"
            );
        }
        let at_limit = [fields[0].clone().with_field_id(last)];
        let previous =
            resolve_field_ids(input(&at_limit), Some(1), None).expect("上限値を指定できる");
        assert!(resolve_field_ids(input(&at_limit), Some(1), Some(&previous)).is_ok());
        assert!(resolve_field_ids(input(&at_limit), None, None).is_err());
        assert!(resolve_field_ids(input(&fields), None, Some(&previous)).is_err());
        let near_limit = [fields[0].clone().with_field_id(last - 1)];
        assert_eq!(test_schema(&near_limit).partition_column_id(), last);
        let previous =
            resolve_field_ids(input(&near_limit), Some(1), None).expect("既存の ID は正しい");
        let extended =
            resolve_field_ids(input(&fields), None, Some(&previous)).expect("最後の ID を使える");
        assert_eq!(extended.fields()[1].field_id(), last);
        let invalid = [fields[0].clone(), fields[1].clone().with_field_id(last + 1)];
        assert!(resolve_field_ids(input(&invalid), None, Some(&previous)).is_err());
    }

    /// ID の飛び番は既存列の予約として扱うため、追加する列に小さい未使用の ID を指定しても拒否する。
    #[test]
    fn extension_cannot_change_or_reuse_an_existing_id() {
        let fields = user_fields();
        let old = [fields[0].clone().with_field_id(10)];
        let previous = resolve_field_ids(input(&old), Some(30), None).expect("既存の ID は正しい");
        assert!(resolve_field_ids(input(&fields), Some(20), Some(&previous)).is_err());
        let changed = input(&[fields[0].clone().with_field_id(11)]);
        assert!(resolve_field_ids(changed, None, Some(&previous)).is_err());
        for id in [1, 10, 20, 30] {
            let additional = [fields[0].clone(), fields[1].clone().with_field_id(id)];
            assert!(resolve_field_ids(input(&additional), None, Some(&previous)).is_err());
        }
        let additional = [fields[0].clone(), fields[1].clone().with_field_id(40)];
        let resolved = resolve_field_ids(input(&additional), None, Some(&previous))
            .expect("最大 ID より大きい");
        assert_eq!(resolved.partition_column_id(), 30);
        assert_eq!(resolved.fields()[0].field_id(), 10);
        assert_eq!(resolved.fields()[1].field_id(), 40);
    }

    /// 追加するカラムの採番は左から順に行い、後ろに明示された ID は先に予約しない。
    #[test]
    fn extension_checks_ids_in_column_order() {
        let fields = user_fields();
        let old = [fields[0].clone().with_field_id(10)];
        let previous = resolve_field_ids(input(&old), Some(30), None).expect("既存の ID は正しい");
        let last = Field::nullable("comment", DataType::String);
        let mut added = vec![
            fields[0].clone(),
            fields[1].clone().with_field_id(40),
            last.clone(),
        ];
        let resolved = resolve_field_ids(input(&added), None, Some(&previous))
            .expect("明示した ID の次を採番できる");
        assert_eq!(resolved.fields()[2].field_id(), 41);

        // どちらも変更前の最大 ID を超えるが、追加順が降順なら拒否する。
        added[2] = last.clone().with_field_id(39);
        assert!(resolve_field_ids(input(&added), None, Some(&previous)).is_err());
        // 追加の先頭で 31 を自動採番するので、その後に 31 は明示できない。
        added[1] = fields[1].clone();
        added[2] = last.with_field_id(31);
        assert!(resolve_field_ids(input(&added), None, Some(&previous)).is_err());
        // 新規作成では逆に、後ろに明示した ID も含めた最大値の次から採番する。
        let created = resolve_field_ids(input(&added), Some(30), None).expect("新規に作成できる");
        assert_eq!(created.fields()[0].field_id(), 32);
        assert_eq!(created.fields()[1].field_id(), 33);
        assert_eq!(created.fields()[2].field_id(), 31);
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

    /// field ID と schema ID を明示して、リモートのスキーマと同じ形を書ける。
    #[test]
    fn schema_json_uses_explicit_field_ids() {
        let fields = vec![
            Field::new("id", DataType::Int32).with_field_id(10),
            Field::nullable("label", DataType::String).with_field_id(20),
        ];
        let schema =
            resolve_field_ids(input(&fields), Some(30), None).expect("明示した ID は正しい");
        assert_eq!(
            schema_json_with_ids(&schema, 7),
            "{\"type\":\"struct\",\"schema-id\":7,\"fields\":[{\"id\":10,\"name\":\"id\",\"required\":true,\"type\":\"int\"},{\"id\":20,\"name\":\"label\",\"required\":false,\"type\":\"string\"},{\"id\":30,\"name\":\"_ake_partition_start\",\"required\":false,\"type\":\"timestamptz\"}]}"
        );
        assert_eq!(
            name_mapping_json_with_ids(&schema),
            "[{\"field-id\":10,\"names\":[\"id\"]},{\"field-id\":20,\"names\":[\"label\"]},{\"field-id\":30,\"names\":[\"_ake_partition_start\"]}]"
        );
        assert!(validate_field_ids(&fields, Some(30)).is_ok());
        // パーティション用カラムと同じ field ID は拒否する
        assert!(validate_field_ids(&fields, Some(20)).is_err());
    }

    /// リモートの partition field ID を明示して、partition spec の履歴を書ける。
    #[test]
    fn explicit_partition_field_ids_are_used() {
        let layout = PartitionLayout::new(vec![PartitionField::time_with_source_id(
            PartitionTransform::Hour,
            30,
        )]);
        let ids = partition_field_ids_explicit(core::slice::from_ref(&layout), vec![vec![1005]])
            .expect("明示した field ID を使える");
        assert_eq!(ids.of(0), &[1005]);
        assert_eq!(ids.last(), Some(1005));
        assert_eq!(
            partition_specs_json_with_field_ids(core::slice::from_ref(&layout), &ids),
            "[{\"spec-id\":0,\"fields\":[{\"source-id\":30,\"field-id\":1005,\"name\":\"_ake_partition_1005\",\"transform\":\"hour\"}]}]"
        );
        // パーティションのフィールド数と field ID の数が違う場合は拒否する
        assert!(partition_field_ids_explicit(&[layout], vec![vec![1005, 1006]]).is_err());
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
            partition_fields_json(&PartitionLayout::time(PartitionTransform::Hour)),
            format!(
                "[{{\"source-id\":{PARTITION_COLUMN_ID},\"field-id\":1000,\"name\":\"_ake_partition_1000\",\"transform\":\"hour\"}}]"
            )
        );
        assert_eq!(
            partition_fields_json(&PartitionLayout::time(PartitionTransform::Day)),
            format!(
                "[{{\"source-id\":{PARTITION_COLUMN_ID},\"field-id\":1000,\"name\":\"_ake_partition_1000\",\"transform\":\"day\"}}]"
            )
        );
        assert_eq!(
            partition_fields_json(&PartitionLayout::time(PartitionTransform::Month)),
            format!(
                "[{{\"source-id\":{PARTITION_COLUMN_ID},\"field-id\":1000,\"name\":\"_ake_partition_1000\",\"transform\":\"month\"}}]"
            )
        );
    }

    /// 履歴の中で同じフィールドには同じ field ID を再利用し、新しいフィールドだけ採番する。
    ///
    /// 根拠: Apache Iceberg Table Spec の "Partitioning" 節。partition field ID はテーブル
    /// 全体で一意であり、同じ partition field (source-id と transform の組) には同じ ID を
    /// 使う。仕様はバージョン付きだが、将来変更される可能性がある。
    #[test]
    fn partition_field_ids_are_reused_across_the_history() {
        let hourly = PartitionLayout::time(PartitionTransform::Hour);
        let hourly_with_kind = PartitionLayout::new(vec![
            PartitionField::time(PartitionTransform::Hour),
            PartitionField::identity(2),
        ]);
        // 時間 transform だけに戻した spec は、spec 0 のフィールドと同じ ID を使う
        let hourly_again = PartitionLayout::time(PartitionTransform::Hour);
        let specs = [hourly, hourly_with_kind.clone(), hourly_again];
        let field_ids = partition_field_ids(&specs);
        assert_eq!(
            field_ids.per_spec(),
            &[vec![1000], vec![1000, 1001], vec![1000]],
            "同じフィールドの field ID を再利用していない"
        );
        assert_eq!(field_ids.last(), Some(1001), "last-partition-id が違う");

        // 履歴に現れない新しいフィールドは、最後の ID の次から採番する
        let with_label = PartitionLayout::new(vec![
            PartitionField::time(PartitionTransform::Day),
            PartitionField::string_identity(3),
            PartitionField::identity(1),
        ]);
        let field_ids = partition_field_ids(&[hourly_with_kind, with_label]);
        assert_eq!(
            field_ids.per_spec(),
            &[vec![1000, 1001], vec![1002, 1003, 1004]]
        );
    }

    /// パーティションのフィールド名は Avro の識別子規則を満たし、field ID から決まる。
    ///
    /// ユーザーのカラム名をそのまま使うと、非 ASCII やハイフンを含む名前が Avro の
    /// フィールド名として不正になる。名前は field ID だけで決める。
    #[test]
    fn partition_field_names_are_avro_safe() {
        for field_id in [1000, 1001, 123_456, i32::MAX] {
            let name = partition_field_name(field_id);
            assert_eq!(name, format!("_ake_partition_{field_id}"));
            let mut characters = name.chars();
            let first = characters.next().expect("名前は空でない");
            assert!(
                first == '_' || first.is_ascii_alphabetic(),
                "Avro の識別子の先頭として不正: name={name}"
            );
            assert!(
                characters.all(|character| character == '_' || character.is_ascii_alphanumeric()),
                "Avro の識別子として不正: name={name}"
            );
        }
    }

    /// identity transform の partition spec は、ソースのカラムの field ID と、field ID から作った名前を使う。
    #[test]
    fn identity_partition_fields_use_the_source_column_field_id() {
        assert_eq!(
            partition_fields_json(&PartitionLayout::identity(2)),
            "[{\"source-id\":2,\"field-id\":1000,\"name\":\"_ake_partition_1000\",\"transform\":\"identity\"}]"
        );
        assert!(PartitionLayout::identity(2).is_identity());
        assert!(!PartitionLayout::time(PartitionTransform::Day).is_identity());
    }

    /// String の identity transform の spec は、パーティションの型が string になる。
    #[test]
    fn string_identity_partition_uses_the_string_value_kind() {
        let spec = PartitionLayout::string_identity(2);
        assert_eq!(
            partition_fields_json(&spec),
            "[{\"source-id\":2,\"field-id\":1000,\"name\":\"_ake_partition_1000\",\"transform\":\"identity\"}]"
        );
        assert_eq!(spec.value_kind(), PartitionValueKind::String);
        // Int64 の identity transform は long のままである
        assert_eq!(
            PartitionLayout::identity(2).value_kind(),
            PartitionValueKind::Long
        );
        // ほかの transform の型も変えない
        assert_eq!(
            PartitionLayout::time(PartitionTransform::Hour).value_kind(),
            PartitionValueKind::Int
        );
        assert_eq!(
            PartitionLayout::bucket(2, 16).value_kind(),
            PartitionValueKind::Int
        );
        assert_eq!(
            PartitionLayout::void(2).value_kind(),
            PartitionValueKind::Void
        );
    }

    /// bucket / void の partition spec は、transform とソースを使い、名前は field ID から作る。
    #[test]
    fn value_partition_fields_use_the_transform() {
        assert_eq!(
            partition_fields_json(&PartitionLayout::bucket(2, 16)),
            "[{\"source-id\":2,\"field-id\":1000,\"name\":\"_ake_partition_1000\",\"transform\":\"bucket[16]\"}]"
        );
        assert_eq!(
            partition_fields_json(&PartitionLayout::void(2)),
            "[{\"source-id\":2,\"field-id\":1000,\"name\":\"_ake_partition_1000\",\"transform\":\"void\"}]"
        );
        assert!(PartitionLayout::bucket(2, 16).uses_user_column());
        assert!(PartitionLayout::void(2).uses_user_column());
        assert!(!PartitionLayout::void(2).is_identity());
    }

    /// 値 transform のパーティションのフィールドだけが NULL を取り得る。
    #[test]
    fn only_value_partition_fields_accept_null() {
        // 時間 transform のソースは Ake が作る合成カラムであり、NULL にならない
        assert!(!PartitionLayout::time(PartitionTransform::Hour).partition_field_is_nullable());
        assert!(!PartitionLayout::time(PartitionTransform::Hour).has_null_partition());
        for spec in [
            PartitionLayout::identity(2),
            PartitionLayout::string_identity(2),
            PartitionLayout::bucket(2, 16),
            PartitionLayout::void(2),
        ] {
            assert!(
                spec.partition_field_is_nullable(),
                "値 transform のパーティションのフィールドが NULL を取り得ない: transform={}",
                spec.fields()[0].transform.name()
            );
        }
        // void transform はすべての行を 1 つのパーティションへ送るため、NULL のパーティションを
        // transform の結果としては持たない
        assert!(!PartitionLayout::void(2).has_null_partition());
        for spec in [
            PartitionLayout::identity(2),
            PartitionLayout::string_identity(2),
            PartitionLayout::bucket(2, 16),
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
        assert_eq!(fields.partition_column_id(), PARTITION_COLUMN_ID);
        assert_eq!(fields, test_schema(&user_fields()));
        assert_eq!(fields.fields().last().map(Field::name), Some("label"));
        assert_ne!(
            fields.fields().last().map(Field::name),
            Some(PARTITION_COLUMN_NAME)
        );
    }

    /// 日付と時刻のカラムも、Iceberg の型名として往復する。
    #[test]
    fn parse_fields_round_trips_date_and_time_columns() {
        let fields = vec![
            Field::new("day", DataType::Date),
            Field::nullable("clock", DataType::Time),
        ];
        let schema = schema_json(&fields);
        assert!(
            schema.contains(r#""name":"day","required":true,"type":"date""#),
            "日付が date として書かれていない: {schema}"
        );
        assert!(
            schema.contains(r#""name":"clock","required":false,"type":"time""#),
            "時刻が time として書かれていない: {schema}"
        );
        let json = RawJson::parse(&schema).expect("テストの JSON は正しい");
        let parsed = parse_fields(
            json.value()
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields は必須である"),
        )
        .expect("日付と時刻を読み直せる");
        assert_eq!(parsed, test_schema(&fields));
        // 日付と時刻は、同じ物理型の整数とは別の schema ID になる
        assert_ne!(
            schema_id(&[Field::new("day", DataType::Date)]),
            schema_id(&[Field::new("day", DataType::Int32)]),
            "日付と INT32 の schema ID が同じ"
        );
        assert_ne!(
            schema_id(&[Field::new("clock", DataType::Time)]),
            schema_id(&[Field::new("clock", DataType::Int64)]),
            "時刻と INT64 の schema ID が同じ"
        );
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

    /// 記録された field ID は、並びや値の大小によらずそのまま読む。
    #[test]
    fn parse_fields_keeps_recorded_field_ids() {
        let json = RawJson::parse(
            r#"{"fields":[{"id":10,"name":"id","required":true,"type":"int"},{"id":5,"name":"_ake_partition_start","required":false,"type":"timestamptz"}]}"#,
        )
        .expect("テストの JSON は正しい");
        let parsed = parse_fields(
            json.value()
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields は必須である"),
        )
        .expect("記録された field ID を読める");
        assert_eq!(parsed.partition_column_id(), 5);
        assert_eq!(parsed.fields()[0].field_id(), 10);
    }

    /// パーティション用カラムと重複する field ID は拒否する。
    #[test]
    fn parse_fields_rejects_duplicate_partition_field_id() {
        let json = RawJson::parse(
            r#"{"fields":[{"id":5,"name":"id","required":true,"type":"int"},{"id":5,"name":"_ake_partition_start","required":false,"type":"timestamptz"}]}"#,
        )
        .expect("テストの JSON は正しい");
        let error = parse_fields(
            json.value()
                .to_member("fields")
                .expect("fields がある")
                .required()
                .expect("fields は必須である"),
        )
        .expect_err("field ID が重複している");
        assert!(
            error.contains("field ids are not unique"),
            "実際のエラー: {error}"
        );
    }

    /// 同じ (source-id, transform) の組を 2 回持つ spec は構築できない。
    #[test]
    fn try_new_rejects_a_duplicate_partition_field() {
        let error = PartitionLayout::try_new(vec![
            PartitionField::identity(2),
            PartitionField::identity(2),
        ])
        .expect_err("重複したフィールドは拒否する");
        assert!(
            error.contains("duplicate field"),
            "重複として拒否されていない: error={error}"
        );
    }

    /// 時間 transform を 2 つ持つ spec は構築できない。
    #[test]
    fn try_new_rejects_two_time_transforms() {
        let error = PartitionLayout::try_new(vec![
            PartitionField::time(PartitionTransform::Hour),
            PartitionField::time(PartitionTransform::Day),
        ])
        .expect_err("時間 transform 2 つは拒否する");
        assert!(
            error.contains("at most one time transform"),
            "時間 transform の数として拒否されていない: error={error}"
        );
    }

    /// フィールドが 1 つも無い spec は構築できない。
    #[test]
    fn try_new_rejects_an_empty_partition_spec() {
        let error = PartitionLayout::try_new(Vec::new()).expect_err("空の spec は拒否する");
        assert!(
            error.contains("at least one field"),
            "空として拒否されていない: error={error}"
        );
    }
}
