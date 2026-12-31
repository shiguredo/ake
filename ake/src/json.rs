//! JSON を Variant の値や、テーブルへ追加するバッチへ変換する。
//!
//! JSON のテキストを 1 回だけパースし、数値は原文の文字列から直接変換する。
//! いったん浮動小数点数を経由すると、`9007199254740993` のような 53 bit を超える整数が
//! 丸められてしまうためである。
//!
//! # 行としての取り込み
//!
//! [`JsonMapping`] は、JSON のテキスト 1 件を 1 行にする方法を決める。
//!
//! - テキストの全体を、VARIANT のカラムに入れる
//! - 最上位のオブジェクトのキーのうち指定したものを、型付きのカラムにも写す
//!
//! 型付きのカラムは、時刻や種別のように検索の条件によく使う値のためのものである。
//! 写した値も VARIANT のカラムに残るため、元の表記 (時刻のオフセットなど) は失われない。
//!
//! 型付きのカラムのキーのうち指定したものは、VARIANT のカラムの `typed_value` としても
//! 書く (Shredding)。Shredding すると、そのキーの値は列指向の表現とカラム統計で読める
//! ようになる。根拠: Apache Parquet Format の VariantShredding.md。
//!
//! 根拠: RFC 8259 (The JavaScript Object Notation (JSON) Data Interchange Format) の
//! 4 節 (Objects) と 6 節 (Numbers)。この RFC が将来改訂された場合は見直す必要がある。

use alloc::collections::BTreeSet;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::parquet::column::{Column, ColumnBatch, Values, VariantValue};
use crate::parquet::schema::{DataType, Field, Schema, VariantShreddedField, VariantShredding};
use crate::parquet::variant::{self, Variant};
use nojson::{JsonParseError, JsonValueKind, RawJson, RawJsonValue};

use crate::error::Error;
use crate::timestamp;

/// 10 進数として保存できる整数の、絶対値の上限 (10 進数で 38 桁)。
const DECIMAL_MAX_MAGNITUDE: u128 = 10u128.pow(38) - 1;

/// JSON のテキストを Variant の値にする。
///
/// 値の対応は次のとおり。
///
/// - `null` / 真偽値 / 文字列 / 配列 / オブジェクトは、同じ種類の値になる
/// - 整数は、符号付き 64 bit に収まれば整数になる。収まらなければ、38 桁まで 10 進数になる
/// - 小数点または指数を含む数値は、64 bit 浮動小数点数になる
///
/// オブジェクトのフィールドは、テキストに現れた順に並ぶ。
///
/// 以下の場合はエラーを返す。
///
/// - JSON として正しくない、または配列とオブジェクトの入れ子が 128 段を超えている
///   ([`Error::InvalidJson`])
/// - 整数が 38 桁を超えている、または小数や指数表記の値が有限の浮動小数点数に収まらない
///   ([`Error::JsonNumberOutOfRange`])
/// - オブジェクトが同じキーを 2 つ以上持っている ([`Error::DuplicateJsonKey`])
///
/// RFC 8259 の 4 節は、キーが重複したオブジェクトの扱いを実装に委ねている。
/// Variant のオブジェクトは重複したキーを持てないため、どちらかを黙って捨てずに拒否する。
pub fn parse(text: &str) -> Result<Variant, Error> {
    let json = RawJson::parse(text).map_err(invalid_json)?;
    convert(json.value())
}

/// パース済みの JSON の値を Variant の値にする。
///
/// 入れ子の深さはパーサーが 128 段に制限しているため、再帰が際限なく深くなることはない。
fn convert(value: RawJsonValue<'_, '_>) -> Result<Variant, Error> {
    match value.kind() {
        JsonValueKind::Null => Ok(Variant::Null),
        JsonValueKind::Boolean => {
            let text = value.as_boolean_str().map_err(invalid_json)?;
            Ok(Variant::Boolean(text == "true"))
        }
        JsonValueKind::Integer => {
            let text = value.as_integer_str().map_err(invalid_json)?;
            convert_integer(text).ok_or(Error::JsonNumberOutOfRange {
                position: value.position(),
            })
        }
        JsonValueKind::Float => {
            let text = value.as_float_str().map_err(invalid_json)?;
            // 表現できないほど大きな値は無限大として解釈されるため、有限かどうかで確かめる
            match text.parse::<f64>() {
                Ok(number) if number.is_finite() => Ok(Variant::Double(number)),
                _ => Err(Error::JsonNumberOutOfRange {
                    position: value.position(),
                }),
            }
        }
        JsonValueKind::String => {
            let text = value.to_unquoted_string_str().map_err(invalid_json)?;
            Ok(Variant::String(text.into_owned()))
        }
        JsonValueKind::Array => {
            let mut elements = Vec::new();
            for element in value.to_array().map_err(invalid_json)? {
                elements.push(convert(element)?);
            }
            Ok(Variant::Array(elements))
        }
        JsonValueKind::Object => {
            let mut fields: Vec<(String, Variant)> = Vec::new();
            for (key, field) in value.to_object().map_err(invalid_json)? {
                let key = key.to_unquoted_string_str().map_err(invalid_json)?;
                fields.push((key.into_owned(), convert(field)?));
            }
            if has_duplicate_key(&fields) {
                // 重複があるときだけ、文書に現れる順にたどって最初に重複したキーを報告する
                let mut seen = BTreeSet::new();
                for (key, _) in &fields {
                    if !seen.insert(key.as_str()) {
                        return Err(Error::DuplicateJsonKey {
                            position: value.position(),
                            key: key.to_string(),
                        });
                    }
                }
            }
            Ok(Variant::Object(fields))
        }
    }
}

/// オブジェクトのフィールドに、同じキーが 2 つ以上あるかどうかを返す。
///
/// キーへの参照を整列して、隣り合うキーを比べる。重複がない通常の入力では、
/// キーごとに木の節を確保せずに確かめられる。
fn has_duplicate_key(fields: &[(String, Variant)]) -> bool {
    if fields.len() < 2 {
        return false;
    }
    let mut keys: Vec<&str> = fields.iter().map(|(key, _)| key.as_str()).collect();
    keys.sort_unstable();
    keys.windows(2).any(|pair| pair[0] == pair[1])
}

/// JSON の整数の文字列を Variant の値にする。保存できる範囲を超えている場合は `None` を返す。
///
/// 符号付き 64 bit に収まれば整数に、収まらなければ小数点以下の桁数が 0 の 10 進数にする。
fn convert_integer(text: &str) -> Option<Variant> {
    if let Ok(integer) = text.parse::<i64>() {
        return Some(Variant::Integer(integer));
    }
    // 符号付き 128 bit は 38 桁の整数をすべて表現できる。それより大きい値は解釈に失敗する
    let unscaled = text.parse::<i128>().ok()?;
    (unscaled.unsigned_abs() <= DECIMAL_MAX_MAGNITUDE)
        .then_some(Variant::Decimal { unscaled, scale: 0 })
}

/// パーサーのエラーを公開用のエラーへ変換する。
fn invalid_json(error: JsonParseError) -> Error {
    Error::InvalidJson {
        position: error.position(),
        message: error.to_string(),
    }
}

/// JSON の中での時刻の表記。
///
/// 数値が秒かミリ秒かは値から確実には区別できないため、推測せずにカラムごとに指定する。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampFormat {
    /// RFC 3339 の文字列 (`"2026-12-01T09:00:00.123+09:00"`)。
    ///
    /// 受け付ける形は [`timestamp::from_rfc3339`] と同じである。
    Rfc3339,
    /// 1970-01-01T00:00:00 (UTC) からの秒数を表す数値。小数を含んでよい。
    UnixSeconds,
    /// 1970-01-01T00:00:00 (UTC) からのミリ秒数を表す数値。小数を含んでよい。
    UnixMillis,
}

/// JSON の値を写す先の、カラムのデータ型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonType {
    /// 真偽値。JSON の真偽値だけを受け付ける。
    Boolean,
    /// 符号付き 64 bit 整数。小数点も指数も含まない JSON の数値だけを受け付ける。
    Int64,
    /// 64 bit 浮動小数点数。JSON の数値を受け付ける。
    ///
    /// 53 bit を超える整数は、最も近い浮動小数点数に丸められる。
    Float64,
    /// UTF-8 文字列。JSON の文字列だけを受け付ける。
    String,
    /// 時刻。指定した表記の値だけを受け付け、UTC のマイクロ秒として保存する。
    ///
    /// マイクロ秒より細かい桁は切り捨てる。
    Timestamp(TimestampFormat),
}

impl JsonType {
    /// 写す先のカラムのデータ型を返す。
    fn data_type(self) -> DataType {
        match self {
            JsonType::Boolean => DataType::Boolean,
            JsonType::Int64 => DataType::Int64,
            JsonType::Float64 => DataType::Float64,
            JsonType::String => DataType::String,
            JsonType::Timestamp(_) => DataType::Timestamp,
        }
    }

    /// Shredding した `typed_value` に書くデータ型を返す。
    ///
    /// 時刻は、Variant の値としては文字列や数値で持つ。仕様の `typed_value` の型は
    /// 時刻を表す整数になるため、Variant の値をそのまま切り出せない。対応しない場合は
    /// `None` を返す。
    fn shredded_data_type(self) -> Option<DataType> {
        match self {
            JsonType::Boolean => Some(DataType::Boolean),
            JsonType::Int64 => Some(DataType::Int64),
            JsonType::Float64 => Some(DataType::Float64),
            JsonType::String => Some(DataType::String),
            JsonType::Timestamp(_) => None,
        }
    }
}

/// JSON のキー 1 つから型付きのカラム 1 つへの対応。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonColumn {
    name: String,
    key: String,
    json_type: JsonType,
    nullable: bool,
}

impl JsonColumn {
    /// NULL を許容しないカラムへの対応を作る。
    ///
    /// キーがない行と、値が `null` の行はエラーになる。
    ///
    /// - `name`: 写す先のカラム名
    /// - `key`: 値を探す、最上位のオブジェクトのキー
    /// - `json_type`: 写す先のカラムのデータ型
    pub fn new(name: impl Into<String>, key: impl Into<String>, json_type: JsonType) -> Self {
        Self {
            name: name.into(),
            key: key.into(),
            json_type,
            nullable: false,
        }
    }

    /// NULL を許容するカラムへの対応を作る。
    ///
    /// キーがない行と、値が `null` の行は NULL になる。値の種類がデータ型に合わない行は、
    /// NULL にはならずエラーになる。
    pub fn nullable(name: impl Into<String>, key: impl Into<String>, json_type: JsonType) -> Self {
        Self {
            nullable: true,
            ..Self::new(name, key, json_type)
        }
    }

    /// 写す先のカラム名を返す。
    pub fn name(&self) -> &str {
        &self.name
    }

    /// 値を探す、最上位のオブジェクトのキーを返す。
    pub fn key(&self) -> &str {
        &self.key
    }

    /// 写す先のカラムのデータ型を返す。
    pub fn json_type(&self) -> JsonType {
        self.json_type
    }

    /// NULL を許容するかどうかを返す。
    pub fn is_nullable(&self) -> bool {
        self.nullable
    }
}

/// JSON のテキスト 1 件を 1 行にする方法。
///
/// 型付きのカラムと、テキストの全体を入れる VARIANT のカラムからなる。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonMapping {
    columns: Vec<JsonColumn>,
    /// VARIANT のカラムで Shredding するフィールドの定義。指定がなければ `None`。
    shredding: Option<VariantShredding>,
    schema: Schema,
}

impl JsonMapping {
    /// 型付きのカラムへの対応と、VARIANT のカラムの名前から作る。
    ///
    /// スキーマのカラムは、`columns` の順に型付きのカラムが並び、最後に VARIANT のカラムが並ぶ。
    /// `columns` は空でもよい。その場合は VARIANT のカラムだけのスキーマになる。
    ///
    /// カラム名が空である、または重複している場合は [`Error::Parquet`] を返す。
    pub fn new(columns: Vec<JsonColumn>, payload: impl Into<String>) -> Result<Self, Error> {
        Self::with_shredding(columns, payload, Vec::new())
    }

    /// Shredding するキーを指定して作る。
    ///
    /// `shredded` に並べたキーの値は、VARIANT のカラムの `typed_value` としても書き、列指向の
    /// 表現とカラム統計で読めるようにする。キーは `columns` で宣言した型付きのカラムのもの
    /// でなければならない。`shredded` は空でもよい。その場合は Shredding しない。
    ///
    /// 根拠: Apache Parquet Format の VariantShredding.md "Value Shredding" / "Objects"。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - 宣言していないキーを指定した
    /// - 同じキーを 2 つ以上指定した
    /// - 時刻のカラムのキーを指定した (Variant の値は時刻ではなく、文字列や数値で持つため)
    ///   ([`Error::InvalidJsonShredding`])
    /// - カラム名が空である、または重複している ([`Error::Parquet`])
    pub fn with_shredding(
        columns: Vec<JsonColumn>,
        payload: impl Into<String>,
        shredded: Vec<String>,
    ) -> Result<Self, Error> {
        let mut shredding = None;
        if !shredded.is_empty() {
            let mut fields = Vec::new();
            for (index, key) in shredded.iter().enumerate() {
                if shredded[..index].iter().any(|other| other == key) {
                    return Err(Error::InvalidJsonShredding {
                        key: key.clone(),
                        reason: "shredded keys are not unique",
                    });
                }
                let column = columns
                    .iter()
                    .find(|column| column.key == *key)
                    .ok_or_else(|| Error::InvalidJsonShredding {
                        key: key.clone(),
                        reason: "shredded key has no typed column",
                    })?;
                let data_type =
                    column
                        .json_type
                        .shredded_data_type()
                        .ok_or(Error::InvalidJsonShredding {
                            key: key.clone(),
                            reason: "shredded column type is not supported",
                        })?;
                fields.push(VariantShreddedField::new(key.clone(), data_type));
            }
            shredding =
                Some(VariantShredding::new(fields).map_err(|error| Error::Parquet { error })?);
        }

        let mut fields: Vec<Field> = columns
            .iter()
            .map(|column| {
                let data_type = column.json_type.data_type();
                if column.nullable {
                    Field::nullable(column.name.as_str(), data_type)
                } else {
                    Field::new(column.name.as_str(), data_type)
                }
            })
            .collect();
        // Shredding の定義は、VARIANT のカラムのスキーマに載せる
        let mut payload_field = Field::new(payload, DataType::Variant);
        if let Some(shredding) = &shredding {
            payload_field = payload_field
                .with_variant_shredding(shredding.clone())
                .map_err(|error| Error::Parquet { error })?;
        }
        fields.push(payload_field);
        let schema = Schema::new(fields).map_err(|error| Error::Parquet { error })?;
        Ok(Self {
            columns,
            shredding,
            schema,
        })
    }

    /// 型付きのカラムへの対応を返す。
    pub fn columns(&self) -> &[JsonColumn] {
        &self.columns
    }

    /// 取り込み先のテーブルのスキーマを返す。
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// 行のないバッチを作る。
    pub fn batch(&self) -> JsonBatch<'_> {
        JsonBatch {
            mapping: self,
            columns: self
                .columns
                .iter()
                .map(|column| ColumnBuilder {
                    values: match column.json_type {
                        JsonType::Boolean => Values::Boolean(Vec::new()),
                        JsonType::Int64 => Values::Int64(Vec::new()),
                        JsonType::Float64 => Values::Float64(Vec::new()),
                        JsonType::String => Values::String(Vec::new()),
                        JsonType::Timestamp(_) => Values::Timestamp(Vec::new()),
                    },
                    validity: Vec::new(),
                })
                .collect(),
            payload: Vec::new(),
        }
    }
}

/// 組み立て中の、型付きのカラム 1 つ分の値。
#[derive(Debug)]
struct ColumnBuilder {
    values: Values,
    /// 行ごとの有効フラグ。NULL を許容しないカラムでも持ち、すべて `true` になる。
    validity: Vec<bool>,
}

/// 型付きのカラムへ写す値 1 つ。
#[derive(Debug)]
enum Cell {
    Null,
    Boolean(bool),
    Int64(i64),
    Float64(f64),
    String(String),
    Timestamp(i64),
}

/// JSON のテキストを 1 件ずつ受け取り、テーブルへ追加するバッチを組み立てる。
///
/// [`JsonMapping::batch`] で作る。
#[derive(Debug)]
pub struct JsonBatch<'mapping> {
    mapping: &'mapping JsonMapping,
    columns: Vec<ColumnBuilder>,
    payload: Vec<VariantValue>,
}

impl JsonBatch<'_> {
    /// JSON のテキスト 1 件を、1 行として追加する。
    ///
    /// エラーを返した場合、その行は追加されず、バッチは呼び出す前のままである。
    /// 続けて次のテキストを追加してよい。
    ///
    /// [`parse`] が返すエラーに加えて、以下の場合にエラーを返す。
    ///
    /// - 型付きのカラムがあるのに、テキストがオブジェクトではない ([`Error::JsonNotObject`])
    /// - NULL を許容しないカラムへ写す値がない、または `null` である
    ///   ([`Error::JsonValueMissing`])
    /// - 値の種類がカラムのデータ型に合わない ([`Error::JsonTypeMismatch`])
    /// - 整数のカラムへ写す値が符号付き 64 bit に収まらない、または浮動小数点数のカラムへ
    ///   写す値が有限の値に収まらない ([`Error::JsonNumberOutOfRange`])
    /// - 時刻のカラムへ写す値を、指定した表記の時刻として解釈できない
    ///   ([`Error::InvalidJsonTimestamp`])
    /// - 値が大きすぎて Variant としてエンコードできない ([`Error::Parquet`])
    pub fn push(&mut self, text: &str) -> Result<(), Error> {
        let json = RawJson::parse(text).map_err(invalid_json)?;
        let root = json.value();
        // 重複したキーはここで拒否するため、以降のキーの検索は結果が一意に決まる
        let value = convert(root)?;

        // すべての値を取り出し終えてからバッチへ足す。途中で失敗した行を残さないためである
        let mut cells = Vec::new();
        if !self.mapping.columns.is_empty() && root.kind() != JsonValueKind::Object {
            return Err(Error::JsonNotObject {
                position: root.position(),
            });
        }
        for column in &self.mapping.columns {
            let member = root
                .to_member(&column.key)
                .map_err(invalid_json)?
                .optional();
            cells.push(extract(column, member)?);
        }
        // Shredding する場合は、宣言したキーの値を `typed_value` にも分けて書く
        let payload = match &self.mapping.shredding {
            Some(shredding) => variant::encode_shredded(&value, shredding),
            None => variant::encode(&value),
        }
        .map_err(|error| Error::Parquet { error })?;

        for (builder, cell) in self.columns.iter_mut().zip(cells) {
            builder.validity.push(!matches!(cell, Cell::Null));
            // NULL の行にも値の要素は必要である。その内容は保存されない
            match (&mut builder.values, cell) {
                (Values::Boolean(values), Cell::Boolean(value)) => values.push(value),
                (Values::Boolean(values), Cell::Null) => values.push(false),
                (Values::Int64(values), Cell::Int64(value)) => values.push(value),
                (Values::Int64(values), Cell::Null) => values.push(0),
                (Values::Float64(values), Cell::Float64(value)) => values.push(value),
                (Values::Float64(values), Cell::Null) => values.push(0.0),
                (Values::String(values), Cell::String(value)) => values.push(value),
                (Values::String(values), Cell::Null) => values.push(String::new()),
                (Values::Timestamp(values), Cell::Timestamp(value)) => values.push(value),
                (Values::Timestamp(values), Cell::Null) => values.push(0),
                _ => unreachable!(
                    "never happens: a cell is extracted with the type of its own column"
                ),
            }
        }
        self.payload.push(payload);
        Ok(())
    }

    /// これまでに追加した行数を返す。
    pub fn num_rows(&self) -> usize {
        self.payload.len()
    }

    /// 追加した行を、テーブルへ追加できるバッチにする。
    ///
    /// カラムの並びは [`JsonMapping::schema`] と同じである。
    pub fn finish(self) -> ColumnBatch {
        let mut columns = Vec::new();
        for (builder, column) in self.columns.into_iter().zip(&self.mapping.columns) {
            let values = Column::new(builder.values);
            columns.push(if column.nullable {
                values
                    .with_validity(builder.validity)
                    .expect("never fails: one validity flag is pushed per value")
            } else {
                values
            });
        }
        columns.push(Column::variant(self.payload));
        ColumnBatch::new(columns).expect("never fails: every column gets one value per row")
    }
}

/// 最上位のオブジェクトのメンバーから、型付きのカラムへ写す値を取り出す。
///
/// `member` は、カラムに対応するキーの値である。キーがなければ `None` を渡す。
fn extract(column: &JsonColumn, member: Option<RawJsonValue<'_, '_>>) -> Result<Cell, Error> {
    let value = match member {
        Some(value) if value.kind() != JsonValueKind::Null => value,
        _ if column.nullable => return Ok(Cell::Null),
        _ => {
            return Err(Error::JsonValueMissing {
                column: column.name.clone(),
                key: column.key.clone(),
            });
        }
    };
    let mismatch = || Error::JsonTypeMismatch {
        column: column.name.clone(),
        position: value.position(),
    };
    let out_of_range = || Error::JsonNumberOutOfRange {
        position: value.position(),
    };
    let invalid_timestamp = || Error::InvalidJsonTimestamp {
        column: column.name.clone(),
        position: value.position(),
    };
    let kind = value.kind();
    match column.json_type {
        JsonType::Boolean => {
            let text = value.as_boolean_str().map_err(|_| mismatch())?;
            Ok(Cell::Boolean(text == "true"))
        }
        JsonType::Int64 => {
            let text = value.as_integer_str().map_err(|_| mismatch())?;
            text.parse().map(Cell::Int64).map_err(|_| out_of_range())
        }
        JsonType::Float64 => {
            let text = value.as_number_str().map_err(|_| mismatch())?;
            // 有限の値に収まらない数値は、Variant への変換が先に拒否している。その前提が
            // 変わっても無限大を保存しないよう、ここでも有限かどうかを確かめる
            match text.parse::<f64>() {
                Ok(number) if number.is_finite() => Ok(Cell::Float64(number)),
                _ => Err(out_of_range()),
            }
        }
        JsonType::String => {
            if kind != JsonValueKind::String {
                return Err(mismatch());
            }
            let text = value.to_unquoted_string_str().map_err(invalid_json)?;
            Ok(Cell::String(text.into_owned()))
        }
        JsonType::Timestamp(TimestampFormat::Rfc3339) => {
            if kind != JsonValueKind::String {
                return Err(mismatch());
            }
            let text = value.to_unquoted_string_str().map_err(invalid_json)?;
            timestamp::from_rfc3339(&text)
                .map(Cell::Timestamp)
                .ok_or_else(invalid_timestamp)
        }
        JsonType::Timestamp(TimestampFormat::UnixSeconds) => {
            let text = value.as_number_str().map_err(|_| mismatch())?;
            timestamp::from_unix_seconds(text)
                .map(Cell::Timestamp)
                .ok_or_else(invalid_timestamp)
        }
        JsonType::Timestamp(TimestampFormat::UnixMillis) => {
            let text = value.as_number_str().map_err(|_| mismatch())?;
            timestamp::from_unix_millis(text)
                .map(Cell::Timestamp)
                .ok_or_else(invalid_timestamp)
        }
    }
}
