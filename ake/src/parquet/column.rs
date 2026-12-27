//! カラム単位のデータと、それを束ねたバッチを定義する。

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::parquet::error::Error;
use crate::parquet::schema::{DataType, VariantShredding};

/// Variant Binary Encoding でエンコード済みの、Variant の値 1 つ分。
///
/// メタデータ (キーの辞書) と値の 2 つのバイト列からなる。Shredding する場合は、
/// 仕様の `value` と `typed_value` に分けた形と、そのときに使った Shredding の定義も持つ。
/// 定義を持つことで、バッチを追加するときにスキーマの定義と一致するかを確かめられる。
///
/// 根拠: Apache Parquet Format の VariantEncoding.md と、VariantShredding.md。
/// フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。
#[derive(Debug, Clone, PartialEq)]
pub struct VariantValue {
    metadata: Vec<u8>,
    value: Vec<u8>,
    /// Shredding した場合の、`value` と `typed_value` への分け方。
    ///
    /// `None` は Shredding しないことを表し、`value` に全体を書く。
    shredded: Option<ShreddedVariant>,
}

impl VariantValue {
    /// エンコード済みのメタデータと値から、Shredding しない値を作る。
    ///
    /// バイト列が Variant Binary Encoding として正しいかどうかは検証しない。
    /// 正しくないバイト列を渡すと、Reader が読めないファイルになる。
    pub fn from_encoded(metadata: Vec<u8>, value: Vec<u8>) -> Self {
        Self {
            metadata,
            value,
            shredded: None,
        }
    }

    /// エンコード済みのメタデータと値に、Shredding した形を添えて作る。
    pub(crate) fn from_shredded(
        metadata: Vec<u8>,
        value: Vec<u8>,
        shredded: ShreddedVariant,
    ) -> Self {
        Self {
            metadata,
            value,
            shredded: Some(shredded),
        }
    }

    /// エンコード済みのメタデータを返す。
    pub fn metadata(&self) -> &[u8] {
        &self.metadata
    }

    /// エンコード済みの値 (Shredding する前の全体) を返す。
    pub fn value(&self) -> &[u8] {
        &self.value
    }

    /// Shredding した形を返す。
    ///
    /// Shredding しない値の場合は `None` を返す。
    pub(crate) fn shredded(&self) -> Option<&ShreddedVariant> {
        self.shredded.as_ref()
    }

    /// バイト列を取り出して返す。
    ///
    /// エンコーダーが、値を複写せずに葉のカラムへ分配するために使う。
    pub(crate) fn into_parts(self) -> (Vec<u8>, Vec<u8>, Option<ShreddedVariant>) {
        (self.metadata, self.value, self.shredded)
    }

    /// メモリ上の概算サイズ (バイト) を返す。
    fn estimated_bytes(&self) -> usize {
        let shredded = self
            .shredded
            .as_ref()
            .map_or_default(ShreddedVariant::estimated_bytes);
        self.metadata
            .len()
            .saturating_add(self.value.len())
            .saturating_add(shredded)
    }
}

/// Shredding の定義に従ってエンコードした、Variant の値の分け方。
///
/// 根拠: Apache Parquet Format の VariantShredding.md "Objects"。
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ShreddedVariant {
    /// 値がオブジェクトではない。`typed_value` を書かず、`value` に全体を書く。
    NotObject,
    /// 値がオブジェクトである。`value` と `typed_value` に分けて書く。
    Object {
        /// この値をエンコードするときに使った Shredding の定義。
        ///
        /// フィールドの名前・型・順序が、スキーマの定義と一致するかを確かめるために持つ。
        shredding: VariantShredding,
        /// トップレベルの `value` に書く値。Shredding したフィールド以外が残らない場合は
        /// `None`。
        object: Option<Vec<u8>>,
        /// Shredding の定義と同じ順に並ぶ、フィールドごとの値。
        fields: Vec<ShreddedVariantField>,
    },
}

impl ShreddedVariant {
    /// メモリ上の概算サイズ (バイト) を返す。
    fn estimated_bytes(&self) -> usize {
        match self {
            ShreddedVariant::NotObject => 0,
            // Shredding の定義はスキーマのフィールド数に比例する小さな値であり、
            // 値のデータ本体の見積もりには含めない
            ShreddedVariant::Object { object, fields, .. } => {
                let object = object.as_ref().map_or_default(Vec::len);
                fields.iter().fold(object, |total, field| {
                    total.saturating_add(field.estimated_bytes())
                })
            }
        }
    }
}

/// Shredding したフィールド 1 つ分の値。
///
/// `value` と `typed_value` のどちらか一方だけが `Some` になる。フィールドが存在しない
/// 場合は、どちらも `None` になる。
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ShreddedVariantField {
    /// フィールドの `value` に書く、Variant でエンコードした値。
    pub(crate) value: Option<Vec<u8>>,
    /// フィールドの `typed_value` に書く値。
    pub(crate) typed_value: Option<ShreddedScalar>,
}

impl ShreddedVariantField {
    /// メモリ上の概算サイズ (バイト) を返す。
    fn estimated_bytes(&self) -> usize {
        let value = self.value.as_ref().map_or_default(Vec::len);
        let typed_value = self
            .typed_value
            .as_ref()
            .map_or_default(ShreddedScalar::estimated_bytes);
        value.saturating_add(typed_value)
    }
}

/// `typed_value` に書く、Shredding したフィールドの値。
///
/// データ型は、Parquet の型に対応する Variant のプリミティブ型である。
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ShreddedScalar {
    /// 真偽値。
    Boolean(bool),
    /// 符号付き 64 bit 整数。
    Int64(i64),
    /// 64 bit 浮動小数点数。
    Float64(f64),
    /// UTF-8 文字列。
    String(String),
}

impl ShreddedScalar {
    /// メモリ上の概算サイズ (バイト) を返す。
    fn estimated_bytes(&self) -> usize {
        match self {
            ShreddedScalar::Boolean(_) => 1,
            ShreddedScalar::Int64(_) | ShreddedScalar::Float64(_) => 8,
            ShreddedScalar::String(value) => value.len(),
        }
    }
}

/// 1 つのカラムの値の並び。
#[derive(Debug, Clone, PartialEq)]
pub enum Values {
    /// 真偽値の並び。
    Boolean(Vec<bool>),
    /// 符号付き 32 bit 整数の並び。
    Int32(Vec<i32>),
    /// 符号付き 64 bit 整数の並び。
    Int64(Vec<i64>),
    /// 32 bit 浮動小数点数の並び。
    Float32(Vec<f32>),
    /// 64 bit 浮動小数点数の並び。
    Float64(Vec<f64>),
    /// バイト列の並び。
    Binary(Vec<Vec<u8>>),
    /// UTF-8 文字列の並び。
    String(Vec<String>),
    /// Variant の値の並び。
    Variant(Vec<VariantValue>),
    /// 時刻の並び。UTC の 1970-01-01T00:00:00 からのマイクロ秒である。
    Timestamp(Vec<i64>),
    /// 日付の並び。1970-01-01 からの日数である。
    Date(Vec<i32>),
    /// 時刻の並び。真夜中からのマイクロ秒である。
    Time(Vec<i64>),
}

impl Values {
    /// 値のデータ型を返す。
    pub fn data_type(&self) -> DataType {
        match self {
            Values::Boolean(_) => DataType::Boolean,
            Values::Int32(_) => DataType::Int32,
            Values::Int64(_) => DataType::Int64,
            Values::Float32(_) => DataType::Float32,
            Values::Float64(_) => DataType::Float64,
            Values::Binary(_) => DataType::Binary,
            Values::String(_) => DataType::String,
            Values::Variant(_) => DataType::Variant,
            Values::Timestamp(_) => DataType::Timestamp,
            Values::Date(_) => DataType::Date,
            Values::Time(_) => DataType::Time,
        }
    }

    /// 値の個数を返す。
    pub fn len(&self) -> usize {
        match self {
            Values::Boolean(values) => values.len(),
            Values::Int32(values) => values.len(),
            Values::Int64(values) => values.len(),
            Values::Float32(values) => values.len(),
            Values::Float64(values) => values.len(),
            Values::Binary(values) => values.len(),
            Values::String(values) => values.len(),
            Values::Variant(values) => values.len(),
            Values::Timestamp(values) => values.len(),
            Values::Date(values) => values.len(),
            Values::Time(values) => values.len(),
        }
    }

    /// 値が 1 つもない場合に `true` を返す。
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 値を 1 つも持たない、指定したデータ型の並びを作る。
    pub(crate) fn empty(data_type: DataType) -> Self {
        match data_type {
            DataType::Boolean => Values::Boolean(Vec::new()),
            DataType::Int32 => Values::Int32(Vec::new()),
            DataType::Int64 => Values::Int64(Vec::new()),
            DataType::Float32 => Values::Float32(Vec::new()),
            DataType::Float64 => Values::Float64(Vec::new()),
            DataType::Binary => Values::Binary(Vec::new()),
            DataType::String => Values::String(Vec::new()),
            DataType::Variant => Values::Variant(Vec::new()),
            DataType::Timestamp => Values::Timestamp(Vec::new()),
            DataType::Date => Values::Date(Vec::new()),
            DataType::Time => Values::Time(Vec::new()),
        }
    }

    /// 末尾に、同じデータ型の並びの値を追加する。
    ///
    /// # Panics
    ///
    /// データ型が一致しない場合はパニックする。
    fn extend(&mut self, other: &Values) {
        match (self, other) {
            (Values::Boolean(values), Values::Boolean(other)) => values.extend_from_slice(other),
            (Values::Int32(values), Values::Int32(other)) => values.extend_from_slice(other),
            (Values::Int64(values), Values::Int64(other)) => values.extend_from_slice(other),
            (Values::Float32(values), Values::Float32(other)) => values.extend_from_slice(other),
            (Values::Float64(values), Values::Float64(other)) => values.extend_from_slice(other),
            (Values::Binary(values), Values::Binary(other)) => values.extend_from_slice(other),
            (Values::String(values), Values::String(other)) => values.extend_from_slice(other),
            (Values::Variant(values), Values::Variant(other)) => values.extend_from_slice(other),
            (Values::Timestamp(values), Values::Timestamp(other)) => {
                values.extend_from_slice(other);
            }
            (Values::Date(values), Values::Date(other)) => values.extend_from_slice(other),
            (Values::Time(values), Values::Time(other)) => values.extend_from_slice(other),
            _ => unreachable!("never happens: column types are validated before appending"),
        }
    }

    /// 末尾に、同じデータ型の並びの値を、所有権ごと移して追加する。
    ///
    /// [`Values::extend`] と意味は同じだが、要素を複写せずに移すため、可変長の値の
    /// データ本体を複写しない。
    ///
    /// # Panics
    ///
    /// データ型が一致しない場合はパニックする。
    pub(crate) fn extend_owned(&mut self, other: Values) {
        match (self, other) {
            (Values::Boolean(values), Values::Boolean(mut other)) => values.append(&mut other),
            (Values::Int32(values), Values::Int32(mut other)) => values.append(&mut other),
            (Values::Int64(values), Values::Int64(mut other)) => values.append(&mut other),
            (Values::Float32(values), Values::Float32(mut other)) => values.append(&mut other),
            (Values::Float64(values), Values::Float64(mut other)) => values.append(&mut other),
            (Values::Binary(values), Values::Binary(mut other)) => values.append(&mut other),
            (Values::String(values), Values::String(mut other)) => values.append(&mut other),
            (Values::Variant(values), Values::Variant(mut other)) => values.append(&mut other),
            (Values::Timestamp(values), Values::Timestamp(mut other)) => values.append(&mut other),
            (Values::Date(values), Values::Date(mut other)) => values.append(&mut other),
            (Values::Time(values), Values::Time(mut other)) => values.append(&mut other),
            _ => unreachable!("never happens: column types are validated before appending"),
        }
    }

    /// メモリ上の概算サイズ (バイト) を返す。
    ///
    /// 可変長の値は、データ本体に加えて値ごとの管理領域 (`Vec` / `String` 自体のサイズ) も
    /// 数える。管理領域は PLAIN Encoding が値ごとに付ける 4 バイトの長さより大きいため、
    /// この値が PLAIN でエンコードした後のサイズを下回ることはない。
    /// Variant は 2 つのカラムに分けて書くが、管理領域も `Vec` 2 つ分あるため同じである。
    pub(crate) fn estimated_bytes(&self) -> usize {
        self.estimated_bytes_since(0)
    }

    /// 先頭から `start` 個を除いた値の、メモリ上の概算サイズ (バイト) を返す。
    ///
    /// ページを復号するたびに、そのページで増えた分だけを数えるために使う。
    /// `start` は値の個数以下でなければならない。
    pub(crate) fn estimated_bytes_since(&self, start: usize) -> usize {
        match self {
            Values::Boolean(values) => core::mem::size_of_val(&values[start..]),
            Values::Int32(values) => core::mem::size_of_val(&values[start..]),
            Values::Int64(values) => core::mem::size_of_val(&values[start..]),
            Values::Float32(values) => core::mem::size_of_val(&values[start..]),
            Values::Float64(values) => core::mem::size_of_val(&values[start..]),
            Values::Timestamp(values) => core::mem::size_of_val(&values[start..]),
            Values::Date(values) => core::mem::size_of_val(&values[start..]),
            Values::Time(values) => core::mem::size_of_val(&values[start..]),
            Values::Binary(values) => {
                let slice = &values[start..];
                slice
                    .iter()
                    .fold(core::mem::size_of_val(slice), |total, value| {
                        total.saturating_add(value.len())
                    })
            }
            Values::String(values) => {
                let slice = &values[start..];
                slice
                    .iter()
                    .fold(core::mem::size_of_val(slice), |total, value| {
                        total.saturating_add(value.len())
                    })
            }
            Values::Variant(values) => {
                let slice = &values[start..];
                slice
                    .iter()
                    .fold(core::mem::size_of_val(slice), |total, value| {
                        total.saturating_add(value.estimated_bytes())
                    })
            }
        }
    }

    /// 1 ページを復号する前に見積もる、値と有効フラグの最大バイト数を返す。
    ///
    /// `page_bytes` はページの展開後のバイト数である。可変長の値は、値ごとの
    /// 管理領域とページ本体の両方を見込む。
    pub(crate) fn page_estimated_bytes(&self, num_values: usize, page_bytes: usize) -> usize {
        match self {
            Values::Boolean(_) => num_values,
            Values::Int32(_) | Values::Float32(_) | Values::Date(_) => num_values.saturating_mul(4),
            Values::Int64(_) | Values::Float64(_) | Values::Timestamp(_) | Values::Time(_) => {
                num_values.saturating_mul(8)
            }
            Values::Binary(_) => num_values
                .saturating_mul(core::mem::size_of::<Vec<u8>>())
                .saturating_add(page_bytes),
            Values::String(_) => num_values
                .saturating_mul(core::mem::size_of::<String>())
                .saturating_add(page_bytes),
            Values::Variant(_) => num_values
                .saturating_mul(core::mem::size_of::<VariantValue>())
                .saturating_add(page_bytes),
        }
    }
}

/// カラムの既定値。
#[derive(Debug, Clone, PartialEq)]
pub enum DefaultValue {
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Binary(Vec<u8>),
    String(String),
    Timestamp(i64),
    Date(i32),
    Time(i64),
}

impl DefaultValue {
    /// 既定値のデータ型を返す。
    pub fn data_type(&self) -> DataType {
        match self {
            DefaultValue::Boolean(_) => DataType::Boolean,
            DefaultValue::Int32(_) => DataType::Int32,
            DefaultValue::Int64(_) => DataType::Int64,
            DefaultValue::Float32(_) => DataType::Float32,
            DefaultValue::Float64(_) => DataType::Float64,
            DefaultValue::Binary(_) => DataType::Binary,
            DefaultValue::String(_) => DataType::String,
            DefaultValue::Timestamp(_) => DataType::Timestamp,
            DefaultValue::Date(_) => DataType::Date,
            DefaultValue::Time(_) => DataType::Time,
        }
    }
}

/// 1 つのカラムのデータ。
///
/// 値の並びと、行ごとに値があるか (NULL でないか) を表す有効フラグの並びからなる。
/// NULL の行にも値の並びの要素は存在するが、その内容は保存されない。
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    values: Values,
    /// 行ごとの有効フラグ。`None` はすべての行に値があることを表す。
    validity: Option<Vec<bool>>,
}

impl Column {
    /// 値の並びから、NULL を含まないカラムを作る。
    pub fn new(values: Values) -> Self {
        Self {
            values,
            validity: None,
        }
    }

    /// 真偽値の並びから、NULL を含まないカラムを作る。
    pub fn boolean(values: Vec<bool>) -> Self {
        Self::new(Values::Boolean(values))
    }

    /// 符号付き 32 bit 整数の並びから、NULL を含まないカラムを作る。
    pub fn int32(values: Vec<i32>) -> Self {
        Self::new(Values::Int32(values))
    }

    /// 符号付き 64 bit 整数の並びから、NULL を含まないカラムを作る。
    pub fn int64(values: Vec<i64>) -> Self {
        Self::new(Values::Int64(values))
    }

    /// 32 bit 浮動小数点数の並びから、NULL を含まないカラムを作る。
    pub fn float32(values: Vec<f32>) -> Self {
        Self::new(Values::Float32(values))
    }

    /// 64 bit 浮動小数点数の並びから、NULL を含まないカラムを作る。
    pub fn float64(values: Vec<f64>) -> Self {
        Self::new(Values::Float64(values))
    }

    /// バイト列の並びから、NULL を含まないカラムを作る。
    pub fn binary(values: Vec<Vec<u8>>) -> Self {
        Self::new(Values::Binary(values))
    }

    /// UTF-8 文字列の並びから、NULL を含まないカラムを作る。
    pub fn string(values: Vec<String>) -> Self {
        Self::new(Values::String(values))
    }

    /// 時刻 (UTC の 1970-01-01T00:00:00 からのマイクロ秒) の並びから、NULL を含まないカラムを作る。
    pub fn timestamp(values: Vec<i64>) -> Self {
        Self::new(Values::Timestamp(values))
    }

    /// 日付 (1970-01-01 からの日数) の並びから、NULL を含まないカラムを作る。
    pub fn date(values: Vec<i32>) -> Self {
        Self::new(Values::Date(values))
    }

    /// 時刻 (真夜中からのマイクロ秒) の並びから、NULL を含まないカラムを作る。
    pub fn time(values: Vec<i64>) -> Self {
        Self::new(Values::Time(values))
    }

    /// Variant の値の並びから、NULL を含まないカラムを作る。
    pub fn variant(values: Vec<VariantValue>) -> Self {
        Self::new(Values::Variant(values))
    }

    /// 行ごとの有効フラグを設定する。
    ///
    /// `validity` の要素は行に対応し、`false` の行は NULL になる。
    /// NULL の行に対応する値の並びの要素は、内容を問わず保存されない。
    ///
    /// 有効フラグの個数が値の個数と一致しない場合は [`Error::ValidityLengthMismatch`] を返す。
    pub fn with_validity(self, validity: Vec<bool>) -> Result<Self, Error> {
        if validity.len() != self.values.len() {
            return Err(Error::ValidityLengthMismatch {
                expected: self.values.len(),
                actual: validity.len(),
            });
        }
        Ok(Self {
            values: self.values,
            validity: Some(validity),
        })
    }

    /// 値の並びを返す。
    ///
    /// NULL の行に対応する要素も含む。
    pub fn values(&self) -> &Values {
        &self.values
    }

    /// 行ごとの有効フラグを返す。
    ///
    /// すべての行に値があることが分かっている場合は `None` を返す。
    pub fn validity(&self) -> Option<&[bool]> {
        self.validity.as_deref()
    }

    /// このカラムのデータ型を返す。
    pub fn data_type(&self) -> DataType {
        self.values.data_type()
    }

    /// 行数 (NULL の行を含む) を返す。
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// 行が 1 つもない場合に `true` を返す。
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// NULL の行数を返す。
    pub fn null_count(&self) -> usize {
        self.validity
            .as_ref()
            .map_or_default(|validity| validity.iter().filter(|valid| !**valid).count())
    }

    /// 行を 1 つも持たない、指定したデータ型のカラムを作る。
    pub(crate) fn empty(data_type: DataType) -> Self {
        Self::new(Values::empty(data_type))
    }

    /// 値の並びと有効フラグを取り出して返す。
    ///
    /// 値を複写せずに、別のカラムへ分配するために使う。
    pub(crate) fn into_parts(self) -> (Values, Option<Vec<bool>>) {
        (self.values, self.validity)
    }

    /// 末尾に、同じデータ型のカラムの行を追加する。
    ///
    /// # Panics
    ///
    /// データ型が一致しない場合はパニックする。呼び出し前に検証済みであることを前提とする。
    pub(crate) fn append(&mut self, other: &Column) {
        let rows = self.values.len();
        match (&mut self.validity, &other.validity) {
            (None, None) => {}
            (Some(validity), Some(other)) => validity.extend_from_slice(other),
            (Some(validity), None) => validity.resize(rows + other.len(), true),
            (None, Some(other)) => {
                // これまでの行はすべて値を持っていたため、有効として埋めてから続きを追加する
                let mut validity = vec![true; rows];
                validity.extend_from_slice(other);
                self.validity = Some(validity);
            }
        }
        self.values.extend(&other.values);
    }

    /// 末尾に、同じデータ型のカラムの行を、所有権ごと移して追加する。
    ///
    /// [`Column::append`] と意味は同じだが、値の並びを複写せずに移す。
    ///
    /// # Panics
    ///
    /// データ型が一致しない場合はパニックする。呼び出し前に検証済みであることを前提とする。
    pub(crate) fn append_owned(&mut self, other: Column) {
        let rows = self.values.len();
        let Column { values, validity } = other;
        match (&mut self.validity, validity) {
            (None, None) => {}
            (Some(validity), Some(mut other)) => validity.append(&mut other),
            (Some(validity), None) => validity.resize(rows + values.len(), true),
            (None, Some(mut other)) => {
                // これまでの行はすべて値を持っていたため、有効として埋めてから続きを追加する
                let mut validity = vec![true; rows];
                validity.append(&mut other);
                self.validity = Some(validity);
            }
        }
        self.values.extend_owned(values);
    }

    /// メモリ上の概算サイズ (バイト) を返す。
    ///
    /// 有効フラグを持つ場合は、その分 (1 行 1 バイト) も数える。
    pub(crate) fn estimated_bytes(&self) -> usize {
        let validity = self.validity.as_ref().map_or_default(Vec::len);
        self.values.estimated_bytes().saturating_add(validity)
    }

    /// 指定した位置の行だけを集めたカラムを作る。
    ///
    /// `rows` の要素は、このカラムの行数未満でなければならない。値は複写して新しいカラムを
    /// 作る。identity transform のパーティションへ、行を値ごとに振り分けるために使う。
    pub(crate) fn select_rows(&self, rows: &[usize]) -> Self {
        let values = match &self.values {
            Values::Boolean(values) => {
                Values::Boolean(rows.iter().map(|row| values[*row]).collect())
            }
            Values::Int32(values) => Values::Int32(rows.iter().map(|row| values[*row]).collect()),
            Values::Int64(values) => Values::Int64(rows.iter().map(|row| values[*row]).collect()),
            Values::Float32(values) => {
                Values::Float32(rows.iter().map(|row| values[*row]).collect())
            }
            Values::Float64(values) => {
                Values::Float64(rows.iter().map(|row| values[*row]).collect())
            }
            Values::Binary(values) => {
                Values::Binary(rows.iter().map(|row| values[*row].clone()).collect())
            }
            Values::String(values) => {
                Values::String(rows.iter().map(|row| values[*row].clone()).collect())
            }
            Values::Variant(values) => {
                Values::Variant(rows.iter().map(|row| values[*row].clone()).collect())
            }
            Values::Timestamp(values) => {
                Values::Timestamp(rows.iter().map(|row| values[*row]).collect())
            }
            Values::Date(values) => Values::Date(rows.iter().map(|row| values[*row]).collect()),
            Values::Time(values) => Values::Time(rows.iter().map(|row| values[*row]).collect()),
        };
        let validity = self
            .validity
            .as_ref()
            .map(|validity| rows.iter().map(|row| validity[*row]).collect());
        Self { values, validity }
    }
}

/// 行数の揃ったカラムの集まり。
///
/// カラムの並びとデータ型がスキーマと一致するかどうかは、エンコーダーへ追加する時点で検証される。
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnBatch {
    columns: Vec<Column>,
    num_rows: usize,
}

impl ColumnBatch {
    /// カラムの並びからバッチを作る。
    ///
    /// カラムの行数が揃っていない場合は [`Error::RowCountMismatch`] を返す。
    pub fn new(columns: Vec<Column>) -> Result<Self, Error> {
        let num_rows = columns.first().map_or_default(Column::len);
        for (index, column) in columns.iter().enumerate() {
            if column.len() != num_rows {
                return Err(Error::RowCountMismatch {
                    index,
                    expected: num_rows,
                    actual: column.len(),
                });
            }
        }
        Ok(Self { columns, num_rows })
    }

    /// カラムの並びを返す。
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// 行数を返す。
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// カラムの並びを取り出して返す。
    ///
    /// 呼び出し側で値を複写せずにエンコーダーへ移すために使う。
    pub(crate) fn into_columns(self) -> Vec<Column> {
        self.columns
    }

    /// 指定した位置の行だけを集めたバッチを作る。
    ///
    /// `rows` の要素は、このバッチの行数未満でなければならない。
    pub(crate) fn select_rows(&self, rows: &[usize]) -> Self {
        Self {
            columns: self
                .columns
                .iter()
                .map(|column| column.select_rows(rows))
                .collect(),
            num_rows: rows.len(),
        }
    }
}
