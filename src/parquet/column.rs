//! カラム単位のデータと、それを束ねたバッチを定義する。

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use crate::parquet::error::Error;
use crate::parquet::schema::DataType;

/// Variant Binary Encoding でエンコード済みの、Variant の値 1 つ分。
///
/// メタデータ (キーの辞書) と値の 2 つのバイト列からなる。
///
/// 根拠: Apache Parquet Format の VariantEncoding.md。
/// フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariantValue {
    metadata: Vec<u8>,
    value: Vec<u8>,
}

impl VariantValue {
    /// エンコード済みのメタデータと値から作る。
    ///
    /// バイト列が Variant Binary Encoding として正しいかどうかは検証しない。
    /// 正しくないバイト列を渡すと、Reader が読めないファイルになる。
    pub fn from_encoded(metadata: Vec<u8>, value: Vec<u8>) -> Self {
        Self { metadata, value }
    }

    /// エンコード済みのメタデータを返す。
    pub fn metadata(&self) -> &[u8] {
        &self.metadata
    }

    /// エンコード済みの値を返す。
    pub fn value(&self) -> &[u8] {
        &self.value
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
        match self {
            Values::Boolean(values) => core::mem::size_of_val(values.as_slice()),
            Values::Int32(values) => core::mem::size_of_val(values.as_slice()),
            Values::Int64(values) => core::mem::size_of_val(values.as_slice()),
            Values::Float32(values) => core::mem::size_of_val(values.as_slice()),
            Values::Float64(values) => core::mem::size_of_val(values.as_slice()),
            Values::Timestamp(values) => core::mem::size_of_val(values.as_slice()),
            Values::Binary(values) => values
                .iter()
                .fold(core::mem::size_of_val(values.as_slice()), |total, value| {
                    total.saturating_add(value.len())
                }),
            Values::String(values) => values
                .iter()
                .fold(core::mem::size_of_val(values.as_slice()), |total, value| {
                    total.saturating_add(value.len())
                }),
            Values::Variant(values) => {
                values
                    .iter()
                    .fold(core::mem::size_of_val(values.as_slice()), |total, value| {
                        total
                            .saturating_add(value.metadata.len())
                            .saturating_add(value.value.len())
                    })
            }
        }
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
                        total
                            .saturating_add(value.metadata.len())
                            .saturating_add(value.value.len())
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
            Values::Int32(_) | Values::Float32(_) => num_values.saturating_mul(4),
            Values::Int64(_) | Values::Float64(_) | Values::Timestamp(_) => {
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
        self.validity.as_ref().map_or(0, |validity| {
            validity.iter().filter(|valid| !**valid).count()
        })
    }

    /// 行を 1 つも持たない、指定したデータ型のカラムを作る。
    pub(crate) fn empty(data_type: DataType) -> Self {
        Self::new(Values::empty(data_type))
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
        let validity = self.validity.as_ref().map_or(0, Vec::len);
        self.values.estimated_bytes().saturating_add(validity)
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
        let num_rows = columns.first().map_or(0, Column::len);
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
}
