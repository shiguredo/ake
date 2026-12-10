//! テーブルのスキーマ (カラム名とデータ型の並び) を定義する。

use alloc::string::String;
use alloc::vec::Vec;

use crate::parquet::error::Error;

/// カラムのデータ型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataType {
    /// 真偽値。Parquet の BOOLEAN として保存する。
    Boolean,
    /// 符号付き 32 bit 整数。Parquet の INT32 として保存する。
    Int32,
    /// 符号付き 64 bit 整数。Parquet の INT64 として保存する。
    Int64,
    /// 32 bit 浮動小数点数。Parquet の FLOAT として保存する。
    Float32,
    /// 64 bit 浮動小数点数。Parquet の DOUBLE として保存する。
    Float64,
    /// 任意のバイト列。Parquet の BYTE_ARRAY として保存する。
    Binary,
    /// UTF-8 文字列。Parquet の BYTE_ARRAY (STRING 論理型) として保存する。
    String,
    /// 時刻。UTC の 1970-01-01T00:00:00 からのマイクロ秒を、符号付き 64 bit 整数で表す。
    ///
    /// Parquet の INT64 (TIMESTAMP 論理型、UTC に正規化済み、単位はマイクロ秒) として保存する。
    Timestamp,
    /// 半構造化データ (JSON のように、行ごとに形の異なる値)。
    ///
    /// Parquet の VARIANT 論理型を付けたグループとして保存する。グループは BYTE_ARRAY の
    /// `metadata` と `value` を持ち、値を型付きのカラムへ切り出す Shredding は行わない。
    Variant,
}

/// スキーマを構成する 1 つのカラムの定義。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    name: String,
    data_type: DataType,
    nullable: bool,
    /// Parquet に書く field ID。省略した場合はカラムの並びから決める。
    field_id: Option<i32>,
}

impl Field {
    /// カラム名とデータ型から、NULL を許容しないカラム定義を作る。
    ///
    /// カラム名の検証は [`Schema::new`] で行う。
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable: false,
            field_id: None,
        }
    }

    /// カラム名とデータ型から、NULL を許容するカラム定義を作る。
    ///
    /// カラム名の検証は [`Schema::new`] で行う。
    pub fn nullable(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable: true,
            field_id: None,
        }
    }

    /// カラム名を返す。
    pub fn name(&self) -> &str {
        &self.name
    }

    /// データ型を返す。
    pub fn data_type(&self) -> DataType {
        self.data_type
    }

    /// NULL を許容するかどうかを返す。
    pub fn is_nullable(&self) -> bool {
        self.nullable
    }

    /// Parquet に書く field ID を指定する。
    pub fn with_field_id(mut self, field_id: i32) -> Self {
        self.field_id = Some(field_id);
        self
    }

    /// 指定された field ID を返す。
    pub fn field_id(&self) -> Option<i32> {
        self.field_id
    }
}

/// フラットな固定スキーマ。
///
/// カラムごとに NULL を許容するかどうかを指定できる。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema {
    fields: Vec<Field>,
}

impl Schema {
    /// カラム定義の並びからスキーマを作る。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - カラムが 1 つもない ([`Error::EmptySchema`])
    /// - 空文字列のカラム名がある ([`Error::EmptyColumnName`])
    /// - 同じカラム名が複数ある ([`Error::DuplicateColumnName`])
    pub fn new(fields: Vec<Field>) -> Result<Self, Error> {
        if fields.is_empty() {
            return Err(Error::EmptySchema);
        }
        for (index, field) in fields.iter().enumerate() {
            if field.name.is_empty() {
                return Err(Error::EmptyColumnName { index });
            }
            // カラム数は少数である前提のため、集合を作らず総当たりで重複を調べる
            if fields[..index].iter().any(|other| other.name == field.name) {
                return Err(Error::DuplicateColumnName {
                    name: field.name.clone(),
                });
            }
        }
        Ok(Self { fields })
    }

    /// カラム定義の並びを返す。
    pub fn fields(&self) -> &[Field] {
        &self.fields
    }
}
