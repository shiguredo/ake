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
    /// 日付。1970-01-01 からの日数を、符号付き 32 bit 整数で表す。
    ///
    /// Parquet の INT32 (DATE 論理型) として保存する。
    Date,
    /// 時刻。真夜中からのマイクロ秒を、符号付き 64 bit 整数で表す。
    ///
    /// Parquet の INT64 (TIME 論理型、UTC に正規化せず、単位はマイクロ秒) として保存する。
    Time,
    /// 半構造化データ (JSON のように、行ごとに形の異なる値)。
    ///
    /// Parquet の VARIANT 論理型を付けたグループとして保存する。グループは BYTE_ARRAY の
    /// `metadata` と `value` を持ち、[`Field::with_variant_shredding`] で指定した
    /// フィールドを型付きの `typed_value` へ切り出す (Shredding) ことができる。
    Variant,
}

/// Variant の Shredding で、型付きの `typed_value` へ切り出すフィールド 1 つ分の定義。
///
/// 根拠: Apache Parquet Format の VariantShredding.md "Objects"。
/// フォーマットは後方互換を保って拡張されるが、将来変更される可能性はある。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariantShreddedField {
    name: String,
    data_type: DataType,
}

impl VariantShreddedField {
    /// フィールド名と、`typed_value` に書くデータ型から作る。
    ///
    /// データ型として使えるのは、Variant のプリミティブ型に対応する
    /// [`DataType::Boolean`] / [`DataType::Int64`] / [`DataType::Float64`] /
    /// [`DataType::String`] だけである。検証は [`VariantShredding::new`] で行う。
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
        }
    }

    /// フィールド名を返す。
    pub fn name(&self) -> &str {
        &self.name
    }

    /// `typed_value` に書くデータ型を返す。
    pub fn data_type(&self) -> DataType {
        self.data_type
    }
}

/// Variant の Shredding の定義。
///
/// トップレベルのオブジェクトのフィールドのうち、ここに並べたものを `typed_value` へ
/// 切り出す。並びは Parquet の `typed_value` のグループに現れる順である。
///
/// Shredding は任意であり、この定義を持たない VARIANT のカラムは、`metadata` と `value`
/// だけを持つグループとして書く。
///
/// Shredding するカラムへ渡す値は、[`crate::parquet::variant::encode_shredded`] で、この
/// 定義に従ってエンコードしなければならない。定義は Parquet のスキーマの一部であるため、
/// 同じテーブルのファイルは同じ定義を持つようにする。
///
/// `encode_shredded` が返す値は、エンコードに使ったこの定義を保持する。エンコーダーは
/// バッチを追加するときに、値が持つ定義とスキーマのこの定義が、フィールドの数・名前・
/// 型・順序のすべてで一致するかを確かめる。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariantShredding {
    fields: Vec<VariantShreddedField>,
}

impl VariantShredding {
    /// フィールドの並びから Shredding の定義を作る。
    ///
    /// 以下の場合はエラーを返す。
    ///
    /// - フィールドが 1 つもない
    /// - フィールド名が空文字列である、または重複している
    /// - データ型が Variant のプリミティブ型に対応していない
    pub fn new(fields: Vec<VariantShreddedField>) -> Result<Self, Error> {
        if fields.is_empty() {
            return Err(Error::InvalidVariantShredding {
                reason: "shredded fields are empty",
            });
        }
        for (index, field) in fields.iter().enumerate() {
            if field.name.is_empty() {
                return Err(Error::InvalidVariantShredding {
                    reason: "shredded field name is empty",
                });
            }
            // フィールド数は少数である前提のため、集合を作らず総当たりで重複を調べる
            if fields[..index].iter().any(|other| other.name == field.name) {
                return Err(Error::InvalidVariantShredding {
                    reason: "shredded field names are not unique",
                });
            }
            if !matches!(
                field.data_type,
                DataType::Boolean | DataType::Int64 | DataType::Float64 | DataType::String
            ) {
                return Err(Error::InvalidVariantShredding {
                    reason: "shredded field type is not supported",
                });
            }
        }
        Ok(Self { fields })
    }

    /// フィールドの並びを返す。
    pub fn fields(&self) -> &[VariantShreddedField] {
        &self.fields
    }
}

/// スキーマを構成する 1 つのカラムの定義。
///
/// 入力と汎用の Parquet では ID を省略できる。テーブルの採番後は `Field<i32>` として扱う。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field<Id = Option<i32>> {
    name: String,
    data_type: DataType,
    nullable: bool,
    field_id: Id,
    /// VARIANT のカラムの Shredding の定義。`None` なら Shredding しない。
    variant_shredding: Option<VariantShredding>,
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
            variant_shredding: None,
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
            variant_shredding: None,
        }
    }

    /// Parquet に書く field ID を指定する。
    ///
    /// このメソッドと [`Schema::new`] では ID を検証しない。テーブルに登録する場合は
    /// 1 以上 [`crate::iceberg::schema::MAX_FIELD_ID`] 以下で、パーティション用カラムを
    /// 含めて重複しない ID を使う。省略時の採番と変更時の制約は
    /// [`crate::iceberg::schema::resolve_field_ids`] を参照。
    ///
    /// エンジンを通さず Parquet エンコーダーに直接渡した場合は、指定した ID をそのまま
    /// 書き、指定しなければ ID を書かない。
    pub fn with_field_id(mut self, field_id: i32) -> Self {
        self.field_id = Some(field_id);
        self
    }
}

impl Field<i32> {
    /// 確定した ID を明示した Parquet のカラム定義を作る。
    ///
    /// 型、NULL の許容、VARIANT の切り出し定義は変えず、ID を `Some` で包む。
    pub fn to_parquet_field(&self) -> Field {
        self.clone().map_id(Some(self.field_id))
    }
}

impl<Id: Copy> Field<Id> {
    /// 物理表現の設定も含めてカラム定義を引き継ぎ、ID の表現だけを変える。
    pub(crate) fn map_id<NewId>(self, field_id: NewId) -> Field<NewId> {
        Field {
            name: self.name,
            data_type: self.data_type,
            nullable: self.nullable,
            field_id,
            variant_shredding: self.variant_shredding,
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

    /// 入力では指定された ID を `Some`、省略時は `None` で返す。
    /// [`crate::iceberg::schema::ResolvedSchema`] のカラムでは確定した `i32` の ID を返す。
    pub fn field_id(&self) -> Id {
        self.field_id
    }

    /// VARIANT のカラムに Shredding の定義を設定する。
    ///
    /// データ型が [`DataType::Variant`] ではない場合は
    /// [`Error::InvalidVariantShredding`] を返す。
    pub fn with_variant_shredding(mut self, shredding: VariantShredding) -> Result<Self, Error> {
        if self.data_type != DataType::Variant {
            return Err(Error::InvalidVariantShredding {
                reason: "shredding is only allowed for variant columns",
            });
        }
        self.variant_shredding = Some(shredding);
        Ok(self)
    }

    /// VARIANT のカラムの Shredding の定義を返す。
    ///
    /// Shredding しない場合は `None` を返す。
    pub fn variant_shredding(&self) -> Option<&VariantShredding> {
        self.variant_shredding.as_ref()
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
            // Shredding の定義は VARIANT のカラムにだけ付けられる。`Field` の
            // 組み立てで検証しているが、複写や組み替えで崩れていないか確かめる
            if field.variant_shredding.is_some() && field.data_type != DataType::Variant {
                return Err(Error::InvalidVariantShredding {
                    reason: "shredding is only allowed for variant columns",
                });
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

    /// 検証済みのカラム定義を取り出す。
    pub(crate) fn into_fields(self) -> Vec<Field> {
        self.fields
    }
}
