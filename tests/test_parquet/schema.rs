//! `schema` モジュールのエラーパスを検証する単体テスト。

use ake::parquet::error::Error;
use ake::parquet::schema::{DataType, Field, Schema};

/// カラムが 1 つもないスキーマは作れない。
#[test]
fn empty_schema_is_rejected() {
    assert_eq!(Schema::new(Vec::new()), Err(Error::EmptySchema));
}

/// 空文字列のカラム名は、その位置とともに拒否される。
#[test]
fn empty_column_name_is_rejected() {
    let result = Schema::new(vec![
        Field::new("sequence", DataType::Int64),
        Field::new("", DataType::Int32),
    ]);
    assert_eq!(result, Err(Error::EmptyColumnName { index: 1 }));
}

/// 同じカラム名はデータ型が異なっていても拒否される。
#[test]
fn duplicate_column_name_is_rejected() {
    let result = Schema::new(vec![
        Field::new("sequence", DataType::Int64),
        Field::new("rms", DataType::Float32),
        Field::new("sequence", DataType::Int32),
    ]);
    assert_eq!(
        result,
        Err(Error::DuplicateColumnName {
            name: "sequence".to_string()
        })
    );
}
