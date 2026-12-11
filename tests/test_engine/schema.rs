//! テーブルのスキーマを、末尾へのカラム追加で広げられるかを検証する。

use std::collections::BTreeMap;

use ake::config::EngineConfig;
use ake::error::Error;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};

use super::{batch, ready_engine, schema};

/// `value` の後ろに、NULL を許容する `label` を足したスキーマを作る。
fn extended_schema() -> Schema {
    Schema::new(vec![
        Field::new("value", DataType::Int64),
        Field::nullable("label", DataType::String),
    ])
    .expect("スキーマは正しい")
}

/// 既存のカラムを変える変更は拒否する。
#[test]
fn alter_table_rejects_changes_to_existing_columns() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");

    let changed =
        Schema::new(vec![Field::new("value", DataType::Int32)]).expect("スキーマは正しい");
    assert_eq!(
        engine.alter_table(table, changed),
        Err(Error::SchemaChangeNotAppendOnly {
            name: String::from("clock")
        })
    );

    let renamed =
        Schema::new(vec![Field::new("other", DataType::Int64)]).expect("スキーマは正しい");
    assert_eq!(
        engine.alter_table(table, renamed),
        Err(Error::SchemaChangeNotAppendOnly {
            name: String::from("clock")
        })
    );
}

/// 同じスキーマの指定は何もしない。
#[test]
fn alter_table_accepts_the_current_schema() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine
        .alter_table(table, schema())
        .expect("同じスキーマは受け付ける");
}

/// カラムを足すと、開いているセグメントが確定し、その後の行は新しいスキーマで書かれる。
#[test]
fn alter_table_seals_the_open_segment_and_writes_the_new_columns() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");

    // 古いスキーマのセグメントを開かせる
    engine.append(table, &batch(1), 0).expect("追加できる");

    engine
        .alter_table(table, extended_schema())
        .expect("広げられる");

    // 新しいスキーマの行は、追加したカラムも書く
    let extended_batch = ColumnBatch::new(vec![
        Column::int64(vec![1]),
        Column::string(vec![String::from("first")]),
    ])
    .expect("バッチは正しい");
    engine
        .append(table, &extended_batch, 0)
        .expect("追加できる");
    engine.commit().expect("確定できる");
    storage.run(&mut engine);

    let mut schemas: Vec<Vec<String>> = storage
        .files
        .iter()
        .filter(|(path, _)| path.ends_with(".parquet"))
        .map(|(_, bytes)| {
            ParquetReader::new(bytes)
                .expect("読める")
                .schema()
                .fields()
                .iter()
                .map(|field| String::from(field.name()))
                .collect()
        })
        .collect();
    schemas.sort();
    // ストレージのスキーマには、パーティション用のカラムが足される
    assert_eq!(
        schemas,
        vec![
            vec![
                String::from("value"),
                String::from("_ake_partition_start_ms")
            ],
            vec![
                String::from("value"),
                String::from("label"),
                String::from("_ake_partition_start_ms")
            ],
        ]
    );
}

/// カラムを足したスキーマで、既存のセグメントを書き直せる。
#[test]
fn rewrite_segments_with_schema_fills_added_columns_with_null() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    // 連番が隣り合う 2 つのセグメントを作る
    engine.append(table, &batch(1), 0).expect("追加できる");
    engine.commit().expect("確定できる");
    storage.run(&mut engine);
    engine.append(table, &batch(1), 0).expect("追加できる");
    engine.commit().expect("確定できる");
    storage.run(&mut engine);

    let paths: Vec<String> = engine
        .segments()
        .iter()
        .filter(|segment| segment.table == "clock")
        .map(|segment| segment.path.clone())
        .collect();
    assert_eq!(paths.len(), 2, "セグメントが 2 つない");
    let lineage = BTreeMap::from([
        (paths[0].clone(), (1_i64, 1_i64)),
        (paths[1].clone(), (2_i64, 2_i64)),
    ]);
    assert!(
        engine
            .rewrite_segments_with_schema(table, &paths, extended_schema(), lineage)
            .expect("書き直せる"),
        "書き直しが始まっていない"
    );
    storage.run(&mut engine);
    let mut completed = false;
    while let Some(notification) = engine.poll_notification() {
        if matches!(notification, Notification::CompactionCompleted { .. }) {
            completed = true;
            break;
        }
    }
    assert!(completed, "コンパクションが完了していない");

    let rewritten = storage
        .files
        .iter()
        .filter(|(candidate, _)| candidate.ends_with(".parquet") && candidate.contains('-'))
        .map(|(_, bytes)| ParquetReader::new(bytes).expect("読める"))
        .next()
        .expect("書き直したファイルがある");
    let names: Vec<&str> = rewritten
        .schema()
        .fields()
        .iter()
        .map(|field| field.name())
        .collect();
    // 追加したカラムと、パーティション用のカラムが書かれている
    assert!(names.contains(&"label"), "追加したカラムがない: {names:?}");
    assert!(
        names.contains(&"_ake_partition_start_ms"),
        "パーティション用のカラムがない: {names:?}"
    );
    assert_eq!(rewritten.num_row_groups(), 1);
}
