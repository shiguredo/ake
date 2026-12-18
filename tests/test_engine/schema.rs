//! テーブルのスキーマを、末尾へのカラム追加で広げられるかを検証する。

use std::collections::{BTreeMap, BTreeSet};

use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::error::Error;
use ake::id::TableId;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, DefaultValue, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};

use super::{MemoryStorage, batch, notifications, ready_engine, schema};

/// 指定した行数のセグメントを 1 つ確定して公開する。
fn seal_one(engine: &mut Engine, storage: &mut MemoryStorage, table: TableId, rows: i64) {
    engine.append(table, &batch(rows), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(engine);
    notifications(engine);
}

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

/// 列定義が同じでも既存 ID を変更したり、合成列の ID を追加列に流用したりはできない。
/// 拒否したあともスキーマと採番状態を変更しない。
#[test]
fn alter_table_does_not_apply_invalid_field_ids() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    let original = engine.table_schema(table).expect("作成済みである").clone();
    for (value_id, label_id) in [(3, 4), (1, 2), (1, 1), (1, i32::MAX)] {
        let invalid = Schema::new(vec![
            Field::new("value", DataType::Int64).with_field_id(value_id),
            Field::nullable("label", DataType::String).with_field_id(label_id),
        ])
        .expect("型と列名は正しい");
        assert!(matches!(
            engine.alter_table(table, invalid),
            Err(Error::InvalidSchema { .. })
        ));
        assert_eq!(
            engine.table_schema(table).expect("テーブルが残っている"),
            &original
        );
        assert_eq!(
            engine
                .table_schema(table)
                .expect("テーブルがある")
                .partition_column_id(),
            2
        );
    }
    engine
        .alter_table(table, extended_schema())
        .expect("末尾に追加できる");
    let fields = engine.table_schema(table).expect("変更できた").fields();
    assert_eq!(fields[1].field_id(), 3);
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

    let mut schemas: Vec<Vec<(String, i32)>> = storage
        .files
        .iter()
        .filter(|(path, _)| path.ends_with(".parquet"))
        .map(|(_, bytes)| {
            ParquetReader::new(bytes)
                .expect("読める")
                .schema()
                .fields()
                .iter()
                // 列位置と ID が一致する場合も、Footer に ID が書かれていることを確認する。
                .map(|field| {
                    (
                        String::from(field.name()),
                        field.field_id().expect("すべてのカラムに ID がある"),
                    )
                })
                .collect()
        })
        .collect();
    schemas.sort();
    // パーティション用カラムが末尾へ移っても ID は変わらない。追加列の ID は 3 になる
    assert_eq!(
        schemas,
        vec![
            vec![
                (String::from("value"), 1),
                (String::from("_ake_partition_start"), 2)
            ],
            vec![
                (String::from("value"), 1),
                (String::from("label"), 3),
                (String::from("_ake_partition_start"), 2)
            ],
        ]
    );
}

/// カラムを足したスキーマで、既存のセグメントを書き直せる。
#[test]
fn rewrite_segments_with_schema_fills_added_columns_with_null() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(2), 0).expect("追加できる");
    engine.commit().expect("確定できる");
    storage.run(&mut engine);

    let paths: Vec<String> = engine
        .segments()
        .iter()
        .filter(|segment| segment.table == "clock")
        .map(|segment| segment.path.clone())
        .collect();
    assert_eq!(paths.len(), 1, "セグメントが 1 つでない");
    let lineage = BTreeMap::from([(paths[0].clone(), (1_i64, 1_i64))]);
    assert!(
        engine
            .rewrite_segments_with_schema(
                table,
                &paths,
                extended_schema(),
                Some(lineage),
                BTreeMap::new(),
            )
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
        .filter(|(candidate, _)| candidate.ends_with(".parquet") && *candidate != &paths[0])
        .map(|(_, bytes)| ParquetReader::new(bytes).expect("読める"))
        .next()
        .expect("書き直したファイルがある");
    let ids: Vec<_> = rewritten
        .schema()
        .fields()
        .iter()
        .map(|field| {
            (
                field.name(),
                field.field_id().expect("書き直したカラムに ID がある"),
            )
        })
        .collect();
    // 書き直しの出力でも、通常の行の追加と同じ ID を使う
    assert!(ids.contains(&("value", 1)), "元の列の ID が違う: {ids:?}");
    assert!(ids.contains(&("label", 3)), "追加列の ID が違う: {ids:?}");
    assert!(
        ids.contains(&("_ake_partition_start", 2)),
        "パーティション用の列の ID が違う: {ids:?}"
    );
    assert_eq!(rewritten.num_row_groups(), 1);
}

/// 行リネージを渡さない書き換えは、行 ID のカラムを書かない。
///
/// まだ Iceberg のカタログへ公開していないセグメントは、行 ID を持たない。その
/// セグメントをスキーマを広げて書き直すときは、来歴を引き継がず、行 ID を metadata.json
/// の組み立てで新しく割り当てる。ここでは、出力のスキーマに予約カラムが入らないことを
/// 確かめる。
#[test]
fn rewrite_segments_without_lineage_does_not_write_row_ids() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(2), 0).expect("追加できる");
    engine.commit().expect("確定できる");
    storage.run(&mut engine);

    let input = engine.segments()[0].clone();
    assert!(
        engine
            .rewrite_segments_with_schema(
                table,
                core::slice::from_ref(&input.path),
                extended_schema(),
                None,
                BTreeMap::new(),
            )
            .expect("書き直せる"),
        "書き直しが始まっていない"
    );
    storage.run(&mut engine);
    notifications(&mut engine);

    let rewritten = storage
        .files
        .iter()
        .filter(|(candidate, _)| candidate.ends_with(".parquet") && *candidate != &input.path)
        .map(|(_, bytes)| ParquetReader::new(bytes).expect("読める"))
        .next()
        .expect("書き直したファイルがある");
    let names: Vec<&str> = rewritten
        .schema()
        .fields()
        .iter()
        .map(|field| field.name())
        .collect();
    // 追加したカラムと、パーティション用のカラムは書く
    assert!(names.contains(&"label"), "追加したカラムがない: {names:?}");
    assert!(
        names.contains(&"_ake_partition_start"),
        "パーティション用のカラムがない: {names:?}"
    );
    // 来歴を渡していないため、行 ID のカラムは書かない。行 ID は metadata.json の
    // 組み立てで、新しいファイルとして割り当てる
    assert!(
        !names.contains(&"_row_id") && !names.contains(&"_last_updated_sequence_number"),
        "行リネージのカラムを書いている: {names:?}"
    );
}

/// スキーマを広げる書き換えで一覧に残した入力を、コンパクションの候補にしない。
///
/// 入力を一覧に残すのは、Iceberg のカタログの過去の版が参照するファイルを読めるように
/// するためであり、行はすべて出力に含まれている。入力には行リネージが無いため、
/// 書き直そうとするとコンパクションが中断する。
#[test]
fn rewrite_inputs_are_not_compaction_candidates() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    seal_one(&mut engine, &mut storage, table, 2);
    let input = engine.segments()[0].clone();
    assert!(
        engine
            .rewrite_segments_with_schema(
                table,
                core::slice::from_ref(&input.path),
                extended_schema(),
                Some(BTreeMap::from([(input.path.clone(), (0_i64, 1_i64))])),
                BTreeMap::new(),
            )
            .expect("書き直せる"),
        "書き直しが始まっていない"
    );
    storage.run(&mut engine);
    notifications(&mut engine);
    // 書き換えの入力と出力が、確定済みの一覧に残っている
    assert_eq!(engine.segments().len(), 2, "入力と出力が一覧に残っていない");
    let output = engine
        .segments()
        .iter()
        .find(|segment| segment.path != input.path)
        .expect("出力がある")
        .clone();
    // カタログの現在の版が持つ来歴だけで書き直そうとしても、置き換え済みの入力は選ばれない。
    // 選ばれると、行リネージを持たない入力の読み込みでコンパクションが中断する
    let lineage = BTreeMap::from([(output.path.clone(), (0_i64, 1_i64))]);
    let tables = BTreeSet::from([String::from("clock")]);
    assert_eq!(
        engine.rewrite_tables_with_lineage(&tables, &lineage),
        Ok(false),
        "置き換え済みの入力がコンパクションの候補になっている"
    );
    // 手動のコンパクションでも、置き換え済みの入力は候補にしない
    assert_eq!(
        engine.compact(),
        Ok(false),
        "置き換え済みの入力がコンパクションの候補になっている"
    );
}

/// 開き直したストアでも、スキーマを広げた書き換えの入力を候補にしない。
///
/// エンジンは書き換えの入力と出力を、Iceberg のカタログの過去の版を読むために一覧へ
/// 戻す。入力の行は出力にすべて含まれており、入力には来歴が無い。カタログの現在の版が
/// 持つ来歴だけを渡したときに、入力まで候補にすると、開き直すたびにコンパクションが
/// 中断する。
#[test]
fn recovered_rewrite_inputs_are_not_compaction_candidates() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    seal_one(&mut engine, &mut storage, table, 2);
    let input = engine.segments()[0].clone();
    assert!(
        engine
            .rewrite_segments_with_schema(
                table,
                core::slice::from_ref(&input.path),
                extended_schema(),
                Some(BTreeMap::from([(input.path.clone(), (0_i64, 1_i64))])),
                BTreeMap::new(),
            )
            .expect("書き直せる"),
        "書き直しが始まっていない"
    );
    storage.run(&mut engine);
    notifications(&mut engine);
    let output = engine
        .segments()
        .iter()
        .find(|segment| segment.path != input.path)
        .expect("出力がある")
        .clone();
    // エンジンを捨て、保存されているセグメントから開き直す。入力と出力が一覧に戻る
    drop(engine);
    let mut recovered = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut recovered);
    notifications(&mut recovered);
    recovered
        .create_table("clock", extended_schema())
        .expect("作成できる");
    assert_eq!(
        recovered.segments().len(),
        2,
        "入力と出力が一覧に戻っていない"
    );
    // カタログの現在の版が持つ来歴だけを渡す。入力には来歴が無いため候補にしない
    let lineage = BTreeMap::from([(output.path.clone(), (0_i64, 1_i64))]);
    let tables = BTreeSet::from([String::from("clock")]);
    assert_eq!(
        recovered.rewrite_tables_with_lineage(&tables, &lineage),
        Ok(false),
        "開き直した後で、置き換え済みの入力がコンパクションの候補になっている"
    );
}

/// 予約カラム名は、テーブルの作成でもカラム追加でも拒否する。
///
/// 予約名を追加できてしまうと、行を書くときの内部スキーマが重複して作れず、
/// その後の追加がパニックする。
#[test]
fn reserved_column_names_are_rejected_on_alter() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");

    for name in [
        "_ake_partition_start",
        "_AKE_PARTITION_START",
        "_row_id",
        "_last_updated_sequence_number",
    ] {
        let extended = Schema::new(vec![
            Field::new("value", DataType::Int64),
            Field::nullable(name, DataType::Int64),
        ])
        .expect("スキーマは正しい");
        assert!(
            matches!(
                engine.alter_table(table, extended),
                Err(Error::ReservedColumnName { .. })
            ),
            "予約名の追加が拒否されない: name={name}"
        );
    }
}

/// 予約カラム名を含むスキーマでは、テーブルを作れない。
#[test]
fn reserved_column_names_are_rejected_on_create() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    for name in ["_ake_partition_start", "_row_id"] {
        let reserved = Schema::new(vec![
            Field::new("value", DataType::Int64),
            Field::nullable(name, DataType::Int64),
        ])
        .expect("スキーマは正しい");
        assert!(
            matches!(
                engine.create_table("clock", reserved),
                Err(Error::ReservedColumnName { .. })
            ),
            "予約名のテーブルが作れてしまう: name={name}"
        );
    }
}

/// 既定値を渡す書き直しは、追加したカラムを既定値で埋める。
#[test]
fn rewrite_with_schema_fills_defaults() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    seal_one(&mut engine, &mut storage, table, 3);
    let inputs = engine.segments().to_vec();
    let mut lineage = BTreeMap::new();
    lineage.insert(inputs[0].path.clone(), (0, 1));

    let extended = Schema::new(vec![
        Field::new("value", DataType::Int64),
        Field::nullable("label", DataType::String),
    ])
    .expect("スキーマは正しい");
    let mut defaults = BTreeMap::new();
    defaults.insert(
        String::from("label"),
        DefaultValue::String(String::from("filled")),
    );
    assert_eq!(
        engine.rewrite_segments_with_schema(
            table,
            &[inputs[0].path.clone()],
            extended,
            Some(lineage),
            defaults,
        ),
        Ok(true)
    );
    storage.run(&mut engine);

    let output = engine
        .segments()
        .iter()
        .find(|segment| segment.path != inputs[0].path)
        .expect("出力がある")
        .path
        .clone();
    let bytes = storage.files.get(&output).expect("出力ファイルがある");
    let reader = ParquetReader::new(bytes).expect("出力を読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::String(labels) = batch.columns()[1].values() else {
        panic!("label が STRING ではない");
    };
    assert_eq!(labels, &["filled", "filled", "filled"]);
}

/// 既定値の型がカラムと合わない場合は、値を埋めずに NULL にする。
#[test]
fn rewrite_with_mismatched_default_leaves_null() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    seal_one(&mut engine, &mut storage, table, 2);
    let inputs = engine.segments().to_vec();
    let mut lineage = BTreeMap::new();
    lineage.insert(inputs[0].path.clone(), (0, 1));

    let extended = Schema::new(vec![
        Field::new("value", DataType::Int64),
        Field::nullable("label", DataType::String),
    ])
    .expect("スキーマは正しい");
    let mut defaults = BTreeMap::new();
    // 文字列のカラムに整数の既定値を渡す
    defaults.insert(String::from("label"), DefaultValue::Int64(7));
    assert_eq!(
        engine.rewrite_segments_with_schema(
            table,
            &[inputs[0].path.clone()],
            extended,
            Some(lineage),
            defaults,
        ),
        Ok(true)
    );
    storage.run(&mut engine);

    let output = engine
        .segments()
        .iter()
        .find(|segment| segment.path != inputs[0].path)
        .expect("出力がある")
        .path
        .clone();
    let bytes = storage.files.get(&output).expect("出力ファイルがある");
    let reader = ParquetReader::new(bytes).expect("出力を読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    assert!(
        batch.columns()[1].validity().is_some(),
        "型の合わない既定値は、値を埋めずに NULL にする"
    );
}
