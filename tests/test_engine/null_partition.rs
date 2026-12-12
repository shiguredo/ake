//! 値 transform のソースが NULL の行を、NULL パーティションへ振り分ける検証。
//!
//! NULL には transform を適用できない。そのため NULL の行は transform の結果の
//! パーティションではなく、`p/null` の 1 つのパーティションへまとめる。NULL だけの
//! バッチ、NULL と非 NULL の混在、パスからの復旧、連番の継続、コンパクションを確かめる。
//! void transform だけは NULL でない行と同じパーティションへ送る。

use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::id::TableId;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};
use ake::partition::{PartitionKey, PartitionSpec};

use super::{notifications, ready_engine};

/// 値 transform のソースになる `kind` (NULL を許容する Int64) と、値を持つ `value` のスキーマ。
fn int64_schema() -> Schema {
    Schema::new(vec![
        Field::nullable("kind", DataType::Int64),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい")
}

/// String の identity transform のソースになる `kind` と、値を持つ `value` のスキーマ。
fn string_schema() -> Schema {
    Schema::new(vec![
        Field::nullable("kind", DataType::String),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい")
}

/// `kind` の並びから、NULL を含む Int64 のバッチを作る。
///
/// NULL の行の `value` には、その行番号をそのまま入れる。NULL パーティションのファイルに
/// どの行が入ったかを、`value` の並びで確かめるためである。
fn int64_batch(kinds: &[Option<i64>]) -> ColumnBatch {
    let validity: Vec<bool> = kinds.iter().map(Option::is_some).collect();
    let values: Vec<i64> = kinds.iter().map(|kind| kind.unwrap_or(0)).collect();
    let source = if validity.iter().all(|valid| *valid) {
        Column::int64(values)
    } else {
        Column::int64(values)
            .with_validity(validity)
            .expect("有効フラグは正しい")
    };
    ColumnBatch::new(vec![
        source,
        Column::int64((0..kinds.len()).map(|row| row as i64).collect()),
    ])
    .expect("バッチは正しい")
}

/// `kind` の並びから、NULL を含む String のバッチを作る。
fn string_batch(kinds: &[Option<&str>]) -> ColumnBatch {
    let validity: Vec<bool> = kinds.iter().map(Option::is_some).collect();
    let values: Vec<String> = kinds
        .iter()
        .map(|kind| kind.unwrap_or_default().to_string())
        .collect();
    let source = if validity.iter().all(|valid| *valid) {
        Column::string(values)
    } else {
        Column::string(values)
            .with_validity(validity)
            .expect("有効フラグは正しい")
    };
    ColumnBatch::new(vec![
        source,
        Column::int64((0..kinds.len()).map(|row| row as i64).collect()),
    ])
    .expect("バッチは正しい")
}

/// 指定したパーティションでテーブルを作る。
fn create_table(
    engine: &mut Engine,
    name: &str,
    schema: Schema,
    partition: PartitionSpec,
) -> TableId {
    engine
        .create_table_with_partition(name, schema, partition)
        .expect("値 transform のテーブルを作れる")
}

/// 通知から、公開されたセグメントの (パス, パーティションキー) を取り出す。
fn sealed_segments(notifications: &[Notification]) -> Vec<(String, PartitionKey)> {
    notifications
        .iter()
        .filter_map(|notification| match notification {
            Notification::SegmentSealed { segment } => {
                Some((segment.path.clone(), segment.partition.clone()))
            }
            _ => None,
        })
        .collect()
}

/// セグメントの Parquet から、`value` の並びと `kind` の有効フラグを読む。
fn rows_of(bytes: &[u8]) -> (Vec<i64>, Option<Vec<bool>>) {
    let reader = ParquetReader::new(bytes).expect("セグメントを読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::Int64(values) = batch.columns()[1].values() else {
        panic!("value が INT64 ではない");
    };
    (
        values.clone(),
        batch.columns()[0].validity().map(<[bool]>::to_vec),
    )
}

/// セグメントの Parquet から、String の `kind` の並びと有効フラグを読む。
fn strings_of(bytes: &[u8]) -> (Vec<String>, Option<Vec<bool>>) {
    let reader = ParquetReader::new(bytes).expect("セグメントを読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::String(values) = batch.columns()[0].values() else {
        panic!("kind が STRING ではない");
    };
    (
        values.clone(),
        batch.columns()[0].validity().map(<[bool]>::to_vec),
    )
}

/// identity transform の NULL の行は、NULL の 1 つのパーティションへまとめる。
#[test]
fn identity_routes_null_rows_to_the_null_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(
        &mut engine,
        "events",
        int64_schema(),
        PartitionSpec::identity(0),
    );

    // NULL と非 NULL を交互に並べ、行の順序がどちらのパーティションでも保たれることを確かめる
    engine
        .append(
            table,
            &int64_batch(&[Some(2), None, Some(2), None, Some(-1)]),
            0,
        )
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    let mut sealed = sealed_segments(&notifications(&mut engine));
    sealed.sort();
    assert_eq!(
        sealed,
        vec![
            (
                "tables/events/p/i64_0000000000000002/000000.parquet".to_string(),
                PartitionKey::identity(2)
            ),
            (
                "tables/events/p/i64_ffffffffffffffff/000000.parquet".to_string(),
                PartitionKey::identity(-1)
            ),
            (
                "tables/events/p/null/000000.parquet".to_string(),
                PartitionKey::null()
            ),
        ],
        "NULL の行が NULL 以外のパーティションに混ざった"
    );

    // NULL パーティションには NULL の行だけが、元の順序のまま入る
    let bytes = storage
        .files
        .get("tables/events/p/null/000000.parquet")
        .expect("NULL パーティションのファイルがある");
    assert_eq!(rows_of(bytes), (vec![1, 3], Some(vec![false, false])));
    // 値のパーティションには NULL の行が入らない
    let bytes = storage
        .files
        .get("tables/events/p/i64_0000000000000002/000000.parquet")
        .expect("値 2 のファイルがある");
    assert_eq!(rows_of(bytes), (vec![0, 2], Some(vec![true, true])));
}

/// NULL だけのバッチでも、NULL パーティションのセグメントを開く。
#[test]
fn null_only_batch_opens_the_null_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(
        &mut engine,
        "events",
        int64_schema(),
        PartitionSpec::truncate(0, 10),
    );
    engine
        .append(table, &int64_batch(&[None, None, None]), 0)
        .expect("NULL だけでも追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    assert_eq!(
        sealed_segments(&notifications(&mut engine)),
        vec![(
            "tables/events/p/null/000000.parquet".to_string(),
            PartitionKey::null()
        )],
        "NULL だけのバッチで NULL パーティション以外のセグメントができた"
    );
    let bytes = storage
        .files
        .get("tables/events/p/null/000000.parquet")
        .expect("NULL パーティションのファイルがある");
    assert_eq!(rows_of(bytes), (vec![0, 1, 2], Some(vec![false; 3])));
}

/// String の identity transform でも、NULL の行は NULL パーティションへ送る。
#[test]
fn string_identity_routes_null_rows_to_the_null_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(
        &mut engine,
        "events",
        string_schema(),
        PartitionSpec::identity(0),
    );
    engine
        .append(
            table,
            &string_batch(&[Some("abc"), None, Some(""), None]),
            0,
        )
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    let mut sealed = sealed_segments(&notifications(&mut engine));
    sealed.sort();
    assert_eq!(
        sealed,
        vec![
            (
                "tables/events/p/null/000000.parquet".to_string(),
                PartitionKey::null()
            ),
            (
                "tables/events/p/s_/000000.parquet".to_string(),
                PartitionKey::string_identity(String::new())
            ),
            (
                "tables/events/p/s_YWJj/000000.parquet".to_string(),
                PartitionKey::string_identity(String::from("abc"))
            ),
        ],
        "NULL の行が String のパーティションに混ざった"
    );

    let bytes = storage
        .files
        .get("tables/events/p/null/000000.parquet")
        .expect("NULL パーティションのファイルがある");
    let (values, validity) = strings_of(bytes);
    assert_eq!(values, vec![String::new(), String::new()]);
    assert_eq!(validity, Some(vec![false, false]));
    // 空文字列は NULL ではないため、空文字列のパーティションに入る
    let bytes = storage
        .files
        .get("tables/events/p/s_/000000.parquet")
        .expect("空文字列のファイルがある");
    assert_eq!(strings_of(bytes), (vec![String::new()], Some(vec![true])));
}

/// bucket と truncate の transform でも、NULL の行は NULL パーティションへ送る。
#[test]
fn bucket_and_truncate_route_null_rows_to_the_null_partition() {
    for (name, partition, kind, value_path) in [
        (
            "buckets",
            PartitionSpec::bucket(0, 16),
            // 34 の bucket は 3 である
            34,
            "tables/buckets/p/bucket_3/000000.parquet",
        ),
        (
            "truncated",
            PartitionSpec::truncate(0, 10),
            // 20 は幅 10 で切り捨てても 20 のままである
            20,
            "tables/truncated/p/trunc_0000000000000014/000000.parquet",
        ),
    ] {
        let (mut engine, mut storage) = ready_engine(EngineConfig::new());
        let table = create_table(&mut engine, name, int64_schema(), partition);
        engine
            .append(table, &int64_batch(&[Some(kind), None, Some(kind)]), 0)
            .expect("追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);

        let mut sealed = sealed_segments(&notifications(&mut engine));
        sealed.sort();
        assert_eq!(
            sealed.len(),
            2,
            "transform の結果のパーティションと NULL パーティションに分かれなかった: table={name}"
        );
        // 並び順はパスに依存するため、どちらのパーティションも含まれることを確かめる
        assert!(
            sealed
                .iter()
                .any(|(path, key)| path == value_path && *key != PartitionKey::null()),
            "transform の結果のパーティションが無い: table={name}, sealed={sealed:?}"
        );
        assert!(
            sealed.iter().any(|(path, key)| {
                *path == format!("tables/{name}/p/null/000000.parquet")
                    && *key == PartitionKey::null()
            }),
            "NULL パーティションが無い: table={name}, sealed={sealed:?}"
        );
        let bytes = storage
            .files
            .get(&format!("tables/{name}/p/null/000000.parquet"))
            .expect("NULL パーティションのファイルがある");
        assert_eq!(rows_of(bytes), (vec![1], Some(vec![false])));
    }
}

/// void transform は NULL の行も含めて、すべての行を 1 つのパーティションへ送る。
#[test]
fn void_keeps_null_rows_in_the_void_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(
        &mut engine,
        "events",
        int64_schema(),
        PartitionSpec::void(0),
    );
    engine
        .append(table, &int64_batch(&[Some(-5), None, Some(7)]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    assert_eq!(
        sealed_segments(&notifications(&mut engine)),
        vec![(
            "tables/events/p/void/000000.parquet".to_string(),
            PartitionKey::void()
        )],
        "void transform が NULL パーティションを作った"
    );
    let bytes = storage
        .files
        .get("tables/events/p/void/000000.parquet")
        .expect("void のファイルがある");
    assert_eq!(
        rows_of(bytes),
        (vec![0, 1, 2], Some(vec![true, false, true]))
    );
}

/// 復旧した後も、NULL パーティションの連番の続きを使う。
#[test]
fn recovery_continues_the_null_partition_sequence() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(
        &mut engine,
        "events",
        int64_schema(),
        PartitionSpec::identity(0),
    );
    engine
        .append(table, &int64_batch(&[None, Some(1)]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 2);

    // 同じストレージから起動し直し、NULL パーティションの復旧と連番の継続を確かめる
    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    let recovered = notifications(&mut engine);
    assert!(
        matches!(recovered.first(), Some(Notification::Ready { .. })),
        "復旧が完了していない: {recovered:?}"
    );
    let partitions: Vec<PartitionKey> = engine
        .segments()
        .iter()
        .map(|segment| segment.partition.clone())
        .collect();
    assert!(
        partitions.contains(&PartitionKey::null()),
        "復旧で NULL パーティションが戻っていない: {partitions:?}"
    );
    let table = create_table(
        &mut engine,
        "events",
        int64_schema(),
        PartitionSpec::identity(0),
    );
    engine
        .append(table, &int64_batch(&[None]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let paths: Vec<String> = engine
        .segments()
        .iter()
        .map(|segment| segment.path.clone())
        .collect();
    assert!(
        paths.contains(&"tables/events/p/null/000001.parquet".to_string()),
        "復旧後の連番が続いていない: paths={paths:?}"
    );
}

/// コンパクションは、NULL パーティションのセグメントもまとめる。
#[test]
fn compaction_merges_the_null_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(
        &mut engine,
        "events",
        int64_schema(),
        PartitionSpec::identity(0),
    );
    for monotonic_ms in 0..2 {
        engine
            .append(table, &int64_batch(&[None, None]), monotonic_ms)
            .expect("追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);
    }
    notifications(&mut engine);
    assert_eq!(
        engine.segments().len(),
        2,
        "コミットごとにセグメントができる"
    );

    assert!(engine.compact().expect("コンパクションを始められる"));
    storage.run(&mut engine);
    let compacted = notifications(&mut engine)
        .into_iter()
        .find_map(|notification| match notification {
            Notification::CompactionCompleted { segment, replaced } => {
                Some((segment, replaced.len()))
            }
            _ => None,
        })
        .expect("コンパクションが完了する");
    assert_eq!(
        compacted.1, 2,
        "NULL パーティションの 2 つのセグメントをまとめる"
    );
    assert_eq!(compacted.0.partition, PartitionKey::null());
    assert_eq!(compacted.0.num_rows, Some(4));
    assert_eq!(
        compacted.0.path,
        "tables/events/p/null/000000-000001.parquet"
    );
    let bytes = storage
        .files
        .get(&compacted.0.path)
        .expect("まとめたファイルがある");
    assert_eq!(rows_of(bytes), (vec![0, 1, 0, 1], Some(vec![false; 4])));
}

/// NULL パーティションのファイルは、時間 transform のパーティションとして扱わない。
#[test]
fn null_partition_is_not_a_time_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(
        &mut engine,
        "events",
        int64_schema(),
        PartitionSpec::truncate(0, 10),
    );
    engine
        .append(table, &int64_batch(&[None]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let segment = &engine.segments()[0];
    assert_eq!(segment.partition, PartitionKey::null());
    assert_eq!(segment.partition_start_ms(), None);
    assert!(segment.partition_is_null());
    assert!(!segment.partition_is_void());
}
