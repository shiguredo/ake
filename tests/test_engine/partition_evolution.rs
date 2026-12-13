//! 実行中の partition spec の変更 (partition evolution) を検証する。
//!
//! spec を変えると、開いているセグメントは確定し、以降の追記は新しい spec で行う。古い
//! データファイルは作成時の spec ID を持ち続け、パスにもその spec ID が残る。連番・復旧・
//! コンパクションは spec ID とパーティションキーの組で扱う。

use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::error::Error;
use ake::iceberg::schema::PartitionTransform;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};
use ake::partition::{PartitionKey, PartitionSpec, PartitionSpecs};

use super::memory_storage::MemoryStorage;
use super::{notifications, ready_engine};

/// `value` (Int64) と `label` (String) を持つスキーマ。
fn schema() -> Schema {
    Schema::new(vec![
        Field::new("value", DataType::Int64),
        Field::new("label", DataType::String),
    ])
    .expect("スキーマは正しい")
}

/// `label` の値を持つバッチを作る。`value` は行番号である。
fn batch(labels: &[&str]) -> ColumnBatch {
    ColumnBatch::new(vec![
        Column::int64((0..labels.len()).map(|row| row as i64).collect()),
        Column::string(labels.iter().map(|label| (*label).to_string()).collect()),
    ])
    .expect("バッチは正しい")
}

/// 受け付けた時刻の 1 時間ごとの spec。
fn hourly() -> PartitionSpec {
    PartitionSpec::time(PartitionTransform::Hour)
}

/// `label` の String の identity transform の spec。
fn by_label() -> PartitionSpec {
    PartitionSpec::identity(1)
}

/// 通知から、公開されたセグメントのパスを取り出して並べる。
fn sealed_paths(notifications: &[Notification]) -> Vec<String> {
    let mut paths: Vec<String> = notifications
        .iter()
        .filter_map(|notification| match notification {
            Notification::SegmentSealed { segment } => Some(segment.path.clone()),
            _ => None,
        })
        .collect();
    paths.sort();
    paths
}

/// 公開されたセグメントの、spec ID とパーティションキーを並べる。
fn sealed_partitions(engine: &Engine) -> Vec<(u32, PartitionKey)> {
    engine
        .segments()
        .iter()
        .map(|segment| (segment.partition.spec_id(), segment.partition.clone()))
        .collect()
}

/// 指定したパスのセグメントの Parquet から、`value` カラムの Int64 の並びを読む。
fn values_of(storage: &MemoryStorage, path: &str) -> Vec<i64> {
    let bytes = storage.files.get(path).expect("セグメントがある");
    let reader = ParquetReader::new(bytes).expect("セグメントを読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::Int64(values) = batch.columns()[0].values() else {
        panic!("value カラムが INT64 ではない: path={path}");
    };
    values.clone()
}

/// spec を変えると、開いていた旧 spec のセグメントを確定し、以降の追記を新しい spec で書く。
#[test]
fn altering_the_partition_spec_seals_old_segments() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition("events", schema(), hourly())
        .expect("テーブルを作れる");

    // 旧 spec のセグメントを開いたまま、spec を変える
    engine
        .append(table, &batch(&["first"]), 0)
        .expect("旧 spec へ追加できる");
    let spec_id = engine
        .alter_partition(table, by_label())
        .expect("spec を変えられる");
    assert_eq!(spec_id, 1, "新しい spec の ID が 1 ではない");
    // 開いていたセグメントは確定し、ストレージの操作が完了すると公開される
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    assert_eq!(
        sealed_paths(&published),
        vec!["tables/events/p/0/000000.parquet".to_string()],
        "旧 spec のセグメントが確定していない"
    );

    // 新しい spec では label の値ごとにセグメントが分かれ、パスに `v1_` が付く
    engine
        .append(table, &batch(&["a", "b", "a"]), 1_000)
        .expect("新 spec へ追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    assert!(
        published.contains(&Notification::CommitCompleted { commit }),
        "コミットが完了していない: {published:?}"
    );
    assert_eq!(
        sealed_paths(&published),
        vec![
            "tables/events/p/v1_s_YQ/000000.parquet".to_string(),
            "tables/events/p/v1_s_Yg/000000.parquet".to_string(),
        ],
        "新しい spec のセグメントが spec ID つきのパスになっていない"
    );
    // 旧 spec の行は、作成時のパスのまま残る
    assert_eq!(
        values_of(&storage, "tables/events/p/0/000000.parquet"),
        vec![0]
    );
    assert_eq!(
        values_of(&storage, "tables/events/p/v1_s_YQ/000000.parquet"),
        vec![0, 2]
    );
    assert_eq!(
        values_of(&storage, "tables/events/p/v1_s_Yg/000000.parquet"),
        vec![1]
    );

    // 確定済みの一覧でも、セグメントが使った spec ID を取り違えない
    let partitions = sealed_partitions(&engine);
    assert_eq!(partitions.len(), 3);
    assert!(
        partitions
            .iter()
            .any(|(id, key)| { *id == 0 && key.spec_id() == 0 && key.time_start_ms() == Some(0) })
    );
    assert!(partitions.iter().any(|(id, key)| *id == 1
        && key.spec_id() == 1
        && key.string_identity_value() == Some("a")));
}

/// 現在の spec と同じ指定へ変えても、履歴は増えず、開いているセグメントも確定しない。
#[test]
fn altering_to_the_current_spec_does_nothing() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition("events", schema(), by_label())
        .expect("テーブルを作れる");
    engine.append(table, &batch(&["a"]), 0).expect("追加できる");

    let spec_id = engine
        .alter_partition(table, by_label())
        .expect("同じ spec へ変えられる");
    assert_eq!(spec_id, 0, "同じ spec へ変えたのに spec ID が進んだ");
    assert!(
        engine.poll_action().is_none(),
        "同じ spec へ変えたのにセグメントを確定しようとした"
    );
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(notifications(&mut engine).contains(&Notification::CommitCompleted { commit }));
    // spec ID は 0 のままで、パスにも `v1_` が付かない
    assert_eq!(
        engine
            .segments()
            .iter()
            .map(|segment| (segment.path.as_str(), segment.partition.spec_id()))
            .collect::<Vec<_>>(),
        vec![("tables/events/p/s_YQ/000000.parquet", 0)],
        "同じ spec へ変えたのにパスか spec ID が変わった"
    );
}

/// 元の spec に戻すときは、履歴へ同じ spec を追加せず、現在の spec だけを切り替える。
#[test]
fn altering_back_to_an_existing_spec_switches_the_current_spec() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition("events", schema(), hourly())
        .expect("テーブルを作れる");
    // spec 0 (hourly) → spec 1 (by_label) → spec 0 (hourly) と変える
    engine
        .append(table, &batch(&["first"]), 0)
        .expect("追加できる");
    assert_eq!(
        engine
            .alter_partition(table, by_label())
            .expect("spec を変えられる"),
        1
    );
    engine
        .append(table, &batch(&["a"]), 1_000)
        .expect("追加できる");
    let spec_id = engine
        .alter_partition(table, hourly())
        .expect("元の spec へ戻せる");
    assert_eq!(spec_id, 0, "履歴にある spec を追加してしまった");
    // 旧 spec の開いていたセグメントは確定し、以降の追加は spec 0 のパスへ書く
    storage.run(&mut engine);
    notifications(&mut engine);
    engine
        .append(table, &batch(&["second"]), 2_000)
        .expect("追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    assert!(published.contains(&Notification::CommitCompleted { commit }));
    assert_eq!(
        sealed_paths(&published),
        vec!["tables/events/p/0/000001.parquet".to_string()],
        "元の spec のパスへ書き戻していない: spec_id={spec_id}"
    );
    // 履歴は 2 つのままであり、spec 0 のパスが使われている
    assert!(
        engine
            .segments()
            .iter()
            .all(|segment| segment.partition.spec_id() != 2),
        "spec 2 のパスを作ってしまった"
    );
}

/// 再起動しても、spec の履歴と作成時の spec ID をパスから復元できる。
#[test]
fn recovery_restores_the_spec_history_and_continues_sequences_per_spec() {
    let config = EngineConfig::new();
    let (mut engine, mut storage) = ready_engine(config.clone());
    let table = engine
        .create_table_with_partition("events", schema(), hourly())
        .expect("テーブルを作れる");
    engine
        .append(table, &batch(&["first"]), 0)
        .expect("旧 spec へ追加できる");
    engine
        .alter_partition(table, by_label())
        .expect("spec を変えられる");
    engine
        .append(table, &batch(&["a"]), 1_000)
        .expect("新 spec へ追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(notifications(&mut engine).contains(&Notification::CommitCompleted { commit }));
    let before = sealed_partitions(&engine);

    // 同じストレージから起動し直し、カタログに記録したはずの履歴を渡す
    let mut restored = Engine::new(config).expect("エンジンを作れる");
    storage.run(&mut restored);
    assert!(notifications(&mut restored).contains(&Notification::Ready {
        deleted_incomplete_segments: 0,
        deleted_superseded_segments: 0,
    }));
    let table = restored
        .create_table_with_partitions(
            "events",
            schema(),
            PartitionSpecs::new(vec![hourly(), by_label()], 1).expect("履歴は正しい"),
        )
        .expect("履歴つきでテーブルを作れる");
    assert_eq!(
        sealed_partitions(&restored),
        before,
        "復旧後の spec ID が違う"
    );

    // 新 spec の同じパーティションへ追加すると、その spec の連番の続きになる
    restored
        .append(table, &batch(&["a"]), 2_000)
        .expect("追加できる");
    let commit = restored.commit().expect("コミットできる");
    storage.run(&mut restored);
    let published = notifications(&mut restored);
    assert!(published.contains(&Notification::CommitCompleted { commit }));
    assert_eq!(
        sealed_paths(&published),
        vec!["tables/events/p/v1_s_YQ/000001.parquet".to_string()],
        "spec ID ごとの連番が続いていない"
    );
}

/// 履歴に無い spec ID のセグメントがある場合は、復旧したテーブルの登録を拒否する。
#[test]
fn recovery_rejects_a_partition_spec_id_missing_from_the_history() {
    let config = EngineConfig::new();
    let (mut engine, mut storage) = ready_engine(config.clone());
    let table = engine
        .create_table_with_partition("events", schema(), hourly())
        .expect("テーブルを作れる");
    engine
        .alter_partition(table, by_label())
        .expect("spec を変えられる");
    engine
        .append(table, &batch(&["a"]), 1_000)
        .expect("新 spec へ追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(notifications(&mut engine).contains(&Notification::CommitCompleted { commit }));

    // 履歴を旧 spec だけにすると、新 spec のパスを説明できない
    let mut restored = Engine::new(config).expect("エンジンを作れる");
    storage.run(&mut restored);
    notifications(&mut restored);
    let error = restored
        .create_table_with_partitions(
            "events",
            schema(),
            PartitionSpecs::new(vec![hourly()], 0).expect("履歴は正しい"),
        )
        .expect_err("履歴に無い spec ID のセグメントを受け入れた");
    assert!(
        matches!(error, Error::PartitionKindMismatch { .. }),
        "{error:?}"
    );
}

/// コンパクションは spec をまたがず、出力も入力の spec ID を引き継ぐ。
#[test]
fn compaction_never_merges_segments_of_different_specs() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition("events", schema(), hourly())
        .expect("テーブルを作れる");
    // 旧 spec の同じパーティションに 2 つのセグメントを作る
    for _ in 0..2 {
        engine
            .append(table, &batch(&["first"]), 0)
            .expect("旧 spec へ追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);
        notifications(&mut engine);
    }
    // 新 spec の同じパーティションにも 2 つのセグメントを作る
    engine
        .alter_partition(table, by_label())
        .expect("spec を変えられる");
    for _ in 0..2 {
        engine
            .append(table, &batch(&["a"]), 1_000)
            .expect("新 spec へ追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);
        notifications(&mut engine);
    }
    assert_eq!(engine.segments().len(), 4, "前提のセグメント数が違う");

    // 最初のコンパクションは、旧 spec の隣り合う 2 つをまとめる
    assert!(engine.compact().expect("コンパクションを始められる"));
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    let completed = published
        .iter()
        .find_map(|notification| match notification {
            Notification::CompactionCompleted { segment, .. } => Some(segment.path.clone()),
            _ => None,
        });
    assert_eq!(
        completed,
        Some("tables/events/p/0/000000-000001.parquet".to_string()),
        "旧 spec のセグメントが spec をまたいでまとめられた: {published:?}"
    );
    let merged = engine
        .segments()
        .iter()
        .find(|segment| segment.path == "tables/events/p/0/000000-000001.parquet")
        .expect("まとめたセグメントがある");
    assert_eq!(merged.partition.spec_id(), 0, "旧 spec の spec ID を失った");
    assert_eq!(merged.sequence, 0);
    assert_eq!(merged.last_sequence, 1);

    // 次のコンパクションは、新 spec の隣り合う 2 つをまとめる
    assert!(engine.compact().expect("コンパクションを始められる"));
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    let completed = published
        .iter()
        .find_map(|notification| match notification {
            Notification::CompactionCompleted { segment, .. } => Some(segment.path.clone()),
            _ => None,
        });
    assert_eq!(
        completed,
        Some("tables/events/p/v1_s_YQ/000000-000001.parquet".to_string()),
        "新 spec のセグメントが spec をまたいでまとめられた: {published:?}"
    );
    let merged = engine
        .segments()
        .iter()
        .find(|segment| segment.path == "tables/events/p/v1_s_YQ/000000-000001.parquet")
        .expect("まとめたセグメントがある");
    assert_eq!(merged.partition.spec_id(), 1, "新 spec の spec ID を失った");
}
