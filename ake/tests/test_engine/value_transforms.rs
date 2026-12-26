//! bucket / void transform のパーティションを検証する。
//!
//! ソースの Int64 カラムに transform を適用した結果ごとにバッチを分割し、結果ごとの
//! セグメントへ追記する。保存パスは transform ごとに衝突しない表現になり、負の値も含めて
//! 復旧で元のキーへ戻せる。

use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::error::Error;
use ake::event::Event;
use ake::id::TableId;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};
use ake::partition::{PartitionKey, PartitionSpec};

use super::{notifications, ready_engine};

/// 値 transform のソースになる `kind` と、値を持つ `value` のスキーマ。
fn schema() -> Schema {
    Schema::new(vec![
        Field::new("kind", DataType::Int64),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい")
}

/// `kind` の並びから、ソースと値を組にしたバッチを作る。
fn batch(kinds: &[i64]) -> ColumnBatch {
    ColumnBatch::new(vec![
        Column::int64(kinds.to_vec()),
        Column::int64(kinds.iter().map(|kind| kind * 10).collect()),
    ])
    .expect("バッチは正しい")
}

/// 指定した transform でテーブルを作る。
fn create_table(engine: &mut Engine, name: &str, transform: PartitionSpec) -> TableId {
    engine
        .create_table_with_partition(name, schema(), transform)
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

/// セグメントの Parquet から、`kind` の並びを読む。
fn kinds_of(bytes: &[u8]) -> Vec<i64> {
    let reader = ParquetReader::new(bytes).expect("セグメントを読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::Int64(kinds) = batch.columns()[0].values() else {
        panic!("kind が INT64 ではない");
    };
    kinds.clone()
}

/// bucket transform は、ハッシュを bucket の数で割った余りごとに行を振り分ける。
#[test]
fn append_routes_rows_by_the_bucket_value() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(&mut engine, "events", PartitionSpec::bucket(0, 16));

    // 34 のハッシュは 2017239379 であり、16 で割った余りは 3 になる。0 は 12、-1 は 8、
    // 100 は 0 になる (Apache Iceberg Table Spec の Appendix B のハッシュを使う)
    engine
        .append(table, &batch(&[34, 0, 34, -1, 100, 34]), 0)
        .expect("追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let published = notifications(&mut engine);

    let mut sealed = sealed_segments(&published);
    sealed.sort();
    assert_eq!(
        sealed,
        vec![
            (
                "tables/events/p/bucket_0/000000.parquet".to_string(),
                PartitionKey::bucket(0)
            ),
            (
                "tables/events/p/bucket_12/000000.parquet".to_string(),
                PartitionKey::bucket(12)
            ),
            (
                "tables/events/p/bucket_3/000000.parquet".to_string(),
                PartitionKey::bucket(3)
            ),
            (
                "tables/events/p/bucket_8/000000.parquet".to_string(),
                PartitionKey::bucket(8)
            ),
        ],
        "bucket ごとに別のパーティションのセグメントができ、連番はパーティションごとに 0 から始まる"
    );
    assert!(published.contains(&Notification::CommitCompleted { commit }));

    // 各行は、そのハッシュのパーティションだけに入る。行の順序も保たれる
    let bucket_3 = storage
        .files
        .get("tables/events/p/bucket_3/000000.parquet")
        .expect("bucket 3 のファイルがある");
    assert_eq!(kinds_of(bucket_3), vec![34, 34, 34]);
    let bucket_0 = storage
        .files
        .get("tables/events/p/bucket_0/000000.parquet")
        .expect("bucket 0 のファイルがある");
    assert_eq!(kinds_of(bucket_0), vec![100]);
}

/// void transform は、すべての行を 1 つのパーティションへ送る。
#[test]
fn append_sends_every_row_to_the_void_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(&mut engine, "events", PartitionSpec::void(0));

    engine
        .append(table, &batch(&[-5, 0, 7]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    assert_eq!(
        sealed_segments(&notifications(&mut engine)),
        vec![(
            "tables/events/p/void/000000.parquet".to_string(),
            PartitionKey::void()
        )],
        "void transform は 1 つのパーティションにだけ書く"
    );
    let bytes = storage
        .files
        .get("tables/events/p/void/000000.parquet")
        .expect("void のファイルがある");
    assert_eq!(kinds_of(bytes), vec![-5, 0, 7]);
}

/// bucket / void のパーティションへは、追記先を明示できない。
#[test]
fn explicit_partition_is_rejected_for_value_transforms() {
    for (name, partition) in [
        ("bucket", PartitionSpec::bucket(0, 16)),
        ("void", PartitionSpec::void(0)),
    ] {
        let (mut engine, _storage) = ready_engine(EngineConfig::new());
        let table = create_table(&mut engine, name, partition);
        assert_eq!(
            engine.append_to_partition(table, 0, &batch(&[1])),
            Err(Error::ExplicitPartitionNotSupported { table }),
            "値 transform の追記先を外から指定できてしまった: table={name}"
        );
    }
}

/// 値 transform だけのパーティションは、保持期間つきのストアでも作れて、時間では期限切れに
/// ならない。
#[test]
fn value_transforms_do_not_expire_by_time() {
    let mut config = EngineConfig::new();
    config.retention = Retention {
        max_age_ms: Some(3_600_000),
        table_max_age_ms: Default::default(),
    };
    for (name, partition) in [
        ("bucket", PartitionSpec::bucket(0, 16)),
        ("void", PartitionSpec::void(0)),
    ] {
        let (mut engine, mut storage) = ready_engine(config.clone());
        let schema = Schema::new(vec![
            Field::new("kind", DataType::Int64),
            Field::new("value", DataType::Int64),
        ])
        .expect("スキーマは正しい");
        let table = engine
            .create_table_with_partition(name, schema, partition)
            .unwrap_or_else(|error| {
                panic!(
                    "値 transform のテーブルを保持期間つきで作れない: table={name}, error={error}"
                )
            });
        let batch = ColumnBatch::new(vec![Column::int64(vec![1]), Column::int64(vec![10])])
            .expect("バッチは正しい");
        engine.append(table, &batch, 0).expect("追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);
        notifications(&mut engine);

        // 時間を大きく進めても、値 transform だけのパーティションは落ちない
        engine
            .handle_event(Event::Tick {
                now_ms: 100 * 3_600_000,
            })
            .expect("ティックを受け付ける");
        storage.run(&mut engine);
        assert!(
            !notifications(&mut engine)
                .iter()
                .any(|notification| matches!(notification, Notification::PartitionDropped { .. })),
            "値 transform だけのパーティションが時間で期限切れになった: table={name}"
        );
        assert_eq!(
            engine.segments().len(),
            1,
            "セグメントが落ちている: table={name}"
        );
    }
}

/// bucket の数は、直接 spec を組み立てても 1 以上で上限以下に限る。
#[test]
fn transform_parameters_must_be_within_the_valid_range() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let schema = Schema::new(vec![
        Field::new("kind", DataType::Int64),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    for (partition, reason) in [
        (
            PartitionSpec::bucket(0, 0),
            "the bucket count must be positive",
        ),
        (
            PartitionSpec::user_column(
                0,
                ake::iceberg::schema::PartitionTransform::Bucket(u32::MAX),
            ),
            "the bucket count exceeds the maximum",
        ),
    ] {
        assert_eq!(
            engine.create_table_with_partition("events", schema.clone(), partition),
            Err(Error::InvalidPartitionSpec { reason }),
            "不正なパラメータの spec を受け入れた"
        );
    }
}

/// 復旧した後も、パーティションごとの連番の続きを使う。
#[test]
fn recovery_continues_the_sequence_of_each_value_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    // 34 は bucket 3、100 は bucket 0 に入る
    let table = create_table(&mut engine, "events", PartitionSpec::bucket(0, 16));
    engine
        .append(table, &batch(&[34, 100]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let first_count = engine.segments().len();
    assert_eq!(first_count, 2);

    // 同じストレージから起動し直し、それぞれのパーティションへ次の連番で追記する
    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    let _ready = engine.poll_notification();
    let table = create_table(&mut engine, "events", PartitionSpec::bucket(0, 16));
    engine
        .append(table, &batch(&[34, 100]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let paths: Vec<String> = engine
        .segments()
        .iter()
        .map(|segment| segment.path.clone())
        .collect();
    assert!(
        paths.contains(&"tables/events/p/bucket_0/000001.parquet".to_string()),
        "復旧後の連番が続いていない: paths={paths:?}"
    );
    assert!(
        paths.contains(&"tables/events/p/bucket_3/000001.parquet".to_string()),
        "復旧後の連番が続いていない: paths={paths:?}"
    );
}

/// 復旧で見つけたセグメントのパーティションの種類が spec と違えば拒否する。
#[test]
fn recovery_rejects_a_table_whose_value_transform_changed() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = create_table(&mut engine, "events", PartitionSpec::bucket(0, 16));
    engine.append(table, &batch(&[34]), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 1);

    // 同じ名前のテーブルを、別の値 transform では作れない
    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    let schema = Schema::new(vec![
        Field::new("kind", DataType::Int64),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    assert_eq!(
        engine.create_table_with_partition("events", schema, PartitionSpec::void(0)),
        Err(Error::PartitionKindMismatch {
            name: "events".to_string(),
        })
    );
}
