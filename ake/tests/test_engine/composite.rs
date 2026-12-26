//! 複数フィールドのパーティションを検証する。
//!
//! 時間 transform と値 transform を組み合わせた複合キーで、行ごとにバッチを分割し、
//! 複合キーごとのセグメントへ追記する。保存パスは型付きのコンポーネントを `.` で結合した
//! 名前になり、復旧でコンポーネントの数と種類を厳密に確かめる。連番・ローテーション・
//! コンパクション・リテンションの拒否も複合キーに合わせて確かめる。

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::error::Error;
use ake::event::Event;
use ake::iceberg::schema::PartitionTransform;
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};
use ake::partition::{PartitionComponent, PartitionField, PartitionKey, PartitionSpec};

use super::{notifications, ready_engine};

/// 時間 transform のフィールドと、String の identity transform のフィールドからなる spec。
fn time_and_string_identity() -> PartitionSpec {
    PartitionSpec::new(vec![
        PartitionField::time(PartitionTransform::Hour),
        PartitionField::user_column(1, PartitionTransform::Identity),
    ])
}

/// 2 つの Int64 の identity transform のフィールドからなる spec。
fn identity_and_identity() -> PartitionSpec {
    PartitionSpec::new(vec![
        PartitionField::user_column(0, PartitionTransform::Identity),
        PartitionField::user_column(1, PartitionTransform::Identity),
    ])
}

/// `value` (Int64) と `label` (String) を持つスキーマ。
fn time_and_string_schema() -> Schema {
    Schema::new(vec![
        Field::new("value", DataType::Int64),
        Field::new("label", DataType::String),
    ])
    .expect("スキーマは正しい")
}

/// String の値の並びから、`value` に行番号を持つバッチを作る。
fn time_and_string_batch(labels: &[&str]) -> ColumnBatch {
    ColumnBatch::new(vec![
        Column::int64((0..labels.len()).map(|row| row as i64).collect()),
        Column::string(labels.iter().map(|label| (*label).to_string()).collect()),
    ])
    .expect("バッチは正しい")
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

/// セグメントの Parquet から、指定した位置のカラムの Int64 の並びを読む。
fn int64_column(bytes: &[u8], index: usize) -> Vec<i64> {
    let reader = ParquetReader::new(bytes).expect("セグメントを読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::Int64(values) = batch.columns()[index].values() else {
        panic!("カラムが INT64 ではない: index={index}");
    };
    values.clone()
}

/// 時間 transform と String の identity transform の複合キーで、行を振り分ける。
///
/// 時間のコンポーネントは全行で同じであり、String の値ごとにセグメントが分かれる。
/// 保存パスは時間のコンポーネントに `t` の接頭辞が付き、`s_` のコンポーネントと `.` で
/// 結合される。
#[test]
fn append_routes_rows_by_the_composite_key() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複合キーのテーブルを作れる");

    // 同じ値の行を離して追加し、コンポーネントごとに元の行の順序が保たれることを確かめる
    engine
        .append(table, &time_and_string_batch(&["a", "b", "a"]), 0)
        .expect("追加できる");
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
            "tables/events/p/t0.s_YQ/000000.parquet".to_string(),
            "tables/events/p/t0.s_Yg/000000.parquet".to_string(),
        ],
        "複合キーの保存パスが型付きのコンポーネントの結合になっていない"
    );
    // パーティションごとに、元の行の順序が保たれている
    assert_eq!(
        int64_column(
            storage
                .files
                .get("tables/events/p/t0.s_YQ/000000.parquet")
                .expect("a のセグメントがある"),
            0
        ),
        vec![0, 2]
    );
    assert_eq!(
        int64_column(
            storage
                .files
                .get("tables/events/p/t0.s_Yg/000000.parquet")
                .expect("b のセグメントがある"),
            0
        ),
        vec![1]
    );
    // 確定済みの一覧のパーティションキーも、複合キーになる
    let mut partitions: Vec<PartitionKey> = engine
        .segments()
        .iter()
        .map(|segment| segment.partition.clone())
        .collect();
    partitions.sort();
    assert_eq!(
        partitions,
        vec![
            PartitionKey::new(vec![
                PartitionComponent::TimeWindow(0),
                PartitionComponent::StringIdentity(String::from("a")),
            ]),
            PartitionKey::new(vec![
                PartitionComponent::TimeWindow(0),
                PartitionComponent::StringIdentity(String::from("b")),
            ]),
        ]
    );
}

/// Int64 の identity transform を 2 つ組み合わせると、値の組ごとにセグメントが分かれる。
#[test]
fn append_routes_rows_by_two_identity_components() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let schema = Schema::new(vec![
        Field::new("left", DataType::Int64),
        Field::new("right", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    let table = engine
        .create_table_with_partition("pairs", schema, identity_and_identity())
        .expect("複合キーのテーブルを作れる");

    let batch = ColumnBatch::new(vec![
        Column::int64(vec![1, 2, 1]),
        Column::int64(vec![10, 10, 20]),
    ])
    .expect("バッチは正しい");
    engine.append(table, &batch, 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&notifications(&mut engine)),
        vec![
            // コンポーネントの並びは spec のフィールドの並び順である
            "tables/pairs/p/i64_0000000000000001.i64_000000000000000a/000000.parquet".to_string(),
            "tables/pairs/p/i64_0000000000000001.i64_0000000000000014/000000.parquet".to_string(),
            "tables/pairs/p/i64_0000000000000002.i64_000000000000000a/000000.parquet".to_string(),
        ]
    );
    // 値の組ごとに、元の行の順序が保たれている
    for (path, expected) in [
        (
            "tables/pairs/p/i64_0000000000000001.i64_000000000000000a/000000.parquet",
            vec![1],
        ),
        (
            "tables/pairs/p/i64_0000000000000001.i64_0000000000000014/000000.parquet",
            vec![1],
        ),
        (
            "tables/pairs/p/i64_0000000000000002.i64_000000000000000a/000000.parquet",
            vec![2],
        ),
    ] {
        assert_eq!(
            int64_column(storage.files.get(path).expect("セグメントがある"), 0),
            expected
        );
    }
}

/// NULL の行は、そのフィールドだけを `null` のコンポーネントにし、ほかのフィールドは
/// そのまま計算する。
#[test]
fn null_rows_only_null_their_own_component() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let schema = Schema::new(vec![
        Field::nullable("kind", DataType::Int64),
        Field::new("value", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    let spec = PartitionSpec::new(vec![
        PartitionField::time(PartitionTransform::Hour),
        PartitionField::user_column(0, PartitionTransform::Identity),
    ]);
    let table = engine
        .create_table_with_partition("events", schema, spec)
        .expect("複合キーのテーブルを作れる");

    // 1 行目は NULL、2 行目は 7、3 行目は NULL。NULL の行と 7 の行が別のセグメントになる
    let batch = ColumnBatch::new(vec![
        Column::int64(vec![0, 7, 0])
            .with_validity(vec![false, true, false])
            .expect("有効フラグは正しい"),
        Column::int64(vec![10, 11, 12]),
    ])
    .expect("バッチは正しい");
    engine.append(table, &batch, 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    assert_eq!(
        sealed_paths(&published),
        vec![
            "tables/events/p/t0.i64_0000000000000007/000000.parquet".to_string(),
            "tables/events/p/t0.null/000000.parquet".to_string(),
        ]
    );
    // NULL の行だけが `null` のコンポーネントに入る
    assert_eq!(
        int64_column(
            storage
                .files
                .get("tables/events/p/t0.null/000000.parquet")
                .expect("NULL のセグメントがある"),
            1
        ),
        vec![10, 12]
    );
    assert_eq!(
        int64_column(
            storage
                .files
                .get("tables/events/p/t0.i64_0000000000000007/000000.parquet")
                .expect("7 のセグメントがある"),
            1
        ),
        vec![11]
    );
}

/// 値 transform だけを組み合わせた複合キーでも、フィールドごとのコンポーネントになる。
///
/// bucket と identity の組、identity と void の組を確かめる。void のフィールドは、NULL の
/// 行も含めたすべての行を同じコンポーネントへ送る。
#[test]
fn value_transforms_work_in_every_composite_field() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let schema = Schema::new(vec![
        Field::new("kind", DataType::Int64),
        Field::nullable("value", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    let spec = PartitionSpec::new(vec![
        PartitionField::user_column(0, PartitionTransform::Bucket(16)),
        PartitionField::user_column(1, PartitionTransform::Identity),
    ]);
    let table = engine
        .create_table_with_partition("events", schema, spec)
        .expect("複合キーのテーブルを作れる");
    // 34 の bucket は 3 であり、値の identity は -11 と 9 で分かれる
    let batch = ColumnBatch::new(vec![
        Column::int64(vec![34, 34]),
        Column::int64(vec![-11, 9]),
    ])
    .expect("バッチは正しい");
    engine.append(table, &batch, 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&notifications(&mut engine)),
        vec![
            "tables/events/p/bucket_3.i64_0000000000000009/000000.parquet".to_string(),
            "tables/events/p/bucket_3.i64_fffffffffffffff5/000000.parquet".to_string(),
        ],
        "bucket と identity の複合キーになっていない"
    );

    // identity と void の組では、void のフィールドが全行を同じコンポーネントへ送る
    let schema = Schema::new(vec![
        Field::new("kind", DataType::Int64),
        Field::nullable("value", DataType::Int64),
    ])
    .expect("スキーマは正しい");
    let spec = PartitionSpec::new(vec![
        PartitionField::user_column(0, PartitionTransform::Identity),
        PartitionField::user_column(1, PartitionTransform::Void),
    ]);
    let table = engine
        .create_table_with_partition("void_events", schema, spec)
        .expect("複合キーのテーブルを作れる");
    let batch = ColumnBatch::new(vec![
        Column::int64(vec![1, 2]),
        Column::int64(vec![0, 0])
            .with_validity(vec![true, false])
            .expect("有効フラグは正しい"),
    ])
    .expect("バッチは正しい");
    engine.append(table, &batch, 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&notifications(&mut engine)),
        vec![
            "tables/void_events/p/i64_0000000000000001.void/000000.parquet".to_string(),
            "tables/void_events/p/i64_0000000000000002.void/000000.parquet".to_string(),
        ],
        "identity と void の複合キーになっていない"
    );
}

/// 時間 transform のコンポーネントが切り替わると、前の時間コンポーネントを持つ
/// セグメントだけを確定へ進める。
#[test]
fn roll_partitions_seals_the_previous_time_component() {
    let mut config = EngineConfig::new();
    config.segment_interval_ms = 1;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複合キーのテーブルを作れる");

    engine
        .append(table, &time_and_string_batch(&["a"]), 0)
        .expect("追加できる");
    storage.run(&mut engine);
    // 時間のコンポーネントを次へ進める。開いていたセグメントは確定へ進む
    engine
        .handle_event(Event::Tick { now_ms: 3_600_000 })
        .expect("ティックを受け付ける");
    storage.run(&mut engine);
    let sealed = sealed_paths(&notifications(&mut engine));
    assert_eq!(
        sealed,
        vec!["tables/events/p/t0.s_YQ/000000.parquet".to_string()],
        "前の時間コンポーネントのセグメントが確定していない"
    );

    // 新しい時間コンポーネントで、同じ String の値でも別のセグメントになる
    engine
        .append(table, &time_and_string_batch(&["a"]), 3_600_000)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let sealed = sealed_paths(&notifications(&mut engine));
    assert_eq!(
        sealed,
        vec!["tables/events/p/t3600000.s_YQ/000000.parquet".to_string()],
        "新しい時間コンポーネントのセグメントが作られていない"
    );
}

/// 復旧では、複合キーのコンポーネントの数と種類を spec と突き合わせる。
///
/// 数が足りないパスしか無いストアを、複数フィールドの spec で開くと、復旧した
/// セグメントのパーティションの種類が spec と違うため、テーブルの作成を拒否する。
#[test]
fn recovery_rejects_a_key_that_does_not_match_the_composite_spec() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複合キーのテーブルを作れる");
    engine
        .append(table, &time_and_string_batch(&["a"]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    drop(engine);

    // 同じストアを開き直すと、複合キーのセグメントを復旧できる
    let mut config = EngineConfig::new();
    config.initial_wall_ms = 0;
    let mut engine = Engine::new(config).expect("設定は正しい");
    storage.run(&mut engine);
    assert!(matches!(
        engine.poll_notification(),
        Some(Notification::Ready { .. })
    ));
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("復旧したのと同じ spec でテーブルを作れる");
    // 復旧したセグメントは、確定済みの一覧に複合キーとして載っている
    assert_eq!(engine.segments().len(), 1);
    assert_eq!(
        engine.segments()[0].partition,
        PartitionKey::new(vec![
            PartitionComponent::TimeWindow(0),
            PartitionComponent::StringIdentity(String::from("a")),
        ])
    );

    // 単一フィールドの spec に変えると、コンポーネントの数が合わないため拒否する
    let error = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            PartitionSpec::time(PartitionTransform::Hour),
        )
        .expect_err("種類の違う spec を拒否する");
    assert_eq!(
        error,
        Error::PartitionKindMismatch {
            name: String::from("events"),
        }
    );

    // 復旧したセグメントの続きから連番が進む
    engine
        .append(table, &time_and_string_batch(&["a"]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let sealed = sealed_paths(&notifications(&mut engine));
    assert_eq!(
        sealed,
        vec!["tables/events/p/t0.s_YQ/000001.parquet".to_string()],
        "復旧したセグメントの続きの連番になっていない"
    );
}

/// 連番は複合キーごとに独立して進む。
#[test]
fn sequences_advance_per_composite_key() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複合キーのテーブルを作れる");
    for _ in 0..2 {
        engine
            .append(table, &time_and_string_batch(&["a", "b"]), 0)
            .expect("追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);
    }
    let sealed = sealed_paths(&notifications(&mut engine));
    assert_eq!(
        sealed,
        vec![
            "tables/events/p/t0.s_YQ/000000.parquet".to_string(),
            "tables/events/p/t0.s_YQ/000001.parquet".to_string(),
            "tables/events/p/t0.s_Yg/000000.parquet".to_string(),
            "tables/events/p/t0.s_Yg/000001.parquet".to_string(),
        ],
        "複合キーごとに連番が進んでいない"
    );
}

/// コンパクションは、同じ複合キーのセグメントだけをまとめる。
#[test]
fn compaction_merges_segments_of_the_same_composite_key() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複合キーのテーブルを作れる");
    for _ in 0..2 {
        engine
            .append(table, &time_and_string_batch(&["a", "b"]), 0)
            .expect("追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);
    }
    notifications(&mut engine);
    // コンパクションは同時に 1 つのパーティションだけをまとめるため、複合キーの数だけ繰り返す
    for _ in 0..2 {
        assert!(engine.compact().expect("コンパクションを始められる"));
        storage.run(&mut engine);
    }

    // まとめたセグメントは、同じ複合キーのセグメントだけを範囲に持つ
    let files: Vec<&String> = storage.files.keys().collect();
    assert!(
        files.contains(&&String::from(
            "tables/events/p/t0.s_YQ/000000-000001.parquet"
        )),
        "a のセグメントがまとまっていない: {files:?}"
    );
    assert!(
        files.contains(&&String::from(
            "tables/events/p/t0.s_Yg/000000-000001.parquet"
        )),
        "b のセグメントがまとまっていない: {files:?}"
    );
    // まとめたセグメントのパーティションキーは、元の複合キーのままである
    let mut partitions: Vec<PartitionKey> = engine
        .segments()
        .iter()
        .map(|segment| segment.partition.clone())
        .collect();
    partitions.sort();
    partitions.dedup();
    assert_eq!(partitions.len(), 2);
    // 行は失われていない
    let rows: usize = engine
        .segments()
        .iter()
        .map(|segment| segment.num_rows.unwrap_or(0) as usize)
        .sum();
    assert_eq!(rows, 4, "まとめた後に行が失われている");
}

/// 複数フィールドの spec でも、時間 transform のフィールドを持つパーティションは、
/// Iceberg のパーティション単位で丸ごと期限切れになる。
///
/// 時間 + 値の spec では、値ごとにパーティションが分かれていても、期限は時間 transform の
/// ウィンドウの終了から決まる。ウィンドウの終了を過ぎていないパーティションは残す。
#[test]
fn retention_drops_composite_partitions_by_the_time_window() {
    // 既定のテーブルの時間 transform (hour) のウィンドウの幅 (ミリ秒)
    const HOUR_MS: u64 = 3_600_000;

    let mut config = EngineConfig::new();
    config.retention = Retention {
        max_age_ms: Some(HOUR_MS),
        table_max_age_ms: Default::default(),
    };
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複数フィールドの spec にも保持期間を適用できる");

    // ウィンドウ 0 のパーティションに、2 つの値の行を公開する
    engine
        .append(table, &time_and_string_batch(&["a", "b"]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    notifications(&mut engine);
    assert_eq!(engine.segments().len(), 2, "値ごとにセグメントができない");

    // 次のウィンドウへ進め、さらに保持期間を過ぎるまで単調時計を進める。削除はティック
    // ごとに 1 件ずつ依頼されるため、2 つのパーティションの分だけ進める
    let mut dropped: Vec<u64> = Vec::new();
    for index in 0..2 {
        let now_ms = 2 * HOUR_MS + index;
        engine
            .handle_event(Event::Tick { now_ms })
            .expect("ティックを受け付ける");
        let action = engine.poll_action().expect("削除が依頼される");
        assert!(
            matches!(action, Action::DeleteDirectory { .. }),
            "削除以外の操作が依頼された: {action:?}"
        );
        let event = storage.execute(action);
        engine
            .handle_event(event)
            .expect("削除の結果を受け付けられる");
        dropped.extend(
            notifications(&mut engine)
                .into_iter()
                .filter_map(|notification| match notification {
                    Notification::PartitionDropped {
                        table,
                        partition_start_ms,
                        partition_end_ms,
                        segments,
                        ..
                    } => {
                        assert_eq!(table, "events");
                        assert_eq!(segments, 1, "1 つのパーティションに 1 つのセグメント");
                        assert_eq!(
                            partition_end_ms, HOUR_MS,
                            "終了時刻がウィンドウの終わりと違う"
                        );
                        Some(partition_start_ms)
                    }
                    _ => None,
                }),
        );
    }
    // 値ごとに分かれた 2 つのパーティションが、どちらも丸ごと落ちる
    assert_eq!(
        dropped.len(),
        2,
        "時間コンポーネントのパーティションが落ちていない"
    );
    assert!(
        dropped
            .iter()
            .all(|partition_start_ms| *partition_start_ms == 0),
        "落としたパーティションの開始時刻が違う: {dropped:?}"
    );
    assert!(
        engine.segments().is_empty(),
        "期限切れのセグメントが残っている"
    );
    assert!(
        !storage.files.keys().any(|path| path.contains("/p/")),
        "期限切れのファイルが残っている"
    );
}

/// 複数フィールドの spec でも、時間 transform のフィールドは 1 つまでである。
#[test]
fn composite_specs_reject_two_time_fields() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let spec = PartitionSpec::new(vec![
        PartitionField::time(PartitionTransform::Hour),
        PartitionField::time(PartitionTransform::Day),
    ]);
    let error = engine
        .create_table_with_partition("events", time_and_string_schema(), spec)
        .expect_err("時間 transform を 2 つは受け付けない");
    assert_eq!(
        error,
        Error::InvalidPartitionSpec {
            reason: "a partition spec allows at most one received-time field",
        }
    );
}

/// 複数フィールドの spec には、追記先の時間パーティションを明示できない。
#[test]
fn explicit_partition_is_rejected_for_composite_specs() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複合キーのテーブルを作れる");
    let error = engine
        .append_to_partition(table, 0, &time_and_string_batch(&["a"]))
        .expect_err("複合キーには追記先を明示できない");
    assert_eq!(error, Error::ExplicitPartitionNotSupported { table });
}

/// 複数フィールドの spec は、同じソースと同じ transform のフィールドを 2 つ持てない。
#[test]
fn composite_specs_reject_duplicate_fields() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    let spec = PartitionSpec::new(vec![
        PartitionField::user_column(0, PartitionTransform::Identity),
        PartitionField::user_column(0, PartitionTransform::Identity),
    ]);
    let error = engine
        .create_table_with_partition("events", time_and_string_schema(), spec)
        .expect_err("重複したフィールドは受け付けない");
    assert_eq!(
        error,
        Error::InvalidPartitionSpec {
            reason: "the partition spec has a duplicate field",
        }
    );
}

/// 複数フィールドの spec で、復旧したセグメントの続きへ追記しても行は失われない。
///
/// 同じストアを 2 回開き、それぞれで別の複合キーへ追加する。
#[test]
fn recovery_keeps_the_sequence_of_each_composite_key() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複合キーのテーブルを作れる");
    engine
        .append(table, &time_and_string_batch(&["a", "b"]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    drop(engine);

    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    assert!(matches!(
        engine.poll_notification(),
        Some(Notification::Ready { .. })
    ));
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("復旧したのと同じ spec でテーブルを作れる");
    engine
        .append(table, &time_and_string_batch(&["a"]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let sealed = sealed_paths(&notifications(&mut engine));
    assert_eq!(
        sealed,
        vec!["tables/events/p/t0.s_YQ/000001.parquet".to_string()],
        "復旧した複合キーの続きの連番になっていない"
    );
}

/// 複合キーのセグメントは、ファイルの読み書きがそろってから公開される。
///
/// メモリ上のストレージは、作成・書き込み・同期・名前の変更の順序を確かめるため、
/// ここでは I/O を実行するだけで、順序の違反はストレージ側で検出される。
#[test]
fn composite_segments_are_published_after_sync() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine
        .create_table_with_partition(
            "events",
            time_and_string_schema(),
            time_and_string_identity(),
        )
        .expect("複合キーのテーブルを作れる");
    engine
        .append(table, &time_and_string_batch(&["あ"]), 0)
        .expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    // Unicode の値も base64url になり、保存パスの区切りにはならない
    assert!(
        storage
            .files
            .contains_key("tables/events/p/t0.s_44GC/000000.parquet"),
        "Unicode のコンポーネントのパスになっていない: {:?}",
        storage.files.keys().collect::<Vec<_>>()
    );
    assert!(
        storage
            .synced
            .contains("tables/events/p/t0.s_44GC/000000.parquet")
    );
}
