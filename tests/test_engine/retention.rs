//! Hive パス、パーティションのローテーション、期限切れ削除、コンパクションを検証する。

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::error::Error;
use ake::event::Event;
use ake::id::TableId;
use ake::notification::Notification;

use super::memory_storage::MemoryStorage;
use super::{batch, fail_next, notifications, schema};

/// リテンション付きの設定を作る。
fn config(partition_ms: u64, max_age_ms: u64, initial_wall_ms: u64) -> EngineConfig {
    let mut config = EngineConfig::new();
    config.partition_ms = partition_ms;
    config.initial_wall_ms = initial_wall_ms;
    config.retention = Some(Retention { max_age_ms });
    config
}

/// 空のストレージで復旧まで終えたエンジンを作る。
fn ready(config: EngineConfig) -> (Engine, MemoryStorage) {
    let mut engine = Engine::new(config).expect("設定は正しい");
    let mut storage = MemoryStorage::new();
    storage.run(&mut engine);
    assert_eq!(
        engine.poll_notification(),
        Some(Notification::Ready {
            deleted_incomplete_segments: 0,
            deleted_superseded_segments: 0,
            expired_partitions: 0,
            expired_segments: 0,
            expired_bytes: 0,
        })
    );
    (engine, storage)
}

/// 既存のストレージを復旧してエンジンを作る。
fn restart(config: EngineConfig, mut storage: MemoryStorage) -> (Engine, MemoryStorage) {
    let mut engine = Engine::new(config).expect("設定は正しい");
    storage.run(&mut engine);
    (engine, storage)
}

/// リテンション付きのテーブルを作る。
fn create_retention_table(engine: &mut Engine) -> TableId {
    engine
        .create_table("retention", schema())
        .expect("テーブルを作成できる")
}

/// テーブルに 1 バッチを追加して公開し、その通知を捨てる。
fn append_and_publish(engine: &mut Engine, storage: &mut MemoryStorage, table: TableId, rows: i64) {
    engine.append(table, &batch(rows)).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(engine);
    notifications(engine);
}

/// 指定したパスの復旧が失敗することを確かめる。
fn recovery_fails_with(path: &str, config: EngineConfig) {
    let mut storage = MemoryStorage::new();
    storage.files.insert(path.to_string(), Vec::new());
    let mut engine = Engine::new(config).expect("設定は正しい");
    storage.run(&mut engine);
    assert_eq!(
        engine.poll_notification(),
        Some(Notification::RecoveryFailed)
    );
    assert!(matches!(
        engine.create_table("retention", schema()),
        Err(Error::NotReady)
    ));
}

#[test]
fn hive_paths_are_used() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 3);

    let segments = engine.segments();
    assert_eq!(segments.len(), 1);
    assert_eq!(
        segments[0].path,
        "tables/retention/partition_ms=1000/partition_start_ms=0/000000.parquet"
    );
    assert_eq!(segments[0].partition_ms, 1_000);
    assert_eq!(segments[0].partition_start_ms, 0);
}

/// `Event::Tick` はパーティションを切り替えず、ドロップもしない。
#[test]
fn tick_does_not_switch_or_drop_partitions() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    // 実時刻が大きく進んでも、Tick だけではパーティションが切り替わらない
    engine
        .handle_event(Event::Tick { now_ms: 5_000 })
        .expect("ティックを受け付けられる");
    let segments = engine.segments();
    assert_eq!(segments.len(), 1, "セグメントが消えた");
    assert_eq!(
        segments[0].partition_start_ms, 0,
        "パーティションが切り替わった"
    );
}

#[test]
fn tick_wall_rolls_partition_and_resets_sequence() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    append_and_publish(&mut engine, &mut storage, table, 1);

    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 1_000,
            wall_ms: 1_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    assert!(
        storage
            .files
            .contains_key("tables/retention/partition_ms=1000/partition_start_ms=0/000001.parquet")
    );
    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=1000/000000.parquet"
        )
    );
    assert!(
        !storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=1000/000001.parquet"
        )
    );
}

#[test]
fn retention_none_rolls_partitions_without_dropping() {
    let mut config = EngineConfig::new();
    config.partition_ms = 1_000;
    config.initial_wall_ms = 0;
    let (mut engine, mut storage) = ready(config);
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 1_000,
            wall_ms: 1_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    // リテンションが None でもパーティションはローテーションする
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 3_000,
            wall_ms: 3_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);

    assert!(
        storage
            .files
            .keys()
            .any(|path| { path.contains("partition_start_ms=0/") })
    );
    assert!(
        storage
            .files
            .keys()
            .any(|path| { path.contains("partition_start_ms=1000/") })
    );
    assert_eq!(engine.segments().len(), 2);
    assert!(
        notifications(&mut engine)
            .iter()
            .all(|notification| !matches!(notification, Notification::PartitionDropped { .. }))
    );
}

#[test]
fn retention_drops_only_fully_expired_partitions() {
    let (mut engine, mut storage) = ready(config(1_000, 2_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 1_000,
            wall_ms: 1_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 3_000,
            wall_ms: 3_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    let notifications = notifications(&mut engine);
    assert!(notifications.iter().any(|notification| {
        matches!(
            notification,
            Notification::PartitionDropped {
                table,
                partition_start_ms: 0,
                ..
            } if table.as_str() == "retention"
        )
    }));

    assert!(
        !storage
            .files
            .keys()
            .any(|path| { path.contains("partition_start_ms=0/") })
    );
    assert!(
        storage
            .files
            .keys()
            .any(|path| { path.contains("partition_start_ms=1000/") })
    );
    assert_eq!(engine.segments().len(), 1);
    assert_eq!(engine.segments()[0].partition_ms, 1_000);
    assert_eq!(engine.segments()[0].partition_start_ms, 1_000);
}

#[test]
fn active_partition_is_kept_when_older_partitions_expire() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 1_000,
            wall_ms: 1_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    notifications(&mut engine);

    assert!(
        !storage
            .files
            .keys()
            .any(|path| { path.contains("partition_start_ms=0/") })
    );
    assert!(
        storage
            .files
            .keys()
            .any(|path| { path.contains("partition_start_ms=1000/") })
    );
    assert_eq!(engine.segments().len(), 1);
}

#[test]
fn restart_excludes_expired_partitions() {
    let (mut engine, mut storage) = ready(config(1_000, 2_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 1_000,
            wall_ms: 1_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    let (mut engine, storage) = restart(config(1_000, 2_000, 3_000), storage);
    let notifications = notifications(&mut engine);
    let ready = notifications
        .iter()
        .find_map(|notification| match notification {
            Notification::Ready {
                expired_partitions,
                expired_segments,
                expired_bytes,
                ..
            } => Some((*expired_partitions, *expired_segments, *expired_bytes)),
            _ => None,
        })
        .expect("起動時の Ready がない");
    assert_eq!(ready.0, 1, "期限切れパーティションの概要が違う");
    assert_eq!(ready.1, 1, "期限切れセグメントの概要が違う");
    assert!(ready.2 > 0, "期限切れバイト数の概要が違う");
    assert!(notifications.iter().any(|notification| {
        matches!(
            notification,
            Notification::PartitionDropped {
                table,
                partition_start_ms: 0,
                ..
            } if table.as_str() == "retention"
        )
    }));
    assert_eq!(engine.segments().len(), 1);
    assert_eq!(engine.segments()[0].partition_ms, 1_000);
    assert_eq!(engine.segments()[0].partition_start_ms, 1_000);
    assert!(
        !storage
            .files
            .keys()
            .any(|path| { path.contains("partition_start_ms=0/") })
    );
    assert!(
        storage
            .files
            .keys()
            .any(|path| { path.contains("partition_start_ms=1000/") })
    );
}

#[test]
fn width_mismatch_fails_recovery() {
    recovery_fails_with(
        "tables/retention/partition_ms=2000/partition_start_ms=0/000000.parquet",
        config(1_000, 1_000, 0),
    );
}

#[test]
fn unaligned_partition_fails_recovery() {
    recovery_fails_with(
        "tables/retention/partition_ms=1000/partition_start_ms=500/000000.parquet",
        config(1_000, 1_000, 0),
    );
}

#[test]
fn legacy_layout_fails_recovery() {
    recovery_fails_with(
        "tables/retention/legacy/000000.parquet",
        config(1_000, 1_000, 0),
    );
}

#[test]
fn compaction_does_not_cross_partitions() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    append_and_publish(&mut engine, &mut storage, table, 1);
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 1_000,
            wall_ms: 1_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    append_and_publish(&mut engine, &mut storage, table, 1);

    engine.compact().expect("コンパクションを開始できる");
    storage.run(&mut engine);
    engine
        .compact()
        .expect("2 つ目のパーティションのコンパクションを開始できる");
    storage.run(&mut engine);
    notifications(&mut engine);

    let paths: Vec<&str> = engine
        .segments()
        .iter()
        .map(|segment| segment.path.as_str())
        .collect();
    assert_eq!(paths.len(), 2);
    assert!(paths.contains(
        &"tables/retention/partition_ms=1000/partition_start_ms=0/000000-000001.parquet"
    ));
    assert!(paths.contains(
        &"tables/retention/partition_ms=1000/partition_start_ms=1000/000000-000001.parquet"
    ));
}

/// 保持期間を過ぎて削除待ちのパーティションは、自動のコンパクションでまとめない。
#[test]
fn past_retention_partition_is_not_compacted_automatically() {
    let mut config = config(1_000, 2_000, 0);
    config.compaction_min_segments = 2;
    let (mut engine, mut storage) = ready(config);
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    append_and_publish(&mut engine, &mut storage, table, 1);
    assert_eq!(
        engine.segments().len(),
        2,
        "コンパクション対象のセグメントがない"
    );

    // パーティション 0 は保持期間を過ぎ、次のパーティション幅の間だけ削除待ちとして残る
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");
    assert!(
        !engine.is_compacting(),
        "削除待ちのパーティションをまとめ始めた"
    );
    assert_eq!(
        engine.segments().len(),
        2,
        "削除待ちのパーティションのセグメントが減った"
    );

    // 明示的なコンパクションは、削除待ちでも始められる
    assert!(
        engine.compact().expect("コンパクションを開始できる"),
        "明示的なコンパクションが始まらない"
    );
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 1, "セグメントがまとまっていない");
}

/// 保持期間に余裕があるパーティションは、自動のコンパクションでまとめる。
#[test]
fn partition_with_retention_left_is_compacted_automatically() {
    let mut config = config(1_000, 100_000, 0);
    config.compaction_min_segments = 2;
    let (mut engine, mut storage) = ready(config);
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    append_and_publish(&mut engine, &mut storage, table, 1);

    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");
    assert!(engine.is_compacting(), "自動のコンパクションが始まらない");
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 1, "セグメントがまとまっていない");
}

#[test]
fn sequence_continues_within_partition_and_resets_after_rollover() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    append_and_publish(&mut engine, &mut storage, table, 1);

    let (mut engine, mut storage) = restart(config(1_000, 1_000, 0), storage);
    notifications(&mut engine);
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    assert!(
        storage
            .files
            .contains_key("tables/retention/partition_ms=1000/partition_start_ms=0/000002.parquet")
    );

    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 1_000,
            wall_ms: 1_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=1000/000000.parquet"
        )
    );
}

#[test]
fn tick_wall_clamps_forward_jump() {
    // 起動時の実時刻を明示する。0 は「未設定」として最初のティックを基準にする
    let (mut engine, mut storage) = ready(config(60_000, 120_000, 1_000));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    // 実時刻だけが 1 時間進み、monotonic は 1 秒しか進んでいない。前方ジャンプを
    // そのまま使うと 0 ms のパーティションは期限切れになるが、ガードによって残る。
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 1_000,
            wall_ms: 3_600_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 1);

    // monotonic も同じだけ進めば、ロジカルウォールは追いつき、期限切れになる
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 3_600_000,
            wall_ms: 3_600_000,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    let notifications = notifications(&mut engine);
    assert!(notifications.iter().any(|notification| {
        matches!(
            notification,
            Notification::PartitionDropped {
                table,
                partition_start_ms: 0,
                ..
            } if table.as_str() == "retention"
        )
    }));
    assert!(engine.segments().is_empty());
    assert!(storage.files.is_empty());
}

/// 期限切れパーティションの削除が失敗しても、再試行で削除できる。
#[test]
fn failed_partition_drop_is_retried() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 2);
    let segment_path =
        "tables/retention/partition_ms=1000/partition_start_ms=0/000000.parquet".to_string();
    assert!(
        storage.files.contains_key(&segment_path),
        "公開したセグメントがない"
    );

    // 2 つ先のパーティションをアクティブにすると、開始時刻 0 のパーティションは期限切れになる
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");
    let action = fail_next(&mut engine);
    let Action::DeleteDirectory {
        path: directory, ..
    } = action
    else {
        panic!("期限切れパーティションの削除が依頼されていない: {action:?}");
    };
    assert_eq!(
        directory,
        "tables/retention/partition_ms=1000/partition_start_ms=0"
    );
    assert!(
        storage.files.contains_key(&segment_path),
        "失敗した削除でファイルが消えている"
    );
    assert!(
        notifications(&mut engine)
            .iter()
            .any(|notification| matches!(
                notification,
                Notification::PartitionDropFailed {
                    table,
                    partition_start_ms: 0,
                    ..
                } if table == "retention"
            )),
        "ドロップに失敗した通知がない"
    );

    // 失敗した削除は、次のティックで再試行される
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_100,
            wall_ms: 2_100,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    assert!(
        !storage.files.contains_key(&segment_path),
        "再試行で削除されていない"
    );
    assert!(
        notifications(&mut engine)
            .iter()
            .any(|notification| matches!(
                notification,
                Notification::PartitionDropped {
                    table,
                    partition_start_ms: 0,
                    ..
                } if table == "retention"
            )),
        "削除成功の通知がない"
    );
}

/// コンパクション中のパーティションが期限切れになったら、コンパクションを中止してドロップする。
#[test]
fn expiry_aborts_compaction_of_the_expired_partition() {
    let mut config = config(1_000, 1_000, 0);
    config.compaction_min_segments = 2;
    let (mut engine, mut storage) = ready(config);
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);
    append_and_publish(&mut engine, &mut storage, table, 1);
    assert_eq!(
        engine.segments().len(),
        2,
        "コンパクション対象のセグメントがない"
    );

    assert!(
        engine.compact().expect("コンパクションを開始できる"),
        "コンパクションが開始されていない"
    );
    let read = engine
        .poll_action()
        .expect("コンパクションの読み込みがある");
    assert!(matches!(read, Action::Read { .. }));

    // 読み込みの結果を返す前に、パーティションを期限切れにする
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");
    let event = storage.execute(read);
    engine
        .handle_event(event)
        .expect("読み込みの結果を受け付けられる");
    storage.run(&mut engine);

    assert!(
        engine.segments().is_empty(),
        "期限切れパーティションのセグメントが残っている"
    );
    assert!(
        !storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=0/")),
        "期限切れパーティションのファイルが残っている"
    );
    assert!(
        notifications(&mut engine)
            .iter()
            .any(|notification| matches!(
                notification,
                Notification::PartitionDropped {
                    table,
                    partition_start_ms: 0,
                    ..
                } if table == "retention"
            )),
        "ドロップの通知がない"
    );

    // ドロップ後もテーブルは使える
    append_and_publish(&mut engine, &mut storage, table, 1);
    assert!(
        engine
            .segments()
            .iter()
            .any(|segment| segment.partition_start_ms == 2_000),
        "新しいパーティションに書き込めていない"
    );
}

/// 削除に失敗したパーティションが続いても、ほかのパーティションの削除が進む。
#[test]
fn failed_partition_drop_does_not_starve_other_partitions() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    // 10 個のテーブルに 1 セグメントずつ作り、開始時刻 0 のパーティションを期限切れにする
    let tables: Vec<TableId> = (0..10)
        .map(|index| {
            engine
                .create_table(&format!("t{index}"), schema())
                .expect("テーブルを作成できる")
        })
        .collect();
    for table in &tables {
        append_and_publish(&mut engine, &mut storage, *table, 1);
    }
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");

    // 最初の 8 個の削除を、すべて失敗させる
    let mut attempted: Vec<String> = Vec::new();
    for _ in 0..8 {
        let action = engine.poll_action().expect("削除の依頼がある");
        let Action::DeleteDirectory {
            operation, path, ..
        } = action
        else {
            panic!("期限切れパーティションの削除が依頼されていない: {action:?}");
        };
        attempted.push(path);
        engine
            .handle_event(Event::IoFailed { operation })
            .expect("失敗を通知できる");
    }
    assert_eq!(
        attempted
            .iter()
            .map(|path| path
                .split('/')
                .nth(1)
                .expect("テーブル名がある")
                .to_string())
            .collect::<Vec<String>>(),
        (0..8)
            .map(|index| format!("t{index}"))
            .collect::<Vec<String>>(),
        "最初に試すパーティションが違う"
    );

    // 次のティックでは、まだ試していないパーティションが選ばれる
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_100,
            wall_ms: 2_100,
        })
        .expect("ティックを受け付けられる");
    let mut retried: Vec<String> = Vec::new();
    while let Some(action) = engine.poll_action() {
        let Action::DeleteDirectory { path, .. } = action else {
            panic!("削除以外の依頼がある: {action:?}");
        };
        retried.push(path);
    }
    let retried_tables: Vec<String> = retried
        .iter()
        .map(|path| {
            path.split('/')
                .nth(1)
                .expect("テーブル名がある")
                .to_string()
        })
        .collect();
    assert_eq!(retried_tables.len(), 8, "1 回のティックで依頼する数が違う");
    // 失敗したパーティションの再試行を先に 4 個まで行い、残りを未試行に回す
    for table in ["t0", "t1", "t2", "t3"] {
        assert!(
            retried_tables.iter().any(|candidate| candidate == table),
            "失敗したパーティションが再試行されていない: table={table}, actual={retried_tables:?}"
        );
    }
    for table in ["t8", "t9"] {
        assert!(
            retried_tables.iter().any(|candidate| candidate == table),
            "まだ試していないパーティションが後回しになっている: table={table}, actual={retried_tables:?}"
        );
    }
}

/// 多数のテーブルの期限切れパーティションは、ティックごとの上限を守りながらドロップされる。
#[test]
fn many_expired_partitions_are_dropped_in_batches() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    for index in 0..10 {
        let table = engine
            .create_table(&format!("t{index}"), schema())
            .expect("テーブルを作成できる");
        append_and_publish(&mut engine, &mut storage, table, 1);
    }

    // wall を 2000 に進めると、開始時刻 0 の 10 個のパーティションが期限切れになる
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");
    let mut deletes = 0;
    while let Some(action) = engine.poll_action() {
        assert!(
            matches!(action, Action::DeleteDirectory { .. }),
            "削除以外の操作が依頼された: {action:?}"
        );
        deletes += 1;
        let event = storage.execute(action);
        engine.handle_event(event).expect("削除の結果");
    }
    assert_eq!(deletes, 8, "1 ティックの削除上限を超えている");
    assert!(
        !storage.files.is_empty(),
        "上限を超えてすべてのパーティションが削除されている"
    );

    // 次のティックで残りを削除する
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_100,
            wall_ms: 2_100,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    assert!(
        storage.files.is_empty(),
        "全パーティションが削除されていない"
    );
    assert!(
        engine.segments().is_empty(),
        "期限切れのセグメントが残っている"
    );
    let dropped = notifications(&mut engine)
        .iter()
        .filter(|notification| matches!(notification, Notification::PartitionDropped { .. }))
        .count();
    assert_eq!(
        dropped, 10,
        "ドロップの通知数がパーティションの数と一致しない"
    );
}

/// 公開の途中のセグメントがあるパーティションは、そのセグメントが終わるまで削除しない。
#[test]
fn expiry_waits_for_in_flight_segment() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1);

    // 2 本目のセグメントの公開を、最初の操作 (書き込み中のファイルの作成) だけで止める
    engine.append(table, &batch(1)).expect("追加できる");
    engine.commit().expect("コミットできる");
    let action = engine.poll_action().expect("公開の操作が依頼されている");
    let event = storage.execute(action);
    engine
        .handle_event(event)
        .expect("操作の結果を受け付けられる");

    // 期限切れのパーティションでも、公開中のセグメントがある間は削除しない
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");
    assert!(
        storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=0/") && path.ends_with(".tmp")),
        "公開中のファイルが消えた"
    );
    let after_tick = notifications(&mut engine);
    assert!(
        !after_tick
            .iter()
            .any(|notification| matches!(notification, Notification::PartitionDropped { .. })),
        "公開中に削除が始まった"
    );

    // 公開が終われば、次のティックで 2 本まとめて削除する
    storage.run(&mut engine);
    notifications(&mut engine);
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_100,
            wall_ms: 2_100,
        })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    let dropped = notifications(&mut engine);
    assert!(
        dropped.iter().any(|notification| matches!(
            notification,
            Notification::PartitionDropped {
                table,
                partition_start_ms: 0,
                segments: 2,
                ..
            } if table == "retention"
        )),
        "2 本のセグメントがまとめてドロップされていない: {dropped:?}"
    );
    assert!(storage.files.is_empty(), "期限切れのファイルが残っている");
}
/// テーブルごとの保持期間が、ストア全体の保持期間と同じ場合は許可されることを確かめる。
#[test]
fn table_retention_equal_to_store_is_allowed() {
    let mut config = config(1_000, 10_000, 0);
    config.retention = Some(Retention { max_age_ms: 10_000 });
    let (mut engine, _storage) = ready(config);
    engine
        .create_table_with_retention("equal", schema(), Some(Retention { max_age_ms: 10_000 }))
        .expect("ストア全体と同じ保持期間は許可される");
}

/// ストア全体より短いテーブルごとの保持期間が許可され、実行時に短い方でドロップされることを確かめる。
#[test]
fn table_retention_shorter_than_store_is_allowed() {
    let mut config = config(1_000, 10_000, 0);
    config.retention = Some(Retention { max_age_ms: 10_000 });
    let (mut engine, mut storage) = ready(config);
    let short = engine
        .create_table_with_retention("short", schema(), Some(Retention { max_age_ms: 2_000 }))
        .expect("ストア全体より短い保持期間は許可される");
    let long = engine
        .create_table("long", schema())
        .expect("テーブルを作成できる");
    append_and_publish(&mut engine, &mut storage, short, 1);
    append_and_publish(&mut engine, &mut storage, long, 1);
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 3_000,
            wall_ms: 3_000,
        })
        .expect("時刻を進められる");
    storage.run(&mut engine);
    let dropped = notifications(&mut engine);
    assert!(
        dropped.iter().any(|notification| matches!(
            notification,
            Notification::PartitionDropped { table, .. } if table == "short"
        )),
        "短いテーブルごとの保持期間でドロップされていない: {dropped:?}"
    );
    assert!(
        !dropped.iter().any(|notification| matches!(
            notification,
            Notification::PartitionDropped { table, .. } if table == "long"
        )),
        "ストア全体の保持期間のテーブルがドロップされた: {dropped:?}"
    );
    assert!(
        engine
            .segments()
            .iter()
            .any(|segment| segment.table == "long"),
        "ストア全体の保持期間のテーブルのセグメントが残っていない"
    );
}

/// テーブルごとの保持期間が、ストア全体の保持期間より長い場合は拒否されることを確かめる。
#[test]
fn table_retention_longer_than_store_is_rejected() {
    // 復旧時の期限切れ判定はストア全体の設定だけを見るため、長いテーブル別設定は安全でない
    let mut config = config(1_000, 10_000, 0);
    config.retention = Some(Retention { max_age_ms: 10_000 });
    let (mut engine, _storage) = ready(config);
    let error = engine
        .create_table_with_retention("long", schema(), Some(Retention { max_age_ms: 20_000 }))
        .expect_err("ストア全体より長い保持期間は拒否される");
    assert!(matches!(
        error,
        Error::TableRetentionExceedsStore {
            max_age_ms: 20_000,
            store_max_age_ms: 10_000,
        }
    ));
}

/// 削除の完了を待たずにティックが続いても、依頼が積み上がり続けない。
#[test]
fn pending_deletions_do_not_accumulate_without_completion() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    for index in 0..10 {
        let table = engine
            .create_table(&format!("t{index}"), schema())
            .expect("テーブルを作成できる");
        append_and_publish(&mut engine, &mut storage, table, 1);
    }
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_000,
            wall_ms: 2_000,
        })
        .expect("ティックを受け付けられる");

    // 依頼された削除を完了させずに、次のティックを送る
    let mut issued = 0;
    while let Some(action) = engine.poll_action() {
        assert!(matches!(action, Action::DeleteDirectory { .. }));
        issued += 1;
    }
    assert_eq!(issued, 8, "最初のティックで依頼する数が違う");
    engine
        .handle_event(Event::TickWall {
            monotonic_ms: 2_100,
            wall_ms: 2_100,
        })
        .expect("ティックを受け付けられる");
    assert!(
        engine.poll_action().is_none(),
        "未完了の削除があるのに、さらに削除を依頼した"
    );
}
