//! 時計、Hive パス、パーティションのローテーション、期限切れ削除、コンパクションを検証する。

use std::collections::BTreeMap;

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::error::Error;
use ake::event::{Event, FileEntry};
use ake::id::TableId;
use ake::notification::{Notification, RecoveryFailure};

use super::memory_storage::MemoryStorage;
use super::{batch, fail_next, notifications, schema};

/// ストア全体の保持期間を指定した設定を作る。
fn config(partition_ms: u64, max_age_ms: u64, initial_wall_ms: u64) -> EngineConfig {
    let mut config = EngineConfig::new();
    config.partition_ms = partition_ms;
    config.initial_wall_ms = initial_wall_ms;
    config.retention = Retention {
        max_age_ms: Some(max_age_ms),
        ..Retention::default()
    };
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
            expiry_candidate_partitions: 0,
            expiry_candidate_segments: 0,
            expiry_candidate_bytes: 0,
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

/// 単調時計を進める。
fn tick(engine: &mut Engine, now_ms: u64) {
    engine
        .handle_event(Event::Tick { now_ms })
        .expect("ティックを受け付けられる");
}

/// テーブルに 1 バッチを追加して公開し、その通知を捨てる。
fn append_and_publish(
    engine: &mut Engine,
    storage: &mut MemoryStorage,
    table: TableId,
    rows: i64,
    monotonic_ms: u64,
) {
    engine
        .append(table, &batch(rows), monotonic_ms)
        .expect("追加できる");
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
    assert!(matches!(
        engine.poll_notification(),
        Some(Notification::RecoveryFailed { .. })
    ));
    assert!(matches!(
        engine.create_table("retention", schema()),
        Err(Error::NotReady)
    ));
}

#[test]
fn hive_paths_are_used() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 3, 0);

    let segments = engine.segments();
    assert_eq!(segments.len(), 1);
    assert_eq!(
        segments[0].path,
        "tables/retention/partition_ms=1000/partition_start_ms=0/000000.parquet"
    );
    assert_eq!(segments[0].partition_ms, 1_000);
    assert_eq!(segments[0].partition_start_ms, 0);
}

/// ロジカルウォールは、起動した実時刻に単調時計の経過を加えた値である。
#[test]
fn logical_wall_is_boot_wall_plus_monotonic_elapsed() {
    let mut config = config(1_000, 100_000, 5_000);
    config.initial_monotonic_ms = 1_000;
    let (mut engine, mut storage) = ready(config);
    let table = create_retention_table(&mut engine);

    // 単調時計が 1000 のときのロジカルウォールは 5000 であり、パーティションは 5000 になる
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);
    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=5000/000000.parquet"
        ),
        "起動した実時刻がロジカルウォールの起点になっていない"
    );

    // 単調時計が 1000 進むと、ロジカルウォールも 1000 進む
    tick(&mut engine, 2_000);
    append_and_publish(&mut engine, &mut storage, table, 1, 2_000);
    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=6000/000000.parquet"
        ),
        "単調時計の経過がロジカルウォールに加わっていない"
    );
}

#[test]
fn tick_rolls_partition_and_resets_sequence() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);

    tick(&mut engine, 1_000);
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);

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

/// 追加の時刻がパーティションの境界を越えたら、その場で切り替えて新しいパーティションへ書く。
#[test]
fn append_rolls_partition_without_waiting_for_a_tick() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);

    // ティックを送らずに、追加の時刻だけで境界を越える
    append_and_publish(&mut engine, &mut storage, table, 1, 3_600_000);

    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=3600000/000000.parquet"
        ),
        "追加の時刻でパーティションが切り替わっていない"
    );
}

#[test]
fn retention_empty_rolls_partitions_without_dropping() {
    let mut config = EngineConfig::new();
    config.partition_ms = 1_000;
    config.initial_wall_ms = 0;
    let (mut engine, mut storage) = ready(config);
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);

    tick(&mut engine, 1_000);
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);

    // 保持期間が空でもパーティションはローテーションする
    tick(&mut engine, 3_000);
    storage.run(&mut engine);

    assert!(
        storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=0/"))
    );
    assert!(
        storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=1000/"))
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
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    tick(&mut engine, 1_000);
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);

    tick(&mut engine, 3_000);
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
            .any(|path| path.contains("partition_start_ms=0/"))
    );
    assert!(
        storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=1000/"))
    );
    assert_eq!(engine.segments().len(), 1);
    assert_eq!(engine.segments()[0].partition_ms, 1_000);
    assert_eq!(engine.segments()[0].partition_start_ms, 1_000);
}

#[test]
fn active_partition_is_kept_when_older_partitions_expire() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    tick(&mut engine, 1_000);
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);

    tick(&mut engine, 2_000);
    storage.run(&mut engine);
    notifications(&mut engine);

    assert!(
        !storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=0/"))
    );
    assert!(
        storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=1000/"))
    );
    assert_eq!(engine.segments().len(), 1);
}

/// 単調時計の後退は拒否され、エンジンの状態は変化しない。
#[test]
fn monotonic_time_regression_is_rejected() {
    let (mut engine, mut storage) = ready(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(1), 10).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    notifications(&mut engine);

    // 追加の単調時計が後退している
    assert_eq!(
        engine.append(table, &batch(1), 9),
        Err(Error::MonotonicTimeWentBackwards {
            last_ms: 10,
            now_ms: 9,
        })
    );
    // 拒否された追加は、セグメントも連番も変えない
    assert_eq!(engine.poll_action(), None);
    assert_eq!(engine.segments().len(), 1);
    assert_eq!(engine.segments()[0].num_rows, Some(1));

    // ティックの単調時計が後退している
    assert_eq!(
        engine.handle_event(Event::Tick { now_ms: 9 }),
        Err(Error::MonotonicTimeWentBackwards {
            last_ms: 10,
            now_ms: 9,
        })
    );
    // 拒否されたティックの後でも、同じ値のティックは受け付けられる
    engine
        .handle_event(Event::Tick { now_ms: 10 })
        .expect("後退していないティックは受け付けられる");
}

/// 実時刻の前方ジャンプを clamp せず、追加した行を古いパーティションへ入れない。
#[test]
fn forward_jump_is_not_clamped_for_new_rows() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);

    // 大きく進んだ時刻で追加する。古いパーティションへは入れない
    append_and_publish(&mut engine, &mut storage, table, 1, 3_600_000);
    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=3600000/000000.parquet"
        ),
        "前方ジャンプで追加した行が新しいパーティションに入っていない"
    );

    // 古いパーティションは、ティックで期限切れになってドロップされる
    tick(&mut engine, 3_600_000);
    storage.run(&mut engine);
    assert!(
        !storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=0/")),
        "前方ジャンプで古いパーティションが期限切れになっていない"
    );
}

/// 保存されている復旧データが実時刻の上で期限切れに見えても、起動時に物理ドロップしない。
///
/// 起動した実時刻だけを基準に候補を集計し、一覧には残す。ドロップは、そのエンジンが
/// 保持期間と同じだけ単調時計を進めた後のティックで行う。
#[test]
fn restart_keeps_expiry_candidates_until_age_of_monotonic_elapsed() {
    let (mut engine, mut storage) = ready(config(1_000, 2_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    tick(&mut engine, 1_000);
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);

    // 実時刻が 5000 の時点で再起動する。2 つのパーティションはどちらも期限切れに見える。
    // 単調時計の起点は 0 ではない値にして、経過の計算を確かめる
    let mut restarted = config(1_000, 2_000, 5_000);
    restarted.initial_monotonic_ms = 7_000;
    let (mut engine, mut storage) = restart(restarted, storage);
    let ready = notifications(&mut engine)
        .into_iter()
        .find_map(|notification| match notification {
            Notification::Ready {
                expiry_candidate_partitions,
                expiry_candidate_segments,
                expiry_candidate_bytes,
                ..
            } => Some((
                expiry_candidate_partitions,
                expiry_candidate_segments,
                expiry_candidate_bytes,
            )),
            _ => None,
        })
        .expect("起動時の Ready がない");
    assert_eq!(ready.0, 2, "期限切れ候補のパーティション数が違う");
    assert_eq!(ready.1, 2, "期限切れ候補のセグメント数が違う");
    assert!(ready.2 > 0, "期限切れ候補のバイト数が違う");

    // 起動時には物理ドロップを依頼せず、一覧にも残す
    assert_eq!(engine.poll_action(), None, "起動時に物理ドロップを依頼した");
    assert_eq!(engine.segments().len(), 2, "候補が一覧から外れている");
    assert!(
        storage
            .files
            .keys()
            .any(|path| path.contains("partition_start_ms=0/")),
        "起動時にファイルが消えている"
    );

    // 単調時計の経過が保持期間に届くまでは削除しない
    tick(&mut engine, 8_999);
    assert_eq!(engine.poll_action(), None, "猶予の間に削除を依頼した");
    assert_eq!(engine.segments().len(), 2, "猶予の間に一覧から外れた");

    // 単調時計の経過が保持期間に届くと、古いパーティションから順に削除する
    tick(&mut engine, 9_000);
    let action = engine.poll_action().expect("削除が依頼される");
    let Action::DeleteDirectory { path, .. } = &action else {
        panic!("期限切れパーティションの削除が依頼されていない: {action:?}");
    };
    assert_eq!(
        path, "tables/retention/partition_ms=1000/partition_start_ms=0",
        "古いパーティションから削除していない"
    );
    let event = storage.execute(action);
    engine
        .handle_event(event)
        .expect("削除の結果を受け付けられる");
    tick(&mut engine, 9_001);
    storage.run(&mut engine);
    assert!(storage.files.is_empty(), "期限切れのファイルが残っている");
    assert!(
        engine.segments().is_empty(),
        "期限切れのセグメントが残っている"
    );
}

/// 未来のパーティションのファイルは保持し、到達したときは復旧した連番の続きから書く。
#[test]
fn future_files_are_kept_and_sequence_continues_on_arrival() {
    let mut storage = MemoryStorage::new();
    let future = "tables/retention/partition_ms=1000/partition_start_ms=5000/000003.parquet";
    storage.files.insert(future.to_string(), b"dummy".to_vec());

    // 起動した実時刻は 1000 である。5000 のパーティションはまだ未来である
    let mut config = config(1_000, 100_000, 1_000);
    config.initial_monotonic_ms = 0;
    let (mut engine, mut storage) = restart(config, storage);
    notifications(&mut engine);
    assert_eq!(
        engine.segments().len(),
        1,
        "未来のファイルが保持されていない"
    );
    assert_eq!(engine.segments()[0].partition_start_ms, 5_000);
    assert!(storage.files.contains_key(future));

    // 先に現在のパーティションでテーブルを書いて公開しておく
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=1000/000000.parquet"
        ),
        "現在のパーティションに書けていない"
    );

    // 5000 に到達すると、復旧した連番 (000003) の続きから始まる
    tick(&mut engine, 4_000);
    append_and_publish(&mut engine, &mut storage, table, 1, 4_000);
    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=5000/000004.parquet"
        ),
        "復旧した連番の続きから始まっていない"
    );
}

/// 復旧候補とドロップのバイト数は、合計が `u64` の上限を超えても飽和してパニックしない。
#[test]
fn expiry_candidate_and_drop_bytes_saturate() {
    // ファイルサイズは列挙の結果から受け取るため、u64::MAX のセグメントを模擬できる
    let entries = vec![
        FileEntry {
            path: "tables/retention/partition_ms=1000/partition_start_ms=0/000000.parquet"
                .to_string(),
            size: u64::MAX,
        },
        FileEntry {
            path: "tables/retention/partition_ms=1000/partition_start_ms=1000/000000.parquet"
                .to_string(),
            size: u64::MAX,
        },
    ];
    let mut engine = Engine::new(config(1_000, 1_000, 10_000)).expect("設定は正しい");
    let list = engine.poll_action().expect("列挙が依頼される");
    engine
        .handle_event(Event::Listed {
            operation: list.operation(),
            entries,
        })
        .expect("列挙の結果を受け付けられる");
    assert!(matches!(
        engine.poll_notification(),
        Some(Notification::Ready {
            expiry_candidate_segments: 2,
            expiry_candidate_bytes: u64::MAX,
            ..
        })
    ));
    assert_eq!(engine.segments().len(), 2, "候補が一覧から外れている");

    // ティックで押し出し、ドロップのバイト数も飽和する
    let mut storage = MemoryStorage::new();
    tick(&mut engine, 1_000);
    let action = engine.poll_action().expect("削除が依頼される");
    let event = storage.execute(action);
    engine
        .handle_event(event)
        .expect("削除の結果を受け付けられる");
    tick(&mut engine, 1_001);
    storage.run(&mut engine);
    let dropped: Vec<u64> = notifications(&mut engine)
        .into_iter()
        .filter_map(|notification| match notification {
            Notification::PartitionDropped { bytes, .. } => Some(bytes),
            _ => None,
        })
        .collect();
    assert_eq!(
        dropped,
        vec![u64::MAX, u64::MAX],
        "ドロップのバイト数が飽和していない"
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
fn recovery_failure_reports_the_reason() {
    // 幅の不一致は、設定とファイルの名前の両方を通知する
    let mut storage = MemoryStorage::new();
    // 壊れたセグメントより先に並ぶ不完全なセグメントを混ぜる。復旧が失敗した場合、
    // この .tmp の削除も依頼してはならない
    let incomplete = "tables/retention/partition_ms=1000/partition_start_ms=0/000000.parquet.tmp";
    storage
        .files
        .insert(incomplete.to_string(), b"partial".to_vec());
    storage.files.insert(
        "tables/retention/partition_ms=2000/partition_start_ms=0/000000.parquet".to_string(),
        Vec::new(),
    );
    let mut engine = Engine::new(config(1_000, 1_000, 0)).expect("設定は正しい");
    let list = engine.poll_action().expect("列挙が依頼される");
    let event = storage.execute(list);
    engine
        .handle_event(event)
        .expect("列挙の結果を受け付けられる");
    assert!(matches!(
        engine.poll_notification(),
        Some(Notification::RecoveryFailed {
            reason: RecoveryFailure::PartitionWidth {
                expected_ms: 1_000,
                actual_ms: 2_000,
                ..
            }
        })
    ));
    // 失敗した復旧は I/O を 1 つも発行せず、.tmp も削除しない
    assert_eq!(engine.poll_action(), None, "失敗した復旧が I/O を発行した");
    assert!(
        storage.files.contains_key(incomplete),
        "失敗した復旧が .tmp を削除した"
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
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    tick(&mut engine, 1_000);
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);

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
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    assert_eq!(
        engine.segments().len(),
        2,
        "コンパクション対象のセグメントがない"
    );

    // パーティション 0 は保持期間を過ぎ、次のパーティション幅の間だけ削除待ちとして残る
    tick(&mut engine, 2_000);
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
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);

    tick(&mut engine, 2_000);
    assert!(engine.is_compacting(), "自動のコンパクションが始まらない");
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 1, "セグメントがまとまっていない");
}

/// 再起動の猶予が長く残っている間は、実時刻の上で期限切れのパーティションも自動でまとめる。
#[test]
fn restart_grace_allows_compaction_of_old_partitions() {
    let (mut engine, mut storage) = ready(config(1_000, 2_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);

    // 実時刻を大きく進めて再起動する。パーティション 0 は期限切れに見えるが、
    // 単調時計はまだ動いていないため、再起動の猶予が長く残っている
    let mut restarted = config(1_000, 2_000, 1_000_000);
    restarted.compaction_min_segments = 2;
    let (mut engine, mut storage) = restart(restarted, storage);
    notifications(&mut engine);
    tick(&mut engine, 0);
    assert!(
        engine.is_compacting(),
        "再起動の猶予中に自動のコンパクションが始まらない"
    );
    storage.run(&mut engine);
    assert_eq!(engine.segments().len(), 1, "セグメントがまとまっていない");
    assert!(
        notifications(&mut engine)
            .iter()
            .all(|notification| !matches!(notification, Notification::PartitionDropped { .. })),
        "再起動の猶予中にパーティションが削除された"
    );
}

#[test]
fn sequence_continues_within_partition_and_resets_after_rollover() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);

    let (mut engine, mut storage) = restart(config(1_000, 1_000, 0), storage);
    notifications(&mut engine);
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    assert!(
        storage
            .files
            .contains_key("tables/retention/partition_ms=1000/partition_start_ms=0/000002.parquet")
    );

    tick(&mut engine, 1_000);
    storage.run(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 1, 1_000);
    assert!(
        storage.files.contains_key(
            "tables/retention/partition_ms=1000/partition_start_ms=1000/000000.parquet"
        )
    );
}

/// 期限切れパーティションの削除が失敗しても、再試行で削除できる。
#[test]
fn failed_partition_drop_is_retried() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let table = create_retention_table(&mut engine);
    append_and_publish(&mut engine, &mut storage, table, 2, 0);
    let segment_path =
        "tables/retention/partition_ms=1000/partition_start_ms=0/000000.parquet".to_string();
    assert!(
        storage.files.contains_key(&segment_path),
        "公開したセグメントがない"
    );

    // 2 つ先のパーティションをアクティブにすると、開始時刻 0 のパーティションは期限切れになる
    tick(&mut engine, 2_000);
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
    tick(&mut engine, 2_100);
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
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
    append_and_publish(&mut engine, &mut storage, table, 1, 0);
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
    notifications(&mut engine);
    tick(&mut engine, 2_000);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CompactionCancelledByRetention],
        "リテンションによる中止は、物理的なドロップを待たずに通知する"
    );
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
    append_and_publish(&mut engine, &mut storage, table, 1, 2_000);
    assert!(
        engine
            .segments()
            .iter()
            .any(|segment| segment.partition_start_ms == 2_000),
        "新しいパーティションに書き込めていない"
    );
}

/// 削除に失敗したパーティションは末尾へ戻り、ほかのパーティションの削除が先に進む。
#[test]
fn failed_partition_drop_goes_to_the_tail() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    let tables: Vec<TableId> = (0..3)
        .map(|index| {
            engine
                .create_table(&format!("t{index}"), schema())
                .expect("テーブルを作成できる")
        })
        .collect();
    for table in &tables {
        append_and_publish(&mut engine, &mut storage, *table, 1, 0);
    }
    tick(&mut engine, 2_000);

    // 先頭 (t0) の削除を失敗させる。失敗したものは末尾へ戻る
    let action = fail_next(&mut engine);
    assert!(matches!(action, Action::DeleteDirectory { .. }));
    assert!(
        notifications(&mut engine)
            .iter()
            .any(|notification| matches!(
                notification,
                Notification::PartitionDropFailed { table, .. } if table == "t0"
            ))
    );

    // 次のティックでは、まだ試していない t1 が選ばれる
    for (index, expected) in [(2_001u64, "t1"), (2_002, "t2"), (2_003, "t0")] {
        tick(&mut engine, index);
        let action = engine.poll_action().expect("削除が依頼される");
        let Action::DeleteDirectory { path, .. } = &action else {
            panic!("期限切れパーティションの削除が依頼されていない: {action:?}");
        };
        let table = path.split('/').nth(1).expect("テーブル名がある");
        assert_eq!(table, expected, "削除する順序が違う");
        let event = storage.execute(action);
        engine
            .handle_event(event)
            .expect("削除の結果を受け付けられる");
    }
    assert!(
        notifications(&mut engine)
            .iter()
            .filter(|notification| matches!(notification, Notification::PartitionDropped { .. }))
            .count()
            == 3,
        "すべてのパーティションが削除されていない"
    );
}

/// 多数のテーブルの期限切れパーティションは、ティックごとに 1 件ずつドロップされる。
#[test]
fn expired_partitions_are_dropped_one_per_tick() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    for index in 0..10 {
        let table = engine
            .create_table(&format!("t{index}"), schema())
            .expect("テーブルを作成できる");
        append_and_publish(&mut engine, &mut storage, table, 1, 0);
    }

    // 開始時刻 0 の 10 個のパーティションが期限切れになる
    tick(&mut engine, 2_000);
    let mut deletes = 0;
    for index in 0..10 {
        let action = engine.poll_action().expect("削除が依頼される");
        assert!(
            matches!(action, Action::DeleteDirectory { .. }),
            "削除以外の操作が依頼された: {action:?}"
        );
        deletes += 1;
        // 同じティックの間に、2 件目を依頼しない
        assert!(
            engine.poll_action().is_none(),
            "同じティックで複数の削除を依頼した"
        );
        let event = storage.execute(action);
        engine.handle_event(event).expect("削除の結果");
        if index < 9 {
            tick(&mut engine, 2_001 + index);
        }
    }
    assert_eq!(deletes, 10, "すべてのパーティションが削除されていない");
    assert!(storage.files.is_empty(), "期限切れのファイルが残っている");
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
    append_and_publish(&mut engine, &mut storage, table, 1, 0);

    // 2 本目のセグメントの公開を、最初の操作 (書き込み中のファイルの作成) だけで止める
    engine.append(table, &batch(1), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    let action = engine.poll_action().expect("公開の操作が依頼されている");
    let event = storage.execute(action);
    engine
        .handle_event(event)
        .expect("操作の結果を受け付けられる");

    // 期限切れのパーティションでも、公開中のセグメントがある間は削除しない
    tick(&mut engine, 2_000);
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
    tick(&mut engine, 2_100);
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
    config
        .retention
        .table_max_age_ms
        .insert("equal".to_string(), 10_000);
    let (mut engine, _storage) = ready(config);
    engine
        .create_table("equal", schema())
        .expect("ストア全体と同じ保持期間のテーブルは作成できる");
}

/// ストア全体より短いテーブルごとの保持期間が許可され、実行時に短い方でドロップされることを確かめる。
#[test]
fn table_retention_shorter_than_store_is_allowed() {
    let mut config = config(1_000, 10_000, 0);
    config
        .retention
        .table_max_age_ms
        .insert("short".to_string(), 2_000);
    let (mut engine, mut storage) = ready(config);
    let short = engine
        .create_table("short", schema())
        .expect("ストア全体より短い保持期間のテーブルは作成できる");
    let long = engine
        .create_table("long", schema())
        .expect("テーブルを作成できる");
    append_and_publish(&mut engine, &mut storage, short, 1, 0);
    append_and_publish(&mut engine, &mut storage, long, 1, 0);
    tick(&mut engine, 3_000);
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

/// ストア全体の保持期間がない場合でも、テーブルごとの保持期間だけでドロップする。
#[test]
fn table_retention_without_store_is_allowed() {
    let mut config = EngineConfig::new();
    config.partition_ms = 1_000;
    config.retention = Retention {
        max_age_ms: None,
        table_max_age_ms: BTreeMap::from([("short".to_string(), 2_000)]),
    };
    let (mut engine, mut storage) = ready(config);
    let short = engine
        .create_table("short", schema())
        .expect("テーブルを作成できる");
    let keep = engine
        .create_table("keep", schema())
        .expect("テーブルを作成できる");
    append_and_publish(&mut engine, &mut storage, short, 1, 0);
    append_and_publish(&mut engine, &mut storage, keep, 1, 0);

    tick(&mut engine, 3_000);
    storage.run(&mut engine);
    let dropped = notifications(&mut engine);
    assert!(
        dropped.iter().any(|notification| matches!(
            notification,
            Notification::PartitionDropped { table, .. } if table == "short"
        )),
        "テーブルごとの保持期間でドロップされていない: {dropped:?}"
    );
    assert!(
        !dropped.iter().any(|notification| matches!(
            notification,
            Notification::PartitionDropped { table, .. } if table == "keep"
        )),
        "保持期間のないテーブルがドロップされた: {dropped:?}"
    );
}

/// テーブルごとの保持期間が、ストア全体の保持期間より長い場合は起動時に拒否されることを確かめる。
#[test]
fn table_retention_longer_than_store_is_rejected() {
    let mut config = config(1_000, 10_000, 0);
    config
        .retention
        .table_max_age_ms
        .insert("long".to_string(), 20_000);
    let error = Engine::new(config).expect_err("ストア全体より長い保持期間は拒否される");
    assert_eq!(
        error,
        Error::TableRetentionExceedsStore {
            max_age_ms: 20_000,
            store_max_age_ms: 10_000,
        }
    );
}

/// テーブルごとの保持期間が、パーティションの幅より短い場合は起動時に拒否されることを確かめる。
#[test]
fn table_retention_shorter_than_partition_is_rejected() {
    let mut config = config(1_000, 10_000, 0);
    config
        .retention
        .table_max_age_ms
        .insert("short".to_string(), 999);
    assert_eq!(
        Engine::new(config).expect_err("パーティションの幅より短い保持期間は拒否される"),
        Error::RetentionShorterThanPartition {
            max_age_ms: 999,
            partition_ms: 1_000,
        }
    );
}

/// 保持期間を設定したテーブル名として使えない名前は、起動時に拒否されることを確かめる。
#[test]
fn invalid_table_retention_name_is_rejected() {
    let mut config = config(1_000, 10_000, 0);
    config
        .retention
        .table_max_age_ms
        .insert("a/b".to_string(), 2_000);
    assert_eq!(
        Engine::new(config).expect_err("テーブル名として使えない名前は拒否される"),
        Error::InvalidName {
            name: "a/b".to_string(),
        }
    );
}

/// 削除の完了を待たずにティックが続いても、依頼が積み上がり続けない。
#[test]
fn pending_drops_do_not_accumulate_without_completion() {
    let (mut engine, mut storage) = ready(config(1_000, 1_000, 0));
    for index in 0..10 {
        let table = engine
            .create_table(&format!("t{index}"), schema())
            .expect("テーブルを作成できる");
        append_and_publish(&mut engine, &mut storage, table, 1, 0);
    }
    tick(&mut engine, 2_000);

    // 依頼された削除を完了させずに、次のティックを送る
    let action = engine
        .poll_action()
        .expect("最初のティックで削除が依頼される");
    assert!(matches!(action, Action::DeleteDirectory { .. }));
    tick(&mut engine, 2_100);
    assert!(
        engine.poll_action().is_none(),
        "未完了の削除があるのに、さらに削除を依頼した"
    );
}
