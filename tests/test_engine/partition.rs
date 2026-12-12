//! 複数のパーティションのセグメントを同時に開く操作を検証する。
//!
//! パーティションの開始時刻を明示した追加では、ロジカルウォールから追記先を決めず、
//! アクティブパーティションも切り替えない。コミットは開いているすべてのパーティションの
//! セグメントを確定し、ローテーションはアクティブパーティションのセグメントだけを確定する。

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::error::Error;
use ake::event::Event;
use ake::notification::Notification;

use super::memory_storage::MemoryStorage;
use super::{batch, notifications, ready_engine, schema};

/// 通知から、公開されたセグメントの (パス, 連番, 行数) を取り出す。
fn sealed_segments(notifications: &[Notification]) -> Vec<(String, u64, Option<u64>)> {
    notifications
        .iter()
        .filter_map(|notification| match notification {
            Notification::SegmentSealed { segment } => {
                Some((segment.path.clone(), segment.sequence, segment.num_rows))
            }
            _ => None,
        })
        .collect()
}

/// 同じテーブルの 2 つのパーティションへ明示的に追加すると、パーティションごとに
/// 連番 0 からセグメントが作られ、コミットで両方が確定する。
#[test]
fn append_to_partition_opens_a_segment_per_partition() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");

    // アクティブパーティション (0) と、その次のパーティションへ明示的に追加する。
    // 明示した追加ではローテーションを起こさないため、パーティション 0 のセグメントは
    // 開いたまま残る
    engine
        .append_to_partition(table, 0, &batch(2))
        .expect("パーティション 0 へ追加できる");
    engine
        .append_to_partition(table, 3_600_000, &batch(3))
        .expect("パーティション 3600000 へ追加できる");

    // コミットは、開いているすべてのパーティションのセグメントを確定する
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let published = notifications(&mut engine);
    let mut sealed = sealed_segments(&published);
    sealed.sort();
    assert_eq!(
        sealed,
        vec![
            ("tables/clock/p/0/000000.parquet".to_string(), 0, Some(2)),
            (
                "tables/clock/p/3600000/000000.parquet".to_string(),
                0,
                Some(3),
            ),
        ],
        "パーティションごとに連番 0 のセグメントが作られていない"
    );
    assert!(
        published.contains(&Notification::CommitCompleted { commit }),
        "コミットが完了していない: {published:?}"
    );
    assert_eq!(
        storage.files.len(),
        2,
        "パーティションごとに 1 つずつファイルが公開されていない"
    );
    assert!(
        storage
            .files
            .contains_key("tables/clock/p/0/000000.parquet")
    );
    assert!(
        storage
            .files
            .contains_key("tables/clock/p/3600000/000000.parquet")
    );
    assert_eq!(
        engine.segments().len(),
        2,
        "確定済みの一覧が 2 つになっていない"
    );

    // 連番はパーティションごとに独立して進む。2 度目のコミットでも、既存のファイルを
    // 上書きしない
    engine
        .append_to_partition(table, 0, &batch(1))
        .expect("パーティション 0 へ追加できる");
    engine
        .append_to_partition(table, 3_600_000, &batch(1))
        .expect("パーティション 3600000 へ追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(
        notifications(&mut engine).contains(&Notification::CommitCompleted { commit }),
        "2 度目のコミットが完了していない"
    );
    assert!(
        storage
            .files
            .contains_key("tables/clock/p/0/000001.parquet"),
        "パーティション 0 の連番が 1 へ進んでいない"
    );
    assert!(
        storage
            .files
            .contains_key("tables/clock/p/3600000/000001.parquet"),
        "パーティション 3600000 の連番が 1 へ進んでいない"
    );
}

/// パーティションのローテーションは、アクティブだったパーティションのセグメントだけを
/// 確定し、ほかのパーティションのセグメントは開いたまま残す。
#[test]
fn rotation_seals_only_the_active_partition() {
    let mut config = EngineConfig::new();
    // 開いたままのセグメントが、経過時間によるローテーションで確定されないようにする
    config.segment_interval_ms = 10_000_000;
    config.row_group_interval_ms = 10_000_000;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");

    // アクティブなパーティション 0 と、まだアクティブではないパーティション 3600000 に
    // セグメントを開く
    engine
        .append_to_partition(table, 0, &batch(1))
        .expect("パーティション 0 へ追加できる");
    engine
        .append_to_partition(table, 3_600_000, &batch(2))
        .expect("パーティション 3600000 へ追加できる");

    // ロジカルウォールが境界を越えると、アクティブパーティションは 3600000 へ移る。
    // 確定されるのは、アクティブだったパーティション 0 のセグメントだけである
    engine
        .handle_event(Event::Tick { now_ms: 3_600_000 })
        .expect("ティックを受け付けられる");
    storage.run(&mut engine);
    assert_eq!(
        sealed_segments(&notifications(&mut engine)),
        vec![("tables/clock/p/0/000000.parquet".to_string(), 0, Some(1))],
        "ローテーションで確定されたセグメントが、アクティブパーティションのものだけではない"
    );

    // パーティション 3600000 のセグメントは開いたまま残るため、新しいセグメントを開かずに
    // 同じセグメントへ追加できる
    engine
        .append(table, &batch(1), 3_600_000)
        .expect("アクティブパーティションへ追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let notifications = notifications(&mut engine);
    assert_eq!(
        sealed_segments(&notifications),
        vec![(
            "tables/clock/p/3600000/000000.parquet".to_string(),
            0,
            Some(3)
        )],
        "開いたまま残したセグメントが、同じ連番のまま使われていない"
    );
    assert!(
        notifications.contains(&Notification::CommitCompleted { commit }),
        "コミットが完了していない: {notifications:?}"
    );
    assert!(
        !storage
            .files
            .contains_key("tables/clock/p/0/000001.parquet"),
        "パーティション 0 に新しいセグメントが作られた"
    );
}

/// 復旧した複数のパーティションの連番を、パーティションごとに引き継ぐ。
#[test]
fn recovery_continues_sequences_per_partition() {
    let mut storage = MemoryStorage::new();
    for path in [
        "tables/clock/p/0/000002.parquet",
        "tables/clock/p/3600000/000000.parquet",
    ] {
        storage.files.insert(path.to_string(), b"sealed".to_vec());
    }

    // 起動した実時刻を 2 時間にすると、アクティブパーティションは 7200000 になる
    let mut config = EngineConfig::new();
    config.initial_wall_ms = 7_200_000;
    let mut engine = Engine::new(config).expect("設定は正しい");
    storage.run(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::Ready {
            deleted_incomplete_segments: 0,
            deleted_superseded_segments: 0,
            expiry_candidate_partitions: 0,
            expiry_candidate_segments: 0,
            expiry_candidate_bytes: 0,
        }]
    );
    let table = engine.create_table("clock", schema()).expect("作成できる");

    // アクティブではない過去のパーティションにも追加でき、連番はそのパーティションで
    // 使用済みの続きから始まる
    engine
        .append_to_partition(table, 0, &batch(1))
        .expect("パーティション 0 へ追加できる");
    engine
        .append_to_partition(table, 3_600_000, &batch(1))
        .expect("パーティション 3600000 へ追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(
        storage
            .files
            .contains_key("tables/clock/p/0/000003.parquet"),
        "復旧したパーティション 0 の続きの連番でない"
    );
    assert!(
        storage
            .files
            .contains_key("tables/clock/p/3600000/000001.parquet"),
        "復旧したパーティション 3600000 の続きの連番でない"
    );
    // 復旧したセグメントを上書きしていない
    assert_eq!(storage.files["tables/clock/p/0/000002.parquet"], b"sealed");
    assert_eq!(
        storage.files["tables/clock/p/3600000/000000.parquet"],
        b"sealed"
    );
}

/// パーティションの幅に整列していない開始時刻への追加は拒否され、復旧を壊すファイルを
/// 書かない。
#[test]
fn unaligned_partition_is_rejected() {
    let config = EngineConfig::new();
    let partition_ms = config.partition_ms;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");

    assert_eq!(
        engine.append_to_partition(table, 1_500, &batch(1)),
        Err(Error::UnalignedPartition {
            partition_start_ms: 1_500,
            partition_ms,
        }),
        "整列していないパーティションへの追加が拒否されていない"
    );

    // 拒否された追加は状態を変えないため、コミットしても何も公開されない
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CommitCompleted { commit }]
    );
    assert!(
        storage.files.is_empty(),
        "整列していないパーティションへファイルが書かれた"
    );
}

/// 削除待ちのパーティションへの追加は拒否され、ディレクトリの削除と競合して行を失わない。
#[test]
fn append_to_partition_rejects_a_partition_being_dropped() {
    let mut config = EngineConfig::new();
    config.partition_ms = 1_000;
    config.retention = Retention {
        max_age_ms: Some(2_000),
        ..Retention::default()
    };
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");

    // パーティション 0 のセグメントを確定して公開する
    engine
        .append_to_partition(table, 0, &batch(1))
        .expect("パーティション 0 へ追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    notifications(&mut engine);

    // ロジカルウォールを進めると、アクティブパーティションは 3000 へ移り、パーティション 0 は
    // 期限切れになって削除待ちになる。削除の依頼はまだ実行していない
    engine
        .handle_event(Event::Tick { now_ms: 3_000 })
        .expect("ティックを受け付けられる");
    assert!(
        matches!(engine.poll_action(), Some(Action::DeleteDirectory { .. })),
        "期限切れのパーティションの削除が依頼されていない"
    );

    // 削除が終わる前に同じディレクトリへ追加すると、追加したファイルごと削除され得るため拒否する
    assert_eq!(
        engine.append_to_partition(table, 0, &batch(1)),
        Err(Error::PartitionBeingDropped {
            table,
            partition_start_ms: 0,
        }),
        "削除待ちのパーティションへの追加が拒否されていない"
    );
}
