//! `engine` モジュールの状態遷移とエラーパスを検証する単体テスト。
//!
//! I/O はメモリ上のストレージで実行する。I/O の失敗や通知の順序を細かく制御する
//! テストでは、操作を 1 つずつ取り出して結果を個別に通知する。

mod compaction;
mod retention;
mod schema;

#[path = "../helpers/memory_storage.rs"]
mod memory_storage;

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::error::Error;
use ake::event::{Event, FileEntry};
use ake::id::{CommitId, OperationId, TableId};
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};
use memory_storage::MemoryStorage;

/// `value` (INT64) だけを持つスキーマを作る。
fn schema() -> Schema {
    Schema::new(vec![Field::new("value", DataType::Int64)]).expect("スキーマは正しい")
}

/// 上のスキーマに合う、指定した行数のバッチを作る。
fn batch(rows: i64) -> ColumnBatch {
    ColumnBatch::new(vec![Column::int64((0..rows).collect())]).expect("バッチは正しい")
}

/// 復旧まで終えたエンジンと、その I/O を実行したストレージを作る。
fn ready_engine(config: EngineConfig) -> (Engine, MemoryStorage) {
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

/// 溜まっている通知をすべて取り出す。
fn notifications(engine: &mut Engine) -> Vec<Notification> {
    std::iter::from_fn(|| engine.poll_notification()).collect()
}

/// 次の操作を取り出し、成功を通知する。取り出した操作を返す。
fn complete_next(engine: &mut Engine, storage: &mut MemoryStorage) -> Action {
    let action = engine.poll_action().expect("実行すべき操作がある");
    let event = storage.execute(action.clone());
    engine.handle_event(event).expect("結果は受け付けられる");
    action
}

/// 次の操作を取り出し、実行せずに失敗を通知する。取り出した操作を返す。
fn fail_next(engine: &mut Engine) -> Action {
    let action = engine.poll_action().expect("実行すべき操作がある");
    engine
        .handle_event(Event::IoFailed {
            operation: action.operation(),
        })
        .expect("結果は受け付けられる");
    action
}

/// 復旧が完了するまでは操作を受け付けず、完了後は受け付ける。
#[test]
fn engine_is_not_ready_until_recovery_completes() {
    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    assert_eq!(engine.create_table("clock", schema()), Err(Error::NotReady));
    assert_eq!(engine.commit(), Err(Error::NotReady));

    // 最初に依頼されるのはファイルの列挙である
    let action = engine.poll_action().expect("列挙が依頼される");
    assert!(matches!(action, Action::List { .. }));
    assert_eq!(engine.poll_action(), None);

    let mut storage = MemoryStorage::new();
    let event = storage.execute(action);
    engine.handle_event(event).expect("結果は受け付けられる");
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
    engine
        .create_table("clock", schema())
        .expect("復旧後はテーブルを作れる");
}

/// 列挙に失敗するとエンジンは利用できなくなる。
#[test]
fn recovery_failure_makes_engine_unusable() {
    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    fail_next(&mut engine);
    assert!(matches!(
        notifications(&mut engine).as_slice(),
        [Notification::RecoveryFailed {
            reason: ake::notification::RecoveryFailure::ListFailed
        }]
    ));
    assert_eq!(engine.create_table("clock", schema()), Err(Error::NotReady));
}

/// 列挙の成功を結果のない形式で通知すると拒否され、正しい形式で通知し直せる。
#[test]
fn list_result_must_carry_entries() {
    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    let action = engine.poll_action().expect("列挙が依頼される");
    let operation = action.operation();
    assert_eq!(
        engine.handle_event(Event::IoCompleted { operation }),
        Err(Error::UnexpectedEvent { operation })
    );

    // 拒否された通知は状態を変えないため、正しい形式の通知は受け付けられる
    engine
        .handle_event(Event::Listed {
            operation,
            entries: Vec::new(),
        })
        .expect("結果は受け付けられる");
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
}

/// 列挙の結果の形式の通知は、列挙以外の操作と依頼していない操作に対しては拒否される。
#[test]
fn listed_event_is_rejected_for_other_operations() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(1), 0).expect("追加できる");
    let commit = engine.commit().expect("コミットできる");

    // ファイルの作成の結果を、列挙の結果の形式で通知する
    let create = engine.poll_action().expect("作成が依頼される");
    let operation = create.operation();
    assert_eq!(
        engine.handle_event(Event::Listed {
            operation,
            entries: Vec::new(),
        }),
        Err(Error::UnexpectedEvent { operation })
    );
    // 依頼していない操作の結果を、列挙の結果の形式で通知する
    let unknown = OperationId::new(operation.get() + 1_000);
    assert_eq!(
        engine.handle_event(Event::Listed {
            operation: unknown,
            entries: Vec::new(),
        }),
        Err(Error::UnknownOperation { operation: unknown })
    );

    // 拒否された通知は状態を変えないため、正しい形式で通知し直せばコミットは最後まで進む
    let event = storage.execute(create);
    engine.handle_event(event).expect("結果は受け付けられる");
    storage.run(&mut engine);
    assert_eq!(
        notifications(&mut engine).last(),
        Some(&Notification::CommitCompleted { commit })
    );
}

/// テーブル名として安全でない名前は拒否される。
#[test]
fn invalid_names_are_rejected() {
    let (mut engine, _) = ready_engine(EngineConfig::new());
    for name in ["", "a/b", "..", "a.b", "a b"] {
        assert_eq!(
            engine.create_table(name, schema()),
            Err(Error::InvalidName {
                name: name.to_string()
            }),
            "テーブル名 {name:?} が受理された"
        );
    }
    // 上限ちょうどの 64 バイトは使える
    engine
        .create_table(&"x".repeat(64), schema())
        .expect("64 バイトの名前は使える");
}

/// 同じ名前のテーブルと、存在しないテーブルへの追加は拒否される。
#[test]
fn duplicate_and_unknown_tables_are_rejected() {
    let (mut engine, _) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    assert_eq!(
        engine.create_table("clock", schema()),
        Err(Error::DuplicateTable {
            name: "clock".to_string()
        })
    );

    let unknown = TableId::new(table.get() + 1);
    assert_eq!(
        engine.append(unknown, &batch(1), 0),
        Err(Error::UnknownTable { table: unknown })
    );
}

/// スキーマに合わないバッチは拒否され、ファイルは作られない。
#[test]
fn mismatched_batch_is_rejected() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    let wrong = ColumnBatch::new(vec![Column::int32(vec![1])]).expect("バッチは正しい");
    assert!(matches!(
        engine.append(table, &wrong, 10_000),
        Err(Error::Parquet { .. })
    ));

    // 1 行も取り込んでいないため、コミットしても何も書き出されない
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CommitCompleted { commit }]
    );
    assert!(storage.files.is_empty(), "空のセグメントが作られた");
}

/// コミットは「作成 → 書き込み → 同期 → 名前の変更」を、前の段階の成功を待ってから進める。
#[test]
fn commit_publishes_segment_step_by_step() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(10), 0).expect("追加できる");
    // 目安のサイズに達していないため、追加しただけでは何も依頼されない
    assert_eq!(engine.poll_action(), None);

    let commit = engine.commit().expect("コミットできる");
    let incomplete = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet.tmp";
    let published = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet";

    // 作成と書き込みはまとめて依頼されるが、同期は書き込みの成功を待つ
    let create = engine.poll_action().expect("作成が依頼される");
    assert!(matches!(&create, Action::Create { path, .. } if path == incomplete));
    let write = engine.poll_action().expect("書き込みが依頼される");
    assert!(matches!(&write, Action::Write { path, offset: 0, .. } if path == incomplete));
    assert_eq!(engine.poll_action(), None, "書き込みの成功前に次へ進んだ");

    let event = storage.execute(create);
    engine.handle_event(event).expect("結果は受け付けられる");
    assert_eq!(engine.poll_action(), None, "書き込みの成功前に次へ進んだ");
    let event = storage.execute(write);
    engine.handle_event(event).expect("結果は受け付けられる");

    // 名前の変更は同期の成功を待つ
    let sync = engine.poll_action().expect("同期が依頼される");
    assert!(matches!(&sync, Action::Sync { path, .. } if path == incomplete));
    assert_eq!(engine.poll_action(), None, "同期の成功前に公開へ進んだ");
    let event = storage.execute(sync);
    engine.handle_event(event).expect("結果は受け付けられる");

    let rename = engine.poll_action().expect("名前の変更が依頼される");
    assert!(
        matches!(&rename, Action::Rename { from, to, .. } if from == incomplete && to == published)
    );
    // 公開が終わるまではコミットの完了を通知しない
    assert_eq!(engine.poll_notification(), None);
    let event = storage.execute(rename);
    engine.handle_event(event).expect("結果は受け付けられる");

    let sealed = notifications(&mut engine);
    assert_eq!(sealed.len(), 2);
    let Notification::SegmentSealed { segment } = &sealed[0] else {
        panic!("セグメントの公開が通知されていない: {sealed:?}");
    };
    assert_eq!(segment.path, published);
    assert_eq!(segment.table, "clock");
    assert_eq!(segment.partition_ms, 3_600_000);
    assert_eq!(segment.partition_start_ms, 0);
    assert_eq!(segment.sequence, 0);
    assert_eq!(segment.num_rows, Some(10));
    assert_eq!(sealed[1], Notification::CommitCompleted { commit });
    assert_eq!(engine.segments(), std::slice::from_ref(segment));
    assert_eq!(engine.pending_io_bytes(), 0);

    // 公開されたファイルは Magic Bytes で始まり Magic Bytes で終わる完全な Parquet である
    let bytes = &storage.files[published];
    assert_eq!(bytes.len() as u64, segment.num_bytes);
    assert_eq!(&bytes[..4], b"PAR1");
    assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
    assert_eq!(storage.files.len(), 1, "書き込み中のファイルが残っている");
}

/// 書き込みに失敗したセグメントは公開されずに破棄され、コミットは失敗する。
#[test]
fn write_failure_discards_segment_and_fails_commit() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(10), 0).expect("追加できる");
    let commit = engine.commit().expect("コミットできる");

    let create = complete_next(&mut engine, &mut storage);
    assert!(matches!(create, Action::Create { .. }));
    let write = fail_next(&mut engine);
    assert!(matches!(write, Action::Write { .. }));

    let incomplete = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet.tmp";
    assert_eq!(
        notifications(&mut engine),
        vec![
            Notification::SegmentFailed {
                table,
                path: incomplete.to_string(),
                lost_rows: 10,
            },
            Notification::CommitFailed { commit },
        ]
    );
    assert_eq!(engine.pending_io_bytes(), 0);

    // 同期や公開へは進まず、作成済みのファイルの削除だけが依頼される
    let delete = complete_next(&mut engine, &mut storage);
    assert!(matches!(&delete, Action::Delete { path, .. } if path == incomplete));
    assert_eq!(engine.poll_action(), None);
    assert!(storage.files.is_empty());

    // 以降の追加は新しい連番のセグメントに書き込まれ、コミットできる
    engine.append(table, &batch(3), 0).expect("追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let after = notifications(&mut engine);
    assert_eq!(
        after.last(),
        Some(&Notification::CommitCompleted { commit })
    );
    assert!(
        storage
            .files
            .contains_key("tables/clock/partition_ms=3600000/partition_start_ms=0/000001.parquet")
    );
}

/// コミット前に破棄されたセグメントがあると、次のコミットは失敗として報告される。
#[test]
fn segment_failure_before_commit_fails_next_commit() {
    let mut config = EngineConfig::new();
    // 追加のたびにローグループが書き出されるようにする
    config.row_group_target_bytes = 1;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(5), 0).expect("追加できる");

    complete_next(&mut engine, &mut storage);
    fail_next(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::SegmentFailed {
            table,
            path: "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet.tmp"
                .to_string(),
            lost_rows: 5,
        }]
    );
    storage.run(&mut engine);

    // 失われた行があるため、公開すべきセグメントがなくても失敗になる
    let failed = engine.commit().expect("コミットできる");
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CommitFailed { commit: failed }]
    );
    // 失敗は 1 度だけ報告され、次のコミットは成功する
    let completed = engine.commit().expect("コミットできる");
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CommitCompleted { commit: completed }]
    );
    assert_ne!(failed, completed);
}

/// 古いパーティションのセグメントの失敗が、新しいパーティションで開いた同じ連番の
/// セグメントを閉じてしまい、コミットが完了しなくなる回帰を確かめる。
///
/// 開いているセグメントは連番だけでなくパーティションの開始時刻も含めて覚えておく必要がある。
/// 連番だけで比べると、古いパーティションの失敗が新しいパーティションのセグメントを
/// 閉じてしまい、そのセグメントが確定されないままコミットが待ち続ける。
#[test]
fn old_partition_failure_does_not_stall_a_new_partition_commit() {
    let mut config = EngineConfig::new();
    config.partition_ms = 1_000;
    config.initial_wall_ms = 0;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");

    // パーティション 0 のセグメントを公開へ進める。書き込みの完了はまだ通知しない
    engine.append(table, &batch(1), 0).expect("追加できる");
    let old_commit = engine.commit().expect("コミットできる");
    let create = complete_next(&mut engine, &mut storage);
    assert!(matches!(create, Action::Create { .. }));
    let old_write = engine.poll_action().expect("書き込みが依頼される");
    assert!(matches!(old_write, Action::Write { .. }));

    // パーティションを切り替え、同じ連番 0 のセグメントを新しいパーティションで開く
    engine
        .handle_event(Event::Tick { now_ms: 1_000 })
        .expect("ティックを受け付けられる");
    engine.append(table, &batch(2), 1_000).expect("追加できる");

    // 古いパーティションの書き込みを失敗させる
    engine
        .handle_event(Event::IoFailed {
            operation: old_write.operation(),
        })
        .expect("失敗を通知できる");
    let failed = notifications(&mut engine);
    assert!(failed.iter().any(|notification| {
        matches!(
            notification,
            Notification::SegmentFailed {
                path,
                ..
            } if path.contains("partition_start_ms=0/")
        )
    }));
    assert!(
        failed
            .iter()
            .any(|notification| matches!(notification, Notification::CommitFailed { commit } if *commit == old_commit)),
        "古いパーティションのコミットの失敗が通知されていない: {failed:?}"
    );

    // 新しいパーティションのセグメントは、コミットで確実に確定される
    let new_commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    let sealed = notifications(&mut engine);
    assert!(
        sealed.iter().any(|notification| matches!(
            notification,
            Notification::CommitCompleted { commit } if *commit == new_commit
        )),
        "新しいパーティションのコミットが完了していない: {sealed:?}"
    );
    assert!(
        storage
            .files
            .contains_key("tables/clock/partition_ms=1000/partition_start_ms=1000/000000.parquet"),
        "新しいパーティションのセグメントが公開されていない"
    );
}

/// 起動時に不完全なセグメントを削除し、確定済みのセグメントを一覧に加え、連番を引き継ぐ。
#[test]
fn recovery_deletes_incomplete_segments_and_continues_numbering() {
    let old = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet";
    let current = "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000.parquet";
    let current_incomplete =
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001.parquet.tmp";
    let audio_incomplete =
        "tables/audio/partition_ms=3600000/partition_start_ms=0/000007.parquet.tmp";
    let notes = "tables/clock/partition_ms=3600000/partition_start_ms=3600000/notes.txt";
    let backup = "backup/clock/partition_ms=3600000/partition_start_ms=3600000/000009.parquet.tmp";
    let other = "other/000000.parquet";
    let plus = "tables/clock/partition_ms=3600000/partition_start_ms=3600000/+00009.parquet.tmp";
    let dot = "tables/clock/partition_ms=3600000/partition_start_ms=3600000/.parquet.tmp";
    let mut storage = MemoryStorage::new();
    for path in [
        old,
        current,
        current_incomplete,
        audio_incomplete,
        notes,
        other,
        backup,
        plus,
        dot,
    ] {
        storage.files.insert(path.to_string(), b"dummy".to_vec());
    }

    // 起動した実時刻を 1 時間にすると、アクティブパーティションは 3600000 になる
    let mut config = EngineConfig::new();
    config.initial_wall_ms = 3_600_000;
    let mut engine = Engine::new(config).expect("設定は正しい");
    storage.run(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::Ready {
            deleted_incomplete_segments: 2,
            deleted_superseded_segments: 0,
            expiry_candidate_partitions: 0,
            expiry_candidate_segments: 0,
            expiry_candidate_bytes: 0,
        }]
    );
    // 旧レイアウトではないが、形式に合わないファイルには触れない
    assert_eq!(
        storage.files.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![backup, other, old, plus, dot, current, notes]
    );
    let paths: Vec<&str> = engine
        .segments()
        .iter()
        .map(|segment| segment.path.as_str())
        .collect();
    assert_eq!(paths, vec![old, current]);
    assert_eq!(engine.segments()[0].num_rows, None);
    assert_eq!(engine.segments()[0].num_bytes, 5);

    // 同じパーティションで使用済みの連番 (不完全だった 000001 を含む) の続きから始まる。
    // 形式に合わないファイルの名前に含まれる数字 (000009) は、連番として数えない
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(1), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(storage.files.contains_key(
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000002.parquet"
    ));
}

/// 時刻の経過でローグループが書き出され、セグメントがローテーションされる。
#[test]
fn tick_flushes_row_group_and_rotates_segment() {
    let mut config = EngineConfig::new();
    config.row_group_interval_ms = 1_000;
    config.segment_interval_ms = 5_000;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");

    let tick = |engine: &mut Engine, now_ms| {
        engine
            .handle_event(Event::Tick { now_ms })
            .expect("時刻の通知は受け付けられる");
    };
    tick(&mut engine, 10_000);
    engine.append(table, &batch(4), 10_000).expect("追加できる");

    // 間隔に 1 ミリ秒足りない時点では書き出されない
    tick(&mut engine, 10_999);
    assert_eq!(engine.poll_action(), None);
    tick(&mut engine, 11_000);
    storage.run(&mut engine);
    let incomplete = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet.tmp";
    let flushed = storage.files[incomplete].len();
    assert!(flushed > 4, "ローグループが書き出されていない");
    assert_eq!(engine.poll_notification(), None);

    // バッファが空の間は、時間が経っても書き出しは起きない
    tick(&mut engine, 14_999);
    assert_eq!(engine.poll_action(), None);

    // セグメントを開いてから 5 秒でローテーションされ、コミットなしで公開される
    engine.append(table, &batch(2), 14_999).expect("追加できる");
    tick(&mut engine, 15_000);
    storage.run(&mut engine);
    let sealed = notifications(&mut engine);
    assert!(
        matches!(&sealed[..], [Notification::SegmentSealed { segment }] if segment.num_rows == Some(6)),
        "ローテーションで公開されていない: {sealed:?}"
    );
    assert!(
        storage.files["tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet"]
            .len()
            > flushed
    );

    // 次の追加は新しいセグメントに入る
    engine.append(table, &batch(1), 15_000).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(
        storage
            .files
            .contains_key("tables/clock/partition_ms=3600000/partition_start_ms=0/000001.parquet")
    );
}

/// セグメントが最大サイズに達すると、コミットなしで確定して次のセグメントへ移る。
#[test]
fn full_segment_is_rotated() {
    let mut config = EngineConfig::new();
    config.row_group_target_bytes = 1;
    config.segment_max_bytes = 1;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");

    engine.append(table, &batch(3), 0).expect("追加できる");
    storage.run(&mut engine);
    engine.append(table, &batch(3), 0).expect("追加できる");
    storage.run(&mut engine);

    let sealed: Vec<u64> = notifications(&mut engine)
        .into_iter()
        .map(|notification| match notification {
            Notification::SegmentSealed { segment } => segment.sequence,
            other => panic!("想定していない通知: {other:?}"),
        })
        .collect();
    assert_eq!(sealed, vec![0, 1]);
}

/// 完了していない書き込みが上限を超えている間は追加が拒否され、完了すれば再び追加できる。
#[test]
fn backpressure_rejects_append_until_writes_complete() {
    let mut config = EngineConfig::new();
    config.row_group_target_bytes = 1;
    config.max_pending_io_bytes = 16;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");

    // 最初の追加でローグループの書き込みが依頼され、完了待ちのバイト数が上限を超える
    engine.append(table, &batch(100), 0).expect("追加できる");
    let pending_bytes = engine.pending_io_bytes();
    assert!(pending_bytes > 16);
    assert_eq!(
        engine.append(table, &batch(1), 0),
        Err(Error::Backpressure {
            pending_bytes,
            limit: 16,
        })
    );

    storage.run(&mut engine);
    assert_eq!(engine.pending_io_bytes(), 0);
    engine
        .append(table, &batch(1), 0)
        .expect("完了後は追加できる");
}

/// 同じ操作の結果を 2 度通知すると拒否され、状態は変化しない。
#[test]
fn duplicate_completion_is_rejected() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(1), 0).expect("追加できる");
    let commit = engine.commit().expect("コミットできる");

    let create = complete_next(&mut engine, &mut storage);
    let operation = create.operation();
    assert_eq!(
        engine.handle_event(Event::IoCompleted { operation }),
        Err(Error::UnknownOperation { operation })
    );
    assert_eq!(
        engine.handle_event(Event::IoFailed { operation }),
        Err(Error::UnknownOperation { operation })
    );

    // 拒否された通知の影響を受けず、コミットは最後まで進む
    storage.run(&mut engine);
    let after = notifications(&mut engine);
    assert_eq!(
        after.last(),
        Some(&Notification::CommitCompleted { commit })
    );
}

/// コミットの ID は依頼のたびに異なり、公開すべきものがなければただちに完了する。
#[test]
fn empty_commit_completes_immediately() {
    let (mut engine, _) = ready_engine(EngineConfig::new());
    let first = engine.commit().expect("コミットできる");
    let second = engine.commit().expect("コミットできる");
    assert_eq!(first, CommitId::new(0));
    assert_eq!(second, CommitId::new(1));
    assert_eq!(
        notifications(&mut engine),
        vec![
            Notification::CommitCompleted { commit: first },
            Notification::CommitCompleted { commit: second },
        ]
    );
    assert_eq!(engine.poll_action(), None);
}

/// 行のない追加と拒否された追加はセグメントを開かず、連番も進めない。
#[test]
fn rowless_append_does_not_open_segment() {
    let mut config = EngineConfig::new();
    config.segment_interval_ms = 5_000;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");

    let tick = |engine: &mut Engine, now_ms| {
        engine
            .handle_event(Event::Tick { now_ms })
            .expect("時刻の通知は受け付けられる");
    };
    tick(&mut engine, 10_000);
    engine
        .append(table, &batch(0), 10_000)
        .expect("行のない追加は受け付けられる");
    let wrong = ColumnBatch::new(vec![Column::int32(vec![1])]).expect("バッチは正しい");
    assert!(matches!(
        engine.append(table, &wrong, 10_000),
        Err(Error::Parquet { .. })
    ));

    // セグメントを開いていないため、コミットで捨てるものも待つものもない
    let commit = engine.commit().expect("コミットできる");
    assert_eq!(engine.poll_action(), None);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CommitCompleted { commit }]
    );

    // ローテーションの間隔は最初の行を取り込んだ時刻から数える。
    // 行のない追加の時刻 (10 秒) から数えると、15.001 秒の時点でローテーションされてしまう
    tick(&mut engine, 15_000);
    engine.append(table, &batch(1), 15_000).expect("追加できる");
    tick(&mut engine, 15_001);
    assert_eq!(engine.poll_action(), None);
    tick(&mut engine, 19_999);
    assert_eq!(engine.poll_action(), None);

    // 最初の行から 5 秒でローテーションされる。連番は消費されておらず、0 から始まる
    tick(&mut engine, 20_000);
    storage.run(&mut engine);
    assert_eq!(
        storage.files.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet"]
    );
}

/// 連番を使い切ったテーブルは新しいセグメントを開かず、確定済みのセグメントを上書きしない。
#[test]
fn exhausted_sequence_rejects_append_without_overwriting() {
    let mut storage = MemoryStorage::new();
    // u64 の最大値と、その 1 つ手前を連番に持つ確定済みのセグメント
    let last =
        "tables/clock/partition_ms=3600000/partition_start_ms=0/18446744073709551615.parquet";
    let second_to_last =
        "tables/audio/partition_ms=3600000/partition_start_ms=0/18446744073709551614.parquet";
    storage.files.insert(last.to_string(), b"sealed".to_vec());
    storage
        .files
        .insert(second_to_last.to_string(), b"sealed".to_vec());

    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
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

    // 最大の連番が使用済みのテーブルは、続きの連番がないため最初の追加から拒否される
    let clock = engine.create_table("clock", schema()).expect("作成できる");
    assert_eq!(
        engine.append(clock, &batch(1), 0),
        Err(Error::SequenceExhausted { table: clock })
    );

    // 1 つ手前まで使用済みのテーブルは、最大の連番のセグメントを 1 つだけ開ける
    let audio = engine.create_table("audio", schema()).expect("作成できる");
    engine.append(audio, &batch(1), 0).expect("追加できる");
    let commit = engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(notifications(&mut engine).contains(&Notification::CommitCompleted { commit }));
    assert_eq!(
        engine.append(audio, &batch(1), 0),
        Err(Error::SequenceExhausted { table: audio })
    );

    // 連番を巻き戻して確定済みのセグメントを上書きしていない
    assert_eq!(storage.files[last], b"sealed");
    assert_eq!(storage.files[second_to_last], b"sealed");
    assert_eq!(
        storage.files.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![
            "tables/audio/partition_ms=3600000/partition_start_ms=0/18446744073709551614.parquet",
            "tables/audio/partition_ms=3600000/partition_start_ms=0/18446744073709551615.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/18446744073709551615.parquet",
        ]
    );

    // 連番を使い切っていないテーブルには影響しない
    let video = engine.create_table("video", schema()).expect("作成できる");
    engine.append(video, &batch(1), 0).expect("追加できる");
}

/// 起動時に、まとめたセグメントに置き換え済みのセグメントを削除する。
///
/// 範囲つきの名前のセグメントがあれば、同じテーブルの同じパーティションで、その範囲に含まれる
/// セグメントは置き換え済みである。まとめた後、元のセグメントを削除し終える前に終了した
/// 場合に、この状態になる。
#[test]
fn recovery_deletes_segments_superseded_by_a_compacted_segment() {
    let mut storage = MemoryStorage::new();
    for path in [
        // 000000 と 000001 は、まとめたセグメントに置き換え済みである。000002 は範囲の外にある
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000-000001.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000002.parquet",
        // 書きかけの、まとめたセグメント。不完全なセグメントとして削除する
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000007-000009.parquet.tmp",
        // 別のパーティションの同じ連番は、置き換えの対象ではない
        "tables/clock/partition_ms=3600000/partition_start_ms=0/000001.parquet",
        // まとめたセグメントを、さらにまとめた場合。内側のセグメントはどれも置き換え済みである
        "tables/audio/partition_ms=3600000/partition_start_ms=0/000000-000009.parquet",
        "tables/audio/partition_ms=3600000/partition_start_ms=0/000002-000004.parquet",
        "tables/audio/partition_ms=3600000/partition_start_ms=0/000003.parquet",
        "tables/audio/partition_ms=3600000/partition_start_ms=0/000010.parquet",
        // 範囲の一部だけが重なるセグメントは、このエンジンは作らない。どちらも残す
        "tables/video/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet",
        "tables/video/partition_ms=3600000/partition_start_ms=0/000002-000004.parquet",
        // 範囲として正しくない名前は、セグメントとして扱わない
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000005-000005.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000009-000003.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001-.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/-000001.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001-000002-000003.parquet",
    ] {
        storage.files.insert(path.to_string(), b"dummy".to_vec());
    }

    // 起動した実時刻を 1 時間にすると、アクティブパーティションは 3600000 になる
    let mut config = EngineConfig::new();
    config.initial_wall_ms = 3_600_000;
    let mut engine = Engine::new(config).expect("設定は正しい");
    storage.run(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::Ready {
            deleted_incomplete_segments: 1,
            deleted_superseded_segments: 4,
            expiry_candidate_partitions: 0,
            expiry_candidate_segments: 0,
            expiry_candidate_bytes: 0,
        }]
    );
    assert_eq!(
        storage.files.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![
            "tables/audio/partition_ms=3600000/partition_start_ms=0/000000-000009.parquet",
            "tables/audio/partition_ms=3600000/partition_start_ms=0/000010.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000001.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/-000001.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000-000001.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001-.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001-000002-000003.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000002.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000005-000005.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000009-000003.parquet",
            "tables/video/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet",
            "tables/video/partition_ms=3600000/partition_start_ms=0/000002-000004.parquet",
        ]
    );

    // 一覧には、残したセグメントだけが、連番の範囲とともに入る
    let listed: Vec<(&str, u64, u64)> = engine
        .segments()
        .iter()
        .map(|segment| {
            (
                segment.path.as_str(),
                segment.sequence,
                segment.last_sequence,
            )
        })
        .collect();
    assert_eq!(
        listed,
        vec![
            (
                "tables/audio/partition_ms=3600000/partition_start_ms=0/000000-000009.parquet",
                0,
                9
            ),
            (
                "tables/audio/partition_ms=3600000/partition_start_ms=0/000010.parquet",
                10,
                10
            ),
            (
                "tables/clock/partition_ms=3600000/partition_start_ms=0/000001.parquet",
                1,
                1
            ),
            (
                "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000-000001.parquet",
                0,
                1
            ),
            (
                "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000002.parquet",
                2,
                2
            ),
            (
                "tables/video/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet",
                0,
                2
            ),
            (
                "tables/video/partition_ms=3600000/partition_start_ms=0/000002-000004.parquet",
                2,
                4
            ),
        ]
    );

    // 連番は、書きかけだったまとめたセグメントの範囲の最後 (000009) の続きから始まる
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(1), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);
    assert!(storage.files.contains_key(
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000010.parquet"
    ));
}

/// 復旧で置き換え済みのセグメントを残すエンジンは、入力のファイルも一覧に残す。
///
/// Iceberg のカタログは、保持している過去のスナップショットから、まとめる前のファイルを
/// 参照する。復旧で削除すると、参照先が消えて過去のスナップショットを読めなくなる。
#[test]
fn recovery_keeps_superseded_segments_when_configured() {
    let mut storage = MemoryStorage::new();
    for path in [
        // 000000 と 000001 は、まとめたセグメントに置き換え済みである
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001.parquet",
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000-000001.parquet",
    ] {
        storage.files.insert(path.to_string(), b"dummy".to_vec());
    }

    // 起動した実時刻を 1 時間にすると、アクティブパーティションは 3600000 になる
    let mut config = EngineConfig::new();
    config.initial_wall_ms = 3_600_000;
    let mut engine = Engine::new_keeping_superseded_segments(config).expect("設定は正しい");
    storage.run(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::Ready {
            deleted_incomplete_segments: 0,
            // 置き換え済みでも削除しない
            deleted_superseded_segments: 0,
            expiry_candidate_partitions: 0,
            expiry_candidate_segments: 0,
            expiry_candidate_bytes: 0,
        }]
    );
    // 削除を依頼しないため、入力のファイルも残る
    assert!(storage.files.contains_key(
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000.parquet"
    ));
    assert!(storage.files.contains_key(
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001.parquet"
    ));

    // 入力を含む 3 つのセグメントが、そのまま一覧に入る
    let mut paths: Vec<&str> = engine
        .segments()
        .iter()
        .map(|segment| segment.path.as_str())
        .collect();
    paths.sort_unstable();
    assert_eq!(
        paths,
        vec![
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000-000001.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000001.parquet",
        ]
    );
}

/// 同じ操作列を、行の追加だけを [`Engine::append`] と [`Engine::append_owned`] で
/// 切り替えて実行し、依頼された操作と通知を集める。
///
/// 追加のたびにローグループを書き出す設定にして、作成・書き込み・同期・名前の変更まで
/// 含めた状態遷移を比較できるようにする。
fn run_append_scenario(owned: bool) -> (Vec<Action>, Vec<Notification>) {
    /// 依頼された I/O をすべて実行し、操作を記録する。
    fn run_io(engine: &mut Engine, storage: &mut MemoryStorage, actions: &mut Vec<Action>) {
        while let Some(action) = engine.poll_action() {
            actions.push(action.clone());
            let event = storage.execute(action);
            engine
                .handle_event(event)
                .expect("依頼した操作の結果は受け付けられる");
        }
    }

    let mut config = EngineConfig::new();
    config.row_group_target_bytes = 1;
    let mut engine = Engine::new(config).expect("設定は正しい");
    let mut storage = MemoryStorage::new();
    let mut actions = Vec::new();
    let mut recorded = Vec::new();

    run_io(&mut engine, &mut storage, &mut actions);
    recorded.extend(notifications(&mut engine));
    assert_eq!(
        recorded,
        vec![Notification::Ready {
            deleted_incomplete_segments: 0,
            deleted_superseded_segments: 0,
            expiry_candidate_partitions: 0,
            expiry_candidate_segments: 0,
            expiry_candidate_bytes: 0,
        }],
        "復旧が完了していない"
    );

    let table = engine.create_table("clock", schema()).expect("作成できる");
    // 行のない追加も含め、追加のたびに I/O を完了させる
    let batches = [batch(3), batch(0), batch(2), batch(5)];
    for row_batch in batches {
        if owned {
            engine
                .append_owned(table, row_batch, 0)
                .expect("所有版で追加できる");
        } else {
            engine
                .append(table, &row_batch, 0)
                .expect("借用版で追加できる");
        }
        run_io(&mut engine, &mut storage, &mut actions);
        recorded.extend(notifications(&mut engine));
    }

    engine.commit().expect("コミットできる");
    run_io(&mut engine, &mut storage, &mut actions);
    recorded.extend(notifications(&mut engine));
    (actions, recorded)
}

/// 同じ操作列を借用版と所有版で実行し、依頼する操作と通知が完全に一致することを確かめる。
///
/// 操作には書き込むバイト列が含まれるため、セグメントの出力が一致することも確かめられる。
#[test]
fn append_owned_matches_append_in_actions_and_notifications() {
    let (borrowed_actions, borrowed_notifications) = run_append_scenario(false);
    let (owned_actions, owned_notifications) = run_append_scenario(true);
    assert_eq!(owned_actions, borrowed_actions, "依頼する操作が一致しない");
    assert_eq!(
        owned_notifications, borrowed_notifications,
        "通知が一致しない"
    );

    // どちらの経路でも、実際にセグメントを書き出して公開していることを確かめる
    assert!(
        borrowed_actions
            .iter()
            .any(|action| matches!(action, Action::Write { .. })),
        "書き込みが依頼されていない"
    );
    assert!(
        borrowed_actions
            .iter()
            .any(|action| matches!(action, Action::Rename { .. })),
        "セグメントが公開されていない"
    );
}

#[test]
fn zero_partition_ms_is_rejected() {
    let mut config = EngineConfig::new();
    config.partition_ms = 0;
    let error = Engine::new(config).expect_err("0 幅の partition_ms は拒否する");
    assert_eq!(error, Error::InvalidPartitionMs);
}

#[test]
fn retention_shorter_than_partition_is_rejected() {
    let mut config = EngineConfig::new();
    let partition_ms = config.partition_ms;
    config.retention = Retention {
        max_age_ms: Some(partition_ms - 1),
        ..Retention::default()
    };
    let error = Engine::new(config).expect_err("パーティションの幅より短い保持期間は拒否する");
    assert_eq!(
        error,
        Error::RetentionShorterThanPartition {
            max_age_ms: partition_ms - 1,
            partition_ms,
        }
    );
}

#[test]
fn reserved_column_names_are_rejected() {
    let (mut engine, _storage) = ready_engine(EngineConfig::new());
    for name in ["partition_ms", "partition_start_ms", "PARTITION_START_MS"] {
        let schema =
            Schema::new(vec![Field::new(name, DataType::Int64)]).expect("スキーマは正しい");
        let error = engine
            .create_table("reserved", schema)
            .expect_err("予約カラム名は拒否する");
        assert_eq!(
            error,
            Error::ReservedColumnName {
                name: name.to_string()
            }
        );
    }
}
/// 同期に失敗したセグメントは公開されずに破棄され、コミットは失敗する。
#[test]
fn sync_failure_discards_segment_and_fails_commit() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(10), 0).expect("追加できる");
    let commit = engine.commit().expect("コミットできる");

    let create = complete_next(&mut engine, &mut storage);
    assert!(matches!(create, Action::Create { .. }));
    let write = complete_next(&mut engine, &mut storage);
    assert!(matches!(write, Action::Write { .. }));
    let sync = fail_next(&mut engine);
    assert!(matches!(sync, Action::Sync { .. }));

    let incomplete = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet.tmp";
    assert_eq!(
        notifications(&mut engine),
        vec![
            Notification::SegmentFailed {
                table,
                path: incomplete.to_string(),
                lost_rows: 10,
            },
            Notification::CommitFailed { commit },
        ]
    );
    // 同期に失敗したファイルは削除される
    let delete = complete_next(&mut engine, &mut storage);
    assert!(matches!(&delete, Action::Delete { path, .. } if path == incomplete));
    assert_eq!(engine.poll_action(), None);
    assert!(storage.files.is_empty());
}

/// 名前の変更に失敗したセグメントは公開されずに破棄され、コミットは失敗する。
#[test]
fn rename_failure_discards_segment_and_fails_commit() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(10), 0).expect("追加できる");
    let commit = engine.commit().expect("コミットできる");

    let create = complete_next(&mut engine, &mut storage);
    assert!(matches!(create, Action::Create { .. }));
    let write = complete_next(&mut engine, &mut storage);
    assert!(matches!(write, Action::Write { .. }));
    let sync = complete_next(&mut engine, &mut storage);
    assert!(matches!(sync, Action::Sync { .. }));
    let rename = fail_next(&mut engine);
    assert!(matches!(rename, Action::Rename { .. }));

    let incomplete = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet.tmp";
    assert_eq!(
        notifications(&mut engine),
        vec![
            Notification::SegmentFailed {
                table,
                path: incomplete.to_string(),
                lost_rows: 10,
            },
            Notification::CommitFailed { commit },
        ]
    );
    // 名前の変更に失敗したファイルは削除される
    let delete = complete_next(&mut engine, &mut storage);
    assert!(matches!(&delete, Action::Delete { path, .. } if path == incomplete));
    assert_eq!(engine.poll_action(), None);
    assert!(storage.files.is_empty());
}

/// 列挙に同じパスが 2 回現れても、確定済みの一覧には 1 つだけ残す。
#[test]
fn recovery_dedupes_repeated_paths_when_keeping_superseded_segments() {
    let mut config = EngineConfig::new();
    config.initial_wall_ms = 3_600_000;
    let mut engine = Engine::new_keeping_superseded_segments(config).expect("設定は正しい");
    let action = engine.poll_action().expect("列挙が依頼される");
    let path =
        "tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000.parquet".to_string();
    engine
        .handle_event(Event::Listed {
            operation: action.operation(),
            entries: vec![
                FileEntry {
                    path: path.clone(),
                    size: 10,
                },
                FileEntry { path, size: 10 },
            ],
        })
        .expect("結果は受け付けられる");

    let paths: Vec<&str> = engine
        .segments()
        .iter()
        .map(|segment| segment.path.as_str())
        .collect();
    assert_eq!(
        paths,
        ["tables/clock/partition_ms=3600000/partition_start_ms=3600000/000000.parquet"]
    );
}

/// データファイルには、ユーザーのカラムの後ろにパーティションの開始時刻のカラムが入る。
#[test]
fn segments_include_the_partition_start_column() {
    let mut config = EngineConfig::new();
    config.initial_wall_ms = 7_200_000;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");
    engine.append(table, &batch(2), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(&mut engine);

    let path = "tables/clock/partition_ms=3600000/partition_start_ms=7200000/000000.parquet";
    let bytes = storage.files.get(path).expect("ファイルがある");
    let reader = ParquetReader::new(bytes).expect("読める");
    let schema = reader.schema();
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.fields()[0].name(), "value");
    assert_eq!(schema.fields()[1].name(), "_ake_partition_start");
    assert_eq!(schema.fields()[1].data_type(), DataType::Timestamp);

    // パーティションの開始時刻が、すべての行に書かれている
    let batch = reader.read_row_group(0, 1024).expect("読める");
    let Values::Timestamp(values) = batch.columns()[1].values() else {
        panic!("パーティションのカラムが TIMESTAMP ではない");
    };
    assert_eq!(values, &[7_200_000_000, 7_200_000_000]);
}
