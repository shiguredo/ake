//! `engine::compaction` モジュールの状態遷移とエラーパスを検証する単体テスト。
//!
//! まとめた後も行が失われず、重複もしないことは、Property-Based Testing で確かめている。

use ake::action::Action;
use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::error::Error;
use ake::event::Event;
use ake::id::{OperationId, TableId};
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch, Values};
use ake::parquet::reader::ParquetReader;
use ake::parquet::schema::{DataType, Field, Schema};
use std::collections::{BTreeMap, BTreeSet};

use super::memory_storage::MemoryStorage;
use super::{batch, complete_next, fail_next, notifications, ready_engine, schema};

/// テーブルに行を追加してコミットし、確定済みのセグメントを 1 つ作る。
fn seal_one(engine: &mut Engine, storage: &mut MemoryStorage, table: TableId, rows: i64) {
    engine.append(table, &batch(rows), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    storage.run(engine);
    notifications(engine);
}

/// I/O を失敗させた後に、依頼済みの残りの操作を処理する。
///
/// 作成に失敗したファイルへの書き込みのように、対象のファイルがない操作は、実際の
/// ストレージと同じく失敗として通知する。それ以外は実行して成功を通知する。
fn run_after_failure(engine: &mut Engine, storage: &mut MemoryStorage) {
    while let Some(action) = engine.poll_action() {
        let missing = match &action {
            Action::Write { path, .. } | Action::Sync { path, .. } => {
                !storage.files.contains_key(path)
            }
            Action::Rename { from, .. } => !storage.files.contains_key(from),
            _ => false,
        };
        let event = if missing {
            Event::IoFailed {
                operation: action.operation(),
            }
        } else {
            storage.execute(action)
        };
        engine.handle_event(event).expect("結果は受け付けられる");
    }
}

/// 確定済みのセグメントの一覧を、パスの並びにする。
fn sealed_paths(engine: &Engine) -> Vec<&str> {
    engine
        .segments()
        .iter()
        .map(|segment| segment.path.as_str())
        .collect()
}

/// ストレージにあるファイルの `value` のカラムを、すべてのローグループについて読む。
fn read_values(storage: &MemoryStorage, path: &str) -> Vec<i64> {
    let bytes = storage.files.get(path).expect("ファイルがある");
    let reader = ParquetReader::new(bytes).expect("読める");
    let mut values = Vec::new();
    for index in 0..reader.num_row_groups() {
        let batch = reader.read_row_group(index, 1024).expect("読める");
        let Values::Int64(column) = batch.columns()[0].values() else {
            panic!("value のカラムが INT64 ではない");
        };
        values.extend(column);
    }
    values
}

/// 確定済みのセグメントを 3 つ持つエンジンを作る。行数は順に 1、2、3 である。
fn engine_with_three_segments() -> (Engine, MemoryStorage) {
    let (engine, storage, _) = engine_with_three_segments_and_table();
    (engine, storage)
}

/// 3 つのセグメントを持つエンジンと、そのテーブル ID を返す。
fn engine_with_three_segments_and_table() -> (Engine, MemoryStorage, TableId) {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    for rows in 1..=3 {
        seal_one(&mut engine, &mut storage, table, rows);
    }
    (engine, storage, table)
}

/// コンパクションは、元のセグメントを順に読み、書き直したセグメントを公開してから、
/// 元のセグメントの削除を依頼する。
#[test]
fn compaction_publishes_merged_segment_before_deleting_inputs() {
    let (mut engine, mut storage) = engine_with_three_segments();
    let inputs = engine.segments().to_vec();
    let merged = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet";
    let incomplete =
        "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet.tmp";

    assert!(!engine.is_compacting());
    assert_eq!(engine.compact(), Ok(true));
    assert!(engine.is_compacting());
    // 進行中は、もう 1 つ始めることはない
    assert_eq!(engine.compact(), Ok(false));

    // 元のセグメントを、連番の順に 1 つずつ読む
    for input in &inputs {
        let action = complete_next(&mut engine, &mut storage);
        assert!(matches!(&action, Action::Read { path, .. } if *path == input.path));
    }
    // すべて読み終えてから、書き直したセグメントを書き、同期し、名前を変えて公開する
    let action = complete_next(&mut engine, &mut storage);
    assert!(matches!(&action, Action::Create { path, .. } if path == incomplete));
    let action = complete_next(&mut engine, &mut storage);
    assert!(matches!(&action, Action::Write { path, offset: 0, .. } if path == incomplete));
    let action = complete_next(&mut engine, &mut storage);
    assert!(matches!(&action, Action::Sync { path, .. } if path == incomplete));
    // 公開するまでは、一覧も通知も変わらない
    assert_eq!(engine.segments(), inputs);
    assert!(notifications(&mut engine).is_empty());

    let action = complete_next(&mut engine, &mut storage);
    assert!(
        matches!(&action, Action::Rename { from, to, .. } if from == incomplete && to == merged)
    );

    // 公開した時点で、一覧は書き直したセグメントに入れ替わる。元のファイルは、まだ残っている
    assert!(!engine.is_compacting());
    let segment = engine.segments()[0].clone();
    assert_eq!(sealed_paths(&engine), [merged]);
    assert_eq!((segment.sequence, segment.last_sequence), (0, 2));
    assert_eq!(segment.num_rows, Some(6));
    assert_eq!(
        segment.num_bytes,
        storage.files.get(merged).expect("公開されている").len() as u64
    );
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CompactionCompleted {
            segment,
            replaced: inputs.clone()
        }]
    );
    for input in &inputs {
        assert!(storage.files.contains_key(&input.path));
    }

    // 最後に、元のセグメントの削除を依頼する
    for input in &inputs {
        let action = complete_next(&mut engine, &mut storage);
        assert!(matches!(&action, Action::Delete { path, .. } if *path == input.path));
    }
    assert!(engine.poll_action().is_none());
    assert_eq!(
        storage.files.keys().map(String::as_str).collect::<Vec<_>>(),
        [merged]
    );
    // 行は、元のセグメントの順に、すべて残っている
    assert_eq!(read_values(&storage, merged), [0, 0, 1, 0, 1, 2]);

    // まとめられるセグメントがなくなった
    assert_eq!(engine.compact(), Ok(false));
    assert_eq!(engine.pending_io_bytes(), 0);
}

/// まとめたセグメントは、その後のセグメントと、さらにまとめられる。
#[test]
fn compacted_segment_is_merged_again_with_later_segments() {
    let (mut engine, mut storage) = engine_with_three_segments();
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    notifications(&mut engine);

    let table = TableId::new(0);
    seal_one(&mut engine, &mut storage, table, 1);
    assert_eq!(
        sealed_paths(&engine),
        [
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000003.parquet",
        ]
    );
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    let merged = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000003.parquet";
    assert_eq!(sealed_paths(&engine), [merged]);
    assert_eq!(
        storage.files.keys().map(String::as_str).collect::<Vec<_>>(),
        [merged]
    );
    assert_eq!(read_values(&storage, merged), [0, 0, 1, 0, 1, 2, 0]);
}

/// まとめる対象は、同じテーブルの同じパーティションで、連番が隣り合う、小さなセグメントだけである。
#[test]
fn compaction_needs_adjacent_small_segments_of_the_same_table() {
    // 復旧が完了するまでは受け付けない
    let mut recovering = Engine::new(EngineConfig::new()).expect("設定は正しい");
    assert_eq!(recovering.compact(), Err(Error::NotReady));

    // セグメントが 1 つでは、まとめるものがない。別のテーブルのセグメントとはまとめない
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let clock = engine.create_table("clock", schema()).expect("作成できる");
    let audio = engine.create_table("audio", schema()).expect("作成できる");
    assert_eq!(engine.compact(), Ok(false));
    seal_one(&mut engine, &mut storage, clock, 1);
    seal_one(&mut engine, &mut storage, audio, 1);
    assert_eq!(engine.compact(), Ok(false));

    // 連番が飛んでいるセグメントは、まとめない。間の連番は、破棄されたセグメントが使った
    engine.append(clock, &batch(1), 0).expect("追加できる");
    engine.commit().expect("コミットできる");
    fail_next(&mut engine);
    run_after_failure(&mut engine, &mut storage);
    notifications(&mut engine);
    seal_one(&mut engine, &mut storage, clock, 1);
    assert_eq!(
        sealed_paths(&engine),
        [
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet",
            "tables/audio/partition_ms=3600000/partition_start_ms=0/000000.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000002.parquet",
        ]
    );
    assert_eq!(engine.compact(), Ok(false));

    // 続きの連番のセグメントができれば、隣り合う 2 つをまとめる
    seal_one(&mut engine, &mut storage, clock, 1);
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        [
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet",
            "tables/audio/partition_ms=3600000/partition_start_ms=0/000000.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000002-000003.parquet",
        ]
    );

    // セグメントの最大サイズ以上のセグメントは、まとめる対象にしない
    let mut config = EngineConfig::new();
    config.segment_max_bytes = 1;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");
    seal_one(&mut engine, &mut storage, table, 1);
    seal_one(&mut engine, &mut storage, table, 1);
    assert_eq!(engine.compact(), Ok(false));
}

/// まとめた後の大きさが、セグメントの最大サイズを超えないように選ぶ。
#[test]
fn compaction_stops_adding_inputs_at_the_segment_size_limit() {
    let (engine, mut storage) = engine_with_three_segments();
    let sizes: Vec<u64> = engine.segments().iter().map(|s| s.num_bytes).collect();
    drop(engine);

    // 最初の 2 つは収まるが、3 つ目を足すと超える大きさを上限にする
    let mut config = EngineConfig::new();
    config.segment_max_bytes = sizes[0] + sizes[1] + sizes[2] - 1;
    let mut engine = Engine::new(config).expect("設定は正しい");
    storage.run(&mut engine);
    notifications(&mut engine);
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        [
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000001.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000002.parquet",
        ]
    );
}

/// どの段階の I/O が失敗しても、コンパクションを中止するだけで、元のセグメントは残る。
#[test]
fn io_failure_aborts_compaction_and_keeps_inputs() {
    // 失敗させる操作の位置。0 から 2 は読み込み、3 は作成、4 は書き込み、5 は同期、
    // 6 は名前の変更である
    for failing in 0..=6 {
        let (mut engine, mut storage) = engine_with_three_segments();
        let inputs = engine.segments().to_vec();
        assert_eq!(engine.compact(), Ok(true));
        for _ in 0..failing {
            complete_next(&mut engine, &mut storage);
        }
        fail_next(&mut engine);
        assert!(!engine.is_compacting(), "失敗させた操作: {failing}");
        assert_eq!(
            notifications(&mut engine),
            vec![Notification::CompactionFailed { skipped: None }],
            "失敗させた操作: {failing}"
        );
        // 残りの操作 (依頼済みの書き込みと、書きかけのファイルの削除) を処理する
        run_after_failure(&mut engine, &mut storage);
        assert!(notifications(&mut engine).is_empty());
        assert_eq!(engine.segments(), inputs, "失敗させた操作: {failing}");
        assert_eq!(
            storage.files.keys().collect::<Vec<_>>(),
            inputs.iter().map(|input| &input.path).collect::<Vec<_>>(),
            "失敗させた操作: {failing}"
        );
        assert_eq!(engine.pending_io_bytes(), 0);

        // 中止した後は、やり直せる
        assert_eq!(engine.compact(), Ok(true));
        storage.run(&mut engine);
        assert_eq!(
            sealed_paths(&engine),
            ["tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet"]
        );
    }
}

/// 読めないセグメントは対象から外し、その手前までをまとめる。
#[test]
fn unreadable_segment_is_skipped() {
    let mut storage = MemoryStorage::new();
    {
        let (mut engine, mut written) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        for _ in 0..5 {
            seal_one(&mut engine, &mut written, table, 1);
        }
        storage.files = written.files;
    }
    // 4 つ目のセグメントを、Parquet ではないバイト列にする
    let broken = "tables/clock/partition_ms=3600000/partition_start_ms=0/000003.parquet";
    storage.files.insert(broken.to_string(), b"broken".to_vec());

    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    notifications(&mut engine);

    // 読めないセグメントの手前の 3 つをまとめる
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    let merged = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet";
    assert!(matches!(
        notifications(&mut engine).as_slice(),
        [Notification::CompactionCompleted { segment, replaced }]
            if segment.path == merged && replaced.len() == 3
    ));

    // 読めないセグメントは対象から外れ、その前後をまたいでまとめることもない
    assert_eq!(engine.compact(), Ok(false));
    assert_eq!(
        sealed_paths(&engine),
        [
            merged,
            broken,
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000004.parquet"
        ]
    );
    assert_eq!(
        storage.files.get(broken).map(Vec::as_slice),
        Some(&b"broken"[..])
    );
}

/// Footer は読めるが、Data Page が壊れているセグメントでは、全体を中止する。
#[test]
fn corrupted_data_page_aborts_compaction() {
    let mut storage = MemoryStorage::new();
    {
        let (mut engine, mut written) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        for _ in 0..5 {
            seal_one(&mut engine, &mut written, table, 1);
        }
        storage.files = written.files;
    }
    let broken = "tables/clock/partition_ms=3600000/partition_start_ms=0/000003.parquet";
    let bytes = storage.files.get_mut(broken).expect("壊すファイルがある");
    // Footer と末尾の Magic Bytes は残し、Data Page の先頭付近だけを壊す
    bytes[8] ^= 0xFF;

    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    notifications(&mut engine);
    let inputs = engine.segments().to_vec();

    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    assert!(!engine.is_compacting());
    assert_eq!(engine.segments(), inputs);
    assert!(matches!(
        notifications(&mut engine).as_slice(),
        [Notification::CompactionFailed { skipped: Some(path) }]
            if path == broken
    ));
    assert_eq!(
        storage.files.keys().collect::<Vec<_>>(),
        inputs.iter().map(|input| &input.path).collect::<Vec<_>>()
    );
}

/// 先頭のセグメントが読めない場合は、何も書かずに中止し、次からはその後ろをまとめる。
#[test]
fn unreadable_first_segment_aborts_without_writing() {
    let mut storage = MemoryStorage::new();
    {
        let (mut engine, mut written) = ready_engine(EngineConfig::new());
        let table = engine.create_table("clock", schema()).expect("作成できる");
        for _ in 0..3 {
            seal_one(&mut engine, &mut written, table, 1);
        }
        storage.files = written.files;
    }
    let broken = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet";
    storage.files.insert(broken.to_string(), b"broken".to_vec());

    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    notifications(&mut engine);

    assert_eq!(engine.compact(), Ok(true));
    let action = complete_next(&mut engine, &mut storage);
    assert!(matches!(&action, Action::Read { path, .. } if path == broken));
    // 書きかけのファイルを作っていないため、削除も依頼しない。読めなかったセグメントは、
    // 対象から外したものとして通知される
    assert!(engine.poll_action().is_none());
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CompactionFailed {
            skipped: Some(broken.to_string())
        }]
    );

    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        [
            broken,
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000001-000002.parquet"
        ]
    );
}

/// スキーマの違うセグメントは、まとめない。同じスキーマのものどうしを、別々にまとめる。
#[test]
fn segments_with_different_schemas_are_merged_separately() {
    // 同じパーティションで開き直し、途中からスキーマを変える
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    seal_one(&mut engine, &mut storage, table, 1);
    seal_one(&mut engine, &mut storage, table, 2);
    drop(engine);

    let mut engine = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut engine);
    notifications(&mut engine);
    let wider = Schema::new(vec![
        Field::new("value", DataType::Int64),
        Field::nullable("label", DataType::String),
    ])
    .expect("スキーマは正しい");
    let table = engine.create_table("clock", wider).expect("作成できる");
    for _ in 0..2 {
        let batch = ColumnBatch::new(vec![
            Column::int64(vec![7]),
            Column::string(vec!["x".to_string()]),
        ])
        .expect("バッチは正しい");
        engine.append(table, &batch, 0).expect("追加できる");
        engine.commit().expect("コミットできる");
        storage.run(&mut engine);
    }
    notifications(&mut engine);

    // 最初の 2 つをまとめ、スキーマの違う 3 つ目の手前で止まる
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        [
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000001.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000002.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000003.parquet",
        ]
    );
    notifications(&mut engine);

    // 次は、スキーマの合わない組み合わせを選び直さず、残りの同じスキーマの 2 つをまとめる
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        [
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000001.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000002-000003.parquet",
        ]
    );
    // まとめた出力と、スキーマの違う出力が隣り合うようになったため、1 回だけ試して組を記録する
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    notifications(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        [
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000001.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000002-000003.parquet",
        ]
    );
    // 記録済みの組は選ばないため、次の呼び出しは何もしない
    assert_eq!(engine.compact(), Ok(false));
    assert_eq!(
        read_values(
            &storage,
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000001.parquet"
        ),
        [0, 0, 1]
    );
    assert_eq!(
        read_values(
            &storage,
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000002-000003.parquet"
        ),
        [7, 7]
    );
}

/// 中止したコンパクションが依頼していた操作の結果が後から届いても、無視する。
#[test]
fn late_results_of_an_aborted_compaction_are_ignored() {
    let (mut engine, mut storage) = engine_with_three_segments();
    assert_eq!(engine.compact(), Ok(true));
    for _ in 0..3 {
        complete_next(&mut engine, &mut storage);
    }
    // ファイルの作成を失敗させる。書き込みは依頼済みのまま残る
    fail_next(&mut engine);
    assert_eq!(
        notifications(&mut engine),
        vec![Notification::CompactionFailed { skipped: None }]
    );
    let write = engine.poll_action().expect("書き込みが依頼済みである");
    assert!(matches!(write, Action::Write { .. }));
    assert!(engine.pending_io_bytes() > 0);

    // 次のコンパクションを始めた後で、前のコンパクションの書き込みの成功を通知する
    assert_eq!(engine.compact(), Ok(true));
    engine
        .handle_event(Event::IoCompleted {
            operation: write.operation(),
        })
        .expect("遅れて届いた結果は受け付けられる");
    assert_eq!(engine.pending_io_bytes(), 0);
    assert!(engine.is_compacting());

    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        ["tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet"]
    );
}

/// 読み込みの成功は、読んだ内容を伴う通知でなければならない。
#[test]
fn read_result_must_carry_the_file() {
    let (mut engine, _storage) = engine_with_three_segments();
    assert_eq!(engine.compact(), Ok(true));
    let read = engine.poll_action().expect("読み込みが依頼されている");
    let operation = read.operation();
    assert_eq!(
        engine.handle_event(Event::IoCompleted { operation }),
        Err(Error::UnexpectedEvent { operation })
    );
    // 拒否した通知は状態を変えないため、正しい形で通知し直せる
    assert!(engine.is_compacting());

    // 読み込み以外の操作や、依頼していない操作を、読み込みの結果として通知することはできない
    let unknown = OperationId::new(9999);
    assert_eq!(
        engine.handle_event(Event::ReadCompleted {
            operation: unknown,
            bytes: Vec::new()
        }),
        Err(Error::UnknownOperation { operation: unknown })
    );
    let (mut other, _storage) = ready_engine(EngineConfig::new());
    let table = other.create_table("clock", schema()).expect("作成できる");
    other.append(table, &batch(1), 0).expect("追加できる");
    other.commit().expect("コミットできる");
    let create = other.poll_action().expect("作成が依頼されている");
    assert_eq!(
        other.handle_event(Event::ReadCompleted {
            operation: create.operation(),
            bytes: Vec::new()
        }),
        Err(Error::UnexpectedEvent {
            operation: create.operation()
        })
    );
}

/// 設定した数のセグメントがたまると、時刻の通知でコンパクションが始まる。
#[test]
fn tick_starts_compaction_when_enough_segments_accumulate() {
    let mut config = EngineConfig::new();
    config.compaction_min_segments = 3;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");
    for _ in 0..2 {
        seal_one(&mut engine, &mut storage, table, 1);
    }
    engine
        .handle_event(Event::Tick { now_ms: 0 })
        .expect("時刻の通知は受け付けられる");
    assert!(!engine.is_compacting());
    // 自動で始める数に足りなくても、明示的には始められる数である
    seal_one(&mut engine, &mut storage, table, 1);
    engine
        .handle_event(Event::Tick { now_ms: 0 })
        .expect("時刻の通知は受け付けられる");
    assert!(engine.is_compacting());
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        ["tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet"]
    );

    // 既定では、時刻の通知でコンパクションを始めない
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let table = engine.create_table("clock", schema()).expect("作成できる");
    for _ in 0..3 {
        seal_one(&mut engine, &mut storage, table, 1);
    }
    engine
        .handle_event(Event::Tick { now_ms: 1 })
        .expect("時刻の通知は受け付けられる");
    assert!(!engine.is_compacting());
}

/// 自動のコンパクションは、他より極端に大きなセグメントを、小さなセグメントと一緒に
/// 書き直さない。明示的に呼んだ場合は、大きさの偏りに関係なくまとめる。
#[test]
fn automatic_compaction_does_not_rewrite_a_dominating_segment() {
    let mut config = EngineConfig::new();
    config.compaction_min_segments = 2;
    let (mut engine, mut storage) = ready_engine(config);
    let table = engine.create_table("clock", schema()).expect("作成できる");
    let tick = |engine: &mut Engine, storage: &mut MemoryStorage, now_ms: u64| {
        engine
            .handle_event(Event::Tick { now_ms })
            .expect("時刻の通知は受け付けられる");
        storage.run(engine);
        notifications(engine);
    };

    // 行数の多いセグメントの後ろに、小さなセグメントを 2 つ作る
    seal_one(&mut engine, &mut storage, table, 2000);
    seal_one(&mut engine, &mut storage, table, 1);
    seal_one(&mut engine, &mut storage, table, 1);
    let large = engine.segments()[0].num_bytes;
    let small = engine.segments()[1].num_bytes;
    assert!(
        large > small * 2,
        "大きさの差が足りない: {large} と {small}"
    );

    // 大きなセグメントは外し、小さな 2 つだけをまとめる
    tick(&mut engine, &mut storage, 1);
    assert_eq!(
        sealed_paths(&engine),
        [
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000000.parquet",
            "tables/clock/partition_ms=3600000/partition_start_ms=0/000001-000002.parquet",
        ]
    );
    // 残りが小さいままでは、大きなセグメントを書き直さない
    tick(&mut engine, &mut storage, 2);
    assert!(!engine.is_compacting());
    assert_eq!(engine.segments().len(), 2);

    // 明示的に呼んだ場合は、大きさの偏りに関係なく、すべてまとめる
    assert_eq!(engine.compact(), Ok(true));
    storage.run(&mut engine);
    assert_eq!(
        sealed_paths(&engine),
        ["tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet"]
    );
}

/// rewrite は元のセグメントを確定済みの一覧に残し、出力だけを追加する。
///
/// Iceberg のカタログを新しいスナップショットへ切り替えるまで、元のデータファイルを
/// 読める状態に保つための経路である。
#[test]
fn rewrite_keeps_inputs_and_adds_output_without_deleting() {
    let (mut engine, mut storage) = engine_with_three_segments();
    let inputs = engine.segments().to_vec();
    let merged = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet";

    assert!(!engine.is_compacting());
    assert_eq!(engine.rewrite(), Ok(true));
    assert!(engine.is_compacting());
    // 進行中は、もう 1 つ始めることはない
    assert_eq!(engine.rewrite(), Ok(false));

    storage.run(&mut engine);
    assert!(!engine.is_compacting());

    // 出力が先頭に入り、元のセグメントは一覧に残る
    let sealed = sealed_paths(&engine);
    assert_eq!(sealed.len(), 4);
    assert_eq!(sealed[0], merged);
    for (index, input) in inputs.iter().enumerate() {
        assert_eq!(sealed[index + 1], input.path);
        assert!(storage.files.contains_key(&input.path));
    }
    assert!(storage.files.contains_key(merged));

    let completed = notifications(&mut engine);
    assert_eq!(completed.len(), 1);
    let Notification::CompactionCompleted { segment, replaced } = &completed[0] else {
        panic!("コンパクションの完了通知ではない");
    };
    assert_eq!(segment.path, merged);
    assert_eq!(replaced, &inputs);

    // 元のセグメントを削除する操作は依頼していない
    assert!(engine.poll_action().is_none());
    // 行は、元のセグメントの順に、すべて残っている
    assert_eq!(read_values(&storage, merged), [0, 0, 1, 0, 1, 2]);
}

/// 来歴付きの rewrite は、行 ID と最終更新 sequence を実体カラムとして書く。
#[test]
fn rewrite_with_lineage_writes_row_lineage_columns() {
    let (mut engine, mut storage) = engine_with_three_segments();
    let mut lineage = BTreeMap::new();
    let mut tables = BTreeSet::new();
    tables.insert(String::from("clock"));
    let segments = engine.segments().to_vec();
    assert_eq!(segments.len(), 3);
    // 行数 1、2、3 のセグメントに、先頭行 ID 0、1、3 を割り当てる。
    lineage.insert(segments[0].path.clone(), (0, 1));
    lineage.insert(segments[1].path.clone(), (1, 2));
    lineage.insert(segments[2].path.clone(), (3, 3));

    assert_eq!(
        engine.rewrite_tables_with_lineage(&tables, &lineage),
        Ok(true)
    );
    storage.run(&mut engine);
    assert!(!engine.is_compacting());

    let merged = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet";
    let bytes = storage.files.get(merged).expect("出力ファイルがある");
    let reader = ParquetReader::new(bytes).expect("出力を読める");
    // value、パーティション開始時刻、行 ID、最終更新 sequence の 4 カラムである。
    assert_eq!(reader.schema().fields().len(), 4);
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::Int64(row_ids) = batch.columns()[2].values() else {
        panic!("行 ID が INT64 ではない");
    };
    assert_eq!(row_ids, &[0, 1, 2, 3, 4, 5]);
    let Values::Int64(last_updated) = batch.columns()[3].values() else {
        panic!("最終更新 sequence が INT64 ではない");
    };
    assert_eq!(last_updated, &[1, 2, 2, 3, 3, 3]);
}

/// すでに実体カラムを持つ出力を再度まとめても、行ごとの来歴を引き継ぐ。
#[test]
fn rewrite_preserves_existing_row_lineage_columns() {
    let (mut engine, mut storage, table) = engine_with_three_segments_and_table();
    let inputs = engine.segments().to_vec();
    let mut lineage = BTreeMap::new();
    let mut tables = BTreeSet::new();
    tables.insert(String::from("clock"));
    lineage.insert(inputs[0].path.clone(), (0, 1));
    lineage.insert(inputs[1].path.clone(), (1, 2));
    lineage.insert(inputs[2].path.clone(), (3, 3));

    assert_eq!(
        engine.rewrite_tables_with_lineage(&tables, &lineage),
        Ok(true)
    );
    storage.run(&mut engine);
    let first_output = engine.segments()[0].path.clone();
    assert_eq!(
        engine.finalize(
            &inputs
                .iter()
                .map(|input| input.path.clone())
                .collect::<Vec<_>>()
        ),
        Ok(3)
    );
    storage.run(&mut engine);
    notifications(&mut engine);

    // 実体カラムを持たない追記を 1 つ加え、出力と一緒にまとめ直す
    seal_one(&mut engine, &mut storage, table, 1);
    let appended = engine
        .segments()
        .iter()
        .find(|segment| segment.path != first_output)
        .expect("追記したセグメントがある")
        .path
        .clone();
    let mut lineage = BTreeMap::new();
    lineage.insert(appended, (6, 4));
    assert_eq!(
        engine.rewrite_tables_with_lineage(&tables, &lineage),
        Ok(true)
    );
    storage.run(&mut engine);

    let output = engine.segments()[0].path.clone();
    let bytes = storage.files.get(&output).expect("出力ファイルがある");
    let reader = ParquetReader::new(bytes).expect("出力を読める");
    let batch = reader.read_row_group(0, 1024).expect("行を読める");
    let Values::Int64(row_ids) = batch.columns()[2].values() else {
        panic!("行 ID が INT64 ではない");
    };
    assert_eq!(row_ids, &[0, 1, 2, 3, 4, 5, 6]);
    let Values::Int64(last_updated) = batch.columns()[3].values() else {
        panic!("最終更新 sequence が INT64 ではない");
    };
    assert_eq!(last_updated, &[1, 2, 2, 3, 3, 3, 4]);
}

/// rewrite_tables は、指定したテーブルのセグメントだけを書き換える。
///
/// Iceberg のカタログを更新できるのは、呼び出し側が登録しているテーブルだけである。
/// 指定していないテーブルを書き換えると、カタログへ公開できない出力が残る。
#[test]
fn rewrite_tables_only_rewrites_the_named_tables() {
    let (mut engine, mut storage) = ready_engine(EngineConfig::new());
    let clock = engine.create_table("clock", schema()).expect("作成できる");
    let audio = engine.create_table("audio", schema()).expect("作成できる");
    for rows in 1..=3 {
        seal_one(&mut engine, &mut storage, clock, rows);
        seal_one(&mut engine, &mut storage, audio, rows);
    }

    let tables = std::collections::BTreeSet::from(["audio".to_string()]);
    assert_eq!(engine.rewrite_tables(&tables), Ok(true));
    storage.run(&mut engine);

    // 指定した audio だけが書き換わり、clock のセグメントはそのまま残る
    let sealed = sealed_paths(&engine);
    assert_eq!(
        sealed
            .iter()
            .filter(|path| path.contains("/clock/"))
            .count(),
        3
    );
    assert_eq!(
        sealed
            .iter()
            .filter(|path| path.contains("/audio/"))
            .count(),
        // 出力 1 つと、rewrite が残した入力 3 つ
        4
    );
    assert!(
        sealed
            .iter()
            .any(|path| path.contains("/audio/") && path.contains("000000-000002"))
    );
}

/// finalize は rewrite で残した元のセグメントを一覧から外し、削除を依頼する。
#[test]
fn finalize_removes_rewritten_inputs_after_publication() {
    let (mut engine, mut storage) = engine_with_three_segments();
    let inputs = engine.segments().to_vec();
    let merged = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet";

    assert_eq!(engine.rewrite(), Ok(true));
    storage.run(&mut engine);
    notifications(&mut engine);
    assert_eq!(sealed_paths(&engine).len(), 4);

    let paths = inputs
        .iter()
        .map(|segment| segment.path.clone())
        .collect::<Vec<_>>();
    assert_eq!(engine.finalize(&paths), Ok(3));
    assert_eq!(sealed_paths(&engine), [merged]);
    assert!(storage.files.contains_key(merged));

    for input in &inputs {
        let action = complete_next(&mut engine, &mut storage);
        assert!(matches!(&action, Action::Delete { path, .. } if *path == input.path));
    }
    assert!(engine.poll_action().is_none());
    for input in &inputs {
        assert!(!storage.files.contains_key(&input.path));
    }
    assert!(storage.files.contains_key(merged));
}

/// コンパクションの進行中は、セグメントを一覧から外せない。
///
/// 入力を先に外すと、完了したときに出力を元の位置へ戻せず、エンジンが壊れる。
#[test]
fn remove_sealed_and_finalize_fail_while_compacting() {
    let (mut engine, mut storage) = engine_with_three_segments();
    let inputs = engine.segments().to_vec();
    let paths = inputs
        .iter()
        .map(|segment| segment.path.clone())
        .collect::<Vec<_>>();

    assert_eq!(engine.rewrite(), Ok(true));
    assert!(engine.is_compacting());
    // 進行中は、どちらの操作もエラーになる
    assert_eq!(
        engine.remove_sealed(&paths),
        Err(Error::CompactionInProgress)
    );
    assert_eq!(engine.finalize(&paths), Err(Error::CompactionInProgress));
    // 一覧は変わっていない
    assert_eq!(engine.segments().len(), 3);

    // 完了すれば、外せる
    storage.run(&mut engine);
    notifications(&mut engine);
    assert!(!engine.is_compacting());
    assert_eq!(engine.finalize(&paths), Ok(3));
    assert_eq!(engine.segments().len(), 1);
}

/// rewrite の出力を公開し、入力を一覧から外してから再起動しても、行は失われない。
///
/// Iceberg のカタログを新しいスナップショットへ切り替えた後、古いバージョンが参照しなく
/// なった入力を removeSealed で外す。次に起動すると、置き換え済みの入力のファイルが
/// 片付き、出力だけが残る。
#[test]
fn rewrite_remove_sealed_and_restart_keep_rows() {
    let (mut engine, mut storage) = engine_with_three_segments();
    let inputs = engine.segments().to_vec();
    let merged = "tables/clock/partition_ms=3600000/partition_start_ms=0/000000-000002.parquet";

    assert_eq!(engine.rewrite(), Ok(true));
    storage.run(&mut engine);
    notifications(&mut engine);

    // 出力を公開した後、入力を一覧から外す。ファイルはまだ残っている
    let input_paths = inputs
        .iter()
        .map(|segment| segment.path.clone())
        .collect::<Vec<_>>();
    assert_eq!(engine.remove_sealed(&input_paths), Ok(3));
    assert_eq!(sealed_paths(&engine), [merged]);
    assert_eq!(read_values(&storage, merged), [0, 0, 1, 0, 1, 2]);
    for input in &inputs {
        assert!(storage.files.contains_key(&input.path));
    }

    // 再起動すると、置き換え済みの入力が片付き、出力だけが残る
    let mut restarted = Engine::new(EngineConfig::new()).expect("設定は正しい");
    storage.run(&mut restarted);
    assert_eq!(
        notifications(&mut restarted),
        vec![Notification::Ready {
            deleted_incomplete_segments: 0,
            // 一覧から外した入力も、ファイルとしては残っているため片付ける
            deleted_superseded_segments: 3,
            expiry_candidate_partitions: 0,
            expiry_candidate_segments: 0,
            expiry_candidate_bytes: 0,
        }]
    );
    assert_eq!(sealed_paths(&restarted), [merged]);
    for input in &inputs {
        assert!(!storage.files.contains_key(&input.path));
    }
    assert_eq!(read_values(&storage, merged), [0, 0, 1, 0, 1, 2]);
}

/// 1 回目の rewrite の入力を、2 回目の rewrite が選ばない。
///
/// 入力を一覧に残したまま同じ範囲を選ぶと、同じ出力パスを作り直すことになる。
#[test]
fn rewrite_does_not_select_superseded_inputs() {
    let (mut engine, mut storage) = engine_with_three_segments();
    // 1 回目の rewrite は、3 つの入力を 1 つにまとめる
    assert_eq!(engine.rewrite(), Ok(true));
    storage.run(&mut engine);
    notifications(&mut engine);

    // 入力は一覧に残り、出力に範囲を包含されている
    assert_eq!(engine.segments().len(), 4);
    let before: Vec<String> = sealed_paths(&engine)
        .into_iter()
        .map(String::from)
        .collect();
    assert!(before[0].contains("000000-000002"));

    // 2 回目の rewrite は、包含されている入力を選ばない
    assert_eq!(engine.rewrite(), Ok(false));
    let after: Vec<String> = sealed_paths(&engine)
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(after, before);
}
