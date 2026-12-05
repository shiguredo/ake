//! メモリ上のバイト列をストレージに見立てて、エンジンを動かす例。
//!
//! エンジンは I/O を行わない。`poll_action()` で得た操作を呼び出し側が実行し、その結果を
//! `handle_event()` で通知する。
//!
//! ```bash
//! cargo run --example memory_store
//! ```

use std::collections::BTreeMap;

use ake::action::Action;
use ake::config::EngineConfig;
use ake::engine::Engine;
use ake::error::Error;
use ake::event::{Event, FileEntry};
use ake::notification::Notification;
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::schema::{DataType, Field, Schema};

/// エンジンが依頼する I/O を、依頼がなくなるまでメモリ上で実行する。
fn run(engine: &mut Engine, files: &mut BTreeMap<String, Vec<u8>>) -> Result<(), Error> {
    while let Some(action) = engine.poll_action() {
        let operation = action.operation();
        let event = match action {
            Action::List { .. } => {
                let entries = files
                    .iter()
                    .map(|(path, bytes)| FileEntry {
                        path: path.clone(),
                        size: bytes.len() as u64,
                    })
                    .collect();
                Event::Listed { operation, entries }
            }
            Action::Create { path, .. } => {
                files.insert(path, Vec::new());
                Event::IoCompleted { operation }
            }
            Action::Write { path, bytes, .. } => {
                files.entry(path).or_default().extend(bytes);
                Event::IoCompleted { operation }
            }
            // メモリ上のストレージでは、同期すべきものがない
            Action::Sync { .. } => Event::IoCompleted { operation },
            Action::Rename { from, to, .. } => {
                if let Some(bytes) = files.remove(&from) {
                    files.insert(to, bytes);
                }
                Event::IoCompleted { operation }
            }
            // セグメントをまとめて書き直すときに、確定済みのセグメントの全体を読む
            Action::Read { path, .. } => match files.get(&path) {
                Some(bytes) => Event::ReadCompleted {
                    operation,
                    bytes: bytes.clone(),
                },
                None => Event::IoFailed { operation },
            },
            Action::Delete { path, .. } => {
                files.remove(&path);
                Event::IoCompleted { operation }
            }
            Action::DeleteDirectory { path, .. } => {
                let prefix = format!("{path}/");
                files.retain(|key, _| !key.starts_with(&prefix));
                Event::IoCompleted { operation }
            }
        };
        engine.handle_event(event)?;
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // ストレージに見立てた、パスごとのバイト列
    let mut files = BTreeMap::new();
    let mut engine = Engine::new(EngineConfig::new())?;

    // 起動時の復旧 (ファイルの列挙) が終わると、テーブルを作れるようになる
    run(&mut engine, &mut files)?;
    assert!(matches!(
        engine.poll_notification(),
        Some(Notification::Ready { .. })
    ));

    let schema = Schema::new(vec![
        Field::new("timestamp_ms", DataType::Int64),
        Field::nullable("rtt_ms", DataType::Float64),
    ])?;
    let table = engine.create_table("rtc_stats", schema)?;

    // 2 行目の rtt_ms は NULL
    let batch = ColumnBatch::new(vec![
        Column::int64(vec![1_000, 2_000, 3_000]),
        Column::float64(vec![12.5, 0.0, 13.0]).with_validity(vec![true, false, true])?,
    ])?;
    // 追加の時刻は単調時計の値である。ここでは起動直後の 0 ミリ秒を渡す
    engine.append(table, &batch, 0)?;

    // コミットすると、追加した行が確定済みのセグメントとして公開される
    let commit = engine.commit()?;
    run(&mut engine, &mut files)?;
    while let Some(notification) = engine.poll_notification() {
        match notification {
            Notification::SegmentSealed { segment } => println!("sealed: {}", segment.path),
            Notification::CommitCompleted { commit: completed } => assert_eq!(completed, commit),
            other => println!("{other:?}"),
        }
    }

    assert!(
        files.contains_key(
            "tables/rtc_stats/partition_ms=3600000/partition_start_ms=0/000000.parquet"
        )
    );
    Ok(())
}
