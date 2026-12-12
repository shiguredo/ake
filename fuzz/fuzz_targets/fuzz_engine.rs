//! `ake` のエンジンのパニック安全性を検証する。
//!
//! 任意の設定と、任意の順序・内容の操作や通知でパニックしないことを確かめる。
//! 依頼していない操作の結果や、種類の合わない結果も通知する。書き込みが必ず空でない
//! 追記として依頼されることも確かめる。
//! コンパクションと rewrite の読み込みには、任意のバイト列を、読んだファイルの内容として渡す。
//! rewrite と removeSealed と finalize は、任意のパスを渡してもパニックしないことを確かめる。
//! rewriteTables と appendOwned と、置き換え済みセグメントを残す復旧も対象に含める。

#![no_main]

use ake::action::Action;
use ake::config::{EngineConfig, Retention};
use ake::engine::Engine;
use ake::error::Error;
use ake::event::{Event, FileEntry};
use ake::id::{OperationId, TableId};
use ake::parquet::column::{Column, ColumnBatch};
use ake::parquet::schema::{DataType, Field, Schema};
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

/// fuzz 入力の操作。
///
/// 依頼されていない操作の結果や、種類の合わない結果も通知できるようにしている。
#[derive(Debug, Arbitrary)]
enum Operation {
    CreateTable(String),
    Append {
        table: u8,
        rows: u8,
    },
    Tick(u32),
    /// 任意の単調時計の値を通知する。後退した値も通知できる
    TickAt(u64),
    Commit,
    /// コンパクションを始める
    Compact,
    /// 入力を残したまま、まとめられるセグメントを書き直す
    Rewrite,
    /// 指定したテーブルだけを書き直す
    RewriteTables(Vec<String>),
    /// 所有権を渡して追記する
    AppendOwned {
        table: u8,
        rows: u8,
    },
    /// 指定したパスを確定済みの一覧から外す
    RemoveSealed(Vec<String>),
    /// 指定したパスを確定済みの一覧から外し、削除を依頼する
    Finalize(Vec<String>),
    /// 次に依頼されている操作を取り出し、読み込みの結果として通知する
    ReadNext(Vec<u8>),
    /// 任意の ID の操作を、読み込みの結果として通知する
    ReadUnknown(u64, Vec<u8>),
    /// 次に依頼されている操作を取り出し、成功を通知する
    CompleteNext,
    /// 次に依頼されている操作を取り出し、失敗を通知する
    FailNext,
    /// 次に依頼されている操作を取り出し、列挙の結果として通知する
    ListedNext(Vec<(String, u32)>),
    /// 任意の ID の操作の成功を通知する
    CompleteUnknown(u64),
    /// 任意の ID の操作の失敗を通知する
    FailUnknown(u64),
    /// 任意の ID の操作を、列挙の結果として通知する
    ListedUnknown(u64, Vec<(String, u32)>),
    PollNotification,
}

/// fuzz 入力。
#[derive(Debug, Arbitrary)]
struct FuzzInput {
    partition_ms: u16,
    retention_max_age_ms: u16,
    row_group_target_bytes: u16,
    row_group_interval_ms: u16,
    segment_max_bytes: u16,
    segment_interval_ms: u16,
    max_pending_io_bytes: u16,
    /// 置き換え済みセグメントを残す復旧を使うかどうか
    keep_superseded: bool,
    operations: Vec<Operation>,
}

/// 操作が失敗した場合に、エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる。
fn check<T>(result: Result<T, Error>) {
    if let Err(error) = result {
        let _ = format!("{error} {error:?}");
    }
}

/// 列挙の結果を作る。
fn entries(files: Vec<(String, u32)>) -> Vec<FileEntry> {
    files
        .into_iter()
        .map(|(path, size)| FileEntry {
            path,
            size: u64::from(size),
        })
        .collect()
}

fuzz_target!(|input: FuzzInput| {
    let mut config = EngineConfig::new();
    config.partition_ms = u64::from(input.partition_ms);
    if input.retention_max_age_ms > 0 {
        config.retention = Retention {
            max_age_ms: Some(u64::from(input.retention_max_age_ms)),
            ..Retention::default()
        };
    }
    config.row_group_target_bytes = usize::from(input.row_group_target_bytes);
    config.row_group_interval_ms = u64::from(input.row_group_interval_ms);
    config.segment_max_bytes = u64::from(input.segment_max_bytes);
    config.segment_interval_ms = u64::from(input.segment_interval_ms);
    config.max_pending_io_bytes = u64::from(input.max_pending_io_bytes);
    let created = if input.keep_superseded {
        Engine::new_keeping_superseded_segments(config)
    } else {
        Engine::new(config)
    };
    let mut engine = match created {
        Ok(engine) => engine,
        Err(error) => {
            let _ = format!("{error} {error:?}");
            return;
        }
    };
    let mut now_ms = 0u64;
    let mut next_id = 0i64;

    for operation in input.operations {
        match operation {
            Operation::CreateTable(name) => {
                let schema = Schema::new(vec![
                    Field::new("id", DataType::Int64),
                    Field::nullable("text", DataType::String),
                ])
                .expect("スキーマは正しい");
                check(engine.create_table(&name, schema));
            }
            Operation::Append { table, rows } => {
                let ids: Vec<i64> = (next_id..next_id + i64::from(rows)).collect();
                next_id += i64::from(rows);
                let text = Column::string(ids.iter().map(|id| id.to_string()).collect())
                    .with_validity(ids.iter().map(|id| id % 2 == 0).collect())
                    .expect("有効フラグの個数は一致している");
                let batch =
                    ColumnBatch::new(vec![Column::int64(ids), text]).expect("バッチは正しい");
                check(engine.append(TableId::new(u32::from(table)), &batch, now_ms));
            }
            Operation::Tick(delta) => {
                now_ms += u64::from(delta);
                check(engine.handle_event(Event::Tick { now_ms }));
            }
            Operation::TickAt(value) => {
                // 後退した値も通知し、エラーになることを確かめる
                check(engine.handle_event(Event::Tick { now_ms: value }));
            }
            Operation::Commit => {
                check(engine.commit());
            }
            Operation::Compact => {
                check(engine.compact());
            }
            Operation::Rewrite => {
                check(engine.rewrite());
            }
            Operation::RewriteTables(names) => {
                let tables: std::collections::BTreeSet<String> = names.into_iter().collect();
                check(engine.rewrite_tables(&tables));
            }
            Operation::AppendOwned { table, rows } => {
                let ids: Vec<i64> = (next_id..next_id + i64::from(rows)).collect();
                next_id += i64::from(rows);
                let text = Column::string(ids.iter().map(|id| id.to_string()).collect())
                    .with_validity(ids.iter().map(|id| id % 2 == 0).collect())
                    .expect("有効フラグの個数は一致している");
                let batch =
                    ColumnBatch::new(vec![Column::int64(ids), text]).expect("バッチは正しい");
                check(engine.append_owned(TableId::new(u32::from(table)), batch, now_ms));
            }
            Operation::RemoveSealed(paths) => {
                check(engine.remove_sealed(&paths));
            }
            Operation::Finalize(paths) => {
                check(engine.finalize(&paths));
            }
            Operation::ReadNext(bytes) => {
                if let Some(action) = engine.poll_action() {
                    check(engine.handle_event(Event::ReadCompleted {
                        operation: action.operation(),
                        bytes,
                    }));
                }
            }
            Operation::ReadUnknown(id, bytes) => {
                check(engine.handle_event(Event::ReadCompleted {
                    operation: OperationId::new(id),
                    bytes,
                }));
            }
            Operation::CompleteNext => {
                if let Some(action) = engine.poll_action() {
                    if let Action::Write { bytes, .. } = &action {
                        assert!(!bytes.is_empty());
                    }
                    check(engine.handle_event(Event::IoCompleted {
                        operation: action.operation(),
                    }));
                }
            }
            Operation::FailNext => {
                if let Some(action) = engine.poll_action() {
                    check(engine.handle_event(Event::IoFailed {
                        operation: action.operation(),
                    }));
                }
            }
            Operation::ListedNext(files) => {
                if let Some(action) = engine.poll_action() {
                    check(engine.handle_event(Event::Listed {
                        operation: action.operation(),
                        entries: entries(files),
                    }));
                }
            }
            Operation::CompleteUnknown(id) => {
                check(engine.handle_event(Event::IoCompleted {
                    operation: OperationId::new(id),
                }));
            }
            Operation::FailUnknown(id) => {
                check(engine.handle_event(Event::IoFailed {
                    operation: OperationId::new(id),
                }));
            }
            Operation::ListedUnknown(id, files) => {
                check(engine.handle_event(Event::Listed {
                    operation: OperationId::new(id),
                    entries: entries(files),
                }));
            }
            Operation::PollNotification => {
                let _ = engine.poll_notification();
            }
        }
        // 一覧や Debug 出力の組み立てでもパニックしない
        let _ = engine.segments().len();
        let _ = engine.pending_io_bytes();
        let _ = engine.is_compacting();
        let _ = format!("{engine:?}");
    }
});
