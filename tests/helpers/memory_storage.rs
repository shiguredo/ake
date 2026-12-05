//! エンジンが依頼する I/O をメモリ上で実行するストレージ。
//!
//! エンジンが守るべき約束 (追記であること、同期してから公開することなど) を実行時に確かめ、
//! 破られていればパニックでテストを失敗させる。

use std::collections::{BTreeMap, BTreeSet};

use ake::action::Action;
use ake::engine::Engine;
use ake::event::{Event, FileEntry};

/// メモリ上のストレージ。
#[derive(Debug, Default)]
pub struct MemoryStorage {
    /// パスごとのファイルの中身。
    pub files: BTreeMap<String, Vec<u8>>,
    /// 最後の書き込みの後に同期されているファイルのパス。
    pub synced: BTreeSet<String>,
}

impl MemoryStorage {
    /// 空のストレージを作る。
    pub fn new() -> Self {
        Self::default()
    }

    /// 操作を実行し、エンジンへ通知すべき成功の結果を返す。
    pub fn execute(&mut self, action: Action) -> Event {
        let operation = action.operation();
        match action {
            Action::List { .. } => {
                let entries = self
                    .files
                    .iter()
                    .map(|(path, bytes)| FileEntry {
                        path: path.clone(),
                        size: bytes.len() as u64,
                    })
                    .collect();
                return Event::Listed { operation, entries };
            }
            Action::Create { path, .. } => {
                assert!(
                    !self.files.contains_key(&path),
                    "既存のファイルを上書きする作成: {path}"
                );
                self.files.insert(path, Vec::new());
            }
            Action::Write {
                path,
                offset,
                bytes,
                ..
            } => {
                let file = self
                    .files
                    .get_mut(&path)
                    .unwrap_or_else(|| panic!("存在しないファイルへの書き込み: {path}"));
                assert_eq!(
                    offset,
                    file.len() as u64,
                    "末尾への追記になっていない: {path}"
                );
                assert!(!bytes.is_empty(), "空の書き込みが依頼された: {path}");
                file.extend_from_slice(&bytes);
                self.synced.remove(&path);
            }
            Action::Sync { path, .. } => {
                assert!(
                    self.files.contains_key(&path),
                    "存在しないファイルの同期: {path}"
                );
                self.synced.insert(path);
            }
            Action::Rename { from, to, .. } => {
                assert!(
                    !self.files.contains_key(&to),
                    "既存のファイルを上書きする名前の変更: {to}"
                );
                assert!(
                    self.synced.remove(&from),
                    "同期していないファイルの公開: {from}"
                );
                let bytes = self
                    .files
                    .remove(&from)
                    .unwrap_or_else(|| panic!("存在しないファイルの名前の変更: {from}"));
                self.files.insert(to.clone(), bytes);
                self.synced.insert(to);
            }
            Action::Read { path, .. } => {
                // 読み込みが依頼されるのは、確定済みのセグメントだけである
                assert!(
                    path.ends_with(".parquet"),
                    "確定済みではないファイルの読み込み: {path}"
                );
                let bytes = self
                    .files
                    .get(&path)
                    .unwrap_or_else(|| panic!("存在しないファイルの読み込み: {path}"))
                    .clone();
                return Event::ReadCompleted { operation, bytes };
            }
            Action::Delete { path, .. } => {
                self.files.remove(&path);
                self.synced.remove(&path);
            }
            Action::DeleteDirectory { path, .. } => {
                let prefix = format!("{path}/");
                self.files.retain(|key, _| !key.starts_with(&prefix));
                self.synced.retain(|key| !key.starts_with(&prefix));
            }
        }
        Event::IoCompleted { operation }
    }

    /// 依頼される操作がなくなるまで、すべて成功させながら実行し続ける。
    pub fn run(&mut self, engine: &mut Engine) {
        while let Some(action) = engine.poll_action() {
            let event = self.execute(action);
            engine
                .handle_event(event)
                .expect("依頼された操作の結果は受け付けられる");
        }
    }
}
