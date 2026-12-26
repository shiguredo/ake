//! テーブル・I/O 操作・コミットを識別する ID を定義する。

/// テーブルの ID。
///
/// [`crate::engine::Engine::create_table`] が返す。同じエンジンの中でだけ意味を持つ。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableId(u32);

impl TableId {
    /// 数値から ID を作る。
    ///
    /// 存在しないテーブルを指す ID も作れる。その ID を使った操作はエラーになる。
    pub fn new(value: u32) -> Self {
        Self(value)
    }

    /// ID の数値を返す。
    pub fn get(self) -> u32 {
        self.0
    }
}

/// I/O 操作の ID。
///
/// [`crate::action::Action`] ごとに割り当てられ、その結果を [`crate::event::Event`] で
/// 通知するときに対応付けに使う。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OperationId(u64);

impl OperationId {
    /// 数値から ID を作る。
    pub fn new(value: u64) -> Self {
        Self(value)
    }

    /// ID の数値を返す。
    pub fn get(self) -> u64 {
        self.0
    }
}

/// コミットの ID。
///
/// [`crate::engine::Engine::commit`] が返し、完了または失敗の通知との対応付けに使う。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CommitId(u64);

impl CommitId {
    /// 数値から ID を作る。
    pub fn new(value: u64) -> Self {
        Self(value)
    }

    /// ID の数値を返す。
    pub fn get(self) -> u64 {
        self.0
    }
}
