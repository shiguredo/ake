//! 外部からエンジンへ通知する出来事を定義する。

use alloc::string::String;
use alloc::vec::Vec;

use crate::id::OperationId;

/// ストアにあるファイル 1 つ分の情報。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// ストアのルートからの相対パス。区切り文字は `/` である。
    pub path: String,
    /// ファイルサイズ (バイト)。
    pub size: u64,
}

/// 外部からエンジンへ通知する出来事。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// 時刻が進んだ。
    ///
    /// エンジンは時計を持たないため、ローグループの出力やセグメントのローテーションを
    /// 経過時間で判断するには、定期的にこの通知が必要である。
    ///
    /// 保持期間によるパーティションの切り替えとドロップは行わない。それらが必要な場合は
    /// [`Event::TickWall`] を送る。
    Tick {
        /// 現在時刻 (ミリ秒)。起点は任意だが、単調に増加する値でなければならない。
        now_ms: u64,
    },
    /// 実時刻と単調時計が進んだ。
    ///
    /// パーティションの切り替えとリテンションの判定には実時刻を、ローグループの出力やセグメントの
    /// ローテーションには単調時計を使う。実時刻の前方ジャンプは、単調時計の進みに
    /// `max_wall_jump_ms` を加えた範囲を超えないように制限する。
    TickWall {
        /// 単調に増加する時刻 (ミリ秒)。
        monotonic_ms: u64,
        /// 実時刻 (エポックミリ秒)。
        wall_ms: u64,
    },
    /// I/O 操作が成功した。
    ///
    /// [`crate::action::Action::List`] の成功には [`Event::Listed`] を、
    /// [`crate::action::Action::Read`] の成功には [`Event::ReadCompleted`] を使う。
    IoCompleted {
        /// 成功した操作の ID。
        operation: OperationId,
    },
    /// I/O 操作が失敗した。
    IoFailed {
        /// 失敗した操作の ID。
        operation: OperationId,
    },
    /// [`crate::action::Action::List`] が成功した。
    Listed {
        /// 成功した操作の ID。
        operation: OperationId,
        /// ストアにあるすべてのファイル。
        entries: Vec<FileEntry>,
    },
    /// [`crate::action::Action::Read`] が成功した。
    ReadCompleted {
        /// 成功した操作の ID。
        operation: OperationId,
        /// ファイルの全体。
        bytes: Vec<u8>,
    },
}
