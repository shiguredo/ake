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
    /// 単調時計が進んだ。
    ///
    /// エンジンは時計を持たないため、時間の経過はこの通知だけで知る。単調時計の経過は
    /// 起動時の実時刻へ加算され、ロジカルウォールになる。エンジンはロジカルウォールで
    /// パーティションの切り替えとリテンションの判定を行い、単調時計の値でローグループの
    /// 出力、セグメントのローテーション、自動コンパクションの開始を判断する。
    Tick {
        /// 現在の単調時計の値 (ミリ秒)。
        ///
        /// エンジンが作られたときの値
        /// ([`crate::config::EngineConfig::initial_monotonic_ms`]) 以上でなければならない。
        /// ロジカルウォールは、この値から起動時の値を引いた分だけ進む。
        /// 前に受け付けた値より小さくした場合は
        /// [`crate::error::Error::MonotonicTimeWentBackwards`] になり、状態は変化しない。
        now_ms: u64,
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
