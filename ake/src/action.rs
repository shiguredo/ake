//! エンジンが外部に依頼する I/O 操作を定義する。

use alloc::string::String;
use alloc::vec::Vec;

use crate::id::OperationId;

/// エンジンが外部に依頼する I/O 操作。
///
/// 外部は [`crate::engine::Engine::poll_action`] で得た順に実行し、結果を
/// [`crate::event::Event`] で通知する。同じファイルに対する操作の順序を入れ替えてはならない。
///
/// パスはストアのルートからの相対パスであり、区切り文字は `/` である。
/// 途中のディレクトリが存在しない場合は、外部が作成する。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// ストアにあるすべてのファイルを列挙する。
    ///
    /// 成功した場合は [`crate::event::Event::Listed`] で通知する。
    List {
        /// 操作の ID。
        operation: OperationId,
    },
    /// 空のファイルを作る。
    ///
    /// 同じパスのファイルが既にある場合は、中身を空にする。
    Create {
        /// 操作の ID。
        operation: OperationId,
        /// 作るファイルのパス。
        path: String,
    },
    /// ファイルの指定した位置にバイト列を書き込む。
    ///
    /// `offset` は常に書き込む前のファイルサイズと等しい (末尾への追記である)。
    /// すべてのバイトを書き込めた場合だけ成功を通知し、一部しか書き込めなかった場合は
    /// 失敗を通知する。
    Write {
        /// 操作の ID。
        operation: OperationId,
        /// 書き込むファイルのパス。
        path: String,
        /// 書き込みを始める、ファイル先頭からの絶対オフセット。
        offset: u64,
        /// 書き込むバイト列。
        bytes: Vec<u8>,
    },
    /// ファイルに書き込んだ内容をストレージへ同期する。
    Sync {
        /// 操作の ID。
        operation: OperationId,
        /// 同期するファイルのパス。
        path: String,
    },
    /// ファイルの名前を変える。
    ///
    /// 書き込み中のセグメントを確定済みとして公開するために使う。
    Rename {
        /// 操作の ID。
        operation: OperationId,
        /// 変更前のパス。
        from: String,
        /// 変更後のパス。
        to: String,
    },
    /// ファイルの全体を読む。
    ///
    /// 確定済みのセグメントをまとめて書き直すために使う。
    /// 成功した場合は [`crate::event::Event::ReadCompleted`] で通知する。
    Read {
        /// 操作の ID。
        operation: OperationId,
        /// 読むファイルのパス。
        path: String,
    },
    /// ファイルを削除する。
    ///
    /// 対象が存在しない場合は成功として扱ってよい。
    Delete {
        /// 操作の ID。
        operation: OperationId,
        /// 削除するファイルのパス。
        path: String,
    },
    /// ディレクトリを再帰的に削除する。
    ///
    /// 期限切れのパーティションのディレクトリを削除するために使う。
    DeleteDirectory {
        /// 操作の ID。
        operation: OperationId,
        /// 削除するディレクトリのパス。
        path: String,
    },
}

impl Action {
    /// この操作の ID を返す。
    pub fn operation(&self) -> OperationId {
        match self {
            Action::List { operation }
            | Action::Create { operation, .. }
            | Action::Write { operation, .. }
            | Action::Sync { operation, .. }
            | Action::Rename { operation, .. }
            | Action::Read { operation, .. }
            | Action::Delete { operation, .. }
            | Action::DeleteDirectory { operation, .. } => *operation,
        }
    }
}
