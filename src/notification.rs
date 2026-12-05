//! エンジンからアプリケーションへ知らせる出来事を定義する。

use alloc::string::String;
use alloc::vec::Vec;

use crate::id::{CommitId, TableId};
use crate::segment::SegmentInfo;

/// 起動時の復旧に失敗した理由。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryFailure {
    /// ストアにあるファイルを列挙できなかった。
    ListFailed,
    /// 旧レイアウトのセグメントがあった。
    LegacyLayout {
        /// 見つけたセグメントのパス。
        path: String,
    },
    /// パーティションの幅が、設定とファイルの名前で違う。
    PartitionWidth {
        /// 見つけたセグメントのパス。
        path: String,
        /// 設定の幅 (ミリ秒)。
        expected_ms: u64,
        /// ファイルの名前の幅 (ミリ秒)。
        actual_ms: u64,
    },
    /// パーティションの開始時刻が、幅の倍数でない。
    UnalignedPartition {
        /// 見つけたセグメントのパス。
        path: String,
        /// ファイルの名前の開始時刻 (エポックミリ秒)。
        start_ms: u64,
    },
}

impl core::fmt::Display for RecoveryFailure {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            RecoveryFailure::ListFailed => write!(formatter, "the store could not be listed"),
            RecoveryFailure::LegacyLayout { path } => {
                write!(formatter, "legacy layout: path={path}")
            }
            RecoveryFailure::PartitionWidth {
                path,
                expected_ms,
                actual_ms,
            } => write!(
                formatter,
                "partition width mismatch: path={path}, expected={expected_ms}, actual={actual_ms}"
            ),
            RecoveryFailure::UnalignedPartition { path, start_ms } => write!(
                formatter,
                "partition start is not aligned: path={path}, start_ms={start_ms}"
            ),
        }
    }
}

/// エンジンからアプリケーションへ知らせる出来事。
///
/// [`crate::engine::Engine::poll_notification`] で受け取る。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notification {
    /// 起動時の復旧が完了し、テーブルの作成や行の追加ができるようになった。
    Ready {
        /// 削除を依頼した、不完全なセグメントの数。
        deleted_incomplete_segments: usize,
        /// 削除を依頼した、置き換え済みのセグメントの数。
        ///
        /// セグメントをまとめて書き直した後、元のセグメントを削除し終える前に終了した場合に、
        /// 元のセグメントが残る。その行はまとめたセグメントに含まれているため、削除する。
        deleted_superseded_segments: usize,
        /// 起動した実時刻の上で、すでに期限切れに見えるパーティションの数。
        ///
        /// 起動時に物理的なドロップは行わない。対象のセグメントは確定済みの一覧に残り、
        /// そのエンジンが保持期間と同じだけ単調時計を進めた後の
        /// [`crate::event::Event::Tick`] でドロップされる。
        expiry_candidate_partitions: usize,
        /// 期限切れに見えるパーティションに含まれていたセグメントの数。
        expiry_candidate_segments: usize,
        /// 期限切れに見えるパーティションに含まれていたセグメントの合計バイト数。
        ///
        /// 合計が `u64` の上限を超える場合は、`u64` の上限で飽和する。
        expiry_candidate_bytes: u64,
    },
    /// 期限切れのパーティションをドロップした。
    ///
    /// 対象のディレクトリに含まれていたセグメントは、すでに一覧から除外されている。
    PartitionDropped {
        /// パーティションが属するテーブル。
        table: String,
        /// パーティションの開始時刻 (エポックミリ秒)。
        partition_start_ms: u64,
        /// ドロップしたセグメントの数。
        segments: usize,
        /// ドロップしたセグメントの合計バイト数。
        ///
        /// 合計が `u64` の上限を超える場合は、`u64` の上限で飽和する。
        bytes: u64,
    },
    /// 期限切れのパーティションのドロップに失敗した。
    ///
    /// 失敗したパーティションは待ち行列の末尾に戻り、次の
    /// [`crate::event::Event::Tick`] 以降に再試行する。ドロップの完了は
    /// [`Notification::PartitionDropped`] で通知する。
    PartitionDropFailed {
        /// パーティションが属するテーブル。
        table: String,
        /// パーティションの開始時刻 (エポックミリ秒)。
        partition_start_ms: u64,
        /// ドロップしようとしたセグメントの数。
        segments: usize,
        /// ドロップしようとしたセグメントの合計バイト数。
        ///
        /// 合計が `u64` の上限を超える場合は、`u64` の上限で飽和する。
        bytes: u64,
    },
    /// 起動時の復旧に失敗した。このエンジンは利用できない。
    RecoveryFailed {
        /// 失敗した理由。
        reason: RecoveryFailure,
    },
    /// セグメントを確定済みとして公開した。
    SegmentSealed {
        /// 公開したセグメント。
        segment: SegmentInfo,
    },
    /// I/O の失敗によりセグメントを破棄した。
    ///
    /// このセグメントに追加した行はすべて失われる。
    /// 同じテーブルへの以降の追加は、新しいセグメントに書き込まれる。
    SegmentFailed {
        /// セグメントが属するテーブル。
        table: TableId,
        /// 破棄したセグメントの、書き込み中のファイルのパス。
        path: String,
        /// 失われた行数。
        lost_rows: u64,
    },
    /// コンパクションが完了した。
    ///
    /// 小さなセグメントを 1 つのセグメントへ書き直し、公開した。確定済みのセグメントの一覧は、
    /// 元のセグメントの代わりに、書き直したセグメントを持つ。行は失われておらず、内容も
    /// 変わっていない。
    CompactionCompleted {
        /// 書き直したセグメント。
        segment: SegmentInfo,
        /// 置き換えた元のセグメント。削除を依頼済みである。
        replaced: Vec<SegmentInfo>,
    },
    /// コンパクションを中止した。
    ///
    /// 読み書きに失敗したか、入力のスキーマが一致しなかった。コンパクションの中止では
    /// 元のセグメントに触れないため、行は失われない。
    CompactionFailed {
        /// コンパクションの対象から外したセグメントのパス。
        ///
        /// 元のセグメントを読めなかった場合と、スキーマが他と合わなかった場合に、その原因に
        /// なったセグメントを指す。このセグメントは、以後のコンパクションでは選ばれないため、
        /// 続けて [`crate::engine::Engine::compact`] を呼ぶと、残りのセグメントをまとめられる。
        ///
        /// 対象から外したセグメントがない場合は `None` である。
        skipped: Option<String>,
    },
    /// 入力のパーティションが期限切れになったため、コンパクションを中止した。
    ///
    /// 入力はリテンションのドロップの対象になり、確定済みの一覧から外れている。
    /// [`crate::engine::Engine::compact`] を呼ぶと、残りのセグメントをまとめられる。
    /// 物理的なドロップの結果は別に通知する。
    CompactionCancelledByRetention,
    /// コミットが完了した。
    ///
    /// コミットを依頼した時点までに追加した行は、すべて確定済みのセグメントとして
    /// ストレージへ同期され、公開されている。
    CommitCompleted {
        /// 完了したコミットの ID。
        commit: CommitId,
    },
    /// コミットが失敗した。
    ///
    /// 対象のセグメントのうち少なくとも 1 つが I/O の失敗により破棄された。
    CommitFailed {
        /// 失敗したコミットの ID。
        commit: CommitId,
    },
}
