//! エンジンからアプリケーションへ知らせる出来事を定義する。

use alloc::string::String;
use alloc::vec::Vec;

use crate::id::{CommitId, TableId};
use crate::segment::SegmentInfo;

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
        /// 起動時にドロップ待ちに積んだ、期限切れパーティションの数。
        expired_partitions: usize,
        /// 期限切れパーティションに含まれていたセグメントの数。
        expired_segments: usize,
        /// 期限切れパーティションに含まれていたセグメントの合計バイト数。
        expired_bytes: u64,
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
        bytes: u64,
    },
    /// 期限切れのパーティションのドロップに失敗した。
    ///
    /// 次の [`crate::event::Event::TickWall`] で再試行する。ドロップの完了は
    /// [`Notification::PartitionDropped`] で通知する。
    PartitionDropFailed {
        /// パーティションが属するテーブル。
        table: String,
        /// パーティションの開始時刻 (エポックミリ秒)。
        partition_start_ms: u64,
        /// ドロップしようとしたセグメントの数。
        segments: usize,
        /// ドロップしようとしたセグメントの合計バイト数。
        bytes: u64,
    },
    /// 起動時の復旧に失敗した。このエンジンは利用できない。
    RecoveryFailed,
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
    /// I/O の失敗、入力の読み込み失敗、スキーマ不一致、入力のパーティションの期限切れなどで
    /// 中止した。中止自体では、元のセグメントには触れておらず、行は失われない。ただし、
    /// 期限切れの場合は入力のパーティションがリテンションでドロップされ、確定済みの
    /// セグメントの一覧も変わる。
    CompactionFailed {
        /// コンパクションの対象から外したセグメントのパス。
        ///
        /// 元のセグメントを読めなかった場合と、スキーマが他と合わなかった場合に、その原因に
        /// なったセグメントを指す。このセグメントは、以後のコンパクションでは選ばれないため、
        /// 続けて [`crate::engine::Engine::compact`] を呼ぶと、残りのセグメントをまとめられる。
        ///
        /// I/O の失敗や期限切れで中止した場合は `None` である。期限切れの場合は、
        /// 残りのセグメントをまとめる別の結果になる。
        skipped: Option<String>,
    },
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
