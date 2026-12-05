//! エンジンからの通知の取り出しを提供する。
//!
//! [`Engine::poll_notification`] で通知を 1 つ取り出すと、その内容をエンジンのオブジェクトが
//! 保持する。内容は `notification` で始まるメソッドで読み出す。

use std::string::String;

use ake::notification::Notification;
use wasm_bindgen::prelude::wasm_bindgen;

use crate::engine::Engine;
use crate::kind::NotificationKind;

#[wasm_bindgen]
impl Engine {
    /// 次の通知を取り出し、その種類を返す。
    ///
    /// 通知がない場合は `undefined` を返す。
    /// 前回取り出した通知の内容は破棄される。
    #[wasm_bindgen(js_name = pollNotification)]
    pub fn poll_notification(&mut self) -> Option<NotificationKind> {
        self.notification = self.engine.poll_notification();
        Some(match self.notification.as_ref()? {
            Notification::Ready { .. } => NotificationKind::Ready,
            Notification::RecoveryFailed { .. } => NotificationKind::RecoveryFailed,
            Notification::SegmentSealed { .. } => NotificationKind::SegmentSealed,
            Notification::SegmentFailed { .. } => NotificationKind::SegmentFailed,
            Notification::CommitCompleted { .. } => NotificationKind::CommitCompleted,
            Notification::CommitFailed { .. } => NotificationKind::CommitFailed,
            Notification::CompactionCompleted { .. } => NotificationKind::CompactionCompleted,
            Notification::CompactionFailed { .. } => NotificationKind::CompactionFailed,
            Notification::CompactionCancelledByRetention => {
                NotificationKind::CompactionCancelledByRetention
            }
            Notification::PartitionDropped { .. } => NotificationKind::PartitionDropped,
            Notification::PartitionDropFailed { .. } => NotificationKind::PartitionDropFailed,
        })
    }

    /// 取り出した復旧の失敗の理由を返す。
    ///
    /// それ以外の通知では空文字列を返す。
    #[wasm_bindgen(js_name = notificationRecoveryReason)]
    pub fn notification_recovery_reason(&self) -> String {
        match &self.notification {
            Some(Notification::RecoveryFailed { reason }) => reason.to_string(),
            _ => String::new(),
        }
    }

    /// 取り出したコミットの完了または失敗の、コミットの ID を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationCommit)]
    pub fn notification_commit(&self) -> u64 {
        match &self.notification {
            Some(
                Notification::CommitCompleted { commit } | Notification::CommitFailed { commit },
            ) => commit.get(),
            _ => 0,
        }
    }

    /// 取り出した復旧の完了の、削除を依頼した不完全なセグメントの数を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationDeletedSegments)]
    pub fn notification_deleted_segments(&self) -> usize {
        match &self.notification {
            Some(Notification::Ready {
                deleted_incomplete_segments,
                ..
            }) => *deleted_incomplete_segments,
            _ => 0,
        }
    }

    /// 取り出した復旧の完了の、削除を依頼した置き換え済みのセグメントの数を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationSupersededSegments)]
    pub fn notification_superseded_segments(&self) -> usize {
        match &self.notification {
            Some(Notification::Ready {
                deleted_superseded_segments,
                ..
            }) => *deleted_superseded_segments,
            _ => 0,
        }
    }

    /// 起動時刻では期限を過ぎているが、起動後の保持期間が経過するまで残すパーティション数を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationExpiryCandidatePartitions)]
    pub fn notification_expiry_candidate_partitions(&self) -> usize {
        match &self.notification {
            Some(Notification::Ready {
                expiry_candidate_partitions,
                ..
            }) => *expiry_candidate_partitions,
            _ => 0,
        }
    }

    /// 起動時刻では期限を過ぎているが、起動後の保持期間が経過するまで残すセグメント数を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationExpiryCandidateSegments)]
    pub fn notification_expiry_candidate_segments(&self) -> usize {
        match &self.notification {
            Some(Notification::Ready {
                expiry_candidate_segments,
                ..
            }) => *expiry_candidate_segments,
            _ => 0,
        }
    }

    /// 起動時刻では期限を過ぎているが、起動後の保持期間が経過するまで残すセグメントの合計バイト数を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationExpiryCandidateBytes)]
    pub fn notification_expiry_candidate_bytes(&self) -> u64 {
        match &self.notification {
            Some(Notification::Ready {
                expiry_candidate_bytes,
                ..
            }) => *expiry_candidate_bytes,
            _ => 0,
        }
    }

    /// 取り出したセグメントの破棄の、セグメントが属するテーブルの ID を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationTable)]
    pub fn notification_table(&self) -> u32 {
        match &self.notification {
            Some(Notification::SegmentFailed { table, .. }) => table.get(),
            _ => 0,
        }
    }

    /// 取り出したコンパクションの完了の、置き換えた元のセグメントの数を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationReplacedSegments)]
    pub fn notification_replaced_segments(&self) -> usize {
        match &self.notification {
            Some(Notification::CompactionCompleted { replaced, .. }) => replaced.len(),
            _ => 0,
        }
    }

    /// 取り出したセグメントの公開・破棄、またはコンパクションの完了の、行数を返す。
    ///
    /// 公開では公開した行数を、破棄では失われた行数を、コンパクションの完了では書き直した
    /// セグメントの行数を返す。それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationRows)]
    pub fn notification_rows(&self) -> u64 {
        match &self.notification {
            Some(
                Notification::SegmentSealed { segment }
                | Notification::CompactionCompleted { segment, .. },
            ) => segment.num_rows.unwrap_or(0),
            Some(Notification::SegmentFailed { lost_rows, .. }) => *lost_rows,
            _ => 0,
        }
    }

    /// 取り出したセグメントの公開、またはコンパクションの完了の、ファイルサイズ (バイト) を返す。
    ///
    /// コンパクションの完了では、書き直したセグメントのファイルサイズを返す。
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationBytes)]
    pub fn notification_bytes(&self) -> u64 {
        match &self.notification {
            Some(
                Notification::SegmentSealed { segment }
                | Notification::CompactionCompleted { segment, .. },
            ) => segment.num_bytes,
            _ => 0,
        }
    }

    /// 取り出したセグメントの公開・破棄、またはコンパクションの完了の、ファイルのパスを返す。
    ///
    /// 公開では確定済みのパスを、破棄では書き込み中だったファイルのパスを、コンパクションの
    /// 完了では書き直したセグメントのパスを返す。コンパクションの中止では、対象から外した
    /// セグメントのパスを返す (外したセグメントがなければ空文字列)。
    /// それ以外の通知では空文字列を返す。
    #[wasm_bindgen(js_name = notificationPath)]
    pub fn notification_path(&self) -> String {
        match &self.notification {
            Some(
                Notification::SegmentSealed { segment }
                | Notification::CompactionCompleted { segment, .. },
            ) => segment.path.clone(),
            Some(Notification::SegmentFailed { path, .. }) => path.clone(),
            Some(Notification::CompactionFailed {
                skipped: Some(path),
            }) => path.clone(),
            _ => String::new(),
        }
    }

    /// 取り出したパーティションの削除の、テーブルの名前を返す。
    ///
    /// それ以外の通知では空文字列を返す。
    #[wasm_bindgen(js_name = notificationPartitionTable)]
    pub fn notification_partition_table(&self) -> String {
        match &self.notification {
            Some(
                Notification::PartitionDropped { table, .. }
                | Notification::PartitionDropFailed { table, .. },
            ) => table.clone(),
            _ => String::new(),
        }
    }

    /// 取り出したパーティションの削除の、開始時刻 (エポックミリ秒) を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationPartitionStartMs)]
    pub fn notification_partition_start_ms(&self) -> f64 {
        match &self.notification {
            Some(
                Notification::PartitionDropped {
                    partition_start_ms, ..
                }
                | Notification::PartitionDropFailed {
                    partition_start_ms, ..
                },
            ) => *partition_start_ms as f64,
            _ => 0.0,
        }
    }

    /// 取り出したパーティションの削除の、削除したセグメントの数を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationPartitionSegments)]
    pub fn notification_partition_segments(&self) -> usize {
        match &self.notification {
            Some(
                Notification::PartitionDropped { segments, .. }
                | Notification::PartitionDropFailed { segments, .. },
            ) => *segments,
            _ => 0,
        }
    }

    /// 取り出したパーティションの削除の、削除した合計バイト数を返す。
    ///
    /// それ以外の通知では 0 を返す。
    #[wasm_bindgen(js_name = notificationPartitionBytes)]
    pub fn notification_partition_bytes(&self) -> u64 {
        match &self.notification {
            Some(
                Notification::PartitionDropped { bytes, .. }
                | Notification::PartitionDropFailed { bytes, .. },
            ) => *bytes,
            _ => 0,
        }
    }
}
