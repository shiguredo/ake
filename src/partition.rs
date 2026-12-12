//! パーティションキーと、テーブルごとのパーティションの決め方を定義する。
//!
//! Ake は Iceberg の transform のうち、受け付けた時刻を使う時間 transform と、
//! ユーザーのカラムの値をそのまま使う identity transform を扱う。両者は
//! パーティションの意味がまったく違うため、[`PartitionKey`] で区別する。
//! 時間 transform のキーはパーティションの開始時刻であり、identity transform のキーは
//! Int64 のカラムの値そのものである。

use alloc::format;
use alloc::string::String;

use crate::iceberg::schema::PartitionTransform;

/// パーティションを識別するキー。
///
/// 同じテーブルの中では、どちらか一方の種類だけを使う。並び順は、
/// 時間 transform のキーが先、identity transform のキーが後である。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PartitionKey {
    /// 時間 transform のパーティションの開始時刻 (エポックミリ秒)。
    TimeWindow(u64),
    /// identity transform の Int64 値。
    Identity(i64),
}

impl PartitionKey {
    /// 時間 transform の開始時刻を返す。identity transform のキーでは `None` を返す。
    pub fn time_window(self) -> Option<u64> {
        match self {
            Self::TimeWindow(partition_start_ms) => Some(partition_start_ms),
            Self::Identity(_) => None,
        }
    }

    /// identity transform の値を返す。時間 transform のキーでは `None` を返す。
    pub fn identity_value(self) -> Option<i64> {
        match self {
            Self::Identity(value) => Some(value),
            Self::TimeWindow(_) => None,
        }
    }

    /// identity transform のキーかどうかを返す。
    pub fn is_identity(self) -> bool {
        matches!(self, Self::Identity(_))
    }

    /// 保存パスに使う、パーティションのディレクトリ名を返す。
    ///
    /// 時間 transform では開始時刻の 10 進表記、identity transform では
    /// `i64_` に続く Int64 の two's complement の 16 桁 16 進表記である。負の値も
    /// 16 桁で表現でき、文字列から元の値へ一意に戻せる。
    pub(crate) fn directory_name(self) -> String {
        match self {
            Self::TimeWindow(partition_start_ms) => format!("{partition_start_ms}"),
            Self::Identity(value) => format!("i64_{:016x}", value as u64),
        }
    }
}

/// パーティションの値を取り出すソース。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionSource {
    /// 行を受け付けた時刻から作る合成 timestamp カラム。
    ReceivedTime,
    /// ユーザーのカラムの位置 (0 始まり)。
    UserColumn(usize),
}

/// テーブルごとの、行をパーティションへ振り分ける方法。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    source: PartitionSource,
    transform: PartitionTransform,
}

impl PartitionSpec {
    /// 受け付けた時刻の時間 transform で分ける spec を作る。
    pub fn time(transform: PartitionTransform) -> Self {
        Self {
            source: PartitionSource::ReceivedTime,
            transform,
        }
    }

    /// ユーザーのカラムの Int64 値で分ける identity transform の spec を作る。
    pub fn identity(column_index: usize) -> Self {
        Self {
            source: PartitionSource::UserColumn(column_index),
            transform: PartitionTransform::Identity,
        }
    }

    /// パーティションの値のソースを返す。
    pub fn source(&self) -> PartitionSource {
        self.source
    }

    /// Iceberg の transform を返す。
    pub fn transform(&self) -> PartitionTransform {
        self.transform
    }

    /// identity transform で分ける spec かどうかを返す。
    pub fn is_identity(&self) -> bool {
        self.source != PartitionSource::ReceivedTime
    }

    /// identity transform のソースのカラムの位置を返す。時間 transform では `None` を返す。
    pub fn source_column(&self) -> Option<usize> {
        match self.source {
            PartitionSource::ReceivedTime => None,
            PartitionSource::UserColumn(index) => Some(index),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PartitionKey, PartitionSpec};
    use crate::iceberg::schema::PartitionTransform;

    /// 時間 transform のキーは 10 進数の開始時刻になる。
    #[test]
    fn time_window_key_uses_the_decimal_start() {
        let key = PartitionKey::TimeWindow(3_600_000);
        assert_eq!(key.directory_name(), "3600000");
        assert_eq!(key.time_window(), Some(3_600_000));
        assert_eq!(key.identity_value(), None);
        assert!(!key.is_identity());
    }

    /// identity transform のキーは、負の値も含めて 16 桁の 16 進数になる。
    #[test]
    fn identity_key_uses_the_twos_complement_hex() {
        assert_eq!(
            PartitionKey::Identity(0).directory_name(),
            "i64_0000000000000000"
        );
        assert_eq!(
            PartitionKey::Identity(1).directory_name(),
            "i64_0000000000000001"
        );
        assert_eq!(
            PartitionKey::Identity(-1).directory_name(),
            "i64_ffffffffffffffff"
        );
        assert_eq!(
            PartitionKey::Identity(i64::MIN).directory_name(),
            "i64_8000000000000000"
        );
        assert_eq!(
            PartitionKey::Identity(i64::MAX).directory_name(),
            "i64_7fffffffffffffff"
        );
        assert_eq!(PartitionKey::Identity(-1).identity_value(), Some(-1));
        assert_eq!(PartitionKey::Identity(-1).time_window(), None);
        assert!(PartitionKey::Identity(-1).is_identity());
    }

    /// spec はソースと transform の組で、identity かどうかを取り違えない。
    #[test]
    fn partition_spec_distinguishes_time_and_identity() {
        let time = PartitionSpec::time(PartitionTransform::Day);
        assert!(!time.is_identity());
        assert_eq!(time.transform(), PartitionTransform::Day);
        assert_eq!(time.source_column(), None);

        let identity = PartitionSpec::identity(2);
        assert!(identity.is_identity());
        assert_eq!(identity.transform(), PartitionTransform::Identity);
        assert_eq!(identity.source_column(), Some(2));
    }
}
