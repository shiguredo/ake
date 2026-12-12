//! パーティションを持つセグメントのパスの組み立てと解釈を行う。
//!
//! ストアは `<root>/tables/<table>/p/<partition>/` にセグメントを置く。
//! `<partition>` はパーティションキーを表す不透明な名前であり、時間 transform では
//! 開始時刻の 10 進表記 (`3600000`)、identity transform では `i64_` に続く Int64 の
//! two's complement の 16 桁 16 進表記 (`i64_ffffffffffffffff`)、String の identity
//! transform では `s_` に続く UTF-8 バイト列の URL-safe base64 (パディングなし)
//! (`s_44GC`、空文字列は `s_`) である。bucket transform は `bucket_` に続く 10 進表記
//! (`bucket_3`)、truncate transform は `trunc_` に続く 16 桁の 16 進表記
//! (`trunc_fffffffffffffff6`)、void transform は `void`、値 transform のソースが NULL で
//! ある行のパーティションは `null` である。
//! パスは不透明な保存形式であり、時間 transform のパーティションの幅はパスに含めない。
//! 幅はストアの設定 (`partition_ms`) から取る。Iceberg の読み手は manifest を使うため、
//! パスの形には依存しない。
use alloc::format;
use alloc::string::String;
use alloc::string::ToString;

use crate::partition::PartitionKey;

/// すべてのテーブルを置くディレクトリの名前。
const TABLES_DIRECTORY: &str = "tables";

/// パーティションのディレクトリをまとめるディレクトリの名前。
///
/// パーティションキーだけを持つ不透明な名前であり、Hive 形式 (`key=value`) ではない。
const PARTITION_DIRECTORY: &str = "p";

/// identity transform のパーティションのディレクトリ名の接頭辞。
const IDENTITY_PREFIX: &str = "i64_";

/// identity transform のパーティションのディレクトリ名に使う 16 進表記の桁数。
///
/// Int64 を two's complement で表すため、常に 16 桁である。
const IDENTITY_DIGITS: usize = 16;

/// String の identity transform のパーティションのディレクトリ名の接頭辞。
const STRING_IDENTITY_PREFIX: &str = "s_";

/// bucket transform のパーティションのディレクトリ名の接頭辞。
const BUCKET_PREFIX: &str = "bucket_";

/// truncate transform のパーティションのディレクトリ名の接頭辞。
const TRUNCATE_PREFIX: &str = "trunc_";

/// void transform のパーティションのディレクトリ名。
const VOID_COMPONENT: &str = "void";

/// 値 transform のソースが NULL である行のパーティションのディレクトリ名。
///
/// void transform の `void` とは別の名前であり、両方を取り違えない。
const NULL_COMPONENT: &str = "null";

/// 確定済みのセグメントの拡張子。
const SEGMENT_EXTENSION: &str = ".parquet";

/// 書き込み中のセグメントの接尾辞。
const INCOMPLETE_SUFFIX: &str = ".tmp";

/// テーブル名として使える最大の長さ (バイト)。
const MAX_NAME_LEN: usize = 64;

/// セグメントのパスを解釈した結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedSegmentPath<'a> {
    /// テーブル名。
    pub(crate) table: &'a str,
    /// パーティションキー。
    pub(crate) partition: PartitionKey,
    /// パーティションの中での連番。まとめたセグメントでは、範囲の最初の連番。
    pub(crate) sequence: u64,
    /// まとめた範囲の最後の連番。まとめていなければ `sequence` と同じである。
    pub(crate) last_sequence: u64,
    /// 書き込み中のまま残された不完全なセグメントかどうか。
    pub(crate) incomplete: bool,
}

/// テーブル名として使える名前かどうかを返す。
///
/// どのストレージでもそのままファイル名として使えるように、
/// 1 バイト以上 64 バイト以下の ASCII 英数字・`_`・`-` だけを許可する。
pub(crate) fn is_valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// 数字だけからなる文字列を整数として解釈する。
///
/// 符号や空白を受け付けないよう、数字だけであることを確かめてから数値にする。
fn parse_number(digits: &str) -> Option<u64> {
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// 先頭に 0 を付けない、正規の表現の数字だけを受け付ける。
///
/// パーティションのディレクトリ名に使う。削除するディレクトリを一意にするためである。
fn parse_canonical_number(digits: &str) -> Option<u64> {
    let value = parse_number(digits)?;
    if value.to_string() != digits {
        return None;
    }
    Some(value)
}

/// identity transform のパーティションのディレクトリ名を、Int64 の値として解釈する。
///
/// 常に 16 桁の小文字 16 進数であり、書き出した名前と一致する場合だけ受け付ける。
/// 先頭に 0 を付けた別の表現や大文字を受け付けると、同じパーティションのディレクトリが
/// 2 つできてしまうためである。
fn parse_identity_value(component: &str) -> Option<i64> {
    let digits = component.strip_prefix(IDENTITY_PREFIX)?;
    if digits.len() != IDENTITY_DIGITS
        || !digits
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    let value = u64::from_str_radix(digits, 16).ok()?;
    let value = value as i64;
    // 正規の表現だけを受け付ける
    if PartitionKey::Identity(value).directory_name() != component {
        return None;
    }
    Some(value)
}

/// truncate transform のパーティションのディレクトリ名を、Int64 の値として解釈する。
///
/// identity transform と同じく、常に 16 桁の小文字 16 進数であり、書き出した名前と一致する
/// 場合だけ受け付ける。
fn parse_truncated_value(component: &str) -> Option<i64> {
    let digits = component.strip_prefix(TRUNCATE_PREFIX)?;
    if digits.len() != IDENTITY_DIGITS
        || !digits
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    let value = u64::from_str_radix(digits, 16).ok()?;
    let value = value as i64;
    // 正規の表現だけを受け付ける
    if PartitionKey::Truncated(value).directory_name() != component {
        return None;
    }
    Some(value)
}

/// String の identity transform のパーティションのディレクトリ名を、元の文字列として解釈する。
///
/// `s_` に続く URL-safe base64 (パディングなし) を厳密に復号し、UTF-8 として読める場合だけ
/// 受け付ける。復号したバイト列を符号化し直した結果が、書き出した名前と一致することも
/// 確かめる。同じ文字列を表す別のディレクトリが 2 つできないようにするためである。
fn parse_string_identity_value(component: &str) -> Option<String> {
    let encoded = component.strip_prefix(STRING_IDENTITY_PREFIX)?;
    let bytes = crate::base64url::decode(encoded)?;
    // 復号したバイト列が UTF-8 でなければ、元の String の値にならない
    let value = core::str::from_utf8(&bytes).ok()?;
    // 書き出した名前と一致する場合だけ受け付ける。空文字列も受け付ける
    if PartitionKey::StringIdentity(value.to_string()).directory_name() != component {
        return None;
    }
    Some(value.to_string())
}

/// bucket transform のパーティションのディレクトリ名を、u32 の値として解釈する。
///
/// 先頭に 0 を付けない 10 進表記だけを受け付ける。
fn parse_bucket_value(component: &str) -> Option<u32> {
    let digits = component.strip_prefix(BUCKET_PREFIX)?;
    if digits.is_empty()
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return None;
    }
    digits.parse().ok()
}

/// パーティションのディレクトリ名を、パーティションキーとして解釈する。
fn parse_partition_key(component: &str) -> Option<PartitionKey> {
    if component == VOID_COMPONENT {
        return Some(PartitionKey::Void);
    }
    if component == NULL_COMPONENT {
        return Some(PartitionKey::Null);
    }
    if let Some(value) = parse_bucket_value(component) {
        return Some(PartitionKey::Bucket(value));
    }
    if let Some(value) = parse_truncated_value(component) {
        return Some(PartitionKey::Truncated(value));
    }
    if let Some(value) = parse_identity_value(component) {
        return Some(PartitionKey::Identity(value));
    }
    if let Some(value) = parse_string_identity_value(component) {
        return Some(PartitionKey::StringIdentity(value));
    }
    parse_canonical_number(component).map(PartitionKey::TimeWindow)
}

/// パーティションのディレクトリのパスを返す。
pub(crate) fn partition_directory(table: &str, partition: &PartitionKey) -> String {
    format!(
        "{TABLES_DIRECTORY}/{table}/{PARTITION_DIRECTORY}/{}",
        partition.directory_name()
    )
}

/// セグメントのファイル名を組み立てる。
fn segment_file_name(first_sequence: u64, last_sequence: u64, incomplete: bool) -> String {
    let stem = if first_sequence == last_sequence {
        format!("{first_sequence:06}")
    } else {
        format!("{first_sequence:06}-{last_sequence:06}")
    };
    let suffix = if incomplete { INCOMPLETE_SUFFIX } else { "" };
    format!("{stem}{SEGMENT_EXTENSION}{suffix}")
}

/// 確定済みセグメントのパスを返す。
pub(crate) fn segment_path(table: &str, partition: &PartitionKey, sequence: u64) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition),
        segment_file_name(sequence, sequence, false)
    )
}

/// 書き込み中のセグメントのパスを返す。
pub(crate) fn incomplete_segment_path(
    table: &str,
    partition: &PartitionKey,
    sequence: u64,
) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition),
        segment_file_name(sequence, sequence, true)
    )
}

/// 連番が `first` から `last` までのセグメントをまとめたパスを返す。
///
/// `first` は `last` より小さくなければならない。
pub(crate) fn compacted_segment_path(
    table: &str,
    partition: &PartitionKey,
    first: u64,
    last: u64,
) -> String {
    debug_assert!(
        first < last,
        "never happens: a compacted segment covers at least two sequences"
    );
    format!(
        "{}/{}",
        partition_directory(table, partition),
        segment_file_name(first, last, false)
    )
}

/// まとめたセグメントの、書き込み中のパスを返す。
pub(crate) fn incomplete_compacted_segment_path(
    table: &str,
    partition: &PartitionKey,
    first: u64,
    last: u64,
) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition),
        segment_file_name(first, last, true)
    )
}

/// 旧 4 要素レイアウトのセグメントのパスかどうかを返す。
///
/// 旧レイアウトは `tables/<table>/<旧レイアウトのディレクトリ>/<segment>` にセグメントを置いていた。
/// 新しいレイアウトのパスは `tables/<table>/p/<partition>/<segment>` の 5 要素である
/// ため、ここには一致しない。
pub(crate) fn is_legacy_path(path: &str) -> bool {
    let mut parts = path.split('/');
    let (Some(root), Some(table), Some(_legacy_component), Some(file), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    root == TABLES_DIRECTORY && is_valid_name(table) && parse_segment_file(file).is_some()
}

/// セグメントのファイル名を解釈する。
fn parse_segment_file(file: &str) -> Option<(u64, u64, bool)> {
    let (file, incomplete) = match file.strip_suffix(INCOMPLETE_SUFFIX) {
        Some(file) => (file, true),
        None => (file, false),
    };
    let stem = file.strip_suffix(SEGMENT_EXTENSION)?;
    match stem.split_once('-') {
        None => {
            let sequence = parse_number(stem)?;
            Some((sequence, sequence, incomplete))
        }
        Some((first, last)) => {
            let first = parse_number(first)?;
            let last = parse_number(last)?;
            // まとめたセグメントは 2 つ以上の連番を含む
            if first >= last {
                return None;
            }
            Some((first, last, incomplete))
        }
    }
}

/// パスをパーティションを持つセグメントのパスとして解釈する。
///
/// この形式に合わないパスには `None` を返す。時間 transform のパーティションの幅は
/// パスから読み取らない。
pub(crate) fn parse_segment_path(path: &str) -> Option<ParsedSegmentPath<'_>> {
    let mut parts = path.split('/');
    let (Some(root), Some(table), Some(partition_directory), Some(partition), Some(file), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return None;
    };
    if root != TABLES_DIRECTORY
        || !is_valid_name(table)
        || partition_directory != PARTITION_DIRECTORY
    {
        return None;
    }
    let partition = parse_partition_key(partition)?;
    let (sequence, last_sequence, incomplete) = parse_segment_file(file)?;
    Some(ParsedSegmentPath {
        table,
        partition,
        sequence,
        last_sequence,
        incomplete,
    })
}

#[cfg(test)]
mod tests {
    use alloc::format;
    use alloc::string::String;
    use alloc::string::ToString;

    use super::{
        compacted_segment_path, incomplete_compacted_segment_path, incomplete_segment_path,
        is_legacy_path, parse_segment_path, partition_directory, segment_path,
    };
    use crate::partition::PartitionKey;

    #[test]
    fn segment_path_round_trip() {
        let path = segment_path("rtc_stats", &PartitionKey::TimeWindow(0), 3);
        assert_eq!(path, "tables/rtc_stats/p/0/000003.parquet");
        assert_eq!(
            partition_directory("rtc_stats", &PartitionKey::TimeWindow(0)),
            "tables/rtc_stats/p/0"
        );
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.table, "rtc_stats");
        assert_eq!(parsed.partition, PartitionKey::TimeWindow(0));
        assert_eq!(parsed.sequence, 3);
        assert_eq!(parsed.last_sequence, 3);
        assert!(!parsed.incomplete);
    }

    #[test]
    fn range_and_incomplete_paths_round_trip() {
        let partition = PartitionKey::TimeWindow(2_000);
        let path = incomplete_compacted_segment_path("rtc_stats", &partition, 3, 5);
        assert_eq!(path, "tables/rtc_stats/p/2000/000003-000005.parquet.tmp");
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.partition, partition);
        assert_eq!(parsed.sequence, 3);
        assert_eq!(parsed.last_sequence, 5);
        assert!(parsed.incomplete);

        assert_eq!(
            compacted_segment_path("rtc_stats", &partition, 3, 5),
            "tables/rtc_stats/p/2000/000003-000005.parquet"
        );
        assert_eq!(
            incomplete_segment_path("rtc_stats", &partition, 7),
            "tables/rtc_stats/p/2000/000007.parquet.tmp"
        );
    }

    /// identity transform のパーティションは、負の値も含めてパスと値が往復する。
    #[test]
    fn identity_paths_round_trip() {
        for (value, component) in [
            (0_i64, "i64_0000000000000000"),
            (1, "i64_0000000000000001"),
            (-1, "i64_ffffffffffffffff"),
            (i64::MIN, "i64_8000000000000000"),
            (i64::MAX, "i64_7fffffffffffffff"),
        ] {
            let partition = PartitionKey::Identity(value);
            assert_eq!(
                partition_directory("events", &partition),
                format!("tables/events/p/{component}")
            );
            let path = segment_path("events", &partition, 2);
            assert_eq!(path, format!("tables/events/p/{component}/000002.parquet"));
            let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
            assert_eq!(parsed.partition, partition);
            assert_eq!(parsed.sequence, 2);
            assert!(!parsed.incomplete);
        }
    }

    /// bucket / truncate / void のパスも、値と往復する。
    #[test]
    fn value_partition_paths_round_trip() {
        for (partition, component) in [
            (PartitionKey::Bucket(0), "bucket_0"),
            (PartitionKey::Bucket(3), "bucket_3"),
            (PartitionKey::Bucket(u32::MAX), "bucket_4294967295"),
            (PartitionKey::Truncated(0), "trunc_0000000000000000"),
            (PartitionKey::Truncated(-10), "trunc_fffffffffffffff6"),
            (PartitionKey::Truncated(i64::MIN), "trunc_8000000000000000"),
            (PartitionKey::Truncated(i64::MAX), "trunc_7fffffffffffffff"),
            (PartitionKey::Void, "void"),
            (PartitionKey::Null, "null"),
        ] {
            assert_eq!(
                partition_directory("events", &partition),
                format!("tables/events/p/{component}")
            );
            let path = segment_path("events", &partition, 4);
            assert_eq!(path, format!("tables/events/p/{component}/000004.parquet"));
            let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
            assert_eq!(parsed.partition, partition);
            assert_eq!(parsed.sequence, 4);
        }
    }

    /// String の identity transform のパスは、Unicode と空文字列も含めて値と往復する。
    #[test]
    fn string_identity_paths_round_trip() {
        // 長い文字列も、値そのものをパスに含めずに表現できる
        let long = "x".repeat(100);
        for (value, component) in [
            // 空文字列は `s_` になり、値そのものはパスに現れない
            ("", "s_"),
            ("abc", "s_YWJj"),
            // `/` を含む値でも、保存パスの区切りにはならない
            ("a/b", "s_YS9i"),
            // Unicode の値も UTF-8 のバイト列として表現する
            ("あ", "s_44GC"),
            ("こんにちは 😀", "s_44GT44KT44Gr44Gh44GvIPCfmIA"),
            (
                long.as_str(),
                "s_eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eHh4eA",
            ),
        ] {
            let partition = PartitionKey::StringIdentity(value.to_string());
            assert_eq!(
                partition_directory("events", &partition),
                format!("tables/events/p/{component}")
            );
            let path = segment_path("events", &partition, 5);
            assert_eq!(path, format!("tables/events/p/{component}/000005.parquet"));
            let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
            assert_eq!(parsed.partition, partition);
            assert_eq!(parsed.sequence, 5);
            assert!(!parsed.incomplete);
        }
    }

    /// String の identity transform のディレクトリ名は、不正な base64 を受け付けない。
    #[test]
    fn invalid_string_identity_components_are_rejected() {
        for component in [
            // 標準の base64 の文字 (URL-safe ではない)
            "s_ab+c", "s_ab/c", // パディングは付けない
            "s_YQ==",
            // 4 で割って 1 余る長さはどのバイト列も表さない
            "s_A",
            // 末尾のビットが 0 でない表現は、同じ文字列の別の表現になる
            "s_Zh", "s_44G",
            // UTF-8 として読めないバイト列
            "s__w",
            // 接頭辞だけの `s_` は空文字列として正しいため、ここには入れない
        ] {
            let path = format!("tables/events/p/{component}/000000.parquet");
            assert!(
                parse_segment_path(&path).is_none(),
                "不正な名前を受け入れた: component={component}"
            );
        }
        // 空文字列は `s_` として正しく解釈する
        let parsed =
            parse_segment_path("tables/events/p/s_/000000.parquet").expect("空文字列として読める");
        assert_eq!(
            parsed.partition,
            PartitionKey::StringIdentity(String::new())
        );
    }

    #[test]
    fn legacy_layout_is_detected() {
        assert!(is_legacy_path("tables/rtc_stats/legacy/000000.parquet"));
        assert!(is_legacy_path(
            "tables/rtc_stats/partition_start_ms=0/000000.parquet.tmp"
        ));
        // 新しい 5 要素のレイアウトは旧レイアウトと取り違えない
        assert!(!is_legacy_path("tables/rtc_stats/p/0/000000.parquet"));
        assert!(!is_legacy_path(
            "tables/rtc_stats/p/i64_0000000000000000/000000.parquet"
        ));
        assert!(!is_legacy_path("tables/rtc_stats/notes.txt"));
    }

    #[test]
    fn invalid_paths_are_rejected() {
        assert!(parse_segment_path("_ake/metadata.json").is_none());
        assert!(
            parse_segment_path("tables/rtc_stats/partition_start_ms=1000/000000.parquet").is_none()
        );
        assert!(parse_segment_path("tables/has=equals/p/0/000000.parquet").is_none());
        // Hive 形式の旧パスは、パーティションのディレクトリが `p` ではないため受け付けない
        assert!(
            parse_segment_path(
                "tables/rtc_stats/partition_ms=0/partition_start_ms=0/000000.parquet"
            )
            .is_none()
        );
        assert!(parse_segment_path("tables/rtc_stats/p/-1/000000.parquet").is_none());
        // 先頭に 0 を付けたパーティションのディレクトリは、削除先を一意にできないため拒否する
        assert!(parse_segment_path("tables/rtc_stats/p/03600000/000000.parquet").is_none());
        assert!(parse_segment_path("tables/rtc_stats/p/000/000000.parquet").is_none());
        // identity のディレクトリ名は、16 桁の小文字 16 進数だけを受け付ける
        assert!(parse_segment_path("tables/rtc_stats/p/i64_0/000000.parquet").is_none());
        assert!(
            parse_segment_path("tables/rtc_stats/p/i64_000000000000000A/000000.parquet").is_none()
        );
        assert!(
            parse_segment_path("tables/rtc_stats/p/i64_00000000000000000/000000.parquet").is_none()
        );
        assert!(
            parse_segment_path("tables/rtc_stats/p/i64_fffffffffffffff/000000.parquet").is_none()
        );
        // bucket のディレクトリ名は、先頭に 0 を付けない 10 進数だけを受け付ける
        assert!(parse_segment_path("tables/rtc_stats/p/bucket_/000000.parquet").is_none());
        assert!(parse_segment_path("tables/rtc_stats/p/bucket_00/000000.parquet").is_none());
        assert!(
            parse_segment_path("tables/rtc_stats/p/bucket_4294967296/000000.parquet").is_none()
        );
        assert!(parse_segment_path("tables/rtc_stats/p/bucket_-1/000000.parquet").is_none());
        // truncate のディレクトリ名は、16 桁の小文字 16 進数だけを受け付ける
        assert!(parse_segment_path("tables/rtc_stats/p/trunc_0/000000.parquet").is_none());
        assert!(
            parse_segment_path("tables/rtc_stats/p/trunc_FFFFFFFFFFFFFFFF/000000.parquet")
                .is_none()
        );
        assert!(
            parse_segment_path("tables/rtc_stats/p/trunc_00000000000000000/000000.parquet")
                .is_none()
        );
        // void のディレクトリ名は、完全に一致する場合だけ受け付ける
        assert!(parse_segment_path("tables/rtc_stats/p/void/000000.parquet").is_some());
        assert!(parse_segment_path("tables/rtc_stats/p/Void/000000.parquet").is_none());
        assert!(parse_segment_path("tables/rtc_stats/p/void_/000000.parquet").is_none());
        // NULL パーティションは `null` であり、void とは別のパーティションとして読む
        let null = parse_segment_path("tables/rtc_stats/p/null/000000.parquet")
            .expect("NULL パーティションとして読める");
        assert_eq!(null.partition, PartitionKey::Null);
        // 時間 transform の開始時刻として `null` を読むことはない
        assert_ne!(null.partition, PartitionKey::TimeWindow(0));
        assert!(parse_segment_path("tables/rtc_stats/p/Null/000000.parquet").is_none());
        assert!(parse_segment_path("tables/rtc_stats/p/null_/000000.parquet").is_none());
        assert!(parse_segment_path("tables/rtc_stats/p/0/000000.parquet/extra").is_none());
        assert!(parse_segment_path("tables/rtc_stats/q/0/000000.parquet").is_none());
    }
}
