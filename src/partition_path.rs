//! 時間パーティションを持つセグメントのパスの組み立てと解釈を行う。
//!
//! ストアは `<root>/tables/<table>/partition_ms=<ms>/partition_start_ms=<epoch_ms>/` に
//! セグメントを置く。パーティションの幅をパスに含めるため、metadata を持たずに
//! ファイル一覧だけでパーティションの境界を復元できる。
use alloc::format;
use alloc::string::String;
use alloc::string::ToString;

/// すべてのテーブルを置くディレクトリの名前。
const TABLES_DIRECTORY: &str = "tables";

/// 確定済みのセグメントの拡張子。
const SEGMENT_EXTENSION: &str = ".parquet";

/// 書き込み中のセグメントの接尾辞。
const INCOMPLETE_SUFFIX: &str = ".tmp";

/// パーティションの幅を表すディレクトリ名の接頭辞。
const PARTITION_MS_PREFIX: &str = "partition_ms=";

/// パーティションの開始時刻を表すディレクトリ名の接頭辞。
const PARTITION_START_MS_PREFIX: &str = "partition_start_ms=";

/// テーブル名として使える最大の長さ (バイト)。
const MAX_NAME_LEN: usize = 64;

/// セグメントのパスを解釈した結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedSegmentPath<'a> {
    /// テーブル名。
    pub(crate) table: &'a str,
    /// パーティションの幅 (ミリ秒)。
    pub(crate) partition_ms: u64,
    /// パーティションの開始時刻 (エポックミリ秒)。
    pub(crate) partition_start_ms: u64,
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

/// パーティションのディレクトリのパスを返す。
pub(crate) fn partition_directory(
    table: &str,
    partition_ms: u64,
    partition_start_ms: u64,
) -> String {
    format!(
        "{TABLES_DIRECTORY}/{table}/{PARTITION_MS_PREFIX}{partition_ms}/{PARTITION_START_MS_PREFIX}{partition_start_ms}"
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
pub(crate) fn segment_path(
    table: &str,
    partition_ms: u64,
    partition_start_ms: u64,
    sequence: u64,
) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition_ms, partition_start_ms),
        segment_file_name(sequence, sequence, false)
    )
}

/// 書き込み中のセグメントのパスを返す。
pub(crate) fn incomplete_segment_path(
    table: &str,
    partition_ms: u64,
    partition_start_ms: u64,
    sequence: u64,
) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition_ms, partition_start_ms),
        segment_file_name(sequence, sequence, true)
    )
}

/// 連番が `first` から `last` までのセグメントをまとめたパスを返す。
///
/// `first` は `last` より小さくなければならない。
pub(crate) fn compacted_segment_path(
    table: &str,
    partition_ms: u64,
    partition_start_ms: u64,
    first: u64,
    last: u64,
) -> String {
    debug_assert!(
        first < last,
        "never happens: a compacted segment covers at least two sequences"
    );
    format!(
        "{}/{}",
        partition_directory(table, partition_ms, partition_start_ms),
        segment_file_name(first, last, false)
    )
}

/// まとめたセグメントの、書き込み中のパスを返す。
pub(crate) fn incomplete_compacted_segment_path(
    table: &str,
    partition_ms: u64,
    partition_start_ms: u64,
    first: u64,
    last: u64,
) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition_ms, partition_start_ms),
        segment_file_name(first, last, true)
    )
}

/// 旧 4 要素レイアウトのセグメントのパスかどうかを返す。
///
/// 旧レイアウトは `tables/<table>/<旧レイアウトのディレクトリ>/<segment>` にセグメントを置いていた。
/// 新しいレイアウトのパスは 5 要素以上になるため、ここには一致しない。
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

/// パスを時間パーティションのセグメントのパスとして解釈する。
///
/// この形式に合わないパスには `None` を返す。`partition_ms` が 0 のパスも受け付けない。
pub(crate) fn parse_segment_path(path: &str) -> Option<ParsedSegmentPath<'_>> {
    let mut parts = path.split('/');
    let (Some(root), Some(table), Some(partition_ms), Some(partition_start_ms), Some(file), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return None;
    };
    if root != TABLES_DIRECTORY || !is_valid_name(table) {
        return None;
    }
    let partition_ms = partition_ms
        .strip_prefix(PARTITION_MS_PREFIX)
        .and_then(parse_canonical_number)?;
    if partition_ms == 0 {
        return None;
    }
    let partition_start_ms = partition_start_ms
        .strip_prefix(PARTITION_START_MS_PREFIX)
        .and_then(parse_canonical_number)?;
    let (sequence, last_sequence, incomplete) = parse_segment_file(file)?;
    Some(ParsedSegmentPath {
        table,
        partition_ms,
        partition_start_ms,
        sequence,
        last_sequence,
        incomplete,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        compacted_segment_path, incomplete_compacted_segment_path, incomplete_segment_path,
        is_legacy_path, parse_segment_path, partition_directory, segment_path,
    };

    #[test]
    fn segment_path_round_trip() {
        let path = segment_path("rtc_stats", 3_600_000, 0, 3);
        assert_eq!(
            path,
            "tables/rtc_stats/partition_ms=3600000/partition_start_ms=0/000003.parquet"
        );
        assert_eq!(
            partition_directory("rtc_stats", 3_600_000, 0),
            "tables/rtc_stats/partition_ms=3600000/partition_start_ms=0"
        );
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.table, "rtc_stats");
        assert_eq!(parsed.partition_ms, 3_600_000);
        assert_eq!(parsed.partition_start_ms, 0);
        assert_eq!(parsed.sequence, 3);
        assert_eq!(parsed.last_sequence, 3);
        assert!(!parsed.incomplete);
    }

    #[test]
    fn range_and_incomplete_paths_round_trip() {
        let path = incomplete_compacted_segment_path("rtc_stats", 1_000, 2_000, 3, 5);
        assert_eq!(
            path,
            "tables/rtc_stats/partition_ms=1000/partition_start_ms=2000/000003-000005.parquet.tmp"
        );
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.partition_start_ms, 2_000);
        assert_eq!(parsed.sequence, 3);
        assert_eq!(parsed.last_sequence, 5);
        assert!(parsed.incomplete);

        assert_eq!(
            compacted_segment_path("rtc_stats", 1_000, 2_000, 3, 5),
            "tables/rtc_stats/partition_ms=1000/partition_start_ms=2000/000003-000005.parquet"
        );
        assert_eq!(
            incomplete_segment_path("rtc_stats", 1_000, 2_000, 7),
            "tables/rtc_stats/partition_ms=1000/partition_start_ms=2000/000007.parquet.tmp"
        );
    }

    #[test]
    fn legacy_layout_is_detected() {
        assert!(is_legacy_path("tables/rtc_stats/legacy/000000.parquet"));
        assert!(is_legacy_path(
            "tables/rtc_stats/partition_start_ms=0/000000.parquet.tmp"
        ));
        assert!(!is_legacy_path(
            "tables/rtc_stats/partition_ms=1000/partition_start_ms=0/000000.parquet"
        ));
        assert!(!is_legacy_path("tables/rtc_stats/notes.txt"));
    }

    #[test]
    fn invalid_paths_are_rejected() {
        assert!(parse_segment_path("_ake/metadata.json").is_none());
        assert!(
            parse_segment_path("tables/rtc_stats/partition_start_ms=1000/000000.parquet").is_none()
        );
        assert!(
            parse_segment_path(
                "tables/has=equals/partition_ms=1000/partition_start_ms=0/000000.parquet"
            )
            .is_none()
        );
        assert!(
            parse_segment_path(
                "tables/rtc_stats/partition_ms=0/partition_start_ms=0/000000.parquet"
            )
            .is_none()
        );
        assert!(
            parse_segment_path(
                "tables/rtc_stats/partition_ms=1000/partition_start_ms=-1/000000.parquet"
            )
            .is_none()
        );
        // 先頭に 0 を付けたパーティションのディレクトリは、削除先を一意にできないため拒否する
        assert!(
            parse_segment_path(
                "tables/rtc_stats/partition_ms=03600000/partition_start_ms=0/000000.parquet"
            )
            .is_none()
        );
        assert!(
            parse_segment_path(
                "tables/rtc_stats/partition_ms=1000/partition_start_ms=000/000000.parquet"
            )
            .is_none()
        );
        assert!(
            parse_segment_path(
                "tables/rtc_stats/partition_ms=1000/partition_start_ms=0/000000.parquet/extra"
            )
            .is_none()
        );
    }
}
