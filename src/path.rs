//! セグメントのファイルパスの組み立てと解釈を行う。
//!
//! セグメントのファイル名は、セッションの中での連番である (`000003.parquet`)。
//! 複数のセグメントをまとめて書き直したセグメントは、まとめた連番の範囲を名前に持つ
//! (`000003-000010.parquet`)。範囲つきの名前のファイルがあれば、その範囲に含まれる
//! セグメントは置き換え済みであることが、ファイルの一覧だけから分かる。

use alloc::format;
use alloc::string::String;

/// すべてのテーブルを置くディレクトリの名前。
const TABLES_DIRECTORY: &str = "tables";

/// 確定済みのセグメントの拡張子。
const SEGMENT_EXTENSION: &str = ".parquet";

/// 書き込み中のセグメントの、確定済みのパスの後ろに付ける接尾辞。
const INCOMPLETE_SUFFIX: &str = ".tmp";

/// テーブル名やセッション名として使える最大の長さ (バイト)。
const MAX_NAME_LEN: usize = 64;

/// セグメントのパスを解釈した結果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedSegmentPath<'a> {
    /// テーブル名。
    pub(crate) table: &'a str,
    /// セッション名。
    pub(crate) session: &'a str,
    /// セッションの中での連番。まとめたセグメントでは、まとめた範囲の最初の連番。
    pub(crate) sequence: u64,
    /// まとめた範囲の最後の連番。まとめたセグメントでなければ `sequence` と同じである。
    pub(crate) last_sequence: u64,
    /// 書き込み中のまま残された不完全なセグメントかどうか。
    pub(crate) incomplete: bool,
}

/// テーブル名またはセッション名として使える名前かどうかを返す。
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

/// 確定済みのセグメントのパスを組み立てる。
pub(crate) fn segment_path(table: &str, session: &str, sequence: u64) -> String {
    format!("{TABLES_DIRECTORY}/{table}/{session}/{sequence:06}{SEGMENT_EXTENSION}")
}

/// 書き込み中のセグメントのパスを組み立てる。
pub(crate) fn incomplete_segment_path(table: &str, session: &str, sequence: u64) -> String {
    let mut path = segment_path(table, session, sequence);
    path.push_str(INCOMPLETE_SUFFIX);
    path
}

/// 連番が `first` から `last` までのセグメントをまとめた、確定済みのセグメントのパスを組み立てる。
///
/// `first` は `last` より小さくなければならない。
pub(crate) fn compacted_segment_path(table: &str, session: &str, first: u64, last: u64) -> String {
    debug_assert!(
        first < last,
        "never happens: a compacted segment covers at least two sequences"
    );
    format!("{TABLES_DIRECTORY}/{table}/{session}/{first:06}-{last:06}{SEGMENT_EXTENSION}")
}

/// まとめたセグメントの、書き込み中のパスを組み立てる。
pub(crate) fn incomplete_compacted_segment_path(
    table: &str,
    session: &str,
    first: u64,
    last: u64,
) -> String {
    let mut path = compacted_segment_path(table, session, first, last);
    path.push_str(INCOMPLETE_SUFFIX);
    path
}

/// 数字だけからなる文字列を連番として解釈する。
///
/// 符号や空白を受け付けないよう、数字だけであることを確かめてから数値にする。
fn parse_sequence(digits: &str) -> Option<u64> {
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// パスをセグメントのパスとして解釈する。
///
/// このエンジンが作るセグメントの形式に合わないパスには `None` を返す。
pub(crate) fn parse_segment_path(path: &str) -> Option<ParsedSegmentPath<'_>> {
    let mut parts = path.split('/');
    let (Some(root), Some(table), Some(session), Some(file), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return None;
    };
    if root != TABLES_DIRECTORY || !is_valid_name(table) || !is_valid_name(session) {
        return None;
    }

    let (file, incomplete) = match file.strip_suffix(INCOMPLETE_SUFFIX) {
        Some(file) => (file, true),
        None => (file, false),
    };
    let stem = file.strip_suffix(SEGMENT_EXTENSION)?;
    let (sequence, last_sequence) = match stem.split_once('-') {
        None => {
            let sequence = parse_sequence(stem)?;
            (sequence, sequence)
        }
        Some((first, last)) => {
            let first = parse_sequence(first)?;
            let last = parse_sequence(last)?;
            // まとめたセグメントは 2 つ以上の連番を含む。そうでない名前は、このエンジンは作らない
            if first >= last {
                return None;
            }
            (first, last)
        }
    };
    Some(ParsedSegmentPath {
        table,
        session,
        sequence,
        last_sequence,
        incomplete,
    })
}
