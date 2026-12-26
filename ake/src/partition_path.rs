//! パーティションを持つセグメントのパスの組み立てと解釈を行う。
//!
//! ストアは `<root>/tables/<table>/p/<partition>/` にセグメントを置く。
//! `<partition>` はパーティションキーを表す不透明な名前であり、時間 transform では
//! 開始時刻の 10 進表記 (`3600000`)、identity transform では `i64_` に続く Int64 の
//! two's complement の 16 桁 16 進表記 (`i64_ffffffffffffffff`)、String の identity
//! transform では `s_` に続く UTF-8 バイト列の URL-safe base64 (パディングなし)
//! (`s_44GC`、空文字列は `s_`) である。bucket transform は `bucket_` に続く 10 進表記
//! (`bucket_3`)、void transform は `void`、値 transform のソースが NULL である行の
//! パーティションは `null` である。
//!
//! 複数フィールドの spec では、各フィールドのコンポーネントの名前を `.` で結合する。
//! 時間 transform のコンポーネントには `t` の接頭辞を付け、コンポーネントの種類を
//! 明示する (`t3600000.s_YWJj`、`i64_0000000000000001.null`)。どのコンポーネントの表現も
//! `.` を含まないため、名前からコンポーネントを一意に切り分けられる。
//!
//! partition spec を変えたテーブルでは、spec 1 以降のパーティションのディレクトリ名の
//! 先頭に `v<specId>_` を付ける (`v1_t3600000.i64_0000000000000001`)。spec 0 は既存の
//! 保存パスとの互換性のために接頭辞を付けない。既存のどのコンポーネントの表現も `v` で
//! 始まらないため、接頭辞の有無で spec ID を一意に切り分けられる。
//!
//! パスは不透明な保存形式であり、時間 transform のパーティションの幅はパスに含めない。
//! 幅はテーブルの partition spec の時間 transform から取る。時間 transform の開始時刻は、
//! そのウィンドウの開始時刻でなければならない。Iceberg の読み手は manifest を使うため、
//! パスの形には依存しない。
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use base64ct::{Base64UrlUnpadded, Encoding};

use crate::partition::{
    COMPONENT_SEPARATOR, PartitionComponent, PartitionKey, PartitionSpec, PartitionSpecs,
    SPEC_ID_PREFIX,
};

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

/// パーティションのフィールドの最大の数。
///
/// 保存パスから解釈するコンポーネントの数を制限し、異常に長い名前を弾く。
pub(crate) const MAX_PARTITION_FIELDS: usize = 32;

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
    /// 書き直した出力が記録する、置き換え元の連番の範囲。
    ///
    /// 単一入力の書き直しは、出力に新しい連番を割り当てるため、連番の範囲だけでは
    /// 置き換え元を特定できない。また、その出力をさらにまとめた場合も、置き換え元は
    /// 出力の範囲の外に残る。再起動後に置き換え済みの入力を候補に戻さないため、
    /// ファイル名に置き換え元の範囲を記録する。それ以外のセグメントでは空である。
    pub(crate) replaced: Vec<(u64, u64)>,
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

/// セグメントの連番として、書き出した表現と一致する 6 桁以上の 0 詰め 10 進表記だけを受け付ける。
///
/// 書き出しは `format!("{value:06}")` であり、先頭に余分な 0 を付けた名前や 6 桁に満たない
/// 名前を受け付けると、同じ連番を表すパスが複数でき、復旧で同じセグメントを二重に扱う
/// 恐れがある。
fn parse_segment_sequence(digits: &str) -> Option<u64> {
    let value = parse_number(digits)?;
    // 書き出した名前と一致する表現だけを受け付ける
    if format!("{value:06}") != digits {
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
    if PartitionComponent::Identity(value).directory_name(false) != component {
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
    let bytes = Base64UrlUnpadded::decode_vec(encoded).ok()?;
    // 復号したバイト列が UTF-8 でなければ、元の String の値にならない
    let value = core::str::from_utf8(&bytes).ok()?;
    // 書き出した名前と一致する場合だけ受け付ける。空文字列も受け付ける
    if PartitionComponent::StringIdentity(value.to_string()).directory_name(false) != component {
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

/// パーティションのコンポーネントの名前を、1 つのコンポーネントとして解釈する。
///
/// `typed_time` は、時間 transform のコンポーネントに `t` の接頭辞が付いているかどうかで
/// ある。複合キーでは付いており、単一フィールドでは付いていない。解釈した結果を書き出した
/// 名前と一致させ、正規の表現だけを受け付ける。
fn parse_component(component: &str, typed_time: bool) -> Option<PartitionComponent> {
    let parsed = if component == VOID_COMPONENT {
        PartitionComponent::Void
    } else if component == NULL_COMPONENT {
        PartitionComponent::Null
    } else if let Some(value) = parse_bucket_value(component) {
        PartitionComponent::Bucket(value)
    } else if let Some(value) = parse_identity_value(component) {
        PartitionComponent::Identity(value)
    } else if let Some(value) = parse_string_identity_value(component) {
        PartitionComponent::StringIdentity(value)
    } else if typed_time {
        let value = parse_canonical_number(component.strip_prefix('t')?)?;
        PartitionComponent::TimeWindow(value)
    } else {
        // 単一フィールドでは、時間 transform のコンポーネントに接頭辞を付けない。
        // `t` で始まる名前を受け付けると、同じ値の別の表現が 2 つできてしまう
        if component.starts_with('t') {
            return None;
        }
        PartitionComponent::TimeWindow(parse_canonical_number(component)?)
    };
    // 書き出した名前と一致する場合だけ受け付ける
    if parsed.directory_name(typed_time) != component {
        return None;
    }
    Some(parsed)
}

/// パーティションのディレクトリ名から、spec ID の接頭辞を切り分ける。
///
/// 接頭辞は `v<specId>_` であり、spec ID は 1 以上で先頭に 0 を付けない 10 進表記だけを
/// 受け付ける。接頭辞が無い名前は spec 0 のパーティションである。戻り値は spec ID と、
/// 接頭辞を除いた残りの名前である。
fn split_spec_prefix(name: &str) -> Option<(u32, &str)> {
    if let Some(rest) = name.strip_prefix(SPEC_ID_PREFIX)
        && let Some((digits, suffix)) = rest.split_once('_')
        && !digits.is_empty()
        && digits.bytes().all(|byte| byte.is_ascii_digit())
    {
        let spec_id = parse_canonical_number(digits)?;
        // spec 0 は接頭辞を付けないため、`v0_` は書き出した名前ではない
        if spec_id == 0 {
            return None;
        }
        // 接頭辞だけの名前は、コンポーネントを持たない
        if suffix.is_empty() {
            return None;
        }
        return Some((u32::try_from(spec_id).ok()?, suffix));
    }
    // 接頭辞の形をしていない名前は、spec 0 のパーティションである
    Some((0, name))
}

/// パーティションのディレクトリ名を、パーティションキーとして解釈する。
///
/// 複合キーは型付きのコンポーネントを `.` で結合した名前であり、単一フィールドのキーは
/// 接頭辞の無い時間 transform のコンポーネントを含み得る。`.` を含む名前と含まない名前で
/// 解釈を分け、どちらの表現も一意に戻せるようにする。
fn parse_partition_key(name: &str) -> Option<PartitionKey> {
    let (spec_id, name) = split_spec_prefix(name)?;
    if name.contains(COMPONENT_SEPARATOR) {
        let mut components = Vec::new();
        for component in name.split(COMPONENT_SEPARATOR) {
            // 空のコンポーネントを含む名前は、書き出した名前と一致しない
            if component.is_empty() || components.len() >= MAX_PARTITION_FIELDS {
                return None;
            }
            components.push(parse_component(component, true)?);
        }
        // 区切りを含む以上、コンポーネントは 2 つ以上ある
        debug_assert!(
            components.len() >= 2,
            "never happens: the name has a separator"
        );
        Some(PartitionKey::in_spec(spec_id, components))
    } else {
        Some(PartitionKey::single_in_spec(
            spec_id,
            parse_component(name, false)?,
        ))
    }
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
    segment_file_name_with_replaced(first_sequence, last_sequence, &[], incomplete)
}

/// 置き換え元の連番の範囲を記録した、セグメントのファイル名を組み立てる。
fn segment_file_name_with_replaced(
    first_sequence: u64,
    last_sequence: u64,
    replaced: &[(u64, u64)],
    incomplete: bool,
) -> String {
    let mut stem = if first_sequence == last_sequence {
        format!("{first_sequence:06}")
    } else {
        format!("{first_sequence:06}-{last_sequence:06}")
    };
    for (first, last) in replaced {
        stem.push_str(&format!("-r{first}-{last}"));
    }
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

/// 単一の入力を書き直した確定済みセグメントのパスを返す。
pub(crate) fn rewritten_segment_path(
    table: &str,
    partition: &PartitionKey,
    sequence: u64,
    replaced: &[(u64, u64)],
) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition),
        segment_file_name_with_replaced(sequence, sequence, replaced, false)
    )
}

/// 単一の入力を書き直しているセグメントのパスを返す。
pub(crate) fn incomplete_rewritten_segment_path(
    table: &str,
    partition: &PartitionKey,
    sequence: u64,
    replaced: &[(u64, u64)],
) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition),
        segment_file_name_with_replaced(sequence, sequence, replaced, true)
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

/// 置き換え元の連番の範囲を記録した、まとめたセグメントのパスを返す。
pub(crate) fn compacted_segment_path_with_replaced(
    table: &str,
    partition: &PartitionKey,
    first: u64,
    last: u64,
    replaced: &[(u64, u64)],
) -> String {
    debug_assert!(
        first < last,
        "never happens: a compacted segment covers at least two sequences"
    );
    format!(
        "{}/{}",
        partition_directory(table, partition),
        segment_file_name_with_replaced(first, last, replaced, false)
    )
}

/// 置き換え元の連番の範囲を記録した、まとめたセグメントの書き込み中のパスを返す。
pub(crate) fn incomplete_compacted_segment_path_with_replaced(
    table: &str,
    partition: &PartitionKey,
    first: u64,
    last: u64,
    replaced: &[(u64, u64)],
) -> String {
    format!(
        "{}/{}",
        partition_directory(table, partition),
        segment_file_name_with_replaced(first, last, replaced, true)
    )
}

/// 旧レイアウトのセグメントのパスかどうかを返す。
///
/// 旧レイアウトは次の 2 つの形であり、どちらも `tables/<table>` の直下にパーティションの
/// ディレクトリを置いていた。新しいレイアウトのパスは
/// `tables/<table>/p/<partition>/<segment>` の 5 要素であるため、ここには一致しない。
///
/// - `tables/<table>/partition_start_ms=<ms>/<segment>` (4 要素)
/// - `tables/<table>/partition_ms=<ms>/partition_start_ms=<ms>/<segment>` (5 要素)
///
/// 移行は行わない。見つけた場合は復旧を失敗させ、黙ってデータを無視しない。
pub(crate) fn is_legacy_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    let (root, table, file) = match parts.as_slice() {
        [root, table, _component, file] => (root, table, file),
        [root, table, partition_ms, partition_start_ms, file] => {
            // 5 要素の旧レイアウトは、旧 Hive 形式の 2 つのディレクトリを順に持つ
            if !partition_ms.starts_with("partition_ms=")
                || !partition_start_ms.starts_with("partition_start_ms=")
            {
                return false;
            }
            (root, table, file)
        }
        _ => return false,
    };
    *root == TABLES_DIRECTORY && is_valid_name(table) && parse_segment_file(file).is_some()
}

/// セグメントのファイル名を解釈した結果。
struct ParsedSegmentFile {
    sequence: u64,
    last_sequence: u64,
    incomplete: bool,
    /// 置き換え元の連番の範囲。ファイル名に記録されていなければ空である。
    replaced: Vec<(u64, u64)>,
}

/// セグメントのファイル名を解釈する。
///
/// 単一の連番とまとめた範囲の両端は、書き出しと同じ 6 桁以上の 0 詰め 10 進表記だけを
/// 受け付ける。先頭に余分な 0 を付けた名前や桁数が足りない名前は、同じ連番の別の表現に
/// なるため拒否する。
///
/// 書き直した出力は、連番の範囲に続けて `-r<置き換え元の最初>-<置き換え元の最後>` を
/// 1 つ以上持つ。置き換え元の範囲は、再起動時に置き換え済みの入力を一覧から外すために
/// 使う。置き換え元の範囲は 0 を付けない 10 進表記だけを受け付ける。
fn parse_segment_file(file: &str) -> Option<ParsedSegmentFile> {
    let (file, incomplete) = match file.strip_suffix(INCOMPLETE_SUFFIX) {
        Some(file) => (file, true),
        None => (file, false),
    };
    let stem = file.strip_suffix(SEGMENT_EXTENSION)?;
    let (base, replaced_text) = match stem.split_once("-r") {
        Some((base, replaced)) => (base, Some(replaced)),
        None => (stem, None),
    };
    let (sequence, last_sequence) = match base.split_once('-') {
        None => {
            let sequence = parse_segment_sequence(base)?;
            (sequence, sequence)
        }
        Some((first, last)) => {
            let first = parse_segment_sequence(first)?;
            let last = parse_segment_sequence(last)?;
            // まとめたセグメントは 2 つ以上の連番を含む
            if first >= last {
                return None;
            }
            (first, last)
        }
    };
    let mut replaced = Vec::new();
    if let Some(mut rest) = replaced_text {
        loop {
            let (first, tail) = rest.split_once('-')?;
            let (last, next) = match tail.split_once("-r") {
                Some((last, next)) => (last, Some(next)),
                None => (tail, None),
            };
            let first = parse_canonical_number(first)?;
            let last = parse_canonical_number(last)?;
            if first > last {
                return None;
            }
            replaced.push((first, last));
            match next {
                Some(next) => rest = next,
                None => break,
            }
        }
    }
    Some(ParsedSegmentFile {
        sequence,
        last_sequence,
        incomplete,
        replaced,
    })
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
    let parsed = parse_segment_file(file)?;
    Some(ParsedSegmentPath {
        table,
        partition,
        sequence: parsed.sequence,
        last_sequence: parsed.last_sequence,
        incomplete: parsed.incomplete,
        replaced: parsed.replaced,
    })
}

/// 復旧で見つけたパーティションキーが、テーブルの spec と矛盾しないかどうかを返す。
///
/// コンポーネントの数を spec のフィールドの数と比べ、コンポーネントの種類を各フィールドの
/// transform と比べる。時間 transform のコンポーネントは、そのウィンドウの開始時刻に整列して
/// いなければならない。食い違ったまま書き込むと、コンパクションの対象を誤ったり、
/// パーティションの値を読み違えたりするため、復旧の時点で確かめる。
///
/// ソースのカラムの型は `schema` から取る。identity transform の Int64 と String は、
/// この型で区別する。
pub(crate) fn partition_matches_spec(
    partition: &PartitionKey,
    spec: &PartitionSpec,
    schema: &crate::iceberg::schema::ResolvedSchema,
) -> bool {
    let components = partition.components();
    if components.len() != spec.fields().len() {
        return false;
    }
    components
        .iter()
        .zip(spec.fields())
        .all(|(component, field)| match (component, field.transform()) {
            (PartitionComponent::TimeWindow(start_ms), transform) if transform.is_time() => {
                // 開始時刻は、その transform のウィンドウの開始時刻と一致しなければならない。
                // 幅の違う spec のパスを受け入れると、保持期間の判定を誤る。Iceberg の
                // manifest に書けるのは i64 の開始時刻と i32 の transform 値だけであるため、
                // その範囲に収まることも確かめる
                if *start_ms > i64::MAX as u64 {
                    return false;
                }
                if transform.time_window_start(*start_ms) != Some(*start_ms) {
                    return false;
                }
                let start_ms =
                    i64::try_from(*start_ms).expect("never fails: the start is at most i64::MAX");
                transform
                    .time_value(start_ms)
                    .is_some_and(|value| i32::try_from(value).is_ok())
            }
            (_, transform) if transform.is_time() => false,
            (PartitionComponent::Identity(_), transform) if transform.is_identity() => {
                source_type(schema, field) == Some(crate::parquet::schema::DataType::Int64)
            }
            (PartitionComponent::StringIdentity(_), transform) if transform.is_identity() => {
                source_type(schema, field) == Some(crate::parquet::schema::DataType::String)
            }
            (
                PartitionComponent::Bucket(value),
                crate::iceberg::schema::PartitionTransform::Bucket(buckets),
            ) => *value < buckets,
            (PartitionComponent::Void, crate::iceberg::schema::PartitionTransform::Void) => true,
            // NULL のコンポーネントは、NULL を取り得る値 transform のキーである
            (PartitionComponent::Null, transform) => matches!(
                transform,
                crate::iceberg::schema::PartitionTransform::Identity
                    | crate::iceberg::schema::PartitionTransform::Bucket(_)
            ),
            _ => false,
        })
}

/// 復旧で見つけたパーティションキーが、テーブルの spec の履歴と矛盾しないかどうかを返す。
///
/// パスから復元した spec ID の spec が履歴にあり、その spec とコンポーネントの並びが
/// 一致する場合だけ真になる。存在しない spec ID のパスを受け入れると、どの spec の
/// データか分からないまま公開してしまう。
pub(crate) fn partition_matches_specs(
    partition: &PartitionKey,
    specs: &PartitionSpecs,
    schema: &crate::iceberg::schema::ResolvedSchema,
) -> bool {
    specs
        .get(partition.spec_id())
        .is_some_and(|spec| partition_matches_spec(partition, spec, schema))
}

/// パーティションのフィールドのソースのカラムの型を返す。時間 transform では `None` を返す。
fn source_type(
    schema: &crate::iceberg::schema::ResolvedSchema,
    field: &crate::partition::PartitionField,
) -> Option<crate::parquet::schema::DataType> {
    let index = field.source_column()?;
    schema.fields().get(index).map(|field| field.data_type())
}

#[cfg(test)]
mod tests {
    use alloc::format;
    use alloc::string::String;
    use alloc::string::ToString;
    use alloc::vec;

    use super::{
        MAX_PARTITION_FIELDS, compacted_segment_path, compacted_segment_path_with_replaced,
        incomplete_compacted_segment_path_with_replaced, incomplete_rewritten_segment_path,
        incomplete_segment_path, is_legacy_path, parse_segment_path, partition_directory,
        partition_matches_spec, partition_matches_specs, rewritten_segment_path, segment_path,
    };
    use crate::iceberg::schema::{PartitionTransform, test_schema};
    use crate::parquet::schema::{DataType, Field};
    use crate::partition::{
        PartitionComponent, PartitionField, PartitionKey, PartitionSpec, PartitionSpecs,
    };

    #[test]
    fn segment_path_round_trip() {
        let path = segment_path("rtc_stats", &PartitionKey::time(0), 3);
        assert_eq!(path, "tables/rtc_stats/p/0/000003.parquet");
        assert_eq!(
            partition_directory("rtc_stats", &PartitionKey::time(0)),
            "tables/rtc_stats/p/0"
        );
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.table, "rtc_stats");
        assert_eq!(parsed.partition, PartitionKey::time(0));
        assert_eq!(parsed.sequence, 3);
        assert_eq!(parsed.last_sequence, 3);
        assert!(!parsed.incomplete);
    }

    #[test]
    fn range_and_incomplete_paths_round_trip() {
        let partition = PartitionKey::time(2_000);
        let path =
            incomplete_compacted_segment_path_with_replaced("rtc_stats", &partition, 3, 5, &[]);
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

    /// 単一の入力を書き直した出力のパスは、置き換え元の連番の範囲を往復する。
    #[test]
    fn rewritten_paths_round_trip() {
        let partition = PartitionKey::time(0);
        let path = rewritten_segment_path("events", &partition, 7, &[(3, 5)]);
        assert_eq!(path, "tables/events/p/0/000007-r3-5.parquet");
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.partition, partition);
        assert_eq!(parsed.sequence, 7);
        assert_eq!(parsed.last_sequence, 7);
        assert_eq!(parsed.replaced, vec![(3, 5)]);
        assert!(!parsed.incomplete);

        let path = incomplete_rewritten_segment_path("events", &partition, 8, &[(6, 6)]);
        assert_eq!(path, "tables/events/p/0/000008-r6-6.parquet.tmp");
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.sequence, 8);
        assert_eq!(parsed.replaced, vec![(6, 6)]);
        assert!(parsed.incomplete);

        // まとめた出力も、置き換え元の範囲を複数記録できる
        let path =
            compacted_segment_path_with_replaced("events", &partition, 7, 9, &[(3, 5), (6, 6)]);
        assert_eq!(path, "tables/events/p/0/000007-000009-r3-5-r6-6.parquet");
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.sequence, 7);
        assert_eq!(parsed.last_sequence, 9);
        assert_eq!(parsed.replaced, vec![(3, 5), (6, 6)]);

        let path =
            incomplete_compacted_segment_path_with_replaced("events", &partition, 7, 9, &[(3, 5)]);
        assert_eq!(path, "tables/events/p/0/000007-000009-r3-5.parquet.tmp");
    }

    /// 置き換え元の範囲が逆転している、または連番の桁数が足りないパスは拒否する。
    #[test]
    fn invalid_rewritten_paths_are_rejected() {
        for path in [
            "tables/events/p/0/000007-r5-3.parquet",
            "tables/events/p/0/000007-r03-5.parquet",
            "tables/events/p/0/000007-r3-5-r8-6.parquet",
        ] {
            assert!(
                parse_segment_path(path).is_none(),
                "不正なパスを受け付けた: path={path}"
            );
        }
    }

    /// セグメントの連番は、書き出した 6 桁以上の 0 詰め表記だけを受け付ける。
    ///
    /// 先頭に余分な 0 を付けた名前や桁数が足りない名前を受け付けると、同じ連番を表す
    /// パスが複数でき、復旧で同じセグメントを二重に扱う恐れがある。
    #[test]
    fn non_canonical_segment_sequences_are_rejected() {
        // 書き出した表現と一致する名前は受け付ける
        let single = parse_segment_path("tables/events/p/0/000000.parquet")
            .expect("6 桁の連番として解釈できる");
        assert_eq!(single.sequence, 0);
        assert_eq!(single.last_sequence, 0);
        let range = parse_segment_path("tables/events/p/0/000003-000005.parquet")
            .expect("6 桁の範囲として解釈できる");
        assert_eq!(range.sequence, 3);
        assert_eq!(range.last_sequence, 5);
        // 6 桁を超える連番は、0 詰めが不要になるため 7 桁以上になる
        let wide = parse_segment_path("tables/events/p/0/1000000.parquet")
            .expect("7 桁の連番として解釈できる");
        assert_eq!(wide.sequence, 1_000_000);

        // 先頭に余分な 0 を付けた名前、桁数が足りない名前、範囲の片側だけ余分な 0 を
        // 付けた名前、書き込み中のファイルの非正規な名前は、同じ連番の別の表現になるため
        // 拒否する
        for path in [
            "tables/events/p/0/0000000.parquet",
            "tables/events/p/0/3.parquet",
            "tables/events/p/0/0000003-000005.parquet",
            "tables/events/p/0/000003-0000005.parquet",
            "tables/events/p/0/0000000.parquet.tmp",
        ] {
            assert!(
                parse_segment_path(path).is_none(),
                "非正規の連番を受け入れた: path={path}"
            );
        }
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
            let partition = PartitionKey::identity(value);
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

    /// bucket / void のパスも、値と往復する。
    #[test]
    fn value_partition_paths_round_trip() {
        for (partition, component) in [
            (PartitionKey::bucket(0), "bucket_0"),
            (PartitionKey::bucket(3), "bucket_3"),
            (PartitionKey::bucket(u32::MAX), "bucket_4294967295"),
            (PartitionKey::void(), "void"),
            (PartitionKey::null(), "null"),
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
            let partition = PartitionKey::string_identity(value.to_string());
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
            "s_YQ==", // 空白はアルファベットにない
            "s_Y Q",
            // 4 で割って 1 余る長さはどのバイト列も表さない
            "s_A", "s_AAAAA",
            // 末尾のビットが 0 でない表現は、同じ文字列の別の表現になる
            "s_Zh", "s_44G", "s_Zm9", "s_Zm9vYh",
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
            PartitionKey::string_identity(String::new())
        );
    }

    /// 複数フィールドのパーティションは、型付きのコンポーネントの並びとして往復する。
    #[test]
    fn composite_paths_round_trip() {
        for (partition, component) in [
            (
                PartitionKey::new(vec![
                    PartitionComponent::TimeWindow(3_600_000),
                    PartitionComponent::StringIdentity(String::from("abc")),
                ]),
                "t3600000.s_YWJj",
            ),
            (
                PartitionKey::new(vec![
                    PartitionComponent::Identity(1),
                    PartitionComponent::Null,
                ]),
                "i64_0000000000000001.null",
            ),
            (
                PartitionKey::new(vec![
                    PartitionComponent::TimeWindow(0),
                    PartitionComponent::Bucket(3),
                ]),
                "t0.bucket_3",
            ),
            (
                PartitionKey::new(vec![
                    PartitionComponent::Bucket(3),
                    PartitionComponent::Void,
                ]),
                "bucket_3.void",
            ),
            (
                PartitionKey::new(vec![
                    PartitionComponent::StringIdentity(String::new()),
                    PartitionComponent::StringIdentity(String::from("あ")),
                ]),
                "s_.s_44GC",
            ),
        ] {
            assert_eq!(
                partition_directory("events", &partition),
                format!("tables/events/p/{component}")
            );
            let path = segment_path("events", &partition, 6);
            assert_eq!(path, format!("tables/events/p/{component}/000006.parquet"));
            let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
            assert_eq!(parsed.partition, partition);
            assert_eq!(parsed.table, "events");
            assert_eq!(parsed.sequence, 6);
        }
    }

    /// 複合パーティションの、不正なコンポーネントの組み合わせを拒否する。
    #[test]
    fn invalid_composite_components_are_rejected() {
        for component in [
            // 先頭と末尾の区切りは、空のコンポーネントになる
            ".t0",
            "t0.",
            "t0..bucket_1",
            // 複合キーの時間 transform のコンポーネントには、接頭辞が必要である
            "0.bucket_1",
            // 単一フィールドの時間 transform の接頭辞は付けない
            "t0",
            // 大文字を受け付けない
            "T0.bucket_1",
            // bucket の値は先頭に 0 を付けない
            "t0.bucket_01",
            // 未知のコンポーネント
            "t0.unknown",
            // 区切りだけの名前
            ".",
            // コンポーネントの数が上限を超える
            "t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0.t0",
        ] {
            let path = format!("tables/events/p/{component}/000000.parquet");
            assert!(
                parse_segment_path(&path).is_none(),
                "不正な名前を受け入れた: component={component}"
            );
        }
        // 上限ちょうどの数は受け付ける
        let components = vec!["t0"; MAX_PARTITION_FIELDS].join(".");
        assert!(
            parse_segment_path(&format!("tables/events/p/{components}/000000.parquet")).is_some(),
            "上限ちょうどのコンポーネント数を拒否した"
        );
    }

    /// spec ID を含むパスは、spec ID とパーティションキーを往復する。
    #[test]
    fn partition_paths_include_the_spec_id() {
        // spec 0 のパスは既存の形のままである
        assert_eq!(
            partition_directory("events", &PartitionKey::time(0)),
            "tables/events/p/0"
        );
        // spec 1 以降は `v<specId>_` の接頭辞が付く
        let key = PartitionKey::time_in_spec(1, 3_600_000);
        assert_eq!(
            partition_directory("events", &key),
            "tables/events/p/v1_3600000"
        );
        let path = segment_path("events", &key, 2);
        assert_eq!(path, "tables/events/p/v1_3600000/000002.parquet");
        let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
        assert_eq!(parsed.partition, key);
        assert_eq!(parsed.partition.spec_id(), 1);
        assert_eq!(parsed.partition.time_start_ms(), Some(3_600_000));

        // 複合キーでも spec ID が付く
        let composite = PartitionKey::in_spec(
            2,
            vec![
                PartitionComponent::TimeWindow(0),
                PartitionComponent::StringIdentity(String::from("abc")),
            ],
        );
        assert_eq!(
            partition_directory("events", &composite),
            "tables/events/p/v2_t0.s_YWJj"
        );
        let parsed = parse_segment_path("tables/events/p/v2_t0.s_YWJj/000000.parquet")
            .expect("複合キーとして解釈できる");
        assert_eq!(parsed.partition, composite);

        // spec 1 以降の値 transform のパスも往復する
        for (key, name) in [
            (
                PartitionKey::single_in_spec(1, PartitionComponent::Identity(-1)),
                "v1_i64_ffffffffffffffff",
            ),
            (
                PartitionKey::single_in_spec(3, PartitionComponent::Void),
                "v3_void",
            ),
            (
                PartitionKey::single_in_spec(4, PartitionComponent::Null),
                "v4_null",
            ),
        ] {
            assert_eq!(
                partition_directory("events", &key),
                format!("tables/events/p/{name}")
            );
            let path = format!("tables/events/p/{name}/000000.parquet");
            let parsed = parse_segment_path(&path).expect("セグメントとして解釈できる");
            assert_eq!(parsed.partition, key);
        }
    }

    /// spec ID の接頭辞として不正な名前は受け付けない。
    #[test]
    fn invalid_spec_id_prefixes_are_rejected() {
        for name in [
            // spec 0 は接頭辞を付けない
            "v0_0",
            // 先頭に 0 を付けた spec ID
            "v01_0",
            // 接頭辞だけでコンポーネントが無い
            "v1_",
            // 数値でない spec ID
            "vx_0",
            // 31 bit を超える spec ID (u32 に収まらない)
            "v4294967296_0",
        ] {
            let path = format!("tables/events/p/{name}/000000.parquet");
            assert!(
                parse_segment_path(&path).is_none(),
                "不正な spec ID を受け入れた: name={name}"
            );
        }
        // spec ID の上限に近い値も、正しく往復する
        let key = PartitionKey::time_in_spec(u32::MAX, 0);
        let path = segment_path("events", &key, 0);
        let parsed = parse_segment_path(&path).expect("上限の spec ID を解釈できる");
        assert_eq!(parsed.partition, key);
    }

    /// 復旧で見つけたパーティションは、spec ID の spec と突き合わせる。
    #[test]
    fn recovery_checks_the_spec_history() {
        let schema = test_schema(&[Field::new("label", DataType::String)]);
        let hourly = PartitionSpec::time(PartitionTransform::Hour);
        let by_label = PartitionSpec::identity(0);
        let specs = PartitionSpecs::new(vec![hourly, by_label], 1).expect("履歴は正しい");
        // spec 0 の時間 transform のキーは、履歴の spec 0 と一致する
        assert!(partition_matches_specs(
            &PartitionKey::time(0),
            &specs,
            &schema
        ));
        // spec 1 の String の identity transform のキーは、履歴の spec 1 と一致する
        assert!(partition_matches_specs(
            &PartitionKey::single_in_spec(1, PartitionComponent::StringIdentity(String::from("a"))),
            &specs,
            &schema
        ));
        // 履歴に無い spec ID のキーは受け付けない
        assert!(!partition_matches_specs(
            &PartitionKey::time_in_spec(2, 0),
            &specs,
            &schema
        ));
        // spec ID が合っていても、コンポーネントの種類が spec と違えば受け付けない
        assert!(!partition_matches_specs(
            &PartitionKey::single_in_spec(1, PartitionComponent::Identity(1)),
            &specs,
            &schema
        ));
    }

    /// 復旧で見つけたパーティションのコンポーネントは、spec のフィールドと突き合わせる。
    #[test]
    fn recovery_checks_the_components_against_the_spec() {
        let spec = PartitionSpec::new(vec![
            PartitionField::time(PartitionTransform::Hour),
            PartitionField::user_column(1, PartitionTransform::Identity),
        ]);
        let schema = test_schema(&[
            Field::new("id", DataType::Int64),
            Field::new("kind", DataType::String),
        ]);
        // String の identity transform のフィールドには、String のコンポーネントが対応する
        assert!(partition_matches_spec(
            &PartitionKey::new(vec![
                PartitionComponent::TimeWindow(0),
                PartitionComponent::StringIdentity(String::from("abc")),
            ]),
            &spec,
            &schema
        ));
        // NULL のコンポーネントは、どの値 transform のフィールドにも対応する
        assert!(partition_matches_spec(
            &PartitionKey::new(vec![
                PartitionComponent::TimeWindow(0),
                PartitionComponent::Null,
            ]),
            &spec,
            &schema
        ));
        // コンポーネントの数が違えば拒否する
        assert!(!partition_matches_spec(
            &PartitionKey::time(0),
            &spec,
            &schema
        ));
        // コンポーネントの種類がフィールドの transform と違えば拒否する
        assert!(!partition_matches_spec(
            &PartitionKey::new(vec![
                PartitionComponent::Identity(1),
                PartitionComponent::StringIdentity(String::from("abc")),
            ]),
            &spec,
            &schema
        ));
        // Int64 の identity transform のフィールドに String のコンポーネントは対応しない
        let int_spec = PartitionSpec::new(vec![
            PartitionField::time(PartitionTransform::Hour),
            PartitionField::user_column(1, PartitionTransform::Identity),
        ]);
        assert!(!partition_matches_spec(
            &PartitionKey::new(vec![
                PartitionComponent::TimeWindow(0),
                PartitionComponent::StringIdentity(String::from("abc")),
            ]),
            &int_spec,
            &test_schema(&[
                Field::new("id", DataType::Int64),
                Field::new("kind", DataType::Int64),
            ])
        ));
    }

    /// 復旧では、Iceberg に公開できない partition 値のパスを受け入れない。
    ///
    /// bucket の値は spec の N 未満でなければならず、時間 transform の開始時刻は i64 に、
    /// transform の値は i32 に収まらなければならない。これらを確かめないと、commit のたびに
    /// 失敗するパスを確定済みの一覧へ残してしまう。
    #[test]
    fn recovery_rejects_partition_values_that_cannot_be_published() {
        let schema = test_schema(&[Field::new("id", DataType::Int64)]);

        // bucket の値は、spec の N 未満でなければならない
        let bucket_spec = PartitionSpec::bucket(0, 16);
        assert!(partition_matches_spec(
            &PartitionKey::bucket(15),
            &bucket_spec,
            &schema
        ));
        assert!(
            !partition_matches_spec(&PartitionKey::bucket(16), &bucket_spec, &schema),
            "bucket の範囲外の値を受け入れた"
        );

        // 時間 transform の開始時刻は i64 に収まらなければならない
        let hour_spec = PartitionSpec::time(PartitionTransform::Hour);
        let over_i64 = (i64::MAX as u64 / 3_600_000 + 1) * 3_600_000;
        assert!(over_i64 > i64::MAX as u64);
        assert!(
            !partition_matches_spec(&PartitionKey::time(over_i64), &hour_spec, &schema),
            "i64 に収まらない開始時刻を受け入れた"
        );

        // transform の値が i32 に収まることも確かめる
        let over_i32 = (u64::try_from(i32::MAX).expect("i32::MAX は正の値") + 1) * 3_600_000;
        assert!(over_i32 < i64::MAX as u64);
        assert!(
            !partition_matches_spec(&PartitionKey::time(over_i32), &hour_spec, &schema),
            "i32 に収まらない transform 値を受け入れた"
        );
        // 境界の値は受け付ける
        let max_i32 = u64::try_from(i32::MAX).expect("i32::MAX は正の値") * 3_600_000;
        assert!(partition_matches_spec(
            &PartitionKey::time(max_i32),
            &hour_spec,
            &schema
        ));
    }

    #[test]
    fn legacy_layout_is_detected() {
        assert!(is_legacy_path("tables/rtc_stats/legacy/000000.parquet"));
        assert!(is_legacy_path(
            "tables/rtc_stats/partition_start_ms=0/000000.parquet.tmp"
        ));
        // 旧 Hive 形式の 5 要素のパスも、黙って無視せずに旧レイアウトとして検出する
        assert!(is_legacy_path(
            "tables/rtc_stats/partition_ms=3600000/partition_start_ms=0/000000.parquet"
        ));
        assert!(is_legacy_path(
            "tables/rtc_stats/partition_ms=1000/partition_start_ms=2000/000003-000005.parquet.tmp"
        ));
        // 新しい 5 要素のレイアウトは旧レイアウトと取り違えない
        assert!(!is_legacy_path("tables/rtc_stats/p/0/000000.parquet"));
        assert!(!is_legacy_path(
            "tables/rtc_stats/p/i64_0000000000000000/000000.parquet"
        ));
        // 旧 Hive 形式のディレクトリ名ではない 5 要素のパスは、旧レイアウトではない
        assert!(!is_legacy_path("tables/rtc_stats/a/b/000000.parquet"));
        assert!(!is_legacy_path(
            "tables/rtc_stats/partition_start_ms=0/partition_ms=0/000000.parquet"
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
        // void のディレクトリ名は、完全に一致する場合だけ受け付ける
        assert!(parse_segment_path("tables/rtc_stats/p/void/000000.parquet").is_some());
        assert!(parse_segment_path("tables/rtc_stats/p/Void/000000.parquet").is_none());
        assert!(parse_segment_path("tables/rtc_stats/p/void_/000000.parquet").is_none());
        // NULL パーティションは `null` であり、void とは別のパーティションとして読む
        let null = parse_segment_path("tables/rtc_stats/p/null/000000.parquet")
            .expect("NULL パーティションとして読める");
        assert_eq!(null.partition, PartitionKey::null());
        // 時間 transform の開始時刻として `null` を読むことはない
        assert_ne!(null.partition, PartitionKey::time(0));
        assert!(parse_segment_path("tables/rtc_stats/p/Null/000000.parquet").is_none());
        assert!(parse_segment_path("tables/rtc_stats/p/null_/000000.parquet").is_none());
        assert!(parse_segment_path("tables/rtc_stats/p/0/000000.parquet/extra").is_none());
        assert!(parse_segment_path("tables/rtc_stats/q/0/000000.parquet").is_none());
    }
}
