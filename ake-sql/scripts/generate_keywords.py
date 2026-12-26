#!/usr/bin/env python3
"""DuckDB のキーワードリストから Rust の表を生成する。"""

from pathlib import Path


DUCKDB_TAG = "v2.0.1"
DUCKDB_COMMIT = "8d78114e90a53823803660bf821f6073ac87da8c"

CATEGORY_FILES = [
    ("RESERVED", "reserved_keyword.list"),
    ("UNRESERVED", "unreserved_keyword.list"),
    ("COLUMN_NAME", "column_name_keyword.list"),
    ("FUNC_NAME", "func_name_keyword.list"),
    ("TYPE_NAME", "type_name_keyword.list"),
]

BARE_LABEL_FILE = "bare_label_keyword.list"


def read_list(path: Path) -> list[str]:
    """キーワードリストを読み、小文字にそろえて重複を拒否する。"""
    words: list[str] = []
    seen: set[str] = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        word = line.strip()
        if not word or word.startswith("#"):
            continue
        lowered = word.lower()
        if lowered in seen:
            raise ValueError(f"duplicate keyword in {path.name}: {word}")
        seen.add(lowered)
        words.append(lowered)
    return sorted(words)


def format_array(name: str, words: list[str]) -> str:
    """Rust の定数配列を組み立てる。"""
    lines = [f"const {name}: &[&str] = &["]
    for word in words:
        lines.append(f'    "{word}",')
    lines.append("];")
    return "\n".join(lines)


def main() -> None:
    """生成した Rust のソースを書き出す。"""
    sql_directory = Path(__file__).resolve().parent.parent
    keywords_directory = sql_directory / "keywords"
    output_path = sql_directory / "src" / "keyword_lists.rs"

    categories: dict[str, list[str]] = {}
    for name, file_name in CATEGORY_FILES:
        words = read_list(keywords_directory / file_name)
        categories[name] = words

    bare_labels = read_list(keywords_directory / BARE_LABEL_FILE)
    category_words = {word for words in categories.values() for word in words}
    for word in bare_labels:
        if word not in category_words:
            raise ValueError(f"bare label keyword is not in any category: {word}")

    parts = [
        "//! DuckDB のキーワード分類。",
        "//!",
        "//! 出典: DuckDB の `src/parser/peg/grammar/keywords/*.list`",
        f"//! 取得したタグ: {DUCKDB_TAG} (コミット: {DUCKDB_COMMIT})",
        "//! DuckDB は MIT License で配布されている。ライセンスは `ake-sql/keywords/LICENSE-duckdb` を参照する。",
        "",
        "/// 予約語。",
        format_array("RESERVED", categories["RESERVED"]),
        "",
        "/// 非予約語。",
        format_array("UNRESERVED", categories["UNRESERVED"]),
        "",
        "/// カラム名に使える語。",
        format_array("COLUMN_NAME", categories["COLUMN_NAME"]),
        "",
        "/// 関数名に使える語。",
        format_array("FUNC_NAME", categories["FUNC_NAME"]),
        "",
        "/// 型名に使える語。",
        format_array("TYPE_NAME", categories["TYPE_NAME"]),
        "",
        "/// AS なしの別名に使える語。",
        format_array("BARE_LABEL", bare_labels),
        "",
        "/// キーワードの分類と別名の可否。",
        "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
        "pub(crate) struct KeywordInfo {",
        "    /// 予約語かどうか。",
        "    pub(crate) reserved: bool,",
        "    /// 非予約語かどうか。",
        "    pub(crate) unreserved: bool,",
        "    /// カラム名に使える語かどうか。",
        "    pub(crate) column_name: bool,",
        "    /// 関数名に使える語かどうか。",
        "    pub(crate) func_name: bool,",
        "    /// 型名に使える語かどうか。",
        "    pub(crate) type_name: bool,",
        "    /// AS なしの別名に使えるかどうか。",
        "    pub(crate) bare_label: bool,",
        "}",
        "",
        "impl KeywordInfo {",
        "    /// カラム名に使えるかどうかを返す。",
        "    pub(crate) fn can_be_column_name(self) -> bool {",
        "        self.unreserved || self.column_name",
        "    }",
        "",
        "    /// テーブル名に使えるかどうかを返す。",
        "    pub(crate) fn can_be_table_name(self) -> bool {",
        "        self.unreserved",
        "    }",
        "",
        "    /// AS なしの別名に使えるかどうかを返す。",
        "    pub(crate) fn can_be_bare_alias(self) -> bool {",
        "        self.bare_label && (self.unreserved || self.column_name)",
        "    }",
        "}",
        "",
        "/// 単語がキーワードなら分類を返す。",
        "pub(crate) fn classify(word: &str) -> Option<KeywordInfo> {",
        "    let reserved = contains(RESERVED, word);",
        "    let unreserved = contains(UNRESERVED, word);",
        "    let column_name = contains(COLUMN_NAME, word);",
        "    let func_name = contains(FUNC_NAME, word);",
        "    let type_name = contains(TYPE_NAME, word);",
        "    if !(reserved || unreserved || column_name || func_name || type_name) {",
        "        return None;",
        "    }",
        "    Some(KeywordInfo {",
        "        reserved,",
        "        unreserved,",
        "        column_name,",
        "        func_name,",
        "        type_name,",
        "        bare_label: contains(BARE_LABEL, word),",
        "    })",
        "}",
        "",
        "/// 小文字にそろえた配列から単語を探す。",
        "fn contains(list: &[&str], word: &str) -> bool {",
        "    list.binary_search_by(|candidate| compare_ascii_case_insensitive(candidate, word))",
        "        .is_ok()",
        "}",
        "",
        "/// ASCII の大小文字を無視して比べる。",
        "fn compare_ascii_case_insensitive(left: &str, right: &str) -> core::cmp::Ordering {",
        "    let mut left = left.bytes();",
        "    let mut right = right.bytes();",
        "    loop {",
        "        match (left.next(), right.next()) {",
        "            (Some(a), Some(b)) => {",
        "                match a.to_ascii_lowercase().cmp(&b.to_ascii_lowercase()) {",
        "                    core::cmp::Ordering::Equal => {}",
        "                    ordering => return ordering,",
        "                }",
        "            }",
        "            (None, None) => return core::cmp::Ordering::Equal,",
        "            (None, Some(_)) => return core::cmp::Ordering::Less,",
        "            (Some(_), None) => return core::cmp::Ordering::Greater,",
        "        }",
        "    }",
        "}",
        "",
    ]
    output_path.write_text("\n".join(parts), encoding="utf-8")
    print(f"generated {output_path}")
    print(f"reserved={len(categories['RESERVED'])} unreserved={len(categories['UNRESERVED'])} "
          f"column_name={len(categories['COLUMN_NAME'])} func_name={len(categories['FUNC_NAME'])} "
          f"type_name={len(categories['TYPE_NAME'])} bare_label={len(bare_labels)}")


if __name__ == "__main__":
    main()
