//! ページの圧縮方式を定義する。

/// ページの圧縮方式。
///
/// 圧縮は Parquet のページ単位で適用する。ファイル全体を圧縮するわけではないため、
/// 圧縮したファイルも通常の Parquet ファイルとして読める。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Compression {
    /// 圧縮しない。
    Uncompressed,
    /// Zstandard で圧縮する。
    Zstd,
}
