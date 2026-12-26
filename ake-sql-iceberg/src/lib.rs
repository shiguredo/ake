//! Iceberg のスナップショットを `ake-sql` のバッチへ変換するスキャン層。
//!
//! 呼び出し側が用意したスナップショットの入力 (テーブルのスキーマ、データファイル、
//! 削除ファイル、統計情報) と、ファイルのバイト列を受け取り、SQL エンジンが実行できる
//! 列指向のバッチを作る。I/O は行わない。
//!
//! `no_std` (`alloc` は必要) で動作し、`unsafe` を使わない。

#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

mod error;
mod input;
mod prune;
mod scan;

pub use error::{ScanError, ScanErrorKind};
pub use input::{DataFile, DeleteFile, FileStatistics, ScanColumn, ScanLimits, ScanSchema};
pub use scan::{Scanner, TableScanner};
