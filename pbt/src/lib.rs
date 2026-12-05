//! Ake の Property-Based Testing (PBT) で共有する補助を提供する。
//!
//! 検証対象のクレートが生成した Parquet を Apache 公式の Reader で読み戻す処理と、
//! エンジンが依頼する I/O をメモリ上で実行するストレージを持つ。

#![forbid(unsafe_code)]

pub mod parquet_reader;
pub mod storage;
