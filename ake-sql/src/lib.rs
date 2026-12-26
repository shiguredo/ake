//! Ake のための Sans I/O な軽量 SQL エンジン。
//!
//! Ake が管理する Iceberg スナップショットのテーブルを読み、DuckDB-Wasm と互換性の
//! ある SQL のほんの一部を実行する。字句解析、構文解析、型検査、論理プラン、実行を
//! このクレートにまとめる。I/O は行わず、必要なファイルの読み取りは呼び出し側に
//! 依頼する。
//!
//! `no_std` (`alloc` は必要) で動作し、`unsafe` を使わない。

#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

pub mod aggregate;
pub mod ast;
pub mod batch;
pub mod binder;
pub mod cast;
pub mod decimal;
pub mod display;
pub mod exec_error;
pub mod executor;
pub mod function;
pub mod interval;
mod json_functions;
mod keyword_lists;
mod lexer;
pub mod literal;
pub mod operator;
pub mod optimize;
pub mod parser;
pub mod plan;
mod regex_functions;
pub mod schema;
pub mod span;
mod time;
mod time_bucket;
mod timezone;
pub mod types;
pub mod value;
