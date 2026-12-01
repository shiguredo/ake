//! Sans I/O な追記専用カラム指向ストレージエンジン。
//!
//! テーブルごとに追加された行を Parquet のセグメント (ファイル) へ書き出す。
//! ファイル操作・時計・タイマーには一切触れず、実行すべき I/O を [`action::Action`] として
//! 出力し、その結果を [`event::Event`] として受け取る。
//!
//! `no_std` (`alloc` は必要) で動作する。
//!
//! # 使い方
//!
//! 1. [`engine::Engine::new`] でエンジンを作る
//! 2. [`engine::Engine::poll_action`] で得た [`action::Action`] を、得た順に実行する
//! 3. 実行結果を [`engine::Engine::handle_event`] で通知する
//! 4. [`engine::Engine::poll_notification`] で [`notification::Notification`] を受け取る
//!
//! エンジンは最初に [`action::Action::List`] を出力する。その結果を通知して
//! [`notification::Notification::Ready`] を受け取るまで、テーブルの作成や行の追加はできない。
//!
//! # JSON の取り込み
//!
//! JSON のテキスト 1 件を 1 行として取り込める。[`json::JsonMapping`] で、JSON のキーから
//! 型付きのカラムへの対応を決め、[`json::JsonBatch`] でテキストをバッチにする。
//! テキストの全体は VARIANT のカラムに入るため、行ごとに形が違っていてもよい。
//!
//! ```
//! use ake::json::{JsonColumn, JsonMapping, JsonType, TimestampFormat};
//!
//! let mapping = JsonMapping::new(
//!     vec![JsonColumn::new(
//!         "event_time",
//!         "time",
//!         JsonType::Timestamp(TimestampFormat::Rfc3339),
//!     )],
//!     "payload",
//! )?;
//! let mut batch = mapping.batch();
//! batch.push(r#"{"time":"2026-12-01T09:00:00+09:00","status":200}"#)?;
//! // テーブルは mapping.schema() で作り、バッチは Engine::append で追加する
//! let batch = batch.finish();
//! assert_eq!(batch.num_rows(), 1);
//! # Ok::<(), ake::error::Error>(())
//! ```
//!
//! 数値は原文の文字列から直接変換するため、53 bit を超える整数も、小数つきの時刻も丸められない。
//! 値を写せない行はエラーになり、バッチには入らない。
//!
//! # ファイルの配置
//!
//! パスはストアのルートからの相対パスであり、区切り文字は `/` である。
//!
//! ```text
//! tables/<テーブル名>/<セッション名>/000000.parquet         確定済みのセグメント
//! tables/<テーブル名>/<セッション名>/000001.parquet.tmp     書き込み中のセグメント
//! tables/<テーブル名>/<セッション名>/000002-000005.parquet  連番 2 から 5 のセグメントをまとめたもの
//! ```
//!
//! 書き込み中のセグメントは `.tmp` で終わる名前を持ち、Footer まで書き終えて
//! ストレージへ同期した後に `.parquet` へ名前を変えて公開する。
//! このため `.parquet` で終わるファイルは常に完全な Parquet ファイルである。
//!
//! # コンパクション
//!
//! [`engine::Engine::compact`] は、連番が隣り合う小さなセグメントを読み、その行を 1 つの
//! セグメントへ書き直す。行は失われず、内容も変わらない。書き直したセグメントを公開した
//! 後に、元のセグメントの削除を依頼する。書き直したセグメントは、まとめた連番の範囲を
//! 名前に持つため、途中で終了しても、次に起動したときに置き換え済みのセグメントが分かる。
//!
//! # 前提
//!
//! 1 つのストアに対して同時に動かせるエンジンは 1 つだけである。
//! 起動時に見つけた `.tmp` のファイルは、異常終了で残った不完全なセグメントとして削除する。

#![no_std]

extern crate alloc;

pub mod action;
pub mod config;
pub mod engine;
pub mod error;
pub mod event;
pub mod id;
pub mod json;
pub mod notification;
pub mod parquet;
mod path;
pub mod segment;
pub mod timestamp;
