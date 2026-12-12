//! Sans I/O な追記専用カラム指向ストレージエンジン。
//!
//! テーブルごとに追加された行を Parquet のセグメント (ファイル) へ書き出す。
//! ファイル操作・時計・タイマーには一切触れず、実行すべき I/O を [`action::Action`] として
//! 出力し、その結果を [`event::Event`] として受け取る。
//!
//! `no_std` (`alloc` は必要) で動作する。
//!
//! 行単位の削除・更新は行わない。保持期間 ([`config::Retention`]) を設定した場合は、
//! 期限切れになったパーティションを [`action::Action::DeleteDirectory`] でドロップする。ドロップは
//! [`event::Event::Tick`] で駆動し、アクティブパーティションはドロップしない。実時刻は
//! [`config::EngineConfig::initial_wall_ms`] と [`event::Event::Tick`] の単調時計から作る
//! ロジカルウォールで扱い、単調時計の後退はエラーにする。
//!
//! # 使い方
//!
//! 1. [`engine::Engine::new`] でエンジンを作る
//! 2. [`engine::Engine::poll_action`] で得た [`action::Action`] を、得た順に 1 つずつ実行する
//! 3. 実行結果を [`engine::Engine::handle_event`] で通知する
//!
//! 同じストアに対する I/O は、同時に実行しないこと。エンジンは操作の完了順を前提に
//! しておらず、削除の後に前の書き込みが完了すると、ドロップしたパーティションに
//! ファイルが残ることがある。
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
//! tables/<テーブル名>/p/<epoch_ms>/000000.parquet
//! tables/<テーブル名>/p/<epoch_ms>/000001.parquet.tmp
//! tables/<テーブル名>/p/<epoch_ms>/000002-000005.parquet
//! tables/<テーブル名>/p/i64_<16 桁 16 進>/000000.parquet
//! tables/<テーブル名>/p/s_<URL-safe base64>/000000.parquet
//! tables/<テーブル名>/p/bucket_<値>/000000.parquet
//! tables/<テーブル名>/p/trunc_<16 桁 16 進>/000000.parquet
//! tables/<テーブル名>/p/void/000000.parquet
//! tables/<テーブル名>/p/null/000000.parquet
//! tables/<テーブル名>/p/t<epoch_ms>.s_<URL-safe base64>/000000.parquet
//! ```
//!
//! 値 transform のパーティションは、transform の結果を衝突しない表現で表す。Int64 の
//! identity transform と truncate は Int64 を two's complement の 16 桁 16 進数にし、
//! 負の値も一意に戻せる。String の identity transform は `s_` に続く UTF-8 バイト列の
//! URL-safe base64 (パディングなし) であり、Unicode と空文字列も一意に表現できる。
//! bucket は `bucket_` に続く 10 進数、void は `void`、値 transform のソースが NULL の行は
//! `null` である。複数フィールドの spec では、各フィールドのコンポーネントを `.` で結合し、
//! 時間 transform のコンポーネントには複合キーの中でだけ `t` の接頭辞を付ける。
//!
//! パスは不透明な保存形式であり、パーティションの幅はパスに含めない。幅は設定
//! (`partition_ms`) から取る。
//!
//! 書き込み中のセグメントは `.tmp` で終わる名前を持ち、Footer まで書き終えて
//! ストレージへ同期した後に `.parquet` へ名前を変えて公開する。
//! このため `.parquet` で終わるファイルは常に完全な Parquet ファイルである。
//!
//! # コンパクション
//!
//! [`engine::Engine::compact`] は、連番が隣り合う小さなセグメントを読み、その行を 1 つの
//! セグメントへ書き直す。行は失われず、内容も変わらない。ただし保持期間が有効な場合、
//! 期限切れのパーティションはドロップされ得る。書き直したセグメントを公開した
//! 後に、元のセグメントの削除を依頼する。書き直したセグメントは、まとめた連番の範囲を
//! 名前に持つため、途中で終了しても、次に起動したときに置き換え済みのセグメントが分かる。
//!
//! # 前提
//!
//! 1 つのストアに対して同時に動かせるエンジンは 1 つだけである。
//! 起動時に見つけた `.tmp` のファイルは、異常終了で残った不完全なセグメントとして削除する。

#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

pub mod action;
mod avro;
mod base64url;
pub mod config;
pub mod engine;
pub mod error;
pub mod event;
#[doc(hidden)]
pub mod iceberg;
pub mod id;
pub mod json;
pub mod notification;
pub mod parquet;
pub mod partition;
mod partition_path;
#[doc(hidden)]
pub mod puffin;
mod row_lineage;
pub mod segment;
pub mod timestamp;
