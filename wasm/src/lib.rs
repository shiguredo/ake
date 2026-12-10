//! `ake` の薄い WebAssembly バインディング。
//!
//! `wasm32-unknown-unknown` 向けに、wasm-bindgen で JavaScript のクラスと関数を公開する。
//! ストレージエンジンのロジックは持たず、I/O も行わない。
//!
//! ブラウザ向けのバインディングであり、std を使う。`wasm32-unknown-unknown` 以外の
//! ターゲットでもビルドできるが、ワークスペース全体のビルドや lint を通すためであり、
//! その成果物を利用することは想定していない。
//!
//! # 公開するもの
//!
//! - [`engine::Engine`]: エンジン 1 つを表すクラス。メソッドは役割ごとに
//!   [`table`] / [`json`] / [`action`] / [`notification`] / [`segment`] に分けて定義している
//! - [`kind`][]: 種別を表す列挙型。JavaScript 側でも同じ名前と値で参照できる
//! - [`mod@parquet`][]: ストアを開かずに、確定済みの Parquet の Footer と列を読む
//! - [`mod@iceberg`][]: Iceberg v3 のスナップショットを組み立てる
//! - [`mod@panic`][]: パニックの有無とメッセージを読み出す関数
//!
//! # 受け渡しの規約
//!
//! - 文字列・バイト列・型付き配列は、生成された境界のコードが Wasm のメモリとの間で
//!   コピーする。JavaScript 側が Wasm のメモリを直接読み書きすることはない
//! - 64 bit 整数は JavaScript の bigint として受け渡す
//! - 失敗は JavaScript の `Error` の例外として伝える
//!
//! # パニック
//!
//! エンジンのバグなどでパニックした場合、WebAssembly ではメッセージを記録してから
//! トラップする。JavaScript 側は、呼び出しが例外を投げたときに [`panic::panicked`] で
//! パニックの有無を確かめる。パニックした後のインスタンスは使えない。
//!
//! メモリの確保に失敗した場合は、メッセージを記録せずにトラップする。
//! JavaScript 側は、この場合もインスタンスを使えなくなる失敗として扱う。

#![forbid(unsafe_code)]
pub mod action;
pub mod engine;
pub mod iceberg;
pub mod json;
pub mod kind;
pub mod notification;
pub mod panic;
pub mod parquet;
pub mod puffin;
pub mod runtime;
pub mod segment;
pub mod table;
