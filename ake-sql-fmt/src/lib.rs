//! Ake の SQL フォーマッタ。
//!
//! SQL のトークンを保ったまま、空白と改行だけを組み替える。文字列リテラルや
//! コメントの中身は変更しない。JavaScript のテンプレートリテラルに埋め込まれた
//! SQL も整形できる。
//!
//! `no_std` (`alloc` は必要) で動作し、`unsafe` を使わない。

#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

pub mod format;
mod formatter;
mod javascript;
pub mod options;
mod token;
