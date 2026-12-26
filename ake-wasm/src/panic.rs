//! パニックの有無とメッセージを保持し、JavaScript から読み出せるようにする。
//!
//! インスタンスの初期化時に登録したパニックフックが、メッセージをここへ記録する。
//! 記録の途中でメモリを確保しないよう、ヒープを使わない固定長の領域に保持する。

use core::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::string::String;
use std::vec::Vec;

use wasm_bindgen::prelude::wasm_bindgen;

/// 保持するパニックのメッセージの最大長 (バイト)。
const MESSAGE_CAPACITY: usize = 512;

/// パニックしたかどうか。
pub(crate) static PANICKED: AtomicBool = AtomicBool::new(false);

/// 記録したメッセージの長さ (バイト)。
pub(crate) static MESSAGE_LEN: AtomicUsize = AtomicUsize::new(0);

/// 記録したメッセージ (UTF-8)。
///
/// 可変の静的領域を unsafe なしで書き換えられるよう、1 バイトずつアトミックな値として持つ。
pub(crate) static MESSAGE: [AtomicU8; MESSAGE_CAPACITY] =
    [const { AtomicU8::new(0) }; MESSAGE_CAPACITY];

/// このインスタンスでパニックが発生したかどうかを返す。
///
/// `true` を返した後は、このインスタンスのどのエンジンも使ってはならない。
#[wasm_bindgen]
pub fn panicked() -> bool {
    PANICKED.load(Ordering::Relaxed)
}

/// 記録されているパニックのメッセージを返す。
///
/// パニックしていない場合は空文字列を返す。長いメッセージは途中で切れており、
/// 切れた位置の不完全な文字は U+FFFD に置き換わる。
#[wasm_bindgen]
pub fn panic_message() -> String {
    let len = MESSAGE_LEN.load(Ordering::Relaxed).min(MESSAGE_CAPACITY);
    let bytes: Vec<u8> = MESSAGE[..len]
        .iter()
        .map(|slot| slot.load(Ordering::Relaxed))
        .collect();
    String::from_utf8_lossy(&bytes).into_owned()
}
