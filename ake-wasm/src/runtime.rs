//! パニックの内容を記録する処理を、WebAssembly のインスタンスの初期化時に登録する。

use std::fmt::Write;
use std::sync::atomic::Ordering;

use wasm_bindgen::prelude::wasm_bindgen;

use crate::panic::{MESSAGE, MESSAGE_LEN, PANICKED};

/// パニックのメッセージを記録するための書き込み先。
///
/// 収まらない分のメッセージは捨てる。
struct PanicRecorder {
    /// これまでに記録したバイト数。
    len: usize,
}

impl PanicRecorder {
    /// パニックしたことと空のメッセージを記録し、メッセージの書き込み先を返す。
    fn start() -> Self {
        PANICKED.store(true, Ordering::Relaxed);
        MESSAGE_LEN.store(0, Ordering::Relaxed);
        Self { len: 0 }
    }
}

impl Write for PanicRecorder {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        // 収まらない分は捨てる。エラーを返すと整形全体が中断されてしまうため成功を返す
        for (slot, byte) in MESSAGE[self.len..].iter().zip(text.bytes()) {
            slot.store(byte, Ordering::Relaxed);
            self.len += 1;
        }
        MESSAGE_LEN.store(self.len, Ordering::Relaxed);
        Ok(())
    }
}

/// インスタンスの初期化時に、パニックの内容を記録するフックを登録する。
///
/// パニックすると、フックがメッセージを記録した後にトラップする。JavaScript 側は、
/// 呼び出しが例外を投げたときに [`crate::panic::panicked`] でパニックの有無を確かめ、
/// [`crate::panic::panic_message`] で内容を読み出す。
///
/// メモリの確保に失敗した場合は、パニックではなく中断になり、このフックは呼ばれない。
/// JavaScript 側は、パニックの記録がないトラップも、インスタンスを使えなくなる失敗として扱う。
#[wasm_bindgen(start)]
pub fn start() {
    std::panic::set_hook(Box::new(|info| {
        // 記録にはヒープを使わない。固定長の領域へ直接書き込む
        let mut recorder = PanicRecorder::start();
        // PanicRecorder への書き込みは失敗しない
        let _ = write!(recorder, "{info}");
    }));
}
