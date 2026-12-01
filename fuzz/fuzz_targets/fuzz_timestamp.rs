//! `ake` の時刻の表記の変換のパニック安全性を検証する。
//!
//! 任意のテキストでパニックしないことを確かめる。あわせて、数値の表記の変換どうしで
//! 成り立つはずの関係を確かめる。秒として解釈した結果は、同じ数値をミリ秒として
//! 解釈した結果の 1000 倍以上であり、その差は 1000 未満である。

#![no_main]

use ake::timestamp;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|text: &str| {
    let _ = timestamp::from_rfc3339(text);
    let seconds = timestamp::from_unix_seconds(text);
    let millis = timestamp::from_unix_millis(text);
    // 秒として収まる数値は、より小さな倍率を掛けるミリ秒としても必ず収まる
    if let Some(seconds) = seconds {
        let millis = millis.expect("a number that fits as seconds also fits as milliseconds");
        // 切り捨てる前の値が 1000 倍の関係にあるため、切り捨てた後の差は 1000 未満である
        let scaled = i128::from(millis) * 1000;
        let difference = i128::from(seconds) - scaled;
        assert!(
            (0..1000).contains(&difference),
            "seconds={seconds}, millis={millis}"
        );
    }
});
