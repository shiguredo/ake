//! `ake-sql` の構文解析のパニック安全性を検証する。
//!
//! 任意の UTF-8 文字列を SQL として解析し、成功しても失敗してもパニックしないことを
//! 確かめる。成功した文の Debug 表現と、失敗したエラーの Display と Debug 表現でも
//! パニックしないことを確かめる。入力の長さや入れ子の深さの上限はパーサー側に任せる。

#![no_main]

use ake_sql::parser::parse;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|text: &str| {
    match parse(text) {
        Ok(statement) => {
            // 解析結果の Debug 表現でもパニックしないことを確かめる
            let _ = format!("{statement:?}");
        }
        Err(error) => {
            // エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる
            let _ = format!("{error} {error:?}");
        }
    }
});
