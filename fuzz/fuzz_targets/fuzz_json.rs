//! `ake` の JSON から Variant への変換のパニック安全性を検証する。
//!
//! 任意のテキストでパニックしないことと、変換できた値が必ず Variant としてエンコードできる
//! ことを確かめる。変換が受け付ける値は、重複したキーを持たず、入れ子が上限以下で、
//! 数値が保存できる範囲に収まっているため、エンコードは失敗しないはずである。

#![no_main]

use ake::json;
use ake::parquet::variant;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|text: &str| {
    match json::parse(text) {
        Ok(value) => {
            let encoded = variant::encode(&value);
            assert!(
                encoded.is_ok(),
                "converted value could not be encoded: {encoded:?}"
            );
        }
        Err(error) => {
            // エラーの文字列化 (Display と Debug) でもパニックしないことを確かめる
            let _ = format!("{error} {error:?}");
        }
    }
});
