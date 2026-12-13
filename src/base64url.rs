//! URL-safe base64 (RFC 4648 の base64url、パディングなし) の符号化と復号を行う。
//!
//! パーティションの保存パスのように、値の文字列をそのままファイル名にできない場所で、
//! 任意のバイト列を一意に表現するために使う。標準の base64 と違い、`+` と `/` の代わりに
//! `-` と `_` を使い、末尾のパディング (`=`) は付けない。
//!
//! 復号は厳密に行う。アルファベットにない文字、長さが 1 余る入力、末尾のビットが 0 でない
//! (同じバイト列を表す別の表現がある) 入力は受け付けない。書き出した名前と一致する場合だけを
//! 受け付けることで、同じ値を表すディレクトリが 2 つできないようにする。

use alloc::string::String;
use alloc::vec::Vec;

/// URL-safe base64 のアルファベット。
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// バイト列を URL-safe base64 (パディングなし) の文字列にする。
pub(crate) fn encode(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        // 3 バイトを 24 bit として読み、6 bit ずつアルファベットへ写す
        let mut bits = 0_u32;
        for (index, byte) in chunk.iter().enumerate() {
            bits |= u32::from(*byte) << (16 - 8 * index);
        }
        for index in 0..chunk.len() + 1 {
            let value = (bits >> (18 - 6 * index)) & 0x3f;
            let value = usize::try_from(value).expect("never fails: a 6 bit value fits in usize");
            encoded.push(char::from(ALPHABET[value]));
        }
    }
    encoded
}

/// URL-safe base64 (パディングなし) の文字列をバイト列に戻す。
///
/// 書き出した表現と一致する場合だけ受け付ける。復号できない場合は `None` を返す。
pub(crate) fn decode(text: &str) -> Option<Vec<u8>> {
    let bytes = text.as_bytes();
    // 4 文字で 3 バイトになるため、4 で割って 1 余る長さはどのバイト列も表さない
    if bytes.len() % 4 == 1 {
        return None;
    }
    let mut decoded = Vec::with_capacity(bytes.len() / 4 * 3 + 3);
    for chunk in bytes.chunks(4) {
        // 最後の 4 文字に満たない塊も、同じように 6 bit ずつ読む
        let mut bits = 0_u32;
        for (index, byte) in chunk.iter().enumerate() {
            let value = value_of(*byte)?;
            bits |= u32::from(value) << (18 - 6 * index);
        }
        for index in 0..chunk.len().saturating_sub(1) {
            let byte = (bits >> (16 - 8 * index)) & 0xff;
            decoded.push(u8::try_from(byte).expect("never fails: the value is masked to 8 bits"));
        }
    }
    // 同じバイト列を表す別の表現 (末尾のビットが 0 でないもの) を受け付けない
    if encode(&decoded) != text {
        return None;
    }
    Some(decoded)
}

/// URL-safe base64 の 1 文字を 6 bit の値にする。アルファベットにない文字では `None`。
fn value_of(byte: u8) -> Option<u8> {
    Some(match byte {
        b'A'..=b'Z' => byte - b'A',
        b'a'..=b'z' => byte - b'a' + 26,
        b'0'..=b'9' => byte - b'0' + 52,
        b'-' => 62,
        b'_' => 63,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use alloc::string::String;
    use alloc::vec::Vec;

    use super::{decode, encode};

    /// RFC 4648 の base64url の例と、Ake が使う値の符号化を固定する。
    #[test]
    fn encode_matches_the_rfc_4648_examples() {
        // 根拠: RFC 4648 の "Test Vectors" 節と "base64url" の節。パディングは付けない
        assert_eq!(encode(b""), "");
        assert_eq!(encode(b"f"), "Zg");
        assert_eq!(encode(b"fo"), "Zm8");
        assert_eq!(encode(b"foo"), "Zm9v");
        assert_eq!(encode(b"foob"), "Zm9vYg");
        assert_eq!(encode(b"fooba"), "Zm9vYmE");
        assert_eq!(encode(b"foobar"), "Zm9vYmFy");
        // `+` と `/` の代わりに `-` と `_` を使う
        assert_eq!(encode(&[0xfb, 0xff]), "-_8");
        assert_eq!(encode(&[0xff, 0xfe, 0xfd]), "__79");
    }

    /// 符号化した文字列は、元のバイト列へ戻せる。
    #[test]
    fn round_trip_restores_the_bytes() {
        let cases: [Vec<u8>; 6] = [
            Vec::new(),
            Vec::from([0_u8]),
            Vec::from([0_u8, 0]),
            Vec::from([0xff_u8, 0x00, 0x7f]),
            // すべてのバイト値を含む並び
            (0..=255_u8).collect(),
            // UTF-8 の文字列
            String::from("こんにちは 😀 a/b\0").into_bytes(),
        ];
        for bytes in cases {
            let encoded = encode(&bytes);
            assert_eq!(decode(&encoded), Some(bytes), "往復に失敗した: {encoded:?}");
        }
    }

    /// 不正な文字列は復号しない。
    #[test]
    fn decode_rejects_invalid_encodings() {
        // アルファベットにない文字 (標準の base64 の `+` と `/`、パディングの `=` を含む)
        assert_eq!(decode("ab+c"), None);
        assert_eq!(decode("ab/c"), None);
        assert_eq!(decode("YQ=="), None);
        assert_eq!(decode("Y Q"), None);
        // 4 で割って 1 余る長さはどのバイト列も表さない
        assert_eq!(decode("A"), None);
        assert_eq!(decode("AAAAA"), None);
        // 末尾のビットが 0 でない表現は、同じバイト列の別の表現になるため受け付けない
        assert_eq!(decode("Zh"), None);
        assert_eq!(decode("Zm9"), None);
        assert_eq!(decode("Zm9vYh"), None);
    }
}
