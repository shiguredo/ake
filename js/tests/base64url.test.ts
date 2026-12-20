// URL-safe base64 の符号化と復号を検証する。
//
// Rust 側の `src/base64url.rs` と同じ規則であり、パーティションの保存パスの往復に使う。

import { assert, test } from "vite-plus/test";

import { decodeBase64Url, encodeBase64Url } from "../src/base64url.ts";

test("RFC 4648 の base64url の例と同じ文字列になる", () => {
  // 根拠: RFC 4648 の "Test Vectors" 節と "base64url" の節。パディングは付けない
  assert.equal(encodeBase64Url(""), "");
  assert.equal(encodeBase64Url("f"), "Zg");
  assert.equal(encodeBase64Url("fo"), "Zm8");
  assert.equal(encodeBase64Url("foo"), "Zm9v");
  assert.equal(encodeBase64Url("foob"), "Zm9vYg");
  assert.equal(encodeBase64Url("fooba"), "Zm9vYmE");
  assert.equal(encodeBase64Url("foobar"), "Zm9vYmFy");
  // Unicode は UTF-8 のバイト列として符号化する
  assert.equal(encodeBase64Url("あ"), "44GC");
  assert.equal(encodeBase64Url("こんにちは 😀"), "44GT44KT44Gr44Gh44GvIPCfmIA");
});

test("符号化した文字列は元の文字列へ戻せる", () => {
  for (const value of [
    "",
    "a",
    "ab",
    "/",
    "a/b",
    "\0",
    "あ",
    "こんにちは 😀",
    "x".repeat(100),
    // すべての文字種を含む値
    " !\"#$%&'()*+,-./0123456789:;<=>?@ABCXYZ[\\]^_`abcxyz{|}~",
  ]) {
    const encoded = encodeBase64Url(value);
    assert.equal(decodeBase64Url(encoded), value, `往復に失敗した: value=${value}`);
  }
});

test("先頭の U+FEFF を含む文字列もそのまま往復する", () => {
  // U+FEFF は UTF-8 で EF BB BF の 3 バイトになる。TextDecoder の既定の
  // `ignoreBOM: false` は先頭の U+FEFF を BOM とみなして除去するため、復号した文字列が
  // 符号化前と一致しなくなる。U+FEFF は文字列の値の一部であり、先頭でも先頭以外でも
  // 保持しなければならない。
  for (const value of ["\uFEFF", "a\uFEFF", "\uFEFFa", "a\uFEFFb"]) {
    const encoded = encodeBase64Url(value);
    assert.equal(
      decodeBase64Url(encoded),
      value,
      `U+FEFF を含む文字列の往復に失敗した: value=${JSON.stringify(value)}`,
    );
  }
  // U+FEFF 単独の符号化結果を固定する
  assert.equal(encodeBase64Url("\uFEFF"), "77u_");
});

test("不正な文字列は復号しない", () => {
  for (const encoded of [
    // 標準の base64 の文字 (URL-safe ではない)
    "ab+c",
    "ab/c",
    // パディングは付けない
    "YQ==",
    // 4 で割って 1 余る長さはどのバイト列も表さない
    "A",
    "AAAAA",
    // 末尾のビットが 0 でない表現は、同じ文字列の別の表現になる
    "Zh",
    "Zm9",
    "44G",
    // UTF-8 として読めないバイト列
    "_w",
  ]) {
    assert.isUndefined(decodeBase64Url(encoded), `不正な文字列を受け入れた: ${encoded}`);
  }
  // 空文字列は空文字列として復号する
  assert.equal(decodeBase64Url(""), "");
});
