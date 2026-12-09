// Parquet の Zstandard のページを展開する。
//
// テストは、ake が書いた Parquet が公式の Zstandard の実装で読めることを確かめる。
// 仕様に合わない形式を、特定の実装だけが受け付ける状態で見逃さないよう、展開には
// Node.js が同梱する公式の実装 (libzstd) を使う。

import { zstdDecompressSync } from "node:zlib";

/**
 * Zstandard で圧縮されたページを展開する
 *
 * hyparquet は、展開した長さがページヘッダーの非圧縮長と一致することを確かめる。
 */
export function decompressZstd(input: Uint8Array): Uint8Array {
  return zstdDecompressSync(input);
}
