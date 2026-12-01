# CODEBASE

- 良い設計は良いコードを生む
- より良い設計のためには破壊的変更を恐れないこと
- 徹底的に評価をしていく
- 徹底的に時間をかけて継続的に改善をしていく
- 破壊的変更は積極的に行う
- 設計変更も積極的に行う
- 間違いを認めよりよい修正をする

## 追記専用

- Ake は追記専用エンジンである
- 保存した行を削除する機能を、絶対に追加しないこと
- 保存した行を更新する機能を、絶対に追加しないこと
- ファイルの単位の整理 (不完全なファイルの削除、コンパクションで置き換えたファイルの削除) は、行を失わない限り、これに当たらない

## ルール

- この指示がなくなるまでは変更履歴を `CHANGES.md` に残さないこと
- この指示がなくなるまでは Pull-Request やブランチを作らず develop にコミットしていくこと
  - 1 issue 1 commit 1 push

## Rust

- Sans I/O を徹底すること
- `ake` は no_std で実装すること
  - `ake-wasm` はブラウザ向けのバインディングであり、std を使う

## 開発

- `@shiguredo/ake` (`js/`) には、Node.js 24 以降、Vite+ (`vp`)、wasm-bindgen の CLI が必要である
  - wasm-bindgen の CLI は、`Cargo.lock` の `wasm-bindgen` と同じバージョンにすること
- Fuzzing には、nightly と cargo-fuzz が必要である

```bash
# Rust のテスト (単体テストと Property-Based Testing)
cargo test --workspace

# Fuzzing
(cd fuzz && cargo fuzz run fuzz_engine)

# @shiguredo/ake
cd js
vp install
vp run build:wasm
vp check
vp run typecheck
vp test run
vp run e2e-test

# 配布用のビルド
vp run build

# サンプル
(cd examples && vp dev)
```

- リリースは `python3 canary.py` で行う
  - `ake` と `@shiguredo/ake` のバージョンを同じ値に上げ、コミット、タグ付け、プッシュを行う
  - タグの push で、GitHub Actions が crates.io へ公開し、npm の承認待ちにする
  - npm は、npmjs.com の Staged Packages で承認すると公開される
