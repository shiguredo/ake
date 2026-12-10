# CODEBASE

- 良い設計は良いコードを生む
- より良い設計のためには破壊的変更を恐れないこと
- 徹底的に評価をしていく
- 徹底的に時間をかけて継続的に改善をしていく
- 破壊的変更は積極的に行う
- 設計変更も積極的に行う
- 間違いを認めよりよい修正をする

## Iceberg 前提

- Ake はブラウザで動く Apache Iceberg 対応ストレージエンジンである
- Parquet のデータファイルは OPFS に保存する
- Iceberg の metadata.json、manifest、manifest list、カタログは IndexedDB に保存する
- 公開 API の Store は IcebergStore であり、commit はカタログの更新まで行う
- 低レベル API の Store は `@shiguredo/ake/api` に置く
- カタログを可視性の正本とし、未公開のセグメントを snapshot に出さない
- スナップショットの読み取り中は、コンパクションと GC の削除を待たせる
- Iceberg v3 のみに対応する。field ID、identity partition、VARIANT に対応する

## 追記専用

- Ake は追記専用エンジンである
- 行単位の削除・更新機能を追加しないこと
- 期限切れパーティションのドロップはリテンションのライフサイクル操作であり、行単位の削除とは区別する
  - ドロップはリテンションを有効にしたストアだけが行う
  - リテンションの設定はストアを開くときに確定する
  - リテンションはストア全体の設定と、テーブルごとの設定の両方を受け付ける。テーブルごとの設定は省略でき、省略時はストア全体の設定を使う
  - テーブルごとの設定はパーティションの幅以上であり、ストア全体の設定がある場合はその設定以下でなければならない。ストア全体の設定が無い場合は上限が無く、テーブルごとの設定だけでドロップする
  - アクティブパーティションはドロップしない
  - 復旧したデータは、起動した実時刻の上で期限切れに見えても、起動からその保持期間と同じだけ単調時計が進むまでドロップしない。猶予が過ぎた後は、通常の期限切れの判定と同じ条件でドロップする。起動時には物理的なドロップを行わず、残している対象の概要だけを知らせる
  - 物理的なドロップはティックで 1 件ずつ行う。同じ起動の間は、ドロップの対象になったパーティションのセグメントを確定済みの一覧からまとめて外す
- ファイルの単位の整理 (不完全なファイルの削除、コンパクションで置き換えたファイルの削除) は、行を失わない限り、これに当たらない

## ルール

- この指示がなくなるまでは変更履歴を `CHANGES.md` に残さないこと
- この指示がなくなるまでは Pull-Request やブランチを作らず develop にコミットしていくこと
  - 1 issue 1 コミット 1 push

## Rust

- Sans I/O を徹底すること
- `ake`
  - no_std で実装すること
  - `unsafe` を使わずに実装すること
  - `lib.rs` で `#![forbid(unsafe_code)]` を指定すること
- `ake-wasm`
  - ブラウザ向けのバインディングであり、std を使う
  - `unsafe` を使わずに実装すること
  - `lib.rs` で `#![forbid(unsafe_code)]` を指定すること

## 開発

- `@shiguredo/ake` (`js/`) には、Node.js 24 以降、Vite+ (`vp`)、wasm-bindgen の CLI が必要である
  - wasm-bindgen の CLI は、`Cargo.lock` の `wasm-bindgen` と同じバージョンにすること
  - タブと共有ワーカーのメッセージ形式に互換性がなくなる変更では `WORKER_PROTOCOL_VERSION` を上げる。ストレージの排他ロック名は変えない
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
(cd js/examples && vp dev)
```

- リリースは `python3 canary.py` で行う
  - `ake` と `@shiguredo/ake` のバージョンを同じ値に上げ、コミット、タグ付け、プッシュを行う
  - タグの push で、GitHub Actions が crates.io へ公開し、npm の承認待ちにする
  - npm は、npmjs.com の Staged Packages で承認すると公開される
