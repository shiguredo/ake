# Ake のサンプル

WebRTC の統計情報を、ブラウザの中の Parquet ファイルに溜め、その場で集計するサンプルです。データはブラウザの外へ送りません。

<https://shiguredo.github.io/ake/> で、ブラウザから試せます。

## できること

- 統計情報を溜める
  - 同じページの中で 2 つの WebRTC の接続をつなぎ、1 秒ごとの `getStats()` の結果を JSON のまま追加する
  - 追加した行は、5 秒ごとに自動で Parquet ファイルとして確定される
- 保存したファイルを見る
  - 確定済みのファイルの一覧を表示し、ダウンロードできる
  - 小さなファイルが 6 個たまると、自動で 1 つにまとまる。好きなときにまとめることもできる
  - 保存したファイルをすべて削除できる
- 集計する
  - 保存したファイルを DuckDB-Wasm に登録し、SQL で集計する
  - ファイルが増えるたびに、自動で実行し直す

## 動かし方

Node.js 24 以降、Vite+ (`vp`)、Rust、wasm-bindgen の CLI が必要です。

```bash
cd js
vp install
# Wasm をビルドする
vp run build:wasm

cd examples
vp dev
```

表示された URL をブラウザで開きます。

wasm-bindgen の CLI が入っていない場合と、バージョンが合っていない場合は、`vp run build:wasm` が、入れるためのコマンドを表示して止まります。
