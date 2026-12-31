# SQL 性能ベンチマーク

`Store.query()` の性能を、ブラウザと Rust の両方で計測した結果をまとめる。数値はこのリポジトリの開発環境で計測したものであり、絶対値は環境に依存する。同じ環境で改善前後を比較すること。

ブラウザの改善前はコミット `26797e2` の時点、改善後は最適化の変更を適用した時点、現在は TRY_CAST、バッチ実行・ストリーミング化、executor のモジュール分割を適用した時点で計測した。Rust の実行時間とピークメモリは、同じコードの中で最適化前のプランと最適化後のプランを比較した。

## 改善内容

- JOIN、集合演算、サブクエリ、CTE、ウィンドウ関数への射影プッシュダウン
- テーブルごとの射影の和集合と、スキャンごとのカラム選択
- `WHERE` の条件をファイルの枝刈りに使う
- `INNER JOIN` と `CROSS JOIN` で、片側だけを参照する `WHERE` の条件を結合の入力へ押し下げる
- 等値 JOIN のハッシュテーブルを小さい側で作る
- 行の取り出し、フィルタ、射影、`DISTINCT` での割り当てを減らす
- 並び替えや集計、フィルタ、重複の除去がない経路で、`LIMIT` と `OFFSET` をスキャンへ押し下げる
- バッチ単位の実行と、単一テーブルのスキャンのストリーミング化
- サブクエリの早期終了と、JOIN、集合演算、集計、ウィンドウの中間結果のバッチ化
- 式の評価、結合、集計、ウィンドウ、集合演算で、行ごとに `Vec` を確保してすべてのカラムの値を複写するのをやめ、バッチの行を行番号で参照する
- 比較や算術の被演算子、ハッシュ表の検索キー、カラム参照だけの射影で、値の複写を避ける
- `LIKE` の照合で、作業用の領域を確保しない

## ブラウザでの計測

`Store.query()` を、100,000 行の `events` テーブル (16 カラム、10 データファイル) と 20,000 行の `labels` テーブル (10 カラム、4 データファイル) に対して実行した。各クエリを 1 回ウォームアップしたあと 5 回実行し、中央値を記録した。現在の値は 2 回計測した中央値の平均である。

ブラウザは Playwright の Chromium (headless)、User-Agent は `Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/161.0.8219.4 Safari/537.36` である。`Store.query()` はクエリごとに専用の Worker で SQL の Wasm を読み込むため、計測時間には Worker と Wasm の起動も含まれる。

ブラウザの JS ヒープは Wasm の線形メモリを含まない。メモリの比較には、Rust のピークメモリ計測を使う。

### 対象クエリ

| クエリ | 改善前 (ms) | 改善後 (ms) | 現在 (ms) | 改善前 / 改善後 |
| --- | ---: | ---: | ---: | ---: |
| `tiny` | 37.9 | 21.4 | 22.2 | 1.8 |
| `join_projection` | 188.8 | 36.1 | 36.5 | 5.2 |
| `join_selective` | 193.5 | 30.2 | 29.8 | 6.4 |
| `join_swapped` | - | 49.4 | 45.2 | - |
| `join_swapped_full` | - | 63.2 | 57.2 | - |
| `union` | 154.6 | 54.6 | 54.1 | 2.8 |
| `subquery_in` | 148.6 | 32.5 | 33.0 | 4.6 |
| `cte` | 140.1 | 27.1 | 27.6 | 5.2 |
| `window` | 65.0 | 30.1 | 29.3 | 2.2 |

`join_swapped` は `labels JOIN events` に `labels.id < 1000` を付けたクエリ、`join_swapped_full` は条件を付けない `labels JOIN events` である。どちらもハッシュテーブルを左側の小さいテーブルで作る経路を計測するために改善後に追加したクエリであり、改善前の値はない。

### 対照クエリ

| クエリ | 改善前 (ms) | 改善後 (ms) | 現在 (ms) |
| --- | ---: | ---: | ---: |
| `projection_simple` | 21.3 | 20.9 | 21.3 |
| `aggregate_simple` | 51.5 | 51.1 | 45.3 |
| `count_star` | 26.2 | 26.5 | 26.5 |

`tiny` は `SELECT id FROM events LIMIT 1` である。`LIMIT` をスキャンへ押し下げたことで、最初のデータファイルだけを読むようになり、約 38 ms から約 22 ms になった。`projection_simple`、`aggregate_simple`、`count_star` は、改善前から最適化が効いていた単一テーブルのクエリである。

現在の値は改善後の値と大きく変わらない。`aggregate_simple`、`join_swapped`、`join_swapped_full` はさらに短くなり、`tiny` と `subquery_in` はわずかに長くなっているが、ブラウザの計測のばらつきの範囲に含まれる。

## Rust での実行時間

`ake-sql-bench` クレートの criterion ベンチマークで、10,000 行の `events` (16 カラム、10 バッチ) と 2,000 行の `labels` (10 カラム、4 バッチ) に対して `execute_with_tables` を実行した。最適化前のプランはすべてのカラムを読み、最適化後のプランは射影、フィルタの押し下げ、build 側の選択を使う。入力の複製は計測の外側で行った。

TRY_CAST、バッチ実行・ストリーミング化、executor のモジュール分割後の計測である。criterion は `execute_with_tables` を計測し、単一テーブルの `StreamingQuery` 経路は含まない。

| クエリ | 最適化前 (ms) | 最適化後 (ms) | 倍率 |
| --- | ---: | ---: | ---: |
| `count_star` | 0.978 | 0.126 | 7.8 |
| `join_projection` | 2.881 | 1.225 | 2.4 |
| `join_selective` | 2.332 | 0.626 | 3.7 |
| `join_swapped` | 2.338 | 0.598 | 3.9 |
| `join_swapped_full` | 2.301 | 0.877 | 2.6 |
| `union` | 1.873 | 0.975 | 1.9 |
| `subquery_in` | 2.236 | 1.049 | 2.1 |
| `cte` | 3.848 | 1.191 | 3.2 |
| `window` | 5.193 | 1.384 | 3.8 |
| `window_sum` | 6.186 | 1.964 | 3.2 |

最適化そのものにかかる時間は約 0.18 マイクロ秒から 1.16 マイクロ秒で、実行時間に対して小さい。

以前の最適化後の計測と比べると、`join_projection` は 1.128 ms から 1.225 ms、`subquery_in` は 0.964 ms から 1.049 ms に増えた。バッチ単位の実行で中間結果を流すためのオーバーヘッドが考えられる。一方、`union`、`window`、`window_sum` は短くなった。

### 行を実体化しない式評価

以前の実行器は、式を評価するたびに `Batch::row` で行ごとの `Vec` を確保し、式が参照しないカラムも含めてすべての値を複写していた。これをやめ、バッチの行を行番号で参照するようにした前後を、同じ環境で続けて計測した。上の表は変更前の別の時点の計測であり、下の表の「変更前」とは計測した日が異なる。

| クエリ | 最適化前のプラン: 変更前 (ms) | 最適化前のプラン: 変更後 (ms) | 最適化後のプラン: 変更前 (ms) | 最適化後のプラン: 変更後 (ms) | 最適化後のプランの倍率 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `count_star` | 0.941 | 0.221 | 0.121 | 0.103 | 1.2 |
| `join_projection` | 2.653 | 1.219 | 1.238 | 0.517 | 2.4 |
| `join_selective` | 2.315 | 1.089 | 0.583 | 0.182 | 3.2 |
| `join_swapped` | 2.314 | 1.092 | 0.807 | 0.297 | 2.7 |
| `join_swapped_full` | 2.301 | 1.060 | 1.072 | 0.474 | 2.3 |
| `union` | 1.828 | 0.699 | 1.023 | 0.579 | 1.8 |
| `subquery_in` | 2.059 | 0.681 | 1.003 | 0.452 | 2.2 |
| `cte` | 3.603 | 0.769 | 1.003 | 0.178 | 5.6 |
| `window` | 4.569 | 1.409 | 1.376 | 0.518 | 2.7 |
| `window_sum` | 5.703 | 1.598 | 2.187 | 0.765 | 2.9 |

`count_star` の最適化後のプランは、もともとカラムを 1 つも読まないため、差が小さい。`sql_memory` と `sql_streaming_memory` で計測し直したピークメモリは、次の節の表の値から変わらなかった。ブラウザでの実行時間と Wasm のサイズは、この変更のあとには計測し直していない。

## Rust でのピークメモリ

`ake-sql-bench` クレートの `sql_memory` 例で、100,000 行の `events` (16 カラム、10 バッチ) と 20,000 行の `labels` (10 カラム、4 バッチ) に対して実行した。`peak_alloc` で、実行前の割り当て (`baseline`)、実行中の絶対ピーク (`peak`)、ベースラインからの追加ピーク (`extra peak`) を記録した。値はプロセスの RSS ではなく、システムアロケーターを通した割り当ての合計である。

バッチ単位の実行とストリーミング化後の計測である。実行器が入力を 1 つのバッチに連結せず、演算子の中間結果をバッチ単位で流すようになったため、最適化前の追加ピークも以前より小さい。最適化後は、入力の射影と条件の押し下げにより絶対ピークがさらに下がる。

| クエリ | 最適化前の絶対ピーク | 最適化後の絶対ピーク | 最適化後の追加ピーク | 最適化後のベースライン |
| --- | ---: | ---: | ---: | ---: |
| `count_star` | 258.4 MiB | 184.7 MiB | 771 B | 184.7 MiB |
| `join_projection` | 262.7 MiB | 179.7 MiB | 547.5 KiB | 179.2 MiB |
| `join_selective` | 262.7 MiB | 179.3 MiB | 78.7 KiB | 179.2 MiB |
| `join_swapped` | 266.7 MiB | 187.2 MiB | 49.0 KiB | 187.1 MiB |
| `join_swapped_full` | 266.7 MiB | 190.5 MiB | 3.4 MiB | 187.1 MiB |
| `union` | 255.0 MiB | 191.6 MiB | 14.6 MiB | 177.1 MiB |
| `subquery_in` | 254.9 MiB | 178.5 MiB | 1.4 MiB | 177.1 MiB |
| `cte` | 263.9 MiB | 194.8 MiB | 937.9 KiB | 193.9 MiB |
| `window` | 263.5 MiB | 194.4 MiB | 547.5 KiB | 193.9 MiB |
| `window_sum` | 268.1 MiB | 203.5 MiB | 547.6 KiB | 203.0 MiB |

ストリーミング化前の最適化後の追加ピークは、`join_projection` が 7.3 MiB、`union` が 22.4 MiB、`window_sum` が 10.5 MiB だった。最適化による入力の射影で、`baseline` が以前の計測と同様に下がっている。

### 入力の渡し方によるメモリ

`ake-sql-bench` の `sql_streaming_memory` 例で、同じデータセットに対して、入力の全バッチを先に作る方法 (`materialized`) と、バッチを 1 つずつ作って実行器へ渡す方法 (`streaming`) を比べた。どちらも最適化後のプランを使い、データセットを除いた追加のピークメモリを記録した。

| クエリ | 全バッチを先に作る | バッチを 1 つずつ渡す |
| --- | ---: | ---: |
| `count_star` | 9.3 MiB | 1.2 KiB |
| `aggregate_simple` | 14.3 MiB | 516.5 KiB |
| `projection_simple` | 19.9 MiB | 3.0 MiB |
| `window` | 14.4 MiB | 4.2 MiB |
| `window_sum` | 19.0 MiB | 5.1 MiB |

`streaming` は、単一テーブルで JOIN・集合演算・サブクエリ・CTE を使わないクエリで使われる。全バッチを先に作る方法の追加ピークには入力の複製が含まれ、`streaming` の追加ピークには 1 バッチ分の複製と実行器の状態が含まれる。

## 機能追加直後の計測

SQL の機能 (`CASE`、`COALESCE`、`CAST`、`LIKE`、集計修飾子、ウィンドウのフレーム、相関サブクエリ) を追加した直後の計測である。この計測では、SQL の Wasm は 953 KB から 1.07 MB に増えた。小さいクエリは Worker と Wasm の起動の影響で 1 から 2 ms 程度、JOIN や集計は数 ms 遅くなった。数 ms の変動には計測のばらつきも含まれる。Rust の実行時間はおおむね同程度で、optimizer の時間は約 0.2 から 1.2 マイクロ秒である。

| クエリ | 機能追加後 (ms) |
| --- | ---: |
| `tiny` | 22.9 |
| `projection_simple` | 22.6 |
| `aggregate_simple` | 55.3 |
| `count_star` | 28.1 |
| `join_projection` | 40.2 |
| `join_selective` | 32.2 |
| `join_swapped` | 51.9 |
| `join_swapped_full` | 61.8 |
| `union` | 54.3 |
| `subquery_in` | 35.0 |
| `cte` | 28.5 |
| `window` | 32.5 |

この計測のあと、Wasm のサイズ最適化で SQL の Wasm は 665 KB まで小さくなった。

## Wasm のサイズ最適化

配布する Wasm は、`[profile.wasm-release]` (`opt-level = "s"`、`panic = "abort"`、`release` の LTO と `codegen-units = 1` を継承) でビルドし、`wasm-bindgen` の生成後に `wasm-opt -Oz` を実行する。`wasm-opt` は `js/scripts/build-wasm.mjs` が呼び出し、CI では `setup-binaryen` が binaryen を用意する。Wasm をビルドするには `wasm-bindgen` と `wasm-opt` が必要である。

| Wasm | 最適化前 (バイト) | 最適化後 (バイト) | 削減率 |
| --- | ---: | ---: | ---: |
| `ake_wasm_bg.wasm` | 1,395,841 | 871,823 | 37.5% |
| `ake_sql_wasm_bg.wasm` | 1,067,272 | 665,350 | 37.7% |

`gzip -9` で圧縮したサイズも、本体が 469,017 バイトから 348,694 バイト、SQL が 358,788 バイトから 269,882 バイトに減った。

同じ環境で、サイズ最適化前後のビルドを続けて計測した。1 回のウォームアップのあと 5 回実行した中央値である。実行時間はおおむね同等で、数 % の変動は計測のばらつきの範囲に収まる。

| クエリ | 最適化前 (ms) | 最適化後 (ms) |
| --- | ---: | ---: |
| `tiny` | 22.1 | 22.0 |
| `projection_simple` | 22.4 | 22.9 |
| `aggregate_simple` | 54.6 | 52.7 |
| `count_star` | 27.6 | 28.1 |
| `join_projection` | 37.2 | 35.9 |
| `join_selective` | 31.1 | 31.7 |
| `join_swapped` | 49.4 | 48.5 |
| `join_swapped_full` | 61.1 | 61.1 |
| `union` | 58.0 | 58.6 |
| `subquery_in` | 35.6 | 36.0 |
| `cte` | 28.3 | 28.5 |
| `window` | 31.9 | 32.2 |

## 現在のサイズ

TRY_CAST とバッチ実行・ストリーミング化を追加した後のサイズである。SQL の Wasm は 684,506 バイト (`gzip -9` で 280,012 バイト)、本体の Wasm は 864,662 バイト (`gzip -9` で 347,805 バイト) である。バッチ実行・ストリーミング化の前の SQL の Wasm は 655,230 バイトだった。

## 残っている性能課題

- 並び替え、集計、ウィンドウ関数、集合演算がある経路や、複数テーブルのクエリでは、`LIMIT` が小さくても対象のファイルを読み切る。単一テーブルのストリーミング実行では、フィルタや重複の除去があっても `LIMIT` に達した時点で残りのデータファイルを読むのをやめる
- 複数テーブルのクエリは、実行前にすべてのデータファイルのバッチをメモリに載せる。JOIN は build 側を保持し、probe 側がフィルタなどで行を減らす場合はその入力も保持する
- ソート、ウィンドウ関数、`DISTINCT`、集計、集合演算は、それぞれ必要な状態をメモリに保持する。結果は `QueryResult` としてすべてメモリに載せる
- 外部結合、集合演算、派生テーブル、CTE の外側の `WHERE` は、結合や内側のプランへは押し下げない。一部の条件はファイルの枝刈りにだけ使う
- 結合順の最適化は未対応である。ハッシュテーブルの build 側を小さい側にするだけである
- 式の評価は行単位である。行ごとの `Vec` の確保とすべてのカラムの複写はなくしたが、式は 1 行ずつ評価し、バッチは値を 1 つずつ `Value` として持つ。型ごとの配列を持つ列と列指向の式評価にすると、CPU とメモリをさらに減らせる
- `ORDER BY` と `LIMIT` を組み合わせたクエリでも、入力をすべて並び替えてから先頭を切り出す。上位の行だけを保持する並び替えは未対応である
- `Store.query()` はクエリごとに専用の Worker で Wasm を読み込む。小さいクエリでは、Worker と Wasm の起動が時間の多くを占める

## 再計測の手順

```bash
# ブラウザの Store.query() を計測する
cd js
AKE_BENCH_PORT=5220 vp exec playwright test --config playwright.bench.config.ts benchmarks/sql.bench.ts --project=chromium

# Rust の実行時間を計測する
cargo bench -p ake-sql-bench --bench sql

# Rust のピークメモリを計測する
cargo run -p ake-sql-bench --example sql_memory --release

# 入力の渡し方によるピークメモリを計測する
cargo run -p ake-sql-bench --example sql_streaming_memory --release
```

## 関連ファイル

- [SQL リファレンス](SQL.md)
- [ブラウザのベンチマーク](../js/benchmarks/sql.bench.ts)
- [ブラウザのベンチマークのクエリとデータセット](../js/benchmarks/sql_main.ts)
- [Rust の実行時間ベンチマーク](../ake-sql-bench/benches/sql.rs)
- [Rust のピークメモリ計測](../ake-sql-bench/examples/sql_memory.rs)
- [Rust のストリーミングのメモリ計測](../ake-sql-bench/examples/sql_streaming_memory.rs)
- [Rust のベンチマーク用データセット](../ake-sql-bench/src/lib.rs)
