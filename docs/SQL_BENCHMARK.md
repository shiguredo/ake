# SQL 性能ベンチマーク

`Store.query()` の性能を、ブラウザと Rust の両方で計測した結果をまとめる。数値はこのリポジトリの開発環境で計測したものであり、絶対値は環境に依存する。同じ環境で改善前後を比較すること。

ブラウザの改善前はコミット `26797e2` の時点、改善後はこの変更を適用した時点で計測した。Rust の実行時間とピークメモリは、同じコードの中で最適化前のプランと最適化後のプランを比較した。

## 改善内容

- JOIN、集合演算、サブクエリ、CTE、ウィンドウ関数への射影プッシュダウン
- テーブルごとの射影の和集合と、スキャンごとのカラム選択
- `WHERE` の条件をファイルの枝刈りに使う
- `INNER JOIN` と `CROSS JOIN` で、片側だけを参照する `WHERE` の条件を結合の入力へ押し下げる
- 等値 JOIN のハッシュテーブルを小さい側で作る
- 行の取り出し、フィルタ、射影、`DISTINCT` での割り当てを減らす

## ブラウザでの計測

`Store.query()` を、100,000 行の `events` テーブル (16 カラム、10 データファイル) と 20,000 行の `labels` テーブル (10 カラム、4 データファイル) に対して実行した。各クエリを 1 回ウォームアップしたあと 5 回実行し、中央値を記録した。

ブラウザは Playwright の Chromium (headless)、User-Agent は `Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/161.0.8219.4 Safari/537.36` である。`Store.query()` はクエリごとに専用の Worker で SQL の Wasm を読み込むため、計測時間には Worker と Wasm の起動も含まれる。

ブラウザの JS ヒープは Wasm の線形メモリを含まない。メモリの比較には、Rust のピークメモリ計測を使う。

### 対象クエリ

| クエリ | 改善前 (ms) | 改善後 (ms) | 倍率 |
| --- | ---: | ---: | ---: |
| `join_projection` | 188.8 | 35.2 | 5.4 |
| `join_selective` | 193.5 | 30.0 | 6.5 |
| `join_swapped` | - | 51.0 | - |
| `join_swapped_full` | - | 57.5 | - |
| `union` | 154.6 | 53.4 | 2.9 |
| `subquery_in` | 148.6 | 33.2 | 4.5 |
| `cte` | 140.1 | 28.3 | 5.0 |
| `window` | 65.0 | 29.3 | 2.2 |

`join_swapped` は `labels JOIN events` に `labels.id < 1000` を付けたクエリ、`join_swapped_full` は条件を付けない `labels JOIN events` である。どちらもハッシュテーブルを左側の小さいテーブルで作る経路を計測するために改善後に追加したクエリであり、改善前の値はない。

### 対照クエリ

| クエリ | 改善前 (ms) | 改善後 (ms) |
| --- | ---: | ---: |
| `tiny` | 37.9 | 39.7 |
| `projection_simple` | 21.3 | 21.9 |
| `aggregate_simple` | 51.5 | 49.4 |
| `count_star` | 26.2 | 26.1 |

`tiny` は `SELECT id FROM events LIMIT 1` である。`LIMIT` はスキャンへ押し下げていないため、このクエリは今回の改善の対象外である。`projection_simple`、`aggregate_simple`、`count_star` は、改善前から最適化が効いていた単一テーブルのクエリである。

## Rust での実行時間

`sql-bench` クレートの criterion ベンチマークで、10,000 行の `events` (16 カラム、10 バッチ) と 2,000 行の `labels` (10 カラム、4 バッチ) に対して `execute_with_tables` を実行した。最適化前のプランはすべてのカラムを読み、最適化後のプランは射影、フィルタの押し下げ、build 側の選択を使う。入力の複製は計測の外側で行った。

| クエリ | 最適化前 (ms) | 最適化後 (ms) | 倍率 |
| --- | ---: | ---: | ---: |
| `count_star` | 1.497 | 0.131 | 11.4 |
| `join_projection` | 3.590 | 1.128 | 3.2 |
| `join_selective` | 2.827 | 0.624 | 4.5 |
| `join_swapped` | 2.751 | 0.606 | 4.5 |
| `join_swapped_full` | 2.946 | 0.863 | 3.4 |
| `union` | 2.554 | 1.101 | 2.3 |
| `subquery_in` | 2.767 | 0.964 | 2.9 |
| `cte` | 5.199 | 1.225 | 4.2 |
| `window` | 7.122 | 1.448 | 4.9 |
| `window_sum` | 7.646 | 2.117 | 3.6 |

最適化そのものにかかる時間は 0.17 マイクロ秒から 1.09 マイクロ秒で、実行時間に対して無視できる。

## Rust でのピークメモリ

`sql-bench` クレートの `sql_memory` 例で、100,000 行の `events` (16 カラム、10 バッチ) と 20,000 行の `labels` (10 カラム、4 バッチ) に対して実行した。`peak_alloc` で、データセットと入力の複製を含む実行前の割り当て (`baseline`) と、実行中の追加のピーク (`extra peak`) を記録した。値はプロセスの RSS ではなく、システムアロケーターを通した割り当ての合計である。

| クエリ | 最適化前の追加ピーク | 最適化後の追加ピーク | 改善前のベースライン | 改善後のベースライン |
| --- | ---: | ---: | ---: | ---: |
| `count_star` | 55.4 MiB | 796 B | 258.4 MiB | 184.7 MiB |
| `join_projection` | 87.1 MiB | 7.3 MiB | 255.6 MiB | 179.2 MiB |
| `join_selective` | 87.1 MiB | 7.3 MiB | 255.6 MiB | 179.2 MiB |
| `join_swapped` | 87.1 MiB | 9.6 MiB | 259.6 MiB | 187.1 MiB |
| `join_swapped_full` | 87.1 MiB | 14.0 MiB | 259.6 MiB | 187.1 MiB |
| `union` | 55.4 MiB | 22.4 MiB | 254.6 MiB | 177.1 MiB |
| `subquery_in` | 55.4 MiB | 7.3 MiB | 254.6 MiB | 177.1 MiB |
| `cte` | 59.4 MiB | 7.3 MiB | 263.0 MiB | 193.9 MiB |
| `window` | 59.4 MiB | 7.3 MiB | 263.0 MiB | 193.9 MiB |
| `window_sum` | 59.4 MiB | 10.5 MiB | 267.5 MiB | 203.0 MiB |

`baseline` にはデータセットと入力の複製が含まれる。最適化後は入力の複製が射影したカラムだけになるため、`baseline` も小さくなる。たとえば `join_projection` では、`baseline` が約 255.6 MiB から約 179.2 MiB に減った。

## 残っている性能課題

- `LIMIT` をスキャンへ押し下げていない。`LIMIT 1` でも対象のファイルを読み切る
- バッチ単位の実行とストリーミングは未対応である。スキャンした行と、JOIN、集合演算、集計、ウィンドウ関数の中間結果をメモリに載せる
- 外部結合、集合演算、派生テーブル、CTE の外側の `WHERE` は、結合や内側のプランへは押し下げない。一部の条件はファイルの枝刈りにだけ使う
- 結合順の最適化は未対応である。ハッシュテーブルの build 側を小さい側にするだけである
- 式の評価は行単位で、`Batch::row` が行ごとに `Vec` を作る。列指向の式評価にすると、CPU とメモリをさらに減らせる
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
```

## 関連ファイル

- [SQL リファレンス](SQL.md)
- [ブラウザのベンチマーク](../js/benchmarks/sql.bench.ts)
- [ブラウザのベンチマークのクエリとデータセット](../js/benchmarks/sql_main.ts)
- [Rust の実行時間ベンチマーク](../sql-bench/benches/sql.rs)
- [Rust のピークメモリ計測](../sql-bench/examples/sql_memory.rs)
- [Rust のベンチマーク用データセット](../sql-bench/src/lib.rs)
