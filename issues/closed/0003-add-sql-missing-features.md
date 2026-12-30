# Ake SQL に優先する不足機能を追加する

- Created: 2026-12-30
- Completed: 2026-12-30
- Branch: develop
- Polished: {YYYY-MM-DD}

## 目的

sora-devtools の SQL コンソールと集計で必要になる、DuckDB 互換 SQL の不足機能を追加する。
対象は次の 5 件である。

1. `string_agg`
2. 分位点集計のウィンドウ関数 (`median`、`quantile_cont`、`quantile_disc`)
3. `IS DISTINCT FROM`
4. `FROM` のない `SELECT` と `VALUES`
5. `PIVOT` (`IN` を明示する形)

実装は、小さく独立した `string_agg` と `IS DISTINCT FROM` から始め、分位点ウィンドウ、`FROM` のない `SELECT` / `VALUES`、`PIVOT` の順に進める。

## 現状

- `ake-sql/src/aggregate.rs` の `AggregateFunction` に `string_agg` がない
- `ake-sql/src/binder.rs` の `bind_window` が `median`、`quantile_cont`、`quantile_disc` をウィンドウ関数として拒否している。`ake-sql/src/executor/aggregate.rs` の `AggregateState::Quantile` は `result` のたびにサンプルを複製してソートし、ウィンドウ実行器は行またはピアグループごとに `result` を呼ぶため、移動フレームでは性能が大幅に落ちる
- `ake-sql/src/parser.rs` の `parse_is` が `IS DISTINCT FROM` を未対応にしている
- `ake-sql/src/parser.rs` の `parse_select_core` が `SELECT` に `FROM` を必須とし、`VALUES` を未対応にしている。`ake-sql/src/ast.rs` の `SelectStatement.from` は `TableFactor` 固定である
- `js/src/sql/worker.ts` の `runQuery` はテーブル名が 0 件のクエリを拒否し、`ake-sql-wasm/src/lib.rs` の `MultiTableQuery::execute` はスキャナが 0 件の場合を実行済みとしてエラーにする
- `PIVOT` は未対応である
- `docs/SQL.md` と `skills/ake-js/sql.md` の「できないこと」に上記が記載されている

## 設計方針

### 共通の前提

- 挙動は DuckDB 2.0.1 と DuckDB-Wasm に合わせる
- テーブルを読むクエリは、DuckDB-Wasm で `FROM` を `iceberg_scan('<テーブルの場所>')` に置き換えて比較できることを維持する。テーブルを読むクエリの `FROM` 必須は変えない
- `FROM` のない `SELECT` と `VALUES` はテーブルを読まないため、DuckDB-Wasm でそのまま実行して比較する。Ake 独自の構文にはしない
- `PIVOT` の `IN` なし自動列検出は、静的な出力スキーマと衝突するため対象外とする。`IN` を明示する形だけを扱う
- 仕様の根拠は DuckDB 2.0.1 の実際の挙動とし、差分テストで確認する

### `string_agg`

- `AggregateFunction` に `StringAgg` を追加し、引数 2 個、結果型 `VARCHAR` とする
- 第 1 引数は既存の `CAST` で文字列に変換できる型を `VARCHAR` にそろえる。浮動小数点から文字列への `CAST` は現状未対応なので、必要になった時点で別途扱う
- 第 2 引数は DuckDB と同じく定数式に限定し、`NULL` の区切り文字では結果を `NULL` にする。`NULL` の値は無視し、非 `NULL` がなければ `NULL` を返す
- 実行器は 1 つの `String` に追記し、既存の `DISTINCT`、`FILTER`、`OVER` の経路を使う
- 集計関数の中の `ORDER BY` と `WITHIN GROUP` は対象外とする

### 分位点集計のウィンドウ関数

- `bind_window` の拒否を外し、既存の分位点の位置の正規化を集計とウィンドウで共有する
- ウィンドウ実行器に分位点専用の経路を追加する。パーティションごとに引数値を 1 回だけ評価して順位を圧縮し、Fenwick 木で順位ごとの件数を管理する。フレーム境界は既存の `window_frame_bounds` を使い、開始と終了の移動に合わせて追加と削除を行う
- これにより、実行分位点と移動分位点を `O(n log n)`、メモリ `O(n)` で計算する。行ごとのソートと状態の作り直しを行わない
- 補間の有無、負の位置、結果型、`NaN` の扱いは既存の分位点の計算規則を共有する
- 分位点以外のウィンドウ集計の経路は変更しない

### `IS DISTINCT FROM`

- `BinaryOp` に `IS DISTINCT FROM` と `IS NOT DISTINCT FROM` を追加し、パーサーの `parse_is` で解析する
- 束縛は既存の比較と同じく両辺を共通型へ変換する
- 実行は、両辺が `NULL` なら「異ならない」、片方だけ `NULL` なら「異なる」、両方非 `NULL` なら既存の `compare_non_null_values` で判定する
- `IS NOT DISTINCT FROM` はその否定とし、`NaN` やリストのネストした `NULL` の扱いも DuckDB の差分テストで確認する

### `FROM` のない `SELECT` と `VALUES`

- `TableFactor` に `SingleRow` と `Values` を追加する。`SelectStatement.from` は `TableFactor` のままにする
- `FROM` のない `SELECT` は `SingleRow` を入力にし、`WHERE`、`GROUP BY`、`HAVING`、`QUALIFY`、ウィンドウ関数、`ORDER BY`、`LIMIT` を既存の処理で扱う
- `VALUES` はトップレベルと `FROM (VALUES ...) AS t(x, y)` の両方を扱う。トップレベルの `VALUES` は、ワイルドカードの選択リストと `TableFactor::Values` を持つ `SelectStatement` として扱い、`ORDER BY`、`LIMIT`、集合演算、CTE に乗せる
- `VALUES` の各行は空のスコープで束縛し、カラム参照、集計、ウィンドウを書けなくする。カラムごとに既存の共通型へそろえ、カラム名は別名がなければ `col0`、`col1` にする
- `SELECT *` は `FROM` がない場合に束縛エラーにする
- `LogicalPlan` に葉の `Values` を追加し、最適化器、実行器、ストリーミング判定、サブクエリ収集、出力幅と行数の見積もりの網羅マッチを更新する。`FROM` なしの `SELECT` は 0 カラム 1 行の `Values` として表す
- `execute_with_tables` は空の入力でも動くようにし、単一テーブル用の `execute` がスキャンを持たないプランを扱えるようにする
- `query_table_names` と `query_has_subquery` は `Values` の行の式を走査する。JS worker はテーブル名が 0 件の場合に `MultiTableQuery` を 0 テーブルで実行する。`MultiTableQuery::execute` はスキャナ 0 件を許し、二重実行だけを拒否する
- `docs/SQL.md` の互換性の説明を、テーブルを読むクエリは `iceberg_scan` に置き換えて比較し、テーブルを読まないクエリは DuckDB-Wasm で直接比較する形に改める

### `PIVOT`

- `IN` を明示する形を対象とし、`PIVOT t ON s IN (...) USING ... GROUP BY ...` と `FROM t PIVOT (... FOR s IN (...))` の両方を扱う
- 束縛時に `GROUP BY` と `FILTER` 付きの条件付き集計へ書き換え、1 回のスキャンで全ピボット列を作る。カラムごとにスキャンして `UNION ALL` する方式は使わない
- 出力カラム名、グループ化の既定、複数集計、`NULL` のピボット値の扱いは DuckDB 2.0.1 の差分テストで確認する

## 完了条件

- `string_agg` が基本、`NULL`、`DISTINCT`、`FILTER`、`OVER`、空のグループ、`NULL` の区切り文字、定数でない区切り文字のエラーについて DuckDB 差分テストを通る
- 分位点ウィンドウが `median`、`quantile_cont`、`quantile_disc` の `ROWS`、`RANGE`、`GROUPS`、移動フレーム、実行フレーム、`PARTITION BY`、空フレーム、全 `NULL`、負の位置、`ORDER BY` なしについて DuckDB 差分テストを通る。大きなパーティションでの性能回帰テストがあり、行ごとのソートや状態の作り直しをしていないことを確認できる
- `IS DISTINCT FROM` と `IS NOT DISTINCT FROM` が `NULL` 同士、片側 `NULL`、`NaN`、リストのネストした `NULL`、型変換、比較演算子との優先順位について DuckDB 差分テストを通る
- `FROM` のない `SELECT` が式、`WHERE false`、`count(*)`、ウィンドウ関数、`DISTINCT`、`ORDER BY`、`LIMIT`、スカラーサブクエリ、`EXISTS (SELECT 1)` について DuckDB 差分テストを通る
- `VALUES` がトップレベル、テーブル因子、列別名、`NULL`、型の統一、集合演算、`WITH v AS (VALUES ...)` について DuckDB 差分テストを通る。`SELECT *` は束縛エラーになる
- テーブルと `VALUES` を混ぜたクエリが、DuckDB-Wasm でテーブルの `FROM` だけを `iceberg_scan` に置き換えた結果と一致する
- wasm と JS worker でテーブル 0 件のクエリを実行でき、既存のテーブルクエリの経路に変化がない
- `PIVOT` の `IN` を明示する簡易文とテーブル節が、基本、グループ化、複数集計、別名、`NULL` のピボット値、`ORDER BY`、`LIMIT` について DuckDB 差分テストを通る。`IN` なしの自動検出は未対応としてドキュメントに残る
- `cargo test --workspace`、`cargo clippy`、`cargo fmt` と、関連する JS の型検査、テストが通る
- `docs/SQL.md` と `skills/ake-js/sql.md` が実装に合わせて更新される

## 解決方法

- `AggregateFunction::StringAgg` と `AggregateState::StringAgg` を追加し、区切り文字の定数検査と `NULL` の扱いを実装した
- `bind_window` の分位点の拒否を外し、`executor/window.rs` に順位圧縮と Fenwick 木による分位点ウィンドウの専用経路を追加した
- `BinaryOp::IsDistinctFrom` と `IsNotDistinctFrom` を追加し、NULL 安全な比較を実装した
- `TableFactor::SingleRow` と `Values`、`LogicalPlan::Values` を追加し、パーサー、束縛、最適化、実行、wasm、JS worker の 0 テーブル経路を対応させた
- `TableFactor::Pivot` を追加し、`IN` 明示の簡易文とテーブル節を `FILTER` 付きの条件付き集計へ書き換えた
- DuckDB 差分テスト、wasm のテーブル名と 0 テーブル実行のテスト、JS の SQL E2E を追加し、`cargo test --workspace`、clippy、fmt、`vp check`、`vp run typecheck`、`vp test run`、Playwright の SQL E2E を通した
