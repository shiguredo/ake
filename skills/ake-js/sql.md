# Ake SQL

`Store.query(sql, options?)` は、Ake のスカラーテーブルに対して DuckDB-Wasm 互換 SQL の一部を実行し、カラムごとに値をまとめた結果を返す。SQL の実行は専用の Worker で行い、SQL の Wasm はクエリのたびに読み込む。

> [!NOTE]
> ブラウザで Ake にため込んだデータを解析する場合は、DuckDB-Wasm を検討すること。Ake SQL は、イベントログの確認や集計に必要な機能に絞っている。

## 使い方

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({ directory: "ake" });
const table = await store.openTable("rtc_stats", {
  stats_time: "float64",
  connection: "string",
  type: "string",
  bytes_sent: "float64?",
});
table.append({
  stats_time: Date.now(),
  connection: "caller",
  type: "data-channel",
  bytes_sent: 1024,
});
await store.commit();

const result = await store.query(`
  SELECT type, count(*) AS rows
  FROM rtc_stats
  GROUP BY type
  ORDER BY rows DESC
`);

console.log(result.rowCount);
console.log(result.columns.map((column) => column.name));
```

`FROM` と `JOIN` には、`openTable()` で登録したテーブル名を指定する。JSON テーブルは指定できない。SQL は現在のスナップショットだけを読む。

## 結果

`QueryResult` は `rowCount` と `columns` を持つ。各カラムは `name`、`type`、`values` を持ち、NULL を含む場合は `validity` も持つ。

| `type` | `values` |
| --- | --- |
| `boolean` | `Uint8Array` (0 が false、1 が true) |
| `int32` | `Int32Array` |
| `int64` | `BigInt64Array` |
| `int128` | `readonly bigint[]` |
| `float32` | `Float32Array` |
| `float64` | `Float64Array` |
| `string` | `readonly string[]` |
| `binary` | `readonly Uint8Array[]` |
| `null` | `Uint8Array` (すべて NULL) |

`validity` は行ごとに 1 が値あり、0 が NULL である。NULL が 1 つもないカラムでは省略する。行ごとの値は `column.values[row]` で読む。

## オプション

| オプション | 既定値 | 内容 |
| --- | --- | --- |
| `signal` | なし | 実行を中止する `AbortSignal` |
| `maxRows` | `1_000_000` | 読み出す行数の上限 |
| `maxBytes` | `268_435_456` | 読み出した値が占める推定バイト数の上限 |
| `maxPageBytes` | `16_777_216` | Parquet の 1 ページの展開後のバイト数の上限 |
| `maxFileBytes` | `134_217_728` | 1 つのファイルのバイト数の上限 |

## 使える SQL

- 複数テーブルの `SELECT`、`JOIN`、カンマ結合、自己結合
- `INNER JOIN`、`LEFT [OUTER] JOIN`、`RIGHT [OUTER] JOIN`、`FULL [OUTER] JOIN`、`CROSS JOIN`
- `UNION`、`UNION ALL`、`INTERSECT`、`INTERSECT ALL`、`EXCEPT`、`EXCEPT ALL`
- `FROM` の派生テーブル、スカラーサブクエリ、`IN` / `NOT IN` / `EXISTS` / `NOT EXISTS` サブクエリ、相関サブクエリ
- `WITH` 句による非再帰 CTE、CTE のカラム別名、先行 CTE の参照
- ウィンドウ関数: `row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg` (`mean`)、`min`、`max`、`lag`、`lead`、`first_value`、`last_value`
- `OVER` の `PARTITION BY` と `ORDER BY`
- ウィンドウのフレーム指定 (`ROWS`、`RANGE`、`GROUPS`、`PRECEDING`、`FOLLOWING`、`UNBOUNDED`、`CURRENT ROW`)
- `GROUP BY` や集計関数とウィンドウ関数の併用
- `*`、`table.*`、式、別名
- `WHERE`、`GROUP BY`、`HAVING`、`ORDER BY`、`LIMIT`、`OFFSET`、`DISTINCT`
- 集計関数: `count`、`sum`、`min`、`max`、`avg`、`mean`、`count(DISTINCT expr)`、`FILTER (WHERE ...)`
- 式: 算術演算、比較、`AND` / `OR` / `NOT`、`IS NULL` / `IS NOT NULL`、`IN`、`BETWEEN`、`CASE`、`COALESCE`、`CAST` / `TRY_CAST`、`LIKE` / `ILIKE`、括弧
- `ORDER BY` の `ASC` / `DESC`、`NULLS FIRST` / `NULLS LAST`
- `LIMIT` と `OFFSET` はどちらの順でも書ける
- `GROUP BY` と `ORDER BY` では、選択リストの別名と序数を使える
- 削除ベクターの適用、統計情報によるファイルの枝刈り、必要なカラムだけの読み取り
- カラムごとに値をまとめた結果
- `AbortSignal` と、行数、メモリ、ページサイズ、ファイルサイズの上限

### 式

比較 (`=`、`<>`、`<`、`<=`、`>`、`>=`)、論理 (`AND`、`OR`、`NOT`)、算術 (`+`、`-`、`*`、`/`、`//`、`%`)、`IS NULL` / `IS NOT NULL`、`IN` / `NOT IN`、`BETWEEN` / `NOT BETWEEN` を扱う。`/` は浮動小数点の除算、`//` は整数の除算、`%` は剰余である。比較と論理演算は SQL の三値論理に従う。`IN` / `NOT IN` は値のリストとサブクエリを受け付ける。`BETWEEN` は両端を含む。`||` による文字列の連結は未対応である。

`CASE` は検索 CASE と単純 CASE を扱う。`COALESCE` は引数を先頭から評価し、最初の NULL でない値を返す。`CAST` は Ake の型の間で明示的に変換する。変換先は `BOOLEAN`、`INTEGER`、`BIGINT`、`HUGEINT`、`FLOAT`、`DOUBLE`、`VARCHAR` とその別名である。`TINYINT`、`SMALLINT`、`DECIMAL`、長さを指定する型は未対応である。浮動小数点と DECIMAL から文字列への変換、バイト列の変換は未対応である。`TRY_CAST` は `CAST` と同じ変換を扱い、変換できない文字列や範囲を超える値ではエラーにせず NULL を返す。未対応の型変換は `CAST` と同じく束縛時にエラーになる。

`LIKE` と `ILIKE` は `%` と `_` を使う。`LIKE` は大文字小文字を区別し、`ILIKE` は区別しない。`NOT LIKE` と `NOT ILIKE` も扱う。`ESCAPE`、`GLOB`、`SIMILAR TO`、`REGEXP`、`RLIKE` は未対応である。

### 集計

集計関数には `DISTINCT` と `FILTER (WHERE ...)` を付けられる。`count(*)` は行数を数え、`count(expr)` は NULL でない値を数える。`count` は `BIGINT` を返す。`sum` は整数と真偽値なら `HUGEINT`、浮動小数点なら `DOUBLE` を返す。`avg` (`mean`) は `DOUBLE` を返す。`min` と `max` は引数と同じ型を返す。`sum` は文字列、バイト列、`DECIMAL` を、`avg` は真偽値、文字列、バイト列を、`min` と `max` は `DECIMAL` を受け付けない。`DECIMAL` を返す集計は未対応である。

### ウィンドウ関数

`row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg` (`mean`)、`min`、`max`、`lag`、`lead`、`first_value`、`last_value` を `OVER` で使える。`OVER` には `PARTITION BY` と `ORDER BY` を指定できる。フレームは `ROWS`、`RANGE`、`GROUPS` と `PRECEDING`、`FOLLOWING`、`UNBOUNDED`、`CURRENT ROW` を扱う。`RANGE` で `PRECEDING` や `FOLLOWING` を使う場合は、`ORDER BY` が 1 つで、その式の型が整数または浮動小数点でなければならない。`EXCLUDE`、名前付きウィンドウ、ウィンドウ関数の `DISTINCT` と `FILTER` は未対応である。ウィンドウ関数は選択リストだけで使える。

## できないこと

- 再帰 CTE (`WITH RECURSIVE`)、`MATERIALIZED` / `NOT MATERIALIZED`
- `WHERE` や `HAVING` など選択リスト以外でのウィンドウ関数
- 名前付きウィンドウ、ウィンドウ関数の `FILTER` と `DISTINCT`
- `USING`、`NATURAL JOIN`、`ASOF JOIN`、`SEMI JOIN`、`ANTI JOIN`
- 集合演算のオペランドを括弧で囲む構文、集合演算の `ORDER BY` の式
- `COALESCE` と `CAST` / `TRY_CAST` 以外のスカラー関数 (`split_part`、`lower`、`upper`、`length`、`epoch_ms` など) と、`iceberg_scan` などのテーブル関数
- `IS TRUE` / `IS FALSE` / `IS UNKNOWN`、`IS DISTINCT FROM`、`ISNULL` / `NOTNULL`
- 文字列の連結 (`||`)
- 配列型 (`LIST`) と配列リテラル、`STRUCT` 型、`UNNEST`、`DATE` / `TIME` / `TIMESTAMP` / `INTERVAL` の型とリテラル
- 書き込み (`INSERT`、`UPDATE`、`DELETE`、`CREATE`)
- JSON テーブル、時刻型と VARIANT 型のカラム、Ake が書く形式以外の Parquet
- 過去のスナップショットの指定。読むのは現在のスナップショットだけ
- 結果のストリーミング。`QueryResult` はすべての行をメモリに載せる
- 複数テーブルのクエリでのスキャンのストリーミング。スキャン層がすべての入力バッチをメモリに載せる
- `DECIMAL` を結果型にする式
- `FROM` のない `SELECT`、`VALUES`、`TABLE`、空の選択リスト、複数の文
- 集計関数の中の `ORDER BY`、`WITHIN GROUP`
- その他の DuckDB 構文 (`DISTINCT ON`、`QUALIFY`、`GROUP BY ALL`、`ORDER BY ALL`、`LIMIT BY`、`PIVOT` / `UNPIVOT` など)

## 注意

- 単一テーブルで JOIN・集合演算・サブクエリ・CTE を使わないクエリは、データファイルごとにバッチを処理し、スキャンした行をすべては保持しない。それ以外のクエリは、スキャン層がすべての入力バッチをメモリに載せる
- 実行器は中間結果をバッチ単位で流す。ソートとウィンドウ関数は入力を、集計はグループの状態を、`DISTINCT` と集合演算は重複判定の集合を保持する。JOIN は build 側を保持し、probe 側がスキャンと射影だけの場合はバッチごとに流す
- 結果は `QueryResult` としてすべてメモリに載せる
- `LIMIT` は、並び替えや集計、フィルタ、重複の除去がない経路ではスキャンへ押し下げる。単一テーブルのストリーミング実行では、フィルタや重複の除去があっても `LIMIT` に達した時点で残りのデータファイルを読むのをやめる。並び替え、集計、ウィンドウ関数、集合演算がある場合や、複数テーブルのクエリでは、`LIMIT` が小さくても対象のファイルを読み切る
- 相関サブクエリは外側の行ごとに実行する。外側の行数が多いと遅くなる
- 集計後の結果に対して評価する式 (選択リストの集計関数の外側、`HAVING`、`ORDER BY`) に相関サブクエリを書くことはできない
- SQL の入力は 1 MiB 以下、トークンは 100,000 個以下、式の入れ子は 128 段以下、単項演算子は 64 個以下
- `LIMIT` と `OFFSET` には 0 以上の整数リテラルだけを指定できる
- SQL の Wasm は別成果物で、クエリごとに専用の Worker で読み込む
- メインスレッドが OPFS から Parquet と Puffin を読み、SQL の Worker へ渡す。暗号化ストアでは Parquet を復号した平文を渡す。エンジンは暗号を知らない
- SQL のエンジンは、Ake が書く形式の Parquet だけを読む
- 集計関数の外にあるカラム参照は、`GROUP BY` に含める必要がある。`HAVING` は `GROUP BY` または集計関数がある場合だけ書ける
- `ORDER BY` の NULL の既定の位置は `NULLS LAST` である。`NaN` は `NaN` どうしを等しいものとして扱い、数値より大きいものとして並べる。`-0.0` と `0.0` は等しい
- `DISTINCT` と `ORDER BY` を組み合わせる場合は、`ORDER BY` の式が選択リストに含まれている必要がある
- `DECIMAL` を結果型にする式は未対応である。比較など、途中の計算に `DECIMAL` を使うことはできる
- `HUGEINT` の結果は `bigint[]` で返す。Ake は Arrow に依存しない。DuckDB-Wasm は `HUGEINT` を Arrow の `DecimalBigNum` で返す
- 浮動小数点の集計は、加算の順序の違いにより DuckDB-Wasm と完全には一致しないことがある

## DuckDB-Wasm への移行

DuckDB-Wasm で同じ問い合わせを実行する場合は、`FROM <テーブル名>` を `iceberg_scan('<テーブルの場所>')` に置き換える。Ake は `iceberg_scan` テーブル関数を実装しない。テーブルの場所は `store.snapshot()` のカタログレコードから取得する。DuckDB-Wasm の使い方は [duckdb_wasm.md](duckdb_wasm.md) を参照する。

## 参考

- [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md)
