# Ake SQL リファレンス

> [!NOTE]
> ブラウザで Ake にため込んだデータを解析する場合は、DuckDB-Wasm を検討すること。

`Store.query()` は、Ake のテーブルを対象に DuckDB-Wasm 互換 SQL のほんの一部を実行する。Ake の SQL は、イベントログの確認や集計に必要な機能に絞っている。すべての SQL を実行できるわけではない。未対応の SQL はエラーになる。

## 使い方

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({ directory: "ake" });
const table = await store.openTable("rtc_stats", {
  timestamp_ms: "float64",
  kind: "string",
  value: "int32?",
});
table.append({ timestamp_ms: Date.now(), kind: "audio", value: 20 });
table.append({ timestamp_ms: Date.now(), kind: "video", value: 30 });
await store.commit();

const result = await store.query(`
  SELECT kind, count(*) AS n, sum(value) AS total
  FROM rtc_stats
  WHERE value > 10
  GROUP BY kind
  ORDER BY kind
`);
```

結果は `QueryResult` で、`rowCount` と `columns` を持つ。上の例では、次の値が返る。

```typescript
result.rowCount; // 2

result.columns[0];
// { name: "kind", type: "string", values: ["audio", "video"] }

result.columns[1];
// { name: "n", type: "int64", values: BigInt64Array([1n, 1n]) }

result.columns[2];
// { name: "total", type: "int128", values: [20n, 30n] }
```

## できること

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

## テーブルの指定

`FROM` と `JOIN` にはテーブル名を指定する。テーブルは `openTable()` で登録済みで、カタログに記録されている必要がある。JSON テーブルは未対応である。

DuckDB-Wasm へ移行するときは、`FROM` を `iceberg_scan('<テーブルの場所>')` に置き換える。Ake は `iceberg_scan` テーブル関数を実装しない。

## JOIN

`ON` に結合条件を指定する。等値条件はハッシュ結合で、それ以外の条件は入れ子ループで実行する。`ON` を省略できるのは `CROSS JOIN` とカンマ結合だけである。

```sql
SELECT events.id, labels.label
FROM events
LEFT JOIN labels ON events.id = labels.id
ORDER BY events.id
```

同じテーブルを結合する場合は、別名を付けて区別する。

```sql
SELECT a.id, b.id
FROM events AS a
JOIN events AS b ON a.id = b.id
```

JOIN では、各テーブルに必要なカラムだけを読み、`WHERE` の片側だけを参照する条件をファイルの枝刈りに使う。`INNER JOIN` と `CROSS JOIN` では、片側だけを参照する `WHERE` の条件を結合の入力へ押し下げる。`LEFT JOIN`、`RIGHT JOIN`、`FULL JOIN` では、`WHERE` の条件はファイルの枝刈りにだけ使い、行のフィルタは結合の上に残す。実行時は、ハッシュ結合の build 側をメモリに載せ、probe 側がスキャンと射影だけの場合はバッチごとに流す。それ以外の場合は両側をメモリに載せる。結合の結果はバッチごとに流す。

## 集合演算

`UNION`、`INTERSECT`、`EXCEPT` と、それぞれの `ALL` を扱う。`ALL` を省略した場合は重複を除く。NULL は集合演算では互いに等しいものとして扱う。

```sql
SELECT id FROM events
UNION
SELECT id FROM labels
ORDER BY id
```

`INTERSECT` は `UNION` と `EXCEPT` より優先順位が高い。`UNION` と `EXCEPT` は左から順に適用する。左右のカラムの数は同じである必要があり、型は共通型にそろえる。結果のカラム名は左側の SELECT から取る。

`ORDER BY`、`LIMIT`、`OFFSET` は集合演算全体に掛かる。`ORDER BY` には出力カラムの名前か序数を指定する。集合演算では、各ブランチに必要なカラムだけを読む。`UNION ALL` は不要なカラムを落とせる。`UNION`、`INTERSECT`、`EXCEPT` は重複や一致の判定にすべての出力カラムを使う。集合演算の上にある `WHERE` はブランチへ押し下げない。各ブランチの `WHERE` はファイルの枝刈りに使う。

## サブクエリ

`FROM` には派生テーブルを書ける。別名を付けると、外側からその別名でカラムを参照できる。

```sql
SELECT t.id
FROM (SELECT id FROM events WHERE id > 3) AS t
ORDER BY t.id
```

スカラーサブクエリは 1 列を返す必要がある。0 行の場合は NULL になり、2 行以上を返した場合は実行時エラーになる。`IN` と `NOT IN` のサブクエリは 1 列を返す必要があり、NULL は SQL の三値論理に従う。`EXISTS` と `NOT EXISTS` は行の有無だけを見る。

サブクエリは外側のカラムを参照できる。外側を参照できるのは、スカラーサブクエリ、`IN` / `NOT IN`、`EXISTS` / `NOT EXISTS` の式サブクエリである。`FROM` の派生テーブルは外側を参照できない。外側のカラムを参照するサブクエリは、外側の行ごとに評価する。入れ子のサブクエリから、外側の複数の段のカラムを参照できる。

`GROUP BY` や集計関数がある問い合わせでは、`WHERE`、`GROUP BY`、集計関数の引数と `FILTER` の中で相関サブクエリを使える。集計後の結果に対して評価する式、たとえば選択リストの集計関数の外側や `HAVING`、`ORDER BY` に相関サブクエリを書くことはできない。`GROUP BY` に含まれる式は集計前に評価するため、相関サブクエリを使える。

サブクエリの内側も最適化し、必要なカラムだけを読む。サブクエリの内側の `WHERE` はファイルの枝刈りに使う。派生テーブルの外側の `WHERE` は内側へ押し下げない。

## 式

比較 (`=`、`<>`、`<`、`<=`、`>`、`>=`)、論理 (`AND`、`OR`、`NOT`)、算術 (`+`、`-`、`*`、`/`、`//`、`%`)、`IS NULL` / `IS NOT NULL`、`IN` / `NOT IN`、`BETWEEN` / `NOT BETWEEN` を扱う。`/` は浮動小数点の除算、`//` は整数の除算、`%` は剰余である。比較と論理演算は SQL の三値論理に従う。`IN` / `NOT IN` は値のリストとサブクエリを受け付ける。`BETWEEN` は両端を含む。`||` による文字列の連結は未対応である。

`CASE` は検索 CASE と単純 CASE を扱う。`WHEN` は上から順に評価し、最初に真になった `THEN` の値を返す。`ELSE` を省略した場合は NULL を返す。単純 CASE は対象と `WHEN` の値を `=` で比べる。結果の型は、すべての `THEN` と `ELSE` の共通型に揃える。

```sql
SELECT id,
       CASE WHEN value IS NULL THEN 'missing'
            WHEN value > 30 THEN 'high'
            ELSE 'low'
       END AS label
FROM events
ORDER BY id
```

`COALESCE` は引数を先頭から評価し、最初の NULL でない値を返す。すべて NULL の場合は NULL を返す。結果の型は引数の共通型に揃える。

`CAST` は Ake の型の間で明示的に変換する。変換先には `BOOLEAN`、`INTEGER` (`INT`)、`BIGINT`、`HUGEINT`、`FLOAT`、`DOUBLE`、`VARCHAR` とその別名を指定できる。`TINYINT`、`SMALLINT`、`DECIMAL` と、長さを指定する型は未対応である。整数と真偽値から文字列、文字列から数値と真偽値、整数の拡大と縮小、真偽値と整数の相互変換、真偽値から浮動小数点、浮動小数点と整数の相互変換、DECIMAL から整数と浮動小数点への変換を扱う。浮動小数点から整数への変換は偶数への丸め (half-to-even) で、DECIMAL から整数への変換は 0 から遠い方へ丸める。変換できない文字列や範囲を超える値は実行時エラーになる。`TRY_CAST` は `CAST` と同じ変換を扱い、変換できない文字列や範囲を超える値ではエラーにせず NULL を返す。未対応の型変換は `CAST` と同じく束縛時にエラーになる。浮動小数点と DECIMAL から文字列への変換、バイト列の変換は未対応である。

`LIKE` と `ILIKE` は `%` (任意の長さの文字列) と `_` (任意の 1 文字) を使ったパターン一致を扱う。`LIKE` は大文字小文字を区別し、`ILIKE` は区別しない。`NOT LIKE` と `NOT ILIKE` も扱う。`ESCAPE`、`GLOB`、`SIMILAR TO`、`REGEXP`、`RLIKE` は未対応である。左右の値は文字列でなければならない。パターンが NULL の場合は NULL を返す。

## 集計

集計関数には `DISTINCT` と `FILTER (WHERE ...)` を付けられる。`DISTINCT` は重複する値を 1 つにまとめてから集計する。NULL は重複の判定に含めず、`count` は数えない。`FILTER` は条件を満たす行だけを集計する。条件は真偽値でなければならず、`FILTER` の中に集計は書けない。

`count(*)` は行数を数え、`count(expr)` は NULL でない値を数える。`count` は `BIGINT` を返す。`sum` は整数と真偽値なら `HUGEINT`、浮動小数点なら `DOUBLE` を返す。`avg` (`mean`) は `DOUBLE` を返す。`min` と `max` は引数と同じ型を返す。`sum` は文字列、バイト列、`DECIMAL` を、`avg` は真偽値、文字列、バイト列を、`min` と `max` は `DECIMAL` を受け付けない。`DECIMAL` を返す集計は未対応である。

```sql
SELECT kind,
       count(*) FILTER (WHERE value IS NOT NULL) AS n,
       count(DISTINCT value) AS distinct_values
FROM events
GROUP BY kind
ORDER BY kind
```

`DISTINCT` と `FILTER` は同じ集計に同時に付けられる。`FILTER` の条件が NULL になる行は、条件を満たさないものとして扱う。ウィンドウ関数に `DISTINCT` や `FILTER` は付けられない。集計関数の中の `ORDER BY` と `WITHIN GROUP` は未対応である。

## CTE

`WITH` 句で非再帰の CTE を定義できる。後ろの CTE は前の CTE を参照でき、本体はすべての CTE を参照できる。CTE の名前はカタログのテーブル名より優先する。

```sql
WITH recent AS (
  SELECT id, kind FROM events WHERE id > 3
)
SELECT id, kind FROM recent ORDER BY id
```

CTE にはカラムの別名を付けられる。CTE はインライン化され、参照するたびに実行される。同じ CTE を複数回参照すると、その回数だけスキャンする。CTE の参照先も最適化し、外側が必要とするカラムだけを読む。CTE の内側の `WHERE` はファイルの枝刈りに使う。CTE の外側の `WHERE` は内側へ押し下げない。

```sql
WITH recent(x) AS (SELECT id FROM events WHERE id > 3)
SELECT x FROM recent ORDER BY x
```

## ウィンドウ関数

`row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg` (`mean`)、`min`、`max`、`lag`、`lead`、`first_value`、`last_value` を `OVER` で使える。`OVER` には `PARTITION BY` と `ORDER BY` を指定できる。

```sql
SELECT id, sum(value) OVER (PARTITION BY kind ORDER BY id) AS running
FROM events
ORDER BY id
```

`ORDER BY` を指定した場合の既定のフレームは、パーティションの先頭から現在行のピアまでである。`ORDER BY` を指定しない場合は、パーティション全体がフレームになる。`last_value` はこの既定のフレームに従うため、`ORDER BY` を指定すると現在行のピアの最後の値を返す。

ウィンドウ関数は選択リストだけで使える。`WHERE`、`GROUP BY`、`HAVING`、`JOIN` の `ON`、`ORDER BY` にウィンドウ関数を書くことはできない。選択リストの別名や序数で `ORDER BY` することはできる。`GROUP BY` や集計関数と同じ SELECT でも使える。その場合は集計後の結果に対してウィンドウ関数を計算し、ウィンドウの引数、`PARTITION BY`、`ORDER BY` に集計関数とグループのカラムを書ける。

```sql
SELECT kind,
       count(*) AS n,
       row_number() OVER (ORDER BY count(*) DESC, kind) AS rank
FROM events
GROUP BY kind
ORDER BY kind
```

ウィンドウ関数に `DISTINCT` や `FILTER` は付けられない。名前付きウィンドウは未対応である。

フレームは `ROWS`、`RANGE`、`GROUPS` で指定できる。`BETWEEN` で始まりと終わりを指定するか、始まりだけを指定する。始まりだけを指定した場合は、終わりが `CURRENT ROW` になる。境界には `UNBOUNDED PRECEDING`、`UNBOUNDED FOLLOWING`、`CURRENT ROW`、`n PRECEDING`、`n FOLLOWING` を指定できる。`n` は 0 以上の整数リテラルである。

`ROWS` は行数、`RANGE` は `ORDER BY` の値の範囲、`GROUPS` はピアグループの数でフレームを決める。`RANGE` で `PRECEDING` や `FOLLOWING` を使う場合は、`ORDER BY` が 1 つで、その式の型が整数または浮動小数点でなければならない。`RANGE` で `UNBOUNDED` と `CURRENT ROW` だけを使う場合は、複数の `ORDER BY` を指定できる。フレームは `sum`、`avg`、`count`、`min`、`max`、`first_value`、`last_value` に影響する。`row_number`、`rank`、`dense_rank`、`lag`、`lead` はフレームに影響されない。`EXCLUDE` は未対応である。

`lag` と `lead` のオフセットは 0 以上の整数リテラルで指定する。既定値は省略できる。ウィンドウ関数は `WHERE` の後、`DISTINCT` と `ORDER BY` と `LIMIT` の前に計算する。ウィンドウ関数では、必要な引数と `PARTITION BY` / `ORDER BY` のカラムだけを読み、不要なウィンドウ関数は計算しない。`WHERE` はファイルの枝刈りに使う。

## 結果

`QueryResult` は `rowCount` と `columns` を持つ。各カラムは `name`、`type`、`values` を持つ。NULL を含むカラムは `validity` も持つ。

| `type` | `values` |
| --- | --- |
| `boolean` | `Uint8Array` (0 が false、1 が true) |
| `int32` | `Int32Array` |
| `int64` | `BigInt64Array` |
| `int128` | `bigint[]` |
| `float32` | `Float32Array` |
| `float64` | `Float64Array` |
| `string` | `string[]` |
| `binary` | `Uint8Array[]` |
| `null` | `Uint8Array` (すべて NULL、`validity` はすべて 0) |

`validity` は行ごとに 1 が値あり、0 が NULL である。NULL が 1 つもないカラムでは `validity` を省略する。

## オプション

`Store.query(sql, options?)` の `options` には次のものを指定できる。

| オプション | 既定値 | 内容 |
| --- | --- | --- |
| `signal` | なし | 実行を中止する `AbortSignal` |
| `maxRows` | `1_000_000` | 読み出す行数の上限 |
| `maxBytes` | `268_435_456` | 読み出した値が占める推定バイト数の上限 |
| `maxPageBytes` | `16_777_216` | Parquet の 1 ページの展開後のバイト数の上限 |
| `maxFileBytes` | `134_217_728` | 1 つのファイルのバイト数の上限 |

## 注意

- 単一テーブルで JOIN・集合演算・サブクエリ・CTE を使わないクエリは、データファイルごとにバッチを処理し、スキャンした行をすべては保持しない。それ以外のクエリは、スキャン層がすべての入力バッチをメモリに載せる
- 実行器は中間結果をバッチ単位で流す。ソートとウィンドウ関数は入力を、集計はグループの状態を、`DISTINCT` と集合演算は重複判定の集合を保持する。JOIN は build 側を保持し、probe 側がスキャンと射影だけの場合はバッチごとに流す
- 結果は `QueryResult` としてすべてメモリに載せる
- `LIMIT` は、並び替えや集計、フィルタ、重複の除去がない経路ではスキャンへ押し下げる。単一テーブルのストリーミング実行では、フィルタや重複の除去があっても `LIMIT` に達した時点で残りのデータファイルを読むのをやめる。並び替え、集計、ウィンドウ関数、集合演算がある場合や、複数テーブルのクエリでは、`LIMIT` が小さくても対象のファイルを読み切る
- 相関サブクエリは外側の行ごとに実行する。外側の行数が多いと遅くなる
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

## 参考

- [API リファレンス](API.md)
- [性能ベンチマーク](SQL_BENCHMARK.md)
- [DuckDB-Wasm の概要](https://duckdb.org/docs/stable/clients/wasm/overview)
- [DuckDB の Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview)
- [DuckDB v2.0.1 の PEG 文法](https://github.com/duckdb/duckdb/tree/v2.0.1/src/parser/peg)
