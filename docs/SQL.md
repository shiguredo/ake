# Ake SQL リファレンス

SQL を使う場合は、まず DuckDB-Wasm を採用することを検討すべきである。DuckDB-Wasm は高機能であり、性能も良い。Ake の SQL は、ちょっとした確認や集計のためのものに留める。性能は DuckDB-Wasm の方が良い。

`Store.query()` は、DuckDB-Wasm 互換 SQL のほんの一部を実行できる。Ake の SQL は限られた機能だけを扱う。すべての SQL を実行できるわけではない。未対応の SQL はエラーになる。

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
- `FROM` の派生テーブル、スカラーサブクエリ、`IN` / `NOT IN` / `EXISTS` / `NOT EXISTS` サブクエリ
- `WITH` 句による非再帰 CTE、CTE のカラム別名、先行 CTE の参照
- ウィンドウ関数: `row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg`、`min`、`max`、`lag`、`lead`、`first_value`、`last_value`
- `OVER` の `PARTITION BY` と `ORDER BY`
- `*`、`table.*`、式、別名
- `WHERE`、`GROUP BY`、`HAVING`、`ORDER BY`、`LIMIT`、`OFFSET`、`DISTINCT`
- 集計関数: `count`、`sum`、`min`、`max`、`avg`、`mean`
- 式: 算術演算、比較、`AND` / `OR` / `NOT`、`IS NULL` / `IS NOT NULL`、`IN`、`BETWEEN`、括弧
- `ORDER BY` の `ASC` / `DESC`、`NULLS FIRST` / `NULLS LAST`
- `LIMIT` と `OFFSET` はどちらの順でも書ける
- `GROUP BY` と `ORDER BY` では、選択リストの別名と序数を使える
- 削除ベクターの適用、統計情報によるファイルの枝刈り、必要なカラムだけの読み取り
- 列指向の結果
- `AbortSignal` と、行数、メモリ、ページサイズ、ファイルサイズの上限

## できないこと

- 相関サブクエリ
- 再帰 CTE (`WITH RECURSIVE`)、`MATERIALIZED` / `NOT MATERIALIZED`
- `GROUP BY` や集計関数とウィンドウ関数の併用、`WHERE` や `HAVING` など選択リスト以外でのウィンドウ関数
- ウィンドウのフレーム指定 (`ROWS` / `RANGE` / `GROUPS`)、名前付きウィンドウ、`FILTER`、`DISTINCT`
- `USING`、`NATURAL JOIN`、`ASOF JOIN`、`SEMI JOIN`、`ANTI JOIN`
- 集合演算のオペランドを括弧で囲む構文、集合演算の `ORDER BY` の式
- `LIKE`、`CAST`、`CASE`、集計関数とウィンドウ関数以外の関数、テーブル関数 (`iceberg_scan` を含む)
- 書き込み (`INSERT`、`UPDATE`、`DELETE`、`CREATE`)
- JSON テーブル、時刻型と VARIANT 型のカラム、Ake が書く形式以外の Parquet
- 過去のスナップショットの指定。読むのは現在のスナップショットだけ
- ストリーミング。v1 はスキャンした行をすべてメモリに載せる
- `DECIMAL` を結果型にする式
- `FROM` のない `SELECT`、空の選択リスト、複数の文
- `count(DISTINCT expr)`、`FILTER`、集計関数の中の `ORDER BY`、`WITHIN GROUP`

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

JOIN では、各テーブルに必要なカラムだけを読み、`WHERE` の片側だけを参照する条件をファイルの枝刈りに使う。`INNER JOIN` と `CROSS JOIN` では、片側だけを参照する `WHERE` の条件を結合の入力へ押し下げる。`LEFT JOIN`、`RIGHT JOIN`、`FULL JOIN` では、`WHERE` の条件はファイルの枝刈りにだけ使い、行のフィルタは結合の上に残す。v1 は結合の両側と結果をメモリに載せる。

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

サブクエリは相関させられない。内側から外側のカラムを参照するクエリは束縛エラーになる。サブクエリの内側も最適化し、必要なカラムだけを読む。サブクエリの内側の `WHERE` はファイルの枝刈りに使う。派生テーブルの外側の `WHERE` は内側へ押し下げない。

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

`row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg`、`min`、`max`、`lag`、`lead`、`first_value`、`last_value` を `OVER` で使える。`OVER` には `PARTITION BY` と `ORDER BY` を指定できる。

```sql
SELECT id, sum(value) OVER (PARTITION BY kind ORDER BY id) AS running
FROM events
ORDER BY id
```

`ORDER BY` を指定した場合の既定のフレームは、パーティションの先頭から現在行のピアまでである。`ORDER BY` を指定しない場合は、パーティション全体がフレームになる。`last_value` はこの既定のフレームに従うため、`ORDER BY` を指定すると現在行のピアの最後の値を返す。

ウィンドウ関数は選択リストだけで使える。`WHERE`、`GROUP BY`、`HAVING`、`JOIN` の `ON`、`ORDER BY` では使えない。`GROUP BY` や集計関数と同じ SELECT では使えない。フレームの指定、名前付きウィンドウ、`FILTER`、`DISTINCT` は未対応である。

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

- Ake の SQL は、ちょっとした確認や集計のためのものに留める。大量のデータの解析には DuckDB-Wasm を使う。v1 はスキャンした行と、JOIN、集合演算、サブクエリ、CTE、集計、ウィンドウ関数の中間結果をメモリに載せる
- `LIMIT` はスキャンへ押し下げない。`LIMIT 1` でも対象のファイルを読み切る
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
