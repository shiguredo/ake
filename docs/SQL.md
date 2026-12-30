# Ake SQL リファレンス

DuckDB-Wasm で書いた SQL が、Ake ではそのまま動かないことがある。`Store.query()` が実行できるのは、Ake のテーブルに対する DuckDB-Wasm 互換 SQL のほんの一部である。イベントログの確認や集計に必要な機能に絞っており、未対応の SQL はエラーになる。

> [!NOTE]
> ブラウザにため込んだデータを広く解析する場合は、DuckDB-Wasm を使う。

DuckDB-Wasm との互換性は、テーブルを読むクエリでは DuckDB-Wasm の `FROM` を `iceberg_scan('<テーブルの場所>')` に置き換えて実行することを前提にする。`FROM` のない `SELECT` や `VALUES` のようにテーブルを読まないクエリは、DuckDB-Wasm でそのまま実行して比較する。`TABLE` は未対応である。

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
- `INNER JOIN`、`LEFT [OUTER] JOIN`、`RIGHT [OUTER] JOIN`、`FULL [OUTER] JOIN`、`CROSS JOIN`、`ASOF JOIN`、`ASOF LEFT JOIN`
- `LIST` 型 (`BOOLEAN[]`、`INTEGER[]`、`VARCHAR[]` など)、配列リテラル `[...]`、`LIST_VALUE`、JSON のテキストから `CAST` で作るリスト
- `FROM` の `UNNEST` (カンマ結合と `CROSS JOIN`)、`WITH ORDINALITY`
- `UNION`、`UNION ALL`、`INTERSECT`、`INTERSECT ALL`、`EXCEPT`、`EXCEPT ALL`
- `FROM` の派生テーブル、スカラーサブクエリ、`IN` / `NOT IN` / `EXISTS` / `NOT EXISTS` サブクエリ、相関サブクエリ
- `WITH` 句による非再帰 CTE、CTE のカラム別名、先行 CTE の参照
- ウィンドウ関数: `row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg` (`mean`)、`min`、`max`、`arg_max` (`argmax`、`max_by`)、`arg_min` (`argmin`、`min_by`)、`median`、`quantile_cont`、`quantile_disc` (`quantile`)、`lag`、`lead`、`first_value`、`last_value`
- `OVER` の `PARTITION BY` と `ORDER BY`
- ウィンドウのフレーム指定 (`ROWS`、`RANGE`、`GROUPS`、`PRECEDING`、`FOLLOWING`、`UNBOUNDED`、`CURRENT ROW`)
- `GROUP BY` や集計関数とウィンドウ関数の併用
- `*`、`table.*`、式、別名
- `WHERE`、`GROUP BY`、`HAVING`、`QUALIFY`、`ORDER BY`、`LIMIT`、`OFFSET`、`DISTINCT`、`DISTINCT ON (式, ...)`
- `GROUP BY ALL`、`ORDER BY ALL`、簡易 `UNPIVOT` 文、`PIVOT` (`IN` を明示する簡易文と `FROM` のテーブル節)
- `FROM` のない `SELECT` と `VALUES` (`VALUES` の文とテーブル因子)
- 集計関数: `count`、`sum`、`min`、`max`、`avg`、`mean`、`arg_max` (`argmax`、`max_by`)、`arg_min` (`argmin`、`min_by`)、`median`、`quantile_cont`、`quantile_disc` (`quantile`)、`string_agg`、`DISTINCT`、`FILTER (WHERE ...)`
- スカラー関数: `COALESCE`、`CAST` / `TRY_CAST`、`lower` (`lcase`)、`upper` (`ucase`)、`length` (`char_length`、`character_length`、`len`)、`split_part`、`json_extract` (`json_extract_path`)、`json_extract_string` (`json_extract_path_text`)、`regexp_matches`、`regexp_full_match`、`regexp_extract`、`regexp_replace`、`regexp_extract_all`、`epoch_ms`、`to_timestamp`、`make_timestamp`、`make_date`、`make_time`、`last_day`、`date_trunc`、`date_part` (`datepart`)、`date_diff` (`datediff`、`date_sub`、`datesub`)、`strftime`、`strptime`、`try_strptime`、`timezone`、`time_bucket`、`now`、`transaction_timestamp`、`get_current_timestamp`、`current_date`、`today`、`current_localtimestamp`、`current_localtime`
- `DECIMAL` の加減算・乗算・剰余、`DECIMAL` を結果型にする式、`DECIMAL` を返す集計
- `TIMESTAMP` / `TIMESTAMPTZ` / `DATE` / `TIME` / `INTERVAL` の型、型リテラル、比較、キャスト、時間型の並び替え・グループ化・集計
- 裸の `current_timestamp` / `current_date` / `localtimestamp` / `localtime`
- `DATE` / `TIME` / `TIMESTAMP` / `TIMESTAMPTZ` / `INTERVAL` の `date_part` / `EXTRACT` と成分関数 (`year`、`month`、`day`、`hour`、`minute`、`second`、`dayofweek`、`yearweek`、`dayname` など)
- 時間型の算術演算、`INTERVAL` の加減算と乗除算と平均、現在時刻、`AT TIME ZONE`、IANA タイムゾーン名
- 式: 算術演算、比較、`AND` / `OR` / `NOT`、`IS NULL` / `IS NOT NULL`、`IS DISTINCT FROM` / `IS NOT DISTINCT FROM`、`IN`、`BETWEEN`、`CASE`、`LIKE` / `ILIKE`、`||`、`->` / `->>`、`~` / `!~` / `~*` / `!~*`、括弧
- `ORDER BY` の `ASC` / `DESC`、`NULLS FIRST` / `NULLS LAST`
- `LIMIT` と `OFFSET` はどちらの順でも書ける
- `GROUP BY` と `ORDER BY` では、選択リストの別名と序数を使える (`GROUP BY ALL` と `ORDER BY ALL` を除く)
- 削除ベクターの適用、統計情報によるファイルの枝刈り、必要なカラムだけの読み取り
- カラムごとに値をまとめた結果
- `AbortSignal` と、行数、メモリ、ページサイズ、ファイルサイズの上限

## できないこと

- 再帰 CTE (`WITH RECURSIVE`)、`MATERIALIZED` / `NOT MATERIALIZED`
- `WHERE` や `HAVING`、`ORDER BY` など、選択リスト・`QUALIFY`・`DISTINCT ON` 以外でのウィンドウ関数
- 名前付きウィンドウ、ウィンドウ関数の `FILTER` と `DISTINCT`
- `USING`、`NATURAL JOIN`、`SEMI JOIN`、`ANTI JOIN`、`ASOF RIGHT JOIN`、`ASOF FULL JOIN`
- 集合演算のオペランドを括弧で囲む構文、集合演算の `ORDER BY` の式
- 上記のスカラー関数以外 (`regexp_like` など) と、`iceberg_scan` などのテーブル関数
- `IS TRUE` / `IS FALSE` / `IS UNKNOWN`、`ISNULL` / `NOTNULL`
- `STRUCT` 型、ネストした `LIST`、リストの添字 (`col[1]`)、選択リストの `UNNEST`、`LEFT JOIN UNNEST`、`UNNEST` だけの `FROM`、`TIMESTAMP(p)` と `TIME(p)` の精度指定
- 書き込み (`INSERT`、`UPDATE`、`DELETE`、`CREATE`)
- JSON テーブル、JSON 型のカラム、VARIANT 型のカラム、Iceberg の `timestamp` (タイムゾーンなし) のカラム、Ake が書く形式以外の Parquet
- 過去のスナップショットの指定。読むのは現在のスナップショットだけ
- 結果のストリーミング。`QueryResult` はすべての行をメモリに載せる
- 複数テーブルのクエリでのスキャンのストリーミング。スキャン層がすべての入力バッチをメモリに載せる
- `TABLE`、空の選択リスト、複数の文
- 集計関数の中の `ORDER BY`、`WITHIN GROUP`
- `UNPIVOT` のテーブル節 (`FROM t UNPIVOT (...)`)、`INCLUDE NULLS`、`COLUMNS(*)`、`ON` の式と `(a, b) AS 名前` のグループ化、複数の `VALUE` カラム、`WITH` を伴う `UNPIVOT`、サブクエリの中の `UNPIVOT`
- `current_time` / `get_current_time` (`TIME WITH TIME ZONE`)、`infinity` / `-infinity`
- `TIME` に対する `date_trunc` と `strftime`、`INTERVAL` に対する `strftime` と `date_diff` と `date_sub`、時間型ごとに使えない成分関数
- `date_part` の配列指定 (`date_part(['year', ...], ts)` の STRUCT を返す形)
- `PIVOT` の `IN` なし自動列検出、複数の `ON` / `FOR` カラム、`USING` を省略した簡易 `PIVOT`、その他の DuckDB 構文

## テーブルの指定

テーブルを読むクエリでは、`FROM` と `JOIN` にテーブル名を指定する。テーブルは `openTable()` で登録済みで、カタログに記録されている必要がある。JSON テーブルは未対応である。`FROM` のない `SELECT` と `VALUES` はテーブル名を指定しない。

DuckDB-Wasm へ移行するときは、`FROM` を `iceberg_scan('<テーブルの場所>')` に置き換える。Ake は `iceberg_scan` テーブル関数を実装しない。

`FROM` のない `SELECT` と `VALUES` はテーブルを読まないため、DuckDB-Wasm でもそのまま実行して比較する。テーブルと `VALUES` を混ぜたクエリでは、テーブルの `FROM` だけを `iceberg_scan` に置き換える。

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

JOIN では、各テーブルに必要なカラムだけを読み、`WHERE` の片側だけを参照する条件をファイルの枝刈りに使う。`INNER JOIN` と `CROSS JOIN` では、片側だけを参照する `WHERE` の条件を結合の入力へ押し下げる。`LEFT JOIN`、`RIGHT JOIN`、`FULL JOIN` では、`WHERE` の条件はファイルの枝刈りにだけ使い、行のフィルタは結合の上に残す。

`ASOF JOIN` は、左側の行ごとに、右側から不等値キーの条件を満たす最も近い行を 1 つだけ選ぶ。`ON` には、左右を分けた等値比較を 0 個以上と、不等号 (`>`、`>=`、`<`、`<=`) をちょうど 1 つ、`AND` で並べて書く。不等号以外の条件は書けない。等しいキーの行が右側に複数ある場合は、右側の入力で最初に出現した行を選ぶ。NULL を含むキーは一致しない。

```sql
SELECT switched.id, stats.bytes_sent
FROM switched
ASOF JOIN stats
  ON switched.session = stats.session
 AND switched.at >= stats.at
ORDER BY switched.id
```

`ASOF LEFT JOIN` は、一致しない左側の行を右側 NULL で残す。`ASOF RIGHT JOIN` と `ASOF FULL JOIN`、および `USING` と等値・不等値以外の条件は未対応である。右側の行から最近傍を選ぶため、右側だけを参照する `WHERE` の条件はファイルの枝刈りに使わない。右側は必ずメモリに載せ、左側はバッチごとに流す。

実行時は、ハッシュ結合の build 側をメモリに載せる。probe 側がスキャンと射影だけなら、バッチごとに流す。それ以外では両側をメモリに載せる。結合の結果はバッチごとに流す。

## LIST と UNNEST

`LIST` 型は `BOOLEAN[]`、`INTEGER[]`、`BIGINT[]`、`HUGEINT[]`、`FLOAT[]`、`DOUBLE[]`、`DECIMAL(p, s)[]`、`VARCHAR[]`、`BLOB[]`、`TIMESTAMP[]`、`TIMESTAMPTZ[]`、`DATE[]`、`TIME[]`、`INTERVAL[]` を扱う。要素型はネストできない。リストは `[1, 2, 3]` または `LIST_VALUE(1, 2, 3)` で作り、空のリストは `[]` になる。要素の型は共通型にそろえ、`CAST([] AS VARCHAR[])` のように空のリストや要素が NULL だけのリストも要素型を指定できる。

`CAST` で JSON の配列のテキストからリストを作れる。要素型には `VARCHAR`、`BOOLEAN`、整数、浮動小数点、`DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ`、`INTERVAL` を指定できる。JSON の文字列は `VARCHAR` なら引用符を外し、数値と真偽値はその値に、オブジェクトと配列は空白を含まない JSON のテキストにする。JSON の `null` は SQL の NULL になり、数値や日時の要素型には文字列に書いた値もキャストできる。入力が配列でない場合や JSON として不正な場合は実行時エラーになり、`TRY_CAST` は NULL を返す。

```sql
SELECT u.tag
FROM events,
  UNNEST(CAST(json_extract_string(payload, '$.tags') AS VARCHAR[])) AS u(tag)
ORDER BY u.tag
```

`UNNEST(list)` は、左側の行ごとにリストの要素を 1 行ずつ出力する。`FROM t, UNNEST(t.list) AS u(x)` と `FROM t CROSS JOIN UNNEST(t.list) AS u(x)` の形で書き、`UNNEST` の式は左側のテーブルのカラムを参照できる。出力は左側のカラムの後ろに要素のカラムを 1 つ追加する。要素は NULL になりうる。空のリストと NULL のリストは 0 行を出力する。`WITH ORDINALITY` を付けると、1 始まりの `BIGINT` のカラムが要素のカラムの後ろに追加される。カラムの別名を指定しない場合、要素のカラム名は `unnest`、番号のカラム名は `ordinality` になる。

`UNNEST` はカンマ結合と `CROSS JOIN` だけで使い、`ON` を伴う結合や `LEFT JOIN`、`RIGHT JOIN`、`FULL JOIN` には置けない。`FROM` に `UNNEST` だけを書くこともできない。選択リストの `UNNEST` (`SELECT UNNEST(list)`) とリストの添字 (`list[1]`) は未対応である。複数の `UNNEST` を並べると、それぞれの結果の直積になる。出力の順序は `ORDER BY` がなければ保証しない。

`UNNEST` を含むプランでは、フィルタの押し下げと `LIMIT` のスキャンへの押し下げを行わない。`UNNEST` の結果を保持するための行数上限はなく、リストの要素数だけ行が増える。

## 集合演算

`UNION`、`INTERSECT`、`EXCEPT` と、それぞれの `ALL` を使える。`ALL` を省略した場合は重複を除く。NULL は集合演算では互いに等しいものとして扱う。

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

サブクエリは外側のカラムを参照できる。ただし、参照できるのは式サブクエリだけである。スカラーサブクエリ、`IN` / `NOT IN`、`EXISTS` / `NOT EXISTS` が対象で、`FROM` の派生テーブルは外側を参照できない。外側を参照するサブクエリは、外側の行ごとに評価する。入れ子にすると、複数の段にわたって外側のカラムを参照できる。

`GROUP BY` や集計関数がある問い合わせでは、`WHERE`、`GROUP BY`、集計関数の引数と `FILTER` の中で相関サブクエリを使える。集計後の結果に対して評価する式、たとえば選択リストの集計関数の外側や `HAVING`、`QUALIFY`、`ORDER BY` に相関サブクエリを書くことはできない。`GROUP BY` に含まれる式は集計前に評価するため、相関サブクエリを使える。

サブクエリの内側も最適化し、必要なカラムだけを読む。サブクエリの内側の `WHERE` はファイルの枝刈りに使う。派生テーブルの外側の `WHERE` は内側へ押し下げない。

## 式

式には、比較 (`=`、`<>`、`<`、`<=`、`>`、`>=`)、論理 (`AND`、`OR`、`NOT`)、算術 (`+`、`-`、`*`、`/`、`//`、`%`)、`IS NULL` / `IS NOT NULL`、`IN` / `NOT IN`、`BETWEEN` / `NOT BETWEEN` を書ける。`/` は浮動小数点の除算、`//` は整数の除算、`%` は剰余である。比較と論理演算は SQL の三値論理に従う。`IN` / `NOT IN` は値のリストとサブクエリを受け付ける。`BETWEEN` は両端を含む。`||` は文字列の連結、`->` と `->>` は JSON の抽出、`~`、`!~`、`~*`、`!~*` は正規表現のマッチに使う。`||` は比較より強く、加算より弱い。`->` と `->>` は加算より弱く、`||` より強い。

`IS DISTINCT FROM` と `IS NOT DISTINCT FROM` は NULL を安全に比較する。両辺が NULL なら「異ならない」とし、片方だけ NULL なら「異なる」とする。両方非 NULL なら `=` / `<>` と同じ順序で比べる。`NaN` どうしは異ならず、リストのネストした NULL も等しいものとして扱う。`IS DISTINCT FROM` は比較演算子より低い優先順位で、右辺には比較式を書ける。

`||` は、文字列、真偽値、整数、`DECIMAL` を文字列に変換して連結する。どちらかが NULL なら NULL を返す。バイト列どうしはバイト列として連結する。浮動小数点 (`FLOAT` / `DOUBLE`) と、バイト列と文字列などの混在は未対応である。

`DECIMAL` を含む加減算・乗算・剰余は、DuckDB 2.0.1 と同じ桁数とスケールの規則で `DECIMAL` を返す。整数は `INTEGER` を `DECIMAL(10, 0)`、`BIGINT` を `DECIMAL(19, 0)`、`HUGEINT` を `DECIMAL(38, 0)` として扱う。加減算と剰余はスケールの大きい方にそろえ、乗算はスケールを足し合わせる。加減算は結果の桁数を 38 桁に収め、乗算は `INT64` の範囲に収まる場合は 18 桁に、収まらない場合は 38 桁に収める。乗算でスケールの和が 38 を超える場合は束縛時エラーになり、結果の桁数に収まらない値は実行時エラーになる。剰余は結果の桁数が 38 を超える場合に `DOUBLE` で計算する。`/` は `DECIMAL` を含んでいても `DOUBLE` (`FLOAT` どうしの場合は `FLOAT`) を返し、`//` も `DECIMAL` を含む場合は `DOUBLE` を返して小数部を切り捨てない。

`CASE` には検索 CASE と単純 CASE がある。`WHEN` は上から順に評価し、最初に真になった `THEN` の値を返す。`ELSE` を省略した場合は NULL を返す。単純 CASE は対象と `WHEN` の値を `=` で比べる。結果の型は、すべての `THEN` と `ELSE` の共通型に揃える。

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

`CAST` は Ake の型の間で明示的に変換する。変換先には `BOOLEAN`、`INTEGER` (`INT`)、`BIGINT`、`HUGEINT`、`FLOAT`、`DOUBLE`、`VARCHAR` とその別名、`TIMESTAMP`、`TIMESTAMPTZ`、`TIMESTAMP WITH TIME ZONE`、`TIMESTAMP WITHOUT TIME ZONE`、`DATE`、`TIME`、`INTERVAL` を指定できる。`TINYINT`、`SMALLINT`、`DECIMAL`、長さを指定する型、`TIMESTAMP(p)`、`TIME(p)` は未対応である。整数と真偽値から文字列、文字列から数値と真偽値、整数の拡大と縮小、真偽値と整数の相互変換、真偽値から浮動小数点、浮動小数点と整数の相互変換、DECIMAL から整数と浮動小数点と文字列への変換、文字列と時間型および `INTERVAL` の相互変換、`TIMESTAMP` と `TIMESTAMPTZ`、`DATE` と `TIMESTAMP` / `TIMESTAMPTZ` の相互変換、`TIMESTAMP` から `TIME` への変換を扱う。`INTERVAL` と数値や日付型の相互変換はできない。浮動小数点から整数への変換は偶数への丸め (half-to-even) で、DECIMAL から整数への変換は 0 から遠い方へ丸める。変換できない文字列や範囲を超える値は実行時エラーになる。`TRY_CAST` は `CAST` と同じ変換を扱い、変換できない文字列や範囲を超える値ではエラーにせず NULL を返す。未対応の型変換は `CAST` と同じく束縛時にエラーになる。浮動小数点から文字列への変換、バイト列の変換は未対応である。時間型の変換規則は「時間型と時間関数」を参照する。

`LIKE` と `ILIKE` は `%` (任意の長さの文字列) と `_` (任意の 1 文字) を使ったパターン一致を行う。`LIKE` は大文字小文字を区別し、`ILIKE` は区別しない。`NOT LIKE` と `NOT ILIKE` も扱う。`ESCAPE`、`GLOB`、`SIMILAR TO`、`REGEXP`、`RLIKE` は未対応である。正規表現のマッチには `~`、`!~`、`~*`、`!~*` を使う。左右の値は文字列でなければならない。パターンが NULL の場合は NULL を返す。

## スカラー関数

### 文字列関数

`lower` (`lcase`) は文字列を小文字に、`upper` (`ucase`) は文字列を大文字にする。NULL は NULL を返す。

`length` (`char_length`、`character_length`、`len`) は文字列の文字数 (Unicode スカラーの数) を `BIGINT` で返す。NULL は NULL を返す。

`split_part(string, delimiter, index)` は、`delimiter` で分割した `index` 番目の文字列を返す。`index` は 1 始まりで、負の場合は末尾から数える。`index` が 0 か範囲外の場合は空文字列を返す。`delimiter` が空文字列の場合は 1 文字ごとに分割する。引数に NULL がある場合は NULL を返す。`index` は整数型のみで、文字列の `index` は未対応である。

### JSON 関数

`json_extract` (`json_extract_path`) と `json_extract_string` (`json_extract_path_text`) は、JSON を含む `VARCHAR` からパスで値を取り出す。JSON 型のカラムは未対応である。JSON テーブルの payload は VARIANT 型であり、Ake SQL ではまだ読めないため、JSON 関数は `VARCHAR` のカラムに対して使う。

パスには、空文字列 (ルート)、`$` で始まる JSONPath (`$.key`、`$."quoted key"`、`$[N]`、`$[#-N]`、`$[-N]`)、`/` で始まる JSON Pointer、それ以外の単一のオブジェクトキーを指定できる。整数をパスとして渡すと配列の添字になり、負の場合は末尾から数える。ワイルドカード (`$.*`、`$[*]`)、再帰 (`$..key`)、スライス、フィルタは未対応である。壊れた JSON と未対応のパスは実行時エラーになる。DuckDB はワイルドカードなどで LIST を返すが、Ake は JSON 抽出関数でワイルドカードを扱わない。配列は `json_extract_string` で JSON のテキストとして取り出し、`CAST(... AS VARCHAR[])` と `UNNEST` で展開する。

`json_extract_string` は、文字列なら引用符を外して返し、数値と真偽値は表記のまま、オブジェクトと配列は空白を除いた JSON 表記で返す。パスがない場合と JSON の `null` を選んだ場合は NULL を返す。

`json_extract` は値を JSON の表記で `VARCHAR` として返す。Ake には JSON 型がないため、結果の型は `VARCHAR` になる。JSON の `null` は `"null"` という文字列を返し、パスがない場合は NULL を返す。文字列は引用符付き、数値と真偽値はその表記、オブジェクトと配列は空白を含まない JSON 表記で返す。数値や文字列の正規化は DuckDB と一部異なる。

`->` は `json_extract`、`->>` は `json_extract_string` と同じである。`->` のチェーンも書ける。優先順位は加算より弱く、`||` より強い。

### 正規表現関数

`regexp_matches(string, pattern[, options])` は文字列のどこかがパターンに一致するかを、`regexp_full_match(string, pattern[, options])` は文字列全体がパターンに一致するかを `BOOLEAN` で返す。`string` と `pattern` が NULL の場合は NULL を返す。`options` が明示的に NULL の場合は実行時エラーになる。パターンやオプションが不正な場合も実行時エラーになる。

`options` には、大文字小文字を区別する `c`、区別しない `i`、パターンをリテラルとして扱う `l`、`.` を改行に一致させる `s` を指定できる。`m`、`n`、`p` は `.` を改行に一致させない指定で、既定と同じである。`c` と `i`、`s` と `m` / `n` / `p` が両方ある場合は後から書いたものが勝つ。オプションの空白は無視する。`g` は `regexp_replace` だけで、`k` は `regexp_extract` だけで使える。それ以外の関数で `g` や `k` を指定すると実行時エラーになる。

`regexp_extract(string, pattern[, group][, options])` は指定したキャプチャグループを `VARCHAR` で返す。`group` を省略した場合は 0 (一致した全体) になる。3 番目の引数が文字列の場合は `options` として扱い、`group` は 0 になる。`group` は 0 から 9 の整数リテラルで指定する。範囲外の場合は実行時エラーになる。一致しない場合と存在しないグループは空文字列を返すが、`options` に `k` を指定した場合は一致しないときに限り入力をそのまま返す。`group` が定数でない場合は束縛時エラーになる。

`regexp_replace(string, pattern, replacement[, options])` は、`replacement` で一致した部分を置き換えて `VARCHAR` で返す。既定では最初の 1 件だけを置換し、`options` に `g` を指定すると一致したすべての箇所を置換する。一致しない場合は入力をそのまま返す。`replacement` では、`\0` から `\9` をキャプチャグループ、`\\` をバックスラッシュ 1 個として扱う。`$` はリテラルであり、`$1` は展開しない。`\` の後ろが数字でも `\` でもない場合、末尾に `\` が残る場合、存在しないグループを参照する場合、パターンが一致しない場合でも実行時エラーになる。`string`、`pattern`、`replacement` のいずれかが NULL の場合は NULL を返し、`options` が明示的に NULL の場合は実行時エラーになる。

`regexp_extract_all(string, pattern[, group][, options])` は、一致したキャプチャグループを `VARCHAR[]` で返す。`group` を省略した場合は 0 (一致した全体) になる。3 番目の引数が文字列の場合、DuckDB と同じく `group` と `options` のどちらとも解釈せず束縛時エラーにする。`options` を指定する場合は `group` を書いて 4 引数で渡す。`group` は列式でもよく、範囲はパターンのグループ数までである。負の `group` は空のリストを返し、存在しないグループは実行時エラーになる。一致しない場合は空のリストを返し、一致に参加しなかったグループの要素は NULL になる。`group` が NULL の場合と `string` または `pattern` が NULL の場合は NULL を返し、`options` が明示的に NULL の場合は実行時エラーになる。`g` と `k` は指定できない。正規表現エンジンの違いにより、省略可能なグループだけからなる空一致の回数は DuckDB と一部異なることがある。

正規表現では Unicode の `\p{...}` クラス、Unicode の大文字小文字、`\w` / `\d` / `\s` / `\b` を使える。`\w` / `\d` / `\s` / `\b` は Unicode に対応するため、ASCII のみの DuckDB の RE2 と結果が一部異なる。`\p{Alphabetic}` などの対応も DuckDB と一部異なる。

演算子 `~` は `regexp_matches(a, b)`、`!~` はその否定、`~*` は `options` に `i` を付けた `regexp_matches`、`!~*` はその否定である。`REGEXP` / `RLIKE` と `SIMILAR TO` は未対応である。DuckDB 2.0.1 は `REGEXP` / `RLIKE` 演算子を受け付けないため、`~` 系を使う。

## 時間型と時間関数

### 型と保存形式

`TIMESTAMP` はタイムゾーンを持たない日時、`TIMESTAMPTZ` (`TIMESTAMP WITH TIME ZONE`) は UTC の瞬間を表す。どちらも 1970-01-01 00:00:00 からのマイクロ秒を 64 bit 符号付き整数で持つ。暦はプロレプティック・グレゴリオ暦で、閏秒は扱わない。1 日は常に 86400 秒である。

`DATE` は 1970-01-01 からの日数を 32 bit 符号付き整数、`TIME` は真夜中からのマイクロ秒を 64 bit 符号付き整数で持つ。`DATE` は DuckDB と同じく `-2147483646` から `2147483646` までの日数を扱う。`TIME` は `24:00:00` まで表せる。

`INTERVAL` は暦月 (`months`、32 bit)、暦日 (`days`、32 bit)、マイクロ秒 (`micros`、64 bit) を別々に持つ。加算と減算では正規化せず、フィールドごとに計算する。比較、`ORDER BY`、`GROUP BY`、`DISTINCT`、`min`、`max`、`arg_max`、`arg_min` では、1 か月を 30 日、1 日を 24 時間として正規化した値を使う。たとえば `INTERVAL '1 month' = INTERVAL '30 days'` は true、`INTERVAL '1 day' = INTERVAL '24 hours'` も true になる。

Ake の SQL のセッションタイムゾーンは UTC に固定で、変更できない。DuckDB はセッションのタイムゾーンに依存するため、結果を比べるときは `SET TimeZone='UTC'` を指定する。`AT TIME ZONE`、2 引数 `timezone`、3 引数 `time_bucket` は引数で指定した IANA タイムゾーン名を使う。それ以外の計算と表示は UTC で行う。

保存層と SQL の型名は、そのまま対応するわけではない。Iceberg の `timestamptz` と Parquet の `TIMESTAMP(MICROS, isAdjustedToUTC=true)` は SQL の `TIMESTAMPTZ` として読み、JS のスキーマ型 `timestamp` もこの形である。`Store.openTable()` で作った `timestamp` カラムは、SQL では `TIMESTAMPTZ` になる。

SQL の `TIMESTAMP` は、保存層の `timestamp` とは別である。Iceberg の `timestamp` (タイムゾーンなし) と Parquet の `isAdjustedToUTC=false` のタイムスタンプはまだ読めず、SQL の `TIMESTAMP` はリテラルや計算結果の型として使う。逆に `date` と `time` は、Iceberg と Parquet のカラムを SQL の `DATE` と `TIME` として読める。JS のスキーマ型 `date` は 1970-01-01 からの日数を `number`、`time` は真夜中からのマイクロ秒を `bigint` で表す。Parquet では `DATE` を `INT32` の DATE、`TIME` を `INT64` の TIME(MICROS) として保存する。Iceberg の `date` と `time` については [API リファレンス](API.md) を参照する。

### リテラルとキャスト

`TIMESTAMP '...'`、`TIMESTAMPTZ '...'`、`TIMESTAMP WITH TIME ZONE '...'`、`TIMESTAMP WITHOUT TIME ZONE '...'`、`DATE '...'`、`TIME '...'`、`INTERVAL '...'` を書ける。`TIMESTAMPTZ` と `TIMESTAMP WITH TIME ZONE` は同じ型である。

日時は `YYYY-MM-DD` と、続けて `HH:MM[:SS[.ffffff]]` を書く。日付と時刻の区切りは空白または `T` で、空白は連続していてもよい。年は 1〜7 桁、月と日と時と分と秒は 1〜2 桁を受け付ける。秒の小数部は 7 桁目以降を切り捨て、小数部が空でも 0 として扱う。`24:00:00` は翌日の `00:00:00` になる。閏秒 (`:60`) は拒否する。日付の後に `(BC)` を付けると紀元前になり、`(BC)` は大文字小文字を区別しない。年 0 は `0000` で書け、負の年は `-1-01-01` のようにも書ける。

タイムゾーンのオフセットは `Z` または `±HH[:MM[:SS]]` で、時だけの `±HH` とコロンなしの `±HHMM` も受け付ける。各成分は 2 桁で、0〜99 を受け付け、60 分や 60 秒は繰り上げる。`TIMESTAMP` はオフセットを無視し、`TIMESTAMPTZ` はオフセットを引いて UTC に正規化する。オフセットを省略した場合は UTC として扱う。型リテラルの文字列には IANA のタイムゾーン名を書けない。`AT TIME ZONE`、2 引数 `timezone`、3 引数 `time_bucket` で IANA 名を指定する。

`DATE` は `YYYY-MM-DD` と、続けて時刻とそのオフセットを書いてもよく、日付部分だけを使う。時刻が `24:00:00` でも日付は翌日へ進まない。`TIME` は `HH:MM[:SS[.ffffff]]` で、先頭に日付を書いてもよく、日付だけなら `00:00:00` になる。時、分、秒は 1〜2 桁で、分と秒はコロンの直後が数字でなければ 0 として扱う。`TIME '24:00:00'` は 24 時として保持し、`24:00:00.000001` と `23:59:60` は拒否する。`TIME` のオフセットは無視する。

`INTERVAL '...'` は DuckDB の文字列形式を受け付ける。年、月、週、日、時、分、秒、ミリ秒、マイクロ秒と、それぞれの複数形や短縮形を書ける。先頭の `@` と末尾の `ago` も受け付ける。小数は下位の単位へ繰り下げ、たとえば `INTERVAL '1.5 hours'` は `01:30:00` になる。裸の数値は秒として扱う。負の値は各フィールドに負号として持たせ、正規化はしない。`INTERVAL '1 year 2 months 3 days 04:05:06.789'` は 1 年 2 か月 3 日 4 時間 5 分 6.789 秒を表す。

`INTERVAL n UNIT`、`INTERVAL (expr) UNIT`、`INTERVAL 'n' UNIT` の数値構文も使える。単位は年、四半期、月、週、日、時、分、秒、ミリ秒、マイクロ秒、十年、世紀、千年紀のフル名と複数形だけで、`yr` などの短縮形は使えない。式を書く場合は括弧が必要で、`INTERVAL 1 + 2 DAY` は書けない。単位のない数値構文も拒否する。数値は年、四半期、月、週、日では `INTEGER` へ切り捨て、時と分では `BIGINT` へ切り捨て、秒とミリ秒ではマイクロ秒へ最近傍の偶数丸めをする。マイクロ秒は切り捨てる。たとえば `INTERVAL 1.5 HOUR` は `01:00:00`、`INTERVAL 1.5 SECOND` は `00:00:01.5` になる。文字列、真偽値、数値、NULL を数値の式として受け付ける。

`DATE`、`TIME`、`INTERVAL` は `date_part` / `EXTRACT` に使える。`DATE` は `last_day` の引数にもできる。`DATE` は `epoch_ms`、`date_trunc`、`date_diff`、`date_sub`、`strftime`、成分関数にも渡せる。`date_trunc` は `DATE` を `TIMESTAMP` へ変換して切り捨てるため `TIMESTAMP` を返し、`TIMESTAMP` で表せない `DATE` は実行時エラーになる。`TIME` は `epoch_ms`、`date_diff`、`date_sub` と時刻の成分関数に、`INTERVAL` は `epoch_ms`、`date_trunc` と対応する成分関数に渡せる。`TIME` の `date_trunc` と `strftime`、`INTERVAL` の `strftime`、`date_diff`、`date_sub` は束縛時エラーになる。`TIME` の日付系の成分関数は束縛時エラー、`DATE` のタイムゾーン系の成分関数と `INTERVAL` の未対応の成分は実行時エラーになる。

`CAST` と `TRY_CAST` では、`VARCHAR` と時間型および `INTERVAL` の相互変換、`TIMESTAMP` と `TIMESTAMPTZ`、`DATE` と `TIMESTAMP` / `TIMESTAMPTZ` の相互変換、`TIMESTAMP` から `TIME` への変換ができる。`INTERVAL` と数値や日付型の相互変換、`TIME` から `TIMESTAMP`、`TIMESTAMPTZ` から `TIME`、`DATE` と `TIME` の相互変換はできない。`TRY_CAST` は変換できない文字列で NULL を返す。暗黙変換は `TIMESTAMP` から `TIMESTAMPTZ`、`DATE` から `TIMESTAMP`、`DATE` から `TIMESTAMPTZ` だけで、`VARCHAR` と時間型や `INTERVAL` の間、`TIMESTAMPTZ` から `TIMESTAMP`、`TIME` と他の時間型、`INTERVAL` と他の型の暗黙変換はない。文字列と比較する場合は型リテラルか `CAST` を使う。

`TIMESTAMP`、`TIMESTAMPTZ`、`DATE` を混ぜる式の共通型は、`TIMESTAMPTZ` が含まれる場合は `TIMESTAMPTZ`、含まれない場合は `TIMESTAMP` になる。`DATE` は真夜中の `TIMESTAMP` として扱う。`TIME` は `TIME` どうしでのみ比較でき、`INTERVAL` は `INTERVAL` どうしでのみ比較できる。

文字列への変換は、`TIMESTAMP` を `YYYY-MM-DD HH:MM:SS[.ffffff]` の形にし、`TIMESTAMPTZ` は末尾に `+00` を付ける。`DATE` は `YYYY-MM-DD`、`TIME` は `HH:MM:SS[.ffffff]` の形にする。小数秒は末尾の 0 を削り、`TIME` は 24 時を `24:00:00` として表す。年が 1〜9999 の範囲外の場合は `0001-01-01 (BC)` や `10000-01-01` のように表す。`INTERVAL` は `1 year 2 months 3 days 04:05:06.789`、`25:00:00`、`1 month -1 day`、`00:00:00` のように表す。年は 12 か月ごとにまとめ、月と日は 0 方向へ割った商と余りで表示する。

### 時間型の演算

`+`、`-`、`*`、`/` は時間型にも使えるが、結果型は組み合わせで変わる。

| 演算 | 結果型 |
| --- | --- |
| `DATE ± INTEGER`、`INTEGER + DATE` | `DATE` |
| `DATE ± INTERVAL`、`INTERVAL + DATE` | `TIMESTAMP` |
| `DATE + TIME`、`TIME + DATE` | `TIMESTAMP` |
| `DATE - DATE` | `BIGINT` |
| `TIME ± INTERVAL`、`INTERVAL + TIME` | `TIME` |
| `TIMESTAMP ± INTERVAL`、`INTERVAL + TIMESTAMP` | `TIMESTAMP` |
| `TIMESTAMPTZ ± INTERVAL`、`INTERVAL + TIMESTAMPTZ` | `TIMESTAMPTZ` |
| `TIMESTAMP - TIMESTAMP`、`TIMESTAMPTZ - TIMESTAMPTZ`、`TIMESTAMP` と `TIMESTAMPTZ` の差、`DATE` と `TIMESTAMP` 系の差 | `INTERVAL` |
| `INTERVAL ± INTERVAL`、`INTERVAL * 数値`、`数値 * INTERVAL`、`INTERVAL / 数値` | `INTERVAL` |

`DATE` に足せる整数は `INTEGER` だけで、`BIGINT` や `HUGEINT` は暗黙変換されない。`INTERVAL - DATE`、`TIME - TIME`、`INTERVAL + 数値`、`INTERVAL * INTERVAL`、`INTERVAL / INTERVAL`、数値を `INTERVAL` で割る演算、`//` と `%` は束縛できない。`INTERVAL` の単項マイナスは使えるが、単項プラスは束縛できない。

`TIMESTAMP` に `INTERVAL` を足すときは、暦月を加えて月末に切り詰め、そのあと日数とマイクロ秒を足す。`TIMESTAMPTZ` も UTC のマイクロ秒に対して同じ計算をする。`TIME` には `INTERVAL` のマイクロ秒だけを足し引きし、月と日は無視して 24 時間で折り返す。`TIME '24:00:00'` に 0 を足すと `00:00:00` になる。`TIMESTAMP` どうしの差は、総マイクロ秒の差を 24 時間で割り、0 方向へ切り捨てた日数と、被除数と同じ符号のマイクロ秒の余りに分けた `INTERVAL` になる。`TIMESTAMP` と `TIMESTAMPTZ` の差は、`TIMESTAMP` を UTC として計算する。`DATE` どうしの差は日数の `BIGINT` になる。

`INTERVAL` の整数倍は、係数を `INTEGER` に収まる範囲でフィールドごとに掛ける。係数が `INTEGER` の範囲を超える場合は実行時エラーになる。小数倍は月と日の小数部を下位へ繰り下げる。`INTERVAL` の除算は逆数を掛ける。0 除算と桁あふれは実行時エラーになる。

型付きの NULL は NULL を返す。型なしの NULL は DuckDB の演算子選択に合わせ、`INTERVAL + NULL`、`NULL + INTERVAL`、`NULL - INTERVAL`、`NULL / INTERVAL`、`TIME + NULL` などを束縛できない。一方、`INTERVAL - NULL`、`INTERVAL * NULL`、`NULL * INTERVAL`、`INTERVAL / NULL`、`DATE + NULL`、`TIME - NULL`、`TIMESTAMP + NULL` は NULL を返す。`NULL - DATE` は `BIGINT` の NULL、`NULL - TIMESTAMP` と `NULL - TIMESTAMPTZ` は `INTERVAL` の NULL になる。

### タイムゾーン

`ts AT TIME ZONE zone` と `timezone(zone, ts)` は、時刻を指定したタイムゾーンの壁時計へ読み替える。`TIMESTAMP` または `DATE` を渡すと、指定したタイムゾーンのローカル時刻とみなして `TIMESTAMPTZ` へ直す。`TIMESTAMPTZ` を渡すと、その瞬間を指定したタイムゾーンのローカル時刻へ直して naive な `TIMESTAMP` を返す。`TIME` と数値は渡せない。`zone` は `VARCHAR` または NULL で、IANA のタイムゾーン名だけを受け付ける。名前は大文字小文字を区別せず、`US/Eastern` のような別名も使える。`Z`、`+05:30`、数値、`INTERVAL` は受け付けない。未知名は実行時エラーになる。

タイムゾーンには Ake に同梱した IANA Time Zone Database のデータを使う。同梱データは Ake のリリースごとに更新されるスナップショットであり、実行時に自動では更新されない。夏時間の境界では、存在しないローカル時刻や二度現れるローカル時刻が生じる。存在しない時刻は遷移前のオフセットで解釈し、曖昧な時刻は標準時 (後の instant) を選ぶ。たとえば `TIMESTAMP '2024-03-10 02:30:00' AT TIME ZONE 'America/New_York'` は `2024-03-10 07:30:00+00`、`TIMESTAMP '2024-11-03 01:30:00' AT TIME ZONE 'America/New_York'` は `2024-11-03 06:30:00+00` になる。

`zone` が NULL なら NULL を返す。`ts` が NULL の場合はタイムゾーン名を検査せずに NULL を返す。`AT TIME ZONE` は加減算や文字列連結より強く結合する。右側のタイムゾーン名には基本式だけを書けるため、`'Asia' || '/Tokyo'` を 1 つの名前として使う場合は括弧を付ける。`AT TIME ZONE` と 2 引数 `timezone` の出力カラム名は `timezone(zone, time)` の形になる。`TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '1 day' AT TIME ZONE 'Asia/Tokyo'` は `INTERVAL` に `AT TIME ZONE` が結合するため束縛できない。加算の結果に適用する場合は括弧を付ける。

1 引数の `timezone(ts)` は `TIMESTAMP` または `TIMESTAMPTZ` のタイムゾーンオフセットを秒数の `BIGINT` で返す。Ake は UTC 固定なので常に 0 になる。`current_time` と `get_current_time` が返す `TIME WITH TIME ZONE` は Ake の型にないため、未対応である。`AT TIME ZONE` や 2 引数 `timezone` に型なし NULL の時刻を渡す場合、DuckDB は両方の引数が NULL のときに `TIME WITH TIME ZONE` を選ぶ。Ake はこの型を持たないため、その組み合わせは束縛できない。

### 時間関数

#### `time_bucket`

`time_bucket(width, time)` と `time_bucket(width, time, modifier)` は、`time` を幅 `width` のバケットの先頭へ切り下げる。`time` には `DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ` を渡せる。2 引数では結果の型は `time` と同じになる。3 引数で 3 引数目が origin なら、`time` と origin の共通型になる。`DATE` と `TIMESTAMP` 系を混ぜた場合は共通型へ変換し、`TIME` は `TIME` どうしでだけ組み合わせられる。3 引数目が offset の `INTERVAL` なら結果の型は `time` と同じで、`DATE`、`TIMESTAMP`、`TIMESTAMPTZ` の 3 引数目がタイムゾーン名の `VARCHAR` なら `TIMESTAMPTZ` になる。

`width` は `INTERVAL` か型なし NULL、または `INTERVAL` として解釈できる文字列リテラルでなければならない。`VARCHAR` の列や `CAST` した値は幅にできない。幅は 0 より大きくなければならず、月だけの幅か、日とマイクロ秒の幅のどちらかにする。月に日や時刻が混ざる幅、`TIMESTAMPTZ` で日に時刻が混ざる幅は実行時エラーになる。

3 引数目を省略したときの既定の原点は、日や時刻を含む幅の場合は 2000-01-03 00:00:00、月幅の場合は 2000-01-01 00:00:00 である。`TIMESTAMPTZ` では、タイムゾーンを指定した場合はその地域のローカル時刻、指定しない場合は UTC で原点を決める。日幅と月幅はローカルの暦で計算し、夏時間の境界では DuckDB と同じくバケットのずれを補正する。

3 引数目には、`INTERVAL` の offset、時刻型の origin、`TIMESTAMPTZ` のタイムゾーン名を指定できる。offset は既定の原点をずらす。origin は `DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ` のいずれかで、2 引数目と同じ共通型へ変換して使う。タイムゾーン名は `VARCHAR` または NULL で、`AT TIME ZONE` と同じく IANA の名前だけを受け付ける。未知名は実行時エラーになる。

`DATE` または `TIMESTAMP` の 3 引数目に `VARCHAR` を渡すと、`TIMESTAMPTZ` へ変換してタイムゾーンを適用する。ただし、文字列リテラルでタイムゾーンを書くと DuckDB は offset や origin とも解釈して曖昧になるため、束縛エラーになる。`CAST('Asia/Tokyo' AS VARCHAR)` のように型を付けるか、`VARCHAR` の列を使う場合は変換される。`TIMESTAMPTZ` には文字列リテラルをそのまま書ける。`TIME` にタイムゾーンは渡せない。

いずれかの引数が NULL なら NULL を返す。これは幅の検証より先に行う。幅には型なし NULL を書ける。2 引数目に型なし NULL を書いた場合、2 引数なら束縛時エラーになるが、3 引数目があればその型から結果型を決める。3 引数目が `DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ` なら同じ型、`VARCHAR` なら `TIMESTAMPTZ` になる。3 引数目が `INTERVAL` か型なし NULL なら決められず束縛時エラーになる。3 引数目の型なし NULL は `TIMESTAMP` と `TIMESTAMPTZ` では NULL になるが、`DATE` と `TIME` では offset と origin のどちらにも決められず束縛時エラーになる。出力カラム名は DuckDB と同じく、書いた引数をそのまま並べた `time_bucket(...)` の形になる。

```sql
SELECT time_bucket(INTERVAL '1 day', TIMESTAMP '2024-01-15 12:34:56');
-- 2024-01-15 00:00:00

SELECT time_bucket(INTERVAL '1 day', TIMESTAMPTZ '2024-01-15 12:34:56+00', 'Asia/Tokyo');
-- 2024-01-14 15:00:00+00
```

#### 現在時刻

現在時刻を返す式を次のように書ける。1 つのクエリの中では、どの書き方を使っても同じ時刻になる。

| 式 | 結果型 | 値 |
| --- | --- | --- |
| `current_timestamp` | `TIMESTAMPTZ` | UTC の instant |
| `now()`、`transaction_timestamp()`、`get_current_timestamp()` | `TIMESTAMPTZ` | UTC の instant |
| `current_date`、`current_date()`、`today()` | `DATE` | UTC の日付 |
| `localtimestamp`、`current_localtimestamp()` | `TIMESTAMP` | UTC の日時 |
| `localtime`、`current_localtime()` | `TIME` | UTC の時刻 |

時刻は Ake のエンジンがデータに付ける時刻と同じ論理壁時計を、クエリを実行するときに 1 度だけ読み取って使う。同じクエリの中では一定で、別の `Store.query()` では変わりうる。SQL の実行専用 Worker はクエリごとに時計の値を Wasm へ渡す。

同じ名前のカラムが今のスコープにある場合は、カラム参照が優先される。外側のスコープのカラムは優先されず、裸の現在時刻になる。`current_timestamp()`、`localtimestamp()`、`localtime()`、`current_time()` のようにカッコを付ける形は使えない。`current_time` と `get_current_time` は `TIME WITH TIME ZONE` を返すため未対応である。`now()` などの関数に引数は渡せない。

#### `epoch_ms`

`epoch_ms` は、`TIMESTAMP` または `TIMESTAMPTZ` を渡すと、1970-01-01 00:00:00 からのミリ秒数を `BIGINT` で返す。マイクロ秒を 1000 で割り、負の値も 0 方向へ切り捨てる。`DATE` は真夜中の日時として、`TIME` は真夜中からの経過時間として、`INTERVAL` は 1 か月を 30 日、1 日を 24 時間としてマイクロ秒へ換算してから 1000 で割り、いずれも `BIGINT` で返す。`INTEGER` (`INT32`) と `BIGINT` (`INT64`) を渡すと、ミリ秒数として `TIMESTAMP` を返す。型なしの `NULL` は `TIMESTAMP` 型の NULL を返す。`DATE`、`TIME`、`INTERVAL` の型付き NULL は `BIGINT` 型の NULL を返す。`HUGEINT`、`DECIMAL`、浮動小数点、文字列は受け付けない。ミリ秒からマイクロ秒への変換が範囲を超える場合は実行時エラーになる。

#### `to_timestamp`

`to_timestamp` は秒数から `TIMESTAMPTZ` を作る。整数型、浮動小数点型、`DECIMAL`、数値の `VARCHAR` を受け付ける。`NULL` は `TIMESTAMPTZ` 型の NULL を返す。秒数に 1,000,000 を掛け、マイクロ秒へ最近傍の偶数丸め (half-to-even) で丸める。`NaN`、無限大、範囲外、数値でない文字列は実行時エラーになる。真偽値は受け付けない。

#### `date_trunc`

`date_trunc(part, ts)` は `ts` を `part` の単位で切り捨てる。`part` は `VARCHAR` または NULL、`ts` は `DATE`、`TIMESTAMP`、`TIMESTAMPTZ`、`INTERVAL` のいずれかでなければならない。`DATE` は `TIMESTAMP` へ変換して切り捨て、結果は `TIMESTAMP` になる。`TIMESTAMP` と `TIMESTAMPTZ` の結果の型は入力と同じで、`INTERVAL` は `INTERVAL` を返す。`part` または `ts` が NULL の場合は NULL を返す。`ts` が型なしの NULL の場合は束縛時エラーになる。`TIME` は束縛時エラーになる。`part` の大文字小文字は区別しない。未対応の `part` は実行時エラーになる。

`TIMESTAMPTZ` は UTC で切り捨てる。日や週、月、四半期、年などの切り捨ては、負の値でも床方向へ行う。週は月曜始まり、四半期は四半期の初日になる。世紀、十年、千年紀は年を 0 方向へ切り捨てる。

`INTERVAL` では、暦月と暦日とマイクロ秒をそれぞれ 0 方向へ切り捨てる。年、四半期、十年、世紀、千年紀は月を 12、3、120、1,200、12,000 の幅で切り捨て、月の単位では日とマイクロ秒を、週の単位ではマイクロ秒を落とす。週は日を 7 の幅で切り捨てる。日は日を残してマイクロ秒を落とし、時からマイクロ秒まではマイクロ秒を各幅で切り捨てる。たとえば `date_trunc('hour', INTERVAL '1 day 2 hours 3 minutes')` は `1 day 02:00:00` になる。

| 単位 | 主な別名 |
| --- | --- |
| `millennium` | `millennia`、`mil`、`millenium` |
| `century` | `centuries`、`c`、`cent` |
| `decade` | `decades`、`dec`、`decs` |
| `year` | `years`、`y`、`yr`、`yrs` |
| `quarter` | `quarters` |
| `month` | `months`、`mon`、`mons` |
| `week` | `weeks`、`w` |
| `day` | `days`、`d`、`dayofweek`、`dow` |
| `hour` | `hours`、`h`、`hr`、`hrs` |
| `minute` | `minutes`、`min`、`mins`、`m` |
| `second` | `seconds`、`s`、`sec`、`secs`、`epoch` |
| `millisecond` | `milliseconds`、`ms`、`msec`、`msecs` |
| `microsecond` | `microseconds`、`us`、`usec`、`usecs` |

`m` は分、`epoch` は秒の別名である。DuckDB 2.0.1 で確認した別名をこの表にまとめている。

#### `date_part` と `EXTRACT`

`date_part(part, ts)` と `datepart(part, ts)` は、`ts` から `part` の成分を取り出す。`EXTRACT(part FROM ts)` は同じで、`part` には識別子または文字列リテラルを書ける。`part` は `VARCHAR` または NULL、`ts` は `DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ`、`INTERVAL` のいずれかでなければならない。`ts` が型なしの NULL の場合は束縛時エラーになる。型付きの NULL は NULL を返す。

`part` が文字列リテラルの場合、`epoch` と `julian` は `DOUBLE`、それ以外の有効な単位は `BIGINT` を返す。`part` が列や式の場合は、DuckDB と同じく `date_part` の戻り値型は `DOUBLE` になる。`part` が NULL の場合は NULL を返す。`ts` が NULL の場合は、`part` が未対応でも NULL を返す。未対応の `part` は実行時エラーになる。`part` の大文字小文字は区別しない。

| 単位 | 取り出す値 |
| --- | --- |
| `year` | 年。紀元前は負の年になる |
| `quarter` | 四半期 (1〜4) |
| `month` | 月 (1〜12) |
| `week` | ISO 週 (1〜53)。月曜始まり |
| `day` | 日 (1〜31) |
| `hour`、`minute`、`second` | 時 (0〜23)、分 (0〜59)、秒 (0〜59) |
| `millisecond`、`microsecond` | 秒の分を含むミリ秒 (0〜59999)、マイクロ秒 (0〜59999999) |
| `epoch` | 1970-01-01 00:00:00 からの秒数。小数を含む |
| `dow`、`dayofweek`、`weekday` | 曜日。日曜を 0、土曜を 6 とする |
| `isodow` | ISO の曜日。月曜を 1、日曜を 7 とする |
| `doy`、`dayofyear` | 年初からの日数 (1〜366) |
| `isoyear` | ISO 週の年。年境界で暦年と異なることがある |
| `century`、`decade`、`millennium` | 世紀、十年、千年紀。紀元前と年 0 も DuckDB と同じ規則で数える |
| `era` | 紀元後は 1、紀元前は 0 |
| `yearweek` | ISO の年と週をまとめた整数。紀元後は `年 * 100 + 週`、紀元前と年 0 は `年 * 100 - 週` |
| `timezone`、`timezone_hour`、`timezone_minute` | UTC 固定なので常に 0 |
| `julian` | ユリウス日。1970-01-01 00:00:00 は 2440588.0 |

DuckDB 2.0.1 が受理する別名も受け付ける。`m` は分、`w` と `weekofyear` は週、`dow`、`weekday`、`dayofweek` は曜日、`doy` と `dayofyear` は年初からの日数である。

入力の型によって、使える単位が異なる。使えない単位は実行時エラーになる。

| 入力型 | 使える単位 |
| --- | --- |
| `DATE` | 日付系の単位と `hour`、`minute`、`second`、`millisecond`、`microsecond`、`epoch`、`julian`、`yearweek`。`timezone`、`timezone_hour`、`timezone_minute` は使えない |
| `TIME` | `hour`、`minute`、`second`、`millisecond`、`microsecond`、`epoch`、`timezone`、`timezone_hour`、`timezone_minute` |
| `TIMESTAMP`、`TIMESTAMPTZ` | 表のすべての単位 |
| `INTERVAL` | `year`、`quarter`、`month`、`day`、`hour`、`minute`、`second`、`millisecond`、`microsecond`、`epoch`、`century`、`decade`、`millennium` |

`DATE` は 1970-01-01 からの日数から直接計算する。`hour` から `microsecond` までは 0 を返し、`epoch` は `日数 * 86400`、`julian` は `日数 + 2440588.0` になる。`DATE` の範囲全体を扱えるため、`TIMESTAMP` に変換すると範囲を超えるような日付でも計算できる。

`TIME` は日付へ変換せずに時刻のマイクロ秒から計算する。`TIME '24:00:00'` の `hour` は 24、`epoch` は 86400.0 になる。`timezone`、`timezone_hour`、`timezone_minute` は 0 を返す。

`INTERVAL` はフィールドごとに計算する。`year` は月を 12 で割った 0 方向の商、`month` はその余りになる。`quarter` は年の部分を無視し、月の余りを 3 で割った 0 方向の商に 1 を足す。たとえば `INTERVAL '14 months'` は `year` が 1、`quarter` が 1、`month` が 2、`INTERVAL '-14 months'` は `year` が -1、`quarter` が 1、`month` が -2 になる。`hour`、`minute`、`second`、`millisecond`、`microsecond` はマイクロ秒のフィールドから計算し、日へ繰り上げたり 24 時間で折り返したりしない。`INTERVAL '25 hours'` の `hour` は 25 になる。`century`、`decade`、`millennium` は年の部分を 100、10、1,000 で割った 0 方向の商になる。`epoch` は 1 年を 365.25 日、1 月を 30 日、1 日を 24 時間として換算し、マイクロ秒の小数部を足す。負の `INTERVAL` では、月の余りと時刻の成分が被除数と同じ符号になる。

`dayname`、`monthname`、`isfinite`、`epoch_us`、`epoch_ns`、`nanosecond` は `date_part` の単位ではない。`date_part` の配列指定 (`date_part(['year', ...], ts)`) も未対応である。

#### 成分関数

`year(ts)`、`month(ts)`、`day(ts)` などの成分関数は、`ts` から 1 つの成分を取り出す。引数は 1 つで、`DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ`、`INTERVAL` のうち、関数ごとに DuckDB が受け付ける型だけを受け付ける。`DATE` はすべての成分関数、`TIME` は `hour`、`minute`、`second`、`millisecond`、`microsecond`、`nanosecond`、`timezone`、`timezone_hour`、`timezone_minute`、`epoch`、`epoch_us`、`epoch_ns`、`INTERVAL` は `dayname`、`monthname`、`julian`、`isfinite` 以外の成分関数を受け付ける。それ以外の型の組み合わせは束縛時エラーになる。`ts` が型付きの NULL の場合は、各関数の戻り値型の NULL を返す。

- `year`、`quarter`、`month`、`week`、`weekofyear`、`day`、`dayofmonth`、`hour`、`minute`、`second`、`millisecond`、`microsecond`、`nanosecond`、`dayofweek`、`weekday`、`dayofyear`、`isodow`、`isoyear`、`century`、`decade`、`millennium`、`era`、`timezone`、`timezone_hour`、`timezone_minute`、`yearweek`、`epoch_us`、`epoch_ns` は `BIGINT` を返す
- `epoch` と `julian` は `DOUBLE` を返す
- `dayname` と `monthname` は英語の `VARCHAR` を返す
- `isfinite` は `BOOLEAN` を返す。Ake は無限の日時を持たないため、非 NULL の日時では常に true になる

`weekofyear` は `week`、`weekday` は `dayofweek`、`dayofmonth` は `day` の別名である。`week` は ISO 週、`dayofweek` は日曜を 0、`isodow` は月曜を 1 とする。`millisecond`、`microsecond`、`nanosecond` は秒の分を含み、`nanosecond` はマイクロ秒の精度に合わせて 1000 の倍数になる。`epoch` は秒、`epoch_us` はマイクロ秒、`epoch_ns` はナノ秒を返す。`epoch_ns` は `BIGINT` に収まらない値を実行時エラーにする。

`yearweek` は ISO 年と週をまとめた整数で、紀元後は `年 * 100 + 週`、紀元前と年 0 は `年 * 100 - 週` になる。`timezone`、`timezone_hour`、`timezone_minute` は `TIME` と `TIMESTAMP` 系では UTC 固定なので常に 0 を返すが、`DATE` と `INTERVAL` では実行時エラーになる。`dayname` は `Sunday` などの英語名、`monthname` は `January` などの英語名を返す。

`DATE`、`TIME`、`INTERVAL` に対する成分関数の計算は `date_part` と同じ規則に従う。`DATE` の `hour` から `microsecond` は 0 になり、`DATE` の範囲全体を扱えるため TIMESTAMP で表せない日付でも日付の成分を取り出せる。`TIME` の日付系の成分と、`INTERVAL` の `dayname`、`monthname`、`julian`、`isfinite` は束縛時エラーになる。`INTERVAL` の `week`、`weekofyear`、`dayofweek`、`weekday`、`dayofyear`、`isodow`、`isoyear`、`era`、`timezone`、`timezone_hour`、`timezone_minute`、`yearweek` は実行時エラーになる。

`INTERVAL` の `epoch_us` と `epoch_ns` は、1 か月を 30 日、1 日を 24 時間として換算したマイクロ秒とナノ秒を返す。`epoch` は 1 年を 365.25 日、1 か月を 30 日として換算する。`DATE` の `epoch_us` と `epoch_ns` は `DATE` の範囲全体を扱える範囲で計算し、`BIGINT` を超える場合は実行時エラーになる。

`dayname(NULL)`、`monthname(NULL)`、`julian(NULL)`、`isfinite(NULL)` のように型なしの NULL も DuckDB と同じく受け付けて NULL を返す。それ以外の成分関数は型なしの NULL を束縛で拒否する。

2 引数の `timezone` は「タイムゾーン」を参照する。

#### `date_diff` と `date_sub`

`date_diff(part, start, end)` と別名の `datediff` は、`start` と `end` の間でまたいだ `part` の境界の数を `BIGINT` で返す。`date_sub(part, start, end)` と別名の `datesub` は、`start` と `end` の間にある完了した `part` の区間の数を `BIGINT` で返す。`part` は `VARCHAR` または NULL、`start` と `end` は `DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ` でなければならない。`TIME` は `TIME` どうしでのみ組み合わせられ、`DATE`、`TIMESTAMP`、`TIMESTAMPTZ` は互いに混ぜられる。`DATE` と `TIMESTAMP` 系を混ぜた場合は共通型へ変換する。`INTERVAL` は受け付けない。両方の日時に型なしの NULL を書いた場合は束縛時エラーになる。片方だけ型なしの NULL の場合は、もう片方の型に合わせて NULL を返す。

どれかの引数が NULL なら NULL を返す。単位が未対応でも、引数に NULL がある場合は NULL になる。未対応の単位は、引数がそろっているときに実行時エラーになる。単位の大文字小文字は区別しない。

| 単位 | 主な別名 |
| --- | --- |
| `millennium` | `millennia`、`mil`、`millenium` |
| `century` | `centuries`、`c`、`cent` |
| `decade` | `decades`、`dec`、`decs` |
| `year` | `years`、`y`、`yr`、`yrs` |
| `isoyear` | なし |
| `quarter` | `quarters` |
| `month` | `months`、`mon`、`mons` |
| `week` | `weeks`、`w`、`weekofyear` |
| `day` | `days`、`d`、`dayofweek`、`dow`、`weekday`、`isodow`、`doy`、`dayofyear`、`dayofmonth`、`julian` |
| `hour` | `hours`、`h`、`hr`、`hrs` |
| `minute` | `minutes`、`min`、`mins`、`m` |
| `second` | `seconds`、`s`、`sec`、`secs`、`epoch` |
| `millisecond` | `milliseconds`、`ms`、`msec`、`msecs` |
| `microsecond` | `microseconds`、`us`、`usec`、`usecs` |

`date_diff` は、マイクロ秒から日までは、両方の日時を単位の境界へ切り捨ててから引く。たとえば同じ日の 23:00 から翌日の 01:00 は `day` で 1、00:59:59 から 01:00:00 は `hour` で 1 になる。`epoch` は秒の境界の差になる。負の方向では符号が反対になり、境界の切り捨ては床方向で行う。

`date_diff` の `week` は ISO 週の境界ではなく、日の差を 7 で切り捨てた値になる。6 日なら 0、7 日なら 1、8 日なら 1、負の 8 日なら -1 である。`month` は年月の通し番号の差を取る。月の日は無視するため、1 月 31 日から 2 月 1 日は `month` で 1、1 月 31 日から 3 月 1 日は 2 になる。`quarter` はその通し番号を 3 で 0 方向へ割った値の差を取る。紀元前では単純な四半期番号の差と一致しないことがあり、たとえば紀元前 2 年の 2 月 28 日から 2024 年 1 月 1 日は 8099 になる。`year` は年の差を、`isoyear` は ISO 週の年の差を取る。`decade`、`century`、`millennium` は年を 10、100、1,000 で 0 方向へ切り捨ててから引く。2019 年から 2028 年は `decade` で 1、2000 年から 2001 年は `century` で 0、紀元前 1 年から紀元前 101 年は `century` で -1 になる。

`date_sub` は、向きが逆なら符号を反転する。マイクロ秒から週までは、経過したマイクロ秒を単位の幅で割った値になる。たとえば 00:59:59 から 01:00:00 は `hour` で 0、7 日ちょうどは `week` で 1、6 日と 2 時間は `week` で 0 になる。`month` は暦の月で数え、月を足すときに日付を月末へ切り詰める。2024 年の 1 月 31 日から 2 月 28 日は `month` で 0、1 月 31 日から 2 月 29 日は 1、2025 年の 1 月 31 日から 2 月 28 日は 1 になる。`quarter`、`year`、`isoyear`、`decade`、`century`、`millennium` は完了した月の数を 3、12、12、120、1,200、12,000 で割った値になる。`date_sub` の `isoyear` は `year` と同じく暦年で数える。

たとえば 2024 年 1 月 1 日 12:00 から 2024 年 3 月 1 日 00:00 は、`date_diff` の `month` が 2、`date_sub` の `month` が 1 になる。1 月 1 日 12:00 から 2025 年 1 月 1 日 00:00 は、`date_diff` の `year` が 1、`date_sub` の `year` が 0 になる。

`date_part` と意味が異なる別名がある。`dow`、`weekday`、`dayofweek`、`isodow`、`doy`、`dayofyear`、`dayofmonth`、`julian` は日の差、`epoch` は秒の差を数える。`weekofyear` は `week` と同じである。`date_diff` の `isoyear` は ISO 週の年を使うが、`date_sub` の `isoyear` は `year` と同じく暦年を使う。`era`、`timezone`、`timezone_hour`、`timezone_minute`、`nanosecond` は未対応である。`TIME` では `microsecond`、`millisecond`、`second`、`minute`、`hour` と別名の `epoch` だけを使え、日以上の単位は実行時エラーになる。`DATE` の `date_diff` は、`day` と `week` と月以上の単位を日数と暦の成分から計算し、マイクロ秒から `hour` までは `DATE` をマイクロ秒へ変換してから計算する。`date_sub` の `DATE` は `TIMESTAMP` へ変換してから計算するため、`TIMESTAMP` で表せない `DATE` は実行時エラーになる。マイクロ秒の差が `BIGINT` の範囲を超える場合は実行時エラーになる。

#### `strftime`

`strftime(ts, format)` と `strftime(format, ts)` は、`ts` を `format` に従って `VARCHAR` へ整形する。`ts` は `DATE`、`TIMESTAMP`、`TIMESTAMPTZ`、`format` は `VARCHAR` または NULL の定数式でなければならない。`TIME` と `INTERVAL` は束縛時エラーになる。定数式はカラムや集計、ウィンドウ、サブクエリを参照しない式で、`lower('%Y')` や `'%Y' || '-%m'` などを使える。`format` がカラムを参照する場合は束縛時エラーになる。`ts` と `format` のどちらかが NULL なら NULL を返す。型なしの NULL と定数の `VARCHAR` 書式の組み合わせは、日時の側を NULL として解決する。両方とも型なしの NULL の場合は束縛時エラーになる。

`DATE` は真夜中の日時として扱い、`%Z` は空、`%z` は `+00` になる。`DATE` の範囲全体を扱えるため、TIMESTAMP で表せない日付でも整形できる。

書式は英文の曜日名と月名を使い、ロケールに依存しない。`%` の後に指定子を書く。指定子以外の文字はそのまま出力し、`%%` は `%` になる。

| 指定子 | 内容 |
| --- | --- |
| `%a`、`%A` | 曜日の英語名。省略形と完全形 |
| `%b`、`%B`、`%h` | 月の英語名。省略形と完全形で、`%h` は `%b` と同じ |
| `%c` | `%Y-%m-%d %H:%M:%S` |
| `%d`、`%-d` | 日 (01〜31)。`%-d` は 0 詰めなし |
| `%f`、`%g`、`%n` | 小数秒のマイクロ秒 (6 桁)、ミリ秒 (3 桁)、ナノ秒 (9 桁)。Ake はマイクロ秒精度なので `%n` は 1000 の倍数 |
| `%G` | ISO 週の年 |
| `%H`、`%-H` | 24 時間制の時 (00〜23)。`%-H` は 0 詰めなし |
| `%I`、`%-I` | 12 時間制の時 (01〜12)。`%-I` は 0 詰めなし |
| `%j`、`%-j` | 年初からの日数 (001〜366)。`%-j` は 0 詰めなし |
| `%m`、`%-m` | 月 (01〜12)。`%-m` は 0 詰めなし |
| `%M`、`%-M` | 分 (00〜59)。`%-M` は 0 詰めなし |
| `%p` | `AM` または `PM` |
| `%S`、`%-S` | 秒 (00〜59)。`%-S` は 0 詰めなし |
| `%T`、`%X` | `%H:%M:%S` |
| `%u` | ISO の曜日 (月曜 1〜日曜 7) |
| `%U` | 日曜始まりの週番号 (00〜53) |
| `%V` | ISO 週番号 (01〜53) |
| `%w` | 曜日 (日曜 0〜土曜 6) |
| `%W` | 月曜始まりの週番号 (00〜53) |
| `%x` | `%Y-%m-%d` |
| `%y`、`%-y` | 年の下 2 桁 (00〜99)。年は絶対値で、`%-y` は 0 詰めなし |
| `%Y` | 年 |
| `%z` | UTC からのオフセット。UTC 固定なので常に `+00` |
| `%Z` | タイムゾーン名。`DATE` と `TIMESTAMP` では空、`TIMESTAMPTZ` では `UTC` |
| `%%` | `%` |

`%Y` と `%G` は、0 から 9999 までの年を 4 桁に 0 詰めし、それ以外の年は符号付きの十進数にする。年 0 は `0000`、紀元前の年は `-1` のようになる。`%y` は年の絶対値の下 2 桁になり、`%c` と `%x` も同じ `%Y` の規則で年を出す。これは TIMESTAMP の通常の文字列化が使う `(BC)` 表記とは異なる。`%U` と `%W` は年始の最初の日曜または月曜より前が `00` になる。`%V` は ISO 週番号なので、ISO 週の年には `%G` を使う。

`%-` の修飾子は `d`、`H`、`I`、`j`、`m`、`M`、`S`、`y` だけに付けられる。空の書式を書いたり、それ以外の指定子に `%-` を付けたり、未対応の指定子や末尾の `%` を書いたりすると、日時が NULL でないときに実行時エラーになる。`TIME` と `INTERVAL` に対する `strftime` は束縛時エラーになる。

#### `strptime` と `try_strptime`

`strptime(input, format)` と `try_strptime(input, format)` は、`input` を `format` に従って `TIMESTAMP` または `TIMESTAMPTZ` へ解析する。`input` は `VARCHAR` または NULL、`format` は `VARCHAR` の文字列リテラルまたは NULL でなければならない。DuckDB は `lower('%Y')` や `'%Y' || '-%m'` のような定数式も書式として受け付けるが、Ake は文字列リテラルと NULL だけを受け付ける。文字列リテラルや NULL を `VARCHAR` へキャストしたものは受け付ける。書式がカラムを参照する場合や、文字列リテラルでも NULL でもない式の場合は束縛時エラーになる。書式に `%z` または `%Z` があると戻り値型は `TIMESTAMPTZ` になり、それ以外は `TIMESTAMP` になる。`%z` はオフセットを引いて UTC へ正規化し、日付をまたぐ計算も行う。`%Z` はタイムゾーン名を扱わないため、入力が NULL のときだけ `TIMESTAMPTZ` の NULL を返し、非 NULL の入力では未対応の実行時エラーになる。`%n` は DuckDB では `TIMESTAMP_NS` を返すが、Ake はナノ秒精度の型を持たないため、非 NULL の入力では未対応の実行時エラーになり、NULL の入力では `TIMESTAMP` の NULL を返す。

`input` と `format` のどちらかが NULL なら NULL を返す。ただし、`format` が文字列リテラルで、空の書式や未対応の指定子、末尾の `%`、許可されない `%-` 修飾子を含む場合は、`input` が NULL でも実行時エラーになる。`format` が NULL の場合は書式を解析しないため、エラーにならない。`try_strptime` は入力の不一致や日付の範囲外で NULL を返すが、書式エラーと未対応の指定子は NULL にせず、実行時エラーにする。`strptime` は入力の不一致や日付の範囲外でも実行時エラーにする。

書式は `strftime` と同じ指定子と `%-` 修飾子を使う。`%c`、`%x`、`%X`、`%T` は解析時に展開する。`%-` 修飾子は解析時に 0 詰めの有無を問わない。`%Y` と `%G` は最大 4 桁、`%y`、`%m`、`%d`、`%H`、`%I`、`%M`、`%S`、`%U`、`%V`、`%W` は最大 2 桁、`%j` は最大 3 桁、`%f` は最大 6 桁、`%g` は最大 3 桁を読み、1 桁もなければエラーにする。`%m` は 1〜12、`%d` は 1〜31、`%H` は 0〜23、`%I` は 1〜12、`%M` と `%S` は 0〜59、`%j` は 1〜366、`%U` と `%W` は 0〜53、`%V` は 1〜53、`%u` は 1〜7、`%w` は 0〜6 を範囲とする。`%y` は 00〜68 を 2000〜2068、69〜99 を 1969〜1999 にし、1 桁の `%y` も受け付ける。`%f` と `%g` が両方ある場合は後から出てきた値だけで小数秒を決め、右側は 0 で埋める。

指定しなかった年、月、日、時、分、秒、マイクロ秒は 1900-01-01 00:00:00 の既定値になる。`input` の先頭と末尾の空白は読み飛ばし、書式の連続した空白は入力の連続した空白に一致させる。月の英語名は `%b` と `%h` が省略形、`%B` が完全形を大文字小文字を区別せず受け付け、曜日名は `%a` が省略形、`%A` が完全形を受け付ける。曜日名は解析するだけで、日付の検証には使わない。`%p` は `AM` と `PM` を大文字小文字を区別せず受け付け、`%I` と組み合わせて時を決める。`%p` だけの場合は PM が 12 時になる。`%H` と `%p` を組み合わせた場合は、12 時までなら AM/PM で時を調整し、13 時以上はエラーにする。

`%G`、`%V`、`%u` から ISO 週の日付を、`%Y`、`%U` または `%W` と `%w` から日曜始まりまたは月曜始まりの週の日付を、`%j` から年初からの日付を再構成する。週や通算日の指定は DuckDB 2.0.1 と同じ状態機械で優先順位を決める。たとえば `%G %V %Y` では後に出た `%Y` が ISO 年の状態を上書きするため ISO 週は使われず、2024-01-01 になる。`%G %V %m-%d` のように後から `%m` と `%d` が来ると、年は既定の 1900 のまま月日だけを使い、1900-05-19 になる。`%j` は `%m` と `%d` より優先されず、`%Y %V`、`%G %U`、`%j %U` のように互換性のない週の組み合わせは実行時エラーになる。`%Y` だけ、`%j` だけ、`%U` だけのように一部の成分だけを指定した場合も、既定値で補って計算する。

`%z` は `+HH`、`+HHMM`、`+HH:MM`、`+HH:MM:SS` とそれぞれの負号を受け付ける。時、分、秒はそれぞれ 0〜99 の値を読み、分と秒は 60 以上でも繰り上げて計算する。`Z` や `UTC`、`+2`、`+HHMMSS` は受け付けない。DuckDB と同じく、前後の空白を除いた入力が大文字小文字を区別せず `epoch` の場合は、書式に関係なく 1970-01-01 00:00:00 を返す。`infinity` と `-infinity` は未対応の実行時エラーになる。

#### `make_timestamp`

`make_timestamp(year, month, day, hour, minute, seconds)` は、日時の成分から `TIMESTAMP` を作る。`make_timestamp(micros)` は、1970-01-01 00:00:00 からのマイクロ秒数から `TIMESTAMP` を作る。どちらも `TIMESTAMP` を返し、いずれかの引数が NULL なら NULL を返す。引数は 1 個または 6 個で、それ以外はエラーになる。

`year`、`month`、`day`、`hour`、`minute` と 1 引数版の `micros` は、`INTEGER`、`BIGINT`、数値の `VARCHAR`、NULL を受け付ける。`seconds` はそれらに加えて `HUGEINT`、`FLOAT`、`DOUBLE`、`DECIMAL` も受け付ける。整数の成分に数値文字列を渡した場合は、小数部を 0.5 を 0 から遠い方へ丸めて整数にする。真偽値や、1 引数版への浮動小数点と `DECIMAL` は束縛時エラーになる。

`month` は 1〜12、`day` はその年月の日数でなければならない。`hour` は 0〜23、`minute` は 0〜59、`seconds` は整数部が 0〜60 の範囲でなければならない。`hour` が 24 の場合は、分と秒とマイクロ秒がすべて 0 のときだけ `24:00:00` として翌日へ繰り上げる。秒の小数部はマイクロ秒へ、0.5 を 0 から遠い方へ丸める。秒が 60 や、丸めで 1,000,000 マイクロ秒になった場合も、合計が 24 時間を超えなければ繰り上がる。日付や時刻の成分が範囲外、または `TIMESTAMP` で表せない場合は実行時エラーになる。

#### `make_date`

`make_date(year, month, day)` は、年、月、日から `DATE` を作る。戻り値は `DATE` で、いずれかの引数が NULL なら NULL を返す。引数は 3 個で、それ以外はエラーになる。

`year`、`month`、`day` は `INTEGER`、`BIGINT`、数値の `VARCHAR`、NULL を受け付ける。数値文字列の小数部は 0.5 を 0 から遠い方へ丸めて整数にする。真偽値、`HUGEINT`、浮動小数点、`DECIMAL` は束縛時エラーになる。

`month` は 1〜12、`day` はその年月の日数でなければならない。暦にない日付は実行時エラーになり、`DATE` で表せない日付はオーバーフローになる。

#### `make_time`

`make_time(hour, minute, seconds)` は、時、分、秒から `TIME` を作る。戻り値は `TIME` で、いずれかの引数が NULL なら NULL を返す。引数は 3 個で、それ以外はエラーになる。

`hour` と `minute` は `INTEGER`、`BIGINT`、数値の `VARCHAR`、NULL を、`seconds` はそれらに加えて `HUGEINT`、`FLOAT`、`DOUBLE`、`DECIMAL` を受け付ける。整数の成分に数値文字列を渡した場合は、小数部を 0.5 を 0 から遠い方へ丸めて整数にする。`hour` と `minute` に浮動小数点、`DECIMAL`、`HUGEINT` を渡した場合と真偽値は束縛時エラーになる。

`hour` は 0〜23、`minute` は 0〜59、`seconds` は整数部が 0〜60 でなければならない。`hour` が 24 の場合は、分と秒とマイクロ秒がすべて 0 のときだけ `24:00:00` として扱う。秒の小数部はマイクロ秒へ 0.5 を 0 から遠い方へ丸め、60 秒や 1,000,000 マイクロ秒になった場合は 24 時間を超えない範囲で繰り上がる。範囲外の時刻、`NaN`、無限大は実行時エラーになる。

#### `last_day`

`last_day(ts)` は、`DATE`、`TIMESTAMP`、`TIMESTAMPTZ` の月の末日を `DATE` で返す。`TIMESTAMP` と `TIMESTAMPTZ` は時刻を捨てて日付を使う。Ake の SQL は UTC 固定なので、`TIMESTAMPTZ` は UTC の日付を使う。`NULL` は `DATE` 型の NULL を返す。`TIME` と文字列は束縛時エラーになる。月末が `DATE` の範囲を超える場合はオーバーフローになる。

### 比較と集計

`TIMESTAMP`、`TIMESTAMPTZ`、`DATE`、`TIME`、`INTERVAL` は比較、`ORDER BY`、`GROUP BY`、`DISTINCT`、`JOIN`、ウィンドウ関数の `ORDER BY` や引数に使える。`min`、`max`、`arg_max`、`arg_min` の `val` にも使える。`DATE` は `TIMESTAMP` と `TIMESTAMPTZ` とも比較でき、真夜中の `TIMESTAMP` として扱う。`TIME` は `TIME` どうしでだけ比較する。`INTERVAL` は `INTERVAL` どうしでだけ比較し、1 か月を 30 日、1 日を 24 時間として正規化した順序を使う。

`avg` は `INTERVAL` を受け付けて `INTERVAL` を返す。`sum` は `INTERVAL` を含む時間型を受け付けない。`avg(INTERVAL)` は DuckDB 2.0.1 と同じく、月と日の余りを下位の単位へ配分し、マイクロ秒の余りを件数で割らずにそのまま足す。そのため、まれに単純な平均から最大で件数 - 1 マイクロ秒ほどずれる。

## 集計

集計関数には `DISTINCT` と `FILTER (WHERE ...)` を付けられる。`DISTINCT` は重複する値を 1 つにまとめてから集計する。NULL は重複の判定に含めず、`count` は数えない。`FILTER` は条件を満たす行だけを集計する。条件は真偽値でなければならず、`FILTER` の中に集計は書けない。

`count(*)` は行数を数え、`count(expr)` は NULL でない値を数える。`count` は `BIGINT` を返す。`sum` は整数と真偽値なら `HUGEINT`、浮動小数点なら `DOUBLE`、`DECIMAL` なら `DECIMAL(38, 引数のスケール)` を返す。`avg` (`mean`) は数値なら `DOUBLE`、`INTERVAL` なら `INTERVAL` を返す。`min` と `max` は引数と同じ型を返し、`DECIMAL` も受け付ける。`sum` は文字列、バイト列、`DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ`、`INTERVAL` を、`avg` は真偽値、文字列、バイト列、`DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ` を受け付けない。

`arg_max(arg, val)` と `arg_min(arg, val)` は、`val` が最大 / 最小の行の `arg` を返す。別名は `arg_max` が `argmax` と `max_by`、`arg_min` が `argmin` と `min_by` である。`arg` と `val` のどちらかが NULL の行は無視する。空のグループや有効な行がない場合は NULL を返す。結果の型は `arg` の型になる。`arg` と `val` に `DECIMAL` も使える。`val` の並び替えには真偽値、整数、浮動小数点、`DECIMAL`、`VARCHAR`、`BLOB`、`TIMESTAMP`、`TIMESTAMPTZ`、`DATE`、`TIME`、`INTERVAL`、`NULL` を使える。`val` が同じ行が複数ある場合は、最初に出現した行の `arg` を返す。`DISTINCT` を付けると、全引数の組で重複を除く。`FILTER (WHERE ...)` も使える。集計ウィンドウとしても使える。

```sql
SELECT kind,
       count(*) FILTER (WHERE value IS NOT NULL) AS n,
       count(DISTINCT value) AS distinct_values
FROM events
GROUP BY kind
ORDER BY kind
```

`DISTINCT` と `FILTER` は同じ集計に同時に付けられる。`FILTER` の条件が NULL になる行は、条件を満たさないものとして扱う。ウィンドウ関数に `DISTINCT` や `FILTER` は付けられない。集計関数の中の `ORDER BY` と `WITHIN GROUP` は未対応である。

`string_agg(x, sep)` は、NULL でない `x` を区切り文字 `sep` で連結して `VARCHAR` を返す。`sep` は定数式でなければならず、`NULL` の場合は結果全体が NULL になる。`x` が NULL の行は無視し、連結する値が 1 つもなければ NULL を返す。第 1 引数は `CAST` で `VARCHAR` に変換できる型を受け付ける。`DISTINCT`、`FILTER`、`OVER` を使える。集計関数の中の `ORDER BY` は未対応である。

`median(x)` は中央値を、`quantile_cont(x, pos)` は補間ありの分位点を、`quantile_disc(x, pos)` は補間なしの分位点を返す。`quantile` は `quantile_disc` の別名である。入力は整数と浮動小数点で、NULL の行は無視する。空のグループとすべて NULL のグループは NULL を返す。`median` と `quantile_cont` は整数入力を `DOUBLE`、`FLOAT` を入力にした場合は `FLOAT`、それ以外の浮動小数点入力を `DOUBLE` として返す。`quantile_disc` は引数と同じ型を返す。`pos` は数値のリテラルで、-1 から 1 の範囲でなければならない。負の位置は上位からの位置として扱い、`-0.25` は `0.75` と同じ位置になる。`quantile_cont` は `p * (n - 1)` の位置を隣接する値で線形補間し、`quantile_disc` は `ceil(p * n) - 1` 番目の値を選ぶ。`DISTINCT` と `FILTER` を使える。分位点は正しい結果を返すためにグループごとに入力値をすべて保持し、グループの行数に比例するメモリを使う。

分位点集計はウィンドウ関数としても使える。ウィンドウでは `pos` は数値のリテラルでなければならず、`DISTINCT` と `FILTER` は付けられない。ウィンドウの分位点は、パーティションごとに値の順位を圧縮して Fenwick 木で順位ごとの件数を管理し、フレームの開始と終了の移動に合わせて値を追加・削除する。そのため、行ごとにソートし直さず、パーティションの行数を n として O(n log n) で計算する。

## GROUP BY ALL

`GROUP BY ALL` は、選択リストの式のうち、集計関数の外でカラムを参照するものをすべてグループキーにする。`GROUP BY ALL` は単独で書き、他の式と並べられない。選択リストのワイルドカードは、展開後のカラムをグループキーにする。

定数式はグループキーにしない。集計関数の外にカラム参照がない集計式もキーにしない。展開後のキーが 1 つもなく、集計関数もなければ、`GROUP BY` のない問い合わせと同じくすべての行を返す。ただし `HAVING` がある場合は、1 つのグループとして集計する。

集計関数と非集計のカラムを同じ式に混ぜることはできない。カラムを参照するウィンドウ関数はグループキーにできない。カラムを参照しないウィンドウ関数はキーにしない。`HAVING`、`QUALIFY`、`ORDER BY` は通常の `GROUP BY` と同じ規則で使える。相関サブクエリの制限も `GROUP BY` と同じである。

```sql
SELECT lower(kind) AS kind, count(*) AS n
FROM events
GROUP BY ALL
ORDER BY kind
```

## ORDER BY ALL

`ORDER BY ALL [ASC | DESC] [NULLS FIRST | NULLS LAST]` は、出力カラムを左から右へすべて並び替える。`ALL` は単独で書き、他の式と並べられない。方向と NULL の位置は `ORDER BY` と同じで、既定は昇順、`NULLS LAST` である。集合演算の後ろにも書け、その場合は集合演算全体の出力カラムを並び替える。

ウィンドウ関数の `OVER` の中では `ORDER BY ALL` を書けない。

```sql
SELECT kind, id
FROM events
ORDER BY ALL DESC
```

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

`row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg` (`mean`)、`min`、`max`、`arg_max` (`argmax`、`max_by`)、`arg_min` (`argmin`、`min_by`)、`median`、`quantile_cont`、`quantile_disc` (`quantile`)、`lag`、`lead`、`first_value`、`last_value` を `OVER` で使える。`OVER` には `PARTITION BY` と `ORDER BY` を指定できる。

```sql
SELECT id, sum(value) OVER (PARTITION BY kind ORDER BY id) AS running
FROM events
ORDER BY id
```

`ORDER BY` を指定した場合の既定のフレームは、パーティションの先頭から現在行のピアまでである。`ORDER BY` を指定しない場合は、パーティション全体がフレームになる。`last_value` はこの既定のフレームに従うため、`ORDER BY` を指定すると現在行のピアの最後の値を返す。

ウィンドウ関数は選択リストと `QUALIFY` と `DISTINCT ON` の式で使える。`WHERE`、`GROUP BY`、`HAVING`、`JOIN` の `ON`、`ORDER BY` にウィンドウ関数を書くことはできない。選択リストの別名や序数で `ORDER BY` することはできる。`GROUP BY` や集計関数と同じ SELECT でも使える。その場合は集計後の結果に対してウィンドウ関数を計算し、ウィンドウの引数、`PARTITION BY`、`ORDER BY` に集計関数とグループのカラムを書ける。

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

`ROWS` は行数、`RANGE` は `ORDER BY` の値の範囲、`GROUPS` はピアグループの数でフレームを決める。`RANGE` で `PRECEDING` や `FOLLOWING` を使う場合は、`ORDER BY` が 1 つで、その式の型が整数または浮動小数点でなければならない。`RANGE` で `UNBOUNDED` と `CURRENT ROW` だけを使う場合は、複数の `ORDER BY` を指定できる。フレームは `sum`、`avg`、`count`、`min`、`max`、`arg_max`、`arg_min`、`median`、`quantile_cont`、`quantile_disc`、`first_value`、`last_value` に影響する。`row_number`、`rank`、`dense_rank`、`lag`、`lead` はフレームに影響されない。`EXCLUDE` は未対応である。

`lag` と `lead` のオフセットは 0 以上の整数リテラルで指定する。既定値は省略できる。ウィンドウ関数は `WHERE` の後、`DISTINCT` と `ORDER BY` と `LIMIT` の前に計算する。ウィンドウ関数では、必要な引数と `PARTITION BY` / `ORDER BY` のカラムだけを読み、不要なウィンドウ関数は計算しない。`WHERE` はファイルの枝刈りに使う。

## QUALIFY

`QUALIFY` は `HAVING` の後、`ORDER BY` の前に書く。ウィンドウ関数の結果で行を絞り込む。選択リストか `QUALIFY` に少なくとも 1 つのウィンドウ関数が必要である。条件は真偽値でなければならず、NULL は偽として扱う。

`HAVING` と同様に、`GROUP BY` や集計関数と併用できる。選択リストのウィンドウ関数の別名を参照でき、別名は式の中でも使える。同じ名前のテーブルカラムがある場合はテーブルカラムを優先し、見つからない場合に別名を使う。`WINDOW` 節は未対応である。相関サブクエリの制限は選択リストや `HAVING` と同じである。

```sql
SELECT id, row_number() OVER (PARTITION BY kind ORDER BY id) AS rn
FROM events
QUALIFY rn = 1
ORDER BY id
```

## DISTINCT ON

`SELECT DISTINCT ON (式, ...) ...` は、`ON` の式の組ごとに最初の 1 行を返す。`ORDER BY` がある場合はその順序で先頭行を選び、ない場合は先頭行は未定義である。`ON` の式には選択リストの別名と序数を使える。別名は式の中でも使え、テーブルカラムより優先する。`ON` の式に集計関数とウィンドウ関数を書ける。`ORDER BY` には選択リストにない式も書ける。NULL はグループの判定で互いに等しいものとして扱う。通常の `DISTINCT` とは別で、同時には書けない。出力の順序は `ORDER BY` の順になる。

```sql
SELECT DISTINCT ON (kind) kind, id, value
FROM events
ORDER BY kind, value DESC
```

## UNPIVOT

簡易 `UNPIVOT` 文は、複数のカラムを `NAME` と `VALUE` の組へ展開する。

```sql
UNPIVOT sales
ON jan, feb, mar
INTO NAME month VALUE amount
ORDER BY empid, month
```

`ON` に指定したカラムごとに 1 行を作る。出力は `ON` に指定しないカラム、`NAME` カラム、`VALUE` カラムの順で、`ON` に指定しないカラムは元の順序と型を保つ。`NAME` は `VARCHAR` で、元のカラム名を値に持つ。`VALUE` カラムの値は、そのカラムの行の値である。`VALUE` が NULL の行は出力しない。簡易 `UNPIVOT` 文には NULL を含める指定がない。

`ON` に書けるのは元のデータセットのカラム名だけである。式、ワイルドカード、`COLUMNS(*)`、`(a, b) AS 名前` のグループ化は未対応である。同じカラムを `ON` に複数回書くと、その回数だけ行を出力する。

`ON` のカラムの型は共通型にそろえ、`VALUE` の型はその共通型になる。共通型がない場合は束縛時エラーになる。共通型への変換は集合演算と同じ規則を使う。

`NAME` と `VALUE` の名前が出力済みのカラム名と衝突する場合は、DuckDB と同じく `_1`、`_2` のように連番を付ける。例えば `id` カラムがあるときに `INTO NAME id` とすると、`NAME` カラムの名前は `id_1` になる。

元のデータセットにはテーブル名か、括弧で囲んだ `SELECT` を書ける。テーブル参照には別名を付けられる。出力カラムは修飾できない。末尾には `ORDER BY`、`ORDER BY ALL`、`LIMIT`、`OFFSET` を書ける。`ORDER BY` を書かない場合の出力順序は保証しない。`UNPIVOT` は `ON` のカラムごとに元の入力を読み、`UNION ALL` で連結する。

`FROM` に続く `UNPIVOT` のテーブル節、`INCLUDE NULLS`、複数の `VALUE` カラム、`COLUMNS(*)`、`WITH` を伴う `UNPIVOT`、サブクエリの中の `UNPIVOT` は未対応である。

## PIVOT

`PIVOT` は、`ON` に指定したカラムの値ごとに集計結果を列へ並べる。`IN` を明示した値だけを列にし、値の自動検出は行わない。

```sql
PIVOT events
ON kind IN ('audio' AS a, 'video' AS v)
USING sum(value) AS total, count(value) AS n
GROUP BY id
ORDER BY id
```

`FROM` のテーブル節としても書ける。

```sql
SELECT *
FROM events
PIVOT (sum(value) FOR kind IN ('audio', 'video'))
ORDER BY id
```

`IN` の値は定数式で、`ON` のカラムの型へ変換する。`IN` の値に `NULL` を含めると、`ON` のカラムが `NULL` の行も集計する。`USING` には集計関数を書く。`GROUP BY` を省略した場合は、`ON` のカラムと集計の引数で使わないカラムでグループ化する。`FROM` のテーブル節では `GROUP BY` を書けないため、常にこの暗黙のグループ化を使う。

出力カラムはグループのカラム、ピボット列の順になる。ピボット列の名前は、`IN` の値の別名があればその名前、なければ値そのものを使う。集計が 1 つで別名がなければ値の名前だけにし、複数の集計や集計の別名がある場合は `値_集計` の形にする。例えば `IN ('audio')` と `USING sum(value) AS total` なら `audio_total` になる。出力名が衝突する場合は `_1`、`_2` のように連番を付ける。

`ON` に指定できるカラムは 1 つで、`IN` は必須である。`USING` を省略した簡易 `PIVOT`、`IN` なしの自動列検出、複数の `ON` / `FOR` カラムは未対応である。

## FROM のない SELECT と VALUES

テーブルを読まない `SELECT` と `VALUES` を書ける。

```sql
SELECT 1 + 1 AS two;
SELECT 1 AS x WHERE false;
SELECT count(*) AS n;
VALUES (1, 'a'), (2, 'b');
```

`FROM` のない `SELECT` は 0 カラム 1 行の入力を対象にする。`WHERE`、`GROUP BY`、`HAVING`、`QUALIFY`、ウィンドウ関数、`ORDER BY`、`LIMIT`、`OFFSET`、`DISTINCT`、スカラーサブクエリ、`EXISTS` を使える。`SELECT *` は `FROM` がないため束縛エラーになる。

`VALUES` は文としても `FROM` のテーブル因子としても書ける。出力カラム名は、別名がなければ `col0`、`col1` になり、`FROM (VALUES ...) AS t(x, y)` のように列別名を付けられる。行ごとにカラムの型が異なる場合は共通型へそろえる。`VALUES` の後ろには `ORDER BY` と `LIMIT` と `OFFSET` を書けるが、`WHERE` は書けない。`VALUES` は集合演算と CTE でも使える。

`FROM` のない `SELECT` と `VALUES` はテーブルを読まないため、DuckDB-Wasm との比較では `iceberg_scan` に置き換えず、そのまま実行する。テーブルと `VALUES` を混ぜたクエリでは、テーブルの `FROM` だけを `iceberg_scan` に置き換える。

## 結果

`QueryResult` は `rowCount` と `columns` を持つ。各カラムは `name`、`type`、`values` を持つ。NULL を含むカラムは `validity` も持つ。

| `type` | `values` |
| --- | --- |
| `boolean` | `Uint8Array` (0 が false、1 が true) |
| `int32` | `Int32Array` |
| `int64` | `BigInt64Array` |
| `int128` | `bigint[]` |
| `decimal` | `string[]` (スケールを保った 10 進の文字列。NULL の行は空文字列) |
| `list` | `string[]` (JSON の配列の文字列。NULL の行は空文字列) |
| `float32` | `Float32Array` |
| `float64` | `Float64Array` |
| `string` | `string[]` |
| `binary` | `Uint8Array[]` |
| `timestamp` | `BigInt64Array` (タイムゾーンを持たない日時の、1970-01-01 00:00:00 からのマイクロ秒) |
| `timestamptz` | `BigInt64Array` (UTC の instant の、1970-01-01 00:00:00 からのマイクロ秒) |
| `date` | `Int32Array` (1970-01-01 からの日数) |
| `time` | `BigInt64Array` (真夜中からのマイクロ秒) |
| `interval` | `string[]` (DuckDB の `INTERVAL` 表記) |
| `null` | `Uint8Array` (すべて NULL、`validity` はすべて 0) |

`validity` は行ごとに 1 が値あり、0 が NULL である。NULL が 1 つもないカラムでは `validity` を省略する。`interval` の NULL の行の `values` は空文字列になる。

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
- `UNPIVOT` は `ON` のカラムごとに元の入力を読み、`UNION ALL` で連結する
- `PIVOT` は `IN` の値ごとに `FILTER` 付きの集計を作り、1 回のスキャンで実行する
- 分位点のウィンドウ関数は、パーティションごとに値の順位を圧縮して Fenwick 木で件数を管理し、フレームの移動に合わせて追加と削除を行う
- 相関サブクエリは外側の行ごとに実行する。外側の行数が多いと遅くなる
- SQL の入力は 1 MiB 以下、トークンは 100,000 個以下、式の入れ子は 128 段以下、単項演算子は 64 個以下
- `LIMIT` と `OFFSET` には 0 以上の整数リテラルだけを指定できる
- SQL の Wasm は別成果物で、クエリごとに専用の Worker で読み込む
- メインスレッドが OPFS から Parquet と Puffin を読み、SQL の Worker へ渡す。暗号化ストアでは Parquet を復号した平文を渡す。エンジンは暗号を知らない
- SQL のエンジンは、Ake が書く形式の Parquet だけを読む
- 集計関数の外にあるカラム参照は、`GROUP BY` に含める必要がある。`HAVING` は `GROUP BY` または集計関数がある場合だけ書ける
- `ORDER BY` の NULL の既定の位置は `NULLS LAST` である。`NaN` は `NaN` どうしを等しいものとして扱い、数値より大きいものとして並べる。`-0.0` と `0.0` は等しい
- 通常の `DISTINCT` と `ORDER BY` を組み合わせる場合は、`ORDER BY` の式が選択リストに含まれている必要がある
- `HUGEINT` の結果は `bigint[]` で返す。Ake は Arrow に依存しない。DuckDB-Wasm は `HUGEINT` を Arrow の `DecimalBigNum` で返す
- `DECIMAL` の結果は、スケールを保った 10 進の文字列を `string[]` で返す。DuckDB-Wasm の Arrow の DECIMAL とは表現が異なる
- `DECIMAL` と `FLOAT` の混在は Ake では `DOUBLE` になる。DuckDB 2.0.1 は `FLOAT` と混ぜた場合に `FLOAT` を返す
- `LIST` の結果は、JSON の配列の文字列を `string[]` で返す。DuckDB-Wasm の Arrow の LIST とは表現が異なる。要素を SQL で扱う場合は `UNNEST` を使う
- `UNNEST` を含むプランでは、フィルタと `LIMIT` の押し下げを行わない。リストの要素数だけ行が増え、その行数上限はない
- 浮動小数点の集計は、加算の順序の違いにより DuckDB-Wasm と完全には一致しないことがある
- `lower` / `upper` は Unicode の完全マッピングで変換するため、DuckDB の単純マッピングと一部異なる。例えば `upper('ß')` は DuckDB では `ẞ`、Ake では `SS` になる
- 正規表現の `\w` / `\d` / `\s` / `\b` (Perl クラス) は Unicode に対応するため、ASCII のみの DuckDB の RE2 と結果が一部異なる。`\p{Alphabetic}` などの `\p{...}` の対応も DuckDB と一部異なる
- JSON 関数は JSON を `VARCHAR` として扱い、Ake には JSON 型がない。`json_extract` の数値や文字列の正規化は DuckDB と一部異なる
- `split_part` の `index` は整数型だけで、DuckDB のように文字列を暗黙変換で受け付けない
- `||` は浮動小数点と、バイト列と文字列などの混在を扱えない
- `arg_max` と `arg_min` は `val` が同じ行が複数ある場合、Ake では最初に出現した行を返す。DuckDB の結果は順序に依存する
- 時間型は UTC 固定である。DuckDB と結果を比べるときは `SET TimeZone='UTC'` を指定する。文字列化と `date_trunc` も UTC で行う
- 時間型の暗黙変換は `TIMESTAMP` から `TIMESTAMPTZ`、`DATE` から `TIMESTAMP` と `TIMESTAMPTZ` だけである。文字列との比較には型リテラルか `CAST` を使う
- Iceberg の `timestamptz` は `TIMESTAMPTZ` として読める。Iceberg の `timestamp` (タイムゾーンなし) のカラムはまだ読めない
- 時間型のリテラルは DuckDB 2.0.1 の形式に合わせているが、`TIMESTAMP(p)` と `TIME(p)` は未対応である。IANA のタイムゾーン名は `AT TIME ZONE`、2 引数 `timezone`、3 引数 `time_bucket` で使う
- `date_part` の戻り値型は part が文字列リテラルなら `epoch` と `julian` 以外を `BIGINT` とする。DuckDB は timestamp が定数 NULL のときに `DOUBLE` を返す場合がある
- `EXTRACT(year FROM ts)` の出力カラム名は `date_part('year', ts)` の形になる。DuckDB は `date_part('YEAR', ...)` のように part を大文字にする
- `datediff` と `datesub` の出力カラム名は Ake では `date_diff(...)` と `date_sub(...)` の形になる。DuckDB は書いた関数名になる
- `strftime` の未対応の書式は、Ake では日時が NULL でないときに実行時エラーになる。DuckDB は書式が定数なら束縛時にエラーにする場合がある
- `strptime` と `try_strptime` の書式は、Ake では文字列リテラルか NULL に限る。DuckDB は定数式も受け付け、書式が不正なら束縛時にエラーにする場合がある。Ake は実行時エラーにする。`%n` と `%Z` は Ake では非 NULL の入力で未対応エラーになり、`infinity` と `-infinity` も未対応である
- `time_bucket` の幅が 0 以下のときのエラーメッセージと種別は DuckDB と一部異なる。Ake はすべて入力エラーにする

## 参考

- [API リファレンス](API.md)
- [性能ベンチマーク](SQL_BENCHMARK.md)
- [DuckDB-Wasm の概要](https://duckdb.org/docs/stable/clients/wasm/overview)
- [DuckDB の Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview)
- [DuckDB Timestamp Types](https://duckdb.org/docs/2.0/sql/data_types/timestamp)
- [DuckDB Timestamp Functions](https://duckdb.org/docs/2.0/sql/functions/timestamp)
- [DuckDB v2.0.1 の PEG 文法](https://github.com/duckdb/duckdb/tree/v2.0.1/src/parser/peg)
