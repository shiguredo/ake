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
- ウィンドウ関数: `row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg` (`mean`)、`min`、`max`、`arg_max` (`argmax`、`max_by`)、`arg_min` (`argmin`、`min_by`)、`lag`、`lead`、`first_value`、`last_value`
- `OVER` の `PARTITION BY` と `ORDER BY`
- ウィンドウのフレーム指定 (`ROWS`、`RANGE`、`GROUPS`、`PRECEDING`、`FOLLOWING`、`UNBOUNDED`、`CURRENT ROW`)
- `GROUP BY` や集計関数とウィンドウ関数の併用
- `*`、`table.*`、式、別名
- `WHERE`、`GROUP BY`、`HAVING`、`QUALIFY`、`ORDER BY`、`LIMIT`、`OFFSET`、`DISTINCT`、`DISTINCT ON (式, ...)`
- `GROUP BY ALL`、`ORDER BY ALL`、簡易 `UNPIVOT` 文
- 集計関数: `count`、`sum`、`min`、`max`、`avg`、`mean`、`arg_max` (`argmax`、`max_by`)、`arg_min` (`argmin`、`min_by`)、`DISTINCT`、`FILTER (WHERE ...)`
- スカラー関数: `COALESCE`、`CAST` / `TRY_CAST`、`lower` (`lcase`)、`upper` (`ucase`)、`length` (`char_length`、`character_length`、`len`)、`split_part`、`json_extract` (`json_extract_path`)、`json_extract_string` (`json_extract_path_text`)、`regexp_matches`、`regexp_full_match`、`regexp_extract`、`epoch_ms`、`to_timestamp`、`make_timestamp`、`make_date`、`make_time`、`last_day`、`date_trunc`、`date_part` (`datepart`)、`date_diff` (`datediff`、`date_sub`、`datesub`)、`strftime`、`strptime`、`try_strptime`
- `TIMESTAMP` / `TIMESTAMPTZ` / `DATE` / `TIME` の型、型リテラル、比較、キャスト、時間型の並び替え・グループ化・集計
- `TIMESTAMP` / `TIMESTAMPTZ` の `EXTRACT(part FROM ts)`、成分関数 (`year`、`month`、`day`、`hour`、`minute`、`second`、`dayofweek`、`yearweek`、`dayname` など)
- 式: 算術演算、比較、`AND` / `OR` / `NOT`、`IS NULL` / `IS NOT NULL`、`IN`、`BETWEEN`、`CASE`、`LIKE` / `ILIKE`、`||`、`->` / `->>`、`~` / `!~` / `~*` / `!~*`、括弧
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
- `USING`、`NATURAL JOIN`、`ASOF JOIN`、`SEMI JOIN`、`ANTI JOIN`
- 集合演算のオペランドを括弧で囲む構文、集合演算の `ORDER BY` の式
- 上記のスカラー関数以外 (`time_bucket`、`regexp_replace`、`regexp_extract_all` など) と、`iceberg_scan` などのテーブル関数
- `IS TRUE` / `IS FALSE` / `IS UNKNOWN`、`IS DISTINCT FROM`、`ISNULL` / `NOTNULL`
- 配列型 (`LIST`) と配列リテラル、`STRUCT` 型、`UNNEST`、`INTERVAL` の型とリテラル、`TIMESTAMP(p)` の精度指定
- 書き込み (`INSERT`、`UPDATE`、`DELETE`、`CREATE`)
- JSON テーブル、JSON 型のカラム、VARIANT 型のカラム、Iceberg の `timestamp` (タイムゾーンなし) のカラム、`DATE` / `TIME` の保存層のカラム、Ake が書く形式以外の Parquet
- 過去のスナップショットの指定。読むのは現在のスナップショットだけ
- 結果のストリーミング。`QueryResult` はすべての行をメモリに載せる
- 複数テーブルのクエリでのスキャンのストリーミング。スキャン層がすべての入力バッチをメモリに載せる
- `DECIMAL` を結果型にする式
- `FROM` のない `SELECT`、`VALUES`、`TABLE`、空の選択リスト、複数の文
- 集計関数の中の `ORDER BY`、`WITHIN GROUP`
- `UNPIVOT` のテーブル節 (`FROM t UNPIVOT (...)`)、`INCLUDE NULLS`、`COLUMNS(*)`、`ON` の式と `(a, b) AS 名前` のグループ化、複数の `VALUE` カラム、`WITH` を伴う `UNPIVOT`、サブクエリの中の `UNPIVOT`
- 時間型の算術演算と `INTERVAL`、`current_timestamp` / `now()`、`AT TIME ZONE`、IANA タイムゾーン名、`infinity` / `-infinity`、2 引数の `timezone`
- `date_part` の配列指定 (`date_part(['year', ...], ts)` の STRUCT を返す形) と、`DATE` / `TIME` / `INTERVAL` に対する `date_part` / `EXTRACT`
- `PIVOT` とその他の DuckDB 構文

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

`GROUP BY` や集計関数がある問い合わせでは、`WHERE`、`GROUP BY`、集計関数の引数と `FILTER` の中で相関サブクエリを使える。集計後の結果に対して評価する式、たとえば選択リストの集計関数の外側や `HAVING`、`QUALIFY`、`ORDER BY` に相関サブクエリを書くことはできない。`GROUP BY` に含まれる式は集計前に評価するため、相関サブクエリを使える。

サブクエリの内側も最適化し、必要なカラムだけを読む。サブクエリの内側の `WHERE` はファイルの枝刈りに使う。派生テーブルの外側の `WHERE` は内側へ押し下げない。

## 式

比較 (`=`、`<>`、`<`、`<=`、`>`、`>=`)、論理 (`AND`、`OR`、`NOT`)、算術 (`+`、`-`、`*`、`/`、`//`、`%`)、`IS NULL` / `IS NOT NULL`、`IN` / `NOT IN`、`BETWEEN` / `NOT BETWEEN` を扱う。`/` は浮動小数点の除算、`//` は整数の除算、`%` は剰余である。比較と論理演算は SQL の三値論理に従う。`IN` / `NOT IN` は値のリストとサブクエリを受け付ける。`BETWEEN` は両端を含む。`||` は文字列の連結、`->` と `->>` は JSON の抽出、`~`、`!~`、`~*`、`!~*` は正規表現のマッチに使う。`||` は比較より強く、加算より弱い。`->` と `->>` は加算より弱く、`||` より強い。

`||` は、文字列、真偽値、整数、`DECIMAL` を文字列に変換して連結する。どちらかが NULL なら NULL を返す。バイト列どうしはバイト列として連結する。浮動小数点 (`FLOAT` / `DOUBLE`) と、バイト列と文字列などの混在は未対応である。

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

`CAST` は Ake の型の間で明示的に変換する。変換先には `BOOLEAN`、`INTEGER` (`INT`)、`BIGINT`、`HUGEINT`、`FLOAT`、`DOUBLE`、`VARCHAR` とその別名、`TIMESTAMP`、`TIMESTAMPTZ`、`TIMESTAMP WITH TIME ZONE`、`TIMESTAMP WITHOUT TIME ZONE`、`DATE`、`TIME` を指定できる。`TINYINT`、`SMALLINT`、`DECIMAL`、長さを指定する型、`TIMESTAMP(p)`、`TIME(p)` は未対応である。整数と真偽値から文字列、文字列から数値と真偽値、整数の拡大と縮小、真偽値と整数の相互変換、真偽値から浮動小数点、浮動小数点と整数の相互変換、DECIMAL から整数と浮動小数点への変換、文字列と時間型の相互変換、`TIMESTAMP` と `TIMESTAMPTZ`、`DATE` と `TIMESTAMP` / `TIMESTAMPTZ` の相互変換、`TIMESTAMP` から `TIME` への変換を扱う。浮動小数点から整数への変換は偶数への丸め (half-to-even) で、DECIMAL から整数への変換は 0 から遠い方へ丸める。変換できない文字列や範囲を超える値は実行時エラーになる。`TRY_CAST` は `CAST` と同じ変換を扱い、変換できない文字列や範囲を超える値ではエラーにせず NULL を返す。未対応の型変換は `CAST` と同じく束縛時にエラーになる。浮動小数点と DECIMAL から文字列への変換、バイト列の変換は未対応である。時間型の変換規則は「時間型と時間関数」を参照する。

`LIKE` と `ILIKE` は `%` (任意の長さの文字列) と `_` (任意の 1 文字) を使ったパターン一致を扱う。`LIKE` は大文字小文字を区別し、`ILIKE` は区別しない。`NOT LIKE` と `NOT ILIKE` も扱う。`ESCAPE`、`GLOB`、`SIMILAR TO`、`REGEXP`、`RLIKE` は未対応である。正規表現のマッチには `~`、`!~`、`~*`、`!~*` を使う。左右の値は文字列でなければならない。パターンが NULL の場合は NULL を返す。

## スカラー関数

`COALESCE` と `CAST` / `TRY_CAST` は式の節で説明する。この節では文字列、JSON、正規表現の関数を扱う。時間型と時間関数は次の節で扱う。

### 文字列関数

`lower` (`lcase`) は文字列を小文字に、`upper` (`ucase`) は文字列を大文字にする。NULL は NULL を返す。

`length` (`char_length`、`character_length`、`len`) は文字列の文字数 (Unicode スカラーの数) を `BIGINT` で返す。NULL は NULL を返す。

`split_part(string, delimiter, index)` は、`delimiter` で分割した `index` 番目の文字列を返す。`index` は 1 始まりで、負の場合は末尾から数える。`index` が 0 か範囲外の場合は空文字列を返す。`delimiter` が空文字列の場合は 1 文字ごとに分割する。引数に NULL がある場合は NULL を返す。`index` は整数型のみで、文字列の `index` は未対応である。

### JSON 関数

`json_extract` (`json_extract_path`) と `json_extract_string` (`json_extract_path_text`) は、JSON を含む `VARCHAR` からパスで値を取り出す。JSON 型のカラムは未対応である。JSON テーブルの payload は VARIANT 型であり、Ake SQL ではまだ読めないため、JSON 関数は `VARCHAR` のカラムに対して使う。

パスには、空文字列 (ルート)、`$` で始まる JSONPath (`$.key`、`$."quoted key"`、`$[N]`、`$[#-N]`、`$[-N]`)、`/` で始まる JSON Pointer、それ以外の単一のオブジェクトキーを指定できる。整数をパスとして渡すと配列の添字になり、負の場合は末尾から数える。ワイルドカード (`$.*`、`$[*]`)、再帰 (`$..key`)、スライス、フィルタは未対応である。壊れた JSON と未対応のパスは実行時エラーになる。DuckDB はワイルドカードなどで LIST を返すが、Ake は LIST 型が未対応のためエラーになる。

`json_extract_string` は、文字列なら引用符を外して返し、数値と真偽値は表記のまま、オブジェクトと配列は空白を除いた JSON 表記で返す。パスがない場合と JSON の `null` を選んだ場合は NULL を返す。

`json_extract` は値を JSON の表記で `VARCHAR` として返す。Ake には JSON 型がないため、結果の型は `VARCHAR` になる。JSON の `null` は `"null"` という文字列を返し、パスがない場合は NULL を返す。文字列は引用符付き、数値と真偽値はその表記、オブジェクトと配列は空白を含まない JSON 表記で返す。数値や文字列の正規化は DuckDB と一部異なる。

`->` は `json_extract`、`->>` は `json_extract_string` と同じである。`->` のチェーンも書ける。優先順位は加算より弱く、`||` より強い。

### 正規表現関数

`regexp_matches(string, pattern[, options])` は文字列のどこかがパターンに一致するかを、`regexp_full_match(string, pattern[, options])` は文字列全体がパターンに一致するかを `BOOLEAN` で返す。`string` と `pattern` が NULL の場合は NULL を返す。`options` が明示的に NULL の場合は実行時エラーになる。パターンやオプションが不正な場合も実行時エラーになる。

`options` には、大文字小文字を区別する `c`、区別しない `i`、パターンをリテラルとして扱う `l`、`.` を改行に一致させる `s` を指定できる。`m`、`n`、`p` は `.` を改行に一致させない指定で、既定と同じである。`c` と `i`、`s` と `m` / `n` / `p` が両方ある場合は後から書いたものが勝つ。オプションの空白は無視する。`g` と `k` は他の関数専用のため指定できない。

`regexp_extract(string, pattern[, group][, options])` は指定したキャプチャグループを `VARCHAR` で返す。`group` を省略した場合は 0 (一致した全体) になる。3 番目の引数が文字列の場合は `options` として扱い、`group` は 0 になる。`group` は 0 から 9 の整数リテラルで指定する。範囲外の場合は実行時エラーになる。一致しない場合と存在しないグループは空文字列を返す。`group` が定数でない場合は束縛時エラーになる。

正規表現では Unicode の `\p{...}` クラス、Unicode の大文字小文字、`\w` / `\d` / `\s` / `\b` を使える。`\w` / `\d` / `\s` / `\b` は Unicode に対応するため、ASCII のみの DuckDB の RE2 と結果が一部異なる。`\p{Alphabetic}` などの対応も DuckDB と一部異なる。

演算子 `~` は `regexp_matches(a, b)`、`!~` はその否定、`~*` は `options` に `i` を付けた `regexp_matches`、`!~*` はその否定である。`REGEXP` / `RLIKE` と `SIMILAR TO` は未対応である。DuckDB 2.0.1 は `REGEXP` / `RLIKE` 演算子を受け付けないため、`~` 系を使う。

## 時間型と時間関数

### 型と保存形式

`TIMESTAMP` はタイムゾーンを持たない日時、`TIMESTAMPTZ` (`TIMESTAMP WITH TIME ZONE`) は UTC の瞬間を表す。どちらも 1970-01-01 00:00:00 からのマイクロ秒を 64 bit 符号付き整数で持つ。暦はプロレプティック・グレゴリオ暦で、閏秒は扱わない。1 日は常に 86400 秒である。

`DATE` は 1970-01-01 からの日数を 32 bit 符号付き整数、`TIME` は真夜中からのマイクロ秒を 64 bit 符号付き整数で持つ。`DATE` は DuckDB と同じく `-2147483646` から `2147483646` までの日数を扱う。`TIME` は `24:00:00` まで表せる。どちらも SQL の計算結果の型として使い、Iceberg や Parquet の `DATE` / `TIME` カラムはまだ読めない。

Ake の SQL はタイムゾーンを UTC に固定する。DuckDB はセッションのタイムゾーンに依存するため、DuckDB と結果を比べるときは `SET TimeZone='UTC'` を指定する。

Iceberg の `timestamptz` と Parquet の `TIMESTAMP(MICROS, isAdjustedToUTC=true)` は SQL の `TIMESTAMPTZ` として読む。JS のスキーマ型 `timestamp` はこの形で、`Store.openTable()` で作った `timestamp` カラムは SQL では `TIMESTAMPTZ` になる。Iceberg の `timestamp` (タイムゾーンなし) と Parquet の `isAdjustedToUTC=false` のタイムスタンプは未対応である。SQL の `TIMESTAMP` は、リテラルや計算結果の型として使う。

### リテラルとキャスト

`TIMESTAMP '...'`、`TIMESTAMPTZ '...'`、`TIMESTAMP WITH TIME ZONE '...'`、`TIMESTAMP WITHOUT TIME ZONE '...'`、`DATE '...'`、`TIME '...'` を書ける。`TIMESTAMPTZ` と `TIMESTAMP WITH TIME ZONE` は同じ型である。

日時は `YYYY-MM-DD` と、続けて `HH:MM[:SS[.ffffff]]` を書く。日付と時刻の区切りは空白または `T` で、空白は連続していてもよい。年は 1〜7 桁、月と日と時と分と秒は 1〜2 桁を受け付ける。秒の小数部は 7 桁目以降を切り捨て、小数部が空でも 0 として扱う。`24:00:00` は翌日の `00:00:00` になる。閏秒 (`:60`) は拒否する。日付の後に `(BC)` を付けると紀元前になり、`(BC)` は大文字小文字を区別しない。年 0 は `0000` で書け、負の年は `-1-01-01` のようにも書ける。

タイムゾーンのオフセットは `Z` または `±HH[:MM[:SS]]` で、時だけの `±HH` とコロンなしの `±HHMM` も受け付ける。各成分は 2 桁で、0〜99 を受け付け、60 分や 60 秒は繰り上げる。`TIMESTAMP` はオフセットを無視し、`TIMESTAMPTZ` はオフセットを引いて UTC に正規化する。オフセットを省略した場合は UTC として扱う。タイムゾーン名 (IANA 名や `UTC` など) は未対応である。

`DATE` は `YYYY-MM-DD` と、続けて時刻とそのオフセットを書いてもよく、日付部分だけを使う。時刻が `24:00:00` でも日付は翌日へ進まない。`TIME` は `HH:MM[:SS[.ffffff]]` で、先頭に日付を書いてもよく、日付だけなら `00:00:00` になる。時、分、秒は 1〜2 桁で、分と秒はコロンの直後が数字でなければ 0 として扱う。`TIME '24:00:00'` は 24 時として保持し、`24:00:00.000001` と `23:59:60` は拒否する。`TIME` のオフセットは無視する。

`DATE` / `TIME` は、`epoch_ms`、`date_trunc`、`date_part` / `EXTRACT`、`date_diff`、`strftime`、成分関数の引数にはまだ使えない。

`CAST` と `TRY_CAST` では、`VARCHAR` と時間型の相互変換、`TIMESTAMP` と `TIMESTAMPTZ`、`DATE` と `TIMESTAMP` / `TIMESTAMPTZ` の相互変換、`TIMESTAMP` から `TIME` への変換ができる。`TIME` から `TIMESTAMP`、`TIMESTAMPTZ` から `TIME`、`DATE` と `TIME` の相互変換はできない。`TRY_CAST` は変換できない文字列で NULL を返す。暗黙変換は `TIMESTAMP` から `TIMESTAMPTZ`、`DATE` から `TIMESTAMP`、`DATE` から `TIMESTAMPTZ` だけで、`VARCHAR` と時間型の間、`TIMESTAMPTZ` から `TIMESTAMP`、`TIME` と他の時間型の暗黙変換はない。文字列と比較する場合は型リテラルか `CAST` を使う。

`TIMESTAMP`、`TIMESTAMPTZ`、`DATE` を混ぜる式の共通型は、`TIMESTAMPTZ` が含まれる場合は `TIMESTAMPTZ`、含まれない場合は `TIMESTAMP` になる。`DATE` は真夜中の `TIMESTAMP` として扱う。`TIME` は `TIME` どうしでのみ比較できる。

文字列への変換は、`TIMESTAMP` を `YYYY-MM-DD HH:MM:SS[.ffffff]` の形にし、`TIMESTAMPTZ` は末尾に `+00` を付ける。`DATE` は `YYYY-MM-DD`、`TIME` は `HH:MM:SS[.ffffff]` の形にする。小数秒は末尾の 0 を削り、`TIME` は 24 時を `24:00:00` として表す。年が 1〜9999 の範囲外の場合は `0001-01-01 (BC)` や `10000-01-01` のように表す。

### 時間関数

#### `epoch_ms`

`epoch_ms` は、`TIMESTAMP` または `TIMESTAMPTZ` を渡すと、1970-01-01 00:00:00 からのミリ秒数を `BIGINT` で返す。マイクロ秒を 1000 で割り、負の値も 0 方向へ切り捨てる。`INTEGER` (`INT32`) と `BIGINT` (`INT64`) を渡すと、ミリ秒数として `TIMESTAMP` を返す。`NULL` は `TIMESTAMP` 型の NULL を返す。`HUGEINT`、`DECIMAL`、浮動小数点、文字列は受け付けない。ミリ秒からマイクロ秒への変換が範囲を超える場合は実行時エラーになる。

#### `to_timestamp`

`to_timestamp` は秒数から `TIMESTAMPTZ` を作る。整数型、浮動小数点型、`DECIMAL`、数値の `VARCHAR` を受け付ける。`NULL` は `TIMESTAMPTZ` 型の NULL を返す。秒数に 1,000,000 を掛け、マイクロ秒へ最近傍の偶数丸め (half-to-even) で丸める。`NaN`、無限大、範囲外、数値でない文字列は実行時エラーになる。真偽値は受け付けない。

#### `date_trunc`

`date_trunc(part, ts)` は `ts` を `part` の単位で切り捨てる。`part` は `VARCHAR` または NULL、`ts` は `TIMESTAMP` または `TIMESTAMPTZ` で、結果の型は `ts` と同じになる。`part` または `ts` が NULL の場合は NULL を返す。`ts` が型なしの NULL の場合は束縛時エラーになる。`part` の大文字小文字は区別しない。未対応の `part` は実行時エラーになる。

`TIMESTAMPTZ` は UTC で切り捨てる。日や週、月、四半期、年などの切り捨ては、負の値でも床方向へ行う。週は月曜始まり、四半期は四半期の初日になる。世紀、十年、千年紀は年を 0 方向へ切り捨てる。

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

`date_part(part, ts)` と `datepart(part, ts)` は、`ts` から `part` の成分を取り出す。`EXTRACT(part FROM ts)` は同じで、`part` には識別子または文字列リテラルを書ける。`part` は `VARCHAR` または NULL、`ts` は `TIMESTAMP` または `TIMESTAMPTZ` でなければならない。`ts` が型なしの NULL の場合は束縛時エラーになる。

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
| `timezone`、`timezone_hour`、`timezone_minute` | UTC 固定なので常に 0 |
| `julian` | ユリウス日。1970-01-01 00:00:00 は 2440588.0 |

DuckDB 2.0.1 が受理する別名も受け付ける。`m` は分、`w` と `weekofyear` は週、`dow`、`weekday`、`dayofweek` は曜日、`doy` と `dayofyear` は年初からの日数である。

#### 成分関数

`year(ts)`、`month(ts)`、`day(ts)` などの成分関数は、`ts` から 1 つの成分を取り出す。引数は 1 つで、`TIMESTAMP` または `TIMESTAMPTZ` を受け付ける。`ts` が型付きの NULL の場合は、各関数の戻り値型の NULL を返す。

- `year`、`quarter`、`month`、`week`、`weekofyear`、`day`、`dayofmonth`、`hour`、`minute`、`second`、`millisecond`、`microsecond`、`nanosecond`、`dayofweek`、`weekday`、`dayofyear`、`isodow`、`isoyear`、`century`、`decade`、`millennium`、`era`、`timezone`、`timezone_hour`、`timezone_minute`、`yearweek`、`epoch_us`、`epoch_ns` は `BIGINT` を返す。
- `epoch` と `julian` は `DOUBLE` を返す。
- `dayname` と `monthname` は英語の `VARCHAR` を返す。
- `isfinite` は `BOOLEAN` を返す。Ake は無限の日時を持たないため、非 NULL の日時では常に true になる。

`weekofyear` は `week`、`weekday` は `dayofweek`、`dayofmonth` は `day` の別名である。`week` は ISO 週、`dayofweek` は日曜を 0、`isodow` は月曜を 1 とする。`millisecond`、`microsecond`、`nanosecond` は秒の分を含み、`nanosecond` はマイクロ秒の精度に合わせて 1000 の倍数になる。`epoch` は秒、`epoch_us` はマイクロ秒、`epoch_ns` はナノ秒を返す。`epoch_ns` は `BIGINT` に収まらない値を実行時エラーにする。

`yearweek` は ISO 年と週をまとめた整数で、紀元後は `年 * 100 + 週`、紀元前と年 0 は `年 * 100 - 週` になる。`timezone`、`timezone_hour`、`timezone_minute` は UTC 固定なので常に 0 を返す。`dayname` は `Sunday` などの英語名、`monthname` は `January` などの英語名を返す。

`dayname(NULL)`、`monthname(NULL)`、`julian(NULL)`、`isfinite(NULL)` のように型なしの NULL も DuckDB と同じく受け付けて NULL を返す。それ以外の成分関数は型なしの NULL を束縛で拒否する。

2 引数の `timezone` は未対応である。

#### `date_diff` と `date_sub`

`date_diff(part, start, end)` と別名の `datediff` は、`start` と `end` の間でまたいだ `part` の境界の数を `BIGINT` で返す。`date_sub(part, start, end)` と別名の `datesub` は、`start` と `end` の間にある完了した `part` の区間の数を `BIGINT` で返す。`part` は `VARCHAR` または NULL、`start` と `end` は `TIMESTAMP` または `TIMESTAMPTZ` でなければならない。`TIMESTAMP` と `TIMESTAMPTZ` を混ぜられる。両方の日時に型なしの NULL を書いた場合は束縛時エラーになる。片方だけ型なしの NULL の場合は、もう片方の型に合わせて NULL を返す。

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

`date_part` と意味が異なる別名がある。`dow`、`weekday`、`dayofweek`、`isodow`、`doy`、`dayofyear`、`dayofmonth`、`julian` は日の差、`epoch` は秒の差を数える。`weekofyear` は `week` と同じである。`date_diff` の `isoyear` は ISO 週の年を使うが、`date_sub` の `isoyear` は `year` と同じく暦年を使う。`era`、`timezone`、`timezone_hour`、`timezone_minute`、`nanosecond` は未対応である。`DATE` と `TIME` に対する差も未対応である。マイクロ秒の差が `BIGINT` の範囲を超える場合は実行時エラーになる。

#### `strftime`

`strftime(ts, format)` と `strftime(format, ts)` は、`ts` を `format` に従って `VARCHAR` へ整形する。`ts` は `TIMESTAMP` または `TIMESTAMPTZ`、`format` は `VARCHAR` または NULL の定数式でなければならない。定数式はカラムや集計、ウィンドウ、サブクエリを参照しない式で、`lower('%Y')` や `'%Y' || '-%m'` などを使える。`format` がカラムを参照する場合は束縛時エラーになる。`ts` と `format` のどちらかが NULL なら NULL を返す。両方とも型なしの NULL の場合は束縛時エラーになる。

書式は英文の曜日名と月名を使い、ロケールに依存しない。`%` の後に指定子を書く。指定子以外の文字はそのまま出力し、`%%` は `%` になる。次の指定子を扱う。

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
| `%Z` | タイムゾーン名。`TIMESTAMP` では空、`TIMESTAMPTZ` では `UTC` |
| `%%` | `%` |

`%Y` と `%G` は、0 から 9999 までの年を 4 桁に 0 詰めし、それ以外の年は符号付きの十進数にする。年 0 は `0000`、紀元前の年は `-1` のようになる。`%y` は年の絶対値の下 2 桁になり、`%c` と `%x` も同じ `%Y` の規則で年を出す。これは TIMESTAMP の通常の文字列化が使う `(BC)` 表記とは異なる。`%U` と `%W` は年始の最初の日曜または月曜より前が `00` になる。`%V` は ISO 週番号なので、ISO 週の年には `%G` を使う。

`%-` の修飾子は `d`、`H`、`I`、`j`、`m`、`M`、`S`、`y` だけに付けられる。空の書式を書いたり、それ以外の指定子に `%-` を付けたり、未対応の指定子や末尾の `%` を書いたりすると、日時が NULL でないときに実行時エラーになる。`DATE` と `TIME` に対する `strftime` も未対応である。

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

`TIMESTAMP`、`TIMESTAMPTZ`、`DATE`、`TIME` は比較、`ORDER BY`、`GROUP BY`、`DISTINCT`、`JOIN`、ウィンドウ関数の `ORDER BY` や引数に使える。`min`、`max`、`arg_max`、`arg_min` の `val` にも使える。`sum` と `avg` は時間型を受け付けない。`DATE` は `TIMESTAMP` と `TIMESTAMPTZ` とも比較でき、真夜中の `TIMESTAMP` として扱う。`TIME` は `TIME` どうしでだけ比較する。

時間型の算術演算と `INTERVAL`、`time_bucket`、`current_timestamp` / `now()`、`AT TIME ZONE` は未対応である。

## 集計

集計関数には `DISTINCT` と `FILTER (WHERE ...)` を付けられる。`DISTINCT` は重複する値を 1 つにまとめてから集計する。NULL は重複の判定に含めず、`count` は数えない。`FILTER` は条件を満たす行だけを集計する。条件は真偽値でなければならず、`FILTER` の中に集計は書けない。

`count(*)` は行数を数え、`count(expr)` は NULL でない値を数える。`count` は `BIGINT` を返す。`sum` は整数と真偽値なら `HUGEINT`、浮動小数点なら `DOUBLE` を返す。`avg` (`mean`) は `DOUBLE` を返す。`min` と `max` は引数と同じ型を返す。`sum` は文字列、バイト列、`DECIMAL`、時間型を、`avg` は真偽値、文字列、バイト列、時間型を、`min` と `max` は `DECIMAL` を受け付けない。`DECIMAL` を返す集計は未対応である。

`arg_max(arg, val)` と `arg_min(arg, val)` は、`val` が最大 / 最小の行の `arg` を返す。別名は `arg_max` が `argmax` と `max_by`、`arg_min` が `argmin` と `min_by` である。`arg` と `val` のどちらかが NULL の行は無視する。空のグループや有効な行がない場合は NULL を返す。結果の型は `arg` の型になる。`arg` と `val` に `DECIMAL` は使えない。`val` の並び替えには真偽値、整数、浮動小数点、`VARCHAR`、`BLOB`、`TIMESTAMP`、`TIMESTAMPTZ`、`DATE`、`TIME`、`NULL` を使える。`val` が同じ行が複数ある場合は、最初に出現した行の `arg` を返す。`DISTINCT` を付けると、全引数の組で重複を除く。`FILTER (WHERE ...)` も使える。集計ウィンドウとしても使える。

```sql
SELECT kind,
       count(*) FILTER (WHERE value IS NOT NULL) AS n,
       count(DISTINCT value) AS distinct_values
FROM events
GROUP BY kind
ORDER BY kind
```

`DISTINCT` と `FILTER` は同じ集計に同時に付けられる。`FILTER` の条件が NULL になる行は、条件を満たさないものとして扱う。ウィンドウ関数に `DISTINCT` や `FILTER` は付けられない。集計関数の中の `ORDER BY` と `WITHIN GROUP` は未対応である。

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

`row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg` (`mean`)、`min`、`max`、`arg_max` (`argmax`、`max_by`)、`arg_min` (`argmin`、`min_by`)、`lag`、`lead`、`first_value`、`last_value` を `OVER` で使える。`OVER` には `PARTITION BY` と `ORDER BY` を指定できる。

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

`ROWS` は行数、`RANGE` は `ORDER BY` の値の範囲、`GROUPS` はピアグループの数でフレームを決める。`RANGE` で `PRECEDING` や `FOLLOWING` を使う場合は、`ORDER BY` が 1 つで、その式の型が整数または浮動小数点でなければならない。`RANGE` で `UNBOUNDED` と `CURRENT ROW` だけを使う場合は、複数の `ORDER BY` を指定できる。フレームは `sum`、`avg`、`count`、`min`、`max`、`arg_max`、`arg_min`、`first_value`、`last_value` に影響する。`row_number`、`rank`、`dense_rank`、`lag`、`lead` はフレームに影響されない。`EXCLUDE` は未対応である。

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

`FROM` に続く `UNPIVOT` のテーブル節、`INCLUDE NULLS`、複数の `VALUE` カラム、`COLUMNS(*)`、`WITH` を伴う `UNPIVOT`、サブクエリの中の `UNPIVOT` は未対応である。`PIVOT` も未対応である。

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
| `timestamp` | `BigInt64Array` (タイムゾーンを持たない日時の、1970-01-01 00:00:00 からのマイクロ秒) |
| `timestamptz` | `BigInt64Array` (UTC の instant の、1970-01-01 00:00:00 からのマイクロ秒) |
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
- `UNPIVOT` は `ON` のカラムごとに元の入力を読み、`UNION ALL` で連結する
- 相関サブクエリは外側の行ごとに実行する。外側の行数が多いと遅くなる
- SQL の入力は 1 MiB 以下、トークンは 100,000 個以下、式の入れ子は 128 段以下、単項演算子は 64 個以下
- `LIMIT` と `OFFSET` には 0 以上の整数リテラルだけを指定できる
- SQL の Wasm は別成果物で、クエリごとに専用の Worker で読み込む
- メインスレッドが OPFS から Parquet と Puffin を読み、SQL の Worker へ渡す。暗号化ストアでは Parquet を復号した平文を渡す。エンジンは暗号を知らない
- SQL のエンジンは、Ake が書く形式の Parquet だけを読む
- 集計関数の外にあるカラム参照は、`GROUP BY` に含める必要がある。`HAVING` は `GROUP BY` または集計関数がある場合だけ書ける
- `ORDER BY` の NULL の既定の位置は `NULLS LAST` である。`NaN` は `NaN` どうしを等しいものとして扱い、数値より大きいものとして並べる。`-0.0` と `0.0` は等しい
- 通常の `DISTINCT` と `ORDER BY` を組み合わせる場合は、`ORDER BY` の式が選択リストに含まれている必要がある
- `DECIMAL` を結果型にする式は未対応である。比較など、途中の計算に `DECIMAL` を使うことはできる
- `HUGEINT` の結果は `bigint[]` で返す。Ake は Arrow に依存しない。DuckDB-Wasm は `HUGEINT` を Arrow の `DecimalBigNum` で返す
- 浮動小数点の集計は、加算の順序の違いにより DuckDB-Wasm と完全には一致しないことがある
- `lower` / `upper` は Unicode の完全マッピングで変換するため、DuckDB の単純マッピングと一部異なる。例えば `upper('ß')` は DuckDB では `ẞ`、Ake では `SS` になる
- 正規表現の `\w` / `\d` / `\s` / `\b` (Perl クラス) は Unicode に対応するため、ASCII のみの DuckDB の RE2 と結果が一部異なる。`\p{Alphabetic}` などの `\p{...}` の対応も DuckDB と一部異なる
- JSON 関数は JSON を `VARCHAR` として扱い、Ake には JSON 型がない。`json_extract` の数値や文字列の正規化は DuckDB と一部異なる
- `split_part` の `index` は整数型だけで、DuckDB のように文字列を暗黙変換で受け付けない
- `||` は浮動小数点と、バイト列と文字列などの混在を扱えない
- `arg_max` と `arg_min` は `val` が同じ行が複数ある場合、Ake では最初に出現した行を返す。DuckDB の結果は順序に依存する
- 時間型は UTC 固定である。DuckDB と結果を比べるときは `SET TimeZone='UTC'` を指定する。文字列化と `date_trunc` も UTC で行う
- 時間型の暗黙変換は `TIMESTAMP` から `TIMESTAMPTZ` だけである。文字列との比較には型リテラルか `CAST` を使う
- Iceberg の `timestamptz` は `TIMESTAMPTZ` として読める。Iceberg の `timestamp` (タイムゾーンなし) のカラムはまだ読めない
- 時間型のリテラルは DuckDB 2.0.1 の形式に合わせているが、タイムゾーン名と `TIMESTAMP(p)` は未対応である
- `date_part` の戻り値型は part が文字列リテラルなら `epoch` と `julian` 以外を `BIGINT` とする。DuckDB は timestamp が定数 NULL のときに `DOUBLE` を返す場合がある
- `EXTRACT(year FROM ts)` の出力カラム名は `date_part('year', ts)` の形になる。DuckDB は `date_part('YEAR', ...)` のように part を大文字にする
- `datediff` と `datesub` の出力カラム名は Ake では `date_diff(...)` と `date_sub(...)` の形になる。DuckDB は書いた関数名になる
- `strftime` の未対応の書式は、Ake では日時が NULL でないときに実行時エラーになる。DuckDB は書式が定数なら束縛時にエラーにする場合がある
- `strptime` と `try_strptime` の書式は、Ake では文字列リテラルか NULL に限る。DuckDB は定数式も受け付け、書式が不正なら束縛時にエラーにする場合がある。Ake は実行時エラーにする。`%n` と `%Z` は Ake では非 NULL の入力で未対応エラーになり、`infinity` と `-infinity` も未対応である

## 参考

- [API リファレンス](API.md)
- [性能ベンチマーク](SQL_BENCHMARK.md)
- [DuckDB-Wasm の概要](https://duckdb.org/docs/stable/clients/wasm/overview)
- [DuckDB の Iceberg 拡張](https://duckdb.org/docs/stable/core_extensions/iceberg/overview)
- [DuckDB Timestamp Types](https://duckdb.org/docs/2.0/sql/data_types/timestamp)
- [DuckDB Timestamp Functions](https://duckdb.org/docs/2.0/sql/functions/timestamp)
- [DuckDB v2.0.1 の PEG 文法](https://github.com/duckdb/duckdb/tree/v2.0.1/src/parser/peg)
