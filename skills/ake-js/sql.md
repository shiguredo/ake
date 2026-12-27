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
| `timestamp` | `BigInt64Array` (タイムゾーンを持たない日時の、1970-01-01 00:00:00 からのマイクロ秒) |
| `timestamptz` | `BigInt64Array` (UTC の instant の、1970-01-01 00:00:00 からのマイクロ秒) |
| `date` | `Int32Array` (1970-01-01 からの日数) |
| `time` | `BigInt64Array` (真夜中からのマイクロ秒) |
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

### 式

比較 (`=`、`<>`、`<`、`<=`、`>`、`>=`)、論理 (`AND`、`OR`、`NOT`)、算術 (`+`、`-`、`*`、`/`、`//`、`%`)、`IS NULL` / `IS NOT NULL`、`IN` / `NOT IN`、`BETWEEN` / `NOT BETWEEN` を扱う。`/` は浮動小数点の除算、`//` は整数の除算、`%` は剰余である。比較と論理演算は SQL の三値論理に従う。`IN` / `NOT IN` は値のリストとサブクエリを受け付ける。`BETWEEN` は両端を含む。`||` は文字列の連結、`->` と `->>` は JSON の抽出、`~`、`!~`、`~*`、`!~*` は正規表現のマッチに使う。`||` は比較より強く、加算より弱い。`->` と `->>` は加算より弱く、`||` より強い。

`||` は、文字列、真偽値、整数、`DECIMAL` を文字列に変換して連結する。どちらかが NULL なら NULL を返す。バイト列どうしはバイト列として連結する。浮動小数点 (`FLOAT` / `DOUBLE`) と、バイト列と文字列などの混在は未対応である。

`CASE` は検索 CASE と単純 CASE を扱う。`COALESCE` は引数を先頭から評価し、最初の NULL でない値を返す。`CAST` は Ake の型の間で明示的に変換する。変換先は `BOOLEAN`、`INTEGER`、`BIGINT`、`HUGEINT`、`FLOAT`、`DOUBLE`、`VARCHAR` とその別名、`TIMESTAMP`、`TIMESTAMPTZ`、`TIMESTAMP WITH TIME ZONE`、`TIMESTAMP WITHOUT TIME ZONE` である。`TINYINT`、`SMALLINT`、`DECIMAL`、長さを指定する型、`TIMESTAMP(p)` は未対応である。浮動小数点と DECIMAL から文字列への変換、バイト列の変換は未対応である。時間型の変換規則は「時間型と時間関数」を参照する。`TRY_CAST` は `CAST` と同じ変換を扱い、変換できない文字列や範囲を超える値ではエラーにせず NULL を返す。未対応の型変換は `CAST` と同じく束縛時にエラーになる。

`LIKE` と `ILIKE` は `%` と `_` を使う。`LIKE` は大文字小文字を区別し、`ILIKE` は区別しない。`NOT LIKE` と `NOT ILIKE` も扱う。`ESCAPE`、`GLOB`、`SIMILAR TO`、`REGEXP`、`RLIKE` は未対応である。正規表現のマッチには `~`、`!~`、`~*`、`!~*` を使う。

### スカラー関数

`COALESCE` と `CAST` / `TRY_CAST` は式の節で説明する。ここでは文字列、JSON、正規表現の関数を扱う。時間型と時間関数は次の節で扱う。

`lower` (`lcase`) と `upper` (`ucase`) は文字列を小文字と大文字にする。`length` (`char_length`、`character_length`、`len`) は文字列の文字数 (Unicode スカラーの数) を `BIGINT` で返す。`split_part(string, delimiter, index)` は区切り文字で分割した `index` 番目の文字列を返す。`index` は 1 始まりで、負の場合は末尾から数える。0 や範囲外は空文字列、空の区切り文字は 1 文字ごとに分割する。これらの関数は NULL を渡すと NULL を返す。`split_part` の `index` は整数型のみである。

`json_extract` (`json_extract_path`) と `json_extract_string` (`json_extract_path_text`) は、JSON を含む `VARCHAR` から値を取り出す。JSON 型のカラムは未対応である。JSON テーブルの payload は VARIANT 型であり、読めないため、JSON 関数は `VARCHAR` のカラムに対して使う。パスは空文字列 (ルート)、`$` で始まる JSONPath (`$.key`、`$."quoted key"`、`$[N]`、`$[#-N]`、`$[-N]`)、`/` で始まる JSON Pointer、単一のオブジェクトキー、整数の配列添字 (負は末尾から) を扱う。ワイルドカード、再帰、スライス、フィルタは未対応で、壊れた JSON と未対応のパスは実行時エラーになる。DuckDB はワイルドカードなどで LIST を返すが、Ake は LIST 型が未対応のためエラーになる。`json_extract_string` は文字列から引用符を外し、数値と真偽値は表記のまま、オブジェクトと配列は空白を除いた JSON 表記で返す。パスがない場合と JSON の `null` を選んだ場合は NULL を返す。`json_extract` は文字列を引用符付き、数値と真偽値はその表記、オブジェクトと配列は空白を含まない JSON 表記で `VARCHAR` として返し、JSON の `null` は `"null"` を返し、パスがない場合は NULL を返す。`->` は `json_extract`、`->>` は `json_extract_string` と同じで、`->` のチェーンも書ける。

`regexp_matches` と `regexp_full_match` は、部分一致と全体一致を `BOOLEAN` で返す。`regexp_extract` は指定したキャプチャグループを `VARCHAR` で返す。`group` を省略すると 0 (一致した全体) になり、3 番目の引数が文字列なら `options` として扱う。`group` は 0 から 9 の整数リテラルで、範囲外は実行時エラー、定数でない場合は束縛時エラーになる。一致しない場合と存在しないグループは空文字列を返す。`options` は大文字小文字を区別する `c`、区別しない `i`、リテラル扱いの `l`、`.` を改行に一致させる `s`、一致させない `m` / `n` / `p` を扱い、`c` と `i`、`s` と `m` / `n` / `p` は後勝ちになる。`g` と `k` は使えない。`options` が明示的に NULL の場合は実行時エラーになる。パターンやオプションの不正も実行時エラーになる。`string` と `pattern` が NULL の場合は NULL を返す。Unicode の `\p{...}` クラス、Unicode の大文字小文字、`\w` / `\d` / `\s` / `\b` を使える。`~`、`!~`、`~*`、`!~*` は `regexp_matches` とその否定、`i` 付きの否定である。`REGEXP` / `RLIKE` と `SIMILAR TO` は未対応である。DuckDB 2.0.1 も `REGEXP` / `RLIKE` 演算子を受け付けない。

### 時間型と時間関数

`TIMESTAMP` はタイムゾーンを持たない日時、`TIMESTAMPTZ` は UTC の instant で、どちらも 1970-01-01 00:00:00 からのマイクロ秒を 64 bit 符号付き整数で持つ。Ake の SQL は UTC に固定され、暦はプロレプティック・グレゴリオ暦、閏秒は扱わない。`DATE` は 1970-01-01 からの日数を 32 bit 符号付き整数、`TIME` は真夜中からのマイクロ秒を 64 bit 符号付き整数で持ち、`TIME` は `24:00:00` まで表せる。Iceberg の `timestamptz` と JS のスキーマ型 `timestamp` は SQL では `TIMESTAMPTZ` として読む。SQL の `TIMESTAMP`、`DATE`、`TIME` はリテラルや計算結果の型であり、Iceberg の `timestamp` (タイムゾーンなし) と `DATE` / `TIME` のカラムは未対応である。

`TIMESTAMP '...'`、`TIMESTAMPTZ '...'`、`TIMESTAMP WITH TIME ZONE '...'`、`TIMESTAMP WITHOUT TIME ZONE '...'`、`DATE '...'`、`TIME '...'` を書ける。日時は `YYYY-MM-DD` と `HH:MM[:SS[.ffffff]]` で、区切りは空白か `T`。年は 1〜7 桁、月日時分秒は 1〜2 桁、小数部は 7 桁目以降を切り捨てる。`24:00:00` は翌日になる。日付の後に `(BC)` を付けると紀元前、`-1-01-01` のようにも負の年を書ける。オフセットは `Z` または `±HH[:MM[:SS]]` で、`±HH` と `±HHMM` も受け付ける。`TIMESTAMP` はオフセットを無視し、`TIMESTAMPTZ` は UTC に正規化する。オフセットを省略した場合は UTC として扱う。タイムゾーン名は未対応である。

`DATE` は `YYYY-MM-DD` と、続けて時刻とそのオフセットを書いてもよく、日付部分だけを使う。時刻が `24:00:00` でも日付は翌日へ進まない。`TIME` は `HH:MM[:SS[.ffffff]]` で、先頭に日付を書いてもよく、日付だけなら `00:00:00` になる。時、分、秒は 1〜2 桁で、分と秒はコロンの直後が数字でなければ 0 として扱う。`TIME '24:00:00'` は 24 時として保持し、`24:00:00.000001` と `23:59:60` は拒否する。`TIME` のオフセットは無視する。

`VARCHAR` と時間型、`TIMESTAMP` と `TIMESTAMPTZ`、`DATE` と `TIMESTAMP` / `TIMESTAMPTZ` は明示 CAST で変換でき、`TIMESTAMP` は `TIME` へ変換できる。`TRY_CAST` は変換できない文字列で NULL を返す。暗黙変換は `TIMESTAMP` から `TIMESTAMPTZ`、`DATE` から `TIMESTAMP`、`DATE` から `TIMESTAMPTZ` だけである。文字列と比較する場合は型リテラルか `CAST` を使う。`TIMESTAMP`、`TIMESTAMPTZ`、`DATE` を混ぜる式の共通型は、`TIMESTAMPTZ` が含まれる場合は `TIMESTAMPTZ`、含まれない場合は `TIMESTAMP` になる。`DATE` は真夜中の `TIMESTAMP` として扱う。`TIME` は `TIME` どうしでのみ比較できる。文字列化は `TIMESTAMP` が `YYYY-MM-DD HH:MM:SS[.ffffff]`、`TIMESTAMPTZ` が末尾に `+00` を付けた形、`DATE` が `YYYY-MM-DD`、`TIME` が `HH:MM:SS[.ffffff]` になる。小数秒は末尾の 0 を削り、年が 1〜9999 の範囲外は `(BC)` や 5 桁以上の年で表す。`DATE` / `TIME` は、`epoch_ms`、`date_trunc`、`date_part` / `EXTRACT`、`date_diff`、`strftime`、成分関数の引数にはまだ使えない。

`epoch_ms` は、時間型を渡すと 1970-01-01 00:00:00 からのミリ秒数を `BIGINT` で返し、負の値も 0 方向へ切り捨てる。`INT32` と `INT64` を渡すとミリ秒から `TIMESTAMP` を作り、`NULL` は `TIMESTAMP` 型の NULL を返す。`HUGEINT`、`DECIMAL`、浮動小数点、文字列は受け付けない。

`to_timestamp` は整数型、浮動小数点型、`DECIMAL`、数値の `VARCHAR` を秒数として `TIMESTAMPTZ` を作る。秒数に 1,000,000 を掛けてマイクロ秒へ最近傍の偶数丸めを行う。`NULL` は `TIMESTAMPTZ` 型の NULL を返し、`NaN`、無限大、範囲外、数値でない文字列は実行時エラーになる。真偽値は受け付けない。

`date_trunc(part, ts)` は `part` の単位で `ts` を切り捨て、結果の型は `ts` と同じである。`part` は `VARCHAR` または NULL、`ts` は `TIMESTAMP` または `TIMESTAMPTZ` で、`part` または `ts` が NULL なら NULL を返す。型なしの NULL の `ts` は束縛時エラーになる。`TIMESTAMPTZ` は UTC で切り捨てる。週は月曜始まり、四半期は四半期の初日である。`year`、`quarter`、`month`、`week`、`day`、`hour`、`minute`、`second`、`millisecond`、`microsecond`、`century`、`decade`、`millennium` と DuckDB の別名 (`y`、`mon`、`m`、`s`、`ms`、`us`、`w`、`sec`、`epoch` など) を受理する。`m` は分、`epoch` は秒の別名である。詳細な別名は [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md) を参照する。

`date_part(part, ts)`、`datepart(part, ts)`、`EXTRACT(part FROM ts)` は `ts` から `part` の成分を取り出す。`EXTRACT` の `part` には識別子か文字列リテラルを書ける。`ts` は `TIMESTAMP` または `TIMESTAMPTZ` で、型なしの NULL は束縛時エラーになる。`part` が文字列リテラルなら `epoch` と `julian` は `DOUBLE`、それ以外の有効な単位は `BIGINT` を返す。`part` が列や式なら `DOUBLE` を返す。`part` が NULL なら NULL、`ts` が NULL なら未対応の `part` でも NULL を返し、未対応の `part` は実行時エラーになる。`year`、`quarter`、`month`、`week` (ISO 週)、`day`、`hour`、`minute`、`second`、`millisecond`、`microsecond`、`epoch`、`dow` (日曜が 0)、`isodow` (月曜が 1)、`doy`、`isoyear`、`century`、`decade`、`millennium`、`era`、`timezone`、`timezone_hour`、`timezone_minute`、`julian` を扱う。`m` は分、`w` と `weekofyear` は週、`dow` / `weekday` / `dayofweek` は曜日、`doy` / `dayofyear` は年初からの日数である。詳細は [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md) を参照する。

`year(ts)`、`month(ts)`、`day(ts)` などの成分関数も使える。引数は `TIMESTAMP` または `TIMESTAMPTZ` 1 つで、`year`、`quarter`、`month`、`week`、`weekofyear`、`day`、`dayofmonth`、`hour`、`minute`、`second`、`millisecond`、`microsecond`、`nanosecond`、`dayofweek`、`weekday`、`dayofyear`、`isodow`、`isoyear`、`century`、`decade`、`millennium`、`era`、`timezone`、`timezone_hour`、`timezone_minute`、`yearweek`、`epoch_us`、`epoch_ns` は `BIGINT` を、`epoch` と `julian` は `DOUBLE` を、`dayname` と `monthname` は英語の `VARCHAR` を、`isfinite` は `BOOLEAN` を返す。`weekofyear` は `week`、`weekday` は `dayofweek`、`dayofmonth` は `day` の別名である。`week` は ISO 週、`dayofweek` は日曜が 0、`isodow` は月曜が 1、`millisecond` と `microsecond` と `nanosecond` は秒の分を含む。`yearweek` は紀元後が `年 * 100 + 週`、紀元前と年 0 が `年 * 100 - 週` になる。`timezone`、`timezone_hour`、`timezone_minute` は UTC 固定なので常に 0 を返し、`isfinite` は非 NULL の日時で常に true を返す。型付きの NULL は各戻り値型の NULL を返す。型なしの NULL は `dayname`、`monthname`、`julian`、`isfinite` だけが受け付け、それ以外は束縛時エラーになる。`epoch_ns` は `BIGINT` に収まらないと実行時エラーになる。

`date_diff(part, start, end)` と `datediff` は、`part` の境界をまたいだ数を `BIGINT` で返す。`date_sub(part, start, end)` と `datesub` は、完了した `part` の区間の数を `BIGINT` で返す。`part` は `VARCHAR` または NULL、`start` と `end` は `TIMESTAMP` または `TIMESTAMPTZ` で、混在できる。両方に型なしの NULL を書くと束縛時エラー、片方だけなら NULL を返す。どれかの引数が NULL なら NULL を返し、未対応の単位でも NULL のときは NULL になる。`year`、`isoyear`、`quarter`、`month`、`week`、`day`、`hour`、`minute`、`second`、`millisecond`、`microsecond`、`decade`、`century`、`millennium` と DuckDB の別名を扱う。`date_diff` はマイクロ秒から日までを境界の差、`week` を日の差 / 7、`month` を年月の通し番号の差、`quarter` をその通し番号を 3 で 0 方向へ割った差、`year` を年の差、`isoyear` を ISO 週の年の差、`decade`、`century`、`millennium` を年を 0 方向へ切り捨てた差として数える。`date_sub` はマイクロ秒から週までを経過時間 / 単位の幅、`month` を完了した暦月、`quarter`、`year`、`isoyear`、`decade`、`century`、`millennium` を完了した月の数を 3、12、12、120、1,200、12,000 で割った値として数える。`date_sub` の `isoyear` は `year` と同じく暦年になる。`dow`、`weekday`、`dayofweek`、`isodow`、`doy`、`dayofyear`、`dayofmonth`、`julian` は日の差、`epoch` は秒の差になる。`era`、`timezone`、`timezone_hour`、`timezone_minute`、`nanosecond` は未対応で、未対応の単位は実行時エラーになる。マイクロ秒の差が `BIGINT` を超える場合も実行時エラーになる。詳細は [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md) を参照する。

`strftime(ts, format)` と `strftime(format, ts)` は、`TIMESTAMP` または `TIMESTAMPTZ` を `VARCHAR` へ整形する。`format` は `VARCHAR` または NULL の定数式で、カラムや集計、ウィンドウ、サブクエリを参照できない。どちらかの引数が NULL なら NULL を返し、書式が未対応でも NULL のときは NULL になる。書式は `%` 指定子で、`%a`、`%A`、`%b`、`%B`、`%h`、`%c`、`%d`、`%f`、`%g`、`%G`、`%H`、`%I`、`%j`、`%m`、`%M`、`%n`、`%p`、`%S`、`%T`、`%u`、`%U`、`%V`、`%w`、`%W`、`%x`、`%X`、`%y`、`%Y`、`%z`、`%Z`、`%%` を扱う。`%-` は `d`、`H`、`I`、`j`、`m`、`M`、`S`、`y` だけに付けられる。`%f`、`%g`、`%n` は小数秒のマイクロ秒、ミリ秒、ナノ秒で、`%n` はマイクロ秒精度のため 1000 の倍数になる。`%Y` は年 0 を `0000`、紀元前を負の年として整形し、`%y` は年の絶対値の下 2 桁になる。`%z` は UTC 固定なので常に `+00`、`%Z` は `TIMESTAMP` では空、`TIMESTAMPTZ` では `UTC` になる。空の書式や未対応の指定子は日時が NULL でないときに実行時エラーになる。詳細は [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md) を参照する。

`strptime(input, format)` と `try_strptime(input, format)` は、`input` を `format` に従って `TIMESTAMP` または `TIMESTAMPTZ` へ解析する。`input` は `VARCHAR` または NULL、`format` は `VARCHAR` の文字列リテラルまたは NULL で、DuckDB と違い `lower('%Y')` や `'%Y' || '-%m'` のような定数式は受け付けない。どちらかの引数が NULL なら NULL を返すが、書式が空文字列や不正な指定子を含む場合は入力が NULL でも実行時エラーになる。`strptime` は入力の不一致や日付の範囲外で実行時エラー、`try_strptime` は NULL を返す。書式エラーと未対応の指定子は `try_strptime` でも NULL にしない。書式に `%z` または `%Z` があれば戻り値型は `TIMESTAMPTZ` になり、`%z` はオフセットを引いて UTC に正規化する。`%z` は `+HH`、`+HHMM`、`+HH:MM`、`+HH:MM:SS` とそれぞれの負号を受け付け、`Z` やタイムゾーン名は受け付けない。`%Z` と `%n` は非 NULL の入力では未対応エラーになり、NULL の入力では NULL を返す。指定子と `%-` は `strftime` と同じものを使い、`%c`、`%x`、`%X`、`%T` を展開し、既定値は 1900-01-01 00:00:00 になる。`%Y` と `%G` は最大 4 桁、`%y`、`%m`、`%d`、`%H`、`%I`、`%M`、`%S`、`%U`、`%V`、`%W` は最大 2 桁、`%j` は最大 3 桁、`%f` は最大 6 桁、`%g` は最大 3 桁を読み、値の範囲を検査する。`%G %V %u`、`%Y %U %w`、`%Y %W %w`、`%j` を再構成し、`%Y %V` や `%G %U` などの互換性のない組み合わせはエラーになる。`strptime('epoch', format)` は 1970-01-01 00:00:00 になり、`infinity` と `-infinity` は未対応エラーになる。書式の優先順位は DuckDB 2.0.1 に合わせている。詳細は [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md) を参照する。

`make_timestamp(year, month, day, hour, minute, seconds)` は日時の成分から、`make_timestamp(micros)` はエポックからのマイクロ秒から `TIMESTAMP` を作る。どちらも戻り値は `TIMESTAMP` で、いずれかの引数が NULL なら NULL を返す。引数は 1 個または 6 個で、それ以外はエラーになる。`year`、`month`、`day`、`hour`、`minute` と 1 引数版の `micros` は `INTEGER`、`BIGINT`、数値の `VARCHAR`、NULL を、`seconds` はそれらに加えて `HUGEINT`、`FLOAT`、`DOUBLE`、`DECIMAL` を受け付ける。整数の成分の数値文字列は小数部を丸める。`month` は 1〜12、`day` はその年月の日数、`hour` は 0〜23 か分秒とマイクロ秒が 0 の 24 時、`minute` は 0〜59、`seconds` は整数部が 0〜60 でなければならない。秒の小数部は 0.5 を 0 から遠い方へ丸めてマイクロ秒にし、60 秒や 1,000,000 マイクロ秒は合計が 24 時間を超えなければ繰り上がる。範囲外の日時と `TIMESTAMP` で表せない年は実行時エラーになる。詳細は [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md) を参照する。

`make_date(year, month, day)` は年、月、日から `DATE`、`make_time(hour, minute, seconds)` は時、分、秒から `TIME` を作る。どちらも 3 引数で、いずれかの引数が NULL なら NULL を返す。年、月、日と時、分は `INTEGER`、`BIGINT`、数値の `VARCHAR`、NULL を、秒はそれらに加えて `HUGEINT`、`FLOAT`、`DOUBLE`、`DECIMAL` を受け付ける。整数の成分の数値文字列は小数部を丸める。`make_date` は暦にない日付と `DATE` で表せない日付を実行時エラーにし、`make_time` は 24:00:00 と 60 秒の繰り上げを許し、範囲外の時刻、`NaN`、無限大を実行時エラーにする。

`last_day(ts)` は `DATE`、`TIMESTAMP`、`TIMESTAMPTZ` の月の末日を `DATE` で返す。`TIMESTAMPTZ` は UTC の日付を使う。`NULL` は `DATE` 型の NULL を返す。`TIME` と文字列は束縛時エラーになる。月末が `DATE` の範囲を超える場合はオーバーフローになる。詳細は [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md) を参照する。

時間型は比較、`ORDER BY`、`GROUP BY`、`DISTINCT`、`JOIN`、`min`、`max`、`arg_max`、`arg_min` で使える。`sum` と `avg` は時間型を受け付けない。`DATE` は `TIMESTAMP` と `TIMESTAMPTZ` とも比較でき、真夜中の `TIMESTAMP` として扱う。`TIME` は `TIME` どうしでだけ比較する。時間型の算術演算と `INTERVAL`、`time_bucket`、`current_timestamp` / `now()`、`AT TIME ZONE`、IANA タイムゾーン名は未対応である。

### 集計

集計関数には `DISTINCT` と `FILTER (WHERE ...)` を付けられる。`count(*)` は行数を数え、`count(expr)` は NULL でない値を数える。`count` は `BIGINT` を返す。`sum` は整数と真偽値なら `HUGEINT`、浮動小数点なら `DOUBLE` を返す。`avg` (`mean`) は `DOUBLE` を返す。`min` と `max` は引数と同じ型を返す。`sum` は文字列、バイト列、`DECIMAL`、時間型を、`avg` は真偽値、文字列、バイト列、時間型を、`min` と `max` は `DECIMAL` を受け付けない。`DECIMAL` を返す集計は未対応である。

`arg_max(arg, val)` と `arg_min(arg, val)` は、`val` が最大 / 最小の行の `arg` を返す。別名は `arg_max` が `argmax` と `max_by`、`arg_min` が `argmin` と `min_by` である。`arg` と `val` のどちらかが NULL の行は無視し、有効な行がない場合は NULL を返す。結果の型は `arg` の型で、`arg` と `val` に `DECIMAL` は使えない。`val` には真偽値、整数、浮動小数点、`VARCHAR`、`BLOB`、`TIMESTAMP`、`TIMESTAMPTZ`、`DATE`、`TIME`、`NULL` を指定できる。`val` が同じ行が複数ある場合は、最初に出現した行を返す。`DISTINCT` は全引数の組で重複を除く。`FILTER (WHERE ...)` も使える。集計ウィンドウとしても使える。

### ウィンドウ関数

`row_number`、`rank`、`dense_rank`、`count`、`sum`、`avg` (`mean`)、`min`、`max`、`arg_max` (`argmax`、`max_by`)、`arg_min` (`argmin`、`min_by`)、`lag`、`lead`、`first_value`、`last_value` を `OVER` で使える。`OVER` には `PARTITION BY` と `ORDER BY` を指定できる。フレームは `ROWS`、`RANGE`、`GROUPS` と `PRECEDING`、`FOLLOWING`、`UNBOUNDED`、`CURRENT ROW` を扱う。`RANGE` で `PRECEDING` や `FOLLOWING` を使う場合は、`ORDER BY` が 1 つで、その式の型が整数または浮動小数点でなければならない。`EXCLUDE`、名前付きウィンドウ、ウィンドウ関数の `DISTINCT` と `FILTER` は未対応である。ウィンドウ関数は選択リストと `QUALIFY` と `DISTINCT ON` の式で使える。

### QUALIFY

`QUALIFY` は `HAVING` の後、`ORDER BY` の前に書き、ウィンドウ関数の結果で行を絞り込む。選択リストか `QUALIFY` に少なくとも 1 つのウィンドウ関数が必要である。条件は真偽値でなければならず、NULL は偽として扱う。`HAVING` と同様に `GROUP BY` や集計関数と併用できる。選択リストのウィンドウ関数の別名を参照でき、別名は式の中でも使える。同じ名前のテーブルカラムがある場合はテーブルカラムを優先し、見つからない場合に別名を使う。`WINDOW` 節は未対応である。相関サブクエリの制限は選択リストや `HAVING` と同じである。

### DISTINCT ON

`SELECT DISTINCT ON (式, ...)` は、`ON` の式の組ごとに最初の 1 行を返す。`ORDER BY` がある場合はその順序で先頭行を選び、ない場合は先頭行は未定義である。`ON` の式には選択リストの別名と序数を使え、別名は式の中でも使え、同じ名前のテーブルカラムより優先する。`ON` の式に集計関数とウィンドウ関数を書ける。`ORDER BY` には選択リストにない式も書ける。NULL はグループの判定で互いに等しいものとして扱う。通常の `DISTINCT` とは別で、同時には書けない。出力の順序は `ORDER BY` の順になる。

### GROUP BY ALL と ORDER BY ALL

`GROUP BY ALL` は、選択リストの式のうち集計関数の外でカラムを参照するものをすべてグループキーにする。`ALL` は単独で書き、定数式と集計式はキーにしない。集計と非集計のカラムが混じった式と、カラムを参照するウィンドウ式はエラーになる。キーが 1 つもなく集計もなければ全行を返すが、`HAVING` がある場合は 1 つのグループとして集計する。`ORDER BY ALL [ASC | DESC] [NULLS FIRST | NULLS LAST]` は出力カラムを左から右へすべて並び替える。`ALL` は単独で書く。集合演算の後ろにも書け、ウィンドウの `OVER` の中には書けない。

### UNPIVOT

`UNPIVOT dataset ON カラム, ... INTO NAME 名前 VALUE 値 [ORDER BY ...] [LIMIT ...] [OFFSET ...]` は、`ON` のカラムごとに行を作り、`ON` に指定しないカラム、`NAME`、`VALUE` の順に出力する。`VALUE` が NULL の行は出力しない。`ON` のカラムの型は共通型にそろえ、共通型がなければエラーになる。`NAME` と `VALUE` が出力済みのカラム名と衝突する場合は `_1`、`_2` のように連番を付ける。`ON` はカラム名だけを扱い、式、ワイルドカード、`COLUMNS(*)`、`(a, b) AS 名前` のグループ化、複数の `VALUE` カラムは未対応である。データセットにはテーブルまたは括弧で囲んだ `SELECT` を書き、末尾に `ORDER BY`、`ORDER BY ALL`、`LIMIT`、`OFFSET` を書ける。`FROM` に続く `UNPIVOT` のテーブル節、`INCLUDE NULLS`、`WITH` を伴う `UNPIVOT`、サブクエリの中の `UNPIVOT`、`PIVOT` は未対応である。出力順序は `ORDER BY` がなければ保証しない。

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

## 注意

- 単一テーブルで JOIN・集合演算・サブクエリ・CTE を使わないクエリは、データファイルごとにバッチを処理し、スキャンした行をすべては保持しない。それ以外のクエリは、スキャン層がすべての入力バッチをメモリに載せる
- 実行器は中間結果をバッチ単位で流す。ソートとウィンドウ関数は入力を、集計はグループの状態を、`DISTINCT` と集合演算は重複判定の集合を保持する。JOIN は build 側を保持し、probe 側がスキャンと射影だけの場合はバッチごとに流す
- 結果は `QueryResult` としてすべてメモリに載せる
- `LIMIT` は、並び替えや集計、フィルタ、重複の除去がない経路ではスキャンへ押し下げる。単一テーブルのストリーミング実行では、フィルタや重複の除去があっても `LIMIT` に達した時点で残りのデータファイルを読むのをやめる。並び替え、集計、ウィンドウ関数、集合演算がある場合や、複数テーブルのクエリでは、`LIMIT` が小さくても対象のファイルを読み切る
- `UNPIVOT` は `ON` のカラムごとに元の入力を読み、`UNION ALL` で連結する
- 相関サブクエリは外側の行ごとに実行する。外側の行数が多いと遅くなる
- 集計後の結果に対して評価する式 (選択リストの集計関数の外側、`HAVING`、`QUALIFY`、`ORDER BY`) に相関サブクエリを書くことはできない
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

## DuckDB-Wasm への移行

DuckDB-Wasm で同じ問い合わせを実行する場合は、`FROM <テーブル名>` を `iceberg_scan('<テーブルの場所>')` に置き換える。Ake は `iceberg_scan` テーブル関数を実装しない。テーブルの場所は `store.snapshot()` のカタログレコードから取得する。DuckDB-Wasm の使い方は [duckdb_wasm.md](duckdb_wasm.md) を参照する。

## 参考

- [Ake SQL リファレンス](https://github.com/shiguredo/ake/blob/develop/docs/SQL.md)
- [DuckDB Timestamp Types](https://duckdb.org/docs/2.0/sql/data_types/timestamp)
- [DuckDB Timestamp Functions](https://duckdb.org/docs/2.0/sql/functions/timestamp)
