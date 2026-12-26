# 時刻の精度

## 現在の扱い

Ake が扱う時刻はマイクロ秒精度である。

- JSON テーブルの `timestampRfc3339` は、RFC 3339 の小数部をマイクロ秒まで解釈する。7 桁目以降は切り捨てる
- `timestampUnixSeconds` と `timestampUnixMilliseconds` も、内部ではマイクロ秒に変換する
- Parquet には `TIMESTAMP` をマイクロ秒単位で書く
- Iceberg のスキーマでは `timestamptz` として公開する
- パーティションの開始時刻、リテンションの期限、スナップショットの時刻はミリ秒で扱う

## SQL と JS の型名

Ake のスカラー API の `timestamp` は、UTC の 1970-01-01T00:00:00 からのマイクロ秒を `bigint` で表す。Parquet では `TIMESTAMP(MICROS, isAdjustedToUTC=true)`、Iceberg では `timestamptz` になる。Ake SQL では `TIMESTAMPTZ` として読む。

SQL の `TIMESTAMP` はタイムゾーンを持たない日時であり、Ake の保存形式にはまだ対応していない。Iceberg の `timestamp` と Parquet の `isAdjustedToUTC=false` のタイムスタンプも未対応である。

## ブラウザでナノ秒を扱わない理由

ブラウザの時計からナノ秒精度の現在時刻を得ることはできない。

- `Date.now()` はミリ秒精度である
- `performance.now()` は高分解能だが、壁時計ではなく、分解能も実装依存である。Spectre 対策として粗くされることがある
- `BigInt` はナノ秒の値を保持できるが、時計の精度は上がらない

Chrome 144 では Temporal が利用できる。Temporal の `Temporal.Instant` はナノ秒精度の値を表現でき、`Temporal.Instant.from()` は外部から渡された 9 桁の小数部を保持する。しかし、`Temporal.Now.instant()` は Spectre 対策のためミリ秒またはマイクロ秒に丸められる。[Chrome の公式ガイド](https://developer.chrome.com/docs/modern-web-guidance/guides/js/sort-high-precision-timestamps) にも、ブラウザでは `Temporal.Now.instant()` の分解能が制限されると明記されている。

つまり、Temporal で実現できるのはナノ秒の表現、解析、演算であり、ブラウザ時計によるナノ秒の計測ではない。

## 判断

Ake は `timestamp_ns` と `timestamptz_ns` を現時点では実装しない。

理由は次のとおりである。

- ブラウザで発生するイベントの現在時刻に、ナノ秒の情報源がない
- ナノ秒を名乗っても、実際にはミリ秒またはマイクロ秒の値を 9 桁に埋めるだけになり、精度を誤解させる
- 現在の主な用途であるブラウザのログとイベントでは、マイクロ秒で十分である
- パーティションとリテンションはミリ秒単位であり、ナノ秒にしても保持の判定は変わらない

## 再検討する条件

次の条件が揃った場合にだけ、ナノ秒のデータ型を追加する。

- サーバやネイティブクロックが記録したナノ秒のタイムスタンプを、Ake に取り込む必要がある
- その値を 7 桁目以降も含めて保存し、DuckDB などの読み手に渡す必要がある

実装する場合は、ブラウザ時計の精度向上としては扱わない。JSON の入力では RFC 3339 の 9 桁の小数部を切り捨てずに `BigInt` で扱い、Parquet には `TIMESTAMP(NANOS)`、Iceberg には `timestamp_ns` または `timestamptz_ns` を書く。`Temporal.Instant.from()` は外部から渡された文字列の解析にだけ使い、`Temporal.Now.instant()` をナノ秒の現在時刻の取得には使わない。

## 参考

- [Chrome 144 の Temporal API](https://developer.chrome.com/blog/new-in-chrome-144)
- [Sort high-precision timestamps with Temporal.Instant](https://developer.chrome.com/docs/modern-web-guidance/guides/js/sort-high-precision-timestamps)
- [Temporal proposal](https://tc39.es/proposal-temporal/)
