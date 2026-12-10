# メタデータとスキーマ

## スナップショットの構成

- 1 つのスナップショットは、1 つの manifest list と 1 つの manifest を持つ
- manifest と manifest list の Avro スキーマは仕様で固定されているため、`avro/` 配下の `.avsc` ファイルに置く
- Rust からは `include_str!` で Avro スキーマを読み込む

## JSON の生成

次の JSON はテーブルごとに内容が変わるため、実行時に組み立てる。

- metadata.json
- テーブルスキーマ
- partition spec
- name mapping
- Parquet Footer

JSON の生成には nojson を使う。仕様で固定された Avro スキーマだけを `.avsc` ファイルとして持つ。
