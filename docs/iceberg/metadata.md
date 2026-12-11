# メタデータとスキーマ

## スナップショットの構成

- 1 つのスナップショットは、1 つの manifest list を持つ
- 追記だけのスナップショットは、追加したファイルだけを新しい manifest に書き、manifest list には前の版までのデータ用 manifest も並べる
- ファイルを置き換える・削除するスナップショットは、データ用 manifest をすべてのファイルで書き直し、manifest list もその 1 つだけにする
- Deletion Vectors がある場合は、削除用の manifest も 1 つ持つ。削除用 manifest は毎回すべての削除ベクターで書き直す
- manifest と manifest list の Avro スキーマは仕様で固定されているため、`avro/` 配下の `.avsc` ファイルに置く
- Rust からは `include_str!` で Avro スキーマを読み込む


## field ID と schema ID

- ユーザーのカラムの field ID は、カラムの位置に 1 を足した値である
- パーティション用のカラムの field ID は 1000000 に固定する。カラムを追加しても変わらない
- schema ID は、スキーマの内容から作る。同じスキーマからは同じ ID になり、カラムを追加すると変わる
- `schemas` には、保持しているスナップショットが使ったスキーマも含める。各スナップショットの `schema-id` は、そのスナップショットが使ったスキーマを指す
- manifest のメタデータの `schema-id` は、その manifest を書いたスキーマの ID にする

## Sort order

Ake は並び順を指定しない。metadata.json には Iceberg v3 の既定である `order-id` が 0 で `fields` が空の sort order を 1 つ書き、`default-sort-order-id` を 0 にする。カラムを指定した sort order はまだ書かない。

## JSON の生成

次の JSON はテーブルごとに内容が変わるため、実行時に組み立てる。

- metadata.json
- テーブルスキーマ
- partition spec
- name mapping
- Parquet Footer

JSON の生成には nojson を使う。仕様で固定された Avro スキーマだけを `.avsc` ファイルとして持つ。
