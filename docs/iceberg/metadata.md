# メタデータとスキーマ

## スナップショットの構成

- 1 つのスナップショットは、1 つの manifest list を持つ
- 通常は metadata.json の `snapshots` と `snapshot-log` に最新版だけを書く
- 内部テストで過去の版を保持する場合、`snapshots` には保持するすべての版を含める。[リテンション](../RETENTION.md) で第 2 版が失効し、第 1 版、第 3 版、第 4 版が残った場合、`snapshot-log` には欠番より後の第 3 版と第 4 版だけを書く
- 追記だけのスナップショットは、追加したファイルだけを新しい manifest に書き、manifest list には前の版までのデータ用 manifest も並べる
- partition spec の履歴があるテーブルでは、データ manifest も削除 manifest も spec ごとに分ける。詳しくは [パーティションの変更](partition_evolution.md) を参照する
- ファイルを置き換える・削除するスナップショットは、データ用 manifest をすべてのファイルで書き直し、manifest list もその 1 つだけにする
- Deletion Vectors がある場合は、削除ベクターを参照するデータファイルの spec ごとに削除用の manifest を持つ。削除ベクターがない spec には削除用の manifest を作らない。削除用 manifest は毎回すべての削除ベクターで書き直す
- manifest と manifest list の Avro スキーマは仕様で固定されているため、`.avsc` ファイルとして持つ

## field ID と schema ID

- field ID はテーブル内でカラムを識別する正の整数である。Parquet のスキーマ、manifest のカラム統計、partition spec の `source-id` には同じカラムの ID を使う
- `last-column-id` はパーティション用のカラム `_ake_partition_start` を含む最大の field ID である。カラムの追加時は [スキーマ進化と既定値](schema_evolution.md) の規則に従って新しい ID を割り当てる
- schema ID は、スキーマの内容から作る。同じスキーマからは同じ ID になり、カラムを追加すると変わる
- `schemas` には、保持しているスナップショットが使ったスキーマも含める。各スナップショットの `schema-id` は、そのスナップショットが使ったスキーマを指す
- manifest のメタデータの `schema-id` は、その manifest を書いたスキーマの ID にする

## Sort order

Ake は並び順を指定しない。metadata.json には Iceberg v3 の既定である `order-id` が 0 で `fields` が空の sort order を 1 つ書き、`default-sort-order-id` を 0 にする。カラムを指定した sort order はまだ書かない。

## パーティション

- 値 transform のソースのカラムは NULL を許容してよい。NULL には transform を適用できないため、NULL の行は transform の結果のパーティションではなく、`tables/<テーブル名>/p/null/` の 1 つのパーティションへ入る
- void transform はすべての行を 1 つのパーティションへ送るため、NULL の行だけを分けない
- 値 transform の `partition` フィールドは、NULL のパーティションを表せるように `["null", <型>]` の union にする (`default` は null)。時間 transform のフィールドは NULL にならないため union にしない
- manifest の `partition` の値は、NULL のパーティションでは null、それ以外は transform の結果の型の値になる
- manifest list の `contains_null` は、manifest に NULL のパーティションが 1 つでもあれば真にする (void transform のパーティションは常に NULL である)
- manifest list の `lower_bound` と `upper_bound` は、NULL でないパーティションの値だけで求める。NULL でないパーティションが 1 つも無ければ、両方を null にする

## JSON の生成

次の JSON はテーブルごとに内容が変わるため、実行時に組み立てる。

- metadata.json
- テーブルスキーマ
- partition spec
- name mapping

JSON の生成には nojson を使う。仕様で固定された Avro スキーマだけを `.avsc` ファイルとして持つ。
