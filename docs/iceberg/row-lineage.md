# 行リネージ

Iceberg v3 では、すべての行に `_row_id` と `_last_updated_sequence_number` を持たせる。Ake は、追記では Iceberg の継承を使い、コンパクションでは値を実体カラムとして書き出す。

## 予約カラム

行リネージのカラムは、テーブルのユーザースキーマには含めない。Parquet には次の予約 field ID で書く。

| カラム | field ID |
| --- | --- |
| `_row_id` | 2147483540 |
| `_last_updated_sequence_number` | 2147483539 |

## 追記

新しく追加した行は、Parquet に行リネージのカラムを書かない。

- manifest list の `first_row_id` と manifest のエントリーから、読み取り時に `_row_id` を継承する
- `_last_updated_sequence_number` は、データファイルの manifest エントリーの sequence number から継承する
- snapshot の `first-row-id` は、コミット前の `next-row-id` にする
- `added-rows` は、新しく行 ID を割り当てた行数の上限にする

## コンパクション

コンパクションは行を移動するだけで、新しい行 ID を割り当てない。

- 出力 Parquet に `_row_id` と `_last_updated_sequence_number` を実体カラムとして書く
- 入力に行リネージのカラムがあれば、その値をそのまま引き継ぐ
- 入力にカラムがなければ、カタログの `firstRowId` と `dataSequenceNumber` から作る
- manifest entry は `ADDED` にするが、`first_row_id` を明示する
- snapshot の `added-rows` は 0 にし、`next-row-id` を進めない
- ファイルの data sequence number は新しいスナップショットの値にする。行ごとの最終更新は実体カラムが持つ

これにより、コンパクションの前後で `_row_id` と `_last_updated_sequence_number` は変わらない。

## 既存カタログとの互換性

カタログの各データファイルには、`firstRowId` と `dataSequenceNumber` が必要である。これらを持たない古いカタログは、行リネージを正しく復元できないため、コンパクションの対象にしない。既存のカタログを移行する処理は持たない。

## E2E で確認する値

3 行を追記してからコンパクションした場合、次の値を確認する。

- `next-row-id` は 3 のまま
- snapshot の `first-row-id` は 3
- snapshot の `added-rows` は 0
- コンパクション後の行数と値は、コンパクション前と同じ
