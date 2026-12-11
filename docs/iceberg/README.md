# Ake の Iceberg 実装方針

Ake はブラウザで動作する Apache Iceberg v3 のストアである。このディレクトリには、Ake が Iceberg の仕様をどこまで実装し、どのような判断で制限を設けているかを記録する。

Iceberg の仕様そのものは [Apache Iceberg Table Spec](https://iceberg.apache.org/spec/) を参照する。ここには、Ake に固有の実装方針と、ブラウザ環境に起因する制約だけを書く。

## 構成

- [メタデータとスキーマ](metadata.md)
- [行リネージ](row-lineage.md)
- [Deletion Vectors](deletion-vectors.md)
- [スキーマ進化と既定値](schema-evolution.md)
- [時刻の精度](timestamps.md)
- [Variant の shredding](variant-shredding.md)

## 基本方針

- Iceberg の `format-version` は 3 だけを書く。v2 以前のテーブルは読まない
- データファイルは Parquet だけを使う
- 行の更新は行わない。削除は Iceberg v3 の Deletion Vectors で行う。追記、削除、期限切れパーティションのドロップ、コンパクションによるファイルの置き換えを行う
