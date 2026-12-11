# Variant の shredding

## 現在の状態

Ake は VARIANT を、`metadata` と `value` の 2 つのバイナリカラムを持つグループとして書く。Shredding は行わない。

- `src/parquet/format.rs` は、VARIANT のグループに `metadata` と `value` だけを書く
- `src/parquet/reader.rs` は、`typed_value` を持つ Shredding された VARIANT を `unsupported` で拒否する
- JSON テーブルの型付きカラムは、payload から取り出した値を別のカラムに書く。これはテーブル単位の切り出しであり、Parquet の VARIANT の Shredding とは別である

## 仕様

根拠: Apache Parquet Format の `VariantShredding.md`。

- `value` の隣に、任意で `typed_value` を置く
- `value` と `typed_value` は、どちらか一方だけが非 NULL になる。ただし、オブジェクトを部分的に Shredding した場合は両方が非 NULL になる
- オブジェクトのフィールドは、`required` のグループとして `typed_value` の下に置き、それぞれが `value` と `typed_value` を持つ
- 配列は 3 レベルの LIST にし、`element` の下に `value` と `typed_value` を置く
- プリミティブは、Variant の型に対応する Parquet の型で書く
- 読み手は、`value` と `typed_value` から元の Variant を組み立てる。オブジェクトの Shredding では、`value` にあるキーと `typed_value` にあるキーは重複してはならない
- `typed_value` の統計は、対応する `value` がすべて NULL のときにデータのスキップに使える

## 実装の方針

### 対象とする範囲

- 最初は、JSON テーブルの payload のうち、トップレベルのオブジェクトのフィールドをプリミティブとして Shredding する
- Shredding するパスは、JSON テーブルのスキーマで指定する。型付きカラムとしてすでに取り出しているキーを対象にする
- 配列、ネストしたオブジェクト、型が一致しない値は、`value` に Variant として書く
- 同じテーブルのファイルは、同じ Shredding の定義を持つ。定義を変える場合は、カラムの追加と同じく既存ファイルの書き直しを伴う

### 変更する箇所

1. `src/parquet/column.rs` の `VariantValue` に、Shredding したフィールドの値を持たせる
2. `src/parquet/format.rs` の `write_variant_schema` を、Shredding の定義に合わせて `typed_value` のグループを書くようにする
3. `src/parquet/encoder.rs` で、`typed_value` のカラムを書く
4. `src/parquet/reader.rs` で、Shredding されたグループを読み、`value` と `typed_value` から Variant を組み立てる
5. `src/parquet/statistics.rs` で、`typed_value` の統計を manifest に載せる
6. `src/iceberg/schema.rs` の VARIANT のスキーマは変えない。Parquet のスキーマだけが変わる
7. `js/src/json.ts` の `jsonTable()` に、Shredding するパスの指定を足す
8. E2E で、DuckDB と `read()` の両方から、Shredding した値と `value` に残した値が読めることを確かめる

### 制限

- `read()` は、`value` と `typed_value` を組み立ててから行を返す。Shredding したカラムだけを読む最適化は、必要になってから行う
- DuckDB が Shredding された VARIANT を読めるかは、E2E で確かめる。読めない場合は、Ake の `read()` だけで対応し、DuckDB へは Shredding しないファイルを渡す手段を用意する

## 実装の順序

1. 仕様のテストデータ（`VariantShredding.md` の表）を Rust のテストに写す
2. 読み取り側の再構築を実装し、手で組み立てた Shredding のファイルで確かめる
3. 書き出し側の `typed_value` を実装する
4. JSON テーブルの API と Iceberg の統計を接続する
5. E2E と文書を更新する
