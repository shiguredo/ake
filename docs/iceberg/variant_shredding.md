# Variant の Shredding

Ake は VARIANT を、`metadata` と `value` の 2 つのバイナリカラムを持つグループとして書く。Shredding は、JSON テーブルのスキーマで `shredded` に指定したトップレベルのスカラーにだけ行う。指定しなければ Shredding しない。

- Shredding するキーは、`openJsonTable()` の `shredded` で指定する
- JSON テーブルの型付きカラムは、payload から取り出した値を別のカラムに書く。これはテーブル単位の切り出しであり、Parquet の VARIANT の Shredding とは別である
- Shredding しないファイルは、`metadata` と `value` だけで読み書きできる

## 仕様

根拠: Apache Parquet Format の Variant Shredding の仕様。

- `value` の隣に、任意で `typed_value` を置く
- `value` と `typed_value` は、どちらか一方だけが非 NULL になる。ただし、オブジェクトを部分的に Shredding した場合は両方が非 NULL になる
- オブジェクトのフィールドは、`required` のグループとして `typed_value` の下に置き、それぞれが `value` と `typed_value` を持つ
- 配列は 3 レベルの LIST にし、`element` の下に `value` と `typed_value` を置く
- プリミティブは、Variant の型に対応する Parquet の型で書く
- 読み手は、`value` と `typed_value` から元の Variant を組み立てる。オブジェクトの Shredding では、`value` にあるキーと `typed_value` にあるキーは重複してはならない
- `typed_value` の統計は、対応する `value` がすべて NULL のときにデータのスキップに使える

## Parquet の形

オブジェクトのトップレベルのフィールドを Shredding した VARIANT のグループは、次の形になる。

```text
optional group event (VARIANT(1)) {
  required binary metadata;
  optional binary value;                # Shredding したフィールド以外を持つオブジェクト
  optional group typed_value {          # 値がオブジェクトではない行では NULL
    required group event_type {         # Shredding したフィールド
      optional binary value;
      optional binary typed_value (STRING);
    }
    required group event_ts {
      optional binary value;
      optional int64 typed_value;
    }
  }
}
```

- フィールドのグループは `required` である。フィールドが存在しない場合は、中の `value` と `typed_value` をどちらも NULL にする
- `value` と、フィールドの `value` は、Variant Binary Encoding のバイト列を書く。キーの辞書は `metadata` と共通である
- Definition Level の最大値は、NULL を許容する親の数で決まる。グループが必須の場合、`metadata` は 0、`value` は 1、`typed_value` の下の葉は 2 である

### 対象と型の対応

JSON テーブルで型付きのカラムとして宣言したキーのうち、`shredded` に並べたものを Shredding する。

| Variant の値の型 | データ型 | Parquet の物理型 | Parquet の論理型 |
| --- | --- | --- | --- |
| boolean | `boolean` | BOOLEAN | なし |
| integer | `int64` | INT64 | なし |
| double | `float64` | DOUBLE | なし |
| string | `string` | BYTE_ARRAY | STRING |

整数は、Variant の符号付き 64 bit の整数をそのまま書く。値の幅 (int8 から int64) は同じ型として扱う。

### 値の書き分け

仕様の "Objects" の表に合わせて、次のように書く。

| 値 | トップレベルの `value` | フィールドの `value` | フィールドの `typed_value` |
| --- | --- | --- | --- |
| Shredding したフィールドだけを持つオブジェクト | NULL | NULL | 値 |
| Shredding しないフィールドも持つオブジェクト | Shredding したフィールドを除いたオブジェクト | フィールドによる | フィールドによる |
| フィールドがない | 残りのフィールド | NULL | NULL |
| フィールドの値が `null` | 残りのフィールド | Variant の null (`00`) | NULL |
| フィールドの型が `typed_value` の型と違う | 残りのフィールド | Variant として書いた値 | NULL |
| オブジェクトではない値 | 全体 | 書かない | 書かない (グループを NULL) |
| グループが NULL | NULL | NULL | NULL |

オブジェクトのフィールドをすべて Shredding した行では、トップレベルの `value` が NULL になる。空のオブジェクト (`{}`) も、すべてのフィールドがないオブジェクトとして `typed_value` に書く。

型が一致しない値、配列、入れ子のオブジェクトは、`value` に Variant として残す。仕様は、Shredding したフィールドを `value` に残すことを禁じているためである。

### 読み取り

`read()` は、`value` と `typed_value` から元の Variant を組み立ててから行を返す。組み立てた値は、スキーマの Shredding の定義に従ってエンコードし直す。そのため、コンパクションで書き直しても同じ形のファイルになる。

### 統計

Shredding した `typed_value` の葉は、対応する Parquet の型のカラムであるため、値の順序で Min / Max を求めて Column Chunk の統計に書く。

Iceberg の manifest の統計には載せない。Iceberg の統計はカラムの field ID ごとであり、Shredding したフィールドは Iceberg のスキーマのカラムではないためである。

### カタログへの記録と照合

同じテーブルの Shredding の定義は変更できない。`openJsonTable()` は、再起動後も、カタログに記録した定義、または初回の公開前に残った未公開セグメントの Footer に記録された定義と、キー、型、並びを照合し、異なる指定を `SchemaMismatchError` で拒否する。エンジンはコンパクションでも入力ファイルの定義を照合し、一致しなければ元のファイルを残して書き直しを中断する。

`metadata.json` の `properties` にある `ake.shredded-columns-v2` の値は、キーと型の組を `shredded` の順に並べた JSON 配列の文字列である。たとえば `[{"key":"a,b","type":"int64"}]` は、キーが `a,b` のフィールド 1 つを表す。Shredding しないテーブルには記録しない。

旧形式の `ake.shredded-columns` には、キーをカンマで連結した文字列だけがある。この形式では同じ順序で連結した結果を照合する。型の変更や、`["a,b"]` と `["a", "b"]` の違いは判別できない。旧形式のテーブルを開いて追記、行の削除、コンパクション、スキーマの書き換えを公開すると、登録した構成を新形式で記録する。期限切れ処理や暗号鍵の移行では、元の形式を引き継ぐ。

### 制約

- 配列と、オブジェクトの入れ子の Shredding は行わない
- 時刻は Shredding しない。Ake は時刻を Variant の値として持たず、JSON の文字列や数値をそのまま Variant に入れる。仕様の `typed_value` は時刻を表す整数であり、Variant の値をそのまま切り出せない。Variant Encoding の仕様にある timestamp のプリミティブ型は、Ake の Variant の実装がまだ扱わない
- Shredding したカラムだけを読む最適化は行わない

### DuckDB

DuckDB は、Shredding された VARIANT を読める。DuckDB-Wasm 1.33.1-dev57.0 で、`typed_value` に書いたフィールドと `value` に残したフィールドのどちらも、元の値として読めることを確かめている。

読めない DuckDB を使う場合は、Ake の `read()` だけを使う。Ake は Shredding しないファイルも書けるため、必要なら `shredded` を指定せずにテーブルを作る。
