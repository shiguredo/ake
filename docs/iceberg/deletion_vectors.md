# Deletion Vectors

Ake は Iceberg v3 の位置削除 (position delete) を、Puffin の Deletion Vectors で実装する。データファイルの行は書き換えず、削除する行の位置を別のファイルに記録する。読み取り時は、データファイルと Deletion Vectors を突き合わせて削除済みの行を除く。

## 保存する場所

Deletion Vectors の本体は OPFS に置く。パスは次の形になる。

```text
tables/<table>/metadata/dv-<version>-<uuid>.puffin
```

IndexedDB のカタログには、Puffin のパスとサイズ、参照するデータファイル、Puffin 内の Blob のオフセットと長さ、削除する行数を保存する。削除する行の位置はカタログに持たず、必要になったときに Puffin の Blob から読む。同じ情報を二重に保存しないためである。カタログのレコードは、データファイルと同じくスナップショットごとに保持する。

## Puffin の内容

Puffin の Footer には、`deletion-vector-v1` の Blob を 1 つ以上書く。Blob は次の順に並ぶ。

1. ベクターの長さ (Magic を含む、4 バイトのビッグエンディアン)
2. Deletion Vectors の Magic (`D1 D3 39 64`)
3. Roaring bitmap (64 bit の portable format)
4. Magic と Roaring bitmap の CRC-32 (4 バイトのビッグエンディアン)

64 bit の Roaring bitmap は、上位 32 bit のキーごとに 32 bit の Roaring bitmap を持つ。Ake は run container を使わず、値が 4096 個以下なら配列コンテナ、それより多ければビットセットコンテナを使う。

読み取り時は、長さ、Magic、CRC-32 を検証する。削除位置の唯一の保存先が Puffin であるため、壊れたビットマップを受け入れると、削除していない行を読み取りから除外してしまう。検証に失敗した削除ベクターは、削除位置として使わない。

## 削除 manifest

Deletion Vectors は Iceberg の削除 manifest に次のように記録する。

- `content` は `1` (position deletes)
- `file_format` は `puffin`
- `referenced_data_file` (field 143) に参照するデータファイルのパス
- `content_offset` (field 144) と `content_size_in_bytes` (field 145) に Puffin 内の Blob の位置
- `record_count` に削除する行数

manifest list にはデータ manifest と削除 manifest を別のエントリーとして並べる。削除 manifest のエントリーは `content` を `1` にする。

## 削除

`Store.deleteWhere(table, predicate)` は、現在のカタログが参照するデータファイルを読み、述語に一致する行の位置を集める。すでに Deletion Vectors があるデータファイルは、既存の位置と新しい位置を合わせて 1 つのベクターにする。新しい Puffin を書き出した後、削除 manifest を含む新しいスナップショットを公開する。

述語に渡す行は、ユーザーが定義したカラムだけを持つ。スカラーカラムのテーブルでは `Schema` のカラム、JSON テーブルでは型付きのカラムであり、VARIANT の payload は渡さない。`int64` は `bigint`、`timestamp` はマイクロ秒の `bigint` として渡す。

## 読み取り

`Store.read(table)` は、カタログが参照するデータファイルを読み、Deletion Vectors の位置の行を除いて返す。`snapshot()` の `getFile()` は Parquet をそのまま返すため、Deletion Vectors を適用したい場合は `read()` を使う。DuckDB-Wasm の Iceberg 拡張のように削除 manifest を解釈する読み取り経路は、`getFile()` が返す Parquet をそのまま読んでも削除を適用できる。

`read()` はスカラーカラムのテーブルと JSON テーブルの両方を対象にする。JSON テーブルでは payload をそのまま返し、`where` は受け付けない。

## コンパクション

Deletion Vectors があるテーブルもコンパクションできる。エンジンは、まとめた入力を連番の昇順に連結して 1 つの出力を作る。Ake は入力の行位置に、それより前の入力の行数を足して、出力の行位置を求める。

- 置き換えた入力の Deletion Vectors は、出力の行位置を持つ新しい Puffin に作り直す
- 置き換えていないデータファイルの Deletion Vectors は、そのまま引き継ぐ
- 出力の行数と入力の行数の合計が一致しない場合は、削除位置を推測せずにコンパクションを失敗させる
- 古い Puffin は、参照するスナップショットがなくなった後に GC で回収する

## リテンションと GC

カタログのすべての保持バージョンと現在のバージョンが参照する Puffin は残す。バージョンが期限切れになるか、コンパクションで置き換えられて参照されなくなった Puffin は、削除待ちとして記録する。

削除待ちのファイルは、読み取り中のスナップショットがないときに OPFS から削除する。削除に失敗したファイルは、次の保守で再試行する。ストアを開くときの孤立ファイルの回収も、Puffin を対象にする。削除 manifest のバイト列は IndexedDB に保存するため、OPFS の回収対象にはならない。

## 制限

- データファイル 1 つあたり 100 万行、128 MiB を超える場合は、削除と `read()` の対象にできない
- 削除は行の位置で記録するため、削除した行を更新したり、別の行として追加し直したりしない
- JSON テーブルの削除は型付きのカラムだけを述語に使う。payload の VARIANT は述語に渡さない
- Deletion Vectors を持たない既存の Iceberg テーブルとの互換性は考慮しない
