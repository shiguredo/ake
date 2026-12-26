# DuckDB-Wasm の Iceberg 拡張を利用する

Ake に保存したデータを DuckDB-Wasm の Iceberg 拡張で読む方法を説明する。

以下は平文の例である。暗号化した Parquet をそのまま渡すときは、DuckDB に `PRAGMA add_parquet_key` で鍵を登録し、`iceberg_scan` に `encryption_config = {footer_key: '登録名'}` を渡す。鍵の値を SQL に直接埋め込まない。`count(*)` は鍵がなくても行数を返せる場合があるため、復号の確認にはカラムの値を使う。DuckDB v2.0.1 で `opfs://` を読む場合は、`LOAD iceberg` の後に `SET iceberg_enable_manifest_cache = false` を実行する。

保存したデータは、Iceberg のテーブルとして DuckDB-Wasm で読めます。Iceberg のメタデータと manifest はバッファとして、Parquet のデータファイルはファイルとして登録し、Iceberg の拡張で問い合わせます。

```typescript
import { DuckDBDataProtocol } from "@duckdb/duckdb-wasm";

// database は初期化済みの AsyncDuckDB
const snapshot = await store.snapshot();
try {
  const record = snapshot.records.get("rtc_stats");
  if (record === undefined) {
    throw new Error("catalog record is missing");
  }

  // メタデータと manifest はバッファとして、データファイルはファイルとして登録する
  await database.registerFileBuffer(record.metadataPath, new Uint8Array(record.metadataBytes));
  await database.registerFileBuffer(
    record.manifestListPath,
    new Uint8Array(record.manifestListBytes),
  );
  // 追記や spec の変更で分かれた manifest と削除 manifest をすべて登録する
  const manifests = record.manifestBytesByPath ?? { [record.manifestPath]: record.manifestBytes };
  for (const [path, bytes] of Object.entries(manifests)) {
    await database.registerFileBuffer(path, new Uint8Array(bytes));
  }

  // カタログのデータファイルとセグメントは、相対パスで対応付ける。並び順は保証されない
  const segments = new Map(
    snapshot.segments
      .filter((segment) => segment.table === "rtc_stats")
      .map((segment) => [segment.path, segment]),
  );
  for (const dataFile of record.dataFiles) {
    const segment = segments.get(dataFile.relativePath);
    if (segment === undefined) {
      throw new Error(`data file is missing: path=${dataFile.relativePath}`);
    }
    const file = await snapshot.getFile(segment);
    await database.registerFileHandle(
      dataFile.path,
      file,
      DuckDBDataProtocol.BROWSER_FILEREADER,
      true,
    );
  }

  // 削除ベクターがある場合は、Puffin も登録する
  for (const deleteFile of record.deleteFiles ?? []) {
    const file = await snapshot.getDeleteFile(deleteFile);
    await database.registerFileHandle(
      deleteFile.puffinPath,
      file,
      DuckDBDataProtocol.BROWSER_FILEREADER,
      true,
    );
  }

  // version-hint.text は、指す先の metadata を登録した後に最後に登録する
  await database.registerFileBuffer(
    record.versionHintPath,
    new TextEncoder().encode(record.versionHint),
  );

  const connection = await database.connect();
  try {
    await connection.query("LOAD iceberg");
    const result = await connection.query(
      `SELECT kind, count(*) AS rows
       FROM iceberg_scan('${record.tablePath}')
       GROUP BY kind`,
    );
    console.log(result.toArray());
  } finally {
    await connection.close();
  }
} finally {
  await snapshot.close();
}
```

`version-hint.text` は Iceberg の仕様ではなく、HadoopCatalog の慣習を DuckDB がカタログなしの読み取りで受け入れているものである。Ake はカタログに繋げない読み手のために、このファイルをカタログレコードに含める。中身は版番号だけで、改行を含めない。DuckDB は内容をトリムせずに使うためである。

hint を登録しておけば、`iceberg_scan()` に `version` を指定しなくても最新版を読める。

Iceberg のメタデータにはテーブルのスキーマが含まれるため、データファイルごとのスキーマの違いは意識しません。

スナップショットは取得した時点の一覧です。コンパクションやリテンションの後は、最新の一覧を取り直してください。
