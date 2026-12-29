# Ake の API リファレンス

Ake は、ブラウザでアプリのデータを追記し、Parquet として永続化し、DuckDB で分析するためのストアである。公開 API は 2 つのエントリポイントに分かれる。

- 高レベル `@shiguredo/ake`: 通常の利用者向け。テーブルの追記、削除、読み取りに Iceberg の構造や内部のパスは必要ない
- 低レベル `@shiguredo/ake/api`: ストアを開かない Parquet の読み取りと、Iceberg のメタデータの組み立て・書き出し。Iceberg の可視性を壊し得る操作は公開しない

## 高レベル `@shiguredo/ake`

追加した行は、既定ではおよそ 5 秒ごとに自動で保存され、Iceberg のスナップショットとして公開される。カタログ、データファイル、削除した行の位置は Ake が管理する。

通常の読み取りや削除では、Iceberg のメタデータを直接扱う必要はない。次の例では、追加した行をすぐに保存し、最新のスナップショットの版とファイル数を確認する。

```typescript
import { Store } from "@shiguredo/ake";

const store = await Store.open({ directory: "ake" });

const stats = await store.openTable("rtc_stats", {
  timestamp_ms: "float64",
  kind: "string",
});

stats.append({ timestamp_ms: Date.now(), kind: "audio" });
await store.commit();

await store.withSnapshot(async (snapshot) => {
  const record = snapshot.records.get("rtc_stats");
  console.log(record?.version, record?.dataFiles.length);
});
await store.close();
```

### `Store.open(options)`

**リテンションとコンパクションは既定で自動実行される。** 必須の設定は保存先のディレクトリ名だけである。

引数の型: `StoreOptions`

| 設定 | 型 | 既定値 |
| --- | --- | --- |
| `directory` | `string` | なし (必須)。OPFS 直下のディレクトリ名 |
| [`encryption`](#parquet-の暗号化) | `Uint8Array` | 指定なし (平文)。指定する場合は 32 バイトのデータ鍵 |
| [`retention`](#リテンション) | `RetentionOptions` | 保持期間は 30 日、容量の上限は指定なし |
| [`compaction`](#コンパクション) | `CompactionOptions` | 12 個以上で自動実行、目標サイズは 64 MiB |
| [`unsupportedOptions`](#unsupportedoptions-サポート対象外) | `UnsupportedOptions` | 指定なし |

ストア全体の設定は保存されないため、開くたびに指定する。同じディレクトリを開くタブは 1 つのエンジンを共有するため、内部設定も含めて同じ設定を使う。保持期間の省略と 30 日の明示は上限の扱いが異なるため、同時に使えない。ストア全体の設定を変えるときは、すべてのタブでストアを閉じてから開き直す。

アプリの更新後、別の版のワーカーがストアを開いている間は、新しい版から同じストアを開けない。古いタブをすべて閉じるか更新し、排他が解放されてから開き直す。

### Parquet の暗号化

試験的な機能である。`encryption` を指定すると、Ake は Web Crypto API を使い、Parquet の全カラムと Footer を同じ鍵で暗号化して OPFS に保存する。形式は Parquet Modular Encryption の `AES_GCM_V1` (暗号化した Footer、識別子 `PARE`) である。Iceberg のメタデータを含むテーブル全体の暗号化ではない。

ファイルの形式、守る範囲と守らない範囲、追加認証データの構成は [暗号化仕様](ENCRYPTION.md) にまとめている。

**鍵を失うと Ake では復旧できない。** アプリケーションで安全な乱数から 32 バイトの鍵を作り、次回も同じ鍵を取得できるようにしてからデータを書き込む。ストアを開くたびに乱数を生成してはならない。パスワードの文字列をそのまま鍵に使わず、鍵をログや平文のストレージに残さない。

```typescript
import { Store } from "@shiguredo/ake";

// アプリケーションで保管先から取り出した鍵を渡す。呼び出し後はこの配列を使わない。
async function openEvents(key: Uint8Array) {
  try {
    return await Store.open({ directory: "events", encryption: key });
  } finally {
    key.fill(0);
  }
}
```

Ake は鍵を取り出せない `CryptoKey` に変換し、保存先には鍵そのものではなく、鍵を照合するための暗号化した検証値を記録する。再度開くときや別のタブで開くときに鍵を省略した場合、違う鍵を指定した場合、検証値が壊れている場合は、ストアを開けない。既存の平文の Parquet に `Store.open()` で暗号化を後付けすることはできない。Parquet が 1 つも無い空のストアだけは、鍵つきで開くと暗号化したストアになる。

- `read()`、`readStream()`、`deleteWhere()` は自動で復号する。コンパクションやスキーマ変更で書き直した Parquet も暗号化される
- テーブル名、スキーマ、パーティション値、ファイルのパスとサイズ、行数、削除ベクターは平文で残る。機密情報を名前や `identity` のパーティション値に使わない。同じオリジンで動くコードが復号後のデータを読むことは防げない
- 平文のカタログと manifest にカラムの統計や行グループの開始位置を記録しない。`where` の結果は変わらないが、統計によるファイルの読み飛ばしはできなくなる
- 鍵の省略、鍵の不一致、検証値の破損、平文の `.parquet` があるストアへの後付けは `StoreEncryptionError` で失敗する。認証付き暗号では鍵の不一致と暗号文の破損を区別できないため、どちらも同じエラーになる。
- 書き込みは、エンジンがローグループを書き出すたびにページを暗号化して OPFS へ渡す。セグメント全体も、変換済みのセグメント全体もメモリに保持しない
- 復号は 1 ファイル単位で行う。`readStream()` でも 1 ファイルを復号するメモリが必要になる。[メモリ使用量の計測](BENCHMARK.md#parquet-の暗号化と復号) を参照する

[Ake で暗号化のサンプル](../js/examples/README.md#ake-で暗号化のサンプル) では、WebAuthn の PRF 拡張を使って鍵を取得する。元のパスキーを使えるうちに、別のパスキーでデータ鍵を暗号化して復旧に備える。パスキーだけでは、ブラウザから消えたデータや登録情報は復元できない。

#### 平文からの移行と鍵の更新

`Store.copyEncrypted(source, destination)` は全テーブルの公開済みの最新版を、暗号化して別のストアに複製する。戻り値は `Promise<void>` である。**元のストアは成功時も失敗時も削除しない。** 移行元が平文なら、移行後も元の平文が残る。

1. 新しい鍵を保管し、移行先のコピーを保存できるだけの空き容量を確保する。移行先には未使用のディレクトリ名を選ぶ。空のディレクトリや既存のカタログも再利用できない
2. すべてのタブで書き込みを止め、スナップショットを閉じる。各ストアで `await store.commit()` が成功したことを確認し、`await store.close()` を呼ぶ。移行中はどのタブでもストアを開かない
3. 次のどちらかを実行する。`source.encryption` は暗号化済みの場合だけ指定する。`destination.encryption` は必須である

```typescript
// 平文からの移行。newKey は保管済みの新しい鍵。
await Store.copyEncrypted({ directory: "logs" }, { directory: "logs_v2", encryption: newKey });
```

```typescript
// 鍵の更新。現在の鍵と、別に保管した次の鍵が必要。
await Store.copyEncrypted(
  { directory: "logs_v2", encryption: currentKey },
  { directory: "logs_v3", encryption: nextKey },
);
```

移行先にはテーブルのスキーマ、パーティションの履歴、行 ID、削除位置、テーブルごとの保持期間を引き継ぐ。過去のスナップショットと未公開の変更は複製しない。ストア全体の保持期間とコンパクション設定は、移行先を開くときに改めて指定する。

成功後は、新しい鍵で移行先を開き、`read()` でデータを確認してから、すべてのタブで保存先と鍵を切り替える。切り替えは自動ではない。移行元を使わなくなったら、必要に応じて `Store.destroy()` で削除する。古い鍵を破棄する前に、復旧に必要なコピーが残っていないか確認する。

失敗した場合は移行元を引き続き使える。移行元のカタログが古い版の Ake で作られていた場合は、`Store.open()` で移行元を 1 回開いてカタログを更新し (暗号化したストアなら現在の鍵を渡す)、`close()` してから移行し直す。カタログが見つからない場合と、より新しい版で作られていた場合は、それ以上の操作はできない。全テーブルの複製が終わるまでは公開しない。書き込みの途中で中断した移行先は `incomplete encrypted copy` で開けない。再試行するときは別の未使用の名前を選ぶか、今回の処理が新規に作成した移行先と確認できた場合に限り `Store.destroy()` で破棄する。既存の移行先を指定した場合も失敗するため、例外処理で無条件に削除してはならない。

#### 暗号化した Parquet を DuckDB で読む

`snapshot()` の暗号文をそのまま登録し、DuckDB 側で `PRAGMA add_parquet_key` を使ってデータ鍵に名前を付ける。`iceberg_scan` または `read_parquet` に `encryption_config = {footer_key: 'demo'}` のように登録した名前を渡す。鍵の値を SQL に埋め込まずに登録する例は [暗号化サンプルの集計処理](../js/examples/encryption/events.ts) を参照する。

削除ベクターを反映する場合は `iceberg_scan` を使う。`read_parquet` は削除した行も読み取る。`count(*)` は鍵がなくても manifest の行数だけで答えられる場合があるため、復号の確認にはカラムの値を使う集計を行う。DuckDB v2.0.1 の Iceberg 拡張で `opfs://` を読む場合は、`LOAD iceberg` の後に `SET iceberg_enable_manifest_cache = false` を実行する。

### リテンション

`retention.maxAgeMs` に保持期間をミリ秒単位で指定する (正の安全な整数)。リテンションは無効にできない。`retention.maxBytes` に保持するデータの合計サイズの上限をバイト単位で指定する (正の安全な整数)。`maxBytes` はストア全体だけで指定し、省略した場合は容量による削除をしない。

| 指定する場所 | 適用範囲 | 省略した場合 |
| --- | --- | --- |
| `Store.open()` の `maxAgeMs` | ストア全体 | 30 日 |
| `openTable()`、`openJsonTable()` の `maxAgeMs` | 指定したテーブル | カタログに保存した期間。未設定ならストア全体の期間 |
| `Store.open()` の `maxBytes` | ストア全体 | 容量による削除をしない |

`Store.open()` の `retention` の型は `RetentionOptions`、`openTable()` と `openJsonTable()` の `retention` の型は `TableRetentionOptions` である。

テーブルを開くときに期間を指定すると、カタログの設定を更新する。`retention: {}` で個別の設定を解除する。再起動後にまだ開いていないテーブルにも保存済みの期間を適用する。

テーブルを開くときの `retention` に `maxBytes` を指定すると、`TypeError` でリジェクトする。容量の上限はテーブルごとには指定できない。

ストア全体の期間を明示した場合だけ、その期間が上限になる。保存済みの期間が上限を超えると `Store.open()` は `RangeError` でリジェクトする。

`maxBytes` はカタログに保存しないため、ストアを開くたびに指定する。同じストアを同時に開くタブでは、`maxBytes` の省略と明示を区別するため、すべてのタブで同じ値を使う。

保持期間は、書き込みを受け付けた区間の終わりから数える。保持期間の下限は、時間単位では 1 時間、日単位では 1 日、月単位では 28 日。下限を下回ると、テーブルの登録やパーティションの変更に失敗する (`RetentionShorterThanPartitionUnitError`)。値だけで分けたパーティションは期限切れにならない。

容量の上限を超えた場合は、全テーブルの古い完了済みの時間ウィンドウから削除する。容量を理由に落とすのは 1 回の保守で 1 ウィンドウであり、上限に達するまで複数回の commit や保守が必要になることがある。現在のウィンドウと未来のウィンドウ、値 transform だけのパーティションは削除しない。落とせるウィンドウが残っていない場合は、書き込みを拒否せずに上限を超えたまま残す。`maxBytes` は保持するデータの上限であり、ブラウザの quota や物理使用量の上限ではない。メタデータ、削除待ちのファイル、未公開セグメント、内部テスト用の過去版は含めない。

期限切れのデータを除いた新しい版を公開し、読み取りが終わってから不要なファイルを OPFS から削除する。起動直後は、復旧したデータに保持期間と同じ長さの猶予を置く。容量による削除はこの猶予を待たない。詳しくは [リテンション仕様](RETENTION.md) を参照する。

### コンパクション

| 設定 | 既定値 | 説明 |
| --- | --- | --- |
| `automatic` | `true` | `false` で自動実行だけを止める |
| `minFileCount` | `12` | 自動でまとめるファイル数の下限。2 以上 4,294,967,295 以下の整数。手動の `compact()` には影響しない |
| `targetFileSizeBytes` | 64 MiB | 自動と手動に共通の目標サイズ。1 MiB 以上 128 MiB 以下の整数をバイトで指定する。追記時のファイルサイズの上限にも使う |

次の例では、自動でまとめるファイル数の下限を 8 個、目標サイズを 32 MiB に変更する。

```typescript
const store = await Store.open({
  directory: "ake",
  compaction: { minFileCount: 8, targetFileSizeBytes: 32 * 1024 * 1024 },
});
```

### `unsupportedOptions` (サポート対象外)

`unsupportedOptions` は Ake の内部設定の既定値を上書きする。通常は指定しない。**変更はサポート対象外で、変更後の動作や性能は保証しない。** 問題が起きた場合は、まず `unsupportedOptions` を外して再現するか確認する。

| 設定 | 既定値 | 指定できる値と影響 |
| --- | --- | --- |
| `backgroundTaskIntervalMs` | `5000` | 1 以上 2,147,483,647 以下の整数 (ミリ秒)。自動コミット、期限切れの判定、ファイル回収、自動コンパクションの共通周期。短くすると処理の負荷が増え、長くすると公開や回収が遅れる |

### `Store`

戻り値の `Store` は次のものを持つ。

| API | 内容 |
| --- | --- |
| `openTable(name, schema, options?)` | テーブルを開く。登録が成功してから解決する。同じエンジンで登録済みの名前は、定義が同じか、既存のスキーマへの末尾の追加であるときだけ取得できる。同じ名前を JSON テーブルとして登録済みの場合は `TableKindMismatchError` でリジェクトする。NULL を許容しないカラムを追加する場合は、`options.defaults` に既定値を指定する。追加したカラムは、既存の行では既定値、既定値がなければ NULL になる。既定値のない必須カラムの追加と、それ以外のスキーマの変更は `SchemaMismatchError` でリジェクトする |
| `openJsonTable(name, schema, options?)` | JSON のテキストを行として取り込むテーブルを開く。登録が成功してから解決する。同じ名前をスカラーカラムのテーブルとして登録済みの場合は `TableKindMismatchError` でリジェクトする。`options.partition` には時間 transform だけを指定でき、省略すると `hour` になる。保持期間がその時間 transform のウィンドウの最小幅より短い場合は `RetentionShorterThanPartitionUnitError` でリジェクトする。カタログまたは共有しているエンジンの既存の登録のスキーマと違う場合は `SchemaMismatchError` でリジェクトする |
| `read(table, options?)` | 現在のカタログが参照する行を返す。スカラーカラムのテーブルでは、ユーザーが定義したカラムの行を返す。JSON テーブルでは、payload の JSON をそのまま返す。`options.where` にフィルタを渡すと、統計から一致する行がないと分かるファイルを読まず、残りのファイルでも行を絞り込む。JSON テーブルでは `where` を受け付けない。Deletion Vectors に記録された行は除く |
| `readStream(table, options?)` | 現在のカタログが参照する行を、1 ファイルずつ読みながら返す非同期の反復子を返す。`options.where` は `read` と同じである。すべての行をメモリに載せない。JSON テーブルでも `read()` と同じ payload を返す。JSON テーブルでは `where` を受け付けない |
| `query(sql, options?)` | DuckDB-Wasm 互換 SQL のほんの一部でテーブルを読み、カラムごとに値をまとめた結果を返す。`FROM` と `JOIN` にはテーブル名を指定する。SQL の Wasm を専用の Worker で読み込み、クエリのたびに取得する。詳細は [SQL リファレンス](SQL.md) を参照 |
| `deleteWhere(table, predicate)` | 述語に一致する行を削除し、削除した行数を返す。スカラーカラムのテーブルと、JSON テーブルの型付きカラムを対象にする。このストアの `snapshot()` を開いたまま呼ぶと、待たずに `SnapshotOpenError` でリジェクトする |
| `alterPartition(name, partition)` | テーブルの partition spec を変更し、新しい spec の ID を返す。指定が履歴の既存の spec と同じ場合は、履歴を増やさずにその spec へ切り替える。詳細は「パーティションの変更」を参照 |
| `confirmPartitionHistory(name)` | 書き込み時の spec を証明できないとして自動回収から除外したテーブルを、利用者が確認済みにする。登録済みのテーブルにだけ使える。以後は通常の保持判定の対象になる |
| `onDropped` | 行を保存できずに捨てたときに呼ばれる関数を設定する |
| `onCommitError` | 自動コミットや自動保守に失敗したときに呼ばれる関数を設定する。次の周期で再試行する |
| `onStorageError` | ストレージの I/O に失敗したときに呼ばれる関数を設定する。`name`、`message`、`path` を受け取る。容量不足は `name` が `QuotaExceededError` になる |
| `droppedRows` | 保存できずに捨てた行の数 |
| `retention` | 既定値を補ったストア全体の保持設定。テーブルごとの設定は含まない。`maxBytes` を指定した場合は `maxBytes` も含む |
| `compaction` | 既定値を補ったコンパクションの設定 |
| `unsupportedOptions` | 既定値を補ったサポート対象外の内部設定 |
| `startupExpiryCandidates` | エンジンの起動時刻では期限切れに見えるが、猶予期間が過ぎるまで残す現行データの概要。`partitions`、`segments`、`bytes` を持つ |
| `commit()` | 変更のあったテーブルを Iceberg のカタログへ公開する。通常は自動で公開されるため、明示的に公開する場合だけ呼ぶ。このストアの `snapshot()` を開いたまま呼ぶと、待たずに `SnapshotOpenError` でリジェクトする。公開に失敗したデータは同じセッションの次のコミットで再試行されるが、ストアを閉じたときや再起動したときの GC で削除されることがある |
| `compact()` | カタログを切り替えながら、登録しているテーブルの小さなセグメントをまとめる。Deletion Vectors があるテーブルも、削除位置を出力の行位置へ引き継いでコンパクションする。行リネージを持たない古いカタログのテーブルは、行 ID を復元できないため対象から外す。1 回の呼び出しでまとめられる範囲を 1 つ書き換えるため、まとめられるファイルが残っていれば繰り返し呼ぶ。未公開のセグメントがあると `UnpublishedSegmentsError`、`snapshot()` を開いたまま呼ぶと `SnapshotOpenError` でリジェクトする。通常は自動で行われるため、明示的に行う場合だけ呼ぶ |
| `tables()` | カタログに登録されているテーブルの名前を返す |
| `snapshot(options?)` | 最新のスナップショットを返す。DuckDB-Wasm などに渡す Iceberg の情報が必要な場合に使う。詳細は「スナップショット」を参照 |
| `push(options)` | ローカルのテーブルを S3 と Iceberg REST Catalog へ送信する。初回は全データ、2 回目以降は前回の送信以降に増えたデータだけを追記し、リモートの既存 manifest を引き継ぐ。詳細は「リモートへの送信」を参照 |
| `resetPushState(options)` | 宛先の送信状態を消してリセットする。保存済みの状態が使えない場合に呼ぶ。`push()` と同じ `table`、`namespace`、`remoteTable`、`storePath` と接続先の識別値 (`catalog.uri`、`catalog.warehouse`、`storage.endpoint`、`storage.region`) を渡す。認証情報と `conflictRetry` は使わない。ローカルのデータは消さず、リモートにも通信しない。次回の送信は初回として扱われ、すべてのファイルを送信するため、リモートに行が残っていれば重複し得る |
| `withSnapshot(operation, options?)` | スナップショットを開いてコールバックへ渡し、終了時に必ず閉じる。DuckDB-Wasm 連携で `close()` の呼び忘れを避ける場合に使う |
| `close()` | ストアを閉じる。残っているデータを Iceberg として公開してから閉じる。最後の公開に失敗した場合は、未公開のデータを消さないよう GC を行わない。最後のタブは排他の解放を待つ |
| `Store.copyEncrypted(source, destination)` | 閉じたストアの最新版を新しい鍵で複製する静的メソッド。[平文からの移行と鍵の更新](#平文からの移行と鍵の更新) を参照 |
| `Store.destroy(directory)` | OPFS のディレクトリ、IndexedDB のカタログ、このディレクトリの送信状態を削除する静的メソッド。開いているストアがあるとリジェクトする。カタログとディレクトリの対応が合わない場合は、何も削除せずに失敗する |
| `Store.storageStatus()` | ストレージの利用状況を返す静的メソッド |

`openTable()` の第 3 引数の `defaults` は、カラム名から既定値への対応である。既定値は、行を追加するときに NULL を許容しないカラムの値を省略した場合と、カラムを追加する前の行を埋める場合に使う。既定値は Iceberg のメタデータには書かず、カラムを追加するときの書き直しで実体の値にする。

スキーマのカラムには `boolean`、`int32`、`int64`、`float32`、`float64`、`binary`、`string`、`timestamp`、`date`、`time` を使える。`timestamp` は UTC の 1970-01-01T00:00:00 からのマイクロ秒を `bigint` で表し、Iceberg では `timestamptz` になる。SQL では `TIMESTAMPTZ` として読める。`date` は 1970-01-01 からの日数を `number` で表し、Iceberg では `date`、SQL では `DATE` として読める。`time` は真夜中からのマイクロ秒を `bigint` で表し、Iceberg では `time`、SQL では `TIME` として読める。SQL の `TIMESTAMP` はタイムゾーンを持たない日時であり、Ake の保存形式にはまだ対応していない。詳細は [SQL リファレンス](SQL.md) を参照する。

カラム名には `partition_ms`、`partition_start_ms`、`_ake_partition_start`、`_row_id`、`_last_updated_sequence_number` を使えない (大文字小文字を区別しない)。これらは Ake が内部の情報や行リネージに使う名前である。

このタブの登録もカタログのレコードも無い初回の登録でも、別のタブが同じテーブルを旧スキーマで登録していれば、`openTable()` は共有しているエンジンのスキーマを末尾への追加で広げる。この場合も NULL を許容しない追加カラムには既定値が要る。不足している場合は、エンジンのスキーマを変えずに `SchemaMismatchError` でリジェクトする。末尾へのカラム追加でないスキーマでは、エンジンのスキーマを変えずに `SchemaMismatchError` でリジェクトする。partition spec だけが違う場合は `PartitionSpecMismatchError` でリジェクトする。

スキーマの不一致と partition spec の不一致が同時にある場合は、スキーマの不一致 (`SchemaMismatchError`) を先に返す。スキーマはテーブルの同一性を決める基本の定義であり、カタログとの照合でもスキーマを先に判定する。NULL を許容しない追加カラムの既定値の不足もスキーマの不一致に含むため、partition spec の不一致より先に返す。partition spec だけが違う場合にだけ `PartitionSpecMismatchError` になる。`openJsonTable()` でも同じ順序で判定し、JSON テーブルのスキーマ (カラム定義と Shredding の構成) の不一致を partition spec の不一致より先に返す。

未公開のスキーマ変更がある間に同じテーブルを `openTable()` で登録し直すと、以前に指定した既定値を引き継ぐ。2 回目の登録で既定値を省略しても、commit 時に未公開のセグメントを新しいスキーマで書き直すための既定値は失われない。

カタログにまだレコードが無いテーブルを再起動後に開き直すときは、確定済みの未公開セグメントが残っていれば、その Parquet フッターから field ID を復元する。ただし起動時の GC は、カタログにテーブルが 1 つでもあると、どの版も参照していない未公開セグメントを削除する。復元できるのは、未公開セグメントが残っている場合に限る。初回の公開より前にカラムを追加していた場合は、拡張後のスキーマを渡して開き直す。NULL を許容しない追加カラムには、このときも既定値が必要であり、不足していれば `SchemaMismatchError` になる。JSON テーブルでは、Footer に記録された VARIANT の Shredding のキー、型、並びも `shredded` と照合し、異なれば `SchemaMismatchError` になる。

`openTable()` と `openJsonTable()` は非同期でテーブルを開く。指定した名前のテーブルがなければ作成する。失敗した場合は、返された Promise がリジェクトする。

スキーマは Iceberg のメタデータとして保存する。同じテーブルを開くときは、`openTable()` または `openJsonTable()` で登録する。スナップショットの `records` は、登録したテーブルだけを含む。

### 自動コミットと自動コンパクション

既定ではおよそ 5 秒ごとに、追加した行を Iceberg のスナップショットとして公開する。追記がなくても期限切れの判定とファイルの回収を行う。その後、公開済みのファイルをまとめられるか確認する。前の処理が終わっていない場合や、このタブでスナップショットを開いている場合は次の周期に回す。

自動コンパクションは、既定では一度にまとめられるファイルが 12 個以上あるときに行う。同じテーブルの同じ partition spec とパーティションに属し、連番が隣り合い、合計サイズが目標サイズ以下になる組を探す。別のパーティションのファイルを足して 12 個になってもまとめない。手動の `compact()` は 2 個からまとめられる。

`compaction: { automatic: false }` で自動コンパクションだけを止められる。手動の `compact()` は引き続き使え、`targetFileSizeBytes` も指定できる。自動コミット、期限切れの判定、ファイルの回収は止まらない。

バックグラウンド処理に失敗すると、`onCommitError` にエラーを渡して次の周期で再試行する。`close()` は、残っているデータを公開してから閉じる。

### リモートへの送信

`push(options)` は、ローカルのテーブルを S3 と Iceberg REST Catalog へ送信する。初回はローカルの全データを送信し、2 回目以降は前回の送信以降に増えたデータファイルだけを追記する。リモートの現在のスナップショットが参照する manifest はそのまま次のスナップショットへ引き継ぐため、別のクライアントが追加した行も残る。

送信の対象は、このストアで `openTable()` または `openJsonTable()` で開き、`commit()` で公開したテーブルである。開いていないテーブルや、まだ公開していないテーブルは送信できない。

`options` は次のものを持つ。

| 項目 | 内容 |
| --- | --- |
| `table` | ローカルのテーブル名 |
| `namespace` | 書き込み先の名前空間 |
| `remoteTable` | 書き込み先のテーブル名。`table` と同じ名前を指定する |
| `storePath` | 新規テーブルの保存先を組み立てるルート。省略するとカタログが保存先を決める |
| `catalog` | `IcebergRestCatalogClientOptions`。`uri`、`warehouse`、`auth` などを指定する |
| `storage` | `S3ObjectClientOptions`。`endpoint`、`region`、`credentials` などを指定する |
| `conflictRetry` | カタログ競合時の再試行設定。`maxAttempts` (既定 3) と `initialDelayMs` (既定 100) を指定できる |

Amazon S3 Tables では `storePath` を省略する。この場合、テーブルの作成要求に `location` を含めない。`storePath` を指定した場合は、末尾のスラッシュを除き、`<storePath>/tables/<remoteTable>` を `location` に指定する。空文字列とスラッシュだけの文字列は指定できない。

新規作成時も既存テーブルへの追記時も、ファイルの書き込みにはカタログが返した `metadata.location` を使う。`storePath` で既存テーブルの保存先は変更できない。

カタログの認証には `bearerAuth()` または `sigV4Auth()` を使う。初回の送信で名前空間が無ければ、`owner: "ake"` で作成する。S3 の CORS では `GET`、`PUT`、`HEAD` と `authorization`、`content-type`、`x-amz-content-sha256`、`x-amz-date`、`x-amz-security-token` のヘッダーを許可する必要がある。ブラウザから REST カタログを直接呼ぶ構成では、カタログ側でもオリジンを許可し、`GET`、`POST`、`HEAD`、`OPTIONS` と `authorization`、`content-type`、`idempotency-key` のヘッダーを許可する必要がある。SigV4 で認証する場合は `x-amz-date` と、セッショントークンを使う場合は `x-amz-security-token` も許可する。`includeContentSha256` を使う場合は `x-amz-content-sha256` も加える。

送信のたびに、両側のカラムの順序、名前、型、NULL を許容するかどうかと、パーティションの変換元と変換方法を照合する。初回の送信で両側の ID の対応を確定し、以降もその対応が維持されていることを確かめる。リモートのカタログが異なる field ID を割り当てた場合は、送信する Parquet、manifest、カラム統計にリモートの ID を使う。ローカルの ID は変更しない。

パーティションは、時間 transform と値 transform を組み合わせた複数フィールドの spec にも対応する。

行 ID はテーブルごとに一意である。ローカルの行 ID は引き継がず、リモートの `next-row-id` から順に新しい ID を割り当てる。コンパクションで `_row_id` と `_last_updated_sequence_number` が Parquet に書き込まれていても、送信するファイルからだけ両列を取り除き、リモートでの追記時に行 ID と更新時の連番を決める。

送信する前に、両側のテーブル UUID と、カラムとパーティションのそれぞれの ID の対応を IndexedDB に保存する。送信し直すときや差分がない場合も、リモートのテーブルを読み直して照合する。同名でテーブルを作り直した場合、既存の ID の対応が変わった場合、保存済みの状態に対応情報がない場合は拒否する。

現在の制約は次のとおりである。

- ローカルとリモートのテーブルはどちらも `format-version` が 3 であること。リモートに新しくテーブルを作るときも 3 を指定する
- 前回の送信以降にローカルのファイルが置き換えられた場合 (コンパクションやスキーマの書き換え) は拒否する
- ローカルとリモートの削除ベクターは未対応
- partition spec は ID が 0 のものが 1 つだけで、各フィールドの名前は `_ake_partition_<field ID>` であること
- 初回の送信の後は、両側のカラム構成が一致していること。片側だけのカラム追加や削除は拒否する。ローカルでカラムを追加するとスキーマの書き換えでファイルが置き換わるため、両側で同じカラムを追加しても、初回の送信後に拡張したテーブルは送信できない。初回の送信より前に拡張したテーブルでは、Ake の合成列 `_ake_partition_start` が末尾にあり、リモート側も同じ位置に合成列があることを前提に、両側のユーザーカラムが同じ順序で一致していれば送信できる。別のクライアントが合成列より後ろにカラムを追加したテーブルは送信できない
- 暗号化したストアは未対応
- 暗号化されたリモートテーブルは未対応
- 別のクライアントが書いた manifest list は、Avro の codec が `null` と `deflate` の場合だけ引き継げる

送信状態はローカルのディレクトリ、カタログ、ストレージの接続先、`storePath`、名前空間、テーブルごとに分ける。同じテーブルへの送信でも、`storePath` の指定と省略を切り替えたり、カタログやストレージの接続先、名前空間、テーブルを変えたりすると、別の送信先として扱われ、状態も別になる。その場合は初回の送信として全ファイルを送信するため、送信済みの行が重複するおそれがある。初回と同じ指定を続けること。

送信状態は保存形式の互換性を保証しない。読み出し時に検証できない状態や、保存済みのテーブル UUID、カラムと partition field の ID の対応が変わった場合は、移行や自動削除をせずに `PushStateResetRequiredError` を返す。前回の送信以降にローカルのファイルが置き換えられた場合も同じエラーになる。エラーには、`store.resetPushState(options)` で宛先の状態をリセットする必要があることを含める。リセットするとその宛先の状態だけを消し、次の送信は初回として扱う。保留中の要求も破棄されるため、リモートに既に反映されていた場合は行が重複し得る。保存形式の移行が必要な場合は利用側で行う。

ローカルのリテンションで期限切れになったファイルが、前回の送信以降に最新版から外れた場合も「置き換え」として `PushStateResetRequiredError` になる。リセットして送信し直すと、残っているファイルの行がリモートに重複して現れ得る。

`resetPushState(options)` は `table`、`namespace`、`remoteTable`、`storePath`、`catalog.uri`、`catalog.warehouse`、`storage.endpoint`、`storage.region` を使って宛先を特定する。`catalog` と `storage` の認証情報は使わない。`Store.destroy()` はディレクトリを削除するときに、そのディレクトリの送信状態もすべて削除する。

同じ送信状態を使う送信は Web Locks で 1 件ずつ実行する。カタログを更新する前に、`Idempotency-Key` とリクエスト本文を IndexedDB に保存する。更新の応答では、現在のスナップショット ID に加えて、履歴に記録された manifest list、親、連番、行 ID の範囲を送信内容と照合する。

応答を受け取れなかった場合や照合できなかった場合は、同じ宛先にもう一度 `push()` を呼び出す。リモートの `main` の履歴を調べ、次のように処理する。

- 保留中の更新が現在または祖先のスナップショットにある場合は、送信し直さずに成功を記録する
- 更新が反映されておらず、親と連番などの前提条件が変わっていない場合は、同じキーと本文で送信し直す
- 競合により更新が反映されなかったと確認できた場合は、最新の状態から差分を計算し直し、新しいキーで送信する
- カタログが要求自体を拒否した (HTTP の 4xx のうち 408、409、425、429 を除くもの) 場合は、同じ要求を送信し直しても成功しないため、保留中の要求を消してエラーを返す。対応表と最後に成功した結果は残す
- 履歴の期限切れなどで成否を判定できない場合は、重複を避けるため、保留中の状態を残して `PushStateResetRequiredError` を返す。リセットすると保留中の要求も破棄され、リモートに反映済みの場合は行が重複し得る。保存済みの保留と同じ ID のスナップショットがありながら、manifest list、親、連番、行 ID が送信内容と合わない場合も同じエラーになる。スナップショット ID の重複や行 ID の食い違いのように、カタログの応答が壊れている場合は、保留を残したまま別のエラーを返す

保留中にローカルで別の追記を公開した場合は、保留した更新を確定してから、同じ `push()` の中で残りの差分を送信する。

送信は、前回の送信のリモートのスナップショットが現在の `main` の祖先にあるかも確認する。リモートの履歴に残っているのに `main` の祖先でない場合は、`main` の巻き戻しや差し替えとみなし、`PushStateResetRequiredError` で失敗する。`main` が空に戻った場合も、前回のスナップショットが履歴に残っているかどうかにかかわらず同じエラーになる。前回のスナップショットが期限切れで履歴に無い場合や、祖先の履歴が欠けている場合は、`main` が空でない限り判定できないため、そのまま続ける。`main` が外部で巻き戻された後に前回のスナップショットが期限切れになった場合は検出できない。

送信の結果は `StorePushResult` で、作成したかどうか、ローカルとリモートのスナップショット ID、テーブル UUID、場所を返す。

### Iceberg を扱う API

通常の利用では、Iceberg を意識する必要はない。スナップショットとカタログを直接扱う API は、Iceberg の構造を触る上級者向けの API である。DuckDB-Wasm にテーブルを渡す場合など、必要な場合だけ使う。

- `snapshot()`、`withSnapshot()`
- 型の `CatalogSnapshot`、`CatalogRecord`、`CatalogDeleteFile`

### カタログ

カタログは `ake-<directory>` という名前で IndexedDB に保存する。同じディレクトリを別名のカタログで開いたり、同じカタログで別のディレクトリを開いたりすることはできない。

### 読み取りのフィルタ

`read` と `readStream` の `where` は、カラムの比較と論理演算の組み合わせを受け付ける。

```typescript
const rows = await store.read("events", {
  where: { column: "value", op: "gt", value: 3 },
});

for await (const row of store.readStream("events", {
  where: {
    and: [
      { column: "value", op: "gte", value: 1 },
      { column: "level", op: "notNull" },
    ],
  },
})) {
  console.log(row);
}
```

比較は `eq`、`lt`、`lte`、`gt`、`gte` である。値の型はカラムの型に合わせる。`int64` には `bigint` を渡す。NULL は比較に一致しないため、NULL の判定には `isNull` と `notNull` を使う。`not` は統計による絞り込みを行わない。

`snapshot().records` は、テーブル名ごとの現在の `CatalogRecord` を返す。`version`、`metadataPath`、`manifestListPath`、`manifestPath`、`versionHintPath`、`versionHint`、`metadataBytes`、`manifestListBytes`、`manifestBytes`、`manifestsJson`、`manifestBytesByPath`、`dataFiles`、必要なら `deleteManifestPath`、`deleteManifestBytes`、`deleteFiles` を持つ。`manifestsJson` は manifest list のエントリーを JSON にしたもので、`manifestBytesByPath` は manifest list が参照する manifest のパスごとの内容である。partition spec の履歴があるテーブルでは、manifest が spec ごとに分かれるため、`manifestBytesByPath` にすべての spec の manifest が入る。DuckDB などへ渡す場合は、`manifestBytesByPath` のすべての manifest と `versionHintPath` を仮想 FS に登録する。`dataFiles` の各要素は、`path`、`relativePath`、`sizeInBytes`、`recordCount`、`firstRowId`、`partitionStartMs`、`statistics`、`splitOffsets`、`addedSnapshotId`、`dataSequenceNumber` を持つ。`firstRowId` 以降の項目は、古い記録にはない場合がある。`statistics` はカラムの統計、`splitOffsets` は Parquet の行グループの開始オフセット、`addedSnapshotId` と `dataSequenceNumber` はそのファイルが追加されたスナップショットの ID と sequence number である。

`versionHintPath` と `versionHint` は、DuckDB などカタログに繋げない読み手が `version` を指定せずに最新版を読むためのポインタである。内容は版番号だけで、改行を含めない。Iceberg の仕様ではなく、DuckDB が採用している慣習である。`versionHintPath` は、指す先の metadata と manifest を登録した後に最後に登録する。

`deleteFiles` の各要素は、`puffinPath`、`puffinRelativePath`、`puffinSizeInBytes`、`referencedDataFile`、`contentOffset`、`contentSizeInBytes`、`cardinality`、`partitionStartMs`、`addedSnapshotId`、`dataSequenceNumber` を持つ。`puffinPath` は DuckDB などの仮想ファイルシステムへ登録するときの名前である。

各スナップショットの manifest には、そのスナップショットで追加されたファイルを `ADDED`、以前からあるファイルを `EXISTING` として、ファイルが追加されたときのスナップショット ID と sequence number を書く。

新しいスナップショットを公開するときに、そのテーブルの最新版だけをカタログに残す。以前に書き込んだデータも、最新版に含まれていれば引き続き読める。

どの版からも参照されなくなったデータファイルと Puffin は、エンジンの一覧から外し、OPFS から回収する。読み取り中は削除せず、削除に失敗したファイルは次の保守で再試行する。

### スナップショット

`snapshot(options?)` は、取得時点で公開されている最新の Iceberg スナップショットを `CatalogSnapshot` として返す。指定できるオプションは `decrypt` (`boolean`、既定値 `false`) だけである。版の指定はできない。

`CatalogSnapshot` は `Snapshot` を拡張し、次を持つ。

- `segments`: 現在のカタログが参照するセグメントの一覧
- `records`: テーブル名ごとのカタログレコード
- `getFile(segment)`: セグメントの `File` を返す
- `getDeleteFile(deleteFile)`: 削除ベクターの Puffin の `File` を返す
- `close()`: スナップショットを閉じる

`getFile()` は既定で保存時のファイルを返す。暗号化したストアでは `snapshot({ decrypt: true })` または `withSnapshot(operation, { decrypt: true })` とすると、復号した Parquet の `File` を取得できる。`segment.bytes` と `records` は保存時の情報のままであり、復号後の `File.size` とは異なる。どちらの設定でも `getFile()` は削除ベクターを適用しない。

スナップショットを開いている間は、そのストアの `commit()` と `compact()` は `SnapshotOpenError` でリジェクトする。同じタブで自分が保持している読み取りロックを待ち続けないようにするためである。読み終わったら `close()` を呼ぶ。

`close()` の呼び忘れを避ける場合は `withSnapshot()` を使う。コールバックが例外を投げた場合もスナップショットを閉じる。

```javascript
const count = await store.withSnapshot(async (snapshot) => {
  return snapshot.segments.length;
});
```

通常の行の読み取りには `read()` を使う。`snapshot()` は、DuckDB-Wasm へ Iceberg のメタデータと Deletion Vectors を渡すなど、Iceberg の構造を扱う場合だけ使う。

### エラー

呼び出し側が判別できるエラーは次のとおりである。

| エラー | 内容 |
| --- | --- |
| `SnapshotOpenError` | このストアの `snapshot()` を開いたまま、`commit()`、`compact()`、`alterPartition()`、`deleteWhere()` を呼ぶか、保持設定を指定してテーブルを開いた |
| `UnpublishedSegmentsError` | 未公開のセグメントがあるため、`compact()` を行えなかった |
| `SchemaMismatchError` | カタログに保存しているスキーマ、共有しているエンジンの既存の登録のスキーマ、または初回の公開前に復旧した未公開セグメントのスキーマと違うスキーマで、同じテーブルを登録しようとした。NULL を許容しない追加カラムに既定値が無い場合と、JSON テーブルの Shredding が合わない場合を含む。送信でリモートのスキーマや partition spec がローカルと合わない場合も含む |
| `PartitionSpecMismatchError` | カタログに保存している partition spec の履歴、または共有しているエンジンの既存の登録の partition spec と、登録しようとしている指定が違う。別のタブが公開した履歴と整合しない場合も含む |
| `TableKindMismatchError` | 同じ名前のテーブルを、スカラーカラムのテーブルと JSON テーブルの別の種別で登録しようとした。このタブが登録済みの場合、共有しているエンジンに別の種別の登録がある場合、カタログの metadata.json が別の種別のテーブルである場合を含む |
| `RetentionShorterThanPartitionUnitError` | 保持期間が、テーブルの partition spec の時間 transform のウィンドウの最小幅より短い |
| `UnsupportedFormatError` | カタログに保存している metadata.json の format version が 3 ではない |
| `StoreEncryptionError` | 暗号化したストアの鍵が無い、鍵が合わない、検証値が壊れている、または平文の `.parquet` があるストアに暗号化を後付けしようとした |
| `PushStateResetRequiredError` | 保存済みの送信状態が使えない、送信先のテーブルが消えた、送信済みのローカルファイルが置き換わった、またはリモートの `main` から前回のスナップショットが外れた。`store.resetPushState(options)` で宛先ごとの状態をリセットしてから送信し直す |
| `IcebergRestCatalogError` | Iceberg REST Catalog への要求が HTTP エラーで失敗した。`status`、`kind`、`errorType`、`errorCode` を持つ |
| `IcebergRestProtocolError` | Iceberg REST Catalog の応答の形が合わない、未対応の metadata である、または暗号化されたリモートテーブルである |
| `S3ClientError` | S3 への要求が HTTP エラーで失敗した。`status` と `code` を持つ |

同じ名前を別の種別で登録しようとした場合は、スキーマの不一致や partition spec の不一致より先に `TableKindMismatchError` になる。種別は、このタブの登録、カタログの metadata.json、共有しているエンジンの登録の順に判定し、どれかが別の種別であればエンジンとカタログの登録を変更しない。JSON テーブルは payload を VARIANT のカラムとして持つため、カタログの metadata.json に `variant` のカラムがあれば JSON テーブルと判定する。

`segments` の各要素 `SegmentInfo` は、`id`、`path`、`table`、`partitionStartMs`、`partitionIsTime`、`partitionName`、`partitionSpecId`、`sequence`、`lastSequence`、`bytes`、`rows` を持つ。`partitionIsTime` は時間 transform のコンポーネントを持つパーティションかどうかであり、`partitionStartMs` はそのウィンドウの開始時刻である。`partitionName` は保存パスのパーティションのディレクトリ名であり、spec 1 以降は `v<specId>_` の接頭辞を含む。`partitionSpecId` はセグメントが使った partition spec の ID である。値 transform のパーティションでは `partitionStartMs` が 0 になり、transform に応じて `partitionIdentity` (`bigint`)、`partitionStringIdentity` (`string`)、`partitionBucket` (`number`)、`partitionVoid` (`true`)、`partitionNull` (`true`) のどれか 1 つを持つ。`partitionNull` は、値 transform のソースのカラムが NULL である行のパーティションである。`rows` は行数が分からない場合に `undefined` になる。

スナップショットは、取得したときに開いていたストアに属する。`getFile(segment)` には、その一覧で得た `SegmentInfo` をそのまま渡す。元のストアやスナップショットを閉じ始めたら取得できない。スナップショットを閉じた後は GC でファイルが削除されることがあるため、ファイルを読み終えるまでスナップショットを開いておく。

スナップショットを閉じるまで、コンパクションによるファイルの削除は待たされる。読み終わったらすぐに `close()` を呼ぶ。

### テーブル

`openTable()` の第 3 引数の `partition` には `"hour"`、`"day"`、`"month"` を指定する。省略すると `"hour"` になる。値 transform を使う場合は `{ column: "kind", transform: "identity" }`、`{ column: "kind", transform: "bucket[16]" }`、`{ column: "kind", transform: "void" }` を指定する。`column` はスキーマにあるカラムで、NULL を許容していてもよい。`identity` は Int64 と String のカラムを使え、`bucket[N]`、`void` は Int64 のカラムだけを使える。NULL の行は transform を適用せず、そのフィールドを `null` のコンポーネントにする (`void` は NULL の行も含めたすべての行を 1 つのコンポーネントにする)。`bucket[N]` の N は 1 以上 `2147483647` 以下の整数である。時間 transform に `column` は指定できない。

`partition` には指定の配列も渡せる。配列の場合は、並び順のまま複数フィールドのパーティションになり、行ごとに全フィールドのキーを並べた複合キーでパーティションが決まる。例えば `[{ transform: "hour" }, { column: "kind", transform: "identity" }]` を指定すると、受け付けた時刻のパーティションと `kind` の値の組ごとにデータファイルが分かれる。時間 transform のフィールドは 1 つまでで、同じソースと同じ transform の組を 2 回は指定できない。保存パスは、各コンポーネントを型付きで表した名前を `.` で結合したものになる (`tables/<テーブル名>/p/t3600000.s_YWJj/`)。

再オープン時に metadata.json の partition spec と食い違う指定をすると `PartitionSpecMismatchError` になる。リテンションは、時間 transform のフィールドを持つ spec に適用される。時間 transform と値 transform の複合フィールドの spec でもリテンションを併用でき、値 transform だけの spec は時間では期限切れにならない。`openJsonTable()` は時間 transform の指定だけを受け付ける。

### パーティションの変更

`store.alterPartition(table, partition)` で、実行中のテーブルの partition spec を変更できる。履歴に同じ spec が無ければ末尾へ追加し、あればその spec へ切り替えて、現在の spec の ID (0 から始まる連番) を返す。

```typescript
const table = await store.openTable("events", { id: "int32", kind: "string" });
table.append({ id: 1, kind: "a" });
await store.commit();

// 時間 transform から kind の identity transform へ変える
const specId = await store.alterPartition("events", { column: "kind", transform: "identity" });
table.append({ id: 2, kind: "b" });
await store.commit();
```

- 変更時に開いているセグメントを確定し、以降の行の追加は新しい spec で行う。既存のデータファイルは作成時の spec ID のまま残り、変更後のスナップショットでも読める。
- 初回の `commit()` より前は partition spec を変更できない。カタログに履歴を保存する場所が無く、再起動後に古い spec ID のセグメントを復元できないためである。
- 保存パスは spec 0 では従来の形 (`tables/<テーブル名>/p/<キー>/`) を保ち、spec 1 以降は `v<specId>_` の接頭辞を付ける (`tables/<テーブル名>/p/v1_s_YWJj/`)。
- metadata.json の `partition-specs` は履歴全体になり、`default-spec-id` が現在の spec になる。manifest は spec ごとに分かれ、manifest list のエントリーにも spec ID と spec ごとの要約が入る。
- 変更だけを行い、行を追加しない場合も、次の `commit()` で metadata.json を新しい spec の履歴に更新する。
- リテンションは、時間 transform のフィールドを持つ spec に適用される。値 transform だけの spec は時間では期限切れにならない。JSON テーブルのパーティションは変更できない
- 再オープン後は、`openTable()` に現在の spec を渡す。履歴は metadata.json から復元し、古い spec のデータファイルも作成時の spec のまま読む。現在の spec と違う指定を渡すと `PartitionSpecMismatchError` になる。
- 以前の版が確定した未公開ファイルで、書き込み時の spec を保存した履歴からも metadata.json からも復元できない場合、そのテーブルは自動の回収対象から外れる。登録時の spec を確認した後に `confirmPartitionHistory()` を呼ぶと、通常の保持判定に戻す
- 同じストアを開いた複数のタブはエンジンを共有する。commit、`deleteWhere()`、`compact()`、リテンションによる新しい版の公開の前にカタログの履歴を読み直し、別のタブが公開した spec を取り込む。`alterPartition()` は、別のタブが spec を変更してまだ公開していない場合、エンジンを変更せずに `PartitionSpecMismatchError` にする
- 別のタブが spec やスキーマを公開した後に履歴を取り込むと、このタブの低レベルのテーブル登録もカタログの定義に合わせ直る。
  - spec の履歴だけが伸びて現在の spec が変わらない場合は、`Table` をそのまま使い続けられる。`openTable()` を呼び直す必要はない。
  - 現在の spec も変わった場合も、`Table` をそのまま使い続けられる。`Table` は spec を保持せず、エンジンの現在の spec で追記するためである。呼び直す場合は、現在の spec の partition を渡して `openTable()` を呼び直し、返された `Table` を使う。
  - スキーマが広がった後も古い `Table` へ追記すると、追加したカラムの値が無い行はワーカーが拒否し、`onDropped` で通知する。別のタブが広げたスキーマを取り込んだときに、古い `Table` に溜まっていた未送信の行も、置き換えるときに送られ、同じ理由で捨てられることがある。
  - このタブが `openTable()` でスキーマを広げる場合、呼び出す前に古い `Table` へ溜めていた行は、追加したカラムを既定値で埋めて保持する。
  - このタブの登録もカタログのレコードも無い初回の登録でも、別のタブが同じテーブルを旧スキーマで登録していれば、`openTable()` は共有しているエンジンのスキーマを広げる。そのとき確定する旧スキーマの未公開セグメントも、commit 時に新しいスキーマで書き直す。NULL を許容しない追加カラムに既定値が無ければ、エンジンのスキーマを変えずに `SchemaMismatchError` になる。末尾へのカラム追加でないスキーマも `SchemaMismatchError` になり、partition spec だけが違う場合は `PartitionSpecMismatchError` になる。

`openTable()` が返す `Table` は次のものを持つ。

- `append(row)`: 行を追加する
- `appendBatch(columns)`: カラム単位で行を追加する
- `flush()`: ここまでの行をエンジンへ送る。Iceberg への公開は自動コミットか `Store.commit()` で行う

`openJsonTable()` が返す `JsonTable` は `appendJson(text)` で JSON のテキストを追加し、`flush()` でエンジンへ送る。JSON テーブルの VARIANT は Iceberg v3 の variant として保存する。

`openJsonTable()` に渡す定義は、`columns` (キーから型付きのカラムへの対応)、`payload` (JSON 全体を入れる VARIANT のカラムの名前)、`shredded` (省略可) を持つ。`shredded` に並べたキーの値は、VARIANT のカラムの `typed_value` としても書き、列指向の表現とカラム統計で読めるようにする (Parquet の Variant Shredding)。`shredded` の構成は metadata.json の properties に記録し、再起動後に別の構成で開くと `SchemaMismatchError` になる。`shredded` は `columns` で宣言したキーだけを指定でき、`boolean`、`int64`、`float64`、`string` のカラムに限る。時刻のカラムは、VARIANT の値として時刻ではなく文字列や数値を持つため指定できない。読む側は Shredding を意識せず、`read()` でも DuckDB でも元の JSON として読める。

```javascript
const table = await store.openJsonTable("http_log", {
  columns: {
    event_time: { key: "time", type: "timestampRfc3339" },
    status: { key: "status", type: "int64?" },
    path: { key: "path", type: "string?" },
  },
  payload: "payload",
  // status と path を VARIANT の typed_value にも書く
  shredded: ["status", "path"],
});
```

JSON テーブルのパーティションも、時間 transform のフィールドを 1 つだけ持つ spec である。保持期間を指定する場合は、`options.partition` の時間 transform のウィンドウの最小幅 (`hour` は 1 時間、`day` は 1 日、`month` は 28 日) 以上にする。値 transform と複数フィールドは受け付けないため、パーティションの変更もできない。

Shredding の定義は Parquet のスキーマの一部であり、Iceberg のスキーマには現れない。同じテーブルへ書き込むときは、同じ `shredded` を指定する。カタログに記録した定義と違う場合は、`openJsonTable()` が `SchemaMismatchError` を返す。コンパクションでも、登録した定義が入力ファイルと違う場合は、元のファイルを残して処理を中断する。詳しくは [Variant の Shredding](iceberg/variant_shredding.md) を参照する。

元のストアを閉じ始めた後は、取得済みのテーブルにも追記できない。

### 行の削除

`deleteWhere(table, predicate)` は、述語に一致する行を削除し、削除した行数を返す。述語には、スカラーカラムのテーブルではユーザーが定義したカラム、JSON テーブルでは型付きのカラムだけを渡す。JSON テーブルの VARIANT の payload は渡さない。このストアの `snapshot()` を開いたまま呼ぶと、カタログを更新できないため `SnapshotOpenError` でリジェクトする。削除の間はカタログの書き込みロックを保持するため、スナップショットを閉じてから呼ぶこと。

```javascript
const deleted = await store.deleteWhere(
  "rtc_stats",
  (row) => row.kind === "audio",
);
```

削除は行の位置を Puffin の Deletion Vectors に記録する。データファイルは書き換えない。Deletion Vectors の保存形式と削除 manifest は [Deletion Vectors](iceberg/deletion_vectors.md) を参照する。

### 行の読み取り

`read(table)` は、現在のカタログが参照するデータファイルを読み、Deletion Vectors に記録された位置の行を除いて返す。

```javascript
const rows = await store.read("rtc_stats");
// 削除した行は含まれない
for (const row of rows) {
  console.log(row);
}
```

スカラーカラムのテーブルでは、行はユーザーが定義したカラムだけを持ち、`_row_id` などの内部のカラムは含まない。JSON テーブルでは、行は payload の JSON の値そのものである。行の順序は、カタログに記録されたデータファイルの順序と、そのファイル内の行位置の昇順である。Deletion Vectors を持たないテーブルも同じ API で読める。JSON テーブルの payload がオブジェクトでない場合はエラーになる。payload は `JSON.parse` で読むため、数値は IEEE-754 の倍精度になる。`2^53` を超える整数は丸まるため、そのような値は文字列として入れる。

`readStream()` はファイルの境界で待つため、削除ベクターやファイルの読み取りに失敗すると、それまでに返した行の後にエラーになる。反復が終わるとスナップショットを閉じる。JSON テーブルでも `read()` と同じ payload を返し、`where` は受け付けない。カラムの追加をコミットする前でも、読み取りはカタログに保存しているスキーマで行うため、追加前のファイルを読める。

データファイル 1 つあたり 100 万行、128 MiB を超える場合は、読み取りの上限を超えたことを示すエラーになる。`snapshot()` の `getFile()` は Parquet をそのまま返すため、Deletion Vectors を適用した行が必要な場合は `read()` を使う。Deletion Vectors の保存形式、削除 manifest、コンパクション、GC の詳細は [Deletion Vectors](iceberg/deletion_vectors.md) を参照する。

### SQL で読む

`query(sql, options?)` は、現在のカタログが参照するテーブルを DuckDB-Wasm 互換 SQL のほんの一部で読み、カラムごとに値をまとめた結果を返す。ブラウザで Ake にため込んだデータを解析する場合は、DuckDB-Wasm を検討すること。SQL の実行は専用の Worker で行い、SQL の Wasm はクエリのたびに読み込む。

```javascript
const result = await store.query(`
  SELECT kind, count(*) AS n, sum(score) AS total
  FROM rtc_stats
  WHERE value > 10
  GROUP BY kind
  ORDER BY n DESC
`);
```

`FROM` と `JOIN` にはテーブル名を指定する。複数のテーブルを結合できる。同じ問い合わせを DuckDB-Wasm で実行する場合は、`FROM` を `iceberg_scan('<テーブルの場所>')` に置き換える。

受理する SQL、結果の型、オプション、DuckDB-Wasm との関係は [SQL リファレンス](SQL.md) を参照する。

## 低レベル `@shiguredo/ake/api`

公開しているのは、Iceberg の可視性を変えない API だけである。

- ストアを開かずに、確定済みの Parquet を読む API
- スナップショットから Iceberg のメタデータを組み立て、書き出す API
- Wasm の読み込み (`wasmUrl`、`loadWasm`、`initWasm`)

低レベル `Store`、エンジン、OPFS、IndexedDB のカタログを直接操作する API は公開していない。これらは Store の可視性、リテンション、コンパクションの前提を壊し得るため、内部専用である。通常の読み書きは `@shiguredo/ake` の `Store` を使う。

### Iceberg のメタデータ

- `buildIcebergTable(options)`: スナップショットから metadata.json と manifest を組み立てる
- `buildIcebergJsonTable(options)`: JSON テーブル版
- `exportIceberg`、`writeIcebergTable`: 組み立てたメタデータを OPFS に書き出す。`exportIceberg` が返す `files` は version-hint.text も含む

`options.snapshot` には `store.snapshot()` が返すスナップショットをそのまま渡す。`records` に対象テーブルのカタログレコードが必要である。データファイルが 0 件でも、その版のカタログに記録した field ID を使う。`schema` または `jsonSchema` から得たカラムの順序、名前、型、NULL を許容するかどうかがカタログと一致しない場合と、JSON テーブルの Shredding の構成が一致しない場合は拒否する。たとえば、追加したカラムを含めて出力するには、その変更をコミットしてから新しいスナップショットを取得する。

リモートの manifest list を `previousManifests` で引き継ぐ場合は、その partition spec の field ID を `partitionFieldIds` に指定する。リモートの manifest list には partition field ID が含まれないため、指定を省略すると失敗する。対象は単一の partition spec のテーブルに限る。ローカルの `manifestsJson` をそのまま渡す場合は、エントリーに ID が含まれるため省略できる。

暗号化したストアでは両ビルダーとも、暗号文のサイズとカタログの行数を使い、カラム統計と行グループの開始位置を省く。復号後のサイズやオフセットでは保存先を参照できないため、暗号化したストアの `decrypt: true` のスナップショットは `TypeError` で拒否する。`IcebergCatalog`、`openCatalog`、`toIcebergCatalogRecord` は内部実装である。

### Wasm の読み込み

`wasmUrl` は配布物に含まれる Wasm の URL、`loadWasm(url?)` は読み込んだバイト列を返す。`initWasm(wasm)` は、Node.js など `fetch` が `file://` を読めない環境で、読み込んだバイト列からインスタンスを準備する。ブラウザでは Parquet の読み取り API が自分で読み込むため、呼ぶ必要はない。初期化に失敗した場合は次の呼び出しでやり直せる。

### Parquet の読み取り

ストアを開かずに、確定済みの Parquet ファイルを読む API である。`File`、`Blob`、`ArrayBuffer`、`Uint8Array` を受け取る。OPFS の排他ロックを取らないため、記録中のタブがあっても読める。

これらの関数は暗号文を直接読めない。暗号化したストアからは、`withSnapshot(operation, { decrypt: true })` で取得した `getFile()` の戻り値を渡す。

読めるのは、ake が書いた形の Parquet ファイルだけである。任意の Parquet ファイルを読む汎用の Reader ではない。対応していない形は `ParquetReadError` の `kind` が `unsupported`、壊れたファイルは `invalid` で拒否する。

```typescript
import {
  numRows,
  readParquetColumns,
  readParquetFooter,
  readParquetVariants,
  timestampToDate,
} from "@shiguredo/ake/api";

// 既に取得済みの File または Blob
declare const file: Blob;

// Footer だけを読む。ファイル全体をメモリに載せない
const footer = await readParquetFooter(file);
console.log(footer.numRows, footer.columns);

// 行数だけを読む
const rows = await numRows(file);
console.log(rows);

// 指定した列だけを読む。指定しなかった列は展開しない
const result = await readParquetColumns(file, {
  columns: ["recorded_at", "scope", "room_id", "participant_id"],
  maxRows: 1_000_000,
  maxDecodedBytes: 256 * 1024 * 1024,
});

for (const column of result.columns) {
  if (column.type === "timestamp") {
    const first = column.values[0];
    if (first !== undefined) {
      console.log(column.name, timestampToDate(first));
    }
  }
}
```

#### Node.js から使う

Node.js 24 以上で使う。Node.js では `fetch` が `file://` を読めないため、配布物の Wasm を
自分で読み、`initWasm` に渡す。初期化は 1 回だけでよい。

```typescript
import { initWasm, readParquetColumns, wasmUrl } from "@shiguredo/ake/api";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

// bytes は読む対象の Parquet ファイルのバイト列
declare const bytes: Uint8Array;

// wasmUrl は Node.js では file:// URL になるため、パスに変換して読む
await initWasm(await readFile(fileURLToPath(wasmUrl)));

const result = await readParquetColumns(bytes, {
  columns: ["room_id", "kind"],
});
```

`readFile` が返す `Buffer` は、そのまま `initWasm` に渡せる。ブラウザでは
`readParquetFooter` などが配布物の Wasm を自分で読み込むため、`initWasm` を呼ぶ必要はない。

#### `readParquetFooter(source, options?)`

Footer のメタデータだけを読み、行数、行グループ数、行グループごとの行数、カラムの定義を返す。`source` が `Blob` の場合は、末尾の Footer と先頭の Magic Bytes だけを読む。ファイル全体をメモリに載せない。

`columns` の各要素は、カラム名、型、NULL を許容するかどうかに加えて、`fieldId`、`statistics`、Shredding した VARIANT の `shredding` を持つ。`fieldId` は Parquet に記録されたフィールド ID (`number`) であり、記録がなければ省略する。`shredding` は `{ name, type }` の並びで、Shredding しない VARIANT と VARIANT 以外のカラムでは省略する。`statistics` は `compressedBytes`、`numValues`、`nullCount`、`minValue`、`maxValue` を持つ。`minValue` と `maxValue` は Parquet の PLAIN エンコードのバイト列であり、統計情報を持てないカラム (VARIANT など) では `statistics` が `undefined` になる。

`options.maxFooterBytes` は Footer のメタデータのバイト数の上限である。既定は 16 MiB。`options.signal` で読み取りを中断できる。

`rowGroupRows` は行グループごとの行数である。`readParquetColumns` で `columns` を空にした場合も、この値を使って行グループの境界で行数を打ち切る。

#### `numRows(source, options?)`

Footer から行数だけを返す。`readParquetFooter` の糖衣である。`readParquetFooter` と
`numRows` は `maxFooterBytes` と `signal` だけを使い、`columns` / `maxRows` /
`maxDecodedBytes` / `maxPageBytes` / `maxBytes` は無視する。

#### `readParquetColumns(source, options?)`

指定した列を読み出す。戻り値は `{ numRows, columns, truncated }` である。`columns` の各要素は `{ name, type, values, validity? }` を持ち、要求した順に並ぶ。

- `columns` を省略すると、すべてのカラムを読む。VARIANT のカラムがある場合は、`kind` が `unsupportedColumn` の `ParquetReadError` を返す。読むカラムを明示すれば、VARIANT を避けて読める。
- `columns` に存在しない名前を指定すると、`kind` が `unknownColumn` の `ParquetReadError` を返す。
- `columns` に同じ名前を複数回指定した場合は、最初の 1 つだけを返す。
- `maxRows` は読み出す行数の上限である。既定は 1,000,000 行。行グループの境界で打ち切るため、最初の行グループが上限を超える場合は 1 行も読まずに `truncated: true` を返すことがある。
- `maxDecodedBytes` は 1 ファイルで読み出した値が占める推定バイト数の合計の上限である。既定は 256 MiB。ページの展開後のサイズではなく、文字列やバイト列の管理領域も含む。
- `maxPageBytes` は 1 ページの展開後のバイト数の上限である。既定は 16 MiB。既定値は既定のローグループ (256 KiB) を前提とする。より大きなバッチや `rowGroupTargetBytes` を使う場合は、書き込み側の最大ページ以上に上げる。
- `maxFooterBytes` は Footer のメタデータのバイト数の上限である。既定は 16 MiB。`readParquetColumns` と `numRows` でも使う。
- `maxBytes` はファイル全体のバイト数の上限である。既定は 128 MiB。上限を超える場合は、`kind` が `tooLarge` の `ParquetReadError` を返す。ファイルは JavaScript と Wasm の両方に保持されるため、実際のメモリはその約 2 倍になる。`columns` が空の場合も検査する。
- `signal` で読み取りを中断できる。共有する Wasm の初期化を待つ間に中断した場合は、初期化の成否にかかわらず待機後に中断理由を返す。初期化そのものと、開始済みの Wasm のデコードは中断できない。

値の型は次のとおりである。

| データ型 | `values` の型 |
| --- | --- |
| `boolean` | `Uint8Array` (0 が false、1 が true) |
| `int32` | `Int32Array` |
| `int64` | `BigInt64Array` |
| `float32` | `Float32Array` |
| `float64` | `Float64Array` |
| `string` | `string[]` |
| `binary` | `Uint8Array[]` |
| `timestamp` | `BigInt64Array` (UTC の 1970-01-01T00:00:00 からのマイクロ秒) |
| `date` | `Int32Array` (1970-01-01 からの日数) |
| `time` | `BigInt64Array` (真夜中からのマイクロ秒) |

NULL を許容するカラムは `validity` を持つ。0 が NULL である。NULL の行の `values` の要素は存在するが、内容は保存されていない。

#### `readParquetVariants(source, options)`

VARIANT のカラムを読み出す。`columns` に VARIANT のカラム名を 1 つ以上指定する。戻り値は `{ numRows, columns, truncated }` である。`columns` の各要素は `{ name, type: "variant", values }` を持ち、`values` は行ごとの JSON のテキストである。NULL を許容する VARIANT のカラムでは `validity` も持ち、行ごとの値が NULL かどうかを `0` で表す。SQL の NULL と JSON の `null` は `values` だけでは区別できないため、NULL を区別するには `validity` を見る。`maxRows` などの上限と `signal` は `readParquetColumns` と同じである。

VARIANT のカラムは `readParquetColumns` では列として読めない。Footer には `variant` として現れる。VARIANT を含めないよう `columns` を明示するか、`readParquetVariants` を使う。`readParquetVariants` は VARIANT を JSON のテキストとして返す。

#### エラー

`ParquetReadError` の `kind` で失敗の種類を判別できる。オプションの値が不正な場合は、
`ParquetReadError` ではなく `RangeError` を投げる。次のヘルパも用意している。

- `isUnsupportedParquetError(error)`: 未対応の形式
- `isInvalidParquetError(error)`: 壊れたファイル
- `isTooLargeParquetError(error)`: 読み取りの上限超過
- `isUnknownParquetColumnError(error)`: 存在しないカラム
- `isUnsupportedParquetColumnError(error)`: 存在するが読めないカラム

#### 読み取りの前提

確定済みの `.parquet` は、Footer まで書いてから rename して公開される。そのため、確定済みのファイルを読むだけならロックは不要である。ただし、ストアを開かずに読み取る場合は、読み取り中にコンパクションやリテンションでファイルが削除されることがある。読み取りに失敗した場合は、一覧を取り直してから再試行する。`.tmp` は読まないこと。コミット済みのファイルだけを読むことは、呼び出し側の責務である。

#### `timestampToDate(microseconds)`

UTC のマイクロ秒を `Date` にする。`Date` はミリ秒までしか表せないため、1 ms 未満は過去側へ切り下げられる。

## 関連ドキュメント

- [Ake リテンション仕様](RETENTION.md)
- [Ake 暗号化仕様](ENCRYPTION.md)
- [Ake SQL リファレンス](SQL.md)
- [ベンチマーク](BENCHMARK.md)
