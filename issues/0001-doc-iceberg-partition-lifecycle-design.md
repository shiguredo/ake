# Iceberg のパーティション、時間型、データライフサイクルの統合設計書を作成する

- Created: 2026-12-27
- Completed: {YYYY-MM-DD}
- Branch: feature/add-iceberg-partition-lifecycle-design
- Polished: {YYYY-MM-DD}

## 目的

遅れて届いたイベントを発生日で配置しても、遅れた分だけ保持期間が短くならないようにする。
たとえば、昨日発生して今日届いたイベントは `day(event_at)` で昨日の分に配置し、保持期間は今日の取り込みウィンドウの終了時刻から数える。

設計と並行して、遅れて届いた行の書き込み、削除、読み取りを試作と E2E で確かめる。
その結果をもとに、Iceberg v3 の partition spec を基準として、配置、リテンション、コンパクション、行の削除、SQL がそれぞれどの情報を使うかを 1 本の設計書にまとめる。

## 現状

- `js/src/partition.ts` の `validatePartition()` と `validatePartitionField()` は、時間 transform を最大 1 つに制限し、アプリケーションが定義したカラムを変換元として受け付けない。これは Iceberg v3 ではなく Ake の制約である
- `js/src/iceberg/catalog_schema.ts` の `partitionHistoryOfMetadata()` は、合成カラム `_ake_partition_start` を変換元とする時間 transform を、`column` を省略した定義に復元する。アプリケーションが定義したカラムの時間 transform は復元できない
- `ake/src/engine.rs` の `Engine::append_composite()` は、時間 transform があればウィンドウの開始時刻を、値 transform だけならバッチを受け付けた論理時刻を `_ake_partition_start` に書く
- `ake-sql-wasm/src/lib.rs` の `parse_schema()` は、入力スキーマの型名 `timestamp` と `timestamptz` をどちらも SQL の `TIMESTAMPTZ` として扱う。JS の `timestamp` は Iceberg の `timestamptz` として保存する。`DATE` と `TIME` は保存できるが、タイムゾーンを持たない `TIMESTAMP` は保存できない

## 試作と検証

### 現行の API で確認したこと

`js/tests/iceberg_retention.test.ts` で、発生時刻から求めた UTC の発生日を `event_day` として渡し、`hour`、`identity(event_day)`、`identity(region)` を組み合わせた。実際に Wasm エンジンで Parquet を書き、Iceberg メタデータから復元した spec とカタログを使って削除候補を調べた。

- UTC の 10 時台に取り込んだ 4 行は、昨日の 2 地域分と今日の 1 地域分の 3 ファイルに分かれた。11 時台には、発生日も地域も 10 時台の行と同じでも別の 1 ファイルになった
- 保持期間を 24 時間にすると、翌日 11 時の 1 ミリ秒前は 0 ファイル、11 時ちょうどは 10 時台の 3 ファイル、12 時は全 4 ファイルが期限切れになった。容量による削除候補も、当日 11 時の時点で 10 時台の 3 ファイルをまとめて選んだ
- 現行の `partitionWindowOf()` は複合キーのパスだけでは取り込み開始時刻を取得できない。カタログの `partitionStartMs` がなければ、期限を判定できなかった

### 将来の spec で確認したこと

同じテストファイルで、公開 API を通さずに `day(event_at)` を含む spec を保持判定に渡した。従来は時間 transform の数だけを見ていたため、発生日だけならそれを期限の基準にし、取り込み用の `hour` と併用すると期限を求められなかった。

`js/src/iceberg/retention.ts` の `ingestionTimeTransformOf()` で、`column` を省略した時間 transform だけを取り込み用とみなすと、この 2 件を区別できた。発生日と取り込み単位がともに `day` の場合も、書き込み時の spec で終了時刻を求められた。`day(event_at)` を指定して書き込み、履歴を復元する機能はまだない。

### ブラウザで確認すること

`js/e2e-tests/iceberg_main.ts` の `lateEventRetentionScenario()` と `js/e2e-tests/iceberg.spec.ts` に、現行の `identity(event_day)` を使う E2E を追加した。過去、当日、未来、NULL の発生時刻を含む行を使い、削除前、`deleteWhere()` 後、コンパクション後、翌日の 10 時半、11 時半、12 時半の 6 段階で `read()`、Ake SQL、DuckDB の結果を比較する。統合後は Parquet を直接読み、削除ベクターを適用する前の行の配置も確認する。

GitHub Actions では未実行。ローカルで確認したのはファイルの配置と削除候補の判定までで、ブラウザでの削除後の読み取りや物理ファイルの回収は未確認である。

## 設計方針

### 満たす要件

各パーティションフィールドを変換元の field ID と transform の組で定義する。
取り込み時刻を一定の単位で区切った区間を取り込みウィンドウと呼ぶ。
取り込みウィンドウを定めるフィールドは spec ごとに 0 個または 1 個とする。発生時刻の時間 transform はこの数に含めない。
たとえば、取り込み時刻を区切る `hour` と、発生日の `day(event_at)`、地域の `identity(region)` を併用できるようにする。

| 操作 | 判定の単位 | 守ること |
| --- | --- | --- |
| 配置 | 書き込み時の spec の全パーティション値 | Ake が行を振り分け、1 つのデータファイルには全パーティション値が一致する行だけを書く |
| 保持期限の判定 | テーブル、spec ID、取り込みウィンドウ | 書き込み時の spec で求めたウィンドウの終了時刻に `maxAgeMs` を加える |
| 容量超過時の削除 | テーブル、spec ID、取り込みウィンドウ | 発生日や地域で分かれたパーティションもウィンドウごとにまとめて削除する |
| コンパクション | テーブル、spec ID、型付きの全パーティション値 | すべてが一致する範囲でのみファイルをまとめ、行 ID、最終更新の連番、Deletion Vectors による削除結果、保持期限を維持する |

- 取り込みウィンドウのない spec は、`day(event_at)` を含んでいても `maxAgeMs` と `maxBytes` による削除の対象にしない
- `TIMESTAMP` と `TIMESTAMPTZ` を保存層から区別する
- 旧 Ake の保存形式、旧名、旧 API との互換性や移行は対象外とし、旧ストアは変更せずに拒否する。新形式内の Schema Evolution と Partition Evolution は維持する
- Ake SQL の読み取り対象は Ake が生成した Iceberg に限る。DuckDB からその Iceberg を読めることは維持する。DuckDB が生成した Parquet の取り込みは対象外とする

### 設計書で比較して決めること

- 各ファイルの書き込み時の spec で、取り込み用のフィールドをどう識別するか。取り込み時刻と発生時刻の両方に `day` を使う場合や、spec の変更で取り込み用のフィールドがなくなる場合も比較する
- イベントの発生時刻、バッチを受け付けた論理時刻、取り込みウィンドウの開始時刻のうち、何を保存し、何を spec とパーティション値から導出するか。追記先を明示する場合や受け付けた時刻が不明な場合も含め、システムカラムの数、名前、型、公開範囲を決める
- `DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMPTZ` を Rust、TypeScript、Parquet、Iceberg、SQL でどう対応付けるか。型ごとに精度、値域、NULL の扱い、対応する transform と制限の理由を示す

## 完了条件

以下の例を試作とテストで検証し、E2E は GitHub Actions で実行する。`docs/iceberg/partition_lifecycle.md` に期待結果と実測の差、未検証の点、各案の比較、採用案とその理由を記載する。アプリケーションで発生日を計算した結果と、`day(event_at)` 自体の検証結果は区別する。

- 保持期間が 24 時間で取り込み単位が `hour` の場合、過去の同じ日に発生したイベントを UTC の 10 時台と 11 時台に取り込むと、期限はそれぞれ翌日 11 時と 12 時になる。発生時刻が未来や NULL でも期限は変わらない
- `day(event_at)` と `identity(region)` を併用し、同じ取り込みウィンドウに発生日または地域が異なる行を取り込む。別々のパーティションに配置し、まとめてコンパクションせず、同時に保持期限を迎える
- 取り込み単位を `hour` から `day` に変更し、どちらのウィンドウも UTC の同じ日付の 0 時に始まる場合、終了時刻は変更前が当日 1 時、変更後が翌日 0 時になる
- 復旧直後の猶予が過ぎていれば、保持期限の直前は時間による削除の対象にならず、期限に達した時点で対象になる。読み取り中のファイルは新しい版を公開しても回収しない
- 期限切れの分を除いても `maxBytes` を超える場合、復旧直後の猶予を待たず、完了済みの取り込みウィンドウのうち終了時刻が最も早いものを 1 回の保守で 1 つだけ削除する。現在と未来のウィンドウは残す
- `day(event_at)` だけで配置したデータは、発生日から保持期間を過ぎても、容量の上限を超えても削除しない
- `deleteWhere()` の後にコンパクションしても削除した行が復活しない。各操作後に `read()`、Ake SQL、DuckDB で同じ Iceberg スナップショットを読み、アプリケーションがスカラーテーブルに定義したカラムの値と行数が一致する

保持期限への到達、削除を反映した版の公開、GC によるファイルの回収を区別し、読み取り中の保護、複数タブと復旧、追記専用の `push()`、SQL の統計による枝刈りへの影響を整理する。
ブラウザ上のファイル数、同時に開くパーティション数、メモリ使用量、保存容量の評価方法と、実装の分け方を示す。

試作のどの部分を採用するかは検証結果と設計書を合わせてレビューし、正式な実装の issue はその後に分けて起票する。
