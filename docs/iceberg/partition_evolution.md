# パーティションの変更 (Partition Evolution)

Ake は、テーブルの partition spec を実行中に変更できる。Iceberg の Partition Evolution に合わせて、古いデータファイルは作成時の spec のまま読み、新しい行は新しい spec で書く。

根拠: Apache Iceberg Table Spec の "Partition Evolution" 節と "Partition Specs" 節。仕様はバージョン付きだが、将来変更される可能性がある。

## spec の履歴

- テーブルは partition spec の履歴を持ち、spec ID は 0 から始まる連番である
- `alterPartition()` で新しい spec を履歴の末尾へ追加し、現在の spec ID を更新する。既存の spec と ID は変えない
- 既存のストアは spec 0 だけの履歴として扱う
- エンジンとカタログの両方が履歴を持つ。再オープン時は metadata.json の履歴をエンジンへ渡し、復旧で見つけたセグメントの spec ID と照合する
- 履歴に無い spec ID のセグメントがある場合は、テーブルの登録を拒否する

## 保存パス

spec ID をパーティションのディレクトリ名に含める。

- spec 0 は従来の形を保つ (`tables/<table>/p/<key>/`)
- spec 1 以降は `v<specId>_` の接頭辞を付ける (`tables/<table>/p/v1_t3600000.s_YWJj/`)
- 既存のコンポーネントの表現は `v` で始まらないため、接頭辞の有無で spec ID を一意に切り分けられる

連番は (spec ID, 複合キー) ごとに独立して進む。spec を変えた後も、古い spec の同じキーの連番を再利用しない。

## metadata.json

- `partition-specs` に履歴全体を spec ID の昇順で書く
- `default-spec-id` に現在の spec ID を書く
- `last-partition-id` には履歴のすべてのパーティションのフィールドの最大の field ID を書く。partition field ID はテーブル全体で一意であり、spec ID の昇順にフィールドの数だけ進める
- 行を追加しない変更でも、次の commit で metadata.json を新しい spec の履歴に更新する

## manifest

- manifest は spec ごとに分ける。1 つの manifest の中に、partition-spec-id の違うファイルを混ぜない
- 各 manifest のヘッダーの `partition-spec-id` と、partition フィールドの Avro の field ID は、その spec のものにする
- manifest list のエントリーの `partition_spec_id` と partition の要約は、manifest の spec に合わせる
- 追記のスナップショットは、前の版のデータ manifest を spec ごとにそのまま引き継ぎ、追加したファイルの manifest を spec ごとに加える
- Deletion Vectors の削除 manifest も spec ごとに分ける。削除ベクターは、参照するデータファイルの spec ID の manifest に載せる
- 追加したファイルの先頭の行 ID は、manifest の継承に頼らずファイルごとに明示する。spec ごとに manifest を分けると、行 ID が manifest の中で連続しなくなるためである

## 保持期間

保持期間を適用できるのは、履歴のすべての spec が受け付けた時刻の時間 transform 1 フィールドだけのときである。過去の spec が値 transform を含む場合、そのデータの期限をパーティションの開始時刻だけでは決められないため、変更も再オープンも拒否する。
