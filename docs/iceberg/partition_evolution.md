# パーティションの変更 (Partition Evolution)

Ake は、テーブルの partition spec を実行中に変更できる。Iceberg の Partition Evolution に合わせて、古いデータファイルは作成時の spec のまま読み、新しい行は新しい spec で書く。

根拠: Apache Iceberg Table Spec の "Partition Evolution" 節と "Partition Specs" 節。仕様はバージョン付きだが、将来変更される可能性がある。

## spec の履歴

- テーブルは partition spec の履歴を持ち、spec ID は 0 から始まる連番である
- `alterPartition()` で新しい spec を履歴の末尾へ追加し、現在の spec ID を更新する。履歴に同じフィールドの並びの spec が既にある場合は、追加せずに `default-spec-id` をその spec へ切り替える。既存の spec と ID は変えない
- 既存のストアは spec 0 だけの履歴として扱う
- 初回の commit より前は spec を変更できない。カタログに履歴が無い状態で spec を増やすと、再起動後に復旧したセグメントの spec ID を説明できず、テーブルを登録できないためである
- エンジンとカタログの両方が履歴を持つ。再オープン時は metadata.json の履歴をエンジンへ渡し、復旧で見つけたセグメントの spec ID と照合する
- 履歴に無い spec ID のセグメントがある場合は、テーブルの登録を拒否する

## 複数のタブ

- 同じストアを開いたタブは、SharedWorker の 1 つのエンジンを共有する。タブは、登録したテーブルの spec の履歴をメモリにも持つ
- commit、`deleteWhere()`、`compact()`、リテンションの公開の前に、カタログの最新の metadata.json から履歴を読み直す。別のタブが公開した spec を、古い履歴のまま metadata.json に書かないためである
- 読み直した履歴とメモリの履歴は、共通の先頭部分が一致しなければならない。どちらかが長い場合は長いほうを使う。同じ長さの場合は、このタブがまだ公開していない変更があればメモリ上の現在の spec を、無ければカタログの現在の spec を優先する。A→B→A のように履歴の長さを変えずに現在の spec だけを戻した変更も、commit で `default-spec-id` に反映する
- `alterPartition()` は、エンジンを変更する前に、エンジンの履歴とメモリの履歴を照合する。別のタブが spec を変更してまだ公開していない場合は、エンジンを変更せずに `PartitionSpecMismatchError` にする。孤立した spec をエンジンに残すと、以後のどのタブの commit も、セグメントのパスの spec ID を metadata.json の履歴で説明できずに失敗するためである
- 別のタブがカラムを追加して公開した後は、カタログの現在のスキーマで履歴を検証し、必要ならメモリのスキーマもカタログに合わせる。古いスキーマで検証すると、追加したカラムで作られた spec を恒久的に拒否してしまう

## 保存パス

spec ID をパーティションのディレクトリ名に含める。

- spec 0 は従来の形を保つ (`tables/<table>/p/<key>/`)
- spec 1 以降は `v<specId>_` の接頭辞を付ける (`tables/<table>/p/v1_t3600000.s_YWJj/`)
- 既存のコンポーネントの表現は `v` で始まらないため、接頭辞の有無で spec ID を一意に切り分けられる

連番は (spec ID, 複合キー) ごとに独立して進む。spec を変えた後も、古い spec の同じキーの連番を再利用しない。

## metadata.json

- `partition-specs` に履歴全体を spec ID の昇順で書く
- `default-spec-id` に現在の spec ID を書く
- `source-id` は変換元のカラムの field ID である。時間 transform では `_ake_partition_start` の ID を使う。変換結果を識別する `field-id` は、カラムの ID とは別に採番する
- `last-partition-id` には履歴のすべてのパーティションのフィールドの最大の field ID を書く。partition field ID はテーブル全体で一意であり、同じソースと transform のフィールドは履歴で先に使った ID を再利用し、新しいフィールドだけ最後の ID の次から採番する
- partition spec のフィールド名は、ユーザーのカラム名ではなく field ID から作る `_ake_partition_<field-id>` である。Avro の識別子規則を満たさないカラム名 (非 ASCII やハイフンを含む名前) を manifest に書かないためである
- 行を追加しない変更でも、次の commit で metadata.json を新しい spec の履歴に更新する

## manifest

- manifest は spec ごとに分ける。1 つの manifest の中に、partition-spec-id の違うファイルを混ぜない
- 各 manifest のヘッダーの `partition-spec-id` と、partition フィールドの Avro の field ID は、その spec のものにする
- manifest list のエントリーの `partition_spec_id` と partition の要約は、manifest の spec に合わせる
- 追記のスナップショットは、前の版のデータ manifest を spec ごとにそのまま引き継ぎ、追加したファイルの manifest を spec ごとに加える
- Deletion Vectors の削除 manifest も spec ごとに分ける。削除ベクターは、参照するデータファイルの spec ID の manifest に載せる
- 追加したファイルの先頭の行 ID は、manifest の継承に頼らずファイルごとに明示する。spec ごとに manifest を分けると、行 ID が manifest の中で連続しなくなるためである

## 保持期間

保持期間は、時間 transform のフィールドを持つ spec に適用する。時間 transform と値 transform の複合フィールドの spec でも、時間 transform のウィンドウの終了で期限を決められるため、保持期間と併用できる。値 transform だけの spec は受け付けた時刻を持たないため、時間では期限切れにならない。保持期間が、履歴のどの spec の時間 transform のウィンドウの幅よりも短い場合は、変更も再オープンも拒否する。
