// ブラウザのリモート結合テストで window に公開する API の型。
//
// Playwright のスペック (Node.js) とテストページ (ブラウザ) の両方から参照する。
// page.evaluate() を通して受け渡すため、引数と戻り値は構造化複製できる値だけにする。
// bigint は文字列にして返す。

import type { IntegrationCatalog } from "../tests/integration/catalog.ts";
import type { IntegrationS3Tables } from "../tests/integration/support.ts";

/** ブラウザから S3 クライアントを作るための設定 */
export interface BrowserS3Config {
  /** S3 互換 API のエンドポイント */
  readonly endpoint: string;
  /** SigV4 のリージョン */
  readonly region: string;
  /** アクセスキー ID */
  readonly accessKeyId: string;
  /** シークレットアクセスキー */
  readonly secretAccessKey: string;
}

/** ブラウザから REST Catalog クライアントを作るための設定 */
export interface BrowserRestConfig {
  /** 接続先とカタログごとの認証情報 */
  readonly catalog: IntegrationCatalog;
  /** 対象の名前空間 */
  readonly namespace: readonly string[];
  /** 対象のテーブル */
  readonly table: string;
}

/** ブラウザから S3 Tables を操作するための設定 */
export interface BrowserS3TablesConfig extends IntegrationS3Tables {
  /** S3 Tables の Iceberg REST の URL */
  readonly restUri: string;
  /** 作るテーブルバケット */
  readonly bucket: string;
  /** 作る名前空間 */
  readonly namespace: readonly string[];
  /** 作るテーブル */
  readonly table: string;
}

/** S3 のブラウザテストの結果 */
export interface BrowserS3Result {
  /** Uint8Array で PUT したオブジェクトの大きさ */
  readonly bytesSize: string;
  /** Blob で PUT したオブジェクトの大きさ */
  readonly blobSize: string;
}

/** REST Catalog のブラウザテストの結果 */
export interface BrowserRestResult {
  /** 名前空間が最初から存在したか */
  readonly namespaceExisted: boolean;
  /** 名前空間を作った後に存在するか */
  readonly namespaceExistsAfter: boolean;
  /** 作成したテーブルの UUID */
  readonly tableUuid: string;
  /** 更新したプロパティの値 */
  readonly property: string;
}

/** 既存の REST Catalog テーブルを更新した結果 */
export interface BrowserRestUpdateResult {
  /** 読み込んだテーブルの UUID */
  readonly tableUuid: string;
  /** 更新したプロパティの値 */
  readonly property: string;
}

/** S3 Tables のブラウザテストの結果 */
export interface BrowserS3TablesResult {
  /** 作ったテーブルバケットの ARN */
  readonly bucketArn: string;
  /** 作成後に読み直したテーブルのフォーマットバージョン */
  readonly formatVersion: number;
}

/** ブラウザからローカルのテーブルをリモートへ push する設定 */
export interface BrowserPushConfig {
  /** ローカルのストアのディレクトリ */
  readonly directory: string;
  /** ローカルのテーブル名 */
  readonly localTable: string;
  /** データファイルと manifest の書き込み先 */
  readonly storage: BrowserS3Config;
  /** 接続先とカタログごとの認証情報 */
  readonly catalog: IntegrationCatalog;
  /** 書き込み先の名前空間 */
  readonly namespace: readonly string[];
  /** 書き込み先のテーブル名 */
  readonly remoteTable: string;
  /** リモートのストアのルート。省略した場合はカタログが保存先を決める */
  readonly storePath?: string;
  /** 最初に書く行の id。省略した場合は 1 */
  readonly firstId?: number;
  /** 次に書く行の id。省略した場合は 2 */
  readonly secondId?: number;
  /** 合成列の ID が決まってから label を追加して、列の並びと ID の順序を変える */
  readonly addLabelColumn?: boolean;
  /** 最初の push が失敗したら、同じスナップショットでもう一度 push するか */
  readonly retryFirstPush?: boolean;
}

/** ブラウザから行った 1 回分の push の結果 */
export interface BrowserPushStepResult {
  /** テーブルを新しく作ったか */
  readonly created: boolean;
  /** push したローカルのスナップショット ID */
  readonly localSnapshotId: string;
  /** commit したリモートのスナップショット ID */
  readonly remoteSnapshotId: string;
}

/** ブラウザから 3 回 push した結果 */
export interface BrowserPushResult {
  /** 1 回目の push */
  readonly first: BrowserPushStepResult;
  /** 2 回目の push */
  readonly second: BrowserPushStepResult;
  /** 同じスナップショットをもう一度 push した結果 */
  readonly third: BrowserPushStepResult;
  /** push 後のローカルの metadata から読み直した列順の field ID */
  readonly localFieldIds: readonly number[];
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
  /** 最初の push が失敗したときのエラー。失敗しなかった場合は undefined */
  readonly firstError?: string;
}

/** partition spec のフィールド 1 つ分の値 */
export interface BrowserPartitionFieldResult {
  /** 変換元の列の field ID */
  readonly sourceId: number;
  /** パーティションのフィールドの field ID */
  readonly fieldId: number;
  /** パーティションのフィールドの名前 */
  readonly name: string;
  /** transform の名前 */
  readonly transform: string;
}

/** ブラウザから複合 partition のテーブルを push した結果 */
export interface BrowserPartitionedPushResult {
  /** 1 回分の push の結果 */
  readonly step: BrowserPushStepResult;
  /** push 後のローカルの metadata から読み直した列順の field ID */
  readonly localFieldIds: readonly number[];
  /** push 後のローカルの metadata にある既定の partition spec */
  readonly localPartitionSpec: {
    readonly specId: number;
    readonly fields: readonly BrowserPartitionFieldResult[];
  };
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
}

/** ブラウザから JSON テーブルを 2 回 push した結果 */
export interface BrowserJsonPushResult {
  /** 1 回目の push */
  readonly first: BrowserPushStepResult;
  /** 2 回目の push */
  readonly second: BrowserPushStepResult;
  /** push 後のローカルの metadata から読み直した列順の field ID */
  readonly localFieldIds: readonly number[];
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
}

/** 確定した拒否を受けた後に push し直した結果 */
export interface BrowserRejectedCommitResult {
  /** 最初の push が返したエラー */
  readonly firstError: string;
  /** 2 回目の push の結果 */
  readonly second: BrowserPushStepResult;
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
}

/** 増分 push が失敗した後に push し直した結果 */
export interface BrowserIncrementalPushResult {
  /** 最初の push の結果 */
  readonly first: BrowserPushStepResult;
  /** 増分 push が返したエラー */
  readonly error: string;
  /** 失敗後に push し直した結果 */
  readonly second: BrowserPushStepResult;
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
}

/** コンパクションでファイルを置き換えた後に push した結果 */
export interface BrowserCompactPushResult {
  /** 最初の push の結果 */
  readonly first: BrowserPushStepResult;
  /** コンパクション後の push が返したエラー。失敗しなかった場合は none */
  readonly error: string;
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
}

/** ブラウザのリモート結合テストで使う API */
export interface RemoteAkeTestApi {
  /** S3 クライアントで Uint8Array と Blob を PUT し、HEAD で大きさを返す */
  readonly s3PutAndHead: (
    config: BrowserS3Config,
    uri: string,
    text: string,
  ) => Promise<BrowserS3Result>;
  /** REST Catalog で名前空間とテーブルを作り、プロパティを更新する */
  readonly restRoundTrip: (config: BrowserRestConfig) => Promise<BrowserRestResult>;
  /** REST Catalog の既存テーブルを読み込み、プロパティを更新する */
  readonly restUpdateExisting: (config: BrowserRestConfig) => Promise<BrowserRestUpdateResult>;
  /** テーブルバケットと名前空間を作り、v3 テーブルを作成して読み直す */
  readonly s3TablesCreate: (config: BrowserS3TablesConfig) => Promise<BrowserS3TablesResult>;
  /** ローカルのテーブルを 3 回 push し、初回作成、更新、同じスナップショットの再 push を確かめる */
  readonly pushLocalTable: (config: BrowserPushConfig) => Promise<BrowserPushResult>;
  /** 1 行を追記して 1 回だけ push し、送信結果とローカルから読み直した最新の ID を返す */
  readonly pushRow: (
    config: BrowserPushConfig,
    row: { readonly id: number; readonly label: string },
  ) => Promise<BrowserPushStepResult & { readonly currentLocalSnapshotId: string }>;
  /** 既存のストアを開き直し、データを追加せずに push する */
  readonly pushUnchangedTable: (config: BrowserPushConfig) => Promise<string>;
  /** 宛先の push 状態を消して初期化する */
  readonly initializePushState: (config: BrowserPushConfig) => Promise<void>;
  /** 閉じたストアで initializePushState を呼んだときのエラーを返す */
  readonly initializePushStateClosed: (config: BrowserPushConfig) => Promise<string>;
  /** 不正な対象指定で initializePushState を呼んだときの項目ごとのエラーを返す */
  readonly initializePushStateInvalid: (
    config: BrowserPushConfig,
  ) => Promise<Readonly<Record<string, string>>>;
  /** このディレクトリの保存済み push 状態を、検証に通らない旧形式の記録へ書き換える */
  readonly writeLegacyPushState: (config: BrowserPushConfig) => Promise<void>;
  /** 現在の push 状態を、接続先の末尾スラッシュ付きの旧キーへ移す */
  readonly movePushStateToLegacyKey: (config: BrowserPushConfig) => Promise<void>;
  /** 同じスナップショットを並行して初回 push し、両方のリモートのスナップショット ID を返す */
  readonly pushConcurrently: (config: BrowserPushConfig) => Promise<readonly [string, string]>;
  /** 複合 partition のテーブルを push し、ローカルの既定の partition spec と結果を返す */
  readonly pushPartitionedTable: (
    config: BrowserPushConfig,
  ) => Promise<BrowserPartitionedPushResult>;
  /** JSON テーブルを 2 回 push し、結果とローカルの field ID を返す */
  readonly pushJsonTable: (config: BrowserPushConfig) => Promise<BrowserJsonPushResult>;
  /** 最初の push がカタログに拒否された後で push し直し、最初のエラーと 2 回目の結果を返す */
  readonly pushAfterRejectedCommit: (
    config: BrowserPushConfig,
  ) => Promise<BrowserRejectedCommitResult>;
  /** 初回 push の後に追記し、増分 push が拒否された後で push し直す */
  readonly pushAfterRejectedIncremental: (
    config: BrowserPushConfig,
  ) => Promise<BrowserIncrementalPushResult>;
  /** 初回 push の後に追記し、増分 push の応答を失った後で再送する */
  readonly retryIncrementalPush: (
    config: BrowserPushConfig,
  ) => Promise<BrowserIncrementalPushResult>;
  /** 初回 push の後にファイルをコンパクションで置き換え、次の push のエラーを返す */
  readonly pushThenCompact: (config: BrowserPushConfig) => Promise<BrowserCompactPushResult>;
  /** ローカルのストアとカタログと push 状態を破棄する */
  readonly destroyStore: (directory: string) => Promise<void>;
  /** ディレクトリに属する push 状態のキーを返す */
  readonly listPushStateKeys: (directory: string) => Promise<readonly string[]>;
  /** push 状態のすべてのキーを返す */
  readonly listAllPushStateKeys: () => Promise<readonly string[]>;
  /** 状態として読めない記録を、指定したキーで保存する */
  readonly writeInvalidPushState: (key: string) => Promise<void>;
}

declare global {
  interface Window {
    remoteAkeTest: RemoteAkeTestApi;
  }
}
