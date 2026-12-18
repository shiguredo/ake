// ブラウザのリモート結合テストで window に公開する API の型。
//
// Playwright のスペック (Node.js) とテストページ (ブラウザ) の両方から参照する。
// page.evaluate() を通して受け渡すため、引数と戻り値は構造化複製できる値だけにする。
// bigint は文字列にして返す。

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
  /** カタログの URI */
  readonly uri: string;
  /** warehouse の指定 */
  readonly warehouse: string;
  /** Bearer トークン */
  readonly token: string;
  /** 対象の名前空間 */
  readonly namespace: readonly string[];
  /** 対象のテーブル */
  readonly table: string;
  /** updateTable で送る Idempotency-Key。省略した場合は送らない */
  readonly idempotencyKey?: string;
}

/** ブラウザから S3 Tables を操作するための設定 */
export interface BrowserS3TablesConfig {
  /** S3 Tables 管理 API のベース URL */
  readonly managementEndpoint: string;
  /** S3 Tables の Iceberg REST の URL */
  readonly restUri: string;
  /** SigV4 のリージョン */
  readonly region: string;
  /** アクセスキー ID */
  readonly accessKeyId: string;
  /** シークレットアクセスキー */
  readonly secretAccessKey: string;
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
  /** v3 テーブルの作成を拒否した HTTP 応答 */
  readonly status: number;
  readonly message: string;
}

/** ブラウザからローカルのテーブルをリモートへ push する設定 */
export interface BrowserPushConfig {
  /** ローカルのストアのディレクトリ */
  readonly directory: string;
  /** ローカルのテーブル名 */
  readonly localTable: string;
  /** S3 互換 API のエンドポイント */
  readonly storageEndpoint: string;
  /** S3 の SigV4 のリージョン */
  readonly region: string;
  /** S3 のアクセスキー ID */
  readonly accessKeyId: string;
  /** S3 のシークレットアクセスキー */
  readonly secretAccessKey: string;
  /** Iceberg REST Catalog の URL */
  readonly catalogUri: string;
  /** カタログの warehouse */
  readonly warehouse: string;
  /** カタログの Bearer トークン */
  readonly token: string;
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
  /** リモートのテーブルの UUID */
  readonly tableUuid: string;
  /** リモートのテーブルの場所 */
  readonly location: string;
  /** 最初の push が失敗したときのエラー。失敗しなかった場合は undefined */
  readonly firstError?: string;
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
  /** テーブルバケットと名前空間を作り、v3 の作成要求に対する応答を返す */
  readonly s3TablesCreate: (config: BrowserS3TablesConfig) => Promise<BrowserS3TablesResult>;
  /** ローカルのテーブルを 3 回 push し、初回作成、更新、同じスナップショットの再 push を確かめる */
  readonly pushLocalTable: (config: BrowserPushConfig) => Promise<BrowserPushResult>;
  /** 既存のストアを開き直し、データを追加せずに push する */
  readonly pushUnchangedTable: (config: BrowserPushConfig) => Promise<string>;
}

declare global {
  interface Window {
    remoteAkeTest: RemoteAkeTestApi;
  }
}
