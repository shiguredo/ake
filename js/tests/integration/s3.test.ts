// S3 互換オブジェクトクライアントを、実際の S3 互換サービスで確かめる結合テスト。
//
// 通常の単体テストからは外し、GitHub Actions で実サービスを起動して実行する。
// 接続情報は環境変数で渡す。サービスや認証情報の用意は CI のジョブが行う。

import { randomUUID } from "node:crypto";

import { assert, test } from "vite-plus/test";

import { S3ClientError, S3ObjectClient } from "../../src/remote/s3.ts";
import { ensureBucket, environmentOf } from "./support.ts";

/** 結合テストで使う S3 互換サービスの接続情報 */
const ENDPOINT = environmentOf("AKE_REMOTE_S3_ENDPOINT");
const REGION = environmentOf("AKE_REMOTE_S3_REGION");
const BUCKET = environmentOf("AKE_REMOTE_S3_BUCKET");
const ACCESS_KEY_ID = environmentOf("AKE_REMOTE_S3_ACCESS_KEY_ID");
const SECRET_ACCESS_KEY = environmentOf("AKE_REMOTE_S3_SECRET_ACCESS_KEY");

/** テスト用のバケットを作るための接続情報 */
const TEST_BUCKET = {
  endpoint: ENDPOINT,
  region: REGION,
  bucket: BUCKET,
  accessKeyId: ACCESS_KEY_ID,
  secretAccessKey: SECRET_ACCESS_KEY,
};

/** 指定した認証情報で S3 クライアントを作る */
function storeWith(accessKeyId: string, secretAccessKey: string): S3ObjectClient {
  return new S3ObjectClient({
    endpoint: ENDPOINT,
    region: REGION,
    credentials: { accessKeyId, secretAccessKey },
  });
}

/** 失敗した操作から S3ClientError を取り出す */
async function s3ErrorOf(operation: Promise<unknown>): Promise<S3ClientError> {
  try {
    await operation;
  } catch (error) {
    if (error instanceof S3ClientError) {
      return error;
    }
    throw error;
  }
  throw new Error("S3 operation must fail");
}

test("実サービスへ Uint8Array と Blob を PUT し、HEAD で大きさを確かめる", async () => {
  await ensureBucket(TEST_BUCKET);
  const store = storeWith(ACCESS_KEY_ID, SECRET_ACCESS_KEY);
  const prefix = `integration/${randomUUID()}`;
  const bytes = new TextEncoder().encode("ake integration bytes");
  const bytesUri = `s3://${BUCKET}/${prefix}/bytes.bin`;
  await store.put(bytesUri, bytes);
  assert.deepEqual(await store.head(bytesUri), { size: BigInt(bytes.byteLength) });

  const blob = new Blob(["ake integration blob"]);
  const blobUri = `s3://${BUCKET}/${prefix}/blob.bin`;
  await store.put(blobUri, blob, { contentType: "application/octet-stream" });
  assert.deepEqual(await store.head(blobUri), { size: BigInt(blob.size) });

  // UNSIGNED-PAYLOAD と SHA-256 の両方の経路を確かめる。
  const unsignedUri = `s3://${BUCKET}/${prefix}/unsigned.bin`;
  await store.put(unsignedUri, bytes, { payloadHash: "unsigned" });
  assert.deepEqual(await store.head(unsignedUri), { size: BigInt(bytes.byteLength) });
  const hashedUri = `s3://${BUCKET}/${prefix}/hashed.bin`;
  await store.put(hashedUri, blob, { payloadHash: "sha256" });
  assert.deepEqual(await store.head(hashedUri), { size: BigInt(blob.size) });
});

test("存在しないオブジェクトの HEAD は undefined になる", async () => {
  await ensureBucket(TEST_BUCKET);
  const store = storeWith(ACCESS_KEY_ID, SECRET_ACCESS_KEY);
  const missingUri = `s3://${BUCKET}/integration/${randomUUID()}/missing.bin`;
  assert.isUndefined(await store.head(missingUri));
});

test("PUT したオブジェクトを GET で読み、存在しないオブジェクトは undefined になる", async () => {
  await ensureBucket(TEST_BUCKET);
  const store = storeWith(ACCESS_KEY_ID, SECRET_ACCESS_KEY);
  const prefix = `integration/${randomUUID()}`;
  const bytes = new TextEncoder().encode("ake integration get");
  const uri = `s3://${BUCKET}/${prefix}/get.bin`;
  await store.put(uri, bytes);
  assert.deepEqual(await store.get(uri), bytes);
  assert.isUndefined(await store.get(`s3://${BUCKET}/${prefix}/missing.bin`));
});

test("認証情報が正しくない PUT は S3ClientError になる", async () => {
  await ensureBucket(TEST_BUCKET);
  const store = storeWith("ake-integration-wrong-access-key", "ake-integration-wrong-secret");
  const uri = `s3://${BUCKET}/integration/${randomUUID()}/denied.bin`;
  const error = await s3ErrorOf(store.put(uri, new Uint8Array([1])));
  assert.equal(error.status, 403);
  assert.isString(error.code);
});
