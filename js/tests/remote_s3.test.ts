// S3 互換オブジェクトクライアントの、URL とロケーションの組み立てを確かめる
// 単体テスト。実際の S3 への送信は結合テストで確認する。

import { assert, test } from "vite-plus/test";

import { parseS3Uri, S3ObjectClient, s3ObjectUrlOf } from "../src/remote/s3.ts";

test("s3:// のロケーションからバケットとキーを取り出す", () => {
  assert.deepEqual(parseS3Uri("s3://bucket/prefix/file.parquet"), {
    bucket: "bucket",
    key: "prefix/file.parquet",
  });
  assert.deepEqual(parseS3Uri("s3://bucket/file"), { bucket: "bucket", key: "file" });
});

test("壊れた s3:// のロケーションを拒否する", () => {
  assert.throws(() => {
    parseS3Uri("https://bucket/key");
  }, TypeError);
  assert.throws(() => {
    parseS3Uri("s3://bucket");
  }, TypeError);
  assert.throws(() => {
    parseS3Uri("s3:///key");
  }, TypeError);
  assert.throws(() => {
    parseS3Uri("s3://bucket/");
  }, TypeError);
});

test("パス形式ではバケットをパスに入れ、キーの各セグメントをエンコードする", () => {
  assert.equal(
    s3ObjectUrlOf("https://s3.example.com", "path", {
      bucket: "bucket",
      key: "table/あ file!.parquet",
    }),
    "https://s3.example.com/bucket/table/%E3%81%82%20file%21.parquet",
  );
});

test("仮想ホスト形式ではバケットをホスト名の先頭に付ける", () => {
  assert.equal(
    s3ObjectUrlOf("https://s3.example.com/base/", "virtual", {
      bucket: "bucket",
      key: "table/file.parquet",
    }),
    "https://bucket.s3.example.com/base/table/file.parquet",
  );
});

test("エンドポイントのパスの後ろにオブジェクトを置く", () => {
  assert.equal(
    s3ObjectUrlOf("https://s3.example.com/base/", "path", {
      bucket: "bucket",
      key: "file.parquet",
    }),
    "https://s3.example.com/base/bucket/file.parquet",
  );
});

test("キーのパーセント文字を二重に解釈しない", () => {
  assert.equal(
    s3ObjectUrlOf("https://s3.example.com", "path", {
      bucket: "bucket",
      key: "100%/file.parquet",
    }),
    "https://s3.example.com/bucket/100%25/file.parquet",
  );
});

test("http と https 以外のエンドポイントを拒否する", () => {
  assert.throws(() => {
    const store = new S3ObjectClient({
      endpoint: "ftp://s3.example.com",
      region: "us-east-1",
      credentials: {
        accessKeyId: "AKIAIOSFODNN7EXAMPLE",
        secretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
      },
    });
    assert.isDefined(store);
  }, TypeError);
});
