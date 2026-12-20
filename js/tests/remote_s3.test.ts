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

test("キーの空セグメントと末尾のスラッシュはキーの一部として保つ", () => {
  // キーの連続するスラッシュや先頭・末尾のスラッシュは、S3 のオブジェクトキーの
  // 一部である。URL のパスでも同じ位置に残し、別のキーに変えない
  assert.deepEqual(parseS3Uri("s3://bucket/a//b"), { bucket: "bucket", key: "a//b" });
  assert.deepEqual(parseS3Uri("s3://bucket//a"), { bucket: "bucket", key: "/a" });
  assert.deepEqual(parseS3Uri("s3://bucket/dir/"), { bucket: "bucket", key: "dir/" });
  assert.equal(
    s3ObjectUrlOf("https://s3.example.com", "path", { bucket: "bucket", key: "a//b" }),
    "https://s3.example.com/bucket/a//b",
  );
  assert.equal(
    s3ObjectUrlOf("https://s3.example.com", "virtual", { bucket: "bucket", key: "/a" }),
    "https://bucket.s3.example.com//a",
  );
});

test("空のバケットやキーからは URL を作らない", () => {
  // parseS3Uri を通らない呼び出しでも、URL にできないロケーションを拒否する
  for (const location of [
    { bucket: "", key: "file.parquet" },
    { bucket: "bucket", key: "" },
  ]) {
    assert.throws(() => {
      s3ObjectUrlOf("https://s3.example.com", "path", location);
    }, TypeError);
  }
});

test("URL の解決で別の場所を指すバケット名とキーを拒否する", () => {
  // バケット名が "." や ".." だと、URL の解決でバケットのセグメントが消える
  for (const bucket of [".", "..", "a/b"]) {
    assert.throws(() => {
      s3ObjectUrlOf("https://s3.example.com", "path", { bucket, key: "file.parquet" });
    }, TypeError);
  }
  // "." や ".." だけのキーのセグメントは、URL の解決で別のパスに変わる
  for (const key of [".", "..", "a/./b", "a/../b", "a/."]) {
    assert.throws(() => {
      s3ObjectUrlOf("https://s3.example.com", "path", { bucket: "bucket", key });
    }, TypeError);
  }
  // セグメントの一部としてのドットは特別な意味を持たない
  assert.equal(
    s3ObjectUrlOf("https://s3.example.com", "path", {
      bucket: "bucket",
      key: "a/..b/file.parquet",
    }),
    "https://s3.example.com/bucket/a/..b/file.parquet",
  );
});

test("仮想ホスト形式ではホスト名に使えないバケット名を拒否する", () => {
  // バケット名はホスト名の先頭のラベルになる。大文字や空白、下線を含むと
  // 別のホストになったり、URL として解釈できなくなったりする
  for (const bucket of ["MyBucket", "my bucket", "my_bucket", "a..b", "-bucket"]) {
    assert.throws(() => {
      s3ObjectUrlOf("https://s3.example.com", "virtual", { bucket, key: "file.parquet" });
    }, TypeError);
  }
  // ドットで区切られた英小文字、数字、ハイフンのラベルは使える
  assert.equal(
    s3ObjectUrlOf("https://s3.example.com", "virtual", {
      bucket: "my.bucket-1",
      key: "file.parquet",
    }),
    "https://my.bucket-1.s3.example.com/file.parquet",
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
