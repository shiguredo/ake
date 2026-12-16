// SigV4 の署名を、AWS の公開テストベクターで確かめる単体テスト。
//
// テストベクターは AWS の SigV4 のテストスイートの値を使う。S3 の例は S3 API の
// ドキュメントに載っている GET Object の例を使う。認証情報の値はテスト専用であり、
// 実環境のものではない。

import { assert, test } from "vite-plus/test";

import { bearerAuth, sigV4Auth } from "../src/remote/auth.ts";
import { sha256Hex, signAwsRequest } from "../src/remote/sig_v4.ts";
import type { SigV4Credentials } from "../src/remote/sig_v4.ts";

/** AWS のテストスイートで使う認証情報 */
const SUITE_CREDENTIALS: SigV4Credentials = {
  accessKeyId: "AKIDEXAMPLE",
  secretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
};

/** AWS のテストスイートで使う時刻 */
const SUITE_DATE = new Date("2015-08-30T12:36:00Z");

/** AWS のテストスイートの region と service */
const SUITE_REGION = "us-east-1";
const SUITE_SERVICE = "service";

/** ヘッダーの値を取り出す。存在しなければテストの失敗にする */
function headerOf(headers: Readonly<Record<string, string>>, name: string): string {
  const value = headers[name];
  if (value === undefined) {
    throw new Error(`header is missing: name=${name}`);
  }
  return value;
}

test("AWS のテストベクター get-vanilla と同じ署名になる", async () => {
  const headers = await signAwsRequest({
    method: "GET",
    url: "https://example.amazonaws.com/",
    region: SUITE_REGION,
    service: SUITE_SERVICE,
    credentials: SUITE_CREDENTIALS,
    date: SUITE_DATE,
  });
  assert.equal(
    headers["authorization"],
    "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
  );
  assert.equal(headers["x-amz-date"], "20150830T123600Z");
});

test("クエリのキーと値の順序を正規化する", async () => {
  const headers = await signAwsRequest({
    method: "GET",
    url: "https://example.amazonaws.com/?Param1=value2&Param1=Value1",
    region: SUITE_REGION,
    service: SUITE_SERVICE,
    credentials: SUITE_CREDENTIALS,
    date: SUITE_DATE,
  });
  assert.match(
    headerOf(headers, "authorization"),
    /Signature=eedbc4e291e521cf13422ffca22be7d2eb8146eecf653089df300a15b2382bd1$/u,
  );
});

test("UTF-8 のパスを URL の規則で署名する", async () => {
  const headers = await signAwsRequest({
    method: "GET",
    url: "https://example.amazonaws.com/ሴ",
    region: SUITE_REGION,
    service: SUITE_SERVICE,
    credentials: SUITE_CREDENTIALS,
    date: SUITE_DATE,
  });
  assert.match(
    headerOf(headers, "authorization"),
    /Signature=8318018e0b0f223aa2bbf98705b62bb787dc9c0e678f255a891fd03141be5d85$/u,
  );
});

test("ヘッダーの前後の空白と連続する空白を正規化する", async () => {
  const headers = await signAwsRequest({
    method: "GET",
    url: "https://example.amazonaws.com/",
    headers: {
      "my-header1": " value1 ",
      "my-header2": '  "a   b   c"  ',
    },
    region: SUITE_REGION,
    service: SUITE_SERVICE,
    credentials: SUITE_CREDENTIALS,
    date: SUITE_DATE,
  });
  assert.equal(
    headers["authorization"],
    "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;my-header1;my-header2;x-amz-date, Signature=acc3ed3afb60bb290fc8d2dd0098b9911fcaa05412b367055dee359757a9c736",
  );
});

test("セッショントークンを署名対象に含める", async () => {
  const token =
    "AQoDYXdzEPT//////////wEXAMPLEtc764bNrC9SAPBSM22wDOk4x4HIZ8j4FZTwdQWLWsKWHGBuFqwAeMicRXmxfpSPfIeoIYRqTflfKD8YUuwthAx7mSEI/qkPpKPi/kMcGdQrmGdeehM4IC1NtBmUpp2wUE8phUZampKsburEDy0KPkyQDYwT7WZ0wq5VSXDvp75YU9HFvlRd8Tx6q6fE8YQcHNVXAkiY9q6d+xo0rKwT38xVqr7ZD0u0iPPkUL64lIZbqBAz+scqKmlzm8FDrypNC9Yjc8fPOLn9FX9KSYvKTr4rvx3iSIlTJabIQwj2ICCR/oLxBA==";
  const headers = await signAwsRequest({
    method: "POST",
    url: "https://example.amazonaws.com/",
    region: SUITE_REGION,
    service: SUITE_SERVICE,
    credentials: { ...SUITE_CREDENTIALS, sessionToken: token },
    date: SUITE_DATE,
  });
  assert.equal(headers["x-amz-security-token"], token);
  assert.match(
    headerOf(headers, "authorization"),
    /SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=85d96828115b5dc0cfc3bd16ad9e210dd772bbebba041836c64533a82be05ead$/u,
  );
});

test("S3 の GET Object の例と同じ署名になる", async () => {
  const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  const headers = await signAwsRequest({
    method: "GET",
    url: "https://examplebucket.s3.amazonaws.com/test.txt",
    headers: {
      range: "bytes=0-9",
      "x-amz-content-sha256": emptyHash,
    },
    payloadHash: emptyHash,
    region: "us-east-1",
    service: "s3",
    credentials: {
      accessKeyId: "AKIAIOSFODNN7EXAMPLE",
      secretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    },
    date: new Date("2013-05-24T00:00:00Z"),
  });
  assert.equal(
    headers["authorization"],
    "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41",
  );
});

test("本文のハッシュを計算し、UNSIGNED-PAYLOAD を指定できる", async () => {
  const emptyHash = await sha256Hex("");
  assert.equal(emptyHash, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  const unsigned = await signAwsRequest({
    method: "PUT",
    url: "https://examplebucket.s3.amazonaws.com/key",
    headers: { "x-amz-content-sha256": "UNSIGNED-PAYLOAD" },
    payloadHash: "UNSIGNED-PAYLOAD",
    region: "us-east-1",
    service: "s3",
    credentials: {
      accessKeyId: "AKIAIOSFODNN7EXAMPLE",
      secretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    },
    date: new Date("2013-05-24T00:00:00Z"),
  });
  assert.equal(unsigned["x-amz-content-sha256"], "UNSIGNED-PAYLOAD");
  assert.match(headerOf(unsigned, "authorization"), /x-amz-content-sha256/u);
});

test("SigV4 の認証プロバイダーは x-amz-content-sha256 を追加できる", async () => {
  const auth = sigV4Auth({
    region: "us-east-1",
    service: "s3",
    credentials: {
      accessKeyId: "AKIAIOSFODNN7EXAMPLE",
      secretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    },
    includeContentSha256: true,
    now: () => new Date("2013-05-24T00:00:00Z"),
  });
  const headers = await auth.authorize({
    method: "PUT",
    url: "https://examplebucket.s3.amazonaws.com/key",
    headers: {},
    body: "hello",
  });
  assert.equal(headers["x-amz-content-sha256"], await sha256Hex("hello"));
  assert.match(
    headerOf(headers, "authorization"),
    /SignedHeaders=host;x-amz-content-sha256;x-amz-date/u,
  );
});

test("bearer の認証プロバイダーは Authorization ヘッダーを付ける", async () => {
  const auth = bearerAuth("token");
  const headers = await auth.authorize({
    method: "GET",
    url: "https://catalog.example.com/v1/config",
    headers: {},
  });
  assert.equal(headers["authorization"], "Bearer token");
});
