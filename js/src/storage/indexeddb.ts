// IndexedDB のトランザクションとリクエストを待つための処理。

/** IndexedDB のトランザクションの完了を待つ */
export function transactionDone(transaction: IDBTransaction): Promise<void> {
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  transaction.addEventListener(
    "complete",
    () => {
      resolve();
    },
    { once: true },
  );
  transaction.addEventListener(
    "error",
    () => {
      reject(transaction.error ?? new Error("indexeddb transaction failed"));
    },
    { once: true },
  );
  transaction.addEventListener(
    "abort",
    () => {
      reject(transaction.error ?? new Error("indexeddb transaction aborted"));
    },
    { once: true },
  );
  return promise;
}

/** IndexedDB のリクエストの結果を待つ */
export function requestResult<Value>(request: IDBRequest<Value>): Promise<Value> {
  const { promise, resolve, reject } = Promise.withResolvers<Value>();
  request.addEventListener(
    "success",
    () => {
      resolve(request.result);
    },
    { once: true },
  );
  request.addEventListener(
    "error",
    () => {
      reject(request.error ?? new Error("indexeddb request failed"));
    },
    { once: true },
  );
  return promise;
}
