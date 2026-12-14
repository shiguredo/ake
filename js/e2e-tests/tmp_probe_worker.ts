// 一時的な調査用。共有ワーカーが鍵を受け取れるかを確かめる。原因を特定したら削除する。

globalThis.addEventListener("connect", (event) => {
  if (!(event instanceof MessageEvent)) {
    return;
  }
  const [port] = event.ports;
  if (port === undefined) {
    return;
  }
  port.addEventListener("message", (message: MessageEvent<unknown>) => {
    const data: unknown = message.data;
    const encryption =
      typeof data === "object" && data !== null && "encryption" in data
        ? data.encryption
        : undefined;
    port.postMessage({
      kind: typeof encryption,
      isKey: encryption instanceof CryptoKey,
      extractable: encryption instanceof CryptoKey ? encryption.extractable : undefined,
      usages: encryption instanceof CryptoKey ? [...encryption.usages] : undefined,
    });
  });
  port.start();
});
