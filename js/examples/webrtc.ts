// 同じページの中で 2 つの RTCPeerConnection をつなぎ (ループバック)、統計情報の取得元にする。
//
// カメラやマイクの権限を必要としないよう、映像は canvas から作り、データは Data Channel で送る。

/** Data Channel が開くのを待つ時間の上限 (ミリ秒) */
const CHANNEL_OPEN_TIMEOUT_MS = 5000;

/** 映像のフレームを描く間隔 (ミリ秒) */
const DRAW_INTERVAL_MS = 33;

/** Data Channel でメッセージを送る間隔 (ミリ秒) */
const SEND_INTERVAL_MS = 20;

/** Data Channel で送るメッセージの長さ (文字) */
const MESSAGE_LENGTH = 256;

/** つないだ 2 つの接続 */
export interface Loopback {
  /** 名前と接続の組。名前は統計情報の `connection` に入れる */
  readonly peers: readonly (readonly [string, RTCPeerConnection])[];
  /** 送信を止め、接続を閉じる */
  readonly stop: () => void;
}

/** ICE の候補を相手の接続へ渡す */
async function relayCandidate(to: RTCPeerConnection, candidate: RTCIceCandidate): Promise<void> {
  try {
    await to.addIceCandidate(candidate);
  } catch {
    // 接続を閉じた後に届いた候補の追加は失敗するが、収集には影響しない
  }
}

/** ICE の候補が見つかるたびに、相手の接続へ渡すようにする */
function relayCandidates(from: RTCPeerConnection, to: RTCPeerConnection): void {
  from.addEventListener("icecandidate", (event) => {
    if (event.candidate !== null) {
      // 失敗は relayCandidate の中で処理しているため、完了は待たない
      void relayCandidate(to, event.candidate);
    }
  });
}

/**
 * Data Channel が開くまで待つ
 *
 * 接続を確立できない環境で待ち続けないよう、一定の時間で諦めて例外を投げる。
 */
function waitForOpen(channel: RTCDataChannel, peer: RTCPeerConnection): Promise<void> {
  if (channel.readyState === "open") {
    return Promise.resolve();
  }
  const { promise, resolve, reject } = Promise.withResolvers<void>();
  const timer = setTimeout(() => {
    reject(
      new Error(
        `data channel did not open: timeout=${CHANNEL_OPEN_TIMEOUT_MS}ms, iceConnectionState=${peer.iceConnectionState}`,
      ),
    );
  }, CHANNEL_OPEN_TIMEOUT_MS);
  channel.addEventListener(
    "open",
    () => {
      clearTimeout(timer);
      resolve();
    },
    { once: true },
  );
  return promise;
}

/** 2 つの接続をつなぎ、映像とデータを送り始める */
export async function startLoopback(): Promise<Loopback> {
  const caller = new RTCPeerConnection();
  const callee = new RTCPeerConnection();
  relayCandidates(caller, callee);
  relayCandidates(callee, caller);

  // 映像: 色を変え続ける canvas を送る
  const canvas = document.createElement("canvas");
  canvas.width = 320;
  canvas.height = 240;
  const context = canvas.getContext("2d");
  let frame = 0;
  const drawTimer = setInterval(() => {
    frame += 1;
    if (context !== null) {
      context.fillStyle = `hsl(${(frame * 7) % 360} 80% 50%)`;
      context.fillRect(0, 0, canvas.width, canvas.height);
    }
  }, DRAW_INTERVAL_MS);
  const stream = canvas.captureStream(30);
  for (const track of stream.getTracks()) {
    caller.addTrack(track, stream);
  }

  const close = (): void => {
    clearInterval(drawTimer);
    for (const track of stream.getTracks()) {
      track.stop();
    }
    caller.close();
    callee.close();
  };

  try {
    // データ: Data Channel で一定の間隔でメッセージを送り続ける
    const channel = caller.createDataChannel("ake");
    const offer = await caller.createOffer();
    await caller.setLocalDescription(offer);
    await callee.setRemoteDescription(offer);
    const answer = await callee.createAnswer();
    await callee.setLocalDescription(answer);
    await caller.setRemoteDescription(answer);
    await waitForOpen(channel, caller);
    const sendTimer = setInterval(() => {
      channel.send("x".repeat(MESSAGE_LENGTH));
    }, SEND_INTERVAL_MS);

    return {
      peers: [
        ["caller", caller],
        ["callee", callee],
      ],
      stop: (): void => {
        clearInterval(sendTimer);
        close();
      },
    };
  } catch (error) {
    close();
    throw error;
  }
}
