// 自建中转 · Mac 侧客户端。
//
// 职责：主动出站连 `wss://<自建域名>/_relay/connect`，注册后把中转推来的
// HTTP/WS 流量转给本机 pocket 代理（127.0.0.1:<proxyPort>）。**只搬字节**，
// 不参与认证：PIN、cookie、Host→loopback 改写、polyfill 注入全部仍由 lib/proxy.mjs 完成。
//
// 安全要点（见 docs/自建中转-安全审计.md）：
//   F1 → 交给上游的 Host 一律取配置域名，客户端自带 Host 丢弃
//   F2 → cf-connecting-ip 由 relay 的 X-Real-IP 派生
//   F6 → 逐跳头/走私头过滤在 lib/relay-headers.mjs
//   F8 → 单流与整条隧道都有未发字节上限，超限断流而不是无限堆积
//   F11 → wss 默认严格校验证书，不提供关闭开关

import { readFileSync } from 'node:fs';
import http from 'node:http';
import { fileURLToPath } from 'node:url';
import { WebSocket } from 'ws';

import {
  HEADER_LEN,
  HEARTBEAT_INTERVAL_MS,
  MAX_CONCURRENT_STREAMS as MAX_CONCURRENT_HTTP,
  MAX_FRAME_BYTES,
  MAX_HTTP_PENDING_BYTES as MAX_HTTP_RESPONSE_PENDING_BYTES,
  MAX_TUNNEL_BUFFERED_BYTES,
  MAX_WS_PAYLOAD_BYTES,
  PONG_TIMEOUT_MS,
  PROTOCOL_VERSION,
  TYPE,
  WS_BACKPRESSURE_CLOSE_CODE,
  createFrameDecoder,
  encodeFrame,
  evaluateCompatibility,
  encodeFrameParts,
  jsonFrame,
  parseJson,
  truncateUtf8,
} from './relay-protocol.mjs';
import { buildDownstreamHeaders, buildUpstreamHeaders, isSafeMethod, isSafePath } from './relay-headers.mjs';

// 心跳、PONG 超时、缓冲与并发上限都从 relay-protocol.mjs 取，避免与服务端各写一份。

/** 插件版本与最低 relay 版本：只从自己的 package.json 读，避免第二处写死。 */
const pluginManifest = (() => {
  try {
    const path = fileURLToPath(new URL('../package.json', import.meta.url));
    return JSON.parse(readFileSync(path, 'utf8'));
  } catch {
    return { version: '0.0.0', dshPocket: {} };
  }
})();
const CLIENT_VERSION = String(pluginManifest.version ?? '0.0.0');
const MIN_RELAY_VERSION = String(pluginManifest.dshPocket?.minRelay ?? '0.0.0');
/** 响应分块大小。 */
const HTTP_RESPONSE_CHUNK_BYTES = 256 * 1024;
/** 排空定时器：25ms 一次。 */
const PUMP_INTERVAL_MS = 25;
/**
 * 隧道发送缓冲门限。原实现用 16MB 的一半（8MB）才暂停，300KB/s 链路上等于排了 27 秒，
 * probe 的小响应被压在大包后面直到超时。压到 512KB：吞吐略降，但小响应不再饿死。
 */
const PUMP_BUFFER_GATE_BYTES = 512 * 1024;
/**
 * WS 帧无法暂停生产端，只能队列化发送；水位门沿用 HTTP 路径的 512KB，不另立阈值。
 * 每流队列的硬上限沿用 MAX_HTTP_RESPONSE_PENDING_BYTES（8MB），
 * 整条隧道两个方向的 WS 队列合计沿用 MAX_TUNNEL_BUFFERED_BYTES（16MB）。
 */
const WS_PUMP_BUFFER_GATE_BYTES = PUMP_BUFFER_GATE_BYTES;

/**
 * 大包不能占着队首：按当前待发字节数升序，小响应（probe / 会话列表）先走。
 * 纯函数，便于单测；throttled 的流由共享桶单独轮转，不在这里。
 */
export function sortStreamsForPump(streams) {
  const ready = [];
  for (const [id, s] of streams) {
    if (s.kind !== 'http' || s.throttled) continue;
    ready.push([id, s]);
  }
  ready.sort((a, b) => a[1].pendingBytes - b[1].pendingBytes);
  return ready;
}
/** 上游响应头超时。 */
const UPSTREAM_HEADER_TIMEOUT_MS = 30_000;

/** 重连退避上限。 */
const MAX_BACKOFF_MS = 30_000;
/**
 * 「连接已经稳定」的判定阈值（缺陷4）。
 *
 * 只有活过这么久的断线，才算链路真的健康，才把重连退避清零回 1s。
 * 否则会出现「能收帧/能注册、业务跑不动、一两秒就断」的半死链路
 * 1s 一次的重连风暴 —— 两端都被打满，而且永远等不到链路恢复。
 */
const STABLE_TUNNEL_MS = 60_000;
/**
 * 单个流「已交给上游 socket 但还没真正写出去」的字节上限（缺陷5）。
 *
 * 上传方向没有任何流控帧，所以只能靠上游 socket 自己的待写队列
 * （req.writableLength）当水位尺：超过这个值说明浏览器还在猛灌、
 * 本机 pocket 代理却没在收，继续堆只会把 relay-client 进程撑爆。
 */
const MAX_UPLOAD_BACKLOG_BYTES = 8 * 1024 * 1024;
/** 1008 密钥不对、1012 被同实例的新连接顶替：这两个都别重连。 */
const CLOSE_REPLACED = 1012;

/**
 * 默认限流的路径（按子串匹配）。
 *
 * ego 浏览器的实时流是公网链路上最耗带宽的一条：实测单分钟 27–41MB
 * （约 450–700KB/s），而 ECS 出网实测上限只有约 333KB/s，它一开就把
 * 整个公网访问压在带宽顶上。
 *
 * 注意这条限流只在**自建中转**（self 模式）里生效：走局域网时手机直连
 * 电脑上的 pocket 代理，字节根本不经过 relay-client，所以内网天然不限速。
 */
const DEFAULT_THROTTLE_PATHS = ['/api/ego/stream'];
/**
 * 默认限速：公网（WAN）下把 ego 压到 64KB/s ≈ 0.5Mbps。
 *
 * 手机上看 ego 实时画面本来就是「知道它在干什么」的程度，不需要流畅；
 * 压到出网（2.7Mbps）的五分之一，公网浏览页面/对话就不会被它挤占。
 * 想放宽：`RELAY_THROTTLE_BPS=131072`（≈出网一半），设 0 表示不限。
 */
const DEFAULT_THROTTLE_BPS = 64 * 1024;

/** 读 env 覆盖（RELAY_THROTTLE_BPS=0 表示不限；RELAY_THROTTLE_PATHS 用逗号分隔）。 */
function throttleConfig(opts = {}) {
  const fromEnvPaths = process.env.RELAY_THROTTLE_PATHS;
  const paths = opts.throttlePaths
    ?? (typeof fromEnvPaths === 'string'
      ? fromEnvPaths.split(',').map((p) => p.trim()).filter(Boolean)
      : DEFAULT_THROTTLE_PATHS);
  const rawBps = opts.throttleBps ?? process.env.RELAY_THROTTLE_BPS;
  const bps = rawBps === undefined || rawBps === null || rawBps === '' ? DEFAULT_THROTTLE_BPS : Number(rawBps);
  return { paths, bps: Number.isFinite(bps) && bps > 0 ? Math.floor(bps) : 0 };
}

/**
 * 从 ws 握手失败的错误里取 HTTP 状态码。
 *
 * `ws` 在升级被拒时报 `Unexpected server response: 401`，状态码只在文案里；
 * 中转需要它来把 401 原样回给浏览器（口令失效就别再无限重试）。
 *
 * @param {unknown} err
 * @returns {number} 状态码；取不到返回 0
 */
export function statusOfUpgradeError(err) {
  const explicit = Number(err?.status ?? err?.statusCode);
  if (Number.isInteger(explicit) && explicit >= 400 && explicit <= 599) return explicit;
  const m = /Unexpected server response: (\d{3})/.exec(String(err?.message ?? ''));
  return m ? Number(m[1]) : 0;
}

/**
 * 启动自建中转隧道：返回 {url, kill, onExit}，与 service 的隧道契约一致。
 *
 * @param {object} opts
 * @param {string} opts.url        隧道地址，如 wss://dsh-pocket.chonghuo.vip/_relay/connect
 * @param {string} opts.secret     注册密钥（≥32 字符，服务端同值）
 * @param {string} opts.instanceId 实例 id（缺省由调用方生成）
 * @param {number} opts.port       本机 pocket 代理端口
 * @param {string} [opts.hostname] 显式指定上游 Host；缺省沿用中转侧重建好的 Host（推荐）
 * @param {AbortSignal} [opts.signal]
 * @param {(phase: string) => void} [opts.onPhase]
 * @param {object} [opts.log]      期望有 info/warn/error（可缺）
 * @returns {Promise<{url: string, kill: () => void, onExit: (cb: (code: number) => void) => () => void}>}
 */
export async function startRelayTunnel({
  url,
  secret,
  instanceId,
  name = 'dsh-pocket',
  port,
  hostname,
  signal,
  onPhase = () => {},
  log = null,
  throttlePaths,
  throttleBps,
} = {}) {
  if (!url) throw new Error('自建中转未配置地址 | relay URL is not configured');
  if (!secret || String(secret).length < 32) {
    throw new Error('自建中转密钥至少 32 字符 | relay secret must be at least 32 characters');
  }
  if (!Number.isInteger(port) || port <= 0) throw new Error('自建中转缺少本机代理端口 | relay needs the local proxy port');
  // 正常情况下不指定 hostname：Host 由中转侧权威重建后原样带过来（审计 F1 的唯一权威源）。
  // 只有在没有中转、直接本机联调时才用 hostname 显式兜底。
  const publicHost = String(hostname || '').trim();
  // 注册密钥在首帧明文发出（见下方 REGISTER），公网链路必须 wss:// 加密。
  // ws:// 只放行本机联调地址，避免公网明文泄露密钥。
  let relayHost;
  try {
    relayHost = new URL(url).hostname.toLowerCase();
  } catch {
    throw new Error('自建中转地址无效 | invalid relay URL');
  }
  const loopback = relayHost === 'localhost' || relayHost === '127.0.0.1'
    || relayHost === '::1' || relayHost === '[::1]';
  if (/^wss:\/\//i.test(url)) {
    // 加密链路，放行。
  } else if (loopback && /^ws:\/\//i.test(url)) {
    // 本机联调明文，放行。
  } else {
    throw new Error('公网自建中转必须使用 wss://（密钥在首帧明文发送）| public relay requires wss:// (secret is sent in the first frame)');
  }

  const logInfo = (...args) => (log?.info ?? log?.log)?.call(log, ...args);
  const logWarn = (...args) => log?.warn?.call(log, ...args);
  /** 限流配置：命中 paths 的响应按 bps 排队发送（bps=0 表示不限）。 */
  const throttle = throttleConfig({ throttlePaths, throttleBps });
  if (throttle.bps > 0) {
    const pathsText = throttle.paths.join(',');
    const bpsText = Math.round(throttle.bps / 1024);
    // 不用 printf 占位符：上层的 log 是普通函数，占位符不会被打出来
    logInfo?.(`dsh-pocket relay: throttling ${pathsText} to ${bpsText}KB/s (WAN only; LAN bypasses the relay) | 公网限速 ${pathsText} → ${bpsText}KB/s`);
  }

  let killed = false;
  let ws = null;
  let registration = null;
  /**
   * 是否已经收到 registered 帧。
   * 这个标志决定"断线"该怎么处理：注册成功前的断开 = 启动失败（reject 给上层），
   * 注册成功后的断开 = 链路掉了（emitExit + 退避重连）。
   * 曾经用 connect() 内的局部 settled，注册成功时忘了置位，导致注册后任何一次
   * 断线都走"启动失败"分支、既不上报也不重连（隧道静默变砖）。
   */
  let registered = false;
  let exitCode = 0;
  const exitHandlers = new Set();
  const streams = new Map(); // id → { kind:'http'|'ws', ... }
  /** 整条隧道排队中的 WS 字节数（两个方向合计）；超 16MB 时断超限的流。 */
  let wsQueuedBytes = 0;
  /** 单条 HTTP 流的状态：{ kind:'http', req, res, pending:[], pendingBytes:0, paused } */
  let retryTimer = null;
  let heartbeatTimer = null;
  let lastSeenAt = Date.now();
  // 重连退避初值是防重连风暴的一部分（见安全审计 F4）。生产恒为 1000ms。
  // 测试可用 DSH_POCKET_TEST_RELAY_BACKOFF_MS 缩短等待，但必须是正整数；
  // 在函数体内读取（而非模块顶层），保证测试设好 env 后再取值。
  const TEST_RELAY_BACKOFF = Number(process.env.DSH_POCKET_TEST_RELAY_BACKOFF_MS);
  const PROD_INITIAL_BACKOFF_MS = 1000;
  const INITIAL_BACKOFF_MS =
    Number.isInteger(TEST_RELAY_BACKOFF) && TEST_RELAY_BACKOFF > 0
      ? TEST_RELAY_BACKOFF
      : PROD_INITIAL_BACKOFF_MS;
  let backoff = INITIAL_BACKOFF_MS;
  /**
   * 「这条连接已经稳定」的一次性定时器（缺陷4）。
   *
   * 和 lastSeenAt（心跳判活）分开：lastSeenAt 每收到一帧就更新，回答的是「链路还活着吗」；
   * 退避要回答的是「这条连接活够久了吗」。两者混用正是缺陷4 的成因 —— 服务器随时会发
   * PING/PONG，「能收心跳、业务跑不动」的半死链路也会被认为健康，退避被打回 1s。
   */
  let stableTimer = null;
  /**
   * 整条隧道共享的限流令牌桶（缺陷3）。
   *
   * 旧实现每条流各自一个桶（rateBps/tokens），6 条 ego SSE 就是 6×bps，
   * 轻松突破服务器侧约 333KB/s 的出网上限 —— 限速形同虚设。
   * 现在只有这一个桶，所有命中 throttle.paths 的流共用它，总量恒为 bps。
   * throttle.bps 为 0（不限速）时这里是 null，热路径上直接跳过。
   */
  let throttleBucket = throttle.bps > 0 ? { tokens: throttle.bps, lastRefill: Date.now() } : null;
  /** 正在排队等共享桶的流 id（FIFO/轮转顺序，Set 保持插入顺序）。 */
  const throttleQueue = new Set();
  /**
   * 是否已暂停从隧道 WS 读取（缺陷5 的上传背压）。
   *
   * 暂停整条隧道是「有代价」的做法：所有流（含 SSE 下行、WS 转发）都会跟着停，
   * 所以只在「本机上传积压超过半个硬上限」时才停，降到 1/4 以下立刻恢复。
   * 这么做的理由：上传方向没有流控帧，不读是最省事、也是唯一能真正传回浏览器的背压；
   * 而真正的大上传本来就把链路占满了，短暂停读下行是可以接受的代价。
   */
  let tunnelPaused = false;

  function emitExit(code) {
    exitCode = code;
    for (const cb of exitHandlers) {
      try { cb(code); } catch { /* 忽略 */ }
    }
  }

  /**
   * 统一的发送入口：连不上时静默丢帧（上层靠心跳发现隧道死亡）。
   * 两段帧用 WS 续帧发出：接收端仍只看到一条完整消息，正文不经过第二次拷贝。
   * ws 8.x 的 send([a, b]) 会把数组当字节数组，必须用 fin:false/true 显式分片。
   */
  function send(frame) {
    if (!ws || ws.readyState !== WebSocket.OPEN) return false;
    try {
      if (Array.isArray(frame)) {
        const [header, body] = frame;
        if (body.length === 0) {
          ws.send(header, { binary: true });
        } else {
          ws.send(header, { binary: true, fin: false });
          ws.send(body, { binary: true, fin: true });
        }
      } else {
        ws.send(frame);
      }
      return true;
    } catch {
      return false;
    }
  }

  function sendJson(type, id, obj) {
    send(jsonFrame(type, id, obj));
  }

  function sendError(id, message) {
    sendJson(TYPE.HTTP_ERROR, id, { message: truncateUtf8(message, 512) });
  }

  /** 清掉一条流（不触发对端 close 帧）。 */
  function dropStream(id) {
    const s = streams.get(id);
    if (!s) return;
    streams.delete(id);
    throttleQueue.delete(id);
    if (s.kind === 'http') {
      // 缺陷5：丢弃这条流的上传积压，否则内存会一直挂到进程退出
      s.upQueue.length = 0;
      s.upBytes = 0;
      try { s.req?.destroy(); } catch { /* 忽略 */ }
      try { s.res?.destroy(); } catch { /* 忽略 */ }
      // 少了一条流的积压，水位可能已经回落：试试恢复隧道读取，别把背压卡住
      if (uploadBacklogBytes() <= MAX_UPLOAD_BACKLOG_BYTES / 4) resumeTunnelReads();
    } else {
      clearWsQueues(s);
      // 隧道断开时给上游 ws 发明确 close 帧，而不是 terminate。
      // 上游是 Mac 上的 pocket 代理，它再把 close 交给 DSH gateway 的 remote.mux；
      // 直接 terminate 会让对端只看到 1006，报「Remote stream WebSocket closed」且无从重试。
      if (s.opened && s.ws?.readyState === WebSocket.OPEN) {
        try { s.ws.close(1011, 'relay tunnel closed'); } catch { /* 忽略 */ }
      } else {
        // 握手没完成，没有可靠的 close 通道，直接终止。
        try { s.ws?.terminate(); } catch { /* 忽略 */ }
      }
    }
  }

  function dropAllStreams() {
    for (const id of [...streams.keys()]) dropStream(id);
  }

  /** 清空一条 WS 流的两个方向队列，并把字节数归还给整条隧道计数。 */
  function clearWsQueues(s) {
    if (s.kind !== 'ws') return;
    wsQueuedBytes -= s.toTunnelBytes + s.toUpstreamBytes;
    s.toTunnel.length = 0;
    s.toTunnelBytes = 0;
    s.toUpstream.length = 0;
    s.toUpstreamBytes = 0;
  }

  /** 超限断流：回 1009 close 帧、终止上游 WS、摘掉流和队列，不留下积压内存。 */
  function overflowWsStream(id, s, reason) {
    logWarn?.('dsh-pocket relay: ws backlog overflow, closing stream %s (%s)', id, reason);
    clearWsQueues(s);
    streams.delete(id);
    const sig = Buffer.alloc(2);
    sig.writeUInt16BE(WS_BACKPRESSURE_CLOSE_CODE, 0);
    send(encodeFrame(TYPE.WS_CLOSE, id, sig));
    try { s.ws?.terminate(); } catch { /* 忽略 */ }
  }

  /** 写给上游 WS：文本帧必须发字符串。Buffer 会被 DSH gateway 判成非法 Remote stream 帧。 */
  function sendToUpstreamWs(s, payload, binary) {
    try {
      s.ws.send(binary ? payload : payload.toString('utf8'), { binary });
    } catch {
      /* 上游已关闭：等 close 帧收尾 */
    }
  }

  /** 把排队中的响应块尽量发出去；返回是否已排空。 */
  function pumpStream(id, s) {
    if (!ws || ws.readyState !== WebSocket.OPEN) return false;
    const throttled = Boolean(throttleBucket) && s.throttled;
    while (s.pending.length > 0) {
      if (ws.bufferedAmount > PUMP_BUFFER_GATE_BYTES) return false;
      const chunk = s.pending[0];
      if (throttled) {
        // 用隧道级共享桶（缺陷3），不再用每个流自己的 s.tokens
        if (throttleBucket.tokens < 1) return false; // 这一拍共享额度用完了，等下一个 tick
        if (chunk.length > throttleBucket.tokens) {
          // 额度不够一整块：切一段发，剩下的留在队首（不能整块丢，SSE 是字节流）
          const take = Math.max(1, Math.floor(throttleBucket.tokens));
          throttleBucket.tokens -= take;
          s.pending[0] = chunk.subarray(take);
          s.pendingBytes -= take;
          if (!send(encodeFrameParts(TYPE.HTTP_CHUNK, id, chunk.subarray(0, take)))) return false;
          continue;
        }
        throttleBucket.tokens -= chunk.length;
      }
      s.pending.shift();
      s.pendingBytes -= chunk.length;
      if (!send(encodeFrameParts(TYPE.HTTP_CHUNK, id, chunk))) return false;
    }
    // 队列降到低水位以下才恢复上游，避免「暂停-恢复」来回抖
    if (s.paused && s.res && s.pendingBytes <= MAX_HTTP_RESPONSE_PENDING_BYTES / 4) {
      s.paused = false;
      try { s.res.resume(); } catch { /* 忽略 */ }
    }
    return true;
  }

  /**
   * 每拍给共享桶补一次令牌。
   *
   * 容量 = 1 秒额度（允许 1s 突发），与旧版单流桶的突发语义一致，
   * 所以 relay-throttle 那条「128KB @64KB/s 的耗时」用例的期望值不变。
   * 只在 pumpTimer 里补一次，不能在 pumpStream 里补 —— 否则同一拍里被轮到的
   * 第一条流会把这段时间的令牌全算给自己，FIFO 就不公平了。
   */
  function refillThrottleBucket() {
    if (!throttleBucket) return;
    const now = Date.now();
    throttleBucket.tokens = Math.min(
      throttle.bps,
      throttleBucket.tokens + ((now - throttleBucket.lastRefill) * throttle.bps) / 1000,
    );
    throttleBucket.lastRefill = now;
  }

  const pumpTimer = setInterval(() => {
    refillThrottleBucket();
    // 被限流的流按 FIFO 轮流吃共享桶（缺陷3）：桶空了就结束本拍，下一拍仍从队首继续。
    // Set 保持插入顺序，队列在前的先发；一条流被彻底排空后出队，等下次来数据再排到队尾，
    // 于是 6 条 SSE 是「1×bps 总量、各流轮转」，既不会 6 倍超发，也不会第一条吃满其余饿死。
    for (const id of throttleQueue) {
      const s = streams.get(id);
      if (!s || s.kind !== 'http') {
        throttleQueue.delete(id);
        continue;
      }
      if (s.pending.length === 0) {
        throttleQueue.delete(id);
        if (s.ended) {
          // 积压已排空、上游也结束了 → 补发 httpEnd（见 res.on('end') 的分支）
          send(encodeFrame(TYPE.HTTP_END, id));
          streams.delete(id);
        }
        continue;
      }
      if (!pumpStream(id, s)) break;
    }
    // 小响应优先：按 pendingBytes 升序，别让 7.5MB 插件包把 probe 的 204 挡在后面。
    for (const [id, s] of sortStreamsForPump(streams)) {
      if (s.pending.length === 0 && s.ended) {
        // 积压已排空、上游也结束了 → 补发 httpEnd（见 res.on('end') 的分支）
        send(encodeFrame(TYPE.HTTP_END, id));
        streams.delete(id);
        continue;
      }
      if (s.pending.length > 0) pumpStream(id, s);
    }
    // WS 消息不能切片：整帧按 FIFO 从队列取出，等两端 bufferedAmount 回落到水位以下再发。
    for (const [id, s] of streams) {
      if (s.kind !== 'ws') continue;
      while (s.toTunnel.length > 0
        && ws?.readyState === WebSocket.OPEN
        && ws.bufferedAmount <= WS_PUMP_BUFFER_GATE_BYTES) {
        const parts = s.toTunnel.shift();
        s.toTunnelBytes -= parts[1].length;
        wsQueuedBytes -= parts[1].length;
        if (!send(parts)) break;
      }
      while (s.toUpstream.length > 0
        && s.ws?.readyState === WebSocket.OPEN
        && s.ws.bufferedAmount <= WS_PUMP_BUFFER_GATE_BYTES) {
        const { payload, binary } = s.toUpstream.shift();
        s.toUpstreamBytes -= payload.length;
        wsQueuedBytes -= payload.length;
        sendToUpstreamWs(s, payload, binary);
      }
    }
  }, PUMP_INTERVAL_MS);
  pumpTimer.unref?.();

  /**
   * 注册成功后挂一个「连接已稳定」的一次性定时器，到点才把退避清零（缺陷4）。
   *
   * 为什么不用「收到帧就清零」：服务器随时会发 PING/PONG，
   * 「能收心跳、业务跑不动」的半死链路也会被当成健康，退避被打回 1s，
   * 于是断线时形成 1s 一次的重连风暴（实测 16s 内重连 15 次）。
   * 为什么要用定时器而不是事后算 uptime：连接断开时 socket 已经没了，
   * 只能在活着的时候提前埋点，断线时看这个定时器有没有被清掉。
   */
  function armStableTimer() {
    if (stableTimer) clearTimeout(stableTimer);
    stableTimer = setTimeout(() => {
      stableTimer = null;
      // 活满 STABLE_TUNNEL_MS 才清零：下次断线从 1s 重新退避
      backoff = INITIAL_BACKOFF_MS;
      if (process.env.RELAY_DEBUG) console.error('[relay-client] tunnel stable, backoff reset');
    }, STABLE_TUNNEL_MS);
    stableTimer.unref?.();
  }

  function onFrame(type, id, payload) {
    lastSeenAt = Date.now();
    // 缺陷4：这里原来无条件 `backoff = 1000`，注释写的是「收到任何帧就认为链路健康」。
    // 但服务器随时会发 PING/PONG，链路「能收心跳、业务跑不动」的半死状态也会被打回 1s，
    // 于是断线时是 1s 一次的重连风暴（实测 16s 内 15 次重连），两端都被打满。
    // 正确的判据是「这条连接活够久了吗」，不是「刚才有没有收到字节」——
    // 所以退避只在 REGISTERED 且连接已稳定（≥ STABLE_TUNNEL_MS）时重置，见下面的分支。
    switch (type) {
      case TYPE.REGISTERED: {
        const msg = parseJson(payload) ?? {};
        const publicUrl = typeof msg.publicUrl === 'string' && msg.publicUrl
          ? msg.publicUrl
          : `https://${publicHost}`;
        registered = true;
        // 注册成功就把上一次的退避状态清干净：否则失败的 retryTimer 句柄会一直挂着，
        // 之后的 scheduleReconnect 会被 `if (retryTimer) return` 直接吞掉，
        // 表现为「中转重启一次，隧道就再也不重连」。
        if (retryTimer) {
          clearTimeout(retryTimer);
          retryTimer = null;
        }
        // 缺陷4：不再无条件清零。退避只认「这条连接到底活了多久」，不认「刚才有没有收到帧」。
        // 做法：注册成功后挂一个 STABLE_TUNNEL_MS 的一次性定时器，只有连接活满这么久
        // （定时器没被 close/kill 清掉）才把退避打回 1s。半死链路里连接撑不过几秒，
        // 定时器每次都被清掉，退避就持续指数增长，不再形成 1s 重连风暴。
        // 首次启动时 backoff 本来就是初始值，定时器到点后清零也不会有副作用。
        armStableTimer();
        onPhase('ready');
        // relay 的版本由它自己在 REGISTERED 里声明；不满足插件要求时只提示，不硬断。
        const relayCompat = evaluateCompatibility(msg.protocol, 'relay', MIN_RELAY_VERSION);
        if (!relayCompat.ok && relayCompat.warning) logWarn?.('dsh-pocket relay: %s', relayCompat.warning);
        if (typeof msg.warning === 'string' && msg.warning) logWarn?.('dsh-pocket relay: %s', msg.warning);
        logInfo('dsh-pocket relay: registered | 自建中转已注册：%s', publicUrl);
        registration?.resolve({ url: publicUrl, kill, onExit });
        return;
      }
      case TYPE.PING:
        send(encodeFrame(TYPE.PONG, 0));
        return;
      case TYPE.PONG:
        return;
      case TYPE.HTTP_REQUEST:
        handleHttpRequest(id, payload);
        return;
      case TYPE.HTTP_BODY:
        handleHttpBody(id, payload);
        return;
      case TYPE.HTTP_CANCEL:
        dropStream(id);
        return;
      case TYPE.HTTP_ERROR:
        // 缺陷2（issue #97）配套：服务端可以因为「浏览器太久不消费、队列超过
        // MAX_HTTP_RESPONSE_PENDING_BYTES」主动中止一条响应流，并用 HTTP_ERROR 通知我们。
        // 旧实现在这里没有分支，落到 default 只打一条「未知帧类型 9」——
        // 结果是 relay 那边已经不收数据了，我们这边还在傻傻读上游、继续往隧道里灌，
        // 上游因此也看不到 close（实测浏览器断开后上游仍被灌进 400+MB）。
        // 收到就必须真的把这条流拆掉：destroy 上游 req 会让上游立刻停止生产。
        {
          const msg = parseJson(payload) ?? {};
          logWarn?.('dsh-pocket relay: stream %s aborted by relay: %s', id, msg.message ?? 'unknown');
          dropStream(id);
        }
        return;
      case TYPE.WS_UPGRADE:
        handleWsUpgrade(id, payload);
        return;
      case TYPE.WS_TEXT:
        forwardToWs(id, payload, false);
        return;
      case TYPE.WS_BINARY:
        forwardToWs(id, payload, true);
        return;
      case TYPE.WS_CLOSE:
        closeUpstreamWs(id, payload);
        return;
      default:
        // 未知类型（将来扩展）：忽略，不打断隧道
        logWarn?.('dsh-pocket relay: unknown frame type 0x%s | 未知帧类型', type.toString(16));
    }
  }

  function handleHttpRequest(id, payload) {
    const msg = parseJson(payload);
    if (!msg) return sendError(id, 'bad request frame');
    if (streams.size >= MAX_CONCURRENT_HTTP) return sendError(id, 'too many concurrent requests');
    const { headers, hostile } = buildUpstreamHeaders(msg.headers, { host: publicHost });
    if (hostile) return sendError(id, 'conflicting content-length/transfer-encoding');
    if (!isSafePath(msg.path)) return sendError(id, 'bad request path');
    const method = String(msg.method ?? 'GET').toUpperCase();
    // T-04：服务端已经挡过一次，但中转被攻破或旧版服务端漏检时，
    // 客户端必须自己按权威方法集合再挡一次，不能把任意字符串塞进 http.request。
    if (!isSafeMethod(method)) return sendError(id, 'method not allowed / 请求方法不被允许');

    // 缺陷3：这里原来给每条流算一个 rateBps 并各自建令牌桶 —— 6 条 SSE 就是 6×64KB/s，
    // 直接突破服务器侧约 333KB/s 的出网上限，限速形同虚设。
    // 现在只标记「这条流是否受限」，额度由整条隧道共享的那一个桶统一发放（见 throttleBucket）。
    const throttled = Boolean(throttleBucket)
      && throttle.paths.some((p) => String(msg.path).includes(p));
    const s = {
      kind: 'http', req: null, res: null, pending: [], pendingBytes: 0, paused: false, ended: false,
      throttled,
      // 上传方向（缺陷5）：upQueue 是「上游写不动时」的待写队列，upBytes 是它的字节数，
      // upBlocked 表示已进入排队模式（后续 BODY 帧不再直写），upEnded 表示结束帧已经收到
      // 但还在等积压冲刷完，drainHooked 保证一条流同时只挂一个 drain 监听。
      upQueue: [], upBytes: 0, upBlocked: false, upEnded: false, drainHooked: false,
    };
    streams.set(id, s);

    let req;
    try {
      req = http.request({
        host: '127.0.0.1',
        port,
        method,
        path: msg.path,
        headers,
      });
    } catch (err) {
      streams.delete(id);
      return sendError(id, err?.message ?? 'request failed');
    }
    s.req = req;
    // 缺陷1（长流被自己杀掉，约 35s 一条）：
    // Node 的 req.setTimeout 是**整条 socket 的空闲超时**，不是"等响应头超时"。
    // SSE/ego 实时流一旦被背压（我们对上游 res.pause()），socket 上就长时间没有
    // 新字节流入，30s 后这个回调照样触发 —— 每条约 35s 的 ego 长流就这样被自己掐断。
    // 注释和常量名 UPSTREAM_HEADER_TIMEOUT_MS 都表明本意只是"握手一直没有响应头就失败"，
    // 所以收到 response（响应头已到）后必须立刻清除它（见下面的 req.setTimeout(0)）。
    req.setTimeout(UPSTREAM_HEADER_TIMEOUT_MS, () => {
      sendError(id, 'upstream timeout');
      dropStream(id);
    });
    req.on('response', (res) => {
      // 响应头已经到达：撤掉"等响应头"计时器（它是整条 socket 的空闲超时，见上）。
      // 这里不再给响应体设空闲超时 —— 长活流静默是正常状态（ego 实时流可能几十秒
      // 没有新帧），真正的死连接由 socket error / 'close' 与隧道心跳负责识别。
      // 若给响应体也设 30s，等于把缺陷1 换个地方复现。
      req.setTimeout(0);
      s.res = res;
      sendJson(TYPE.HTTP_HEAD, id, {
        status: res.statusCode ?? 502,
        headers: buildDownstreamHeaders(res.headers),
      });
      res.on('data', (chunk) => {
        if (!streams.has(id)) return;
        // 限流的流一律排队，由 pumpStream 按共享令牌桶的节奏发；直接 send 会绕过限速
        if (s.throttled) {
          s.pending.push(Buffer.from(chunk));
          s.pendingBytes += chunk.length;
          // 入队时登记到 FIFO 队列尾部；排空后 pumpTimer 会自动出队，下次来数据再排到队尾，
          // 这样 6 条流是轮转共享 1×bps，而不是第一条吃满、其余饿死（缺陷3）。
          throttleQueue.add(id);
          if (s.pendingBytes > MAX_HTTP_RESPONSE_PENDING_BYTES) {
            logWarn?.('dsh-pocket relay: throttled stream pending overflow, aborting %s', id);
            throttleQueue.delete(id);
            dropStream(id);
            return;
          }
          // 攒到半程就暂停上游，让生产端（ego）自己慢下来，而不是无限堆内存
          if (!s.paused && s.pendingBytes > MAX_HTTP_RESPONSE_PENDING_BYTES / 2) {
            s.paused = true;
            try { res.pause(); } catch { /* 忽略 */ }
          }
          return;
        }
        if (ws?.bufferedAmount > MAX_TUNNEL_BUFFERED_BYTES / 2) {
          s.pending.push(Buffer.from(chunk));
          s.pendingBytes += chunk.length;
          if (s.pendingBytes > MAX_HTTP_RESPONSE_PENDING_BYTES) {
            // 审计 F8：宁可断这一条流，也不让内存无限增长
            logWarn?.('dsh-pocket relay: response pending overflow, aborting stream %s', id);
            dropStream(id);
            return;
          }
          if (!s.paused) {
            s.paused = true;
            try { res.pause(); } catch { /* 忽略 */ }
          }
          return;
        }
        // 大响应分块发送，避免单帧超过 8MB 上限
        for (let off = 0; off < chunk.length; off += HTTP_RESPONSE_CHUNK_BYTES) {
          const part = chunk.subarray(off, off + HTTP_RESPONSE_CHUNK_BYTES);
          if (!send(encodeFrameParts(TYPE.HTTP_CHUNK, id, part))) {
            s.pending.push(Buffer.from(chunk.subarray(off)));
            s.pendingBytes += chunk.length - off;
            break;
          }
        }
      });
      res.on('end', () => {
        if (!streams.has(id)) return;
        // 排空剩余块再发 httpEnd；有积压则交给定时器，这里标记结束
        if (s.pending.length > 0) {
          s.ended = true;
          return;
        }
        send(encodeFrame(TYPE.HTTP_END, id));
        streams.delete(id);
      });
      res.on('error', (err) => {
        sendError(id, err?.message ?? 'response error');
        dropStream(id);
      });
    });
    req.on('error', (err) => {
      sendError(id, err?.message ?? 'request error');
      dropStream(id);
    });
  }

  /**
   * 上传方向的水位（缺陷5）。
   *
   * 上传方向上没有任何流控帧：服务器只管把浏览器的请求体一股脑塞进 RELAY 的
   * HTTP_BODY 帧推过来，本机只能靠「上游 socket 自己写不动了」来感知压力。
   * 旧实现直接 `s.req.write(payload)` 不管返回值，于是浏览器传大文件时
   * 数据全堆在 relay-client 的 JS 缓冲里（实测 2s 内 RSS 涨 268MB），
   * 直到服务器侧 MAX_UPLOAD 兜底断流才停 —— 期间进程可能已经被 OOM 杀掉。
   *
   * 现在的策略：
   * 1) write() 返回 false 就停止直写，后续 BODY 帧先入本流的队列，等 'drain' 再冲刷；
   * 2) 单流队列硬上限 MAX_UPLOAD_BACKLOG_BYTES，超了就断这一条流
   *    （宁可一条上传失败，也不让整个隧道进程被撑爆）；
   * 3) 队列总量超过半程时暂停隧道 WS 的读取（ws.pause()）—— 这是唯一能真正
   *    传到浏览器端的背压：本机不读，服务器侧 tunnel.buffered() 就会涨，
   *    服务器那套 req.pause() 就会把浏览器按住，形成端到端闭环；
   * 4) 队列降到低水位后 ws.resume()。
   *    注意 ws.pause() 会连 PING/PONG 一起停掉，所以心跳判活对「正在暂停读取」
   *    做了豁免（见 heartbeatTimer），否则一次大上传会被误判成链路死亡。
   */
  function uploadBacklogBytes() {
    let total = 0;
    for (const s of streams.values()) {
      if (s.kind === 'http') total += s.upBytes ?? 0;
    }
    return total;
  }

  function pauseTunnelReads() {
    if (tunnelPaused || !ws || ws.readyState !== WebSocket.OPEN) return;
    tunnelPaused = true;
    // 只暂停「从隧道读」，不影响写：PONG 仍能发出去，只是暂缓处理对端帧
    try { ws.pause(); } catch { /* 已关闭 */ }
  }

  function resumeTunnelReads() {
    if (!tunnelPaused) return;
    tunnelPaused = false;
    try { ws.resume(); } catch { /* 已关闭 */ }
  }

  /** 把一条流的上传队列尽量冲给上游；上游再次写不动就留到下一个 drain。 */
  function pumpUpload(id, s) {
    while (s.upQueue.length > 0) {
      if (!s.req || !streams.has(id)) return;
      const buf = s.upQueue[0];
      let ok;
      try {
        ok = s.req.write(buf);
      } catch (err) {
        sendError(id, err?.message ?? 'write failed');
        dropStream(id);
        return;
      }
      s.upQueue.shift();
      s.upBytes -= buf.length;
      if (!ok) {
        // 上游缓冲又满了：挂一次 drain 再回来冲刷（只挂一次，避免监听器堆积）
        armUploadDrain(id, s);
        return;
      }
    }
    // 队列排空：水位降下来就把隧道读取恢复，别让背压停在这里
    s.upBlocked = false;
    if (s.upEnded && s.req) {
      // 结束帧之前到的那一批已经全部写进上游，现在可以真正 end 了
      s.upEnded = false;
      try { s.req.end(); } catch { /* 已结束 */ }
    }
    if (uploadBacklogBytes() <= MAX_UPLOAD_BACKLOG_BYTES / 4) resumeTunnelReads();
  }

  function armUploadDrain(id, s) {
    if (s.drainHooked) return;
    s.drainHooked = true;
    s.req.once('drain', () => {
      s.drainHooked = false;
      if (!streams.has(id)) return;
      pumpUpload(id, s);
    });
  }

  function handleHttpBody(id, payload) {
    const s = streams.get(id);
    if (!s || s.kind !== 'http' || !s.req) return;
    if (payload.length === 0) {
      // 结束帧必须排在已排队的请求体之后：还有积压就先挂起，冲刷完再 end
      if (s.upQueue.length > 0) {
        s.upEnded = true;
        return;
      }
      try { s.req.end(); } catch { /* 已结束 */ }
      return;
    }
    if (s.upEnded) return;
    // 已经进入排队模式（上一次 write 返回 false）：先入队，等 drain 统一冲刷
    if (s.upBlocked || s.upQueue.length > 0) {
      s.upQueue.push(payload);
      s.upBytes += payload.length;
      if (s.upBytes > MAX_UPLOAD_BACKLOG_BYTES) {
        // 硬上限：这条流的上游明显不收了，断它而不是陪着它一起吃内存
        logWarn?.('dsh-pocket relay: upload backlog overflow, aborting stream %s', id);
        sendError(id, 'upload backlog overflow');
        dropStream(id);
        return;
      }
      if (uploadBacklogBytes() > MAX_UPLOAD_BACKLOG_BYTES / 2) pauseTunnelReads();
      return;
    }
    try {
      if (s.req.write(payload)) return;
      // 上游写不动了：本流转入排队模式，等 drain
      s.upBlocked = true;
      armUploadDrain(id, s);
    } catch (err) {
      sendError(id, err?.message ?? 'write failed');
      dropStream(id);
    }
  }

  function handleWsUpgrade(id, payload) {
    const msg = parseJson(payload);
    if (!msg) return sendJson(TYPE.WS_ERROR, id, { message: 'bad upgrade frame' });
    // T-02：WS 与 HTTP 共用 streams 表，超限时必须明确回错误帧，不能悄悄开第 65 条流。
    if (streams.size >= MAX_CONCURRENT_HTTP) {
      return sendJson(TYPE.WS_ERROR, id, { message: 'too many concurrent requests / 并发流已满' });
    }
    if (!isSafePath(msg.path)) return sendJson(TYPE.WS_ERROR, id, { message: 'bad upgrade path' });
    const { headers } = buildUpstreamHeaders(msg.headers, { host: publicHost });
    let up;
    try {
      up = new WebSocket(`ws://127.0.0.1:${port}${msg.path}`, {
        headers,
        perMessageDeflate: false,
        maxPayload: MAX_WS_PAYLOAD_BYTES,
        handshakeTimeout: UPSTREAM_HEADER_TIMEOUT_MS,
      });
    } catch (err) {
      const status = statusOfUpgradeError(err);
      return sendJson(TYPE.WS_ERROR, id, status
        ? { message: err?.message ?? 'upgrade failed', status }
        : { message: err?.message ?? 'upgrade failed' });
    }
    const s = {
      kind: 'ws',
      ws: up,
      opened: false,
      toTunnel: [],      // 上游 → 隧道：整帧排队，等隧道 bufferedAmount 回落
      toTunnelBytes: 0,
      toUpstream: [],    // 隧道 → 上游：整帧排队，等上游 bufferedAmount 回落
      toUpstreamBytes: 0,
    };
    streams.set(id, s);
    up.on('open', () => {
      s.opened = true;
      send(encodeFrame(TYPE.WS_OPEN, id));
    });
    up.on('message', (data, isBinary) => {
      const buf = Buffer.isBuffer(data) ? data : Buffer.from(String(data), 'utf8');
      // 同 relay 侧：WS 消息不能切片，切片等于把一条 JSON 拆成几帧。
      if (buf.length > MAX_FRAME_BYTES) {
        clearWsQueues(s);
        streams.delete(id);
        const sig = Buffer.alloc(2);
        sig.writeUInt16BE(WS_BACKPRESSURE_CLOSE_CODE, 0);
        send(encodeFrame(TYPE.WS_CLOSE, id, sig));
        try { up.terminate(); } catch { /* 忽略 */ }
        return;
      }
      const parts = encodeFrameParts(isBinary ? TYPE.WS_BINARY : TYPE.WS_TEXT, id, buf);
      // 水位按线上字节算；硬上限只算正文——8MB 正文的合法单帧不能被 9 字节帧头顶超限。
      // 单帧自己就超过水位时先入队，由 pump 按 watermark 发送。
      if (HEADER_LEN + buf.length > WS_PUMP_BUFFER_GATE_BYTES
        || ws?.bufferedAmount > WS_PUMP_BUFFER_GATE_BYTES
        || s.toTunnel.length > 0) {
        s.toTunnel.push(parts);
        s.toTunnelBytes += buf.length;
        wsQueuedBytes += buf.length;
        if (s.toTunnelBytes > MAX_HTTP_RESPONSE_PENDING_BYTES || wsQueuedBytes > MAX_TUNNEL_BUFFERED_BYTES) {
          overflowWsStream(id, s, 'downstream backlog overflow');
          return;
        }
        return;
      }
      send(parts);
    });
    up.on('close', (code) => {
      if (!streams.has(id)) return;
      clearWsQueues(s);
      const sig = Buffer.alloc(2);
      sig.writeUInt16BE(Number.isInteger(code) && code > 0 ? code : 1000, 0);
      send(encodeFrame(TYPE.WS_CLOSE, id, sig));
      streams.delete(id);
    });
    up.on('error', (err) => {
      if (!streams.has(id)) return;
      clearWsQueues(s);
      if (s.opened) {
        // 已经对浏览器开口了：用 close 帧收尾，否则浏览器侧会挂着一个死连接
        const sig = Buffer.alloc(2);
        sig.writeUInt16BE(1011, 0);
        send(encodeFrame(TYPE.WS_CLOSE, id, sig));
      } else {
        // 带上握手失败时的 HTTP 状态码（ws 的报错形如 "Unexpected server response: 401"）。
        // 中转据此把真实状态回给浏览器：401 就是「没登录/口令失效」，
        // 让浏览器自己跳回 PIN 页，而不是收到 502 之后每隔十几秒无限重试。
        const status = statusOfUpgradeError(err);
        sendJson(TYPE.WS_ERROR, id, status
          ? { message: truncateUtf8(err?.message ?? 'upstream ws error', 512), status }
          : { message: truncateUtf8(err?.message ?? 'upstream ws error', 512) });
      }
      streams.delete(id);
    });
  }

  function forwardToWs(id, payload, binary) {
    const s = streams.get(id);
    if (!s || s.kind !== 'ws') return;
    if (payload.length > WS_PUMP_BUFFER_GATE_BYTES
      || s.ws?.bufferedAmount > WS_PUMP_BUFFER_GATE_BYTES
      || s.toUpstream.length > 0) {
      s.toUpstream.push({ payload, binary });
      s.toUpstreamBytes += payload.length;
      wsQueuedBytes += payload.length;
      if (s.toUpstreamBytes > MAX_HTTP_RESPONSE_PENDING_BYTES || wsQueuedBytes > MAX_TUNNEL_BUFFERED_BYTES) {
        overflowWsStream(id, s, 'upstream backlog overflow');
      }
      return;
    }
    sendToUpstreamWs(s, payload, binary);
  }

  function closeUpstreamWs(id, payload) {
    const s = streams.get(id);
    if (!s || s.kind !== 'ws') return;
    clearWsQueues(s);
    let code = 1000;
    if (payload.length >= 2) code = payload.readUInt16BE(0);
    if (!Number.isInteger(code) || code < 1000 || code > 4999) code = 1000;
    try { s.ws.close(code); } catch { /* 忽略 */ }
    streams.delete(id);
  }

  /** 建连 → 注册 → resolve。断线后按退避重连（除非 kill）。 */
  function connect() {
    return new Promise((resolve, reject) => {
      registration = { resolve, reject };
      registered = false;
      onPhase('registering');

      let socket;
      try {
        socket = new WebSocket(url, {
          perMessageDeflate: false,
          maxPayload: MAX_WS_PAYLOAD_BYTES,
          handshakeTimeout: 15_000,
        });
      } catch (err) {
        reject(err);
        return;
      }
      ws = socket;
      const decoder = createFrameDecoder(onFrame, {
        onError: (err) => logWarn?.('dsh-pocket relay: frame error: %s', err?.message ?? err),
      });
      const failTimer = setTimeout(() => {
        if (registered) return;
        try { socket.terminate(); } catch { /* 忽略 */ }
        reject(new Error('自建中转注册超时（检查地址/密钥/证书） | relay registration timed out'));
      }, 20_000);
      failTimer.unref?.();

      socket.on('open', () => {
        lastSeenAt = Date.now();
        send(jsonFrame(TYPE.REGISTER, 0, {
          instanceId, name, secret,
          protocol: { v: PROTOCOL_VERSION, version: CLIENT_VERSION, minRelay: MIN_RELAY_VERSION, capabilities: ['http', 'ws'] },
        }));
        onPhase('registering');
      });
      socket.on('message', (data) => {
        decoder.push(Buffer.isBuffer(data) ? data : Buffer.from(data));
      });
      socket.on('close', (code, reasonBuf) => {
        if (process.env.RELAY_DEBUG) console.error('[relay-client] tunnel socket closed', { code, registered });
        // 这一条连接已经死了：把心跳停掉，但保留 registered 语义用于下面的分支判断
        clearInterval(heartbeatTimer);
        heartbeatTimer = null;
        clearTimeout(failTimer);
        // 缺陷4：连接没活到「稳定」就断了 → 撤掉清零定时器，退避继续往下指数增长。
        // 这就是「半死链路不再 1s 一次重连风暴」的落点：定时器只在连接活满
        // STABLE_TUNNEL_MS 之后才会触发，在那之前每次断开都会把它清掉。
        if (stableTimer) { clearTimeout(stableTimer); stableTimer = null; }
        // 缺陷5：旧 socket 上的暂停状态没有意义了，新连接必须从「在读」开始，
        // 否则重连后这条隧道永远收不到帧（表现为隧道静默变砖）。
        tunnelPaused = false;
        dropAllStreams();
        const reason = reasonBuf?.length ? truncateUtf8(reasonBuf.toString('utf8'), 200) : '';
        if (!registered) {
          reject(new Error(`自建中转被拒绝（code=${code}${reason ? `, ${reason}` : ''}） | relay closed the tunnel (code=${code})`));
          return;
        }
        // 已注册成功后断开 → 自动重连。
        // 注意：只有"不该再连"的情况才算隧道结束（emitExit）。中转重启（1001 going away）、
        // 网络抖动（1006）都只是链路掉了——emitExit 会让调用方把状态打成故障并停掉，
        // 表现为「服务器重启一次，隧道就再也不回来」。
        if (killed) return;
        if (code === CLOSE_REPLACED) {
          // 同一个 instanceId 被另一个连接顶替（通常是自己重启后旧进程还活着）。
          // 这里绝不能重连：两个进程会互相顶替，形成无限拉锯。
          logWarn?.('dsh-pocket relay: replaced by another connection, not reconnecting | 已被另一个连接顶替，本隧道停止重连');
          killed = true;
          emitExit(code);
          return;
        }
        logWarn?.(
          'dsh-pocket relay: tunnel connection lost (code=%s), reconnecting | 自建中转连接断开（code=%s），重连中',
          code,
          code,
        );
        scheduleReconnect(code);
      });
      socket.on('error', (err) => {
        if (!registered) {
          clearTimeout(failTimer);
          reject(err instanceof Error ? err : new Error(String(err)));
        } else {
          logWarn?.('dsh-pocket relay: socket error: %s', err?.message ?? err);
        }
      });

      heartbeatTimer = setInterval(() => {
        const stale = Date.now() - lastSeenAt > PONG_TIMEOUT_MS;
        // 缺陷5：正在因上传积压暂停读取时，PONG 也一起被压在 ws 的接收缓冲里，
        // lastSeenAt 自然不会更新。这时不能判死，否则一次大文件上传就会
        // 触发「心跳超时 → 重连 → 上传中断」。等背压解除后再按正常节奏判。
        if (stale && !tunnelPaused) {
          logWarn?.('dsh-pocket relay: heartbeat timeout, reconnecting | 心跳超时，重连中');
          try { socket.terminate(); } catch { /* 忽略 */ }
          return;
        }
        send(encodeFrame(TYPE.PING, 0));
      }, HEARTBEAT_INTERVAL_MS);
      heartbeatTimer.unref?.();
    });
  }

  function scheduleReconnect(code) {
    if (killed || retryTimer) {
      if (process.env.RELAY_DEBUG) {
        console.error('[relay-client] skip reconnect', { killed, hasRetryTimer: Boolean(retryTimer), code });
      }
      return;
    }
    const wait = Math.round(backoff * (0.8 + Math.random() * 0.4));
    backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
    logInfo('dsh-pocket relay: reconnecting in %dms (code=%s) | 自建中转 %dms 后重连', wait, code, wait);
    retryTimer = setTimeout(() => {
      retryTimer = null;
      if (killed) return;
      onPhase('registering');
      connect().catch((err) => {
        logWarn?.('dsh-pocket relay: reconnect failed: %s', err?.message ?? err);
        scheduleReconnect(0);
      });
    }, wait);
    // 注意：这里绝不要 unref()。
    // 断线后 socket 已销毁、心跳定时器也是 unref 的，若重连定时器再 unref，
    // Node 的事件循环就没有任何 ref 句柄了 —— 进程会「安静地退出」，
    // 表现为「中转一重启，隧道再也不回来」，而且日志停在 socket closed 那一行。
    // 隧道守护进程必须靠这个定时器活着。
  }

  function kill() {
    killed = true;
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
    clearInterval(pumpTimer);
    if (retryTimer) { clearTimeout(retryTimer); retryTimer = null; }
    if (stableTimer) { clearTimeout(stableTimer); stableTimer = null; }
    dropAllStreams();
    try { ws?.close(1000); } catch { /* 忽略 */ }
    ws = null;
    tunnelPaused = false;
  }

  function onExit(cb) {
    exitHandlers.add(cb);
    if (killed) cb(exitCode);
    return () => exitHandlers.delete(cb);
  }

  const onAbort = () => kill();
  signal?.addEventListener?.('abort', onAbort, { once: true });
  if (signal?.aborted) {
    kill();
    throw new Error('隧道启动已取消 | tunnel start aborted');
  }

  try {
    return await connect();
  } catch (err) {
    kill();
    throw err;
  }
}
