#!/usr/bin/env node
// dsh-pocket 自建中转服务端（跑在你自己的服务器上，不依赖第三方隧道）。
//
// 拓扑：
//   浏览器 ──https──▶ nginx ──http──▶ relay:8790 ──(ws 隧道)──▶ 这台 Mac 上的 dsh-pocket ──▶ 127.0.0.1:3081
//   Mac 侧主动出站连 relay:8791/_relay/connect，注册后双方复用这一条长连接搬字节。
//
// 责任边界（重要）：
//   * 认证不在这里。PIN、cookie、Host→loopback 改写、页内注入全部由 Mac 侧的
//     lib/proxy.mjs 完成——relay 只是一根"能识别 HTTP/WS 边界的管子"。
//   * 这里只做两件事：① 校验隧道注册密钥；② 清洗入站头（Host 强制重建、
//     X-Real-IP 只认 nginx 给的、逐跳头丢弃、CL+TE 冲突拒绝），把SSRF 与
//     限速绕过挡在门外（见 docs/自建中转-安全审计.md 的 F1/F2/F6）。
//
// 协议：与 dsh-mobile-plugin 的 v2 二进制帧一致，见 lib/relay-protocol.mjs。
//
// 环境变量：
//   RELAY_SECRET          隧道注册密钥（必填，≥32 字符）
//   RELAY_PUBLIC_HOST     公网主机名（必填，如 relay.example.com:8443），用于重建 Host
//   RELAY_PORT_BUSY       业务口（默认 8790）
//   RELAY_PORT_CONTROL    控制口（默认 8791）
//   RELAY_BIND            绑定地址（默认 127.0.0.1，只允许 nginx 直连）
//   RELAY_MAX_UPLOAD      单请求体上限字节（默认 256MB）

import { readFileSync } from 'node:fs';
import http from 'node:http';
import { createHash, timingSafeEqual } from 'node:crypto';
import { fileURLToPath } from 'node:url';

import { WebSocketServer, WebSocket } from 'ws';

import {
  ALLOWED_METHODS,
  HEADER_LEN,
  HEARTBEAT_INTERVAL_MS,
  HOP_BY_HOP,
  MAX_CONCURRENT_STREAMS,
  MAX_FRAME_BYTES,
  MAX_HTTP_PENDING_BYTES,
  MAX_TUNNEL_BUFFERED_BYTES,
  MAX_UPLOAD_BYTES,
  MAX_WS_PAYLOAD_BYTES,
  PONG_TIMEOUT_MS,
  PROTOCOL_VERSION,
  RELAY_PORT_BUSY_DEFAULT,
  RELAY_PORT_CONTROL_DEFAULT,
  TYPE,
  WS_BACKPRESSURE_CLOSE_CODE,
  createFrameDecoder,
  createTtlMap,
  encodeFrame,
  encodeFrameParts,
  evaluateCompatibility,
  isIpLiteral,
  isSafePath,
  jsonFrame,
  parseJson,
  truncateUtf8,
} from '../lib/relay-protocol.mjs';

/** 版本与最低插件要求只从 relay 仓自己的 package.json 读，不放共享契约。 */
const relayManifest = (() => {
  try {
    return JSON.parse(readFileSync(fileURLToPath(new URL('./package.json', import.meta.url)), 'utf8'));
  } catch {
    return { version: '0.0.0', dshPocket: {} };
  }
})();
const RELAY_VERSION = String(relayManifest.version ?? '0.0.0');
const MIN_PLUGIN_VERSION = String(relayManifest.dshPocket?.minPlugin ?? '0.0.0');

const BIND = process.env.RELAY_BIND || '127.0.0.1';
const PORT_BUSY = Number(process.env.RELAY_PORT_BUSY || RELAY_PORT_BUSY_DEFAULT);
const PORT_CONTROL = Number(process.env.RELAY_PORT_CONTROL || RELAY_PORT_CONTROL_DEFAULT);
const RAW_PUBLIC_HOST = String(process.env.RELAY_PUBLIC_HOST || '').trim().toLowerCase();
const RAW_PUBLIC_PORT = String(process.env.RELAY_PUBLIC_PORT || '').trim();
// RELAY_PUBLIC_HOST 可以写成 "域名" 或 "域名:端口"（同一域名下的非 443 端口部署，
// 例如 relay.example.com:8443 —— 443 被别的站点占着时只能这么放）。
const PUBLIC_HOST_MATCH = /^([a-z0-9.-]+)(?::(\d+))?$/.exec(RAW_PUBLIC_HOST);
const PUBLIC_HOST = PUBLIC_HOST_MATCH ? PUBLIC_HOST_MATCH[1] : RAW_PUBLIC_HOST;
const PUBLIC_PORT = (PUBLIC_HOST_MATCH && PUBLIC_HOST_MATCH[2]) || RAW_PUBLIC_PORT || '';
// Host 头里带不带端口要跟浏览器一致（8443 时是 host:8443）
const PUBLIC_AUTHORITY = PUBLIC_PORT && PUBLIC_PORT !== '443' ? `${PUBLIC_HOST}:${PUBLIC_PORT}` : PUBLIC_HOST;
// 二维码/跳转里用的完整 origin
const PUBLIC_ORIGIN = `https://${PUBLIC_AUTHORITY}`;
// 每台设备自己的子域：<slug>.relay.example.com。
// slug 由 instanceId 派生（persistent：instanceId 存在 ~/.dsh/dsh-pocket/settings.json 里，
// 重装以外不会变），所以「自动、唯一、持久」，不用编号、不用手工分配。
const DEVICE_DOMAIN = String(process.env.RELAY_DEVICE_DOMAIN || PUBLIC_HOST).trim().toLowerCase();
const DEVICE_SUFFIX = `.${DEVICE_DOMAIN}`;
const SECRET = String(process.env.RELAY_SECRET || '').trim();
const MAX_UPLOAD = Number(process.env.RELAY_MAX_UPLOAD || MAX_UPLOAD_BYTES);
// 测试专用详细状态端点：线上健康检查必须去标识，测试又需要观察每条隧道的流数、
// 心跳与实例号。与 RELAY_TEST_REGISTER_TIMEOUT_MS 同一套双门闩：必须同时满足
// NODE_ENV=test 且 RELAY_TEST_STATUS=1；生产环境两个条件都成立不了。
const TEST_STATUS_ENABLED =
  process.env.NODE_ENV === 'test' && process.env.RELAY_TEST_STATUS === '1';

const UPSTREAM_BODY_CHUNK = 64 * 1024;
/** WS 没有 drain 事件：用 25ms 定时器按水位门排空整帧队列（与客户端同节拍）。 */
const WS_PUMP_INTERVAL_MS = 25;
/** WS 转发水位门，与客户端 PUMP_BUFFER_GATE_BYTES 同值；单帧超门限先入队。 */
const WS_PUMP_BUFFER_GATE_BYTES = 512 * 1024;
const CONTROL_PATH = '/_relay/connect';
// dsh-mobile-plugin 把隧道地址写死成 `<relayUrl>/tunnel`（该插件 lib/relay/core.js），
// 而本中转的控制口在 `/_relay/connect`。两个路径都收：控制口上直接认，
// 业务口上把 `/tunnel` 的 upgrade 也当控制连接接管（线上 nginx 未给该路径转发时用它）。
const MOBILE_TUNNEL_PATH = '/tunnel';
const TUNNEL_PATHS = new Set([CONTROL_PATH, MOBILE_TUNNEL_PATH]);
// dsh-mobile-plugin 与手机 App 判「这个地址是不是一台中转」的两步探活（见该插件
// lib/routes/control-plane.js 的 probe-relays 与 lib/mobile/relay-control.js）：
// 先 `<relayUrl>/healthz` 要 2xx，再 `/api/mobile/v1/health` 且 `service` 必须恰好是
// `dsh-mobile-relay`——只看 /healthz 的话任何静态站都能冒充中转。这两条问的是**中转自己**
// 的对外地址，所以在业务口上本地应答，不穿过隧道。
const MOBILE_HEALTH_PATHS = new Set(['/healthz', '/api/mobile/v1/health']);
const MOBILE_HEALTH_SERVICE = 'dsh-mobile-relay';
// 注册窗口是安全控制 F4（连接建立后 5 秒内未 register 即断开，见 docs/安全/2026-11-12-自建中转安全审计.md）。
// 生产恒为 5000 ms。测试为免真等 5 秒，允许注入更短窗口，但必须同时满足 NODE_ENV=test
// 且覆盖值是正整数；双重门闩防止误配或生产环境把这条安全窗口改短。
const TEST_REGISTER_TIMEOUT_MS = Number(process.env.RELAY_TEST_REGISTER_TIMEOUT_MS);
const REGISTER_TIMEOUT_MS =
  process.env.NODE_ENV === 'test'
  && Number.isInteger(TEST_REGISTER_TIMEOUT_MS)
  && TEST_REGISTER_TIMEOUT_MS > 0
    ? TEST_REGISTER_TIMEOUT_MS
    : 5_000;
const MAX_FAILED_REGISTRATIONS_PER_MIN = 5;
// T-05：失败计数按 IP 存，伪造来源或大量不同来源不能把这张表撑到无限大。
// TTL 与 60s 限速窗口同长，容量按单台中转的合理规模给上限。
const FAILED_ATTEMPT_TTL_MS = 60_000;
const MAX_FAILED_ATTEMPT_IPS = 4096;

if (!PUBLIC_HOST) fail('缺少 RELAY_PUBLIC_HOST（公网主机名，用于重建 Host 头）');
if (SECRET.length < 32) fail('RELAY_SECRET 至少 32 个字符');
if (!Number.isInteger(PORT_BUSY) || !Number.isInteger(PORT_CONTROL) || PORT_BUSY === PORT_CONTROL) {
  fail('RELAY_PORT_BUSY / RELAY_PORT_CONTROL 必须是两个不同的整数端口');
}

function fail(message) {
  console.error(`[relay] ${message}`);
  process.exit(2);
}

// instanceId → 稳定的子域标签。取 sha256 前 10 位十六进制并加 d 前缀（DNS label 合法、不撞保留名）。
function slugFor(instanceId) {
  return `d${createHash('sha256').update(String(instanceId)).digest('hex').slice(0, 10)}`;
}

function deviceOrigin(slug) {
  const authority = PUBLIC_PORT && PUBLIC_PORT !== '443' ? `${slug}${DEVICE_SUFFIX}:${PUBLIC_PORT}` : `${slug}${DEVICE_SUFFIX}`;
  return `https://${authority}`;
}

function log(...args) {
  console.log(`[relay] ${new Date().toISOString()}`, ...args);
}

function warn(...args) {
  console.warn(`[relay] ${new Date().toISOString()}`, ...args);
}

// ---------- 隧道登记表 ----------
// 单实例为主（一台 Mac 一条隧道），但登记表按 instanceId 存，多实例可以共存并按 Host 路由。
/** @type {Map<string, Tunnel>} */
const tunnels = new Map();

class Tunnel {
  constructor(ws, { instanceId, name, publicUrl, remoteIp }) {
    this.ws = ws;
    this.instanceId = instanceId;
    this.name = name;
    this.publicUrl = publicUrl;
    this.slug = '';
    this.remoteIp = remoteIp;
    this.connectedAt = Date.now();
    this.lastSeenAt = Date.now();
    this.streams = new Map(); // id → Stream
    this.nextId = 1;
    this.alive = true;
    /** 整条隧道两个方向的 WS 队列字节数；上限沿用 MAX_TUNNEL_BUFFERED_BYTES。 */
    this.wsQueuedBytes = 0;
  }

  get hostname() {
    try {
      return new URL(this.publicUrl).hostname.toLowerCase();
    } catch {
      return '';
    }
  }

  allocId() {
    for (let i = 0; i < 0xffffffff; i += 1) {
      const id = this.nextId;
      this.nextId = this.nextId >= 0xffffffff ? 1 : this.nextId + 1;
      if (!this.streams.has(id)) return id;
    }
    throw new Error('stream id exhausted');
  }

  send(frame) {
    if (this.ws.readyState !== WebSocket.OPEN) return false;
    try {
      if (Array.isArray(frame)) {
        const [header, body] = frame;
        if (body.length === 0) {
          this.ws.send(header, { binary: true });
        } else {
          // ws 8.x 的 send([a, b]) 会把数组当字节数组；用续帧让对端只看到一条完整消息。
          this.ws.send(header, { binary: true, fin: false });
          this.ws.send(body, { binary: true, fin: true });
        }
      } else {
        this.ws.send(frame);
      }
      return true;
    } catch {
      return false;
    }
  }

  sendJson(type, id, obj) {
    return this.send(jsonFrame(type, id, obj));
  }

  buffered() {
    return this.ws.bufferedAmount ?? 0;
  }

  /** 关掉所有流（隧道断开时）。 */
  dropAll(reason) {
    for (const [id, s] of this.streams) {
      this.streams.delete(id);
      clearWsQueues(this, s);
      s.destroy?.(reason);
    }
  }
}

/** 一条被代理的流：HTTP 请求/响应或一条 WebSocket。 */
class Stream {
  constructor(tunnel, id, kind) {
    this.tunnel = tunnel;
    this.id = id;
    this.kind = kind;
    // 缺陷2（issue #97）：浏览器侧的待写队列。
    // 旧实现里有三处错了：
    //   ① 隧道方向（ws.bufferedAmount）堵住时把响应块塞进 pending，然后用 `res.pause?.()`
    //      想"暂停上游"——但 pause() 是 IncomingMessage 的方法，ServerResponse 上根本没有，
    //      这行是死代码（`?.` 把 TypeError 吃掉，什么也没发生）；
    //   ② pending 只由一个挂在浏览器 socket 上的 'drain' 回调去 pump，而浏览器 socket
    //      在被写满时恰恰不会有 drain，于是队列永远排不掉；
    //   ③ pump() 里发的是 HTTP_CHUNK（朝 Mac 的方向），响应体等于原路退回给客户端丢掉。
    // 结果就是响应数据毫无阻挡地挤进内核/Node 缓冲，一路涨到 MAX_HTTP_PENDING_BYTES
    // 才从中截断浏览器连接：手机慢网下 6 秒能灌进 357MB（实测），连接说断就断。
    // 现在队列只服务于 res.write()：write() 返回 false 就停止写入并入队，等 res 自己的
    // 'drain' 再继续；只有队列真的超过 MAX_HTTP_PENDING_BYTES 才判定对端不要数据并断流。
    this.queue = [];
    this.queueBytes = 0;
    this.resBlocked = false; // res.write() 返回过 false，正在等 'drain'
    this.resQueued = false; // 已经挂过一次 once('drain')，避免重复挂
    this.upstreamEnded = false; // 对端发过 HTTP_END，等队列排空后再 end()
    this.headed = false;
    this.done = false;
    // WS 帧不能切片：两个方向都整帧排队，水位回落再发（不重排、不丢帧）。
    this.toTunnel = [];   // 浏览器 → Mac 隧道
    this.toTunnelBytes = 0;
    this.toBrowser = [];  // Mac 隧道 → 浏览器
    this.toBrowserBytes = 0;
  }

  /** 写一块响应体到浏览器；res 顶不住就入队，等 'drain' 再继续。 */
  writeRes(payload) {
    if (this.done || !this.res) return;
    // 已有积压时不能直接 write：否则新数据会插到队列前面，响应体顺序就乱了
    if (this.resBlocked || this.queue.length > 0) {
      this.enqueue(payload);
      return;
    }
    let ok = true;
    try {
      ok = this.res.write(payload);
    } catch {
      // 浏览器已经关了：不再往上抛，让 close 事件收尾
      this.done = true;
      this.clearQueue();
      return;
    }
    if (!ok) {
      this.resBlocked = true;
      this.armResDrain();
    }
  }

  enqueue(payload) {
    if (this.done) return;
    const buf = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
    this.queue.push(buf);
    this.queueBytes += buf.length;
    if (this.queueBytes > MAX_HTTP_PENDING_BYTES) {
      // 浏览器这么久一个字节都没消化（暂停、断网、被限流的移动网络），
      // 再攒下去就是把服务端内存当垃圾桶。这是唯一允许「从中间断流」的条件，
      // 也是旧实现唯一的兜底——区别是现在得先真的等过 drain 才会走到这里。
      warn('response backlog overflow on stream', this.id, `${this.queueBytes}B`);
      this.done = true;
      this.clearQueue();
      abortStream(this.tunnel, this.id, 'response backlog too large');
    }
  }

  armResDrain() {
    if (this.resQueued || this.done || !this.res) return;
    this.resQueued = true;
    this.res.once('drain', () => {
      this.resQueued = false;
      this.resBlocked = false;
      this.pumpRes();
    });
  }

  /** 队列排空 → 继续写；写完且对端已收尾就 end()。 */
  pumpRes() {
    if (this.done || !this.res) return;
    while (this.queue.length > 0) {
      const buf = this.queue.shift();
      this.queueBytes -= buf.length;
      let ok = true;
      try {
        ok = this.res.write(buf);
      } catch {
        this.done = true;
        this.clearQueue();
        return;
      }
      if (!ok) {
        this.resBlocked = true;
        this.armResDrain();
        return;
      }
    }
    if (this.upstreamEnded) this.finishRes();
  }

  /** 对端说响应体发完了：队列排空就 end()，否则交给 pumpRes 收尾。 */
  endRes() {
    if (this.done) return;
    this.upstreamEnded = true;
    if (this.queue.length === 0 && !this.resBlocked) this.finishRes();
  }

  finishRes() {
    if (this.done) return;
    this.done = true;
    // 流从登记表里摘掉的时机必须推迟到这里：队列里还有没写给浏览器的字节，
    // 提前 delete 会让 id 被复用，新流的数据串到旧连接上。
    this.tunnel.streams.delete(this.id);
    try { this.res?.end(); } catch { /* 忽略 */ }
  }

  clearQueue() {
    this.queue.length = 0;
    this.queueBytes = 0;
  }
}

// ---------- 入站头清洗 ----------
// 逐跳头名单与允许方法从 lib/relay-protocol.mjs 引入：server 只 import 这一个 lib 文件。
/**
 * 把 nginx 转来的请求头清洗成可以交给 Mac 侧的形式。
 *
 * @param {import('node:http').IncomingHttpHeaders} raw
 * @param {string} clientIp 真实客户端 IP（来自 nginx 的 X-Real-IP；没有则用 socket 地址）
 * @returns {{ headers: Record<string,string>, hostile: boolean }}
 */
function sanitizeInbound(raw, clientIp) {
  /** @type {Record<string,string>} */
  const headers = {};
  let hostile = false;
  const hasTE = raw['transfer-encoding'] !== undefined;
  const hasCL = raw['content-length'] !== undefined;
  if (hasTE && hasCL) hostile = true;
  for (const [name, value] of Object.entries(raw)) {
    const key = name.toLowerCase();
    if (HOP_BY_HOP.has(key)) continue;
    if (key === 'x-real-ip' || key === 'x-forwarded-for' || key === 'forwarded' || key === 'cf-connecting-ip') continue;
    if (value === undefined) continue;
    headers[key] = Array.isArray(value) ? value.join(', ') : String(value);
  }
  // F1：Host 由 relay 重建，浏览器给什么都不认
  headers.host = PUBLIC_AUTHORITY;
  // F2：真实客户端 IP 只认 nginx 写入的那一份，客户端自带的已被丢掉
  if (clientIp) headers['x-real-ip'] = clientIp;
  return { headers, hostile };
}

// F2：X-Real-IP 只认合法 IP，非法值一律当没带。isIpLiteral 从 relay-protocol.mjs 引入。
function isLoopbackAddress(addr) {
  if (typeof addr !== 'string') return false;
  const s = addr.trim();
  return s === '127.0.0.1' || s === '::1' || s === '::ffff:127.0.0.1';
}

// F2：只有对端是 loopback（nginx 本机转发）时才采信 X-Real-IP，且值必须是合法 IP 字面量。
// 非 loopback 对端伪造该头无效，退化为 socket 对端地址。
function clientIpOf(req) {
  const remote = req.socket.remoteAddress ?? '';
  const fromNginx = req.headers['x-real-ip'];
  if (isLoopbackAddress(remote) && typeof fromNginx === 'string' && isIpLiteral(fromNginx)) {
    return fromNginx.trim();
  }
  return remote;
}

/**
 * 按请求头选隧道。
 * ① `X-Dsh-Instance`（dsh-mobile-plugin 走中转时每个请求都带，值取自配对回包的
 *    instanceId）→ 精确命中那台机器；指名了却不在线时**不退回**其它隧道，
 *    猜错就是串台，宁可 503 让手机重连。头里只有"已注册隧道的 instanceId"能命中，
 *    所以它只在本中转的隧道集合里选路，不构成新入口（设备访问仍要宿主侧凭据）。
 * ② 设备自己的子域：`<slug>.relay.example.com` → 精确命中那台机器
 * ③ 主域名：只有一条隧道在线时直接用它（兼容单设备的老地址/二维码）
 * ④ 注册时自带 hostname 的按 hostname 兜底
 */
function pickTunnel(hostHeader, instanceHeader) {
  const wanted = typeof instanceHeader === 'string' ? instanceHeader.trim() : '';
  if (wanted !== '') {
    const hit = tunnels.get(wanted);
    return hit && hit.alive ? hit : null;
  }
  const host = String(hostHeader ?? '').toLowerCase().replace(/:\d+$/, '');
  if (host.endsWith(DEVICE_SUFFIX)) {
    const slug = host.slice(0, -DEVICE_SUFFIX.length);
    if (slug && !slug.includes('.')) {
      for (const t of tunnels.values()) if (t.slug === slug) return t;
    }
    return null;
  }
  if (tunnels.size === 1) return [...tunnels.values()][0];
  for (const t of tunnels.values()) {
    if (t.hostname && t.hostname === host) return t;
  }
  return null;
}

/**
 * Host 头是不是某台已注册设备的地址。
 *
 * 探活类路径（`/healthz`、`/api/mobile/v1/health`）问的是「中转本身」，只在**不是设备地址**
 * 时由中转自己答；设备地址上的同名路径照旧穿过隧道交给那台电脑 —— 手机对某台机器的探活
 * 走的就是设备地址，不能被中转截胡。
 */
function isDeviceHost(hostHeader) {
  const host = String(hostHeader ?? '').toLowerCase().replace(/:\d+$/, '');
  if (host === '') return false;
  for (const t of tunnels.values()) if (t.hostname && t.hostname === host) return true;
  return false;
}

// ---------- 注册失败限速（F4：密钥爆破） ----------
const failedAttempts = createTtlMap({
  ttlMs: FAILED_ATTEMPT_TTL_MS,
  maxEntries: MAX_FAILED_ATTEMPT_IPS,
}); // ip → { count, resetAt }

function registrationAllowed(ip) {
  const now = Date.now();
  const cur = failedAttempts.get(ip);
  if (!cur || now >= cur.resetAt) {
    failedAttempts.set(ip, { count: 0, resetAt: now + 60_000 });
    return true;
  }
  return cur.count < MAX_FAILED_REGISTRATIONS_PER_MIN;
}

function noteRegistrationFailure(ip) {
  const cur = failedAttempts.get(ip) ?? { count: 0, resetAt: Date.now() + 60_000 };
  cur.count += 1;
  failedAttempts.set(ip, cur);
}

function secretMatches(candidate) {
  const a = Buffer.from(String(candidate ?? ''), 'utf8');
  const b = Buffer.from(SECRET, 'utf8');
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

// ---------- 控制口：Mac 主动连进来 ----------
const control = http.createServer((req, res) => {
  // 控制口上唯一合法的入口是 WS upgrade；其余一律 404，不泄露任何信息
  res.writeHead(404, { 'content-type': 'text/plain' });
  res.end('not found\n');
});

const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_WS_PAYLOAD_BYTES });

control.on('upgrade', (req, socket, head) => {
  const path = (req.url ?? '').split('?')[0];
  if (!TUNNEL_PATHS.has(path)) {
    socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
    socket.destroy();
    return;
  }
  const ip = clientIpOf(req);
  if (!registrationAllowed(ip)) {
    warn('registration rate-limited for', ip);
    socket.write('HTTP/1.1 429 Too Many Requests\r\n\r\n');
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    onTunnelSocket(ws, ip);
  });
});

// 我们只实现线协议的一个子集：dsh-mobile-plugin 每 5 秒推一帧 SYNC（0x17），另有 APNs
// 推送、搬家、加密 blob 等我们明确不支持的帧。丢掉它们是设计里认下的损失（见
// docs/方案/2026-11-12-自建中转.md），但按帧打日志会一分钟刷十几行，冲掉真正要看的事件，
// 所以每种类型只提一次。
const warnedFrameTypes = new Set();
function warnUnknownFrame(type) {
  if (warnedFrameTypes.has(type)) return;
  warnedFrameTypes.add(type);
  warn('unknown frame type from tunnel:', type, '（同类帧后续不再重复提示）');
}

function onTunnelSocket(ws, ip) {
  let tunnel = null;
  let lastSeenAt = Date.now();
  const registerTimer = setTimeout(() => {
    if (tunnel) return;
    warn('control connection registered nothing in time, closing', ip);
    try { ws.close(1008, 'register timeout'); } catch { /* 忽略 */ }
  }, REGISTER_TIMEOUT_MS);

  const heartbeat = setInterval(() => {
    if (Date.now() - lastSeenAt > PONG_TIMEOUT_MS) {
      warn('tunnel heartbeat lost, terminating', tunnel?.instanceId ?? ip);
      try { ws.terminate(); } catch { /* 忽略 */ }
      return;
    }
    try { ws.send(encodeFrame(TYPE.PING, 0)); } catch { /* 忽略 */ }
  }, HEARTBEAT_INTERVAL_MS);

  const cleanup = () => {
    clearTimeout(registerTimer);
    clearInterval(heartbeat);
    if (!tunnel) return;
    // 只有登记表里还是"我这条"时才摘除，避免顶替场景下把新连接删掉
    if (tunnels.get(tunnel.instanceId) === tunnel) tunnels.delete(tunnel.instanceId);
    tunnel.dropAll('tunnel closed');
    tunnel.alive = false;
    log('tunnel closed:', tunnel.instanceId, tunnel.name);
  };

  const decoder = createFrameDecoder((type, id, payload) => {
    lastSeenAt = Date.now();
    // 测试用 /_relay/status 里的 lastSeenSecAgo 读的是 tunnel.lastSeenAt，和心跳用的
    // 局部变量不是同一个；不在这里同步的话测试读到的永远是「好久没消息」。
    if (tunnel) tunnel.lastSeenAt = Date.now();
    if (!tunnel) {
      if (type !== TYPE.REGISTER) {
        try { ws.close(1008, 'register first'); } catch { /* 忽略 */ }
        return;
      }
      // F4：upgrade 处的检查只挡「新建连接」。同一条连接可以在关闭握手期间连发多帧
      // REGISTER（ws.close() 不会让已排队的消息消失），所以每一帧都要复核限速。
      if (!registrationAllowed(ip)) {
        warn('registration rate-limited for', ip);
        try { ws.terminate(); } catch { /* 忽略 */ }
        return;
      }
      const msg = parseJson(payload) ?? {};
      if (!secretMatches(msg.secret)) {
        noteRegistrationFailure(ip);
        warn('bad registration secret from', ip);
        try { ws.close(1008, 'bad registration secret'); } catch { /* 忽略 */ }
        return;
      }
      // 版本检查只出声不硬断：老客户端没有 protocol 字段，按未知放行。
      // 运维设置 RELAY_FORCE_UPGRADE=1 才把明确过旧的客户端挡在门外。
      const compat = evaluateCompatibility(msg.protocol, 'dsh-pocket plugin', MIN_PLUGIN_VERSION);
      if (!compat.ok) {
        warn('outdated client from', ip, '|', compat.warning);
        if (process.env.RELAY_FORCE_UPGRADE === '1') {
          try { ws.close(1011, 'upgrade required'); } catch { /* 忽略 */ }
          return;
        }
      }
      const instanceId = String(msg.instanceId ?? '').trim() || ip;
      const requested = typeof msg.publicUrl === 'string' ? msg.publicUrl.trim() : '';
      const slug = slugFor(instanceId);
      const publicUrl = /^https?:\/\//i.test(requested) ? requested : deviceOrigin(slug);
      tunnel = new Tunnel(ws, { instanceId, name: String(msg.name ?? 'dsh-pocket'), publicUrl, remoteIp: ip });
      tunnel.slug = /^https?:\/\//i.test(requested) ? '' : slug;

      // F5：同一实例重复注册 = 旧连接已死或被顶替，踢掉旧的（1012 = service restart）
      const previous = tunnels.get(instanceId);
      if (previous && previous.ws !== ws) {
        // F5：顶替日志必须记 旧IP / 存活时长 / 新IP，便于事后定位是谁把谁踢了；只记 IP，不记密钥。
        const oldIp = previous.remoteIp ?? '?';
        const uptimeSec = Math.round((Date.now() - previous.connectedAt) / 1000);
        warn('replacing stale tunnel for instance', instanceId,
          `oldIp=${oldIp}`, `uptimeSec=${uptimeSec}`, `newIp=${ip}`);
        tunnels.delete(instanceId);
        try { previous.ws.close(1012, 'replaced by a new connection'); } catch { /* 忽略 */ }
      }
      tunnels.set(instanceId, tunnel);
      clearTimeout(registerTimer);
      // `mirror:false` 是 dsh-mobile-plugin 读的开关：它据此认定中转不存镜像，
      // 于是只推摘要、不推离线镜像帧（那类帧我们收到只会当未知帧丢掉）。
      tunnel.sendJson(TYPE.REGISTERED, 0, {
        publicUrl, instanceId, slug, mirror: false,
        protocol: { v: PROTOCOL_VERSION, version: RELAY_VERSION, minPlugin: MIN_PLUGIN_VERSION },
        ...(compat.ok ? {} : { warning: compat.warning }),
      });
      log('tunnel registered:', instanceId, tunnel.name, 'from', ip, '→', publicUrl);
      return;
    }

    switch (type) {
      case TYPE.PONG:
        return;
      case TYPE.PING:
        tunnel.send(encodeFrame(TYPE.PONG, 0));
        return;
      case TYPE.HTTP_HEAD:
        onHttpHead(tunnel, id, payload);
        return;
      case TYPE.HTTP_CHUNK:
        onHttpChunk(tunnel, id, payload);
        return;
      case TYPE.HTTP_END:
        onHttpEnd(tunnel, id);
        return;
      case TYPE.HTTP_ERROR:
        onHttpError(tunnel, id, payload);
        return;
      case TYPE.WS_OPEN:
        onWsOpen(tunnel, id);
        return;
      case TYPE.WS_TEXT:
        onWsFrame(tunnel, id, payload, false);
        return;
      case TYPE.WS_BINARY:
        onWsFrame(tunnel, id, payload, true);
        return;
      case TYPE.WS_CLOSE:
        onWsClose(tunnel, id, payload);
        return;
      case TYPE.WS_ERROR:
        onWsError(tunnel, id, payload);
        return;
      case TYPE.REVOKE_ALL:
        // 授权名单在宿主侧，中转没有可撤的设备：回一条空回执，免得它等满 10 秒报超时。
        tunnel.sendJson(TYPE.REVOKE_ALL_ACK, id, { ok: true, revoked: 0 });
        return;
      default:
        warnUnknownFrame(type);
    }
  }, {
    onError: (err) => warn('frame error:', err?.message ?? err),
  });

  ws.on('message', (data) => {
    decoder.push(Buffer.isBuffer(data) ? data : Buffer.from(data));
  });
  ws.on('pong', () => {
    lastSeenAt = Date.now();
    if (tunnel) tunnel.lastSeenAt = lastSeenAt;
  });
  ws.on('close', cleanup);
  ws.on('error', (err) => {
    warn('control socket error:', err?.message ?? err);
    cleanup();
  });
}

// ---------- 业务口：浏览器流量 ----------

/** 把一条 HTTP 流停下来并通知两端。 */
function abortStream(tunnel, id, reason) {
  const s = tunnel.streams.get(id);
  tunnel.streams.delete(id);
  clearWsQueues(tunnel, s);
  s?.destroy?.(reason);
  tunnel.sendJson(TYPE.HTTP_ERROR, id, { message: truncateUtf8(reason ?? 'aborted', 200) });
}

/** 清空一条 WS 流两个方向的队列，并把字节数归还给整条隧道计数。 */
function clearWsQueues(tunnel, s) {
  if (!s) return;
  tunnel.wsQueuedBytes -= s.toTunnelBytes + s.toBrowserBytes;
  s.toTunnel.length = 0;
  s.toTunnelBytes = 0;
  s.toBrowser.length = 0;
  s.toBrowserBytes = 0;
}

/** 超限断流：给隧道回 1009 close 帧，同时关掉浏览器侧，摘掉流与队列。 */
function overflowWsStream(tunnel, id, s, reason) {
  warn('ws backlog overflow on stream', id, reason);
  clearWsQueues(tunnel, s);
  tunnel.streams.delete(id);
  const sig = Buffer.alloc(2);
  sig.writeUInt16BE(WS_BACKPRESSURE_CLOSE_CODE, 0);
  tunnel.send(encodeFrame(TYPE.WS_CLOSE, id, sig));
  s.done = true;
  if (s.browser?.readyState === WebSocket.OPEN) {
    try { s.browser.close(WS_BACKPRESSURE_CLOSE_CODE, 'message backlog too large'); } catch { /* 忽略 */ }
  } else {
    try { s.socket?.destroy(); } catch { /* 忽略 */ }
  }
}

/** 写给浏览器：文本帧必须发字符串，Buffer 会被前端判成非法 Remote stream 帧。 */
function sendToBrowser(s, payload, binary) {
  try {
    s.browser.send(binary ? payload : payload.toString('utf8'), { binary });
  } catch { /* 已关闭 */ }
}

function onHttpHead(tunnel, id, payload) {
  const s = tunnel.streams.get(id);
  if (!s || s.done) return;
  const msg = parseJson(payload);
  if (!msg || !s.res) return;
  s.headed = true;
  const headers = msg.headers && typeof msg.headers === 'object' ? msg.headers : {};
  try {
    s.res.writeHead(Number(msg.status) || 502, headers);
  } catch (err) {
    warn('writeHead failed:', err?.message ?? err);
    abortStream(tunnel, id, 'bad response headers');
  }
}

function onHttpChunk(tunnel, id, payload) {
  const s = tunnel.streams.get(id);
  if (!s || s.done || !s.res) return;
  // 缺陷2（issue #97）：旧实现在这里先看 tunnel.buffered()，超过一半就把块塞进
  // pending 并 `s.res.pause?.()`（ServerResponse 上没有 pause，等于什么都没做），
  // 于是数据继续无阻地写进浏览器 socket，攒到 8MB 才从中截断连接。
  // 而且那个水位本来就是错的量：buffered() 是「朝 Mac 方向」的发送缓冲，
  // 而这里处理的是「从 Mac 来」的响应体，两者不是同一个方向，堵不堵没有关系。
  // 现在统一交给 writeRes()：它按浏览器 socket 自己的 write()/drain 做背压，
  // 队列超过 MAX_HTTP_PENDING_BYTES 才断流。
  s.writeRes(payload);
}

function onHttpEnd(tunnel, id) {
  const s = tunnel.streams.get(id);
  if (!s || s.done) return;
  // 缺陷2（issue #97）：旧实现在这里直接 `tunnel.streams.delete(id)` + `res.end()`，
  // 队列里没写完的字节会被直接扔掉，浏览器收到的是被截断的响应。
  // 现在流只在 finishRes() 里摘除，end() 也推迟到队列排空之后
  // （没积压时 endRes() 内部会立刻走 finishRes，行为与旧版一致）。
  s.endRes();
}

function onHttpError(tunnel, id, payload) {
  const s = tunnel.streams.get(id);
  tunnel.streams.delete(id);
  if (!s) return;
  const msg = parseJson(payload) ?? {};
  s.done = true;
  s.clearQueue();
  if (!s.headed && s.res) {
    // 还没回任何字节：给浏览器一个能看懂的状态，而不是挂着的连接
    try {
      s.res.writeHead(502, { 'content-type': 'text/plain; charset=utf-8' });
      s.res.end(`relay error: ${msg.message ?? 'upstream failed'}\n`);
    } catch { /* 忽略 */ }
    return;
  }
  try { s.res?.destroy(); } catch { /* 忽略 */ }
}

function onWsOpen(tunnel, id) {
  const s = tunnel.streams.get(id);
  if (!s || s.kind !== 'ws') return;
  s.opened = true;
  s.confirmOpen?.();
}

function onWsFrame(tunnel, id, payload, binary) {
  const s = tunnel.streams.get(id);
  if (!s || s.kind !== 'ws' || !s.browser) return;
  if (payload.length > WS_PUMP_BUFFER_GATE_BYTES
    || s.browser.bufferedAmount > WS_PUMP_BUFFER_GATE_BYTES
    || s.toBrowser.length > 0) {
    s.toBrowser.push({ payload, binary });
    s.toBrowserBytes += payload.length;
    tunnel.wsQueuedBytes += payload.length;
    if (s.toBrowserBytes > MAX_HTTP_PENDING_BYTES || tunnel.wsQueuedBytes > MAX_TUNNEL_BUFFERED_BYTES) {
      overflowWsStream(tunnel, id, s, 'to-browser backlog overflow');
    }
    return;
  }
  // 文本帧要发字符串：给浏览器发 Buffer 会变成二进制帧，
  // 前端拿到 Blob/ArrayBuffer，判成 "invalid Remote stream frame" 后自己 close(4002)。
  sendToBrowser(s, payload, binary);
}

function onWsClose(tunnel, id, payload) {
  const s = tunnel.streams.get(id);
  tunnel.streams.delete(id);
  if (!s) return;
  clearWsQueues(tunnel, s);
  let code = 1000;
  if (payload.length >= 2) code = payload.readUInt16BE(0);
  if (!Number.isInteger(code) || code < 1000 || code > 4999) code = 1000;
  try { s.browser?.close(code); } catch { /* 忽略 */ }
}

/** 从 WS_ERROR 帧里取上游握手失败的状态码（旧客户端只在文案里有）。 */
function upgradeStatusOf(msg) {
  const explicit = Number(msg?.status);
  if (Number.isInteger(explicit) && explicit >= 400 && explicit <= 599) return explicit;
  const m = /Unexpected server response: (\d{3})/.exec(String(msg?.message ?? ''));
  return m ? Number(m[1]) : 0;
}

function onWsError(tunnel, id, payload) {
  const s = tunnel.streams.get(id);
  tunnel.streams.delete(id);
  if (!s) return;
  clearWsQueues(tunnel, s);
  const msg = parseJson(payload) ?? {};
  s.rejectOpen?.(new Error(msg.message ?? 'upstream websocket failed'), upgradeStatusOf(msg));
  try { s.browser?.close(1011, 'upstream error'); } catch { /* 忽略 */ }
}

const busy = http.createServer((req, res) => {
  // 部署自检用：nginx 里映射成 location = /_relay/health，且只 allow 127.0.0.1。
  // 这个口匿名可读，所以只回非标识字段：设备名、实例号、子域、公网地址、流数量
  // 与心跳时间一概不给 —— 公网侧不该靠一个探活口说清楚「现在连着几台、是谁」。
  if (req.url === '/_relay/health') {
    const body = JSON.stringify({ ok: true, uptimeSec: Math.round(process.uptime()) });
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
    res.end(`${body}\n`);
    return;
  }

  // 测试专用详细状态：双门闩（NODE_ENV=test && RELAY_TEST_STATUS=1），并且要带注册密钥。
  // 带设备标识的字段只出现在这里，供测试观察注册、心跳与流表回收；三层条件缺一不答，
  // 即使生产环境误开了两个环境变量，匿名请求也读不到。
  const statusRequested = TEST_STATUS_ENABLED
    && req.url === '/_relay/status'
    && secretMatches(req.headers['x-relay-secret']);
  if (statusRequested) {
    const body = JSON.stringify({
      ok: true,
      uptimeSec: Math.round(process.uptime()),
      tunnels: [...tunnels.values()].map((t) => ({
        instanceId: t.instanceId,
        name: t.name,
        publicUrl: t.publicUrl,
        slug: t.slug,
        streams: t.streams.size,
        lastSeenSecAgo: Math.round((Date.now() - t.lastSeenAt) / 1000),
      })),
    });
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
    res.end(`${body}\n`);
    return;
  }

  // 手机 / 桌面判「这个地址是不是一台中转」的两步探活（见 MOBILE_HEALTH_PATHS 的注释）。
  // 只在**没有指名实例**、且 Host 不是设备地址时本地应答：指名了 `X-Dsh-Instance` 就是
  // 手机在检查「那台电脑通不通」，必须交给那台电脑答——本地顶一句「我是中转」会让手机
  // 把在线的主机判成离线（表现：「设备连接 连接失败」「没能保存：这台电脑没有连上中转」）。
  const probePath = (req.url ?? '/').split('?')[0];
  if ((req.method === 'GET' || req.method === 'HEAD')
    && MOBILE_HEALTH_PATHS.has(probePath)
    && String(req.headers['x-dsh-instance'] ?? '').trim() === ''
    && !isDeviceHost(req.headers.host)) {
    const payload = probePath === '/healthz'
      ? { ok: true, service: 'dsh-pocket-relay', uptimeSec: Math.round(process.uptime()), tunnels: tunnels.size }
      : { ok: true, service: MOBILE_HEALTH_SERVICE, version: 'dsh-pocket-relay' };
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store' });
    res.end(`${JSON.stringify(payload)}\n`);
    return;
  }

  const tunnel = pickTunnel(req.headers.host, req.headers['x-dsh-instance']);
  if (!tunnel || !tunnel.alive) {
    const wanted = String(req.headers['x-dsh-instance'] ?? '').trim();
    res.writeHead(503, { 'content-type': 'text/plain; charset=utf-8', 'retry-after': '5' });
    res.end(wanted !== ''
      ? `指定的实例未连接：${wanted} | instance not connected\n`
      : (tunnels.size > 1
        // 匿名请求不列设备：名字与公网地址只发给已认证的那台机器，这里只回通用文案。
        ? '多台设备同时在线，请用各自的中转地址访问 | multiple devices online, use the device URL\n'
        : 'dsh-pocket 未连接（手机端请确认电脑上的公网访问已开启） | no device is connected\n'));
    return;
  }
  if (tunnel.streams.size >= MAX_CONCURRENT_STREAMS) {
    res.writeHead(503, { 'content-type': 'text/plain; charset=utf-8', 'retry-after': '2' });
    res.end('too many concurrent requests\n');
    return;
  }
  if (!ALLOWED_METHODS.has(req.method ?? '')) {
    res.writeHead(405, { 'allow': [...ALLOWED_METHODS].join(', ') });
    res.end('method not allowed\n');
    return;
  }
  const path = req.url ?? '/';
  if (!isSafePath(path)) {
    res.writeHead(400, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('bad request path\n');
    return;
  }
  const { headers, hostile } = sanitizeInbound(req.headers, clientIpOf(req));
  if (hostile) {
    // F6：CL+TE 走私不能软结束——必须带 Connection: close 并立刻断流，
    // 否则同一条 keep-alive 连接上残留的字节会被当成下一条请求解析。
    res.writeHead(400, {
      'content-type': 'text/plain; charset=utf-8',
      'connection': 'close',
    });
    res.end('conflicting content-length and transfer-encoding\n');
    try { req.destroy(); } catch { /* 忽略 */ }
    try { res.destroy(); } catch { /* 忽略 */ }
    return;
  }

  const id = tunnel.allocId();
  const s = new Stream(tunnel, id, 'http');
  s.req = req;
  s.res = res;
  s.destroy = (reason) => {
    s.clearQueue();
    s.done = true;
    try { req.destroy(); } catch { /* 忽略 */ }
    try { res.destroy(); } catch { /* 忽略 */ }
  };
  tunnel.streams.set(id, s);

  tunnel.sendJson(TYPE.HTTP_REQUEST, id, { method: req.method, path, headers });

  let sent = 0;
  req.on('data', (chunk) => {
    if (s.done) return;
    sent += chunk.length;
    if (sent > MAX_UPLOAD) {
      abortStream(tunnel, id, 'request body too large');
      return;
    }
    if (tunnel.buffered() > MAX_TUNNEL_BUFFERED_BYTES / 2) {
      req.pause();
      const drain = setInterval(() => {
        if (s.done || tunnel.buffered() <= MAX_TUNNEL_BUFFERED_BYTES / 2) {
          clearInterval(drain);
          if (!s.done) req.resume();
        }
      }, 25);
      drain.unref?.();
    }
    for (let off = 0; off < chunk.length; off += UPSTREAM_BODY_CHUNK) {
      tunnel.send(encodeFrame(TYPE.HTTP_BODY, id, chunk.subarray(off, off + UPSTREAM_BODY_CHUNK)));
    }
  });
  req.on('end', () => {
    if (!s.done) tunnel.send(encodeFrame(TYPE.HTTP_BODY, id, Buffer.alloc(0)));
  });
  req.on('error', (err) => {
    if (s.done) return;
    warn('request error on stream', id, err?.message ?? err);
    abortStream(tunnel, id, 'request error');
  });
  // 浏览器中途关页：告诉对端别再传了
  res.on('close', () => {
    // 缺陷2（issue #97）：连接没了就把待写队列扔掉，否则这块内存会一直挂到
    // 对端主动发 HTTP_END / 超时为止（慢网用户反复刷新时能攒出成百 MB）。
    if (s.done) { s.clearQueue(); return; }
    if (!res.writableEnded) {
      s.done = true;
      s.clearQueue();
      tunnel.streams.delete(id);
      tunnel.send(encodeFrame(TYPE.HTTP_CANCEL, id));
    }
  });
});

// WebSocket：浏览器 upgrade 也走同一条隧道
const wsBusy = new WebSocketServer({ noServer: true, maxPayload: MAX_WS_PAYLOAD_BYTES });

busy.on('upgrade', (req, socket, head) => {
  // dsh-mobile-plugin 把隧道地址写死成 `<relayUrl>/tunnel`。线上 nginx 只给
  // `/_relay/connect` 单开了到控制口的路，其余路径都落到业务口 —— 所以在业务口也认
  // 这个路径，把这条连接直接当「控制连接」接管。注册仍要 RELAY_SECRET、并走同一套
  // 按 IP 的注册限流，与从控制口进来的完全等价（两个端口都只在 127.0.0.1 上，
  // 公网侧都经过同一个 TLS 监听与同一份密钥），不需要改 nginx。
  const upgradePath = (req.url ?? '').split('?')[0];
  if (upgradePath === MOBILE_TUNNEL_PATH) {
    const ip = clientIpOf(req);
    if (!registrationAllowed(ip)) {
      warn('registration rate-limited for', ip);
      socket.write('HTTP/1.1 429 Too Many Requests\r\n\r\n');
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => onTunnelSocket(ws, ip));
    return;
  }
  const tunnel = pickTunnel(req.headers.host, req.headers['x-dsh-instance']);
  if (!tunnel || !tunnel.alive) {
    socket.write('HTTP/1.1 503 Service Unavailable\r\n\r\n');
    socket.destroy();
    return;
  }
  // T-02：WS 升级与 HTTP 共用 tunnel.streams，必须走同一条并发上限，
  // 否则 HTTP 已限到 64 条时仍可无限开 WS 流把隧道内存撑爆。
  if (tunnel.streams.size >= MAX_CONCURRENT_STREAMS) {
    socket.end('HTTP/1.1 503 Service Unavailable\r\nretry-after: 2\r\nconnection: close\r\ncontent-length: 0\r\n\r\n');
    return;
  }
  const path = req.url ?? '/';
  if (!isSafePath(path)) {
    socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
    socket.destroy();
    return;
  }
  const { headers, hostile } = sanitizeInbound(req.headers, clientIpOf(req));
  if (hostile) {
    // F6：WS 升级同样拒绝 CL+TE 走私——与业务口 HTTP 路径保持一致，回 400 后断流。
    socket.write('HTTP/1.1 400 Bad Request\r\nconnection: close\r\ncontent-length: 0\r\n\r\n');
    socket.destroy();
    return;
  }

  // H-3：从 upgrade 接手到 WS_OPEN 最长等 30s，这段时间裸 socket 上没有 'error'
  // 监听器。peer 发 RST 时 'error' 冒到 uncaughtException → process.exit(1)，
  // 一条流断开会杀掉同一台 relay 上的所有隧道。先挂一个只管本次升级的监听器：
  // 出错只断这一条流；ws 接管 socket 后立刻摘掉，交给 ws 自己的 socket 错误处理。
  let pendingStream = null;
  let pendingId = 0;
  let openTimer = null;
  const onUpgradeSocketError = (err) => {
    warn('upgrade socket error on stream', pendingId, err?.message ?? err);
    clearTimeout(openTimer);
    if (pendingStream) {
      tunnel.streams.delete(pendingId);
      clearWsQueues(tunnel, pendingStream);
      pendingStream.done = true;
      // 告诉 Mac 侧别再把 upstream 握手往下推（它此时可能还停在 CONNECTING）。
      const sig = Buffer.alloc(2);
      sig.writeUInt16BE(1001, 0); // 1001 going away
      tunnel.send(encodeFrame(TYPE.WS_CLOSE, pendingId, sig));
    }
    try { socket.destroy(); } catch { /* 忽略 */ }
  };
  socket.on('error', onUpgradeSocketError);

  const id = tunnel.allocId();
  const s = new Stream(tunnel, id, 'ws');
  pendingStream = s;
  pendingId = id;
  s.socket = socket;
  s.destroy = () => {
    clearWsQueues(tunnel, s);
    // 隧道断了给浏览器一个明确的 close 帧。历史流走这条 WS，浏览器拿到 1006
    // 无从判断该不该重试，红字「历史加载失败：Remote stream WebSocket closed」就一直挂着。
    if (s.browser && s.browser.readyState === WebSocket.OPEN) {
      s.done = true;
      try { s.browser.close(1011, 'relay tunnel closed'); } catch { /* 忽略 */ }
    } else {
      // 握手还没完成：没有 WS 可关，直接断底层 socket。
      try { socket.destroy(); } catch { /* 忽略 */ }
    }
  };
  tunnel.streams.set(id, s);
  tunnel.sendJson(TYPE.WS_UPGRADE, id, { path, headers });

  // 等 Mac 侧连上它那边的 upstream 再完成浏览器握手；超时就断
  openTimer = setTimeout(() => {
    if (s.opened) return;
    tunnel.streams.delete(id);
    clearWsQueues(tunnel, s);
    try { socket.destroy(); } catch { /* 忽略 */ }
    tunnel.send(encodeFrame(TYPE.WS_CLOSE, id, Buffer.from([0x03, 0xef]))); // 1007
  }, 30_000);
  openTimer.unref?.();

  s.confirmOpen = () => {
    clearTimeout(openTimer);
    wsBusy.handleUpgrade(req, socket, head, (browser) => {
      // setSocket 已让 ws 接管 socket 的 error/close；摘掉窗口期的临时监听器，
      // 避免同一次错误被两边各断一次。
      socket.removeListener('error', onUpgradeSocketError);
      s.browser = browser;
      browser.on('message', (data, isBinary) => {
        // 溢出后 s.done 已置位，迟到的消息不能再进队列：否则会二次溢出并
        // 走 socket.destroy()，浏览器拿到 1006 而不是已发出的 1009 close 帧。
        if (s.done) return;
        const buf = Buffer.isBuffer(data) ? data : Buffer.from(String(data), 'utf8');
        // WS 消息必须整条转发：协议里 WS_TEXT/WS_BINARY 帧没有「续帧」语义，
        // 按 64KB 切片会让对端把一条 JSON 当成多条消息（拆开就是非法 JSON），
        // DSH 的历史快照很容易超过 64KB，表现为「历史加载失败：invalid Remote stream frame」。
        if (buf.length > MAX_FRAME_BYTES) {
          try { browser.close(WS_BACKPRESSURE_CLOSE_CODE, 'message too big'); } catch { /* 已关闭 */ }
          return;
        }
        const parts = encodeFrameParts(isBinary ? TYPE.WS_BINARY : TYPE.WS_TEXT, id, buf);
        // 水位按线上字节算；硬上限只算正文——8MB 正文的合法单帧不能被 9 字节帧头顶超限。
        if (HEADER_LEN + buf.length > WS_PUMP_BUFFER_GATE_BYTES
          || tunnel.buffered() > WS_PUMP_BUFFER_GATE_BYTES
          || s.toTunnel.length > 0) {
          s.toTunnel.push(parts);
          s.toTunnelBytes += buf.length;
          tunnel.wsQueuedBytes += buf.length;
          if (s.toTunnelBytes > MAX_HTTP_PENDING_BYTES || tunnel.wsQueuedBytes > MAX_TUNNEL_BUFFERED_BYTES) {
            overflowWsStream(tunnel, id, s, 'to-tunnel backlog overflow');
          }
          return;
        }
        tunnel.send(parts);
      });
      browser.on('close', (code) => {
        if (s.done) return;
        s.done = true;
        tunnel.streams.delete(id);
        clearWsQueues(tunnel, s);
        const sig = Buffer.alloc(2);
        sig.writeUInt16BE(Number.isInteger(code) && code >= 1000 && code <= 4999 ? code : 1000, 0);
        tunnel.send(encodeFrame(TYPE.WS_CLOSE, id, sig));
      });
      browser.on('error', () => { /* 由 close 收尾 */ });
    });
  };
  s.rejectOpen = (err, status) => {
    clearTimeout(openTimer);
    warn('upstream websocket failed:', err?.message ?? err);
    // 401/403 原样回给浏览器：这是「口令失效/没登录」，让它跳回 PIN 页重新认证。
    // 以前一律 destroy（浏览器看到 502），客户端只会当成网络抖动无限重试 ——
    // 表现为每分钟 5-8 次重连、每次重发几百 KB 历史快照。
    if (status === 401 || status === 403) {
      const reason = status === 401 ? 'Unauthorized' : 'Forbidden';
      try {
        socket.end(`HTTP/1.1 ${status} ${reason}\r\nconnection: close\r\ncontent-length: 0\r\n\r\n`);
      } catch { /* 已关闭 */ }
      return;
    }
    try { socket.destroy(); } catch { /* 忽略 */ }
  };
});

/**
 * WS 队列排空：ws 没有 drain 事件，按客户端的 25ms 节拍检查两端水位。
 * 整帧出队、FIFO 发送；只有水位回落才继续，帧不切片也不重排。
 */
setInterval(() => {
  for (const tunnel of tunnels.values()) {
    for (const [id, s] of tunnel.streams) {
      if (s.kind !== 'ws') continue;
      while (s.toTunnel.length > 0
        && tunnel.ws.readyState === WebSocket.OPEN
        && tunnel.buffered() <= WS_PUMP_BUFFER_GATE_BYTES) {
        const parts = s.toTunnel.shift();
        s.toTunnelBytes -= parts[1].length;
        tunnel.wsQueuedBytes -= parts[1].length;
        if (!tunnel.send(parts)) break;
      }
      while (s.toBrowser.length > 0
        && s.browser?.readyState === WebSocket.OPEN
        && s.browser.bufferedAmount <= WS_PUMP_BUFFER_GATE_BYTES) {
        const { payload, binary } = s.toBrowser.shift();
        s.toBrowserBytes -= payload.length;
        tunnel.wsQueuedBytes -= payload.length;
        sendToBrowser(s, payload, binary);
      }
    }
  }
}, WS_PUMP_INTERVAL_MS).unref();

// ---------- 启动与退出 ----------
control.listen(PORT_CONTROL, BIND, () => {
  log(`control port listening on ${BIND}:${PORT_CONTROL}${CONTROL_PATH} (origin ${PUBLIC_ORIGIN})`);
});
busy.listen(PORT_BUSY, BIND, () => {
  log(`traffic port listening on ${BIND}:${PORT_BUSY}`);
});

for (const server of [control, busy]) {
  server.on('error', (err) => {
    console.error('[relay] server error:', err?.message ?? err);
    process.exit(1);
  });
}

let stopping = false;
function shutdown(signal) {
  if (stopping) return;
  stopping = true;
  log(`received ${signal}, shutting down`);
  for (const t of tunnels.values()) {
    try { t.ws.close(1001, 'relay shutting down'); } catch { /* 忽略 */ }
    t.dropAll('relay shutting down');
  }
  const done = () => process.exit(0);
  setTimeout(done, 3000).unref();
  for (const server of [control, busy]) server.close(done);
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

// 兜底：异常状态已不可信，记录后主动退出，让 systemd 按 Restart=always 拉起一个干净进程。
process.on('uncaughtException', (err) => {
  console.error('[relay] uncaught exception:', err?.stack ?? err);
  process.exit(1);
});
process.on('unhandledRejection', (err) => {
  console.error('[relay] unhandled rejection:', err?.stack ?? err);
  process.exit(1);
});
