// 自建中转线协议（v2 二进制帧）。
//
// 设计来源：dsh-mobile-plugin 的 lib/relay/protocol.js（MIT）——类型编号与帧布局保持一致，
// 将来可与其服务端互通；本文件是独立实现，只保留自建中转用到的子集，并按需收紧上限。
//
// 帧布局（全部大端）：
//   [ type 1B ][ id 4B ][ len 4B ][ payload len bytes ]
//
// id 对控制帧为 0；对 HTTP/WS 帧是该条流的 requestId（由发起方分配）。
// 数据帧（httpBody/httpChunk/wsText/wsBinary）payload 是原始字节，不做 base64——
// 首屏 gzip 后 7.7MB，base64 会膨胀到 10.3MB。

/** 固定帧头长度：1(type) + 4(id) + 4(len) */
export const HEADER_LEN = 9;

/** 单帧上限。参考实现是 64MB，自建中转按 8MB 收紧（单条响应仍可分帧）。 */
export const MAX_FRAME_BYTES = 8 * 1024 * 1024;

/** WS maxPayload 必须容纳整帧：帧体上限 + 9 字节帧头（审计 T-06）。 */
export const MAX_WS_PAYLOAD_BYTES = MAX_FRAME_BYTES + HEADER_LEN;

/** WS 背压超限的关闭码（RFC 6455 的 1009 = message too big）。两端 relay 共用，见 ADR-007。 */
export const WS_BACKPRESSURE_CLOSE_CODE = 1009;

// 部署默认值与链路阈值由 contracts/domains/protocol.json 生成。
// 这里保留历史导出名，调用方不需要改；生成物禁手改。
import {
  ALLOWED_METHODS as GENERATED_METHODS,
  HOP_BY_HOP as GENERATED_HOP_BY_HOP,
  LIMITS_HTTP_PENDING_MAX,
  LIMITS_MAX_CONCURRENT_STREAMS,
  LIMITS_MAX_UPLOAD_BYTES,
  LIMITS_PONG_TIMEOUT_MS,
  LIMITS_RELAY_HEARTBEAT_MS,
  LIMITS_TUNNEL_BUFFER_MAX,
  PORTS_RELAY_BUSY,
  PORTS_RELAY_CONTROL,
  VERSIONS_PROTOCOL,
} from './generated/contracts.mjs';

/** relay 业务口默认端口（浏览器流量，nginx 转发到这里）。 */
export const RELAY_PORT_BUSY_DEFAULT = PORTS_RELAY_BUSY;

/** relay 控制口默认端口（Mac 主动出站注册）。 */
export const RELAY_PORT_CONTROL_DEFAULT = PORTS_RELAY_CONTROL;

/** 线协议版本。事实源是契约生成物，禁止在这里写死数字。 */
export const PROTOCOL_VERSION = VERSIONS_PROTOCOL;

/**
 * 版本号比较：只比数字段，预发布版本低于同数字的正式版本。
 * 返回 -1 / 0 / 1；坏值按 0.0.0 处理，避免畸形帧把比较函数打挂。
 */
export function compareVersions(a, b) {
  const parts = (v) => {
    const m = /^(\d+(?:\.\d+)*)(?:-(.+))?$/.exec(String(v ?? '').trim());
    if (!m) return { nums: [0], pre: '' };
    return { nums: m[1].split('.').map((n) => Number(n) || 0), pre: m[2] ?? '' };
  };
  const x = parts(a);
  const y = parts(b);
  const len = Math.max(x.nums.length, y.nums.length);
  for (let i = 0; i < len; i += 1) {
    const d = (x.nums[i] ?? 0) - (y.nums[i] ?? 0);
    if (d !== 0) return d > 0 ? 1 : -1;
  }
  if (x.pre === y.pre) return 0;
  if (!x.pre) return 1;
  if (!y.pre) return -1;
  return x.pre < y.pre ? -1 : 1;
}

/**
 * 兼容性判定：缺版本字段视为「未知」并放行，不让老客户端在服务器升级后被锁在门外。
 * 明确低于最低版本时给可读提示，由调用方决定是否拒绝；默认不硬断。
 */
export function evaluateCompatibility(hello, who, minVersion) {
  const version = typeof hello?.version === 'string' ? hello.version.trim() : '';
  if (!version) return { ok: true, unknown: true, warning: null };
  if (compareVersions(version, minVersion) >= 0) return { ok: true, unknown: false, warning: null };
  return {
    ok: false,
    unknown: false,
    warning: `${who} 版本 ${version} 低于最低要求 ${minVersion}，请升级后重试 | ${who} ${version} is older than the required ${minVersion}; please upgrade`
  };
}

/** 心跳间隔：服务端发 PING，客户端按同一节拍回 PONG。 */
export const HEARTBEAT_INTERVAL_MS = LIMITS_RELAY_HEARTBEAT_MS;

/** 没收到任何帧即判定隧道死亡。 */
export const PONG_TIMEOUT_MS = LIMITS_PONG_TIMEOUT_MS;

/** 整条隧道未发送字节上限，超过后暂停读取请求体。 */
export const MAX_TUNNEL_BUFFERED_BYTES = LIMITS_TUNNEL_BUFFER_MAX;

/** 单条响应流未写给浏览器的字节上限，超过后断流。 */
export const MAX_HTTP_PENDING_BYTES = LIMITS_HTTP_PENDING_MAX;

/** 单条隧道同时承载的流上限。 */
export const MAX_CONCURRENT_STREAMS = LIMITS_MAX_CONCURRENT_STREAMS;

/** 单请求正文上限，与 nginx 的 client_max_body_size 同值。 */
export const MAX_UPLOAD_BYTES = LIMITS_MAX_UPLOAD_BYTES;

/** 逐跳头名单：Mac 侧头重建与服务器侧入站清洗共用生成集合。 */
export const HOP_BY_HOP = new Set(GENERATED_HOP_BY_HOP);

/** 允许转发的方法（拒绝 CONNECT/TRACE 等可被当跳板的方法）。 */
export const ALLOWED_METHODS = new Set(GENERATED_METHODS);

/**
 * 请求目标是否安全：必须是 origin-form 路径（`/...`），不含 CR/LF/NUL/空格，
 * 拒绝绝对 URI（`http://`）与任何以 `//` 开头的网络路径引用。
 */
export function isSafePath(path) {
  if (typeof path !== 'string' || path.length === 0 || path.length > 8192) return false;
  if (path[0] !== '/' || path[1] === '/') return false;
  return !/[\r\n\0 ]/.test(path);
}

/** 是否合法 IP 字面量；IPv4-mapped IPv6（`::ffff:192.168.1.1`）按合法处理。 */
export function isIpLiteral(value) {
  const s = String(value ?? '').trim();
  if (!s) return false;
  if (/^\d{1,3}(?:\.\d{1,3}){3}$/.test(s)) {
    return s.split('.').every((part) => Number(part) <= 255);
  }
  if (!s.includes(':') || !/^[0-9a-fA-F:.]+$/.test(s) || s.split(':').length > 9) return false;
  const dotted = s.match(/\d{1,3}(?:\.\d{1,3}){3}/)?.[0];
  return !dotted || dotted.split('.').every((part) => Number(part) <= 255);
}

/** 帧类型编号（与参考实现一致，勿随意改值）。 */
export const TYPE = {
  REGISTER: 0x01,
  REGISTERED: 0x02,
  HTTP_REQUEST: 0x04,
  HTTP_BODY: 0x05,
  HTTP_HEAD: 0x06,
  HTTP_CHUNK: 0x07,
  HTTP_END: 0x08,
  HTTP_ERROR: 0x09,
  WS_UPGRADE: 0x0a,
  WS_OPEN: 0x0b,
  WS_ERROR: 0x0c,
  WS_TEXT: 0x0d,
  WS_BINARY: 0x0e,
  WS_CLOSE: 0x0f,
  PING: 0x10,
  PONG: 0x11,
  HTTP_CANCEL: 0x14,
  // dsh-mobile-plugin 的「撤销本实例全部设备授权」：宿主发 REVOKE_ALL，等一条
  // REVOKE_ALL_ACK 才 resolve，等不到就报 `revoke-all timeout`。授权记在宿主
  // 自己的库里，中转没有设备名单可撤，回 `{ok:true,revoked:0}` 即可。
  REVOKE_ALL: 0x18,
  REVOKE_ALL_ACK: 0x19,
};

/** 类型 → 名称（日志用）。 */
export const TYPE_NAME = Object.fromEntries(Object.entries(TYPE).map(([k, v]) => [v, k]));

const EMPTY = Buffer.alloc(0);

/** 把 payload 归一成 Buffer；已有 Buffer 原样复用，不做整块复制。 */
function bodyBuffer(payload) {
  if (payload == null) return EMPTY;
  if (Buffer.isBuffer(payload)) return payload;
  if (payload instanceof Uint8Array) return Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
  if (typeof payload === 'string') return Buffer.from(payload, 'utf8');
  return Buffer.from(JSON.stringify(payload), 'utf8');
}

/**
 * 编码一帧的两段形式：`[9 字节帧头, 正文]`。
 *
 * 热路径交给两端的 send 包装器用 WS 续帧发出（ws 8.x 不支持 send([a, b])），
 * 正文不再被复制一遍。帧语义与 encodeFrame 完全一致：帧头仍是大端 type/id/len，
 * 两段拼起来就是原来的单块帧。
 *
 * @param {number} type 帧类型（TYPE.*）
 * @param {number} [id] 流 id；控制帧为 0
 * @param {Buffer|Uint8Array|string|object|null} [payload] 原始字节 / 字符串 / 可 JSON 化对象
 * @returns {[Buffer, Buffer]}
 */
export function encodeFrameParts(type, id = 0, payload = null) {
  const body = bodyBuffer(payload);
  if (body.length > MAX_FRAME_BYTES) {
    throw new RangeError(`帧体超限 | frame body too large: ${body.length} > ${MAX_FRAME_BYTES}`);
  }
  const header = Buffer.allocUnsafe(HEADER_LEN);
  header.writeUInt8(type & 0xff, 0);
  header.writeUInt32BE(id >>> 0, 1);
  header.writeUInt32BE(body.length, 5);
  return [header, body];
}

/**
 * 编码一帧为单块 Buffer（需要连续内存的调用点用）。
 * @param {number} type 帧类型（TYPE.*）
 * @param {number} [id] 流 id；控制帧为 0
 * @param {Buffer|Uint8Array|string|object|null} [payload] 原始字节 / 字符串 / 可 JSON 化对象
 * @returns {Buffer}
 */
export function encodeFrame(type, id = 0, payload = null) {
  const [header, body] = encodeFrameParts(type, id, payload);
  return body.length === 0 ? header : Buffer.concat([header, body], HEADER_LEN + body.length);
}

/** JSON 帧（语义糖，便于调用点自解释）。 */
export function jsonFrame(type, id, obj) {
  return encodeFrame(type, id, obj ?? {});
}

/**
 * 增量帧解码器：把 WS 收到的任意分片拼回完整帧。
 * 返回 { push(chunk), reset() }；push 返回 false 表示本次数据触发了致命错误（已清空缓冲）。
 * @param {(type:number, id:number, payload:Buffer) => void} onFrame
 * @param {{ maxFrameBytes?: number, onError?: (err: Error) => void }} [opts]
 */
export function createFrameDecoder(onFrame, { maxFrameBytes = MAX_FRAME_BYTES, onError } = {}) {
  let pending = EMPTY;
  const fail = (err) => {
    pending = EMPTY;
    try { onError?.(err); } catch { /* 忽略 */ }
    return false;
  };
  return {
    push(chunk) {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      if (buf.length === 0) return true;
      pending = pending.length === 0 ? buf : Buffer.concat([pending, buf]);
      for (;;) {
        if (pending.length < HEADER_LEN) return true;
        const type = pending.readUInt8(0);
        const id = pending.readUInt32BE(1);
        const len = pending.readUInt32BE(5);
        if (len > maxFrameBytes) return fail(new RangeError(`帧体超限 | frame body too large: ${len} > ${maxFrameBytes}`));
        if (pending.length < HEADER_LEN + len) return true;
        const payload = pending.subarray(HEADER_LEN, HEADER_LEN + len);
        const whole = pending.length === HEADER_LEN + len;
        // 一帧正好占满本次数据、后面没有残留时，直接把子视图交给调用方：
        // pending 随即清空，没有后续 concat 会再碰这块内存，8MB 帧体不用再复制一遍。
        // 有残留时保留复制语义，避免调用方持有子视图与后续解码共享底层缓冲。
        const frameBody = len === 0 ? EMPTY : (whole ? payload : Buffer.from(payload));
        pending = whole ? EMPTY : pending.subarray(HEADER_LEN + len);
        try {
          onFrame(type, id, frameBody);
        } catch (err) {
          return fail(err instanceof Error ? err : new Error(String(err)));
        }
      }
    },
    reset() { pending = EMPTY; },
    /** 当前未拼完的字节数（诊断用）。 */
    get buffered() { return pending.length; },
  };
}

/** 解析 JSON 帧体；坏 JSON 返回 null（不抛，避免一条畸形帧打断整条隧道）。 */
export function parseJson(body) {
  if (!body || body.length === 0) return null;
  try {
    const value = JSON.parse(body.toString('utf8'));
    return value && typeof value === 'object' ? value : null;
  } catch {
    return null;
  }
}

/** 截断到 UTF-8 字符边界内的最大长度（错误消息进帧前用）。 */
export function truncateUtf8(text, maxBytes) {
  const buf = Buffer.from(String(text ?? ''), 'utf8');
  if (buf.length <= maxBytes) return buf.toString('utf8');
  let end = maxBytes;
  while (end > 0 && (buf[end] & 0xc0) === 0x80) end -= 1; // 退到字符起始字节
  return buf.subarray(0, end).toString('utf8');
}

/**
 * 带 TTL 与容量上限的计数表（审计 T-05）。
 *
 * 注册失败按 IP 计数，伪造源或大量不同来源会让普通 Map 一直增长。
 * 条目过期后 get/size 时惰性清理；容量满时按插入顺序淘汰最早写入的键。
 *
 * @param {{ ttlMs: number, maxEntries: number, now?: () => number }} opts
 */
export function createTtlMap({ ttlMs, maxEntries, now = Date.now } = {}) {
  if (!Number.isFinite(ttlMs) || ttlMs <= 0 || !Number.isInteger(maxEntries) || maxEntries <= 0) {
    throw new TypeError('createTtlMap 需要正整数 ttlMs 与 maxEntries');
  }
  /** @type {Map<any, {value:any, expiresAt:number}>} */
  const store = new Map();
  const prune = () => {
    const t = now();
    for (const [key, entry] of store) {
      if (t >= entry.expiresAt) store.delete(key);
    }
  };
  return {
    get(key) {
      const entry = store.get(key);
      if (!entry) return undefined;
      if (now() >= entry.expiresAt) {
        store.delete(key);
        return undefined;
      }
      return entry.value;
    },
    set(key, value) {
      prune();
      if (!store.has(key) && store.size >= maxEntries) {
        const oldest = store.keys().next();
        if (!oldest.done) store.delete(oldest.value);
      }
      store.set(key, { value, expiresAt: now() + ttlMs });
      return this;
    },
    delete(key) {
      return store.delete(key);
    },
    get size() {
      prune();
      return store.size;
    },
  };
}
