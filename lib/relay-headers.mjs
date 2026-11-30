// 中转链路上的头部净化（安全审计 F1/F2/F6/F7 的落地实现）。
//
// 为什么必须有这一层：`lib/proxy.mjs` 的信任边界建立在「inbound Host 声明 + 不可伪造的
// TCP 源地址」之上。经中转后源地址恒为 127.0.0.1（loopback），源地址兜底彻底失效，
// 于是只剩 Host 一道判据——它必须由中转侧权威重建，绝不能让客户端自由填写：
//   Host: 127.0.0.1:3081 会被 classifyHost 判成 loopback → 公网免密。
//
// 同理，`clientIp()` 在源为 loopback 时采信 `cf-connecting-ip`，因此这个头必须由
// nginx（$remote_addr）→ relay → Mac 单向权威注入，并把客户端自带的同名头丢掉。

import {
  ALLOWED_METHODS,
  HOP_BY_HOP,
  isIpLiteral,
  isSafePath,
} from './relay-protocol.mjs';

export { ALLOWED_METHODS, HOP_BY_HOP, isIpLiteral, isSafePath };

/** RFC 7230 token 字符集，用于头部名合法性校验。 */
const HEADER_NAME_RE = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

/** 单条头部值上限，防超长头撑爆内存。 */
const MAX_HEADER_VALUE = 8192;

/** @returns {boolean} */
export function isSafeMethod(method) {
  return typeof method === 'string' && ALLOWED_METHODS.has(method.toUpperCase());
}

/** 头部值是否可安全落进帧：无 CR/LF/NUL、长度受限。 */
function isSafeHeaderValue(value) {
  if (typeof value !== 'string') return false;
  if (value.length > MAX_HEADER_VALUE) return false;
  return !/[\r\n\0]/.test(value);
}

/**
 * 重建「relay → Mac → 上游代理」的请求头。
 *
 * - `host` 有值时强制取它（中转侧配置的公网域名，审计 F1）；
 *   没给值时沿用入站 Host（中转侧已经权威重建过，这里只是原样带到本机代理）；
 * - `cf-connecting-ip` 只由 `x-real-ip` 派生，客户端自带值一律丢弃（审计 F2）；
 * - 逐跳头全部丢弃（审计 F6）；
 * - 同时出现 content-length 与 transfer-encoding 的请求直接判非法（调用方回 400）。
 *
 * @param {Record<string, string|string[]>} headers 来自 nginx 的原始头
 * @param {{ host: string }} opts
 * @returns {{ headers: Record<string, string>, hostile: boolean }}
 */
export function buildUpstreamHeaders(headers, { host }) {
  const out = {};
  let hasLength = false;
  let hasEncoding = false;
  let incomingHost = '';
  for (const [rawName, rawValue] of Object.entries(headers ?? {})) {
    const name = String(rawName).toLowerCase();
    if (!HEADER_NAME_RE.test(name)) continue;
    if (name === 'host') {
      const value = Array.isArray(rawValue) ? rawValue[0] : rawValue;
      if (typeof value === 'string' && isSafeHeaderValue(value)) incomingHost = value;
      continue;
    }
    if (name === 'x-forwarded-host' || name === 'forwarded') continue; // 由下面权威重建
    if (name === 'cf-connecting-ip' || name === 'x-real-ip' || name === 'x-forwarded-for') continue;
    if (HOP_BY_HOP.has(name)) {
      if (name === 'transfer-encoding') hasEncoding = true;
      continue;
    }
    const values = Array.isArray(rawValue) ? rawValue : [rawValue];
    const safe = values.filter(isSafeHeaderValue);
    if (safe.length === 0) continue;
    if (name === 'content-length') hasLength = true;
    out[name] = name === 'cookie' || name === 'authorization' ? safe.join('; ') : safe.join(', ');
  }
  const authoritativeHost = String(host ?? '').trim() || incomingHost;
  if (authoritativeHost) out.host = authoritativeHost;
  const realIp = isIpLiteral(headers?.['x-real-ip']) ? String(headers['x-real-ip']).trim() : '';
  if (realIp) out['cf-connecting-ip'] = realIp;
  return { headers: out, hostile: hasLength && hasEncoding };
}

/**
 * 重建「Mac → relay → nginx → 浏览器」的响应头。
 * `set-cookie` 必须原样保留（pocket 的认证 cookie 就靠它下发），逐跳头一律剥离。
 * @param {Record<string, string|string[]>} headers
 */
export function buildDownstreamHeaders(headers) {
  const out = {};
  for (const [rawName, rawValue] of Object.entries(headers ?? {})) {
    const name = String(rawName).toLowerCase();
    if (!HEADER_NAME_RE.test(name)) continue;
    if (HOP_BY_HOP.has(name)) continue;
    const values = Array.isArray(rawValue) ? rawValue : [rawValue];
    const safe = values.filter(isSafeHeaderValue);
    if (safe.length === 0) continue;
    out[name] = Array.isArray(rawValue) || safe.length > 1 ? safe : safe[0];
  }
  return out;
}
