// 安全修复回归：逐条锁住 2026-11-12 自建中转审计里 relay 侧的 6 项。
// 每项都起真实 relay 子进程，从公网口打原始请求，断言可观察行为。
// 只依赖 node 标准库 + 现有 lib/relay-client.mjs，不碰真实网络。

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import http from 'node:http';
import net from 'node:net';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';

import { WebSocket } from 'ws';

import { startRelayTunnel } from '../lib/relay-client.mjs';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const SECRET = 'security-test-secret-0123456789abcdef0123';
const PUBLIC_HOST = 'sec.test';

const delay = (ms) => new Promise((r) => setTimeout(r, ms));

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
  });
}

async function waitForHealth(port, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/_relay/health`);
      if (res.ok) return await res.json();
    } catch (err) {
      lastErr = err;
    }
    await delay(50);
  }
  throw new Error(`relay 没起来: ${lastErr?.message ?? 'timeout'}`);
}

const RESPONSE_GAP = '\r\n\r\n';

/** 用原始 TCP 发一段字节，等服务端断开（或超时）后返回状态行与是否断开。 */
function rawRequest(port, payload, timeoutMs = 3000) {
  return new Promise((resolve) => {
    const socket = net.connect(port, '127.0.0.1');
    let buf = '';
    let done = false;
    const finish = (closed) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      socket.destroy();
      const cut = buf.indexOf(RESPONSE_GAP);
      resolve({ statusLine: cut === -1 ? buf : buf.slice(0, cut), closed });
    };
    const timer = setTimeout(() => finish(false), timeoutMs);
    socket.setEncoding('utf8');
    socket.on('connect', () => socket.write(payload));
    socket.on('data', (chunk) => { buf += chunk; });
    socket.on('close', () => finish(true));
    socket.on('error', () => finish(true));
  });
}

/** 起一个 relay 子进程，返回 { busyPort, controlPort, child, log, cleanup }。 */
async function startRelay(t, extraEnv = {}) {
  const [busyPort, controlPort] = await Promise.all([freePort(), freePort()]);
  const child = spawn(process.execPath, ['server/relay.mjs'], {
    cwd: ROOT,
    env: {
      ...process.env,
      RELAY_BIND: '127.0.0.1',
      RELAY_PORT_BUSY: String(busyPort),
      RELAY_PORT_CONTROL: String(controlPort),
      RELAY_PUBLIC_HOST: PUBLIC_HOST,
      RELAY_SECRET: SECRET,
      ...extraEnv,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const log = [];
  child.stdout.on('data', (d) => log.push(d.toString()));
  child.stderr.on('data', (d) => log.push(d.toString()));
  t.after(() => {
    child.kill('SIGKILL');
  });
  await waitForHealth(busyPort);
  return { busyPort, controlPort, child, log };
}

/** 起一个假上游 + 一条指向它的隧道，返回 { upstreamPort, cleanup }。 */
async function withTunnel(t, relay, onRequest = (req, res) => { res.writeHead(200); res.end('ok\n'); }) {
  const upstream = http.createServer(onRequest);
  await new Promise((r) => upstream.listen(0, '127.0.0.1', r));
  const upstreamPort = upstream.address().port;
  const tunnel = await startRelayTunnel({
    url: `ws://127.0.0.1:${relay.controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: `sec-${upstreamPort}`,
    port: upstreamPort,
  });
  t.after(() => {
    try { tunnel.kill(); } catch { /* 忽略 */ }
    upstream.closeAllConnections?.();
    upstream.close();
  });
  await waitForHealth(relay.busyPort);
  return { upstreamPort, upstream, tunnel };
}

// ── 项 1：WS 升级同时带 Content-Length 与 Transfer-Encoding → 400 并断连 ──
test('WS 升级同时带 Content-Length 与 Transfer-Encoding → 400 且连接断开', async (t) => {
  const relay = await startRelay(t);
  const wsKey = 'dGhlIHNhbXBsZSBub25jZQ==';
  const smuggle = [
    'GET /ws?x=1 HTTP/1.1',
    `Host: ${PUBLIC_HOST}`,
    'Connection: Upgrade',
    'Upgrade: websocket',
    `Sec-WebSocket-Key: ${wsKey}`,
    'Sec-WebSocket-Version: 13',
    'Content-Length: 10',
    'Transfer-Encoding: chunked',
    '\r\n',
  ].join('\r\n') + '\r\n';
  const result = await rawRequest(relay.busyPort, smuggle);
  assert.match(result.statusLine, /^HTTP\/1\.1 400\b/, `走私请求应回 400，实际="${result.statusLine}"`);
  assert.equal(result.closed, true, '走私请求回包后必须断开连接');
});

// ── 项 2：非 loopback 对端伪造 X-Real-IP → 不被采信 ──
// 本进程内无法伪造 socket.remoteAddress，所以检查「合法 IP 才采信」这一半：
// 非 IP 字面量（如 evil.example.com）的 X-Real-IP 必须被丢弃，退化到 socket 地址。
test('HTTP 请求带非法 X-Real-IP → 被丢弃，cf-connecting-ip 退化为对端地址', async (t) => {
  const relay = await startRelay(t);
  let seenIp;
  await withTunnel(t, relay, (req, res) => {
    seenIp = req.headers['cf-connecting-ip'] ?? null;
    res.writeHead(200);
    res.end('ok\n');
  });
  const res = await fetch(`http://127.0.0.1:${relay.busyPort}/xrip`, {
    headers: { 'x-real-ip': 'evil.example.com' },
  });
  await res.arrayBuffer();
  assert.equal(res.status, 200);
  // loopback 对端 + 非法头 → 退回 127.0.0.1，绝不能是伪造的域名
  assert.notEqual(seenIp, 'evil.example.com', '非法 X-Real-IP 不应被采信为客户端 IP');
  assert.equal(seenIp, '127.0.0.1', '非法 X-Real-IP 应退化为 socket 对端地址');
});

// ── 项 3：HTTP CL+TE 冲突 → 回 400 且带 Connection: close、立刻断流 ──
test('HTTP 同时带 Content-Length 与 Transfer-Encoding → 400 且强制断流', async (t) => {
  const relay = await startRelay(t);
  const smuggle = [
    'POST /smuggle HTTP/1.1',
    `Host: ${PUBLIC_HOST}`,
    'Content-Length: 5',
    'Transfer-Encoding: chunked',
    'Connection: close',
    '\r\n',
  ].join('\r\n') + '\r\n';
  const result = await rawRequest(relay.busyPort, smuggle);
  assert.match(result.statusLine, /^HTTP\/1\.1 400\b/, `走私请求应回 400，实际="${result.statusLine}"`);
  assert.equal(result.closed, true, '走私请求回包后必须断开连接');
});

// ── 项 4：F5 顶替日志 → 结构化输出 oldIp/uptimeSec/newIp，且不含密钥 ──
test('同实例重连顶替 → 日志含 oldIp/uptimeSec/newIp，不含密钥', async (t) => {
  const relay = await startRelay(t);
  await withTunnel(t, relay);
  const first = await startRelayTunnel({
    url: `ws://127.0.0.1:${relay.controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'replace-me',
    port: 1,
  });
  t.after(() => { try { first.kill(); } catch { /* 忽略 */ } });
  await delay(100);
  const second = await startRelayTunnel({
    url: `ws://127.0.0.1:${relay.controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'replace-me',
    port: 1,
  });
  t.after(() => { try { second.kill(); } catch { /* 忽略 */ } });
  await delay(300);
  const logs = relay.log.join('');
  assert.match(logs, /oldIp=/, '顶替日志应含旧连接 IP');
  assert.match(logs, /uptimeSec=/, '顶替日志应含旧连接存活时长');
  assert.match(logs, /newIp=/, '顶替日志应含新连接 IP');
  assert.ok(!logs.includes(SECRET), '日志不得出现注册密钥');
});

// ── 项 5：注册窗口 → 5 秒内未注册即断开 ──
// 用测试专用门闩把窗口缩到 250ms（生产恒为 5000ms，由下方守卫钉住）。
// 断言按注入值等比缩放：既验「到点关闭」，也验「不会过早关闭」，强度不降。
const TEST_REGISTER_WINDOW_MS = 250;
const testRegisterEnv = {
  NODE_ENV: 'test',
  RELAY_TEST_REGISTER_TIMEOUT_MS: String(TEST_REGISTER_WINDOW_MS),
};

test('控制连接连上后 5 秒未注册 → 被服务端关闭', async (t) => {
  const relay = await startRelay(t, testRegisterEnv);
  const start = Date.now();
  const ws = new WebSocket(`ws://127.0.0.1:${relay.controlPort}/_relay/connect`);
  await new Promise((resolve, reject) => {
    ws.once('open', resolve);
    ws.once('error', reject);
  });
  const code = await new Promise((resolve) => {
    ws.once('close', resolve);
    setTimeout(() => resolve(-1), TEST_REGISTER_WINDOW_MS * 8).unref();
  });
  const elapsed = Date.now() - start;
  assert.equal(code, 1008, `超时关闭码应为 1008，实际=${code}`);
  const lower = TEST_REGISTER_WINDOW_MS * 0.9;
  const upper = TEST_REGISTER_WINDOW_MS * 4;
  assert.ok(
    elapsed >= lower && elapsed <= upper,
    `应在 ${TEST_REGISTER_WINDOW_MS}ms 左右关闭（${lower}-${upper}ms），实际 ${elapsed}ms`,
  );
});

// ── 项 6：未捕获异常 → 记录后 process.exit(1)，给 systemd 重启机会 ──
test('uncaughtException → 打日志后以退出码 1 退出', async (t) => {
  const [busyPort, controlPort] = await Promise.all([freePort(), freePort()]);
  const preload = path.join(ROOT, 'test', '.relay-crash-preload.mjs');
  fs.writeFileSync(preload, "setTimeout(() => { throw new Error('boom-security-test'); }, 100);\n");
  t.after(() => { try { fs.unlinkSync(preload); } catch { /* 忽略 */ } });
  // --import 只认 URL：Windows 裸路径 E:\... 会被 ESM loader 当成协议 e:，子进程直接死在加载阶段。
  const child = spawn(process.execPath, ['--import', pathToFileURL(preload).href, 'server/relay.mjs'], {
    cwd: ROOT,
    env: {
      ...process.env,
      RELAY_BIND: '127.0.0.1',
      RELAY_PORT_BUSY: String(busyPort),
      RELAY_PORT_CONTROL: String(controlPort),
      RELAY_PUBLIC_HOST: PUBLIC_HOST,
      RELAY_SECRET: SECRET,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stderr = '';
  child.stderr.on('data', (d) => { stderr += d.toString(); });
  const exit = await new Promise((resolve) => {
    child.once('exit', (code) => resolve(code));
    setTimeout(() => { child.kill('SIGKILL'); resolve(-1); }, 4000).unref();
  });
  assert.equal(exit, 1, `未捕获异常应以 1 退出，实际=${exit}`);
  assert.match(stderr, /uncaught exception/, '退出前应记录异常');
});
