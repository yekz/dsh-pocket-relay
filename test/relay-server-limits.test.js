// 服务端并发与帧上限端到端：从公网口真的打 HTTP/WS 进 relay 子进程。
// 与 relay-security.test.js 同款起法，但只钉住 2026-11-24 审计的 T-02 / T-06。
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';

import { startRelayTunnel } from '../lib/relay-client.mjs';
import {
  MAX_CONCURRENT_STREAMS,
  MAX_FRAME_BYTES,
  TYPE,
  createFrameDecoder,
  encodeFrame,
  jsonFrame,
} from '../lib/relay-protocol.mjs';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const SECRET = 'server-limit-secret-0123456789abcdef012345';
const PUBLIC_HOST = 'limits.test';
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

/** 详细隧道状态：只在 NODE_ENV=test + RELAY_TEST_STATUS=1 的测试进程里存在。 */
async function status(port) {
  const res = await fetch(`http://127.0.0.1:${port}/_relay/status`, {
    headers: { 'x-relay-secret': SECRET },
  });
  return await res.json();
}

async function waitFor(predicate, { timeoutMs = 5000, label = '条件' } = {}) {
  const deadline = Date.now() + timeoutMs;
  let last;
  while (Date.now() < deadline) {
    try {
      if (await predicate()) return;
    } catch (err) {
      last = err;
    }
    await delay(25);
  }
  throw new Error(`${label} 在 ${timeoutMs}ms 内未满足${last ? `：${last.message}` : ''}`);
}

async function startRelay(t) {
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
      NODE_ENV: 'test',
      RELAY_TEST_STATUS: '1',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  // 不排空子进程的管道，警告写多时会把 relay 卡在 stderr 上，close 帧就发不出来。
  child.stdout.resume();
  child.stderr.resume();
  t.after(() => { try { child.kill('SIGKILL'); } catch { /* 忽略 */ } });
  await waitFor(async () => (await status(busyPort)).ok === true, { label: 'relay 应已就绪' });
  return { busyPort, controlPort };
}

/** 假上游：HTTP 请求挂着不回（占住流），WS 消息原样回显。 */
async function holdingUpstream(t) {
  const held = [];
  const server = http.createServer((req, res) => { held.push(res); });
  const wss = new WebSocketServer({ noServer: true });
  wss.on('connection', (ws) => {
    ws.on('message', (data, isBinary) => { ws.send(data, { binary: isBinary }); });
  });
  server.on('upgrade', (req, socket, head) => {
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  t.after(() => {
    held.forEach((res) => { try { res.end(); } catch { /* 忽略 */ } });
    wss.clients.forEach((c) => { try { c.terminate(); } catch { /* 忽略 */ } });
    try { wss.close(); } catch { /* 忽略 */ }
    server.closeAllConnections?.();
    server.close();
  });
  return { port: server.address().port, wss };
}

async function connectTunnel(t, relay, upstreamPort, instanceId) {
  const tunnel = await startRelayTunnel({
    url: `ws://127.0.0.1:${relay.controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId,
    port: upstreamPort,
  });
  t.after(() => tunnel.kill());
  await waitFor(async () => (await status(relay.busyPort)).tunnels.length === 1, { label: '隧道应已注册' });
  return tunnel;
}

/** 假 Mac 隧道：过注册密钥，记录服务端推来的帧；测试可主动往隧道里推帧。 */
async function fakeTunnel(t, relay, instanceId) {
  const ws = new WebSocket(`ws://127.0.0.1:${relay.controlPort}/_relay/connect`);
  const frames = [];
  const decoder = createFrameDecoder((type, id, payload) => {
    frames.push({ type, id, payload });
    // 假 Mac 侧要完成浏览器握手，否则服务端会一直等到 30s 的 openTimer。
    if (type === TYPE.WS_UPGRADE) {
      try { ws.send(encodeFrame(TYPE.WS_OPEN, id)); } catch { /* 已关闭 */ }
    }
  });
  ws.on('message', (data) => decoder.push(Buffer.isBuffer(data) ? data : Buffer.from(data)));
  ws.on('error', () => { /* outcome 由断言判定 */ });
  await new Promise((resolve, reject) => { ws.once('open', resolve); ws.once('error', reject); });
  ws.send(jsonFrame(TYPE.REGISTER, 0, { secret: SECRET, instanceId, name: 'ws-backpressure' }));
  await waitFor(() => frames.some((f) => f.type === TYPE.REGISTERED), { label: '假隧道应注册成功' });
  t.after(() => { try { ws.terminate(); } catch { /* 忽略 */ } });
  return { ws, frames, send: (buf) => ws.send(buf) };
}

// ---- T-02：服务端 WS 升级路径也要有并发流上限 ----

test('并发流已满时 WS 升级回 503，不为浏览器建立第 65 条流', async (t) => {
  const relay = await startRelay(t);
  const up = await holdingUpstream(t);
  await connectTunnel(t, relay, up.port, 'ws-cap-instance');

  const reqs = [];
  for (let i = 0; i < MAX_CONCURRENT_STREAMS; i += 1) {
    const req = http.request({ host: '127.0.0.1', port: relay.busyPort, path: '/hold', method: 'GET' });
    req.on('error', () => { /* 收尾时 relay 已退出，忽略断连 */ });
    req.end();
    reqs.push(req);
  }
  t.after(() => reqs.forEach((req) => req.destroy()));
  await waitFor(
    async () => (await status(relay.busyPort)).tunnels[0]?.streams === MAX_CONCURRENT_STREAMS,
    { label: `应先占满 ${MAX_CONCURRENT_STREAMS} 条流` },
  );

  const ws = new WebSocket(`ws://127.0.0.1:${relay.busyPort}/ws`);
  ws.on('error', () => { /* outcome 已判定，后续断连不视为测试错误 */ });
  t.after(() => ws.terminate());
  const outcome = await new Promise((resolve) => {
    ws.once('open', () => resolve('open'));
    ws.once('error', (err) => resolve(err.message));
  });
  assert.match(String(outcome), /503/, `并发满时 WS 升级必须回 503，实际="${outcome}"`);
  assert.equal(
    (await status(relay.busyPort)).tunnels[0]?.streams,
    MAX_CONCURRENT_STREAMS,
    '被拒的 WS 升级不能占用流',
  );
});

// ---- T-06：恰好 8MB 正文的 WS 消息必须完整往返 ----

test('8MB 正文的 WS 消息穿过隧道，不被 1009 截断', { timeout: 30_000 }, async (t) => {
  const relay = await startRelay(t);
  const up = await holdingUpstream(t);
  await connectTunnel(t, relay, up.port, 'frame-limit-instance');

  const payload = Buffer.alloc(MAX_FRAME_BYTES, 0x5a);
  const ws = new WebSocket(`ws://127.0.0.1:${relay.busyPort}/ws`);
  ws.on('error', () => { /* 主 Promise 已判定，后续断连不视为测试错误 */ });
  t.after(() => ws.terminate());
  const echoed = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('8MB 回显超时')), 20_000);
    ws.once('open', () => ws.send(payload, { binary: true }));
    ws.once('message', (data) => {
      clearTimeout(timer);
      resolve(Buffer.isBuffer(data) ? data : Buffer.from(data));
    });
    ws.once('error', (err) => { clearTimeout(timer); reject(err); });
    ws.once('close', (code) => { clearTimeout(timer); reject(new Error(`WS 被关闭 ${code}`)); });
  });

  assert.equal(echoed.length, MAX_FRAME_BYTES, '8MB 正文必须一字节不差地往返');
  assert.equal(echoed[0], 0x5a, '回显内容不能被改动');
});

// ---- N6：服务端 WS 转发背压（两个方向都要有队列 + 硬上限） ----

test('服务端：浏览器 WS 帧在隧道侧积压超限时回 1009 并清流', async (t) => {
  const relay = await startRelay(t);
  const mac = await fakeTunnel(t, relay, 'ws-bp-browser-to-tunnel');
  const browser = new WebSocket(`ws://127.0.0.1:${relay.busyPort}/ws`);
  const codes = [];
  browser.on('close', (code) => codes.push(code));
  browser.on('error', () => { /* outcome 由断言判定 */ });
  t.after(() => browser.terminate());
  await new Promise((resolve, reject) => { browser.once('open', resolve); browser.once('error', reject); });

  // 真的让隧道侧不读：只靠「发得快」在覆盖率模式下会被调度器排空，测不到背压。
  mac.ws._socket.pause();
  const part = Buffer.alloc(1024 * 1024, 0x41);
  for (let i = 0; i < 40; i += 1) browser.send(part, { binary: true });
  await delay(300);
  mac.ws._socket.resume(); // 让 close 帧从暂停的 socket 里流出来
  await waitFor(
    () => mac.frames.some((f) => f.type === TYPE.WS_CLOSE),
    { timeoutMs: 15000, label: '隧道侧积压超限必须回 WS_CLOSE' },
  );
  const close = mac.frames.find((f) => f.type === TYPE.WS_CLOSE);
  assert.equal(close.payload.readUInt16BE(0), 1009, '超限关闭码必须是 1009');
  await waitFor(() => codes.length > 0 && codes[0] === 1009, { timeoutMs: 8000, label: '浏览器侧也应收到 1009' });
});

test('服务端：发给慢浏览器的 WS 帧积压超限时回隧道 1009 并清流', async (t) => {
  const relay = await startRelay(t);
  const mac = await fakeTunnel(t, relay, 'ws-bp-tunnel-to-browser');
  const browser = new WebSocket(`ws://127.0.0.1:${relay.busyPort}/ws`);
  const codes = [];
  browser.on('close', (code) => codes.push(code));
  browser.on('error', () => { /* outcome 由断言判定 */ });
  t.after(() => browser.terminate());
  await new Promise((resolve, reject) => { browser.once('open', resolve); browser.once('error', reject); });
  await waitFor(() => mac.frames.some((f) => f.type === TYPE.WS_UPGRADE), { label: '应收到上游 WS 升级帧' });
  const upId = mac.frames.find((f) => f.type === TYPE.WS_UPGRADE).id;

  // 暂停浏览器 socket：不挂 listener 仍会被 ws 读走，测不到背压。
  browser._socket.pause();
  const part = Buffer.alloc(1024 * 1024, 0x42);
  for (let i = 0; i < 40; i += 1) mac.send(encodeFrame(TYPE.WS_BINARY, upId, part));
  await delay(300);
  browser._socket.resume(); // 让 1009 从暂停的 socket 里流出来
  await waitFor(
    () => mac.frames.some((f) => f.type === TYPE.WS_CLOSE && f.id === upId && f.payload.readUInt16BE(0) === 1009),
    { timeoutMs: 15000, label: '慢浏览器积压超限必须回隧道 1009' },
  );
  await waitFor(() => codes.includes(1009), { timeoutMs: 8000, label: '浏览器侧也应收到 1009' });
});
