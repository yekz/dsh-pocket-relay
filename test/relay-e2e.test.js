// 端到端：真的起一个 relay 进程（server/relay.mjs）＋一个假上游，
// 再用 lib/relay-client.mjs 建立隧道，从"公网侧"打 HTTP/WS 进去。
//
// 这一层能抓住协议实现对不齐的所有问题：帧边界、Host 重建、
// 大响应分块、背压、WebSocket 透传、密钥校验、方法白名单。

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import { WebSocket, WebSocketServer } from 'ws';

import { startRelayTunnel } from '../lib/relay-client.mjs';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const SECRET = 'test-secret-0123456789abcdef0123456789abcdef';
const PUBLIC_HOST = 'pocket.test';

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

function delay(ms) {
  return new Promise((r) => setTimeout(r, ms));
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

/** 详细隧道状态：双门闩（NODE_ENV=test && RELAY_TEST_STATUS=1）下的测试观察口。 */
async function waitForStatus(port, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/_relay/status`, {
        headers: { 'x-relay-secret': SECRET },
      });
      if (res.ok) return await res.json();
    } catch (err) {
      lastErr = err;
    }
    await delay(50);
  }
  throw new Error(`relay 测试状态口没起来: ${lastErr?.message ?? 'timeout'}`);
}

/** 请求直连（绕过隧道），用来对比"隧道里看到的样子"。 */
function request(port, { method = 'GET', path: p = '/', body, headers = {} } = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port, method, path: p, headers }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({
        status: res.statusCode,
        headers: res.headers,
        body: Buffer.concat(chunks),
      }));
    });
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}

/** 假上游：把收到的东西原样吐回来，便于断言 relay 到底改了什么。 */
function createUpstream() {
  const seen = [];
  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const body = Buffer.concat(chunks);
      seen.push({ method: req.method, url: req.url, headers: req.headers, bodyLength: body.length });

      if (req.url?.startsWith('/big')) {
        const size = Number(new URL(req.url, 'http://x').searchParams.get('n') || 2 * 1024 * 1024);
        const payload = Buffer.alloc(size);
        for (let i = 0; i < size; i += 1) payload[i] = i % 251;
        res.writeHead(200, { 'content-type': 'application/octet-stream', 'content-length': String(size) });
        // 故意分多段写，逼出 relay 的分块与背压路径
        for (let off = 0; off < size; off += 64 * 1024) {
          res.write(payload.subarray(off, off + 64 * 1024));
        }
        res.end();
        return;
      }
      if (req.url?.startsWith('/sse')) {
        res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' });
        res.write('data: one\n\n');
        setTimeout(() => { res.write('data: two\n\n'); res.end(); }, 30);
        return;
      }
      const payload = JSON.stringify({
        method: req.method,
        url: req.url,
        host: req.headers.host,
        cfIp: req.headers['cf-connecting-ip'] ?? null,
        realIp: req.headers['x-real-ip'] ?? null,
        forwardedFor: req.headers['x-forwarded-for'] ?? null,
        contentType: req.headers['content-type'] ?? null,
        bodyLength: body.length,
        bodyText: body.length <= 1024 ? body.toString('utf8') : null,
      });
      res.writeHead(200, { 'content-type': 'application/json', 'set-cookie': ['a=1; Path=/'] });
      res.end(payload);
    });
  });
  // 记下升级请求的头：用来断言「浏览器的 Sec-WebSocket-* 握手头没有被我方透传」
  const upgrades = [];
  const wss = new WebSocketServer({ noServer: true });
  // `/needs-auth` 模拟「口令失效的 pocket 代理」：升级直接 401。
  // 中转必须把这个 401 原样回给浏览器，否则客户端会当网络抖动无限重试。
  server.on('upgrade', (req, socket, head) => {
    upgrades.push({ url: req.url, headers: req.headers });
    if (req.url === '/needs-auth') {
      socket.write('HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n');
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (client) => wss.emit('connection', client, req));
  });
  // 记下上游收到的 WS 帧类型：文本帧必须是字符串，发 Buffer 会变成二进制帧，
  // 真实 DSH gateway 会判 "invalid Remote stream frame" 并 close(4002)。
  const upstreamTexts = [];
  wss.on('connection', (socket) => {
    socket.on('message', (data, isBinary) => {
      if (!isBinary) upstreamTexts.push('text'); else upstreamTexts.push('binary');
      socket.send(isBinary ? data : `echo:${data.toString('utf8')}`, { binary: isBinary });
    });
  });
  return { server, seen, wss, upgrades, upstreamTexts };
}

test('自建中转端到端：HTTP / WS / 背压 / 认证边界', async (t) => {
  const [busyPort, controlPort, upstreamPort] = await Promise.all([freePort(), freePort(), freePort()]);
  const upstream = createUpstream();
  await new Promise((r) => upstream.server.listen(upstreamPort, '127.0.0.1', r));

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
  const relayLog = [];
  child.stdout.on('data', (d) => relayLog.push(d.toString()));
  child.stderr.on('data', (d) => relayLog.push(d.toString()));

  const tunnels = [];
  t.after(async () => {
    for (const t2 of tunnels) {
      try { t2.kill(); } catch { /* 忽略 */ }
    }
    child.kill('SIGTERM');
    // 假上游上可能还挂着 keep-alive 连接，不等它自然关闭，直接掐断
    upstream.wss.clients.forEach((c) => { try { c.terminate(); } catch { /* 忽略 */ } });
    upstream.wss.close();
    upstream.server.closeAllConnections?.();
    await Promise.race([
      new Promise((r) => upstream.server.close(r)),
      delay(1000),
    ]);
    if (child.exitCode === null) child.kill('SIGKILL');
  });

  // 1) 没有隧道时：503 + 明确文案（手机端能看懂）
  await waitForHealth(busyPort);
  const noTunnel = await request(busyPort, { path: '/' });
  assert.equal(noTunnel.status, 503);
  assert.match(noTunnel.body.toString('utf8'), /未连接|no device is connected/);
  assert.equal(noTunnel.headers['retry-after'], '5');

  // 2) 错误密钥：客户端必须被明确拒绝，而不是挂住
  await assert.rejects(
    () => startRelayTunnel({
      url: `ws://127.0.0.1:${controlPort}/_relay/connect`,
      secret: 'x'.repeat(48),
      instanceId: 'bad',
      port: upstreamPort,
    }),
    (err) => /1008|被拒绝|relay closed/.test(err.message),
  );

  // 3) 正确密钥：隧道建立
  const tunnel = await startRelayTunnel({
    url: `ws://127.0.0.1:${controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'e2e-instance',
    port: upstreamPort,
  });
  tunnels.push(tunnel);
  // 注册回来的是这台设备自己的子域（由 instanceId 派生，唯一且持久）
  assert.match(tunnel.url, new RegExp(`^https://d[0-9a-f]{10}\\.${PUBLIC_HOST.replace(/\./g, '\\.')}$`));

  const status = await waitForStatus(busyPort);
  assert.equal(status.ok, true);
  assert.equal(status.tunnels.length, 1);
  assert.equal(status.tunnels[0].instanceId, 'e2e-instance');

  // 4) 普通 GET：Host 被强制成公网域名，客户端伪造的 Head 被丢掉
  const get = await request(busyPort, {
    path: '/hello?x=1',
    headers: { host: 'evil.example.com', 'x-forwarded-for': '6.6.6.6' },
  });
  assert.equal(get.status, 200);
  const echoed = JSON.parse(get.body.toString('utf8'));
  assert.equal(echoed.method, 'GET');
  assert.equal(echoed.url, '/hello?x=1');
  assert.equal(echoed.host, PUBLIC_HOST, 'Host 必须是 relay 重建的公网域名');
  assert.equal(echoed.forwardedFor, null, '客户端自带的 X-Forwarded-For 必须被丢弃');
  assert.equal(echoed.cfIp, '127.0.0.1', '真实客户端 IP 由 relay 权威注入 cf-connecting-ip');
  assert.equal(echoed.realIp, null, 'X-Real-IP 不应透传到上游（只用于派生 cf-connecting-ip）');
  // 上游下发的 set-cookie 必须原样到达浏览器（审计 F7）
  assert.deepEqual(get.headers['set-cookie'], ['a=1; Path=/']);

  // 5) POST 正文：1MB 随机数据要一字节不差
  const body = Buffer.alloc(1024 * 1024, 0x41);
  const posted = await request(busyPort, {
    method: 'POST',
    path: '/upload',
    body,
    headers: { 'content-type': 'application/octet-stream', 'content-length': String(body.length) },
  });
  assert.equal(posted.status, 200);
  assert.equal(JSON.parse(posted.body.toString('utf8')).bodyLength, body.length);

  // 6) 大响应：2MB 分块穿过隧道后仍然完整
  const big = await request(busyPort, { path: '/big?n=2097152' });
  assert.equal(big.status, 200);
  assert.equal(big.body.length, 2 * 1024 * 1024);
  for (let i = 0; i < big.body.length; i += 997) {
    assert.equal(big.body[i], i % 251, `偏移 ${i} 处的字节被改动了`);
  }

  // 7) SSE：分两次下发的内容必须都能到，且不被缓冲吞掉
  const sse = await request(busyPort, { path: '/sse' });
  assert.equal(sse.status, 200);
  assert.match(sse.body.toString('utf8'), /data: one[\s\S]*data: two/);

  // 8) 方法白名单：TRACE 直接 405，不进隧道
  const trace = await request(busyPort, { method: 'TRACE', path: '/' });
  assert.equal(trace.status, 405);
  assert.match(trace.headers.allow ?? '', /GET/);

  // 9) 并发 8 条请求互不串流
  const many = await Promise.all(
    Array.from({ length: 8 }, (_, i) => request(busyPort, { path: `/c/${i}` })),
  );
  many.forEach((res, i) => {
    assert.equal(res.status, 200);
    assert.equal(JSON.parse(res.body.toString('utf8')).url, `/c/${i}`);
  });

  // 10) WebSocket：文本与二进制都要双向透传。
  // 故意带上浏览器会发的 Sec-WebSocket-Extensions：转发它会让上游回
  // permessage-deflate，而本端 ws 没启用该扩展 → 整条 WS 握手失败
  // （线上表现是「公网连上了但会话列表空」，因为会话流走的就是这条 WS）。
  const ws = new WebSocket(`ws://127.0.0.1:${busyPort}/ws`, {
    headers: { 'sec-websocket-extensions': 'permessage-deflate; client_max_window_bits' },
  });
  await new Promise((resolve, reject) => {
    ws.once('open', resolve);
    ws.once('error', reject);
  });
  assert.equal(
    upstream.upgrades.at(-1)?.headers['sec-websocket-extensions'],
    undefined,
    'Sec-WebSocket-* 握手头不该透传给上游（否则上游回 permessage-deflate 导致握手失败）',
  );

  const textReply = await new Promise((resolve, reject) => {
    ws.once('message', (data, isBinary) => resolve({ data, isBinary }));
    ws.send('hi relay');
    setTimeout(() => reject(new Error('WS 文本没有回音')), 5000).unref();
  });
  assert.equal(textReply.isBinary, false);
  assert.equal(textReply.data.toString('utf8'), 'echo:hi relay');
  // 大消息不能被切片：一条 WS 消息超过 64KB 时，切片会把 JSON 拆成多帧，
  // 对端解析失败直接 close(4002)，表现为「历史加载失败：invalid Remote stream frame」。
  const bigText = 'x'.repeat(200_000);
  const bigReply = await new Promise((resolve, reject) => {
    ws.once('message', (data, isBinary) => resolve({ data, isBinary }));
    ws.send(bigText);
    setTimeout(() => reject(new Error('WS 大消息没有回音')), 8000).unref();
  });
  assert.equal(bigReply.isBinary, false);
  assert.equal(bigReply.data.toString('utf8'), `echo:${bigText}`);

  assert.deepEqual(
    upstream.upstreamTexts,
    ['text', 'text'],
    'WS 文本帧必须以文本帧发给上游（发成二进制帧时网关会 close 4002，会话历史加载失败）',
  );

  const binaryPayload = Buffer.from([1, 2, 3, 250, 251]);
  const binaryReply = await new Promise((resolve, reject) => {
    ws.once('message', (data, isBinary) => resolve({ data, isBinary }));
    ws.send(binaryPayload, { binary: true });
    setTimeout(() => reject(new Error('WS 二进制没有回音')), 5000).unref();
  });
  assert.equal(binaryReply.isBinary, true);
  assert.deepEqual(Buffer.from(binaryReply.data), binaryPayload);

  // 11) 上游升级回 401 时，中转必须把 401 原样回给浏览器（不能变成 502），
  //     否则客户端会把「口令失效」当成网络抖动，每分钟重连 5-8 次。
  const authStatus = await new Promise((resolve, reject) => {
    const denied = new WebSocket(`ws://127.0.0.1:${busyPort}/needs-auth`);
    denied.once('unexpected-response', (_req, res) => {
      res.resume();
      resolve(res.statusCode);
    });
    denied.once('error', (err) => resolve(Number(/Unexpected server response: (\d{3})/.exec(err?.message ?? '')?.[1] ?? 0)));
    setTimeout(() => reject(new Error('401 没有回给浏览器')), 5000).unref();
  });
  assert.equal(authStatus, 401, '上游 401 应原样透传给浏览器');

  // 12) 浏览器关掉 WS 后，隧道的流表要清空（不能泄漏）
  ws.close();
  await delay(200);
  const after = await waitForStatus(busyPort);
  assert.equal(after.tunnels[0].streams, 0);

  // 13) 顶替：同 instanceId 再注册一次，旧连接必须收到 1012 并被替换
  const exits = [];
  tunnel.onExit((code) => exits.push(code));
  const second = await startRelayTunnel({
    url: `ws://127.0.0.1:${controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'e2e-instance',
    port: upstreamPort,
  });
  tunnels.push(second);
  await delay(300);
  assert.ok(exits.length >= 1, '被顶替的旧隧道应当收到退出通知');
  assert.equal(exits[0], 1012);

  const replaced = await request(busyPort, { path: '/after-replace' });
  assert.equal(replaced.status, 200);
  assert.equal(JSON.parse(replaced.body.toString('utf8')).url, '/after-replace');

  assert.ok(relayLog.length > 0, 'relay 应该有启动日志');
  assert.ok(relayLog.some((line) => line.includes('tunnel registered')), 'relay 日志里应能看到隧道注册');
});

// 隧道断开的关闭语义：浏览器侧要收到明确的 close 帧，而不是 1006 异常关闭。
// 历史流走 /api/remote.mux。浏览器拿到明确 close 才知道该重试；1006 让前端无从判断，
// 红字「历史加载失败：Remote stream WebSocket closed」就一直挂着（用户 2026-11-20 报）。
test('隧道断开时浏览器侧 WebSocket 收到明确 close 帧（非 1006）', async (t) => {
  const [busyPort, controlPort, upstreamPort] = await Promise.all([freePort(), freePort(), freePort()]);
  const upstream = createUpstream();
  await new Promise((r) => upstream.server.listen(upstreamPort, '127.0.0.1', r));

  const child = spawn(process.execPath, ['server/relay.mjs'], {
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
  const tunnels = [];
  t.after(async () => {
    for (const tn of tunnels) { try { tn.kill(); } catch { /* 忽略 */ } }
    child.kill('SIGTERM');
    upstream.wss.clients.forEach((c) => { try { c.terminate(); } catch { /* 忽略 */ } });
    upstream.wss.close();
    upstream.server.closeAllConnections?.();
    await Promise.race([
      new Promise((r) => upstream.server.close(r)),
      delay(1000),
    ]);
    if (child.exitCode === null) child.kill('SIGKILL');
  });

  await waitForHealth(busyPort);
  const tunnel = await startRelayTunnel({
    url: `ws://127.0.0.1:${controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'graceful-close-instance',
    port: upstreamPort,
  });
  tunnels.push(tunnel);

  const browser = new WebSocket(`ws://127.0.0.1:${busyPort}/ws`);
  await new Promise((resolve, reject) => {
    browser.once('open', resolve);
    browser.once('error', reject);
  });

  const closed = new Promise((resolve) => {
    browser.once('close', (code, reason) => resolve({ code, reason: reason?.toString?.() ?? '' }));
    browser.once('error', (err) => resolve({ error: err?.message ?? 'error' }));
  });

  // 断开隧道：server 侦测到控制连接关闭后，应给浏览器流发明确 close。
  tunnel.kill();

  const result = await Promise.race([
    closed,
    delay(3000).then(() => ({ timeout: true })),
  ]);
  assert.ok(!result.timeout, '隧道断开后浏览器 WS 应收到关闭事件');
  assert.ok(!result.error, `浏览器 WS 不应异常关闭：${result.error}`);
  assert.equal(result.code, 1011, '浏览器应收到 1011 going away 的明确 close 帧');
});
