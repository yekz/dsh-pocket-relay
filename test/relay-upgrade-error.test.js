// H-3 回归：浏览器 upgrade 后、WS_OPEN 之前的握手等待窗口里，裸 socket 没有 'error'
// 监听器。peer 发 RST 时 'error' 冒到 uncaughtException → process.exit(1)，
// 一条流断开就把同一个 relay 上的所有隧道一起杀掉。
//
// 本用例真的起 server/relay.mjs 子进程 + lib/relay-client.mjs 隧道，
// 用一个只接不答的假上游把握手窗口撑开，再从浏览器侧 resetAndDestroy() 发 RST。

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import net from 'node:net';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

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

/** 详细隧道状态：只在 NODE_ENV=test + RELAY_TEST_STATUS=1 的测试进程里存在。 */
async function fetchStatus(busyPort) {
  const res = await fetch(`http://127.0.0.1:${busyPort}/_relay/status`, {
    headers: { 'x-relay-secret': SECRET },
  });
  return res.json();
}

async function waitForStatus(busyPort, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  let lastErr;
  while (Date.now() < deadline) {
    try {
      return await fetchStatus(busyPort);
    } catch (err) {
      lastErr = err;
    }
    await delay(50);
  }
  throw new Error(`relay 没起来: ${lastErr?.message ?? 'timeout'}`);
}

/** 等到指定流数出现（确认 relay 已进入握手等待窗口）。 */
async function waitForStreamCount(busyPort, want, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  let seen = -1;
  while (Date.now() < deadline) {
    const health = await fetchStatus(busyPort).catch(() => null);
    seen = health?.tunnels?.[0]?.streams ?? -1;
    if (seen === want) return;
    await delay(25);
  }
  throw new Error(`等待 streams=${want} 超时，实际=${seen}`);
}

/** 用裸 TCP 发一条完整 upgrade 请求；返回 socket 供测试发 RST。 */
function rawUpgrade(busyPort) {
  return new Promise((resolve, reject) => {
    const socket = net.connect(busyPort, '127.0.0.1');
    socket.once('error', reject);
    socket.once('connect', () => {
      socket.write([
        'GET /ws HTTP/1.1',
        `Host: ${PUBLIC_HOST}`,
        'Upgrade: websocket',
        'Connection: Upgrade',
        'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
        'Sec-WebSocket-Version: 13',
        '',
        '',
      ].join('\r\n'));
      resolve(socket);
    });
  });
}

test('握手等待窗口内 peer RST：只清掉这一条流，不杀 relay 进程', async (t) => {
  const [busyPort, controlPort, upstreamPort] = await Promise.all([freePort(), freePort(), freePort()]);

  // 只接不答的上游：relay-client 收到 WS_UPGRADE 后会开一条 upstream WS，
  // 这个 TCP server 永不回握手响应，于是 relay 一直停在 WS_OPEN 之前的窗口里。
  const upstreamSockets = new Set();
  const upstream = net.createServer((sock) => {
    upstreamSockets.add(sock);
    sock.on('error', () => {}); // 测试收尾 destroy 时可能冒 ECONNRESET，与本项无关
    sock.on('close', () => upstreamSockets.delete(sock));
  });
  await new Promise((r) => upstream.listen(upstreamPort, '127.0.0.1', r));

  const child = spawn(process.execPath, ['server/relay.mjs'], {
    cwd: ROOT,
    env: {
      ...process.env,
      NODE_ENV: 'test',
      RELAY_TEST_STATUS: '1',
      RELAY_BIND: '127.0.0.1',
      RELAY_PORT_BUSY: String(busyPort),
      RELAY_PORT_CONTROL: String(controlPort),
      RELAY_PUBLIC_HOST: PUBLIC_HOST,
      RELAY_SECRET: SECRET,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const relayLog = [];
  child.stdout.on('data', (d) => relayLog.push(d.toString()));
  child.stderr.on('data', (d) => relayLog.push(d.toString()));

  const browserSockets = new Set();
  let tunnel;
  t.after(async () => {
    for (const sock of browserSockets) { try { sock.destroy(); } catch { /* 忽略 */ } }
    try { tunnel?.kill(); } catch { /* 忽略 */ }
    child.kill('SIGTERM');
    for (const sock of upstreamSockets) { try { sock.destroy(); } catch { /* 忽略 */ } }
    await Promise.race([
      new Promise((r) => upstream.close(r)),
      delay(1000),
    ]);
    if (child.exitCode === null) child.kill('SIGKILL');
  });

  await waitForStatus(busyPort);
  tunnel = await startRelayTunnel({
    url: `ws://127.0.0.1:${controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'upgrade-rst-instance',
    port: upstreamPort,
  });

  // 浏览器发 upgrade；relay 建流并等 WS_OPEN，此时裸 socket 上还没有 WebSocket。
  const browser = await rawUpgrade(busyPort);
  browserSockets.add(browser);
  // socket 本身不读响应，挂个 no-op 避免客户端 error 冒成测试失败。
  browser.on('error', () => {});
  await waitForStreamCount(busyPort, 1);

  // peer RST：服务端裸 socket 应收到 error(ECONNRESET)。
  browser.resetAndDestroy();

  // 给 error 事件一拍时间落地（不要真等 30s 的 openTimer）。
  await delay(300);

  assert.equal(
    child.exitCode,
    null,
    `peer RST 不应杀掉 relay 进程；日志：${relayLog.join('')}`,
  );

  const health = await fetchStatus(busyPort);
  assert.equal(
    health.tunnels[0]?.streams,
    0,
    'RST 后这条 WS 流必须从 tunnel.streams 里清掉，不能挂到 30s 超时',
  );
});
