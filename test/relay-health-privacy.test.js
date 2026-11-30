// 健康端点只做存活自检：匿名可读的响应里不能出现任何设备标识。
// 设备名、instanceId、slug、公网地址、流数量与心跳时间都只在测试门闩下的 /_relay/status 里。
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import { startRelayTunnel } from '../lib/relay-client.mjs';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const SECRET = 'health-privacy-secret-0123456789abcdef0123';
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

const delay = (ms) => new Promise((r) => setTimeout(r, ms));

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

test('健康端点只返回 ok 与 uptimeSec，不暴露任何设备标识', async (t) => {
  const [busyPort, controlPort, upstreamPort] = await Promise.all([freePort(), freePort(), freePort()]);
  const upstream = http.createServer((req, res) => { res.writeHead(200); res.end('ok'); });
  await new Promise((r) => upstream.listen(upstreamPort, '127.0.0.1', r));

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
  const logs = [];
  child.stdout.on('data', (b) => logs.push(b.toString('utf8')));
  child.stderr.on('data', (b) => logs.push(b.toString('utf8')));

  let tunnel;
  t.after(async () => {
    try { tunnel?.kill(); } catch { /* 忽略 */ }
    child.kill('SIGKILL');
    upstream.closeAllConnections?.();
    await Promise.race([new Promise((r) => upstream.close(r)), delay(1000)]);
  });

  await waitForHealth(busyPort);
  const INSTANCE = 'identifiable-instance-abc';
  const DEVICE_NAME = 'identifiable-device-name';
  tunnel = await startRelayTunnel({
    url: `ws://127.0.0.1:${controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: INSTANCE,
    name: DEVICE_NAME,
    port: upstreamPort,
  });

  const res = await fetch(`http://127.0.0.1:${busyPort}/_relay/health`);
  assert.equal(res.status, 200, `本机自检必须仍可用；日志：${logs.join('')}`);
  const body = await res.json();
  assert.deepEqual(Object.keys(body).sort(), ['ok', 'uptimeSec'], '健康端点只允许非标识字段');
  assert.equal(body.ok, true);
  assert.ok(Number.isInteger(body.uptimeSec) && body.uptimeSec >= 0, 'uptimeSec 必须是整数秒数');

  const raw = JSON.stringify(body);
  const host = new URL(tunnel.url).hostname;
  for (const leak of [INSTANCE, DEVICE_NAME, tunnel.url, host]) {
    assert.ok(!raw.includes(leak), `健康端点不得回显设备标识：${leak}`);
  }

  // 线上口径：没有测试门闩时 /_relay/status 不是详细状态口，请求按普通业务路径走。
  const notStatus = await fetch(`http://127.0.0.1:${busyPort}/_relay/status`, {
    headers: { 'x-relay-secret': SECRET },
  });
  const notStatusText = await notStatus.text();
  assert.ok(!notStatusText.includes(INSTANCE), '未开测试门闩时不得暴露详细隧道状态');
});
