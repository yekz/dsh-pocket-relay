// 多设备：每台机器注册后拿到自己的子域（由 instanceId 派生，唯一且持久），
// 用各自子域访问只会进各自那台；多台在线时用主域名访问要给出明确提示。

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import path from 'node:path';
import test from 'node:test';
import { createHash } from 'node:crypto';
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

const delay = (ms) => new Promise((r) => setTimeout(r, ms));

function deviceUpstream(tag) {
  const server = http.createServer((req, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ device: tag, host: req.headers.host, url: req.url }));
  });
  return { server, tag };
}

function request(port, host, p = '/') {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port, path: p, agent: false, headers: { host, connection: 'close' } }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString('utf8') }));
    });
    req.on('error', reject);
    req.end();
  });
}

test('多设备：各拿一个子域，互不干扰', async (t) => {
  const [busyPort, controlPort, portA, portB] = await Promise.all([freePort(), freePort(), freePort(), freePort()]);
  const upA = deviceUpstream('A');
  const upB = deviceUpstream('B');
  await new Promise((r) => upA.server.listen(portA, '127.0.0.1', r));
  await new Promise((r) => upB.server.listen(portB, '127.0.0.1', r));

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

  const tunnels = [];
  t.after(async () => {
    for (const tn of tunnels) { try { tn.kill(); } catch { /* 忽略 */ } }
    child.kill('SIGKILL');
    for (const up of [upA, upB]) {
      up.server.closeAllConnections();
      up.server.close();
    }
    await delay(100);
  });

  // 等 relay 起来
  const deadline = Date.now() + 10_000;
  for (;;) {
    try {
      const res = await fetch(`http://127.0.0.1:${busyPort}/_relay/health`);
      if (res.ok) break;
    } catch { /* 还没起 */ }
    if (Date.now() > deadline) throw new Error(`relay 没起来:\n${logs.join('')}`);
    await delay(50);
  }

  const common = { url: `ws://127.0.0.1:${controlPort}/_relay/connect`, secret: SECRET, name: 'dsh-pocket' };
  const a = await startRelayTunnel({ ...common, instanceId: 'device-a', port: portA });
  const b = await startRelayTunnel({ ...common, instanceId: 'device-b', port: portB });
  tunnels.push(a, b);

  assert.match(a.url, /^https:\/\/d[0-9a-f]{10}\.pocket\.test$/, 'A 必须拿到自己的子域');
  assert.match(b.url, /^https:\/\/d[0-9a-f]{10}\.pocket\.test$/, 'B 必须拿到自己的子域');
  assert.notEqual(a.url, b.url, '两台设备的地址必须不同');

  // 持久性：子域由 instanceId 派生，重连/重启后还是同一个地址
  const expectedA = `d${createHash('sha256').update('device-a').digest('hex').slice(0, 10)}`;
  assert.equal(new URL(a.url).hostname, `${expectedA}.pocket.test`, '同一个 instanceId 必须永远拿回同一个子域');

  const hostA = new URL(a.url).hostname;
  const hostB = new URL(b.url).hostname;

  const viaA = await request(busyPort, hostA, '/who');
  assert.equal(JSON.parse(viaA.body).device, 'A', '用 A 的子域只能进 A');
  const viaB = await request(busyPort, hostB, '/who');
  assert.equal(JSON.parse(viaB.body).device, 'B', '用 B 的子域只能进 B');

  // 上游看到的 Host 仍然由中转权威重建，不含设备子域
  assert.equal(JSON.parse(viaA.body).host, PUBLIC_HOST);

  // 不认识/未注册的子域：不能落回任何一台
  const unknown = await request(busyPort, 'd0000000000.pocket.test', '/who');
  assert.equal(unknown.status, 503);

  // 多台在线却用主域名：明确提示，而不是随机挑一台；
  // 匿名请求不列设备 —— 名字与公网地址不能出现在 503 正文里。
  const base = await request(busyPort, PUBLIC_HOST, '/who');
  assert.equal(base.status, 503);
  assert.match(base.body, /多台设备同时在线|multiple devices online/);
  for (const leak of [hostA, hostB, a.url, b.url]) {
    assert.ok(!base.body.includes(leak), `匿名 503 不得回显设备地址：${leak}`);
  }

  // 主动收掉隧道：不等 after（--test 子进程模式下残留句柄会让整个文件被判定挂起）
  for (const tn of tunnels) { try { tn.kill(); } catch { /* 忽略 */ } }
  await delay(200);
});
