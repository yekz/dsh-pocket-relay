// 匿名请求打主域名、多台设备同时在线时，503 只回通用文案。
// 文档评审点名要求：不能把每台设备的名字与公网地址回给未认证的调用方。
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import { startRelayTunnel } from '../lib/relay-client.mjs';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const SECRET = 'anonymous-503-secret-0123456789abcdef0123';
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

function request(port, host, p = '/') {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port, path: p, agent: false, headers: { host, connection: 'close' } }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString('utf8') }));
    });
    req.on('error', reject);
    req.end();
  });
}

test('多台设备在线时，匿名 503 不回显任何设备名或公网地址', async (t) => {
  const [busyPort, controlPort, portA, portB] = await Promise.all([freePort(), freePort(), freePort(), freePort()]);
  const upA = http.createServer((req, res) => { res.writeHead(200); res.end('A'); });
  const upB = http.createServer((req, res) => { res.writeHead(200); res.end('B'); });
  await new Promise((r) => upA.listen(portA, '127.0.0.1', r));
  await new Promise((r) => upB.listen(portB, '127.0.0.1', r));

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
    for (const up of [upA, upB]) { up.closeAllConnections?.(); up.close(); }
    await delay(100);
  });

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
  const a = await startRelayTunnel({ ...common, instanceId: 'instance-alpha', name: 'alice-mac', port: portA });
  const b = await startRelayTunnel({ ...common, instanceId: 'instance-beta', name: 'bob-laptop', port: portB });
  tunnels.push(a, b);

  const res = await request(busyPort, PUBLIC_HOST, '/');
  assert.equal(res.status, 503);
  assert.equal(res.headers['retry-after'], '5');
  assert.match(res.body, /多台设备同时在线|multiple devices online/, '仍要说明是多台设备在线');

  const leaks = [
    a.url, b.url,
    new URL(a.url).hostname, new URL(b.url).hostname,
    'alice-mac', 'bob-laptop', 'instance-alpha', 'instance-beta',
  ];
  for (const leak of leaks) {
    assert.ok(!res.body.includes(leak), `匿名 503 不得回显设备标识：${leak}`);
  }
  assert.doesNotMatch(res.body, /pocket\.test/, '匿名 503 不得回显公网域名');
});
