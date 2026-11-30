// 同域名 + 非 443 端口部署（relay.example.com:8443 这种）：
// 443 的根路径被别的应用占着时，中转只能落在同一域名的另一个端口上。
// 这条测试锁住三件事：注册回来的 publicUrl 带端口、转发给上游的 Host 带端口、
// 隧道客户端从 wss://host:port/... 里能正确推出上游 Host（不带端口）。
import { test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { once } from 'node:events';
import { startRelayTunnel } from '../lib/relay-client.mjs';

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

test('非 443 端口：publicUrl 与上游 Host 都带端口', async (t) => {
  const PUBLIC = 'dsh-pocket.test';
  const PORT = '8443';
  const SECRET = 'port-test-secret-0123456789abcdef0123';

  // 假上游：把收到的 Host 回显出来
  const seen = [];
  const upstream = http.createServer((req, res) => {
    seen.push(req.headers.host);
    res.writeHead(200, { 'content-type': 'text/plain' });
    res.end('ok');
  });
  await new Promise((r) => upstream.listen(0, '127.0.0.1', r));
  const upstreamPort = upstream.address().port;

  const [busyPort, controlPort] = await Promise.all([freePort(), freePort()]);
  const child = spawn(process.execPath, ['server/relay.mjs'], {
    cwd: fileURLToPath(new URL('..', import.meta.url)),
    env: {
      ...process.env,
      RELAY_BIND: '127.0.0.1',
      RELAY_PORT_BUSY: String(busyPort),
      RELAY_PORT_CONTROL: String(controlPort),
      RELAY_PUBLIC_HOST: `${PUBLIC}:${PORT}`,
      RELAY_SECRET: SECRET,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout.on('data', () => {});
  child.stderr.on('data', () => {});

  const tunnels = [];
  t.after(async () => {
    for (const x of tunnels) {
      try { x.kill(); } catch { /* 忽略 */ }
    }
    child.kill('SIGTERM');
    upstream.closeAllConnections?.();
    await Promise.race([new Promise((r) => upstream.close(r)), delay(1000)]);
    if (child.exitCode === null) child.kill('SIGKILL');
  });

  // 等 relay 起来
  for (let i = 0; i < 100; i += 1) {
    try {
      const r = await fetch(`http://127.0.0.1:${busyPort}/_relay/health`);
      if (r.ok) break;
    } catch { /* 还没起来 */ }
    await delay(50);
  }

  const tunnel = await startRelayTunnel({
    url: `ws://127.0.0.1:${controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'port-test',
    port: upstreamPort,
    log: { info: () => {}, warn: () => {} },
  });
  tunnels.push(tunnel);

  assert.match(tunnel.url, new RegExp(`^https://d[0-9a-f]{10}\\.${PUBLIC.replace(/\./g, '\\.')}:${PORT}$`), '注册回来的公网地址必须是设备子域 + 端口');

  const res = await fetch(`http://127.0.0.1:${busyPort}/hello`);
  assert.equal(res.status, 200);
  assert.equal(seen.at(-1), `${PUBLIC}:${PORT}`, '上游收到的 Host 必须带端口（浏览器就是这样发的）');
});
