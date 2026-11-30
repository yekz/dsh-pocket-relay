// 限流：ego 的实时流（/api/ego/stream）在公网链路上单分钟能跑 27–41MB，
// 而 ECS 出网只有约 333KB/s —— 它一开就把整条公网压在带宽顶上。
// 这里锁住两件事：命中限流路径的响应按 rateBps 发送（不超），别的路径不受影响。
import { test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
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

async function bodySize(url) {
  const started = Date.now();
  const res = await fetch(url);
  const body = Buffer.from(await res.arrayBuffer());
  return { bytes: body.length, ms: Date.now() - started };
}

test('限流：命中路径按带宽上限发送，未命中路径不限', async (t) => {
  const SECRET = 'throttle-test-secret-0123456789abcdef0';
  // 限到 64KB/s，这样 128KB 至少要 2 秒，测试不用等太久
  const BPS = 64 * 1024;
  const THROTTLED_BYTES = 128 * 1024;
  const FAST_BYTES = 256 * 1024;

  const upstream = http.createServer((req, res) => {
    if (req.url === '/api/ego/stream') {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      // 生产端一次性灌进来：限流必须靠排队 + 反压，而不是靠对方慢
      res.end(Buffer.alloc(THROTTLED_BYTES, 0x61));
      return;
    }
    res.writeHead(200, { 'content-type': 'application/octet-stream' });
    res.end(Buffer.alloc(FAST_BYTES, 0x62));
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
      RELAY_PUBLIC_HOST: 'throttle.test',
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
    instanceId: 'throttle-test',
    port: upstreamPort,
    throttlePaths: ['/api/ego/stream'],
    throttleBps: BPS,
    log: { info: () => {}, warn: () => {} },
  });
  tunnels.push(tunnel);

  // 命中限流：128KB / 64KBps ≈ 2s（允许 1.5 秒的令牌桶突发 + 抖动）
  const slow = await bodySize(`http://127.0.0.1:${busyPort}/api/ego/stream`);
  assert.equal(slow.bytes, THROTTLED_BYTES, '内容必须完整，限流不能丢字节');
  const minMs = ((THROTTLED_BYTES - BPS * 1.5) / BPS) * 1000;
  assert.ok(
    slow.ms >= minMs,
    `限流没生效：${slow.bytes}B 只用了 ${slow.ms}ms，上限 ${BPS}B/s 下至少要 ${Math.round(minMs)}ms`,
  );

  // 未命中限流：同样是经隧道搬字节，但不该被压（这里只要求明显快于限流那条）
  const fast = await bodySize(`http://127.0.0.1:${busyPort}/plugins/bundle.js`);
  assert.equal(fast.bytes, FAST_BYTES);
  assert.ok(
    fast.ms < slow.ms / 2,
    `未命中路径不该被限流：fast=${fast.ms}ms slow=${slow.ms}ms`,
  );
});
