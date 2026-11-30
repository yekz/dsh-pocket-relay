// 中转重启后隧道客户端必须自己连回来。
// 曾经的真实 bug：重连定时器被 unref()，socket 关掉后事件循环空了，进程直接退出，
// 日志停在 "tunnel socket closed" —— 手机上表现为「用一次就行，服务器重启/升级后再也连不上」。
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { connect, createServer } from 'node:net';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, '..');
const RELAY = join(ROOT, 'server', 'relay.mjs');
const SECRET = 'x'.repeat(40);
const PUBLIC_HOST = 'reconnect.test:8443';

const delay = (ms) => new Promise((r) => setTimeout(r, ms));

/** 等 TCP 端口真正有服务在听（connect 成功），替代固定 sleep。 */
async function waitPort(port, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const ok = await new Promise((resolve) => {
      const sock = connect(port, '127.0.0.1');
      sock.setTimeout(200);
      sock.once('connect', () => { sock.destroy(); resolve(true); });
      sock.once('error', () => { sock.destroy(); resolve(false); });
      sock.once('timeout', () => { sock.destroy(); resolve(false); });
    });
    if (ok) return;
    await delay(25);
  }
  throw new Error(`端口 ${port} 在 ${timeoutMs}ms 内未就绪`);
}

/** 等子进程真正退出，替代固定 sleep。 */
function waitExit(child, timeoutMs = 5000) {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('relay 未在期限内退出')), timeoutMs);
    child.once('exit', () => { clearTimeout(timer); resolve(); });
  });
}

async function freePort() {
  return await new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const { port } = s.address();
      s.close(() => resolve(port));
    });
  });
}

function startRelay(busyPort, controlPort) {
  const child = spawn(process.execPath, [RELAY], {
    cwd: ROOT,
    env: {
      ...process.env,
      RELAY_SECRET: SECRET,
      RELAY_PUBLIC_HOST: PUBLIC_HOST,
      RELAY_BIND: '127.0.0.1',
      RELAY_PORT_BUSY: String(busyPort),
      RELAY_PORT_CONTROL: String(controlPort),
      NODE_ENV: 'test',
      RELAY_TEST_STATUS: '1',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const ready = new Promise((resolve, reject) => {
    const onData = (buf) => {
      if (String(buf).includes('control port listening')) {
        clearTimeout(timer);
        resolve();
      }
    };
    child.stdout.on('data', onData);
    child.stderr.on('data', onData);
    // 必须在就绪时清掉：否则这个定时器让事件循环多挂 8 秒，拖慢整个测试文件。
    const timer = setTimeout(() => reject(new Error('relay did not start in time')), 8000);
    timer.unref();
  });
  return { child, ready };
}

/** 详细隧道状态：只在 NODE_ENV=test + RELAY_TEST_STATUS=1 的测试进程里存在。 */
async function status(busyPort) {
  const res = await fetch(`http://127.0.0.1:${busyPort}/_relay/status`, {
    headers: { host: PUBLIC_HOST, 'x-relay-secret': SECRET },
  });
  return await res.json();
}

test('中转重启后隧道自动重连', { timeout: 30_000 }, async (t) => {
  const busyPort = await freePort();
  const controlPort = await freePort();

  let relay = startRelay(busyPort, controlPort);
  await relay.ready;
  t.after(() => {
    try { relay.child.kill('SIGKILL'); } catch { /* 忽略 */ }
  });

  // 用测试门闩把重连退避初值缩到 50ms（生产恒 1000ms）。
  // 断言的是「中转重启后隧道会连回来」这一行为，强度不降；缩的只是退避等待。
  const TEST_BACKOFF_MS = 50;
  const prevBackoff = process.env.DSH_POCKET_TEST_RELAY_BACKOFF_MS;
  process.env.DSH_POCKET_TEST_RELAY_BACKOFF_MS = String(TEST_BACKOFF_MS);
  t.after(() => {
    if (prevBackoff === undefined) delete process.env.DSH_POCKET_TEST_RELAY_BACKOFF_MS;
    else process.env.DSH_POCKET_TEST_RELAY_BACKOFF_MS = prevBackoff;
  });

  const { startRelayTunnel } = await import('../lib/relay-client.mjs');
  const previous = await freePort();
  const upstream = spawn(process.execPath, ['-e', `
    const http = require('node:http');
    http.createServer((req, res) => { res.writeHead(200); res.end('ok'); }).listen(${previous}, '127.0.0.1');
  `], { stdio: 'ignore' });
  t.after(() => { try { upstream.kill('SIGKILL'); } catch { /* 忽略 */ } });
  await waitPort(previous);

  const tunnel = await startRelayTunnel({
    url: `ws://127.0.0.1:${controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'reconnect001',
    name: 'test',
    port: previous,
  });
  t.after(() => tunnel.kill());

  assert.equal((await status(busyPort)).tunnels.length, 1);

  // 重启中转：等旧进程真正退出（隧道收到 1001），新进程在同端口起来
  const oldChild = relay.child;
  oldChild.kill('SIGTERM');
  await waitExit(oldChild);
  relay = startRelay(busyPort, controlPort);
  await relay.ready;

  // 重连是异步的（退避 0.8–1.2s 起），给它几秒
  let tunnels = [];
  for (let i = 0; i < 40; i += 1) {
    await delay(250);
    tunnels = (await status(busyPort)).tunnels;
    if (tunnels.length === 1) break;
  }
  assert.equal(tunnels.length, 1, '中转重启后隧道应自动重连');
  assert.equal(tunnels[0].instanceId, 'reconnect001');
});
