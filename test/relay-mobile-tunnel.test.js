// 中转同时接两种客户端：dsh-pocket 自己的 relay-client（控制路径 /_relay/connect）
// 和 dsh-mobile-plugin 的隧道（控制路径固定 /tunnel、每请求带 X-Dsh-Instance）。
//
// 这一层守的是「共存时不串台」：两条隧道同时在线时，带头的请求精确落到指名的那台，
// 没带头的请求明确回 503 而不是猜一台；指名了却不在线时也不能退回别的机器。

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import http from 'node:http';
import net from 'node:net';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import { WebSocket } from 'ws';

import { startRelayTunnel } from '../lib/relay-client.mjs';
import {
  TYPE,
  createFrameDecoder,
  encodeFrame,
  jsonFrame,
  parseJson,
} from '../lib/relay-protocol.mjs';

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

async function waitFor(check, { timeoutMs = 8000, label = '条件' } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = check();
    if (value) return value;
    await delay(20);
  }
  throw new Error(`等不到${label}`);
}

function request(port, { method = 'GET', path: p = '/', headers = {} } = {}) {
  return new Promise((resolve, reject) => {
    const req = http.request({ host: '127.0.0.1', port, method, path: p, headers }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => resolve({ status: res.statusCode, body: Buffer.concat(chunks).toString('utf8') }));
    });
    req.on('error', reject);
    req.end();
  });
}

/** 只返回一个固定字样的上游，用来分辨请求落到了哪条隧道。 */
async function startEchoUpstream(text) {
  const server = http.createServer((req, res) => {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end(text);
  });
  const port = await freePort();
  await new Promise((r) => server.listen(port, '127.0.0.1', r));
  return { server, port, close: () => new Promise((r) => { server.closeAllConnections?.(); server.close(r); }) };
}

/**
 * 按 dsh-mobile-plugin 的线形状连一条隧道：控制路径 /tunnel，REGISTER 只带
 * instanceId / name / version / secret，收到 HTTP_REQUEST 就回一小段正文。
 */
function connectPluginTunnel({ url, instanceId, label }) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const seen = { registered: null, revokeAck: null };
    const decoder = createFrameDecoder((type, id, payload) => {
      if (type === TYPE.REGISTERED) seen.registered = parseJson(payload) ?? {};
      if (type === TYPE.REVOKE_ALL_ACK) seen.revokeAck = parseJson(payload) ?? {};
      if (type === TYPE.HTTP_REQUEST) {
        ws.send(jsonFrame(TYPE.HTTP_HEAD, id, {
          status: 200,
          headers: { 'content-type': 'text/plain; charset=utf-8' },
        }));
        ws.send(encodeFrame(TYPE.HTTP_CHUNK, id, label));
        ws.send(encodeFrame(TYPE.HTTP_END, id));
      }
    });
    ws.on('open', () => {
      ws.send(jsonFrame(TYPE.REGISTER, 0, { instanceId, name: label, version: 'test', secret: SECRET }));
      resolve({ ws, seen, requestRevokeAll: () => ws.send(jsonFrame(TYPE.REVOKE_ALL, 7, { at: Date.now() })) });
    });
    ws.on('message', (data) => decoder.push(Buffer.isBuffer(data) ? data : Buffer.from(data)));
    ws.on('error', reject);
  });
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
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const log = [];
  child.stdout.on('data', (d) => log.push(d.toString()));
  child.stderr.on('data', (d) => log.push(d.toString()));
  t.after(() => { try { child.kill('SIGTERM'); } catch { /* 忽略 */ } });

  // 等中转起来：这里必须 await 每次探测，看它是不是真的在听，而不是拿到一个 Promise 就当通过
  const deadline = Date.now() + 10_000;
  let up = false;
  while (Date.now() < deadline && !up) {
    try {
      const res = await fetch(`http://127.0.0.1:${busyPort}/_relay/health`);
      up = res.ok;
    } catch {
      await delay(50);
    }
  }
  if (!up) throw new Error(`中转没起来\n${log.join('')}`);

  return { busyPort, controlPort, log };
}

test('中转同时接得住 pocket 与 dsh-mobile-plugin：/tunnel 别名、按实例选路、撤销回执', async (t) => {
  const relay = await startRelay(t);
  const pocketUp = await startEchoUpstream('pocket-upstream');
  t.after(() => pocketUp.close());

  // pocket 自己那条隧道：只走 /_relay/connect
  const pocket = await startRelayTunnel({
    url: `ws://127.0.0.1:${relay.controlPort}/_relay/connect`,
    secret: SECRET,
    instanceId: 'pocket-instance',
    port: pocketUp.port,
  });
  t.after(() => { try { pocket.kill(); } catch { /* 忽略 */ } });

  // 插件那条隧道：走 /tunnel，注册帧形状与它一致。
  // 这里连的是业务口 —— 线上 nginx 只给 /_relay/connect 单开了到控制口的路，
  // 其余路径（含 /tunnel）都落到业务口，所以业务口必须自己认这个路径。
  const plugin = await connectPluginTunnel({
    url: `ws://127.0.0.1:${relay.busyPort}/tunnel`,
    instanceId: 'mobile-instance',
    label: 'mobile-upstream',
  });
  t.after(() => { try { plugin.ws.close(); } catch { /* 忽略 */ } });

  const registered = await waitFor(() => plugin.seen.registered, { label: '插件的 REGISTERED' });
  assert.equal(registered.instanceId, 'mobile-instance');
  assert.match(String(registered.publicUrl), /^https:\/\//);
  // mirror:false 是让它「只推摘要、不推离线镜像」的开关
  assert.equal(registered.mirror, false);

  // 两条隧道同时在线：带 X-Dsh-Instance 的请求精确落到插件那台
  const toMobile = await request(relay.busyPort, {
    path: '/api/mobile/v1/ping',
    headers: { 'x-dsh-instance': 'mobile-instance' },
  });
  assert.equal(toMobile.status, 200);
  assert.equal(toMobile.body, 'mobile-upstream');

  // 同一时刻带 pocket 的实例号，落到 pocket 那条（说明两条隧道互不覆盖）
  const toPocket = await request(relay.busyPort, {
    path: '/',
    headers: { 'x-dsh-instance': 'pocket-instance' },
  });
  assert.equal(toPocket.status, 200);
  assert.equal(toPocket.body, 'pocket-upstream');

  // 没带实例头、又有多条隧道：明确 503，不猜
  const ambiguous = await request(relay.busyPort, { path: '/' });
  assert.equal(ambiguous.status, 503);
  assert.match(ambiguous.body, /多台设备同时在线|multiple devices online/);

  // 指名了却不在线的实例：也不能悄悄退回别的机器
  const unknown = await request(relay.busyPort, {
    path: '/',
    headers: { 'x-dsh-instance': 'ghost-instance' },
  });
  assert.equal(unknown.status, 503);
  assert.match(unknown.body, /指定的实例未连接|instance not connected/);

  // 撤销全部：插件等一条 REVOKE_ALL_ACK，等不到就报 revoke-all timeout
  plugin.requestRevokeAll();
  const ack = await waitFor(() => plugin.seen.revokeAck, { label: 'revokeAllAck' });
  assert.equal(ack.ok, true);
  assert.equal(ack.revoked, 0);
});

// dsh-mobile-plugin 判「这个地址是不是一台中转」要过两步：`<relayUrl>/healthz` 回 2xx，
// 再 `/api/mobile/v1/health` 回 `service: 'dsh-mobile-relay'`。这两条问的是中转本身，
// 而基域名下「哪条隧道」根本没有答案（多台在线时是 503），所以必须由中转自己答。
test('中转自己答两步探活；设备地址上的同名路径仍交给那台电脑', async (t) => {
  const relay = await startRelay(t);
  const plugin = await connectPluginTunnel({
    url: `ws://127.0.0.1:${relay.busyPort}/tunnel`,
    instanceId: 'mobile-instance',
    label: 'mobile-upstream',
  });
  t.after(() => { try { plugin.ws.close(); } catch { /* 忽略 */ } });

  const registered = await waitFor(() => plugin.seen.registered, { label: '插件的 REGISTERED' });
  const deviceHost = new URL(registered.publicUrl).hostname;

  // 基域名（Host 是部署域名而不是设备子域）：由中转本地答，不能因为「不知道转给谁」变 503
  const healthz = await request(relay.busyPort, { path: '/healthz' });
  assert.equal(healthz.status, 200);
  assert.equal(JSON.parse(healthz.body).service, 'dsh-pocket-relay');

  const who = await request(relay.busyPort, { path: '/api/mobile/v1/health' });
  assert.equal(who.status, 200);
  // 这一步只认这一个字样：换个名字插件就判「不是中转」，手机面板显示「中转入口未响应」
  assert.equal(JSON.parse(who.body).service, 'dsh-mobile-relay');

  // 设备地址上的同名路径不能被中转截胡：手机对某台电脑的探活走的就是设备地址
  const viaDevice = await request(relay.busyPort, { path: '/healthz', headers: { host: deviceHost } });
  assert.equal(viaDevice.body, 'mobile-upstream');

  // 点名了实例的探活同样要交给那台电脑：手机据此判「电脑在不在线」，
  // 中转顶一句「我是中转」会让在线的主机被当成离线
  const viaInstance = await request(relay.busyPort, {
    path: '/api/mobile/v1/health',
    headers: { 'x-dsh-instance': 'mobile-instance' },
  });
  assert.equal(viaInstance.body, 'mobile-upstream');
});
