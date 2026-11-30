// 2026-11-24 深度审计回归：失败计数 TTL/容量、WS 帧上限与部署期通配符。
// 这里只放纯函数与配置渲染判据；端到端行为见 relay-server-limits.test.js。
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const read = (rel) => readFileSync(join(ROOT, rel), 'utf8');

// ---- T-06：8MB 帧体 + 9 字节帧头 ----

test('MAX_WS_PAYLOAD_BYTES 为 8MB 帧体预留帧头，恰好 8MB 的 WS 消息不再被拒', async () => {
  const p = await import('../lib/relay-protocol.mjs');
  assert.equal(typeof p.MAX_WS_PAYLOAD_BYTES, 'number', '必须导出 WS maxPayload 专用上限');
  assert.equal(p.MAX_WS_PAYLOAD_BYTES, p.MAX_FRAME_BYTES + p.HEADER_LEN, 'WS 载荷上限必须容纳 9 字节帧头');

  const frame = p.encodeFrame(p.TYPE.WS_BINARY, 9, Buffer.alloc(p.MAX_FRAME_BYTES, 0x41));
  assert.equal(frame.length, p.MAX_WS_PAYLOAD_BYTES, '恰好 8MB 的帧体编码后正好等于 WS 上限');

  const got = [];
  const decoder = p.createFrameDecoder((type, id, payload) => got.push(payload.length));
  decoder.push(frame);
  assert.deepEqual(got, [p.MAX_FRAME_BYTES], '8MB 帧体必须能被解码器完整还原');
});

// ---- T-05：注册失败计数不能无限增长 ----

test('createTtlMap 到期条目不再返回并从表里清掉', async () => {
  const p = await import('../lib/relay-protocol.mjs');
  assert.equal(typeof p.createTtlMap, 'function', '必须提供带 TTL 的计数表实现');
  let now = 1000;
  const map = p.createTtlMap({ ttlMs: 100, maxEntries: 8, now: () => now });
  map.set('1.2.3.4', { count: 2 });
  assert.deepEqual(map.get('1.2.3.4'), { count: 2 }, 'TTL 内计数必须保留');
  now = 1100;
  assert.equal(map.get('1.2.3.4'), undefined, '到期后计数必须失效');
  assert.equal(map.size, 0, '到期条目必须从表里清掉');
});

test('createTtlMap 容量满时淘汰最早写入的 IP，表大小不超上限', async () => {
  const p = await import('../lib/relay-protocol.mjs');
  assert.equal(typeof p.createTtlMap, 'function', '必须提供带容量上限的计数表实现');
  const map = p.createTtlMap({ ttlMs: 60_000, maxEntries: 3 });
  map.set('a', 1);
  map.set('b', 2);
  map.set('c', 3);
  map.set('d', 4);
  assert.equal(map.size, 3, '条目数不得超过容量上限');
  assert.equal(map.get('a'), undefined, '最早写入的 IP 应被淘汰');
  assert.equal(map.get('d'), 4, '最新写入的 IP 必须保留');
});

test('relay.mjs 的注册失败计数使用带 TTL 与容量上限的表', () => {
  const relay = read('server/relay.mjs');
  assert.match(relay, /createTtlMap\(/, '失败计数不能再用无上限的 Map');
  assert.match(relay, /ttlMs:/, '必须给失败计数设置 TTL');
  assert.match(relay, /maxEntries:/, '必须给失败计数设置容量上限');
});

// ---- T-06：两端 maxPayload 一致 ----

test('服务端与客户端的 WS maxPayload 都预留帧头', () => {
  for (const rel of ['server/relay.mjs', 'lib/relay-client.mjs']) {
    const src = read(rel);
    assert.match(src, /maxPayload: MAX_WS_PAYLOAD_BYTES/, `${rel} 必须用预留帧头的上限`);
    assert.doesNotMatch(src, /maxPayload: MAX_FRAME_BYTES/, `${rel} 不能再用帧体上限当 WS 上限`);
  }
});

// ---- T-07：setup.sh 渲染站点时保留设备子域 ----

/**
 * 抽出 setup.sh 第 5 步的 sed 表达式，在真实 nginx-pocket.conf 上跑一遍。
 *
 * 不套一层 bash：Windows 的 System32\bash.exe（WSL）会把传给 -c 的脚本再求值一次，
 * 变量被第一次求值吃空，渲染结果变成空路径。sed 表达式本身才是这句用例要验的东西，
 * 所以直接调 sed，变量由这里替换。
 */
function renderSite(setup, domain) {
  const at = setup.indexOf('# ---------- 5. nginx ----------');
  assert.ok(at >= 0, 'setup.sh 必须有 nginx 段');
  const section = setup.slice(at, setup.indexOf('# ---------- 6.', at));
  const exprs = [...section.matchAll(/-e "([^"]+)"/g)].map((m) => m[1]);
  assert.ok(exprs.length >= 4, '必须找到 nginx 站点渲染的 sed 表达式');
  const vars = {
    DOMAIN: domain,
    PORT: '8443',
    CERT: '/etc/ssl/cert.pem',
    KEY: '/etc/ssl/key.pem',
    SRC_ROOT: ROOT,
  };
  const rendered = exprs.map((e) => e.replace(/\$\{(\w+)\}/g, (_, name) => vars[name] ?? ''));
  return execFileSync('sed', [
    ...rendered.flatMap((e) => ['-e', e]),
    join(ROOT, 'server/nginx-pocket.conf'),
  ], { encoding: 'utf8' });
}

test('setup.sh 渲染站点时保留设备子域通配符', () => {
  const rendered = renderSite(read('server/setup.sh'), 'relay.example.com');
  assert.match(
    rendered,
    /^\s*server_name\s+relay\.example\.com\s+\*\.relay\.example\.com;\s*$/m,
    '设备子域通配符不能被 setup.sh 抹掉',
  );
});

test('setup.sh 换主域名时只替换第一段并保留后续名称', () => {
  const rendered = renderSite(read('server/setup.sh'), 'pocket.example.com');
  assert.match(
    rendered,
    /^\s*server_name\s+pocket\.example\.com\s+\*\.relay\.example\.com;\s*$/m,
    '替换主域名不能连带删掉通配符',
  );
});

test('setup.sh 渲染站点时私钥行不能被误写成证书行', () => {
  const rendered = renderSite(read('server/setup.sh'), 'relay.example.com');
  const certLines = rendered.split('\n').filter((line) => /^\s*ssl_certificate(_key)?\s/.test(line));
  assert.equal(certLines.length, 2, '证书与私钥必须各保留一行');
  assert.match(rendered, /^\s*ssl_certificate\s+\/etc\/ssl\/cert\.pem;\s*$/m, '证书路径必须写入');
  assert.match(rendered, /^\s*ssl_certificate_key\s+\/etc\/ssl\/key\.pem;\s*$/m, '私钥行不能被证书 sed 吞掉');
});
