// 安全守卫：健康检查是匿名可读的部署自检口。
// 1) nginx 侧只允许本机访问；2) relay 侧响应去标识；3) 详细隧道状态只在测试门闩下暴露。
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const root = new URL('../../', import.meta.url);
const read = (rel) => readFileSync(new URL(rel, root), 'utf8');

/** 从 header 的 '{' 起到配对的 '}' 止，取出整段块（块内不嵌套同名花括号也能处理）。 */
function blockOf(source, header) {
  const at = source.indexOf(header);
  assert.ok(at >= 0, `找不到配置块：${header}`);
  const open = source.indexOf('{', at + header.length - 1);
  assert.ok(open >= 0, `配置块没有左花括号：${header}`);
  let depth = 0;
  for (let i = open; i < source.length; i += 1) {
    if (source[i] === '{') depth += 1;
    else if (source[i] === '}') {
      depth -= 1;
      if (depth === 0) return source.slice(open + 1, i);
    }
  }
  throw new Error(`配置块没有闭合：${header}`);
}

test('nginx 的 /_relay/health 只允许本机访问', () => {
  const conf = read('server/nginx-pocket.conf');
  const block = blockOf(conf, 'location = /_relay/health');
  const allow = block.indexOf('allow 127.0.0.1;');
  const deny = block.indexOf('deny all;');
  assert.ok(allow >= 0, '健康检查 location 必须 allow 127.0.0.1');
  assert.ok(deny > allow, 'deny all 必须写在 allow 127.0.0.1 之后');
  assert.match(block, /proxy_pass http:\/\/127\.0\.0\.1:\d+;/, '本机 nginx 仍要能转发到 relay');
});

test('relay 的健康响应只保留 ok 与 uptimeSec，不含设备标识', () => {
  const relay = read('server/relay.mjs');
  const block = blockOf(relay, "if (req.url === '/_relay/health')");
  assert.match(block, /ok: true/, '必须保留存活标记');
  assert.match(block, /uptimeSec:/, '必须保留运行时长');
  for (const key of ['instanceId', 'publicUrl', 'slug', 'streams', 'lastSeenSecAgo', 'name:']) {
    assert.ok(!block.includes(key), `健康响应不得包含设备标识字段：${key}`);
  }
});

test('详细隧道状态要同时满足测试门闩与注册密钥才回', () => {
  const relay = read('server/relay.mjs');
  const gateAt = relay.indexOf('TEST_STATUS_ENABLED');
  assert.ok(gateAt >= 0, '必须显式定义测试状态门');
  const gate = relay.slice(gateAt, gateAt + 240);
  assert.match(gate, /process\.env\.NODE_ENV === 'test'/, '测试状态门必须要求 NODE_ENV=test');
  assert.match(gate, /RELAY_TEST_STATUS/, '测试状态门必须要求 RELAY_TEST_STATUS');
  const reqAt = relay.indexOf('const statusRequested');
  assert.ok(reqAt >= 0, '状态端点必须有显式的放行条件');
  const requestGate = relay.slice(reqAt, relay.indexOf('if (statusRequested)', reqAt));
  assert.match(requestGate, /TEST_STATUS_ENABLED/, '状态端点必须受测试门闩约束');
  assert.match(requestGate, /'\/_relay\/status'/, '状态端点路径要写死，不能放行任意路径');
  assert.match(requestGate, /secretMatches\(req\.headers\['x-relay-secret'\]\)/, '状态端点必须校验注册密钥');
  const statusBlock = blockOf(relay, 'if (statusRequested)');
  assert.match(statusBlock, /instanceId:/, '详细字段只出现在测试状态端点里');
});
