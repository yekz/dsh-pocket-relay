// 部署守卫：relay 的协议层静态 import 了生成的契约文件，
// 复制清单漏了它，线上 relay 会直接 ERR_MODULE_NOT_FOUND。
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';

const root = new URL('../../', import.meta.url);
const read = (rel) => readFileSync(new URL(rel, root), 'utf8');
const SETUP = read('server/setup.sh');
const DEPLOY = read('tools/deploy-relay.sh');
const README = read('server/README.md');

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

test('setup.sh 的源目录判定要求契约生成物存在', () => {
  const findRoot = blockOf(SETUP, 'find_src_root()');
  assert.match(findRoot, /server\/relay\.mjs/, '判定仍要要求 server/relay.mjs');
  assert.match(findRoot, /lib\/relay-protocol\.mjs/, '判定仍要要求 lib/relay-protocol.mjs');
  assert.match(findRoot, /lib\/generated\/contracts\.mjs/, '判定必须要求 lib/generated/contracts.mjs');
});

test('setup.sh 的复制清单包含契约生成物', () => {
  assert.match(SETUP, /cp -f "\$SRC_ROOT\/server\/relay\.mjs"/, '仍要复制 relay.mjs');
  assert.match(SETUP, /cp -f "\$SRC_ROOT\/lib\/relay-protocol\.mjs"/, '仍要复制 relay-protocol.mjs');
  assert.match(SETUP, /cp -f "\$SRC_ROOT\/lib\/generated\/contracts\.mjs"/, '必须复制 lib/generated/contracts.mjs');
  assert.match(SETUP, /mkdir -p[^\n]*lib\/generated/, '必须创建 lib/generated 目录');
});

test('deploy-relay.sh 的上传清单包含契约生成物', () => {
  const at = DEPLOY.indexOf('rsync -av --relative');
  assert.ok(at >= 0, 'deploy-relay.sh 必须有 rsync 上传段');
  const section = DEPLOY.slice(at, DEPLOY.indexOf('if [ "$RUN"', at));
  assert.match(section, /lib\/relay-protocol\.mjs/, '仍要上传 lib/relay-protocol.mjs');
  assert.match(section, /lib\/generated\/contracts\.mjs/, '必须上传 lib/generated/contracts.mjs');
  assert.match(section, /server\//, '仍要上传 server/');
});

test('README 的手工部署命令与复制清单一致', () => {
  const line = README.split('\n').find((l) => l.includes('rsync -av --relative')) ?? '';
  assert.match(line, /lib\/relay-protocol\.mjs/);
  assert.match(line, /lib\/generated\/contracts\.mjs/);
});
