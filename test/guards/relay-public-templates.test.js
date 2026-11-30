// 开源前守卫：部署模板不得再带线上真实 IP、域名、邮箱或证书绝对路径。
// 示例统一 example.com / <your-host> / admin@example.com。
import assert from 'node:assert/strict';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import test from 'node:test';

const root = new URL('../../', import.meta.url);
const read = (rel) => readFileSync(new URL(rel, root), 'utf8');
const serverFiles = readdirSync(new URL('server/', root))
  .filter((name) => !name.startsWith('.'))
  .filter((name) => statSync(new URL(`server/${name}`, root)).isFile())
  .map((name) => `server/${name}`);
const targets = [...serverFiles, 'tools/deploy-relay.sh'];

const REAL_VALUES = [
  [/8\.137\.20\.100/, '真实 IPv4'],
  [/chonghuo/i, '真实域名'],
  [/\bmtj\./i, '真实子域后缀'],
];

test('server/** 与 deploy-relay.sh 不含真实部署值', () => {
  for (const rel of targets) {
    const src = read(rel);
    for (const [pattern, label] of REAL_VALUES) {
      assert.doesNotMatch(src, pattern, `${rel} 仍含${label}`);
    }
  }
});

test('模板里的邮箱一律用 example.com 占位', () => {
  for (const rel of targets) {
    for (const [email] of read(rel).matchAll(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g)) {
      assert.match(email, /@(?:[A-Za-z0-9-]+\.)*example\.com$/, `${rel} 里出现非占位邮箱：${email}`);
    }
  }
});

test('部署示例统一用 example.com 占位域名', () => {
  for (const rel of ['server/setup.sh', 'server/nginx-pocket.conf', 'server/dsh-pocket-relay.env.example', 'server/README.md', 'server/issue-wildcard-cert.sh']) {
    assert.match(read(rel), /example\.com/, `${rel} 的示例域名必须用 example.com`);
  }
  assert.match(read('tools/deploy-relay.sh'), /example\.com|<your-host>/, 'deploy-relay.sh 的用法说明必须用占位主机');
});
