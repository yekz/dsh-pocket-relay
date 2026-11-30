// 隧道 pump 小响应优先（先红）。
// 单条 WS 隧道上，7.5MB 插件包和 probe 的 204 共用一条发送队列。
// 按插入顺序 pump 会让大包一直占着队首，小响应排队超时 → 线路被误判 dead。
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { sortStreamsForPump } from '../lib/relay-client.mjs';

test('pump 按待发字节数升序，小响应先走', () => {
  const big = { kind: 'http', throttled: false, pendingBytes: 7 * 1024 * 1024, pending: [Buffer.alloc(1)], ended: false };
  const small = { kind: 'http', throttled: false, pendingBytes: 96, pending: [Buffer.alloc(1)], ended: false };
  const mid = { kind: 'http', throttled: false, pendingBytes: 40 * 1024, pending: [Buffer.alloc(1)], ended: false };
  const streams = new Map([['big', big], ['small', small], ['mid', mid]]);
  assert.deepEqual(
    sortStreamsForPump(streams).map(([id]) => id),
    ['small', 'mid', 'big'],
    'probe/会话列表这类小响应必须排在大包前面'
  );
});

test('已经结束且无待发的流先发 httpEnd', () => {
  const ended = { kind: 'http', throttled: false, pendingBytes: 0, pending: [], ended: true };
  const busy = { kind: 'http', throttled: false, pendingBytes: 900, pending: [Buffer.alloc(1)], ended: false };
  const streams = new Map([['busy', busy], ['ended', ended]]);
  assert.equal(sortStreamsForPump(streams)[0][0], 'ended');
});
