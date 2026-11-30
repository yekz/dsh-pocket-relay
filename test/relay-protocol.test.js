import assert from 'node:assert/strict';
import test from 'node:test';

import {
  HEADER_LEN,
  MAX_FRAME_BYTES,
  TYPE,
  TYPE_NAME,
  createFrameDecoder,
  encodeFrame,
  encodeFrameParts,
  jsonFrame,
  parseJson,
  truncateUtf8,
} from '../lib/relay-protocol.mjs';

test('encodeFrame 头是 9 字节：[type][id][len]', () => {
  const frame = encodeFrame(TYPE.PING, 0x01020304, Buffer.alloc(0));
  assert.equal(frame.length, HEADER_LEN);
  assert.equal(frame.readUInt8(0), TYPE.PING);
  assert.equal(frame.readUInt32BE(1), 0x01020304);
  assert.equal(frame.readUInt32BE(5), 0);
});

test('encode → decode 往返：JSON 帧与原始字节帧', () => {
  const seen = [];
  const decoder = createFrameDecoder((type, id, payload) => seen.push({ type, id, payload }));

  decoder.push(jsonFrame(TYPE.HTTP_REQUEST, 7, { method: 'GET', path: '/a?b=1', headers: { host: 'x' } }));
  const binary = Buffer.from([0x00, 0xff, 0x7f, 0x10, 0x00]);
  decoder.push(encodeFrame(TYPE.HTTP_CHUNK, 8, binary));

  assert.equal(seen.length, 2);
  assert.equal(seen[0].type, TYPE.HTTP_REQUEST);
  assert.equal(seen[0].id, 7);
  assert.deepEqual(parseJson(seen[0].payload), { method: 'GET', path: '/a?b=1', headers: { host: 'x' } });
  assert.equal(seen[1].type, TYPE.HTTP_CHUNK);
  assert.equal(seen[1].id, 8);
  assert.deepEqual(seen[1].payload, binary);
});

test('decoder 能处理逐字节到达的半帧', () => {
  const got = [];
  const decoder = createFrameDecoder((type, id, payload) => got.push([type, id, payload.toString('utf8')]));
  const frame = encodeFrame(TYPE.WS_TEXT, 3, Buffer.from('你好 relay'));
  for (const byte of frame) decoder.push(Buffer.from([byte]));
  assert.deepEqual(got, [[TYPE.WS_TEXT, 3, '你好 relay']]);
});

test('decoder 能一次吃下多帧', () => {
  const got = [];
  const decoder = createFrameDecoder((type, id) => got.push([type, id]));
  const buf = Buffer.concat([
    encodeFrame(TYPE.PING, 1, Buffer.alloc(0)),
    encodeFrame(TYPE.PONG, 2, Buffer.alloc(0)),
    encodeFrame(TYPE.HTTP_END, 3, Buffer.alloc(0)),
  ]);
  decoder.push(buf);
  assert.deepEqual(got, [[TYPE.PING, 1], [TYPE.PONG, 2], [TYPE.HTTP_END, 3]]);
});

test('超限帧触发 onError 并复位，不会污染下一帧', () => {
  const errors = [];
  const got = [];
  const decoder = createFrameDecoder((type, id) => got.push([type, id]), {
    maxFrameBytes: 16,
    onError: (err) => errors.push(err.message),
  });

  // 声称 1KB 正文，但只给了几字节：先报超限
  const bogus = Buffer.alloc(HEADER_LEN);
  bogus.writeUInt8(TYPE.HTTP_CHUNK, 0);
  bogus.writeUInt32BE(9, 1);
  bogus.writeUInt32BE(1024, 5);
  decoder.push(bogus);

  assert.equal(errors.length, 1);
  assert.match(errors[0], /frame body too large/i);

  // 复位后仍能正常解一帧
  decoder.push(encodeFrame(TYPE.PING, 42, Buffer.alloc(0)));
  assert.deepEqual(got, [[TYPE.PING, 42]]);
});

test('MAX_FRAME_BYTES 同时覆盖 8MB 级数据而不会误伤', () => {
  const size = Math.min(MAX_FRAME_BYTES, 2 * 1024 * 1024);
  const payload = Buffer.alloc(size, 0x41);
  const got = [];
  const decoder = createFrameDecoder((type, id, buf) => got.push(buf.length));
  decoder.push(encodeFrame(TYPE.HTTP_CHUNK, 1, payload));
  assert.deepEqual(got, [size]);
});

test('长 JSON 用 jsonFrame 编码后能被 parseJson 还原（含中文）', () => {
  const obj = { title: '公网访问 · 自建中转', nested: { a: 1, b: [1, 2, 3] } };
  const got = [];
  const decoder = createFrameDecoder((type, id, payload) => got.push(parseJson(payload)));
  decoder.push(jsonFrame(TYPE.HTTP_HEAD, 5, obj));
  assert.deepEqual(got[0], obj);
});

test('parseJson 对坏数据返回 null 而不是抛错', () => {
  assert.equal(parseJson(Buffer.from('{oops')), null);
  assert.equal(parseJson(Buffer.alloc(0)), null);
  assert.equal(parseJson(undefined), null);
});

test('truncateUtf8 不会把多字节字符切成半个', () => {
  const text = '中转隧道自建落地';
  const cut = truncateUtf8(text, 7);
  assert.ok(Buffer.byteLength(cut, 'utf8') <= 7);
  assert.ok(text.startsWith(cut));
  assert.equal(truncateUtf8(text, 1000), text);
});

test('TYPE_NAME 覆盖所有声明过的类型', () => {
  for (const [name, value] of Object.entries(TYPE)) {
    assert.equal(TYPE_NAME[value], name, `${name} 缺少 TYPE_NAME 映射`);
  }
});

test('encodeFrameParts 直接复用已有 body 缓冲，不再整块复制 8MB 帧体', () => {
  const body = Buffer.alloc(64 * 1024, 0x41);
  const parts = encodeFrameParts(TYPE.WS_BINARY, 17, body);
  assert.ok(Array.isArray(parts), '编码结果必须是 [帧头, 正文] 两段');
  assert.equal(parts.length, 2, '头部与正文分成两段');
  assert.equal(parts[1], body, 'body 必须原样复用调用方的缓冲');
  assert.equal(parts[0].length, HEADER_LEN, '第一段只放 9 字节帧头');
  assert.deepEqual(Buffer.concat(parts), encodeFrame(TYPE.WS_BINARY, 17, body), '两段拼起来与原来的帧逐字节一致');
});

test('decoder 单帧无残留时移交 subarray，不复制帧体', () => {
  const body = Buffer.alloc(64 * 1024, 0x7a);
  const frame = encodeFrame(TYPE.HTTP_CHUNK, 11, body);
  let got;
  const decoder = createFrameDecoder((type, id, payload) => { got = payload; });
  decoder.push(frame);
  assert.equal(got.buffer, frame.buffer, '单帧无残留时应移交底层缓冲的子视图');
  assert.equal(got.byteOffset, HEADER_LEN, '子视图从帧头之后开始');
  assert.deepEqual(got, body, '移交的字节必须与原始正文一致');
});
