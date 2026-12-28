import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { EventEmitter, getEventListeners } from "node:events";
import { Readable } from "node:stream";
import { test } from "node:test";

import { releaseWhenSettled } from "../dist/lifecycle.js";
import { ExpiryIndexKey } from "../dist/controller.js";
import { bindSessionListener } from "../dist/transport.js";
import {
  BoundedUtf8StreamReader,
  NdjsonFrameEncoder,
  RequestBodyTooLargeError,
  bindAbort,
  linkAbortController,
  signedHeaders,
  verifyFetchTransport,
} from "../dist/wire.js";

/** Reads NDJSON lines until the stream ends or the reader throws, and gives both. */
const drainLines = async (chunks, maxLineBytes) => {
  const lines = [];
  const reading = (async () => {
    for await (const line of BoundedUtf8StreamReader.readNdjsonLines(Readable.from(chunks), maxLineBytes)) {
      lines.push(line);
    }
  })();
  const error = await reading.then(() => undefined, (thrown) => thrown);
  return { lines, error };
};

test("bindAbort invokes callback synchronously when signal is already aborted", () => {
  const controller = new AbortController();
  const reason = new Error("pre-aborted");
  controller.abort(reason);

  let observed = null;
  const sub = bindAbort(controller.signal, (r) => {
    observed = r;
  });
  sub.dispose();

  assert.equal(observed, reason);
});

test("bindAbort detaches listener cleanly on dispose before abort", () => {
  const controller = new AbortController();
  let calls = 0;
  const sub = bindAbort(controller.signal, () => {
    calls++;
  });
  sub.dispose();
  controller.abort(new Error("after-dispose"));

  assert.equal(calls, 0);
});

test("linkAbortController propagates mapped abort reason and cleans up", () => {
  const parent = new AbortController();
  const linked = linkAbortController(parent.signal, (r) => `mapped:${String(r)}`);
  assert.equal(linked.signal.aborted, false);

  parent.abort("boom");
  assert.equal(linked.signal.aborted, true);
  assert.equal(linked.signal.reason, "mapped:boom");
  linked.dispose();
});

test("BoundedUtf8StreamReader.readNdjsonLines preserves split multi-byte UTF-8 and enforces limits", async () => {
  const payload = Buffer.from('\uFEFF{"msg":"héllo 🚀"}\r\n\n  \n{"n":2}', "utf8");
  const splitAt = payload.indexOf(0xf0) + 2;
  const chunks = [payload.subarray(0, splitAt), payload.subarray(splitAt)];
  const stream = Readable.from(chunks);

  const lines = [];
  for await (const line of BoundedUtf8StreamReader.readNdjsonLines(stream, 128)) {
    lines.push(line);
  }

  assert.deepEqual(lines, ['{"msg":"héllo 🚀"}', '{"n":2}']);
});

test("BoundedUtf8StreamReader.readNdjsonLines throws RequestBodyTooLargeError when frame exceeds limit", async () => {
  const stream = Readable.from([Buffer.from('{"oversized":"0123456789"}\n', "utf8")]);
  await assert.rejects(
    async () => {
      for await (const _line of BoundedUtf8StreamReader.readNdjsonLines(stream, 10)) {
        assert.fail("should not yield oversized frame");
      }
    },
    (err) => err instanceof RequestBodyTooLargeError && err.maxBytes === 10,
  );
});

test("BoundedUtf8StreamReader.decodeUtf8Text strips leading UTF-8 BOM", () => {
  const withBom = Buffer.from("\uFEFFhello", "utf8");
  assert.equal(BoundedUtf8StreamReader.decodeUtf8Text(withBom), "hello");
  assert.equal(BoundedUtf8StreamReader.decodeUtf8Text(Buffer.from("\uFEFF\uFEFFhello")), "\uFEFFhello");
});

test("NdjsonFrameEncoder formats JSON objects and preformatted lines with single trailing newline", () => {
  assert.equal(NdjsonFrameEncoder.encodeLine({ ok: true }), '{"ok":true}\n');
  assert.equal(NdjsonFrameEncoder.encodeLine({ ok: false }, '{"pre":1}'), '{"pre":1}\n');
  assert.equal(NdjsonFrameEncoder.encodeLine({ ok: false }, '{"pre":1}\n'), '{"pre":1}\n');
  const bytes = NdjsonFrameEncoder.encodeBytes({ a: 1 });
  assert.equal(BoundedUtf8StreamReader.decodeUtf8Text(bytes), '{"a":1}\n');
});

test("verifyFetchTransport validates signed Fetch Headers end-to-end", () => {
  const keys = {
    signingKey: Buffer.alloc(32, 0x42),
    signingKeyId: "k1",
  };
  const body = Buffer.from('{"step":"run"}', "utf8");
  const rawHeaders = signedHeaders(keys, "POST", "/_bifrost/execute?v=1", body);
  const fetchHeaders = new Headers(rawHeaders);

  assert.equal(verifyFetchTransport(keys, fetchHeaders, "POST", "/_bifrost/execute?v=1", body), true);
  assert.equal(verifyFetchTransport(keys, fetchHeaders, "POST", "/_bifrost/tampered", body), false);
});

test("ExpiryIndexKey formats, parses, and validates 16-digit lexicographical timestamps", () => {
  const formatted = ExpiryIndexKey.format(1_735_000_123_456, "receipt-abc");
  assert.equal(formatted, "expires/0001735000123456/receipt-abc");
  assert.equal(ExpiryIndexKey.parseTimestamp(formatted), 1_735_000_123_456);
  assert.equal(ExpiryIndexKey.extractId(formatted), "receipt-abc");

  assert.throws(() => ExpiryIndexKey.parseTimestamp("expires/123/short"), RangeError);
  assert.throws(() => ExpiryIndexKey.format(-1, "x"), RangeError);
  assert.equal(ExpiryIndexKey.parseTimestamp("expires/9999999999999999/x"), Number.MAX_SAFE_INTEGER);
});

test("readNdjsonLines joins a line that is split across chunks, also inside one code point", async () => {
  const payload = Buffer.from('{"a":"é"}\n{"b":"🚀🚀"}\n{"c":3}', "utf8");
  for (let cut = 1; cut < payload.length; cut += 1) {
    const { lines, error } = await drainLines([payload.subarray(0, cut), payload.subarray(cut)], 64);
    assert.equal(error, undefined, `cut ${cut}`);
    assert.deepEqual(lines, ['{"a":"é"}', '{"b":"🚀🚀"}', '{"c":3}'], `cut ${cut}`);
  }
  const bytewise = await drainLines(Array.from(payload, (byte) => Buffer.from([byte])), 64);
  assert.deepEqual(bytewise.lines, ['{"a":"é"}', '{"b":"🚀🚀"}', '{"c":3}']);
});

test("readNdjsonLines keeps an interior BOM and flushes an incomplete code point at each line boundary", async () => {
  const chunks = [
    Buffer.from('\uFEFF{"a":"start'),
    Buffer.from("\uFEFF🌍").subarray(0, 5),
    Buffer.from('🌍"}\r\n').subarray(2),
    Buffer.from([0xe2, 0x0a, 0x82, 0x0a]),
    Buffer.from("last"),
    Buffer.from([0xe2]),
  ];
  const { lines, error } = await drainLines(chunks, 64);
  assert.equal(error, undefined);
  assert.deepEqual(lines, ['{"a":"start\uFEFF🌍"}', "\uFFFD", "\uFFFD", "last\uFFFD"]);
  const oversized = await drainLines([Buffer.from([0xe2])], 1);
  assert.ok(oversized.error instanceof RequestBodyTooLargeError);
});

test("readNdjsonLines measures a malformed final line before removing its byte order mark", async () => {
  const line = Buffer.from([0xef, 0xbb, 0xbf, 0x22, 0xff, 0x22]);
  for (const chunks of [[line], [line.subarray(0, 1), line.subarray(1)], [line.subarray(0, 3), line.subarray(3)]]) {
    const final = await drainLines(chunks, line.length);
    assert.ok(final.error instanceof RequestBodyTooLargeError);
    assert.deepEqual(final.lines, []);
    const complete = await drainLines([...chunks, Buffer.from("\n")], line.length);
    assert.equal(complete.error, undefined);
    assert.deepEqual(complete.lines, ['"\uFFFD"']);
    const expanded = await drainLines(chunks, 8);
    assert.equal(expanded.error, undefined);
    assert.deepEqual(expanded.lines, complete.lines);
  }
});

test("readNdjsonLines counts fragmented UTF-8 before emitting or refusing the next frame", async () => {
  const text = "🚀世💡".repeat(160);
  const bytes = Buffer.from(text);
  const fragments = [];
  for (let offset = 0; offset < bytes.length; offset += 17) {
    fragments.push(bytes.subarray(offset, offset + 17));
  }
  const chunks = [...fragments, "\n", ...fragments];
  const complete = await drainLines(chunks, bytes.length);
  assert.equal(complete.error, undefined);
  assert.deepEqual(complete.lines, [text, text]);
  const tooLarge = await drainLines([...chunks, "!"], bytes.length);
  assert.ok(tooLarge.error instanceof RequestBodyTooLargeError);
  assert.deepEqual(tooLarge.lines, [text]);
});

test("readNdjsonLines preserves split code points across scratch boundaries and recycled input", async () => {
  const frame = "🌍".repeat(260);
  const bytes = Buffer.from(frame + "\n");
  for (const cut of [509, 510, 511, 513, 514, 515]) {
    const chunks = [bytes.subarray(0, cut), bytes.subarray(cut), Buffer.from("ok\n"), bytes.subarray(0, cut), bytes.subarray(cut)];
    const result = await drainLines(chunks, bytes.length - 1);
    assert.equal(result.error, undefined);
    assert.deepEqual(result.lines, [frame, "ok", frame]);
  }
  async function* recycled() {
    const chunk = Buffer.from([0xf0, 0x9f]);
    yield chunk;
    chunk.set([0x8c, 0x8d]);
    yield chunk;
  }
  const lines = [];
  for await (const line of BoundedUtf8StreamReader.readNdjsonLines(recycled(), 4)) {
    lines.push(line);
  }
  assert.deepEqual(lines, ["🌍"]);
});

test("readNdjsonLines gives each complete line before it refuses an unterminated oversized line", async () => {
  const sameChunk = await drainLines([Buffer.from('{"a":1}\n{"b":2}\n' + "x".repeat(40), "utf8")], 16);
  assert.deepEqual(sameChunk.lines, ['{"a":1}', '{"b":2}']);
  assert.ok(sameChunk.error instanceof RequestBodyTooLargeError);
  assert.equal(sameChunk.error.maxBytes, 16);

  const grown = await drainLines(['{"a":1}\n' + "x".repeat(10), "x".repeat(10), "x".repeat(10) + "\n"].map((part) => Buffer.from(part, "utf8")), 16);
  assert.deepEqual(grown.lines, ['{"a":1}']);
  assert.ok(grown.error instanceof RequestBodyTooLargeError);

  const terminated = await drainLines([Buffer.from('{"a":1}\n' + "x".repeat(40) + '\n{"late":1}\n', "utf8")], 16);
  assert.deepEqual(terminated.lines, ['{"a":1}']);
  assert.ok(terminated.error instanceof RequestBodyTooLargeError);

  const exact = await drainLines([Buffer.from("x".repeat(16) + "\n" + "y".repeat(16), "utf8")], 16);
  assert.equal(exact.error, undefined);
  assert.deepEqual(exact.lines, ["x".repeat(16), "y".repeat(16)]);
});

test("useNdjsonLines closes the line iterator on every path and leaves the stream open", async () => {
  const early = Readable.from([Buffer.from('{"n":1}\n{"n":2}\n', "utf8")]);
  let held;
  const first = await BoundedUtf8StreamReader.useNdjsonLines(early, 64, async (lines) => {
    held = lines;
    return (await lines.next()).value;
  });
  assert.equal(first, '{"n":1}');
  assert.deepEqual(await held.next(), { value: undefined, done: true });
  assert.equal(early.destroyed, false);

  const failing = Readable.from([Buffer.from('{"n":1}\n', "utf8")]);
  await assert.rejects(
    BoundedUtf8StreamReader.useNdjsonLines(failing, 64, async (lines) => {
      held = lines;
      await lines.next();
      throw new Error("body failed");
    }),
    /body failed/,
  );
  assert.deepEqual(await held.next(), { value: undefined, done: true });
  assert.equal(failing.destroyed, false);
});

test("releaseWhenSettled releases once on each outcome and keeps the outcome", async () => {
  let releases = 0;
  const release = () => {
    releases += 1;
  };
  assert.equal(await releaseWhenSettled(Promise.resolve("value"), release), "value");
  assert.equal(releases, 1);
  const failure = new Error("failed");
  await assert.rejects(releaseWhenSettled(Promise.reject(failure), release), (thrown) => thrown === failure);
  assert.equal(releases, 2);
});

test("bindAbort and linkAbortController leave no listener on the signal after dispose", () => {
  const parent = new AbortController();
  const binding = bindAbort(parent.signal, () => assert.fail("disposed"));
  const linked = linkAbortController(parent.signal);
  assert.equal(getEventListeners(parent.signal, "abort").length, 2);
  binding.dispose();
  linked.dispose();
  linked.dispose();
  assert.equal(getEventListeners(parent.signal, "abort").length, 0);
  parent.abort(new Error("late"));
  assert.equal(linked.signal.aborted, false);

  const aborted = AbortSignal.abort(new Error("early"));
  const late = linkAbortController(aborted, () => "mapped");
  assert.equal(late.signal.reason, "mapped");
  assert.equal(getEventListeners(aborted, "abort").length, 0);
});

test("bindSessionListener releases its abort subscription when the listener is detached", () => {
  const session = new EventEmitter();
  const lifetime = new AbortController();
  let calls = 0;
  const detach = bindSessionListener(session, "close", () => (calls += 1), lifetime.signal);
  assert.equal(session.listenerCount("close"), 1);
  assert.equal(getEventListeners(lifetime.signal, "abort").length, 1);
  detach();
  assert.equal(session.listenerCount("close"), 0);
  assert.equal(getEventListeners(lifetime.signal, "abort").length, 0);

  bindSessionListener(session, "close", () => (calls += 1), lifetime.signal);
  lifetime.abort();
  assert.equal(session.listenerCount("close"), 0);
  assert.equal(getEventListeners(lifetime.signal, "abort").length, 0);
  bindSessionListener(session, "close", () => (calls += 1), lifetime.signal);
  assert.equal(session.listenerCount("close"), 0);
  session.emit("close");
  assert.equal(calls, 0);
});

test("an already aborted or detached subscription cannot detach a different registration", () => {
  const session = new EventEmitter();
  const listener = () => undefined;
  session.on("close", listener);
  const ignored = bindSessionListener(session, "close", listener, AbortSignal.abort());
  ignored();
  assert.equal(session.listenerCount("close"), 1);
  const detach = bindSessionListener(session, "close", listener);
  assert.equal(session.listenerCount("close"), 2);
  detach();
  detach();
  assert.equal(session.listenerCount("close"), 1);
});

test("ExpiryIndexKey round-trips each timestamp and id under the default and a named prefix", () => {
  const stamps = [0, 1, 999, 1_735_000_123_456, Number.MAX_SAFE_INTEGER];
  const ids = ["a", "receipt/with/slashes", "c".repeat(64)];
  const pairs = stamps.flatMap((stamp) => ids.map((id) => [stamp, id]));
  for (const prefix of [undefined, "expire/"]) {
    for (const [stamp, id] of pairs) {
      const key = ExpiryIndexKey.format(stamp, id, prefix);
      assert.ok(key.startsWith(prefix ?? ExpiryIndexKey.prefix), key);
      assert.equal(ExpiryIndexKey.parseTimestamp(key, prefix), stamp);
      assert.equal(ExpiryIndexKey.extractId(key, prefix), id);
    }
    const ordered = stamps.map((stamp) => ExpiryIndexKey.format(stamp, "id", prefix));
    assert.deepEqual([...ordered].sort(), ordered);
  }
  assert.equal(ExpiryIndexKey.format(5, "k", "expire/"), "expire/0000000000000005/k");
  assert.throws(() => ExpiryIndexKey.parseTimestamp("expire/0000000000000005/k"), RangeError);
  assert.throws(() => ExpiryIndexKey.parseTimestamp("expires/0000000000000005/k", "expire/"), RangeError);
  assert.throws(() => ExpiryIndexKey.parseTimestamp("expires/000000000000000x/k"), RangeError);
  assert.throws(() => ExpiryIndexKey.parseTimestamp("expires/0000000000000005/"), RangeError);
  assert.throws(() => ExpiryIndexKey.format(1.5, "k"), RangeError);
  assert.throws(() => ExpiryIndexKey.format(1, ""), RangeError);
});
