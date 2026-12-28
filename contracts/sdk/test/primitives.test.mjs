import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { Readable } from "node:stream";
import { test } from "node:test";

import { ExpiryIndexKey } from "../dist/controller.js";
import {
  BoundedUtf8StreamReader,
  NdjsonFrameEncoder,
  RequestBodyTooLargeError,
  bindAbort,
  linkAbortController,
  signedHeaders,
  verifyFetchTransport,
} from "../dist/wire.js";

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
});
