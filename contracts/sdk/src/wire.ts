import type { ClientHttp2Session } from "node:http2";
import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { Buffer } from "node:buffer";

/**
 * The HMAC keys of the transport. The signing key signs each request that this side
 * sends. A request that names no key id, or the id of the signing key, is verified
 * with the signing key. A request that names another id is verified with the
 * verification key of that id, so keys can rotate with an overlap.
 */
export interface TransportKeys {
  /** The active key, at least 32 bytes. */
  readonly signingKey: Uint8Array;

  /** The id of the active key: 1 to 64 ASCII letters, digits, `.`, `_` or `-`. */
  readonly signingKeyId?: string;

  /** Older or newer keys that still verify, by key id. */
  readonly verificationKeys?: Readonly<Record<string, Uint8Array>>;

  /** The largest clock difference that a signed request may have, in seconds. The default is 300. */
  readonly replayWindowSeconds?: number;
}

/** The answer of one HTTP/2 request. */
export interface TransportReply {
  /** The HTTP status. */
  readonly status: number;

  /** The whole body. */
  readonly body: Buffer;
}

/** Disposable subscription handle returned by `bindAbort` and `linkAbortController`. */
export interface DisposableSubscription {
  /** Detaches any active event listener idempotently. */
  dispose(): void;
}

/** Linked child `AbortController` paired with deterministic listener teardown. */
export interface LinkedAbortScope extends DisposableSubscription {
  /** The child abort controller. */
  readonly controller: AbortController;
  /** The child abort signal. */
  readonly signal: AbortSignal;
}

/** The names of the transport headers. HTTP/2 header names are lowercase. */
export const transportHeaders = {
  tenant: "x-bifrost-tenant",
  timestamp: "x-bifrost-timestamp",
  signature: "x-bifrost-signature",
  keyId: "x-bifrost-key-id",
} as const;

/** The prefix of a version 1 signature. */
const signaturePrefix = "v1=";

/** The smallest key length that the transport accepts. */
const smallestKeyLength = 32;

/** A key id has 1 to 64 ASCII letters, digits, `.`, `_` or `-`. */
const keyIdPattern = /^[A-Za-z0-9._-]{1,64}$/;

/** Shared UTF-8 encoder for NDJSON wire framing. */
const sharedTextEncoder = new TextEncoder();

/** Shared UTF-8 decoder for validated UTF-8 buffers. */
const sharedTextDecoder = new TextDecoder("utf-8");

const noopSubscription: DisposableSubscription = {
  dispose() {},
};

/**
 * Attaches an abort callback to `signal`, firing synchronously when `signal.aborted` is already
 * true (preventing pre-aborted race windows) and detaching automatically via `.dispose()` (BFT006, BFT008).
 */
export function bindAbort(
  signal: AbortSignal | undefined,
  onAbort: (reason: unknown) => void,
): DisposableSubscription {
  if (signal === undefined) {
    return noopSubscription;
  }
  if (signal.aborted) {
    onAbort(signal.reason);
    return noopSubscription;
  }
  const listener = (): void => {
    onAbort(signal.reason);
  };
  signal.addEventListener("abort", listener, { once: true });
  return {
    dispose() {
      signal.removeEventListener("abort", listener);
    },
  };
}

/**
 * Creates a child `AbortController` linked to `parentSignal` with race-free pre-abort propagation
 * and deterministic listener cleanup via `.dispose()` (BFT006, BFT008).
 */
export function linkAbortController(
  parentSignal: AbortSignal | undefined,
  mapReason?: (reason: unknown) => unknown,
): LinkedAbortScope {
  const controller = new AbortController();
  const binding = bindAbort(parentSignal, (reason) => {
    if (controller.signal.aborted) {
      return;
    }
    controller.abort(mapReason ? mapReason(reason) : reason);
  });
  return {
    controller,
    signal: controller.signal,
    dispose() {
      binding.dispose();
    },
  };
}

/** Refuses a key set that the C# transport would refuse. */
export function checkTransportKeys(keys: TransportKeys): void {
  if (keys.signingKey.length < smallestKeyLength) {
    throw new RangeError("A transport signing key has at least 32 bytes.");
  }
  if (keys.signingKeyId !== undefined && !keyIdPattern.test(keys.signingKeyId)) {
    throw new RangeError("A transport key id has 1 to 64 ASCII letters, digits, '.', '_' or '-'.");
  }
  if (
    keys.replayWindowSeconds !== undefined &&
    (!Number.isFinite(keys.replayWindowSeconds) || keys.replayWindowSeconds <= 0)
  ) {
    throw new RangeError("A transport replayWindowSeconds must be a positive finite number.");
  }
  const verificationEntries = Object.entries(keys.verificationKeys ?? {});
  if (
    verificationEntries.length > 0 &&
    (keys.signingKeyId === undefined || keys.signingKeyId.length === 0)
  ) {
    throw new RangeError(
      "A transport verificationKeys map needs signingKeyId to distinguish the active signing key.",
    );
  }
  for (const [id, key] of verificationEntries) {
    validateVerificationEntry(keys, id, key);
  }
}

function validateVerificationEntry(keys: TransportKeys, id: string, key: Uint8Array): void {
  if (!keyIdPattern.test(id) || key.length < smallestKeyLength) {
    throw new RangeError(`The verification key '${id}' has a bad id or fewer than 32 bytes.`);
  }
  if (
    keys.signingKeyId !== undefined &&
    id === keys.signingKeyId &&
    Buffer.compare(Buffer.from(key), Buffer.from(keys.signingKey)) !== 0
  ) {
    throw new RangeError(`The verification key '${id}' conflicts with signingKey.`);
  }
}

/**
 * Gives the signature of one request, as `Bifrost.Server.Sdk` computes it: the
 * HMAC-SHA256 of `seconds`, the method, the path with its query and the SHA-256 of
 * the body, one per line, in lowercase hexadecimal after `v1=`.
 */
export function transportSignature(
  key: Uint8Array,
  unixSeconds: number,
  method: string,
  pathAndQuery: string,
  body: Uint8Array,
): string {
  const bodyHash = createHash("sha256").update(body).digest("hex");
  const canonical = `${unixSeconds}\n${method.toUpperCase()}\n${pathAndQuery}\n${bodyHash}`;
  return signaturePrefix + createHmac("sha256", key).update(canonical, "utf8").digest("hex");
}

/** Gives the headers that sign one request with the active key. */
export function signedHeaders(
  keys: TransportKeys,
  method: string,
  pathAndQuery: string,
  body: Uint8Array,
): Record<string, string> {
  const seconds = Math.floor(Date.now() / 1000);
  const headers: Record<string, string> = {
    [transportHeaders.timestamp]: String(seconds),
    [transportHeaders.signature]: transportSignature(
      keys.signingKey,
      seconds,
      method,
      pathAndQuery,
      body,
    ),
  };
  if (keys.signingKeyId !== undefined) {
    headers[transportHeaders.keyId] = keys.signingKeyId;
  }
  return headers;
}

/** Reads one header as a single string. */
export function headerText(
  headers: Readonly<Record<string, string | string[] | undefined>>,
  name: string,
): string | undefined {
  const value = headers[name];
  if (!Array.isArray(value)) {
    return value;
  }
  return value.length === 1 ? value[0] : undefined;
}

function resolveVerificationKey(
  keys: TransportKeys,
  keyId: string | undefined,
): Uint8Array | undefined {
  if (keyId === undefined || keyId === "" || keyId === keys.signingKeyId) {
    return keys.signingKey;
  }
  if (keys.verificationKeys !== undefined && Object.hasOwn(keys.verificationKeys, keyId)) {
    return keys.verificationKeys[keyId];
  }
  return undefined;
}

/** True when the signature headers of a request are valid for its method, path and body. */
export function verifyTransport(
  keys: TransportKeys,
  headers: Readonly<Record<string, string | string[] | undefined>>,
  method: string,
  pathAndQuery: string,
  body: Uint8Array,
): boolean {
  const keyId = headerText(headers, transportHeaders.keyId);
  if (keyId !== undefined && !keyIdPattern.test(keyId)) return false;
  if (Array.isArray(headers[transportHeaders.keyId])) return false;
  const key = resolveVerificationKey(keys, keyId);
  const timestamp = headerText(headers, transportHeaders.timestamp)?.trim();
  const signature = headerText(headers, transportHeaders.signature)?.trim();
  if (key === undefined || key.length < smallestKeyLength || !timestamp || !signature) {
    return false;
  }
  if (!/^-?[0-9]+$/.test(timestamp) || !signature.startsWith(signaturePrefix)) {
    return false;
  }
  const seconds = Number(timestamp);
  const window = Math.max(1, Math.ceil(keys.replayWindowSeconds ?? 300));
  const now = Math.floor(Date.now() / 1000);
  if (!Number.isSafeInteger(seconds) || seconds < now - window || seconds > now + window) {
    return false;
  }
  const expected = Buffer.from(transportSignature(key, seconds, method, pathAndQuery, body));
  const provided = Buffer.from(signature);
  return expected.length === provided.length && timingSafeEqual(expected, provided);
}

/** Verifies transport HMAC headers directly from a Fetch `Headers` instance (BFT007). */
export function verifyFetchTransport(
  keys: TransportKeys,
  headers: Headers,
  method: string,
  pathAndQuery: string,
  body: Uint8Array,
): boolean {
  const bag: Record<string, string> = {};
  for (const name of Object.values(transportHeaders)) {
    const value = headers.get(name);
    if (value !== null) {
      bag[name] = value;
    }
  }
  return verifyTransport(keys, bag, method, pathAndQuery, body);
}

/** Canonical NDJSON frame serializer reusing a shared UTF-8 encoder. */
export const NdjsonFrameEncoder = {
  /** Formats `frame` (or `preformattedLine`) as a newline-terminated NDJSON string. */
  encodeLine(frame: unknown, preformattedLine?: string): string {
    if (preformattedLine !== undefined) {
      return preformattedLine.endsWith("\n") ? preformattedLine : `${preformattedLine}\n`;
    }
    return `${JSON.stringify(frame)}\n`;
  },

  /** Encodes `frame` (or `preformattedLine`) as UTF-8 NDJSON bytes. */
  encodeBytes(frame: unknown, preformattedLine?: string): Uint8Array {
    return sharedTextEncoder.encode(NdjsonFrameEncoder.encodeLine(frame, preformattedLine));
  },
} as const;

/** The default byte limit of one inbound worker request or session command (16 MiB). */
export const defaultMaxInboundBytes = 16 * 1024 * 1024;

/** An inbound request or session command passed the byte limit of the worker. */
export class RequestBodyTooLargeError extends RangeError {
  /** The limit in bytes. */
  readonly maxBytes: number;

  /** Creates the error for one limit. */
  constructor(maxBytes: number) {
    super(`The inbound payload exceeds the ${maxBytes}-byte limit.`);
    this.name = "RequestBodyTooLargeError";
    this.maxBytes = maxBytes;
  }
}

type NonDestroyingIterable = AsyncIterable<Buffer | string> & {
  iterator?: (options?: { destroyOnReturn?: boolean }) => AsyncIterableIterator<Buffer | string>;
};

/** Batch short, fragmented UTF-8 input without retaining a chunk or copying a whole frame. */
const ndjsonFragmentCapacity = 512;

/** The decoder and the unfinished line of one NDJSON stream. */
interface NdjsonLineState {
  /** Lazily allocated when a split code point cannot fit in scratch. */
  decoder?: InstanceType<typeof TextDecoder>;
  /** The current line needs a final decode to flush any incomplete code point. */
  streaming: boolean;
  /** Scratch space shared by short fragments of split UTF-8 code points. */
  scratch?: Buffer;
  /** Bytes in scratch that have not reached the decoder. */
  buffered: number;
  /** The text of the line that has no newline yet. */
  pending: string;
  /** All bytes of the current line, including buffered and partially decoded code points. */
  pendingBytes: number;
  /** The largest line in bytes. */
  readonly maxLineBytes: number;
}

/**
 * Single owner of bounded HTTP/2 and Fetch stream reading and UTF-8 decoding (DR-28, BFT001, BFT004).
 * Uses `stream.iterator({ destroyOnReturn: false })` so early returns never destroy an active response stream.
 */
export class BoundedUtf8StreamReader {
  /** Decodes a complete UTF-8 byte buffer to string, stripping a leading UTF-8 BOM if present. */
  static decodeUtf8Text(bytes: Uint8Array): string {
    return sharedTextDecoder.decode(bytes);
  }

  /** Reads an entire inbound stream up to `maxBytes`. */
  static async readBuffer(
    stream: AsyncIterable<Buffer | string>,
    maxBytes: number = defaultMaxInboundBytes,
  ): Promise<Buffer> {
    const chunks: Buffer[] = [];
    let total = 0;
    const source = BoundedUtf8StreamReader.nonDestroyingSource(stream);
    for await (const chunk of source) {
      const part = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk;
      total += part.byteLength;
      if (total > maxBytes) {
        throw new RequestBodyTooLargeError(maxBytes);
      }
      chunks.push(part);
    }
    return Buffer.concat(chunks, total);
  }

  /**
   * Reads non-empty trimmed NDJSON lines from `stream`, preserving split multi-byte UTF-8
   * code points across chunk boundaries and enforcing `maxLineBytes` per frame (BFT001, BFT004).
   * A line that passes the limit throws `RequestBodyTooLargeError` only after each complete line
   * before it was given, so a reader acts on every command that arrived whole. A synchronous loop
   * over each chunk avoids the promises that async `yield*` creates even for partial lines.
   */
  static async *readNdjsonLines(
    stream: AsyncIterable<Buffer | string>,
    maxLineBytes: number = defaultMaxInboundBytes,
  ): AsyncGenerator<string> {
    const state: NdjsonLineState = {
      streaming: false,
      buffered: 0,
      pending: "",
      pendingBytes: 0,
      maxLineBytes,
    };
    const source = BoundedUtf8StreamReader.nonDestroyingSource(stream);
    for await (const chunk of source) {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      const first = buf.indexOf(0x0a);
      if (first < 0) {
        BoundedUtf8StreamReader.appendPartial(buf, 0, state);
        continue;
      }
      for (const line of BoundedUtf8StreamReader.extractChunkLines(buf, first, state)) {
        yield line;
      }
    }
    const tail = BoundedUtf8StreamReader.flushRemainingLine(state);
    if (tail.length > 0) {
      yield tail;
    }
  }

  /**
   * Runs `body` over the NDJSON lines of `stream` and closes the line iterator on every path, which
   * detaches it from the stream and does not destroy the stream (BFT004, BFT008).
   */
  static async useNdjsonLines<T>(
    stream: AsyncIterable<Buffer | string>,
    maxLineBytes: number,
    body: (lines: AsyncGenerator<string>) => Promise<T>,
  ): Promise<T> {
    const lines = BoundedUtf8StreamReader.readNdjsonLines(stream, maxLineBytes);
    try {
      return await body(lines);
    } finally {
      await lines.return(undefined);
    }
  }

  /** Sends an optional request body on a client HTTP/2 stream and collects its bounded answer. */
  static readClientReply(
    stream: ReturnType<ClientHttp2Session["request"]>,
    constants: typeof import("node:http2").constants,
    origin: string,
    body: Uint8Array | undefined,
    maxBytes: number = defaultMaxInboundBytes,
  ): Promise<TransportReply> {
    return new Promise<TransportReply>((resolve, reject) => {
      BoundedUtf8StreamReader.attachClientReplyHandlers(
        stream,
        constants,
        origin,
        body,
        maxBytes,
        resolve,
        reject,
      );
    });
  }

  /** Reads a bounded Fetch stream even if Content-Length is missing or false. */
  static async readFetch(message: Request | Response, limit: number): Promise<Buffer> {
    if (Number(message.headers.get("content-length")) > limit) {
      await message.body?.cancel();
      throw new RequestBodyTooLargeError(limit);
    }
    const reader = message.body?.getReader();
    if (reader === undefined) return Buffer.alloc(0);
    try {
      return await BoundedUtf8StreamReader.drainFetchReader(reader, limit);
    } finally {
      reader.releaseLock();
    }
  }

  private static nonDestroyingSource(
    stream: AsyncIterable<Buffer | string>,
  ): AsyncIterable<Buffer | string> {
    const candidate = stream as NonDestroyingIterable;
    return typeof candidate.iterator === "function"
      ? candidate.iterator({ destroyOnReturn: false })
      : stream;
  }

  /**
   * Yield each complete line as it arrives. A bad frame must not hide the valid commands before it
   * or require a second buffer for every line sharing its chunk.
   *
   * A newline or any other ASCII byte ends a UTF-8 sequence. Decode these ranges directly until
   * a chunk could split a code point. Gather short fragments in scratch and stream larger ones.
   * A decoder can start mid-line, so preserve an embedded BOM and trim only complete lines.
   */
  private static *extractChunkLines(
    buf: Buffer,
    first: number,
    state: NdjsonLineState,
  ): Generator<string> {
    let offset = 0;
    let nl = first;
    while (nl >= 0) {
      const sliceLen = nl - offset;
      if (state.pendingBytes + sliceLen > state.maxLineBytes) {
        throw new RequestBodyTooLargeError(state.maxLineBytes);
      }
      const text = BoundedUtf8StreamReader.finishFragment(buf, offset, nl, state);
      const line = (state.pending + text).trim();
      state.streaming = false;
      state.pending = "";
      state.pendingBytes = 0;
      offset = nl + 1;
      if (line.length > 0) {
        yield line;
      }
      nl = buf.indexOf(0x0a, offset);
    }
    BoundedUtf8StreamReader.appendPartial(buf, offset, state);
  }

  /**
   * Charge every byte before copying. Retain the BOM until the final decoded length check,
   * including when a malformed sequence expands into a replacement character.
   */
  private static appendPartial(buf: Buffer, offset: number, state: NdjsonLineState): void {
    if (offset >= buf.length) {
      return;
    }
    state.pendingBytes += buf.length - offset;
    if (state.pendingBytes > state.maxLineBytes) {
      throw new RequestBodyTooLargeError(state.maxLineBytes);
    }
    if (!state.streaming && state.buffered === 0 && (buf[buf.length - 1] ?? 0) < 0x80) {
      state.pending += buf.toString("utf8", offset);
      return;
    }
    const bytes = offset === 0 ? buf : buf.subarray(offset);
    if (state.buffered + bytes.length <= ndjsonFragmentCapacity) {
      const scratch = (state.scratch ??= Buffer.alloc(ndjsonFragmentCapacity));
      scratch.set(bytes, state.buffered);
      state.buffered += bytes.length;
      return;
    }
    const decoder = BoundedUtf8StreamReader.streamFragments(state);
    state.pending += decoder.decode(bytes, { stream: true });
  }

  /** A whole line or a small split line only needs one decode. */
  private static finishFragment(
    buf: Buffer,
    offset: number,
    end: number,
    state: NdjsonLineState,
  ): string {
    if (!state.streaming && state.buffered === 0) {
      return buf.toString("utf8", offset, end);
    }
    const size = state.buffered + end - offset;
    if (!state.streaming && state.scratch !== undefined && size <= ndjsonFragmentCapacity) {
      state.scratch.set(buf.subarray(offset, end), state.buffered);
      state.buffered = 0;
      return state.scratch.toString("utf8", 0, size);
    }
    return BoundedUtf8StreamReader.streamFragments(state).decode(buf.subarray(offset, end));
  }

  /** Switch to streaming only for a large split line. Flush buffered fragments in wire order. */
  private static streamFragments(state: NdjsonLineState): InstanceType<typeof TextDecoder> {
    const decoder = (state.decoder ??= new TextDecoder("utf-8", { ignoreBOM: true }));
    state.streaming = true;
    if (state.buffered === 0 || state.scratch === undefined) {
      return decoder;
    }
    state.pending += decoder.decode(state.scratch.subarray(0, state.buffered), { stream: true });
    state.buffered = 0;
    return decoder;
  }

  private static flushRemainingLine(state: NdjsonLineState): string {
    const suffix = state.streaming
      ? BoundedUtf8StreamReader.streamFragments(state).decode()
      : (state.scratch?.toString("utf8", 0, state.buffered) ?? "");
    const line = state.pending + suffix;
    if (Buffer.byteLength(line, "utf8") > state.maxLineBytes) {
      throw new RequestBodyTooLargeError(state.maxLineBytes);
    }
    return line.trim();
  }

  private static attachClientReplyHandlers(
    stream: ReturnType<ClientHttp2Session["request"]>,
    constants: typeof import("node:http2").constants,
    origin: string,
    body: Uint8Array | undefined,
    maxBytes: number,
    resolve: (reply: TransportReply) => void,
    reject: (reason?: unknown) => void,
  ): void {
    let status = 0;
    let ended = false;
    let total = 0;
    const chunks: Buffer[] = [];
    stream.on("response", (responseHeaders) => {
      status = Number(responseHeaders[constants.HTTP2_HEADER_STATUS]);
    });
    stream.on("data", (chunk: Buffer) => {
      total += chunk.byteLength;
      if (total > maxBytes) {
        ended = true;
        stream.close(constants.NGHTTP2_CANCEL);
        reject(new RequestBodyTooLargeError(maxBytes));
        return;
      }
      chunks.push(chunk);
    });
    stream.on("end", () => {
      if (ended) return;
      ended = true;
      resolve({ status, body: Buffer.concat(chunks, total) });
    });
    stream.on("error", reject);
    stream.on("close", () => {
      if (ended) return;
      reject(new Error(`The HTTP/2 stream to ${origin} closed without a complete answer.`));
    });
    if (body !== undefined) {
      stream.end(body);
    }
  }

  private static async drainFetchReader(
    reader: ReadableStreamDefaultReader<Uint8Array>,
    limit: number,
  ): Promise<Buffer> {
    const chunks: Uint8Array[] = [];
    let size = 0;
    for (;;) {
      const chunk = await reader.read();
      if (chunk.done) {
        return Buffer.concat(chunks, size);
      }
      size += chunk.value.byteLength;
      if (size > limit) {
        await reader.cancel();
        throw new RequestBodyTooLargeError(limit);
      }
      chunks.push(chunk.value);
    }
  }
}

/** Joins a base address, an API prefix and a route into one path. */
export function routePath(base: URL, prefix: string, route: string): string {
  const basePath = base.pathname.replace(/\/+$/, "");
  const trimmed = prefix.replace(/^\/+|\/+$/g, "");
  return trimmed === "" ? `${basePath}/${route}` : `${basePath}/${trimmed}/${route}`;
}
