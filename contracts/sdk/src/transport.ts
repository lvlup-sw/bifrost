import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import {
  connect,
  constants,
  type ClientHttp2Session,
  type IncomingHttpHeaders,
  type OutgoingHttpHeaders,
  type SecureClientSessionOptions,
} from "node:http2";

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
export function headerText(headers: IncomingHttpHeaders, name: string): string | undefined {
  const value = headers[name];
  return Array.isArray(value) ? value[0] : value;
}

/** True when the signature headers of a request are valid for its method, path and body. */
export function verifyTransport(
  keys: TransportKeys,
  headers: IncomingHttpHeaders,
  method: string,
  pathAndQuery: string,
  body: Uint8Array,
): boolean {
  const keyId = headerText(headers, transportHeaders.keyId);
  const key =
    keyId === undefined || keyId === "" || keyId === keys.signingKeyId
      ? keys.signingKey
      : keys.verificationKeys?.[keyId];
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

/**
 * Single owner of bounded HTTP/2 stream reading and UTF-8 decoding (DR-28, BFT001).
 * Uses `stream.iterator({ destroyOnReturn: false })` so early returns never destroy an active response stream.
 */
export class BoundedUtf8StreamReader {
  /** Reads an entire inbound stream up to `maxBytes`. */
  static async readBuffer(
    stream: AsyncIterable<Buffer | string>,
    maxBytes: number = defaultMaxInboundBytes,
  ): Promise<Buffer> {
    const chunks: Buffer[] = [];
    let total = 0;
    const source =
      typeof (stream as NonDestroyingIterable).iterator === "function"
        ? (stream as NonDestroyingIterable).iterator!({ destroyOnReturn: false })
        : stream;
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

  /** Sends an optional request body on a client HTTP/2 stream and collects its bounded answer. */
  static readClientReply(
    stream: ReturnType<ClientHttp2Session["request"]>,
    origin: string,
    body: Uint8Array | undefined,
    maxBytes: number = defaultMaxInboundBytes,
  ): Promise<TransportReply> {
    return new Promise<TransportReply>((resolve, reject) => {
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
        if (!ended) {
          ended = true;
          resolve({ status, body: Buffer.concat(chunks, total) });
        }
      });
      stream.on("error", reject);
      stream.on("close", () => {
        if (!ended) {
          reject(new Error(`The HTTP/2 stream to ${origin} closed without a complete answer.`));
        }
      });
      if (body !== undefined) {
        stream.end(body);
      }
    });
  }
}

/** Binds a session lifecycle listener that detaches cleanly when `signal` aborts or the session closes (BFT003). */
export function bindSessionListener(
  session: {
    on: (event: string, listener: () => void) => unknown;
    off?: (event: string, listener: () => void) => unknown;
  },
  event: string,
  listener: () => void,
  signal?: AbortSignal,
): () => void {
  const detach = (): void => {
    session.off?.(event, listener);
  };
  if (signal?.aborted) {
    return detach;
  }
  session.on(event, listener);
  signal?.addEventListener("abort", detach, { once: true });
  return detach;
}

/** Reads a whole stream into one buffer, refusing payloads larger than `maxBytes`. */
export function readAll(
  stream: AsyncIterable<Buffer | string>,
  maxBytes: number = defaultMaxInboundBytes,
): Promise<Buffer> {
  return BoundedUtf8StreamReader.readBuffer(stream, maxBytes);
}

/**
 * One HTTP/2 connection to a peer, opened on first use and opened again after it
 * closes. A `http:` address uses HTTP/2 with prior knowledge, as `Bifrost.Server`
 * does, and a `https:` address uses TLS.
 */
export class Http2Peer {
  /** The address of the peer. */
  readonly origin: URL;

  /** The TLS settings of a `https:` address. */
  private readonly tls: SecureClientSessionOptions | undefined;

  /** The open connection, when there is one. */
  private session: ClientHttp2Session | undefined;

  /** Detaches listeners attached to the current session. */
  private sessionAbort: AbortController | undefined;

  /** The requests that have no answer yet. An idle connection does not keep the process alive. */
  private pending = 0;

  /** Creates the peer for one address. */
  constructor(origin: URL, tls?: SecureClientSessionOptions) {
    this.origin = origin;
    this.tls = tls;
  }

  /** Sends one request and reads the whole answer. */
  request(
    method: string,
    pathAndQuery: string,
    body: Uint8Array | undefined,
    headers: Readonly<Record<string, string>>,
    signal?: AbortSignal,
  ): Promise<TransportReply> {
    signal?.throwIfAborted();
    const session = this.open();
    const outgoing: OutgoingHttpHeaders = {
      ...headers,
      [constants.HTTP2_HEADER_METHOD]: method,
      [constants.HTTP2_HEADER_PATH]: pathAndQuery,
    };
    if (body !== undefined) {
      outgoing[constants.HTTP2_HEADER_CONTENT_TYPE] = "application/json";
    }
    const stream = session.request(outgoing, { endStream: body === undefined, signal });
    this.pending += 1;
    session.ref();
    const settled = BoundedUtf8StreamReader.readClientReply(stream, this.origin.origin, body);
    return settled.finally(() => {
      this.pending -= 1;
      if (this.pending === 0) {
        if (!session.destroyed) {
          session.unref();
        }
        if (this.session !== undefined && this.session !== session && !this.session.destroyed) {
          this.session.unref();
        }
      }
    });
  }

  /** Closes the connection. A later request opens a new one. */
  close(): void {
    this.sessionAbort?.abort();
    this.sessionAbort = undefined;
    this.session?.close();
    this.session = undefined;
  }

  /** Gives the open connection, or opens one. */
  private open(): ClientHttp2Session {
    const current = this.session;
    if (current !== undefined && !current.closed && !current.destroyed) {
      return current;
    }
    this.sessionAbort?.abort();
    const session = this.tls === undefined ? connect(this.origin) : connect(this.origin, this.tls);
    const controller = new AbortController();
    const clearCurrent = (): void => {
      controller.abort();
      if (this.session === session) {
        this.session = undefined;
      }
    };
    bindSessionListener(session, "error", clearCurrent, controller.signal);
    bindSessionListener(session, "close", clearCurrent, controller.signal);
    bindSessionListener(session, "goaway", clearCurrent, controller.signal);
    session.unref();
    this.session = session;
    this.sessionAbort = controller;
    return session;
  }
}

/** Joins a base address, an API prefix and a route into one path. */
export function routePath(base: URL, prefix: string, route: string): string {
  const basePath = base.pathname.replace(/\/+$/, "");
  const trimmed = prefix.replace(/^\/+|\/+$/g, "");
  return trimmed === "" ? `${basePath}/${route}` : `${basePath}/${trimmed}/${route}`;
}
