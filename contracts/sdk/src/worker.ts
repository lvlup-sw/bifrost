import { createHash } from "node:crypto";
import {
  constants,
  createSecureServer,
  createServer,
  type Http2SecureServer,
  type Http2Server,
  type Http2Session,
  type IncomingHttpHeaders,
  type SecureClientSessionOptions,
  type SecureServerOptions,
  type ServerHttp2Stream,
} from "node:http2";
import type { AddressInfo } from "node:net";
import { StringDecoder } from "node:string_decoder";
import {
  EffectAuthorizeResponseV1Schema,
  EffectObserveResponseV1Schema,
  HandlerJobContractV1Schema,
  StepExecuteRequestV1Schema,
  StepSessionContinueV1Schema,
  type EffectAuthorizeRequestV1,
  type EffectObserveRequestV1,
  type HandlerDiscoveryManifestV1,
  type HandlerJobContractV1,
  type MemoWriteRequestV1,
  type StepCompletedFrameV1,
  type StepExecuteRequestV1,
  type StepStreamFrameV1,
} from "@lvlup-sw/bifrost-contracts/platform";
import {
  bindSessionListener,
  checkTransportKeys,
  defaultMaxInboundBytes,
  headerText,
  Http2Peer,
  readAll,
  RequestBodyTooLargeError,
  routePath,
  signedHeaders,
  verifyTransport,
  type TransportKeys,
} from "./transport.js";

/** The capability of a worker that keeps one step stream open for several attempts. */
export const reusableSessionCapability = "reusable-step-session.v1";

/** The capability of a worker that states job contracts and needs no service document. */
export const portableJobsCapability = "portable-jobs.v1";

/** The handler protocol version that this worker speaks. */
const protocolVersion = "1.0";

/** The prefix of the handler routes. */
const handlerPrefix = "/bifrost/v1";

/** The `Bifrost.Server` callback answers that mean the lease of the attempt is no longer valid. */
const leaseLostStatuses = new Set([401, 403, 409]);

/**
 * The server refused a callback of the attempt (HTTP 401, 403 or 409): the lease is
 * stale, expired or of another owner. The attempt fails and is not retried.
 */
export class LeaseLostError extends Error {
  /** The HTTP status of the refusal. */
  readonly status: number;

  /** Creates the error for one refused callback. */
  constructor(status: number, message: string) {
    super(message);
    this.name = "LeaseLostError";
    this.status = status;
  }
}

/** The server holds the effect in review. The attempt fails and is not retried. */
export class EffectQuarantinedError extends Error {
  /** Creates the error for one effect. */
  constructor(message: string) {
    super(message);
    this.name = "EffectQuarantinedError";
  }
}

/** The deadline of the attempt passed. The signal of the attempt carries this reason. */
export class DeadlineExceededError extends Error {
  /** The deadline that passed. */
  readonly deadline: Date;

  /** Creates the error for one deadline. */
  constructor(deadline: Date) {
    super(`The attempt passed its deadline ${deadline.toISOString()}.`);
    this.name = "DeadlineExceededError";
    this.deadline = deadline;
  }
}

/** The server cancelled the attempt: it reset the stream. The signal of the attempt carries this reason. */
export class AttemptCancelledError extends Error {
  /** Creates the error. */
  constructor() {
    super("The server cancelled the attempt.");
    this.name = "AttemptCancelledError";
  }
}

/**
 * The attempt has ended. A session stream carries the attempts of many steps, one after the
 * other, and a frame carries no attempt identity. So a context that a handler kept sends no
 * frame and makes no callback after its attempt ended: a heartbeat could otherwise reach the
 * server as a frame of the next step on the same stream.
 */
export class AttemptEndedError extends Error {
  /** Creates the error for one job. */
  constructor(jobName: string) {
    super(
      `The attempt of job '${jobName}' has ended. Its context sends no more frames, because its stream may now carry another step.`,
    );
    this.name = "AttemptEndedError";
  }
}

/** A request of a handler to give back its lease until a later time, without a failure. */
class YieldRequest extends Error {
  /** When the server can grant the step again. */
  readonly recheckAt: Date;

  /** The reason, for diagnostics. */
  readonly reason: string | undefined;

  /** Creates the request. */
  constructor(recheckAt: Date, reason: string | undefined) {
    super("The handler yielded its lease.");
    this.name = "YieldRequest";
    this.recheckAt = recheckAt;
    this.reason = reason;
  }
}

/** Options of one memoized sub-step. */
export interface MemoOptions {
  /** The portable schema id of the value. A replay with another schema id fails. */
  readonly schemaId?: string;
}

/** What a handler can use during one attempt. */
export interface AttemptContext {
  /** The tenant of the attempt. */
  readonly tenant: string;

  /** The invocation of the attempt. */
  readonly invocationId: string;

  /** The work item of the attempt. */
  readonly workId: string;

  /** The effect scope of the visit. Memos and effects are keyed inside it. */
  readonly effectScope: string;

  /** The fenced generation of the run. */
  readonly generation: number;

  /** The attempt number, from 1. */
  readonly attempt: number;

  /** The job name. */
  readonly jobName: string;

  /** The job version. */
  readonly jobVersion: number;

  /** The idempotency key of the operation. */
  readonly operationKey: string;

  /** The deadline of the attempt. */
  readonly deadline: Date;

  /**
   * Aborts when the server cancels the attempt (`AttemptCancelledError`) or when the
   * deadline passes (`DeadlineExceededError`). A handler passes it to its own I/O.
   */
  readonly signal: AbortSignal;

  /**
   * Runs `compute` once for each `stepKey` of the visit. The first value is written to
   * the server under the lease of the attempt, and a later attempt replays it from its
   * memo snapshot without a call to `compute`.
   */
  memo<T>(
    stepKey: string,
    compute: (signal: AbortSignal) => T | Promise<T>,
    options?: MemoOptions,
  ): Promise<T>;

  /**
   * Runs an external effect with a permit. The server grants the permit, replays an
   * observed result, or holds the effect in review. `perform` runs only with a granted
   * permit, and its result is recorded. A failure of `perform` records an uncertain
   * observation, so the server never runs the effect again blindly.
   */
  effect<T>(
    effectKey: string,
    resource: string,
    payload: unknown,
    perform: (signal: AbortSignal) => T | Promise<T>,
  ): Promise<T>;

  /**
   * Sends a heartbeat frame on the stream of the attempt. After the attempt ended it throws
   * `AttemptEndedError` and sends nothing, as `memo` and `effect` do.
   */
  heartbeat(detail?: string): void;

  /** Gives back the lease until `recheckAt`, without a failure and without a retry. */
  yieldUntil(recheckAt: Date, reason?: string): never;
}

/** One job that the worker serves. */
export interface WorkerJob {
  /** The job contract: key, version and the request and result schemas with their digests. */
  readonly contract: HandlerJobContractV1;

  /** Runs one attempt. The result must be a JSON value. */
  run(input: unknown, context: AttemptContext): unknown;
}

/** Options of a worker. */
export interface WorkerOptions {
  /** The deployment name that discovery advertises. */
  readonly deploymentName: string;

  /** The jobs. A job key appears once. */
  readonly jobs: readonly WorkerJob[];

  /** The address of `Bifrost.Server`, for memo and effect callbacks. */
  readonly serverUrl?: string | URL;

  /** The API prefix of the server. The default is `bifrost/v1`. */
  readonly serverApiPrefix?: string;

  /** TLS settings of the callbacks to a `https:` server, for example a client certificate. */
  readonly serverTls?: SecureClientSessionOptions;

  /** TLS settings of the worker. With them the worker serves HTTP/2 over TLS, for example with mutual TLS. */
  readonly tls?: SecureServerOptions;

  /**
   * HMAC keys. With them each inbound request must be signed, each callback is signed,
   * and the worker serves no step session, because HMAC signs whole bodies.
   */
  readonly transport?: TransportKeys;

  /** The heartbeat interval of a running attempt, in milliseconds. The default is 5000. 0 sends none. */
  readonly heartbeatIntervalMs?: number;

  /** False to serve no step session. The default is true. */
  readonly sessions?: boolean;

  /** The largest inbound request body or session command line in bytes. The default is 16 MiB. */
  readonly maxInboundBytes?: number;
}

/** Counts of what the worker served. */
export interface WorkerCounters {
  /** `steps:execute` streams, one for each attempt. */
  readonly executeStreams: number;

  /** `steps:session` streams. */
  readonly sessionStreams: number;

  /** Attempts that ran on a session stream. */
  readonly sessionAttempts: number;

  /** Attempts that the server cancelled. */
  readonly cancelledAttempts: number;

  /** Attempts that passed their deadline. */
  readonly expiredAttempts: number;
}

/** A frame writer of one stream. It writes nothing after the stream closes. */
interface FrameSink {
  write(frame: StepStreamFrameV1, preSerializedLine?: string): void;
}

/** The frame writer of one attempt. It refuses each frame after `end`. */
interface AttemptSink extends FrameSink {
  /** True after `end`. */
  readonly ended: boolean;
  /** Ends the attempt. Later writes throw `AttemptEndedError` and write nothing. */
  end(): void;
}

/** The mutable counters behind `WorkerCounters`. */
interface Tally {
  executeStreams: number;
  sessionStreams: number;
  sessionAttempts: number;
  cancelledAttempts: number;
  expiredAttempts: number;
}

/** The server side of a callback, when the worker has a server address. */
interface Callbacks {
  readonly peer: Http2Peer;
  readonly base: URL;
  readonly prefix: string;
  readonly transport: TransportKeys | undefined;
}

/** The parsed next command of a session: a new attempt, a refusal, or the end of the session. */
type SessionCommand =
  | { readonly kind: "execute"; readonly request: StepExecuteRequestV1 }
  | { readonly kind: "refused"; readonly code: string; readonly message: string }
  | { readonly kind: "end" };

/** Fails the build when a closed set gains a member that a switch does not handle. */
function unreachable(value: never): never {
  throw new TypeError(`Unhandled closed value ${JSON.stringify(value)}.`);
}

/** The longest delay of one timer, in milliseconds. */
const longestTimer = 2_147_483_647;

/**
 * Calls `expire` at `deadline`. A deadline further away than one timer can wait
 * takes several timers.
 */
function deadlineAlarm(deadline: Date, expire: () => void): { stop(): void } {
  let timer: NodeJS.Timeout | undefined;
  const check = (): void => {
    const remaining = deadline.getTime() - Date.now();
    timer = remaining <= 0 ? undefined : setTimeout(check, Math.min(remaining, longestTimer));
    if (timer === undefined) {
      expire();
    }
  };
  check();
  return {
    stop() {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    },
  };
}

/** The key `name@version` of a job. */
function jobKey(name: string, version: number): string {
  return `${name}@${version}`;
}

/** The `sha256:` digest of the JSON text of a value, as the C# SDK writes it. */
function prefixedDigest(value: unknown): string {
  return (
    "sha256:" +
    createHash("sha256")
      .update(JSON.stringify(value ?? null), "utf8")
      .digest("hex")
  );
}

/** Parses a JSON text, or gives `undefined` for a text that is not JSON. */
function parseJson(text: string): { readonly value: unknown } | undefined {
  try {
    return { value: JSON.parse(text) as unknown };
  } catch {
    return undefined;
  }
}

/** Reads the lines of a request stream, one at a time, preserving split UTF-8 characters and enforcing `maxBytes`. */
async function* lines(stream: ServerHttp2Stream, maxBytes: number): AsyncGenerator<string> {
  const decoder = new StringDecoder("utf8");
  let pending = "";
  let pendingBytes = 0;
  const source =
    typeof stream.iterator === "function"
      ? (stream.iterator({ destroyOnReturn: false }) as AsyncIterable<Buffer | string>)
      : stream;
  for await (const chunk of source) {
    const buf = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk;
    let offset = 0;
    let nl = buf.indexOf(0x0a, offset);
    while (nl >= 0) {
      const sliceLen = nl - offset;
      if (pendingBytes + sliceLen > maxBytes) {
        throw new RequestBodyTooLargeError(maxBytes);
      }
      const rawLine = pending + decoder.write(buf.subarray(offset, nl)) + decoder.end();
      pending = "";
      pendingBytes = 0;
      offset = nl + 1;
      const line = rawLine.replace(/^﻿/, "").trim();
      if (line.length > 0) {
        yield line;
      }
      nl = buf.indexOf(0x0a, offset);
    }
    if (offset < buf.length) {
      const tailSlice = buf.subarray(offset);
      pendingBytes += tailSlice.byteLength;
      if (pendingBytes > maxBytes) {
        throw new RequestBodyTooLargeError(maxBytes);
      }
      pending += decoder.write(tailSlice);
    }
  }
  const rest = decoder.end();
  if (rest.length > 0) {
    pending += rest;
  }
  if (Buffer.byteLength(pending, "utf8") > maxBytes) {
    throw new RequestBodyTooLargeError(maxBytes);
  }
  const tail = pending.replace(/^﻿/, "").trim();
  if (tail.length > 0) {
    yield tail;
  }
}

/**
 * Single owner of server-side HTTP/2 response lifecycles (DR-28, BFT004).
 * Drains refused inbound streams, serializes JSON before committing headers, and resets
 * post-header errors via `NGHTTP2_INTERNAL_ERROR`.
 */
class Http2Responder {
  /** True when a server HTTP/2 stream can still send response headers. */
  static canRespond(stream: ServerHttp2Stream): boolean {
    return !stream.destroyed && !stream.closed && !stream.headersSent;
  }

  /** Ends a server HTTP/2 stream when it is still writable. */
  static safeEnd(stream: ServerHttp2Stream, payload?: string): void {
    if (!stream.destroyed && !stream.closed && !stream.writableEnded) {
      if (payload === undefined) {
        stream.end();
      } else {
        stream.end(payload);
      }
    }
  }

  /** Answers a request with a status and no body, draining any unread inbound data. */
  static answer(stream: ServerHttp2Stream, status: number): void {
    if (Http2Responder.canRespond(stream)) {
      stream.respond({ [constants.HTTP2_HEADER_STATUS]: status }, { endStream: true });
      stream.resume();
    }
  }

  /** Serializes a JSON payload before committing 200 headers. */
  static respondJson(stream: ServerHttp2Stream, value: unknown): void {
    if (!Http2Responder.canRespond(stream)) {
      return;
    }
    const payload = JSON.stringify(value);
    stream.respond({
      [constants.HTTP2_HEADER_STATUS]: 200,
      [constants.HTTP2_HEADER_CONTENT_TYPE]: "application/json; charset=utf-8",
    });
    Http2Responder.safeEnd(stream, payload);
  }

  /** Commits 200 NDJSON response headers when the stream is still open. */
  static startNdjson(stream: ServerHttp2Stream): boolean {
    if (!Http2Responder.canRespond(stream)) {
      return false;
    }
    stream.respond({
      [constants.HTTP2_HEADER_STATUS]: 200,
      [constants.HTTP2_HEADER_CONTENT_TYPE]: "application/x-ndjson",
    });
    return true;
  }

  /** Handles an uncaught stream error safely whether headers were sent or not. */
  static failStream(stream: ServerHttp2Stream, error: unknown): void {
    if (stream.headersSent) {
      if (!stream.destroyed && !stream.closed) {
        stream.close(constants.NGHTTP2_INTERNAL_ERROR);
      }
      return;
    }
    if (error instanceof RequestBodyTooLargeError) {
      Http2Responder.answer(stream, 413);
      return;
    }
    Http2Responder.answer(stream, 500);
  }
}

/**
 * Enforces pre- and post-`await` cancellation and lease fencing around user job execution (DR-28, BFT002).
 */
class AttemptController {
  readonly #controller: AbortController;
  readonly #stopped: Promise<never>;

  constructor(controller: AbortController) {
    this.#controller = controller;
    this.#stopped = new Promise<never>((_, reject) => {
      controller.signal.addEventListener("abort", () => reject(controller.signal.reason as Error), {
        once: true,
      });
      if (controller.signal.aborted) {
        reject(controller.signal.reason as Error);
      }
    });
    this.#stopped.catch(() => undefined);
  }

  /** Executes an operation fenced before and after `await` against the attempt abort signal. */
  async runFenced<T>(operation: (signal: AbortSignal) => Promise<T> | T): Promise<T> {
    this.#controller.signal.throwIfAborted();
    const value = await Promise.race([
      Promise.resolve().then(() => {
        this.#controller.signal.throwIfAborted();
        return operation(this.#controller.signal);
      }),
      this.#stopped,
    ]);
    this.#controller.signal.throwIfAborted();
    return value;
  }
}

/** True when a server HTTP/2 stream can still send response headers. */
function canRespond(stream: ServerHttp2Stream): boolean {
  return Http2Responder.canRespond(stream);
}

/** Ends a server HTTP/2 stream when it is still writable. */
function safeEnd(stream: ServerHttp2Stream, payload?: string): void {
  Http2Responder.safeEnd(stream, payload);
}

/** Answers a request with a status and no body. */
function answer(stream: ServerHttp2Stream, status: number): void {
  Http2Responder.answer(stream, status);
}

/** Gives a frame writer for one NDJSON stream. */
function frameSink(stream: ServerHttp2Stream): FrameSink {
  return {
    write(frame, preSerializedLine) {
      if (!stream.destroyed && !stream.closed && !stream.writableEnded) {
        stream.write(preSerializedLine ?? JSON.stringify(frame) + "\n");
      }
    },
  };
}

/** Gives the frame writer of one attempt on the writer of its stream. */
function attemptSink(stream: FrameSink, jobName: string): AttemptSink {
  let ended = false;
  return {
    get ended() {
      return ended;
    },
    end() {
      ended = true;
    },
    write(frame) {
      if (ended) {
        throw new AttemptEndedError(jobName);
      }
      stream.write(frame);
    },
  };
}

/** Throws the lease error for a refused callback, and an error for any other failure. */
function checkCallback(status: number, what: string): void {
  if (leaseLostStatuses.has(status)) {
    throw new LeaseLostError(status, `The server refused ${what} with HTTP ${status}.`);
  }
  if (status < 200 || status > 299) {
    throw new Error(`The server failed ${what} with HTTP ${status}.`);
  }
}

/** The context of one attempt. */
class Attempt implements AttemptContext {
  readonly tenant: string;
  readonly invocationId: string;
  readonly workId: string;
  readonly effectScope: string;
  readonly generation: number;
  readonly attempt: number;
  readonly jobName: string;
  readonly jobVersion: number;
  readonly operationKey: string;
  readonly deadline: Date;
  readonly signal: AbortSignal;

  /** The lease token that each callback presents. */
  private readonly leaseToken: string;

  /** The memo values of the visit: the snapshot, then each value that this attempt wrote. */
  private readonly memos = new Map<
    string,
    { readonly value: unknown; readonly schemaId: string | undefined }
  >();

  /** In-flight memo computations keyed by `stepKey`, so concurrent calls share one execution. */
  private readonly inflightMemos = new Map<
    string,
    Promise<{ readonly value: unknown; readonly schemaId: string | undefined }>
  >();

  /** The server callbacks, when the worker has a server address. */
  private readonly callbacks: Callbacks | undefined;

  /** The frame writer of the attempt, which refuses frames after the attempt ended. */
  private readonly sink: AttemptSink;

  /** Creates the context of one request. */
  constructor(
    request: StepExecuteRequestV1,
    deadline: Date,
    signal: AbortSignal,
    callbacks: Callbacks | undefined,
    sink: AttemptSink,
  ) {
    this.tenant = request.tenant;
    this.invocationId = request.invocationId;
    this.workId = request.workId;
    this.effectScope = request.effectScope;
    this.generation = request.generation;
    this.attempt = request.attempt;
    this.jobName = request.jobName;
    this.jobVersion = request.jobVersion;
    this.operationKey = request.operationKey;
    this.deadline = deadline;
    this.signal = signal;
    this.leaseToken = request.leaseToken;
    this.callbacks = callbacks;
    this.sink = sink;
    for (const entry of request.memoSnapshot ?? []) {
      if (entry.metered === true) {
        throw new TypeError(
          `The memo '${entry.stepKey}' belongs to a metered operation, which this worker does not serve.`,
        );
      }
      this.memos.set(entry.stepKey, { value: entry.value, schemaId: entry.schemaId });
    }
  }

  async memo<T>(
    stepKey: string,
    compute: (signal: AbortSignal) => T | Promise<T>,
    options?: MemoOptions,
  ): Promise<T> {
    this.throwIfEnded();
    this.signal.throwIfAborted();
    if (stepKey.trim().length === 0) {
      throw new TypeError("A memo needs a step key.");
    }
    const existing = this.memos.get(stepKey);
    if (existing !== undefined) {
      this.checkSchema(stepKey, existing.schemaId, options?.schemaId);
      return existing.value as T;
    }
    let pending = this.inflightMemos.get(stepKey);
    if (pending === undefined) {
      const callbacks = this.requireCallbacks("a memo");
      const run: Promise<{ readonly value: unknown; readonly schemaId: string | undefined }> =
        Promise.resolve()
          .then(() => this.computeMemo(callbacks, stepKey, compute, options?.schemaId))
          .finally(() => {
            if (this.inflightMemos.get(stepKey) === run) {
              this.inflightMemos.delete(stepKey);
            }
          });
      this.inflightMemos.set(stepKey, run);
      pending = run;
    }
    const entry = await pending;
    this.throwIfEnded();
    this.signal.throwIfAborted();
    this.checkSchema(stepKey, entry.schemaId, options?.schemaId);
    return entry.value as T;
  }

  /** Computes and stores one memo value on the server under the attempt lease. */
  private async computeMemo<T>(
    callbacks: Callbacks,
    stepKey: string,
    compute: (signal: AbortSignal) => T | Promise<T>,
    schemaId: string | undefined,
  ): Promise<{ readonly value: unknown; readonly schemaId: string | undefined }> {
    this.throwIfEnded();
    this.signal.throwIfAborted();
    const computed = await compute(this.signal);
    if (computed === undefined) {
      throw new TypeError(`The memo '${stepKey}' computed undefined, which is not a JSON value.`);
    }
    this.throwIfEnded();
    this.signal.throwIfAborted();
    const body: MemoWriteRequestV1 = {
      tenant: this.tenant,
      effectScope: this.effectScope,
      leaseToken: this.leaseToken,
      stepKey,
      value: computed,
      ...(schemaId === undefined ? {} : { schemaId }),
    };
    const reply = await this.post(callbacks, "memos:write", body, `the memo '${stepKey}'`);
    const stored =
      typeof reply === "object" && reply !== null && "value" in reply ? reply.value : computed;
    const storedSchema =
      typeof reply === "object" &&
      reply !== null &&
      "schemaId" in reply &&
      typeof reply.schemaId === "string"
        ? reply.schemaId
        : schemaId;
    const entry = { value: stored, schemaId: storedSchema };
    this.memos.set(stepKey, entry);
    this.throwIfEnded();
    this.signal.throwIfAborted();
    return entry;
  }

  async effect<T>(
    effectKey: string,
    resource: string,
    payload: unknown,
    perform: (signal: AbortSignal) => T | Promise<T>,
  ): Promise<T> {
    this.throwIfEnded();
    this.signal.throwIfAborted();
    const callbacks = this.requireCallbacks("an effect");
    const authorize: EffectAuthorizeRequestV1 = {
      ...this.fence(),
      effectKey,
      resource,
      payloadDigest: prefixedDigest(payload),
    };
    const permit = EffectAuthorizeResponseV1Schema.parse(
      await this.post(callbacks, "effects:authorize", authorize, `the permit of '${effectKey}'`),
    );
    switch (permit.disposition) {
      case "already_observed":
        return permit.recordedObservation as T;
      case "quarantined_review_required":
        throw new EffectQuarantinedError(
          `The effect '${effectKey}' (permit '${permit.permitId}') is held in review.`,
        );
      case "granted":
        break;
      default:
        return unreachable(permit.disposition);
    }
    this.throwIfEnded();
    this.signal.throwIfAborted();
    let result: T;
    try {
      result = await perform(this.signal);
    } catch (error) {
      await this.observeUncertain(callbacks, permit.permitId, effectKey, error);
      throw error;
    }
    const observe: EffectObserveRequestV1 = {
      ...this.fence(),
      permitId: permit.permitId,
      effectKey,
      outcome: "applied",
      observation: result,
    };
    EffectObserveResponseV1Schema.parse(
      await this.post(callbacks, "effects:observe", observe, `the observation of '${effectKey}'`),
    );
    this.throwIfEnded();
    this.signal.throwIfAborted();
    return result;
  }

  heartbeat(detail?: string): void {
    this.sink.write({
      kind: "heartbeat",
      observedAtUtc: new Date().toISOString(),
      ...(detail === undefined ? {} : { progressDetail: detail }),
    });
  }

  yieldUntil(recheckAt: Date, reason?: string): never {
    throw new YieldRequest(recheckAt, reason);
  }

  /** Throws `AttemptEndedError` when the attempt has ended. */
  private throwIfEnded(): void {
    if (this.sink.ended) {
      throw new AttemptEndedError(this.jobName);
    }
  }

  /** The members that fence each effect callback to this attempt. */
  private fence(): {
    protocolVersion: "1.0";
    tenant: string;
    invocationId: string;
    workId: string;
    effectScope: string;
    leaseToken: string;
  } {
    return {
      protocolVersion,
      tenant: this.tenant,
      invocationId: this.invocationId,
      workId: this.workId,
      effectScope: this.effectScope,
      leaseToken: this.leaseToken,
    };
  }

  /** Records that an effect may or may not have happened. A failure of this call is ignored. */
  private async observeUncertain(
    callbacks: Callbacks,
    permitId: string,
    effectKey: string,
    error: unknown,
  ): Promise<void> {
    if (error instanceof LeaseLostError || error instanceof AttemptEndedError) {
      return;
    }
    const observe: EffectObserveRequestV1 = {
      ...this.fence(),
      permitId,
      effectKey,
      outcome: "uncertain",
      reason: error instanceof Error ? error.message : String(error),
    };
    try {
      await this.post(
        callbacks,
        "effects:observe",
        observe,
        `the observation of '${effectKey}'`,
        AbortSignal.timeout(5000),
      );
    } catch {
      return;
    }
  }

  /** Refuses a memo whose stored schema id differs from the expected one. */
  private checkSchema(
    stepKey: string,
    stored: string | undefined,
    expected: string | undefined,
  ): void {
    if (stored !== undefined && expected !== undefined && stored !== expected) {
      throw new TypeError(
        `The memo '${stepKey}' was recorded with schema '${stored}', not '${expected}'.`,
      );
    }
  }

  /** Gives the callbacks, or refuses an operation that needs a server. */
  private requireCallbacks(what: string): Callbacks {
    if (this.callbacks === undefined) {
      throw new TypeError(`${what} needs the serverUrl of the worker.`);
    }
    return this.callbacks;
  }

  /** Posts one callback and gives its JSON answer. */
  private async post(
    callbacks: Callbacks,
    route: string,
    body: unknown,
    what: string,
    signalOverride: boolean | AbortSignal = true,
  ): Promise<unknown> {
    const path = routePath(callbacks.base, callbacks.prefix, route);
    const bytes = Buffer.from(JSON.stringify(body), "utf8");
    const headers =
      callbacks.transport === undefined
        ? {}
        : signedHeaders(callbacks.transport, "POST", path, bytes);
    const effectiveSignal =
      typeof signalOverride === "boolean"
        ? signalOverride
          ? this.signal
          : undefined
        : signalOverride;
    const reply = await callbacks.peer.request("POST", path, bytes, headers, effectiveSignal);
    checkCallback(reply.status, what);
    if (reply.body.length === 0) {
      return undefined;
    }
    const parsed = parseJson(reply.body.toString("utf8"));
    if (parsed === undefined) {
      throw new TypeError(`The server answered ${what} with a body that is not JSON.`);
    }
    return parsed.value;
  }
}

/**
 * An HTTP/2 worker that serves jobs over the `bifrost.handler.v1` protocol: discovery,
 * `steps:execute`, reusable `steps:session` streams, memos and effects. It states a
 * job contract for each job, so it registers with no service document. It does not
 * serve binding evaluation or metered execution.
 */
export class BifrostWorker {
  /** The jobs by key. */
  private readonly jobs: ReadonlyMap<string, WorkerJob>;

  /** The options. */
  private readonly options: WorkerOptions;

  /** The server callbacks, when the worker has a server address. */
  private readonly callbacks: Callbacks | undefined;

  /** The counters. */
  private readonly tally: Tally = {
    executeStreams: 0,
    sessionStreams: 0,
    sessionAttempts: 0,
    cancelledAttempts: 0,
    expiredAttempts: 0,
  };

  /** The open connections, closed with the worker. */
  private readonly connections = new Set<Http2Session>();

  /** The largest inbound request body or session command line in bytes. */
  private readonly maxInboundBytes: number;

  /** The HTTP/2 server. */
  private readonly server: Http2Server | Http2SecureServer;

  /** Creates the worker. Call `listen` to serve. */
  constructor(options: WorkerOptions) {
    if (options.deploymentName.trim().length === 0) {
      throw new TypeError("A worker needs a deployment name.");
    }
    if (options.transport !== undefined) {
      checkTransportKeys(options.transport);
    }
    const maxInboundBytes = options.maxInboundBytes ?? defaultMaxInboundBytes;
    if (!Number.isSafeInteger(maxInboundBytes) || maxInboundBytes <= 0) {
      throw new RangeError("maxInboundBytes must be a positive safe integer.");
    }
    this.maxInboundBytes = maxInboundBytes;
    const jobs = new Map<string, WorkerJob>();
    for (const job of options.jobs) {
      const contract = HandlerJobContractV1Schema.parse(job.contract);
      const key = jobKey(contract.jobName, contract.jobVersion);
      if (jobs.has(key)) {
        throw new TypeError(`The job ${key} is declared twice.`);
      }
      jobs.set(key, { contract, run: job.run.bind(job) });
    }
    this.jobs = jobs;
    this.options = options;
    if (options.serverUrl !== undefined) {
      const base = new URL(options.serverUrl);
      this.callbacks = {
        peer: new Http2Peer(base, options.serverTls),
        base,
        prefix: options.serverApiPrefix ?? "bifrost/v1",
        transport: options.transport,
      };
    }
    this.server = options.tls === undefined ? createServer() : createSecureServer(options.tls);
    this.server.on("session", (session: Http2Session) => {
      this.connections.add(session);
      bindSessionListener(session, "close", () => this.connections.delete(session));
    });
    this.server.on("stream", (stream, headers) => {
      stream.on("error", () => undefined);
      void this.serve(stream, headers).catch((error: unknown) => {
        Http2Responder.failStream(stream, error);
      });
    });
  }

  /** The counters of what the worker served. */
  get counters(): WorkerCounters {
    return { ...this.tally };
  }

  /** The discovery manifest. */
  get manifest(): HandlerDiscoveryManifestV1 {
    const contracts = [...this.jobs.values()].map((job) => job.contract);
    const keys = contracts
      .slice()
      .sort((left, right) =>
        left.jobName < right.jobName
          ? -1
          : left.jobName > right.jobName
            ? 1
            : left.jobVersion - right.jobVersion,
      )
      .map((contract) => jobKey(contract.jobName, contract.jobVersion));
    return {
      protocolVersion,
      supportedProtocolVersions: [protocolVersion],
      deploymentName: this.options.deploymentName,
      serviceDefinitionsJson: [],
      jobs: keys,
      bindings: [],
      upcasters: [],
      capabilities: this.servesSessions()
        ? [reusableSessionCapability, portableJobsCapability]
        : [portableJobsCapability],
      jobContracts: contracts,
    };
  }

  /** Starts to listen, by default on 127.0.0.1 with a free port, and gives the base address. */
  listen(port = 0, host = "127.0.0.1"): Promise<URL> {
    return new Promise((resolve, reject) => {
      this.server.once("error", reject);
      this.server.listen(port, host, () => {
        this.server.off("error", reject);
        const address = this.server.address() as AddressInfo;
        const scheme = this.options.tls === undefined ? "http" : "https";
        const name = address.family === "IPv6" ? `[${address.address}]` : address.address;
        resolve(new URL(`${scheme}://${name}:${address.port}/`));
      });
    });
  }

  /** Stops the worker. Open streams are reset, so their attempts are cancelled. */
  close(): Promise<void> {
    this.callbacks?.peer.close();
    return new Promise((resolve) => {
      this.server.close(() => resolve());
      for (const session of this.connections) {
        session.destroy();
      }
    });
  }

  /** True when the worker serves step sessions. HMAC signs whole bodies, so it excludes sessions. */
  private servesSessions(): boolean {
    return (this.options.sessions ?? true) && this.options.transport === undefined;
  }

  /** Serves one request stream. */
  private async serve(stream: ServerHttp2Stream, headers: IncomingHttpHeaders): Promise<void> {
    const method = headerText(headers, constants.HTTP2_HEADER_METHOD) ?? "";
    const path = headerText(headers, constants.HTTP2_HEADER_PATH) ?? "/";
    const route = path.split("?")[0] ?? path;
    if (method === "GET" && route === `${handlerPrefix}/discovery`) {
      const body = await readAll(stream, this.maxInboundBytes);
      if (!this.verified(headers, method, path, body)) {
        answer(stream, 401);
        return;
      }
      Http2Responder.respondJson(stream, this.manifest);
      return;
    }
    if (method === "POST" && route === `${handlerPrefix}/steps:execute`) {
      await this.execute(stream, headers, path);
      return;
    }
    if (method === "POST" && route === `${handlerPrefix}/steps:session`) {
      await this.session(stream);
      return;
    }
    if (method === "POST" && route === `${handlerPrefix}/steps:executeMetered`) {
      answer(stream, 403);
      return;
    }
    answer(stream, 404);
  }

  /** True when the request is signed, or when the worker has no HMAC keys. */
  private verified(
    headers: IncomingHttpHeaders,
    method: string,
    path: string,
    body: Uint8Array,
  ): boolean {
    const keys = this.options.transport;
    return keys === undefined || verifyTransport(keys, headers, method, path, body);
  }

  /** Serves `steps:execute`: one attempt on one stream. */
  private async execute(
    stream: ServerHttp2Stream,
    headers: IncomingHttpHeaders,
    path: string,
  ): Promise<void> {
    this.tally.executeStreams += 1;
    const body = await readAll(stream, this.maxInboundBytes);
    if (!this.verified(headers, "POST", path, body)) {
      answer(stream, 401);
      return;
    }
    const parsed = parseJson(body.toString("utf8").replace(/^﻿/, ""));
    const request =
      parsed === undefined ? undefined : StepExecuteRequestV1Schema.safeParse(parsed.value);
    if (request === undefined || !request.success) {
      answer(stream, 400);
      return;
    }
    const job = this.jobs.get(jobKey(request.data.jobName, request.data.jobVersion));
    if (job === undefined) {
      answer(stream, 404);
      return;
    }
    if (
      request.data.operationPolicy !== undefined ||
      request.data.operationActivationId !== undefined
    ) {
      answer(stream, 409);
      return;
    }
    const cancelled = this.streamSignal(stream);
    if (!Http2Responder.startNdjson(stream)) {
      this.tally.cancelledAttempts += 1;
      return;
    }
    const sink = frameSink(stream);
    const terminal = await this.attempt(request.data, job, sink, cancelled);
    if (terminal !== undefined) {
      safeEnd(stream);
    }
  }

  /**
   * Serves `steps:session`: the first line is an attempt, and each later line is the
   * next attempt on the same stream, for this run or another one. The session ends
   * when the server ends its side of the stream.
   */
  private async session(stream: ServerHttp2Stream): Promise<void> {
    if (!this.servesSessions()) {
      answer(stream, 400);
      return;
    }
    this.tally.sessionStreams += 1;
    const cancelled = this.streamSignal(stream);
    const commands = lines(stream, this.maxInboundBytes);
    try {
      let command = await this.nextCommand(commands, true);
      if (command.kind !== "execute") {
        answer(
          stream,
          command.kind === "refused" && command.code === "SessionCommandTooLarge" ? 413 : 400,
        );
        return;
      }
      let job = this.jobs.get(jobKey(command.request.jobName, command.request.jobVersion));
      if (job === undefined) {
        answer(stream, 404);
        return;
      }
      if (
        command.request.operationPolicy !== undefined ||
        command.request.operationActivationId !== undefined
      ) {
        answer(stream, 409);
        return;
      }
      if (!Http2Responder.startNdjson(stream)) {
        return;
      }
      const sink = frameSink(stream);
      for (;;) {
        this.tally.sessionAttempts += 1;
        const terminal = await this.attempt(command.request, job, sink, cancelled);
        if (terminal === undefined || cancelled.aborted) {
          return;
        }
        command = await this.nextCommand(commands, false);
        switch (command.kind) {
          case "end":
            safeEnd(stream);
            return;
          case "refused":
            sink.write({
              kind: "completed",
              outcome: "failed",
              failureCode: command.code,
              failureMessage: command.message,
              retryable: false,
            });
            safeEnd(stream);
            if (!stream.destroyed && !stream.closed) {
              stream.resume();
            }
            return;
          case "execute": {
            const next = this.jobs.get(jobKey(command.request.jobName, command.request.jobVersion));
            if (
              next === undefined ||
              command.request.operationPolicy !== undefined ||
              command.request.operationActivationId !== undefined
            ) {
              sink.write({
                kind: "completed",
                outcome: "failed",
                failureCode: "HandlerJobNotFound",
                failureMessage: `Job '${jobKey(command.request.jobName, command.request.jobVersion)}' is not available for sessions on this worker.`,
                retryable: false,
              });
              safeEnd(stream);
              if (!stream.destroyed && !stream.closed) {
                stream.resume();
              }
              return;
            }
            job = next;
            break;
          }
          default:
            unreachable(command);
        }
      }
    } finally {
      await commands.return(undefined);
    }
  }

  /**
   * Reads the next command of a session. A `continue` command needs a speculative
   * continuation, which this worker never returns, so it is refused.
   */
  private async nextCommand(
    commands: AsyncGenerator<string>,
    first: boolean,
  ): Promise<SessionCommand> {
    let next: IteratorResult<string>;
    try {
      next = await commands.next();
    } catch (error) {
      if (error instanceof RequestBodyTooLargeError) {
        return { kind: "refused", code: "SessionCommandTooLarge", message: error.message };
      }
      return { kind: "end" };
    }
    if (next.done === true) {
      return first
        ? { kind: "refused", code: "EmptySession", message: "The session has no command." }
        : { kind: "end" };
    }
    const parsed = parseJson(next.value);
    if (parsed === undefined) {
      return {
        kind: "refused",
        code: "InvalidSessionCommand",
        message: "A session command is not JSON.",
      };
    }
    if (StepSessionContinueV1Schema.safeParse(parsed.value).success) {
      return {
        kind: "refused",
        code: "InvalidSessionCommand",
        message: "A session continue command requires an active speculative continuation.",
      };
    }
    const request = StepExecuteRequestV1Schema.safeParse(parsed.value);
    return request.success
      ? { kind: "execute", request: request.data }
      : { kind: "refused", code: "InvalidSessionCommand", message: request.error.message };
  }

  /** Gives a signal that aborts when the server resets or closes the stream before the worker ends it. */
  private streamSignal(stream: ServerHttp2Stream): AbortSignal {
    const controller = new AbortController();
    const cancel = (): void => {
      if (!stream.writableEnded) {
        controller.abort(new AttemptCancelledError());
      }
    };
    stream.once("aborted", cancel);
    stream.once("close", cancel);
    return controller.signal;
  }

  /**
   * Runs one attempt and writes its terminal frame. It gives the frame, or `undefined`
   * when the server cancelled the attempt, in which case nothing is written.
   */
  private async attempt(
    request: StepExecuteRequestV1,
    job: WorkerJob,
    sink: FrameSink,
    cancelled: AbortSignal,
  ): Promise<StepStreamFrameV1 | undefined> {
    const parsedDeadline = Date.parse(request.deadlineUtc);
    const deadline = new Date(
      Number.isFinite(parsedDeadline) ? parsedDeadline : Date.now() + 300_000,
    );
    const controller = new AbortController();
    const onCancel = (): void => controller.abort(cancelled.reason);
    cancelled.addEventListener("abort", onCancel, { once: true });
    if (cancelled.aborted) {
      onCancel();
    }
    const deadlineTimer = deadlineAlarm(deadline, () =>
      controller.abort(new DeadlineExceededError(deadline)),
    );
    const own = attemptSink(sink, request.jobName);
    const interval = this.options.heartbeatIntervalMs ?? 5000;
    const heartbeat =
      interval > 0
        ? setInterval(
            () =>
              own.write({
                kind: "heartbeat",
                observedAtUtc: new Date().toISOString(),
                progressDetail: "alive",
              }),
            interval,
          )
        : undefined;
    let frame: StepStreamFrameV1;
    let preSerializedLine: string | undefined;
    try {
      const context = new Attempt(request, deadline, controller.signal, this.callbacks, own);
      const attemptController = new AttemptController(controller);
      const result = await attemptController.runFenced(() => job.run(request.input, context));
      if (result === undefined) {
        throw new TypeError(
          `Job '${jobKey(request.jobName, request.jobVersion)}' returned undefined, which is not a JSON value.`,
        );
      }
      const completed: StepCompletedFrameV1 = {
        kind: "completed",
        outcome: "succeeded",
        result,
        resultSchemaId: job.contract.resultSchemaId,
      };
      preSerializedLine = JSON.stringify(completed) + "\n";
      frame = completed;
    } catch (error) {
      preSerializedLine = undefined;
      const reason: unknown = controller.signal.aborted ? controller.signal.reason : undefined;
      if (cancelled.aborted || reason instanceof AttemptCancelledError) {
        this.tally.cancelledAttempts += 1;
        return undefined;
      }
      frame = this.failure(error, reason);
    } finally {
      own.end();
      deadlineTimer.stop();
      if (heartbeat !== undefined) {
        clearInterval(heartbeat);
      }
      cancelled.removeEventListener("abort", onCancel);
    }
    sink.write(frame, preSerializedLine);
    return frame;
  }

  /** Gives the frame of an attempt that threw. */
  private failure(error: unknown, reason: unknown): StepStreamFrameV1 {
    if (error instanceof YieldRequest) {
      return {
        kind: "yield",
        recheckAtUtc: error.recheckAt.toISOString(),
        ...(error.reason === undefined ? {} : { reason: error.reason }),
      };
    }
    if (reason instanceof DeadlineExceededError) {
      this.tally.expiredAttempts += 1;
      return {
        kind: "completed",
        outcome: "failed",
        failureCode: reason.name,
        failureMessage: reason.message,
        retryable: false,
      };
    }
    const failed = error instanceof Error ? error : new Error(String(error));
    return {
      kind: "completed",
      outcome: "failed",
      failureCode: failed.name,
      failureMessage: failed.message,
      retryable: !(failed instanceof LeaseLostError || failed instanceof EffectQuarantinedError),
    };
  }
}

/** Creates a worker. Call `listen` to serve. */
export function createWorker(options: WorkerOptions): BifrostWorker {
  return new BifrostWorker(options);
}
