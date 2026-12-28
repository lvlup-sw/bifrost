import { StepExecuteRequestV1Schema } from "@lvlup-sw/bifrost-contracts/platform/StepExecuteRequestV1";
import { HandlerJobContractV1Schema } from "@lvlup-sw/bifrost-contracts/platform/HandlerJobContractV1";
import { EffectObserveResponseV1Schema } from "@lvlup-sw/bifrost-contracts/platform/EffectObserveResponseV1";
import { EffectAuthorizeResponseV1Schema } from "@lvlup-sw/bifrost-contracts/platform/EffectAuthorizeResponseV1";
import { createHash } from "node:crypto";
import { Buffer } from "node:buffer";
import type {
  EffectAuthorizeRequestV1,
  EffectObserveRequestV1,
  HandlerDiscoveryManifestV1,
  HandlerJobContractV1,
  MemoWriteRequestV1,
  StepCompletedFrameV1,
  StepExecuteRequestV1,
  StepStreamFrameV1,
} from "@lvlup-sw/bifrost-contracts/platform";
import {
  bindAbort,
  BoundedUtf8StreamReader,
  checkTransportKeys,
  defaultMaxInboundBytes,
  linkAbortController,
  NdjsonFrameEncoder,
  releaseWhenSettled,
  routePath,
  signedHeaders,
  type DisposableSubscription,
  type LinkedAbortScope,
  type TransportKeys,
  type TransportReply,
} from "./wire.js";

/** The capability of a worker that keeps one step stream open for several attempts. */
export const reusableSessionCapability = "reusable-step-session.v1";

/** The capability of a worker that states job contracts and needs no service document. */
export const portableJobsCapability = "portable-jobs.v1";

/** The handler protocol version that this worker speaks. */
const protocolVersion = "1.0";

/** The prefix of the handler routes. */
export const handlerPrefix = "/bifrost/v1";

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

/** Input and result parsers define the static types the job handler sees. */
interface TypedJob<Input, Output> {
  /** Identity published at discovery. */
  readonly contract: HandlerJobContractV1;
  /** Validates the request before the handler runs. */
  readonly input: { parse(value: unknown): Input };
  /** Validates the result before sending it to the coordinator. */
  readonly result: { parse(value: unknown): Output };
  /** The attempt implementation. */
  run(input: Input, context: AttemptContext): Output | Promise<Output>;
}

/** Couples the input and result of a job to runtime parsers such as Zod schemas. */
export function defineJob<Input, Output>(definition: TypedJob<Input, Output>): WorkerJob {
  return {
    contract: definition.contract,
    async run(input, context) {
      const value = await definition.run(definition.input.parse(input), context);
      return definition.result.parse(value);
    },
  };
}

/** Options shared by the HTTP/2 and Fetch bindings. */
export interface HandlerOptions {
  /** The deployment name that discovery advertises. */
  readonly deploymentName: string;

  /** The jobs. A job key appears once. */
  readonly jobs: readonly WorkerJob[];

  /**
   * HMAC keys. With them each inbound request must be signed, each callback is signed,
   * and the worker serves no step session, because HMAC signs whole bodies.
   */
  readonly transport?: TransportKeys;

  /** The heartbeat interval of a running attempt, in milliseconds. The default is 5000. 0 sends none. */
  readonly heartbeatIntervalMs?: number;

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
export interface FrameSink {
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
export interface Callbacks {
  /** Adds the deployment identity to every signed callback. */
  readonly query?: string;
  readonly peer: {
    request(
      method: string,
      path: string,
      body: Uint8Array,
      headers: Readonly<Record<string, string>>,
      signal?: AbortSignal,
    ): Promise<TransportReply>;
  };
  readonly base: URL;
  readonly prefix: string;
  readonly transport: TransportKeys | undefined;
}

/** Fails the build when a closed set gains a member that a switch does not handle. */
export function unreachable(value: never): never {
  throw new TypeError(`Unhandled closed value ${JSON.stringify(value)}.`);
}

/** The longest delay of one timer, in milliseconds. */
const longestTimer = 2_147_483_647;

/**
 * Calls `expire` at `deadline`. A deadline further away than one timer can wait
 * takes several timers.
 */
function deadlineAlarm(deadline: Date, expire: () => void): { stop(): void } {
  let timer: ReturnType<typeof setTimeout> | undefined;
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
export function jobKey(name: string, version: number): string {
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
export function parseJson(text: string): { readonly value: unknown } | undefined {
  try {
    return { value: JSON.parse(text) as unknown };
  } catch {
    return undefined;
  }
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

/** One memo value of a visit, with the schema id that it was recorded under. */
interface MemoEntry {
  readonly value: unknown;
  readonly schemaId: string | undefined;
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
  private readonly memos = new Map<string, MemoEntry>();

  /** In-flight memo computations keyed by `stepKey`, so concurrent calls share one execution. */
  private readonly inflightMemos = new Map<string, Promise<MemoEntry>>();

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
    const pending =
      this.inflightMemos.get(stepKey) ?? this.startMemo(stepKey, compute, options?.schemaId);
    const entry = await pending;
    this.throwIfEnded();
    this.signal.throwIfAborted();
    this.checkSchema(stepKey, entry.schemaId, options?.schemaId);
    return entry.value as T;
  }

  /** Starts the one computation of a memo that concurrent calls share, and forgets it when it settles. */
  private startMemo<T>(
    stepKey: string,
    compute: (signal: AbortSignal) => T | Promise<T>,
    schemaId: string | undefined,
  ): Promise<MemoEntry> {
    const callbacks = this.requireCallbacks("a memo");
    const run: Promise<MemoEntry> = releaseWhenSettled(
      Promise.resolve().then(() => this.computeMemo(callbacks, stepKey, compute, schemaId)),
      () => this.forgetMemo(stepKey, run),
    );
    this.inflightMemos.set(stepKey, run);
    return run;
  }

  /** Removes an in-flight memo computation, unless a later one took its place. */
  private forgetMemo(stepKey: string, run: Promise<MemoEntry>): void {
    if (this.inflightMemos.get(stepKey) === run) {
      this.inflightMemos.delete(stepKey);
    }
  }

  /** Computes and stores one memo value on the server under the attempt lease. */
  private async computeMemo<T>(
    callbacks: Callbacks,
    stepKey: string,
    compute: (signal: AbortSignal) => T | Promise<T>,
    schemaId: string | undefined,
  ): Promise<MemoEntry> {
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
      throw new EffectQuarantinedError("The provider outcome requires reconciliation.");
    }
    const observe: EffectObserveRequestV1 = {
      ...this.fence(),
      permitId: permit.permitId,
      effectKey,
      outcome: "applied",
      observation: result,
    };
    try {
      const receipt = EffectObserveResponseV1Schema.parse(
        await this.post(callbacks, "effects:observe", observe, "the effect observation"),
      );
      if (!receipt.acknowledged || receipt.quarantined) {
        throw new EffectQuarantinedError("The coordinator quarantined the effect.");
      }
    } catch (error) {
      if (error instanceof LeaseLostError || error instanceof EffectQuarantinedError) throw error;
      throw new EffectQuarantinedError("The effect observation was not confirmed.");
    }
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
      throw new TypeError(`${what} requires a configured callback channel (serverUrl on Node).`);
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
    const path = routePath(callbacks.base, callbacks.prefix, route) + (callbacks.query ?? "");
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
    const parsed = parseJson(BoundedUtf8StreamReader.decodeUtf8Text(reply.body));
    if (parsed === undefined) {
      throw new TypeError(`The server answered ${what} with a body that is not JSON.`);
    }
    return parsed.value;
  }
}

/**
 * Owns the cancellation of one attempt: the abort scope linked to the stream of the attempt, the
 * deadline alarm, and the pre- and post-`await` lease fence around user job execution (DR-28,
 * BFT002). `dispose` detaches each listener and stops the alarm, so a stream that outlives the
 * attempt holds nothing of it (BFT006).
 */
class AttemptController {
  readonly #scope: LinkedAbortScope;
  readonly #stopped: Promise<never>;
  readonly #stoppedBinding: DisposableSubscription;
  readonly #deadlineAlarm: { stop(): void };

  /** Links the attempt to `cancelled`, also when it has aborted already, and arms the deadline. */
  constructor(cancelled: AbortSignal, deadline: Date) {
    const scope = linkAbortController(cancelled);
    let stop: (reason: unknown) => void = () => undefined;
    this.#scope = scope;
    this.#stopped = new Promise<never>((_resolve, reject) => {
      stop = reject;
    });
    this.#stopped.catch(() => undefined);
    this.#stoppedBinding = bindAbort(scope.signal, (reason) => stop(reason));
    this.#deadlineAlarm = deadlineAlarm(deadline, () =>
      scope.controller.abort(new DeadlineExceededError(deadline)),
    );
  }

  /** Aborts when the server cancels the attempt or when the deadline passes. */
  get signal(): AbortSignal {
    return this.#scope.signal;
  }

  /** Executes an operation fenced before and after `await` against the attempt abort signal. */
  async runFenced<T>(operation: (signal: AbortSignal) => Promise<T> | T): Promise<T> {
    this.signal.throwIfAborted();
    const value = await Promise.race([
      Promise.resolve().then(() => {
        this.signal.throwIfAborted();
        return operation(this.signal);
      }),
      this.#stopped,
    ]);
    this.signal.throwIfAborted();
    return value;
  }

  /** Stops the deadline alarm and detaches each abort listener of the attempt. It can run twice. */
  dispose(): void {
    this.#deadlineAlarm.stop();
    this.#stoppedBinding.dispose();
    this.#scope.dispose();
  }
}

/** The terminal frame of an attempt, with its NDJSON line when the frame was serialized already. */
interface AttemptOutcome {
  readonly frame: StepStreamFrameV1;
  readonly line: string | undefined;
}

/** The answer of `Handler.resolveRunnableJob`: the job, or the HTTP status of the refusal. */
export type RunnableJob =
  | { readonly status: 200; readonly job: WorkerJob }
  | { readonly status: 404 | 409 };

/** The listener-independent job catalog, validator and attempt owner. */
export class Handler {
  /** The registered jobs by key. */
  readonly jobs: ReadonlyMap<string, WorkerJob>;
  /** The body limit of this binding. */
  readonly maxInboundBytes: number;
  /** The per-attempt settings. */
  private readonly options: HandlerOptions;
  /** The callback channel of the current deployment. */
  private readonly callbacks: Callbacks | undefined;
  /** Supported wire capabilities, decided at registration. */
  private readonly capabilities: readonly string[];
  /** The counters. */
  readonly tally: Tally = {
    executeStreams: 0,
    sessionStreams: 0,
    sessionAttempts: 0,
    cancelledAttempts: 0,
    expiredAttempts: 0,
  };

  /** Validates the catalog once per binding. */
  constructor(options: HandlerOptions, capabilities: readonly string[], callbacks?: Callbacks) {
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
      jobs.set(key, { contract: Object.freeze(contract), run: job.run.bind(job) });
    }
    this.jobs = jobs;
    this.options = options;
    this.capabilities = capabilities;
    this.callbacks = callbacks;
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
      capabilities: [...this.capabilities],
      jobContracts: contracts,
    };
  }

  /**
   * Resolves the job that a request names, for every binding and for each command of a session.
   * It gives 404 for a job that this deployment does not serve, and 409 for a request of a metered
   * operation, which this worker does not serve.
   */
  resolveRunnableJob(request: StepExecuteRequestV1): RunnableJob {
    const job = this.jobs.get(jobKey(request.jobName, request.jobVersion));
    if (job === undefined) {
      return { status: 404 };
    }
    if (request.operationPolicy !== undefined || request.operationActivationId !== undefined) {
      return { status: 409 };
    }
    return { status: 200, job };
  }

  /** Validates one bounded request before a binding opens a response stream. */
  prepare(
    body: Uint8Array,
  ): { status: 400 | 404 | 409 } | { status: 200; request: StepExecuteRequestV1; job: WorkerJob } {
    const parsed = parseJson(BoundedUtf8StreamReader.decodeUtf8Text(body));
    const request =
      parsed === undefined ? undefined : StepExecuteRequestV1Schema.safeParse(parsed.value);
    if (
      !request?.success ||
      request.data.protocolVersion !== protocolVersion ||
      !Number.isFinite(Date.parse(request.data.deadlineUtc))
    )
      return { status: 400 };
    const resolved = this.resolveRunnableJob(request.data);
    if (resolved.status !== 200) return { status: resolved.status };
    return { status: 200, request: request.data, job: resolved.job };
  }

  /**
   * Runs one attempt and writes its terminal frame. It gives the frame, or `undefined`
   * when the server cancelled the attempt, in which case nothing is written.
   */
  async attempt(
    request: StepExecuteRequestV1,
    job: WorkerJob,
    sink: FrameSink,
    cancelled: AbortSignal,
  ): Promise<StepStreamFrameV1 | undefined> {
    const parsedDeadline = Date.parse(request.deadlineUtc);
    const deadline = new Date(
      Number.isFinite(parsedDeadline) ? parsedDeadline : Date.now() + 300_000,
    );
    const controller = new AttemptController(cancelled, deadline);
    const own = attemptSink(sink, request.jobName);
    const heartbeat = this.startHeartbeat(own);
    const outcome = await releaseWhenSettled(
      this.runAttempt(request, job, deadline, controller, cancelled, own),
      () => {
        own.end();
        heartbeat.stop();
        controller.dispose();
      },
    );
    if (outcome === undefined) {
      return undefined;
    }
    sink.write(outcome.frame, outcome.line);
    return outcome.frame;
  }

  /** Sends a heartbeat frame at the interval of the binding, until `stop`. An interval of 0 sends none. */
  private startHeartbeat(own: AttemptSink): { stop(): void } {
    const interval = this.options.heartbeatIntervalMs ?? 5000;
    if (interval <= 0) {
      return { stop: () => undefined };
    }
    const timer = setInterval(
      () =>
        own.write({
          kind: "heartbeat",
          observedAtUtc: new Date().toISOString(),
          progressDetail: "alive",
        }),
      interval,
    );
    return { stop: () => clearInterval(timer) };
  }

  /**
   * Runs the job of one attempt inside the lease fence. It gives the terminal frame, or `undefined`
   * when the server cancelled the attempt.
   */
  private async runAttempt(
    request: StepExecuteRequestV1,
    job: WorkerJob,
    deadline: Date,
    controller: AttemptController,
    cancelled: AbortSignal,
    own: AttemptSink,
  ): Promise<AttemptOutcome | undefined> {
    try {
      const context = new Attempt(request, deadline, controller.signal, this.callbacks, own);
      const result = await controller.runFenced(() => job.run(request.input, context));
      return completedOutcome(request, job, result);
    } catch (error) {
      return this.failedOutcome(error, controller.signal, cancelled);
    }
  }

  /** Gives the outcome of an attempt that threw, or `undefined` and one more cancelled attempt. */
  private failedOutcome(
    error: unknown,
    signal: AbortSignal,
    cancelled: AbortSignal,
  ): AttemptOutcome | undefined {
    const reason: unknown = signal.aborted ? signal.reason : undefined;
    if (cancelled.aborted || reason instanceof AttemptCancelledError) {
      this.tally.cancelledAttempts += 1;
      return undefined;
    }
    return { frame: this.failure(error, reason), line: undefined };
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

/** Gives the frame of a result, serialized once, so a result that is not JSON fails the attempt. */
function completedOutcome(
  request: StepExecuteRequestV1,
  job: WorkerJob,
  result: unknown,
): AttemptOutcome {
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
  return { frame: completed, line: NdjsonFrameEncoder.encodeLine(completed) };
}
