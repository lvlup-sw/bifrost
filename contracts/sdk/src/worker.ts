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
import {
  StepExecuteRequestV1Schema,
  StepSessionContinueV1Schema,
  type HandlerDiscoveryManifestV1,
  type StepExecuteRequestV1,
} from "@lvlup-sw/bifrost-contracts/platform";
import { Http2Peer, bindSessionListener } from "./transport.js";
import {
  headerText,
  BoundedUtf8StreamReader,
  NdjsonFrameEncoder,
  RequestBodyTooLargeError,
  verifyTransport,
} from "./wire.js";
import {
  AttemptCancelledError,
  Handler,
  handlerPrefix,
  unreachable,
  jobKey,
  parseJson,
  portableJobsCapability,
  reusableSessionCapability,
  type FrameSink,
  type HandlerOptions,
  type WorkerCounters,
  type WorkerJob,
} from "./handler.js";

/** Options of a worker. */
export interface WorkerOptions extends HandlerOptions {
  /** The address of `Bifrost.Server`, for memo and effect callbacks. */
  readonly serverUrl?: string | URL;

  /** The API prefix of the server. The default is `bifrost/v1`. */
  readonly serverApiPrefix?: string;

  /** TLS settings of the callbacks to a `https:` server, for example a client certificate. */
  readonly serverTls?: SecureClientSessionOptions;

  /** TLS settings of the worker. With them the worker serves HTTP/2 over TLS, for example with mutual TLS. */
  readonly tls?: SecureServerOptions;

  /** False to serve no step session. The default is true. */
  readonly sessions?: boolean;
}

/** The parsed next command of a session: a new attempt, a refusal, or the end of the session. */
type SessionCommand =
  | { readonly kind: "execute"; readonly request: StepExecuteRequestV1 }
  | { readonly kind: "refused"; readonly code: string; readonly message: string }
  | { readonly kind: "end" };

/**
 * Check the schema's discriminator first so an ordinary execution does not build a list of
 * validation errors for a different command. A matching discriminator still needs the full schema.
 */
function isContinueCommand(value: unknown): boolean {
  return (
    typeof value === "object" &&
    value !== null &&
    "kind" in value &&
    value.kind === StepSessionContinueV1Schema.shape.kind.value &&
    StepSessionContinueV1Schema.safeParse(value).success
  );
}

/** One attempt of a session: the request of the command and the job that it names. */
interface SessionStep {
  readonly request: StepExecuteRequestV1;
  readonly job: WorkerJob;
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
    if (stream.destroyed || stream.closed || stream.writableEnded) {
      return;
    }
    if (payload === undefined) {
      stream.end();
      return;
    }
    stream.end(payload);
  }

  /** Answers a request with a status and no body, draining any unread inbound data. */
  static answer(stream: ServerHttp2Stream, status: number): void {
    if (!Http2Responder.canRespond(stream)) {
      return;
    }
    stream.respond({ [constants.HTTP2_HEADER_STATUS]: status }, { endStream: true });
    stream.resume();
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
        stream.write(NdjsonFrameEncoder.encodeLine(frame, preSerializedLine));
      }
    },
  };
}

/**
 * An HTTP/2 worker that serves jobs over the `bifrost.handler.v1` protocol: discovery,
 * `steps:execute`, reusable `steps:session` streams, memos and effects. It states a
 * job contract for each job, so it registers with no service document. It does not
 * serve binding evaluation or metered execution.
 */
export class BifrostWorker {
  /** Attempt handling shared with the Fetch binding. */
  private readonly handler: Handler;
  /** The server settings. */
  private readonly options: WorkerOptions;
  /** The callback peer to close on shutdown. */
  private readonly peer: Http2Peer | undefined;

  /** The open connections, closed with the worker. */
  private readonly connections = new Set<Http2Session>();

  /** The HTTP/2 server. */
  private readonly server: Http2Server | Http2SecureServer;

  /** Creates the worker. Call `listen` to serve. */
  constructor(options: WorkerOptions) {
    this.options = options;
    const base = options.serverUrl === undefined ? undefined : new URL(options.serverUrl);
    this.peer = base === undefined ? undefined : new Http2Peer(base, options.serverTls);
    this.handler = new Handler(
      options,
      this.servesSessions()
        ? [reusableSessionCapability, portableJobsCapability]
        : [portableJobsCapability],
      base === undefined || this.peer === undefined
        ? undefined
        : {
            peer: this.peer,
            base,
            prefix: options.serverApiPrefix ?? "bifrost/v1",
            transport: options.transport,
          },
    );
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
    return { ...this.handler.tally };
  }

  /** The discovery manifest. */
  get manifest(): HandlerDiscoveryManifestV1 {
    return this.handler.manifest;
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
    this.peer?.close();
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
      const body = await BoundedUtf8StreamReader.readBuffer(stream, this.handler.maxInboundBytes);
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
    this.handler.tally.executeStreams += 1;
    const body = await BoundedUtf8StreamReader.readBuffer(stream, this.handler.maxInboundBytes);
    if (!this.verified(headers, "POST", path, body)) {
      answer(stream, 401);
      return;
    }
    const prepared = this.handler.prepare(body);
    if (prepared.status !== 200) {
      answer(stream, prepared.status);
      return;
    }
    const cancelled = this.streamSignal(stream);
    if (!Http2Responder.startNdjson(stream)) {
      this.handler.tally.cancelledAttempts += 1;
      return;
    }
    const sink = frameSink(stream);
    const terminal = await this.handler.attempt(prepared.request, prepared.job, sink, cancelled);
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
    this.handler.tally.sessionStreams += 1;
    const cancelled = this.streamSignal(stream);
    await BoundedUtf8StreamReader.useNdjsonLines(stream, this.handler.maxInboundBytes, (commands) =>
      this.runSession(stream, commands, cancelled),
    );
  }

  /** Answers the first command of a session, then runs each attempt until the session ends. */
  private async runSession(
    stream: ServerHttp2Stream,
    commands: AsyncGenerator<string>,
    cancelled: AbortSignal,
  ): Promise<void> {
    const first = await this.nextCommand(commands, true);
    if (first.kind !== "execute") {
      answer(
        stream,
        first.kind === "refused" && first.code === "SessionCommandTooLarge" ? 413 : 400,
      );
      return;
    }
    const resolved = this.handler.resolveRunnableJob(first.request);
    if (resolved.status !== 200) {
      answer(stream, resolved.status);
      return;
    }
    if (!Http2Responder.startNdjson(stream)) {
      return;
    }
    const sink = frameSink(stream);
    let step: SessionStep | undefined = { request: first.request, job: resolved.job };
    while (step !== undefined) {
      this.handler.tally.sessionAttempts += 1;
      const terminal = await this.handler.attempt(step.request, step.job, sink, cancelled);
      if (terminal === undefined || cancelled.aborted) {
        return;
      }
      const command = await this.nextCommand(commands, false);
      step = this.advanceSession(stream, sink, command);
    }
  }

  /** Ends the session on EOF or refusal, or gives the next runnable step. */
  private advanceSession(
    stream: ServerHttp2Stream,
    sink: FrameSink,
    command: SessionCommand,
  ): SessionStep | undefined {
    switch (command.kind) {
      case "end":
        safeEnd(stream);
        return undefined;
      case "refused":
        this.refuseSession(stream, sink, command.code, command.message);
        return undefined;
      case "execute":
        return this.nextStep(stream, sink, command.request);
      default:
        return unreachable(command);
    }
  }

  /** Gives the attempt of a later command, or refuses a job that this worker cannot run in a session. */
  private nextStep(
    stream: ServerHttp2Stream,
    sink: FrameSink,
    request: StepExecuteRequestV1,
  ): SessionStep | undefined {
    const resolved = this.handler.resolveRunnableJob(request);
    if (resolved.status === 200) {
      return { request, job: resolved.job };
    }
    this.refuseSession(
      stream,
      sink,
      "HandlerJobNotFound",
      `Job '${jobKey(request.jobName, request.jobVersion)}' is not available for sessions on this worker.`,
    );
    return undefined;
  }

  /** Ends a session with one failed frame, and drains what the server still sends. */
  private refuseSession(
    stream: ServerHttp2Stream,
    sink: FrameSink,
    code: string,
    message: string,
  ): void {
    sink.write({
      kind: "completed",
      outcome: "failed",
      failureCode: code,
      failureMessage: message,
      retryable: false,
    });
    safeEnd(stream);
    if (!stream.destroyed && !stream.closed) {
      stream.resume();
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
    if (isContinueCommand(parsed.value)) {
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
}

/** Creates a worker. Call `listen` to serve. */
export function createWorker(options: WorkerOptions): BifrostWorker {
  return new BifrostWorker(options);
}
