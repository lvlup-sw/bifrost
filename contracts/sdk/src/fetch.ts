import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import type {
  HandlerDiscoveryManifestV1,
  HandlerJobContractV1,
} from "@lvlup-sw/bifrost-contracts/platform";
import {
  AttemptCancelledError,
  Handler,
  handlerPrefix,
  portableJobsCapability,
  type Callbacks,
  type HandlerOptions,
} from "./handler.js";
import {
  BoundedUtf8StreamReader,
  checkTransportKeys,
  defaultMaxInboundBytes,
  RequestBodyTooLargeError,
  transportHeaders,
  verifyTransport,
  type TransportKeys,
} from "./wire.js";

export {
  AttemptCancelledError,
  AttemptEndedError,
  DeadlineExceededError,
  EffectQuarantinedError,
  LeaseLostError,
  defineJob,
  type AttemptContext,
  type MemoOptions,
  type WorkerJob,
} from "./handler.js";
export type { TransportKeys } from "./wire.js";

/** Fetch accepts one signed attempt per stream. Reusable sessions and metering are separate protocols. */
export const fetchCapability = "fetch-step.v1";

/** A private route on which the coordinator accepts signed memo and effect callbacks. */
export const callbacksCapability = "attempt-callbacks.v1";

/** One pinned, single-tenant handler deployment. */
export interface FetchHandlerOptions extends HandlerOptions {
  /** The only tenant this binding accepts. */
  readonly tenant: string;
  /** Required even on a private service binding. */
  readonly transport: TransportKeys;
  /**
   * Atomically reserve an opaque attempt key in durable storage until the given Unix
   * millisecond (the full lease deadline, even if the signature expires first).
   * Return false for a duplicate. Storage failure refuses execution.
   */
  reserveAttempt(key: string, expiresAt: number): Promise<boolean>;
  /** Private callback binding. The coordinator address never comes from an inbound request. */
  readonly callbacks?: (request: Request) => Promise<Response>;
}

/** A listener-free handler, suitable for a module Worker or another Fetch host. */
export interface FetchHandler {
  /** The contract and deployment fingerprint required in the signed query. */
  readonly binding: string;
  /** The immutable deployment description used at registration. */
  readonly manifest: HandlerDiscoveryManifestV1;
  /** Handles a single discovery or attempt request. */
  fetch(request: Request): Promise<Response>;
}

/** Hashes the tenant, deployment, capabilities and sorted job contracts in ordinal order. */
function bindingDigest(
  options: FetchHandlerOptions,
  contracts: readonly HandlerJobContractV1[],
): string {
  const fields = [
    fetchCapability,
    options.tenant,
    options.deploymentName,
    options.callbacks ? callbacksCapability : "",
  ];
  const ordered = [...contracts].sort((a, b) =>
    a.jobName < b.jobName ? -1 : a.jobName > b.jobName ? 1 : a.jobVersion - b.jobVersion,
  );
  for (const job of ordered) {
    fields.push(
      job.jobName,
      String(job.jobVersion),
      job.requestSchemaId,
      job.requestSchemaDigest,
      job.resultSchemaId,
      job.resultSchemaDigest,
    );
  }
  if (fields.some((field) => field.includes("\0")))
    throw new TypeError("Binding fields cannot contain NUL.");
  return createHash("sha256").update(fields.join("\0"), "utf8").digest("hex");
}

/** The backend resolves a private binding. Do not follow a redirect with the signed body. */
function callbacks(options: FetchHandlerOptions, query: string): Callbacks | undefined {
  const send = options.callbacks;
  if (send === undefined) return undefined;
  const base = new URL("https://coordinator.internal");
  return {
    base,
    prefix: handlerPrefix,
    query,
    transport: options.transport,
    peer: {
      async request(method, path, body, headers, signal) {
        const response = await send(
          new Request(new URL(path, base), {
            method,
            body: new Uint8Array(body),
            headers: { ...headers, "content-type": "application/json" },
            redirect: "manual",
            ...(signal === undefined ? {} : { signal }),
          }),
        );
        return {
          status: response.status,
          body: await BoundedUtf8StreamReader.readFetch(
            response,
            options.maxInboundBytes ?? defaultMaxInboundBytes,
          ),
        };
      },
    },
  };
}

/** A refusal never returns handler exceptions, credentials or caller data. */
function refuse(status: number): Response {
  return new Response(null, { status });
}

/** Creates one signed Fetch endpoint. Cache it per immutable binding, never per attempt. */
export function createFetchHandler(options: FetchHandlerOptions): FetchHandler {
  checkTransportKeys(options.transport);
  if (
    !options.tenant.trim() ||
    options.jobs.length === 0 ||
    typeof options.reserveAttempt !== "function"
  ) {
    throw new TypeError("Fetch handlers require a tenant, jobs and a durable replay guard.");
  }
  const binding = bindingDigest(
    options,
    options.jobs.map((job) => job.contract),
  );
  const query = "?binding=" + binding;
  const capabilities = [portableJobsCapability, fetchCapability];
  if (options.callbacks !== undefined) capabilities.push(callbacksCapability);
  const handler = new Handler(options, capabilities, callbacks(options, query));
  const limit = handler.maxInboundBytes;
  return {
    binding,
    get manifest() {
      return handler.manifest;
    },
    async fetch(request) {
      const url = new URL(request.url);
      const discover = request.method === "GET" && url.pathname === handlerPrefix + "/discovery";
      if (
        !discover &&
        (request.method !== "POST" || url.pathname !== handlerPrefix + "/steps:execute")
      ) {
        return refuse(url.pathname === handlerPrefix + "/steps:executeMetered" ? 403 : 404);
      }
      const lease = url.searchParams.get("lease");
      if (
        discover
          ? url.search !== query
          : !lease || !/^[a-f0-9]{64}$/u.test(lease) || url.search !== query + "&lease=" + lease
      ) {
        return refuse(401);
      }
      let body: Buffer;
      try {
        body = await BoundedUtf8StreamReader.readFetch(request, limit);
      } catch (error) {
        return refuse(error instanceof RequestBodyTooLargeError ? 413 : 400);
      }
      const headers: Record<string, string> = {};
      for (const name of Object.values(transportHeaders)) {
        const value = request.headers.get(name);
        if (value !== null) headers[name] = value;
      }
      if (
        !verifyTransport(
          options.transport,
          headers,
          request.method,
          url.pathname + url.search,
          body,
        )
      ) {
        return refuse(401);
      }
      if (discover) return Response.json(handler.manifest);
      const parsed = handler.prepare(body);
      if (parsed.status !== 200) return refuse(parsed.status);
      const job = parsed.request;
      if (job.tenant !== options.tenant) return refuse(403);
      const deadline = Date.parse(job.deadlineUtc);
      if (deadline <= Date.now() || request.signal.aborted) return refuse(409);
      const key = createHash("sha256")
        .update(
          JSON.stringify([
            binding,
            job.tenant,
            job.invocationId,
            job.workId,
            job.generation,
            job.attempt,
            lease,
          ]),
        )
        .digest("hex");
      try {
        if (!(await options.reserveAttempt(key, deadline))) return refuse(409);
      } catch {
        return refuse(503);
      }
      if (deadline <= Date.now() || request.signal.aborted) return refuse(409);
      const stop = new AbortController();
      const cancel = (): void => stop.abort(new AttemptCancelledError());
      request.signal.addEventListener("abort", cancel, { once: true });
      const stream = new ReadableStream<Uint8Array>({
        start(controller) {
          const disconnected = (): void => controller.error(new AttemptCancelledError());
          request.signal.addEventListener("abort", disconnected, { once: true });
          let size = 0;
          void handler
            .attempt(
              job,
              parsed.job,
              {
                write(frame, line) {
                  if (stop.signal.aborted) return;
                  const bytes = new TextEncoder().encode(line ?? JSON.stringify(frame) + "\n");
                  size += bytes.length;
                  if (size > limit) {
                    controller.error(new RequestBodyTooLargeError(limit));
                    cancel();
                    return;
                  }
                  controller.enqueue(bytes);
                },
              },
              stop.signal,
            )
            .then(
              () => {
                if (!stop.signal.aborted) controller.close();
              },
              (error: unknown) => controller.error(error),
            )
            .finally(() => {
              request.signal.removeEventListener("abort", disconnected);
              request.signal.removeEventListener("abort", cancel);
            });
        },
        cancel,
      });
      return new Response(stream, {
        headers: { "content-type": "application/x-ndjson", "cache-control": "no-store" },
      });
    },
  };
}
