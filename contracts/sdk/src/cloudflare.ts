import {
  createHostController,
  ExpiryIndexKey,
  type HostController,
  type HostControllerOptions,
  type WakePlan,
} from "./controller.js";

/** The storage subset used by SQLite-backed Durable Objects. Reserve one namespace per deployment. */
interface ObjectStorage {
  /** The platform commits writes and alarm updates in one transaction. */
  transaction: HostControllerOptions["transaction"];
}

/** The Cloudflare Container bound to this Durable Object. */
interface HostContainer {
  /** True during startup, execution and shutdown. */
  readonly running: boolean;
  /** Resolves on normal exit and rejects on a crash. Both require a fresh probe. */
  monitor(): Promise<void>;
  /** This port is private to the deployment. */
  getTcpPort(port: number): {
    /** Requests never follow redirects outside the binding. */
    fetch(url: string, init: RequestInit): Promise<Response>;
  };
}

/** Composition at the host Durable Object. The handler Worker has no database or container binding. */
export interface CloudflareHostOptions extends Omit<
  HostControllerOptions,
  "running" | "ensureReady" | "forward" | "transaction" | "readWakePlan"
> {
  /** Storage and alarm on the same Durable Object. */
  readonly storage: ObjectStorage;
  /** Cloudflare Container with the .NET host image. */
  readonly container: HostContainer;
  /** Private application port. */
  readonly port: number;
  /** Run the supplied fixed statement through an uncached primary connection. Close it when the signal aborts. */
  query(sql: string, signal: AbortSignal): Promise<{ rows: readonly unknown[] }>;
  /** Prepare bindings and return a synchronous start. No I/O between checking the switch and start. Stop when the signal aborts. */
  prepare(generation: string, signal: AbortSignal): Promise<() => void>;
  /** Register exit observation for the lifetime of the object. */
  waitUntil(task: Promise<void>): void;
  /** Maximum time to reach application readiness, in milliseconds. Defaults to 30 seconds. */
  readonly readinessMs?: number;
  /** Maximum time of one primary query, in milliseconds. Defaults to 10 seconds. */
  readonly queryMs?: number;
}

/** The expiry index of the attempt reservations. Its prefix is part of the stored keys. */
const attemptExpiryPrefix = "expire/";

/** Reservations are pruned in bounded pages, so one reservation cannot hold the transaction. */
const prunePage = 16;

/** Rejects, and aborts the call, when the limit passes. `stop` disarms it. */
function timeLimit(
  limit: number,
  abort: AbortController,
): { readonly expired: Promise<never>; stop(): void } {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expired = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      const error = new Error("The call passed its time limit.");
      reject(error);
      abort.abort(error);
    }, limit);
  });
  return { expired, stop: () => clearTimeout(timer) };
}

/**
 * Settles within the limit even if the call ignores its signal. A call that never settles would
 * hold the one probe in flight, and with it the alarm and the independent schedule. The timer is
 * disarmed on both outcomes. This module runs in a Durable Object and takes no helper of the Node
 * transport, so it settles the timer here.
 */
async function bounded<T>(limit: number, call: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const abort = new AbortController();
  const started = call(abort.signal);
  const limited = timeLimit(limit, abort);
  return Promise.race([started, limited.expired]).then(
    (value) => {
      limited.stop();
      return value;
    },
    (error: unknown) => {
      limited.stop();
      throw error;
    },
  );
}

/** Read-only, deployment-specific SQL wrapper. Never interpolate a tenant or pool from the caller. */
const wakeSql = "SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1()";

/** Reject incomplete results. A single explicit null from the primary is the only idle answer. */
async function read(options: CloudflareHostOptions, limit: number): Promise<WakePlan> {
  const { rows } = await bounded(limit, (signal) => options.query(wakeSql, signal));
  const row = rows[0];
  if (rows.length !== 1 || typeof row !== "object" || row === null || !("wake_after_ms" in row)) {
    return { kind: "unavailable" };
  }
  const value = row.wake_after_ms;
  if (value === null) return { kind: "idle" };
  if (typeof value !== "string" || !/^\d{1,15}$/u.test(value)) return { kind: "unavailable" };
  const wakeAfterMs = Number(value);
  return wakeAfterMs === 0 ? { kind: "ready" } : { kind: "scheduled", wakeAfterMs };
}

/** Install at construction. Route both the platform alarm and an independent scheduled Worker to probe. */
export function createCloudflareHost(options: CloudflareHostOptions): HostController {
  const { container, storage, port } = options;
  const timeout = options.readinessMs ?? 30_000;
  const queryTimeout = options.queryMs ?? 10_000;
  if (
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65535 ||
    [timeout, queryTimeout].some(
      (limit) => !Number.isInteger(limit) || limit < 1 || limit > 300_000,
    )
  ) {
    throw new RangeError("Invalid private port or time limit.");
  }
  let monitored: string | undefined;

  async function launch(generation: string, canStart: () => Promise<boolean>): Promise<void> {
    const start = await bounded(timeout, (signal) => options.prepare(generation, signal));
    if (!(await canStart()) || !options.enabled() || container.running)
      throw new Error("Stale or disabled host launch.");
    start();
  }

  function watchExit(generation: string): void {
    const exit = async (): Promise<void> => {
      if (monitored === generation) monitored = undefined;
      await controller.exited(generation);
    };
    options.waitUntil(container.monitor().then(exit, exit));
    monitored = generation;
  }

  function askReady(signal: AbortSignal): Promise<Response | undefined> {
    return container
      .getTcpPort(port)
      .fetch("http://host/bifrost/ready", {
        method: "GET",
        redirect: "manual",
        signal,
      })
      .catch(() => undefined);
  }

  async function awaitReady(generation: string): Promise<void> {
    const signal = AbortSignal.timeout(timeout);
    while (options.enabled() && container.running && !signal.aborted) {
      const response = await askReady(signal);
      if (response?.ok === true) {
        if (response.headers.get("bifrost-generation") !== generation)
          throw new Error("Wrong host generation.");
        return;
      }
      await new Promise<void>((resolve) => setTimeout(resolve, 100));
    }
    throw new Error("Application readiness failed.");
  }

  const controller: HostController = createHostController({
    ...options,
    transaction: (operation) => storage.transaction(operation),
    running: () => container.running,
    readWakePlan: () => read(options, queryTimeout),
    async ensureReady(generation, canStart) {
      if (!container.running) await launch(generation, canStart);
      if (monitored !== generation) watchExit(generation);
      await awaitReady(generation);
    },
    async forward(generation, key, delivery) {
      const response = await container.getTcpPort(port).fetch("http://host/bifrost/ingress", {
        method: "POST",
        body: new Uint8Array(delivery.body),
        redirect: "manual",
        signal: AbortSignal.timeout(timeout),
        headers: {
          "content-type": "application/json",
          "bifrost-generation": generation,
          "bifrost-receipt": key,
          "bifrost-source": delivery.source,
          "bifrost-event": delivery.event,
          "bifrost-delivery": delivery.id,
        },
      });
      if (!response.ok || response.headers.get("bifrost-generation") !== generation)
        throw new Error("Host refused ingress.");
      return response.headers.get("bifrost-receipt") ?? "";
    },
  });
  return controller;
}

/**
 * Reserve one authenticated Fetch attempt. Use a separate Durable Object namespace shared
 * by all replicas of a handler deployment. Prune expired reservations in bounded pages.
 */
export function reserveFetchAttempt(
  storage: ObjectStorage,
  key: string,
  expiresAt: number,
): Promise<boolean> {
  return storage.transaction(async (tx) => {
    const now = Date.now();
    if (!/^[a-f0-9]{64}$/u.test(key) || !Number.isSafeInteger(expiresAt) || expiresAt <= now)
      return false;
    for (const [expiry, attempt] of await tx.list<string>({
      prefix: attemptExpiryPrefix,
      limit: prunePage,
    })) {
      if (ExpiryIndexKey.parseTimestamp(expiry, attemptExpiryPrefix) > now) break;
      if (((await tx.get<number>(attempt)) ?? 0) <= now) await tx.delete(attempt);
      await tx.delete(expiry);
    }
    const attempt = "attempt/" + key;
    if (((await tx.get<number>(attempt)) ?? 0) > now) return false;
    await tx.put(attempt, expiresAt);
    await tx.put(ExpiryIndexKey.format(expiresAt, key, attemptExpiryPrefix), attempt);
    return true;
  });
}
