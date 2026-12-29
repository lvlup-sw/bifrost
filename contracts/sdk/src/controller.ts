import { releaseWhenSettled } from "./lifecycle.js";

/** The primary computes eligibility at one storage instant. Provider time can only prompt another read. */
export type WakePlan =
  | { readonly kind: "idle" }
  | { readonly kind: "ready" }
  | { readonly kind: "scheduled"; readonly wakeAfterMs: number }
  | { readonly kind: "unavailable" };

/** Atomic controller state and one replaceable wake notification. Transactions may be retried. */
export interface ControllerTransaction {
  /** Reads a key in the deployment namespace. */
  get<T>(key: string): Promise<T | undefined>;
  /** Lists matching keys in ascending order, strictly after the optional cursor. */
  list<T>(options: { prefix: string; limit: number; startAfter?: string }): Promise<Map<string, T>>;
  /** Stores a structured clone. */
  put<T>(key: string, value: T): Promise<void>;
  /** Removes a key and reports whether it was present. */
  delete(key: string): Promise<boolean>;
  /** Reads the outstanding notification in Unix milliseconds. */
  getAlarm(): Promise<number | null>;
  /** Arms a notification atomically with state. */
  setAlarm(at: number): Promise<void>;
  /** Clears the notification atomically with state. */
  deleteAlarm(): Promise<void>;
}

/** Verified application input. The deployment owns authentication before admission. */
export interface HostDelivery {
  /** Source namespace of the delivery ID. */
  readonly source: string;
  /** Stable delivery ID across transport retries. */
  readonly id: string;
  /** Signed event type. */
  readonly event: string;
  /** Original verified bytes or their deterministic, bounded projection. */
  readonly body: Uint8Array;
}

/** The lifecycle boundary. No method can claim work or issue effect permits. */
export interface HostControllerOptions {
  /** One immutable deployment per storage namespace. */
  readonly deployment: string;
  /** Checks the deployment kill switch at each boundary. */
  enabled(): boolean;
  /** Serializes all storage and alarm mutations. I/O outside storage runs after commit. */
  transaction<T>(operation: (tx: ControllerTransaction) => Promise<T>): Promise<T>;
  /** Uses a new uncached primary snapshot, including after every alarm. It must settle: later probes join the one in flight. */
  readWakePlan(): Promise<WakePlan>;
  /** Reports physical process presence, including startup and final drain. */
  running(): boolean;
  /** Check canStart after preparation and immediately before launch. Verify this generation's readiness. */
  ensureReady(generation: string, canStart: () => Promise<boolean>): Promise<void>;
  /** Returns the exact receipt key only after the idempotent PostgreSQL commit. */
  forward(generation: string, key: string, delivery: HostDelivery): Promise<string>;
  /** Unix milliseconds. Inject a clock for deterministic testing. */
  readonly now?: () => number;
  /** Limit accepted but uncommitted records. Defaults to 64. */
  readonly maxPending?: number;
  /** Limit all retained keys including the pending records. Defaults to 4096. */
  readonly maxReceipts?: number;
  /** Retention of completed keys only, in milliseconds. Defaults to 72 hours. */
  readonly retentionMs?: number;
}

/** Result after a storage commit. An overload or conflict must never be acknowledged as new input. */
export type Admission =
  | "accepted"
  | "duplicate"
  | "conflict"
  | "disabled"
  | "overloaded"
  | "invalid";

/** One deployment's durable lifecycle. Invoke probe independently of alarm delivery. */
export interface HostController {
  /** Persists a verified event before acknowledging it to the sender. */
  accept(delivery: HostDelivery): Promise<Admission>;
  /** Advances a notification after commit. Hints never provide authority to start. */
  hint(wakeAfterMs?: number): Promise<void>;
  /** Repairs lost notifications, starts on demand and drains a bounded batch. */
  probe(): Promise<void>;
  /** Checks the kill switch and physical process before admitting a dispatch or serving a private binding. */
  isCurrent(generation: string): Promise<boolean>;
  /** A fresh ticket from a resumed live process abandons any lost acknowledgement. */
  ticket(generation: string): Promise<string | null>;
  /**
   * Records a stop and the wake relative to ticket issuance to include return transit. A repeat of a
   * committed stop returns the original decision, also after the kill switch turned off.
   */
  suspend(generation: string, ticket: string, wakeAfterMs: number | null): Promise<boolean>;
  /** Fences a process exit and requests immediate reconciliation. */
  exited(generation: string): Promise<void>;
}

/** Pending bodies have separate bounded records. Only completed IDs can expire. */
interface Receipt {
  readonly digest: string;
  readonly committedAt?: number;
}

/** One lifecycle generation is independent of workflow revisions, claims and recovery epochs. */
interface State {
  readonly version: 1;
  readonly deployment: string;
  generation: string;
  phase: "absent" | "starting" | "running" | "stopping";
  revision: number;
  pending: number;
  receipts: number;
  ticket: { id: string; issued: number; delay?: number | null } | null;
  failures: number;
  retryAt: number;
  /** Rotate past a failed record across retries and evictions. Only a committed receipt removes it. */
  resumeAfter?: string;
}

/** The pending record that a drain is forwarding, so a failure can rotate the cursor past it. */
interface DrainCursor {
  attempting: string | undefined;
}

/** Cloudflare's per-value storage bound also leaves space for metadata. */
const bodyLimit = 96 * 1024;

/** Small bounded pages prevent a single deployment from monopolizing a probe. */
const page = 16;

const expiryTimestampDigits = 16;
const expiryKeyPrefix = "expires/";

/** The prefix of the records that wait for a committed forward. */
const pendingPrefix = "pending/";

/**
 * Canonical zero-padded KV expiry index key codec (`<prefix><16-digit-ms>/<id>`, BFT007). The
 * prefix is `expires/` unless a namespace names its own, which keeps the keys that it stored.
 */
export const ExpiryIndexKey = {
  /** Key prefix used for ascending lexicographical expiry range scans. */
  prefix: expiryKeyPrefix,

  /** Formats a deterministic lexicographically-ordered expiry index key. */
  format(expiresAtMs: number, id: string, prefix: string = expiryKeyPrefix): string {
    if (!Number.isSafeInteger(expiresAtMs) || expiresAtMs < 0) {
      throw new RangeError("Expiry timestamp must be a non-negative safe integer.");
    }
    if (id.length === 0) {
      throw new RangeError("Expiry key id must be non-empty.");
    }
    return `${prefix}${String(expiresAtMs).padStart(expiryTimestampDigits, "0")}/${id}`;
  },

  /**
   * Parses the Unix millisecond deadline from a formatted expiry index key. An earlier controller did not
   * cap the deadline, so a stored deadline above the safe-integer range reads as the cap of today.
   */
  parseTimestamp(indexKey: string, prefix: string = expiryKeyPrefix): number {
    if (!indexKey.startsWith(prefix)) {
      throw new RangeError(`Invalid expiry index key '${indexKey}'.`);
    }
    const separatorAt = prefix.length + expiryTimestampDigits;
    if (indexKey.length <= separatorAt + 1 || indexKey[separatorAt] !== "/") {
      throw new RangeError(`Invalid expiry index key '${indexKey}'.`);
    }
    const digits = indexKey.slice(prefix.length, separatorAt);
    if (!/^[0-9]+$/.test(digits)) {
      throw new RangeError(`Invalid expiry timestamp in '${indexKey}'.`);
    }
    return Math.min(Number.MAX_SAFE_INTEGER, Number(digits));
  },

  /** Extracts the trailing receipt identifier from a formatted expiry index key. */
  extractId(indexKey: string, prefix: string = expiryKeyPrefix): string {
    ExpiryIndexKey.parseTimestamp(indexKey, prefix);
    return indexKey.slice(prefix.length + expiryTimestampDigits + 1);
  },
} as const;

/** Refuse invalid configuration instead of silently weakening retention or retry bounds. */
function positive(value: number): number {
  if (!Number.isSafeInteger(value) || value < 1)
    throw new RangeError("Expected a positive integer.");
  return value;
}

/** Delays are elapsed durations. Round down to avoid extending an eligibility deadline. */
function delay(value: number): number {
  if (!Number.isFinite(value) || value < 0) throw new RangeError("Invalid wake delay.");
  return Math.min(Math.floor(value), 86_400_000 * 365);
}

/** Hash a length-delimited identity or verified body. No caller text becomes a storage path. */
async function hash(bytes: Uint8Array): Promise<string> {
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", new Uint8Array(bytes)));
  return Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

/** Hints, retries and delivery arrivals may only advance the current target. */
async function advance(tx: ControllerTransaction, at: number): Promise<void> {
  const current = await tx.getAlarm();
  if (current === null || at < current) await tx.setAlarm(at);
}

/** Creates a controller over a single transactional namespace, with no platform dependencies. */
export function createHostController(options: HostControllerOptions): HostController {
  const { deployment } = options;
  const enabled = () => options.enabled();
  const running = () => options.running();
  const now = options.now ?? Date.now;
  const pendingLimit = positive(options.maxPending ?? 64);
  const receiptLimit = positive(options.maxReceipts ?? 4096);
  const retention = positive(options.retentionMs ?? 259_200_000);
  if (!deployment.trim() || pendingLimit > receiptLimit)
    throw new TypeError("Invalid deployment or receipt bounds.");
  let active: Promise<void> | undefined;

  function transaction<T>(
    operation: (tx: ControllerTransaction, state: State) => Promise<T>,
  ): Promise<T> {
    return options.transaction(async (tx) => {
      const state: State = (await tx.get<State>("host")) ?? {
        version: 1,
        deployment,
        generation: "",
        phase: "absent",
        revision: 0,
        pending: 0,
        receipts: 0,
        ticket: null,
        failures: 0,
        retryAt: 0,
      };
      if (state.version !== 1 || state.deployment !== deployment)
        throw new Error("Incompatible host controller storage.");
      const before = JSON.stringify(state);
      const result = await operation(tx, state);
      if (JSON.stringify(state) !== before) {
        state.revision++;
        await tx.put("host", state);
      }
      return result;
    });
  }

  async function sweep(tx: ControllerTransaction, state: State): Promise<void> {
    if (state.receipts === state.pending) return;
    for (const [expiry, key] of await tx.list<string>({
      prefix: ExpiryIndexKey.prefix,
      limit: page,
    })) {
      if (ExpiryIndexKey.parseTimestamp(expiry) > now()) break;
      if (await tx.delete("receipt/" + key)) state.receipts--;
      await tx.delete(expiry);
    }
  }

  async function failed(expected: number | string, pending?: string): Promise<void> {
    await transaction(async (tx, state) => {
      if (
        !enabled() ||
        (typeof expected === "number" ? state.revision !== expected : state.generation !== expected)
      )
        return;
      if (pending !== undefined) state.resumeAfter = pending;
      state.failures = Math.min(9, state.failures + 1);
      state.retryAt = now() + Math.min(300_000, 1000 * 2 ** (state.failures - 1));
      await advance(tx, state.retryAt);
    });
  }

  async function reconcile(): Promise<void> {
    if (!enabled()) return;
    const snapshot = await transaction(async (tx, state) => {
      await sweep(tx, state);
      if (state.retryAt > now()) {
        await advance(tx, state.retryAt);
        return null;
      }
      return state;
    });
    if (snapshot === null || !enabled()) return;
    const { revision } = snapshot;
    const sampled = now();
    let plan: WakePlan;
    try {
      plan = await options.readWakePlan();
      if (plan.kind === "unavailable") throw new Error("Primary wake evidence unavailable.");
      if (plan.kind === "scheduled") delay(plan.wakeAfterMs);
      else if (plan.kind !== "ready" && plan.kind !== "idle")
        throw new Error("Invalid wake evidence.");
    } catch (error) {
      await failed(revision);
      throw error;
    }
    const start = await transaction(async (tx, state) => {
      if (!enabled() || state.revision !== revision) return null;
      const present = running();
      if (!present) {
        state.phase = "absent";
        state.ticket = null;
      }
      if (plan.kind === "scheduled") {
        const at = Math.max(now() + 1, sampled + delay(plan.wakeAfterMs));
        await advance(tx, at);
        if (state.ticket !== null && state.phase !== "stopping") state.ticket = null;
      }
      if (state.pending === 0 && plan.kind !== "ready" && state.phase !== "starting") {
        state.failures = state.retryAt = 0;
        return null;
      }
      if (state.phase === "stopping") {
        await advance(tx, now() + 1000);
        return null;
      }
      state.ticket = null;
      if (present && state.phase === "running" && state.pending === 0) return null;
      if (!present) {
        state.generation = crypto.randomUUID();
        state.phase = "starting";
        state.retryAt = now() + 30_000;
      } else if (state.phase === "absent") {
        throw new Error("Host generation unknown. Refusing to adopt an unverified process.");
      }
      return state.generation;
    });
    if (start === null || !enabled()) return;
    const cursor: DrainCursor = { attempting: undefined };
    try {
      await drain(start, cursor);
    } catch (error) {
      await failed(start, cursor.attempting);
      throw error;
    }
  }

  async function drain(start: string, cursor: DrainCursor): Promise<void> {
    await options.ensureReady(start, () =>
      transaction(
        async (_tx, state) =>
          enabled() && state.generation === start && state.phase === "starting" && !running(),
      ),
    );
    const deliveries = await transaction((tx, state) => claimPage(tx, state, start));
    for (const [pending, delivery] of deliveries) {
      if (!enabled() || !running()) return;
      cursor.attempting = pending;
      await forwardOne(start, pending, delivery);
      cursor.attempting = undefined;
    }
    await transaction(async (tx, state) => {
      if (state.generation !== start) return;
      state.retryAt = state.failures = 0;
      if (state.pending > 0) await advance(tx, now() + 1);
    });
  }

  async function claimPage(
    tx: ControllerTransaction,
    state: State,
    start: string,
  ): Promise<[string, HostDelivery][]> {
    if (!enabled() || state.generation !== start || !running() || state.phase === "stopping")
      return [];
    state.phase = "running";
    const startAfter = state.resumeAfter;
    const entries = await tx.list<HostDelivery>({
      prefix: pendingPrefix,
      limit: page,
      ...(startAfter === undefined ? {} : { startAfter }),
    });
    const remaining = Math.min(state.pending, page) - entries.size;
    if (startAfter === undefined || remaining <= 0) return Array.from(entries);
    for (const [key, value] of await tx.list<HostDelivery>({
      prefix: pendingPrefix,
      limit: remaining,
    })) {
      entries.set(key, value);
    }
    return Array.from(entries);
  }

  async function forwardOne(start: string, pending: string, delivery: HostDelivery): Promise<void> {
    const key = pending.slice(pendingPrefix.length);
    if ((await options.forward(start, key, delivery)) !== key)
      throw new Error("Missing committed ingress receipt.");
    await transaction(async (tx, state) => {
      if (state.generation !== start || state.phase !== "running") return;
      const receipt = await tx.get<Receipt>("receipt/" + key);
      if (receipt === undefined || receipt.committedAt !== undefined || !(await tx.delete(pending)))
        return;
      const committedAt = now();
      await tx.put("receipt/" + key, { digest: receipt.digest, committedAt });
      const expiresAt = Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(committedAt) + retention);
      await tx.put(ExpiryIndexKey.format(expiresAt, key), key);
      state.pending--;
      if (state.resumeAfter === pending || state.pending === 0) delete state.resumeAfter;
    });
  }

  async function armStop(
    tx: ControllerTransaction,
    issued: number,
    duration: number | null,
  ): Promise<boolean> {
    if (duration === null) {
      await tx.deleteAlarm();
      return true;
    }
    const at = issued + duration;
    if (at <= now()) return false;
    await tx.setAlarm(at);
    return true;
  }

  const idle = (): void => {
    active = undefined;
  };

  return {
    async accept(delivery) {
      if (!enabled()) return "disabled";
      if (
        [delivery.source, delivery.id, delivery.event].some(
          (value) => !/^[!-~]{1,256}$/u.test(value),
        ) ||
        delivery.body.byteLength > bodyLimit
      )
        return "invalid";
      const copy = {
        source: delivery.source,
        id: delivery.id,
        event: delivery.event,
        body: new Uint8Array(delivery.body),
      };
      const encode = new TextEncoder();
      const [key, digest] = await Promise.all([
        hash(encode.encode(JSON.stringify([deployment, copy.source, copy.id]))),
        hash(copy.body).then((body) => hash(encode.encode(JSON.stringify([copy.event, body])))),
      ]);
      return transaction(async (tx, state) => {
        if (!enabled()) return "disabled";
        await sweep(tx, state);
        const existing = await tx.get<Receipt>("receipt/" + key);
        if (existing !== undefined) return existing.digest === digest ? "duplicate" : "conflict";
        if (state.pending >= pendingLimit || state.receipts >= receiptLimit) return "overloaded";
        await tx.put("receipt/" + key, { digest });
        await tx.put(pendingPrefix + key, copy);
        state.pending++;
        state.receipts++;
        if (state.phase !== "stopping") state.ticket = null;
        await advance(tx, Math.max(now() + 1, state.retryAt));
        return "accepted";
      });
    },
    async hint(wakeAfterMs = 0) {
      const at = now() + Math.max(1, delay(wakeAfterMs));
      await transaction(async (tx, state) => {
        if (!enabled()) return;
        if (state.phase !== "stopping") state.ticket = null;
        await advance(tx, at);
      });
    },
    probe() {
      active ??= releaseWhenSettled(reconcile(), idle);
      return active;
    },
    isCurrent(generation) {
      return transaction(
        async (_tx, state) =>
          enabled() &&
          running() &&
          state.generation === generation &&
          (state.phase === "starting" || state.phase === "running"),
      );
    },
    ticket(generation) {
      return transaction(async (tx, state) => {
        if (
          !enabled() ||
          !running() ||
          state.generation !== generation ||
          state.phase !== "running"
        )
          return null;
        state.ticket = null;
        if (state.pending !== 0 || state.retryAt > now()) {
          await advance(tx, Math.max(now() + 1, state.retryAt));
          return null;
        }
        state.ticket = { id: crypto.randomUUID(), issued: now() };
        return state.ticket.id;
      });
    },
    suspend(generation, ticket, wakeAfterMs) {
      const duration = wakeAfterMs === null ? null : delay(wakeAfterMs);
      return transaction(async (tx, state) => {
        if (state.generation !== generation || state.ticket === null || state.ticket.id !== ticket)
          return false;
        if (state.phase === "stopping") return state.ticket.delay === duration;
        if (!enabled() || !running()) return false;
        if (state.phase !== "running" || state.pending !== 0 || duration === 0) {
          state.ticket = null;
          return false;
        }
        if (!(await armStop(tx, state.ticket.issued, duration))) {
          state.ticket = null;
          return false;
        }
        state.phase = "stopping";
        state.ticket.delay = duration;
        return true;
      });
    },
    async exited(generation) {
      await transaction(async (tx, state) => {
        if (state.generation !== generation || state.phase === "absent" || running()) return;
        if (state.phase === "starting") state.retryAt = 0;
        state.phase = "absent";
        state.ticket = null;
        if (enabled()) await advance(tx, Math.max(now() + 1, state.retryAt));
      });
    },
  };
}
