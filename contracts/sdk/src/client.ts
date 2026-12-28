import type { SecureClientSessionOptions } from "node:http2";
import {
  ApprovalDecisionReceiptV1Schema,
  ApprovalDecisionRequestV1Schema,
  DeploymentRegisterRequestV1Schema,
  DeploymentStatusV1Schema,
  ProgramActivateRequestV1Schema,
  ProgramActivationReceiptV1Schema,
  ProgramPublishReceiptV1Schema,
  ProgramPublishRequestV1Schema,
  ProgramRetireRequestV1Schema,
  RunAbandonReceiptV1Schema,
  RunAbandonRequestV1Schema,
  RunMigrateReceiptV1Schema,
  RunMigrateRequestV1Schema,
  SchemaAdapterPublishRequestV1Schema,
  SchemaAdapterReceiptV1Schema,
  WorkflowSignalRequestV1Schema,
  WorkflowSnapshotV1Schema,
  WorkflowStartRequestV1Schema,
  type ApprovalDecisionReceiptV1,
  type ApprovalDecisionRequestV1,
  type DeploymentRegisterRequestV1,
  type DeploymentStatusV1,
  type ProgramActivateRequestV1,
  type ProgramActivationReceiptV1,
  type ProgramPublishReceiptV1,
  type ProgramPublishRequestV1,
  type ProgramRetireRequestV1,
  type RunAbandonReceiptV1,
  type RunAbandonRequestV1,
  type RunMigrateReceiptV1,
  type RunMigrateRequestV1,
  type SchemaAdapterPublishRequestV1,
  type SchemaAdapterReceiptV1,
  type ServerCommitDispositionV1,
  type WorkflowRunStatusV1,
  type WorkflowSignalRequestV1,
  type WorkflowSnapshotV1,
  type WorkflowStartRequestV1,
} from "@lvlup-sw/bifrost-contracts/platform";
import type { CanonicalProgram } from "./canonical.js";
import { Http2Peer } from "./transport.js";
import {
  BoundedUtf8StreamReader,
  routePath,
  transportHeaders,
  type TransportReply,
} from "./wire.js";

/** Options of a client. */
export interface ClientOptions {
  /** The address of `Bifrost.Server`. */
  readonly url: string | URL;

  /** The API prefix of the server. The default is `bifrost/v1`. */
  readonly apiPrefix?: string;

  /** The tenant header, for a server that takes the tenant from it. */
  readonly tenant?: string;

  /** A bearer token. The server takes the actor, the grants and maybe the tenant from it. */
  readonly bearerToken?: string;

  /** More headers for each request, with lowercase names. */
  readonly headers?: Readonly<Record<string, string>>;

  /** TLS settings of a `https:` server, for example a client certificate. */
  readonly tls?: SecureClientSessionOptions;
}

/** A parser of one answer body: a schema of the contracts package. */
interface AnswerSchema<T> {
  parse(value: unknown): T;
}

/** The server refused or failed a request. */
export class BifrostRequestError extends Error {
  /** The HTTP status. */
  readonly status: number;

  /** The body of the answer, as text. */
  readonly body: string;

  /** Creates the error for one answer. */
  constructor(method: string, path: string, status: number, body: string) {
    super(`${method} ${path} failed with HTTP ${status}${body.length > 0 ? `: ${body}` : ""}.`);
    this.name = "BifrostRequestError";
    this.status = status;
    this.body = body;
  }
}

/**
 * Tells, for each status of a run, whether the run has stopped moving on its own: it ended, or it waits for an
 * operator. The table names every status of the contracts package, so a new status fails the build of the SDK until
 * this table decides it (U-19).
 */
const settledStatuses = {
  Running: false,
  Waiting: false,
  Paused: true,
  ReviewRequired: true,
  Succeeded: true,
  Failed: true,
  Cancelled: true,
} as const satisfies Readonly<Record<WorkflowRunStatusV1, boolean>>;

/** One handler for each status of a run. A new status is a missing member, so the build of each caller fails. */
export type RunStatusHandlers<T> = {
  readonly [Status in WorkflowRunStatusV1]: (snapshot: WorkflowSnapshotV1) => T;
};

/** One handler for each disposition of a receipt: the first commit, or a repeat that returns the first result. */
export type DispositionHandlers<T> = {
  readonly [Disposition in ServerCommitDispositionV1]: () => T;
};

/** Tells whether a run has stopped moving on its own: it ended, or it waits for an operator. */
export function isSettled(snapshot: WorkflowSnapshotV1): boolean {
  return settledStatuses[snapshot.status];
}

/** Calls the handler of the status of a run. Each status has its own handler, and there is no fallback. */
export function matchRunStatus<T>(snapshot: WorkflowSnapshotV1, handlers: RunStatusHandlers<T>): T {
  return handlers[snapshot.status](snapshot);
}

/** Calls the handler of the disposition of a receipt. Each disposition has its own handler, and there is no fallback. */
export function matchDisposition<T>(
  disposition: ServerCommitDispositionV1,
  handlers: DispositionHandlers<T>,
): T {
  switch (disposition) {
    case "Committed":
      return handlers.Committed();
    case "Duplicate":
      return handlers.Duplicate();
    default:
      return unreachable(disposition);
  }
}

/** Fails the build when a closed set gains a member that a switch does not handle. */
function unreachable(value: never): never {
  throw new TypeError(`Unhandled closed value ${JSON.stringify(value)}.`);
}

/** A program to publish: the output of `defineService`, or a publish request. */
export type PublishedProgram = CanonicalProgram | ProgramPublishRequestV1;

/**
 * An HTTP/2 client of `Bifrost.Server`. It publishes, activates and retires programs,
 * starts and signals runs, decides approvals and registers deployments. Each request
 * body and each answer is checked with the schema of the contracts package.
 *
 * A repeated delivery returns the first result: the same `operationKey` of a start,
 * `deduplicationId` of a signal, `decisionId` of an approval or bytes of a program.
 */
export class BifrostClient {
  /** The connection to the server. */
  private readonly peer: Http2Peer;

  /** The options. */
  private readonly options: ClientOptions;

  /** Creates the client. */
  constructor(options: ClientOptions) {
    this.options = options;
    this.peer = new Http2Peer(new URL(options.url), options.tls);
  }

  /** Publishes a program. The server stores its exact bytes under their digest. */
  publishProgram(program: PublishedProgram): Promise<ProgramPublishReceiptV1> {
    const request: ProgramPublishRequestV1 =
      "text" in program && typeof program.text === "string"
        ? { format: 4, digest: program.digest, document: program.text }
        : (program as ProgramPublishRequestV1);
    return this.send(
      "POST",
      "programs:publish",
      ProgramPublishRequestV1Schema.parse(request),
      ProgramPublishReceiptV1Schema,
    );
  }

  /** Makes a published program the active program of its service. */
  activateProgram(request: ProgramActivateRequestV1): Promise<ProgramActivationReceiptV1> {
    return this.send(
      "POST",
      "programs:activate",
      ProgramActivateRequestV1Schema.parse(request),
      ProgramActivationReceiptV1Schema,
    );
  }

  /** Retires a program, which then accepts no new start. */
  async retireProgram(request: ProgramRetireRequestV1): Promise<void> {
    await this.send(
      "POST",
      "programs:retire",
      ProgramRetireRequestV1Schema.parse(request),
      undefined,
    );
  }

  /** Starts a run, or returns the run of an earlier start with the same `operationKey`. */
  startWorkflow(request: WorkflowStartRequestV1): Promise<WorkflowSnapshotV1> {
    return this.send(
      "POST",
      "workflows:start",
      WorkflowStartRequestV1Schema.parse(request),
      WorkflowSnapshotV1Schema,
    );
  }

  /** Delivers a signal to a run. A repeat of the same `deduplicationId` changes nothing. */
  signalWorkflow(request: WorkflowSignalRequestV1): Promise<WorkflowSnapshotV1> {
    return this.send(
      "POST",
      "workflows:signal",
      WorkflowSignalRequestV1Schema.parse(request),
      WorkflowSnapshotV1Schema,
    );
  }

  /** Decides an approval. The same decision again returns the first receipt, as a duplicate. */
  decideApproval(
    approvalId: string,
    request: ApprovalDecisionRequestV1,
  ): Promise<ApprovalDecisionReceiptV1> {
    return this.send(
      "POST",
      `approvals/${encodeURIComponent(approvalId)}/decisions`,
      ApprovalDecisionRequestV1Schema.parse(request),
      ApprovalDecisionReceiptV1Schema,
    );
  }

  /** Reads the committed state of a run, or gives `undefined` when there is no run. */
  async readWorkflow(
    workflowName: string,
    workflowVersion: number,
    scope: string,
  ): Promise<WorkflowSnapshotV1 | undefined> {
    const route = `workflows/${encodeURIComponent(workflowName)}/${workflowVersion}:query?scope=${encodeURIComponent(scope)}`;
    try {
      return await this.send("GET", route, undefined, WorkflowSnapshotV1Schema);
    } catch (error) {
      if (error instanceof BifrostRequestError && error.status === 404) {
        return undefined;
      }
      throw error;
    }
  }

  /** Waits until a run is no longer running and gives its state. */
  attachWorkflow(
    workflowName: string,
    workflowVersion: number,
    scope: string,
  ): Promise<WorkflowSnapshotV1> {
    const route = `workflows/${encodeURIComponent(workflowName)}/${workflowVersion}:attach?scope=${encodeURIComponent(scope)}`;
    return this.send("GET", route, undefined, WorkflowSnapshotV1Schema);
  }

  /**
   * Moves a run in review to the run migration that a published program declares. The run gets a new generation. A
   * repeat of the same command returns the first receipt.
   */
  migrateRun(request: RunMigrateRequestV1): Promise<RunMigrateReceiptV1> {
    return this.send(
      "POST",
      "workflows:migrate",
      RunMigrateRequestV1Schema.parse(request),
      RunMigrateReceiptV1Schema,
    );
  }

  /** Abandons a run in review and releases its parent. A repeat of the same command returns the first receipt. */
  abandonRun(request: RunAbandonRequestV1): Promise<RunAbandonReceiptV1> {
    return this.send(
      "POST",
      "workflows:abandon",
      RunAbandonRequestV1Schema.parse(request),
      RunAbandonReceiptV1Schema,
    );
  }

  /** Publishes a schema adapter. The same adapter again returns a duplicate receipt. */
  publishAdapter(request: SchemaAdapterPublishRequestV1): Promise<SchemaAdapterReceiptV1> {
    return this.send(
      "POST",
      "adapters:publish",
      SchemaAdapterPublishRequestV1Schema.parse(request),
      SchemaAdapterReceiptV1Schema,
    );
  }

  /** Registers a worker deployment. The server reads its discovery manifest. */
  registerDeployment(request: DeploymentRegisterRequestV1): Promise<DeploymentStatusV1> {
    return this.send(
      "POST",
      "deployments",
      DeploymentRegisterRequestV1Schema.parse(request),
      DeploymentStatusV1Schema,
    );
  }

  /** Closes the connection. */
  close(): void {
    this.peer.close();
  }

  /** Sends one request, refuses a status that is not 2xx and parses the answer. */
  private async send<T>(
    method: string,
    route: string,
    body: unknown,
    schema: AnswerSchema<T> | undefined,
  ): Promise<T> {
    const path = routePath(this.peer.origin, this.options.apiPrefix ?? "bifrost/v1", route);
    const headers: Record<string, string> = { ...this.options.headers };
    if (this.options.tenant !== undefined) {
      headers[transportHeaders.tenant] = this.options.tenant;
    }
    if (this.options.bearerToken !== undefined) {
      headers["authorization"] = `Bearer ${this.options.bearerToken}`;
    }
    const bytes = body === undefined ? undefined : Buffer.from(JSON.stringify(body), "utf8");
    const reply: TransportReply = await this.peer.request(method, path, bytes, headers);
    const text = BoundedUtf8StreamReader.decodeUtf8Text(reply.body);
    if (reply.status < 200 || reply.status > 299) {
      throw new BifrostRequestError(method, path, reply.status, text);
    }
    return schema === undefined ? (undefined as T) : schema.parse(JSON.parse(text) as unknown);
  }
}
