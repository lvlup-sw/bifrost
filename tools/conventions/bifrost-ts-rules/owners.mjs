/**
 * The canonical owners of the typed rules. An owner is one declaration at module level of one file of
 * `contracts/sdk/src/`: the name alone is not enough, so a class with the name of an owner in another file
 * is not an owner. No rule has another exemption.
 */
import { moduleLevelName } from "./syntax.mjs";

const wire = "contracts/sdk/src/wire.ts";
const worker = "contracts/sdk/src/worker.ts";
const handler = "contracts/sdk/src/handler.ts";
const transport = "contracts/sdk/src/transport.ts";
const controller = "contracts/sdk/src/controller.ts";

/** Each owner by the role that the rules name. */
export const owners = Object.freeze({
  settlement: { file: "contracts/sdk/src/lifecycle.ts", name: "releaseWhenSettled" },
  reader: { file: wire, name: "BoundedUtf8StreamReader" },
  responder: { file: worker, name: "Http2Responder" },
  attempt: { file: handler, name: "AttemptController" },
  sessionListener: { file: transport, name: "bindSessionListener" },
  bindAbort: { file: wire, name: "bindAbort" },
  linkAbort: { file: wire, name: "linkAbortController" },
  verifyTransport: { file: wire, name: "verifyTransport" },
  verifyFetchTransport: { file: wire, name: "verifyFetchTransport" },
  expiryKey: { file: controller, name: "ExpiryIndexKey" },
});

/** The members and exports that a rule resolves by declaration. */
export const members = Object.freeze({
  jobRun: { file: handler, name: "run", container: "WorkerJob" },
  runFenced: { file: handler, name: "runFenced", container: "AttemptController" },
  transportHeaders: { file: wire, name: "transportHeaders" },
  verifyTransport: { file: wire, name: "verifyTransport" },
});

/** The owners that may hold a scope with teardown (BFT008). */
export const scopeOwners = Object.freeze([
  owners.bindAbort,
  owners.linkAbort,
  owners.reader,
  owners.responder,
  owners.attempt,
  owners.sessionListener,
]);

/** True when the node lies inside one of the given owners. */
export function inOwner(context, node, ...allowed) {
  const candidates = allowed.filter((owner) => owner.file === context.file);
  if (candidates.length === 0) {
    return false;
  }
  const name = moduleLevelName(context.ts, node);
  return candidates.some((owner) => owner.name === name);
}
