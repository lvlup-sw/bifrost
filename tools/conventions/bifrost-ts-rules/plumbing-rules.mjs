/**
 * The plumbing rules, resolved by static type.
 *
 * BFT002: a call of `WorkerJob.run`, or of a worker callback that records or ends an attempt, lies inside
 * the callback of `AttemptController.runFenced` or inside `AttemptController`.
 *
 * BFT006, AbortSignalOwnership: outside `bindAbort` and `linkAbortController`, no `addEventListener` or
 * `removeEventListener` on an `AbortSignal`, and no assignment to its `onabort`.
 *
 * BFT007, CanonicalTransportAndExpiryKeys: outside `verifyTransport` and `verifyFetchTransport`, no
 * enumeration of `transportHeaders` and no `verifyTransport` call with a header bag that is not the
 * `IncomingHttpHeaders` of HTTP/2; outside `ExpiryIndexKey`, no string slice that starts at a literal offset
 * of 2 or more.
 *
 * BFT008, UniversalLifecycleAndRetryCeremonyRule: outside the scope owners, no `try`/`finally`, no
 * `finally(...)` on a promise, and no `for`, `while` or `do` loop that holds a `try`/`catch` whose `catch`
 * lets the loop go on, or a `catch(...)` on a promise.
 */
import { inOwner, members, owners, scopeOwners } from "./owners.mjs";
import { alwaysLeaves, ancestorInCallable, isCountedLoop, isFunctionLiteral, unwrap } from "./syntax.mjs";
import {
  isOpaqueValue,
  isString,
  isThenable,
  literalText,
  memberResolvesTo,
  typedMember,
  typedMethod,
  typeIs,
  valueIs,
  valueIsExport,
} from "./types.mjs";

/** The names that mark an untyped value as a job or as a worker callback channel. */
const jobNames = /(?:^|\.)job$/;
const callbackNames = /(?:^|\.)(?:callbacks|transport|client)$/;
const signalNames = /(?:^|\.)(?:signal|abortSignal|cancelled)$/i;

/** The worker callbacks that record or end an attempt. */
const callbackMethods = new Set(["recordEffect", "recordMemo", "completeAttempt", "failAttempt"]);

/** The methods that attach or detach a listener of an event target. */
const eventTargetMethods = new Set(["addEventListener", "removeEventListener"]);

/** The methods that enumerate the members of an object. */
const enumerators = new Set(["values", "keys", "entries"]);

/** The methods that cut a string by offsets. */
const sliceMethods = new Set(["slice", "substring", "substr"]);

/** BFT002 for a call. */
export function unfencedAttempt(context, node) {
  const { call } = context;
  if (call === undefined || !isAttemptCall(context, call)) {
    return;
  }
  if (inOwner(context, node, owners.attempt) || insideRunFenced(context, node)) {
    return;
  }
  context.report(
    "BFT002",
    node,
    `Calling '${call.receiver.getText()}.${call.name}(...)' outside AttemptController.runFenced misses pre/post-await lease fences.`,
  );
}

/** True for `WorkerJob.run` by declaration, for `job.run` on an untyped value, and for a worker callback. */
function isAttemptCall(context, call) {
  if (callbackMethods.has(call.name)) {
    return callbackNames.test(call.receiver.getText());
  }
  if (call.name !== "run") {
    return false;
  }
  if (isOpaqueValue(context.facts, call.receiver)) {
    return jobNames.test(unwrap(context.ts, call.receiver).getText());
  }
  return memberResolvesTo(context.facts, call, members.jobRun);
}

/** Only the operation callback is fenced. An eager argument or an unrelated nested callback is outside. */
function insideRunFenced(context, node) {
  const { ts, facts } = context;
  let parent = node.parent;
  while (parent && !isFunctionLiteral(ts, parent)) {
    if (ts.isFunctionLike(parent)) return false;
    parent = parent.parent;
  }
  if (!parent) return false;
  const fence = ancestorInCallable(ts, parent, (item) => ts.isCallExpression(item));
  if (!fence || !fence.arguments[0] || unwrap(ts, fence.arguments[0]) !== parent) return false;
  const call = typedMethod(facts, fence);
  if (call?.name !== "runFenced") return false;
  return isOpaqueValue(facts, call.receiver) || memberResolvesTo(facts, call, members.runFenced);
}

/** BFT006 for a call. */
export function abortListener(context, node) {
  const { call } = context;
  if (call === undefined || !eventTargetMethods.has(call.name)) {
    return;
  }
  if (inOwner(context, node, owners.bindAbort, owners.linkAbort) || !isAbortTarget(context, call)) {
    return;
  }
  context.report(
    "BFT006",
    node,
    `Raw '${call.receiver.getText()}.${call.name}(...)' on an AbortSignal races a signal that is already aborted and leaks the listener; use bindAbort or linkAbortController.`,
  );
}

/** True when the receiver is an `AbortSignal`, or is untyped and the event is `abort`. */
function isAbortTarget(context, call) {
  if (valueIs(context.facts, call.receiver, "abortSignal")) {
    return true;
  }
  const abort = literalText(context.facts, call.args[0]) === "abort";
  return abort && isOpaqueValue(context.facts, unwrap(context.ts, call.receiver));
}

/** BFT006 for an assignment to `onabort`. */
export function abortHandlerAssignment(context, node) {
  const { ts } = context;
  if (!ts.isAssignmentOperator(node.operatorToken.kind)) return;
  const target = typedMember(context.facts, node.left);
  if (target?.name !== "onabort" || inOwner(context, node, owners.bindAbort, owners.linkAbort)) {
    return;
  }
  if (!valueIs(context.facts, target.receiver, "abortSignal", signalNames)) {
    return;
  }
  context.report(
    "BFT006",
    node,
    `Assigning '${node.left.getText()}' attaches an abort listener without a scope; use bindAbort or linkAbortController.`,
  );
}

/** BFT007 for a call: a header-bag enumeration, a `verifyTransport` call with a bag, or a magic slice. */
export function transportAndExpiryCall(context, node) {
  const message = headerBagLoop(context, node) ?? headerBagVerify(context, node) ?? magicSlice(context, node);
  if (message !== undefined) {
    context.report("BFT007", node, message);
  }
}

/** `Object.values(transportHeaders)` and its siblings. */
function headerBagLoop(context, node) {
  const { call } = context;
  if (call === undefined || !enumerators.has(call.name) || !valueIs(context.facts, call.receiver, "objectConstructor", /^Object$/)) {
    return undefined;
  }
  const subject = call.args[0];
  if (subject === undefined || !isTransportHeaders(context, subject) || inTransportOwner(context, node)) {
    return undefined;
  }
  return headerBagMessage;
}

/** The text of a header-bag finding. */
const headerBagMessage =
  "A hand-built bag of the transport headers repeats verifyFetchTransport; pass the Fetch Headers to verifyFetchTransport.";

/** True when the node lies inside `verifyTransport` or `verifyFetchTransport`. */
function inTransportOwner(context, node) {
  return inOwner(context, node, owners.verifyTransport, owners.verifyFetchTransport);
}

/** True when the expression is the `transportHeaders` of the wire module, under any local name. */
function isTransportHeaders(context, expression) {
  return valueIsExport(context.facts, expression, members.transportHeaders);
}

/** A `verifyTransport` call whose headers are not the `IncomingHttpHeaders` of an HTTP/2 request. */
function headerBagVerify(context, node) {
  const { ts, facts } = context;
  const headers = node.arguments[1];
  if (headers === undefined || inTransportOwner(context, node)) return undefined;
  if (!valueIsExport(facts, node.expression, members.verifyTransport)) return undefined;
  const type = facts.checker.getTypeAtLocation(unwrap(ts, headers));
  return typeIs(facts, type, "incomingHeaders") ? undefined : headerBagMessage;
}

/** BFT007 for `for (... in transportHeaders)`. */
export function headerBagForIn(context, node) {
  if (!isTransportHeaders(context, node.expression) || inTransportOwner(context, node)) {
    return;
  }
  context.report("BFT007", node, headerBagMessage);
}

/** A string slice that starts at a literal offset of 2 or more: the length of a key prefix, hard-coded. */
function magicSlice(context, node) {
  const { call } = context;
  if (call === undefined || !sliceMethods.has(call.name) || !startsPastPrefix(context.facts, call.args)) {
    return undefined;
  }
  if (inOwner(context, node, owners.expiryKey) || !isSlicedString(context, call)) {
    return undefined;
  }
  return `Magic-offset '${call.receiver.getText()}.${call.name}(${call.args.map((item) => item.getText()).join(", ")})' hard-codes the length of a key prefix; parse expiry keys with ExpiryIndexKey, or slice by the length of the named prefix.`;
}

/** True when the first argument is a numeric literal of 2 or more. */
function startsPastPrefix(facts, args) {
  if (args[0] === undefined) return false;
  const start = unwrap(facts.ts, args[0]);
  const type = facts.checker.getTypeAtLocation(start);
  return type.isNumberLiteral() && type.value >= 2;
}

/** True for a string receiver. An untyped receiver counts only with two literal offsets, as in `slice(7, 23)`. */
function isSlicedString(context, call) {
  if (!isOpaqueValue(context.facts, call.receiver)) {
    return isString(context.facts, call.receiver);
  }
  return call.args[1] !== undefined && context.facts.checker.getTypeAtLocation(call.args[1]).isNumberLiteral();
}

/** BFT008 for a `try` statement: a `finally`, or a `catch` that lets a loop go on. */
export function lifecycleTry(context, node) {
  if (node.finallyBlock !== undefined && !inOwner(context, node, ...scopeOwners)) {
    context.report(
      "BFT008",
      node,
      "An inline 'try'/'finally' is ad-hoc teardown; hold the resource in a canonical scope helper (bindAbort, linkAbortController, bindSessionListener) or a 'using' declaration.",
      "teardown",
    );
  }
  if (node.catchClause !== undefined && retries(context, node)) {
    context.report(
      "BFT008",
      node,
      "A 'try'/'catch' that lets its loop go on is an inline retry; move the attempt to a canonical retry helper, so the loop holds no error handling.",
      "retry",
    );
  }
}

/** True when the `try` lies in a `for`, `while` or `do` loop of the same callable and its `catch` can go on. */
function retries(context, node) {
  const { ts } = context;
  if (ancestorInCallable(ts, node, (ancestor) => isCountedLoop(ts, ancestor)) === undefined) {
    return false;
  }
  return !alwaysLeaves(ts, node.catchClause.block, { breakable: false, continueLeaves: false });
}

/** BFT008 for a call: `finally(...)` on a promise, or `catch(...)` on a promise inside a loop. */
export function lifecycleCall(context, node) {
  const { call } = context;
  if (call === undefined || call.args.length === 0) {
    return;
  }
  const clause = promiseCeremony(context, node, call);
  if (clause === undefined || !isThenable(context.facts, call.receiver)) {
    return;
  }
  context.report("BFT008", call.nameNode, ceremonyMessages[clause], clause);
}

/** The text of each promise finding. */
const ceremonyMessages = {
  teardown:
    "A 'finally(...)' on a promise is ad-hoc teardown; hold the resource in a canonical scope helper (bindAbort, linkAbortController, bindSessionListener) or a 'using' declaration.",
  retry:
    "A 'catch(...)' on a promise inside a loop is an inline retry; move the attempt to a canonical retry helper, so the loop holds no error handling.",
};

/** Names the clause of a promise call: `teardown` for `finally`, `retry` for `catch` in a loop. */
function promiseCeremony(context, node, call) {
  const { ts } = context;
  if (call.name === "finally") {
    return inOwner(context, node, ...scopeOwners, owners.settlement) ? undefined : "teardown";
  }
  if (call.name !== "catch") return undefined;
  const loop = ancestorInCallable(ts, node, (ancestor) => isCountedLoop(ts, ancestor));
  return loop === undefined ? undefined : "retry";
}

/** The guarded types that a cast must not erase. */
const guardedTypes = ["readable", "http2Session", "abortSignal", "bytes", "bufferConstructor", "stringDecoder"];

/**
 * BFT000 for a type erasure: a cast of a stream, a session or an abort signal to `any` or `unknown`, or a
 * variable of such a type that takes one. The typed rules read the static type, so the cast would switch
 * them off for the value.
 */
export function guardedTypeErasure(context, node) {
  const { ts, facts } = context;
  const source = ts.isVariableDeclaration(node) ? node.initializer : node.expression;
  if (node.type === undefined || source === undefined || !isOpaqueType(context, node.type)) {
    return;
  }
  const type = facts.checker.getTypeAtLocation(unwrap(ts, source));
  if (!guardedTypes.some((key) => typeIs(facts, type, key))) {
    return;
  }
  context.report(
    "BFT000",
    node,
    `Casting '${unwrap(ts, source).getText()}' to an untyped value hides it from the typed rules; keep its static type.`,
    "type-erasure",
  );
}

/** True for the type nodes `any` and `unknown`. */
function isOpaqueType(context, typeNode) {
  return isOpaqueValue(context.facts, typeNode);
}
