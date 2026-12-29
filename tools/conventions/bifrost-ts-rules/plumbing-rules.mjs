/**
 * The plumbing rules, resolved by static type.
 *
 * BFT002: a call of `WorkerJob.run`, or of a worker callback that records or ends an attempt, lies inside
 * the callback of `AttemptController.runFenced` or inside `AttemptController`.
 *
 * BFT006, AbortSignalOwnership: outside `bindAbort` and `linkAbortController`, no `addEventListener` or
 * `removeEventListener` on an `AbortSignal`, no `abort` listener on a plain `EventTarget`, no
 * `addAbortListener`, `once` or `on` of `node:events` for an abort, and no assignment to its `onabort`.
 *
 * BFT007, CanonicalTransportAndExpiryKeys: outside `verifyTransport` and `verifyFetchTransport`, no
 * enumeration of `transportHeaders` and no `verifyTransport` call with a header bag that is not the
 * `IncomingHttpHeaders` of HTTP/2 or that is an object literal; outside `ExpiryIndexKey`, no string slice that
 * starts at a literal offset of 2 or more, or that has a negative literal start and a literal end.
 *
 * BFT008, UniversalLifecycleAndRetryCeremonyRule: outside the scope owners, no `try`/`finally`, no
 * `finally(...)` on a promise, and no `for`, `while` or `do` loop that holds a `try`/`catch` whose `catch`
 * lets the loop go on, or a `catch(...)` on a promise.
 */
import { inOwner, members, owners, scopeOwners } from "./owners.mjs";
import { alwaysLeaves, ancestorInCallable, breaksTo, isCountedLoop, isFunctionLiteral, unwrap } from "./syntax.mjs";
import {
  aliasTarget,
  isOpaqueValue,
  isString,
  isThenable,
  literalText,
  memberResolvesTo,
  typedMember,
  typedMethod,
  typeIs,
  typeIsExactly,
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

/** The functions of `node:events` that listen on a target that they take as an argument. */
const eventHelpers = new Set(["addAbortListener", "once", "on"]);

/** The declaration file of `node:events` in the types of Node. */
const eventsModule = /[\\/]@types[\\/]node[\\/]events\.d\.ts$/;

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
  const call = fence && typedMethod(facts, fence);
  if (call?.name !== "runFenced" || !selects(ts, call.args[0], parent)) return false;
  return isOpaqueValue(facts, call.receiver) || memberResolvesTo(facts, call, members.runFenced);
}

/** True when the expression is the callback, or a conditional with the callback as one of its results. */
function selects(ts, expression, callback) {
  if (expression === undefined) return false;
  const value = unwrap(ts, expression);
  if (!ts.isConditionalExpression(value)) return value === callback;
  return selects(ts, value.whenTrue, callback) || selects(ts, value.whenFalse, callback);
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

/** True when the receiver is an `AbortSignal`, or the event is `abort` and the receiver could be one. */
function isAbortTarget(context, call) {
  if (valueIs(context.facts, call.receiver, "abortSignal")) {
    return true;
  }
  return literalText(context.facts, call.args[0]) === "abort" && couldBeSignal(context, call.receiver);
}

/** True for an untyped value and for a value typed as the plain platform `EventTarget`. */
function couldBeSignal(context, expression) {
  const inner = unwrap(context.ts, expression);
  return isOpaqueValue(context.facts, inner) || typeIsExactly(context.facts, inner, "eventTarget");
}

/** BFT006 for `addAbortListener(signal, ...)`, `once(signal, "abort")` and `on(signal, "abort")`. */
export function abortHelper(context, node) {
  const name = eventHelperName(context, node);
  if (name === undefined || inOwner(context, node, owners.bindAbort, owners.linkAbort)) {
    return;
  }
  if (!listensForAbort(context, name, node.arguments)) {
    return;
  }
  context.report(
    "BFT006",
    node,
    `'${node.expression.getText()}(...)' of node:events listens on an AbortSignal outside its scope owners; use bindAbort or linkAbortController.`,
  );
}

/** Gives the declared name of a called `node:events` helper, under any local name, or `undefined`. */
function eventHelperName(context, node) {
  const declaration = context.facts.checker.getResolvedSignature(node)?.declaration;
  if (declaration === undefined || !eventsModule.test(declaration.getSourceFile().fileName)) {
    return undefined;
  }
  const name = declaration.name?.getText();
  return eventHelpers.has(name) ? name : undefined;
}

/** True when the arguments of a helper name an abort signal and, for `once` and `on`, the `abort` event. */
function listensForAbort(context, name, args) {
  const [target, event] = args;
  if (target === undefined) return false;
  if (name === "addAbortListener") return true;
  if (literalText(context.facts, event) !== "abort") return false;
  return valueIs(context.facts, target, "abortSignal") || couldBeSignal(context, target);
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

/**
 * A `verifyTransport` call whose headers are not the `IncomingHttpHeaders` of an HTTP/2 request. A declared
 * type proves nothing about an object literal, so the argument is followed through its const aliases.
 */
function headerBagVerify(context, node) {
  const { ts, facts } = context;
  const headers = node.arguments[1];
  if (headers === undefined || inTransportOwner(context, node)) return undefined;
  if (!valueIsExport(facts, node.expression, members.verifyTransport)) return undefined;
  const type = facts.checker.getTypeAtLocation(unwrap(ts, headers));
  const built = ts.isObjectLiteralExpression(aliasTarget(facts, headers));
  return typeIs(facts, type, "incomingHeaders") && !built ? undefined : headerBagMessage;
}

/** BFT007 for `for (... in transportHeaders)`. */
export function headerBagForIn(context, node) {
  if (!isTransportHeaders(context, node.expression) || inTransportOwner(context, node)) {
    return;
  }
  context.report("BFT007", node, headerBagMessage);
}

/** A string slice by hard-coded offsets: past a key prefix, or a fixed-width field counted from the end. */
function magicSlice(context, node) {
  const { call } = context;
  if (call === undefined || !sliceMethods.has(call.name) || !hasMagicOffsets(context.facts, call.args)) {
    return undefined;
  }
  if (inOwner(context, node, owners.expiryKey) || !isSlicedString(context, call)) {
    return undefined;
  }
  return `Magic-offset '${call.receiver.getText()}.${call.name}(${call.args.map((item) => item.getText()).join(", ")})' hard-codes the layout of a key; parse expiry keys with ExpiryIndexKey, or slice by the length of the named prefix.`;
}

/**
 * True when the start is a numeric literal of 2 or more, or a negative one with a literal end. One negative
 * argument, as in `slice(-4)`, takes a suffix and is legal.
 */
function hasMagicOffsets(facts, args) {
  const start = literalNumber(facts, args[0]);
  if (start === undefined) return false;
  return start >= 2 || (start < 0 && literalNumber(facts, args[1]) !== undefined);
}

/** Gives the value of an argument whose static type is one number literal, or `undefined`. */
function literalNumber(facts, argument) {
  if (argument === undefined) return undefined;
  const type = facts.checker.getTypeAtLocation(unwrap(facts.ts, argument));
  return type.isNumberLiteral() ? type.value : undefined;
}

/** True for a string receiver. An untyped receiver counts only with two literal offsets, as in `slice(7, 23)`. */
function isSlicedString(context, call) {
  if (!isOpaqueValue(context.facts, call.receiver)) {
    return isString(context.facts, call.receiver);
  }
  return literalNumber(context.facts, call.args[1]) !== undefined;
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

/**
 * True when the `try` lies in a `for`, `while` or `do` loop of the same callable and its `catch` can go on. A
 * `break` to a label between the loop and the `try` stays in the loop.
 */
function retries(context, node) {
  const { ts } = context;
  const caught = node.catchClause.block;
  const loop = ancestorInCallable(ts, node, (ancestor) => isCountedLoop(ts, ancestor));
  if (loop === undefined) {
    return false;
  }
  const target = ancestorInCallable(ts, node, (ancestor) => ancestor === loop || isBreakTarget(ts, ancestor, caught));
  return target !== loop || !alwaysLeaves(ts, caught, { breakable: false, continueLeaves: false });
}

/** True for a labeled statement that a `break` inside the node ends. */
function isBreakTarget(ts, statement, node) {
  return ts.isLabeledStatement(statement) && breaksTo(ts, node, statement.label.text);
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
