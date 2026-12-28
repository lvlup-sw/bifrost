/**
 * The stream rules, resolved by static type.
 *
 * BFT001: outside `BoundedUtf8StreamReader`, no `data` or `readable` listener on a `Readable` (which
 * includes each HTTP/2 stream), no `Buffer.concat`, no UTF-8 `toString` of a `Buffer`, no
 * `new StringDecoder(...)` and no streaming `TextDecoder.decode(..., { stream })`.
 *
 * BFT003: outside `bindSessionListener`, no listener on an `Http2Session` (client or server). The listener
 * methods of an event emitter ignore a third argument, so an options object with a signal detaches nothing.
 *
 * BFT004: outside `Http2Responder`, no `respond` on an HTTP/2 stream; outside `Http2Responder` and
 * `BoundedUtf8StreamReader`, no `end` or `close` on an HTTP/2 stream and no `for await` over a `Readable`
 * or over chunks of `Buffer` or `Uint8Array`; outside `BoundedUtf8StreamReader`, no
 * `iterator({ destroyOnReturn })`.
 */
import { inOwner, owners } from "./owners.mjs";
import { literalText, typeIs, valueIs } from "./types.mjs";

/** The methods that attach a listener to an event emitter. */
const listenerMethods = new Set(["on", "once", "addListener", "prependListener", "prependOnceListener"]);

/** The events that hand out the bytes of a stream. */
const readEvents = new Set(["data", "readable"]);

/** The names that mark an untyped value as a stream, a session or a chunk. */
const streamNames = /(?:^|\.)(?:stream|req|request|res|response|inbound|serverStream|clientStream)$/i;
const sessionNames = /(?:^|\.)(?:session|clientSession|h2Session|http2Session)$/i;
const chunkNames = /(?:^|\.)(?:chunk|buf|buffer|part)$/i;
const decoderNames = /decoder$/i;

/** The names of the UTF-8 encoding. */
const utf8Name = /^utf-?8$/i;

/** The BFT001 checks of a method call, in the order in which they are tried. */
const readChecks = [dataListener, bufferConcat, bufferToText, streamingDecode];

/** BFT001 for a call. */
export function rawStreamRead(context, node) {
  const { call } = context;
  if (call === undefined || inOwner(context, node, owners.reader)) {
    return;
  }
  const message = readChecks.map((check) => check(context, call)).find((found) => found !== undefined);
  if (message !== undefined) {
    context.report("BFT001", node, message);
  }
}

/** A union of byte events is still a read, even when the caller chooses which one. */
function byteEvent(facts, argument) {
  if (argument === undefined) return undefined;
  const event = literalText(facts, argument);
  if (event !== undefined) return readEvents.has(event) ? event : undefined;
  const type = facts.checker.getTypeAtLocation(argument);
  if (!type.isUnion() || !type.types.every((item) => item.isStringLiteral() && readEvents.has(item.value))) {
    return undefined;
  }
  return type.types.map((item) => item.value).join(" | ");
}

/** A `data` or `readable` listener on a stream. */
function dataListener(context, call) {
  if (!listenerMethods.has(call.name)) return undefined;
  const event = byteEvent(context.facts, call.args[0]);
  if (event === undefined) {
    return undefined;
  }
  if (!valueIs(context.facts, call.receiver, "readable", streamNames)) {
    return undefined;
  }
  return `Raw '${call.receiver.getText()}.${call.name}("${event}", ...)' bypasses maxInboundBytes; read streams through BoundedUtf8StreamReader.`;
}

/** `Buffer.concat`, by the type of the constructor and not by its name. */
function bufferConcat(context, call) {
  if (call.name !== "concat" || !valueIs(context.facts, call.receiver, "bufferConstructor", /^Buffer$/)) {
    return undefined;
  }
  return "Raw 'Buffer.concat(...)' outside BoundedUtf8StreamReader risks unbounded stream buffering; use BoundedUtf8StreamReader.";
}

/** A UTF-8 `toString` of a `Buffer`. Another encoding, such as `hex`, is not text decoding. */
function bufferToText(context, call) {
  if (call.name !== "toString" || !isUtf8(context, call.args[0])) {
    return undefined;
  }
  if (!valueIs(context.facts, call.receiver, "buffer", chunkNames)) {
    return undefined;
  }
  return `Raw '${call.receiver.getText()}.toString(...)' decodes UTF-8 outside BoundedUtf8StreamReader and splits multi-byte frames at chunk borders; use BoundedUtf8StreamReader.decodeUtf8Text or readNdjsonLines.`;
}

/** True when the encoding argument is absent, or can be another value than the literals of other encodings. */
function isUtf8(context, argument) {
  if (argument === undefined) {
    return true;
  }
  const text = literalText(context.facts, argument);
  if (text !== undefined) return utf8Name.test(text);
  const type = context.facts.checker.getTypeAtLocation(argument);
  return !type.isUnion() || type.types.some((item) => !item.isStringLiteral() || utf8Name.test(item.value));
}

/** A `TextDecoder.decode` with the `stream` option, which is a string decoder by another name. */
function streamingDecode(context, call) {
  const options = call.args[1];
  if (call.name !== "decode" || options === undefined || !hasProperty(context.facts, options, "stream")) {
    return undefined;
  }
  if (!valueIs(context.facts, call.receiver, "textDecoder", decoderNames)) {
    return undefined;
  }
  return "A streaming 'TextDecoder.decode(..., { stream })' outside BoundedUtf8StreamReader re-implements chunk decoding; use BoundedUtf8StreamReader.readNdjsonLines.";
}

/** Resolves options even when supplied by an alias, a spread or a computed property name. */
function hasProperty(facts, node, name) {
  const { checker } = facts;
  const type = checker.getNonNullableType(checker.getTypeAtLocation(node));
  const variants = type.isUnion() ? type.types : [type];
  return variants.some((part) => checker.getPropertyOfType(part, name) !== undefined);
}

/** BFT001 for `new StringDecoder(...)`. */
export function stringDecoder(context, node) {
  if (inOwner(context, node, owners.reader) || !isStringDecoder(context, node.expression)) {
    return;
  }
  context.report(
    "BFT001",
    node,
    "A 'new StringDecoder(...)' outside BoundedUtf8StreamReader re-implements chunk decoding; use BoundedUtf8StreamReader.readNdjsonLines.",
  );
}

/** True when the constructor is the `StringDecoder` of Node, under any local name. */
function isStringDecoder(context, expression) {
  const { facts } = context;
  const type = facts.checker.getTypeAtLocation(expression);
  const instance = type.getConstructSignatures().map((signature) => signature.getReturnType());
  if (instance.some((made) => typeIs(facts, made, "stringDecoder"))) {
    return true;
  }
  return instance.length === 0 && /(?:^|\.)StringDecoder$/.test(expression.getText());
}

/** BFT003 for a call. */
export function sessionListener(context, node) {
  const { call } = context;
  if (call === undefined || !listenerMethods.has(call.name)) {
    return;
  }
  if (inOwner(context, node, owners.sessionListener)) {
    return;
  }
  if (!valueIs(context.facts, call.receiver, "http2Session", sessionNames)) {
    return;
  }
  context.report(
    "BFT003",
    node,
    `Attaching '${call.receiver.getText()}.${call.name}(...)' outside bindSessionListener leaks session listeners; an event emitter takes no AbortSignal option.`,
  );
}

/** BFT004 for a call. */
export function rawStreamWrite(context, node) {
  const { call } = context;
  if (call === undefined) {
    return;
  }
  const message = nonDestroyingIterator(context, node, call) ?? responseCall(context, node, call);
  if (message !== undefined) {
    context.report("BFT004", node, message);
  }
}

/** An `iterator({ destroyOnReturn })` call, or any `iterator` call on a `Readable`. */
function nonDestroyingIterator(context, node, call) {
  if (call.name !== "iterator" || inOwner(context, node, owners.reader)) {
    return undefined;
  }
  const options = call.args[0];
  const shaped = options !== undefined && hasProperty(context.facts, options, "destroyOnReturn");
  if (!shaped && !valueIs(context.facts, call.receiver, "readable")) {
    return undefined;
  }
  return `Raw '${call.receiver.getText()}.iterator(...)' outside BoundedUtf8StreamReader re-implements bounded stream reading; use BoundedUtf8StreamReader.`;
}

/** A `respond`, `end` or `close` on an HTTP/2 stream. */
function responseCall(context, node, call) {
  const allowed = responseOwners(call.name);
  if (allowed === undefined || inOwner(context, node, ...allowed)) {
    return undefined;
  }
  if (!valueIs(context.facts, call.receiver, "http2Stream", streamNames)) {
    return undefined;
  }
  return `Direct '${call.receiver.getText()}.${call.name}(...)' outside Http2Responder/BoundedUtf8StreamReader risks post-header crashes or undrained 413 streams.`;
}

/** Gives the owners of one response method, or `undefined` for another method. */
function responseOwners(name) {
  if (name === "respond") {
    return [owners.responder];
  }
  return name === "end" || name === "close" ? [owners.responder, owners.reader] : undefined;
}

/** BFT004 for `for await`. */
export function rawForAwait(context, node) {
  if (node.awaitModifier === undefined || inOwner(context, node, owners.responder, owners.reader)) {
    return;
  }
  if (!valueIs(context.facts, node.expression, "readable", streamNames) && !yieldsBytes(context, node)) {
    return;
  }
  context.report(
    "BFT004",
    node,
    `Raw 'for await (... of ${node.expression.getText()})' reads a byte stream outside BoundedUtf8StreamReader and destroys the stream on early return; use BoundedUtf8StreamReader.`,
  );
}

/** True when the loop variable is a `Buffer` or a `Uint8Array`, alone or in a union. */
function yieldsBytes(context, node) {
  const { ts, facts } = context;
  const initializer = node.initializer;
  const target = ts.isVariableDeclarationList(initializer) ? initializer.declarations[0]?.name : initializer;
  return target !== undefined && typeIs(facts, facts.checker.getTypeAtLocation(target), "bytes");
}
