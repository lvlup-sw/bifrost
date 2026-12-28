/**
 * BFT000 for a type erasure. The typed rules read the static type of a value, so a value that gets a wider
 * or a structural type leaves their sight. A stream, a session or an abort signal must not get a type that
 * is not of the same kind and still gives access to what a rule watches: by a cast, by an annotated variable
 * or class field, or as an argument of a function of this repository. `any`, `unknown`, `object` and `{}`
 * give such access through a later cast. A type that offers none of the watched members stays legal, as does
 * a type parameter without a constraint, which keeps the type of its argument. A canonical owner may take any
 * value, because the rules do not apply inside it.
 */
import { owners } from "./owners.mjs";
import { moduleLevelName, unwrap } from "./syntax.mjs";
import { isOpaque, repoPath, typeIs } from "./types.mjs";

/** The methods that attach a listener to an event emitter. */
const listeners = ["on", "once", "addListener", "prependListener", "prependOnceListener"];

/** For each guarded type, the members through which a rule watches the use of a value. */
const watched = new Map([
  ["readable", [...listeners, "iterator"]],
  ["http2Stream", ["respond", "end", "close"]],
  ["http2Session", listeners],
  ["abortSignal", ["addEventListener", "removeEventListener", "onabort"]],
  ["bytes", []],
  ["bufferConstructor", ["concat"]],
  ["stringDecoder", []],
]);

/** The guarded types that an argument must keep. Bytes pass to many parameters of type `unknown` with no risk. */
const argumentKinds = ["readable", "http2Stream", "http2Session", "abortSignal", "bufferConstructor"];

/** BFT000 for a cast, or for an annotated variable or class field. */
export function guardedTypeErasure(context, node) {
  const { ts, facts } = context;
  const assigned = ts.isVariableDeclaration(node) || ts.isPropertyDeclaration(node);
  const source = assigned ? node.initializer : node.expression;
  if (node.type === undefined || source === undefined) {
    return;
  }
  const value = unwrap(ts, source);
  const target = facts.checker.getTypeFromTypeNode(node.type);
  if (!erases(facts, facts.checker.getTypeAtLocation(value), target, [...watched.keys()])) {
    return;
  }
  report(context, node, `Giving '${value.getText()}' the type '${node.type.getText()}'`);
}

/** BFT000 for an argument whose parameter, in a function of this repository, has an erasing type. */
export function argumentErasure(context, node) {
  const callee = context.facts.checker.getResolvedSignature(node)?.declaration;
  if (callee === undefined || !takesGuardedValues(context, callee)) {
    return;
  }
  const parameters = callee.parameters.filter((parameter) => parameter.name.getText() !== "this");
  const args = node.arguments ?? [];
  args.forEach((argument, index) => checkArgument(context, argument, parameterType(context, parameters, index)));
}

/** True for a function that this repository declares and that is not a canonical owner. */
function takesGuardedValues(context, callee) {
  const { ts, facts } = context;
  const file = callee.getSourceFile();
  if (file.isDeclarationFile || file.fileName.includes("/node_modules/") || callee.parameters === undefined) {
    return false;
  }
  const place = repoPath(facts, file);
  const name = moduleLevelName(ts, callee);
  return !Object.values(owners).some((owner) => owner.file === place && owner.name === name);
}

/** Gives the type that the parameter of one argument position takes, or `undefined`. */
function parameterType(context, parameters, index) {
  const { checker } = context.facts;
  const last = parameters.at(-1);
  const rest = last?.dotDotDotToken !== undefined && index >= parameters.length - 1;
  const parameter = rest ? last : parameters[index];
  if (parameter === undefined) {
    return undefined;
  }
  const type = checker.getTypeAtLocation(parameter);
  return rest ? checker.getIndexTypeOfType(type, context.ts.IndexKind.Number) : type;
}

/** Reports one argument that loses its guarded type. */
function checkArgument(context, argument, target) {
  const { ts, facts } = context;
  if (target === undefined || ts.isSpreadElement(argument)) {
    return;
  }
  if (!erases(facts, facts.checker.getTypeAtLocation(argument), target, argumentKinds)) {
    return;
  }
  const shown = facts.checker.typeToString(target);
  report(context, argument, `Passing '${argument.getText()}' to a parameter of type '${shown}'`);
}

/** Records one erasure finding. */
function report(context, node, what) {
  context.report(
    "BFT000",
    node,
    `${what} hides it from the typed rules; keep its static type.`,
    "type-erasure",
  );
}

/** True when a value of the source type loses a guarded kind, and keeps access to it, in the target type. */
function erases(facts, source, target, kinds) {
  const { ts, checker } = facts;
  const free = (target.flags & ts.TypeFlags.TypeParameter) !== 0;
  if (free && checker.getBaseConstraintOfType(target) === undefined) {
    return false;
  }
  const lost = kinds.filter((kind) => typeIs(facts, source, kind) && !typeIs(facts, target, kind));
  return lost.length > 0 && (isBlank(facts, target) || lost.some((kind) => offers(facts, target, kind)));
}

/** True for `any`, `unknown`, `object`, `{}` and `Object`, and for a union whose parts share no member. */
function isBlank(facts, type) {
  if (isOpaque(facts, type)) {
    return true;
  }
  const members = facts.checker.getPropertiesOfType(facts.checker.getNonNullableType(type));
  return members.every((member) => member.getName() in Object.prototype);
}

/** True when some part of the type has a member that a rule of the kind watches. */
function offers(facts, type, kind) {
  const { checker } = facts;
  const plain = checker.getNonNullableType(type);
  const parts = plain.isUnion() ? plain.types : [plain];
  if (kind === "readable" && parts.some((part) => iteratesUnknownValues(facts, part))) {
    return true;
  }
  return watched.get(kind).some((name) => parts.some((part) => checker.getPropertyOfType(part, name) !== undefined));
}

/** True for an async iterable whose values are not bytes, so `for await` over it is no longer a stream read. */
function iteratesUnknownValues(facts, type) {
  const { checker } = facts;
  const iterable = checker.getPropertiesOfType(type).some((member) => member.getName().startsWith("__@asyncIterator"));
  if (!iterable) {
    return false;
  }
  const [value] = checker.getTypeArguments(type);
  return value === undefined || !typeIs(facts, value, "bytes");
}
