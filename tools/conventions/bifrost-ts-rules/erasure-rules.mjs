/**
 * BFT000 for a type erasure. The typed rules read the static type of a value, so a value that gets a wider
 * or a structural type leaves their sight. A stream, a session or an abort signal must not get a type that
 * is not of the same kind and still gives access to what a rule watches: by a cast, by an annotated variable,
 * class field or parameter default, by an assignment, by a declared return type, or as an argument of a
 * function of this repository. `any`, `unknown`, `object` and `{}` give such access through a later cast. A
 * type that offers none of the watched members stays legal. A type parameter without a constraint keeps the
 * type of its value, so it is left out of the comparison, and each other part of a union is still compared.
 * In an intersection such as `T & EventEmitter`, the body that holds the value sees only the members of
 * `EventEmitter`, so that part is compared too; `T & {}` adds no member and stays legal. A canonical owner may
 * take any argument, because the rules do not apply inside it.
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

/** BFT000 for a cast, or for an annotated variable, class field or parameter default. */
export function guardedTypeErasure(context, node) {
  const { ts, facts } = context;
  const cast = ts.isAsExpression(node) || ts.isTypeAssertionExpression(node);
  const source = cast ? node.expression : node.initializer;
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

/** BFT000 for an assignment that gives a variable or a property a wider type than the value has. */
export function assignmentErasure(context, node) {
  const { ts, facts } = context;
  const operator = node.operatorToken.kind;
  if (!assignments(ts).includes(operator) || evolves(context, node.left)) {
    return;
  }
  const value = unwrap(ts, node.right);
  const target = facts.checker.getTypeAtLocation(node.left);
  if (!erases(facts, facts.checker.getTypeAtLocation(value), target, [...watched.keys()])) {
    return;
  }
  report(context, node, `Assigning '${value.getText()}' to '${node.left.getText()}'`);
}

/** The operators that store their right operand. */
function assignments(ts) {
  const kind = ts.SyntaxKind;
  return [
    kind.EqualsToken,
    kind.QuestionQuestionEqualsToken,
    kind.BarBarEqualsToken,
    kind.AmpersandAmpersandEqualsToken,
  ];
}

/** True for a variable without a type and a first value: the compiler follows the type of what it receives. */
function evolves(context, target) {
  const { ts, facts } = context;
  if (!ts.isIdentifier(target)) return false;
  const declaration = facts.checker.getSymbolAtLocation(target)?.valueDeclaration;
  if (declaration === undefined || !ts.isVariableDeclaration(declaration) || declaration.type !== undefined) {
    return false;
  }
  const first = declaration.initializer?.getText();
  return first === undefined || first === "null" || first === "undefined";
}

/** BFT000 for a `return` in a function with a declared return type. */
export function returnErasure(context, node) {
  const { ts } = context;
  if (node.expression === undefined) return;
  const callable = ts.findAncestor(node.parent, (item) => ts.isFunctionLike(item));
  checkReturned(context, callable, node.expression);
}

/** BFT000 for the expression body of an arrow function with a declared return type. */
export function arrowBodyErasure(context, node) {
  if (context.ts.isBlock(node.body)) return;
  checkReturned(context, node, node.body);
}

/** Compares one returned expression with the return type of its function; `async` compares what it resolves to. */
function checkReturned(context, callable, expression) {
  const { ts, facts } = context;
  if (callable?.type === undefined || callable.asteriskToken !== undefined) return;
  const value = unwrap(ts, expression);
  const later = (ts.getCombinedModifierFlags(callable) & ts.ModifierFlags.Async) !== 0;
  const resolved = (type) => (later ? (facts.checker.getAwaitedType(type) ?? type) : type);
  const source = resolved(facts.checker.getTypeAtLocation(value));
  const target = resolved(facts.checker.getTypeFromTypeNode(callable.type));
  if (!erases(facts, source, target, [...watched.keys()])) return;
  report(context, expression, `Returning '${value.getText()}' as '${callable.type.getText()}'`);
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
  const parts = visibleParts(facts, target);
  const kept = (kind) => parts.some((part) => typeIs(facts, part, kind));
  const lost = kinds.filter((kind) => typeIs(facts, source, kind) && !kept(kind));
  if (lost.length === 0 || parts.length === 0) {
    return false;
  }
  const reached = (kind) => parts.some((part) => offers(facts, part, kind));
  return parts.some((part) => isBlank(facts, part)) || lost.some(reached);
}

/**
 * The parts of a target type through which a value can be used. A type parameter without a constraint, also
 * under `NoInfer`, and a primitive or nullish type give no such part.
 */
function visibleParts(facts, type) {
  const { ts } = facts;
  if ((type.flags & ts.TypeFlags.Substitution) !== 0) {
    return visibleParts(facts, type.baseType);
  }
  if (type.isUnion()) {
    return type.types.flatMap((part) => visibleParts(facts, part));
  }
  if (type.isIntersection()) {
    return intersectionParts(facts, type);
  }
  return isFreeParameter(facts, type) || isPrimitive(ts, type) ? [] : [type];
}

/** Without a free parameter an intersection is one part; beside one, only a part that adds members counts. */
function intersectionParts(facts, type) {
  const named = type.types.filter((part) => !isFreeParameter(facts, part));
  if (named.length === type.types.length) {
    return [type];
  }
  return named.filter((part) => !isBlank(facts, part));
}

/** True for a type parameter whose constraint is absent or is `unknown`. */
function isFreeParameter(facts, type) {
  const { ts, checker } = facts;
  if ((type.flags & ts.TypeFlags.Substitution) !== 0) {
    return isFreeParameter(facts, type.baseType);
  }
  if ((type.flags & ts.TypeFlags.TypeParameter) === 0) {
    return false;
  }
  const constraint = checker.getBaseConstraintOfType(type);
  return constraint === undefined || (constraint.flags & ts.TypeFlags.Unknown) !== 0;
}

/** True for a type that cannot hold a stream, a session or a signal. */
function isPrimitive(ts, type) {
  const flags = ts.TypeFlags;
  const nullish = flags.Undefined | flags.Null | flags.Void;
  const scalar = flags.StringLike | flags.NumberLike | flags.BigIntLike | flags.BooleanLike | flags.ESSymbolLike;
  return (type.flags & (nullish | scalar)) !== 0;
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
  const member = checker
    .getPropertiesOfType(type)
    .find((property) => property.getName().startsWith("__@asyncIterator"));
  if (member === undefined) {
    return false;
  }
  const iterator = returned(facts, checker.getTypeOfSymbol(member));
  const next = iterator === undefined ? undefined : checker.getPropertyOfType(iterator, "next");
  const promised = next === undefined ? undefined : returned(facts, checker.getTypeOfSymbol(next));
  const result = promised === undefined ? undefined : checker.getAwaitedType(promised);
  return result === undefined || !yieldsOnlyBytes(facts, result);
}

/** Gives the return type of the first call signature of a method type, or `undefined`. */
function returned(facts, type) {
  return facts.checker.getNonNullableType(type).getCallSignatures()[0]?.getReturnType();
}

/** True when the value of each result that is not the final one is bytes. */
function yieldsOnlyBytes(facts, result) {
  const { checker } = facts;
  const parts = result.isUnion() ? result.types : [result];
  const yielded = parts.filter((part) => !isFinalResult(facts, part));
  const values = yielded.map((part) => checker.getPropertyOfType(part, "value"));
  return values.every((value) => value !== undefined && typeIs(facts, checker.getTypeOfSymbol(value), "bytes"));
}

/** True for the result that ends an iteration, whose `done` is `true`. */
function isFinalResult(facts, part) {
  const done = facts.checker.getPropertyOfType(part, "done");
  return done !== undefined && facts.checker.typeToString(facts.checker.getTypeOfSymbol(done)) === "true";
}
