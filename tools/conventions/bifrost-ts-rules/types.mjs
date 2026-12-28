/**
 * Static-type facts for the typed rules (BFT001 to BFT004 and BFT006 to BFT008). A rule asks what a value
 * is, never what it is called, so an alias such as `const source = stream` keeps the type of its origin.
 * A value of type `any` or `unknown` has no static type to read; for it alone a rule falls back to the name.
 */
import path from "node:path";
import { memberAccess, unwrap } from "./syntax.mjs";

/**
 * The declarations of the standard library and of Node that the rules name. A type matches by the name of
 * its symbol and by the place of its declaration: a library file of the compiler, or the type package of
 * Node. Node declares several of these twice, once in a module and once as a global that extends it, so the
 * identity of one symbol would miss the other.
 */
const platformTypes = new Map([
  ["objectConstructor", "ObjectConstructor"],
  ["readable", "Readable"],
  ["http2Stream", "Http2Stream"],
  ["http2Session", "Http2Session"],
  ["stringDecoder", "StringDecoder"],
  ["incomingHeaders", "IncomingHttpHeaders"],
  ["buffer", "Buffer"],
  ["bufferConstructor", "BufferConstructor"],
  ["bytes", "Uint8Array"],
  ["abortSignal", "AbortSignal"],
  ["eventTarget", "EventTarget"],
  ["textDecoder", "TextDecoder"],
]);

/** The path of the type package of Node inside a file name. */
const nodeTypes = /[\\/]node_modules[\\/]@types[\\/]node[\\/]/;

/** Creates the type facts of one program. `repo` is the absolute root that owner paths are relative to. */
export function createTypeFacts(ts, program, repo) {
  return { ts, program, checker: program.getTypeChecker(), repo, platform: new Map() };
}

/** True when the symbol has the given name and a declaration in the standard library or in the types of Node. */
function isPlatformSymbol(facts, symbol, name) {
  if (symbol === undefined || symbol.getName() !== name) {
    return false;
  }
  const known = facts.platform.get(symbol);
  if (known !== undefined) {
    return known;
  }
  const files = (symbol.declarations ?? []).map((declaration) => declaration.getSourceFile());
  const found = files.some(
    (file) => facts.program.isSourceFileDefaultLibrary(file) || nodeTypes.test(file.fileName),
  );
  facts.platform.set(symbol, found);
  return found;
}

/** Follows an import or export alias to the declared symbol. */
export function resolveAlias(facts, symbol) {
  const aliased = (symbol.flags & facts.ts.SymbolFlags.Alias) !== 0;
  return aliased ? facts.checker.getAliasedSymbol(symbol) : symbol;
}

/** True when the type is `any` or `unknown`, which includes the type of an unresolved import. */
export function isOpaque(facts, type) {
  return (type.flags & (facts.ts.TypeFlags.Any | facts.ts.TypeFlags.Unknown)) !== 0;
}

/**
 * True when the static type is, or derives from, the declaration named by `key`. A union or intersection
 * matches when one part does, a type parameter matches by its constraint, and a class or interface matches
 * by its base types.
 */
export function typeIs(facts, type, key) {
  return derives(facts, type, platformTypes.get(key), new Set());
}

/** True when the expression has the type named by `key` itself, not a type that derives from it. */
export function typeIsExactly(facts, expression, key) {
  const type = facts.checker.getNonNullableType(facts.checker.getTypeAtLocation(expression));
  return isPlatformSymbol(facts, type.symbol, platformTypes.get(key));
}

/** The recursive test of `typeIs`. */
function derives(facts, type, target, seen) {
  if (type === undefined || seen.has(type)) {
    return false;
  }
  seen.add(type);
  if (type.isUnionOrIntersection()) {
    return type.types.some((part) => derives(facts, part, target, seen));
  }
  if ((type.flags & facts.ts.TypeFlags.TypeParameter) !== 0) {
    return derives(facts, facts.checker.getBaseConstraintOfType(type), target, seen);
  }
  if (isPlatformSymbol(facts, type.symbol, target) || isPlatformSymbol(facts, type.aliasSymbol, target)) {
    return true;
  }
  return baseTypes(facts, type).some((base) => derives(facts, base, target, seen));
}

/** Gives the base types of a class or interface type, or of the generic declaration of a type reference. */
function baseTypes(facts, type) {
  const declared = type.target ?? type;
  const flags = facts.ts.ObjectFlags.Class | facts.ts.ObjectFlags.Interface;
  if (((declared.objectFlags ?? 0) & flags) === 0) {
    return [];
  }
  return facts.checker.getBaseTypes(declared) ?? [];
}

/**
 * True when the expression has the static type named by `key`, as written or below its casts. When the
 * type is opaque, the expression matches if its text matches `fallback`.
 */
export function valueIs(facts, expression, key, fallback) {
  const inner = unwrap(facts.ts, expression);
  const types = [facts.checker.getTypeAtLocation(expression), facts.checker.getTypeAtLocation(inner)];
  if (types.some((type) => typeIs(facts, type, key))) {
    return true;
  }
  return fallback !== undefined && types.every((type) => isOpaque(facts, type)) && fallback.test(inner.getText());
}

/** Includes branded strings and type parameters constrained to strings, without accepting arrays. */
export function isString(facts, expression) {
  const type = facts.checker.getNonNullableType(facts.checker.getTypeAtLocation(expression));
  return facts.checker.isTypeAssignableTo(type, facts.checker.getStringType());
}

/** True when the expression is opaque. */
export function isOpaqueValue(facts, expression) {
  return isOpaque(facts, facts.checker.getTypeAtLocation(expression));
}

/** True when the expression can be awaited: it is opaque, or its type has a `then` member. */
export function isThenable(facts, expression) {
  const type = facts.checker.getTypeAtLocation(expression);
  if (isOpaque(facts, type)) {
    return true;
  }
  const apparent = facts.checker.getApparentType(facts.checker.getNonNullableType(type));
  return facts.checker.getPropertyOfType(apparent, "then") !== undefined;
}

/** Gives the text of an argument that is a string literal, or whose static type is one string literal. */
export function literalText(facts, expression) {
  if (expression === undefined) {
    return undefined;
  }
  if (facts.ts.isStringLiteralLike(expression)) {
    return expression.text;
  }
  const type = facts.checker.getTypeAtLocation(expression);
  return type.isStringLiteral() ? type.value : undefined;
}

/** Follows local const aliases without evaluating arbitrary initializers. */
export function aliasTarget(facts, expression) {
  const { ts, checker } = facts;
  const seen = new Set();
  let current = unwrap(ts, expression);
  while (ts.isIdentifier(current) && !seen.has(current)) {
    seen.add(current);
    const binding = checker.getSymbolAtLocation(current)?.valueDeclaration;
    if (binding && ts.isBindingElement(binding)) return binding;
    if (!binding || !ts.isVariableDeclaration(binding) || !binding.initializer) break;
    if (!(binding.parent.flags & ts.NodeFlags.Const)) break;
    current = unwrap(ts, binding.initializer);
  }
  return current;
}

/** Resolves a member whose key may be a constant string or an object binding. */
export function typedMember(facts, target) {
  if (facts.ts.isBindingElement(target)) return destructuredMember(facts, target);
  return memberAccess(facts.ts, target, (key) => literalText(facts, key));
}

/** Preserves the original member in `const {run: execute} = job` and typed parameter bindings. */
function destructuredMember(facts, binding) {
  const { ts } = facts;
  const pattern = binding.parent;
  if (binding.dotDotDotToken || !ts.isObjectBindingPattern(pattern)) return undefined;
  const declaration = pattern.parent;
  const constant = ts.isVariableDeclaration(declaration) && (declaration.parent.flags & ts.NodeFlags.Const);
  if (!constant && !ts.isParameter(declaration)) return undefined;
  const receiver = constant && declaration.initializer ? declaration.initializer : pattern;
  const nameNode = binding.propertyName ?? binding.name;
  const name = ts.isComputedPropertyName(nameNode) ? literalText(facts, nameNode.expression) : nameNode.text;
  return name === undefined ? undefined : { receiver, name, nameNode };
}

/** Follows an alias of a method, including a bound method or a call with an explicit receiver. */
export function typedMethod(facts, node) {
  const { ts } = facts;
  const target = aliasTarget(facts, node.expression);
  const bound = ts.isCallExpression(target) ? typedMember(facts, target.expression) : undefined;
  if (bound?.name === "bind") {
    return indirectMethod(facts, bound.receiver, [...target.arguments.slice(1), ...node.arguments]);
  }
  const member = typedMember(facts, target);
  if (!member) return undefined;
  if (member.name === "call" || member.name === "apply") {
    const list = node.arguments[1];
    const spread = list && ts.isArrayLiteralExpression(list) ? list.elements : [];
    return indirectMethod(facts, member.receiver, member.name === "apply" ? spread : node.arguments.slice(1));
  }
  return { ...member, args: node.arguments };
}

/** Reconstructs the underlying call for Function.call, Function.apply and Function.bind. */
function indirectMethod(facts, expression, args) {
  const member = typedMember(facts, aliasTarget(facts, expression));
  return member === undefined ? undefined : { ...member, args };
}

/** True when the named method belongs to an owner's type, including an access with a constant key. */
export function memberResolvesTo(facts, call, owner) {
  const { checker } = facts;
  const type = checker.getNonNullableType(checker.getTypeAtLocation(unwrap(facts.ts, call.receiver)));
  const symbol = checker.getPropertyOfType(type, call.name);
  return (symbol?.declarations ?? []).some((declaration) => declares(facts, declaration, owner));
}

/** Gives the path of a source file relative to the repository root, with forward slashes. */
export function repoPath(facts, sourceFile) {
  return path.relative(facts.repo, sourceFile.fileName).split(path.sep).join("/");
}

/**
 * True when the name resolves to the declaration that `owner` names: a member `owner.name` of the type or
 * class `owner.container` when that is given, otherwise a module-level `owner.name`, in the file
 * `owner.file`. A name that resolves to nothing matches by its text, so an untyped value cannot hide a call.
 */
export function resolvesTo(facts, nameNode, owner) {
  const found = facts.checker.getSymbolAtLocation(nameNode);
  if (found === undefined) {
    return nameNode.text === owner.name;
  }
  const declarations = resolveAlias(facts, found).declarations ?? [];
  if (declarations.length === 0) {
    return nameNode.text === owner.name;
  }
  return declarations.some((declaration) => declares(facts, declaration, owner));
}

/** True when one declaration is the one that `owner` names. */
function declares(facts, declaration, owner) {
  const name = declaration.name?.getText();
  if (name !== owner.name || repoPath(facts, declaration.getSourceFile()) !== owner.file) {
    return false;
  }
  return owner.container === undefined || declaration.parent?.name?.getText() === owner.container;
}

/** The static type of each resolved export, by owner. */
const exportTypes = new WeakMap();

/**
 * Gives the static type of the module-level export that `owner` names, or `undefined` when its file is not
 * part of the program.
 */
function exportType(facts, owner) {
  const known = exportTypes.get(facts) ?? new Map();
  exportTypes.set(facts, known);
  if (known.has(owner)) {
    return known.get(owner);
  }
  const sourceFile = facts.program.getSourceFile(path.resolve(facts.repo, owner.file));
  const module = sourceFile === undefined ? undefined : facts.checker.getSymbolAtLocation(sourceFile);
  const exported = module === undefined ? [] : facts.checker.getExportsOfModule(module);
  const symbol = exported.find((item) => item.getName() === owner.name);
  const type = symbol === undefined ? undefined : facts.checker.getTypeOfSymbol(symbol);
  known.set(owner, type);
  return type;
}

/**
 * True when the expression is the export that `owner` names: by its name, or, for an alias such as
 * `const names = transportHeaders`, by the identity of its static type.
 */
export function valueIsExport(facts, expression, owner) {
  const inner = unwrap(facts.ts, expression);
  if (facts.ts.isIdentifier(inner) && resolvesTo(facts, inner, owner)) {
    return true;
  }
  const type = exportType(facts, owner);
  return type !== undefined && !isOpaque(facts, type) && facts.checker.getTypeAtLocation(inner) === type;
}
