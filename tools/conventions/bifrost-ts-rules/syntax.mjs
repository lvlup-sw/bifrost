/** Shared syntax helpers of the Bifrost TypeScript convention rules. They read the tree and never the types. */

/** Gives the 1-based line and column of the first token of a node. */
export function locate(sourceFile, node) {
  const point = sourceFile.getLineAndCharacterOfPosition(node.getStart(sourceFile));
  return { line: point.line + 1, column: point.character + 1 };
}

/** Creates the function that records one finding of a file. A clause names the part of a rule with several parts. */
export function reporter(file, sourceFile, findings) {
  return (id, node, message, clause) => {
    const finding = { id, file, ...locate(sourceFile, node), message };
    findings.push(clause === undefined ? finding : { ...finding, clause });
  };
}

/** Removes parentheses, non-null assertions and type assertions, so a cast never hides the value below it. */
export function unwrap(ts, node) {
  let current = node;
  while (isWrapper(ts, current)) {
    current = current.expression;
  }
  return current;
}

/** True for a node that only changes the static type or the grouping of its operand. */
function isWrapper(ts, node) {
  return (
    ts.isParenthesizedExpression(node) ||
    ts.isNonNullExpression(node) ||
    ts.isAsExpression(node) ||
    ts.isTypeAssertionExpression(node) ||
    ts.isSatisfiesExpression(node)
  );
}

/** Reads dot access and string keys. The typed rules can also resolve the key from its type. */
export function memberAccess(ts, expression, resolveKey) {
  const callee = unwrap(ts, expression);
  if (ts.isPropertyAccessExpression(callee)) {
    return { receiver: callee.expression, name: callee.name.text, nameNode: callee.name };
  }
  if (!ts.isElementAccessExpression(callee) || callee.argumentExpression === undefined) return undefined;
  const key = unwrap(ts, callee.argumentExpression);
  const name = ts.isStringLiteralLike(key) ? key.text : resolveKey?.(key);
  return name === undefined ? undefined : { receiver: callee.expression, name, nameNode: key };
}

/** Reads a call to a named member without consulting a type checker. */
export function methodCall(ts, node) {
  const member = memberAccess(ts, node.expression);
  return member === undefined ? undefined : { ...member, args: node.arguments };
}

/** True for an arrow function or a function expression. */
export function isFunctionLiteral(ts, node) {
  return ts.isArrowFunction(node) || ts.isFunctionExpression(node);
}

/** True for every node that has its own parameters and body. */
export function isCallable(ts, node) {
  return (
    isFunctionLiteral(ts, node) ||
    ts.isFunctionDeclaration(node) ||
    ts.isMethodDeclaration(node) ||
    ts.isConstructorDeclaration(node) ||
    ts.isGetAccessorDeclaration(node) ||
    ts.isSetAccessorDeclaration(node)
  );
}

/** True for `for`, `while` and `do`: the loops that repeat one operation, and so the loops that can retry it. */
export function isCountedLoop(ts, node) {
  return ts.isForStatement(node) || ts.isWhileStatement(node) || ts.isDoStatement(node);
}

/** True for every loop statement. */
export function isLoop(ts, node) {
  return isCountedLoop(ts, node) || ts.isForOfStatement(node) || ts.isForInStatement(node);
}

/** Gives the statements of a block, or the one statement that stands without braces. */
export function statementsOf(ts, statement) {
  if (!ts.isBlock(statement)) return [statement];
  const statements = statement.statements.filter((item) => !ts.isEmptyStatement(item));
  if (statements.length === 1 && ts.isBlock(statements[0])) return statementsOf(ts, statements[0]);
  return statements;
}

/** Gives the nearest ancestor that passes the test and lies inside the same callable, or `undefined`. */
export function ancestorInCallable(ts, node, test) {
  let current = node.parent;
  while (current !== undefined && !isCallable(ts, current)) {
    if (test(current)) {
      return current;
    }
    current = current.parent;
  }
  return undefined;
}

/** Gives the name of the declaration at module level that contains the node, or `undefined`. */
export function moduleLevelName(ts, node) {
  let current = node;
  while (current.parent !== undefined && !ts.isSourceFile(current.parent)) {
    current = current.parent;
  }
  if (ts.isVariableStatement(current)) {
    return variableName(ts, current, node);
  }
  const named = ts.isClassDeclaration(current) || ts.isFunctionDeclaration(current);
  return named ? current.name?.text : undefined;
}

/** Gives the name of the variable of a statement whose declaration contains the node. */
function variableName(ts, statement, node) {
  const owner = statement.declarationList.declarations.find(
    (declaration) => declaration.pos <= node.pos && node.end <= declaration.end,
  );
  return owner !== undefined && ts.isIdentifier(owner.name) ? owner.name.text : undefined;
}

/**
 * True when the statement never reaches its end: each path leaves by `return`, `throw`, `break`, `continue`
 * or `process.exit`. A loop inside the statement is taken to reach its end. `scope.breakable` says that a
 * `break` at this point stays inside the statement under test. `scope.continueLeaves` is false for the retry
 * test, where `continue` repeats the loop and so does not leave it.
 */
export function alwaysLeaves(ts, statement, scope = { breakable: false, continueLeaves: true }) {
  const test = leaveTests(ts).get(statement.kind);
  return test === undefined ? false : test(ts, statement, scope);
}

/** The tests of one compiler module, built once. */
const testsByCompiler = new WeakMap();

/** The test of each statement kind that can end a path. A kind without a test reaches its end. */
function leaveTests(ts) {
  const known = testsByCompiler.get(ts);
  if (known !== undefined) {
    return known;
  }
  const tests = buildLeaveTests(ts);
  testsByCompiler.set(ts, tests);
  return tests;
}

/** Builds the table of `leaveTests`. */
function buildLeaveTests(ts) {
  const kind = ts.SyntaxKind;
  return new Map([
    [kind.ReturnStatement, () => true],
    [kind.ThrowStatement, () => true],
    [kind.BreakStatement, (_, node, scope) => node.label !== undefined || !scope.breakable],
    [kind.ContinueStatement, (_, node, scope) => scope.continueLeaves],
    [kind.Block, blockLeaves],
    [kind.LabeledStatement, labelLeaves],
    [kind.ExpressionStatement, (_, node) => isProcessExit(ts, node.expression)],
    [kind.IfStatement, ifLeaves],
    [kind.TryStatement, tryLeaves],
    [kind.SwitchStatement, switchLeaves],
  ]);
}

/** A conditional continue before a return can still send a retry loop around again. */
function blockLeaves(ts, node, scope) {
  if (!scope.continueLeaves && containsJump(ts, node, ts.isContinueStatement)) return false;
  return node.statements.some((item) => alwaysLeaves(ts, item, scope));
}

/** A labeled statement reaches its end through each `break` that names its label. */
function labelLeaves(ts, node, scope) {
  return !breaksTo(ts, node.statement, node.label.text) && alwaysLeaves(ts, node.statement, scope);
}

/** True when the node holds a `break` to the label, in the same callable. */
export function breaksTo(ts, node, label) {
  if (ts.isBreakStatement(node)) return node.label?.text === label;
  if (isCallable(ts, node)) return false;
  return Boolean(ts.forEachChild(node, (child) => breaksTo(ts, child, label)));
}

/** A continue can name the enclosing loop. Only an unlabeled break targets the current switch. */
function containsJump(ts, node, match) {
  if (match(node)) return match === ts.isContinueStatement || node.label === undefined;
  if (isCallable(ts, node) || isLoop(ts, node)) return false;
  if (match === ts.isBreakStatement && ts.isSwitchStatement(node)) return false;
  return Boolean(ts.forEachChild(node, (child) => containsJump(ts, child, match)));
}

/** An `if` leaves when it has an `else` and both branches leave. */
function ifLeaves(ts, node, scope) {
  return (
    node.elseStatement !== undefined &&
    alwaysLeaves(ts, node.thenStatement, scope) &&
    alwaysLeaves(ts, node.elseStatement, scope)
  );
}

/** A `try` leaves when its `finally` leaves, or when the `try` block and the `catch` block both leave. */
function tryLeaves(ts, node, scope) {
  if (node.finallyBlock !== undefined && alwaysLeaves(ts, node.finallyBlock, scope)) {
    return true;
  }
  const caught = node.catchClause === undefined || alwaysLeaves(ts, node.catchClause.block, scope);
  return caught && alwaysLeaves(ts, node.tryBlock, scope);
}

/** A `switch` leaves when it has a `default` and no clause ends by `break` or falls out of the last clause. */
function switchLeaves(ts, node, scope) {
  const clauses = node.caseBlock.clauses;
  const inner = { ...scope, breakable: true };
  const last = clauses.at(-1);
  if (last === undefined || !clauses.some((clause) => ts.isDefaultClause(clause))) {
    return false;
  }
  if (containsJump(ts, node.caseBlock, ts.isBreakStatement)) return false;
  return last.statements.some((item) => alwaysLeaves(ts, item, inner));
}

/** True for a call of `process.exit`. */
function isProcessExit(ts, expression) {
  if (!ts.isCallExpression(expression)) {
    return false;
  }
  const call = methodCall(ts, expression);
  return call?.name === "exit" && ts.isIdentifier(call.receiver) && call.receiver.text === "process";
}
