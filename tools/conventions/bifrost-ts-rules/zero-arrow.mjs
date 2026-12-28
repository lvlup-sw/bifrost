/**
 * BFT005, ZeroArrowControlFlowRule: the TypeScript twin of BFI019. It reads the tree only, so it gives the
 * same answer for a typed project and for a plain script. Four clauses, each reported with its name:
 *
 * `depth`: control flow deeper than two levels in one callable root. One level is added by the body of an
 * `if` that is not a guard, an `else` block, a loop, a `switch`, a `try` with its `catch` and `finally`, a
 * function inside a block that is already nested, the callback of `map`, `filter`, `reduce`, `flatMap`,
 * `forEach`, `some`, `every` or `find`, and a conditional expression inside another one. A guard (an `if`
 * without `else` whose body is one `return`, `throw`, `break` or `continue`), an `else if` and the first
 * conditional expression add none. The members of a class start at zero, and so does the module.
 *
 * `else-after-jump`: an `else` after a body that never reaches its end.
 *
 * `staircase-if`: an `if` without `else` whose only statement is another `if` without `else`.
 *
 * `tail-wrapping-if`: an `if` without `else` at the end of a callable or loop body, or before a last
 * `return` of nothing or of a literal or a loop's `continue`. The body has at least two statements or
 * a control-flow statement. A trailing function declaration does not run on that path.
 */
import { alwaysLeaves, isFunctionLiteral, isLoop, memberAccess, methodCall, statementsOf, unwrap } from "./syntax.mjs";

/** The deepest level of control flow in one callable root. The rule has no setting that changes it. */
export const maxControlFlowDepth = 2;

/** The array methods whose callback is a loop body. */
const higherOrderNames = new Set(["map", "filter", "reduce", "flatMap", "forEach", "some", "every", "find"]);

/** The frame of a callable root: no control flow and no conditional expression around the node. */
const rootFrame = Object.freeze({ depth: 0, ternary: 0 });

/** Reports each BFT005 finding of one source file. */
export function checkZeroArrow(ts, sourceFile, report) {
  const context = { ts, report, visitors: visitorsOf(ts) };
  visitChildren(context, sourceFile, rootFrame);
}

/** The visitors of one compiler module, built once. */
const visitorsByCompiler = new WeakMap();

/** Gives the visitor of each node kind that changes the frame or carries a clause. */
function visitorsOf(ts) {
  const known = visitorsByCompiler.get(ts);
  if (known !== undefined) {
    return known;
  }
  const visitors = buildVisitors(ts);
  visitorsByCompiler.set(ts, visitors);
  return visitors;
}

/** Builds the table of `visitorsOf`. */
function buildVisitors(ts) {
  const kind = ts.SyntaxKind;
  const table = new Map([
    [kind.IfStatement, visitIf],
    [kind.SwitchStatement, visitSwitch],
    [kind.TryStatement, visitTry],
    [kind.ConditionalExpression, visitConditional],
    [kind.CallExpression, visitCall],
    [kind.ClassDeclaration, visitClass],
    [kind.ClassExpression, visitClass],
  ]);
  const loops = [kind.ForStatement, kind.ForOfStatement, kind.ForInStatement, kind.WhileStatement, kind.DoStatement];
  const callables = [
    kind.FunctionDeclaration,
    kind.FunctionExpression,
    kind.ArrowFunction,
    kind.MethodDeclaration,
    kind.Constructor,
    kind.GetAccessor,
    kind.SetAccessor,
  ];
  loops.forEach((loop) => table.set(loop, visitLoop));
  callables.forEach((callable) => table.set(callable, visitCallable));
  return table;
}

/** Visits one node with the frame of its position. */
function visit(context, node, frame) {
  const visitor = context.visitors.get(node.kind) ?? visitChildren;
  visitor(context, node, frame);
}

/** Visits the children of a node in the same frame. */
function visitChildren(context, node, frame) {
  context.ts.forEachChild(node, (child) => visit(context, child, frame));
}

/**
 * Gives the frame one level below, and reports the node that opens the first level past the limit. A node
 * below that level is not reported again, because the finding of its ancestor covers it.
 */
function nested(context, node, frame, what) {
  const depth = frame.depth + 1;
  if (depth === maxControlFlowDepth + 1) {
    context.report(
      "BFT005",
      node,
      `This ${what} opens control-flow level ${depth}; the limit is ${maxControlFlowDepth}. Return early or move the inner block to a named function.`,
      "depth",
    );
  }
  return { depth, ternary: frame.ternary };
}

/** Visits an `if`. A link of an `else if` chain stays at the level of the first `if`, which is reported once. */
function visitIf(context, node, frame, link = false) {
  checkElseAfterJump(context, node);
  checkStaircase(context, node);
  visit(context, node.expression, frame);
  if (isGuard(context.ts, node)) {
    visit(context, node.thenStatement, frame);
    return;
  }
  const inner = link ? { ...frame, depth: frame.depth + 1 } : nested(context, node, frame, "'if' body");
  visit(context, node.thenStatement, inner);
  visitElse(context, node.elseStatement, frame, inner);
}

/** Visits the `else` of an `if`: an `else if` continues the chain, and an `else` block is one level down. */
function visitElse(context, elseStatement, frame, inner) {
  if (elseStatement === undefined) {
    return;
  }
  if (context.ts.isIfStatement(elseStatement)) {
    visitIf(context, elseStatement, frame, true);
    return;
  }
  visit(context, elseStatement, inner);
}

/** True for a guard: an `if` without `else` whose whole body is one jump. */
function isGuard(ts, node) {
  if (node.elseStatement !== undefined) {
    return false;
  }
  const body = statementsOf(ts, node.thenStatement);
  return body.length === 1 && isJump(ts, body[0]);
}

/** True for `return`, `throw`, `break` and `continue`. */
function isJump(ts, statement) {
  return (
    ts.isReturnStatement(statement) ||
    ts.isThrowStatement(statement) ||
    ts.isBreakStatement(statement) ||
    ts.isContinueStatement(statement)
  );
}

/** Visits a loop: its body is one level down, and the tail of that body is checked. */
function visitLoop(context, node, frame) {
  const inner = nested(context, node, frame, "loop");
  context.ts.forEachChild(node, (child) => visit(context, child, child === node.statement ? inner : frame));
  checkTailWrap(context, node.statement, true);
}

/** Visits a `switch`: its clauses are one level down. */
function visitSwitch(context, node, frame) {
  visit(context, node.expression, frame);
  visitChildren(context, node.caseBlock, nested(context, node, frame, "'switch'"));
}

/** Visits a `try`: the `try`, `catch` and `finally` blocks are one level down, and the statement is reported once. */
function visitTry(context, node, frame) {
  visitChildren(context, node, nested(context, node, frame, "'try'"));
}

/** Only the two result branches can supply a callback. Nested conditionals still add a level. */
function visitConditional(context, node, frame, visitResult = visit) {
  const inner = frame.ternary === 0 ? frame : nested(context, node, frame, "nested conditional expression");
  const branch = { depth: inner.depth, ternary: frame.ternary + 1 };
  visit(context, node.condition, branch);
  visitResult(context, node.whenTrue, branch);
  visitResult(context, node.whenFalse, branch);
}

/** Visits a method call. Only the callback is a loop body, including Array.prototype.map.call(items, fn). */
function visitCall(context, node, frame) {
  const call = methodCall(context.ts, node);
  const index = higherOrderCallback(context.ts, call);
  if (index === undefined) {
    visitChildren(context, node, frame);
    return;
  }
  visit(context, node.expression, frame);
  node.arguments.forEach((argument, position) => {
    if (position === index) visitHigherOrderArgument(context, argument, frame);
    else visit(context, argument, frame);
  });
}

/** The position of the callback argument, if any. */
function higherOrderCallback(ts, call) {
  if (higherOrderNames.has(call?.name)) return 0;
  if (call?.name !== "call") return undefined;
  const method = memberAccess(ts, call.receiver);
  return higherOrderNames.has(method?.name) ? 1 : undefined;
}

/** Visits one argument of a higher-order call: a function literal is one level down, as a loop body is. */
function visitHigherOrderArgument(context, argument, frame) {
  const callback = unwrap(context.ts, argument);
  if (context.ts.isConditionalExpression(callback)) {
    visitConditional(context, callback, frame, visitHigherOrderArgument);
    return;
  }
  if (!isFunctionLiteral(context.ts, callback)) {
    visit(context, argument, frame);
    return;
  }
  const inner = nested(context, callback, frame, "higher-order callback");
  visitChildren(context, callback, { depth: inner.depth, ternary: 0 });
  checkTailWrap(context, callback.body);
}

/** Visits a class: each member is a callable root. */
function visitClass(context, node, frame) {
  const { ts } = context;
  ts.forEachChild(node, (child) => visit(context, child, ts.isClassElement(child) ? rootFrame : frame));
}

/**
 * Visits a function. A member of a class arrives here at level zero, so it is a root. Any other function
 * continues the frame around it: at level zero it adds nothing, and inside a nested block it adds one level.
 */
function visitCallable(context, node, frame) {
  visitChildren(context, node, callableFrame(context, node, frame));
  checkTailWrap(context, node.body);
}

/** Gives the frame of the body of a function. */
function callableFrame(context, node, frame) {
  if (frame.depth === 0) {
    return rootFrame;
  }
  const inner = nested(context, node, frame, "function inside a nested block");
  return { depth: inner.depth, ternary: 0 };
}

/** Reports an `else` after a body that never reaches its end. */
function checkElseAfterJump(context, node) {
  const { ts } = context;
  if (node.elseStatement === undefined || !alwaysLeaves(ts, node.thenStatement)) {
    return;
  }
  const keyword = node.getChildren().find((child) => child.kind === ts.SyntaxKind.ElseKeyword) ?? node.elseStatement;
  context.report(
    "BFT005",
    keyword,
    "This 'else' follows a body that always leaves; drop the 'else' and continue on the left margin.",
    "else-after-jump",
  );
}

/** Reports an `if` without `else` whose only statement is another `if` without `else`. */
function checkStaircase(context, node) {
  if (!isStaircase(context.ts, node)) {
    return;
  }
  context.report(
    "BFT005",
    node,
    "This 'if' holds only another 'if'; join the conditions with '&&' or use guard clauses.",
    "staircase-if",
  );
}

/** True for the outer `if` of a staircase. */
function isStaircase(ts, node) {
  if (node.elseStatement !== undefined) {
    return false;
  }
  const body = statementsOf(ts, node.thenStatement);
  return body.length === 1 && ts.isIfStatement(body[0]) && body[0].elseStatement === undefined;
}

/** Reports an `if` that wraps the tail of a callable or loop body in place of an inverted guard. */
function checkTailWrap(context, body, loop = false) {
  const { ts } = context;
  if (body === undefined) return;
  const candidate = tailIf(ts, statementsOf(ts, body), loop);
  if (candidate === undefined || !wrapsTail(ts, candidate)) {
    return;
  }
  context.report(
    "BFT005",
    candidate,
    "This 'if' wraps the tail of its block; invert the condition into a guard and keep the main path on the left margin.",
    "tail-wrapping-if",
  );
}

/** Finds the last executable `if`, including one just before a simple exit. */
function tailIf(ts, statements, loop) {
  const path = statements.filter((item) => !ts.isFunctionDeclaration(item));
  const last = path.at(-1);
  if (last === undefined) {
    return undefined;
  }
  const simpleExit = isLiteralReturn(ts, last) || (loop && ts.isContinueStatement(last) && last.label === undefined);
  const subject = simpleExit ? path.at(-2) : last;
  const found = subject !== undefined && ts.isIfStatement(subject) && subject.elseStatement === undefined;
  return found ? subject : undefined;
}

/** True for `return;` and for a `return` of a literal, of `undefined` or of `void 0`. */
function isLiteralReturn(ts, statement) {
  if (!ts.isReturnStatement(statement)) {
    return false;
  }
  return statement.expression === undefined || isLiteral(ts, unwrap(ts, statement.expression));
}

/** True for a literal value. */
function isLiteral(ts, expression) {
  const kind = ts.SyntaxKind;
  const keywords = [kind.TrueKeyword, kind.FalseKeyword, kind.NullKeyword];
  if (ts.isPrefixUnaryExpression(expression)) {
    return ts.isNumericLiteral(expression.operand);
  }
  return (
    ts.isLiteralExpression(expression) ||
    keywords.includes(expression.kind) ||
    (ts.isVoidExpression(expression) && ts.isNumericLiteral(unwrap(ts, expression.expression))) ||
    (ts.isIdentifier(expression) && expression.text === "undefined")
  );
}

/**
 * True when the body of a tail `if` is more than one conditional side effect: two or more statements, or one
 * control-flow statement. A staircase is left to its own clause.
 */
function wrapsTail(ts, node) {
  if (isStaircase(ts, node)) {
    return false;
  }
  const body = statementsOf(ts, node.thenStatement);
  return body.length >= 2 || (body.length === 1 && isControlFlow(ts, body[0]));
}

/** True for a statement that holds a block of its own. */
function isControlFlow(ts, statement) {
  return (
    ts.isIfStatement(statement) ||
    isLoop(ts, statement) ||
    ts.isSwitchStatement(statement) ||
    ts.isTryStatement(statement)
  );
}
