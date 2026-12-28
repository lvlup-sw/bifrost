/** Runs the typed rules over one source file of a program. Each rule is a function of one node kind. */
import {
  abortHandlerAssignment,
  abortListener,
  guardedTypeErasure,
  headerBagForIn,
  lifecycleCall,
  lifecycleTry,
  transportAndExpiryCall,
  unfencedAttempt,
} from "./plumbing-rules.mjs";
import { rawForAwait, rawStreamRead, rawStreamWrite, sessionListener, stringDecoder } from "./stream-rules.mjs";

/** The rules of one compiler module by node kind, built once. */
const rulesByCompiler = new WeakMap();

/** Gives the rules of each node kind. */
function rulesOf(ts) {
  const known = rulesByCompiler.get(ts);
  if (known !== undefined) {
    return known;
  }
  const kind = ts.SyntaxKind;
  const rules = new Map([
    [
      kind.CallExpression,
      [
        rawStreamRead,
        unfencedAttempt,
        sessionListener,
        rawStreamWrite,
        abortListener,
        transportAndExpiryCall,
        lifecycleCall,
      ],
    ],
    [kind.NewExpression, [stringDecoder]],
    [kind.ForOfStatement, [rawForAwait]],
    [kind.ForInStatement, [headerBagForIn]],
    [kind.BinaryExpression, [abortHandlerAssignment]],
    [kind.TryStatement, [lifecycleTry]],
    [kind.AsExpression, [guardedTypeErasure]],
    [kind.TypeAssertionExpression, [guardedTypeErasure]],
    [kind.VariableDeclaration, [guardedTypeErasure]],
  ]);
  rulesByCompiler.set(ts, rules);
  return rules;
}

/**
 * Reports each finding of the typed rules in one source file. `context` carries the compiler module, the
 * type facts of the program, the repository-relative path of the file and the reporter.
 */
export function checkTyped(context, sourceFile) {
  visit({ ...context, rules: rulesOf(context.ts) }, sourceFile);
}

/** Applies the rules of a node, then visits its children. */
function visit(context, node) {
  const rules = context.rules.get(node.kind) ?? [];
  rules.forEach((rule) => rule(context, node));
  context.ts.forEachChild(node, (child) => visit(context, child));
}
