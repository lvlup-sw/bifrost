/**
 * BFT000, SuppressionAndEnrollmentGuard: no comment may switch a check off. The rule rejects the disable
 * directives of oxlint and eslint, the compiler directives that ignore a line or a whole file, and an
 * expected-error directive that gives no reason. A directive counts only at the start of a comment line,
 * because the tools read it only there, so prose may name a directive in the middle of a sentence.
 */

/** The directives that are never legal, each with the text of its finding. */
const banned = [
  ["oxlint-disable", "An oxlint disable directive switches a convention off; fix the finding instead."],
  ["eslint-disable", "An eslint disable directive switches a convention off; fix the finding instead."],
  ["@ts-ignore", "A ts-ignore directive hides every error of the next line; fix the type instead."],
  ["@ts-nocheck", "A ts-nocheck directive switches the type check of the file off."],
];

/** The directive that is legal only with a reason after it. */
const expectError = "@ts-expect-error";

/** Reports each suppression directive in the comments of one source file. */
export function checkSuppressions(ts, sourceFile, report) {
  for (const comment of commentsOf(ts, sourceFile)) {
    reportComment(sourceFile, comment, report);
  }
}

/** Reports the directives of one comment, line by line. */
function reportComment(sourceFile, comment, report) {
  const text = sourceFile.text.slice(comment.pos, comment.end);
  let offset = comment.pos;
  for (const line of text.split(/[\r\n\u2028\u2029]/)) {
    const message = directiveMessage(line);
    if (message !== undefined) {
      report("BFT000", pointNode(sourceFile, offset + line.search(/\S|$/)), message, "suppression");
    }
    offset += line.length + 1;
  }
}

/** Gives the finding text of a comment line that starts with a directive, or `undefined`. */
function directiveMessage(line) {
  const body = line.replace(/^\s*[*/]*\s*/, "");
  const hit = banned.find(([directive]) => body.toLowerCase().startsWith(directive));
  if (hit !== undefined) {
    return hit[1];
  }
  if (!body.startsWith(expectError)) {
    return undefined;
  }
  const reason = body.slice(expectError.length).replace(/\*\/\s*$/, "");
  return /\p{Letter}{3,}/u.test(reason)
    ? undefined
    : "A ts-expect-error directive needs a reason after it on the same line.";
}

/** Gives a stand-in for a node at one position, for the reporter. */
export function pointNode(sourceFile, position) {
  return { getStart: () => Math.min(position, sourceFile.text.length) };
}

/**
 * Gives every comment of the file. The tokens come from the parser, and the scanner reads only the gaps
 * between them, so text inside a string, a template or a regular expression is never taken for a comment.
 */
export function commentsOf(ts, sourceFile) {
  const tokens = [];
  collectTokens(ts, sourceFile, sourceFile, tokens);
  tokens.sort((left, right) => left.start - right.start || left.end - right.end);
  const scanner = ts.createScanner(ts.ScriptTarget.Latest, false, sourceFile.languageVariant, sourceFile.text);
  const comments = [];
  let previousEnd = 0;
  for (const token of tokens) {
    scanGap(ts, scanner, previousEnd, token.start, comments);
    previousEnd = Math.max(previousEnd, token.end);
  }
  scanGap(ts, scanner, previousEnd, sourceFile.text.length, comments);
  return comments;
}

/** Collects the span of each token below a node. Documentation comments are comments, not tokens. */
function collectTokens(ts, sourceFile, node, tokens) {
  if (node.kind >= ts.SyntaxKind.FirstJSDocNode && node.kind <= ts.SyntaxKind.LastJSDocNode) {
    return;
  }
  if (!ts.isToken(node)) {
    node.getChildren(sourceFile).forEach((child) => collectTokens(ts, sourceFile, child, tokens));
    return;
  }
  const start = node.getStart(sourceFile, false);
  if (node.end > start) {
    tokens.push({ start, end: node.end });
  }
}

/** Scans one gap between two tokens and collects its comments. */
function scanGap(ts, scanner, start, end, comments) {
  if (end <= start) {
    return;
  }
  scanner.setText(scanner.getText(), start, end - start);
  for (let kind = scanner.scan(); kind !== ts.SyntaxKind.EndOfFileToken; kind = scanner.scan()) {
    if (isComment(ts, kind)) {
      comments.push({ pos: scanner.getTokenStart(), end: scanner.getTokenEnd() });
    }
  }
}

/** True for the two comment kinds of the scanner. */
function isComment(ts, kind) {
  return kind === ts.SyntaxKind.SingleLineCommentTrivia || kind === ts.SyntaxKind.MultiLineCommentTrivia;
}
