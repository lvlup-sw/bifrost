// Generated from Hierophant's repository-policy-typescript scanner. See README.md.
import { createHash } from 'node:crypto';

const hash = (value) => createHash('sha256').update(value, 'utf8').digest('hex');
export function repositoryScanner(ts) {
  const extensions = new Map([
    ['js', ts.ScriptKind.JS], ['jsx', ts.ScriptKind.JSX],
    ['ts', ts.ScriptKind.TS], ['tsx', ts.ScriptKind.TSX],
    ['mjs', ts.ScriptKind.JS], ['cjs', ts.ScriptKind.JS],
    ['mts', ts.ScriptKind.TS], ['cts', ts.ScriptKind.TS],
  ]);

  function declarationLabel(node, source) {
    if (ts.isSourceFile(node)) return undefined;
    if (ts.isArrowFunction(node)) return 'arrow';
    if (ts.isConstructorDeclaration(node)) return 'constructor';
    if (ts.isFunctionExpression(node) && !node.name) return 'function:<anonymous>';
    if (ts.isFunctionDeclaration(node) && !node.name) return 'function:<default>';
    if (!node.name) return undefined;
    const kinds = new Map([
      [ts.SyntaxKind.FunctionDeclaration, 'function'],
      [ts.SyntaxKind.FunctionExpression, 'function'],
      [ts.SyntaxKind.MethodDeclaration, 'method'],
      [ts.SyntaxKind.GetAccessor, 'get'], [ts.SyntaxKind.SetAccessor, 'set'],
      [ts.SyntaxKind.ClassDeclaration, 'class'], [ts.SyntaxKind.ClassExpression, 'class'],
      [ts.SyntaxKind.InterfaceDeclaration, 'interface'],
      [ts.SyntaxKind.ModuleDeclaration, 'namespace'],
      [ts.SyntaxKind.VariableDeclaration, 'variable'],
      [ts.SyntaxKind.PropertyDeclaration, 'property'],
      [ts.SyntaxKind.PropertyAssignment, 'property'],
      [ts.SyntaxKind.EnumDeclaration, 'enum'],
      [ts.SyntaxKind.TypeAliasDeclaration, 'type'],
    ]);
    const kind = kinds.get(node.kind);
    return kind ? `${kind}:${node.name.getText(source).replace(/\s+/g, ' ')}` : undefined;
  }

  function analyze(path, text) {
    const extension = path.split('.').at(-1).toLowerCase();
    const source = ts.createSourceFile(path, text, ts.ScriptTarget.Latest, true, extensions.get(extension));
    const tokens = [];
    const scopes = [];
    const bodies = [];
    function visit(node, owners) {
      const label = declarationLabel(node, source);
      const chain = label ? [...owners, label] : owners;
      if (label) scopes.push({ start: node.pos, end: node.end, owner: chain.join('/') });
      if (ts.isFunctionLike(node) && node.body) {
        const start = node.getStart(source, false);
        bodies.push({ start, end: node.body.end });
      }
      ts.forEachChild(node, (child) => visit(child, chain));
    }
    function collectTokens(node) {
      if (node.kind >= ts.SyntaxKind.FirstJSDocNode && node.kind <= ts.SyntaxKind.LastJSDocNode) return;
      if (ts.isToken(node)) {
        const start = node.getStart(source, false);
        if (node.end > start) tokens.push({ start, end: node.end, kind: node.kind, text: text.slice(start, node.end) });
        return;
      }
      for (const child of node.getChildren(source)) collectTokens(child);
    }
    visit(source, []);
    collectTokens(source);
    tokens.sort((a, b) => a.start - b.start || a.end - b.end);
    const comments = [];
    const scanner = ts.createScanner(ts.ScriptTarget.Latest, false, source.languageVariant, text);
    function scanGap(start, end, nextIndex) {
      if (end <= start) return;
      scanner.setText(text, start, end - start);
      for (let kind = scanner.scan(); kind !== ts.SyntaxKind.EndOfFileToken; kind = scanner.scan()) {
        if (kind !== ts.SyntaxKind.SingleLineCommentTrivia && kind !== ts.SyntaxKind.MultiLineCommentTrivia) continue;
        const commentStart = scanner.getTokenPos();
        const commentEnd = scanner.getTextPos();
        const point = source.getLineAndCharacterOfPosition(commentStart);
        let owner = '<file>';
        for (const scope of scopes) {
          if (scope.start <= commentStart && commentEnd <= scope.end) owner = scope.owner;
        }
        const before = tokens.slice(Math.max(0, nextIndex - 4), nextIndex);
        const after = tokens.slice(nextIndex, nextIndex + 4);
        const context = hash(JSON.stringify([before.map(({ kind, text }) => [kind, text]), after.map(({ kind, text }) => [kind, text])]));
        const raw = text.slice(commentStart, commentEnd);
        const content = kind === ts.SyntaxKind.SingleLineCommentTrivia ? raw.slice(2) : raw.slice(2, raw.endsWith('*/') ? -2 : undefined);
        comments.push({
          start: commentStart, length: commentEnd - commentStart,
          line: point.line + 1, column: point.character + 1,
          text: content.replace(/\r\n/g, '\n'), owner, context,
          inFunction: bodies.some((body) => body.start <= commentStart && commentEnd <= body.end),
        });
      }
    }
    let previousEnd = 0;
    for (let index = 0; index < tokens.length; index += 1) {
      scanGap(previousEnd, tokens[index].start, index);
      previousEnd = Math.max(previousEnd, tokens[index].end);
    }
    scanGap(previousEnd, text.length, tokens.length);
    const errors = source.parseDiagnostics.map((diagnostic) => {
      const start = diagnostic.start ?? 0;
      const point = source.getLineAndCharacterOfPosition(start);
      const message = ts.flattenDiagnosticMessageText(diagnostic.messageText, '\n');
      return `TS${diagnostic.code} (${point.line + 1},${point.character + 1}): ${message}`;
    });
    return { source, tokens, bodies, comments, errors, sha256: hash(text) };
  }

  function scanFile({ path, text }) {
    const { sha256, comments, errors } = analyze(path, text);
    return { path, sha256, comments, errors };
  }
  return { scanFile, extensions };
}
