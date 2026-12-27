// Bifrost-specific TypeScript AST convention rules (BFT001–BFT004).
// Owned by Bifrost (separate from the org-vendored tools/conventions/typescript/ snapshot).
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, "../..");

function loadTypeScript(root) {
  const candidates = [
    path.join(root, "contracts/sdk/node_modules/typescript/package.json"),
    path.join(root, "contracts/node_modules/typescript/package.json"),
  ];
  for (const candidate of candidates) {
    if (fs.existsSync(candidate)) {
      const req = createRequire(candidate);
      return req("typescript");
    }
  }
  throw new Error("Could not resolve TypeScript compiler from contracts/sdk or contracts node_modules.");
}

function enclosingFunctionOrClassNames(ts, node) {
  const names = [];
  let current = node.parent;
  while (current) {
    if (
      (ts.isClassDeclaration(current) || ts.isClassExpression(current)) &&
      current.name
    ) {
      names.push(current.name.text);
    } else if (
      (ts.isFunctionDeclaration(current) ||
        ts.isMethodDeclaration(current) ||
        ts.isFunctionExpression(current)) &&
      current.name &&
      ts.isIdentifier(current.name)
    ) {
      names.push(current.name.text);
    } else if (ts.isVariableDeclaration(current) && ts.isIdentifier(current.name)) {
      names.push(current.name.text);
    }
    current = current.parent;
  }
  return names;
}

function insideAny(ts, node, allowedOwners) {
  const names = enclosingFunctionOrClassNames(ts, node);
  return names.some(name => allowedOwners.has(name));
}

function insideRunFencedCallback(ts, node) {
  let current = node.parent;
  while (current) {
    if (
      ts.isCallExpression(current) &&
      ts.isPropertyAccessExpression(current.expression) &&
      current.expression.name.text === "runFenced"
    ) {
      return true;
    }
    current = current.parent;
  }
  return false;
}

function lineAndColumn(sourceFile, node) {
  const pos = sourceFile.getLineAndCharacterOfPosition(node.getStart(sourceFile));
  return { line: pos.line + 1, column: pos.character + 1 };
}

function textOf(expr, sourceFile) {
  return expr.getText(sourceFile);
}

function hasSignalOption(ts, callExpr) {
  if (callExpr.arguments.length < 3) return false;
  const opts = callExpr.arguments[2];
  if (ts.isObjectLiteralExpression(opts)) {
    return opts.properties.some(
      prop =>
        (ts.isPropertyAssignment(prop) || ts.isShorthandPropertyAssignment(prop)) &&
        ts.isIdentifier(prop.name) &&
        prop.name.text === "signal",
    );
  }
  return false;
}

function looksLikeHttp2StreamName(name) {
  return /(?:^|\.)(?:stream|req|request|res|response|inbound|serverStream|clientStream)$/i.test(name);
}

function looksLikeHttp2SessionName(name) {
  return /(?:^|\.)(?:session|clientSession|h2Session|http2Session)$/i.test(name);
}

/**
 * Checks one TypeScript source text for BFT001–BFT004 violations.
 *
 * @param {string} filePath Repo-relative or virtual path.
 * @param {string} sourceText TypeScript source text.
 * @param {object} [ts] Optional loaded TypeScript module.
 * @returns {Array<{id: string, file: string, line: number, column: number, message: string}>}
 */
export function checkSource(filePath, sourceText, ts = loadTypeScript(repoRoot)) {
  const findings = [];
  const sourceFile = ts.createSourceFile(filePath, sourceText, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
  const readerOwners = new Set(["BoundedUtf8StreamReader"]);
  const responderOwners = new Set(["Http2Responder"]);
  const streamOwners = new Set(["BoundedUtf8StreamReader", "Http2Responder"]);
  const fenceOwners = new Set(["AttemptController"]);

  const push = (id, node, message) => {
    const { line, column } = lineAndColumn(sourceFile, node);
    findings.push({ id, file: filePath, line, column, message });
  };

  function visit(node) {
    if (ts.isCallExpression(node) && ts.isPropertyAccessExpression(node.expression)) {
      const targetText = textOf(node.expression.expression, sourceFile);
      const method = node.expression.name.text;

      if (!insideAny(ts, node, readerOwners)) {
        if (
          method === "on" &&
          node.arguments.length >= 1 &&
          ts.isStringLiteral(node.arguments[0]) &&
          node.arguments[0].text === "data" &&
          looksLikeHttp2StreamName(targetText)
        ) {
          push(
            "BFT001",
            node,
            `Raw '${targetText}.on("data", ...)' bypasses maxInboundBytes; read streams through BoundedUtf8StreamReader.`,
          );
        }

        if (targetText === "Buffer" && method === "concat") {
          push(
            "BFT001",
            node,
            "Raw 'Buffer.concat(...)' outside BoundedUtf8StreamReader risks unbounded stream buffering; use BoundedUtf8StreamReader.",
          );
        }

        if (
          method === "toString" &&
          node.arguments.length >= 1 &&
          ts.isStringLiteral(node.arguments[0]) &&
          /^utf-?8$/i.test(node.arguments[0].text) &&
          /(?:^|\.)(?:chunk|buf|buffer|part)$/i.test(targetText)
        ) {
          push(
            "BFT001",
            node,
            `Raw '${targetText}.toString("utf8")' splits multi-byte UTF-8 frames; decode through BoundedUtf8StreamReader (StringDecoder).`,
          );
        }
      }

      const isJobRun = /(?:^|\.)job$/.test(targetText) && method === "run";
      const isWorkerCallback =
        /(?:^|\.)(?:callbacks|transport|client)$/.test(targetText) &&
        (method === "recordEffect" ||
          method === "recordMemo" ||
          method === "completeAttempt" ||
          method === "failAttempt");
      if ((isJobRun || isWorkerCallback) && !insideRunFencedCallback(ts, node) && !insideAny(ts, node, fenceOwners)) {
        push(
          "BFT002",
          node,
          `Calling '${targetText}.${method}(...)' outside AttemptController.runFenced misses pre/post-await lease fences.`,
        );
      }

      if (
        (method === "on" || method === "addListener") &&
        looksLikeHttp2SessionName(targetText) &&
        !hasSignalOption(ts, node) &&
        !insideAny(ts, node, new Set(["DisposableSessionListener", "bindSessionListener"]))
      ) {
        push(
          "BFT003",
          node,
          `Attaching '${targetText}.${method}(...)' without an AbortSignal or disposable listener scope leaks session listeners.`,
        );
      }

      if (
        ((method === "respond" && !insideAny(ts, node, responderOwners)) ||
          ((method === "end" || method === "close") && !insideAny(ts, node, streamOwners))) &&
        looksLikeHttp2StreamName(targetText)
      ) {
        push(
          "BFT004",
          node,
          `Direct '${targetText}.${method}(...)' outside Http2Responder/BoundedUtf8StreamReader risks post-header crashes or undrained 413 streams.`,
        );
      }
    }

    if (ts.isForOfStatement(node) && node.awaitModifier !== undefined) {
      const iterableText = textOf(node.expression, sourceFile);
      if (looksLikeHttp2StreamName(iterableText) && !insideAny(ts, node, streamOwners)) {
        push(
          "BFT004",
          node,
          `Raw 'for await (... of ${iterableText})' destroys the stream on early return; read via BoundedUtf8StreamReader using stream.iterator({ destroyOnReturn: false }).`,
        );
      }
    }

    ts.forEachChild(node, visit);
  }

  visit(sourceFile);
  return findings;
}

/**
 * Checks all .ts files under the specified directories or file paths.
 */
export function checkFiles(repo, relativeFiles, activeRules = new Set(["BFT001", "BFT002", "BFT003", "BFT004"])) {
  const ts = loadTypeScript(repo);
  const allFindings = [];
  for (const rel of relativeFiles) {
    const abs = path.join(repo, rel);
    const source = fs.readFileSync(abs, "utf8");
    for (const finding of checkSource(rel, source, ts)) {
      if (activeRules.has(finding.id)) {
        allFindings.push(finding);
      }
    }
  }
  return allFindings;
}

function collectTsFiles(repo, targets) {
  const files = [];
  for (const target of targets) {
    const abs = path.join(repo, target);
    const stat = fs.statSync(abs);
    if (stat.isFile()) {
      files.push(target);
    } else if (stat.isDirectory()) {
      for (const entry of fs.readdirSync(abs, { withFileTypes: true })) {
        const child = path.posix.join(target, entry.name);
        if (entry.isDirectory()) {
          files.push(...collectTsFiles(repo, [child]));
        } else if (entry.isFile() && /\.(?:[cm]?ts|tsx)$/i.test(entry.name)) {
          files.push(child);
        }
      }
    }
  }
  return files.sort();
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  const args = process.argv.slice(2);
  let active = new Set(["BFT001", "BFT002", "BFT003", "BFT004"]);
  const targets = [];
  for (let i = 0; i < args.length; i++) {
    if (args[i] === "--rules" && i + 1 < args.length) {
      active = new Set(
        args[++i]
          .split(",")
          .map(s => s.trim())
          .filter(Boolean),
      );
    } else {
      targets.push(args[i]);
    }
  }

  const files = collectTsFiles(repoRoot, targets.length > 0 ? targets : ["contracts/sdk/src"]);
  const findings = checkFiles(repoRoot, files, active);
  if (findings.length > 0) {
    for (const f of findings) {
      console.error(`${f.file}:${f.line}:${f.column}: error ${f.id}: ${f.message}`);
    }
    process.exit(1);
  }
  console.log(`bifrost-ts-rules: checked ${files.length} files (${[...active].sort().join(", ") || "none"} active) — 0 violations.`);
}
