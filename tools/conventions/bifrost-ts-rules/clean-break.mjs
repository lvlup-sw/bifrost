/**
 * BFT009, CleanBreakRule (U-23): bans `@deprecated` JSDoc tags across every enrolled TypeScript and
 * JavaScript file, and bans `*Legacy*` / `*Backcompat*` / `*Deprecated*` declarations and coexisting
 * `*V1` + `*V2` sibling declarations across typed TypeScript packages.
 */
import { commentsOf, pointNode } from "./suppressions.mjs";

const compatPattern = /(legacy|backcompat|deprecated)/i;
const versionedPattern = /^([A-Za-z0-9_]*[A-Za-z0-9])V([1-9][0-9]*)$/;

/** Reports each `@deprecated` JSDoc tag in the comments of one source file. */
export function checkDeprecatedTags(ts, sourceFile, report) {
  for (const comment of commentsOf(ts, sourceFile)) {
    reportDeprecatedInComment(sourceFile, comment, report);
  }
}

/** Reports `@deprecated` tags in one block or line comment. */
function reportDeprecatedInComment(sourceFile, comment, report) {
  const text = sourceFile.text.slice(comment.pos, comment.end);
  let offset = comment.pos;
  for (const line of text.split(/[\r\n\u2028\u2029]/)) {
    const tagColumn = deprecatedTagColumn(line);
    if (tagColumn >= 0) {
      report(
        "BFT009",
        pointNode(sourceFile, offset + tagColumn),
        "Do not retain @deprecated declarations; delete the old symbol as a clean break (U-23).",
        "deprecated",
      );
    }
    offset += line.length + 1;
  }
}

/** Gives the column of a `@deprecated` JSDoc tag on a comment line, or `-1` when absent. */
function deprecatedTagColumn(line) {
  const match = /^\s*(?:\/\*\*?|\*|\/\/)?\s*(@deprecated)\b/.exec(line);
  return match === null ? -1 : line.indexOf(match[1]);
}

/**
 * Checks every typed source file of one program for `*Legacy*`/`*Backcompat*`/`*Deprecated*`
 * declarations and coexisting `*V1`/`*V2` sibling declarations.
 */
export function checkCleanBreakProgram(ts, entries) {
  const versionedByStem = new Map();
  for (const entry of entries) {
    collectFileDeclarations(ts, entry, versionedByStem);
  }
  for (const [stem, items] of versionedByStem) {
    reportMultiVersionGroup(stem, items);
  }
}

/** Inspects top-level and member declarations in one typed source file. */
function collectFileDeclarations(ts, entry, versionedByStem) {
  const visit = (node, scopeKey) => {
    inspectDeclarationNode(ts, entry, node, scopeKey, versionedByStem);
    const nextScope = childScopeKey(ts, node, scopeKey);
    if (nextScope !== undefined) {
      ts.forEachChild(node, (child) => visit(child, nextScope));
    }
  };
  ts.forEachChild(entry.sourceFile, (child) => visit(child, "module"));
}

/** Gives the child scope key when descending into declaration containers, or `undefined` inside bodies. */
function childScopeKey(ts, node, scopeKey) {
  if (
    ts.isVariableStatement(node) ||
    ts.isVariableDeclarationList(node) ||
    ts.isModuleBlock(node)
  ) {
    return scopeKey;
  }
  if (
    (ts.isClassDeclaration(node) ||
      ts.isInterfaceDeclaration(node) ||
      ts.isEnumDeclaration(node) ||
      ts.isModuleDeclaration(node)) &&
    node.name !== undefined
  ) {
    return `${scopeKey}.${node.name.text}`;
  }
  return undefined;
}

/** Checks one declaration node for compatibility naming and versioned stems. */
function inspectDeclarationNode(ts, entry, node, scopeKey, versionedByStem) {
  const nameNode = declarationNameNode(ts, node);
  if (nameNode === undefined || !ts.isIdentifier(nameNode)) {
    return;
  }
  const name = nameNode.text;
  if (compatPattern.test(name)) {
    entry.report(
      "BFT009",
      nameNode,
      `Declaration '${name}' retains legacy/backcompat naming; use a single clean-break domain name (U-23).`,
      "legacy-name",
    );
  }
  const match = versionedPattern.exec(name);
  if (match === null || scopeKey !== "module") {
    return;
  }
  const stem = match[1];
  const version = Number(match[2]);
  const bucket = versionedByStem.get(stem) ?? [];
  bucket.push({ name, version, nameNode, report: entry.report });
  versionedByStem.set(stem, bucket);
}

/** Extracts the identifier node of a declaration, or `undefined` for non-declarations. */
function declarationNameNode(ts, node) {
  if (
    ts.isFunctionDeclaration(node) ||
    ts.isClassDeclaration(node) ||
    ts.isInterfaceDeclaration(node) ||
    ts.isTypeAliasDeclaration(node) ||
    ts.isEnumDeclaration(node) ||
    ts.isVariableDeclaration(node) ||
    ts.isMethodDeclaration(node) ||
    ts.isMethodSignature(node) ||
    ts.isPropertyDeclaration(node) ||
    ts.isPropertySignature(node) ||
    ts.isGetAccessorDeclaration(node) ||
    ts.isSetAccessorDeclaration(node) ||
    ts.isEnumMember(node)
  ) {
    return node.name;
  }
  return undefined;
}

/** Reports every declaration of a stem that has two or more live version suffixes. */
function reportMultiVersionGroup(stem, items) {
  const versions = [...new Set(items.map((item) => item.version))].sort((a, b) => a - b);
  if (versions.length < 2) {
    return;
  }
  const label = versions.map((v) => `V${v}`).join("/");
  for (const item of items) {
    item.report(
      "BFT009",
      item.nameNode,
      `Declaration '${item.name}' coexists with ${label} siblings of '${stem}'; keep one contract generation (U-23).`,
      "multi-version",
    );
  }
}
