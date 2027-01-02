/**
 * Bifrost TypeScript convention rules, BFT000 to BFT009. Bifrost owns this tool; the snapshot in
 * `tools/conventions/typescript/` belongs to the shared CI maintainers.
 *
 * The typed projects of `tools/conventions/enrollment.json` are checked with a compiler program, so BFT001
 * to BFT004 and BFT006 to BFT008 read the static type of a value, and BFT009 checks clean-break declarations
 * across each typed package. BFT000, BFT005, and BFT009 (`@deprecated` JSDoc tags) read the tree and also
 * apply to each script of `tools/conventions/script-enrollment.json`. No rule has a setting, a baseline
 * or an inline exemption.
 *
 * Usage, from any directory:
 *
 *     node tools/conventions/bifrost-ts-rules.mjs --project bifrost-sdk
 *     node tools/conventions/bifrost-ts-rules.mjs --project bifrost-wire
 *     node tools/conventions/bifrost-ts-rules.mjs --scripts
 *     node tools/conventions/bifrost-ts-rules.mjs --all [--summary] [--rules BFT005,BFT008]
 *
 * Each finding is one line, `path:line:col BFTnnn message`, and each scope ends with a total by rule. The
 * exit code is 0 for no finding, 1 for findings and 2 when the check could not run.
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { checkCleanBreakProgram, checkDeprecatedTags } from "./bifrost-ts-rules/clean-break.mjs";
import { classify, loadEnrollment, trackedSources } from "./bifrost-ts-rules/enrollment.mjs";
import { loadTypeScript, projectProgram, repoRoot, virtualProgram } from "./bifrost-ts-rules/program.mjs";
import { checkSuppressions } from "./bifrost-ts-rules/suppressions.mjs";
import { reporter } from "./bifrost-ts-rules/syntax.mjs";
import { checkTyped } from "./bifrost-ts-rules/typed.mjs";
import { createTypeFacts } from "./bifrost-ts-rules/types.mjs";
import { checkZeroArrow } from "./bifrost-ts-rules/zero-arrow.mjs";

export { classify } from "./bifrost-ts-rules/enrollment.mjs";
export { maxControlFlowDepth } from "./bifrost-ts-rules/zero-arrow.mjs";

/** Every rule of the tool. */
export const ruleIds = Object.freeze([
  "BFT000",
  "BFT001",
  "BFT002",
  "BFT003",
  "BFT004",
  "BFT005",
  "BFT006",
  "BFT007",
  "BFT008",
  "BFT009",
]);

/** The project whose settings a source text outside a project is checked with. */
const fixtureConfig = "contracts/sdk/tsconfig.json";

/** Orders findings by file, line, column and rule. */
function byPosition(left, right) {
  return (
    left.file.localeCompare(right.file) ||
    left.line - right.line ||
    left.column - right.column ||
    left.id.localeCompare(right.id)
  );
}

/** Gives the script kind of a file by its extension. */
function scriptKind(ts, file) {
  const extension = path.extname(file).toLowerCase();
  const kinds = new Map([
    [".ts", ts.ScriptKind.TS],
    [".mts", ts.ScriptKind.TS],
    [".cts", ts.ScriptKind.TS],
    [".tsx", ts.ScriptKind.TSX],
    [".jsx", ts.ScriptKind.JSX],
  ]);
  return kinds.get(extension) ?? ts.ScriptKind.JS;
}

/** Collects the findings of the rules that read the tree only: BFT000, BFT005, and BFT009 `@deprecated`. */
function checkTree(ts, file, sourceFile, findings) {
  const report = reporter(file, sourceFile, findings);
  for (const diagnostic of sourceFile.parseDiagnostics) {
    const location = { getStart: () => diagnostic.start ?? 0 };
    const message = ts.flattenDiagnosticMessageText(diagnostic.messageText, " ");
    report("BFT000", location, `Cannot check invalid syntax: ${message}`, "syntax");
  }
  if (sourceFile.parseDiagnostics.length) return;
  checkSuppressions(ts, sourceFile, report);
  checkDeprecatedTags(ts, sourceFile, report);
  checkZeroArrow(ts, sourceFile, report);
}

/**
 * Checks one script text with the rules that read the tree only, BFT000, BFT005, and BFT009 `@deprecated`.
 *
 * @param {string} file Repository-relative path; its extension selects the syntax.
 * @param {string} text Source text.
 * @param {object} [ts] Loaded TypeScript module.
 * @returns {Array<{id: string, file: string, line: number, column: number, message: string, clause?: string}>}
 */
export function checkScript(file, text, ts = loadTypeScript()) {
  const findings = [];
  const sourceFile = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true, scriptKind(ts, file));
  checkTree(ts, file, sourceFile, findings);
  return findings.sort(byPosition);
}

/** Collects the findings of every rule in the given files of one program. */
function checkProgram(ts, root, program, files) {
  const facts = createTypeFacts(ts, program, root);
  const findings = [];
  const cleanBreakEntries = [];
  for (const file of files) {
    const sourceFile = program.getSourceFile(path.resolve(root, file));
    if (sourceFile === undefined) {
      throw new Error(`${file} is enrolled but is not part of the compiler program of its project.`);
    }
    checkTree(ts, file, sourceFile, findings);
    if (sourceFile.parseDiagnostics.length) continue;
    const report = reporter(file, sourceFile, findings);
    checkTyped({ ts, facts, file, report }, sourceFile);
    cleanBreakEntries.push({ file, sourceFile, report });
  }
  checkCleanBreakProgram(ts, cleanBreakEntries);
  return findings.sort(byPosition);
}

/**
 * Checks source texts with every rule, in one compiler program with the settings of the SDK. A text takes
 * the place of a file on disk with the same path, and an import of another SDK file reads that file.
 *
 * @param {Record<string, string>} sources Source text by repository-relative path.
 * @param {object} [ts] Loaded TypeScript module.
 */
export function checkSources(sources, ts = loadTypeScript()) {
  const program = virtualProgram(ts, repoRoot, fixtureConfig, sources);
  return checkProgram(ts, repoRoot, program, Object.keys(sources));
}

/** Checks one source text with every rule. See `checkSources`. */
export function checkSource(file, text, ts = loadTypeScript()) {
  return checkSources({ [file]: text }, ts);
}

/** Checks the enrolled sources of one typed project with every rule. */
export function checkProject(id, root = repoRoot, ts = loadTypeScript(root)) {
  const enrollment = loadEnrollment(root);
  const project = enrollment.projects.find((candidate) => candidate.id === id);
  if (project === undefined) {
    throw new Error(`No typed project '${id}' in tools/conventions/enrollment.json.`);
  }
  const sorted = classify(enrollment, trackedSources(root));
  const files = sorted.byProject.get(id);
  const program = projectProgram(ts, root, project.tsconfig);
  const enrolled = new Set([...files, ...project.excluded]);
  const findings = checkProgram(ts, root, program, files);
  for (const source of program.getRootFileNames()) {
    const file = path.relative(root, source).replaceAll("\\", "/");
    if (enrolled.has(file)) continue;
    const message = `This source of ${project.tsconfig} must be enrolled in ${id}.`;
    findings.push({ id: "BFT000", file, line: 1, column: 1, message, clause: "enrollment" });
  }
  return { scope: id, files, findings: findings.sort(byPosition) };
}

/** Checks the closed world of the enrollment, and each enrolled script with BFT000 and BFT005. */
export function checkScripts(root = repoRoot, ts = loadTypeScript(root)) {
  const sorted = classify(loadEnrollment(root), trackedSources(root));
  const findings = sorted.scripts.flatMap((file) =>
    checkScript(file, fs.readFileSync(path.join(root, file), "utf8"), ts),
  );
  return { scope: "scripts", files: sorted.scripts, findings: [...sorted.problems, ...findings].sort(byPosition) };
}

/** Counts findings by rule, as `BFT005=3, BFT008=1`. */
function breakdown(findings) {
  const counts = ruleIds
    .map((id) => [id, findings.filter((finding) => finding.id === id).length])
    .filter(([, count]) => count > 0);
  return counts.map(([id, count]) => `${id}=${count}`).join(", ") || "none";
}

/** Prints the findings of one scope and its total. */
function printScope(result, options) {
  const findings = result.findings.filter((finding) => options.rules.has(finding.id));
  const lines = findings.map(
    (finding) => `${finding.file}:${finding.line}:${finding.column} ${finding.id} ${finding.message}`,
  );
  const listed = options.summary ? [] : lines;
  const tally = `bifrost-ts-rules: ${result.scope}: ${findings.length} findings in ${result.files.length} files (${breakdown(findings)})`;
  console.log([...listed, tally].join("\n"));
  return findings.length;
}

/** Reads the command line. */
function parseArguments(argv) {
  const options = { scopes: [], rules: new Set(ruleIds), summary: false };
  const flags = new Map([
    ["--scripts", () => options.scopes.push("scripts")],
    ["--all", () => options.scopes.push("bifrost-sdk", "bifrost-wire", "scripts")],
    ["--summary", () => (options.summary = true)],
    ["--project", (value) => options.scopes.push(required(value, "--project"))],
    ["--rules", (value) => (options.rules = new Set(required(value, "--rules").split(",")))],
  ]);
  const valued = new Set(["--project", "--rules"]);
  for (let index = 0; index < argv.length; index += 1) {
    const flag = flags.get(argv[index]);
    if (flag === undefined) {
      throw new Error(`Unknown argument '${argv[index]}'. Use --project ID, --scripts, --all, --summary or --rules LIST.`);
    }
    flag(argv[index + 1]);
    index += valued.has(argv[index]) ? 1 : 0;
  }
  const unknown = [...options.rules].filter((id) => !ruleIds.includes(id));
  if (unknown.length) throw new Error(`Unknown rule selection: ${unknown.join(", ")}`);
  return options;
}

/** Gives the value of a flag, or fails when it is absent. */
function required(value, flag) {
  if (value === undefined || value.startsWith("--")) {
    throw new Error(`${flag} needs a value.`);
  }
  return value;
}

/** Runs the scopes of the command line and gives the exit code. */
function main(argv) {
  const options = parseArguments(argv);
  if (options.scopes.length === 0) {
    throw new Error("Name a scope: --project ID, --scripts or --all.");
  }
  const ts = loadTypeScript(repoRoot);
  const totals = options.scopes.map((scope) =>
    printScope(scope === "scripts" ? checkScripts(repoRoot, ts) : checkProject(scope, repoRoot, ts), options),
  );
  const total = totals.reduce((sum, count) => sum + count, 0);
  if (options.scopes.length > 1) {
    console.log(`bifrost-ts-rules: total: ${total} findings`);
  }
  return total === 0 ? 0 : 1;
}

/** Runs `main` and turns a failure into exit code 2. */
function run(argv) {
  try {
    process.exitCode = main(argv);
  } catch (error) {
    console.error(`bifrost-ts-rules: ${error instanceof Error ? error.message : String(error)}`);
    process.exitCode = 2;
  }
}

if (process.argv[1] !== undefined && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  run(process.argv.slice(2));
}
