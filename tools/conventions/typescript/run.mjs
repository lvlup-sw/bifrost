// The enrollment owns file selection. Native tools own rule semantics and fixes.
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const snapshot = path.dirname(fileURLToPath(import.meta.url));
const json = file => JSON.parse(fs.readFileSync(file, "utf8"));
const pins = json(path.join(snapshot, "pins.json"));
const invocation = process.cwd();
const nul = text => text.split("\0").filter(Boolean);
const within = (file, prefix) => prefix === "." || file === prefix || file.startsWith(prefix + "/");
const matches = (file, prefixes) => prefixes.some(prefix => within(file, prefix));

function run(bin, args, cwd, { input, env, allowed = [0] } = {}) {
  const result = spawnSync(bin, args, { cwd, input, env, encoding: "utf8", maxBuffer: 64 * 1024 * 1024 });
  if (result.error) throw result.error;
  if (!allowed.includes(result.status)) {
    throw new Error(`${path.basename(bin)} exited ${result.signal || result.status}: ${(result.stderr || result.stdout).slice(-4000)}`);
  }
  return result;
}

function relative(file) {
  if (typeof file !== "string" || !file || file.includes("\0") ||
      path.isAbsolute(file) || file !== path.posix.normalize(file) ||
      file === ".." || file.startsWith("../") || file.endsWith("/")) {
    throw new Error(`Expected normalized repository-relative path, got ${JSON.stringify(file)}`);
  }
  return file;
}

function readProjects(repo) {
  const { projects } = json(path.join(repo, "tools/conventions/enrollment.json"));
  if (!Array.isArray(projects) || !projects.length) throw new Error("Enrollment requires projects");
  const ids = new Set();
  for (const project of projects) {
    if (!project.id || ids.has(project.id)) throw new Error("Missing or duplicate project ID");
    ids.add(project.id);
    relative(project.root);
    for (const field of ["sources", "writable", "typedSources", "excluded", "triggers"]) {
      if (!Array.isArray(project[field])) throw new Error(`${project.id}: expected ${field} array`);
      project[field].forEach(relative);
    }
    if (!Array.isArray(project.capabilities) ||
        project.capabilities.some(key => !["syntax", "typed", "format"].includes(key))) {
      throw new Error(`${project.id}: invalid capabilities`);
    }
    if (project.capabilities.includes("typed")) relative(project.tsconfig);
  }
  return projects;
}

/** Only tracked regular files with no symlink ancestors are eligible. */
function sourceFiles(repo) {
  const records = nul(run("git", ["ls-files", "--stage", "-z"], repo).stdout);
  return records.flatMap(record => {
    const tab = record.indexOf("\t");
    const [mode, , stage] = record.slice(0, tab).split(" ");
    const file = record.slice(tab + 1);
    if (stage !== "0") throw new Error(`Unmerged index entry: ${file}`);
    if (!["100644", "100755"].includes(mode) || !/\.(?:[cm]?ts|tsx)$/i.test(file)) return [];
    const abs = path.join(repo, file);
    const stat = fs.lstatSync(abs, { throwIfNoEntry: false });
    return stat?.isFile() && fs.realpathSync(abs) === abs ? [file] : [];
  });
}

function nativeTool(context, name, bin = name) {
  const manifest = context.require.resolve(name + "/package.json");
  const info = json(manifest);
  if (info.version !== pins[name]) {
    throw new Error(`Expected ${name}@${pins[name]}, found ${info.version}`);
  }
  context.versions[name] = info.version;
  return path.resolve(path.dirname(manifest), info.bin[bin]);
}

function configFile(context, stage) {
  const override = context.project[stage + "Config"];
  return override ? path.join(context.repo, relative(override)) : path.join(snapshot, "config", stage + ".json");
}

function tsProject(context, files) {
  const manifest = context.require.resolve("typescript/package.json");
  const compiler = json(manifest);
  context.versions.typescript = compiler.version;
  const config = path.join(context.repo, context.project.tsconfig);
  const bin = path.resolve(path.dirname(manifest), compiler.bin.tsc);
  const result = run(process.execPath, [bin, "--project", config, "--showConfig"], context.cwd);
  const { files: projectFiles = [] } = JSON.parse(result.stdout);
  const members = new Set(projectFiles.map(name => path.resolve(path.dirname(config), name)));
  const missing = files.filter(file => !members.has(path.join(context.repo, file)));
  if (missing.length) throw new Error(`Outside ${context.project.tsconfig}: ${missing.join(", ")}`);
  return config;
}

function lint(context, stage, files, fix, diagnostics) {
  const bin = nativeTool(context, "oxlint");
  const args = [bin, "--config", configFile(context, stage), "--disable-nested-config", "--no-ignore", "--format", "json"];
  const env = { ...process.env };
  if (stage === "typed") {
    const config = tsProject(context, files);
    env.OXLINT_TSGOLINT_PATH = nativeTool(context, "tsrs", "tsrs-lint");
    delete env.TSRS_BINARY;
    args.push("--type-aware", "--tsconfig", config);
  }
  if (fix) args.push("--fix");
  for (let start = 0; start < files.length; start += 100) {
    const batch = files.slice(start, start + 100);
    const absolute = batch.map(file => path.join(context.repo, file));
    const proc = run(process.execPath, [...args, "--", ...absolute], context.cwd, { allowed: [0, 1], env });
    let data;
    try { data = JSON.parse(proc.stdout); }
    catch { throw new Error((proc.stderr || proc.stdout || "Expected Oxlint JSON").slice(-4000)); }
    if (data.number_of_files !== batch.length || !Array.isArray(data.diagnostics) ||
        (proc.status === 1 && !data.diagnostics.length) || proc.stderr.trim()) {
      throw new Error(proc.stderr || `Oxlint analyzed ${data.number_of_files} of ${batch.length} files: ${proc.stdout.slice(-1500)}`);
    }
    for (const diagnostic of data.diagnostics) {
      const file = path.relative(context.repo, path.resolve(context.cwd, diagnostic.filename));
      if (!batch.includes(file)) throw new Error(`Unexpected diagnostic path: ${file}`);
      const span = diagnostic.labels?.[0]?.span || {};
      diagnostics.push({ path: file, line: span.line, column: span.column, rule: diagnostic.code, message: diagnostic.message });
    }
  }
}

/** Use stdin for filenames the formatter can interpret as globs or split across output lines. */
function format(context, files, fix, diagnostics) {
  const bin = nativeTool(context, "oxfmt");
  const args = [bin, "--config", configFile(context, "format"), "--disable-nested-config",
    "--ignore-path", process.platform === "win32" ? "NUL" : "/dev/null"];
  const plain = [];
  const report = file => diagnostics.push({ path: file, rule: "format", message: "Formatting differs" });
  for (const file of files) {
    if (/^[a-zA-Z0-9_./ @+-]+$/.test(file)) { plain.push(file); continue; }
    const absolute = path.join(context.repo, file);
    const input = fs.readFileSync(absolute, "utf8");
    const result = run(process.execPath, [...args, "--stdin-filepath", absolute], context.cwd, { input });
    if (result.stdout !== input) {
      if (fix) fs.writeFileSync(absolute, result.stdout);
      else report(file);
    }
  }
  for (let start = 0; start < plain.length; start += 100) {
    const batch = plain.slice(start, start + 100);
    const result = run(process.execPath, [...args, fix ? "--write" : "--list-different", "--",
      ...batch.map(file => path.join(context.repo, file))], context.cwd, { allowed: fix ? [0] : [0, 1] });
    if (result.stderr.trim()) throw new Error(result.stderr.slice(-4000));
    if (!fix) {
      const lines = result.stdout.split(/\r?\n/).filter(Boolean);
      if (result.status === 1 && !lines.length) throw new Error("Oxfmt failed without listing files");
      for (const line of lines) {
        const file = path.relative(context.repo, path.resolve(context.cwd, line));
        if (!batch.includes(file)) throw new Error(`Unexpected Oxfmt output: ${line}`);
        report(file);
      }
    }
  }
}

function stageResult(context, stage, files, fix) {
  const diagnostics = [];
  context.versions = {};
  let error;
  try {
    if (files.length) {
      if (stage === "format") format(context, files, fix, diagnostics);
      else lint(context, stage, files, fix, diagnostics);
    }
  } catch (exception) { error = exception.message; }
  const status = error ? "unavailable" : diagnostics.length ? "findings" : files.length ? "clean" : "skipped";
  return { status, files: files.length, count: diagnostics.length, diagnostics, versions: context.versions, ...(error && { error }) };
}

/** Recheck after all fixes so reported locations describe the final working tree. */
function main(command, values, positionals) {
  if (!["check", "fix"].includes(command)) throw new Error("Expected check or fix");
  if (positionals.length && values["files-from"]) throw new Error("Use paths or --files-from");
  const repo = fs.realpathSync(run("git", ["rev-parse", "--show-toplevel"], invocation).stdout.trimEnd());
  const projects = readProjects(repo);
  if (values.project && !projects.some(project => project.id === values.project)) throw new Error("Unknown project: " + values.project);
  let selection;
  if (values["files-from"]) {
    selection = json(values["files-from"]);
    if (!Array.isArray(selection)) throw new Error("--files-from requires a JSON array of paths");
    selection.forEach(relative);
  } else if (positionals.length) {
    selection = positionals.map(file => relative(path.relative(repo, path.resolve(invocation, file))));
  } else if (command === "fix") {
    selection = nul(run("git", ["diff", "--name-only", "--diff-filter=ACMRT", "-z", "HEAD", "--"], repo).stdout);
  }
  const selected = selection && new Set(selection);
  const tracked = sourceFiles(repo).filter(file => !selected || selected.has(file));
  const results = [];
  for (const project of projects) {
    if (values.project && values.project !== project.id) continue;
    const cwd = path.resolve(repo, project.root);
    const context = { repo, cwd, require: createRequire(path.join(cwd, "package.json")), project };
    const sources = tracked.filter(file => matches(file, project.sources) && !matches(file, project.excluded));
    const eligible = command === "fix" ? sources.filter(file => matches(file, project.writable)) : sources;
    const stages = {};
    for (const stage of ["syntax", "typed", "format"]) {
      if (!project.capabilities.includes(stage)) {
        stages[stage] = { status: "skipped", files: 0, count: 0, diagnostics: [], reason: project.deferred?.[stage] || "Capability not enrolled" };
        continue;
      }
      const files = stage === "typed" ? eligible.filter(file => matches(file, project.typedSources)) : eligible;
      let result;
      if (command === "fix") result = stageResult(context, stage, files, true);
      stages[stage] = result || stageResult(context, stage, files, false);
    }
    if (command === "fix") {
      for (const stage of project.capabilities) {
        if (stages[stage].status === "unavailable") continue;
        const files = stage === "typed" ? eligible.filter(file => matches(file, project.typedSources)) : eligible;
        stages[stage] = stageResult(context, stage, files, false);
      }
    }
    results.push({ id: project.id, stages, outsideTypedCoverage: eligible.filter(file => !matches(file, project.typedSources)) });
  }
  const statuses = results.flatMap(project => Object.values(project.stages).map(stage => stage.status));
  const status = statuses.includes("unavailable") ? "unavailable" : statuses.includes("findings") ? "findings" : "clean";
  return { command, status, projects: results };
}

const [command, ...args] = process.argv.slice(2);
let values = {};
let report;
try {
  const parsed = parseArgs({ args, allowPositionals: true, options: {
    project: { type: "string" }, report: { type: "string" }, "files-from": { type: "string" },
  } });
  values = parsed.values;
  report = main(command, values, parsed.positionals);
} catch (error) { report = { command, status: "unavailable", error: error.message, projects: [] }; }
const output = JSON.stringify(report, null, 2) + "\n";
if (values.report) fs.writeFileSync(values.report, output);
process.stdout.write(output);
process.exitCode = { clean: 0, findings: 1, unavailable: 2 }[report.status];
