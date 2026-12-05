// node standards/typescript/tests/native.mjs, optionally with npm_config_offline=true.
import { editorFormat } from "./editor.mjs";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";

const tests = path.dirname(fileURLToPath(import.meta.url));
const repo = fs.mkdtempSync(path.join(os.tmpdir(), "levelup-ts-native-"));
const source = path.join(repo, "src");
const snapshot = path.join(repo, "tools/conventions/typescript");
function exec(bin, args, expected = 0, cwd = repo) {
  const r = spawnSync(bin, args, { cwd, encoding: "utf8" });
  assert.equal(r.status, expected, `${bin} ${args.join(" ")}\n${r.stderr}\n${r.stdout}`);
  return r.stdout;
}
const run = (cmd, args = [], status = 0, cwd = repo) =>
  JSON.parse(exec(process.execPath, [path.join(snapshot, "run.mjs"), cmd, ...args], status, cwd));
function write(file, content) {
  fs.writeFileSync(path.join(repo, file), typeof content === "string" ? content : JSON.stringify(content));
}
function read(file) { return fs.readFileSync(path.join(repo, file), "utf8"); }

try {
  fs.mkdirSync(source);
  fs.mkdirSync(snapshot, { recursive: true });
  for (const entry of ["config", "pins.json", "run.mjs", "check-comments.mjs", "comment-scanner.mjs", "comment-placement.json"]) {
    fs.cpSync(path.join(tests, "..", entry), path.join(snapshot, entry), { recursive: true });
  }
  for (const file of ["package.json", "package-lock.json"]) fs.copyFileSync(path.join(tests, file), path.join(repo, file));
  exec("npm", ["ci", "--ignore-scripts", "--no-audit", "--no-fund"]);
  const oxlint = path.join(repo, "node_modules/oxlint/bin/oxlint");
  for (const [stage, rules] of [
    ["syntax", ["no-debugger", "no-unsafe-finally"]],
    ["typed", ["typescript/await-thenable", "typescript/no-floating-promises"]],
  ]) {
    const effective = JSON.parse(exec(process.execPath, [oxlint, "--print-config", "-c", path.join(snapshot, "config", stage + ".json")]));
    assert.deepEqual(Object.keys(effective.rules).sort(), rules);
  }
  fs.copyFileSync(path.join(snapshot, "config/format.json"), path.join(repo, ".oxfmtrc.json"));
  write(".gitignore", "node_modules\n");
  write(".editorconfig", "root = true\n[*]\nindent_style = space\nindent_size = 4\nend_of_line = lf\n");
  write("tsconfig.json", { compilerOptions: { target: "ES2022", strict: true }, include: ["src/**/*.ts"], exclude: ["src/test.ts"] });
  const project = { id: "fixture", root: ".", tsconfig: "tsconfig.json",
    sources: ["src"], typedSources: ["src/case.ts", "src/api.ts"], writable: ["src"], excluded: ["src/generated.ts"],
    triggers: ["tsconfig.json"], capabilities: ["syntax", "typed", "format"] };
  write("tools/conventions/enrollment.json", { projects: [project] });
  write("src/api.ts", "export async function send(): Promise<void> {}\n");
  write("src/case.ts", 'import { send } from "./api";\nexport async function run() {\n    await send();\n}\n');
  write("src/generated.ts", "debugger;\n");
  write("src/test.ts", "export {};\n");
  exec("git", ["init", "-q"]);
  exec("git", ["add", "."]);
  exec("git", ["-c", "user.name=Test", "-c", "user.email=test@localhost", "commit", "-qm", "fixture"]);
  assert.equal(run("check").status, "clean");
  const placement = [path.join(snapshot, "check-comments.mjs"), "--root", repo,
    "--enrollment", "tools/conventions/enrollment.json", "--project", "fixture"];
  write("src/generated.ts", "function generated() { /* skipped */ }\n");
  assert.match(exec(process.execPath, placement), /0 findings in 3 files/);
  const cleanCase = read("src/case.ts");
  write("src/case.ts", "function read() { /* units */ return 1; }\n");
  assert.match(exec(process.execPath, placement, 1), /case\.ts.*comments\/no-function-body/);
  write("src/case.ts", "function broken( {");
  exec(process.execPath, placement, 2);
  write("src/case.ts", cleanCase);
  write("src/generated.ts", "debugger;\n");


  write("src/case.ts", 'import "./z";\nimport "./a";\nimport { send } from "./api";\nexport async function run(){\nsend();\nawait 42;\ndebugger;\ntry {return 1;}finally{return 2;}\n}\n');
  const seeded = read("src/case.ts");
  const editor = await editorFormat(repo, "src/case.ts");
  write("tools/conventions/enrollment.json", { projects: [{ ...project, capabilities: ["format"] }] });
  run("fix", ["src/case.ts"]);
  assert.equal(read("src/case.ts"), editor);
  write("tools/conventions/enrollment.json", { projects: [project] });
  write("src/case.ts", seeded);
  const bad = run("check", [], 1).projects[0];
  assert.deepEqual(bad.outsideTypedCoverage, ["src/test.ts"]);
  assert.deepEqual(bad.stages.syntax.diagnostics.map(d => [d.rule, d.line]).sort(),
    [["eslint(no-debugger)", 7], ["eslint(no-unsafe-finally)", 8]]);
  assert.deepEqual(bad.stages.typed.diagnostics.map(d => [d.rule, d.line]).sort(),
    [["typescript(await-thenable)", 6], ["typescript(no-floating-promises)", 5]]);
  assert.equal(bad.stages.format.count, 1);
  const compiler = path.join(repo, "node_modules/typescript");
  const compiler7 = path.join(repo, "node_modules/typescript7");
  fs.renameSync(compiler, compiler + ".v5");
  fs.renameSync(compiler7, compiler);
  try {
    const typed = run("check", [], 1).projects[0].stages.typed;
    assert.equal(typed.versions.typescript, "7.0.2");
    assert.deepEqual(typed.diagnostics, bad.stages.typed.diagnostics);
    write("tools/conventions/enrollment.json", { projects: [{ ...project, typedSources: ["src/test.ts"] }] });
    assert.match(run("check", [], 2).projects[0].stages.typed.error, /Outside tsconfig/);
    write("src/case.ts", 'import { send } from "./api";\nexport async function run() {\n    await send();\n}\n');
    write("tools/conventions/enrollment.json", { projects: [project] });
    assert.equal(run("check").projects[0].stages.typed.status, "clean");
    write("src/case.ts", seeded);
  } finally {
    fs.renameSync(compiler, compiler7);
    fs.renameSync(compiler + ".v5", compiler);
  }

  write("empty.json", []);
  assert.equal(run("fix", ["--files-from", "empty.json"]).projects[0].stages.format.files, 0);
  exec("git", ["add", "src/case.ts"]);
  const index = exec("git", ["diff", "--cached", "--binary"]);
  run("fix", [], 1);
  assert.equal(exec("git", ["diff", "--cached", "--binary"]), index);
  const once = read("src/case.ts");
  assert.match(once, /^import "\.\/z";\nimport "\.\/a";/);
  assert.match(once, /\n    send\(\);/);
  run("fix", ["case.ts"], 1, source);
  assert.equal(read("src/case.ts"), once);
  assert.equal(read("src/generated.ts"), "debugger;\n");

  const backend = path.join(repo, "node_modules/tsrs/bin/tsrs-lint");
  fs.renameSync(backend, backend + ".disabled");
  const failed = run("check", [], 2).projects[0].stages;
  assert.equal(failed.syntax.status, "findings");
  assert.equal(failed.typed.status, "unavailable");
  assert.equal(failed.format.status, "clean");
  fs.renameSync(backend + ".disabled", backend);
  project.typedSources.push("src/test.ts");
  write("tools/conventions/enrollment.json", { projects: [project] });
  assert.match(run("check", [], 2).projects[0].stages.typed.error, /Outside tsconfig/);
  project.typedSources.pop();
  write("tools/conventions/enrollment.json", { projects: [project] });

  write("src/case.ts", 'import { send } from "./api";\nexport async function run() {\n    await send();\n}\n');
  const report = run("check", ["--report", "result.json"]);
  assert.deepEqual(report, JSON.parse(read("result.json")));
  fs.unlinkSync(path.join(source, "case.ts"));
  fs.symlinkSync("generated.ts", path.join(source, "case.ts"));
  assert.equal(run("fix").projects[0].stages.format.files, 0);
  assert.equal(read("src/generated.ts"), "debugger;\n");
  console.log("Native qualification passed (pinned rules, coverage, isolation, reporting and fix stability).");
} finally { if (process.env.KEEP_CONVENTIONS_FIXTURE) console.error(repo); else fs.rmSync(repo, { recursive: true, force: true }); }
