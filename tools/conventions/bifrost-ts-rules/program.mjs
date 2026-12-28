/**
 * Builds the compiler programs of the typed rules: one for an enrolled project, from its own
 * `tsconfig.json`, and one for source texts that are not on disk, which the tests use. Parsed files of the
 * standard library and of Node are kept between programs, so a second program costs little.
 */
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

/** The repository root, two levels above `tools/conventions`. */
export const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../..");

/** The packages whose locked compiler the rules use, in order of preference. */
const compilerHomes = ["contracts/sdk", "contracts"];

/** Loads the TypeScript compiler that an enrolled package locks. */
export function loadTypeScript(root = repoRoot) {
  const home = compilerHomes
    .map((folder) => path.join(root, folder, "node_modules/typescript/package.json"))
    .find((manifest) => fs.existsSync(manifest));
  if (home === undefined) {
    throw new Error("No TypeScript compiler: run 'npm ci --ignore-scripts' in contracts/sdk or contracts.");
  }
  return createRequire(home)("typescript");
}

/** Reads the compiler settings and root files of one `tsconfig.json`. */
export function readConfig(ts, root, tsconfig) {
  const host = {
    ...ts.sys,
    onUnRecoverableConfigFileDiagnostic(diagnostic) {
      throw new Error(ts.flattenDiagnosticMessageText(diagnostic.messageText, "\n"));
    },
  };
  const parsed = ts.getParsedCommandLineOfConfigFile(path.join(root, tsconfig), { noEmit: true }, host);
  if (parsed === undefined) {
    throw new Error(`Cannot read ${tsconfig}.`);
  }
  failOnErrors(ts, parsed.errors, tsconfig);
  return parsed;
}

/** A broken project or a missing type library would make the typed rules miss real calls. */
function failOnErrors(ts, diagnostics, tsconfig) {
  const errors = diagnostics.filter((diagnostic) => diagnostic.category === ts.DiagnosticCategory.Error);
  if (!errors.length) return;
  const messages = errors.map((error) => ts.flattenDiagnosticMessageText(error.messageText, "\n"));
  throw new Error(`${tsconfig}: ${messages.join("\n")}`);
}

/** The parsed files that programs share, by `tsconfig.json` and then by file name. */
const parsedFiles = new Map();

/** Gives the shared parsed files of the programs of one `tsconfig.json`, whose settings they were parsed with. */
function sharedFiles(tsconfig) {
  const known = parsedFiles.get(tsconfig);
  if (known !== undefined) {
    return known;
  }
  const files = new Map();
  parsedFiles.set(tsconfig, files);
  return files;
}

/**
 * Creates a compiler host that reads `overlay` (absolute file name to text) before the disk, and that parses
 * installed dependencies once. Project sources must always reflect the current disk contents.
 */
function overlayHost(ts, tsconfig, options, overlay) {
  const host = ts.createCompilerHost(options, true);
  const disk = { fileExists: host.fileExists.bind(host), readFile: host.readFile.bind(host) };
  const read = host.getSourceFile.bind(host);
  const shared = sharedFiles(tsconfig);
  host.fileExists = (fileName) => overlay.has(path.resolve(fileName)) || disk.fileExists(fileName);
  host.readFile = (fileName) => overlay.get(path.resolve(fileName)) ?? disk.readFile(fileName);
  host.getSourceFile = (fileName, languageVersion, onError) => {
    const text = overlay.get(path.resolve(fileName));
    if (text !== undefined) {
      return ts.createSourceFile(fileName, text, languageVersion, true);
    }
    if (!fileName.replaceAll("\\", "/").includes("/node_modules/")) return read(fileName, languageVersion, onError);
    const parsed = shared.get(fileName) ?? read(fileName, languageVersion, onError);
    shared.set(fileName, parsed);
    return parsed;
  };
  return host;
}

/** Creates the program of one enrolled project. */
export function projectProgram(ts, root, tsconfig) {
  const parsed = readConfig(ts, root, tsconfig);
  const program = ts.createProgram(parsed.fileNames, parsed.options, ts.createCompilerHost(parsed.options, true));
  failOnErrors(ts, program.getOptionsDiagnostics(), tsconfig);
  return program;
}

/**
 * Creates a program for source texts by repository-relative path, with the settings of `tsconfig`. A text
 * replaces a file on disk with the same path.
 */
export function virtualProgram(ts, root, tsconfig, sources) {
  const parsed = readConfig(ts, root, tsconfig);
  const overlay = new Map(Object.entries(sources).map(([file, text]) => [path.resolve(root, file), text]));
  return ts.createProgram([...overlay.keys()], parsed.options, overlayHost(ts, tsconfig, parsed.options, overlay));
}
