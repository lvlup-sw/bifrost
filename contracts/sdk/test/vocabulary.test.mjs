import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import ts from "typescript";

const table = JSON.parse(await readFile(new URL("../../../eng/api/workflow-vocabulary.yml", import.meta.url), "utf8"));

/** Splits a camelCase or PascalCase name into lowercase words. */
const words = name => name.split(/(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])|[^A-Za-z0-9]+/).filter(Boolean).map(word => word.toLowerCase());

/**
 * Gives each public name of a declaration file that breaks the vocabulary (U-4): an
 * exported name or a member of an exported type that holds a forbidden term, or
 * that ends with the forbidden suffix. Only declarations in `owned` files count, so
 * a name that the contracts package defines is checked where it is defined.
 */
const violations = (entry, owned, host) => {
  const program = ts.createProgram([entry], { strict: true, noEmit: true, module: ts.ModuleKind.NodeNext, moduleResolution: ts.ModuleResolutionKind.NodeNext }, host);
  const checker = program.getTypeChecker();
  const module = checker.getSymbolAtLocation(program.getSourceFile(entry));
  const forbidden = new Set(table.forbiddenTerms.map(term => term.toLowerCase()));
  const found = [];
  const check = name => {
    if (words(name).some(word => forbidden.has(word)) || name.endsWith(table.forbiddenSuffix)) found.push(name);
  };
  const isOwned = item => owned(item.getSourceFile().fileName);
  const checkMembers = (type, name) => {
    for (const member of checker.getPropertiesOfType(type)) {
      if ((member.declarations ?? []).some(isOwned)) check(name(member.name));
    }
  };
  const checkParameter = (exportName, parameter) => {
    checkMembers(checker.getTypeOfSymbol(parameter), member => `${exportName}(${parameter.name}.${member})`);
  };
  const checkType = (exportName, type) => {
    checkMembers(type, member => `${exportName}.${member}`);
    for (const signature of type.getCallSignatures()) {
      for (const parameter of signature.getParameters()) {
        checkParameter(exportName, parameter);
      }
    }
  };
  for (const exported of checker.getExportsOfModule(module)) {
    const symbol = exported.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(exported) : exported;
    const declarations = (symbol.declarations ?? []).filter(isOwned);
    if (declarations.length === 0) continue;
    check(exported.name);
    for (const declaration of declarations) {
      checkType(exported.name, checker.getTypeAtLocation(declaration));
    }
  }
  return found;
};

test("the public names of the SDK use the workflow vocabulary", () => {
  const entry = fileURLToPath(new URL("../dist/index.d.ts", import.meta.url));
  const root = fileURLToPath(new URL("../dist/", import.meta.url));
  assert.deepEqual(violations(entry, file => file.startsWith(root), ts.createCompilerHost({})), []);
});

test("the builder names the domain words of the C# catalog", async () => {
  const sdk = await import("../dist/index.js");
  for (const name of ["defineService", "defineWorkflow", "step", "dispatch", "branch", "fork", "join", "loop", "approval", "subworkflow", "end", "sleep", "signal"]) {
    assert.equal(typeof sdk[name], "function", name);
  }
});

test("the vocabulary check reports a forbidden term, a forbidden suffix and a forbidden member", () => {
  const entry = "/broken/index.d.ts";
  const source = [
    "export declare function addNode(key: string): void;",
    "export declare function startAsync(): void;",
    "export interface StepShape { edgeLabel: string; target: string }",
    "export declare function link(options: { readonly vertexKey: string }): void;",
    "export declare function step(key: string): void;",
  ].join("\n");
  const host = ts.createCompilerHost({});
  const read = host.getSourceFile.bind(host);
  host.getSourceFile = (name, version, ...rest) => (name === entry ? ts.createSourceFile(name, source, version, true) : read(name, version, ...rest));
  host.fileExists = name => name === entry || ts.sys.fileExists(name);
  assert.deepEqual(violations(entry, file => file === entry, host).sort(), ["StepShape.edgeLabel", "addNode", "link(options.vertexKey)", "startAsync"]);
});
