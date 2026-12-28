import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import path from "node:path";
import { test } from "node:test";
import ts from "typescript";
import {
  ApprovalDecisionRequestV1Schema,
  WorkflowSignalRequestV1Schema,
  WorkflowStartRequestV1Schema,
} from "@lvlup-sw/bifrost-contracts/platform";
import { BifrostClient } from "../dist/index.js";

const root = fileURLToPath(new URL("..", import.meta.url));
const configPath = path.join(root, "tsconfig.json");

/** Reads the build settings of the SDK from its own tsconfig.json. */
const settings = () => {
  const read = ts.readConfigFile(configPath, ts.sys.readFile);
  assert.equal(read.error, undefined);
  return ts.parseJsonConfigFileContent(read.config, ts.sys, root);
};

/**
 * Type-checks the sources of the SDK, with the declaration files of the contracts package
 * changed by `patches`: each patch names the end of a file path and a change of its text.
 * Gives the errors, each as the SDK file and the message.
 */
const check = (patches = []) => {
  const parsed = settings();
  const options = { ...parsed.options, noEmit: true };
  const host = ts.createCompilerHost(options);
  const original = host.getSourceFile.bind(host);
  host.getSourceFile = (fileName, language, onError, create) => {
    const patch = patches.find(item => fileName.replaceAll("\\", "/").endsWith(item.file));
    if (patch === undefined) return original(fileName, language, onError, create);
    const text = ts.sys.readFile(fileName);
    const changed = patch.change(text);
    assert.notEqual(changed, text, `the patch of ${patch.file} changes nothing`);
    return ts.createSourceFile(fileName, changed, language);
  };
  const program = ts.createProgram(parsed.fileNames, options, host);
  return ts.getPreEmitDiagnostics(program)
    .filter(item => item.category === ts.DiagnosticCategory.Error)
    .map(item => ({
      file: item.file === undefined ? "" : path.relative(root, item.file.fileName).replaceAll("\\", "/"),
      message: ts.flattenDiagnosticMessageText(item.messageText, "\n"),
    }));
};

/** Adds a member after each member line of a closed set in a declaration file. */
const addAfter = (member, added) => text => text.replaceAll(new RegExp(`^(\\s*)(${member}: "${member}";)$`, "gm"), `$1$2\n$1${added}: "${added}";`);

test("the SDK builds with strict settings", () => {
  const { options } = settings();
  for (const flag of ["strict", "exactOptionalPropertyTypes", "noUncheckedIndexedAccess", "noImplicitReturns", "noFallthroughCasesInSwitch", "noPropertyAccessFromIndexSignature"]) {
    assert.equal(options[flag], true, `${flag} is on`);
  }
  assert.deepEqual(check(), []);
});

const closedSets = [
  {
    name: "a new run status",
    patch: { file: "platform/ServerBodiesV1.d.ts", change: addAfter("Failed", "Archived") },
    breaks: "src/client.ts",
  },
  {
    name: "a new receipt disposition",
    patch: { file: "platform/ServerBodiesV1.d.ts", change: addAfter("Duplicate", "Superseded") },
    breaks: "src/client.ts",
  },
  {
    name: "a new effect permit disposition",
    patch: { file: "platform/EffectAuthorizeResponseV1.d.ts", change: addAfter("granted", "deferred") },
    breaks: "src/handler.ts",
  },
  {
    name: "a new schema shape",
    patch: {
      file: "platform/ServiceDefinitionV4.d.ts",
      change: text => text.replace("| ServiceBooleanShapeV4;", '| ServiceBooleanShapeV4 | { readonly type: "null" };'),
    },
    breaks: "src/authoring.ts",
  },
];

function checkClosedSet(closed) {
  test(`${closed.name} fails the build of the SDK`, () => {
    const errors = check([closed.patch]);
    assert.ok(errors.length > 0, `${closed.name} built without an error`);
    assert.ok(errors.every(error => error.file === closed.breaks), JSON.stringify(errors));
  });
}

for (const closed of closedSets) checkClosedSet(closed);

const ingress = JSON.parse(await readFile(new URL("./fixtures/server-ingress/cases.json", import.meta.url), "utf8"));

const bodies = {
  WorkflowStartRequestV1: WorkflowStartRequestV1Schema,
  WorkflowSignalRequestV1: WorkflowSignalRequestV1Schema,
  ApprovalDecisionRequestV1: ApprovalDecisionRequestV1Schema,
};

/** Sends one document through the client method of its body. The client checks the body before it opens a stream. */
const send = (client, body, document) => {
  switch (body) {
    case "WorkflowStartRequestV1":
      return client.startWorkflow(document);
    case "WorkflowSignalRequestV1":
      return client.signalWorkflow(document);
    case "ApprovalDecisionRequestV1":
      return client.decideApproval("6f1d2a8e-4b3c-4d5e-8f70-1a2b3c4d5e6f", document);
    default:
      throw new TypeError(`no client method for ${body}`);
  }
};

test("the shared ingress fixtures have a valid control for each body", () => {
  assert.deepEqual(Object.keys(ingress.valid).sort(), Object.keys(bodies).sort());
  for (const [body, document] of Object.entries(ingress.valid)) {
    assert.equal(bodies[body].safeParse(document).success, true, `${body} control`);
  }
  assert.ok(ingress.cases.length >= 20);
});

function checkIngressCase(entry) {
  test(`ingress refuses ${entry.body}: ${entry.name}`, async () => {
    assert.equal(bodies[entry.body].safeParse(entry.document).success, false);
    const client = new BifrostClient({ url: "http://127.0.0.1:9" });
    try {
      await assert.rejects(async () => send(client, entry.body, entry.document), error => error?.name === "ZodError");
    } finally {
      client.close();
    }
  });
}

for (const entry of ingress.cases) checkIngressCase(entry);
