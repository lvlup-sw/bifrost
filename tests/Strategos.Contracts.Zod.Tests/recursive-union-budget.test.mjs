// Budget tests for the published Zod contracts.
//
// StepDefinitionSchema and ActionPredicateV1Schema are plain z.union values.
// Every arm is tried, and each arm's object schema reads its nested steps or
// predicates even when `kind` does not match. A chain a few levels deep makes
// safeParse, parse, and safeParseAsync run for seconds or throw while building
// the error. These tests fail in that state. They pass when the same documents
// are rejected or accepted, as specified below, inside the time budget.
//
// Not covered, because a single nested chain is not re-parsed by more than one
// arm: CheckNodeSchema (all-of / any-of / not / node are different properties)
// and ActionNotPredicateV1Schema (`predicate` is declared only on the not arm).
// Handler, gate, and delegate steps are the other arms of StepDefinitionSchema;
// the invalid-kind cases try every arm, and the approval case is the last arm.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, "..", "..");
const contractsDir = path.join(repoRoot, "src", "Strategos.Contracts");
const buildDir = path.join(contractsDir, "node_modules", ".cache", "recursive-union-budget");
const worker = path.join(here, "recursive-union-worker.mjs");
const tsc = path.join(contractsDir, "node_modules", "typescript", "lib", "tsc.js");

// Large enough for a cold import of the emitted schemas plus a linear parse.
// Far smaller than the multi-second cost measured for these nesting depths.
const BUDGET_MS = 3000;

const cases = [
  "step-definition-invalid-kind",
  "step-definition-parse-invalid-kind",
  "step-definition-safe-parse-async-invalid-kind",
  "step-definition-valid-approval",
  "workflow-definition-invalid-step",
  "failure-handler-invalid-step",
  "loop-body-invalid-step",
  "branch-path-invalid-step",
  "fork-path-invalid-step",
  "approval-rejection-invalid-step",
  "approval-escalation-invalid-step",
  "low-confidence-handler-invalid-step",
  "workflow-catalog-entry-invalid-step",
  "proof-catalog-invalid-step",
  "predicate-invalid-kind",
  "predicate-valid-any",
  "action-guarantee-invalid-predicate",
  "action-requirement-invalid-predicate",
  "action-contract-invalid-predicate",
  "action-catalog-invalid-predicate",
];

async function compileSchemas() {
  await mkdir(buildDir, { recursive: true });
  const compiled = spawnSync(
    process.execPath,
    [
      tsc,
      "--project", path.join(contractsDir, "tsconfig.json"),
      "--noEmit", "false",
      "--outDir", buildDir,
    ],
    { cwd: contractsDir, encoding: "utf8" },
  );
  if (compiled.status !== 0) {
    throw new Error(`tsc failed\n${compiled.stdout ?? ""}\n${compiled.stderr ?? ""}`);
  }
  await writeFile(
    path.join(buildDir, "package.json"),
    `${JSON.stringify({ type: "module" })}\n`,
    "utf8",
  );
}

function runCase(caseName) {
  return spawnSync(
    process.execPath,
    ["--max-old-space-size=768", worker, buildDir, caseName],
    {
      cwd: contractsDir,
      encoding: "utf8",
      timeout: BUDGET_MS,
      killSignal: "SIGKILL",
    },
  );
}

test("published zod unions validate nested steps and predicates within a budget", async (t) => {
  await compileSchemas();

  for (const caseName of cases) {
    await t.test(caseName, () => {
      const result = runCase(caseName);
      const detail = [
        `signal=${result.signal ?? "none"}`,
        `status=${result.status}`,
        `stdout=${(result.stdout ?? "").trim()}`,
        `stderr=${(result.stderr ?? "").trim()}`,
      ].join("\n");
      assert.equal(result.signal, null, detail);
      assert.equal(result.status, 0, detail);
    });
  }
});
