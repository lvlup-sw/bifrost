// Child process for recursive-union-budget.test.mjs.
//
// Validates one published Zod schema and exits 0 only when the verdict matches.
// The parent kills this process if it is still running after the time budget.
// A plain z.union over the step and predicate arms does not exit in time.

import { pathToFileURL } from "node:url";

const buildDir = process.argv[2];
const caseName = process.argv[3];
const base = pathToFileURL(`${buildDir}/`);

const stepModule = await import(new URL("StepDefinition.js", base));
const workflowModule = await import(new URL("WorkflowDefinitionV1.js", base));
const predicateModule = await import(new URL("ActionPredicateV1.js", base));
const failureHandlerModule = await import(new URL("FailureHandlerDefinition.js", base));
const loopModule = await import(new URL("LoopDefinition.js", base));
const branchModule = await import(new URL("BranchPathDefinition.js", base));
const forkModule = await import(new URL("ForkPathDefinition.js", base));
const rejectionModule = await import(new URL("ApprovalRejectionDefinition.js", base));
const escalationModule = await import(new URL("ApprovalEscalationDefinition.js", base));
const lowConfidenceModule = await import(new URL("LowConfidenceHandlerDefinition.js", base));
const catalogEntryModule = await import(new URL("WorkflowCatalogEntry.js", base));
const proofCatalogModule = await import(new URL("ProofCatalogV1.js", base));
const guaranteeModule = await import(new URL("ActionGuaranteeV1.js", base));
const requirementModule = await import(new URL("ActionRequirementV1.js", base));
const contractModule = await import(new URL("ActionContractV1.js", base));
const actionCatalogModule = await import(new URL("ActionCatalogV1.js", base));

// Depths measured against zod 4.4.3 at 0884c27. Each extra invalid step level
// multiplies the work by about five, and each extra predicate level by about
// two. These depths stay far past a few seconds while that multiplier holds,
// and are a few milliseconds once each union parses a single arm.
const INVALID_STEP_DEPTH = 9;
const APPROVAL_STEP_DEPTH = 10;
const INVALID_PREDICATE_DEPTH = 18;
const ANY_PREDICATE_DEPTH = 22;

function invalidStep(depth) {
  let step = { kind: "x" };
  for (let i = 0; i < depth; i++) {
    step = {
      kind: "x",
      configuration: {
        onLowConfidence: {
          handlerSteps: [step],
        },
      },
    };
  }
  return step;
}

function approvalStep(depth) {
  let step = {
    kind: "approval",
    stepId: "leaf",
    stepName: "leaf",
    isTerminal: true,
    approverType: "human",
  };
  for (let i = 0; i < depth; i++) {
    step = {
      kind: "approval",
      stepId: `s${i}`,
      stepName: "nested",
      isTerminal: false,
      approverType: "human",
      configuration: {
        onLowConfidence: {
          handlerId: "h",
          isTerminal: true,
          handlerSteps: [step],
        },
      },
    };
  }
  return step;
}

function invalidPredicate(depth) {
  let node = { kind: "x" };
  for (let i = 0; i < depth; i++) {
    node = { kind: "x", predicates: [node] };
  }
  return node;
}

function anyPredicate(depth) {
  let node = { kind: "any", predicates: [{ kind: "true" }] };
  for (let i = 0; i < depth; i++) {
    node = { kind: "any", predicates: [node] };
  }
  return node;
}

function workflowAround(step) {
  return {
    schemaVersion: "1.0",
    name: "nested",
    steps: [step],
    transitions: [],
    branchPoints: [],
    loops: [],
    forkPoints: [],
    failureHandlers: [],
    approvalPoints: [],
  };
}

const step = () => invalidStep(INVALID_STEP_DEPTH);
const predicate = () => invalidPredicate(INVALID_PREDICATE_DEPTH);

const cases = {
  "step-definition-invalid-kind": () =>
    stepModule.StepDefinitionSchema.safeParse(step()).success === false,

  "step-definition-parse-invalid-kind": () => {
    try {
      stepModule.StepDefinitionSchema.parse(step());
      return false;
    } catch (error) {
      return error instanceof Error && error.name === "ZodError";
    }
  },

  "step-definition-safe-parse-async-invalid-kind": async () => {
    const result = await stepModule.StepDefinitionSchema.safeParseAsync(step());
    return result.success === false;
  },

  "step-definition-valid-approval": () =>
    stepModule.StepDefinitionSchema.safeParse(approvalStep(APPROVAL_STEP_DEPTH)).success === true,

  "workflow-definition-invalid-step": () =>
    workflowModule.WorkflowDefinitionV1Schema.safeParse(workflowAround(step())).success === false,

  "failure-handler-invalid-step": () =>
    failureHandlerModule.FailureHandlerDefinitionSchema.safeParse({
      handlerId: "h",
      scope: "workflow",
      steps: [step()],
      isTerminal: true,
    }).success === false,

  "loop-body-invalid-step": () =>
    loopModule.LoopDefinitionSchema.safeParse({
      loopId: "l",
      loopName: "l",
      fromStepId: "s",
      maxIterations: 1,
      bodySteps: [step()],
    }).success === false,

  "branch-path-invalid-step": () =>
    branchModule.BranchPathDefinitionSchema.safeParse({
      pathId: "p",
      conditionDescription: "c",
      steps: [step()],
      isTerminal: true,
    }).success === false,

  "fork-path-invalid-step": () =>
    forkModule.ForkPathDefinitionSchema.safeParse({
      pathId: "p",
      pathIndex: 0,
      steps: [step()],
    }).success === false,

  "approval-rejection-invalid-step": () =>
    rejectionModule.ApprovalRejectionDefinitionSchema.safeParse({
      rejectionHandlerId: "r",
      steps: [step()],
      isTerminal: true,
    }).success === false,

  "approval-escalation-invalid-step": () =>
    escalationModule.ApprovalEscalationDefinitionSchema.safeParse({
      escalationId: "e",
      steps: [step()],
      nestedApprovals: [],
      isTerminal: true,
    }).success === false,

  "low-confidence-handler-invalid-step": () =>
    lowConfidenceModule.LowConfidenceHandlerDefinitionSchema.safeParse({
      handlerId: "h",
      handlerSteps: [step()],
      isTerminal: true,
    }).success === false,

  "workflow-catalog-entry-invalid-step": () =>
    catalogEntryModule.WorkflowCatalogEntrySchema.safeParse({
      workflowId: "w",
      catalogVersion: "1",
      definition: workflowAround(step()),
    }).success === false,

  "proof-catalog-invalid-step": () =>
    proofCatalogModule.ProofCatalogV1Schema.safeParse({
      schemaVersion: "1.0",
      catalogId: "c",
      actions: { actions: [] },
      workflows: [workflowAround(step())],
    }).success === false,

  "predicate-invalid-kind": () =>
    predicateModule.ActionPredicateV1Schema.safeParse(predicate()).success === false,

  "predicate-valid-any": () =>
    predicateModule.ActionPredicateV1Schema.safeParse(anyPredicate(ANY_PREDICATE_DEPTH)).success === true,

  "action-guarantee-invalid-predicate": () =>
    guaranteeModule.ActionGuaranteeV1Schema.safeParse({
      predicate: predicate(),
      expression: "e",
    }).success === false,

  "action-requirement-invalid-predicate": () =>
    requirementModule.ActionRequirementV1Schema.safeParse({
      predicate: predicate(),
      expression: "e",
      strength: "hard",
    }).success === false,

  "action-contract-invalid-predicate": () =>
    contractModule.ActionContractV1Schema.safeParse({
      subject: { domainName: "d", objectTypeName: "o" },
      name: "n",
      requires: [{ predicate: predicate(), expression: "e", strength: "hard" }],
      ensures: [],
      touches: [],
      idempotent: false,
    }).success === false,

  "action-catalog-invalid-predicate": () =>
    actionCatalogModule.ActionCatalogV1Schema.safeParse({
      actions: [{
        subject: { domainName: "d", objectTypeName: "o" },
        name: "n",
        requires: [{ predicate: predicate(), expression: "e", strength: "hard" }],
        ensures: [],
        touches: [],
        idempotent: false,
      }],
    }).success === false,
};

const run = cases[caseName];
if (run === undefined) {
  console.error(`unknown case ${caseName}`);
  process.exit(2);
}

const ok = await run();
if (ok !== true) {
  console.error(`${caseName} returned the wrong verdict`);
  process.exit(1);
}

console.log(`${caseName} ok`);
