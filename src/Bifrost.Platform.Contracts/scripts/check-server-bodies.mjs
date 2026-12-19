import fs from "node:fs";
import Ajv2020 from "ajv/dist/2020.js";
import * as contracts from "../dist/index.js";

const cases = JSON.parse(fs.readFileSync("./fixtures/server-bodies-v1/cases.json", "utf8"));
const schemaDir = "./schemas/json-schema";
const family = JSON.parse(fs.readFileSync(`${schemaDir}/ServerBodiesV1.json`, "utf8"));
const ajv = new Ajv2020({ strict: false });
for (const file of fs.readdirSync(schemaDir).filter((name) => name.endsWith(".json"))) {
  ajv.addSchema(JSON.parse(fs.readFileSync(`${schemaDir}/${file}`, "utf8")));
}

/** Both projections must give the same answer, and it must be the expected one. */
function check(name, value, expected, what) {
  const schema = ajv.getSchema(`ServerBodiesV1.json#/$defs/${name}`);
  const jsonSchemaAnswer = schema(value);
  const zodAnswer = contracts[`${name}Schema`].safeParse(value).success;
  if (jsonSchemaAnswer !== expected || zodAnswer !== expected) {
    throw new Error(`${name}: ${what} gave JSON Schema=${jsonSchemaAnswer} and Zod=${zodAnswer}, expected ${expected}`);
  }
}

let checked = 0;
for (const [name, value] of Object.entries(cases)) {
  check(name, value, true, "the fixture");
  const required = family.$defs[name].required ?? [];
  for (const key of required) {
    const { [key]: _removed, ...rest } = value;
    check(name, rest, false, `a document without ${key}`);
    checked += 1;
  }
  check(name, [], false, "an array");
  checked += 1;
}

check("WorkflowSnapshotV1", { ...cases.WorkflowSnapshotV1, status: "Unknown" }, false, "an unknown status");
check("WorkflowSnapshotV1", { ...cases.WorkflowSnapshotV1, generation: "3" }, false, "a string generation");
check("WorkflowSnapshotV1", { ...cases.WorkflowSnapshotV1, graphDigest: "abc" }, false, "a short digest");
check("ApprovalDecisionRequestV1", { ...cases.ApprovalDecisionRequestV1, outcome: "Maybe" }, false, "an unknown outcome");
check("ApprovalDecisionReceiptV1", { ...cases.ApprovalDecisionReceiptV1, disposition: "Conflict" }, false, "an unknown disposition");
check("ProgramPublishRequestV1", { ...cases.ProgramPublishRequestV1, format: 3 }, false, "a format below 4");
check("ProgramPublishRequestV1", { ...cases.ProgramPublishRequestV1, digest: `sha256:${"a".repeat(64)}` }, false, "a digest with a prefix");
check("SchemaAdapterPublishRequestV1", { ...cases.SchemaAdapterPublishRequestV1, expression: { kind: "literal", value: 1 } }, false, "an expression of the wrong type");
check("RunAbandonRequestV1", { ...cases.RunAbandonRequestV1, reason: "" }, false, "an empty reason");
check("RunMigrateRequestV1", { ...cases.RunMigrateRequestV1, expectedGeneration: -1 }, false, "a negative generation");
check("WorkflowSnapshotV1", { ...cases.WorkflowSnapshotV1, generation: 9007199254740992 }, false, "a generation above 2^53 - 1");
check("DeploymentStatusV1", { ...cases.DeploymentStatusV1, activeWorkflowRuns: 9007199254740992 }, false, "a count above 2^53 - 1");
check("WorkflowStartRequestV1", { ...cases.WorkflowStartRequestV1, workflowVersion: 0 }, false, "version 0");
console.log(`check-server-bodies: ${Object.keys(cases).length} fixtures and ${checked + 13} negative documents agree`);
