import fs from "node:fs";
import Ajv2020 from "ajv/dist/2020.js";
import * as contracts from "../dist/index.js";

const cases = JSON.parse(fs.readFileSync("./fixtures/operations-v1/cases.json", "utf8"));
const ajv = new Ajv2020({ strict: false });
for (const name of [...Object.keys(cases), "RunObservationV1", "TargetObservationV1"]) {
  ajv.addSchema(JSON.parse(fs.readFileSync(`./schemas/json-schema/${name}.json`, "utf8")));
}

function check(name, value, expected) {
  if (ajv.getSchema(`${name}.json`)(value) !== expected ||
      contracts[`${name}Schema`].safeParse(value).success !== expected) {
    throw new Error(`Unexpected operations contract result for ${name}`);
  }
}

for (const [name, value] of Object.entries(cases)) check(name, value, true);
check("RunSearchV1", { limit: 101 }, false);
check("RunSearchV1", { limit: 1, tags: Array(17).fill("app:a=b") }, false);
check("RunSearchV1", { limit: 1, exclude: Array(33).fill("poll") }, false);
check("RunSearchPageV1", { ...cases.RunSearchPageV1, runs: Array(101).fill(cases.RunSearchPageV1.runs[0]) }, false);
