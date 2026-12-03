import { strict as assert } from "node:assert";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { Ajv2020 } from "ajv/dist/2020.js";
import { fullFormats } from "ajv-formats/dist/formats.js";
const installed = process.env.BIFROST_CONTRACTS_INSTALLED === "true";
const packageName = "@lvlup-sw/bifrost-contracts";
const { isWire } = await import(installed ? packageName : "../dist/index.js");

const cases = JSON.parse(readFileSync(new URL("./cases.json", import.meta.url)));
const schemas = new Map();

test("TypeScript validators, self-contained schemas and fixture expectations agree", () => {
  for (const fixture of cases) {
    const { contract, name, valid } = fixture;
    const value = JSON.parse(fixture.json);

    if (!schemas.has(contract)) {
      const independent = new Ajv2020({ ownProperties: true });
      independent.addFormat("date-time", fullFormats["date-time"]);
      const schema = installed
        ? new URL(import.meta.resolve(`${packageName}/schemas/${contract}.json`))
        : new URL(`../schemas/${contract}.json`, import.meta.url);
      const document = JSON.parse(readFileSync(schema));
      schemas.set(contract, independent.compile(document));
    }

    assert.equal(isWire(contract, value), valid, `TypeScript ${name}`);
    assert.equal(schemas.get(contract)(value), valid, `standalone schema ${name}`);
  }
});

test("Invalid JavaScript values do not get projected to JSON silently", () => {
  const request = JSON.parse(cases.find(({ name }) => name === "job submit").json);
  const cyclic = { again: null };
  cyclic.again = cyclic;
  for (const input of [undefined, Infinity, new Date(), new Array(1), cyclic, () => {}]) {
    assert.equal(isWire("JobRequestV1", { ...request, input }), false);
  }
});

test("Outcome history bounds the number of wire entries", () => {
  const page = JSON.parse(cases.find(({ name }) => name === "committed outcome history page").json);
  const entries = Array.from({ length: 201 }, (_, index) => ({ ...page.entries[0], revision: index + 1 }));
  delete page.nextAfter;
  assert.equal(isWire("JobOutcomeHistoryV1", { ...page, entries: entries.slice(0, 200) }), true);
  assert.equal(isWire("JobOutcomeHistoryV1", { ...page, entries }), false);
});
