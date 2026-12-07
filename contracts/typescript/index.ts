import { Ajv2020 } from "ajv/dist/2020.js";
import { fullFormats } from "ajv-formats/dist/formats.js";
import { schemaDocuments, schemaIds } from "./generated.js";
import type { WireTypes } from "./generated.js";
import { isJsonValue } from "./json-value.js";

export type * from "./generated.js";
export type { JsonValue } from "./json-value.js";

const validator = new Ajv2020({ ownProperties: true });
validator.addFormat("date-time", fullFormats["date-time"]);
for (const schema of Object.values(schemaDocuments)) {
  validator.addSchema(schema);
}

/** Validate a parsed or constructed JSON value as a named Bifrost wire contract. */
export function isWire<K extends keyof WireTypes>(
  contract: K,
  value: unknown,
): value is WireTypes[K] {
  return (
    Object.hasOwn(schemaIds, contract) &&
    isJsonValue(value) &&
    validator.getSchema(schemaIds[contract])!(value) === true
  );
}
