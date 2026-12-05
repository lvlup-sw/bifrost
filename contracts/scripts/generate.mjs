import { existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';

const mode = process.argv[2];
if (mode !== '--write' && mode !== '--check') {
  throw new Error('Specify --write or --check.');
}

const emitterPath = '.schema-build';
const generatedBanner = 'Generated from main.tsp by scripts/generate.mjs.';
const schemas = new Map(
  readdirSync(emitterPath)
    .filter((file) => file.endsWith('.json'))
    .sort()
    .map((file) => {
      const schema = JSON.parse(readFileSync(join(emitterPath, file), 'utf8'));
      const name = basename(file, '.json');
      if (schema.type === 'object') {
        schema.additionalProperties = false;
      }

      return [name, schema];
    }),
);

const declaredSchemaNames = [
  'ArchivedWorkActionV1', 'ArchivedWorkEventV1', 'ArchivedWorkHistoryV1', 'ArchivedWorkPageV1', 'ArchivedWorkSearchV1', 'ArchivedWorkSummaryV1', 'ArchivedWorkWaitV1',
  'ArtifactLocation', 'ArtifactRefV1', 'DashedUuid', 'DispatchConflictV2', 'EffectObservationKindV1', 'EffectObservationV1', 'EffectReviewAuditV1', 'EffectReviewCommandV1', 'EffectReviewCompletionV1', 'EffectReviewReceiptV1', 'EffectReviewResolutionV1', 'HostRoleV1', 'Identifier', 'ImportedWorkStopReceiptV1', 'JobActionAuditV1', 'JobAttemptEventKindV1', 'JobAttemptEventKindV2', 'JobAttemptEventV1', 'JobAttemptEventV2',
  'JobAttemptHistoryV1', 'JobAttemptHistoryV2', 'JobCapabilitiesV1', 'JobDependencyHistoryV1', 'JobDependencyTransitionV1', 'JobEffectFreeRerunReceiptWireV1', 'JobEffectFreeRerunRequestWireV1', 'JobExternalWaitHistoryV1', 'JobExternalWaitV1', 'JobKeyV1',
  'JobOutcomeHistoryEntryV1', 'JobOutcomeHistoryV1', 'JobPoolSearchPageV1', 'JobPoolSearchV1', 'JobRequestV1', 'JobRerunLineageWireV1', 'JobResultV1', 'JobScopeSearchPageV1', 'JobScopeSearchV1', 'JobStartKeyV1', 'JobStartV1', 'JobStateV1',
  'JobStatusV1', 'JobTenantCountsV1', 'JobWorkHistoryEntryV1', 'JobWorkHistoryV1', 'JobWorkerLaunchHistoryV1', 'JobWorkerLaunchStateV1', 'JobWorkerLaunchV1', 'LegacyWorkRerunAction',
  'LegacyWorkRerunAudit', 'LegacyWorkRerunReceipt', 'LegacyWorkState', 'LegacyWorkStatusV2', 'LegacyWorkStopAction',
  'LegacyWorkStopAudit', 'LegacyWorkStopReceipt', 'LegacyWorkStopState', 'MediaType', 'NonnegativeInteger',
  'OutcomeKindV1', 'ReceiptV1', 'RoleBindingV1', 'ScheduleCadenceV1', 'ScheduleChangeV1', 'ScheduleDescriptorV1', 'ScheduleDiscoveryPageV1', 'ScheduleDiscoveryQueryV1', 'ScheduleOperatorActionV1', 'ScheduleOperatorReceiptV1', 'ScheduleOperatorRequestV1', 'SequenceNumber', 'Sha256',
  'UtcInstant', 'WorkSearchCursor',
];

if (JSON.stringify([...schemas.keys()]) !== JSON.stringify(declaredSchemaNames)) {
  throw new Error('Update the emitter model inventory or remove stale .schema-build files.');
}

const keywords = new Set([
  '$schema', '$id', '$ref', 'type', 'properties', 'required', 'additionalProperties',
  'description', 'pattern', 'format', 'minLength', 'maxLength', 'minimum',
  'maximum', 'const', 'enum', 'dependentRequired', 'items', 'maxItems',
]);

function schemaReference(reference) {
  const name = basename(reference, '.json');
  if (schemas.get(name)?.$id !== reference) {
    throw new Error(`Unexpected reference ${reference}.`);
  }

  return name;
}

function rewriteReferences(shape, onReference) {
  for (const key of Object.keys(shape)) {
    if (!keywords.has(key)) {
      throw new Error(`Unsupported schema keyword ${key}. Update the C# validator before generating it.`);
    }
  }

  if (shape.format && shape.format !== 'date-time') {
    throw new Error(`Unsupported validation format ${shape.format}.`);
  }

  if (shape.$ref) {
    return { $ref: onReference(schemaReference(shape.$ref)) };
  }

  if (shape.items) {
    return { ...shape, items: rewriteReferences(shape.items, onReference) };
  }

  if (shape.properties) {
    return {
      ...shape,
      properties: Object.fromEntries(
        Object.entries(shape.properties).map(([key, value]) => [key, rewriteReferences(value, onReference)]),
      ),
    };
  }

  return { ...shape };
}

function bundle(name, schema) {
  const definitions = new Map();
  const onReference = (referencedName) => {
    if (!definitions.has(referencedName)) {
      definitions.set(referencedName, null);
      const { $schema, $id, ...body } = schemas.get(referencedName);
      definitions.set(referencedName, rewriteReferences(body, onReference));
    }

    return `#/$defs/${referencedName}`;
  };

  const bundled = rewriteReferences(schema, onReference);
  if (definitions.size > 0) {
    bundled.$defs = Object.fromEntries([...definitions].sort(([left], [right]) => left < right ? -1 : 1));
  }

  return bundled;
}

const serialize = (value) => JSON.stringify(value, null, 2);
const pascalCase = (value) => value[0].toUpperCase() + value.slice(1);
const apiSchemas = [...schemas].filter(([, schema]) => schema.type === 'object' || schema.enum);

function csharpType(shape) {
  if (shape.$ref) {
    const name = schemaReference(shape.$ref);
    const referenced = schemas.get(name);
    return name === 'UtcInstant'
      ? 'DateTimeOffset'
      : (referenced.type === 'object' || referenced.enum) ? name : csharpType(referenced);
  }

  if (shape.type === 'integer' || (shape.type === 'number' && Number.isSafeInteger(shape.const))) {
    return 'long';
  }

  if (shape.type === 'string' || shape.type === 'boolean') {
    return shape.type === 'boolean' ? 'bool' : 'string';
  }

  if (shape.type === 'array') {
    return `${csharpType(shape.items)}[]`;
  }

  if (Object.keys(shape).length === 0) {
    return 'JsonElement';
  }

  throw new Error(`Unsupported C# shape ${JSON.stringify(shape)}.`);
}

function csharpDeclaration([name, shape]) {
  const docs = shape.description ? `/// <summary>${shape.description}</summary>\n` : '';
  if (shape.enum) {
    const members = shape.enum.map((value) =>
      `    /// <summary>Wire value ${value}.</summary>\n    [JsonStringEnumMemberName("${value}")]\n    ${pascalCase(value)},`);
    return `${docs}/// <summary>Allowed ${name} wire values.</summary>\npublic enum ${name}\n{\n${members.join('\n')}\n}`;
  }

  const parameters = Object.entries(shape.properties).map(([field, property]) => {
    const type = csharpType(property);
    if (shape.required.includes(field)) {
      return `    ${type} ${pascalCase(field)}`;
    }

    if (type === 'JsonElement') {
      return `    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] JsonElement ${pascalCase(field)} = default`;
    }

    return `    ${type}? ${pascalCase(field)} = null`;
  });

  const required = parameters.filter((parameter) => !parameter.includes(' = '));
  const optional = parameters.filter((parameter) => parameter.includes(' = '));
  return `${docs}public sealed record ${name}(\n${[...required, ...optional].join(',\n')});`;
}

function typescriptType(shape) {
  if (shape.$ref) {
    return schemaReference(shape.$ref);
  }

  if (shape.const !== undefined) {
    return JSON.stringify(shape.const);
  }

  if (shape.enum) {
    return shape.enum.map((value) => JSON.stringify(value)).join(' | ');
  }

  if (shape.type === 'string' || shape.type === 'number' || shape.type === 'boolean') {
    return shape.type;
  }

  if (shape.type === 'integer') {
    return 'number';
  }

  if (shape.type === 'array') {
    return `ReadonlyArray<${typescriptType(shape.items)}>`;
  }

  if (Object.keys(shape).length === 0) {
    return 'JsonValue';
  }

  throw new Error(`Unsupported TypeScript shape ${JSON.stringify(shape)}.`);
}

function typescriptDeclaration([name, shape]) {
  if (shape.type !== 'object') {
    return `export type ${name} = ${typescriptType(shape)};`;
  }

  const fields = Object.entries(shape.properties).map(([field, property]) => {
    const optionalMarker = shape.required.includes(field) ? '' : '?';
    return `  readonly ${field}${optionalMarker}: ${typescriptType(property)};`;
  });
  return `export interface ${name} {\n${fields.join('\n')}\n}`;
}

const outputs = new Map();
for (const [name, schema] of schemas) {
  outputs.set(`schemas/${name}.json`, `${serialize(bundle(name, schema))}\n`);
}

const jsonSerializable = apiSchemas.map(([name]) => `[JsonSerializable(typeof(${name}))]`).join('\n');
outputs.set('Generated/WireContracts.g.cs', `// <auto-generated />
// ${generatedBanner}
#nullable enable
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Bifrost.Contracts;

${apiSchemas.map(csharpDeclaration).join('\n\n')}

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    UseStringEnumConverter = true,
    Converters = [typeof(WireUtcInstantConverter), typeof(WireIntegerConverter)])]
${jsonSerializable}
internal sealed partial class WireJsonContext : JsonSerializerContext;
`);

const schemaIds = apiSchemas.map(([name, schema]) => `  ${name}: "${schema.$id}",`).join('\n');
outputs.set('typescript/generated.ts', `// ${generatedBanner}
import type { JsonValue } from "./json-value.js";

${[...schemas].map(typescriptDeclaration).join('\n\n')}

export interface WireTypes {
${apiSchemas.map(([name]) => `  readonly ${name}: ${name};`).join('\n')}
}

export const schemaIds = {
${schemaIds}
} as const;

export const schemaDocuments = ${serialize(Object.fromEntries(schemas))};
`);

for (const [path, expected] of outputs) {
  if (mode === '--write') {
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, expected);
  } else if (!existsSync(path) || readFileSync(path, 'utf8') !== expected) {
    throw new Error(`${path} is stale. Run npm run generate.`);
  }
}

for (const file of readdirSync('schemas')) {
  if (file.endsWith('.json') && !outputs.has(`schemas/${file}`)) {
    throw new Error(`Obsolete generated schema schemas/${file}.`);
  }
}
