import { existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { basename, dirname, join } from 'node:path';

const mode = process.argv[2];
if (mode !== '--write' && mode !== '--check') {
  throw new Error('Specify --write or --check.');
}

const emitterPath = '.schema-build';
const csharpDirectory = '../src/Bifrost.Contracts/Generated';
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
  'ArtifactLocation', 'ArtifactRefV1', 'BatchItemStatusV1', 'DashedUuid', 'DispatchConflictV2', 'EffectObservationKindV1', 'EffectObservationV1', 'EffectReviewAuditV1', 'EffectReviewCommandV1', 'EffectReviewCompletionV1', 'EffectReviewReceiptV1', 'EffectReviewResolutionV1', 'HostRoleV1', 'Identifier', 'ImportedWorkStopReceiptV1', 'JobActionAuditV1', 'JobAttemptEventKindV1', 'JobAttemptEventKindV2', 'JobAttemptEventV1', 'JobAttemptEventV2',
  'JobAttemptHistoryV1', 'JobAttemptHistoryV2', 'JobCapabilitiesV1', 'JobDependencyHistoryV1', 'JobDependencyTransitionV1', 'JobEffectFreeRerunReceiptWireV1', 'JobEffectFreeRerunRequestWireV1', 'JobExternalWaitHistoryV1', 'JobExternalWaitV1', 'JobKeyV1',
  'JobOutcomeHistoryEntryV1', 'JobOutcomeHistoryV1', 'JobPoolSearchPageV1', 'JobPoolSearchV1', 'JobRequestV1', 'JobRerunLineageWireV1', 'JobResultV1', 'JobScopeSearchPageV1', 'JobScopeSearchV1', 'JobStartKeyV1', 'JobStartV1', 'JobStateV1',
  'JobStatusV1', 'JobTenantCountsV1', 'JobWorkHistoryEntryV1', 'JobWorkHistoryV1', 'JobWorkerLaunchHistoryV1', 'JobWorkerLaunchStateV1', 'JobWorkerLaunchV1', 'LegacyWorkRerunAction',
  'LegacyWorkRerunAudit', 'LegacyWorkRerunReceipt', 'LegacyWorkState', 'LegacyWorkStatusV2', 'LegacyWorkStopAction',
  'LegacyWorkStopAudit', 'LegacyWorkStopReceipt', 'LegacyWorkStopState', 'MediaType', 'NonnegativeInteger',
  'OutcomeKindV1', 'PoolTenantCountsV1', 'ReceiptV1', 'RoleBindingV1', 'ScheduleCadenceV1', 'ScheduleChangeV1', 'ScheduleDescriptorV1', 'ScheduleDiscoveryPageV1', 'ScheduleDiscoveryQueryV1', 'ScheduleOccurrenceStatusV1', 'ScheduleOccurrenceV1', 'ScheduleOperatorActionV1', 'ScheduleOperatorReceiptV1', 'ScheduleOperatorRequestV1', 'SequenceNumber', 'Sha256',
  'UtcInstant', 'WorkSearchCursor', 'WorkflowActivationStandingV1', 'WorkflowRunCensusEntryV1', 'WorkflowRunCensusV1',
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
const pascalCase = (value) => {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) {
    throw new Error(`${JSON.stringify(value)} cannot become a generated identifier.`);
  }

  return value[0].toUpperCase() + value.slice(1);
};

// Text placed in an XML doc comment: escape markup and fold line terminators, so a
// description cannot end the comment line and continue as code.
const xmlDocText = (value) => value
  .replace(/&/g, '&amp;')
  .replace(/</g, '&lt;')
  .replace(/>/g, '&gt;')
  .replace(/[\r\n\u0085\u2028\u2029]+/g, ' ');
const apiSchemas = [...schemas].filter(([, schema]) => schema.type === 'object' || schema.enum);
const scalarSchemas = [...schemas].filter(([, schema]) => schema.type !== 'object' && !schema.enum);

const patternIndex = new Map();
function registerPattern(pattern) {
  if (!patternIndex.has(pattern)) {
    patternIndex.set(pattern, `Pattern${patternIndex.size}`);
  }

  return patternIndex.get(pattern);
}

function collectPatterns(shape) {
  if (shape.pattern) {
    registerPattern(shape.pattern);
  }

  if (shape.items) {
    collectPatterns(shape.items);
  }

  if (shape.properties) {
    for (const prop of Object.values(shape.properties)) {
      collectPatterns(prop);
    }
  }
}

for (const [, schema] of schemas) {
  collectPatterns(schema);
}

// String literals in generated C# and TypeScript are escaped explicitly rather than
// with JSON.stringify: JSON leaves U+0085, U+2028 and U+2029 raw, and C# treats those
// as line terminators that end a regular literal. Everything outside printable ASCII
// becomes \uXXXX (NUL too, so no escape can read as an octal sequence), so a schema
// value can never close the literal or inject code into the generated source. The
// output is valid in both languages.
const csharpSimpleEscapes = new Map([
  ['"', '\\"'],
  ['\\', '\\\\'],
  ['\b', '\\b'],
  ['\f', '\\f'],
  ['\n', '\\n'],
  ['\r', '\\r'],
  ['\t', '\\t'],
]);

function codeStringLiteral(value) {
  if (typeof value !== 'string') {
    throw new Error(`Expected a string for a code literal, got ${typeof value}.`);
  }

  let escaped = '';
  for (let index = 0; index < value.length; index++) {
    const char = value[index];
    const code = value.charCodeAt(index);
    if (csharpSimpleEscapes.has(char)) {
      escaped += csharpSimpleEscapes.get(char);
    } else if (code >= 0x20 && code <= 0x7e) {
      escaped += char;
    } else {
      escaped += `\\u${code.toString(16).padStart(4, '0')}`;
    }
  }

  return `"${escaped}"`;
}

// Integers are interpolated into C# as long literals, so only a safe integer may pass.
function integerLiteral(value) {
  if (!Number.isSafeInteger(value)) {
    throw new Error(`Expected a safe integer for a code literal, got ${JSON.stringify(value)}.`);
  }

  return String(value);
}

// TypeScript literal types: strings are escaped; numbers and booleans are emitted as written.
function typescriptLiteral(value) {
  if (typeof value === 'string') {
    return codeStringLiteral(value);
  }

  if ((typeof value === 'number' && Number.isFinite(value)) || typeof value === 'boolean') {
    return String(value);
  }

  throw new Error(`Unsupported TypeScript literal ${JSON.stringify(value)}.`);
}

function codeUtf8Literal(value) {
  if (!value.isWellFormed()) {
    throw new Error('A UTF-8 literal cannot carry a lone surrogate.');
  }

  return `${codeStringLiteral(value)}u8`;
}

function propertyPresenceExpr(name, field, shape) {
  const prop = shape.properties[field];
  const type = csharpType(prop);
  const propName = pascalCase(field);
  if (type === 'JsonElement') {
    return `value.${propName}.ValueKind != JsonValueKind.Undefined`;
  }

  if (shape.required.includes(field)) {
    if (type === 'long' || type === 'bool' || type === 'DateTimeOffset' || schemas.get(type)?.enum) {
      return 'true';
    }

    return `value.${propName} is not null`;
  }

  if (type === 'long' || type === 'bool' || type === 'DateTimeOffset' || schemas.get(type)?.enum) {
    return `value.${propName}.HasValue`;
  }

  return `value.${propName} is not null`;
}

function emitValidateExpr(valExpr, shape, pathVar, indent) {
  if (shape.$ref) {
    const refName = schemaReference(shape.$ref);
    const referenced = schemas.get(refName);
    if (refName === 'UtcInstant') {
      return '';
    }

    if (referenced.type === 'object' || referenced.enum) {
      return `${indent}Validate_${refName}(${valExpr}, ${pathVar});\n`;
    }

    return `${indent}ValidateScalar_${refName}(${valExpr}, ${pathVar});\n`;
  }

  if (Object.keys(shape).length === 0) {
    return '';
  }

  if (shape.type === 'boolean') {
    return '';
  }

  if (shape.type === 'integer' || shape.type === 'number') {
    let code = `${indent}if (${valExpr} is < -9_007_199_254_740_991L or > 9_007_199_254_740_991L)\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "must be a JSON safe integer");\n${indent}}\n`;
    if (shape.const !== undefined) {
      code += `${indent}if (${valExpr} != ${integerLiteral(shape.const)}L)\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "specifies an unsupported schema version");\n${indent}}\n`;
    }

    const bounds = [];
    if (shape.minimum !== undefined) {
      bounds.push(`${valExpr} < ${integerLiteral(shape.minimum)}L`);
    }

    if (shape.maximum !== undefined) {
      bounds.push(`${valExpr} > ${integerLiteral(shape.maximum)}L`);
    }

    if (bounds.length > 0) {
      code += `${indent}if (${bounds.join(' || ')})\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "is outside the declared numeric range");\n${indent}}\n`;
    }

    return code;
  }

  if (shape.type === 'string') {
    let code = '';
    if (shape.const !== undefined) {
      code += `${indent}if (${valExpr} != ${codeStringLiteral(shape.const)})\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "has an unknown wire value");\n${indent}}\n`;
    }

    if (shape.enum) {
      const checks = shape.enum.map((v) => `${valExpr} == ${codeStringLiteral(v)}`).join(' || ');
      code += `${indent}if (!(${checks}))\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "has an unknown wire value");\n${indent}}\n`;
    }

    if (shape.pattern) {
      const method = registerPattern(shape.pattern);
      code += `${indent}if (!${method}().IsMatch(${valExpr}))\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "has an invalid representation");\n${indent}}\n`;
    }

    if (shape.format === 'date-time') {
      code += `${indent}if (!WireUtcInstantConverter.TryParse(${valExpr}, out _))\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "must specify a valid calendar instant");\n${indent}}\n`;
    }

    if (shape.minLength !== undefined || shape.maxLength !== undefined) {
      code += `${indent}int length_${pathVar} = WireJson.CountRunes(${valExpr});\n`;
      const lenBounds = [];
      if (shape.minLength !== undefined) {
        lenBounds.push(`length_${pathVar} < ${integerLiteral(shape.minLength)}`);
      }

      if (shape.maxLength !== undefined) {
        lenBounds.push(`length_${pathVar} > ${integerLiteral(shape.maxLength)}`);
      }

      code += `${indent}if (${lenBounds.join(' || ')})\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "has a length outside the declared range");\n${indent}}\n`;
    }

    return code;
  }

  if (shape.type === 'array') {
    let code = '';
    if (shape.maxItems !== undefined) {
      code += `${indent}if (${valExpr}.Length > ${integerLiteral(shape.maxItems)})\n${indent}{\n${indent}    throw WireJson.Invalid(${pathVar}, "exceeds the declared item limit");\n${indent}}\n`;
    }

    const itemType = csharpType(shape.items);
    const isRefOrObj = itemType === 'string' || itemType.endsWith('[]') || (schemas.get(itemType)?.type === 'object');
    const itemVar = `item_${pathVar}`;
    const itemPathVar = `itemPath_${pathVar}`;
    code += `${indent}for (int i = 0; i < ${valExpr}.Length; i++)\n${indent}{\n`;
    code += `${indent}    var ${itemVar} = ${valExpr}[i];\n`;
    code += `${indent}    var ${itemPathVar} = new WirePath(${pathVar}, i);\n`;
    if (isRefOrObj) {
      const nullReason = itemType === 'string' ? 'must be a string' : itemType.endsWith('[]') ? 'must be an array' : 'must be an object';
      code += `${indent}    if (${itemVar} is null)\n${indent}    {\n${indent}        throw WireJson.Invalid(${itemPathVar}, "${nullReason}");\n${indent}    }\n`;
    }

    code += emitValidateExpr(itemVar, shape.items, itemPathVar, `${indent}    `);
    code += `${indent}}\n`;
    return code;
  }

  throw new Error(`Unsupported validation shape ${JSON.stringify(shape)}.`);
}

function emitReadExpr(shape, pathVar) {
  if (shape.$ref) {
    const refName = schemaReference(shape.$ref);
    const referenced = schemas.get(refName);
    if (refName === 'UtcInstant') {
      return `WireJson.ReadUtcInstant(ref reader, ${pathVar})`;
    }

    if (referenced.type === 'object' || referenced.enum) {
      return `Read_${refName}(ref reader, ${pathVar})`;
    }

    return `ReadScalar_${refName}(ref reader, ${pathVar})`;
  }

  if (Object.keys(shape).length === 0) {
    return 'WireJson.ReadOpaqueElement(ref reader)';
  }

  if (shape.type === 'boolean') {
    return `WireJson.ReadBoolean(ref reader, ${pathVar})`;
  }

  if (shape.type === 'integer' || shape.type === 'number') {
    const args = [`ref reader`, `in ${pathVar}`];
    if (shape.const !== undefined) {
      return `ReadConstInt64(ref reader, ${pathVar}, ${integerLiteral(shape.const)}L)`;
    }

    if (shape.minimum !== undefined || shape.maximum !== undefined) {
      const min = shape.minimum !== undefined ? `${integerLiteral(shape.minimum)}L` : '-9_007_199_254_740_991L';
      const max = shape.maximum !== undefined ? `${integerLiteral(shape.maximum)}L` : '9_007_199_254_740_991L';
      return `ReadBoundedInt64(ref reader, ${pathVar}, ${min}, ${max})`;
    }

    return `WireJson.ReadSafeInt64(ref reader, ${pathVar})`;
  }

  if (shape.type === 'string') {
    if (shape.const !== undefined && !shape.pattern && !shape.format && shape.minLength === undefined && shape.maxLength === undefined) {
      return `ReadConstString(ref reader, ${pathVar}, ${codeUtf8Literal(shape.const)}, ${codeStringLiteral(shape.const)})`;
    }

    if (!shape.const && !shape.enum && !shape.pattern && !shape.format && shape.minLength === undefined && shape.maxLength === undefined) {
      return `ReadPlainString(ref reader, ${pathVar})`;
    }

    if (!shape.const && !shape.enum && !shape.pattern && !shape.format && (shape.minLength !== undefined || shape.maxLength !== undefined)) {
      const min = integerLiteral(shape.minLength ?? 0);
      const max = integerLiteral(shape.maxLength ?? 2147483647);
      return `ReadBoundedString(ref reader, ${pathVar}, ${min}, ${max})`;
    }

    if (!shape.const && !shape.enum && shape.pattern && !shape.format) {
      const method = registerPattern(shape.pattern);
      const min = integerLiteral(shape.minLength ?? 0);
      const max = integerLiteral(shape.maxLength ?? 2147483647);
      return `ReadPatternString(ref reader, ${pathVar}, ${method}(), ${min}, ${max})`;
    }

    throw new Error(`Unsupported inline string read shape ${JSON.stringify(shape)}.`);
  }

  if (shape.type === 'array') {
    const elemType = csharpType(shape.items);
    const maxItems = integerLiteral(shape.maxItems !== undefined ? shape.maxItems : 2147483647);
    const itemRead = emitReadExpr(shape.items, 'itemPath');
    return `ReadArray(ref reader, ${pathVar}, ${maxItems}, static (ref Utf8JsonReader reader, scoped WirePath itemPath) => ${itemRead})`;
  }

  throw new Error(`Unsupported read shape ${JSON.stringify(shape)}.`);
}

function emitScalarValidator([name, shape]) {
  if (name === 'UtcInstant') {
    return '';
  }

  const csType = csharpType(shape);
  let code = `    private static void ValidateScalar_${name}(${csType} value, scoped WirePath path)\n    {\n`;
  code += emitValidateExpr('value', shape, 'path', '        ');
  code += `    }\n\n`;
  code += `    private static ${csType} ReadScalar_${name}(ref Utf8JsonReader reader, scoped WirePath path)\n    {\n`;
  if (shape.type === 'string') {
    code += `        if (reader.TokenType != JsonTokenType.String)\n        {\n            throw WireJson.Invalid(path, "must be a string");\n        }\n\n`;
    code += `        string text = reader.GetString()!;\n`;
    code += emitValidateExpr('text', shape, 'path', '        ');
    code += `        return text;\n`;
  } else {
    code += `        long value = WireJson.ReadSafeInt64(ref reader, path);\n`;
    code += emitValidateExpr('value', shape, 'path', '        ');
    code += `        return value;\n`;
  }
  code += `    }\n`;
  return code;
}

function emitApiValidator([name, shape]) {
  if (shape.enum) {
    const allowed = shape.enum.map((v) => `${name}.${pascalCase(v)}`).join(' or ');
    let code = `    private static void Validate_${name}(${name} value, scoped WirePath path)\n    {\n`;
    code += `        if (value is not (${allowed}))\n        {\n            throw WireJson.Invalid(path, "has an unknown wire value");\n        }\n    }\n\n`;
    code += `    private static ${name} Read_${name}(ref Utf8JsonReader reader, scoped WirePath path)\n    {\n`;
    code += `        if (reader.TokenType != JsonTokenType.String)\n        {\n            throw WireJson.Invalid(path, "must be a string");\n        }\n\n`;
    for (let i = 0; i < shape.enum.length; i++) {
      const v = shape.enum[i];
      const kw = i === 0 ? 'if' : 'else if';
      code += `        ${kw} (reader.ValueTextEquals(${codeUtf8Literal(v)}))\n        {\n            return ${name}.${pascalCase(v)};\n        }\n`;
    }
    code += `\n        throw WireJson.Invalid(path, "has an unknown wire value");\n    }\n`;
    return code;
  }

  const propEntries = Object.entries(shape.properties);
  if (propEntries.length > 32) {
    throw new Error(`Schema ${name} exceeds 32 properties (${propEntries.length}).`);
  }

  let vCode = `    private static void Validate_${name}(${name}? value, scoped WirePath path)\n    {\n`;
  vCode += `        if (value is null)\n        {\n            throw WireJson.Invalid(path, "must be an object");\n        }\n`;

  for (const [field, prop] of propEntries) {
    const csType = csharpType(prop);
    const propName = pascalCase(field);
    const isRequired = shape.required.includes(field);
    const isNullableValue = !isRequired && (csType === 'long' || csType === 'bool' || csType === 'DateTimeOffset' || Boolean(schemas.get(csType)?.enum));

    if (csType === 'JsonElement') {
      if (isRequired) {
        vCode += `\n        if (value.${propName}.ValueKind == JsonValueKind.Undefined)\n        {\n            throw WireJson.Invalid(path, ${codeStringLiteral(field)}, "is required");\n        }\n        WireJson.ValidateOpaqueElement(value.${propName});\n`;
      } else {
        vCode += `\n        if (value.${propName}.ValueKind != JsonValueKind.Undefined)\n        {\n            WireJson.ValidateOpaqueElement(value.${propName});\n        }\n`;
      }
      continue;
    }

    if (isRequired) {
      const isNullableRef = csType === 'string' || csType.endsWith('[]') || Boolean(schemas.get(csType)?.type === 'object');
      if (isNullableRef) {
        vCode += `\n        if (value.${propName} is null)\n        {\n            throw WireJson.Invalid(path, ${codeStringLiteral(field)}, "is required");\n        }\n`;
      }

      const body = emitValidateExpr(`value.${propName}`, prop, 'childPath', '            ');
      if (body) {
        vCode += `\n        {\n            var childPath = new WirePath(path, ${codeStringLiteral(field)});\n${body}        }\n`;
      }
    } else if (isNullableValue) {
      const body = emitValidateExpr(`v_${field}`, prop, 'childPath', '            ');
      if (body) {
        vCode += `\n        if (value.${propName} is { } v_${field})\n        {\n            var childPath = new WirePath(path, ${codeStringLiteral(field)});\n${body}        }\n`;
      }
    } else {
      const body = emitValidateExpr(`v_${field}`, prop, 'childPath', '            ');
      if (body) {
        vCode += `\n        if (value.${propName} is { } v_${field})\n        {\n            var childPath = new WirePath(path, ${codeStringLiteral(field)});\n${body}        }\n`;
      }
    }
  }

  if (shape.dependentRequired) {
    for (const [trigger, deps] of Object.entries(shape.dependentRequired)) {
      const triggerExpr = propertyPresenceExpr(name, trigger, shape);
      for (const dep of deps) {
        const depExpr = propertyPresenceExpr(name, dep, shape);
        vCode += `\n        if (${triggerExpr} && !(${depExpr}))\n        {\n            throw WireJson.Invalid(path, ${codeStringLiteral(dep)}, ${codeStringLiteral(`is required with ${trigger}`)});\n        }\n`;
      }
    }
  }

  vCode += `    }\n\n`;

  let rCode = `    private static ${name} Read_${name}(ref Utf8JsonReader reader, scoped WirePath path)\n    {\n`;
  rCode += `        if (reader.TokenType != JsonTokenType.StartObject)\n        {\n            throw WireJson.Invalid(path, "must be an object");\n        }\n\n`;
  rCode += `        uint seenMask = 0;\n`;

  const propBit = new Map();
  let requiredMask = 0;
  propEntries.forEach(([field, prop], index) => {
    propBit.set(field, index);
    if (shape.required.includes(field)) {
      requiredMask |= (1 << index);
    }

    const csType = csharpType(prop);
    const isRequired = shape.required.includes(field);
    if (csType === 'JsonElement') {
      rCode += `        JsonElement p_${field} = default;\n`;
    } else if (isRequired) {
      if (csType === 'long') {
        rCode += `        long p_${field} = 0;\n`;
      } else if (csType === 'bool') {
        rCode += `        bool p_${field} = false;\n`;
      } else if (csType === 'DateTimeOffset' || schemas.get(csType)?.enum) {
        rCode += `        ${csType} p_${field} = default;\n`;
      } else {
        rCode += `        ${csType} p_${field} = null!;\n`;
      }
    } else {
      rCode += `        ${csType}? p_${field} = null;\n`;
    }
  });

  rCode += `\n        while (reader.Read())\n        {\n`;
  rCode += `            if (reader.TokenType == JsonTokenType.EndObject)\n            {\n                break;\n            }\n\n`;

  propEntries.forEach(([field, prop], index) => {
    const kw = index === 0 ? 'if' : 'else if';
    const bitExpr = `1u << ${index}`;
    rCode += `            ${kw} (reader.ValueTextEquals(${codeUtf8Literal(field)}))\n            {\n`;
    rCode += `                if ((seenMask & (${bitExpr})) != 0)\n                {\n                    throw new JsonException(${codeStringLiteral(`Duplicate JSON property '${field}'.`)});\n                }\n\n`;
    rCode += `                seenMask |= ${bitExpr};\n`;
    rCode += `                if (!reader.Read())\n                {\n                    throw new JsonException("Unexpected end of JSON.");\n                }\n\n`;
    rCode += `                var childPath = new WirePath(path, ${codeStringLiteral(field)});\n`;
    rCode += `                p_${field} = ${emitReadExpr(prop, 'childPath')};\n`;
    rCode += `            }\n`;
  });

  rCode += `            else\n            {\n                throw WireJson.Invalid(path, reader.GetString()!, "is an unknown property");\n            }\n`;
  rCode += `        }\n`;

  if (requiredMask !== 0) {
    const hexMask = `0x${(requiredMask >>> 0).toString(16)}u`;
    rCode += `\n        if ((seenMask & ${hexMask}) != ${hexMask})\n        {\n`;
    for (const reqField of shape.required) {
      const idx = propBit.get(reqField);
      rCode += `            if ((seenMask & (1u << ${idx})) == 0)\n            {\n                throw WireJson.Invalid(path, ${codeStringLiteral(reqField)}, "is required");\n            }\n`;
    }
    rCode += `        }\n`;
  }

  if (shape.dependentRequired) {
    for (const [trigger, deps] of Object.entries(shape.dependentRequired)) {
      const tIdx = propBit.get(trigger);
      for (const dep of deps) {
        const dIdx = propBit.get(dep);
        rCode += `\n        if ((seenMask & (1u << ${tIdx})) != 0 && (seenMask & (1u << ${dIdx})) == 0)\n        {\n            throw WireJson.Invalid(path, ${codeStringLiteral(dep)}, ${codeStringLiteral(`is required with ${trigger}`)});\n        }\n`;
      }
    }
  }

  const reqArgs = propEntries.filter(([f]) => shape.required.includes(f)).map(([f]) => `p_${f}`);
  const optArgs = propEntries.filter(([f]) => !shape.required.includes(f)).map(([f]) => `p_${f}`);
  rCode += `\n        return new ${name}(${[...reqArgs, ...optArgs].join(', ')});\n    }\n`;
  return vCode + rCode;
}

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
  const docs = shape.description ? `/// <summary>${xmlDocText(shape.description)}</summary>\n` : '';
  if (shape.enum) {
    const members = shape.enum.map((value) =>
      `    /// <summary>Wire value ${xmlDocText(value)}.</summary>\n    [JsonStringEnumMemberName(${codeStringLiteral(value)})]\n    ${pascalCase(value)},`);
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
    return typescriptLiteral(shape.const);
  }

  if (shape.enum) {
    return shape.enum.map((value) => typescriptLiteral(value)).join(' | ');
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
outputs.set(`${csharpDirectory}/WireContracts.g.cs`, `// <auto-generated />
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

const utcInstantPattern = schemas.get('UtcInstant')?.pattern;
if (!utcInstantPattern) {
  throw new Error('UtcInstant pattern is required.');
}
const utcInstantMethod = registerPattern(utcInstantPattern);

const regexDeclarations = [...patternIndex.entries()]
  .map(([pattern, method]) => `    [GeneratedRegex(${codeStringLiteral(pattern)}, RegexOptions.CultureInvariant)]\n    private static partial Regex ${method}();`)
  .join('\n\n');

const deserializeBranches = apiSchemas.map(([name], index) => {
  const kw = index === 0 ? 'if' : 'else if';
  return `        ${kw} (typeof(T) == typeof(${name}))\n        {\n            var value = Read_${name}(ref reader, root);\n            result = Unsafe.As<${name}, T>(ref value);\n        }`;
}).join('\n');

const serializeBranches = apiSchemas.map(([name], index) => {
  const kw = index === 0 ? 'if' : 'else if';
  return `        ${kw} (typeof(T) == typeof(${name}))\n        {\n            var typed = Unsafe.As<T, ${name}>(ref value);\n            Validate_${name}(typed, root);\n            return JsonSerializer.SerializeToUtf8Bytes(typed, WireJsonContext.Default.${name});\n        }`;
}).join('\n');

const typeInfoBranches = apiSchemas.map(([name], index) => {
  const kw = index === 0 ? 'if' : 'else if';
  return `        ${kw} (typeof(T) == typeof(${name}))\n        {\n            Validate_${name}(Unsafe.As<T, ${name}>(ref value), root);\n            return Unsafe.As<JsonTypeInfo<T>>(WireJsonContext.Default.${name});\n        }`;
}).join('\n');

outputs.set(`${csharpDirectory}/WireValidators.g.cs`, `// <auto-generated />
// ${generatedBanner}
#nullable enable
using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Text.RegularExpressions;

namespace Bifrost.Contracts;

internal static partial class WireValidators
{
    private delegate TItem ArrayItemReader<out TItem>(ref Utf8JsonReader reader, scoped WirePath path);

    internal static bool IsValidUtcInstantPattern(ReadOnlySpan<char> value) =>
        ${utcInstantMethod}().IsMatch(value);

    internal static T Deserialize<T>(ReadOnlySpan<byte> utf8Json)
    {
        var reader = new Utf8JsonReader(utf8Json, new JsonReaderOptions
        {
            CommentHandling = JsonCommentHandling.Disallow,
            AllowTrailingCommas = false,
        });
        if (!reader.Read())
        {
            throw new JsonException("Expected a JSON value.");
        }

        WirePathBuffer buffer = default;
        var root = new WirePath(buffer);
        T result;
${deserializeBranches}
        else
        {
            throw new NotSupportedException($"No Bifrost wire contract exists for {typeof(T).FullName}.");
        }

        if (reader.Read())
        {
            throw new JsonException("Unexpected trailing JSON content.");
        }

        return result;
    }

    internal static JsonTypeInfo<T> ValidateAndGetTypeInfo<T>(T value)
    {
        WirePathBuffer buffer = default;
        var root = new WirePath(buffer);
${typeInfoBranches}
        else
        {
            throw new NotSupportedException($"No Bifrost wire contract exists for {typeof(T).FullName}.");
        }
    }

    internal static byte[] Serialize<T>(T value)
    {
        WirePathBuffer buffer = default;
        var root = new WirePath(buffer);
${serializeBranches}
        else
        {
            throw new NotSupportedException($"No Bifrost wire contract exists for {typeof(T).FullName}.");
        }
    }

    private static string ReadPlainString(ref Utf8JsonReader reader, scoped WirePath path)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw WireJson.Invalid(path, "must be a string");
        }

        return reader.GetString()!;
    }

    private static string ReadConstString(ref Utf8JsonReader reader, scoped WirePath path, ReadOnlySpan<byte> expectedUtf8, string expected)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw WireJson.Invalid(path, "must be a string");
        }

        if (!reader.ValueTextEquals(expectedUtf8))
        {
            throw WireJson.Invalid(path, "has an unknown wire value");
        }

        return expected;
    }

    private static string ReadBoundedString(ref Utf8JsonReader reader, scoped WirePath path, int minLength, int maxLength)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw WireJson.Invalid(path, "must be a string");
        }

        string text = reader.GetString()!;
        int length = WireJson.CountRunes(text);
        if (length < minLength || length > maxLength)
        {
            throw WireJson.Invalid(path, "has a length outside the declared range");
        }

        return text;
    }

    private static string ReadPatternString(ref Utf8JsonReader reader, scoped WirePath path, Regex regex, int minLength, int maxLength)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw WireJson.Invalid(path, "must be a string");
        }

        string text = reader.GetString()!;
        if (!regex.IsMatch(text))
        {
            throw WireJson.Invalid(path, "has an invalid representation");
        }

        if (minLength > 0 || maxLength < int.MaxValue)
        {
            int length = WireJson.CountRunes(text);
            if (length < minLength || length > maxLength)
            {
                throw WireJson.Invalid(path, "has a length outside the declared range");
            }
        }

        return text;
    }

    private static long ReadConstInt64(ref Utf8JsonReader reader, scoped WirePath path, long expected)
    {
        long value = WireJson.ReadSafeInt64(ref reader, path);
        if (value != expected)
        {
            throw WireJson.Invalid(path, "specifies an unsupported schema version");
        }

        return value;
    }

    private static long ReadBoundedInt64(ref Utf8JsonReader reader, scoped WirePath path, long minimum, long maximum)
    {
        long value = WireJson.ReadSafeInt64(ref reader, path);
        if (value < minimum || value > maximum)
        {
            throw WireJson.Invalid(path, "is outside the declared numeric range");
        }

        return value;
    }

    private static TItem[] ReadArray<TItem>(ref Utf8JsonReader reader, scoped WirePath path, int maxItems, ArrayItemReader<TItem> readItem)
    {
        if (reader.TokenType != JsonTokenType.StartArray)
        {
            throw WireJson.Invalid(path, "must be an array");
        }

        var items = new List<TItem>();
        int index = 0;
        while (reader.Read())
        {
            if (reader.TokenType == JsonTokenType.EndArray)
            {
                break;
            }

            if (index >= maxItems)
            {
                throw WireJson.Invalid(path, "exceeds the declared item limit");
            }

            var itemPath = new WirePath(path, index++);
            items.Add(readItem(ref reader, itemPath));
        }

        return items.Count == 0 ? [] : items.ToArray();
    }

${scalarSchemas.map(emitScalarValidator).filter(Boolean).join('\n')}

${apiSchemas.map(emitApiValidator).join('\n')}

${regexDeclarations}
}
`);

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
