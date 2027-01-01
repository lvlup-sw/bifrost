// =============================================================================
// <copyright file="ServiceDefinitionV4ContractTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

using Bifrost.Contracts.Generated;

namespace Bifrost.Contracts.Tests.Workflow;

/// <summary>
/// The format 4 service contract and the portable expression language (DR-1,
/// DR-3). Each function position of DR-3 has an expression slot, the number
/// forms reuse the action literal forms, and the JSON Schema, Zod and C#
/// arms give the same verdict on one valid document and on each wrong one.
/// </summary>
[Property("Category", "WorkflowIr")]
[NotInParallel("tsp-compile")]
public sealed class ServiceDefinitionV4ContractTests
{
    private const string ServiceFamily = "ServiceDefinitionV4";

    private const string ExpressionFamily = "PortableExpressionV1";

    private const string ExpressionReference = "PortableExpressionV1.json#/$defs/PortableExpressionV1";

    private const string Digest = "4e58197c05482eee93320f025403189b8ae5e1891c91f0702bde9a0cbf57276c";

    /// <summary>
    /// Each row of the DR-3 position table, with the members that hold its
    /// expressions. A row with no member is the approval, which selects a
    /// route and evaluates nothing.
    /// </summary>
    private static readonly (string Position, (string Type, string Member)[] Slots)[] Positions =
    [
        ("Step", [("WorkflowLocalStepV4", "expression")]),
        ("Branch case, loop guard", [("WorkflowRouteV4", "expression")]),
        ("Sleep", [("WorkflowSleepStepV4", "duration"), ("WorkflowSleepStepV4", "until")]),
        ("Dispatch request, operation key, deadline",
            [("WorkflowDispatchV4", "request"), ("WorkflowDispatchV4", "operation"), ("WorkflowDispatchV4", "deadline")]),
        ("Outcome reducer", [("WorkflowRouteV4", "expression")]),
        ("Signal reducer, signal timeout", [("WorkflowRouteV4", "expression")]),
        ("Approval", []),
        ("Subworkflow input, completion",
            [("WorkflowSingleChildV4", "input"), ("WorkflowSingleChildV4", "completion"), ("WorkflowFirstChildV4", "completion")]),
        ("First-child selection", [("WorkflowFirstChildV4", "select")]),
        ("Join merge", [("WorkflowJoinStepV4", "merge")]),
        ("Compensation reducer and dispatch",
            [
                ("WorkflowCompensationV4", "expression"), ("WorkflowCompensationDispatchV4", "request"),
                ("WorkflowCompensationDispatchV4", "operation"), ("WorkflowCompensationDispatchV4", "deadline"),
                ("WorkflowCompensationDispatchV4", "onSuccess"),
            ]),
        ("Terminal emission", [("WorkflowEmissionV4", "projection")]),
        ("Pool tenant and fairness selectors", [("ServicePoolRoutingV4", "tenant"), ("ServicePoolRoutingV4", "fairnessKey")]),
        ("Schedule input", [("ServiceScheduleV4", "input")]),
        ("Schema adapter", [("ServiceSchemaAdapterV4", "expression")]),
        ("Run migration", [("WorkflowMigrationV4", "state")]),
    ];

    /// <summary>The named inputs of the DR-3 table.</summary>
    private static readonly string[] Inputs =
    [
        "state", "result", "failure", "cancellation", "supersession", "review", "payload",
        "child", "arms", "compensation", "receipt", "input", "occurrence", "now",
    ];

    /// <summary>The expression kinds of DR-3, a closed set.</summary>
    private static readonly string[] Kinds =
        ["literal", "field", "member", "unary", "binary", "all", "any", "if", "object", "array", "text", "update"];

    /// <summary>The format 1 <c>NodeKind</c> values, one step arm each.</summary>
    private static readonly string[] StepKinds =
        ["Step", "Dispatch", "Branch", "Fork", "Join", "Loop", "Approval", "Subworkflow", "End", "Sleep", "Signal"];

    /// <summary>
    /// A service that uses every step kind, every cadence, every literal
    /// value and every function position.
    /// </summary>
    private const string ValidService = """
        {
          "serviceKey": "orders",
          "formatVersion": 4,
          "schemas": [
            {
              "id": "order.v1",
              "digest": "4e58197c05482eee93320f025403189b8ae5e1891c91f0702bde9a0cbf57276c",
              "shape": {
                "type": "object",
                "properties": {
                  "total": { "type": "string", "format": "decimal" },
                  "count": { "type": "integer", "minimum": 0, "maximum": 9007199254740991 },
                  "tags": { "type": "array", "items": { "type": "string", "values": ["a", "b"] }, "maxItems": 4 },
                  "note": { "type": "string", "nullable": true, "maxLength": 64 },
                  "ok": { "type": "boolean" },
                  "ratio": { "type": "number" }
                },
                "required": ["total", "count"],
                "closed": true
              }
            }
          ],
          "pools": [
            {
              "key": "main", "ordering": "TenantRotation", "capacity": 8, "perTenantConcurrency": 2,
              "minimumCapacity": 1, "maximumCapacity": 8,
              "routing": {
                "inputSchema": "order.v1",
                "tenant": { "kind": "field", "input": "input", "path": ["tenant"] },
                "fairnessKey": { "kind": "field", "input": "input", "path": ["customer"] }
              }
            }
          ],
          "jobs": [
            {
              "key": { "name": "charge", "version": 1 }, "pool": "main", "inputSchema": "order.v1",
              "resultSchema": "order.v1", "recovery": "Idempotent", "dependency": "payments",
              "receiptRetention": "PT86400S", "handler": "orders.charge",
              "batch": {
                "keySelector": "order.key.v1", "maxItems": 10, "maxAge": "PT5S",
                "flushBeforeDeadline": "PT0.25S", "maxBytes": 1024, "maxAttempts": 2
              },
              "operationDependencies": ["payments"],
              "standaloneRetry": { "maxAttempts": 3, "delay": "PT1.5S" }
            }
          ],
          "workflows": [
            {
              "key": { "name": "child", "version": 1 }, "stateSchema": "order.v1", "entry": "finish",
              "steps": [{ "kind": "End", "key": "finish" }]
            },
            {
              "key": { "name": "parent", "version": 2 }, "stateSchema": "order.v1", "entry": "prepare",
              "steps": [
                {
                  "kind": "Step", "key": "prepare",
                  "routes": [{ "kind": "Next", "label": "next", "target": "route" }],
                  "expression": {
                    "kind": "update", "target": { "kind": "field", "input": "state", "path": [] },
                    "set": [{
                      "path": ["note"],
                      "value": {
                        "kind": "text",
                        "parts": [
                          { "kind": "literal", "value": { "type": "string", "value": "n-" } },
                          { "kind": "unary", "op": "integer-to-string", "operand": { "kind": "field", "input": "state", "path": ["count"] } }
                        ]
                      }
                    }]
                  },
                  "compensation": { "key": "undo-prepare", "expression": { "kind": "field", "input": "state", "path": [] } },
                  "context": "orders.context", "diagnostic": "orders.prepare"
                },
                {
                  "kind": "Branch", "key": "route",
                  "routes": [
                    {
                      "kind": "Case", "label": "positive", "target": "charge",
                      "expression": {
                        "kind": "binary", "op": "greater-than",
                        "left": { "kind": "field", "input": "state", "path": ["count"] },
                        "right": { "kind": "literal", "value": { "type": "integer", "value": 0 } }
                      }
                    },
                    { "kind": "Otherwise", "label": "otherwise", "target": "approve" }
                  ]
                },
                {
                  "kind": "Dispatch", "key": "charge",
                  "dispatch": {
                    "job": { "name": "charge", "version": 1 },
                    "request": { "kind": "field", "input": "state", "path": [] },
                    "operation": { "kind": "literal", "value": { "type": "string", "value": "charge-1" } },
                    "deadline": {
                      "kind": "binary", "op": "add",
                      "left": { "kind": "literal", "value": { "type": "instant", "value": "2026-12-17T00:00:00.000Z" } },
                      "right": { "kind": "literal", "value": { "type": "duration", "value": "PT60S" } }
                    }
                  },
                  "retry": { "maxAttempts": 2, "delay": "PT0S" },
                  "timeout": "PT30S",
                  "action": { "domainName": "orders", "objectTypeName": "Order", "actionName": "charge" },
                  "compensation": {
                    "key": "refund",
                    "dispatch": {
                      "job": { "name": "charge", "version": 1 },
                      "request": { "kind": "field", "input": "compensation", "path": [] },
                      "operation": { "kind": "literal", "value": { "type": "string", "value": "refund-1" } },
                      "deadline": { "kind": "literal", "value": { "type": "instant", "value": "2026-12-18T00:00:00.000Z" } },
                      "onSuccess": { "kind": "field", "input": "state", "path": [] },
                      "retry": { "maxAttempts": 1, "delay": "PT0S" }
                    },
                    "inverseAction": { "domainName": "orders", "objectTypeName": "Order", "actionName": "refund" }
                  },
                  "routes": [
                    { "kind": "Success", "label": "success", "target": "fork", "expression": { "kind": "field", "input": "result", "path": [] } },
                    { "kind": "Failure", "label": "failure", "target": "finish", "expression": { "kind": "field", "input": "state", "path": [] } },
                    { "kind": "Cancelled", "label": "cancelled", "target": "finish" },
                    { "kind": "Superseded", "label": "superseded", "target": "finish" },
                    { "kind": "ReviewRequired", "label": "review" }
                  ]
                },
                {
                  "kind": "Fork", "key": "fork",
                  "routes": [
                    { "kind": "Next", "label": "a", "target": "left" },
                    { "kind": "Next", "label": "b", "target": "right" }
                  ]
                },
                {
                  "kind": "Step", "key": "left", "routes": [{ "kind": "Next", "label": "next", "target": "join" }],
                  "expression": { "kind": "field", "input": "state", "path": [] }
                },
                {
                  "kind": "Step", "key": "right", "routes": [{ "kind": "Next", "label": "next", "target": "join" }],
                  "expression": { "kind": "field", "input": "state", "path": [] }
                },
                {
                  "kind": "Join", "key": "join", "routes": [{ "kind": "Next", "label": "next", "target": "loop" }],
                  "joinSources": ["left", "right"],
                  "merge": {
                    "kind": "binary", "op": "index",
                    "left": { "kind": "field", "input": "arms", "path": [] },
                    "right": { "kind": "literal", "value": { "type": "integer", "value": 0 } }
                  }
                },
                {
                  "kind": "Loop", "key": "loop", "maxIterations": 3,
                  "routes": [
                    {
                      "kind": "Iterate", "label": "again", "target": "nap",
                      "expression": {
                        "kind": "all",
                        "operands": [
                          { "kind": "any", "operands": [{ "kind": "literal", "value": { "type": "boolean", "value": true } }] },
                          {
                            "kind": "unary", "op": "not",
                            "operand": {
                              "kind": "binary", "op": "equal",
                              "left": { "kind": "field", "input": "state", "path": ["note"] },
                              "right": { "kind": "literal", "value": { "type": "null" } }
                            }
                          }
                        ]
                      }
                    },
                    { "kind": "Exit", "label": "done", "target": "approve" }
                  ]
                },
                {
                  "kind": "Sleep", "key": "nap", "routes": [{ "kind": "Next", "label": "next", "target": "loop" }],
                  "duration": {
                    "kind": "if",
                    "condition": {
                      "kind": "binary", "op": "less-than",
                      "left": { "kind": "field", "input": "state", "path": ["total"] },
                      "right": { "kind": "literal", "value": { "type": "decimal", "value": "10.5" } }
                    },
                    "then": { "kind": "literal", "value": { "type": "duration", "value": "PT1S" } },
                    "else": { "kind": "literal", "value": { "type": "duration", "value": "PT0.001S" } }
                  }
                },
                {
                  "kind": "Approval", "key": "approve", "approvalGrant": "orders.approve", "timeout": "PT3600S",
                  "routes": [
                    { "kind": "Approved", "label": "approved", "target": "children" },
                    { "kind": "Rejected", "label": "rejected", "target": "finish" }
                  ]
                },
                {
                  "kind": "Subworkflow", "key": "children", "routes": [{ "kind": "Next", "label": "next", "target": "single" }],
                  "subworkflow": {
                    "kind": "FirstChild", "workflow": { "name": "child", "version": 1 }, "maxOutstanding": 2,
                    "select": {
                      "kind": "object",
                      "members": {
                        "starts": {
                          "kind": "array",
                          "items": [{
                            "kind": "object",
                            "members": {
                              "key": { "kind": "literal", "value": { "type": "string", "value": "c1" } },
                              "input": { "kind": "field", "input": "state", "path": [] }
                            }
                          }]
                        },
                        "eligible": { "kind": "array", "items": [] },
                        "complete": { "kind": "literal", "value": { "type": "boolean", "value": false } }
                      }
                    },
                    "completion": { "kind": "field", "input": "child", "path": ["state"] }
                  }
                },
                {
                  "kind": "Subworkflow", "key": "single", "routes": [{ "kind": "Next", "label": "next", "target": "wait" }],
                  "subworkflow": {
                    "kind": "Single", "workflow": { "name": "child", "version": 1 },
                    "input": { "kind": "field", "input": "state", "path": [] },
                    "completion": { "kind": "field", "input": "child", "path": ["state"] }
                  }
                },
                {
                  "kind": "Signal", "key": "wait", "timeout": "PT60S",
                  "signal": { "signalName": "confirmed", "payloadSchema": "order.v1" },
                  "routes": [
                    { "kind": "Signaled", "label": "signaled", "target": "finish", "expression": { "kind": "field", "input": "payload", "path": [] } },
                    { "kind": "TimedOut", "label": "timed-out", "target": "finish", "expression": { "kind": "field", "input": "state", "path": [] } }
                  ]
                },
                {
                  "kind": "End", "key": "finish",
                  "emit": {
                    "projection": {
                      "kind": "object",
                      "members": {
                        "receipt": { "kind": "field", "input": "receipt", "path": [] },
                        "big": { "kind": "literal", "value": { "type": "integer-string", "value": "-90071992547409910" } }
                      }
                    },
                    "messageSchema": "order.v1",
                    "messageVersion": 1
                  }
                }
              ],
              "migrations": [
                {
                  "source": {
                    "graphDigest": "4e58197c05482eee93320f025403189b8ae5e1891c91f0702bde9a0cbf57276c",
                    "workflow": { "name": "parent", "version": 1 }
                  },
                  "target": "route",
                  "state": { "kind": "field", "input": "state", "path": [] }
                }
              ]
            }
          ],
          "schedules": [
            {
              "key": "nightly", "generation": 9007199254740991, "target": "Workflow",
              "job": { "name": "parent", "version": 2 },
              "cadence": { "kind": "Cron", "cron": "0 2 * * *" },
              "timeZone": "Europe/Berlin", "missed": "Replay", "replayLimit": 3,
              "input": { "kind": "field", "input": "occurrence", "path": [] }
            },
            {
              "key": "often", "generation": 0, "target": "Job", "job": { "name": "charge", "version": 1 },
              "cadence": { "kind": "Interval", "interval": "PT20S", "jitter": { "fraction": "0.25", "minimumSpacing": "PT5S" } },
              "timeZone": "UTC", "missed": "Skip"
            },
            {
              "key": "once", "generation": 1, "target": "Job", "job": { "name": "charge", "version": 1 },
              "cadence": { "kind": "OneShot", "at": "2027-01-01T00:00:00.000Z" },
              "timeZone": "UTC", "missed": "Coalesce"
            },
            {
              "key": "calendar", "generation": 2, "target": "Job", "job": { "name": "charge", "version": 1 },
              "cadence": {
                "kind": "Custom",
                "registration": { "key": { "name": "business-days", "version": 1 }, "payloadJson": "{\"region\":\"eu\"}", "minimumSpacing": "PT3600S" }
              },
              "timeZone": "UTC", "missed": "Skip"
            }
          ],
          "requiredCapabilities": ["first-child.v1"],
          "roleContracts": [{ "role": "Coordinator", "schemaVersion": 1, "requiredCapabilities": ["bifrost.terminal-emission.postgresql.v1"] }],
          "imports": [{ "key": { "name": "shared", "version": 1 }, "digest": "4e58197c05482eee93320f025403189b8ae5e1891c91f0702bde9a0cbf57276c" }]
        }
        """;

    /// <summary>A schema adapter, published on its own.</summary>
    private const string ValidAdapter = """
        {
          "source": { "id": "order.v1", "digest": "4e58197c05482eee93320f025403189b8ae5e1891c91f0702bde9a0cbf57276c" },
          "target": { "id": "order.v2", "digest": "0000000000000000000000000000000000000000000000000000000000000000" },
          "expression": {
            "kind": "update", "target": { "kind": "field", "input": "payload", "path": [] },
            "set": [{ "path": ["ok"], "value": { "kind": "literal", "value": { "type": "boolean", "value": false } } }]
          }
        }
        """;

    private static string SchemaDir => Path.Combine(RepoLayout.ContractsProjectDir, "schemas", "json-schema");

    /// <summary>
    /// Each row of the DR-3 table has its expression slots, and each slot
    /// refers to the root of the expression family. The family has exactly the
    /// named inputs of the table and the eleven expression kinds.
    /// </summary>
    [Test]
    public async Task EveryPositionOfDr3_HasAnExpressionSlot()
    {
        using var service = await ReadAsync(ServiceFamily);
        using var expression = await ReadAsync(ExpressionFamily);
        var defs = service.RootElement.GetProperty("$defs");

        foreach (var (position, slots) in Positions)
        {
            foreach (var (type, member) in slots)
            {
                await Assert.That(defs.TryGetProperty(type, out var model)).IsTrue()
                    .Because($"{position}: {type} is a member of the family.");
                await Assert.That(model.GetProperty("properties").TryGetProperty(member, out var slot)).IsTrue()
                    .Because($"{position}: {type}.{member} holds its expression.");
                await Assert.That(slot.GetProperty("$ref").GetString()).IsEqualTo(ExpressionReference)
                    .Because($"{position}: {type}.{member} is a portable expression.");
            }
        }

        var approval = defs.GetProperty("WorkflowApprovalStepV4").GetProperty("properties");
        foreach (var member in approval.EnumerateObject())
        {
            await Assert.That(member.Value.TryGetProperty("$ref", out var reference) && reference.GetString() == ExpressionReference)
                .IsFalse().Because("an approval selects a route and evaluates no expression.");
        }

        var expressionDefs = expression.RootElement.GetProperty("$defs");
        await Assert.That(Strings(expressionDefs.GetProperty("PortableInputV1").GetProperty("enum")))
            .IsEquivalentTo(Inputs);
        await Assert.That(ArmConstants(expressionDefs, "PortableExpressionV1", "kind")).IsEquivalentTo(Kinds);
        await Assert.That(ArmConstants(defs, "WorkflowStepV4", "kind")).IsEquivalentTo(StepKinds);
        await Assert.That(service.RootElement.GetProperty("$ref").GetString()).IsEqualTo("#/$defs/ServiceDefinitionV4");
        await Assert.That(defs.GetProperty("ServiceDefinitionV4").GetProperty("properties").GetProperty("formatVersion")
            .GetProperty("const").GetInt32()).IsEqualTo(4);
    }

    /// <summary>
    /// The integer and decimal string forms of a program are the forms of
    /// <c>ActionIntegerLiteralV1</c> and <c>ActionDecimalLiteralV1</c> (DR-2).
    /// The decimal form is the action form with bounds: at most 18 integer
    /// digits and 10 fraction digits, so each value that it accepts is also
    /// an action decimal, and .NET <see cref="decimal"/> holds it exactly.
    /// </summary>
    [Test]
    public async Task NumberStringForms_ReuseTheActionLiteralForms()
    {
        using var expression = await ReadAsync(ExpressionFamily);
        using var integer = await ReadAsync("ActionIntegerLiteralV1");
        using var @decimal = await ReadAsync("ActionDecimalLiteralV1");
        var defs = expression.RootElement.GetProperty("$defs");

        await Assert.That(defs.GetProperty("PortableIntegerStringV1").GetProperty("pattern").GetString())
            .IsEqualTo(ValuePattern(integer));

        var portable = new Regex(defs.GetProperty("PortableDecimalV1").GetProperty("pattern").GetString()!, RegexOptions.CultureInvariant);
        var action = new Regex(ValuePattern(@decimal), RegexOptions.CultureInvariant);
        string[] samples =
        [
            "0", "-1", "10.5", "-0.25", "999999999999999999.9999999999", "-999999999999999999.9999999999", "0.0000000001",
            "1000000000000000000", "0.00000000001", "1.50", "01", "-0", "1e3", "1.", ".5",
        ];
        foreach (var sample in samples)
        {
            var accepted = portable.IsMatch(sample);
            await Assert.That(!accepted || action.IsMatch(sample)).IsTrue().Because($"{sample}: a portable decimal is an action decimal.");
            if (accepted)
            {
                await Assert.That(decimal.Parse(sample, NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture)
                    .ToString(CultureInfo.InvariantCulture)).IsEqualTo(sample).Because($"{sample}: .NET decimal holds the value exactly.");
            }
        }

        await Assert.That(samples.Count(portable.IsMatch)).IsEqualTo(7);
        await Assert.That(action.IsMatch("1000000000000000000") && !portable.IsMatch("1000000000000000000")).IsTrue()
            .Because("the portable form bounds the integer digits.");
    }

    /// <summary>
    /// The valid service and adapter bind to the generated C# records and
    /// write the same JSON back. A wrong format version and an unknown
    /// expression kind do not bind.
    /// </summary>
    [Test]
    public async Task ValidDocuments_RoundTripThroughTheGeneratedRecords()
    {
        var service = JsonSerializer.Deserialize<ServiceDefinitionV4>(ValidService, ContractsJson.Options);
        await Assert.That(service).IsNotNull();
        await Assert.That(service!.FormatVersion).IsEqualTo(4);
        await Assert.That(service.Schedules[0].Generation).IsEqualTo(9007199254740991L);
        await Assert.That(service.Schedules[1].Cadence).IsTypeOf<ServiceIntervalCadenceV4>();
        await Assert.That(service.Workflows[1].Steps.Select(step => step.GetType().Name).Distinct().Count()).IsEqualTo(11);
        await Assert.That(service.Workflows[1].Steps[10]).IsTypeOf<WorkflowSubworkflowStepV4>();
        await Assert.That(((WorkflowSubworkflowStepV4)service.Workflows[1].Steps[10]).Subworkflow).IsTypeOf<WorkflowFirstChildV4>();
        await Assert.That(JsonNode.DeepEquals(
            JsonNode.Parse(JsonSerializer.Serialize(service, ContractsJson.Options)), JsonNode.Parse(ValidService))).IsTrue();

        var adapter = JsonSerializer.Deserialize<ServiceSchemaAdapterV4>(ValidAdapter, ContractsJson.Options);
        await Assert.That(adapter!.Expression).IsTypeOf<PortableUpdateV1>();
        await Assert.That(JsonNode.DeepEquals(
            JsonNode.Parse(JsonSerializer.Serialize(adapter, ContractsJson.Options)), JsonNode.Parse(ValidAdapter))).IsTrue();

        var wrongFormat = ValidService.Replace("\"formatVersion\": 4", "\"formatVersion\": 3", StringComparison.Ordinal);
        await Assert.That(() => JsonSerializer.Deserialize<ServiceDefinitionV4>(wrongFormat, ContractsJson.Options))
            .Throws<JsonException>();
        await Assert.That(() => JsonSerializer.Deserialize<PortableExpressionV1>("""{"kind":"call"}""", ContractsJson.Options))
            .Throws<JsonException>();
    }

    /// <summary>
    /// The JSON Schema and the Zod module accept the valid service and
    /// adapter, and both refuse each wrong document: a wrong format version,
    /// an unknown expression kind or operator, an unknown input, a member read
    /// without a path, a null for an absent member, an undeclared member, a
    /// step without its expression, a missing entry, a missing time zone, and
    /// a duration, instant, decimal or integer that is not in its one form.
    /// </summary>
    [Test]
    public async Task JsonSchemaAndZod_AgreeOnValidAndWrongDocuments()
    {
        var build = await Cli.RunAsync("npm", "run build:package", RepoLayout.ContractsProjectDir);
        await Assert.That(build.ExitCode).IsEqualTo(0).Because(build.Output);

        var script = $$"""
            import fs from "node:fs";
            import path from "node:path";
            import Ajv2020 from "ajv/dist/2020.js";
            import { ServiceDefinitionV4Schema, ServiceSchemaAdapterV4Schema } from "./dist/index.js";

            const ajv = new Ajv2020({ strict: false, allErrors: true });
            const schemaDir = "./schemas/json-schema";
            for (const file of fs.readdirSync(schemaDir).filter((name) => name.endsWith(".json"))) {
              ajv.addSchema(JSON.parse(fs.readFileSync(path.join(schemaDir, file), "utf8")), file);
            }

            const service = ajv.getSchema("ServiceDefinitionV4.json");
            const adapter = ajv.getSchema("ServiceDefinitionV4.json#/$defs/ServiceSchemaAdapterV4");
            const valid = {{ValidService}};
            const validAdapter = {{ValidAdapter}};
            const parent = (doc) => doc.workflows[1];
            const step = (doc, key) => parent(doc).steps.find((item) => item.key === key);

            const wrong = {
              "format version 3": (doc) => { doc.formatVersion = 3; },
              "unknown expression kind": (doc) => { step(doc, "left").expression = { kind: "call", name: "f" }; },
              "unknown operator": (doc) => { step(doc, "join").merge.op = "multiply"; },
              "unknown input": (doc) => { step(doc, "left").expression = { kind: "field", input: "clock", path: [] }; },
              "member read without a path": (doc) => { step(doc, "left").expression = { kind: "member", operand: { kind: "field", input: "state", path: [] }, path: [] }; },
              "null for an absent member": (doc) => { doc.jobs[0].dependency = null; },
              "undeclared member": (doc) => { step(doc, "left").function = "f"; },
              "step without expression": (doc) => { delete step(doc, "left").expression; },
              "missing entry": (doc) => { delete parent(doc).entry; },
              "missing time zone": (doc) => { delete doc.schedules[1].timeZone; },
              "unknown step kind": (doc) => { step(doc, "left").kind = "Wait"; },
              "duration with a trailing zero": (doc) => { doc.jobs[0].standaloneRetry.delay = "PT1.50S"; },
              "duration finer than a millisecond": (doc) => { doc.jobs[0].receiptRetention = "PT0.0001S"; },
              "instant without milliseconds": (doc) => { doc.schedules[2].cadence.at = "2027-01-01T00:00:00Z"; },
              "decimal with scale": (doc) => { step(doc, "nap").duration.condition.right.value.value = "10.50"; },
              "integer past 2^53 - 1": (doc) => { step(doc, "join").merge.right.value.value = 9007199254740992; },
              "integer string with a leading zero": (doc) => { step(doc, "finish").emit.projection.members.big.value.value = "01"; },
              "first child without select": (doc) => { delete step(doc, "children").subworkflow.select; },
              "approval with an expression": (doc) => { step(doc, "approve").expression = { kind: "field", input: "state", path: [] }; },
            };

            const failures = [];
            if (!service(valid)) failures.push("Ajv rejected the valid service: " + JSON.stringify(service.errors));
            if (!ServiceDefinitionV4Schema.safeParse(valid).success) failures.push("Zod rejected the valid service");
            if (!adapter(validAdapter)) failures.push("Ajv rejected the valid adapter: " + JSON.stringify(adapter.errors));
            if (!ServiceSchemaAdapterV4Schema.safeParse(validAdapter).success) failures.push("Zod rejected the valid adapter");
            for (const [name, mutate] of Object.entries(wrong)) {
              const doc = structuredClone(valid);
              mutate(doc);
              if (service(doc)) failures.push("Ajv accepted " + name);
              if (ServiceDefinitionV4Schema.safeParse(doc).success) failures.push("Zod accepted " + name);
            }

            const badAdapter = structuredClone(validAdapter);
            badAdapter.source.digest = "ABC";
            if (adapter(badAdapter)) failures.push("Ajv accepted an adapter with a bad digest");
            if (ServiceSchemaAdapterV4Schema.safeParse(badAdapter).success) failures.push("Zod accepted an adapter with a bad digest");

            if (failures.length > 0) {
              console.error(failures.join("\n"));
              process.exit(1);
            }
            console.log("format-4-ok " + Object.keys(wrong).length);
            """;

        var tempScript = Path.Combine(RepoLayout.ContractsProjectDir, $".verify-service-v4-{Guid.NewGuid():N}.mjs");
        try
        {
            await File.WriteAllTextAsync(tempScript, script);
            var verify = await Cli.RunAsync("node", Path.GetFileName(tempScript), RepoLayout.ContractsProjectDir);
            await Assert.That(verify.ExitCode).IsEqualTo(0).Because(verify.Output);
            await Assert.That(verify.Output).Contains("format-4-ok 19");
        }
        finally
        {
            File.Delete(tempScript);
        }
    }

    private static async Task<JsonDocument> ReadAsync(string name) =>
        JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(SchemaDir, name + ".json")));

    private static string[] Strings(JsonElement array) =>
        array.EnumerateArray().Select(item => item.GetString()!).ToArray();

    private static string ValuePattern(JsonDocument literal) =>
        literal.RootElement.GetProperty("properties").GetProperty("value").GetProperty("pattern").GetString()!;

    private static string[] ArmConstants(JsonElement defs, string union, string discriminator) =>
        defs.GetProperty(union).GetProperty("anyOf").EnumerateArray()
            .Select(arm => defs.GetProperty(arm.GetProperty("$ref").GetString()!["#/$defs/".Length..]))
            .Select(arm => arm.GetProperty("properties").GetProperty(discriminator).GetProperty("const").GetString()!)
            .ToArray();
}
