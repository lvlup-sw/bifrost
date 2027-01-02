// =============================================================================
// <copyright file="PortableServiceReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
#if !BIFROST_ANALYZER
using System.Runtime.CompilerServices;
#endif
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Definitions;
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>Reads a format 4 service declaration, checks it against the closed contract, and builds the service model.</summary>
/// <remarks>
/// <para>
/// The reader reads the RFC 8785 canonical bytes of a document. It refuses each document that the JSON Schema of
/// <c>ServiceDefinitionV4</c> refuses, with a stable id and the JSON pointer of the first fault in document order:
/// <c>BF001</c> for a member, a type, a constant or an enum value that the contract does not have, <c>BF103</c> for a
/// value outside its form or range, and <c>BF101</c> for a repeated feature name. It also refuses an expression on a
/// route that evaluates nothing, and a case or an iteration without a guard, with <c>BF108</c>. Then
/// <see cref="PortableTypeChecker"/> refuses an expression of the wrong type with <c>BF105</c>, and an expression over
/// the limits of nesting with <c>BF131</c>.
/// </para>
/// <para>
/// Each function position of the document becomes a <see cref="BindingReference"/> that carries its expression. Its
/// identifier is derived from the JSON pointer of the position, and its schemas are the inputs and the result that the
/// position requires. The legacy validators therefore check the positions with the rules that they have, and
/// <see cref="PortableTypeChecker"/> checks each expression against the types of its position.
/// </para>
/// </remarks>
internal static class PortableServiceReader
{
    /// <summary>The name of the root model of a service document.</summary>
    internal const string DefinitionRoot = "ServiceDefinitionV4";

    /// <summary>The name of the root model of a schema adapter document.</summary>
    internal const string SchemaAdapterRoot = "ServiceSchemaAdapterV4";

    /// <summary>The prefix of the identifier of each expression position.</summary>
    internal const string ExpressionIdPrefix = "portable";

    private const long MaximumSafeInteger = 9007199254740991;

    private static readonly JsonDocumentOptions DocumentOptions = new() { MaxDepth = CanonicalGraphJson.MaximumDepth };

    /// <summary>The ECMAScript patterns of the string scalars of the contract, as the JSON Schema states them.</summary>
#if BIFROST_ANALYZER
    private static readonly ImmutableDictionary<string, string> PatternSource = ImmutableDictionary.CreateRange(
        StringComparer.Ordinal,
        [
            new KeyValuePair<string, string>("ServiceIdentifierV4", "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"),
            new KeyValuePair<string, string>("ServiceDigestV4", "^[0-9a-f]{64}$"),
            new KeyValuePair<string, string>("PortableDecimalV1", "^(0|-?[1-9][0-9]{0,17}|-?(0|[1-9][0-9]{0,17})\\.[0-9]{0,9}[1-9])$"),
            new KeyValuePair<string, string>("PortableDurationV1", "^PT(0|[1-9][0-9]{0,10})(\\.[0-9]{0,2}[1-9])?S$"),
            new KeyValuePair<string, string>(
                "PortableInstantV1",
                "^(([0-9]{3}[1-9]|[0-9]{2}[1-9]0|[0-9][1-9]00|[1-9]000)-((0[13578]|1[02])-(0[1-9]|[12][0-9]|3[01])|(0[469]|11)-(0[1-9]|[12][0-9]|30)|02-(0[1-9]|1[0-9]|2[0-8]))|([0-9]{2}(0[48]|[2468][048]|[13579][26])|(0[48]|[2468][048]|[13579][26])00)-02-29)T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]\\.[0-9]{3}Z$"),
            new KeyValuePair<string, string>("PortableIntegerStringV1", "^(0|-?[1-9][0-9]*)$"),
        ]);
#else
    private static readonly System.Collections.Frozen.FrozenDictionary<string, string> PatternSource =
        System.Collections.Frozen.FrozenDictionary.ToFrozenDictionary(
            [
                new KeyValuePair<string, string>("ServiceIdentifierV4", "^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"),
                new KeyValuePair<string, string>("ServiceDigestV4", "^[0-9a-f]{64}$"),
                new KeyValuePair<string, string>("PortableDecimalV1", "^(0|-?[1-9][0-9]{0,17}|-?(0|[1-9][0-9]{0,17})\\.[0-9]{0,9}[1-9])$"),
                new KeyValuePair<string, string>("PortableDurationV1", "^PT(0|[1-9][0-9]{0,10})(\\.[0-9]{0,2}[1-9])?S$"),
                new KeyValuePair<string, string>(
                    "PortableInstantV1",
                    "^(([0-9]{3}[1-9]|[0-9]{2}[1-9]0|[0-9][1-9]00|[1-9]000)-((0[13578]|1[02])-(0[1-9]|[12][0-9]|3[01])|(0[469]|11)-(0[1-9]|[12][0-9]|30)|02-(0[1-9]|1[0-9]|2[0-8]))|([0-9]{2}(0[48]|[2468][048]|[13579][26])|(0[48]|[2468][048]|[13579][26])00)-02-29)T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]\\.[0-9]{3}Z$"),
                new KeyValuePair<string, string>("PortableIntegerStringV1", "^(0|-?[1-9][0-9]*)$"),
            ],
            StringComparer.Ordinal);
#endif

    private static readonly ContractShape Identifier = Pattern("ServiceIdentifierV4", "portable identifier");
    private static readonly ContractShape Digest = Pattern("ServiceDigestV4", "lowercase SHA-256 digest");
    private static readonly ContractShape Duration = Pattern("PortableDurationV1", "duration");
    private static readonly ContractShape DecimalText = Pattern("PortableDecimalV1", "decimal");
    private static readonly ContractShape Instant = Pattern("PortableInstantV1", "instant");
    private static readonly ContractShape IntegerText = Pattern("PortableIntegerStringV1", "integer string");
    private static readonly ContractShape Text = new StringShape(null, false, false, null, null);
    private static readonly ContractShape NonEmptyText = new StringShape(null, true, false, null, null);
    private static readonly ContractShape FeatureName = new StringShape("ServiceFeatureNameV4", true, false, null, null);
    private static readonly ContractShape ActionName = new StringShape(null, true, true, null, null);
    private static readonly ContractShape Flag = new BooleanShape();
    private static readonly ContractShape Positive = new IntegerShape(1, int.MaxValue);
    private static readonly ContractShape NonNegative = new IntegerShape(0, int.MaxValue);
    private static readonly ContractShape SafeInteger = new IntegerShape(-MaximumSafeInteger, MaximumSafeInteger);

    private static readonly ContractShape Expression = new ReferenceShape("PortableExpressionV1", static () => ExpressionUnion!);
    private static readonly ContractShape SchemaShape = new ReferenceShape("ServiceSchemaShapeV4", static () => SchemaShapeUnion!);

    private static readonly ContractShape ExpressionInput = new EnumShape(
        "PortableInputV1",
        "state", "result", "failure", "cancellation", "supersession", "review", "payload", "child", "arms", "compensation", "receipt", "input", "occurrence", "now");

    private static readonly ContractShape ValueUnion = new UnionShape(
        "PortableValueV1",
        "type",
        Object("PortableNullValueV1", true, Required("type", Const("null"))),
        Object("PortableBooleanValueV1", true, Required("type", Const("boolean")), Required("value", Flag)),
        Object("PortableIntegerValueV1", true, Required("type", Const("integer")), Required("value", SafeInteger)),
        Object("PortableIntegerStringValueV1", true, Required("type", Const("integer-string")), Required("value", IntegerText)),
        Object("PortableDecimalValueV1", true, Required("type", Const("decimal")), Required("value", DecimalText)),
        Object("PortableStringValueV1", true, Required("type", Const("string")), Required("value", Text)),
        Object("PortableDurationValueV1", true, Required("type", Const("duration")), Required("value", Duration)),
        Object("PortableInstantValueV1", true, Required("type", Const("instant")), Required("value", Instant)));

    private static readonly ContractShape PathSegment = new StringShape("PortablePathSegmentV1", true, false, null, null);

    private static readonly ContractShape PathSegments = new ArrayShape(PathSegment, 0, false);

    private static readonly ContractShape ExpressionUnion = new UnionShape(
        "PortableExpressionV1",
        "kind",
        Object("PortableLiteralV1", true, Required("kind", Const("literal")), Required("value", ValueUnion)),
        Object("PortableFieldV1", true, Required("kind", Const("field")), Required("input", ExpressionInput), Required("path", PathSegments)),
        Object(
            "PortableMemberV1",
            true,
            Required("kind", Const("member")),
            Required("operand", Expression),
            Required("path", new ArrayShape(PathSegment, 1, false))),
        Object(
            "PortableUnaryV1",
            true,
            Required("kind", Const("unary")),
            Required("op", new EnumShape("PortableUnaryOperatorV1", "not", "length", "integer-to-string")),
            Required("operand", Expression)),
        Object(
            "PortableBinaryV1",
            true,
            Required("kind", Const("binary")),
            Required(
                "op",
                new EnumShape(
                    "PortableBinaryOperatorV1",
                    "equal", "not-equal", "less-than", "less-than-or-equal", "greater-than", "greater-than-or-equal", "add", "subtract", "index")),
            Required("left", Expression),
            Required("right", Expression)),
        Object("PortableAllV1", true, Required("kind", Const("all")), Required("operands", new ArrayShape(Expression, 1, false))),
        Object("PortableAnyV1", true, Required("kind", Const("any")), Required("operands", new ArrayShape(Expression, 1, false))),
        Object(
            "PortableIfV1",
            true,
            Required("kind", Const("if")),
            Required("condition", Expression),
            Required("then", Expression),
            Required("else", Expression)),
        Object("PortableObjectV1", true, Required("kind", Const("object")), Required("members", new MapShape("PortableObjectMembersV1", Expression))),
        Object("PortableArrayV1", true, Required("kind", Const("array")), Required("items", new ArrayShape(Expression, 0, false))),
        Object("PortableTextV1", true, Required("kind", Const("text")), Required("parts", new ArrayShape(Expression, 1, false))),
        Object(
            "PortableUpdateV1",
            true,
            Required("kind", Const("update")),
            Required("target", Expression),
            Required(
                "set",
                new ArrayShape(
                    Object("PortableAssignmentV1", true, Required("path", new ArrayShape(PathSegment, 1, false)), Required("value", Expression)),
                    1,
                    false))));

    private static readonly ContractShape SchemaShapeUnion = new UnionShape(
        "ServiceSchemaShapeV4",
        "type",
        Object(
            "ServiceObjectShapeV4",
            true,
            Required("type", Const("object")),
            Optional("nullable", Flag),
            Required("properties", new MapShape("ServiceSchemaPropertiesV4", SchemaShape)),
            Optional("required", new ArrayShape(Text, 0, false)),
            Required("closed", Flag)),
        Object(
            "ServiceArrayShapeV4",
            true,
            Required("type", Const("array")),
            Optional("nullable", Flag),
            Required("items", SchemaShape),
            Optional("minItems", NonNegative),
            Optional("maxItems", NonNegative)),
        Object(
            "ServiceStringShapeV4",
            true,
            Required("type", Const("string")),
            Optional("nullable", Flag),
            Optional("format", new EnumShape("ServiceStringFormatV4", "decimal", "integer", "duration", "instant")),
            Optional("values", new ArrayShape(Text, 0, false)),
            Optional("minLength", NonNegative),
            Optional("maxLength", NonNegative)),
        Object(
            "ServiceIntegerShapeV4",
            true,
            Required("type", Const("integer")),
            Optional("nullable", Flag),
            Optional("minimum", SafeInteger),
            Optional("maximum", SafeInteger)),
        Object("ServiceNumberShapeV4", true, Required("type", Const("number")), Optional("nullable", Flag)),
        Object("ServiceBooleanShapeV4", true, Required("type", Const("boolean")), Optional("nullable", Flag)));

    private static readonly ContractShape VersionedKeyShape =
        Object("ServiceVersionedKeyV4", true, Required("name", Identifier), Required("version", Positive));

    private static readonly ContractShape RetryShape =
        Object("ServiceRetryPolicyV4", true, Required("maxAttempts", new IntegerShape(1, 32)), Required("delay", Duration));

    private static readonly ContractShape ActionShape = Object(
        "ActionReferenceV1", false, Required("domainName", ActionName), Required("objectTypeName", ActionName), Required("actionName", ActionName));

    private static readonly ContractShape SchemaReferenceShape =
        Object("ServiceSchemaReferenceV4", true, Required("id", Identifier), Required("digest", Digest));

    private static readonly ContractShape SchemaAdapterShape = Object(
        SchemaAdapterRoot, true, Required("source", SchemaReferenceShape), Required("target", SchemaReferenceShape), Required("expression", Expression));

    private static readonly ContractShape RouteShape = Object(
        "WorkflowRouteV4",
        true,
        Required(
            "kind",
            new EnumShape(
                "WorkflowRouteKindV4",
                "Next", "Case", "Otherwise", "Iterate", "Exit", "Success", "Failure", "Cancelled", "Superseded", "ReviewRequired", "Approved",
                "Rejected", "Signaled", "TimedOut")),
        Required("label", NonEmptyText),
        Optional("target", Identifier),
        Optional("expression", Expression));

    private static readonly ContractShape CompensationShape = Object(
        "WorkflowCompensationV4",
        true,
        Required("key", Identifier),
        Optional("expression", Expression),
        Optional(
            "dispatch",
            Object(
                "WorkflowCompensationDispatchV4",
                true,
                Required("job", VersionedKeyShape),
                Optional("request", Expression),
                Optional("operation", Expression),
                Optional("deadline", Expression),
                Optional("onSuccess", Expression),
                Optional("retry", RetryShape))),
        Optional("inverseAction", ActionShape));

    private static readonly ContractShape StepUnion = new UnionShape(
        "WorkflowStepV4",
        "kind",
        Step("WorkflowLocalStepV4", "Step", true, true, Required("expression", Expression)),
        Step(
            "WorkflowDispatchStepV4",
            "Dispatch",
            true,
            true,
            Required(
                "dispatch",
                Object(
                    "WorkflowDispatchV4",
                    true,
                    Required("job", VersionedKeyShape),
                    Optional("request", Expression),
                    Optional("operation", Expression),
                    Optional("deadline", Expression)))),
        Step("WorkflowBranchStepV4", "Branch", true, true),
        Step("WorkflowForkStepV4", "Fork", true, true),
        Step("WorkflowJoinStepV4", "Join", true, true, Required("joinSources", new ArrayShape(Identifier, 0, false)), Optional("merge", Expression)),
        Step("WorkflowLoopStepV4", "Loop", true, true, Required("maxIterations", Positive)),
        Step("WorkflowApprovalStepV4", "Approval", true, true, Required("approvalGrant", Identifier)),
        Step(
            "WorkflowSubworkflowStepV4",
            "Subworkflow",
            true,
            true,
            Required(
                "subworkflow",
                new UnionShape(
                    "WorkflowChildCallV4",
                    "kind",
                    Object(
                        "WorkflowSingleChildV4",
                        true,
                        Required("kind", Const("Single")),
                        Required("workflow", VersionedKeyShape),
                        Required("input", Expression),
                        Required("completion", Expression)),
                    Object(
                        "WorkflowFirstChildV4",
                        true,
                        Required("kind", Const("FirstChild")),
                        Required("workflow", VersionedKeyShape),
                        Required("maxOutstanding", new IntegerShape(1, 128)),
                        Required("select", Expression),
                        Required("completion", Expression))))),
        Step(
            "WorkflowEndStepV4",
            "End",
            false,
            true,
            Optional(
                "emit",
                Object(
                    "WorkflowEmissionV4",
                    true,
                    Required("projection", Expression),
                    Required("messageSchema", Identifier),
                    Required("messageVersion", Positive)))),
        Step("WorkflowSleepStepV4", "Sleep", true, false, Optional("duration", Expression), Optional("until", Expression)),
        Step(
            "WorkflowSignalStepV4",
            "Signal",
            true,
            true,
            Required("signal", Object("WorkflowSignalDefinitionV4", true, Required("signalName", Identifier), Required("payloadSchema", Identifier)))));

    private static readonly ContractShape CadenceUnion = new UnionShape(
        "ServiceCadenceV4",
        "kind",
        Object("ServiceCronCadenceV4", true, Required("kind", Const("Cron")), Required("cron", NonEmptyText)),
        Object(
            "ServiceIntervalCadenceV4",
            true,
            Required("kind", Const("Interval")),
            Required("interval", Duration),
            Optional("jitter", Object("ServiceIntervalJitterV4", true, Required("fraction", DecimalText), Required("minimumSpacing", Duration)))),
        Object("ServiceOneShotCadenceV4", true, Required("kind", Const("OneShot")), Required("at", Instant)),
        Object(
            "ServiceCustomCadenceV4",
            true,
            Required("kind", Const("Custom")),
            Required(
                "registration",
                Object(
                    "ServiceRegisteredCadenceV4",
                    true,
                    Required("key", VersionedKeyShape),
                    Required("payloadJson", Text),
                    Required("minimumSpacing", Duration)))));

    private static readonly ContractShape DefinitionShape = Object(
        DefinitionRoot,
        true,
        Required("serviceKey", Identifier),
        Required("formatVersion", new NumberConstantShape(CanonicalGraphJson.PortableFormatVersion)),
        Optional("features", new ArrayShape(FeatureName, 0, true)),
        Required(
            "schemas",
            new ArrayShape(Object("ServiceSchemaV4", true, Required("id", Identifier), Required("digest", Digest), Required("shape", SchemaShape)), 0, false)),
        Required(
            "pools",
            new ArrayShape(
                Object(
                    "ServicePoolV4",
                    true,
                    Required("key", Identifier),
                    Required(
                        "ordering",
                        new EnumShape("ServicePoolOrderingV4", "TenantRotation", "FirstInFirstOut", "TenantRotationRelaxedPriority", "PoolWidePriority")),
                    Required("capacity", Positive),
                    Required("perTenantConcurrency", Positive),
                    Required("minimumCapacity", NonNegative),
                    Required("maximumCapacity", Positive),
                    Optional(
                        "routing",
                        Object(
                            "ServicePoolRoutingV4",
                            true,
                            Required("inputSchema", Identifier),
                            Optional("tenant", Expression),
                            Optional("fairnessKey", Expression)))),
                0,
                false)),
        Required(
            "jobs",
            new ArrayShape(
                Object(
                    "ServiceJobV4",
                    true,
                    Required("key", VersionedKeyShape),
                    Required("pool", Identifier),
                    Required("inputSchema", Identifier),
                    Required("resultSchema", Identifier),
                    Required("recovery", new EnumShape("ServiceJobRecoveryV4", "Reconcile", "Idempotent")),
                    Optional("dependency", Identifier),
                    Optional("receiptRetention", Duration),
                    Optional("handler", Identifier),
                    Optional(
                        "batch",
                        Object(
                            "ServiceBatchPolicyV4",
                            true,
                            Required("keySelector", Identifier),
                            Required("maxItems", new IntegerShape(1, 10000)),
                            Required("maxAge", Duration),
                            Optional("flushBeforeDeadline", Duration),
                            Required("maxBytes", Positive),
                            Required("maxAttempts", new IntegerShape(1, 1000)))),
                    Optional("operationDependencies", new ArrayShape(Identifier, 0, false)),
                    Optional("standaloneRetry", RetryShape)),
                0,
                false)),
        Required(
            "workflows",
            new ArrayShape(
                Object(
                    "ServiceWorkflowV4",
                    true,
                    Required("key", VersionedKeyShape),
                    Required("stateSchema", Identifier),
                    Required("entry", Identifier),
                    Required("steps", new ArrayShape(StepUnion, 0, false)),
                    Optional(
                        "migrations",
                        new ArrayShape(
                            Object(
                                "WorkflowMigrationV4",
                                true,
                                Required(
                                    "source",
                                    Object("WorkflowMigrationSourceV4", true, Required("graphDigest", Digest), Required("workflow", VersionedKeyShape))),
                                Required("target", Identifier),
                                Required("state", Expression)),
                            0,
                            false))),
                0,
                false)),
        Required(
            "schedules",
            new ArrayShape(
                Object(
                    "ServiceScheduleV4",
                    true,
                    Required("key", Identifier),
                    Required("generation", new IntegerShape(0, MaximumSafeInteger)),
                    Required("target", new EnumShape("ServiceScheduleTargetV4", "Job", "Workflow")),
                    Required("job", VersionedKeyShape),
                    Required("cadence", CadenceUnion),
                    Required("timeZone", NonEmptyText),
                    Required("missed", new EnumShape("ServiceMissedOccurrencePolicyV4", "Skip", "Coalesce", "Replay")),
                    Optional("replayLimit", Positive),
                    Optional("input", Expression)),
                0,
                false)),
        Required("requiredCapabilities", new ArrayShape(Identifier, 0, false)),
        Required(
            "roleContracts",
            new ArrayShape(
                Object(
                    "ServiceRoleContractV4",
                    true,
                    Required("role", new EnumShape("ServiceRoleV4", "Coordinator", "Dispatcher", "Worker")),
                    Required("schemaVersion", Positive),
                    Required("requiredCapabilities", new ArrayShape(Identifier, 0, false))),
                0,
                false)),
        Required(
            "imports",
            new ArrayShape(Object("ServiceModuleReferenceV4", true, Required("key", VersionedKeyShape), Required("digest", Digest)), 0, false)));

    /// <summary>
    /// Gets the disposition in format 4 of each member and enum value of the format 1 service model. A member is kept,
    /// replaced by an expression, or excluded by name. A test finds the members by reflection and fails on a member
    /// that has no entry here, and on an entry that names no member.
    /// </summary>
    internal static ImmutableDictionary<string, string> MemberDispositions { get; } = Dispositions();

    /// <summary>Gets the shapes of the named models and scalars of the contract, by their JSON Schema names.</summary>
    /// <returns>Each named shape that the reader checks, with the text that describes it.</returns>
    /// <remarks>A test compares each description with the JSON Schema, so the reader cannot drift from the contract.</remarks>
    internal static ImmutableDictionary<string, string> DescribeContract()
    {
        var named = new Dictionary<string, ContractShape>(StringComparer.Ordinal);
        DefinitionShape.Collect(named);
        SchemaAdapterShape.Collect(named);
        var builder = ImmutableDictionary.CreateBuilder<string, string>(StringComparer.Ordinal);
        foreach (var entry in named)
        {
            builder[entry.Key] = entry.Value.DescribeDefinition();
        }

        return builder.ToImmutable();
    }

#if !BIFROST_ANALYZER
    private static readonly ConditionalWeakTable<WorkflowMigration, string> MigrationSourceShapes = [];

    internal static bool TryGetMigrationSourceShape(WorkflowMigration migration, out string? shapeJson) =>
        MigrationSourceShapes.TryGetValue(migration, out shapeJson);

    internal static bool TryExtractWorkflowStateShape(string? sourceProgramJson, VersionedKey sourceWorkflow, out string? shapeJson)
    {
        shapeJson = null;
        if (string.IsNullOrEmpty(sourceProgramJson))
        {
            return false;
        }

        using var document = JsonDocument.Parse(sourceProgramJson, DocumentOptions);
        var root = document.RootElement;
        if (!root.TryGetProperty("workflows", out var workflows) || workflows.ValueKind != JsonValueKind.Array
            || !root.TryGetProperty("schemas", out var schemas) || schemas.ValueKind != JsonValueKind.Array)
        {
            return false;
        }

        string? stateSchemaId = null;
        foreach (var candidate in workflows.EnumerateArray())
        {
            if (!candidate.TryGetProperty("key", out var key)
                || !key.TryGetProperty("name", out var name) || name.GetString() != sourceWorkflow.Name
                || !key.TryGetProperty("version", out var version) || !version.TryGetInt32(out var versionValue) || versionValue != sourceWorkflow.Version
                || !candidate.TryGetProperty("stateSchema", out var stateSchema))
            {
                continue;
            }

            stateSchemaId = stateSchema.GetString();
            break;
        }

        if (stateSchemaId is null)
        {
            return false;
        }

        foreach (var schema in schemas.EnumerateArray())
        {
            if (!schema.TryGetProperty("id", out var id) || id.GetString() != stateSchemaId
                || !schema.TryGetProperty("shape", out var shape))
            {
                continue;
            }

            shapeJson = shape.GetRawText();
            return true;
        }

        return false;
    }
#endif

    /// <summary>Reads a service document.</summary>
    /// <param name="canonical">The RFC 8785 canonical text of the document.</param>
    /// <param name="diagnostic">The first fault of the document, when the result is null.</param>
    /// <returns>The service model, or null when the document is not a valid format 4 service.</returns>
    internal static ServiceDefinition? Read(string canonical, out CompilerDiagnostic? diagnostic) => Read(canonical, null, out diagnostic);

    /// <summary>Reads a service document and checks the type of each function position.</summary>
    /// <param name="canonical">The RFC 8785 canonical text of the document.</param>
    /// <param name="programs">
    /// Gives the canonical text of a program by its digest, so that the type of a run migration can be checked against
    /// its source. Null when the caller has no store of programs: the host that migrates a run checks the migration then.
    /// </param>
    /// <param name="diagnostic">The first fault of the document, when the result is null.</param>
    /// <returns>The service model, or null when the document is not a valid format 4 service.</returns>
    internal static ServiceDefinition? Read(string canonical, Func<string, string?>? programs, out CompilerDiagnostic? diagnostic)
    {
        using var document = JsonDocument.Parse(canonical, DocumentOptions);
        return ReadDocument(document.RootElement, canonical, programs, out diagnostic);
    }

    internal static ServiceDefinition? Read(ReadOnlyMemory<byte> canonicalUtf8, string canonical, Func<string, string?>? programs, out CompilerDiagnostic? diagnostic)
    {
        using var document = JsonDocument.Parse(canonicalUtf8, DocumentOptions);
        return ReadDocument(document.RootElement, canonical, programs, out diagnostic);
    }

    private static ServiceDefinition? ReadDocument(JsonElement root, string canonical, Func<string, string?>? programs, out CompilerDiagnostic? diagnostic)
    {
        diagnostic = DefinitionShape.Check(root, string.Empty) ?? CheckFeatures(root) ?? CheckRoutes(root)
            ?? PortableTypeChecker.CheckProgram(root, programs);
        if (diagnostic is not null)
        {
            return null;
        }

        var builder = new ModelBuilder(root);
        var definition = builder.Build(canonical);
        diagnostic = builder.Fault;
#if !BIFROST_ANALYZER
        if (diagnostic is null && programs is not null)
        {
            CacheMigrationSourceShapes(definition, programs);
        }
#endif
        return diagnostic is null ? definition : null;
    }

#if !BIFROST_ANALYZER
    private static void CacheMigrationSourceShapes(ServiceDefinition definition, Func<string, string?> programs)
    {
        foreach (var workflow in definition.Workflows)
        {
            if (workflow.Migrations.IsDefaultOrEmpty)
            {
                continue;
            }

            CacheWorkflowMigrationShapes(workflow.Migrations, programs);
        }
    }

    private static void CacheWorkflowMigrationShapes(ImmutableArray<WorkflowMigration> migrations, Func<string, string?> programs)
    {
        foreach (var migration in migrations)
        {
            if (TryExtractWorkflowStateShape(programs(migration.SourceGraphDigest), migration.SourceWorkflow, out var shapeJson)
                && shapeJson is not null)
            {
                MigrationSourceShapes.AddOrUpdate(migration, shapeJson);
            }
        }
    }
#endif

    /// <summary>Checks a schema adapter document against its closed contract.</summary>
    /// <param name="canonical">The RFC 8785 canonical text of the document.</param>
    /// <returns>The first fault of the document, or null when the document is valid.</returns>
    internal static CompilerDiagnostic? CheckSchemaAdapter(string canonical) => CheckSchemaAdapter(canonical, null);

    /// <summary>Checks a schema adapter document against its closed contract and checks the type of its expression.</summary>
    /// <param name="canonical">The RFC 8785 canonical text of the document.</param>
    /// <param name="shapes">
    /// Gives the shape of a pinned schema by its digest. Null when the caller has no store of schemas: the host that
    /// adapts a payload checks the expression then.
    /// </param>
    /// <returns>The first fault of the document, or null when the document is valid.</returns>
    internal static CompilerDiagnostic? CheckSchemaAdapter(string canonical, Func<string, string?>? shapes)
    {
        using var document = JsonDocument.Parse(canonical, DocumentOptions);
        return SchemaAdapterShape.Check(document.RootElement, string.Empty) ?? PortableTypeChecker.CheckAdapter(document.RootElement, shapes);
    }

    /// <summary>Gives the identifier of an expression position from its JSON pointer.</summary>
    /// <param name="pointer">The JSON pointer of the position. Its segments are indexes and member names of the contract.</param>
    /// <returns>A portable identifier, for example <c>portable.workflows.1.steps.0.expression</c>.</returns>
    internal static string ExpressionId(string pointer) => ExpressionIdPrefix + pointer.Replace('/', '.');

    /// <summary>Converts a duration string of the contract into a time span.</summary>
    /// <param name="text">A string in the form of <c>PortableDurationV1</c>.</param>
    /// <returns>The time span. The form has at most three fraction digits, so the value is exact.</returns>
    internal static TimeSpan ParseDuration(string text)
    {
        var body = text.Substring(2, text.Length - 3);
        var point = body.IndexOf('.');
        var seconds = long.Parse(point < 0 ? body : body.Substring(0, point), NumberStyles.None, CultureInfo.InvariantCulture);
        var milliseconds = point < 0 ? 0 : int.Parse(body.Substring(point + 1).PadRight(3, '0'), NumberStyles.None, CultureInfo.InvariantCulture);
        return TimeSpan.FromTicks((seconds * TimeSpan.TicksPerSecond) + (milliseconds * TimeSpan.TicksPerMillisecond));
    }

    /// <summary>Converts an instant string of the contract into a UTC instant.</summary>
    /// <param name="text">A string in the form of <c>PortableInstantV1</c>.</param>
    /// <returns>The instant.</returns>
    internal static DateTimeOffset ParseInstant(string text) => DateTimeOffset.ParseExact(
        text, "yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);

    private static ContractShape Pattern(string name, string what) =>
        new StringShape(name, false, false, new Regex(Anchored(PatternSource[name]), RegexOptions.CultureInvariant), what);

    /// <summary>Converts an ECMAScript pattern with the anchors <c>^</c> and <c>$</c> into a .NET pattern with the same matches.</summary>
    /// <remarks>In .NET, <c>$</c> also matches before a final line feed, so the end anchor becomes <c>\z</c>.</remarks>
    private static string Anchored(string pattern) => @"\A" + pattern.Substring(1, pattern.Length - 2) + @"\z";

    private static ObjectShape Object(string name, bool closed, params ShapeMember[] members) => new(name, closed, members);

    private static ShapeMember Required(string name, ContractShape shape) => new(name, true, shape);

    private static ShapeMember Optional(string name, ContractShape shape) => new(name, false, shape);

    private static ContractShape Const(string value) => new ConstantShape(value);

    /// <summary>Creates the closed model of one step kind, with the members that each step kind has.</summary>
    private static ObjectShape Step(string name, string kind, bool routes, bool timeout, params ShapeMember[] members)
    {
        var all = new List<ShapeMember> { Required("kind", Const(kind)), Required("key", Identifier) };
        if (routes)
        {
            all.Add(Required("routes", new ArrayShape(RouteShape, 0, false)));
        }

        all.AddRange(members);
        all.Add(Optional("retry", RetryShape));
        if (timeout)
        {
            all.Add(Optional("timeout", Duration));
        }

        all.Add(Optional("compensation", CompensationShape));
        all.Add(Optional("action", ActionShape));
        all.Add(Optional("context", Identifier));
        all.Add(Optional("diagnostic", Identifier));
        return new ObjectShape(name, true, [.. all]);
    }

    /// <summary>Refuses each feature, because this host supports none. The header probe reports a valid list first.</summary>
    private static CompilerDiagnostic? CheckFeatures(JsonElement root)
    {
        if (!root.TryGetProperty("features", out var features) || features.GetArrayLength() == 0)
        {
            return null;
        }

        return Fault("BF102", "/features/0", $"Unsupported service graph feature '{GraphValidator.DisplayId(features[0].GetString())}'.");
    }

    /// <summary>
    /// Refuses an expression on a route that evaluates nothing, and a case or an iteration route without its guard.
    /// The kind of a route decides whether it has an expression.
    /// </summary>
    private static CompilerDiagnostic? CheckRoutes(JsonElement root)
    {
        var workflows = root.GetProperty("workflows");
        for (var w = 0; w < workflows.GetArrayLength(); w++)
        {
            var steps = workflows[w].GetProperty("steps");
            for (var s = 0; s < steps.GetArrayLength(); s++)
            {
                if (CheckStep(steps[s], w, s) is { } fault)
                {
                    return fault;
                }
            }
        }

        return null;
    }

    private static CompilerDiagnostic? CheckStep(JsonElement step, int workflowIndex, int stepIndex)
    {
        if (step.GetProperty("kind").GetString() == "Sleep"
            && !step.TryGetProperty("duration", out _)
            && !step.TryGetProperty("until", out _))
        {
            return Fault("BF001", $"/workflows/{Index(workflowIndex)}/steps/{Index(stepIndex)}", "A sleep step requires duration or until.");
        }

        if (!step.TryGetProperty("routes", out var routes))
        {
            return null;
        }

        return CheckStepRoutes(routes, workflowIndex, stepIndex);
    }

    private static CompilerDiagnostic? CheckStepRoutes(JsonElement routes, int workflowIndex, int stepIndex)
    {
        for (var r = 0; r < routes.GetArrayLength(); r++)
        {
            var pointer = $"/workflows/{Index(workflowIndex)}/steps/{Index(stepIndex)}/routes/{Index(r)}";
            var kind = routes[r].GetProperty("kind").GetString();
            var hasExpression = routes[r].TryGetProperty("expression", out _);
            if (hasExpression && kind is "Next" or "Otherwise" or "Exit" or "Approved" or "Rejected")
            {
                return Fault("BF108", pointer + "/expression", "This route kind evaluates no expression.");
            }

            if (!hasExpression && kind is "Case" or "Iterate")
            {
                return Fault("BF108", pointer, "A case or an iteration route requires its guard expression.");
            }
        }

        return null;
    }

    private static string Index(int value) => value.ToString(CultureInfo.InvariantCulture);

    private static CompilerDiagnostic Fault(string code, string pointer, string message) =>
        new(code, pointer, message) { Source = new(null, null, null, pointer) };

    /// <summary>Gives a member name as a JSON pointer segment. A name that is not printable ASCII is not copied.</summary>
    private static string Segment(string name)
    {
        foreach (var character in name)
        {
            if (character is < ' ' or > '~')
            {
                return "<invalid>";
            }
        }

        return name.Replace("~", "~0").Replace("/", "~1");
    }

    /// <summary>Tells whether a string has a character that is not white space in the ECMAScript sense of <c>\s</c>.</summary>
    /// <remarks>ECMAScript white space differs from .NET white space at U+0085 and U+FEFF.</remarks>
    private static bool HasNonWhiteSpace(string value)
    {
        foreach (var character in value)
        {
            if (character != '﻿' && (character == '\u0085' || !char.IsWhiteSpace(character)))
            {
                return true;
            }
        }

        return false;
    }

    private static ImmutableDictionary<string, string> Dispositions()
    {
        const string Kept = "kept";
        const string Expression = "replaced by an expression";
        var entries = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["ServiceDefinition.ServiceKey"] = Kept,
            ["ServiceDefinition.FormatVersion"] = "kept: the integer 4",
            ["ServiceDefinition.Pools"] = Kept,
            ["ServiceDefinition.Jobs"] = Kept,
            ["ServiceDefinition.Workflows"] = Kept,
            ["ServiceDefinition.Schedules"] = Kept,
            ["ServiceDefinition.RequiredCapabilities"] = Kept,
            ["ServiceDefinition.RoleContracts"] = Kept,
            ["ServiceDefinition.Imports"] = Kept,
            ["ServiceDefinition.NormalizationVersion"] = "excluded: format 4 hashes the submitted bytes, so it has no normalization",
            ["ServiceDefinition.Features"] = "kept: the features of the header",
            ["ServiceDefinition.Schemas"] = "kept: the pinned schemas",
            ["ModuleReference.Key"] = Kept,
            ["ModuleReference.Digest"] = "kept: computed with the rule of the format of the module",
            ["RoleContractDefinition.Role"] = Kept,
            ["RoleContractDefinition.SchemaVersion"] = Kept,
            ["RoleContractDefinition.RequiredCapabilities"] = Kept,
            ["ServiceRole.Coordinator"] = Kept,
            ["ServiceRole.Dispatcher"] = Kept,
            ["ServiceRole.Worker"] = Kept,
            ["VersionedKey.Name"] = Kept,
            ["VersionedKey.Version"] = Kept,
            ["PoolDefinition.Key"] = Kept,
            ["PoolDefinition.Ordering"] = Kept,
            ["PoolDefinition.Capacity"] = Kept,
            ["PoolDefinition.PerTenantConcurrency"] = Kept,
            ["PoolDefinition.MinimumCapacity"] = Kept,
            ["PoolDefinition.MaximumCapacity"] = Kept,
            ["PoolDefinition.Tenant"] = Expression + ": routing.tenant, which reads routing.inputSchema",
            ["PoolDefinition.FairnessKey"] = Expression + ": routing.fairnessKey, which reads routing.inputSchema",
            ["PoolOrdering.TenantRotation"] = Kept,
            ["PoolOrdering.FirstInFirstOut"] = Kept,
            ["PoolOrdering.TenantRotationRelaxedPriority"] = Kept,
            ["PoolOrdering.PoolWidePriority"] = Kept,
            ["BatchPolicy.KeySelector"] = "kept: a host identifier, the one function that is not an expression position",
            ["BatchPolicy.MaxItems"] = Kept,
            ["BatchPolicy.MaxAge"] = Kept,
            ["BatchPolicy.FlushBeforeDeadline"] = Kept,
            ["BatchPolicy.MaxBytes"] = Kept,
            ["BatchPolicy.MaxAttempts"] = Kept,
            ["JobDefinition.Key"] = Kept,
            ["JobDefinition.Pool"] = Kept,
            ["JobDefinition.InputSchema"] = Kept,
            ["JobDefinition.ResultSchema"] = Kept,
            ["JobDefinition.Recovery"] = Kept,
            ["JobDefinition.Dependency"] = Kept,
            ["JobDefinition.ReceiptRetention"] = Kept,
            ["JobDefinition.Handler"] = "kept: the identifier only. Its schemas are the input and result schemas of the job",
            ["JobDefinition.Batch"] = Kept,
            ["JobDefinition.OperationDependencies"] = Kept,
            ["JobDefinition.StandaloneRetry"] = Kept,
            ["JobRecovery.Reconcile"] = Kept,
            ["JobRecovery.Idempotent"] = Kept,
            ["BindingReference.Id"] = "excluded: an expression position has no host function, so the reader derives the identifier from its JSON pointer",
            ["BindingReference.InputSchemas"] = "excluded: the position gives the inputs",
            ["BindingReference.OutputSchema"] = "excluded: the position gives the result",
            ["BindingReference.Expression"] = "kept: the expression of the position",
            ["WorkflowDefinition.Key"] = Kept,
            ["WorkflowDefinition.StateSchema"] = Kept,
            ["WorkflowDefinition.Entry"] = "kept: required, because the host does not guess it",
            ["WorkflowDefinition.Nodes"] = "kept: steps, one closed arm for each node kind",
            ["WorkflowDefinition.Migrations"] = "kept: the run migrations",
            ["WorkflowMigration.SourceGraphDigest"] = Kept,
            ["WorkflowMigration.SourceWorkflow"] = Kept,
            ["WorkflowMigration.Target"] = Kept,
            ["WorkflowMigration.State"] = Expression + ": the run migration position",
            ["NodeDefinition.Key"] = Kept,
            ["NodeDefinition.Kind"] = "kept: the kind of the step arm",
            ["NodeDefinition.Edges"] = "kept: routes",
            ["NodeDefinition.Function"] = Expression + ": the step expression, the join merge or the sleep duration",
            ["NodeDefinition.Dispatch"] = Kept,
            ["NodeDefinition.Subworkflow"] = "kept: a single-child call or a first-child call",
            ["NodeDefinition.JoinSources"] = Kept,
            ["NodeDefinition.MaxIterations"] = Kept,
            ["NodeDefinition.ApprovalGrant"] = Kept,
            ["NodeDefinition.Retry"] = Kept,
            ["NodeDefinition.Timeout"] = "kept: a fixed sleep is a duration literal of the sleep expression",
            ["NodeDefinition.Compensation"] = Kept,
            ["NodeDefinition.Context"] = Kept,
            ["NodeDefinition.Diagnostic"] = Kept,
            ["NodeDefinition.Emit"] = Kept,
            ["NodeDefinition.Action"] = Kept,
            ["NodeDefinition.Signal"] = Kept,
            ["NodeKind.Step"] = Kept,
            ["NodeKind.Dispatch"] = Kept,
            ["NodeKind.Branch"] = Kept,
            ["NodeKind.Fork"] = Kept,
            ["NodeKind.Join"] = Kept,
            ["NodeKind.Loop"] = Kept,
            ["NodeKind.Approval"] = Kept,
            ["NodeKind.Subworkflow"] = Kept,
            ["NodeKind.End"] = Kept,
            ["NodeKind.Sleep"] = Kept,
            ["NodeKind.Signal"] = Kept,
            ["SignalDefinition.SignalName"] = Kept,
            ["SignalDefinition.PayloadSchema"] = Kept,
            ["EdgeDefinition.Kind"] = Kept,
            ["EdgeDefinition.Label"] = Kept,
            ["EdgeDefinition.Target"] = Kept,
            ["EdgeDefinition.Function"] = Expression + ": the guard of a case or an iteration, or the reducer of an outcome",
            ["EdgeKind.Next"] = Kept,
            ["EdgeKind.Case"] = Kept,
            ["EdgeKind.Otherwise"] = Kept,
            ["EdgeKind.Iterate"] = Kept,
            ["EdgeKind.Exit"] = Kept,
            ["EdgeKind.Success"] = Kept,
            ["EdgeKind.Failure"] = Kept,
            ["EdgeKind.Cancelled"] = Kept,
            ["EdgeKind.Superseded"] = Kept,
            ["EdgeKind.ReviewRequired"] = Kept,
            ["EdgeKind.Approved"] = Kept,
            ["EdgeKind.Rejected"] = Kept,
            ["EdgeKind.Signaled"] = Kept,
            ["EdgeKind.TimedOut"] = Kept,
            ["DispatchDefinition.Job"] = Kept,
            ["DispatchDefinition.Request"] = Expression,
            ["DispatchDefinition.Operation"] = Expression,
            ["DispatchDefinition.Deadline"] = Expression,
            ["SubworkflowDefinition.Workflow"] = Kept,
            ["SubworkflowDefinition.Input"] = Expression + ": the child input, or the first-child selection",
            ["SubworkflowDefinition.Completion"] = Expression,
            ["SubworkflowDefinition.MaxOutstanding"] = "kept: the first-child call",
            ["RetryPolicy.MaxAttempts"] = Kept,
            ["RetryPolicy.Delay"] = Kept,
            ["CompensationDefinition.Key"] = Kept,
            ["CompensationDefinition.Function"] = Expression,
            ["CompensationDefinition.Dispatch"] = Kept,
            ["CompensationDefinition.InverseAction"] = Kept,
            ["CompensationDispatchDefinition.Job"] = Kept,
            ["CompensationDispatchDefinition.Request"] = Expression,
            ["CompensationDispatchDefinition.Operation"] = Expression,
            ["CompensationDispatchDefinition.Deadline"] = Expression,
            ["CompensationDispatchDefinition.OnSuccess"] = Expression,
            ["CompensationDispatchDefinition.Retry"] = Kept,
            ["WorkflowActionReference.DomainName"] = Kept,
            ["WorkflowActionReference.ObjectTypeName"] = Kept,
            ["WorkflowActionReference.ActionName"] = Kept,
            ["TerminalEmission.Projection"] = Expression + ": the projection, with the message schema as its result",
            ["TerminalEmission.MessageVersion"] = Kept,
            ["ScheduleDefinition.Key"] = Kept,
            ["ScheduleDefinition.Generation"] = Kept,
            ["ScheduleDefinition.Job"] = Kept,
            ["ScheduleDefinition.Cadence"] = "kept: one cadence arm for each cadence kind",
            ["ScheduleDefinition.TimeZone"] = "kept: required, because the host does not guess it",
            ["ScheduleDefinition.Missed"] = Kept,
            ["ScheduleDefinition.ReplayLimit"] = Kept,
            ["ScheduleDefinition.Input"] = Expression,
            ["ScheduleDefinition.Target"] = "kept: required",
            ["ScheduleTargetKind.Job"] = Kept,
            ["ScheduleTargetKind.Workflow"] = Kept,
            ["CadenceDefinition.Kind"] = "kept: the kind of the cadence arm",
            ["CadenceDefinition.Cron"] = Kept,
            ["CadenceDefinition.Interval"] = Kept,
            ["CadenceDefinition.At"] = Kept,
            ["CadenceDefinition.Jitter"] = Kept,
            ["CadenceDefinition.Registration"] = Kept,
            ["CadenceKind.Cron"] = Kept,
            ["CadenceKind.Interval"] = Kept,
            ["CadenceKind.OneShot"] = Kept,
            ["CadenceKind.Custom"] = Kept,
            ["IntervalJitter.Fraction"] = "kept: an exact decimal string",
            ["IntervalJitter.MinimumSpacing"] = Kept,
            ["RegisteredCadence.Key"] = Kept,
            ["RegisteredCadence.PayloadJson"] = Kept,
            ["RegisteredCadence.MinimumSpacing"] = Kept,
            ["MissedOccurrencePolicy.Skip"] = Kept,
            ["MissedOccurrencePolicy.Coalesce"] = Kept,
            ["MissedOccurrencePolicy.Replay"] = Kept,
            ["SchemaDefinition.Id"] = Kept,
            ["SchemaDefinition.Digest"] = Kept,
            ["SchemaDefinition.Shape"] = Kept,
        };
        return entries.ToImmutableDictionary(StringComparer.Ordinal);
    }

    /// <summary>One member of a closed or open model: its name, whether it is required, and its shape.</summary>
    private sealed class ShapeMember(string name, bool required, ContractShape shape)
    {
        internal string Name { get; } = name;

        internal bool IsRequired { get; } = required;

        internal ContractShape Shape { get; } = shape;
    }

    /// <summary>The shape of one value of the contract. A check gives the first fault in document order.</summary>
    private abstract class ContractShape
    {
        /// <summary>Gets the JSON Schema name of a named shape, or null for an inline shape.</summary>
        internal virtual string? Name => null;

        internal abstract CompilerDiagnostic? Check(JsonElement value, string pointer);

        /// <summary>Describes the shape where a member or an item uses it, in the form that the contract test builds from the JSON Schema.</summary>
        internal virtual string Describe() => this.Name is { } name ? "ref:" + name : this.DescribeDefinition();

        /// <summary>Describes the definition of the shape itself.</summary>
        internal abstract string DescribeDefinition();

        /// <summary>Adds this shape and each named shape that it uses to the map, by name.</summary>
        internal virtual void Collect(Dictionary<string, ContractShape> named)
        {
            if (this.Name is { } name)
            {
                named[name] = this;
            }
        }
    }

    private sealed class ReferenceShape(string name, Func<ContractShape> target) : ContractShape
    {
        internal override string? Name => name;

        internal override CompilerDiagnostic? Check(JsonElement value, string pointer) => target().Check(value, pointer);

        internal override string DescribeDefinition() => target().DescribeDefinition();

        internal override void Collect(Dictionary<string, ContractShape> named)
        {
            if (!named.ContainsKey(name))
            {
                target().Collect(named);
            }
        }
    }

    private sealed class ObjectShape(string name, bool closed, ShapeMember[] members) : ContractShape
    {
        internal override string? Name => name;

        internal ShapeMember? FindMember(string memberName)
        {
            foreach (var candidate in members)
            {
                if (StringComparer.Ordinal.Equals(candidate.Name, memberName))
                {
                    return candidate;
                }
            }

            return null;
        }

        internal override CompilerDiagnostic? Check(JsonElement value, string pointer)
        {
            if (value.ValueKind != JsonValueKind.Object)
            {
                return Fault("BF001", pointer, $"A JSON object is required for {name}.");
            }

            foreach (var property in value.EnumerateObject())
            {
                var member = this.FindMember(property.Name);
                if (member is null)
                {
                    if (closed)
                    {
                        return Fault("BF001", pointer, $"The object has a member that {name} does not declare.");
                    }

                    continue;
                }

                if (member.Shape.Check(property.Value, pointer + "/" + member.Name) is { } fault)
                {
                    return fault;
                }
            }

            foreach (var member in members)
            {
                if (member.IsRequired && !value.TryGetProperty(member.Name, out _))
                {
                    return Fault("BF001", pointer + "/" + member.Name, $"The member '{member.Name}' of {name} is required.");
                }
            }

            return null;
        }

        internal override string DescribeDefinition()
        {
            var text = new StringBuilder("object");
            text.Append(closed ? " closed" : " open");
            foreach (var member in members.OrderBy(member => member.Name, StringComparer.Ordinal))
            {
                text.Append(' ').Append(member.Name).Append(member.IsRequired ? "!" : "?").Append('=').Append(member.Shape.Describe());
            }

            return text.ToString();
        }

        internal override void Collect(Dictionary<string, ContractShape> named)
        {
            if (named.ContainsKey(name))
            {
                return;
            }

            named[name] = this;
            foreach (var member in members)
            {
                member.Shape.Collect(named);
            }
        }
    }

    private sealed class UnionShape(string name, string discriminator, params ObjectShape[] arms) : ContractShape
    {
        internal override string? Name => name;

        internal override CompilerDiagnostic? Check(JsonElement value, string pointer)
        {
            if (value.ValueKind != JsonValueKind.Object)
            {
                return Fault("BF001", pointer, $"A JSON object is required for {name}.");
            }

            if (!value.TryGetProperty(discriminator, out var tag) || tag.ValueKind != JsonValueKind.String)
            {
                return Fault("BF001", pointer + "/" + discriminator, $"The member '{discriminator}' of {name} is required.");
            }

            var text = tag.GetString();
            foreach (var arm in arms)
            {
                var constant = (ConstantShape)arm.FindMember(discriminator)!.Shape;
                if (StringComparer.Ordinal.Equals(constant.Value, text))
                {
                    return arm.Check(value, pointer);
                }
            }

            return Fault("BF001", pointer + "/" + discriminator, $"The member '{discriminator}' does not name an arm of {name}.");
        }

        internal override string DescribeDefinition() =>
            "anyOf " + string.Join(" ", arms.Select(arm => "ref:" + arm.Name).OrderBy(text => text, StringComparer.Ordinal));

        internal override void Collect(Dictionary<string, ContractShape> named)
        {
            if (named.ContainsKey(name))
            {
                return;
            }

            named[name] = this;
            foreach (var arm in arms)
            {
                arm.Collect(named);
            }
        }
    }

    private sealed class ArrayShape(ContractShape item, int minimum, bool unique) : ContractShape
    {
        internal override CompilerDiagnostic? Check(JsonElement value, string pointer)
        {
            if (value.ValueKind != JsonValueKind.Array)
            {
                return Fault("BF001", pointer, "A JSON array is required.");
            }

            var length = value.GetArrayLength();
            for (var index = 0; index < length; index++)
            {
                if (item.Check(value[index], pointer + "/" + Index(index)) is { } fault)
                {
                    return fault;
                }
            }

            if (length < minimum)
            {
                return Fault("BF103", pointer, $"The array requires at least {Index(minimum)} items.");
            }

            if (!unique)
            {
                return null;
            }

            var seen = new HashSet<string>(StringComparer.Ordinal);
            for (var index = 0; index < length; index++)
            {
                if (!seen.Add(value[index].GetRawText()))
                {
                    return Fault("BF101", pointer + "/" + Index(index), "The value occurs more than once in a list of unique values.");
                }
            }

            return null;
        }

        internal override string DescribeDefinition() =>
            "array<" + item.Describe() + ">" + (minimum > 0 ? " min" + Index(minimum) : string.Empty) + (unique ? " unique" : string.Empty);

        internal override void Collect(Dictionary<string, ContractShape> named) => item.Collect(named);
    }

    private sealed class MapShape(string name, ContractShape value) : ContractShape
    {
        internal override string? Name => name;

        internal override CompilerDiagnostic? Check(JsonElement element, string pointer)
        {
            if (element.ValueKind != JsonValueKind.Object)
            {
                return Fault("BF001", pointer, $"A JSON object is required for {name}.");
            }

            foreach (var property in element.EnumerateObject())
            {
                if (value.Check(property.Value, pointer + "/" + Segment(property.Name)) is { } fault)
                {
                    return fault;
                }
            }

            return null;
        }

        internal override string DescribeDefinition() => "map<" + value.Describe() + ">";

        internal override void Collect(Dictionary<string, ContractShape> named)
        {
            if (named.ContainsKey(name))
            {
                return;
            }

            named[name] = this;
            value.Collect(named);
        }
    }

    private sealed class StringShape(string? name, bool nonEmpty, bool nonWhiteSpace, Regex? pattern, string? what) : ContractShape
    {
        internal override string? Name => name;

        internal override CompilerDiagnostic? Check(JsonElement value, string pointer)
        {
            if (value.ValueKind != JsonValueKind.String)
            {
                return Fault("BF001", pointer, "A JSON string is required.");
            }

            var text = value.GetString()!;
            if (nonEmpty && text.Length == 0)
            {
                return Fault("BF103", pointer, "The string must not be empty.");
            }

            if (nonWhiteSpace && !HasNonWhiteSpace(text))
            {
                return Fault("BF103", pointer, "The string requires a character that is not white space.");
            }

            return pattern is not null && !pattern.IsMatch(text) ? Fault("BF103", pointer, $"The string is not a valid {what}.") : null;
        }

        internal override string DescribeDefinition() =>
            "string" + (nonEmpty ? " min1" : string.Empty) + (nonWhiteSpace ? @" pattern:\S" : string.Empty) +
            (name is not null && PatternSource.TryGetValue(name, out var source) ? " pattern:" + source : string.Empty);
    }

    private sealed class IntegerShape(long minimum, long maximum) : ContractShape
    {
        internal override CompilerDiagnostic? Check(JsonElement value, string pointer)
        {
            if (value.ValueKind != JsonValueKind.Number || !value.TryGetInt64(out var number))
            {
                return value.ValueKind == JsonValueKind.Number && IsExponentInteger(value.GetRawText())
                    ? Fault("BF103", pointer, $"The integer must be from {Index(minimum)} through {Index(maximum)}.")
                    : Fault("BF001", pointer, "A JSON integer is required.");
            }

            return number < minimum || number > maximum
                ? Fault("BF103", pointer, $"The integer must be from {Index(minimum)} through {Index(maximum)}.")
                : null;
        }

        internal override string DescribeDefinition() => $"integer[{Index(minimum)},{Index(maximum)}]";

        private static string Index(long value) => value.ToString(CultureInfo.InvariantCulture);

        /// <summary>Tells whether canonical number text is an integer that is too large for a plain integer form, such as 1e+21.</summary>
        private static bool IsExponentInteger(string text) => text.IndexOf('e') >= 0 && text.IndexOf('.') < 0 && !text.Contains("e-");
    }

    private sealed class BooleanShape : ContractShape
    {
        internal override CompilerDiagnostic? Check(JsonElement value, string pointer) =>
            value.ValueKind is JsonValueKind.True or JsonValueKind.False ? null : Fault("BF001", pointer, "A JSON Boolean is required.");

        internal override string DescribeDefinition() => "boolean";
    }

    private sealed class ConstantShape(string value) : ContractShape
    {
        internal string Value => value;

        internal override CompilerDiagnostic? Check(JsonElement element, string pointer) =>
            element.ValueKind == JsonValueKind.String && StringComparer.Ordinal.Equals(element.GetString(), value)
                ? null
                : Fault("BF001", pointer, $"The value must be the string '{value}'.");

        internal override string DescribeDefinition() => "const:" + value;
    }

    private sealed class NumberConstantShape(int value) : ContractShape
    {
        internal override CompilerDiagnostic? Check(JsonElement element, string pointer) =>
            element.ValueKind == JsonValueKind.Number && element.TryGetInt32(out var number) && number == value
                ? null
                : Fault("BF001", pointer, $"The value must be the number {Index(value)}.");

        internal override string DescribeDefinition() => "const:" + Index(value);
    }

    private sealed class EnumShape(string name, params string[] values) : ContractShape
    {
        internal override string? Name => name;

        internal override CompilerDiagnostic? Check(JsonElement value, string pointer) =>
            value.ValueKind == JsonValueKind.String && Array.IndexOf(values, value.GetString()) >= 0
                ? null
                : Fault("BF001", pointer, $"The value is not a member of {name}.");

        internal override string DescribeDefinition() => "enum " + string.Join("|", values);
    }

    /// <summary>
    /// Builds the service model from a document that the contract accepts. Each function position becomes a binding
    /// with its expression and the schemas that the position requires.
    /// </summary>
    private sealed class ModelBuilder
    {
        private readonly JsonElement root;
        private readonly Dictionary<VersionedKey, JsonElement> jobs;
        private readonly Dictionary<VersionedKey, JsonElement> workflows;

        internal ModelBuilder(JsonElement root)
        {
            this.root = root;
            this.jobs = Index(root.GetProperty("jobs"));
            this.workflows = Index(root.GetProperty("workflows"));
        }

        /// <summary>Gets the first value that the contract accepts and that the model cannot hold.</summary>
        internal CompilerDiagnostic? Fault { get; private set; }

        internal ServiceDefinition Build(string canonical)
        {
            var root = this.root;
            var features = root.TryGetProperty("features", out var list) ? Strings(list) : [];
            return new ServiceDefinition(
                root.GetProperty("serviceKey").GetString()!,
                CanonicalGraphJson.PortableFormatVersion,
                Items(root.GetProperty("pools"), "/pools", this.Pool),
                Items(root.GetProperty("jobs"), "/jobs", this.Job),
                Items(root.GetProperty("workflows"), "/workflows", this.Workflow),
                Items(root.GetProperty("schedules"), "/schedules", this.Schedule),
                Strings(root.GetProperty("requiredCapabilities")),
                Items(root.GetProperty("roleContracts"), "/roleContracts", static (role, _) => new RoleContractDefinition(
                    Enum<ServiceRole>(role.GetProperty("role")),
                    role.GetProperty("schemaVersion").GetInt32(),
                    Strings(role.GetProperty("requiredCapabilities")))),
                Items(root.GetProperty("imports"), "/imports", static (module, _) => new ModuleReference(Key(module.GetProperty("key")), module.GetProperty("digest").GetString()!)))
            {
                Features = features,
                Schemas = Items(root.GetProperty("schemas"), "/schemas", static (schema, _) => new SchemaDefinition(
                    schema.GetProperty("id").GetString()!,
                    schema.GetProperty("digest").GetString()!,
                    schema.GetProperty("shape").GetRawText())),
                PortableSource = canonical,
            };
        }

        private static Dictionary<VersionedKey, JsonElement> Index(JsonElement items)
        {
            var map = new Dictionary<VersionedKey, JsonElement>();
            foreach (var item in items.EnumerateArray())
            {
                var key = Key(item.GetProperty("key"));
                if (!map.ContainsKey(key))
                {
                    map.Add(key, item);
                }
            }

            return map;
        }

        private static VersionedKey Key(JsonElement key) => new(key.GetProperty("name").GetString()!, key.GetProperty("version").GetInt32());

        private static ImmutableArray<string> Strings(JsonElement items) => [.. items.EnumerateArray().Select(item => item.GetString()!)];

        private static ImmutableArray<T> Items<T>(JsonElement items, string pointer, Func<JsonElement, string, T> read) =>
            Items(items, pointer, read, static (item, at, callback) => callback(item, at));

        private static ImmutableArray<T> Items<T, TContext>(
            JsonElement items, string pointer, TContext context, Func<JsonElement, string, TContext, T> read)
        {
            var builder = ImmutableArray.CreateBuilder<T>(items.GetArrayLength());
            var index = 0;
            foreach (var item in items.EnumerateArray())
            {
                builder.Add(read(item, pointer + "/" + PortableServiceReader.Index(index++), context));
            }

            return builder.MoveToImmutable();
        }

        private static T Enum<T>(JsonElement value)
            where T : struct => (T)System.Enum.Parse(typeof(T), value.GetString()!, ignoreCase: false);

        private static string? Text(JsonElement owner, string name) => owner.TryGetProperty(name, out var value) ? value.GetString() : null;

        private static TimeSpan? Span(JsonElement owner, string name) => owner.TryGetProperty(name, out var value) ? ParseDuration(value.GetString()!) : null;

        private static RetryPolicy? Retry(JsonElement owner, string name) => owner.TryGetProperty(name, out var retry)
            ? new RetryPolicy(retry.GetProperty("maxAttempts").GetInt32(), ParseDuration(retry.GetProperty("delay").GetString()!))
            : null;

        /// <summary>Creates the binding of one expression position, or null when the optional position is absent.</summary>
        private static BindingReference? Position(JsonElement owner, string name, string pointer, string output, params string[] inputs) =>
            owner.TryGetProperty(name, out var expression)
                ? new BindingReference(ExpressionId(pointer + "/" + name), [.. inputs], output) { Expression = expression.GetRawText() }
                : null;

        private PoolDefinition Pool(JsonElement pool, string pointer)
        {
            BindingReference? tenant = null;
            BindingReference? fairness = null;
            if (pool.TryGetProperty("routing", out var routing))
            {
                var input = routing.GetProperty("inputSchema").GetString()!;
                tenant = Position(routing, "tenant", pointer + "/routing", PlatformSchemas.Tenant, input);
                fairness = Position(routing, "fairnessKey", pointer + "/routing", PlatformSchemas.FairnessKey, input);
            }

            return new PoolDefinition(
                pool.GetProperty("key").GetString()!,
                Enum<PoolOrdering>(pool.GetProperty("ordering")),
                pool.GetProperty("capacity").GetInt32(),
                pool.GetProperty("perTenantConcurrency").GetInt32(),
                pool.GetProperty("minimumCapacity").GetInt32(),
                pool.GetProperty("maximumCapacity").GetInt32(),
                tenant,
                fairness);
        }

        private JobDefinition Job(JsonElement job, string pointer)
        {
            var key = Key(job.GetProperty("key"));
            var input = job.GetProperty("inputSchema").GetString()!;
            var result = job.GetProperty("resultSchema").GetString()!;
            BatchPolicy? batch = null;
            if (job.TryGetProperty("batch", out var policy))
            {
                batch = new BatchPolicy
                {
                    KeySelector = policy.GetProperty("keySelector").GetString()!,
                    MaxItems = policy.GetProperty("maxItems").GetInt32(),
                    MaxAge = ParseDuration(policy.GetProperty("maxAge").GetString()!),
                    FlushBeforeDeadline = Span(policy, "flushBeforeDeadline") ?? TimeSpan.Zero,
                    MaxBytes = policy.GetProperty("maxBytes").GetInt32(),
                    MaxAttempts = policy.GetProperty("maxAttempts").GetInt32(),
                };
            }

            return new JobDefinition(
                key,
                job.GetProperty("pool").GetString()!,
                input,
                result,
                Enum<JobRecovery>(job.GetProperty("recovery")),
                Text(job, "dependency"),
                Span(job, "receiptRetention"),
                new BindingReference(Text(job, "handler") ?? key.Name, [input], result))
            {
                Batch = batch,
                OperationDependencies = job.TryGetProperty("operationDependencies", out var names) ? Strings(names) : default,
                StandaloneRetry = Retry(job, "standaloneRetry"),
            };
        }

        private ScheduleDefinition Schedule(JsonElement schedule, string pointer)
        {
            var target = Enum<ScheduleTargetKind>(schedule.GetProperty("target"));
            var key = Key(schedule.GetProperty("job"));
            var output = this.ResolveScheduleOutputSchema(target, key);
            return new ScheduleDefinition(
                schedule.GetProperty("key").GetString()!,
                schedule.GetProperty("generation").GetInt64(),
                key,
                Cadence(schedule.GetProperty("cadence")),
                schedule.GetProperty("timeZone").GetString()!,
                Enum<MissedOccurrencePolicy>(schedule.GetProperty("missed")),
                schedule.TryGetProperty("replayLimit", out var limit) ? limit.GetInt32() : null,
                Position(schedule, "input", pointer, output, PlatformSchemas.Occurrence))
            {
                Target = target,
            };
        }

        private string ResolveScheduleOutputSchema(ScheduleTargetKind target, VersionedKey key)
        {
            if (target == ScheduleTargetKind.Workflow)
            {
                return this.workflows.TryGetValue(key, out var workflow)
                    ? workflow.GetProperty("stateSchema").GetString() ?? string.Empty
                    : string.Empty;
            }

            return this.jobs.TryGetValue(key, out var job)
                ? job.GetProperty("inputSchema").GetString() ?? string.Empty
                : string.Empty;
        }

        private static CadenceDefinition Cadence(JsonElement cadence)
        {
            switch (cadence.GetProperty("kind").GetString())
            {
                case "Cron":
                    return new CadenceDefinition(CadenceKind.Cron, Cron: cadence.GetProperty("cron").GetString());
                case "Interval":
                    IntervalJitter? jitter = null;
                    if (cadence.TryGetProperty("jitter", out var spread))
                    {
                        jitter = new IntervalJitter(
                            double.Parse(spread.GetProperty("fraction").GetString()!, NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture),
                            ParseDuration(spread.GetProperty("minimumSpacing").GetString()!));
                    }

                    return new CadenceDefinition(CadenceKind.Interval, Interval: ParseDuration(cadence.GetProperty("interval").GetString()!)) { Jitter = jitter };
                case "OneShot":
                    return new CadenceDefinition(CadenceKind.OneShot, At: ParseInstant(cadence.GetProperty("at").GetString()!));
                default:
                    var registration = cadence.GetProperty("registration");
                    return new CadenceDefinition(CadenceKind.Custom)
                    {
                        Registration = new RegisteredCadence(
                            Key(registration.GetProperty("key")),
                            registration.GetProperty("payloadJson").GetString()!,
                            ParseDuration(registration.GetProperty("minimumSpacing").GetString()!)),
                    };
            }
        }

        private WorkflowDefinition Workflow(JsonElement workflow, string pointer)
        {
            var state = workflow.GetProperty("stateSchema").GetString()!;
            var nodes = Items(workflow.GetProperty("steps"), pointer + "/steps", (reader: this, state),
                static (step, at, context) => context.reader.Node(step, at, context.state));
            return new WorkflowDefinition(Key(workflow.GetProperty("key")), state, workflow.GetProperty("entry").GetString(), nodes)
            {
                Migrations = workflow.TryGetProperty("migrations", out var migrations)
                    ? Items(migrations, pointer + "/migrations", static (migration, _) => new WorkflowMigration(
                        migration.GetProperty("source").GetProperty("graphDigest").GetString()!,
                        Key(migration.GetProperty("source").GetProperty("workflow")),
                        migration.GetProperty("target").GetString()!,
                        migration.GetProperty("state").GetRawText()))
                    : default,
            };
        }

        private NodeDefinition Node(JsonElement step, string pointer, string state)
        {
            var kind = Enum<NodeKind>(step.GetProperty("kind"));
            var job = default(JsonElement);
            var hasJob = step.TryGetProperty("dispatch", out var dispatch) && this.jobs.TryGetValue(Key(dispatch.GetProperty("job")), out job);
            var result = hasJob ? job.GetProperty("resultSchema").GetString()! : string.Empty;
            var payload = step.TryGetProperty("signal", out var signal) ? signal.GetProperty("payloadSchema").GetString()! : string.Empty;
            var edges = step.TryGetProperty("routes", out var routes)
                ? Items(routes, pointer + "/routes", (state, result, payload),
                    static (route, at, context) => Edge(route, at, context.state, context.result, context.payload))
                : [];
            bool hasSleepUntil = kind == NodeKind.Sleep && step.TryGetProperty("until", out _);
            var function = kind switch
            {
                NodeKind.Step => Position(step, "expression", pointer, state, state),
                NodeKind.Join => Position(step, "merge", pointer, state, state, PlatformSchemas.JoinArms),
                NodeKind.Sleep when hasSleepUntil => Position(step, "until", pointer, PlatformSchemas.Instant, state, PlatformSchemas.Instant),
                NodeKind.Sleep => Position(step, "duration", pointer, PlatformSchemas.Duration, state),
                _ => null,
            };
            DispatchDefinition? dispatchDefinition = null;
            if (kind == NodeKind.Dispatch)
            {
                var input = hasJob ? job.GetProperty("inputSchema").GetString()! : string.Empty;
                var at = pointer + "/dispatch";
                dispatchDefinition = new DispatchDefinition(
                    Key(dispatch.GetProperty("job")),
                    Position(dispatch, "request", at, input, state),
                    Position(dispatch, "operation", at, PlatformSchemas.OperationKey, state),
                    Position(dispatch, "deadline", at, PlatformSchemas.Instant, state));
            }

            return new NodeDefinition(
                step.GetProperty("key").GetString()!,
                kind,
                edges,
                function,
                dispatchDefinition,
                step.TryGetProperty("subworkflow", out var child) ? this.Subworkflow(child, pointer + "/subworkflow", state) : null,
                step.TryGetProperty("joinSources", out var sources) ? Strings(sources) : default,
                step.TryGetProperty("maxIterations", out var iterations) ? iterations.GetInt32() : null,
                Text(step, "approvalGrant"),
                Retry(step, "retry"),
                hasSleepUntil ? null : Span(step, "timeout"),
                step.TryGetProperty("compensation", out var compensation) ? this.Compensation(compensation, pointer + "/compensation", state) : null,
                Text(step, "context"),
                Text(step, "diagnostic"))
            {
                Emit = step.TryGetProperty("emit", out var emit)
                    ? new TerminalEmission(
                        Position(emit, "projection", pointer + "/emit", emit.GetProperty("messageSchema").GetString()!, state, TerminalEmission.ReceiptSchema)!,
                        emit.GetProperty("messageVersion").GetInt32())
                    : null,
                Action = step.TryGetProperty("action", out var action) ? this.Action(action, pointer + "/action") : null,
                Signal = kind == NodeKind.Signal ? new SignalDefinition(signal.GetProperty("signalName").GetString()!, payload) : null,
            };
        }

        private static EdgeDefinition Edge(JsonElement route, string pointer, string state, string result, string payload)
        {
            var kind = Enum<EdgeKind>(route.GetProperty("kind"));
            var function = kind switch
            {
                EdgeKind.Case or EdgeKind.Iterate => Position(route, "expression", pointer, PlatformSchemas.Boolean, state),
                EdgeKind.Success => Position(route, "expression", pointer, state, state, result),
                EdgeKind.Failure => Position(route, "expression", pointer, state, state, PlatformSchemas.Failure),
                EdgeKind.Cancelled => Position(route, "expression", pointer, state, state, PlatformSchemas.Cancellation),
                EdgeKind.Superseded => Position(route, "expression", pointer, state, state, PlatformSchemas.Supersession),
                EdgeKind.ReviewRequired => Position(route, "expression", pointer, state, state, PlatformSchemas.ReviewRequired),
                EdgeKind.Signaled => Position(route, "expression", pointer, state, state, payload),
                _ => Position(route, "expression", pointer, state, state),
            };
            return new EdgeDefinition(kind, route.GetProperty("label").GetString()!, Text(route, "target"), function);
        }

        private SubworkflowDefinition Subworkflow(JsonElement call, string pointer, string state)
        {
            var key = Key(call.GetProperty("workflow"));
            var child = this.workflows.TryGetValue(key, out var workflow) ? workflow.GetProperty("stateSchema").GetString()! : string.Empty;
            if (call.GetProperty("kind").GetString() == "Single")
            {
                return new SubworkflowDefinition(
                    key,
                    Position(call, "input", pointer, child, state)!,
                    Position(call, "completion", pointer, state, state, child)!);
            }

            return new SubworkflowDefinition(
                key,
                Position(call, "select", pointer, SubworkflowDefinition.SelectionSchema(child), state)!,
                Position(call, "completion", pointer, state, state, SubworkflowDefinition.CompletionSchema(child))!)
            {
                MaxOutstanding = call.GetProperty("maxOutstanding").GetInt32(),
            };
        }

        private CompensationDefinition Compensation(JsonElement compensation, string pointer, string state)
        {
            CompensationDispatchDefinition? dispatch = null;
            if (compensation.TryGetProperty("dispatch", out var call))
            {
                var key = Key(call.GetProperty("job"));
                var hasJob = this.jobs.TryGetValue(key, out var job);
                var input = hasJob ? job.GetProperty("inputSchema").GetString()! : string.Empty;
                var result = hasJob ? job.GetProperty("resultSchema").GetString()! : string.Empty;
                var at = pointer + "/dispatch";
                dispatch = new CompensationDispatchDefinition(
                    key,
                    Position(call, "request", at, input, state, PlatformSchemas.Compensation),
                    Position(call, "operation", at, PlatformSchemas.OperationKey, state, PlatformSchemas.Compensation),
                    Position(call, "deadline", at, PlatformSchemas.Instant, state, PlatformSchemas.Compensation),
                    Position(call, "onSuccess", at, state, state, result),
                    Retry(call, "retry"));
            }

            return new CompensationDefinition(
                compensation.GetProperty("key").GetString()!,
                Position(compensation, "expression", pointer, state, state, PlatformSchemas.Compensation))
            {
                Dispatch = dispatch,
                InverseAction = compensation.TryGetProperty("inverseAction", out var inverse) ? this.Action(inverse, pointer + "/inverseAction") : null,
            };
        }

        /// <summary>
        /// Creates an action reference. The contract reads white space as ECMAScript does, and the action reference
        /// reads it as .NET does, so a name of U+0085 only is valid in the contract and refused here.
        /// </summary>
        private WorkflowActionReference? Action(JsonElement action, string pointer)
        {
            foreach (var member in new[] { "domainName", "objectTypeName", "actionName" })
            {
                if (!string.IsNullOrWhiteSpace(action.GetProperty(member).GetString()))
                {
                    continue;
                }

                this.Fault ??= PortableServiceReader.Fault("BF103", pointer + "/" + member, "The name requires a character that is not white space.");
                return null;
            }

            return new WorkflowActionReference(
                action.GetProperty("domainName").GetString()!,
                action.GetProperty("objectTypeName").GetString()!,
                action.GetProperty("actionName").GetString()!);
        }
    }
}
