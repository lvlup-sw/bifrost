// =============================================================================
// <copyright file="PortableServiceWriter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using System.Text.Json;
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

/// <summary>Writes the format 4 document of a service graph (DR-1, DR-6).</summary>
/// <remarks>
/// <para>
/// The writer is the inverse of <see cref="PortableServiceReader"/>. It takes the structure from the legacy graph of a
/// catalog, puts the portable expression of the generator at each position where the graph names a function, and pins
/// the schemas that the graph names. The result is the RFC 8785 canonical text, so its digest is the hash of its bytes.
/// </para>
/// <para>
/// The writer never fills in a member that the graph does not have. A member that is absent is left out.
/// </para>
/// </remarks>
internal static class PortableServiceWriter
{
    private const int FormatVersion = 4;

    /// <summary>Lists the pinned schemas that the document of a graph needs, in identifier order.</summary>
    /// <param name="graph">The service graph.</param>
    /// <returns>The identifier of each pinned schema.</returns>
    internal static ImmutableArray<string> RequiredSchemas(ServiceDefinition graph)
    {
        var ids = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var pool in graph.Pools)
        {
            if ((pool.Tenant ?? pool.FairnessKey) is { } routing)
            {
                ids.Add(routing.InputSchemas[0]);
            }
        }

        foreach (var job in graph.Jobs)
        {
            ids.Add(job.InputSchema);
            ids.Add(job.ResultSchema);
        }

        foreach (var workflow in graph.Workflows)
        {
            ids.Add(workflow.StateSchema);
            foreach (var node in workflow.Nodes)
            {
                CollectNodeSchemas(node, ids);
            }
        }

        return [.. ids];
    }

    private static void CollectNodeSchemas(NodeDefinition node, SortedSet<string> ids)
    {
        if (node.Signal is { } signal)
        {
            ids.Add(signal.PayloadSchema);
        }

        if (node.Emit is { } emit)
        {
            ids.Add(emit.Projection.OutputSchema);
        }
    }

    /// <summary>Writes the canonical format 4 document of a graph.</summary>
    /// <param name="graph">The service graph.</param>
    /// <param name="expressions">The canonical text of the expression of each function, by binding identifier.</param>
    /// <param name="shapes">The canonical text of the shape of each pinned schema, by schema identifier.</param>
    /// <returns>The RFC 8785 canonical text of the document.</returns>
    /// <exception cref="InvalidOperationException">A function has no expression, or a schema has no shape.</exception>
    internal static string Write(ServiceDefinition graph, IReadOnlyDictionary<string, string> expressions, IReadOnlyDictionary<string, string> shapes)
    {
#if !BIFROST_ANALYZER
        using var scope = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
#else
        using var scope = Bifrost.Generators.Helpers.PooledJsonWriterScope.RentDefaultEscaping();
#endif
        new Document(scope.Writer, expressions).Write(graph, shapes);
        scope.Writer.Flush();
        return CanonicalGraphJson.TryCanonicalize(scope.WrittenSpan, out var canonical, out _)
            ? Encoding.UTF8.GetString(canonical)
            : throw new InvalidOperationException("The format 4 document is not valid JSON.");
    }

    private const long MaximumDurationMilliseconds = 99_999_999_999_999;

    /// <summary>Writes a duration in its one portable text form.</summary>
    /// <param name="span">The duration.</param>
    /// <returns>The text, such as <c>PT1.5S</c>.</returns>
    /// <exception cref="InvalidOperationException">The duration is negative, finer than one millisecond, or longer than <c>PT99999999999.999S</c>.</exception>
    internal static string Duration(TimeSpan span)
    {
        if (span < TimeSpan.Zero || span.Ticks % TimeSpan.TicksPerMillisecond != 0
            || span.Ticks / TimeSpan.TicksPerMillisecond > MaximumDurationMilliseconds)
        {
            throw new InvalidOperationException("Portable durations cannot be negative, finer than one millisecond, or longer than PT99999999999.999S.");
        }

        var milliseconds = span.Ticks / TimeSpan.TicksPerMillisecond;
        var fraction = (milliseconds % 1000).ToString("000", CultureInfo.InvariantCulture).TrimEnd('0');
        return "PT" + (milliseconds / 1000).ToString(CultureInfo.InvariantCulture) + (fraction.Length == 0 ? string.Empty : "." + fraction) + "S";
    }

    /// <summary>Writes an instant in its one portable text form.</summary>
    /// <param name="instant">The instant.</param>
    /// <returns>The UTC instant text with millisecond precision.</returns>
    /// <exception cref="InvalidOperationException">The instant is finer than one millisecond.</exception>
    internal static string Instant(DateTimeOffset instant)
    {
        if (instant.UtcTicks % TimeSpan.TicksPerMillisecond != 0)
        {
            throw new InvalidOperationException("Portable instants cannot be finer than one millisecond.");
        }

        return instant.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);
    }

    private sealed class Document(Utf8JsonWriter json, IReadOnlyDictionary<string, string> expressions)
    {
        internal void Write(ServiceDefinition graph, IReadOnlyDictionary<string, string> shapes)
        {
            json.WriteStartObject();
            json.WriteString("serviceKey", graph.ServiceKey);
            json.WriteNumber("formatVersion", FormatVersion);
            json.WritePropertyName("schemas");
            json.WriteStartArray();
            foreach (var id in RequiredSchemas(graph))
            {
                this.Schema(id, shapes);
            }

            json.WriteEndArray();
            this.Array("pools", graph.Pools, this.Pool);
            this.Array("jobs", graph.Jobs, this.Job);
            this.Array("workflows", graph.Workflows, this.Workflow);
            this.Array("schedules", graph.Schedules, this.Schedule);
            this.Array("requiredCapabilities", graph.RequiredCapabilities, text => json.WriteStringValue(text));
            this.Array("roleContracts", graph.RoleContracts, role =>
            {
                json.WriteStartObject();
                json.WriteString("role", role.Role.ToString());
                json.WriteNumber("schemaVersion", role.SchemaVersion);
                this.Array("requiredCapabilities", role.RequiredCapabilities, text => json.WriteStringValue(text));
                json.WriteEndObject();
            });
            this.Array("imports", graph.Imports, import =>
            {
                json.WriteStartObject();
                this.Key("key", import.Key);
                json.WriteString("digest", import.Digest);
                json.WriteEndObject();
            });
            json.WriteEndObject();
        }

        private void Array<T>(string name, ImmutableArray<T> items, Action<T> write)
        {
            json.WritePropertyName(name);
            json.WriteStartArray();
            if (!items.IsDefault)
            {
                foreach (var item in items)
                {
                    write(item);
                }
            }

            json.WriteEndArray();
        }

        private void Key(string name, VersionedKey key)
        {
            json.WritePropertyName(name);
            json.WriteStartObject();
            json.WriteString("name", key.Name);
            json.WriteNumber("version", key.Version);
            json.WriteEndObject();
        }

        private void Span(string name, TimeSpan? span)
        {
            if (span is { } value)
            {
                json.WriteString(name, Duration(value));
            }
        }

        private void Text(string name, string? value)
        {
            if (value is not null)
            {
                json.WriteString(name, value);
            }
        }

        private void Retry(string name, RetryPolicy? retry)
        {
            if (retry is null)
            {
                return;
            }

            json.WritePropertyName(name);
            json.WriteStartObject();
            json.WriteNumber("maxAttempts", retry.MaxAttempts);
            json.WriteString("delay", Duration(retry.Delay));
            json.WriteEndObject();
        }

        private void Expression(string name, BindingReference? function)
        {
            if (function is null)
            {
                return;
            }

            if (!expressions.TryGetValue(function.Id, out var text))
            {
                throw new InvalidOperationException($"The function '{function.Id}' has no portable expression.");
            }

            json.WritePropertyName(name);
            json.WriteRawValue(text, skipInputValidation: true);
        }

        private void Action(string name, WorkflowActionReference? action)
        {
            if (action is null)
            {
                return;
            }

            json.WritePropertyName(name);
            json.WriteStartObject();
            json.WriteString("domainName", action.DomainName);
            json.WriteString("objectTypeName", action.ObjectTypeName);
            json.WriteString("actionName", action.ActionName);
            json.WriteEndObject();
        }

        private void Schema(string id, IReadOnlyDictionary<string, string> shapes)
        {
            if (!shapes.TryGetValue(id, out var shape))
            {
                throw new InvalidOperationException($"The schema '{id}' has no shape.");
            }

            if (!CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(shape), out var canonical, out _))
            {
                throw new InvalidOperationException($"The shape of the schema '{id}' is not valid JSON.");
            }

            json.WriteStartObject();
            json.WriteString("id", id);
            json.WriteString("digest", PortablePlatform.Sha256Hex(canonical));
            json.WritePropertyName("shape");
            json.WriteRawValue(Encoding.UTF8.GetString(canonical), skipInputValidation: true);
            json.WriteEndObject();
        }

        private void Pool(PoolDefinition pool)
        {
            json.WriteStartObject();
            json.WriteString("key", pool.Key);
            json.WriteString("ordering", pool.Ordering.ToString());
            json.WriteNumber("capacity", pool.Capacity);
            json.WriteNumber("perTenantConcurrency", pool.PerTenantConcurrency);
            json.WriteNumber("minimumCapacity", pool.MinimumCapacity);
            json.WriteNumber("maximumCapacity", pool.MaximumCapacity);
            if ((pool.Tenant ?? pool.FairnessKey) is { } routing)
            {
                json.WritePropertyName("routing");
                json.WriteStartObject();
                json.WriteString("inputSchema", routing.InputSchemas[0]);
                this.Expression("tenant", pool.Tenant);
                this.Expression("fairnessKey", pool.FairnessKey);
                json.WriteEndObject();
            }

            json.WriteEndObject();
        }

        private void Job(JobDefinition job)
        {
            json.WriteStartObject();
            this.Key("key", job.Key);
            json.WriteString("pool", job.Pool);
            json.WriteString("inputSchema", job.InputSchema);
            json.WriteString("resultSchema", job.ResultSchema);
            json.WriteString("recovery", job.Recovery.ToString());
            this.Text("dependency", job.Dependency);
            this.Span("receiptRetention", job.ReceiptRetention);
            this.Text("handler", job.Handler?.Id);
            if (job.Batch is { } batch)
            {
                json.WritePropertyName("batch");
                json.WriteStartObject();
                json.WriteString("keySelector", batch.KeySelector);
                json.WriteNumber("maxItems", batch.MaxItems);
                json.WriteString("maxAge", Duration(batch.MaxAge));
                if (batch.FlushBeforeDeadline != TimeSpan.Zero)
                {
                    json.WriteString("flushBeforeDeadline", Duration(batch.FlushBeforeDeadline));
                }

                json.WriteNumber("maxBytes", batch.MaxBytes);
                json.WriteNumber("maxAttempts", batch.MaxAttempts);
                json.WriteEndObject();
            }

            if (!job.OperationDependencies.IsDefaultOrEmpty)
            {
                this.Array("operationDependencies", job.OperationDependencies, text => json.WriteStringValue(text));
            }

            this.Retry("standaloneRetry", job.StandaloneRetry);
            json.WriteEndObject();
        }

        private void Schedule(ScheduleDefinition schedule)
        {
            json.WriteStartObject();
            json.WriteString("key", schedule.Key);
            json.WriteNumber("generation", schedule.Generation);
            json.WriteString("target", schedule.Target.ToString());
            this.Key("job", schedule.Job);
            this.Cadence(schedule.Cadence);
            json.WriteString("timeZone", schedule.TimeZone);
            json.WriteString("missed", schedule.Missed.ToString());
            if (schedule.ReplayLimit is { } limit)
            {
                json.WriteNumber("replayLimit", limit);
            }

            this.Expression("input", schedule.Input);
            json.WriteEndObject();
        }

        private void Cadence(CadenceDefinition cadence)
        {
            json.WritePropertyName("cadence");
            json.WriteStartObject();
            json.WriteString("kind", cadence.Kind.ToString());
            switch (cadence.Kind)
            {
                case CadenceKind.Cron:
                    json.WriteString("cron", cadence.Cron);
                    break;
                case CadenceKind.Interval:
                    json.WriteString("interval", Duration(cadence.Interval!.Value));
                    if (cadence.Jitter is { } jitter)
                    {
                        json.WritePropertyName("jitter");
                        json.WriteStartObject();
                        json.WriteString("fraction", ((decimal)jitter.Fraction).ToString("0.#########", CultureInfo.InvariantCulture));
                        json.WriteString("minimumSpacing", Duration(jitter.MinimumSpacing));
                        json.WriteEndObject();
                    }

                    break;
                case CadenceKind.OneShot:
                    json.WriteString("at", Instant(cadence.At ?? throw new InvalidOperationException("One-shot cadence requires an instant.")));
                    break;
                default:
                    var registration = cadence.Registration!;
                    json.WritePropertyName("registration");
                    json.WriteStartObject();
                    this.Key("key", registration.Key);
                    json.WriteString("payloadJson", registration.PayloadJson);
                    json.WriteString("minimumSpacing", Duration(registration.MinimumSpacing));
                    json.WriteEndObject();
                    break;
            }

            json.WriteEndObject();
        }

        private void Workflow(WorkflowDefinition workflow)
        {
            json.WriteStartObject();
            this.Key("key", workflow.Key);
            json.WriteString("stateSchema", workflow.StateSchema);
            json.WriteString("entry", workflow.Entry);
            this.Array("steps", workflow.Nodes, this.Step);
            if (!workflow.Migrations.IsDefaultOrEmpty)
            {
                this.Array("migrations", workflow.Migrations, migration =>
                {
                    json.WriteStartObject();
                    json.WritePropertyName("source");
                    json.WriteStartObject();
                    json.WriteString("graphDigest", migration.SourceGraphDigest);
                    this.Key("workflow", migration.SourceWorkflow);
                    json.WriteEndObject();
                    json.WriteString("target", migration.Target);
                    json.WritePropertyName("state");
                    json.WriteRawValue(migration.State, skipInputValidation: true);
                    json.WriteEndObject();
                });
            }

            json.WriteEndObject();
        }

        private void Step(NodeDefinition node)
        {
            json.WriteStartObject();
            json.WriteString("kind", node.Kind.ToString());
            json.WriteString("key", node.Key);
            if (node.Kind != NodeKind.End)
            {
                this.Array("routes", node.Edges, this.Route);
            }

            switch (node.Kind)
            {
                case NodeKind.Step:
                    this.Expression("expression", node.Function);
                    break;
                case NodeKind.Sleep:
                    if (node.Function is null && node.Timeout is { } fixedSleep)
                    {
                        WriteDurationLiteral(json, fixedSleep);
                    }
                    else if (node.Function?.OutputSchema == PlatformSchemas.Instant)
                    {
                        WriteDurationLiteral(json, TimeSpan.Zero);
                        this.Expression("until", node.Function);
                    }
                    else
                    {
                        this.Expression("duration", node.Function);
                    }

                    break;
                case NodeKind.Join:
                    this.Array("joinSources", node.JoinSources, text => json.WriteStringValue(text));
                    this.Expression("merge", node.Function);
                    break;
                case NodeKind.Loop:
                    json.WriteNumber("maxIterations", node.MaxIterations!.Value);
                    break;
                case NodeKind.Approval:
                    json.WriteString("approvalGrant", node.ApprovalGrant);
                    break;
                case NodeKind.Signal:
                    json.WritePropertyName("signal");
                    json.WriteStartObject();
                    json.WriteString("signalName", node.Signal!.SignalName);
                    json.WriteString("payloadSchema", node.Signal.PayloadSchema);
                    json.WriteEndObject();
                    break;
                case NodeKind.Dispatch:
                    json.WritePropertyName("dispatch");
                    json.WriteStartObject();
                    this.Key("job", node.Dispatch!.Job);
                    this.Expression("request", node.Dispatch.Request);
                    this.Expression("operation", node.Dispatch.Operation);
                    this.Expression("deadline", node.Dispatch.Deadline);
                    json.WriteEndObject();
                    break;
                case NodeKind.Subworkflow:
                    this.Child(node.Subworkflow!);
                    break;
                case NodeKind.End when node.Emit is { } emit:
                    json.WritePropertyName("emit");
                    json.WriteStartObject();
                    this.Expression("projection", emit.Projection);
                    json.WriteString("messageSchema", emit.Projection.OutputSchema);
                    json.WriteNumber("messageVersion", emit.MessageVersion);
                    json.WriteEndObject();
                    break;
            }

            this.Retry("retry", node.Retry);
            if (node.Kind != NodeKind.Sleep)
            {
                this.Span("timeout", node.Timeout);
            }

            if (node.Compensation is { } compensation)
            {
                this.Compensation(compensation);
            }

            this.Action("action", node.Action);
            this.Text("context", node.Context);
            this.Text("diagnostic", node.Diagnostic);
            json.WriteEndObject();
        }

        private void Route(EdgeDefinition edge)
        {
            json.WriteStartObject();
            json.WriteString("kind", edge.Kind.ToString());
            json.WriteString("label", edge.Label);
            this.Text("target", edge.Target);
            this.Expression("expression", edge.Function);
            json.WriteEndObject();
        }

        private void Child(SubworkflowDefinition call)
        {
            json.WritePropertyName("subworkflow");
            json.WriteStartObject();
            if (call.MaxOutstanding is { } limit)
            {
                json.WriteString("kind", "FirstChild");
                this.Key("workflow", call.Workflow);
                json.WriteNumber("maxOutstanding", limit);
                this.Expression("select", call.Input);
            }
            else
            {
                json.WriteString("kind", "Single");
                this.Key("workflow", call.Workflow);
                this.Expression("input", call.Input);
            }

            this.Expression("completion", call.Completion);
            json.WriteEndObject();
        }

        private void Compensation(CompensationDefinition compensation)
        {
            json.WritePropertyName("compensation");
            json.WriteStartObject();
            json.WriteString("key", compensation.Key);
            this.Expression("expression", compensation.Function);
            if (compensation.Dispatch is { } undo)
            {
                json.WritePropertyName("dispatch");
                json.WriteStartObject();
                this.Key("job", undo.Job);
                this.Expression("request", undo.Request);
                this.Expression("operation", undo.Operation);
                this.Expression("deadline", undo.Deadline);
                this.Expression("onSuccess", undo.OnSuccess);
                this.Retry("retry", undo.Retry);
                json.WriteEndObject();
            }

            this.Action("inverseAction", compensation.InverseAction);
            json.WriteEndObject();
        }

        private static void WriteDurationLiteral(Utf8JsonWriter json, TimeSpan duration)
        {
            json.WritePropertyName("duration");
            json.WriteStartObject();
            json.WriteString("kind", "literal");
            json.WritePropertyName("value");
            json.WriteStartObject();
            json.WriteString("type", "duration");
            json.WriteString("value", Duration(duration));
            json.WriteEndObject();
            json.WriteEndObject();
        }
    }
}
