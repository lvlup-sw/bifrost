// =============================================================================
// <copyright file="BifrostAgentToolBridge.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Diagnostics;
using System.Text.Json;

using Bifrost.Agents.Workers;

using Microsoft.Extensions.AI;

namespace Bifrost.Agents.AgentFramework;

/// <summary>
/// Adapts Bifrost <see cref="AgentTool"/> definitions and <see cref="AITool"/> collections into tool sets
/// consumable by Microsoft Agent Framework <c>AIAgent</c> instances with live grant verification, audit hooks,
/// byte caps, and <c>JobAttemptContext.RunAsync</c> step memoization.
/// </summary>
public static class BifrostAgentToolBridge
{
    private static readonly JsonElement DefaultObjectSchema = ParseSchema("""{"type":"object"}""");

    /// <summary>
    /// Adapts a single Bifrost <see cref="AgentTool"/> into an <see cref="AIFunction"/> bound to the ambient
    /// <see cref="DurableAgentRunner"/> turn's <see cref="AgentToolSession"/>.
    /// </summary>
    /// <param name="tool">The Bifrost <see cref="AgentTool"/> carrying its required grant and typed callback.</param>
    /// <param name="description">Optional natural-language tool description exposed to the model.</param>
    /// <param name="jsonSchema">Optional JSON Schema describing the tool's object parameters; defaults to <see cref="AgentTool.InputSchema"/>.</param>
    /// <returns>An <see cref="AIFunction"/> enforcing live grant checks, byte limits, audit callbacks, and step memoization.</returns>
    public static AIFunction ToAIFunction(
        AgentTool tool,
        string? description = null,
        JsonElement? jsonSchema = null)
    {
        ArgumentNullException.ThrowIfNull(tool);
        return new AuthorizedAgentToolFunction(
            tool,
            description ?? string.Empty,
            jsonSchema?.Clone() ?? (tool.InputSchema.ValueKind == JsonValueKind.Object ? tool.InputSchema : DefaultObjectSchema));
    }

    /// <summary>
    /// Adapts a sequence of Bifrost <see cref="AgentTool"/> definitions into <see cref="AITool"/> instances.
    /// </summary>
    /// <param name="tools">The Bifrost tools to adapt.</param>
    /// <returns>An immutable list of adapted <see cref="AITool"/> instances.</returns>
    public static IReadOnlyList<AITool> ToAITools(IEnumerable<AgentTool> tools)
    {
        ArgumentNullException.ThrowIfNull(tools);
        return [.. tools.Select(tool => (AITool)ToAIFunction(tool, jsonSchema: tool.InputSchema))];
    }

    private static JsonElement ParseSchema(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.Clone();
    }

    internal sealed class AuthorizedAgentToolFunction(
        AgentTool tool,
        string description,
        JsonElement schema) : AIFunction
    {
        public override string Name => tool.Name;

        public override string Description => description;

        public override JsonElement JsonSchema => schema;

        protected override async ValueTask<object?> InvokeCoreAsync(
            AIFunctionArguments arguments,
            CancellationToken cancellationToken)
        {
            var scope = AttemptStepMemoScope.Current
                ?? throw new InvalidOperationException(
                    $"Authorized AgentTool '{tool.Name}' requires an active DurableAgentRunner turn scope.");
            var toolSession = scope.ToolSession
                ?? throw new InvalidOperationException(
                    $"Authorized AgentTool '{tool.Name}' was invoked without an active AgentToolSession on DurableAgentRunner.");

            int ordinal = scope.NextToolOrdinal();
            using var activity = AgentFrameworkTelemetry.StartTool(scope, tool.Name, ordinal);
            var payload = SerializeArgumentsObject(arguments, this.JsonSerializerOptions);
            try
            {
                var outcome = await toolSession.InvokeAsync(tool.Name, payload, cancellationToken);
                activity?.SetTag("bifrost.tool.status", outcome.Status.ToString());
                if (outcome.Status == AgentToolStatus.Allowed && outcome.Output is { } output)
                {
                    return MemoizingAIFunction.UnwrapToolResult(output);
                }

                return SerializeDeniedStatus(outcome.Status);
            }
            catch (Exception ex)
            {
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                throw;
            }
        }

        private static JsonElement SerializeArgumentsObject(AIFunctionArguments? arguments, JsonSerializerOptions options)
        {
            var buffer = new ArrayBufferWriter<byte>(256);
            using (var writer = new Utf8JsonWriter(buffer))
            {
                writer.WriteStartObject();
                if (arguments is not null)
                {
                    foreach (var pair in arguments)
                    {
                        writer.WritePropertyName(pair.Key);
                        MemoizingAIFunction.SerializeToolResult(pair.Value, options).WriteTo(writer);
                    }
                }

                writer.WriteEndObject();
            }

            using var document = JsonDocument.Parse(buffer.WrittenMemory);
            return document.RootElement.Clone();
        }

        private static JsonElement SerializeDeniedStatus(AgentToolStatus status)
        {
            var buffer = new ArrayBufferWriter<byte>(64);
            using (var writer = new Utf8JsonWriter(buffer))
            {
                writer.WriteStartObject();
                writer.WriteString("error", status.ToString());
                writer.WriteEndObject();
            }

            using var document = JsonDocument.Parse(buffer.WrittenMemory);
            return document.RootElement.Clone();
        }
    }
}
