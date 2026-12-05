// =============================================================================
// <copyright file="McpApprovedTool.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

namespace Strategos.Agents.Mcp;

/// <summary>Local authorization and schema contract for one peer tool.</summary>
public sealed class McpApprovedTool
{
    /// <summary>Pins approved schemas and deterministic validators supplied by the host.</summary>
    public McpApprovedTool(
        string requiredGrant,
        JsonElement inputSchema,
        JsonElement outputSchema,
        Func<JsonElement, bool> validateInput,
        Func<JsonElement, bool> validateOutput)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(requiredGrant);
        ArgumentNullException.ThrowIfNull(validateInput);
        ArgumentNullException.ThrowIfNull(validateOutput);
        if (inputSchema.ValueKind != JsonValueKind.Object || outputSchema.ValueKind != JsonValueKind.Object)
        {
            throw new ArgumentException("Supply an approved input and output schema object.");
        }

        this.RequiredGrant = requiredGrant;
        this.InputSchema = inputSchema.Clone();
        this.OutputSchema = outputSchema.Clone();
        this.ValidateInput = validateInput;
        this.ValidateOutput = validateOutput;
    }

    /// <summary>The live grant required to call the tool.</summary>
    public string RequiredGrant { get; }

    /// <summary>The approved input schema.</summary>
    public JsonElement InputSchema { get; }

    /// <summary>The approved structured output schema.</summary>
    public JsonElement OutputSchema { get; }

    internal Func<JsonElement, bool> ValidateInput { get; }

    internal Func<JsonElement, bool> ValidateOutput { get; }
}
