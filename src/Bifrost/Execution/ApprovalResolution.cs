// =============================================================================
// <copyright file="ApprovalResolution.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

/// <summary>Selects one of the two validated approval edges without changing the recorded decision.</summary>
internal static class ApprovalResolution
{
    internal static EdgeDefinition Resolve(WorkflowTransitionTable table, string node, LocalApprovalDecision decision)
    {
        var kind = decision switch
        {
            LocalApprovalDecision.Approved => EdgeKind.Approved,
            LocalApprovalDecision.Rejected or LocalApprovalDecision.TimedOut => EdgeKind.Rejected,
            _ => throw new InvalidOperationException($"Unsupported approval decision '{decision}'."),
        };
        return table.FindEdge(node, kind)
            ?? throw new InvalidOperationException($"Approval node '{node}' has no '{kind}' edge.");
    }
}
