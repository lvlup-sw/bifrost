// =============================================================================
// <copyright file="ImperativeDiagnostics.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private static DeclarationException ImperativeError(
        string id,
        string subject,
        Location location,
        string message,
        Location? related = null) =>
        new(new(id, subject, message) { Source = Source(location) }, location)
        {
            RelatedLocation = related,
        };

    private static DeclarationException ImperativeSignatureError(ISymbol target, string message) =>
        ImperativeError("BF128", "durable-body", RoslynSymbols.SourceLocationOrNone(target), message);

    private static DeclarationException ImperativeUnsupported(SyntaxNode node, string? message = null, Location? related = null) =>
        ImperativeError(
            "BF129",
            "durable-body",
            node.GetLocation(),
            message ?? "Use an explicit workflow operation on recorded facts. Dispatch arbitrary work to a job.",
            related);

    private static DeclarationException ImperativeFlowError(SyntaxNode node, string message, Location? related = null) =>
        ImperativeError("BF124", "durable-body", node.GetLocation(), message, related);

    private static DeclarationException ImperativeDeterminismError(SyntaxNode node, IMethodSymbol body, string reason) =>
        ImperativeError(
            "BF125",
            "determinism",
            node.GetLocation(),
            reason + " Record the value as an immutable fact or dispatch the work to a job.",
            RoslynSymbols.SourceLocationOrNone(body));

    private static DeclarationException ImperativeControlFlowError(SyntaxNode node, IMethodSymbol body, string? reason = null) =>
        ImperativeError(
            "BF126",
            "control-flow",
            node.GetLocation(),
            reason ?? "Use explicit durable operations, finite choices and terminal returns. Dispatch other work to a job.",
            RoslynSymbols.SourceLocationOrNone(body));
}
