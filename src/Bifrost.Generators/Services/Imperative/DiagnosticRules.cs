namespace Bifrost.Generators.Services;

/// <summary>Keep primary diagnostics on the offending expression and relate them to the durable declaration.</summary>
internal static class DiagnosticRules
{
    internal static GuardDiagnostics Unsafe(SyntaxNode site, IMethodSymbol body, string reason) =>
        new(site.GetLocation(), reason + " Record the value as an immutable fact or dispatch the work to a job.",
            "BF125", body.Locations[0]);

    internal static GuardDiagnostics Control(SyntaxNode site, IMethodSymbol body) =>
        new(site.GetLocation(), "Use explicit durable operations, finite choices and terminal returns. Dispatch other work to a job.",
            "BF126", body.Locations[0]);
}
