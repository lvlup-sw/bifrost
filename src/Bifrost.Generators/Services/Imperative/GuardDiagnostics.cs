namespace Bifrost.Generators.Services;

/// <summary>Reject a declaration before any artifacts are emitted.</summary>
internal sealed class GuardDiagnostics(Location location, string message, string id = "BF123", Location? related = null)
    : Exception(message)
{
    internal IEnumerable<Diagnostic> Report()
    {
        var descriptor = new DiagnosticDescriptor(id, "Invalid durable declaration", "{0}", "Bifrost",
            DiagnosticSeverity.Error, isEnabledByDefault: true);
        yield return Diagnostic.Create(descriptor, location, Message);
        if (related != null && !related.Equals(location))
        {
            yield return Diagnostic.Create(descriptor, related, "Related declaration. " + Message);
        }
    }

    internal static GuardDiagnostics Unsupported(SyntaxNode node) =>
        new(node.GetLocation(), "Use an explicit workflow operation on recorded facts. Dispatch arbitrary work to a job.", "BF121");
}
