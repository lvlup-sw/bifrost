using Strategos.Ontology.Knowledge;

namespace Strategos.Ontology.MCP.Hosting;

/// <summary>Checks the current tool grant for an authenticated Knowledge scope.</summary>
public interface IScopedOntologyToolAuthorizer
{
    /// <summary>Checks the trusted grant at the time of discovery or execution.</summary>
    ValueTask<bool> HasGrantAsync(KnowledgeScope scope, string grant, CancellationToken cancellationToken);
}
