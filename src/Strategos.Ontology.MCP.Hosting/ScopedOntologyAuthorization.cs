using Strategos.Ontology.Actions;
using Strategos.Ontology.Knowledge;

namespace Strategos.Ontology.MCP.Hosting;

/// <summary>Checks the current tool grant for an authenticated Knowledge scope.</summary>
public interface IScopedOntologyToolAuthorizer
{
    /// <summary>Checks the trusted grant at the time of discovery or execution.</summary>
    ValueTask<bool> HasGrantAsync(KnowledgeScope scope, string grant, CancellationToken cancellationToken);
}

/// <summary>Dispatches an action through the host's tenant-aware authorization and mutation pipeline.</summary>
public interface IScopedOntologyActionDispatcher
{
    /// <summary>Authorizes the scoped target at mutation time and dispatches the action under that scope.</summary>
    /// <remarks>
    /// A Knowledge visibility read is not mutation authority. The implementation must enforce tenant
    /// and actor authorization for the target in the same authority boundary as the action.
    /// </remarks>
    Task<ActionResult> DispatchAsync(KnowledgeScope scope, ActionContext context, object request, CancellationToken cancellationToken);
}
