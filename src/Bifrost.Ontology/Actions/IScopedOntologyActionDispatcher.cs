using Strategos.Ontology.Knowledge;

namespace Strategos.Ontology.Actions;

/// <summary>Dispatches an action through the host's scoped mutation pipeline.</summary>
public interface IScopedOntologyActionDispatcher
{
    /// <summary>Authorizes the exact host-issued grant and scoped target at mutation time.</summary>
    /// <remarks>
    /// A Knowledge visibility read is not mutation authority. Check the grant, tenant, actor and
    /// target in the authority boundary that owns the mutation.
    /// </remarks>
    Task<ActionResult> DispatchAsync(KnowledgeScope scope, string grant, ActionContext context, object request,
        CancellationToken cancellationToken);
}
