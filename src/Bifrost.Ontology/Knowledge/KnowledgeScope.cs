using Strategos.Ontology.Actions;

namespace Strategos.Ontology.Knowledge;

/// <summary>The tenant and authenticated actor supplied by a trusted host.</summary>
public sealed record KnowledgeScope
{
    /// <summary>Creates a scope from verified caller identity.</summary>
    public KnowledgeScope(string tenantId, ActionPrincipal actor)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentNullException.ThrowIfNull(actor);
        TenantId = tenantId;
        Actor = actor;
    }

    /// <summary>Tenant of the authenticated caller.</summary>
    public string TenantId { get; }

    /// <summary>Authenticated caller.</summary>
    public ActionPrincipal Actor { get; }
}
