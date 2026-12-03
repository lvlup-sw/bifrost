using System.Linq.Expressions;
using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.Knowledge;

/// <summary>Supplies row visibility to the query engine.</summary>
public interface IKnowledgeAccessPolicy
{
    /// <summary>
    /// Returns a provider-translatable predicate that restricts rows to the tenant and
    /// actor. Return null when the authenticated scope cannot read the descriptor.
    /// </summary>
    Expression<Func<T, bool>>? ReadFilter<T>(KnowledgeScope scope, ActionSubject subject) where T : class;
}
