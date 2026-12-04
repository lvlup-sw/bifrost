using System.Collections.Immutable;

using Npgsql;

using Strategos.Ontology.Actions;
using Strategos.Ontology.Knowledge;

namespace Strategos.Ontology.Npgsql;

/// <summary>Binds the application's live authorization and action pipeline to the canonical PostgreSQL transaction.</summary>
public interface IPostgresScopedOntologyActionBinder
{
    /// <summary>Authorizes the tenant, actor, grant and exact target and returns a transaction-bound action pipeline.</summary>
    /// <remarks>
    /// Read the current authorities. Lock the grant against revocation and lock the target for writing
    /// until the transaction ends. Return null unless the complete binding is authorized. The returned
    /// pipeline must use this transaction for facts, relations and writes. Stage external effects through
    /// a durable outbox. The dispatcher owns commit and rollback.
    /// </remarks>
    ValueTask<PostgresScopedOntologyActionBinding?> BindAsync(NpgsqlTransaction transaction, KnowledgeScope scope, string grant,
        ActionContext context, CancellationToken cancellationToken);
}

/// <summary>The current actor authorities and application action pipeline within the active transaction.</summary>
public sealed record PostgresScopedOntologyActionBinding(ActionPrincipal Principal, IActionDispatcher Dispatcher);

/// <summary>Runs one scoped ontology mutation in the same PostgreSQL transaction as its live authorization.</summary>
public sealed class PostgresScopedOntologyActionDispatcher(
    NpgsqlDataSource dataSource, IPostgresScopedOntologyActionBinder binder) : IScopedOntologyActionDispatcher
{
    /// <inheritdoc/>
    public async Task<ActionResult> DispatchAsync(KnowledgeScope scope, string grant, ActionContext context, object request,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentException.ThrowIfNullOrWhiteSpace(grant);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(request);

        if (string.IsNullOrWhiteSpace(context.Domain) || string.IsNullOrWhiteSpace(context.ObjectType)
            || string.IsNullOrWhiteSpace(context.ObjectId) || string.IsNullOrWhiteSpace(context.ActionName)
            || !scope.Actor.GrantedAuthorities.Contains(grant, StringComparer.Ordinal))
        {
            return new(false, Error: "Action target unavailable.");
        }

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        var binding = await binder.BindAsync(transaction, scope, grant, context with { Principal = scope.Actor }, cancellationToken)
            .ConfigureAwait(false);
        if (binding is null || (binding.Principal.PrincipalType, binding.Principal.PrincipalId) != (scope.Actor.PrincipalType, scope.Actor.PrincipalId)
            || !binding.Principal.GrantedAuthorities.Contains(grant, StringComparer.Ordinal))
        {
            return new(false, Error: "Action target unavailable.");
        }

        var current = binding.Principal with
        {
            GrantedAuthorities = binding.Principal.GrantedAuthorities.Intersect(scope.Actor.GrantedAuthorities, StringComparer.Ordinal)
                .ToImmutableArray(),
        };
        var result = await binding.Dispatcher.DispatchAsync(context with { Principal = current }, request, cancellationToken).ConfigureAwait(false);
        if (result.IsSuccess)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await transaction.CommitAsync(CancellationToken.None).ConfigureAwait(false);
        }

        return result;
    }
}
