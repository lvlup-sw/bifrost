using Bifrost.Ontology.Actions;

namespace Bifrost.Ontology.MCP;

/// <summary>
/// Server-side check that a person confirmed one dispatch of an action whose descriptor
/// sets <see cref="Descriptors.ActionDescriptor.RequiresConfirmation"/>.
/// </summary>
/// <remarks>
/// <see cref="OntologyActionTool"/> refuses every confirming action when no verifier is
/// supplied. The verifier receives the exact <see cref="ActionContext"/> the tool will
/// dispatch (principal, domain, object type, object id and action), and must decide from
/// state the server holds, never from the client-supplied request payload. A confirmation
/// should be bound to that principal, action and object, and consumed when it is honored.
/// </remarks>
public interface IActionConfirmationVerifier
{
    /// <summary>
    /// Returns <see langword="true"/> only when the server holds a confirmation for this
    /// principal, action and object.
    /// </summary>
    /// <param name="context">The context that will be dispatched if this returns <see langword="true"/>.</param>
    /// <param name="ct">Token used to cancel the check.</param>
    /// <returns>Whether the dispatch is confirmed.</returns>
    ValueTask<bool> IsConfirmedAsync(ActionContext context, CancellationToken cancellationToken = default);
}
