using System.Runtime.CompilerServices;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Identity;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.MCP;

/// <summary>
/// MCP tool for ontology write operations.
/// Routes action requests to IActionDispatcher with ActionContext.
/// </summary>
public sealed class OntologyActionTool
{
    /// <summary>
    /// Maximum number of objects one batch action (no <c>objectId</c>) dispatches to.
    /// A batch whose object set is larger is refused before any dispatch; narrow it
    /// with a filter or target objects one <c>objectId</c> at a time.
    /// </summary>
    public const int MaxBatchSize = 100;

    private static readonly ConditionalWeakTable<OntologyGraph, Dictionary<string, string>> DomainByTypeCache = new();

    private readonly OntologyGraph _graph;
    private readonly IActionDispatcher _actionDispatcher;
    private readonly IObjectSetProvider _objectSetProvider;
    private readonly ILogger<OntologyActionTool> _logger;
    private readonly IActionConfirmationVerifier? _confirmationVerifier;

    internal bool RequireDescriptorIdentity { get; init; }

    /// <summary>
    /// Initializes a new instance of the <see cref="OntologyActionTool"/> class.
    /// </summary>
    public OntologyActionTool(
        OntologyGraph graph,
        IActionDispatcher actionDispatcher,
        IObjectSetProvider objectSetProvider)
        : this(graph, actionDispatcher, objectSetProvider, NullLogger<OntologyActionTool>.Instance)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OntologyActionTool"/> class with logging.
    /// </summary>
    public OntologyActionTool(
        OntologyGraph graph,
        IActionDispatcher actionDispatcher,
        IObjectSetProvider objectSetProvider,
        ILogger<OntologyActionTool> logger)
        : this(graph, actionDispatcher, objectSetProvider, logger, confirmationVerifier: null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="OntologyActionTool"/> class with logging
    /// and a server-side confirmation check for actions that require confirmation.
    /// </summary>
    /// <param name="graph">The authoritative ontology graph.</param>
    /// <param name="actionDispatcher">The dispatcher that runs authorized actions.</param>
    /// <param name="objectSetProvider">The provider batch actions read their targets from.</param>
    /// <param name="logger">The logger for batch dispatch failures.</param>
    /// <param name="confirmationVerifier">
    /// The server-side confirmation check. When <see langword="null"/>, every action whose
    /// descriptor requires confirmation is refused.
    /// </param>
    public OntologyActionTool(
        OntologyGraph graph,
        IActionDispatcher actionDispatcher,
        IObjectSetProvider objectSetProvider,
        ILogger<OntologyActionTool> logger,
        IActionConfirmationVerifier? confirmationVerifier)
    {
        _graph = graph;
        _actionDispatcher = actionDispatcher;
        _objectSetProvider = objectSetProvider;
        _logger = logger;
        _confirmationVerifier = confirmationVerifier;
    }

    // Safe: resolvedDomain is non-null here because objectTypeDescriptor is non-null,
    // which requires resolvedDomain to be non-null (null resolvedDomain yields null descriptor).

    /// <summary>
    /// Executes an action on a single object or a filtered set of objects.
    /// </summary>
    public async Task<ActionToolResult> ExecuteAsync(
        ActionPrincipal? principal,
        string objectType,
        string action,
        object request,
        string? domain = null,
        string? objectId = null,
        string? filter = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(objectType);
        ArgumentException.ThrowIfNullOrWhiteSpace(action);

        if (principal is null)
        {
            return new ActionToolResult(
                [new ActionResult(false, Error: "An authenticated action principal is required.")],
                CurrentMeta());
        }

        var resolvedDomain = domain ?? ResolveDomain(objectType);

        var objectTypeDescriptor = resolvedDomain is not null
            ? _graph.GetObjectType(resolvedDomain, objectType)
            : null;

        if (objectTypeDescriptor is null)
        {
            var availableDomains = string.Join(", ", _graph.Domains.Select(d => d.DomainName));
            return new ActionToolResult(
                [
                    new ActionResult(false, Error: $"Object type '{objectType}' not found in domain '{resolvedDomain ?? "any"}'. Available domains: [{availableDomains}]"),
                ],
                CurrentMeta());
        }

        ActionDescriptor? actionDescriptor = null;
        for (var i = 0; i < objectTypeDescriptor.Actions.Count; i++)
        {
            if (!string.Equals(objectTypeDescriptor.Actions[i].Name, action, StringComparison.Ordinal))
            {
                continue;
            }

            actionDescriptor = objectTypeDescriptor.Actions[i];
            break;
        }

        if (actionDescriptor is null)
        {
            var availableActions = string.Join(", ", objectTypeDescriptor.Actions.Select(a => a.Name));
            return new ActionToolResult(
                [
                    new ActionResult(false, Error: $"Action '{action}' not found on object type '{objectType}'. Available actions: [{availableActions}]"),
                ],
                CurrentMeta());
        }

        var validDomain = resolvedDomain!;

        if (actionDescriptor.RequiresConfirmation && _confirmationVerifier is null)
        {
            return new ActionToolResult([ConfirmationRequired(actionDescriptor, objectType)], CurrentMeta());
        }

        if (objectId is not null)
        {
            return await DispatchSingleAsync(
                    principal,
                    validDomain,
                    objectType,
                    objectId,
                    actionDescriptor,
                    request,
                    cancellationToken);
        }

        return await DispatchBatchAsync(
                principal,
                validDomain,
                objectType,
                actionDescriptor,
                request,
                filter,
                cancellationToken);
    }

    private async Task<ActionToolResult> DispatchSingleAsync(
        ActionPrincipal principal,
        string domain,
        string objectType,
        string objectId,
        ActionDescriptor action,
        object request,
        CancellationToken cancellationToken)
    {
        var context = new ActionContext(principal, domain, objectType, objectId, action.Name)
        {
            ActionDescriptor = action,
        };
        if (!await IsConfirmedAsync(context, cancellationToken))
        {
            return new ActionToolResult([ConfirmationRequired(action, objectType)], CurrentMeta());
        }

        var result = await _actionDispatcher.DispatchAsync(context, request, cancellationToken);
        return new ActionToolResult([result], CurrentMeta());
    }

    private ResponseMeta CurrentMeta() => ResponseMeta.ForGraph(_graph);

    // The context passed to the verifier is the same instance that is dispatched, so the
    // confirmed principal, action and object are the ones the dispatcher acts on.
    private async ValueTask<bool> IsConfirmedAsync(ActionContext context, CancellationToken cancellationToken)
    {
        if (context.ActionDescriptor?.RequiresConfirmation is not true)
        {
            return true;
        }

        return _confirmationVerifier is not null
            && await _confirmationVerifier.IsConfirmedAsync(context, cancellationToken);
    }

    private static ActionResult ConfirmationRequired(ActionDescriptor action, string objectType) => new(
        false,
        Error: $"Action '{action.Name}' on '{objectType}' requires a server-side confirmation that this call does not have.");

    // The MCP protocol passes the ontology descriptor name as the objectType parameter,
    // which is exactly what RootExpression needs to dispatch against the correct descriptor
    // partition when the same CLR type is registered under multiple names. See D2 tests in
    // OntologyActionToolTests.ExecuteAsync_BatchWithExplicitDescriptorName_*.
    //
    // Read one object past the limit so an oversized batch is refused whole rather
    // than dispatched to an arbitrary subset.
    private async Task<ActionToolResult> DispatchBatchAsync(
        ActionPrincipal principal,
        string domain,
        string objectType,
        ActionDescriptor action,
        object request,
        string? filter,
        CancellationToken cancellationToken)
    {
        var clrType = _graph.GetObjectType(domain, objectType)?.ClrType ?? typeof(object);
        ObjectSetExpression expression = new RootExpression(clrType, objectType);

        if (filter is not null)
        {
            expression = new RawFilterExpression(expression, filter);
        }

        var paged = new PageExpression(expression, offset: 0, limit: MaxBatchSize + 1);
        var queryResult = await _objectSetProvider.ExecuteAsync<object>(paged, cancellationToken);
        if (queryResult.Items.Count > MaxBatchSize)
        {
            return new ActionToolResult(
                [
                    new ActionResult(false, Error: $"Batch action '{action.Name}' on '{objectType}' matches more than {MaxBatchSize} objects; narrow the filter or dispatch by objectId."),
                ],
                CurrentMeta());
        }

        var descriptor = _graph.GetObjectType(domain, objectType);
        if (!TryResolveBatchObjectIds(descriptor, queryResult.Items, out var objectIds))
        {
            return new ActionToolResult([new ActionResult(false, Error: "Action target identity unavailable.")], CurrentMeta());
        }

        var contexts = new List<ActionContext>(objectIds.Length);
        foreach (var itemId in objectIds)
        {
            var context = new ActionContext(principal, domain, objectType, itemId, action.Name)
            {
                ActionDescriptor = action,
            };
            if (!await IsConfirmedAsync(context, cancellationToken))
            {
                return new ActionToolResult([ConfirmationRequired(action, objectType)], CurrentMeta());
            }

            contexts.Add(context);
        }

        var results = new List<ActionResult>(contexts.Count);
        foreach (var context in contexts)
        {
            var itemId = context.ObjectId;
            try
            {
                var actionResult = await _actionDispatcher.DispatchAsync(context, request, cancellationToken);
                results.Add(actionResult);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Action dispatch failed for item '{ItemId}' of type '{ObjectType}'", itemId, objectType);
                results.Add(new ActionResult(false, Error: $"Dispatch failed for '{itemId}': {ex.Message}"));
            }
        }

        return new ActionToolResult(results, CurrentMeta());
    }

    private bool TryResolveBatchObjectIds(
        ObjectTypeDescriptor? descriptor,
        IReadOnlyList<object> items,
        out string[] objectIds)
    {
        if (!this.RequireDescriptorIdentity)
        {
            objectIds = new string[items.Count];
            for (var i = 0; i < items.Count; i++)
            {
                objectIds[i] = items[i]?.ToString() ?? string.Empty;
            }

            return true;
        }

        if (descriptor is null)
        {
            objectIds = [];
            return false;
        }

        return TryProjectDescriptorIds(descriptor, items, out objectIds);
    }

    private static bool TryProjectDescriptorIds(
        ObjectTypeDescriptor descriptor,
        IReadOnlyList<object> items,
        out string[] objectIds)
    {
        var projector = new ObjectIdentityProjector();
        var projected = new string[items.Count];
        try
        {
            for (var i = 0; i < items.Count; i++)
            {
                projected[i] = projector.ProjectId(descriptor, items[i]);
            }

            objectIds = projected;
            return true;
        }
        catch (Exception error) when (error is MissingIdAccessorException or NullKeyValueException)
        {
            objectIds = [];
            return false;
        }
    }

    private string? ResolveDomain(string objectType) =>
        DomainByTypeCache.GetValue(_graph, BuildDomainByTypeMap).GetValueOrDefault(objectType);

    private static Dictionary<string, string> BuildDomainByTypeMap(OntologyGraph graph)
    {
        var map = new Dictionary<string, string>(graph.ObjectTypes.Count, StringComparer.Ordinal);
        for (var d = 0; d < graph.Domains.Count; d++)
        {
            var domain = graph.Domains[d];
            for (var i = 0; i < domain.ObjectTypes.Count; i++)
            {
                map.TryAdd(domain.ObjectTypes[i].Name, domain.DomainName);
            }
        }

        return map;
    }
}
