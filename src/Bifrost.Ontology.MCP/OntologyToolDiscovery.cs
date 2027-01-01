using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text;

using Bifrost.Contracts.Generated;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.MCP.Internal;

namespace Bifrost.Ontology.MCP;

/// <summary>
/// Discovers and enriches MCP tool descriptors from the ontology graph.
/// </summary>
public sealed class OntologyToolDiscovery
{
    private static readonly ConditionalWeakTable<OntologyGraph, IReadOnlyList<OntologyToolDescriptor>> DiscoveredToolsCache = new();
    private readonly OntologyGraph _graph;

    public OntologyToolDiscovery(OntologyGraph graph)
    {
        _graph = graph;
    }

    /// <summary>
    /// Discovers the four ontology MCP tools, enriched with semantic metadata from the graph.
    /// </summary>
    /// <remarks>
    /// Reflective schema generation via JsonSchemaExporter requires unreferenced code
    /// and dynamic code; consumers calling Discover() from trim/AOT-published projects
    /// will see IL2026/IL3050 warnings. Suppress at call site or precompute schemas.
    /// </remarks>
    [RequiresUnreferencedCode("OutputSchema generation reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("OutputSchema generation may require runtime code generation.")]
    public IReadOnlyList<OntologyToolDescriptor> Discover() =>
        DiscoveredToolsCache.GetValue(_graph, BuildDescriptorsForGraph);

    [RequiresUnreferencedCode("OutputSchema generation reflects over result-record types; not safe under trimming.")]
    [RequiresDynamicCode("OutputSchema generation may require runtime code generation.")]
    private static IReadOnlyList<OntologyToolDescriptor> BuildDescriptorsForGraph(OntologyGraph graph)
    {
        var domainCount = graph.Domains.Count;
        string domainNames;
        if (domainCount == 0)
        {
            domainNames = string.Empty;
        }
        else if (domainCount == 1)
        {
            domainNames = graph.Domains[0].DomainName;
        }
        else
        {
            var names = new string[domainCount];
            for (var i = 0; i < domainCount; i++)
            {
                names[i] = graph.Domains[i].DomainName;
            }

            domainNames = string.Join(", ", names);
        }

        var objectTypeCount = graph.ObjectTypes.Count;
        var constraintSummaries = BuildConstraintSummaries(graph);
        var actionSemantics = BuildActionSemantics(graph);

        return
        [
            BuildExploreDescriptor(domainNames, objectTypeCount),
            BuildQueryDescriptor(domainNames, objectTypeCount),
            BuildActionDescriptor(domainNames, objectTypeCount, constraintSummaries, actionSemantics),
            BuildValidateDescriptor(domainNames, objectTypeCount),
        ];
    }

    [RequiresUnreferencedCode("OutputSchema generation reflects over ExploreResult.")]
    [RequiresDynamicCode("OutputSchema generation may require runtime code generation.")]
    private static OntologyToolDescriptor BuildExploreDescriptor(string domainNames, int objectTypeCount) =>
        new(
            "ontology_explore",
            BuildExploreDescription(domainNames, objectTypeCount))
        {
            Title = "Explore Ontology Schema",
            OutputSchema = JsonSchemaHelper.JsonSchemaFor<ExploreResult>(),
            Annotations = new ToolAnnotations(
                ReadOnlyHint: true,
                DestructiveHint: false,
                IdempotentHint: true,
                OpenWorldHint: false),
        };

    // QueryResultUnion's [JsonPolymorphic] attributes drive a oneOf schema
    // covering both QueryResult ("filter") and SemanticQueryResult ("semantic").
    // JsonSchemaForUnion validates polymorphism and asserts the rewrite produced
    // a top-level oneOf, so a JsonSchemaExporter output-shape regression fails loudly.
    [RequiresUnreferencedCode("OutputSchema generation reflects over QueryResultUnion.")]
    [RequiresDynamicCode("OutputSchema generation may require runtime code generation.")]
    private static OntologyToolDescriptor BuildQueryDescriptor(string domainNames, int objectTypeCount) =>
        new(
            "ontology_query",
            BuildQueryDescription(domainNames, objectTypeCount))
        {
            Title = "Query Ontology Objects",
            OutputSchema = JsonSchemaHelper.JsonSchemaForUnion<QueryResultUnion>(),
            Annotations = new ToolAnnotations(
                ReadOnlyHint: true,
                DestructiveHint: false,
                IdempotentHint: true,
                OpenWorldHint: false),
        };

    [RequiresUnreferencedCode("OutputSchema generation reflects over ActionToolResult.")]
    [RequiresDynamicCode("OutputSchema generation may require runtime code generation.")]
    private static OntologyToolDescriptor BuildActionDescriptor(
        string domainNames,
        int objectTypeCount,
        IReadOnlyList<ActionConstraintSummary> constraintSummaries,
        IReadOnlyList<ActionSemanticSummary> actionSemantics) =>
        new(
            "ontology_action",
            BuildActionDescription(domainNames, objectTypeCount, constraintSummaries))
        {
            Title = "Execute Ontology Action",
            OutputSchema = JsonSchemaHelper.JsonSchemaFor<ActionToolResult>(),
            Annotations = new ToolAnnotations(
                ReadOnlyHint: false,
                DestructiveHint: true,
                IdempotentHint: false,
                OpenWorldHint: false),
            ConstraintSummaries = constraintSummaries,
            ActionSemantics = actionSemantics,
        };

    [RequiresUnreferencedCode("OutputSchema generation reflects over ValidationVerdict.")]
    [RequiresDynamicCode("OutputSchema generation may require runtime code generation.")]
    private static OntologyToolDescriptor BuildValidateDescriptor(string domainNames, int objectTypeCount) =>
        new(
            "ontology_validate",
            BuildValidateDescription(domainNames, objectTypeCount))
        {
            Title = "Validate design intent",
            OutputSchema = JsonSchemaHelper.JsonSchemaFor<ValidationVerdict>(),
            Annotations = new ToolAnnotations(
                ReadOnlyHint: true,
                DestructiveHint: false,
                IdempotentHint: true,
                OpenWorldHint: false),
        };

    private static IReadOnlyList<ActionConstraintSummary> BuildConstraintSummaries(OntologyGraph graph)
    {
        var summaries = new List<ActionConstraintSummary>();

        foreach (var objectType in graph.ObjectTypes)
        {
            foreach (var action in objectType.Actions)
            {
                if (action.Preconditions.Count == 0)
                {
                    continue;
                }

                summaries.Add(BuildConstraintSummary(objectType.Name, action));
            }
        }

        return summaries.AsReadOnly();
    }

    private static ActionConstraintSummary BuildConstraintSummary(string objectTypeName, ActionDescriptor action)
    {
        var preCount = action.Preconditions.Count;
        var hardCount = 0;
        var softCount = 0;
        var descriptions = new string[preCount];
        for (var i = 0; i < preCount; i++)
        {
            var pre = action.Preconditions[i];
            if (pre.Strength == ConstraintStrength.Hard)
            {
                hardCount++;
            }
            else if (pre.Strength == ConstraintStrength.Soft)
            {
                softCount++;
            }

            descriptions[i] = pre.Description;
        }

        return new ActionConstraintSummary(
            objectTypeName,
            action.Name,
            hardCount,
            softCount,
            descriptions);
    }

    private static IReadOnlyList<ActionSemanticSummary> BuildActionSemantics(OntologyGraph graph)
    {
        var totalActions = 0;
        for (var i = 0; i < graph.ObjectTypes.Count; i++)
        {
            totalActions += graph.ObjectTypes[i].Actions.Count;
        }

        if (totalActions == 0)
        {
            return [];
        }

        var semantics = new List<ActionSemanticSummary>(totalActions);
        for (var i = 0; i < graph.ObjectTypes.Count; i++)
        {
            var objectType = graph.ObjectTypes[i];
            for (var j = 0; j < objectType.Actions.Count; j++)
            {
                semantics.Add(BuildActionSemanticSummary(objectType, objectType.Actions[j]));
            }
        }

        return semantics.AsReadOnly();
    }

    private static ActionSemanticSummary BuildActionSemanticSummary(
        ObjectTypeDescriptor objectType,
        ActionDescriptor action)
    {
        var requiresBuilder = ImmutableArray.CreateBuilder<ActionRequirementV1>(action.Preconditions.Count);
        for (var p = 0; p < action.Preconditions.Count; p++)
        {
            requiresBuilder.Add(ActionPredicateContractProjection.Requirement(action.Preconditions[p]));
        }

        var ensuresBuilder = ImmutableArray.CreateBuilder<ActionGuaranteeV1>(action.Ensures.Count);
        for (var e = 0; e < action.Ensures.Count; e++)
        {
            ensuresBuilder.Add(ActionPredicateContractProjection.Guarantee(action.Ensures[e]));
        }

        return new ActionSemanticSummary(
            objectType.DomainName,
            objectType.Name,
            action.Name,
            new ToolAnnotations(
                ReadOnlyHint: action.IsReadOnly,
                DestructiveHint: !action.IsReadOnly,
                IdempotentHint: action.Idempotent,
                OpenWorldHint: false),
            ActionPredicateContractProjection.MandatoryRelations(action.Preconditions),
            action.RequiredAuthority,
            action.AllowedClients,
            action.RequiresConfirmation,
            action.TouchedResources,
            action.CompensatingActionName)
        {
            Requires = requiresBuilder.MoveToImmutable(),
            Ensures = ensuresBuilder.MoveToImmutable(),
        };
    }

    private static string BuildExploreDescription(string domainNames, int objectTypeCount)
    {
        var sb = new StringBuilder();
        sb.Append("Explore the ontology schema. ");
        sb.Append($"Domains: {domainNames}. ");
        sb.Append($"{objectTypeCount} object type(s) available. ");
        sb.Append("Scopes: domains, objectTypes, actions, links, associations, interfaces, events, workflowChains, vectorProperties.");
        return sb.ToString();
    }

    private static string BuildQueryDescription(string domainNames, int objectTypeCount)
    {
        var sb = new StringBuilder();
        sb.Append("Query ontology objects. ");
        sb.Append($"Domains: {domainNames}. ");
        sb.Append($"{objectTypeCount} object type(s) available. ");
        sb.Append("Supports filter, traverseLink, interface narrowing, include, and semantic search (semanticQuery, topK, minRelevance, distanceMetric). ");
        sb.Append($"Structural queries return up to {OntologyQueryTool.MaxPageSize} objects per page. Pass nextCursor back as cursor to continue, for up to {OntologyQueryTool.MaxPageCount} pages; narrow the filter to reach further.");
        return sb.ToString();
    }

    private static string BuildValidateDescription(string domainNames, int objectTypeCount)
    {
        var sb = new StringBuilder();
        sb.Append("Validate a design intent against the ontology graph. ");
        sb.Append($"Domains: {domainNames}. ");
        sb.Append($"{objectTypeCount} object type(s) available. ");
        sb.Append("Returns hard violations, soft warnings, blast radius, pattern violations, and (optional) coverage report.");
        return sb.ToString();
    }

    private static string BuildActionDescription(
        string domainNames,
        int objectTypeCount,
        IReadOnlyList<ActionConstraintSummary> constraintSummaries)
    {
        var sb = new StringBuilder();
        sb.Append("Execute ontology actions. ");
        sb.Append($"Domains: {domainNames}. ");
        sb.Append($"{objectTypeCount} object type(s) available. ");
        sb.Append("Dispatches actions to objects by type and optional filter.");

        if (constraintSummaries.Count > 0)
        {
            var actionCount = constraintSummaries.Count;
            var typeCount = constraintSummaries.Select(s => s.ObjectTypeName).Distinct().Count();
            var totalConstraints = constraintSummaries.Sum(s => s.HardConstraintCount + s.SoftConstraintCount);
            sb.Append($" {actionCount} action(s) across {typeCount} type(s) with {totalConstraints} constraint rule(s).");
        }

        return sb.ToString();
    }
}
