using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Actions;

/// <summary>
/// Resolves action contracts and authoritative facts at the dispatch boundary,
/// then fails closed for hard requirements that are false or unknown.
/// </summary>
internal sealed class ActionPreconditionAuthorizationActionDispatcher : IActionDispatcher
{
    private readonly IActionDispatcher inner;
    private readonly OntologyGraph graph;
    private readonly IActionFactResolver? factResolver;
    private readonly ActionPredicateEvaluator predicateEvaluator;
    private readonly ILogger logger;
    private readonly bool reportSoftConstraints;

    internal ActionPreconditionAuthorizationActionDispatcher(
        IActionDispatcher inner,
        OntologyGraph graph,
        IActionFactResolver? factResolver,
        IActionRelationResolver? relationResolver,
        IEnumerable<ICustomActionPredicateEvaluator>? customEvaluators,
        ILogger? logger = null,
        bool reportSoftConstraints = false)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(graph);

        this.inner = inner;
        this.graph = graph;
        this.factResolver = factResolver;
        this.logger = logger ?? NullLogger.Instance;
        this.reportSoftConstraints = reportSoftConstraints;
        predicateEvaluator = new ActionPredicateEvaluator(
            relationResolver,
            customEvaluators,
            this.logger);
    }

    public async Task<ActionResult> DispatchAsync(
        ActionContext context,
        object request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(request);

        var descriptor = ResolveAction(context);
        if (descriptor is null ||
            (context.ActionDescriptor is not null && !ReferenceEquals(context.ActionDescriptor, descriptor)))
        {
            return DeniedUnknownAction(context);
        }

        var authorizedContext = ReferenceEquals(descriptor, context.ActionDescriptor)
            ? context
            : context with { ActionDescriptor = descriptor };
        var preconditions = descriptor.Preconditions;
        if (preconditions.Count == 0)
        {
            return await inner.DispatchAsync(authorizedContext, request, cancellationToken);
        }

        var enforceAll = context.Options?.EnforcePreconditions ?? true;
        var hasApplicable = false;
        var needsFacts = false;
        var needsAsyncSession = false;
        for (var i = 0; i < preconditions.Count; i++)
        {
            var candidate = preconditions[i];
            var isEnforcedHard = candidate.Strength == ConstraintStrength.Hard
                && (enforceAll || candidate.Predicate.ContainsRelation);
            var isAdvisoryHard = reportSoftConstraints
                && candidate.Strength == ConstraintStrength.Hard
                && !enforceAll
                && !candidate.Predicate.ContainsRelation;
            var isReportableSoft = reportSoftConstraints
                && candidate.Strength == ConstraintStrength.Soft;
            if (!isEnforcedHard && !isAdvisoryHard && !isReportableSoft)
            {
                continue;
            }

            hasApplicable = true;
            if (!needsFacts && RequiresTargetFacts(candidate.Predicate))
            {
                needsFacts = true;
            }

            if (!needsAsyncSession && (candidate.Predicate.ContainsCustom || candidate.Predicate.ContainsRelation))
            {
                needsAsyncSession = true;
            }
        }

        if (!hasApplicable)
        {
            return await inner.DispatchAsync(authorizedContext, request, cancellationToken);
        }

        var facts = needsFacts
            ? await ResolveAuthoritativeFactsAsync(authorizedContext, cancellationToken)
            : ActionFacts.Empty;

        List<ConstraintEvaluation>? enforcedHardViolations = null;
        List<ConstraintEvaluation>? advisoryHardViolations = null;
        List<ConstraintEvaluation>? softViolations = null;

        if (!needsAsyncSession)
        {
            cancellationToken.ThrowIfCancellationRequested();
            (enforcedHardViolations, advisoryHardViolations, softViolations) =
                this.EvaluatePreconditionsLocally(preconditions, facts, enforceAll);
        }
        else
        {
            (enforcedHardViolations, advisoryHardViolations, softViolations) =
                await this.EvaluatePreconditionsAsync(preconditions, facts, authorizedContext, request, enforceAll, cancellationToken);
        }

        if (enforcedHardViolations is { Count: > 0 })
        {
            if (advisoryHardViolations is { Count: > 0 })
            {
                enforcedHardViolations.AddRange(advisoryHardViolations);
            }

            return new ActionResult(
                false,
                Error: $"Action '{descriptor.Name}' was denied because one or more hard requirements were unsatisfied or indeterminate.",
                Violations: new ConstraintViolationReport(
                    descriptor.Name,
                    enforcedHardViolations.AsReadOnly(),
                    softViolations is { Count: > 0 } ? softViolations.AsReadOnly() : [],
                    SuggestedCorrection: null));
        }

        var result = await inner.DispatchAsync(authorizedContext, request, cancellationToken);
        if (result.Violations is not null ||
            (advisoryHardViolations is null && softViolations is null))
        {
            return result;
        }

        return result with
        {
            Violations = new ConstraintViolationReport(
                descriptor.Name,
                advisoryHardViolations is { Count: > 0 } ? advisoryHardViolations.AsReadOnly() : [],
                softViolations is { Count: > 0 } ? softViolations.AsReadOnly() : [],
                SuggestedCorrection: null),
        };
    }

    private (
        List<ConstraintEvaluation>? EnforcedHard,
        List<ConstraintEvaluation>? AdvisoryHard,
        List<ConstraintEvaluation>? Soft) EvaluatePreconditionsLocally(
        IReadOnlyList<ActionPrecondition> preconditions,
        ActionFacts facts,
        bool enforceAll)
    {
        List<ConstraintEvaluation>? enforcedHard = null;
        List<ConstraintEvaluation>? advisoryHard = null;
        List<ConstraintEvaluation>? soft = null;
        for (var i = 0; i < preconditions.Count; i++)
        {
            this.EvaluateOneLocal(preconditions[i], facts, enforceAll, ref enforcedHard, ref advisoryHard, ref soft);
        }

        return (enforcedHard, advisoryHard, soft);
    }

    private void EvaluateOneLocal(
        ActionPrecondition precondition,
        ActionFacts facts,
        bool enforceAll,
        ref List<ConstraintEvaluation>? enforcedHard,
        ref List<ConstraintEvaluation>? advisoryHard,
        ref List<ConstraintEvaluation>? soft)
    {
        if (precondition.Strength == ConstraintStrength.Hard && enforceAll)
        {
            enforcedHard = EvaluateSingleConstraintLocal(precondition, predicateEvaluator, facts, enforcedHard);
        }
        else if (precondition.Strength == ConstraintStrength.Hard && reportSoftConstraints)
        {
            advisoryHard = EvaluateSingleConstraintLocal(precondition, predicateEvaluator, facts, advisoryHard);
        }
        else if (reportSoftConstraints && precondition.Strength == ConstraintStrength.Soft)
        {
            soft = EvaluateSingleConstraintLocal(precondition, predicateEvaluator, facts, soft);
        }
    }

    private async ValueTask<(
        List<ConstraintEvaluation>? EnforcedHard,
        List<ConstraintEvaluation>? AdvisoryHard,
        List<ConstraintEvaluation>? Soft)> EvaluatePreconditionsAsync(
        IReadOnlyList<ActionPrecondition> preconditions,
        ActionFacts facts,
        ActionContext authorizedContext,
        object request,
        bool enforceAll,
        CancellationToken cancellationToken)
    {
        List<ConstraintEvaluation>? enforcedHard = null;
        List<ConstraintEvaluation>? advisoryHard = null;
        List<ConstraintEvaluation>? soft = null;
        var evaluation = predicateEvaluator.BeginEvaluation(facts, authorizedContext, request);
        for (var i = 0; i < preconditions.Count; i++)
        {
            var precondition = preconditions[i];
            if (precondition.Strength == ConstraintStrength.Hard && (enforceAll || precondition.Predicate.ContainsRelation))
            {
                enforcedHard = await EvaluateSingleConstraintAsync(precondition, evaluation, enforcedHard, cancellationToken);
            }
            else if (precondition.Strength == ConstraintStrength.Hard && reportSoftConstraints)
            {
                advisoryHard = await EvaluateSingleConstraintAsync(precondition, evaluation, advisoryHard, cancellationToken);
            }
            else if (reportSoftConstraints && precondition.Strength == ConstraintStrength.Soft)
            {
                soft = await EvaluateSingleConstraintAsync(precondition, evaluation, soft, cancellationToken);
            }
        }

        return (enforcedHard, advisoryHard, soft);
    }

    private static List<ConstraintEvaluation>? EvaluateSingleConstraintLocal(
        ActionPrecondition precondition,
        ActionPredicateEvaluator evaluator,
        ActionFacts facts,
        List<ConstraintEvaluation>? violations)
    {
        var truthValue = evaluator.Evaluate(precondition.Predicate, facts);
        return RecordConstraintOutcome(precondition, truthValue, violations);
    }

    private static async ValueTask<List<ConstraintEvaluation>?> EvaluateSingleConstraintAsync(
        ActionPrecondition precondition,
        ActionPredicateEvaluator.EvaluationSession evaluation,
        List<ConstraintEvaluation>? violations,
        CancellationToken cancellationToken)
    {
        var truthValue = await evaluation.EvaluateAsync(
            precondition.Predicate,
            cancellationToken);
        return RecordConstraintOutcome(precondition, truthValue, violations);
    }

    private static List<ConstraintEvaluation>? RecordConstraintOutcome(
        ActionPrecondition precondition,
        PredicateTruthValue truthValue,
        List<ConstraintEvaluation>? violations)
    {
        if (truthValue == PredicateTruthValue.Satisfied)
        {
            return violations;
        }

        violations ??= new List<ConstraintEvaluation>();
        violations.Add(new ConstraintEvaluation(
            precondition,
            truthValue,
            precondition.Strength,
            truthValue == PredicateTruthValue.Unsatisfied
                ? $"Requirement '{precondition.Expression}' is not satisfied."
                : $"Could not determine whether requirement '{precondition.Expression}' is satisfied from authoritative facts.",
            BuildExpectedShape(precondition.Predicate)));
        return violations;
    }

    private async ValueTask<ActionFacts> ResolveAuthoritativeFactsAsync(
        ActionContext context,
        CancellationToken cancellationToken)
    {
        if (factResolver is null)
        {
            logger.LogWarning(
                "Action fact resolver is not registered for {Domain}/{ObjectType}/{ActionName}; target facts are indeterminate.",
                context.Domain,
                context.ObjectType,
                context.ActionName);
            return ActionFacts.Empty;
        }

        try
        {
            var facts = await factResolver.ResolveAsync(context, cancellationToken);
            if (facts is not null)
            {
                return facts;
            }

            logger.LogWarning(
                "Action fact resolver returned no facts for {Domain}/{ObjectType}/{ObjectId}/{ActionName}; target facts are indeterminate.",
                context.Domain,
                context.ObjectType,
                context.ObjectId,
                context.ActionName);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            logger.LogWarning(
                exception,
                "Action fact resolver failed for {Domain}/{ObjectType}/{ObjectId}/{ActionName}; target facts are indeterminate.",
                context.Domain,
                context.ObjectType,
                context.ObjectId,
                context.ActionName);
        }

        return ActionFacts.Empty;
    }

    private static bool RequiresTargetFacts(ActionPredicate predicate) => predicate switch
    {
        PropertyComparisonPredicate or LinkExistsPredicate => true,
        CustomPredicate custom => custom.ReadSet.Any(resource =>
            resource.Kind is ActionResourceKind.Property or ActionResourceKind.Link),
        AllPredicate all => all.Operands.Any(RequiresTargetFacts),
        AnyPredicate any => any.Operands.Any(RequiresTargetFacts),
        NotPredicate not => RequiresTargetFacts(not.Operand),
        _ => false,
    };

    private static IReadOnlyDictionary<string, object?>? BuildExpectedShape(ActionPredicate predicate) =>
        predicate switch
        {
            PropertyComparisonPredicate comparison => new Dictionary<string, object?>
            {
                [comparison.PropertyReference.Name] = comparison.Value,
            },
            LinkExistsPredicate link => new Dictionary<string, object?> { [link.LinkName] = true },
            _ => null,
        };

    private ActionDescriptor? ResolveAction(ActionContext context)
    {
        var objectType = graph.GetObjectType(context.Domain, context.ObjectType);
        if (objectType is null)
        {
            return null;
        }

        var actions = objectType.Actions;
        for (var i = 0; i < actions.Count; i++)
        {
            var candidate = actions[i];
            if (string.Equals(candidate.Name, context.ActionName, StringComparison.Ordinal))
            {
                return candidate;
            }
        }

        return null;
    }

    private static ActionResult DeniedUnknownAction(ActionContext context) => new(
        false,
        Error: $"Action '{context.Domain}/{context.ObjectType}/{context.ActionName}' is not present in the authoritative ontology graph.");
}
