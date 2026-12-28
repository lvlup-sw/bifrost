using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Globalization;
using System.Linq;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;

// Also compiled into the netstandard2.0 generators, where ArgumentNullException.ThrowIfNull does not exist.
#pragma warning disable CA1510

namespace Bifrost.Ontology.ActionLogic;

internal enum LogicDecisionKind
{
    Satisfiable,
    Unsatisfiable,
    Opaque,
    Invalid,
}

internal sealed class LogicDecision
{
    internal LogicDecision(
        LogicDecisionKind kind,
        ImmutableArray<KeyValuePair<string, string>> witness = default,
        string? reason = null)
    {
        Kind = kind;
        Witness = witness.IsDefault ? ImmutableArray<KeyValuePair<string, string>>.Empty : witness;
        Reason = reason;
    }

    internal LogicDecisionKind Kind { get; }

    internal ImmutableArray<KeyValuePair<string, string>> Witness { get; }

    internal string? Reason { get; }
}

internal static class FiniteDomainSolver
{
    /// <summary>
    /// Upper bound, in stable-key characters, on the sub-formulas one
    /// <see cref="TryForget"/> call may copy. Stable keys spell out the whole
    /// tree, so this bounds the projected formula and the work spent on it.
    /// </summary>
    private const long MaxProjectionCost = 1L << 20;

    /// <summary>
    /// Upper bound on one satisfiability decision, in characters of the
    /// memoization keys its search builds plus a per-key overhead. The search
    /// learns clauses, but the problem stays exponential in the worst case, so
    /// without a bound a small formula can still force an unbounded search.
    /// </summary>
    private const long MaxSearchCost = 1L << 22;

    private const int SearchKeyOverhead = 32;

    /// <summary>
    /// A projected conjunct over at most this many joint domain cells is
    /// evaluated exhaustively, so tautologies and contradictions left by
    /// forgetting a resource do not reach the search as opaque structure.
    /// </summary>
    private const int MaxLocalSimplificationAssignments = 64;

    private const string ProjectionBudgetExceededReason =
        "Projecting the written resources out of the predicate exceeds the solver's expansion budget; "
        + "narrow the frame or split the predicate so each written resource constrains fewer clauses.";

    private const string SearchBudgetExceededReason =
        "The predicate exceeds the solver's search budget and cannot be decided at build time; "
        + "simplify the predicate or split the action.";

    internal static LogicDecision IsSatisfiable(
        LogicFormula formula,
        CancellationToken cancellationToken = default) =>
        DecideSatisfiability(
            formula,
            new SolverBudget(MaxSearchCost),
            cancellationToken,
            minimizeWitness: true);

    private static LogicDecision DecideSatisfiability(
        LogicFormula formula,
        SolverBudget budget,
        CancellationToken cancellationToken,
        bool minimizeWitness)
    {
        if (formula is null)
        {
            throw new ArgumentNullException(nameof(formula));
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (formula.ContainsOpaque)
        {
            return new LogicDecision(LogicDecisionKind.Opaque, reason: "The predicate contains an opaque custom term.");
        }

        if (!TryBuildDomains(formula, out var domains, out var reason, cancellationToken))
        {
            return new LogicDecision(LogicDecisionKind.Invalid, reason: reason);
        }

        var ordered = domains.Values
            .OrderBy(domain => domain.Resource.Key, StringComparer.Ordinal)
            .ToArray();
        if (ordered.Length == 0)
        {
            return EvaluateConstantFormula(formula, cancellationToken)
                ? new LogicDecision(LogicDecisionKind.Satisfiable)
                : new LogicDecision(LogicDecisionKind.Unsatisfiable);
        }

        var slotByKey = new Dictionary<string, int>(ordered.Length, StringComparer.Ordinal);
        for (var i = 0; i < ordered.Length; i++)
        {
            slotByKey.Add(ordered[i].Resource.Key, i);
        }

        int[]? witnessCells;
        FormulaDag formulaDag;
        try
        {
            formulaDag = new FormulaDag(formula, ordered, slotByKey, budget, cancellationToken);
            var solver = new LogicCdclSolver(
                formulaDag.Root,
                ordered,
                assertRootTrue: true,
                budget,
                cancellationToken);
            if (!solver.Solve(budget, cancellationToken, out witnessCells))
            {
                return new LogicDecision(LogicDecisionKind.Unsatisfiable);
            }
        }
        catch (SolverBudgetExceededException)
        {
            return new LogicDecision(LogicDecisionKind.Invalid, reason: SearchBudgetExceededReason);
        }

        var resolvedCells = witnessCells ?? throw new InvalidOperationException("Satisfiable CDCL decision must produce witness cells.");
        if (minimizeWitness)
        {
            MinimizeWitnessCdcl(formulaDag, ordered, resolvedCells, budget, cancellationToken);
        }

        var witnessBuilder = ImmutableArray.CreateBuilder<KeyValuePair<string, string>>(ordered.Length);
        for (var d = 0; d < ordered.Length; d++)
        {
            var cellIndex = resolvedCells[d];
            if (cellIndex >= 0)
            {
                witnessBuilder.Add(new KeyValuePair<string, string>(
                    ordered[d].Resource.Key,
                    ordered[d].Cells[cellIndex].Display));
            }
        }

        return new LogicDecision(
            LogicDecisionKind.Satisfiable,
            witnessBuilder.ToImmutable());
    }

    internal static LogicDecision Implies(
        LogicFormula antecedent,
        LogicFormula consequent,
        CancellationToken cancellationToken = default) =>
        IsSatisfiable(LogicFormula.All(antecedent, LogicFormula.Not(consequent)), cancellationToken);

    internal static bool TryNormalizeExactDecimal(string value, out string canonicalValue)
    {
        try
        {
            canonicalValue = ExactDecimal.Parse(value).ToString();
            return true;
        }
        catch (FormatException)
        {
            canonicalValue = null!;
            return false;
        }
    }

    /// <summary>
    /// Validates that every occurrence of a named resource uses one scalar
    /// domain across several formulas. This deliberately does not conjoin the
    /// formulas: requirements describe the pre-state and guarantees describe
    /// the post-state, so their values may differ when the resource is written,
    /// while its scalar metadata may not.
    /// </summary>
    internal static bool TryValidateResourceDomains(
        IEnumerable<LogicFormula> formulas,
        out string? failureReason,
        CancellationToken cancellationToken = default)
    {
        if (formulas is null)
        {
            throw new ArgumentNullException(nameof(formulas));
        }

        return TryBuildDomains(
            formulas,
            out _,
            out failureReason,
            cancellationToken);
    }

    // Existential projection distributes over the conjuncts that do not
    // mention the forgotten resource, so only the conjuncts that do are
    // copied once per domain cell. Copies that still compound are charged
    // against a fixed budget instead of being allocated without bound.
    internal static bool TryForget(
        LogicFormula formula,
        IEnumerable<string> resourceKeys,
        out LogicFormula projected,
        out string? failureReason,
        CancellationToken cancellationToken = default)
    {
        if (formula is null)
        {
            throw new ArgumentNullException(nameof(formula));
        }

        if (resourceKeys is null)
        {
            throw new ArgumentNullException(nameof(resourceKeys));
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (formula.ContainsOpaque)
        {
            projected = formula;
            failureReason = "Opaque predicates cannot be projected at build time.";
            return false;
        }

        projected = formula;
        var orderedKeys = resourceKeys
            .Where(key => !string.IsNullOrWhiteSpace(key))
            .Distinct(StringComparer.Ordinal)
            .OrderBy(key => key, StringComparer.Ordinal)
            .ToArray();
        if (orderedKeys.Length == 0)
        {
            failureReason = null;
            return true;
        }

        if (!TryBuildDomains(formula, out _, out failureReason, cancellationToken))
        {
            return false;
        }

        var pending = new HashSet<string>(orderedKeys, StringComparer.Ordinal);
        var conjuncts = new List<LogicFormula?>();
        var conjunctsByResource = new Dictionary<string, List<int>>(StringComparer.Ordinal);
        AddProjectionConjuncts(formula, conjuncts, conjunctsByResource, pending, cancellationToken);
        var budget = new SolverBudget(MaxProjectionCost);
        foreach (var resourceKey in orderedKeys)
        {
            cancellationToken.ThrowIfCancellationRequested();
            pending.Remove(resourceKey);
            if (!conjunctsByResource.TryGetValue(resourceKey, out var indexes))
            {
                continue;
            }

            conjunctsByResource.Remove(resourceKey);
            var dependent = TakeDependentConjuncts(conjuncts, indexes);

            var scope = LogicFormula.All(dependent);
            if (!TryBuildDomains(scope, out var domains, out failureReason, cancellationToken))
            {
                return false;
            }

            if (!domains.TryGetValue(resourceKey, out var domain))
            {
                AddProjectionConjuncts(scope, conjuncts, conjunctsByResource, pending, cancellationToken);
                continue;
            }

            if (!TryBuildProjectionAlternatives(scope, resourceKey, domain.Cells, budget, cancellationToken, out var alternatives))
            {
                projected = formula;
                failureReason = ProjectionBudgetExceededReason;
                return false;
            }

            AddProjectionConjuncts(
                SimplifyLocally(LogicFormula.Any(alternatives), budget, cancellationToken),
                conjuncts,
                conjunctsByResource,
                pending,
                cancellationToken);
        }

        projected = LogicFormula.All(conjuncts.OfType<LogicFormula>());
        failureReason = null;
        return true;
    }

    private static List<LogicFormula> TakeDependentConjuncts(List<LogicFormula?> conjuncts, List<int> indexes)
    {
        var dependent = new List<LogicFormula>(indexes.Count);
        foreach (var index in indexes)
        {
            if (conjuncts[index] is not { } conjunct)
            {
                continue;
            }

            dependent.Add(conjunct);
            conjuncts[index] = null;
        }

        return dependent;
    }

    private static bool TryBuildProjectionAlternatives(
        LogicFormula scope,
        string resourceKey,
        ImmutableArray<LogicCell> cells,
        SolverBudget budget,
        CancellationToken cancellationToken,
        out ImmutableArray<LogicFormula>.Builder alternatives)
    {
        alternatives = ImmutableArray.CreateBuilder<LogicFormula>(cells.Length);
        foreach (var cell in cells)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var alternative = SubstituteSingleWithinBudget(
                scope,
                resourceKey,
                cell,
                budget,
                cancellationToken);
            if (alternative is null)
            {
                return false;
            }

            alternatives.Add(alternative);
        }

        return true;
    }

    /// <summary>
    /// Replaces a formula over few joint domain cells by <see cref="LogicFormula.True"/>
    /// or <see cref="LogicFormula.False"/> when every assignment agrees, and
    /// otherwise returns it unchanged. Skipped when the budget cannot pay for it.
    /// </summary>
    private static LogicFormula SimplifyLocally(
        LogicFormula formula,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        if (formula.Kind is LogicFormulaKind.True or LogicFormulaKind.False
            || !TryBuildDomains(formula, out var domainsByKey, out _, cancellationToken))
        {
            return formula;
        }

        var domains = domainsByKey.Values
            .OrderBy(domain => domain.Resource.Key, StringComparer.Ordinal)
            .ToArray();
        long assignments = 1;
        foreach (var domain in domains)
        {
            assignments *= domain.Cells.Length;
            if (assignments > MaxLocalSimplificationAssignments)
            {
                return formula;
            }
        }

        if (!budget.TryCharge(assignments * domains.Length * (long)formula.StableKey.Length))
        {
            return formula;
        }

        var cellIndexes = new int[domains.Length];
        var sawTrue = false;
        var sawFalse = false;
        for (var assignment = 0L; assignment < assignments; assignment++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var reduced = formula;
            for (var i = 0; i < domains.Length; i++)
            {
                reduced = Substitute(
                    reduced,
                    domains[i].Resource.Key,
                    domains[i].Cells[cellIndexes[i]],
                    cancellationToken);
            }

            if (reduced.Kind is not LogicFormulaKind.True and not LogicFormulaKind.False)
            {
                return formula;
            }

            sawTrue |= reduced.Kind == LogicFormulaKind.True;
            sawFalse |= reduced.Kind == LogicFormulaKind.False;
            if (sawTrue && sawFalse)
            {
                return formula;
            }

            for (var i = domains.Length - 1; i >= 0; i--)
            {
                if (++cellIndexes[i] < domains[i].Cells.Length)
                {
                    break;
                }

                cellIndexes[i] = 0;
            }
        }

        return sawTrue ? LogicFormula.True : LogicFormula.False;
    }

    private static void AddProjectionConjuncts(
        LogicFormula formula,
        List<LogicFormula?> conjuncts,
        Dictionary<string, List<int>> conjunctsByResource,
        HashSet<string> pending,
        CancellationToken cancellationToken)
    {
        var operands = formula.Kind == LogicFormulaKind.All
            ? formula.Operands
            : ImmutableArray.Create(formula);
        foreach (var operand in operands)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var index = conjuncts.Count;
            conjuncts.Add(operand);
            var resources = new HashSet<string>(StringComparer.Ordinal);
            CollectResourceKeys(operand, resources, cancellationToken);
            RegisterPendingConjunctResources(conjunctsByResource, pending, resources, index);
        }
    }

    private static void RegisterPendingConjunctResources(
        Dictionary<string, List<int>> conjunctsByResource,
        HashSet<string> pending,
        HashSet<string> resources,
        int index)
    {
        foreach (var resource in resources)
        {
            if (!pending.Contains(resource))
            {
                continue;
            }

            if (!conjunctsByResource.TryGetValue(resource, out var indexes))
            {
                indexes = new List<int>();
                conjunctsByResource.Add(resource, indexes);
            }

            indexes.Add(index);
        }
    }

    private static void CollectResourceKeys(
        LogicFormula formula,
        ISet<string> keys,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (formula.Resource is not null)
        {
            keys.Add(formula.Resource.Key);
            return;
        }

        foreach (var operand in formula.Operands)
        {
            CollectResourceKeys(operand, keys, cancellationToken);
        }
    }

    /// <summary>
    /// Substitutes every assigned resource in one pass, charging each visited
    /// sub-formula's stable-key length before copying it. A rebuilt node's key
    /// is never longer than the key it replaces, so the charge bounds what the
    /// copy can allocate. Returns <see langword="null"/> once the budget is spent.
    /// </summary>
    private static LogicFormula? SubstituteSingleWithinBudget(
        LogicFormula formula,
        string resourceKey,
        LogicCell cell,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!budget.TryCharge(formula.StableKey.Length))
        {
            return null;
        }

        switch (formula.Kind)
        {
            case LogicFormulaKind.Comparison:
            case LogicFormulaKind.BooleanAtom:
                return string.Equals(formula.Resource!.Key, resourceKey, StringComparison.Ordinal)
                    ? Substitute(formula, resourceKey, cell, cancellationToken)
                    : formula;
            case LogicFormulaKind.Not:
                var inner = formula.Operands[0];
                var operand = SubstituteSingleWithinBudget(inner, resourceKey, cell, budget, cancellationToken);
                if (operand is null)
                {
                    return null;
                }

                return ReferenceEquals(operand, inner) ? formula : LogicFormula.Not(operand);
            case LogicFormulaKind.All:
            case LogicFormulaKind.Any:
                return SubstituteAggregateSingleWithinBudget(formula, resourceKey, cell, budget, cancellationToken);
            default:
                return formula;
        }
    }

    private static LogicFormula? SubstituteAggregateSingleWithinBudget(
        LogicFormula formula,
        string resourceKey,
        LogicCell cell,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        List<LogicFormula>? operands = null;
        var children = formula.Operands;
        for (var i = 0; i < children.Length; i++)
        {
            var child = children[i];
            var substituted = SubstituteSingleWithinBudget(child, resourceKey, cell, budget, cancellationToken);
            if (substituted is null)
            {
                return null;
            }

            RecordSubstitutedOperand(ref operands, children, i, child, substituted);
        }

        if (operands is null)
        {
            return formula;
        }

        return formula.Kind == LogicFormulaKind.All
            ? LogicFormula.All(operands)
            : LogicFormula.Any(operands);
    }

    private static LogicFormula? SubstituteWithinBudget(
        LogicFormula formula,
        IReadOnlyDictionary<string, LogicCell> assignment,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!budget.TryCharge(formula.StableKey.Length))
        {
            return null;
        }

        switch (formula.Kind)
        {
            case LogicFormulaKind.Comparison:
            case LogicFormulaKind.BooleanAtom:
                return assignment.TryGetValue(formula.Resource!.Key, out var cell)
                    ? Substitute(formula, formula.Resource.Key, cell, cancellationToken)
                    : formula;
            case LogicFormulaKind.Not:
                var inner = formula.Operands[0];
                var operand = SubstituteWithinBudget(
                    inner,
                    assignment,
                    budget,
                    cancellationToken);
                if (operand is null)
                {
                    return null;
                }

                return ReferenceEquals(operand, inner) ? formula : LogicFormula.Not(operand);
            case LogicFormulaKind.All:
            case LogicFormulaKind.Any:
                return SubstituteAggregateWithinBudget(formula, assignment, budget, cancellationToken);
            default:
                return formula;
        }
    }

    private static LogicFormula? SubstituteAggregateWithinBudget(
        LogicFormula formula,
        IReadOnlyDictionary<string, LogicCell> assignment,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        List<LogicFormula>? operands = null;
        var children = formula.Operands;
        for (var i = 0; i < children.Length; i++)
        {
            var child = children[i];
            var substituted = SubstituteWithinBudget(
                child,
                assignment,
                budget,
                cancellationToken);
            if (substituted is null)
            {
                return null;
            }

            RecordSubstitutedOperand(ref operands, children, i, child, substituted);
        }

        if (operands is null)
        {
            return formula;
        }

        return formula.Kind == LogicFormulaKind.All
            ? LogicFormula.All(operands)
            : LogicFormula.Any(operands);
    }

    private static void RecordSubstitutedOperand(
        ref List<LogicFormula>? operands,
        ImmutableArray<LogicFormula> children,
        int index,
        LogicFormula child,
        LogicFormula substituted)
    {
        if (operands is not null)
        {
            operands.Add(substituted);
            return;
        }

        if (ReferenceEquals(substituted, child))
        {
            return;
        }

        operands = new List<LogicFormula>(children.Length);
        for (var j = 0; j < index; j++)
        {
            operands.Add(children[j]);
        }

        operands.Add(substituted);
    }

    /// <summary>
    /// Replaces opaque terms with stable Boolean atoms so the decidable
    /// fragment can prove facts that hold independently of custom evaluator
    /// semantics.
    /// </summary>
    internal static LogicFormula AbstractOpaqueTerms(
        LogicFormula formula,
        CancellationToken cancellationToken = default)
    {
        if (formula is null)
        {
            throw new ArgumentNullException(nameof(formula));
        }

        cancellationToken.ThrowIfCancellationRequested();
        return formula.Kind switch
        {
            LogicFormulaKind.Opaque => LogicFormula.BooleanAtom(new LogicResource(
                OpaqueResourceKey(formula.OpaqueKey!),
                LogicScalarKind.Boolean,
                isNullable: false)),
            LogicFormulaKind.Not => LogicFormula.Not(AbstractOpaqueTerms(
                formula.Operands[0],
                cancellationToken)),
            LogicFormulaKind.All => LogicFormula.All(formula.Operands.Select(operand =>
                AbstractOpaqueTerms(operand, cancellationToken))),
            LogicFormulaKind.Any => LogicFormula.Any(formula.Operands.Select(operand =>
                AbstractOpaqueTerms(operand, cancellationToken))),
            _ => formula,
        };
    }

    /// <summary>
    /// Searches for a frame-realizability violation that is forced by the
    /// closed fragment of an otherwise opaque contract. Opaque requirements
    /// are universally quantified and opaque guarantees are existentially
    /// quantified, so a returned witness cannot depend on guessing custom
    /// evaluator behavior.
    /// </summary>
    internal static bool TryFindDefiniteFrameViolation(
        LogicFormula requirement,
        LogicFormula guarantee,
        IEnumerable<string> writtenResourceKeys,
        out LogicDecision decision,
        out string? failureReason,
        CancellationToken cancellationToken = default)
    {
        if (requirement is null)
        {
            throw new ArgumentNullException(nameof(requirement));
        }

        if (guarantee is null)
        {
            throw new ArgumentNullException(nameof(guarantee));
        }

        if (writtenResourceKeys is null)
        {
            throw new ArgumentNullException(nameof(writtenResourceKeys));
        }

        cancellationToken.ThrowIfCancellationRequested();
        var abstractRequirement = AbstractOpaqueTerms(requirement, cancellationToken);
        var abstractGuarantee = AbstractOpaqueTerms(guarantee, cancellationToken);
        var requirementOpaqueResources = FindOpaqueResourceKeys(requirement, cancellationToken);
        if (!TryForget(
                LogicFormula.Not(abstractRequirement),
                requirementOpaqueResources,
                out var possiblyFalseRequirement,
                out failureReason,
                cancellationToken))
        {
            decision = new LogicDecision(
                LogicDecisionKind.Invalid,
                reason: failureReason ?? "Opaque requirements could not be universally projected.");
            return false;
        }

        var definitelyRequired = LogicFormula.Not(possiblyFalseRequirement);
        var optimisticGuaranteeResources = writtenResourceKeys
            .Concat(FindOpaqueResourceKeys(guarantee, cancellationToken))
            .Distinct(StringComparer.Ordinal)
            .OrderBy(key => key, StringComparer.Ordinal);
        if (!TryForget(
                abstractGuarantee,
                optimisticGuaranteeResources,
                out var possiblyRealizableGuarantee,
                out failureReason,
                cancellationToken))
        {
            decision = new LogicDecision(
                LogicDecisionKind.Invalid,
                reason: failureReason ?? "Opaque guarantees could not be existentially projected.");
            return false;
        }

        decision = Implies(definitelyRequired, possiblyRealizableGuarantee, cancellationToken);
        failureReason = decision.Kind is LogicDecisionKind.Satisfiable or LogicDecisionKind.Unsatisfiable
            ? null
            : decision.Reason ?? "The opaque frame could not be classified.";
        return failureReason is null;
    }

    private static ImmutableArray<string> FindOpaqueResourceKeys(
        LogicFormula formula,
        CancellationToken cancellationToken)
    {
        var keys = new SortedSet<string>(StringComparer.Ordinal);
        CollectOpaqueResourceKeys(formula, keys, cancellationToken);
        return keys.ToImmutableArray();
    }

    private static void CollectOpaqueResourceKeys(
        LogicFormula formula,
        ISet<string> keys,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (formula.Kind == LogicFormulaKind.Opaque)
        {
            keys.Add(OpaqueResourceKey(formula.OpaqueKey!));
            return;
        }

        foreach (var operand in formula.Operands)
        {
            CollectOpaqueResourceKeys(operand, keys, cancellationToken);
        }
    }

    private static string OpaqueResourceKey(string opaqueKey) => "opaque|" + opaqueKey;

    private static bool EvaluateConstantFormula(
        LogicFormula formula,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        switch (formula.Kind)
        {
            case LogicFormulaKind.True:
                return true;
            case LogicFormulaKind.False:
                return false;
            case LogicFormulaKind.Not:
                return !EvaluateConstantFormula(formula.Operands[0], cancellationToken);
            case LogicFormulaKind.All:
                for (var i = 0; i < formula.Operands.Length; i++)
                {
                    if (!EvaluateConstantFormula(formula.Operands[i], cancellationToken))
                    {
                        return false;
                    }
                }

                return true;
            case LogicFormulaKind.Any:
                for (var i = 0; i < formula.Operands.Length; i++)
                {
                    if (EvaluateConstantFormula(formula.Operands[i], cancellationToken))
                    {
                        return true;
                    }
                }

                return false;
            default:
                throw new InvalidOperationException($"Unexpected non-constant formula kind '{formula.Kind}'.");
        }
    }

    private static void MinimizeWitnessCdcl(
        FormulaDag formulaDag,
        LogicDomain[] domains,
        int[] witnessCells,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        var memoStamps = new int[formulaDag.NodeCount];
        var memoValues = new LogicTruthValue[formulaDag.NodeCount];
        var currentEvalStamp = 0;
        LogicCdclSolver? negSolver = null;

        for (var d = domains.Length - 1; d >= 0; d--)
        {
            var saved = witnessCells[d];
            if (saved < 0)
            {
                continue;
            }

            cancellationToken.ThrowIfCancellationRequested();
            witnessCells[d] = -1;
            bool removable;
            try
            {
                removable = IsDomainAssignmentRemovable(
                    formulaDag,
                    domains,
                    witnessCells,
                    d,
                    saved,
                    memoStamps,
                    memoValues,
                    ref currentEvalStamp,
                    ref negSolver,
                    budget,
                    cancellationToken);
            }
            catch (SolverBudgetExceededException)
            {
                witnessCells[d] = saved;
                return;
            }

            if (!removable)
            {
                witnessCells[d] = saved;
            }
        }
    }

    private static bool IsDomainAssignmentRemovable(
        FormulaDag formulaDag,
        LogicDomain[] domains,
        int[] witnessCells,
        int domainIndex,
        int savedCell,
        int[] memoStamps,
        LogicTruthValue[] memoValues,
        ref int currentEvalStamp,
        ref LogicCdclSolver? negSolver,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        var kleene = EvaluateKleeneWithScratch(
            formulaDag,
            witnessCells,
            memoStamps,
            memoValues,
            ref currentEvalStamp,
            budget,
            cancellationToken);
        if (kleene == LogicTruthValue.True)
        {
            return true;
        }

        if (kleene == LogicTruthValue.False)
        {
            return false;
        }

        var cellCount = domains[domainIndex].Cells.Length;
        return cellCount <= 4
            ? IsSmallDomainAssignmentRemovable(
                formulaDag,
                domains,
                witnessCells,
                domainIndex,
                savedCell,
                cellCount,
                memoStamps,
                memoValues,
                ref currentEvalStamp,
                ref negSolver,
                budget,
                cancellationToken)
            : IsLargeDomainAssignmentRemovable(
                formulaDag,
                domains,
                witnessCells,
                domainIndex,
                savedCell,
                cellCount,
                memoStamps,
                memoValues,
                ref currentEvalStamp,
                ref negSolver,
                budget,
                cancellationToken);
    }

    private static bool IsSmallDomainAssignmentRemovable(
        FormulaDag formulaDag,
        LogicDomain[] domains,
        int[] witnessCells,
        int domainIndex,
        int savedCell,
        int cellCount,
        int[] memoStamps,
        LogicTruthValue[] memoValues,
        ref int currentEvalStamp,
        ref LogicCdclSolver? negSolver,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        var sawUnknown = false;
        for (var c = 0; c < cellCount; c++)
        {
            if (c == savedCell)
            {
                continue;
            }

            witnessCells[domainIndex] = c;
            var cellKleene = EvaluateKleeneWithScratch(
                formulaDag,
                witnessCells,
                memoStamps,
                memoValues,
                ref currentEvalStamp,
                budget,
                cancellationToken);
            if (cellKleene == LogicTruthValue.False)
            {
                witnessCells[domainIndex] = -1;
                return false;
            }

            if (cellKleene == LogicTruthValue.Unknown)
            {
                sawUnknown = true;
            }
        }

        witnessCells[domainIndex] = -1;
        if (!sawUnknown)
        {
            return true;
        }

        var solver = EnsureNegatedSolver(ref negSolver, formulaDag, domains, budget, cancellationToken);
        return !solver.SolveWithDomainAssumptions(witnessCells, budget, cancellationToken);
    }

    private static bool IsLargeDomainAssignmentRemovable(
        FormulaDag formulaDag,
        LogicDomain[] domains,
        int[] witnessCells,
        int domainIndex,
        int savedCell,
        int cellCount,
        int[] memoStamps,
        LogicTruthValue[] memoValues,
        ref int currentEvalStamp,
        ref LogicCdclSolver? negSolver,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        if (savedCell != 0
            && IsBoundaryCellRefuted(formulaDag, witnessCells, domainIndex, 0, memoStamps, memoValues, ref currentEvalStamp, budget, cancellationToken))
        {
            witnessCells[domainIndex] = -1;
            return false;
        }

        if (savedCell != cellCount - 1
            && IsBoundaryCellRefuted(formulaDag, witnessCells, domainIndex, cellCount - 1, memoStamps, memoValues, ref currentEvalStamp, budget, cancellationToken))
        {
            witnessCells[domainIndex] = -1;
            return false;
        }

        witnessCells[domainIndex] = -1;
        var solver = EnsureNegatedSolver(ref negSolver, formulaDag, domains, budget, cancellationToken);
        return !solver.SolveWithDomainAssumptions(witnessCells, budget, cancellationToken);
    }

    private static bool IsBoundaryCellRefuted(
        FormulaDag formulaDag,
        int[] witnessCells,
        int domainIndex,
        int candidateCell,
        int[] memoStamps,
        LogicTruthValue[] memoValues,
        ref int currentEvalStamp,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        witnessCells[domainIndex] = candidateCell;
        return EvaluateKleeneWithScratch(
            formulaDag,
            witnessCells,
            memoStamps,
            memoValues,
            ref currentEvalStamp,
            budget,
            cancellationToken) == LogicTruthValue.False;
    }

    private static LogicCdclSolver EnsureNegatedSolver(
        ref LogicCdclSolver? negSolver,
        FormulaDag formulaDag,
        LogicDomain[] domains,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        negSolver ??= new LogicCdclSolver(
            formulaDag.Root,
            domains,
            assertRootTrue: false,
            budget,
            cancellationToken);
        return negSolver;
    }

    private static LogicTruthValue EvaluateKleeneWithScratch(
        FormulaDag formulaDag,
        int[] witnessCells,
        int[] memoStamps,
        LogicTruthValue[] memoValues,
        ref int currentEvalStamp,
        SolverBudget budget,
        CancellationToken cancellationToken)
    {
        if (++currentEvalStamp == int.MaxValue)
        {
            Array.Clear(memoStamps, 0, memoStamps.Length);
            currentEvalStamp = 1;
        }

        return formulaDag.EvaluateKleene(
            witnessCells,
            memoStamps,
            memoValues,
            currentEvalStamp,
            budget,
            cancellationToken);
    }

    private static bool EvaluateComparison(
        LogicLiteral left,
        LogicComparisonOperator comparisonOperator,
        LogicLiteral right)
    {
        if (left.Kind == LogicLiteralKind.Null || right.Kind == LogicLiteralKind.Null)
        {
            var equal = left.Kind == LogicLiteralKind.Null && right.Kind == LogicLiteralKind.Null;
            return comparisonOperator switch
            {
                LogicComparisonOperator.Equal => equal,
                LogicComparisonOperator.NotEqual => !equal,
                _ => false,
            };
        }

        int comparison;
        if (left.Kind == LogicLiteralKind.Integer && right.Kind == LogicLiteralKind.Integer)
        {
            if (long.TryParse(left.CanonicalValue, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var leftLong)
                && long.TryParse(right.CanonicalValue, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var rightLong))
            {
                comparison = leftLong.CompareTo(rightLong);
            }
            else
            {
                comparison = BigInteger.Parse(left.CanonicalValue, CultureInfo.InvariantCulture)
                    .CompareTo(BigInteger.Parse(right.CanonicalValue, CultureInfo.InvariantCulture));
            }
        }
        else if (left.Kind == LogicLiteralKind.Decimal && right.Kind == LogicLiteralKind.Decimal)
        {
            comparison = ExactDecimal.Parse(left.CanonicalValue).CompareTo(ExactDecimal.Parse(right.CanonicalValue));
        }
        else
        {
            comparison = string.Compare(left.CanonicalValue, right.CanonicalValue, StringComparison.Ordinal);
        }

        return EvaluateComparisonResult(comparison, comparisonOperator);
    }

    private static bool EvaluateComparisonResult(int comparison, LogicComparisonOperator comparisonOperator) =>
        comparisonOperator switch
        {
            LogicComparisonOperator.Equal => comparison == 0,
            LogicComparisonOperator.NotEqual => comparison != 0,
            LogicComparisonOperator.GreaterThan => comparison > 0,
            LogicComparisonOperator.GreaterThanOrEqual => comparison >= 0,
            LogicComparisonOperator.LessThan => comparison < 0,
            LogicComparisonOperator.LessThanOrEqual => comparison <= 0,
            _ => throw new InvalidOperationException(
                $"Unknown comparison operator '{comparisonOperator}'."),
        };

    private static LogicFormula Substitute(
        LogicFormula formula,
        string resourceKey,
        LogicCell cell,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return formula.Kind switch
        {
            LogicFormulaKind.Comparison when formula.Resource!.Key == resourceKey =>
                EvaluateComparison(cell.Literal, formula.ComparisonOperator, formula.Literal!)
                    ? LogicFormula.True
                    : LogicFormula.False,
            LogicFormulaKind.BooleanAtom when formula.Resource!.Key == resourceKey =>
                string.Equals(cell.Literal.CanonicalValue, "true", StringComparison.Ordinal)
                    ? LogicFormula.True
                    : LogicFormula.False,
            LogicFormulaKind.Not => LogicFormula.Not(Substitute(
                formula.Operands[0],
                resourceKey,
                cell,
                cancellationToken)),
            LogicFormulaKind.All => LogicFormula.All(
                formula.Operands.Select(operand => Substitute(
                    operand,
                    resourceKey,
                    cell,
                    cancellationToken))),
            LogicFormulaKind.Any => LogicFormula.Any(
                formula.Operands.Select(operand => Substitute(
                    operand,
                    resourceKey,
                    cell,
                    cancellationToken))),
            _ => formula,
        };
    }

    private static bool TryBuildDomains(
        LogicFormula formula,
        out Dictionary<string, LogicDomain> domains,
        out string? failureReason,
        CancellationToken cancellationToken) =>
        TryBuildDomains([formula], out domains, out failureReason, cancellationToken);

    private static bool TryBuildDomains(
        IEnumerable<LogicFormula> formulas,
        out Dictionary<string, LogicDomain> domains,
        out string? failureReason,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var builders = new Dictionary<string, DomainBuilder>(StringComparer.Ordinal);
        foreach (var formula in formulas)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (formula is null)
            {
                domains = null!;
                failureReason = "A resource-domain validation formula cannot be null.";
                return false;
            }

            if (!Collect(formula, builders, out failureReason, cancellationToken))
            {
                domains = null!;
                return false;
            }
        }

        domains = new Dictionary<string, LogicDomain>(StringComparer.Ordinal);
        foreach (var pair in builders)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!pair.Value.TryBuild(out var domain, out failureReason, cancellationToken))
            {
                domains = null!;
                return false;
            }

            domains.Add(pair.Key, domain!);
        }

        failureReason = null;
        return true;
    }

    private static bool Collect(
        LogicFormula formula,
        IDictionary<string, DomainBuilder> builders,
        out string? failureReason,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (formula.Kind is LogicFormulaKind.Comparison or LogicFormulaKind.BooleanAtom)
        {
            var resource = formula.Resource!;
            if (builders.TryGetValue(resource.Key, out var existing)
                && !existing.Resource.Equals(resource))
            {
                failureReason = $"Resource '{resource.Key}' is used with inconsistent scalar metadata.";
                return false;
            }

            if (existing is null)
            {
                existing = new DomainBuilder(resource);
                builders.Add(resource.Key, existing);
            }

            if (formula.Kind == LogicFormulaKind.Comparison)
            {
                if (!existing.TryAdd(formula.ComparisonOperator, formula.Literal!, out failureReason))
                {
                    return false;
                }
            }

            failureReason = null;
            return true;
        }

        foreach (var operand in formula.Operands)
        {
            if (!Collect(operand, builders, out failureReason, cancellationToken))
            {
                return false;
            }
        }

        failureReason = null;
        return true;
    }

    private sealed class DomainBuilder
    {
        private readonly Dictionary<string, LogicLiteral> literals = new(StringComparer.Ordinal);

        internal DomainBuilder(LogicResource resource)
        {
            Resource = resource;
        }

        internal LogicResource Resource { get; }

        internal bool TryAdd(
            LogicComparisonOperator comparisonOperator,
            LogicLiteral literal,
            out string? failureReason)
        {
            if (!IsCompatible(Resource, comparisonOperator, literal, out failureReason))
            {
                return false;
            }

            literals[literal.StableKey] = literal;
            return true;
        }

        internal bool TryBuild(
            out LogicDomain? domain,
            out string? failureReason,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var cells = new List<LogicCell>();
            if (Resource.IsNullable)
            {
                cells.Add(new LogicCell(LogicLiteral.Null, "null"));
            }

            switch (Resource.ScalarKind)
            {
                case LogicScalarKind.Boolean:
                    cells.Add(new LogicCell(new LogicLiteral(LogicLiteralKind.Boolean, "false"), "false"));
                    cells.Add(new LogicCell(new LogicLiteral(LogicLiteralKind.Boolean, "true"), "true"));
                    break;
                case LogicScalarKind.Integer:
                    if (!AddIntegerCells(cells, literals.Values, out failureReason, cancellationToken))
                    {
                        domain = null;
                        return false;
                    }

                    break;
                case LogicScalarKind.Decimal:
                    if (!AddDecimalCells(cells, literals.Values, out failureReason, cancellationToken))
                    {
                        domain = null;
                        return false;
                    }

                    break;
                case LogicScalarKind.String:
                    AddDiscreteCells(
                        cells,
                        literals.Values,
                        LogicLiteralKind.String,
                        "<other-string>",
                        cancellationToken);
                    break;
                case LogicScalarKind.Enum:
                    AddDiscreteCells(
                        cells,
                        literals.Values,
                        LogicLiteralKind.Enum,
                        "<other-enum>",
                        cancellationToken,
                        Resource.ScalarTypeName);
                    break;
                case LogicScalarKind.Symbol:
                    AddDiscreteCells(
                        cells,
                        literals.Values,
                        LogicLiteralKind.Symbol,
                        "<other-symbol>",
                        cancellationToken);
                    break;
                default:
                    domain = null;
                    failureReason = $"Unknown scalar kind '{Resource.ScalarKind}'.";
                    return false;
            }

            domain = new LogicDomain(Resource, cells.ToImmutableArray());
            failureReason = null;
            return true;
        }

        private static bool IsCompatible(
            LogicResource resource,
            LogicComparisonOperator comparisonOperator,
            LogicLiteral literal,
            out string? failureReason)
        {
            if (literal.Kind == LogicLiteralKind.Null)
            {
                if (!resource.IsNullable)
                {
                    failureReason = $"Non-nullable resource '{resource.Key}' cannot be compared with null.";
                    return false;
                }

                if (comparisonOperator is not LogicComparisonOperator.Equal
                    and not LogicComparisonOperator.NotEqual)
                {
                    failureReason = "Null supports equality and inequality only.";
                    return false;
                }

                failureReason = null;
                return true;
            }

            var expected = resource.ScalarKind switch
            {
                LogicScalarKind.Boolean => LogicLiteralKind.Boolean,
                LogicScalarKind.Integer => LogicLiteralKind.Integer,
                LogicScalarKind.Decimal => LogicLiteralKind.Decimal,
                LogicScalarKind.String => LogicLiteralKind.String,
                LogicScalarKind.Enum => LogicLiteralKind.Enum,
                LogicScalarKind.Symbol => LogicLiteralKind.Symbol,
                _ => literal.Kind,
            };
            if (literal.Kind != expected)
            {
                failureReason = $"Resource '{resource.Key}' expects {expected} literals, not {literal.Kind}.";
                return false;
            }

            if (resource.ScalarKind == LogicScalarKind.Enum
                && !string.Equals(
                    resource.ScalarTypeName,
                    literal.ScalarTypeName,
                    StringComparison.Ordinal))
            {
                failureReason = $"Enum resource '{resource.Key}' has type '{resource.ScalarTypeName}', "
                    + $"but the literal has type '{literal.ScalarTypeName}'.";
                return false;
            }

            if (resource.ScalarKind is not LogicScalarKind.Integer and not LogicScalarKind.Decimal
                && comparisonOperator is not LogicComparisonOperator.Equal
                and not LogicComparisonOperator.NotEqual)
            {
                failureReason = $"Resource '{resource.Key}' supports equality and inequality only.";
                return false;
            }

            failureReason = null;
            return true;
        }

        private static bool AddIntegerCells(
            ICollection<LogicCell> cells,
            IEnumerable<LogicLiteral> values,
            out string? failureReason,
            CancellationToken cancellationToken)
        {
            try
            {
                var distinct = new HashSet<BigInteger>();
                foreach (var value in values.Where(value => value.Kind == LogicLiteralKind.Integer))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    distinct.Add(BigInteger.Parse(value.CanonicalValue, CultureInfo.InvariantCulture));
                }

                var constants = distinct.OrderBy(value => value).ToArray();
                if (constants.Length == 0)
                {
                    cells.Add(IntegerCell(BigInteger.Zero, "0"));
                    failureReason = null;
                    return true;
                }

                PopulateIntegerIntervalCells(cells, constants);
                failureReason = null;
                return true;
            }
            catch (FormatException)
            {
                failureReason = "An integer literal is not in canonical base-10 form.";
                return false;
            }
        }

        private static void PopulateIntegerIntervalCells(ICollection<LogicCell> cells, BigInteger[] constants)
        {
            cells.Add(IntegerCell(
                constants[0] - BigInteger.One,
                "<" + constants[0].ToString(CultureInfo.InvariantCulture)));
            for (var i = 0; i < constants.Length; i++)
            {
                cells.Add(IntegerCell(constants[i], constants[i].ToString(CultureInfo.InvariantCulture)));
                if (i + 1 < constants.Length && constants[i + 1] - constants[i] > BigInteger.One)
                {
                    cells.Add(IntegerCell(
                        constants[i] + BigInteger.One,
                        "(" + constants[i].ToString(CultureInfo.InvariantCulture)
                            + ", " + constants[i + 1].ToString(CultureInfo.InvariantCulture) + ")"));
                }
            }

            cells.Add(IntegerCell(
                constants[constants.Length - 1] + BigInteger.One,
                ">" + constants[constants.Length - 1].ToString(CultureInfo.InvariantCulture)));
        }

        private static bool AddDecimalCells(
            ICollection<LogicCell> cells,
            IEnumerable<LogicLiteral> values,
            out string? failureReason,
            CancellationToken cancellationToken)
        {
            try
            {
                var distinct = new HashSet<ExactDecimal>();
                foreach (var value in values.Where(value => value.Kind == LogicLiteralKind.Decimal))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    distinct.Add(ExactDecimal.Parse(value.CanonicalValue));
                }

                var constants = distinct.OrderBy(value => value).ToArray();
                if (constants.Length == 0)
                {
                    cells.Add(DecimalCell(ExactDecimal.Zero, "0"));
                    failureReason = null;
                    return true;
                }

                PopulateDecimalIntervalCells(cells, constants);
                failureReason = null;
                return true;
            }
            catch (FormatException)
            {
                failureReason = "A decimal literal is not in canonical base-10 form.";
                return false;
            }
        }

        private static void PopulateDecimalIntervalCells(ICollection<LogicCell> cells, ExactDecimal[] constants)
        {
            cells.Add(DecimalCell(constants[0].SubtractOne(), $"<{constants[0]}"));
            for (var i = 0; i < constants.Length; i++)
            {
                cells.Add(DecimalCell(constants[i], constants[i].ToString()));
                if (i + 1 < constants.Length)
                {
                    cells.Add(DecimalCell(
                        ExactDecimal.Midpoint(constants[i], constants[i + 1]),
                        $"({constants[i]}, {constants[i + 1]})"));
                }
            }

            cells.Add(DecimalCell(
                constants[constants.Length - 1].AddOne(),
                $">{constants[constants.Length - 1]}"));
        }

        private static void AddDiscreteCells(
            ICollection<LogicCell> cells,
            IEnumerable<LogicLiteral> values,
            LogicLiteralKind kind,
            string other,
            CancellationToken cancellationToken,
            string? scalarTypeName = null)
        {
            var constants = values.Where(value => value.Kind == kind).ToArray();
            cancellationToken.ThrowIfCancellationRequested();
            Array.Sort(constants, (left, right) => string.Compare(
                left.CanonicalValue,
                right.CanonicalValue,
                StringComparison.Ordinal));
            foreach (var constant in constants)
            {
                cancellationToken.ThrowIfCancellationRequested();
                cells.Add(new LogicCell(constant, DisplayDiscreteLiteral(constant)));
            }

            var otherValue = other;
            while (constants.Any(value => string.Equals(
                       value.CanonicalValue,
                       otherValue,
                       StringComparison.Ordinal)))
            {
                otherValue += "_";
            }

            cells.Add(new LogicCell(new LogicLiteral(kind, otherValue, scalarTypeName), other));
        }

        private static string DisplayDiscreteLiteral(LogicLiteral literal) => literal.Kind switch
        {
            LogicLiteralKind.String => Quote(literal.CanonicalValue),
            LogicLiteralKind.Symbol => $"symbol({Quote(literal.CanonicalValue)})",
            LogicLiteralKind.Enum => $"{literal.ScalarTypeName}.{literal.CanonicalValue}",
            _ => literal.CanonicalValue,
        };

        private static string Quote(string value)
        {
            var builder = new StringBuilder(value.Length + 2).Append('"');
            foreach (var character in value)
            {
                switch (character)
                {
                    case '\\': builder.Append("\\\\"); break;
                    case '"': builder.Append("\\\""); break;
                    case '\n': builder.Append("\\n"); break;
                    case '\r': builder.Append("\\r"); break;
                    case '\t': builder.Append("\\t"); break;
                    default: builder.Append(character); break;
                }
            }

            return builder.Append('"').ToString();
        }

        private static LogicCell IntegerCell(BigInteger value, string display) => new(
            new LogicLiteral(LogicLiteralKind.Integer, value.ToString(CultureInfo.InvariantCulture)),
            display);

        private static LogicCell DecimalCell(ExactDecimal value, string display) => new(
            new LogicLiteral(LogicLiteralKind.Decimal, value.ToString()),
            display);
    }

    private sealed class SolverBudget
    {
        private long remaining;

        internal SolverBudget(long limit)
        {
            remaining = limit;
        }

        internal bool TryCharge(long cost)
        {
            if (cost > remaining)
            {
                remaining = 0;
                return false;
            }

            remaining -= cost;
            return true;
        }

        internal void Charge(long cost)
        {
            if (!TryCharge(cost))
            {
                throw new SolverBudgetExceededException();
            }
        }
    }

    private sealed class SolverBudgetExceededException : Exception
    {
    }

    private sealed class LogicDomain
    {
        internal LogicDomain(LogicResource resource, ImmutableArray<LogicCell> cells)
        {
            Resource = resource;
            Cells = cells;
        }

        internal LogicResource Resource { get; }

        internal ImmutableArray<LogicCell> Cells { get; }
    }

    private sealed class LogicCell
    {
        internal LogicCell(LogicLiteral literal, string display)
        {
            Literal = literal;
            Display = display;
        }

        internal LogicLiteral Literal { get; }

        internal string Display { get; }
    }

    /// <summary>
    /// Per-decision canonical DAG and partial-evaluation cache. Stable structural
    /// keys hash-cons repeated sub-formulas without retaining compiler inputs in
    /// process-global state.
    /// </summary>
    private sealed class DagNode
    {
        internal DagNode(
            int id,
            LogicFormula formula,
            ImmutableArray<DagNode> operands,
            int domainSlot,
            bool[]? atomTruthByCell)
        {
            Id = id;
            Formula = formula;
            Operands = operands;
            DomainSlot = domainSlot;
            AtomTruthByCell = atomTruthByCell;
        }

        internal int Id { get; }

        internal LogicFormula Formula { get; }

        internal ImmutableArray<DagNode> Operands { get; }

        internal int DomainSlot { get; }

        internal bool[]? AtomTruthByCell { get; }
    }

    private sealed class FormulaDag
    {
        private readonly Dictionary<string, DagNode> nodes = new(StringComparer.Ordinal);
        private readonly LogicDomain[] domains;
        private readonly Dictionary<string, int> slotByKey;
        private readonly SolverBudget budget;
        private readonly DagNode root;
        private int nextNodeId;

        internal FormulaDag(
            LogicFormula formula,
            LogicDomain[] domains,
            Dictionary<string, int> slotByKey,
            SolverBudget budget,
            CancellationToken cancellationToken)
        {
            this.domains = domains;
            this.slotByKey = slotByKey;
            this.budget = budget;
            root = Intern(formula, cancellationToken);
        }

        internal DagNode Root => root;

        internal int NodeCount => nextNodeId;

        internal LogicTruthValue EvaluateKleene(
            int[] witnessCells,
            int[] memoStamps,
            LogicTruthValue[] memoValues,
            int evalStamp,
            SolverBudget evalBudget,
            CancellationToken cancellationToken) =>
            EvaluateKleeneNode(root, witnessCells, memoStamps, memoValues, evalStamp, evalBudget, cancellationToken);

        private DagNode Intern(LogicFormula formula, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (nodes.TryGetValue(formula.StableKey, out var existing))
            {
                return existing;
            }

            ImmutableArray<DagNode> operands;
            if (formula.Operands.IsEmpty)
            {
                operands = ImmutableArray<DagNode>.Empty;
            }
            else
            {
                var opBuilder = ImmutableArray.CreateBuilder<DagNode>(formula.Operands.Length);
                for (var i = 0; i < formula.Operands.Length; i++)
                {
                    opBuilder.Add(Intern(formula.Operands[i], cancellationToken));
                }

                operands = opBuilder.ToImmutable();
            }

            var domainSlot = -1;
            bool[]? atomTruth = null;
            if (formula.Kind == LogicFormulaKind.BooleanAtom)
            {
                atomTruth = ComputeBooleanAtomTruth(formula, out domainSlot);
            }
            else if (formula.Kind == LogicFormulaKind.Comparison)
            {
                atomTruth = ComputeComparisonAtomTruth(formula, out domainSlot);
            }
            else
            {
                budget.Charge(8L + (operands.Length * 4L));
            }

            var node = new DagNode(nextNodeId++, formula, operands, domainSlot, atomTruth);
            nodes.Add(formula.StableKey, node);
            return node;
        }

        private bool[] ComputeBooleanAtomTruth(LogicFormula formula, out int domainSlot)
        {
            if (formula.Resource is not { } boolResource)
            {
                throw new InvalidOperationException("Boolean atom is missing its resource.");
            }

            budget.Charge(22L + boolResource.Key.Length);
            domainSlot = slotByKey[boolResource.Key];
            var cells = domains[domainSlot].Cells;
            var atomTruth = new bool[cells.Length];
            for (var c = 0; c < cells.Length; c++)
            {
                var lit = cells[c].Literal;
                atomTruth[c] = lit.Kind == LogicLiteralKind.Boolean
                    && string.Equals(lit.CanonicalValue, "true", StringComparison.Ordinal);
            }

            return atomTruth;
        }

        private bool[] ComputeComparisonAtomTruth(LogicFormula formula, out int domainSlot)
        {
            if (formula.Resource is not { } cmpResource || formula.Literal is not { } cmpLiteral)
            {
                throw new InvalidOperationException("Comparison atom is missing its resource or literal.");
            }

            budget.Charge(34L + cmpResource.Key.Length + cmpLiteral.CanonicalValue.Length);
            domainSlot = slotByKey[cmpResource.Key];
            var cells = domains[domainSlot].Cells;
            var atomTruth = new bool[cells.Length];
            var op = formula.ComparisonOperator;
            if (cmpLiteral.Kind == LogicLiteralKind.Integer)
            {
                PopulateIntegerComparisonTruth(atomTruth, cells, cmpLiteral, op);
            }
            else if (cmpLiteral.Kind == LogicLiteralKind.Decimal)
            {
                PopulateDecimalComparisonTruth(atomTruth, cells, cmpLiteral, op);
            }
            else
            {
                for (var c = 0; c < cells.Length; c++)
                {
                    atomTruth[c] = EvaluateComparison(cells[c].Literal, op, cmpLiteral);
                }
            }

            return atomTruth;
        }

        private static void PopulateIntegerComparisonTruth(
            bool[] atomTruth,
            ImmutableArray<LogicCell> cells,
            LogicLiteral cmpLiteral,
            LogicComparisonOperator op)
        {
            var rhsIsLong = long.TryParse(cmpLiteral.CanonicalValue, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var rhsLong);
            var rhsBig = rhsIsLong ? default : BigInteger.Parse(cmpLiteral.CanonicalValue, CultureInfo.InvariantCulture);
            for (var c = 0; c < cells.Length; c++)
            {
                atomTruth[c] = EvaluateIntegerCellComparison(cells[c].Literal, op, rhsIsLong, rhsLong, rhsBig);
            }
        }

        private static bool EvaluateIntegerCellComparison(
            LogicLiteral left,
            LogicComparisonOperator op,
            bool rhsIsLong,
            long rhsLong,
            BigInteger rhsBig)
        {
            if (left.Kind == LogicLiteralKind.Null)
            {
                return op == LogicComparisonOperator.NotEqual;
            }

            if (rhsIsLong
                && long.TryParse(left.CanonicalValue, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var leftLong))
            {
                return EvaluateComparisonResult(leftLong.CompareTo(rhsLong), op);
            }

            var rightBig = rhsIsLong ? new BigInteger(rhsLong) : rhsBig;
            return EvaluateComparisonResult(
                BigInteger.Parse(left.CanonicalValue, CultureInfo.InvariantCulture).CompareTo(rightBig),
                op);
        }

        private static void PopulateDecimalComparisonTruth(
            bool[] atomTruth,
            ImmutableArray<LogicCell> cells,
            LogicLiteral cmpLiteral,
            LogicComparisonOperator op)
        {
            var rhsDecimal = ExactDecimal.Parse(cmpLiteral.CanonicalValue);
            for (var c = 0; c < cells.Length; c++)
            {
                var left = cells[c].Literal;
                atomTruth[c] = left.Kind == LogicLiteralKind.Null
                    ? op == LogicComparisonOperator.NotEqual
                    : EvaluateComparisonResult(ExactDecimal.Parse(left.CanonicalValue).CompareTo(rhsDecimal), op);
            }
        }

        private static LogicTruthValue EvaluateKleeneNode(
            DagNode node,
            int[] witnessCells,
            int[] memoStamps,
            LogicTruthValue[] memoValues,
            int evalStamp,
            SolverBudget evalBudget,
            CancellationToken cancellationToken)
        {
            if (memoStamps[node.Id] == evalStamp)
            {
                return memoValues[node.Id];
            }

            cancellationToken.ThrowIfCancellationRequested();
            evalBudget.Charge(4L);

            var result = node.Formula.Kind switch
            {
                LogicFormulaKind.False => LogicTruthValue.False,
                LogicFormulaKind.True => LogicTruthValue.True,
                LogicFormulaKind.Opaque => LogicTruthValue.Unknown,
                LogicFormulaKind.BooleanAtom or LogicFormulaKind.Comparison => EvaluateKleeneAtom(node, witnessCells),
                LogicFormulaKind.Not => NegateKleene(EvaluateKleeneNode(
                    node.Operands[0],
                    witnessCells,
                    memoStamps,
                    memoValues,
                    evalStamp,
                    evalBudget,
                    cancellationToken)),
                LogicFormulaKind.All => EvaluateKleeneAll(node, witnessCells, memoStamps, memoValues, evalStamp, evalBudget, cancellationToken),
                LogicFormulaKind.Any => EvaluateKleeneAny(node, witnessCells, memoStamps, memoValues, evalStamp, evalBudget, cancellationToken),
                _ => throw new InvalidOperationException($"Unknown logic formula kind '{node.Formula.Kind}'."),
            };

            memoStamps[node.Id] = evalStamp;
            memoValues[node.Id] = result;
            return result;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static LogicTruthValue EvaluateKleeneAtom(DagNode node, int[] witnessCells)
        {
            var cell = witnessCells[node.DomainSlot];
            if (cell < 0 || node.AtomTruthByCell is not { } truthTable)
            {
                return LogicTruthValue.Unknown;
            }

            return truthTable[cell] ? LogicTruthValue.True : LogicTruthValue.False;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static LogicTruthValue NegateKleene(LogicTruthValue inner) => inner switch
        {
            LogicTruthValue.True => LogicTruthValue.False,
            LogicTruthValue.False => LogicTruthValue.True,
            _ => LogicTruthValue.Unknown,
        };

        private static LogicTruthValue EvaluateKleeneAll(
            DagNode node,
            int[] witnessCells,
            int[] memoStamps,
            LogicTruthValue[] memoValues,
            int evalStamp,
            SolverBudget evalBudget,
            CancellationToken cancellationToken)
        {
            var sawUnknown = false;
            for (var i = 0; i < node.Operands.Length; i++)
            {
                var child = EvaluateKleeneNode(
                    node.Operands[i],
                    witnessCells,
                    memoStamps,
                    memoValues,
                    evalStamp,
                    evalBudget,
                    cancellationToken);
                if (child == LogicTruthValue.False)
                {
                    return LogicTruthValue.False;
                }

                if (child == LogicTruthValue.Unknown)
                {
                    sawUnknown = true;
                }
            }

            return sawUnknown ? LogicTruthValue.Unknown : LogicTruthValue.True;
        }

        private static LogicTruthValue EvaluateKleeneAny(
            DagNode node,
            int[] witnessCells,
            int[] memoStamps,
            LogicTruthValue[] memoValues,
            int evalStamp,
            SolverBudget evalBudget,
            CancellationToken cancellationToken)
        {
            var sawUnknown = false;
            for (var i = 0; i < node.Operands.Length; i++)
            {
                var child = EvaluateKleeneNode(
                    node.Operands[i],
                    witnessCells,
                    memoStamps,
                    memoValues,
                    evalStamp,
                    evalBudget,
                    cancellationToken);
                if (child == LogicTruthValue.True)
                {
                    return LogicTruthValue.True;
                }

                if (child == LogicTruthValue.Unknown)
                {
                    sawUnknown = true;
                }
            }

            return sawUnknown ? LogicTruthValue.Unknown : LogicTruthValue.False;
        }
    }

    private sealed class LogicCdclSolver
    {
        private const int TrueLit = -2;
        private const int FalseLit = -3;
        private const int ReasonNone = -1;
        private const int ReasonDecision = -2;
        private const int ReasonUnit = -3;
        private const int BinaryReasonBase = -4;
        private const double VarDecay = 0.95;

        private readonly LogicDomain[] domains;
        private readonly byte[] domainModes;
        private readonly int[] domainFirstVars;
        private readonly int[] assignedDomainCells;
        private readonly SolverBudget budget;

        private sbyte[] assigns;
        private sbyte[] savedPhases;
        private int[] levels;
        private int[] reasons;
        private int[] varDomainSlots;
        private int[] varCellIndexes;
        private double[] activities;
        private WatcherList[] longWatches;
        private IntList[] binaryWatches;
        private int varCount;

        private int[] clauseArena;
        private int clauseArenaSize;
        private int problemClauseCount;
        private readonly List<int> learnedCrefs;
        private int maxLearnedClauses;

        private int[] trail;
        private int trailSize;
        private int[] trailLim;
        private int decisionLevel;
        private int qhead;
        private int bhead;

        private int[] heap;
        private int[] heapPos;
        private int heapSize;
        private double varInc = 1.0;

        private int[] seenStamps;
        private int currentStamp;
        private readonly List<int> learnedBuffer;
        private int[] clauseScratch;
        private int[] assumptionScratch;
        private ulong[] wordsScratch;
        private readonly int[] binaryPairScratch = new int[2];
        private Dictionary<int, int>? tseitinCache;
        private Dictionary<SubsetVarKey, int>? subsetVarCache;
        private List<ulong>? subsetWordPool;
        private bool unsatAtZero;

        internal LogicCdclSolver(
            DagNode rootNode,
            LogicDomain[] domains,
            bool assertRootTrue,
            SolverBudget budget,
            CancellationToken cancellationToken)
        {
            this.domains = domains;
            this.budget = budget;
            domainModes = new byte[domains.Length];
            domainFirstVars = new int[domains.Length];
            assignedDomainCells = new int[domains.Length];
            FillInt(assignedDomainCells, 0, assignedDomainCells.Length, -1);

            var estimatedVars = 8;
            for (var d = 0; d < domains.Length; d++)
            {
                estimatedVars += EstimateDomainVariables(domains[d].Cells.Length);
            }

            assigns = new sbyte[estimatedVars];
            savedPhases = new sbyte[estimatedVars];
            levels = new int[estimatedVars];
            reasons = new int[estimatedVars];
            FillInt(reasons, 0, reasons.Length, ReasonNone);
            varDomainSlots = new int[estimatedVars];
            varCellIndexes = new int[estimatedVars];
            activities = new double[estimatedVars];
            longWatches = new WatcherList[estimatedVars * 2];
            binaryWatches = new IntList[estimatedVars * 2];
            clauseArena = new int[Math.Max(128, estimatedVars * 8)];
            learnedCrefs = new List<int>(64);
            trail = new int[estimatedVars];
            trailLim = new int[estimatedVars + 8];
            heap = new int[estimatedVars];
            heapPos = new int[estimatedVars];
            FillInt(heapPos, 0, heapPos.Length, -1);
            seenStamps = new int[estimatedVars];
            learnedBuffer = new List<int>(32);
            clauseScratch = new int[32];
            assumptionScratch = new int[Math.Max(4, domains.Length)];
            wordsScratch = new ulong[4];

            InitializeDomains(cancellationToken);
            if (!unsatAtZero)
            {
                if (assertRootTrue)
                {
                    AssertFormulaTrue(rootNode, cancellationToken);
                }
                else
                {
                    AssertFormulaFalse(rootNode, cancellationToken);
                }
            }

            if (!unsatAtZero && !Propagate(out _))
            {
                unsatAtZero = true;
            }

            maxLearnedClauses = Math.Max(96, (problemClauseCount / 2) + 64);
            BuildOrderHeap();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int EstimateDomainVariables(int cellCount)
        {
            if (cellCount == 2)
            {
                return 1;
            }

            return cellCount >= 3 ? cellCount : 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool TryDeduplicateClauseLiterals(int[] rawLits, ref int write)
        {
            Array.Sort(rawLits, 0, write);
            var unique = 1;
            for (var i = 1; i < write; i++)
            {
                if (rawLits[i] == (rawLits[unique - 1] ^ 1))
                {
                    return false;
                }

                if (rawLits[i] == rawLits[unique - 1])
                {
                    continue;
                }

                rawLits[unique++] = rawLits[i];
            }

            write = unique;
            return true;
        }

        internal bool Solve(
            SolverBudget activeBudget,
            CancellationToken cancellationToken,
            out int[]? witnessCells)
        {
            _ = activeBudget;
            if (unsatAtZero)
            {
                witnessCells = null;
                return false;
            }

            var lubyIndex = 1;
            var conflictsUntilRestart = ComputeLuby(lubyIndex) * 64;

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!Propagate(out var conflict))
                {
                    if (!HandleSearchConflict(conflict, ref lubyIndex, ref conflictsUntilRestart, out witnessCells))
                    {
                        return false;
                    }

                    continue;
                }

                var nextLit = PickBranchLiteral();
                if (nextLit < 0)
                {
                    witnessCells = ExtractWitnessCells();
                    return true;
                }

                PushDecisionLevel();
                Enqueue(nextLit, ReasonDecision);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool HandleSearchConflict(
            SolverConflict conflict,
            ref int lubyIndex,
            ref int conflictsUntilRestart,
            out int[]? witnessCells)
        {
            witnessCells = null;
            if (decisionLevel == 0)
            {
                unsatAtZero = true;
                return false;
            }

            AnalyzeConflictAndBackjump(conflict);
            DecayVarActivity();

            if (--conflictsUntilRestart > 0)
            {
                return true;
            }

            lubyIndex++;
            conflictsUntilRestart = ComputeLuby(lubyIndex) * 64;
            BacktrackTo(0);
            if (learnedCrefs.Count >= maxLearnedClauses)
            {
                ReduceLearnedDatabase();
            }

            return true;
        }

        internal bool SolveWithDomainAssumptions(
            int[] partialAssignment,
            SolverBudget activeBudget,
            CancellationToken cancellationToken)
        {
            _ = activeBudget;
            if (unsatAtZero)
            {
                return false;
            }

            if (decisionLevel > 0)
            {
                BacktrackTo(0);
            }

            if (!Propagate(out _))
            {
                unsatAtZero = true;
                return false;
            }

            var assumptionCount = 0;
            for (var d = 0; d < domains.Length; d++)
            {
                var cell = partialAssignment[d];
                if (cell < 0 || domainModes[d] == 1)
                {
                    continue;
                }

                assumptionScratch[assumptionCount++] = GetCellLiteral(d, cell);
            }

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!Propagate(out var conflict))
                {
                    if (!HandleAssumptionConflict(conflict))
                    {
                        return false;
                    }

                    continue;
                }

                if (!TrySelectAssumptionOrBranchLiteral(assumptionCount, out var nextLit, out var satisfied))
                {
                    return satisfied;
                }

                PushDecisionLevel();
                Enqueue(nextLit, ReasonDecision);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool HandleAssumptionConflict(SolverConflict conflict)
        {
            if (decisionLevel == 0)
            {
                unsatAtZero = true;
                return false;
            }

            AnalyzeConflictAndBackjump(conflict);
            DecayVarActivity();
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TrySelectAssumptionOrBranchLiteral(
            int assumptionCount,
            out int nextLit,
            out bool satisfied)
        {
            for (var a = 0; a < assumptionCount; a++)
            {
                var assumeLit = assumptionScratch[a];
                var val = LitValue(assumeLit);
                if (val == 1)
                {
                    continue;
                }

                if (val == -1)
                {
                    BacktrackTo(0);
                    nextLit = -1;
                    satisfied = false;
                    return false;
                }

                nextLit = assumeLit;
                satisfied = false;
                return true;
            }

            nextLit = PickBranchLiteral();
            if (nextLit < 0)
            {
                BacktrackTo(0);
                satisfied = true;
                return false;
            }

            satisfied = false;
            return true;
        }

        private static void FillInt(int[] array, int start, int count, int value)
        {
            var end = start + count;
            for (var i = start; i < end; i++)
            {
                array[i] = value;
            }
        }

        private static int PosLit(int v) => v << 1;

        private static int NegLit(int v) => (v << 1) | 1;

        private static int NegateEncoded(int lit) => lit switch
        {
            TrueLit => FalseLit,
            FalseLit => TrueLit,
            _ => lit ^ 1,
        };

        private static int EncodeBinaryReason(int otherFalseLit) => BinaryReasonBase - otherFalseLit;

        private static int DecodeBinaryReason(int reasonCode) => BinaryReasonBase - reasonCode;

        private static int ComputeLuby(int i)
        {
            var size = 1;
            var seq = 0;
            while (size < i + 1)
            {
                seq++;
                size = (2 * size) + 1;
            }

            while (size - 1 != i)
            {
                size = (size - 1) >> 1;
                seq--;
                i %= size;
            }

            return 1 << seq;
        }

        private sbyte LitValue(int lit)
        {
            var val = assigns[lit >> 1];
            if (val == 0)
            {
                return 0;
            }

            return (lit & 1) == 0 ? val : (sbyte)(-val);
        }

        private int[] EnsureClauseScratch(int minLength)
        {
            if (clauseScratch.Length < minLength)
            {
                Array.Resize(ref clauseScratch, Math.Max(clauseScratch.Length * 2, minLength));
            }

            return clauseScratch;
        }

        private int NewVar(int domainSlot, int cellIndex, sbyte initialPhase)
        {
            var v = varCount++;
            if (v >= assigns.Length)
            {
                var nextCap = assigns.Length * 2;
                Array.Resize(ref assigns, nextCap);
                Array.Resize(ref savedPhases, nextCap);
                Array.Resize(ref levels, nextCap);
                var oldLen = reasons.Length;
                Array.Resize(ref reasons, nextCap);
                FillInt(reasons, oldLen, nextCap - oldLen, ReasonNone);
                Array.Resize(ref varDomainSlots, nextCap);
                Array.Resize(ref varCellIndexes, nextCap);
                Array.Resize(ref activities, nextCap);
                Array.Resize(ref longWatches, nextCap * 2);
                Array.Resize(ref binaryWatches, nextCap * 2);
                Array.Resize(ref trail, nextCap);
                Array.Resize(ref trailLim, nextCap + 8);
                Array.Resize(ref heap, nextCap);
                var oldHeapLen = heapPos.Length;
                Array.Resize(ref heapPos, nextCap);
                FillInt(heapPos, oldHeapLen, nextCap - oldHeapLen, -1);
                Array.Resize(ref seenStamps, nextCap);
            }

            savedPhases[v] = initialPhase;
            varDomainSlots[v] = domainSlot;
            varCellIndexes[v] = cellIndex;
            return v;
        }

        private void InitializeDomains(CancellationToken cancellationToken)
        {
            for (var d = 0; d < domains.Length; d++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var domain = domains[d];
                var cellCount = domain.Cells.Length;
                if (cellCount == 1)
                {
                    domainModes[d] = 1;
                    domainFirstVars[d] = -1;
                    assignedDomainCells[d] = 0;
                    budget.Charge(domain.Cells[0].Literal.StableKey.Length + SearchKeyOverhead);
                }
                else if (cellCount == 2)
                {
                    domainModes[d] = 2;
                    domainFirstVars[d] = NewVar(d, -1, initialPhase: -1);
                }
                else
                {
                    InitializeMultiCellDomain(d, cellCount);
                    if (unsatAtZero)
                    {
                        return;
                    }
                }
            }
        }

        private void InitializeMultiCellDomain(int d, int cellCount)
        {
            domainModes[d] = 3;
            var first = varCount;
            domainFirstVars[d] = first;
            var alo = EnsureClauseScratch(cellCount);
            for (var c = 0; c < cellCount; c++)
            {
                var v = NewVar(d, c, initialPhase: 1);
                alo[c] = PosLit(v);
            }

            AddProblemClause(alo, cellCount);
        }

        private int GetCellLiteral(int domainSlot, int cellIndex)
        {
            var mode = domainModes[domainSlot];
            if (mode == 1)
            {
                return cellIndex == 0 ? TrueLit : FalseLit;
            }

            if (mode == 2)
            {
                var v = domainFirstVars[domainSlot];
                return cellIndex == 0 ? NegLit(v) : PosLit(v);
            }

            return PosLit(domainFirstVars[domainSlot] + cellIndex);
        }

        private void AssertFormulaTrue(DagNode node, CancellationToken cancellationToken)
        {
            if (unsatAtZero)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            switch (node.Formula.Kind)
            {
                case LogicFormulaKind.False:
                    unsatAtZero = true;
                    return;
                case LogicFormulaKind.True:
                    return;
                case LogicFormulaKind.BooleanAtom:
                case LogicFormulaKind.Comparison:
                    AssertEncodedLiteral(EncodeAtom(node));
                    return;
                case LogicFormulaKind.Not:
                    AssertFormulaFalse(node.Operands[0], cancellationToken);
                    return;
                case LogicFormulaKind.All:
                {
                    for (var i = 0; i < node.Operands.Length; i++)
                    {
                        AssertFormulaTrue(node.Operands[i], cancellationToken);
                        if (unsatAtZero)
                        {
                            return;
                        }
                    }

                    return;
                }

                case LogicFormulaKind.Any:
                {
                    var buf = new List<int>(node.Operands.Length);
                    if (CollectDisjunctionPositive(node, buf, cancellationToken))
                    {
                        return;
                    }

                    var scratch = EnsureClauseScratch(buf.Count);
                    buf.CopyTo(scratch);
                    AddProblemClause(scratch, buf.Count);
                    return;
                }
            }
        }

        private void AssertFormulaFalse(DagNode node, CancellationToken cancellationToken)
        {
            if (unsatAtZero)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            switch (node.Formula.Kind)
            {
                case LogicFormulaKind.False:
                    return;
                case LogicFormulaKind.True:
                    unsatAtZero = true;
                    return;
                case LogicFormulaKind.BooleanAtom:
                case LogicFormulaKind.Comparison:
                    AssertEncodedLiteral(NegateEncoded(EncodeAtom(node)));
                    return;
                case LogicFormulaKind.Not:
                    AssertFormulaTrue(node.Operands[0], cancellationToken);
                    return;
                case LogicFormulaKind.Any:
                {
                    for (var i = 0; i < node.Operands.Length; i++)
                    {
                        AssertFormulaFalse(node.Operands[i], cancellationToken);
                        if (unsatAtZero)
                        {
                            return;
                        }
                    }

                    return;
                }

                case LogicFormulaKind.All:
                {
                    var buf = new List<int>(node.Operands.Length);
                    if (CollectDisjunctionNegative(node, buf, cancellationToken))
                    {
                        return;
                    }

                    var scratch = EnsureClauseScratch(buf.Count);
                    buf.CopyTo(scratch);
                    AddProblemClause(scratch, buf.Count);
                    return;
                }
            }
        }

        private bool CollectDisjunctionPositive(
            DagNode node,
            List<int> destination,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (node.Formula.Kind == LogicFormulaKind.Any)
            {
                for (var i = 0; i < node.Operands.Length; i++)
                {
                    if (CollectDisjunctionPositive(node.Operands[i], destination, cancellationToken))
                    {
                        return true;
                    }
                }

                return false;
            }

            if (node.Formula.Kind == LogicFormulaKind.Not && node.Operands[0].Formula.Kind == LogicFormulaKind.All)
            {
                return CollectDisjunctionNegative(node.Operands[0], destination, cancellationToken);
            }

            var lit = EncodeNode(node, cancellationToken);
            if (lit == TrueLit)
            {
                return true;
            }

            if (lit != FalseLit)
            {
                destination.Add(lit);
            }

            return false;
        }

        private bool CollectDisjunctionNegative(
            DagNode node,
            List<int> destination,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (node.Formula.Kind == LogicFormulaKind.All)
            {
                for (var i = 0; i < node.Operands.Length; i++)
                {
                    if (CollectDisjunctionNegative(node.Operands[i], destination, cancellationToken))
                    {
                        return true;
                    }
                }

                return false;
            }

            if (node.Formula.Kind == LogicFormulaKind.Not && node.Operands[0].Formula.Kind == LogicFormulaKind.Any)
            {
                return CollectDisjunctionPositive(node.Operands[0], destination, cancellationToken);
            }

            var lit = NegateEncoded(EncodeNode(node, cancellationToken));
            if (lit == TrueLit)
            {
                return true;
            }

            if (lit != FalseLit)
            {
                destination.Add(lit);
            }

            return false;
        }

        private int EncodeNode(DagNode node, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            switch (node.Formula.Kind)
            {
                case LogicFormulaKind.False:
                    return FalseLit;
                case LogicFormulaKind.True:
                    return TrueLit;
                case LogicFormulaKind.BooleanAtom:
                case LogicFormulaKind.Comparison:
                    return EncodeAtom(node);
                case LogicFormulaKind.Not:
                    return NegateEncoded(EncodeNode(node.Operands[0], cancellationToken));
            }

            tseitinCache ??= new Dictionary<int, int>(32);
            if (tseitinCache.TryGetValue(node.Id, out var cached))
            {
                return cached;
            }

            var operandCount = node.Operands.Length;
            budget.Charge(12L + (operandCount * 4L));
            var isAll = node.Formula.Kind == LogicFormulaKind.All;
            var children = new int[operandCount];
            var activeCount = 0;
            for (var i = 0; i < operandCount; i++)
            {
                var childLit = EncodeNode(node.Operands[i], cancellationToken);
                if (isAll && childLit == FalseLit)
                {
                    tseitinCache[node.Id] = FalseLit;
                    return FalseLit;
                }

                if (!isAll && childLit == TrueLit)
                {
                    tseitinCache[node.Id] = TrueLit;
                    return TrueLit;
                }

                if ((isAll && childLit == TrueLit) || (!isAll && childLit == FalseLit))
                {
                    continue;
                }

                children[activeCount++] = childLit;
            }

            if (activeCount == 0)
            {
                var emptyResult = isAll ? TrueLit : FalseLit;
                tseitinCache[node.Id] = emptyResult;
                return emptyResult;
            }

            if (activeCount == 1)
            {
                var single = children[0];
                tseitinCache[node.Id] = single;
                return single;
            }

            var gateVar = NewVar(-1, -1, initialPhase: 1);
            var gatePos = PosLit(gateVar);
            var gateNeg = NegLit(gateVar);
            var longClause = new int[activeCount + 1];
            if (isAll)
            {
                longClause[0] = gatePos;
                for (var i = 0; i < activeCount; i++)
                {
                    binaryPairScratch[0] = gateNeg;
                    binaryPairScratch[1] = children[i];
                    AddProblemClause(binaryPairScratch, 2);
                    longClause[i + 1] = children[i] ^ 1;
                }
            }
            else
            {
                longClause[0] = gateNeg;
                for (var i = 0; i < activeCount; i++)
                {
                    binaryPairScratch[0] = gatePos;
                    binaryPairScratch[1] = children[i] ^ 1;
                    AddProblemClause(binaryPairScratch, 2);
                    longClause[i + 1] = children[i];
                }
            }

            AddProblemClause(longClause, activeCount + 1);
            tseitinCache[node.Id] = gatePos;
            return gatePos;
        }

        private int EncodeAtom(DagNode atomNode)
        {
            var slot = atomNode.DomainSlot;
            var truthTable = atomNode.AtomTruthByCell
                ?? throw new InvalidOperationException("Atom DAG node is missing its precomputed truth table.");
            var cellCount = truthTable.Length;
            var wordCount = (cellCount + 63) >> 6;
            if (wordsScratch.Length < wordCount)
            {
                Array.Resize(ref wordsScratch, Math.Max(wordsScratch.Length * 2, wordCount));
            }

            Array.Clear(wordsScratch, 0, wordCount);
            var trueCount = 0;
            var singleTrueCell = -1;
            var singleFalseCell = -1;
            for (var c = 0; c < cellCount; c++)
            {
                if (truthTable[c])
                {
                    wordsScratch[c >> 6] |= 1UL << (c & 63);
                    trueCount++;
                    singleTrueCell = c;
                }
                else
                {
                    singleFalseCell = c;
                }
            }

            if (trueCount == 0)
            {
                return FalseLit;
            }

            if (trueCount == cellCount)
            {
                return TrueLit;
            }

            if (trueCount == 1)
            {
                return GetCellLiteral(slot, singleTrueCell);
            }

            if (trueCount == cellCount - 1)
            {
                return NegateEncoded(GetCellLiteral(slot, singleFalseCell));
            }

            var inverted = (wordsScratch[0] & 1UL) != 0;
            if (inverted)
            {
                for (var w = 0; w < wordCount; w++)
                {
                    wordsScratch[w] = ~wordsScratch[w];
                }

                var tailBits = cellCount & 63;
                if (tailBits != 0)
                {
                    wordsScratch[wordCount - 1] &= (1UL << tailBits) - 1UL;
                }
            }

            subsetVarCache ??= new Dictionary<SubsetVarKey, int>(16);
            subsetWordPool ??= new List<ulong>(32);
            var poolStart = subsetWordPool.Count;
            var hash = unchecked((slot * 397) ^ wordCount);
            for (var w = 0; w < wordCount; w++)
            {
                var word = wordsScratch[w];
                subsetWordPool.Add(word);
                hash = unchecked((hash * 31) + (int)(word ^ (word >> 32)));
            }

            var key = new SubsetVarKey(slot, subsetWordPool, poolStart, wordCount, hash);
            if (subsetVarCache.TryGetValue(key, out var existingVar))
            {
                subsetWordPool.RemoveRange(poolStart, wordCount);
                return inverted ? NegLit(existingVar) : PosLit(existingVar);
            }

            var subVar = NewVar(-1, -1, initialPhase: 1);
            subsetVarCache.Add(key, subVar);
            var posSub = PosLit(subVar);
            var negSub = NegLit(subVar);
            budget.Charge(cellCount * 2L);
            for (var c = 0; c < cellCount; c++)
            {
                var inCanonical = (wordsScratch[c >> 6] & (1UL << (c & 63))) != 0;
                var notCellLit = NegateEncoded(GetCellLiteral(slot, c));
                binaryPairScratch[0] = inCanonical ? posSub : negSub;
                binaryPairScratch[1] = notCellLit;
                AddProblemClause(binaryPairScratch, 2);
            }

            return inverted ? negSub : posSub;
        }

        private void AssertEncodedLiteral(int lit)
        {
            if (unsatAtZero || lit == TrueLit)
            {
                return;
            }

            if (lit == FalseLit)
            {
                unsatAtZero = true;
                return;
            }

            var val = LitValue(lit);
            if (val == -1)
            {
                unsatAtZero = true;
                return;
            }

            if (val == 0)
            {
                Enqueue(lit, ReasonUnit);
            }
        }

        private void AddProblemClause(int[] rawLits, int count)
        {
            if (unsatAtZero)
            {
                return;
            }

            var write = 0;
            for (var i = 0; i < count; i++)
            {
                var lit = rawLits[i];
                if (lit == TrueLit)
                {
                    return;
                }

                if (lit == FalseLit)
                {
                    continue;
                }

                var val = LitValue(lit);
                if (val == 1)
                {
                    return;
                }

                if (val == -1)
                {
                    continue;
                }

                rawLits[write++] = lit;
            }

            if (write == 0)
            {
                unsatAtZero = true;
                return;
            }

            if (write > 1 && !TryDeduplicateClauseLiterals(rawLits, ref write))
            {
                return;
            }

            if (write == 1)
            {
                Enqueue(rawLits[0], ReasonUnit);
                if (!Propagate(out _))
                {
                    unsatAtZero = true;
                }

                return;
            }

            problemClauseCount++;
            for (var i = 0; i < write; i++)
            {
                activities[rawLits[i] >> 1] += 1.0;
            }

            if (write == 2)
            {
                var a = rawLits[0];
                var b = rawLits[1];
                binaryWatches[a ^ 1].Add(b);
                binaryWatches[b ^ 1].Add(a);
                return;
            }

            var cref = AllocateClause(rawLits, write, isLearned: false, lbd: 0);
            longWatches[rawLits[0]].Add(cref, rawLits[1]);
            longWatches[rawLits[1]].Add(cref, rawLits[0]);
        }

        private int AllocateClause(int[] lits, int length, bool isLearned, int lbd)
        {
            var wordsNeeded = 2 + length;
            if (clauseArenaSize + wordsNeeded > clauseArena.Length)
            {
                var nextLen = Math.Max(clauseArena.Length * 2, clauseArenaSize + wordsNeeded + 64);
                Array.Resize(ref clauseArena, nextLen);
            }

            var cref = clauseArenaSize;
            clauseArenaSize += wordsNeeded;
            clauseArena[cref] = (length << 2) | (isLearned ? 1 : 0);
            clauseArena[cref + 1] = lbd;
            Array.Copy(lits, 0, clauseArena, cref + 2, length);
            return cref;
        }

        private void PushDecisionLevel()
        {
            trailLim[decisionLevel++] = trailSize;
        }

        private void Enqueue(int lit, int reasonCode)
        {
            var v = lit >> 1;
            assigns[v] = (lit & 1) == 0 ? (sbyte)1 : (sbyte)-1;
            levels[v] = decisionLevel;
            reasons[v] = reasonCode;
            trail[trailSize++] = lit;

            var slot = varDomainSlots[v];
            if (slot >= 0)
            {
                var mode = domainModes[slot];
                if (mode == 2)
                {
                    var cell = (lit & 1) == 0 ? 1 : 0;
                    assignedDomainCells[slot] = cell;
                    budget.Charge(domains[slot].Cells[cell].Literal.StableKey.Length + SearchKeyOverhead);
                }
                else if (mode == 3 && (lit & 1) == 0)
                {
                    var cell = varCellIndexes[v];
                    assignedDomainCells[slot] = cell;
                    budget.Charge(domains[slot].Cells[cell].Literal.StableKey.Length + SearchKeyOverhead);
                }
                else
                {
                    budget.Charge(4L);
                }
            }
            else
            {
                budget.Charge(4L);
            }
        }

        private bool Propagate(out SolverConflict conflict)
        {
            while (true)
            {
                while (bhead < trailSize)
                {
                    var bp = trail[bhead++];
                    if (!PropagateTheoryAndBinary(bp, out conflict))
                    {
                        return false;
                    }
                }

                if (qhead >= trailSize)
                {
                    conflict = default;
                    return true;
                }

                var p = trail[qhead++];
                if (!PropagateLongWatches(p, out conflict))
                {
                    return false;
                }
            }
        }

        private bool PropagateTheoryAndBinary(int p, out SolverConflict conflict)
        {
            var pv = p >> 1;
            var slot = varDomainSlots[pv];
            if (slot >= 0 && (p & 1) == 0 && domainModes[slot] == 3)
            {
                if (!PropagateDomainExclusion(p, pv, slot, out conflict))
                {
                    return false;
                }
            }

            ref var binList = ref binaryWatches[p];
            var count = binList.Count;
            if (count > 0 && binList.Items is { } items)
            {
                if (!PropagateBinaryWatches(p, items, count, out conflict))
                {
                    return false;
                }
            }

            conflict = default;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool PropagateDomainExclusion(int p, int pv, int slot, out SolverConflict conflict)
        {
            var chosenCell = varCellIndexes[pv];
            var firstVar = domainFirstVars[slot];
            var cellCount = domains[slot].Cells.Length;
            var negChosen = p ^ 1;
            var encodedReason = EncodeBinaryReason(negChosen);
            budget.Charge(cellCount * 2L);
            for (var c = 0; c < cellCount; c++)
            {
                if (c == chosenCell)
                {
                    continue;
                }

                var negOther = NegLit(firstVar + c);
                var val = LitValue(negOther);
                if (val == -1)
                {
                    conflict = SolverConflict.Binary(negChosen, negOther);
                    return false;
                }

                if (val == 0)
                {
                    Enqueue(negOther, encodedReason);
                }
            }

            conflict = default;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool PropagateBinaryWatches(int p, int[] items, int count, out SolverConflict conflict)
        {
            var negP = p ^ 1;
            var binReason = EncodeBinaryReason(negP);
            budget.Charge(count * 2L);
            for (var i = 0; i < count; i++)
            {
                var implied = items[i];
                var val = LitValue(implied);
                if (val == -1)
                {
                    conflict = SolverConflict.Binary(negP, implied);
                    return false;
                }

                if (val == 0)
                {
                    Enqueue(implied, binReason);
                }
            }

            conflict = default;
            return true;
        }

        private bool PropagateLongWatches(int p, out SolverConflict conflict)
        {
            var falseLit = p ^ 1;
            ref var watchList = ref longWatches[falseLit];
            var count = watchList.Count;
            if (count == 0 || watchList.Crefs is not { } crefs || watchList.Blockers is not { } blockers)
            {
                conflict = default;
                return true;
            }

            var i = 0;
            var j = 0;
            while (i < count)
            {
                var blocker = blockers[i];
                if (LitValue(blocker) == 1)
                {
                    crefs[j] = crefs[i];
                    blockers[j] = blocker;
                    j++;
                    i++;
                    continue;
                }

                var cref = crefs[i];
                i++;
                budget.Charge(4L);

                if ((clauseArena[cref] & 2) != 0)
                {
                    continue;
                }

                if (clauseArena[cref + 2] == falseLit)
                {
                    clauseArena[cref + 2] = clauseArena[cref + 3];
                    clauseArena[cref + 3] = falseLit;
                }

                var first = clauseArena[cref + 2];
                if (first != blocker && LitValue(first) == 1)
                {
                    crefs[j] = cref;
                    blockers[j] = first;
                    j++;
                    continue;
                }

                var len = clauseArena[cref] >> 2;
                if (TryMoveWatchedLiteral(cref, first, falseLit, cref + 2 + len))
                {
                    continue;
                }

                crefs[j] = cref;
                blockers[j] = first;
                j++;

                if (LitValue(first) == -1)
                {
                    conflict = CopyRemainingWatchesOnConflict(ref watchList, crefs, blockers, i, j, count, cref);
                    return false;
                }

                Enqueue(first, cref);
            }

            watchList.Count = j;
            conflict = default;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryMoveWatchedLiteral(int cref, int first, int falseLit, int end)
        {
            for (var k = cref + 4; k < end; k++)
            {
                var cand = clauseArena[k];
                if (LitValue(cand) == -1)
                {
                    continue;
                }

                clauseArena[cref + 3] = cand;
                clauseArena[k] = falseLit;
                longWatches[cand].Add(cref, first);
                return true;
            }

            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static SolverConflict CopyRemainingWatchesOnConflict(
            ref WatcherList watchList,
            int[] crefs,
            int[] blockers,
            int i,
            int j,
            int count,
            int cref)
        {
            while (i < count)
            {
                crefs[j] = crefs[i];
                blockers[j] = blockers[i];
                j++;
                i++;
            }

            watchList.Count = j;
            return SolverConflict.Clause(cref);
        }

        private void AnalyzeConflictAndBackjump(SolverConflict conflict)
        {
            var stamp = NextStamp();
            learnedBuffer.Clear();
            learnedBuffer.Add(0);
            var pathCount = 0;

            if (conflict.IsBinary)
            {
                SeedConflictLiteral(conflict.LitA, stamp, ref pathCount);
                SeedConflictLiteral(conflict.LitB, stamp, ref pathCount);
                budget.Charge(SearchKeyOverhead + 16L);
            }
            else
            {
                var cref = conflict.Cref;
                var len = clauseArena[cref] >> 2;
                budget.Charge(SearchKeyOverhead + (len * 8L));
                for (var i = 0; i < len; i++)
                {
                    SeedConflictLiteral(clauseArena[cref + 2 + i], stamp, ref pathCount);
                }
            }

            var idx = trailSize - 1;
            int uipLit;
            while (true)
            {
                while (seenStamps[trail[idx] >> 1] != stamp)
                {
                    idx--;
                }

                uipLit = trail[idx--];
                var v = uipLit >> 1;
                seenStamps[v] = 0;
                pathCount--;
                if (pathCount == 0)
                {
                    break;
                }

                var r = reasons[v];
                if (r <= BinaryReasonBase)
                {
                    budget.Charge(6L);
                    SeedConflictLiteral(DecodeBinaryReason(r), stamp, ref pathCount);
                }
                else if (r >= 0)
                {
                    SeedClauseReasonLiterals(r, v, stamp, ref pathCount);
                }
            }

            var assertingLit = uipLit ^ 1;
            learnedBuffer[0] = assertingLit;

            if (learnedBuffer.Count == 1)
            {
                BacktrackTo(0);
                Enqueue(assertingLit, ReasonUnit);
                return;
            }

            var maxIdx = 1;
            var btLevel = levels[learnedBuffer[1] >> 1];
            for (var i = 2; i < learnedBuffer.Count; i++)
            {
                var lvl = levels[learnedBuffer[i] >> 1];
                if (lvl <= btLevel)
                {
                    continue;
                }

                btLevel = lvl;
                maxIdx = i;
            }

            if (maxIdx != 1)
            {
                var temp = learnedBuffer[1];
                learnedBuffer[1] = learnedBuffer[maxIdx];
                learnedBuffer[maxIdx] = temp;
            }

            if (learnedBuffer.Count == 2)
            {
                var a = learnedBuffer[0];
                var b = learnedBuffer[1];
                binaryWatches[a ^ 1].Add(b);
                binaryWatches[b ^ 1].Add(a);
                BacktrackTo(btLevel);
                Enqueue(a, EncodeBinaryReason(b));
                return;
            }

            var lbd = ComputeLbd(learnedBuffer);
            var scratch = EnsureClauseScratch(learnedBuffer.Count);
            learnedBuffer.CopyTo(scratch);
            var learnedCref = AllocateClause(scratch, learnedBuffer.Count, isLearned: true, lbd);
            learnedCrefs.Add(learnedCref);
            longWatches[learnedBuffer[0]].Add(learnedCref, learnedBuffer[1]);
            longWatches[learnedBuffer[1]].Add(learnedCref, learnedBuffer[0]);
            BacktrackTo(btLevel);
            Enqueue(learnedBuffer[0], learnedCref);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SeedClauseReasonLiterals(int r, int excludedVar, int stamp, ref int pathCount)
        {
            var rLen = clauseArena[r] >> 2;
            budget.Charge(4L + (rLen * 4L));
            for (var k = 0; k < rLen; k++)
            {
                var q = clauseArena[r + 2 + k];
                if ((q >> 1) != excludedVar)
                {
                    SeedConflictLiteral(q, stamp, ref pathCount);
                }
            }
        }

        private void SeedConflictLiteral(int q, int stamp, ref int pathCount)
        {
            var v = q >> 1;
            var lvl = levels[v];
            if (lvl == 0 || seenStamps[v] == stamp)
            {
                return;
            }

            seenStamps[v] = stamp;
            BumpVarActivity(v);
            if (lvl == decisionLevel)
            {
                pathCount++;
            }
            else
            {
                learnedBuffer.Add(q);
            }
        }

        private int ComputeLbd(List<int> lits)
        {
            var stamp = NextStamp();
            var lbd = 0;
            for (var i = 0; i < lits.Count; i++)
            {
                var lvl = levels[lits[i] >> 1];
                if (lvl >= seenStamps.Length || seenStamps[lvl] == stamp)
                {
                    continue;
                }

                seenStamps[lvl] = stamp;
                lbd++;
            }

            return lbd;
        }

        private int NextStamp()
        {
            if (++currentStamp == int.MaxValue)
            {
                Array.Clear(seenStamps, 0, seenStamps.Length);
                currentStamp = 1;
            }

            return currentStamp;
        }

        private void BacktrackTo(int targetLevel)
        {
            if (decisionLevel <= targetLevel)
            {
                return;
            }

            var stop = trailLim[targetLevel];
            for (var t = trailSize - 1; t >= stop; t--)
            {
                var lit = trail[t];
                var v = lit >> 1;
                var slot = varDomainSlots[v];
                if (slot < 0)
                {
                    savedPhases[v] = assigns[v];
                }
                else if (domainModes[slot] == 2)
                {
                    savedPhases[v] = assigns[v];
                    assignedDomainCells[slot] = -1;
                }
                else if ((lit & 1) == 0)
                {
                    assignedDomainCells[slot] = -1;
                }

                assigns[v] = 0;
                reasons[v] = ReasonNone;
                HeapInsert(v);
            }

            trailSize = stop;
            qhead = stop;
            bhead = stop;
            decisionLevel = targetLevel;
        }

        private int PickBranchLiteral()
        {
            while (heapSize > 0)
            {
                var v = HeapPopMax();
                if (assigns[v] != 0)
                {
                    continue;
                }

                var slot = varDomainSlots[v];
                if (slot >= 0 && domainModes[slot] == 3)
                {
                    return PosLit(v);
                }

                return savedPhases[v] >= 0 ? PosLit(v) : NegLit(v);
            }

            return -1;
        }

        private int[] ExtractWitnessCells()
        {
            var result = new int[domains.Length];
            for (var d = 0; d < domains.Length; d++)
            {
                result[d] = ResolveDomainWitnessCell(d);
            }

            return result;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int ResolveDomainWitnessCell(int d)
        {
            var mode = domainModes[d];
            if (mode == 1)
            {
                return 0;
            }

            if (mode == 2)
            {
                var v = domainFirstVars[d];
                return assigns[v] > 0 ? 1 : 0;
            }

            var cell = assignedDomainCells[d];
            if (cell >= 0)
            {
                return cell;
            }

            var first = domainFirstVars[d];
            var count = domains[d].Cells.Length;
            for (var c = 0; c < count; c++)
            {
                if (assigns[first + c] >= 0)
                {
                    return c;
                }
            }

            return cell;
        }

        private void ReduceLearnedDatabase()
        {
            learnedCrefs.Sort((a, b) =>
            {
                var cmp = clauseArena[a + 1].CompareTo(clauseArena[b + 1]);
                return cmp != 0 ? cmp : b.CompareTo(a);
            });
            var keepLimit = learnedCrefs.Count / 2;
            var write = 0;
            for (var i = 0; i < learnedCrefs.Count; i++)
            {
                var cref = learnedCrefs[i];
                var lbd = clauseArena[cref + 1];
                if (i < keepLimit || lbd <= 2 || IsClauseLocked(cref))
                {
                    learnedCrefs[write++] = cref;
                }
                else
                {
                    clauseArena[cref] |= 2;
                }
            }

            if (write < learnedCrefs.Count)
            {
                learnedCrefs.RemoveRange(write, learnedCrefs.Count - write);
            }

            maxLearnedClauses = (int)(maxLearnedClauses * 1.15) + 32;
        }

        private bool IsClauseLocked(int cref)
        {
            var w0 = clauseArena[cref + 2];
            if (LitValue(w0) == 1 && reasons[w0 >> 1] == cref)
            {
                return true;
            }

            var w1 = clauseArena[cref + 3];
            return LitValue(w1) == 1 && reasons[w1 >> 1] == cref;
        }

        private void BumpVarActivity(int v)
        {
            var next = activities[v] + varInc;
            activities[v] = next;
            if (next > 1e100)
            {
                for (var i = 0; i < varCount; i++)
                {
                    activities[i] *= 1e-100;
                }

                varInc *= 1e-100;
            }

            if (heapPos[v] >= 0)
            {
                HeapSiftUp(heapPos[v]);
            }
        }

        private void DecayVarActivity()
        {
            varInc /= VarDecay;
        }

        private bool HasHigherPriority(int varA, int varB)
        {
            var actA = activities[varA];
            var actB = activities[varB];
            return actA > actB || (actA == actB && varA < varB);
        }

        private void BuildOrderHeap()
        {
            heapSize = 0;
            for (var v = 0; v < varCount; v++)
            {
                if (assigns[v] == 0)
                {
                    var idx = heapSize++;
                    heap[idx] = v;
                    heapPos[v] = idx;
                }
                else
                {
                    heapPos[v] = -1;
                }
            }

            for (var i = (heapSize / 2) - 1; i >= 0; i--)
            {
                HeapSiftDown(i);
            }
        }

        private void HeapInsert(int v)
        {
            if (heapPos[v] >= 0)
            {
                return;
            }

            var idx = heapSize++;
            heap[idx] = v;
            heapPos[v] = idx;
            HeapSiftUp(idx);
        }

        private int HeapPopMax()
        {
            var top = heap[0];
            heapPos[top] = -1;
            heapSize--;
            if (heapSize > 0)
            {
                var last = heap[heapSize];
                heap[0] = last;
                heapPos[last] = 0;
                HeapSiftDown(0);
            }

            return top;
        }

        private void HeapSiftUp(int idx)
        {
            var v = heap[idx];
            while (idx > 0)
            {
                var parent = (idx - 1) >> 1;
                var pv = heap[parent];
                if (!HasHigherPriority(v, pv))
                {
                    break;
                }

                heap[idx] = pv;
                heapPos[pv] = idx;
                idx = parent;
            }

            heap[idx] = v;
            heapPos[v] = idx;
        }

        private void HeapSiftDown(int idx)
        {
            var v = heap[idx];
            while (true)
            {
                var left = (idx << 1) + 1;
                if (left >= heapSize)
                {
                    break;
                }

                var right = left + 1;
                var bestChild = right < heapSize && HasHigherPriority(heap[right], heap[left])
                    ? right
                    : left;
                var cv = heap[bestChild];
                if (!HasHigherPriority(cv, v))
                {
                    break;
                }

                heap[idx] = cv;
                heapPos[cv] = idx;
                idx = bestChild;
            }

            heap[idx] = v;
            heapPos[v] = idx;
        }

        private readonly struct SolverConflict
        {
            private SolverConflict(bool isBinary, int cref, int litA, int litB)
            {
                IsBinary = isBinary;
                Cref = cref;
                LitA = litA;
                LitB = litB;
            }

            internal bool IsBinary { get; }

            internal int Cref { get; }

            internal int LitA { get; }

            internal int LitB { get; }

            internal static SolverConflict Clause(int cref) => new(isBinary: false, cref, -1, -1);

            internal static SolverConflict Binary(int litA, int litB) => new(isBinary: true, -1, litA, litB);
        }

        private struct WatcherList
        {
            internal int[]? Crefs;
            internal int[]? Blockers;
            internal int Count;

            internal void Add(int cref, int blocker)
            {
                var crefs = Crefs;
                var blockers = Blockers;
                if (crefs is null || blockers is null)
                {
                    crefs = new int[4];
                    blockers = new int[4];
                    Crefs = crefs;
                    Blockers = blockers;
                }
                else if (Count == crefs.Length)
                {
                    var next = crefs.Length * 2;
                    Array.Resize(ref crefs, next);
                    Array.Resize(ref blockers, next);
                    Crefs = crefs;
                    Blockers = blockers;
                }

                crefs[Count] = cref;
                blockers[Count] = blocker;
                Count++;
            }
        }

        private struct IntList
        {
            internal int[]? Items;
            internal int Count;

            internal void Add(int item)
            {
                if (Items is null)
                {
                    Items = new int[4];
                }
                else if (Count == Items.Length)
                {
                    Array.Resize(ref Items, Items.Length * 2);
                }

                Items[Count++] = item;
            }
        }

        private readonly struct SubsetVarKey : IEquatable<SubsetVarKey>
        {
            private readonly List<ulong> pool;

            internal SubsetVarKey(int domainSlot, List<ulong> pool, int start, int length, int hash)
            {
                DomainSlot = domainSlot;
                this.pool = pool;
                Start = start;
                Length = length;
                Hash = hash;
            }

            internal int DomainSlot { get; }

            internal int Start { get; }

            internal int Length { get; }

            internal int Hash { get; }

            public bool Equals(SubsetVarKey other)
            {
                if (Hash != other.Hash || DomainSlot != other.DomainSlot || Length != other.Length)
                {
                    return false;
                }

                for (var i = 0; i < Length; i++)
                {
                    if (pool[Start + i] != other.pool[other.Start + i])
                    {
                        return false;
                    }
                }

                return true;
            }

            public override bool Equals(object? obj) => obj is SubsetVarKey other && Equals(other);

            public override int GetHashCode() => Hash;
        }
    }

    private readonly struct ExactDecimal : IComparable<ExactDecimal>, IEquatable<ExactDecimal>
    {
        private ExactDecimal(BigInteger coefficient, int scale)
        {
            coefficient = DecimalNormalization.StripTrailingZeros(coefficient, ref scale);
            Coefficient = coefficient;
            Scale = coefficient.IsZero ? 0 : scale;
        }

        internal static ExactDecimal Zero { get; } = new(BigInteger.Zero, 0);

        private BigInteger Coefficient { get; }

        private int Scale { get; }

        internal static ExactDecimal Parse(string value)
        {
            if (string.IsNullOrWhiteSpace(value))
            {
                throw new FormatException("A decimal literal cannot be empty.");
            }

            var negative = false;
            var start = 0;
            if (value[0] is '-' or '+')
            {
                negative = value[0] == '-';
                start = 1;
            }

            if (start == value.Length)
            {
                throw new FormatException($"'{value}' is not an exact base-10 decimal.");
            }

            var dot = value.IndexOf('.', start);
            var whole = dot < 0
                ? value.Substring(start)
                : value.Substring(start, dot - start);
            var fraction = dot < 0 ? string.Empty : value.Substring(dot + 1);
            if (whole.Length == 0
                || (dot >= 0 && fraction.Length == 0)
                || !whole.All(character => character is >= '0' and <= '9')
                || !fraction.All(character => character is >= '0' and <= '9'))
            {
                throw new FormatException($"'{value}' is not an exact base-10 decimal.");
            }

            fraction = fraction.TrimEnd('0');
            var digits = whole + fraction;
            var coefficient = BigInteger.Parse(digits, CultureInfo.InvariantCulture);
            return new ExactDecimal(negative ? -coefficient : coefficient, fraction.Length);
        }

        internal ExactDecimal AddOne() => Add(new ExactDecimal(BigInteger.One, 0));

        internal ExactDecimal SubtractOne() => Add(new ExactDecimal(-BigInteger.One, 0));

        internal static ExactDecimal Midpoint(ExactDecimal left, ExactDecimal right)
        {
            var scale = Math.Max(left.Scale, right.Scale);
            var sum = ScaleTo(left, scale) + ScaleTo(right, scale);
            return new ExactDecimal(sum * 5, checked(scale + 1));
        }

        public int CompareTo(ExactDecimal other)
        {
            var scale = Math.Max(Scale, other.Scale);
            return ScaleTo(this, scale).CompareTo(ScaleTo(other, scale));
        }

        public bool Equals(ExactDecimal other) => CompareTo(other) == 0;

        public override bool Equals(object? obj) => obj is ExactDecimal other && Equals(other);

        public override int GetHashCode() => Coefficient.GetHashCode() ^ Scale;

        public override string ToString()
        {
            if (Scale == 0)
            {
                return Coefficient.ToString(CultureInfo.InvariantCulture);
            }

            var negative = Coefficient.Sign < 0;
            var digits = BigInteger.Abs(Coefficient).ToString(CultureInfo.InvariantCulture);
            if (digits.Length <= Scale)
            {
                digits = new string('0', Scale - digits.Length + 1) + digits;
            }

            var split = digits.Length - Scale;
            return (negative ? "-" : string.Empty)
                + digits.Substring(0, split)
                + "."
                + digits.Substring(split);
        }

        private ExactDecimal Add(ExactDecimal other)
        {
            var scale = Math.Max(Scale, other.Scale);
            return new ExactDecimal(ScaleTo(this, scale) + ScaleTo(other, scale), scale);
        }

        private static BigInteger ScaleTo(ExactDecimal value, int scale) =>
            value.Coefficient * BigInteger.Pow(10, scale - value.Scale);
    }
}
