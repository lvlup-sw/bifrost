using Microsoft.CodeAnalysis.Operations;
using static Bifrost.Generators.Services.DeclarationReader;

namespace Bifrost.Generators.Services;

/// <summary>Lower structured regions. Only an explicit fall-through can join the following sequence.</summary>
internal sealed partial class MethodLowering
{
    private GuardDiagnostics InvalidFlow(SyntaxNode syntax, string reason, ISymbol? related = null) =>
        new(syntax.GetLocation(), reason + " Record a fact or dispatch work to a job.", "BF124",
            (related ?? body).Locations.FirstOrDefault());

    private void CheckLive(SyntaxNode suspension, ILocalSymbol? mapped)
    {
        if (!live.TryGetValue(suspension.Span, out var symbols))
        {
            throw InvalidFlow(suspension, "Use a reachable await as a statement or local initializer.");
        }

        foreach (var symbol in symbols)
        {
            if (!Same(symbol, mapped) && !projections.ContainsKey(symbol))
            {
                throw InvalidFlow(suspension, "Map the value to an immutable state member before suspension.", symbol);
            }
        }

        if (mapped != null && !symbols.Any(s => Same(s, mapped)))
        {
            throw InvalidFlow(suspension, "The saved value must have a use after suspension.", mapped);
        }
    }

    private bool Project(LocalDeclarationStatementSyntax declaration)
    {
        if (declaration.Declaration.Variables.Count != 1 ||
            declaration.Declaration.Variables[0] is not { Initializer.Value: { } value } variable ||
            value is AwaitExpressionSyntax)
        {
            return false;
        }

        if (model.GetDeclaredSymbol(variable, ct) is not ILocalSymbol local ||
            model.GetOperation(value, ct) is not IInvocationOperation call ||
            call.Arguments.Length != 1 || !State(ArgAt(call, 0)) ||
            !Same(local.Type, call.Type) || call.TargetMethod.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(ct)
                is not MethodDeclarationSyntax { ExpressionBody.Expression: MemberAccessExpressionSyntax member } ||
            model.Compilation.GetSemanticModel(member.SyntaxTree).GetOperation(member, ct)
                is not IPropertyReferenceOperation { Instance: IParameterReferenceOperation input } ||
            !Same(input.Parameter, call.TargetMethod.Parameters[0]))
        {
            throw InvalidFlow(value, "Use a static binding that reads a single immutable property.");
        }

        _ = Binding(call.TargetMethod);
        projections.Add(local, call);
        return true;
    }

    private (ExpressionSyntax Received, ExpressionSyntax Expired, ILocalSymbol? Capture) PaymentArms(
        SwitchExpressionSyntax expression, ILocalSymbol signal)
    {
        if (Property(expression.GoverningExpression, signal, "Received"))
        {
            return (Arm(expression, true), Arm(expression, false), null);
        }

        if (model.GetOperation(expression.GoverningExpression, ct) is ILocalReferenceOperation reference &&
            Same(reference.Local, signal))
        {
            ExpressionSyntax? success = null;
            ExpressionSyntax? failure = null;
            ILocalSymbol? capture = null;
            foreach (var arm in expression.Arms)
            {
                if (arm.Pattern is not RecursivePatternSyntax { Type: null, Designation: null, PositionalPatternClause: null,
                    PropertyPatternClause: { Subpatterns: var props } } ||
                    props.Count < 1 || props[0].NameColon?.Name.Identifier.ValueText != "Received" ||
                    props[0].Pattern is not ConstantPatternSyntax { Expression: LiteralExpressionSyntax literal } ||
                    literal.Token.Value is not bool received)
                {
                    throw GuardDiagnostics.Unsupported(arm);
                }

                if (!received && props.Count == 1)
                {
                    failure = arm.Expression;
                }
                else if (received && props.Count == 2 && props[1].NameColon?.Name.Identifier.ValueText == "Value" &&
                    props[1].Pattern is VarPatternSyntax { Designation: SingleVariableDesignationSyntax name })
                {
                    success = arm.Expression;
                    capture = model.GetDeclaredSymbol(name, ct) as ILocalSymbol;
                }
            }

            if (success != null && failure != null && capture != null)
            {
                return (success, failure, capture);
            }
        }

        throw InvalidFlow(expression, "Cover both signal outcomes and bind the payload only on delivery.");
    }

    private bool Sequence(IReadOnlyList<StatementSyntax> statements, List<string> plan)
    {
        var terminal = false;
        for (var i = 0; i < statements.Count; i++)
        {
            var statement = statements[i];
            if (terminal)
            {
                throw InvalidFlow(statement, "Remove unreachable operations.");
            }

            switch (statement)
            {
                case ExpressionStatementSyntax { Expression: AwaitExpressionSyntax awaited }:
                    CheckLive(awaited, null);
                    if (model.GetOperation(awaited, ct) is IAwaitOperation { Operation: IInvocationOperation { TargetMethod.Name: "DelayAsync" } })
                    {
                        var delay = Await(awaited, "DelayAsync");
                        plan.Add($"Delay({Key(delay)}, {Duration(Arg(delay, "delay"))})");
                    }
                    else
                    {
                        var dispatch = Await(awaited, "DispatchAsync");
                        plan.Add(Dispatch(dispatch, out _));
                    }

                    break;
                case ExpressionStatementSyntax step:
                    var update = Intrinsic(model.GetOperation(step.Expression, ct), step, "Step");
                    plan.Add($"Step({Key(update)}, {Projection(Arg(update, "state"))})");
                    break;
                case ReturnStatementSyntax { Expression: { } expression }:
                    var finish = Intrinsic(model.GetOperation(expression, ct), expression, "Finish");
                    if (!State(Arg(finish, "state")))
                    {
                        throw InvalidFlow(expression, "Apply the update through a named Step before returning the state.");
                    }

                    plan.Add($"Finish({Key(finish)})");
                    terminal = true;
                    break;
                case IfStatementSyntax choice:
                    terminal = Choice(choice, plan, null);
                    break;
                case LocalDeclarationStatementSyntax local when i + 1 < statements.Count && statements[i + 1] is IfStatementSyntax next:
                    var (approval, result) = Local(local, "ApproveAsync");
                    if (model.GetOperation(next.Condition, ct) is not ILocalReferenceOperation use || !Same(use.Local, result))
                    {
                        throw InvalidFlow(next.Condition, "Branch directly on the approval result.", result);
                    }

                    CheckLive(approval.Syntax.Parent!, null);
                    terminal = Choice(next, plan, approval);
                    i++;
                    break;
                case SwitchStatementSyntax routes:
                    terminal = Routes(routes, plan);
                    break;
                default:
                    throw GuardDiagnostics.Unsupported(statement);
            }
        }

        return terminal;
    }

    private bool Choice(IfStatementSyntax choice, List<string> target, IInvocationOperation? approval)
    {
        if (choice.Statement is not BlockSyntax yes || choice.Else?.Statement is not BlockSyntax no)
        {
            throw InvalidFlow(choice, "Use explicit if and else blocks.");
        }

        var accepted = new List<string>();
        var rejected = new List<string>();
        var exits = Sequence(yes.Statements, accepted);
        if (Sequence(no.Statements, rejected) != exits || accepted.Count == 0 || rejected.Count == 0)
        {
            throw InvalidFlow(choice, "Both paths must terminate or both must join the next operation.");
        }

        if (choice.Condition is AwaitExpressionSyntax awaited)
        {
            CheckLive(awaited, null);
            approval = Await(awaited, "ApproveAsync");
        }

        if (approval != null)
        {
            if (!exits || Arg(approval, "permission").ConstantValue is not { HasValue: true, Value: string permission })
            {
                throw InvalidFlow(choice, "Supply a constant permission and two terminal approval outcomes.");
            }

            target.Add($"Approve({Key(approval)}, {Quote(permission)}, timeout: {Duration(Arg(approval, "timeout"))}, " +
                $"onRejectedOrTimedOut: [{string.Join(", ", rejected)}])");
            target.AddRange(accepted);
        }
        else
        {
            var decision = Intrinsic(model.GetOperation(choice.Condition, ct), choice.Condition, "Decide");
            target.Add($"Switch({Key(decision)}, [When(\"true\", {Projection(Arg(decision, "condition"))}, [{string.Join(", ", accepted)}])], " +
                $"otherwise: [{string.Join(", ", rejected)}], otherwiseLabel: \"false\")");
        }

        return exits;
    }

    private bool Routes(SwitchStatementSyntax statement, List<string> plan)
    {
        var route = Intrinsic(model.GetOperation(statement.Expression, ct), statement.Expression, "Route");
        if (Arg(route, "choice") is not IInvocationOperation select || !select.TargetMethod.IsStatic ||
            select.Arguments.Length != 1 || !State(ArgAt(select, 0)) ||
            select.Type is not INamedTypeSymbol { TypeKind: TypeKind.Enum } type)
        {
            throw InvalidFlow(statement.Expression, "Choose an enum with a static selector over workflow state.");
        }

        var seen = new HashSet<object>();
        var cases = new List<string>();
        bool? exits = null;
        var hasDefault = false;
        foreach (var section in statement.Sections)
        {
            var statements = section.Statements;
            if (section.Labels.Count == 1 && section.Labels[0] is DefaultSwitchLabelSyntax &&
                statements.Count == 1 && statements[0] is ReturnStatementSyntax { Expression: { } fallback })
            {
                _ = Intrinsic(model.GetOperation(fallback, ct), fallback, "Unreachable");
                hasDefault = true;
                continue;
            }

            if (section.Labels.Count != 1 || section.Labels[0] is not CaseSwitchLabelSyntax label ||
                model.GetOperation(label.Value, ct) is not IFieldReferenceOperation { Field: { ConstantValue: { } value } member } ||
                !Same(member.ContainingType, type) || !seen.Add(value) ||
                statements.Count < 2 || statements[0] is not ExpressionStatementSyntax first)
            {
                throw InvalidFlow(section, "Use one distinct enum member and a stable label per case.");
            }

            var marker = Intrinsic(model.GetOperation(first.Expression, ct), first.Expression, "Label");
            if (Arg(marker, "label").ConstantValue is not { HasValue: true, Value: string name })
            {
                throw InvalidFlow(first, "Give each case a constant label.");
            }

            var region = statements.Skip(1).ToList();
            var joins = region.Last() is BreakStatementSyntax;
            if (joins)
            {
                region.RemoveAt(region.Count - 1);
            }

            var steps = new List<string>();
            var terminal = Sequence(region, steps);
            if (terminal == joins || steps.Count == 0 || (exits.HasValue && exits.Value != terminal))
            {
                throw InvalidFlow(section, "Use a consistent return or break on every path.");
            }

            exits = terminal;
            cases.Add($"When({Display(type)}.@{member.Name}, {Quote(name)}, [{string.Join(", ", steps)}])");
        }

        if (type.GetMembers().OfType<IFieldSymbol>().Count(f => f.HasConstantValue) != seen.Count ||
            exits == null || hasDefault != exits.Value)
        {
            throw InvalidFlow(statement, "Cover every enum member. A terminal switch needs a checked Unreachable default.");
        }

        plan.Add($"Branch({Key(route)}, {Display(select.TargetMethod.ContainingType)}.@{select.TargetMethod.Name}, [{string.Join(", ", cases)}])");
        return exits.Value;
    }
}
