using System.Globalization;
using Microsoft.CodeAnalysis.FlowAnalysis;
using Microsoft.CodeAnalysis.Operations;
using static Bifrost.Generators.Services.DeclarationReader;

namespace Bifrost.Generators.Services;

internal sealed partial class MethodLowering(SemanticModel model, IMethodSymbol body, AttributeData identity, CancellationToken ct)
{
    private readonly List<string> items = [];
    private readonly Dictionary<string, Location> locations = new(StringComparer.Ordinal);

    internal IReadOnlyDictionary<string, Location> Locations => locations;

    internal ClassDeclarationSyntax Declaration()
    {
        var state = Display(body.Parameters[1].Type);
        var args = identity.ConstructorArguments;
        var name = body.ContainingType.DeclaringSyntaxReferences[0].GetSyntax(ct) as ClassDeclarationSyntax;
        var source = $@"[global::Bifrost.Services.Workflow({Quote((string)args[0].Value!)}, {(int)args[1].Value!}, {Quote((string)args[2].Value!)})]
            internal sealed class {name!.Identifier.Text} : global::Bifrost.Services.Workflow<{state}>
            {{
                public override global::Bifrost.Services.WorkflowPlan<{state}> Flow => [{string.Join(", ", items)}];
            }}";
        return (ClassDeclarationSyntax)SyntaxFactory.ParseMemberDeclaration(source, options: model.SyntaxTree.Options)!;
    }

    internal void Read(BlockSyntax block, ControlFlowGraph graph)
    {
        var statements = block.Statements;
        if (statements.Count != 4 || statements[0] is not ExpressionStatementSyntax delayStatement ||
            statements[3] is not ReturnStatementSyntax { Expression: SwitchExpressionSyntax outcome })
        {
            throw GuardDiagnostics.Unsupported(block);
        }

        var delay = Await(delayStatement.Expression, "DelayAsync");
        var (dispatch, receipt) = Local(statements[1], "DispatchAsync");
        var (wait, signal) = Local(statements[2], "WaitForSignalAsync");
        var points = graph.Blocks.Where(b => b.IsReachable).SelectMany(b => b.Operations.Append(b.BranchValue)
            .OfType<IOperation>().SelectMany(o => o.DescendantsAndSelf()).OfType<IAwaitOperation>()).ToArray();
        if (!points.Select(p => p.Operation.Syntax.Span).SequenceEqual(new[] { delay.Syntax.Span, dispatch.Syntax.Span, wait.Syntax.Span }))
        {
            throw GuardDiagnostics.Unsupported(block);
        }

        items.Add($"Delay({Key(delay)}, {Duration(Arg(delay, "delay"))})");
        items.Add(Dispatch(dispatch, out var success));
        if (!Property(outcome.GoverningExpression, signal, "Received") || outcome.Arms.Count != 2 ||
            outcome.Arms.Any(a => a.WhenClause != null) || wait.Arguments.Any(a => a.Parameter?.Name == "onTimedOut" && !a.IsImplicit))
        {
            throw GuardDiagnostics.Unsupported(outcome);
        }

        var yes = Terminal(Arm(outcome, true));
        var no = Terminal(Arm(outcome, false));
        if (yes.Reducer.Arguments.Length != 2 || !State(ArgAt(yes.Reducer, 0)) ||
            !Property(ArgAt(yes.Reducer, 1).Syntax, signal, "Value") || no.Reducer.Arguments.Length != 1)
        {
            throw GuardDiagnostics.Unsupported(outcome);
        }

        var slot = StateSlots.Validate(model.Compilation, body, dispatch, receipt, success, yes.Reducer.TargetMethod, no.Reducer.TargetMethod, ct);
        if (ArgAt(no.Reducer, 0) is not IWithOperation copy || !State(copy.Operand) ||
            copy.Initializer.Initializers.Length != 1 || copy.Initializer.Initializers[0] is not ISimpleAssignmentOperation
                { Target: IPropertyReferenceOperation member, Value: ILocalReferenceOperation use } ||
            member.Property.Name != slot || !Same(use.Local, receipt))
        {
            throw new GuardDiagnostics(no.Reducer.Syntax.GetLocation(),
                "Read the recorded dispatch result on the timeout edge. Do not read the previous state member.", "BF124", receipt.Locations[0]);
        }

        var payment = Catalog(Arg(wait, "signal"));
        items.Add($"AwaitSignal({Key(wait)}, {payment}, {Binding(yes.Reducer.TargetMethod)}, " +
            $"timeout: {Duration(Arg(wait, "timeout"))}, onTimedOut: {Binding(no.Reducer.TargetMethod)}, ifTimedOut: [Finish({no.Key})])");
        items.Add($"Finish({yes.Key})");
    }

    private string Dispatch(IInvocationOperation call, out IMethodSymbol success)
    {
        var job = Catalog(Arg(call, "job"));
        var request = Projection(Arg(call, "input"));
        var deadline = Projection(Arg(call, "deadline"));
        var attempts = Arg(call, "maxAttempts");
        if (attempts.ConstantValue is not { HasValue: true, Value: int count } || count < 1)
        {
            throw GuardDiagnostics.Unsupported(attempts.Syntax);
        }

        if (Arg(call, "reducers") is not ITypeOfOperation { TypeOperand: INamedTypeSymbol owner })
        {
            throw InvalidBinding(call.Syntax);
        }

        success = Reducer(call, owner, "success");
        var extra = new StringBuilder();
        foreach (var parameter in new[] { "onFailure", "onCancelled", "onSuperseded", "onReviewRequired" })
        {
            if (Arg(call, parameter).ConstantValue is { HasValue: true, Value: null })
            {
                continue;
            }

            extra.Append(", ").Append(parameter).Append(": ").Append(Binding(Reducer(call, owner, parameter)));
        }

        if (count != 1)
        {
            extra.Append(", policy: new(Retry: new global::Bifrost.Services.RetryPolicy(").Append(count.ToString(CultureInfo.InvariantCulture))
                .Append(", global::System.TimeSpan.Zero))");
        }

        return $"Dispatch({Key(call)}, {job}, {request}, {deadline}, {Binding(success)}{extra})";
    }

    private IMethodSymbol Reducer(IInvocationOperation call, INamedTypeSymbol owner, string parameter)
    {
        var arg = Arg(call, parameter);
        if (arg is not INameOfOperation named || arg.ConstantValue is not { HasValue: true, Value: string name } ||
            owner.GetMembers(name).Length != 1 || owner.GetMembers(name)[0] is not IMethodSymbol method ||
            !model.GetMemberGroup(named.Argument.Syntax, ct).Any(symbol => Same(symbol, method)))
        {
            throw InvalidBinding(arg.Syntax);
        }

        return method;
    }

    private static GuardDiagnostics InvalidBinding(SyntaxNode syntax) =>
        new(syntax.GetLocation(), "Use nameof on a unique, static [Binding] reducer or dispatch side effects to a job.", "BF122");

    private static string Display(ITypeSymbol type) => type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);

    private static string Quote(string value) => SymbolDisplay.FormatLiteral(value, true);

    private string Binding(IMethodSymbol method)
    {
        var attribute = model.Compilation.GetTypeByMetadataName("Bifrost.Services.Routes.BindingAttribute");
        if (!method.IsStatic || method.IsAsync || method.Arity != 0 || !method.GetAttributes().Any(a => Same(a.AttributeClass, attribute)))
        {
            throw InvalidBinding(method.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(ct) ?? body.DeclaringSyntaxReferences[0].GetSyntax(ct));
        }

        return Display(method.ContainingType) + ".@" + method.Name;
    }

    private string Projection(IOperation input) =>
        input is IInvocationOperation call && call.Arguments.Length == 1 && State(ArgAt(call, 0))
            ? Binding(call.TargetMethod) : throw InvalidBinding(input.Syntax);

    private bool State(IOperation value) => value is IParameterReferenceOperation p && Same(p.Parameter, body.Parameters[1]);

    private static string Catalog(IOperation op) =>
        op is IPropertyReferenceOperation { Property.IsStatic: true } field
            ? Display(field.Property.ContainingType) + ".@" + field.Property.Name : throw GuardDiagnostics.Unsupported(op.Syntax);

    private string Duration(IOperation op)
    {
        if (op is not IInvocationOperation { TargetMethod.Name: "FromDays" } call ||
            !Same(call.TargetMethod.ContainingType, model.Compilation.GetTypeByMetadataName("System.TimeSpan")) ||
            !call.TargetMethod.IsStatic || call.Arguments.Count(a => !a.IsImplicit) != 1 ||
            call.Arguments[0].Parameter?.Ordinal != 0 || ArgAt(call, 0).ConstantValue is not { HasValue: true, Value: { } days })
        {
            throw GuardDiagnostics.Unsupported(op.Syntax);
        }

        return "global::System.TimeSpan.FromDays(" + Convert.ToString(days, CultureInfo.InvariantCulture) + ")";
    }

    private string Key(IInvocationOperation op)
    {
        var arg = Arg(op, "key");
        if (arg.ConstantValue is not { HasValue: true, Value: string key } || string.IsNullOrWhiteSpace(key))
        {
            throw GuardDiagnostics.Unsupported(arg.Syntax);
        }

        if (locations.TryGetValue(key, out var first))
        {
            throw new GuardDiagnostics(arg.Syntax.GetLocation(), "Supply a distinct durable key for each occurrence.", "BF115", first);
        }

        locations.Add(key, op.Syntax.GetLocation());
        return Quote(key);
    }

    private static ExpressionSyntax Arm(SwitchExpressionSyntax expression, bool value)
    {
        var arm = expression.Arms.FirstOrDefault(a => a.Pattern is ConstantPatternSyntax { Expression: LiteralExpressionSyntax literal } &&
            literal.Token.Value is bool b && b == value);
        return arm?.Expression ?? throw GuardDiagnostics.Unsupported(expression);
    }

    private (string Key, IInvocationOperation Reducer) Terminal(ExpressionSyntax expression)
    {
        var finish = Intrinsic(model.GetOperation(expression, ct), expression, "Finish");
        return Arg(finish, "state") is IInvocationOperation reducer
            ? (Key(finish), reducer) : throw GuardDiagnostics.Unsupported(expression);
    }

    private bool Property(SyntaxNode syntax, ILocalSymbol variable, string property) =>
        model.GetOperation(syntax, ct) is IPropertyReferenceOperation { Instance: ILocalReferenceOperation local } read &&
        Same(local.Local, variable) && read.Property.Name == property;

    private (IInvocationOperation Call, ILocalSymbol Local) Local(StatementSyntax statement, string operation)
    {
        if (statement is not LocalDeclarationStatementSyntax { Declaration.Variables: { Count: 1 } variables } ||
            variables[0] is not { Initializer: { } init } variable ||
            model.GetDeclaredSymbol(variable, ct) is not ILocalSymbol local)
        {
            throw GuardDiagnostics.Unsupported(statement);
        }

        return (Await(init.Value, operation), local);
    }

    private IInvocationOperation Await(ExpressionSyntax syntax, string method) =>
        model.GetOperation(syntax, ct) is IAwaitOperation step
            ? Intrinsic(step.Operation, syntax, method) : throw GuardDiagnostics.Unsupported(syntax);

    private IInvocationOperation Intrinsic(IOperation? op, SyntaxNode syntax, string method) =>
        op is IInvocationOperation { Instance: IParameterReferenceOperation context } call &&
        Same(context.Parameter, body.Parameters[0]) && Same(call.TargetMethod.ContainingType, context.Type) &&
        call.TargetMethod.Name == method ? call : throw GuardDiagnostics.Unsupported(syntax);

    private static IOperation Arg(IInvocationOperation call, string name) =>
        call.Arguments.FirstOrDefault(a => a.Parameter?.Name == name)?.Value ?? throw GuardDiagnostics.Unsupported(call.Syntax);

    private static IOperation ArgAt(IInvocationOperation call, int ordinal) =>
        call.Arguments.First(a => a.Parameter?.Ordinal == ordinal).Value;
}
