using Microsoft.CodeAnalysis.Operations;
using static Bifrost.Generators.Services.AuthoringSymbols;

namespace Bifrost.Generators.Services;

/// <summary>Check the bound operations before any syntax is discarded by graph lowering.</summary>
internal static class Determinism
{
    internal static void Validate(SemanticModel model, IMethodSymbol body, BlockSyntax block, CancellationToken ct)
    {
        var checker = new Checker(model.Compilation, body, ct);
        checker.Inspect(model.GetOperation(block, ct) ?? throw GuardDiagnostics.Unsupported(block), inBinding: false);
    }

    private sealed class Checker(Compilation compilation, IMethodSymbol body, CancellationToken ct)
    {
        private readonly HashSet<IMethodSymbol> inspected = new(SymbolEqualityComparer.Default);
        private readonly INamedTypeSymbol? binding = GetAuthoringType(compilation, "Bifrost.Services.Routes.BindingAttribute");
        private readonly INamedTypeSymbol? service = GetAuthoringType(compilation, "Bifrost.Services.ServiceAttribute");
        private readonly INamedTypeSymbol? job = GetAuthoringType(compilation, "Bifrost.Services.Routes.Job`2");
        private readonly INamedTypeSymbol? signal = GetAuthoringType(compilation, "Bifrost.Execution.WorkflowSignal`1");
        private readonly INamedTypeSymbol? response = body.Parameters[0].Type.ContainingAssembly
            .GetTypeByMetadataName("Bifrost.Experimental.SignalResult`1");

        internal void Inspect(IOperation root, bool inBinding)
        {
            var pending = new Stack<IOperation>();
            pending.Push(root);
            while (pending.Count > 0)
            {
                ct.ThrowIfCancellationRequested();
                var op = pending.Pop();
                switch (op)
                {
                    case INameOfOperation name:
                        if (!inBinding && name.Parent is IArgumentOperation { Parent: IInvocationOperation dispatch } &&
                            Intrinsic(dispatch) && dispatch.TargetMethod.Name == "DispatchAsync")
                        {
                            foreach (var method in compilation.GetSemanticModel(name.Syntax.SyntaxTree).GetMemberGroup(name.Argument.Syntax, ct)
                                .OfType<IMethodSymbol>().Where(Annotated))
                            {
                                InspectBinding(method, name.Syntax);
                            }
                        }

                        continue;
                    case IInvocationOperation call:
                        CheckCall(call, inBinding);
                        break;
                    case IPropertyReferenceOperation member:
                        CheckProperty(member, inBinding);
                        break;
                    case IAwaitOperation step:
                        if (step.Operation is not IInvocationOperation awaited || !Intrinsic(awaited))
                        {
                            if (step.Operation is IInvocationOperation fake && ContextMethod(fake.TargetMethod.Name))
                            {
                                throw GuardDiagnostics.Unsupported(fake.Syntax);
                            }

                            throw DiagnosticRules.Unsafe(step.Operation.Syntax, body, "Only workflow context operations can suspend.");
                        }

                        break;
                    case IBranchOperation { BranchKind: BranchKind.Break }:
                        break;
                    case ILoopOperation or IUsingOperation or IUsingDeclarationOperation or ILockOperation or ITryOperation or
                        IThrowOperation or IBranchOperation or ILocalFunctionOperation or IAnonymousFunctionOperation or IDelegateCreationOperation:
                        throw DiagnosticRules.Control(op.Syntax, body);
                    case IConversionOperation conversion when conversion.OperatorMethod is null && !conversion.IsChecked &&
                        (conversion.Conversion.IsIdentity || conversion.ConstantValue.HasValue ||
                         (conversion.IsImplicit && conversion.Conversion.IsNumeric)):
                    case IUnaryOperation { OperatorMethod: null, IsChecked: false }:
                    case IBinaryOperation { OperatorMethod: null, IsChecked: false,
                        OperatorKind: not (BinaryOperatorKind.Divide or BinaryOperatorKind.Remainder) }:
                    case IFieldReferenceOperation { Field.IsConst: true }:
                    case IWithOperation copy when DataRecord(copy.Type) && copy.CloneMethod is null or { IsImplicitlyDeclared: true }:
                    case ISimpleAssignmentOperation { Parent.Parent: IWithOperation, Target: IPropertyReferenceOperation }:
                    case IInstanceReferenceOperation { IsImplicit: true }:
                    case IVariableDeclaratorOperation { Symbol.RefKind: RefKind.None }:
                    case IBlockOperation or IExpressionStatementOperation or IVariableDeclarationGroupOperation or
                        IVariableDeclarationOperation or IVariableInitializerOperation or IReturnOperation or
                        ILocalReferenceOperation or IParameterReferenceOperation or IArgumentOperation or
                        ILiteralOperation or IDefaultValueOperation or ITypeOfOperation or IObjectOrCollectionInitializerOperation or
                        IConditionalOperation or ISwitchExpressionOperation or ISwitchExpressionArmOperation or
                        ISwitchOperation or ISwitchCaseOperation or ISingleValueCaseClauseOperation or IDefaultCaseClauseOperation or
                        IPatternCaseClauseOperation or IConstantPatternOperation or IDiscardPatternOperation or ITypePatternOperation or
                        IDeclarationPatternOperation or IRecursivePatternOperation { DeconstructSymbol: null } or IPropertySubpatternOperation or
                        IIsPatternOperation or IParenthesizedOperation:
                        break;
                    default:
                        throw DiagnosticRules.Unsafe(op.Syntax, body,
                            $"The operation '{op.Kind}' can change state, call user code or alter exception behavior.");
                }

                foreach (var child in op.ChildOperations.Reverse())
                {
                    pending.Push(child);
                }
            }
        }

        private static bool ContextMethod(string name) => name is
            "DelayAsync" or "DispatchAsync" or "WaitForSignalAsync" or "ApproveAsync" or
            "Step" or "Decide" or "Route" or "Label" or "Finish" or "Unreachable";

        private bool Intrinsic(IInvocationOperation call) =>
            call.Instance is IParameterReferenceOperation p && Is(p.Parameter, body.Parameters[0]) &&
            Is(call.TargetMethod.ContainingType, body.Parameters[0].Type) && ContextMethod(call.TargetMethod.Name);

        private bool Annotated(IMethodSymbol method) => method.GetAttributes().Any(a => Is(a.AttributeClass, binding));

        private void CheckCall(IInvocationOperation call, bool inBinding)
        {
            var method = call.TargetMethod;
            if (!inBinding)
            {
                if (Intrinsic(call)) return;
                if (ContextMethod(method.Name)) throw GuardDiagnostics.Unsupported(call.Syntax);
                if (method.Name == "FromDays" && method.IsStatic &&
                    Is(method.ContainingType, body.Parameters[0].Type.GetMembers("DelayAsync").OfType<IMethodSymbol>()
                        .FirstOrDefault()?.Parameters[1].Type)) return;
                if (Annotated(method) ||
                    (method.ReturnType.TypeKind == TypeKind.Enum &&
                     call.Parent is IArgumentOperation { Parent: IInvocationOperation route } &&
                     route.TargetMethod.Name == "Route" && Intrinsic(route)))
                {
                    InspectBinding(method, call.Syntax);
                    return;
                }
            }
            else if (IsReceiptReader(method))
            {
                return;
            }

            throw DiagnosticRules.Unsafe(call.Syntax, body, "This call has no verified deterministic binding.");
        }

        private void InspectBinding(IMethodSymbol method, SyntaxNode site)
        {
            if (!inspected.Add(method)) return;
            if (!method.IsStatic || method.IsAsync || method.Arity != 0 || method.Parameters.Any(p => p.RefKind != RefKind.None) ||
                method.ContainingType.StaticConstructors.Length != 0 ||
                method.DeclaringSyntaxReferences.Length != 1 ||
                method.DeclaringSyntaxReferences[0].GetSyntax(ct) is not MethodDeclarationSyntax { ExpressionBody: { } expression } ||
                compilation.GetSemanticModel(expression.SyntaxTree).GetOperation(expression, ct) is not IBlockOperation bound)
            {
                throw DiagnosticRules.Unsafe(site, body, "Supply a static expression-bodied binding without type initialization.");
            }

            Inspect(bound, inBinding: true);
        }

        private bool IsReceiptReader(IMethodSymbol method)
        {
            if (method.Parameters.Length != 1 || !Is(method.Parameters[0].Type, method.ReturnType) ||
                method.DeclaringSyntaxReferences.Length != 1) return false;
            var version = method.DeclaringSyntaxReferences[0].GetSyntax(ct).DescendantNodes().OfType<LiteralExpressionSyntax>()
                .Select(n => n.Token.Value).OfType<int>().FirstOrDefault();
            return StateSlots.ValidReader(compilation, method, version, ct);
        }

        private void CheckProperty(IPropertyReferenceOperation member, bool inBinding)
        {
            var property = member.Property;
            if (!inBinding && property.IsStatic && property.SetMethod is null &&
                (Is(property.Type.OriginalDefinition, job) || Is(property.Type.OriginalDefinition, signal)) &&
                property.ContainingType.GetAttributes().Any(a => Is(a.AttributeClass, service)) &&
                property.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax(ct) is PropertyDeclarationSyntax
                    { Initializer: not null, AccessorList.Accessors.Count: 1 } auto &&
                auto.AccessorList!.Accessors[0] is { Body: null, ExpressionBody: null }) return;
            if (!property.IsStatic && Is(property.ContainingType.OriginalDefinition, response)) return;
            if (!property.IsStatic && DataRecord(property.ContainingType))
            {
                if (property.SetMethod is { IsInitOnly: false } && Is(property.ContainingType, body.Parameters[1].Type))
                {
                    throw new GuardDiagnostics(member.Syntax.GetLocation(), "Use immutable init-only state.", "BF123", body.Locations[0]);
                }

                if (property.DeclaringSyntaxReferences.Length == 1 && property.DeclaringSyntaxReferences[0].GetSyntax(ct) is ParameterSyntax &&
                    property.SetMethod is { IsInitOnly: true }) return;
            }

            throw DiagnosticRules.Unsafe(member.Syntax, body, "Read only immutable positional properties and verified catalog members.");
        }

        private bool DataRecord(ITypeSymbol? type) =>
            type is INamedTypeSymbol { IsRecord: true, IsSealed: true, StaticConstructors.Length: 0 } data &&
            data.BaseType?.SpecialType is SpecialType.System_Object or SpecialType.System_ValueType &&
            data.DeclaringSyntaxReferences.Length == 1 &&
            data.DeclaringSyntaxReferences[0].GetSyntax(ct) is RecordDeclarationSyntax { ParameterList: not null } record &&
            record.Members.All(m => m is not ConstructorDeclarationSyntax);
    }
}
