// =============================================================================
// <copyright file="DeclarationInterpreter.InlineBindings.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private string OccurrenceKey(IInvocationOperation call) =>
        call.TargetMethod.Name == "Dispatch" && ServiceArgByName(call, "key") is null
            ? Reference(this.RequiredServiceArg(call, "job"), this.routeJobs).Key.Name
            : this.Value<string>(this.RequiredServiceArg(call, "key"));

    private void CheckDispatchOccurrence(ServiceFlowContext ctx, IInvocationOperation call, string job)
    {
        var inferred = ServiceArgByName(call, "key") is null;
        if (ctx.DispatchKeys.TryGetValue(job, out var earlierInferred) && (inferred || earlierInferred))
        {
            var location = this.RequiredServiceArg(call, "job").Syntax.GetLocation();
            throw new DeclarationException(new("BF115", "dispatch",
                $"Job '{job}' occurs more than once. Supply a distinct explicit key for each Dispatch.") { Source = Source(location) }, location);
        }

        ctx.DispatchKeys[job] = inferred;
    }

    private BindingReference FlowBinding(ServiceFlowContext ctx, string key, string role, IOperation argument,
        string output, params string[] inputs)
    {
        var target = argument is IDelegateCreationOperation creation ? creation.Target : argument;
        if (target is not IAnonymousFunctionOperation lambda)
        {
            return this.RouteFunction(argument, output, inputs);
        }

        if (!lambda.Symbol.IsStatic || lambda.Symbol.IsAsync || lambda.Syntax is not LambdaExpressionSyntax { Body: ExpressionSyntax })
        {
            throw UnsafeBinding(lambda);
        }

        var unsafePart = lambda.Body.DescendantsAndSelf().Where(operation => !this.IsDeterministic(operation))
            .OrderBy(operation => operation.Syntax.SpanStart).ThenBy(operation => operation.Syntax.Span.Length).FirstOrDefault();
        if (unsafePart is not null)
        {
            throw UnsafeBinding(unsafePart);
        }

        var binding = lambda.Symbol.GetAttributes().FirstOrDefault(a =>
            a.AttributeClass is { } type && this.IsType(type, Routes + "BindingAttribute"));
        var workflow = ctx.Flow.Key;
        var identity = FormattableString.Invariant($"wf:{workflow.Name.Length}:{workflow.Name}:{workflow.Version}:{key.Length}:{key}:{role}");
        var id = binding?.ConstructorArguments[0].Value as string ??
            (identity.Length <= 128 ? identity : "wf:" + PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(identity)));
        return ServiceBuilder.DeclareBinding(this.RegisterBinding(id, lambda.Symbol, ServiceRole.Coordinator, lambda), output, inputs);
    }

    private static DeclarationException UnsafeBinding(IOperation operation)
    {
        var location = operation.Syntax.GetLocation();
        return new(new("BF114", "binding",
            "Use a static expression lambda over recorded facts and immutable records. Move side effects or unverified calls to a job.")
            { Source = Source(location) }, location);
    }

    private bool IsDeterministic(IOperation operation) => operation switch
    {
        IBlockOperation or IReturnOperation or IInstanceReferenceOperation => operation.IsImplicit,
        IParameterReferenceOperation or ILiteralOperation or IDefaultValueOperation or IArgumentOperation => true,
        IFieldReferenceOperation field => field.Field.HasConstantValue &&
            (field.Field.Type.TypeKind != TypeKind.Enum || this.compilation.IsSymbolAccessibleWithin(field.Field, this.compilation.Assembly)),
        IPropertyReferenceOperation property => property.Instance is not null && this.IsRecordProperty(property.Property),
        IObjectCreationOperation creation => creation.Constructor is { } ctor && this.IsDataRecord(ctor.ContainingType)
            && ctor.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() is RecordDeclarationSyntax,
        IWithOperation { Type: INamedTypeSymbol type } => this.IsDataRecord(type),
        IObjectOrCollectionInitializerOperation => true,
        ISimpleAssignmentOperation { Parent: IObjectOrCollectionInitializerOperation,
            Target: IPropertyReferenceOperation { Instance: IInstanceReferenceOperation { IsImplicit: true } } } => true,
        IConversionOperation conversion => conversion.OperatorMethod is null && !conversion.Conversion.IsUserDefined,
        IBinaryOperation binary => binary.OperatorMethod is null && binary.Type?.TypeKind != TypeKind.Dynamic
            && (binary.Type?.SpecialType != SpecialType.System_String ||
                (binary.LeftOperand.Type?.SpecialType == SpecialType.System_String && binary.RightOperand.Type?.SpecialType == SpecialType.System_String)),
        IUnaryOperation unary => unary.OperatorMethod is null && unary.Type?.TypeKind != TypeKind.Dynamic,
        IConditionalOperation or ICoalesceOperation or IIsPatternOperation or IConstantPatternOperation
            or IDiscardPatternOperation or ITypePatternOperation or IRelationalPatternOperation => true,
        ISwitchExpressionOperation choice => choice.IsExhaustive,
        ISwitchExpressionArmOperation arm => arm.Guard is null,
        IInvocationOperation call => call.TargetMethod.IsStatic && this.IsType(call.TargetMethod.ContainingType, "System.TimeSpan")
            && call.TargetMethod.Name is "FromDays" or "FromHours" or "FromMinutes" or "FromSeconds" or "FromMilliseconds" or "FromTicks",
        _ => false,
    };

    private bool IsRecordProperty(IPropertySymbol property) =>
        !property.IsVirtual && !property.IsOverride && !property.IsIndexer &&
        property.ContainingType.IsRecord && property.GetMethod is { } getter &&
        this.compilation.IsSymbolAccessibleWithin(getter, this.compilation.Assembly) &&
        (property.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() switch
        {
            ParameterSyntax => true,
            PropertyDeclarationSyntax { AccessorList: { } list } => list.Accessors.All(a => a.Body is null && a.ExpressionBody is null),
            _ => false,
        });

    private bool IsDataRecord(INamedTypeSymbol type) =>
        type is { IsRecord: true, IsSealed: true } && (type.IsValueType || type.BaseType?.SpecialType == SpecialType.System_Object)
        && this.compilation.IsSymbolAccessibleWithin(type, this.compilation.Assembly)
        && type.DeclaringSyntaxReferences.Length != 0
        && type.DeclaringSyntaxReferences.All(r => r.GetSyntax() is RecordDeclarationSyntax declaration &&
            declaration.Members.All(member => member is MethodDeclarationSyntax ||
                member is PropertyDeclarationSyntax { Initializer: null, AccessorList: { } list } &&
                list.Accessors.All(a => a.Body is null && a.ExpressionBody is null)));
}
