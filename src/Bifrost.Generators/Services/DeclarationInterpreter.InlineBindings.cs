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

        var expression = CheckedInlineExpression.Lower(this, lambda);
        var binding = lambda.Symbol.GetAttributes().FirstOrDefault(a =>
            a.AttributeClass is { } type && this.IsType(type, Routes + "BindingAttribute"));
        var workflow = ctx.Flow.Key;
        var identity = FormattableString.Invariant($"wf:{workflow.Name.Length}:{workflow.Name}:{workflow.Version}:{key.Length}:{key}:{role}");
        var id = binding?.ConstructorArguments[0].Value as string ??
            (identity.Length <= 128 ? identity : "wf:" + PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(identity)));
        return ServiceBuilder.DeclareBinding(this.RegisterBinding(id, expression, ServiceRole.Coordinator, lambda), output, inputs);
    }

    private static DeclarationException UnsafeBinding(IOperation operation)
    {
        var location = operation.Syntax.GetLocation();
        return new(new("BF114", "binding",
            "Use a static expression lambda over recorded facts and immutable records. Move side effects or unverified calls to a job.")
            { Source = Source(location) }, location);
    }

    private static readonly string[] FrameworkValueRecords =
    [
        "Bifrost.Services.OperationKey",
        "Bifrost.Services.VersionedKey",
        "Bifrost.Services.DispatchFailure",
        "Bifrost.Services.DispatchCancellation",
        "Bifrost.Services.DispatchSupersession",
        "Bifrost.Services.DispatchReviewRequired",
        "Bifrost.Services.CompensationContext",
        "Bifrost.Services.JoinedWorkflowArm`1",
        "Bifrost.Services.CompletionReceipt",
        "Bifrost.Services.TerminalApproval",
        "Bifrost.Services.ScheduleOccurrence",
        "Bifrost.Services.DispatchOutcome`1+Succeeded",
        "Bifrost.Services.DispatchOutcome`1+Failed",
        "Bifrost.Services.DispatchOutcome`1+Cancelled",
        "Bifrost.Services.DispatchOutcome`1+Superseded",
        "Bifrost.Services.DispatchOutcome`1+ReviewRequired",
    ];

    private bool IsFrameworkValueRecord(INamedTypeSymbol type)
    {
        var definition = type.OriginalDefinition;
        foreach (var metadataName in FrameworkValueRecords)
        {
            if (this.IsType(definition, metadataName))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsRecordProperty(IPropertySymbol property) =>
        !property.IsVirtual && !property.IsOverride && !property.IsIndexer && !property.IsPartialDefinition &&
        property.PartialDefinitionPart is null && !property.IsExtern && !property.IsAbstract &&
        property.ContainingType.IsRecord && property.GetMethod is { } getter &&
        this.compilation.IsSymbolAccessibleWithin(getter, this.compilation.Assembly) &&
        (this.IsFrameworkValueRecord(property.ContainingType) ||
            property.DeclaringSyntaxReferences.SingleOrDefault()?.GetSyntax() switch
            {
                ParameterSyntax => true,
                PropertyDeclarationSyntax { AccessorList: { } list } => list.Accessors.All(a => a.Body is null && a.ExpressionBody is null),
                _ => false,
            });

    private bool IsDataRecord(INamedTypeSymbol type) =>
        (this.IsFrameworkValueRecord(type) && this.CanName(type)) ||
        (type is { IsRecord: true, IsSealed: true } && (type.IsValueType || type.BaseType?.SpecialType == SpecialType.System_Object)
            && this.compilation.IsSymbolAccessibleWithin(type, this.compilation.Assembly)
            && type.DeclaringSyntaxReferences.Length != 0
            && type.DeclaringSyntaxReferences.All(r => r.GetSyntax() is RecordDeclarationSyntax declaration &&
                declaration.Members.All(member => member is MethodDeclarationSyntax ||
                    member is PropertyDeclarationSyntax { Initializer: null, AccessorList: { } list } &&
                    list.Accessors.All(a => a.Body is null && a.ExpressionBody is null))));
}
