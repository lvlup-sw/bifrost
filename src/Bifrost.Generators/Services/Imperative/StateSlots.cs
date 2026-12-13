using Microsoft.CodeAnalysis.Operations;
using static Bifrost.Generators.Services.AuthoringSymbols;

namespace Bifrost.Generators.Services;

/// <summary>Prove the one-slot invoice subset against the actual job and reducer symbols.</summary>
internal static class StateSlots
{
    internal static string Validate(Compilation compilation, IMethodSymbol body, IInvocationOperation dispatch,
        ILocalSymbol result, IMethodSymbol success, IMethodSymbol paid, IMethodSymbol timeout, CancellationToken ct)
    {
        var origin = dispatch.Syntax.GetLocation();
        GuardDiagnostics Reject(string message, ISymbol? related = null) =>
            new(origin, message, related: (related ?? result).Locations.FirstOrDefault());

        var contract = dispatch.TargetMethod.ContainingAssembly.GetTypeByMetadataName("Bifrost.Experimental.PersistedResultAttribute");
        var slots = body.GetAttributes().Where(a => Is(a.AttributeClass, contract)).ToArray();
        if (slots.Length != 1 || slots[0].ConstructorArguments.Length != 3 ||
            slots[0].ConstructorArguments[0].Value is not string member ||
            slots[0].ConstructorArguments[1].Value is not string schema ||
            slots[0].ConstructorArguments[2].Value is not int version ||
            version < 1 || !schema.EndsWith(".v" + version.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal) ||
            slots[0].NamedArguments.FirstOrDefault(pair => pair.Key == "Producer").Value.Value is not string producer ||
            dispatch.Arguments.FirstOrDefault(a => a.Parameter?.Name == "key")?.Value.ConstantValue is not { HasValue: true, Value: string key } ||
            producer != key)
        {
            throw Reject("Map one immutable result with [PersistedResult]. Match the producer key and versioned result schema.", body);
        }

        if (dispatch.Arguments.FirstOrDefault(a => a.Parameter?.Name == "job")?.Value is not IPropertyReferenceOperation job ||
            job.Property.Type is not INamedTypeSymbol jobType ||
            !Is(jobType.OriginalDefinition, GetAuthoringType(compilation, "Bifrost.Services.Routes.Job`2")) ||
            !Is(jobType.TypeArguments[1], result.Type) ||
            job.Property.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(ct) is not PropertyDeclarationSyntax { Initializer.Value: { } initializer } ||
            compilation.GetSemanticModel(initializer.SyntaxTree).GetOperation(initializer, ct) is not IObjectCreationOperation { Initializer: { } settings } ||
            !settings.Initializers.OfType<ISimpleAssignmentOperation>().Any(a =>
                a.Target is IPropertyReferenceOperation { Property.Name: "ResultSchema" } &&
                a.Value.ConstantValue is { HasValue: true, Value: string id } && id == schema))
        {
            throw Reject("Use a catalog job whose result type and explicit ResultSchema match the persisted result.");
        }

        var json = compilation.SourceModule.ReferencedAssemblySymbols.FirstOrDefault(a => a.Name == "System.Text.Json");
        AttributeData? Attribute(ISymbol target, string name) => target.GetAttributes().FirstOrDefault(a =>
            Is(a.AttributeClass, json?.GetTypeByMetadataName("System.Text.Json.Serialization." + name + "Attribute")));
        string? WireName(IPropertySymbol p) => Attribute(p, "JsonPropertyName")?.ConstructorArguments.FirstOrDefault().Value as string;

        if (body.Parameters.Last().Type is not INamedTypeSymbol state || !IsDataRecord(state, ct) ||
            result.Type is not INamedTypeSymbol receipt || !IsDataRecord(receipt, ct) ||
            state.GetMembers(member).FirstOrDefault() is not IPropertySymbol slot || !Is(slot.Type, receipt) ||
            slot.NullableAnnotation != NullableAnnotation.Annotated || WireName(slot) is not { Length: > 0 } wire ||
            slot.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(ct) is not ParameterSyntax { Default.Value.RawKind: (int)SyntaxKind.NullLiteralExpression })
        {
            throw Reject("Use a nullable positional slot with a stable [JsonPropertyName] and a null default on a sealed immutable record.", body);
        }

        foreach (var property in state.GetMembers().OfType<IPropertySymbol>().Where(p => p.DeclaredAccessibility == Accessibility.Public))
        {
            if (Attribute(property, "JsonIgnore") != null || Attribute(property, "JsonConverter") != null ||
                (!Is(property, slot) && (string.Equals(WireName(property) ?? property.Name, wire, StringComparison.OrdinalIgnoreCase) ||
                 (property.Type.SpecialType is not (SpecialType.System_Int32 or SpecialType.System_String) &&
                  !Is(property.Type, compilation.GetTypeByMetadataName("System.DateTimeOffset"))))))
            {
                throw Reject("Keep the serialized slot unique and state free of aliases, custom converters and mutable values.", property);
            }
        }

        var payload = receipt.GetMembers().OfType<IPropertySymbol>().Where(p => p.DeclaredAccessibility == Accessibility.Public).ToArray();
        if (payload.Length != 2 || Attribute(receipt, "JsonUnmappedMemberHandling")?.ConstructorArguments.FirstOrDefault().Value is not 1 ||
            Attribute(receipt, "JsonConverter") != null || Attribute(state, "JsonConverter") != null ||
            payload.Any(p => Attribute(p, "JsonRequired") == null || Attribute(p, "JsonIgnore") != null ||
                Attribute(p, "JsonConverter") != null || WireName(p) != null))
        {
            throw Reject("Use a strict receipt reader with required version and message fields.", receipt);
        }

        var binding = GetAuthoringType(compilation, "Bifrost.Services.Routes.BindingAttribute");
        ISimpleAssignmentOperation[] Writes(IMethodSymbol method)
        {
            if (!method.GetAttributes().Any(a => Is(a.AttributeClass, binding)) ||
                Expression(compilation, method, ct) is not IWithOperation { Operand: IParameterReferenceOperation source } update ||
                !Is(source.Parameter, method.Parameters[0]) || !Is(update.Type, state) ||
                update.Initializer.Initializers.Any(i => i is not ISimpleAssignmentOperation { Target: IPropertyReferenceOperation }))
            {
                throw Reject("Use a named [Binding] that directly returns an immutable state update.", method);
            }

            return update.Initializer.Initializers.Cast<ISimpleAssignmentOperation>().ToArray();
        }

        bool IsSlot(ISimpleAssignmentOperation write) => Is(((IPropertyReferenceOperation)write.Target).Property, slot);
        var saved = Writes(success);
        if (saved.Count(IsSlot) != 1 || saved.First(IsSlot).Value is not IInvocationOperation reader ||
            reader.Arguments.Length != 1 || reader.Arguments[0].Value is not IParameterReferenceOperation argument ||
            success.Parameters.Length != 2 || !Is(argument.Parameter, success.Parameters[1]) ||
            !Is(reader.Type, receipt) || !ValidReader(compilation, reader.TargetMethod, version, ct) ||
            saved.Any(w => !IsSlot(w) && !w.Value.ConstantValue.HasValue))
        {
            throw Reject("Validate the dispatched receipt version and nonempty message ID before assigning the slot on success.", success);
        }

        foreach (var terminal in new[] { paid, timeout })
        {
            var writes = Writes(terminal);
            if (writes.Count(IsSlot) != 1 || writes.First(IsSlot).Value.ConstantValue is not { HasValue: true, Value: null })
            {
                throw Reject("Clear the persisted result on every terminal payment path.", terminal);
            }

            var reads = 0;
            foreach (var write in writes)
            {
                if (write.Value.ConstantValue.HasValue) continue;
                if (Is(terminal, timeout) &&
                    write.Value is IPropertyReferenceOperation { Instance: IInvocationOperation call } &&
                    Is(call.TargetMethod, reader.TargetMethod) &&
                    call.Arguments.Length == 1 && call.Arguments[0].Value is IPropertyReferenceOperation { Instance: IParameterReferenceOperation from } read &&
                    Is(read.Property, slot) && Is(from.Parameter, timeout.Parameters[0]))
                {
                    reads++;
                    continue;
                }

                if (Is(terminal, paid) && write.Value is IBinaryOperation
                    {
                        OperatorMethod: null, OperatorKind: BinaryOperatorKind.Subtract,
                        LeftOperand: IPropertyReferenceOperation { Instance: IParameterReferenceOperation input } left,
                        RightOperand: IParameterReferenceOperation amount,
                    } && paid.Parameters.Length == 2 && Is(input.Parameter, paid.Parameters[0]) &&
                    Is(amount.Parameter, paid.Parameters[1]) && !saved.Any(w => Is(((IPropertyReferenceOperation)w.Target).Property, left.Property)))
                {
                    continue;
                }

                throw Reject("Read only unchanged state or the validated saved receipt. Dispatch other computations to a job.", terminal);
            }

            if (Is(terminal, timeout) && reads != 1)
            {
                throw Reject("Require the saved receipt on timeout using the same versioned reader as the success reducer.", timeout);
            }
        }

        return slot.Name;
    }

    private static bool IsDataRecord(INamedTypeSymbol type, CancellationToken ct) =>
        type is { IsRecord: true, IsSealed: true, BaseType.SpecialType: SpecialType.System_Object } &&
        type.DeclaringSyntaxReferences.Length == 1 &&
        type.DeclaringSyntaxReferences[0].GetSyntax(ct) is RecordDeclarationSyntax { ParameterList: not null, Members.Count: 0 };

    private static IOperation? Expression(Compilation compilation, IMethodSymbol method, CancellationToken ct) =>
        method.IsStatic && method.DeclaringSyntaxReferences.FirstOrDefault()?.GetSyntax(ct) is
            MethodDeclarationSyntax { ExpressionBody.Expression: { } expression }
            ? compilation.GetSemanticModel(expression.SyntaxTree).GetOperation(expression, ct) : null;

    internal static bool ValidReader(Compilation compilation, IMethodSymbol reader, int version, CancellationToken ct)
    {
        if (reader.Parameters.Length != 1 || reader.Parameters[0].RefKind != RefKind.None ||
            reader.ContainingType.StaticConstructors.Length != 0 || reader.Arity != 0 ||
            reader.Parameters[0].Type is not INamedTypeSymbol payload || !IsDataRecord(payload, ct) ||
            !Is(reader.ReturnType, payload) ||
            Expression(compilation, reader, ct) is not IConditionalOperation
            {
                Condition: IBinaryOperation
                {
                    OperatorKind: BinaryOperatorKind.ConditionalAnd, OperatorMethod: null,
                    LeftOperand: IIsPatternOperation { Value: IParameterReferenceOperation tested, Pattern: IRecursivePatternOperation { DeconstructSymbol: null, DeconstructionSubpatterns.Length: 0 } pattern },
                    RightOperand: IUnaryOperation { OperatorKind: UnaryOperatorKind.Not, Operand: IInvocationOperation check },
                },
                WhenTrue: IParameterReferenceOperation accepted,
                WhenFalse.Syntax: ThrowExpressionSyntax { Expression: ObjectCreationExpressionSyntax { Initializer: null, ArgumentList.Arguments.Count: 1 } failure },
            } || failure.ArgumentList.Arguments[0].Expression is not LiteralExpressionSyntax { RawKind: (int)SyntaxKind.StringLiteralExpression } ||
            !Is(tested.Parameter, reader.Parameters[0]) || !Is(accepted.Parameter, reader.Parameters[0]) ||
            pattern.PropertySubpatterns.Length != 1 || pattern.PropertySubpatterns[0] is not { Member: IPropertyReferenceOperation { Property: { Name: "Version", Type.SpecialType: SpecialType.System_Int32 } },
                Pattern: IConstantPatternOperation { Value.ConstantValue: { HasValue: true, Value: int expected } } } ||
            version != expected || check.TargetMethod.Name != "IsNullOrWhiteSpace" ||
            check.TargetMethod.ContainingType.SpecialType != SpecialType.System_String ||
            check.Arguments.Length != 1 || check.Arguments[0].Value is not IPropertyReferenceOperation { Property: { Name: "MessageId", Type.SpecialType: SpecialType.System_String }, Instance: IParameterReferenceOperation message } ||
            !Is(message.Parameter, reader.Parameters[0]))
        {
            return false;
        }

        return Is(compilation.GetSemanticModel(failure.SyntaxTree).GetTypeInfo(failure, ct).Type,
            compilation.GetTypeByMetadataName("System.Text.Json.JsonException"));
    }
}
