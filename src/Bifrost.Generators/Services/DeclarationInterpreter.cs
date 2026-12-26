// =============================================================================
// <copyright file="DeclarationInterpreter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Generators.ServiceModel;
using Bifrost.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private readonly Compilation compilation;
    private readonly IAssemblySymbol? authoringAssembly;
    private readonly IAssemblySymbol coreAssembly;
    private readonly HashSet<IAssemblySymbol> bindingAssemblies;
    private readonly Dictionary<(ServiceRole Role, string Id), BindingImplementation> bindings = [];
    private readonly Dictionary<SyntaxTree, SemanticModel> semanticModels = [];
    private readonly Dictionary<string, INamedTypeSymbol?> resolvedTypes = new(StringComparer.Ordinal);
    private readonly CancellationToken cancellationToken;

    internal Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>> HandleTypes { get; } = [];

    internal IReadOnlyDictionary<(ServiceRole Role, string Id), BindingImplementation> Bindings => this.bindings;

    internal DeclarationInterpreter(
        Compilation compilation, IEnumerable<IAssemblySymbol>? allowedBindingAssemblies, CancellationToken cancellationToken)
    {
        this.compilation = compilation;
        this.authoringAssembly = AuthoringSymbols.FindAuthoringAssembly(compilation);
        this.coreAssembly = compilation.GetSpecialType(SpecialType.System_Object).ContainingAssembly;
        this.cancellationToken = cancellationToken;
        this.bindingAssemblies = new HashSet<IAssemblySymbol>(SymbolEqualityComparer.Default) { compilation.Assembly };
        if (allowedBindingAssemblies is not null)
        {
            this.bindingAssemblies.UnionWith(allowedBindingAssemblies);
        }
    }

    private object? Evaluate(IOperation operation)
    {
        this.cancellationToken.ThrowIfCancellationRequested();
        if (operation.ConstantValue.HasValue)
        {
            return operation.ConstantValue.Value;
        }

        return operation switch
        {
            IConversionOperation conversion when conversion.OperatorMethod is null => this.Evaluate(conversion.Operand),
            IDelegateCreationOperation creation => this.Evaluate(creation.Target),
            IMethodReferenceOperation reference => this.ReadMethod(reference),
            IInvocationOperation invocation => this.Invoke(invocation),
            IObjectCreationOperation creation => this.Create(creation),
            IArrayCreationOperation { Initializer: { } array } => array.ElementValues.Select(this.Evaluate).ToArray(),
            IFieldReferenceOperation field => this.FrameworkField(field),
            IPropertyReferenceOperation property => this.FrameworkProperty(property),
            _ => throw Unsupported(operation, "The declaration uses an unsupported value or captured state."),
        };
    }

    private object? Invoke(IInvocationOperation invocation)
    {
        var method = invocation.TargetMethod;
        var type = method.ContainingType.OriginalDefinition;
        var arguments = invocation.Arguments.Where(argument => argument.ArgumentKind != ArgumentKind.DefaultValue)
            .ToDictionary(
                argument => (argument.Parameter ?? throw Unsupported(argument, "Resolved invocation argument requires a parameter.")).Ordinal,
                argument => this.Evaluate(argument.Value));
        var args = new Arguments(arguments, invocation);
        if (invocation.Instance is not null)
        {
            throw Unsupported(invocation, "Declare portable values directly in the descriptor initializer.");
        }

        return this.InvokeStatic(type, method.Name, args);
    }

    private object InvokeStatic(INamedTypeSymbol type, string name, Arguments args)
    {
        if (this.IsType(type, "Bifrost.Services.CadenceDefinition"))
        {
            return name switch
            {
                nameof(CadenceDefinition.CronExpression) => CadenceDefinition.CronExpression(args.At<string>(0)),
                nameof(CadenceDefinition.Every) when args.Count == 3 =>
                    CadenceDefinition.Every(args.At<TimeSpan>(0), args.Number(1), args.At<TimeSpan>(2)),
                nameof(CadenceDefinition.Every) => CadenceDefinition.Every(args.At<TimeSpan>(0)),
                nameof(CadenceDefinition.Once) => CadenceDefinition.Once(args.At<DateTimeOffset>(0)),
                nameof(CadenceDefinition.Custom) => CadenceDefinition.Custom(
                    args.At<string>(0), args.At<int>(1), args.At<string>(2), args.At<TimeSpan>(3)),
                _ => throw Unsupported(args.Operation, "Use one of the portable cadence factories."),
            };
        }

        if (this.IsType(type, "System.TimeSpan") && args.Count == 1)
        {
            return name switch
            {
                nameof(TimeSpan.FromTicks) => TimeSpan.FromTicks(args.Integer(0)),
                nameof(TimeSpan.FromMilliseconds) => TimeSpan.FromMilliseconds(args.Number(0)),
                nameof(TimeSpan.FromSeconds) => TimeSpan.FromSeconds(args.Number(0)),
                nameof(TimeSpan.FromMinutes) => TimeSpan.FromMinutes(args.Number(0)),
                nameof(TimeSpan.FromHours) => TimeSpan.FromHours(args.Number(0)),
                nameof(TimeSpan.FromDays) => TimeSpan.FromDays(args.Number(0)),
                _ => throw Unsupported(args.Operation, "Use a recognized constant duration factory."),
            };
        }

        throw Unsupported(args.Operation, "The declaration cannot execute an arbitrary static method.");
    }

    private object Create(IObjectCreationOperation creation)
    {
        if (creation.Constructor is not { } ctor)
        {
            throw Unsupported(creation, "The declaration cannot use an unresolved constructor.");
        }

        var args = new Arguments(creation.Arguments.ToDictionary(
            argument => (argument.Parameter ?? throw Unsupported(argument, "Resolved constructor argument requires a parameter.")).Ordinal,
            argument => this.Evaluate(argument.Value)), creation);
        if (this.IsType(ctor.ContainingType, "System.DateTimeOffset") && args.Count == 7 && creation.Initializer is null)
        {
            return new DateTimeOffset(args.Int(0), args.Int(1), args.Int(2), args.Int(3), args.Int(4), args.Int(5), args.At<TimeSpan>(6));
        }

        if (this.IsType(ctor.ContainingType, "System.DateTimeOffset") && creation.Initializer is null &&
            ctor.Parameters.Length == 2 && ctor.Parameters[0].Type.SpecialType == SpecialType.System_Int64)
        {
            return new DateTimeOffset(args.Integer(0), args.At<TimeSpan>(1));
        }

        throw Unsupported(creation, "The declaration cannot construct application objects.");
    }

    private object FrameworkField(IFieldReferenceOperation reference) => (reference.Field.Name, reference.Instance) switch
    {
        (nameof(TimeSpan.Zero), null) when this.IsType(reference.Field.ContainingType, "System.TimeSpan") => TimeSpan.Zero,
        ("UnixEpoch", null) when this.IsType(reference.Field.ContainingType, "System.DateTimeOffset") => new DateTimeOffset(1970, 1, 1, 0, 0, 0, TimeSpan.Zero),
        _ => throw Unsupported(reference, "Only C# constants and recognized framework constants may supply declaration values."),
    };

    private object FrameworkProperty(IPropertyReferenceOperation reference)
    {
        if (reference.Property.Name == nameof(TimeSpan.Zero) && reference.Instance is null &&
            this.IsType(reference.Property.ContainingType, "System.TimeSpan"))
        {
            return TimeSpan.Zero;
        }

        throw Unsupported(reference, "Application property getters cannot supply declaration values.");
    }

    private IMethodSymbol ReadMethod(IMethodReferenceOperation reference)
    {
        if (!reference.Method.IsStatic || reference.Instance is not null || reference.Method.MethodKind != MethodKind.Ordinary ||
            !this.bindingAssemblies.Contains(reference.Method.ContainingAssembly))
        {
            throw Unsupported(reference, "A named binding must be a static method in the declaring assembly or an explicitly allowed binding assembly.");
        }

        return reference.Method;
    }

    private string RegisterBinding(string id, BindingImplementation implementation, ServiceRole role, IOperation operation)
    {
        var key = (role, id);
        if (this.bindings.TryGetValue(key, out var existing) && !existing.SameSource(implementation))
        {
            throw Unsupported(operation, "A repeated binding id must refer to the same static method throughout this role.");
        }

        this.bindings[key] = implementation;
        this.locations[$"bindings/{role.ToString().ToLowerInvariant()}/{id}"] = InvocationLocation(operation);
        return id;
    }

    private bool IsType(INamedTypeSymbol type, string metadataName)
    {
        if (!this.resolvedTypes.TryGetValue(metadataName, out var expected))
        {
            expected = metadataName.StartsWith("Bifrost.", StringComparison.Ordinal)
                ? (this.authoringAssembly?.GetTypeByMetadataName(metadataName)
                    ?? AuthoringSymbols.GetAuthoringType(this.compilation, metadataName))
                : this.coreAssembly.GetTypeByMetadataName(metadataName);
            this.resolvedTypes.Add(metadataName, expected);
        }

        return AuthoringSymbols.Is(type, expected);
    }

    private static DeclarationException Unsupported(IOperation operation, string message)
    {
        return new(new CompilerDiagnostic("BF002", "declaration", message)
        {
            Source = Source(InvocationLocation(operation)),
        }, InvocationLocation(operation));
    }

    private sealed record Arguments(Dictionary<int, object?> Values, IOperation Operation)
    {
        public int Count => this.Values.Count;

        public object? Optional(int index) => this.Values.TryGetValue(index, out var value) ? value : null;

        public T At<T>(int index) => this.Optional(index) is T value
            ? value
            : throw Unsupported(this.Operation, $"Argument {index + 1} is not a valid portable declaration value.");

        public long Integer(int index) => this.Optional(index) switch
        {
            byte value => value,
            short value => value,
            int value => value,
            long value => value,
            _ => throw Unsupported(this.Operation, $"Argument {index + 1} requires a constant integer."),
        };

        public int Int(int index) => checked((int)this.Integer(index));

        public double Number(int index) => this.Optional(index) is double value ? value : this.Integer(index);
    }
}
