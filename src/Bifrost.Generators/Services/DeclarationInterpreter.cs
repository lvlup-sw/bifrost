// =============================================================================
// <copyright file="DeclarationInterpreter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Generators.ServiceModel;
using Strategos.Generators.ServiceModel.Compilation;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Operations;

namespace Strategos.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private readonly Compilation compilation;
    private readonly HashSet<IAssemblySymbol> bindingAssemblies;
    private readonly Dictionary<ISymbol, object?> values = new(SymbolEqualityComparer.Default);
    private readonly Dictionary<(ServiceRole Role, string Id), IMethodSymbol> bindings = [];
    private readonly CancellationToken cancellationToken;

    internal Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>> HandleTypes { get; } = [];

    internal DeclarationInterpreter(
        Compilation compilation, IEnumerable<IAssemblySymbol>? allowedBindingAssemblies, CancellationToken cancellationToken)
    {
        this.compilation = compilation;
        this.cancellationToken = cancellationToken;
        this.bindingAssemblies = new HashSet<IAssemblySymbol>(SymbolEqualityComparer.Default) { compilation.Assembly };
        if (allowedBindingAssemblies is not null)
        {
            this.bindingAssemblies.UnionWith(allowedBindingAssemblies);
        }
    }

    internal void Declare(IBlockOperation block, IParameterSymbol parameter, ServiceBuilder service)
    {
        this.values.Add(parameter, service);
        this.Block(block);
    }

    private void Block(IBlockOperation block)
    {
        foreach (var child in block.Operations)
        {
            this.cancellationToken.ThrowIfCancellationRequested();
            switch (child)
            {
                case IVariableDeclarationGroupOperation group:
                    foreach (var variable in group.Declarations.SelectMany(declaration => declaration.Declarators))
                    {
                        if (variable.Initializer is { } initial)
                        {
                            this.values.Add(variable.Symbol, this.Evaluate(initial.Value));
                        }
                    }

                    break;
                case IExpressionStatementOperation { Operation: ISimpleAssignmentOperation { Target: ILocalReferenceOperation local } assignment }:
                    if (this.values.ContainsKey(local.Local))
                    {
                        throw Unsupported(assignment, "A declaration local may be assigned only once.");
                    }

                    this.values.Add(local.Local, this.Evaluate(assignment.Value));
                    break;
                case IExpressionStatementOperation { Operation: IInvocationOperation invocation }:
                    _ = this.Invoke(invocation);
                    break;
                case IReturnOperation { IsImplicit: true, ReturnedValue: null }:
                    break;
                case IReturnOperation { ReturnedValue: IInvocationOperation returned, IsImplicit: true }:
                    _ = this.Invoke(returned);
                    break;
                default:
                    throw Unsupported(child, "Use only fluent calls, constants, and single-assignment locals inside a service declaration.");
            }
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
            ILocalReferenceOperation local when this.values.TryGetValue(local.Local, out var value) => value,
            IParameterReferenceOperation parameter when this.values.TryGetValue(parameter.Parameter, out var value) => value,
            IDelegateCreationOperation creation => this.Evaluate(creation.Target),
            IAnonymousFunctionOperation function => function,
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
            .ToDictionary(argument => argument.Parameter!.Ordinal, argument => this.Evaluate(argument.Value));
        var args = new Arguments(arguments, invocation);
        if (invocation.Instance is null)
        {
            return this.InvokeStatic(type, method.Name, args);
        }

        var target = this.Evaluate(invocation.Instance);
        var previousNode = this.Track(target, method.Name, args);
        try
        {
            var result = target switch
            {
                ServiceBuilder service when this.IsType(type, "Strategos.Services.ServiceBuilder") => this.InvokeService(service, method.Name, args),
                PoolBuilder pool when this.IsType(type, "Strategos.Services.PoolBuilder") => this.InvokePool(pool, method.Name, args),
                JobBuilder<object, object> job when this.IsType(type, "Strategos.Services.JobBuilder`2") => InvokeJob(job, method.Name, args),
                WorkflowBuilder<object> workflow when this.IsType(type, "Strategos.Services.WorkflowBuilder`1") => this.InvokeWorkflow(workflow, method.Name, args),
                DispatchBuilder<object, object, object> dispatch when this.IsType(type, "Strategos.Services.DispatchBuilder`3") => this.InvokeDispatch(dispatch, method.Name, args),
                BranchBuilder<object> branch when this.IsType(type, "Strategos.Services.BranchBuilder`1") => this.InvokeBranch(branch, method.Name, args),
                NodePolicyBuilder<object> policy when this.IsType(type, "Strategos.Services.NodePolicyBuilder`1") => this.InvokePolicy(policy, method.Name, args),
                ScheduleBuilder<object> schedule when this.IsType(type, "Strategos.Services.ScheduleBuilder`1") => this.InvokeSchedule(schedule, method.Name, args),
                _ => throw Unsupported(invocation, "Only recognized Bifrost fluent methods may be invoked inside a declaration."),
            };
            if (target is ServiceBuilder && method.Name is nameof(ServiceBuilder.Job) or nameof(ServiceBuilder.Workflow))
            {
                var key = result is JobBuilder<object, object> jobBuilder ? jobBuilder.Key : ((WorkflowBuilder<object>)result).Key;
                this.HandleTypes[(method.Name, key)] = method.TypeArguments;
            }

            return result;
        }
        finally
        {
            this.lastNodePath = previousNode;
        }
    }

    private object InvokeStatic(INamedTypeSymbol type, string name, Arguments args)
    {
        if (this.IsType(type, "Strategos.Services.CadenceDefinition"))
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
            argument => argument.Parameter!.Ordinal, argument => this.Evaluate(argument.Value)), creation);
        if (this.IsType(ctor.ContainingType.OriginalDefinition, "Strategos.Services.Schema`1") && creation.Initializer is null)
        {
            return new Schema<object>(args.At<string>(0));
        }

        if (this.IsType(ctor.ContainingType, "System.DateTimeOffset") && args.Count == 7 && creation.Initializer is null)
        {
            return new DateTimeOffset(args.Int(0), args.Int(1), args.Int(2), args.Int(3), args.Int(4), args.Int(5), args.At<TimeSpan>(6));
        }

        if (this.IsType(ctor.ContainingType, "System.DateTimeOffset") && creation.Initializer is null &&
            ctor.Parameters.Length == 2 && ctor.Parameters[0].Type.SpecialType == SpecialType.System_Int64)
        {
            return new DateTimeOffset(args.Integer(0), args.At<TimeSpan>(1));
        }

        if (this.IsType(ctor.ContainingType, "Strategos.Services.ForkArm") && creation.Initializer is null)
        {
            return new ForkArm(args.At<string>(0), args.At<string>(1));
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

    private Action<T>? Configuration<T>(Arguments args, int index)
    {
        if (args.Optional(index) is not { } value)
        {
            return null;
        }

        if (value is not IAnonymousFunctionOperation lambda || lambda.Symbol.Parameters.Length != 1)
        {
            throw Unsupported(args.Operation, "A builder configuration requires an inline fluent lambda.");
        }

        var parameter = lambda.Symbol.Parameters[0];
        return builder =>
        {
            this.values.Add(parameter, builder);
            try
            {
                this.Block(lambda.Body);
            }
            finally
            {
                this.values.Remove(parameter);
            }
        };
    }

    private string Named(Arguments args, int idIndex, int methodIndex, ServiceRole role = ServiceRole.Coordinator)
        => this.RegisterBinding(args.At<string>(idIndex), args.At<IMethodSymbol>(methodIndex), role, args.Operation);

    private string RegisterBinding(string id, IMethodSymbol method, ServiceRole role, IOperation operation)
    {
        var key = (role, id);
        if (this.bindings.TryGetValue(key, out var existing) && !SemanticDeclarationBinder.Is(existing, method))
        {
            throw Unsupported(operation, "A repeated binding id must refer to the same static method throughout this role.");
        }

        this.bindings[key] = method;
        this.locations[$"bindings/{role.ToString().ToLowerInvariant()}/{id}"] = InvocationLocation(operation);
        return id;
    }

    private bool IsType(INamedTypeSymbol type, string metadataName)
    {
        var expected = metadataName.StartsWith("Strategos.Services.", StringComparison.Ordinal)
            ? SemanticDeclarationBinder.GetAuthoringType(this.compilation, metadataName)
            : this.compilation.GetSpecialType(SpecialType.System_Object).ContainingAssembly.GetTypeByMetadataName(metadataName);
        return SemanticDeclarationBinder.Is(type, expected);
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

        public string? Text(int index) => (string?)this.Optional(index);

        public string[] Strings(int index) => this.At<object?[]>(index).Select(value => value as string ??
            throw Unsupported(this.Operation, "Use only constant portable strings in a declaration array.")).ToArray();
    }
}
