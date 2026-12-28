// =============================================================================
// <copyright file="DeclarationInterpreter.Catalog.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Bifrost.Generators.ServiceModel;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    internal Dictionary<(string Key, long Generation), TimeSpan> InstallationOffsets { get; } = [];

    internal List<ScheduleTargetEmission> ScheduleTargets { get; } = [];

    private readonly Dictionary<IPropertySymbol, (string Name, string Schema, int Version, ITypeSymbol Payload)> signals =
        new(SymbolEqualityComparer.Default);

    private bool IsSignal(ITypeSymbol type) =>
        type is INamedTypeSymbol named && this.IsType(named.OriginalDefinition, "Bifrost.Execution.WorkflowSignal`1");

    // Both the graph and the generated reader must derive their identity from the same initializer.
    internal (string Name, string Schema, int Version, ITypeSymbol Payload) ReadSignalDescriptor(IPropertySymbol property)
    {
        if (!this.compilation.IsSymbolAccessibleWithin(property, this.compilation.Assembly))
        {
            throw Invalid(property, "Make the typed signal internal or public so the generated bindings can resolve its reader.");
        }

        var creation = this.Initializer(property, isStatic: true);
        var name = this.ConstructorArg<string>(creation, 0);
        var contract = this.ResolveMessageContractCreation(Argument(creation, 1));
        var schema = this.ConstructorArg<string>(contract, 0);
        var version = this.ConstructorArg<int>(contract, 1);
        var payload = ((INamedTypeSymbol)property.Type).TypeArguments[0];
        if (version < 1)
        {
            throw Unsupported(Argument(contract, 1), "Supply a positive signal payload version.");
        }

        if (!this.CanName(payload))
        {
            throw Invalid(property, "Use a payload type accessible to the generated signal reader.");
        }

        return (name, schema, version, payload);
    }

    private void DeclareSignal(IPropertySymbol property)
    {
        var (name, schema, version, payload) = this.ReadSignalDescriptor(property);
        if (this.signals.Values.Any(signal => signal.Name == name))
        {
            throw Invalid(property, $"Declare signal '{name}' once and reuse that catalog property in every wait.");
        }

        if (this.signals.Values.Any(signal => signal.Schema == schema &&
            (signal.Version != version || !AuthoringSymbols.Is(signal.Payload, payload))))
        {
            throw Invalid(property, $"Signal schema '{schema}' must have one payload type and version.");
        }

        this.signals.Add(property, (name, schema, version, payload));

        this.ContractTypes.Add(("DeclaredSignal", new VersionedKey(name, version)), [payload]);
    }

    private bool IsSchedule(ITypeSymbol type) => this.HasType(type, "CatalogSchedule`1") ||
        this.HasType(type, "Schedule`1") || this.HasType(type, "InstallRelativeSchedule`1");

    private void DeclareCatalog(ServiceBuilder service, INamedTypeSymbol catalog)
    {
        RequireDescriptorProperties(catalog, type => this.HasType(type, "ServiceOptions") || this.HasType(type, "Pool") ||
            this.HasType(type, "Job`2") || this.IsSchedule(type) || this.IsSignal(type));
        var properties = catalog.GetMembers().OfType<IPropertySymbol>().ToArray();
        foreach (var property in properties.Where(p => this.IsSignal(p.Type)))
        {
            this.DeclareSignal(property);
        }

        var options = properties.Where(p => this.HasType(p.Type, "ServiceOptions")).ToArray();
        if (options.Length > 1)
        {
            throw Invalid(options[1], "Declare service options on one catalog property.");
        }

        if (options.Length == 1)
        {
            this.DeclareOptions(service, this.Initializer(options[0], isStatic: true));
        }

        var pools = new Dictionary<ISymbol, PoolBuilder>(SymbolEqualityComparer.Default);
        foreach (var property in properties.Where(p => this.HasType(p.Type, "Pool")))
        {
            pools.Add(property, this.DeclarePool(service, property));
        }

        foreach (var property in properties.Where(p => this.HasType(p.Type, "Job`2")))
        {
            var job = this.DeclareJob(service, property, pools);
            this.routeJobs.Add(property, job);
            this.HandleTypes[("Job", job.Key)] = ((INamedTypeSymbol)property.Type).TypeArguments;
        }

        foreach (var property in properties.Where(p => this.IsSchedule(p.Type)))
        {
            this.DeclareSchedule(service, property);
        }
    }

    private void DeclareOptions(ServiceBuilder service, IObjectCreationOperation creation)
    {
        foreach (var setting in Members(creation))
        {
            this.ApplyServiceOption(service, setting.Key, setting.Value);
        }
    }

    private void ApplyServiceOption(ServiceBuilder service, string optionName, IOperation value)
    {
        switch (optionName)
        {
            case "NormalizationVersion":
                this.locations["normalizationVersion"] = value.Syntax.GetLocation();
                if (!IsAbsent(value))
                {
                    service.NormalizeWith(this.Value<int>(value));
                }

                break;
            case "RequiredCapabilities":
                this.locations["capabilities"] = value.Syntax.GetLocation();
                foreach (var id in Elements(value))
                {
                    service.RequireCapability(this.Value<string>(id));
                }

                break;
            case "RoleContracts":
                foreach (var item in Elements(value))
                {
                    var contract = Constructed(item);
                    var role = (ServiceRole)this.ConstructorArg<int>(contract, 0);
                    this.locations[$"roles/{role}"] = item.Syntax.GetLocation();
                    service.RequireRole(role, this.ConstructorArg<int>(contract, 1),
                        Elements(Argument(contract, 2)).Select(this.Value<string>).ToArray());
                }

                break;
            case "Imports":
                foreach (var item in Elements(value))
                {
                    var module = Constructed(item);
                    var key = Constructed(Argument(module, 0));
                    var name = this.ConstructorArg<string>(key, 0);
                    var version = this.ConstructorArg<int>(key, 1);
                    this.locations[$"imports/{name}:{version}"] = item.Syntax.GetLocation();
                    service.Import(name, version, this.ConstructorArg<string>(module, 1));
                }

                break;
            default:
                throw Unsupported(value, "Unsupported service option.");
        }
    }

    private PoolBuilder DeclarePool(ServiceBuilder service, IPropertySymbol property)
    {
        var creation = this.Initializer(property, isStatic: true);
        var pool = service.Pool(this.ConstructorArg<string>(creation, 0));
        this.locations[$"pools/{pool.Key}"] = RoslynSymbols.SourceLocationOrNone(property);
        foreach (var setting in Members(creation))
        {
            var value = setting.Value;
            if (setting.Key != "Ordering" && IsAbsent(value))
            {
                continue;
            }

            switch (setting.Key)
            {
                case "Ordering":
                    pool.OrderBy((PoolOrdering)this.Value<int>(value));
                    break;
                case "PerTenantConcurrency":
                    pool.PerTenantConcurrency(this.Value<int>(value));
                    break;
                case "PendingCapacity":
                    var capacity = Unwrap(value) is IObjectCreationOperation { Arguments.Length: 0 } created
                        ? Members(created) : throw Unsupported(value, "Declare Default, Minimum and Maximum in the capacity initializer.");
                    pool.PendingCapacity(this.Value<int>(capacity["Default"]), this.Value<int>(capacity["Minimum"]),
                        this.Value<int>(capacity["Maximum"]));
                    break;
                case "Tenant":
                case "FairnessKey":
                    this.ApplyPoolKeySelector(pool, setting.Key, value);
                    break;
                default:
                    throw Unsupported(value, "Unsupported pool option.");
            }
        }

        return pool;
    }

    private void ApplyPoolKeySelector(PoolBuilder pool, string settingKey, IOperation value)
    {
        var selector = Constructed(value);
        if (selector.Type is null || !this.HasType(selector.Type, "PoolKeySelector`1"))
        {
            throw Unsupported(value, "Declare a typed pool key selector with its portable schema.");
        }

        var input = new Schema<object>(this.ConstructorArg<string>(selector, 0));
        var binding = this.RouteBinding(Argument(selector, 1), ServiceRole.Dispatcher);
        if (settingKey == "Tenant")
        {
            pool.TenantSelector = ServiceBuilder.DeclareBinding(binding, PlatformSchemas.Tenant, input.Id);
            return;
        }

        pool.FairnessSelector = ServiceBuilder.DeclareBinding(binding, PlatformSchemas.FairnessKey, input.Id);
    }

    private JobBuilder<object, object> DeclareJob(ServiceBuilder service, IPropertySymbol property, Dictionary<ISymbol, PoolBuilder> pools)
    {
        var creation = this.Initializer(property, isStatic: true);
        var settings = Members(creation);
        string key = this.ConstructorArg<string>(creation, 0);
        int version = this.ConstructorArg<int>(creation, 1);
        string Schema(string member, string role) => settings.TryGetValue(member, out var authored)
            ? this.Value<string>(authored)
            : string.Format(System.Globalization.CultureInfo.InvariantCulture, "{0}.{1}.v{2}", key, role, version);
        var job = service.Job(key, version, new Schema<object>(Schema("InputSchema", "input")), new Schema<object>(Schema("ResultSchema", "result")));
        this.locations[$"jobs/{job.Key.Name}:{job.Key.Version}"] = RoslynSymbols.SourceLocationOrNone(property);
        foreach (var setting in settings)
        {
            var value = setting.Value;
            if (setting.Key is "Dependency" or "ReceiptRetention" or "StandaloneRetry" or "Batch" && IsAbsent(value))
            {
                continue;
            }

            switch (setting.Key)
            {
                case "InputSchema":
                case "ResultSchema":
                    break;
                case "Pool":
                    job.In(Reference(value, pools));
                    break;
                case "HandlerKey":
                    job.Handler(this.Value<string>(value));
                    break;
                case "Recovery":
                    job.Recovery((JobRecovery)this.Value<int>(value));
                    break;
                case "Batch":
                    var batch = Unwrap(value) is IObjectCreationOperation { Arguments.Length: 0 } batchSettings
                        ? Members(batchSettings) : throw Unsupported(value, "Declare the batch limits in the property initializer.");
                    job.Batch = new()
                    {
                        KeySelector = batch.TryGetValue("KeySelector", out var projection) ? this.Value<string>(projection) : string.Empty,
                        MaxItems = batch.TryGetValue("MaxItems", out var items) ? this.Value<int>(items) : 0,
                        FlushBeforeDeadline = batch.TryGetValue("FlushBeforeDeadline", out var margin) ? this.Value<TimeSpan>(margin) : default,
                        MaxAge = batch.TryGetValue("MaxAge", out var age) ? this.Value<TimeSpan>(age) : default,
                        MaxBytes = batch.TryGetValue("MaxBytes", out var bytes) ? this.Value<int>(bytes) : 0,
                        MaxAttempts = batch.TryGetValue("MaxAttempts", out var attempts) ? this.Value<int>(attempts) : 0,
                    };
                    break;
                case "OperationDependencies":
                    job.MeterOperations(Elements(value).Select(this.Value<string>).ToArray());
                    break;
                case "Dependency":
                    job.RequiresDependency(this.Value<string>(value));
                    break;
                case "ReceiptRetention":
                    job.KeepReceiptsFor(this.Value<TimeSpan>(value));
                    break;
                case "StandaloneRetry":
                    var retry = Constructed(value);
                    job.RetryDurableStandaloneAttempts(this.ConstructorArg<int>(retry, 0), this.ConstructorArg<TimeSpan>(retry, 1));
                    break;
                default:
                    throw Unsupported(value, "Unsupported job option.");
            }
        }

        return job;
    }

    private void DeclareSchedule(ServiceBuilder service, IPropertySymbol property)
    {
        if (this.HasType(property.Type, "CatalogSchedule`1"))
        {
            throw Invalid(property, "Use Schedule<TRequest> or InstallRelativeSchedule<TRequest> as the declared property type.");
        }

        var creation = this.Initializer(property, isStatic: true);
        var settings = Members(creation);
        bool relative = this.HasType(property.Type, "InstallRelativeSchedule`1");
        string cadenceProperty = relative ? "OnceAfterInstall" : "Cadence";
        if (!settings.TryGetValue(cadenceProperty, out var authoredCadence) ||
            !settings.TryGetValue("Target", out var target) || !settings.TryGetValue("Input", out var input))
        {
            throw Invalid(property, $"Declare Target, Input and {cadenceProperty} in the schedule initializer.");
        }

        var key = this.ConstructorArg<string>(creation, 0);
        var generation = this.ConstructorArg<long>(creation, 1);
        this.locations[$"schedules/{key}:{generation}"] = RoslynSymbols.SourceLocationOrNone(property);
        CadenceDefinition cadence;
        if (relative)
        {
            var offset = this.Value<TimeSpan>(authoredCadence);
            if (offset <= TimeSpan.Zero)
            {
                throw Unsupported(authoredCadence, "The delay from installation must be positive.");
            }

            this.InstallationOffsets[(key, generation)] = offset;
            cadence = CadenceDefinition.Once(new DateTimeOffset(1970, 1, 1, 0, 0, 0, TimeSpan.Zero));
        }
        else
        {
            cadence = this.Value<CadenceDefinition>(authoredCadence);
        }

        ScheduleBuilder<object> schedule;
        string output;
        var request = ((INamedTypeSymbol)property.Type).TypeArguments[0];
        ScheduleTargetEmission emission;
        if (Unwrap(target) is IObjectCreationOperation { Type: INamedTypeSymbol { TypeArguments.Length: 2 } created } &&
            this.HasType(created, "WorkflowTarget`2") && created.TypeArguments[0] is INamedTypeSymbol workflow)
        {
            var identity = this.WorkflowIdentityArguments(workflow);
            output = identity[2].Value as string ?? throw Invalid(property, "Workflow identity schema argument must be a string.");
            var workflowName = identity[0].Value as string ?? throw Invalid(property, "Workflow identity name argument must be a string.");
            var workflowVersion = identity[1].Value is int version ? version : throw Invalid(property, "Workflow identity version argument must be an integer.");
            schedule = service.ScheduleWorkflow(key, generation, new VersionedKey(workflowName, workflowVersion),
                new Schema<object>(output), cadence);
            emission = new(key, property.Name, request, null, workflow);
        }
        else
        {
            var job = Reference(Unwrap(target), this.routeJobs);
            output = job.Input.Id;
            schedule = service.Schedule(key, generation, job, cadence);
            emission = new(key, property.Name, request, this.HandleTypes[("Job", job.Key)][1], null);
        }

        var projection = this.RouteBinding(input, ServiceRole.Dispatcher);
        schedule.InputProjection = ServiceBuilder.DeclareBinding(projection, output, PlatformSchemas.Occurrence);
        if (this.ScheduleTargets.All(existing => existing.Key != key))
        {
            this.ScheduleTargets.Add(emission with { Projection = projection });
        }
        if (settings.TryGetValue("TimeZone", out var zone) && !IsAbsent(zone))
        {
            schedule.InTimeZone(this.Value<string>(zone));
        }

        schedule.OnMissed(settings.TryGetValue("Missed", out var missed) ? (MissedOccurrencePolicy)this.Value<int>(missed) : default,
            settings.TryGetValue("ReplayLimit", out var limit) && !IsAbsent(limit) ? this.Value<int>(limit) : null);
    }

    private static IOperation Argument(IObjectCreationOperation creation, int ordinal) =>
        creation.Arguments.Single(a => a.Parameter?.Ordinal == ordinal).Value;

    private static bool IsAbsent(IOperation value) => Unwrap(value) switch
    {
        { ConstantValue: { HasValue: true, Value: null } } => true,
        IDefaultValueOperation { Type: INamedTypeSymbol type } =>
            type.IsReferenceType || type.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T,
        _ => false,
    };

    private static IObjectCreationOperation Constructed(IOperation value) =>
        Unwrap(value) is IObjectCreationOperation { Initializer: null } creation
            ? creation : throw Unsupported(value, "Use the descriptor constructor directly.");

    private static ImmutableArray<IOperation> Elements(IOperation value) => Unwrap(value) switch
    {
        ICollectionExpressionOperation collection => collection.Elements,
        IArrayCreationOperation { Initializer: { } array } => array.ElementValues,
        _ => throw Unsupported(value, "Declare portable values in a literal collection."),
    };
}

/// <summary>What the generated local schedule bindings need to deliver one declared schedule.</summary>
internal sealed record ScheduleTargetEmission(string Key, string Property, ITypeSymbol Request, ITypeSymbol? Result, INamedTypeSymbol? Workflow)
{
    internal string Projection { get; init; } = string.Empty;
}
