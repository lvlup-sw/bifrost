// =============================================================================
// <copyright file="DeclarationInterpreter.Catalog.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis.Operations;
using Strategos.Generators.ServiceModel;

namespace Strategos.Generators.Services;

internal sealed partial class DeclarationInterpreter
{
    private void DeclareCatalog(ServiceBuilder service, INamedTypeSymbol catalog)
    {
        RequireDescriptorProperties(catalog, type => this.HasType(type, "ServiceOptions") || this.HasType(type, "Pool") ||
            this.HasType(type, "Job`2") || this.HasType(type, "Schedule`1"));
        var properties = catalog.GetMembers().OfType<IPropertySymbol>().ToArray();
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

        foreach (var property in properties.Where(p => this.HasType(p.Type, "Schedule`1")))
        {
            this.DeclareSchedule(service, property);
        }
    }

    private void DeclareOptions(ServiceBuilder service, IObjectCreationOperation creation)
    {
        foreach (var setting in Members(creation))
        {
            var value = setting.Value;
            switch (setting.Key)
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
    }

    private PoolBuilder DeclarePool(ServiceBuilder service, IPropertySymbol property)
    {
        var creation = this.Initializer(property, isStatic: true);
        var pool = service.Pool(this.ConstructorArg<string>(creation, 0));
        this.locations[$"pools/{pool.Key}"] = property.Locations[0];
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
                    var capacity = Constructed(value);
                    pool.PendingCapacity(this.ConstructorArg<int>(capacity, 0), this.ConstructorArg<int>(capacity, 1),
                        this.ConstructorArg<int>(capacity, 2));
                    break;
                case "Tenant":
                case "FairnessKey":
                    var selector = Constructed(value);
                    if (selector.Type is null || !this.HasType(selector.Type, "PoolKeySelector`1"))
                    {
                        throw Unsupported(value, "Declare a typed pool key selector with its portable schema.");
                    }

                    var input = new Schema<object>(this.ConstructorArg<string>(selector, 0));
                    var binding = this.RouteBinding(Argument(selector, 1), ServiceRole.Dispatcher);
                    if (setting.Key == "Tenant")
                    {
                        pool.Tenant(binding, input, UnusedString);
                    }
                    else
                    {
                        pool.FairnessKey(binding, input, UnusedString);
                    }

                    break;
                default:
                    throw Unsupported(value, "Unsupported pool option.");
            }
        }

        return pool;
    }

    private JobBuilder<object, object> DeclareJob(ServiceBuilder service, IPropertySymbol property, Dictionary<ISymbol, PoolBuilder> pools)
    {
        var creation = this.Initializer(property, isStatic: true);
        var job = service.Job(this.ConstructorArg<string>(creation, 0), this.ConstructorArg<int>(creation, 1),
            new Schema<object>(this.ConstructorArg<string>(creation, 2)), new Schema<object>(this.ConstructorArg<string>(creation, 3)));
        this.locations[$"jobs/{job.Key.Name}:{job.Key.Version}"] = property.Locations[0];
        foreach (var setting in Members(creation))
        {
            var value = setting.Value;
            if (setting.Key is "Dependency" or "ReceiptRetention" or "StandaloneRetry" && IsAbsent(value))
            {
                continue;
            }

            switch (setting.Key)
            {
                case "Pool":
                    job.In(Reference(value, pools));
                    break;
                case "HandlerKey":
                    job.Handler(this.Value<string>(value));
                    break;
                case "Recovery":
                    job.Recovery((JobRecovery)this.Value<int>(value));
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
        var creation = this.Initializer(property, isStatic: true);
        var settings = Members(creation);
        var key = this.ConstructorArg<string>(creation, 0);
        var generation = this.ConstructorArg<long>(creation, 1);
        this.locations[$"schedules/{key}:{generation}"] = property.Locations[0];
        var schedule = service.Schedule(key, generation, Reference(Unwrap(settings["Job"]), this.routeJobs),
            this.Value<CadenceDefinition>(settings["Cadence"]));
        schedule.Input(this.RouteBinding(settings["Input"], ServiceRole.Dispatcher), UnusedOccurrence);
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
