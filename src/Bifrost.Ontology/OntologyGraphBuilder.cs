using System.Collections.Immutable;
using System.Globalization;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Buffers;
using Bifrost.Collections;
using Bifrost.Ontology.ActionLogic;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Diagnostics;
using Bifrost.Ontology.Extensions;
using Bifrost.Ontology.Internal;

namespace Bifrost.Ontology;

public sealed class OntologyGraphBuilder
{
    private readonly List<DomainOntology> _domainOntologies = [];
    private readonly List<WorkflowMetadataBuilder> _workflowMetadata = [];
    private readonly List<IOntologySource> _sources = [];
    private ILogger<OntologyGraphBuilder> _logger = NullLogger<OntologyGraphBuilder>.Instance;
    private OntologyOptions? _options;

    /// <summary>
    /// DR-7 / DR-10: wires an <see cref="ILogger{T}"/> so graph-freeze
    /// warnings (AONT202, AONT203) and info (AONT204, AONT206) are
    /// surfaced via structured logging in addition to
    /// <see cref="OntologyGraph.NonFatalDiagnostics"/>.
    /// </summary>
    public OntologyGraphBuilder WithLogger(ILogger<OntologyGraphBuilder> logger)
    {
        ArgumentNullException.ThrowIfNull(logger);
        _logger = logger;
        return this;
    }

    /// <summary>
    /// DR-7 (Task 28): wires opt-in flags (e.g.
    /// <see cref="OntologyOptions.EnableHygieneHints"/> for AONT206).
    /// </summary>
    public OntologyGraphBuilder WithOptions(OntologyOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
        return this;
    }

    public OntologyGraphBuilder AddDomain<T>()
        where T : DomainOntology, new()
    {
        _domainOntologies.Add(new T());
        return this;
    }

    internal OntologyGraphBuilder AddDomain(DomainOntology domain)
    {
        _domainOntologies.Add(domain);
        return this;
    }

    internal OntologyGraphBuilder AddWorkflowMetadata(IEnumerable<WorkflowMetadataBuilder> metadata)
    {
        _workflowMetadata.AddRange(metadata);
        return this;
    }

    /// <summary>
    /// DR-3 (Task 13): registers <see cref="IOntologySource"/> instances
    /// to be drained at <see cref="Build"/> time. Each source's
    /// <c>LoadAsync</c> is iterated and emitted deltas applied to the
    /// matching per-domain builder. Sources contribute before composition
    /// so all subsequent validation observes a unified descriptor set.
    /// </summary>
    public OntologyGraphBuilder AddSources(IEnumerable<IOntologySource> sources)
    {
        ArgumentNullException.ThrowIfNull(sources);
        foreach (var source in sources)
        {
            if (source is null)
            {
                throw new ArgumentException(
                    "IOntologySource enumerable contains a null entry; sources must be non-null so the drain loop can attribute exceptions and deltas to a stable SourceId.",
                    nameof(sources));
            }

            _sources.Add(source);
        }

        return this;
    }

    public OntologyGraph Build() => Build(CancellationToken.None);

    /// <summary>
    /// Composes the immutable ontology graph, threading a cancellation
    /// token through the <see cref="IOntologySource"/> drain so a slow or
    /// hung source cannot block startup indefinitely. The hand-authored
    /// <c>DomainOntology.Define()</c> pass is purely in-memory and is not
    /// cancellation-aware; cancellation is checked between phases.
    /// </summary>
    /// <param name="cancellationToken">
    /// Cancels the source-drain loop (and intermediate phases). On
    /// cancellation, a <see cref="OperationCanceledException"/> is thrown
    /// and no graph is produced.
    /// </param>
    public OntologyGraph Build(CancellationToken cancellationToken)
    {
        if (_sources.Count > 0)
        {
            throw new InvalidOperationException(
                "Synchronous Build() cannot drain asynchronous IOntologySource instances. Call BuildAsync(CancellationToken) instead.");
        }

        var (buildersByDomain, handDomainNames) = BuildHandDomains(cancellationToken);
        return ComposeGraph(buildersByDomain, handDomainNames);
    }

    /// <summary>
    /// Asynchronously composes the immutable ontology graph, draining all registered
    /// <see cref="IOntologySource"/> implementations without blocking calling threads.
    /// </summary>
    /// <param name="cancellationToken">
    /// Cancels the source-drain loop and intermediate composition phases.
    /// </param>
    public async Task<OntologyGraph> BuildAsync(CancellationToken cancellationToken = default)
    {
        var (buildersByDomain, handDomainNames) = BuildHandDomains(cancellationToken);
        await DrainSourcesAsync(buildersByDomain, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        return ComposeGraph(buildersByDomain, handDomainNames);
    }

    private (Dictionary<string, OntologyBuilder> BuildersByDomain, HashSet<string>? HandDomainNames) BuildHandDomains(
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var handDomainCount = _domainOntologies.Count;
        var buildersByDomain = new Dictionary<string, OntologyBuilder>(handDomainCount, StringComparer.Ordinal);
        if (handDomainCount == 0)
        {
            return (buildersByDomain, null);
        }

        var handDomainNames = new HashSet<string>(handDomainCount, StringComparer.Ordinal);
        for (var i = 0; i < handDomainCount; i++)
        {
            var domainOntology = _domainOntologies[i];
            var ontologyBuilder = new OntologyBuilder(domainOntology.DomainName);
            domainOntology.Build(ontologyBuilder);
            if (!buildersByDomain.TryAdd(domainOntology.DomainName, ontologyBuilder))
            {
                throw new ArgumentException($"Duplicate domain ontology registration: '{domainOntology.DomainName}'.");
            }

            handDomainNames.Add(domainOntology.DomainName);
        }

        return (buildersByDomain, handDomainNames);
    }

    private OntologyGraph ComposeGraph(
        Dictionary<string, OntologyBuilder> buildersByDomain,
        HashSet<string>? handDomainNames)
    {
        var handDomainCount = _domainOntologies.Count;
        var totalTypesEstimate = 0;
        var totalInterfacesEstimate = 0;
        foreach (var (_, b) in buildersByDomain)
        {
            totalTypesEstimate += b.ObjectTypesCount;
            totalInterfacesEstimate += b.InterfacesCount;
        }

        var domains = new List<DomainDescriptor>(buildersByDomain.Count);
        var allObjectTypes = new List<ObjectTypeDescriptor>(totalTypesEstimate);
        var allInterfaces = new List<InterfaceDescriptor>(totalInterfacesEstimate);
        var allCrossDomainLinkDescriptors = new List<(string SourceDomain, CrossDomainLinkDescriptor Descriptor)>();

        for (var i = 0; i < handDomainCount; i++)
        {
            var domainOntology = _domainOntologies[i];
            var ontologyBuilder = buildersByDomain[domainOntology.DomainName];
            AppendDomainFromBuilder(
                domainOntology.DomainName,
                ontologyBuilder,
                domains,
                allObjectTypes,
                allInterfaces,
                allCrossDomainLinkDescriptors);
        }

        if (buildersByDomain.Count > handDomainCount)
        {
            foreach (var (domainName, ontologyBuilder) in buildersByDomain)
            {
                if (handDomainNames is not null && handDomainNames.Contains(domainName))
                {
                    continue;
                }

                AppendDomainFromBuilder(
                    domainName,
                    ontologyBuilder,
                    domains,
                    allObjectTypes,
                    allInterfaces,
                    allCrossDomainLinkDescriptors);
            }
        }

        var domainLookup = new Dictionary<string, DomainDescriptor>(domains.Count, StringComparer.Ordinal);
        for (var i = 0; i < domains.Count; i++)
        {
            var dom = domains[i];
            domainLookup[dom.DomainName] = dom;
        }

        var (objectTypeLookup, namesByType) = BuildObjectTypeIndices(allObjectTypes, domains.Count);

        ValidateMultiRegisteredTypesNotInLinks(
            allObjectTypes, allCrossDomainLinkDescriptors, namesByType);

        var resolvedLinks = ResolveCrossDomainLinks(
            allCrossDomainLinkDescriptors, domainLookup, objectTypeLookup, allObjectTypes);

        ValidateIsAHierarchy(allObjectTypes);
        ValidateInterfaceImplementations(allObjectTypes, allInterfaces);
        ValidateInterfaceActionMappings(allObjectTypes, allInterfaces);
        ValidateLifecycles(allObjectTypes);
        ComputeTransitiveDerivationChains(allObjectTypes);
        InferPropertyKinds(allObjectTypes);
        ValidateInverseLinks(allObjectTypes);

        var warnings = new List<string>();
        MatchExtensionPoints(allObjectTypes, resolvedLinks, warnings);

        var workflowChains = BuildWorkflowChains(allObjectTypes, _workflowMetadata, warnings);

        var ingestedOriginals = new Dictionary<(string DomainName, string Name), ObjectTypeDescriptor>();
        foreach (var (_, builder) in buildersByDomain)
        {
            builder.CopyIngestedOriginalsTo(ingestedOriginals);
        }

        var fatalDiagnostics = ImmutableArray.CreateBuilder<OntologyDiagnostic>();
        var nonFatalDiagnostics = ImmutableArray.CreateBuilder<OntologyDiagnostic>();
        PerformGraphFreezeChecks(
            domains,
            allObjectTypes,
            ingestedOriginals,
            fatalDiagnostics,
            nonFatalDiagnostics);

        if (fatalDiagnostics.Count > 0)
        {
            throw new OntologyCompositionException(
                fatalDiagnostics.ToImmutable(),
                nonFatalDiagnostics.ToImmutable());
        }

        return new OntologyGraph(
            domains: domains.ToArray(),
            objectTypes: allObjectTypes.ToArray(),
            interfaces: allInterfaces.ToArray(),
            crossDomainLinks: resolvedLinks.ToArray(),
            workflowChains: workflowChains.ToArray(),
            objectTypeNamesByType: namesByType,
            warnings: warnings.AsReadOnly(),
            nonFatalDiagnostics: nonFatalDiagnostics.ToImmutable());
    }

    private static (
        Dictionary<string, Dictionary<string, ObjectTypeDescriptor>> ObjectTypeLookup,
        Dictionary<Type, IReadOnlyList<string>> NamesByType) BuildObjectTypeIndices(
        List<ObjectTypeDescriptor> allObjectTypes,
        int domainCount)
    {
        var objectTypeLookup = new Dictionary<string, Dictionary<string, ObjectTypeDescriptor>>(domainCount, StringComparer.Ordinal);
        var namesByTypeBuilders = new Dictionary<Type, List<string>>(allObjectTypes.Count);

        for (var i = 0; i < allObjectTypes.Count; i++)
        {
            var descriptor = allObjectTypes[i];
            if (!objectTypeLookup.TryGetValue(descriptor.DomainName, out var perDomain))
            {
                perDomain = new Dictionary<string, ObjectTypeDescriptor>(StringComparer.Ordinal);
                objectTypeLookup[descriptor.DomainName] = perDomain;
            }

            if (!perDomain.TryAdd(descriptor.Name, descriptor))
            {
                var existing = perDomain[descriptor.Name];
                throw new OntologyCompositionException(
                    $"AONT040: Object type name '{descriptor.Name}' is registered twice in domain '{descriptor.DomainName}'. " +
                    $"First registration: CLR type '{existing.ClrType?.FullName ?? existing.SymbolKey ?? "<unknown>"}'. " +
                    $"Second registration: CLR type '{descriptor.ClrType?.FullName ?? descriptor.SymbolKey ?? "<unknown>"}'. " +
                    $"Either remove one registration, or specify distinct names via Object<T>(\"name\", ...).");
            }

            RecordClrTypeRegistration(descriptor, namesByTypeBuilders);
        }

        var namesByType = new Dictionary<Type, IReadOnlyList<string>>(namesByTypeBuilders.Count);
        foreach (var (clrType, list) in namesByTypeBuilders)
        {
            namesByType[clrType] = list.AsReadOnly();
        }

        return (objectTypeLookup, namesByType);
    }

    private static void RecordClrTypeRegistration(
        ObjectTypeDescriptor descriptor,
        Dictionary<Type, List<string>> namesByTypeBuilders)
    {
        if (descriptor.ClrType is not { } clrType)
        {
            return;
        }

        if (!namesByTypeBuilders.TryGetValue(clrType, out var nameList))
        {
            nameList = new List<string>(1);
            namesByTypeBuilders[clrType] = nameList;
        }

        nameList.Add(descriptor.Name);
    }

    private static void AppendDomainFromBuilder(
        string domainName,
        OntologyBuilder ontologyBuilder,
        List<DomainDescriptor> domains,
        List<ObjectTypeDescriptor> allObjectTypes,
        List<InterfaceDescriptor> allInterfaces,
        List<(string SourceDomain, CrossDomainLinkDescriptor Descriptor)> allCrossDomainLinkDescriptors)
    {
        var domainObjectTypes = ontologyBuilder.ToObjectTypeArray();
        var domainDescriptor = new DomainDescriptor(domainName)
        {
            ObjectTypes = domainObjectTypes,
            AuthorityAxes = ontologyBuilder.ToAuthorityAxisArray(),
            Authorities = ontologyBuilder.ToAuthorityArray(),
        };

        domains.Add(domainDescriptor);
        allObjectTypes.AddRange(domainObjectTypes);
        ontologyBuilder.AppendInterfacesTo(allInterfaces);
        ontologyBuilder.AppendCrossDomainLinksTo(domainName, allCrossDomainLinkDescriptors);
    }

    // AONT213 — RFC 9110 safe ⇒ idempotent. Descriptor-first and
    // contract-authored inputs can bypass the fluent ReadOnly() builder,
    // which sets both flags by construction, so graph freeze is the common
    // machine-checked enforcement tier.
    //
    // AONT201 — hand-declared property missing from ingested
    // descriptor (after MergeTwo). Inspect the merged descriptor for
    // hand-tagged properties and confirm each appears on the
    // pre-merge ingested original. Skip descriptors that never had
    // an ingested contribution (hand-only).
    // AONT202 — hand-declared property type/kind mismatches ingested
    // contribution (same name). Warning-severity; surfaces on the
    // returned graph and is mirrored to the structured logger.
    //
    // Defensive: an ingested source could in principle emit two
    // properties with the same name on a single descriptor (e.g. a
    // malformed source replaying a partial state). Plain
    // ToDictionary would throw before AONT201/202 could surface
    // the real problem to the operator. Group by name and take
    // last-write-wins so the duplicate name survives downstream
    // diagnostics (where AONT040/AONT042-style messaging belongs).
    //
    // AONT202 — type/kind mismatch on a hand-vs-ingested
    // property with the same name. Kind disagreement is
    // sufficient (e.g. hand Scalar vs ingested Reference);
    // a raw PropertyType inequality also trips the warning
    // because ingested-side types may not be loadable as CLR
    // (ReferenceSymbolKey carries the truth) but a non-null
    // PropertyType disagreement is still meaningful drift.
    // AONT206 — opt-in hygiene hint: the property is
    // declared on both sides. Fires only when the consumer
    // has set OntologyOptions.EnableHygieneHints (MSBuild
    // property OntologyEnableHygieneHints). Always emitted
    // alongside any AONT202 mismatch (the two are
    // complementary: 202 says "they disagree", 206 says
    // "you may not need both").
    //
    // AONT203 fold — Strict-mode opt-in: ingested-only properties
    // missing from hand Define() emit warning AONT203.
    //
    // AONT208 — LanguageId disagreement between MergeTwo origins.
    // After merge, the descriptor's LanguageId mirrors the hand-side
    // value. We compare that against the pre-merge ingested
    // original. The diagnostic fires only when the hand-side opted
    // into a non-default LanguageId (i.e. value != "dotnet"); the
    // common dotnet/typescript polyglot path is the expected
    // composition mode and does not trip.
    //
    // AONT205 (defensive freeze-time surface) — Task 16 catches the
    // common case at delta-apply, but a stress scenario where two
    // ingested sources race intent fields could land a defective
    // descriptor in the merged graph. Any descriptor with
    // Source = Ingested that carries non-empty Actions/Events,
    // Lifecycle, InterfaceActionMappings, or ExternalLinkExtensionPoints
    // survives this check as an aggregated error. HandAuthored and
    // HandAuthoredContract are exempt.
    //
    // AONT204 — info-severity hint when a purely ingested descriptor
    // (Source = Ingested at graph-level) is not referenced by any
    // hand-authored descriptor via Links.TargetTypeName,
    // ParentTypeName, or KeyProperty links. Orphan ingested types
    // often indicate a misconfigured ingester or unused contribution
    // worth pruning.
    //
    // Also consider domain-agnostic name references — the hand
    // link DSL may resolve to a descriptor with the same simple
    // name in another domain (rare, but the resolver does fall
    // back to a name-only scan).

    /// <summary>
    /// DR-7 (Tasks 23-30): graph-freeze AONT200-series diagnostics.
    /// Iterates merged descriptors against their pre-merge ingested
    /// originals to detect hand-vs-ingested property drift,
    /// type/kind mismatches, missing references, language disagreements,
    /// and other invariants. Error-severity entries land in
    /// <paramref name="fatal"/>; warning + info entries land in
    /// <paramref name="nonFatal"/> and are mirrored to the structured
    /// logger so telemetry pipelines see them even when the build
    /// succeeds.
    /// </summary>
    private void PerformGraphFreezeChecks(
        IReadOnlyList<DomainDescriptor> domains,
        List<ObjectTypeDescriptor> allObjectTypes,
        IReadOnlyDictionary<(string DomainName, string Name), ObjectTypeDescriptor> ingestedOriginals,
        ImmutableArray<OntologyDiagnostic>.Builder fatal,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal)
    {
        var validLattices = ValidateAuthorityLattices(domains, fatal);
        ValidateActionFrames(allObjectTypes, fatal);
        ValidateActionsAndInverses(validLattices, allObjectTypes, fatal, nonFatal);
        ValidateReadOnlyActionsAreIdempotent(allObjectTypes, fatal);
        ValidateIngestedPropertyDrift(allObjectTypes, ingestedOriginals, fatal, nonFatal);
        ValidateLanguageAgreement(allObjectTypes, ingestedOriginals, fatal);
        ValidateIngestedIntentInvariants(allObjectTypes, fatal);
        ReportUnreferencedIngestedTypes(allObjectTypes, nonFatal);
    }

    private static void ValidateReadOnlyActionsAreIdempotent(
        List<ObjectTypeDescriptor> allObjectTypes,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        foreach (var descriptor in allObjectTypes)
        {
            for (var i = 0; i < descriptor.Actions.Count; i++)
            {
                var action = descriptor.Actions[i];
                if (!action.IsReadOnly || action.Idempotent)
                {
                    continue;
                }

                fatal.Add(new OntologyDiagnostic(
                    Id: "AONT213",
                    Message:
                        $"AONT213: action '{action.Name}' on "
                        + $"'{descriptor.DomainName}.{descriptor.Name}' is read-only but not idempotent. "
                        + "Every safe action must also be idempotent.",
                    Severity: OntologyDiagnosticSeverity.Error,
                    DomainName: descriptor.DomainName,
                    TypeName: descriptor.Name,
                    PropertyName: action.Name));
            }
        }
    }

    private void ValidateIngestedPropertyDrift(
        List<ObjectTypeDescriptor> allObjectTypes,
        IReadOnlyDictionary<(string DomainName, string Name), ObjectTypeDescriptor> ingestedOriginals,
        ImmutableArray<OntologyDiagnostic>.Builder fatal,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal)
    {
        foreach (var descriptor in allObjectTypes)
        {
            if (!ingestedOriginals.TryGetValue((descriptor.DomainName, descriptor.Name), out var ingested))
            {
                continue;
            }

            var ingestedByName = BuildLastWinsPropertyMap(ingested.Properties);
            this.CheckHandAgainstIngestedProperties(descriptor, ingestedByName, fatal, nonFatal);
            this.CheckStrictDomainEntityProperties(descriptor, ingested, nonFatal);
        }
    }

    private static Dictionary<string, PropertyDescriptor> BuildLastWinsPropertyMap(
        IReadOnlyList<PropertyDescriptor> properties)
    {
        var map = new Dictionary<string, PropertyDescriptor>(properties.Count, StringComparer.Ordinal);
        for (var i = 0; i < properties.Count; i++)
        {
            var prop = properties[i];
            map[prop.Name] = prop;
        }

        return map;
    }

    private void CheckHandAgainstIngestedProperties(
        ObjectTypeDescriptor descriptor,
        Dictionary<string, PropertyDescriptor> ingestedByName,
        ImmutableArray<OntologyDiagnostic>.Builder fatal,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal)
    {
        foreach (var property in descriptor.Properties)
        {
            if (property.Source != DescriptorSource.HandAuthored)
            {
                continue;
            }

            this.CheckSingleHandPropertyAgainstIngested(descriptor, property, ingestedByName, fatal, nonFatal);
        }
    }

    private void CheckSingleHandPropertyAgainstIngested(
        ObjectTypeDescriptor descriptor,
        PropertyDescriptor property,
        Dictionary<string, PropertyDescriptor> ingestedByName,
        ImmutableArray<OntologyDiagnostic>.Builder fatal,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal)
    {
        if (!ingestedByName.TryGetValue(property.Name, out var ingestedProp))
        {
            fatal.Add(new OntologyDiagnostic(
                Id: "AONT201",
                Message:
                    $"AONT201: hand-declared property '{property.Name}' on "
                    + $"'{descriptor.DomainName}.{descriptor.Name}' is missing from the "
                    + $"ingested descriptor. Pass-6b rename matcher may have missed this — "
                    + $"verify the property name on the ingested side.",
                Severity: OntologyDiagnosticSeverity.Error,
                DomainName: descriptor.DomainName,
                TypeName: descriptor.Name,
                PropertyName: property.Name));
            return;
        }

        if (_options is { EnableHygieneHints: true })
        {
            var hint = new OntologyDiagnostic(
                Id: "AONT206",
                Message:
                    $"AONT206: property '{property.Name}' on "
                    + $"'{descriptor.DomainName}.{descriptor.Name}' is declared in hand "
                    + "Define() and also contributed by the ingested side — consider "
                    + "removing the redundant hand declaration.",
                Severity: OntologyDiagnosticSeverity.Info,
                DomainName: descriptor.DomainName,
                TypeName: descriptor.Name,
                PropertyName: property.Name);

            nonFatal.Add(hint);
            LogNonFatal(hint);
        }

        if (property.Kind == ingestedProp.Kind && property.PropertyType == ingestedProp.PropertyType)
        {
            return;
        }

        var diag = new OntologyDiagnostic(
            Id: "AONT202",
            Message:
                $"AONT202: property '{property.Name}' on "
                + $"'{descriptor.DomainName}.{descriptor.Name}' has hand-declared "
                + $"type/kind ({property.PropertyType.Name}/{property.Kind}) that "
                + $"mismatches the ingested side "
                + $"({ingestedProp.PropertyType.Name}/{ingestedProp.Kind}).",
            Severity: OntologyDiagnosticSeverity.Warning,
            DomainName: descriptor.DomainName,
            TypeName: descriptor.Name,
            PropertyName: property.Name);

        nonFatal.Add(diag);
        LogNonFatal(diag);
    }

    private void CheckStrictDomainEntityProperties(
        ObjectTypeDescriptor descriptor,
        ObjectTypeDescriptor ingested,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal)
    {
        if (!IsStrictDomainEntity(descriptor))
        {
            return;
        }

        var handPropNames = CollectHandPropertyNames(descriptor.Properties);
        foreach (var ingestedProp in ingested.Properties)
        {
            if (handPropNames.Contains(ingestedProp.Name))
            {
                continue;
            }

            var diag = new OntologyDiagnostic(
                Id: "AONT203",
                Message:
                    $"AONT203: property '{ingestedProp.Name}' is present on the "
                    + $"ingested descriptor of '{descriptor.DomainName}.{descriptor.Name}' "
                    + $"but not declared in hand Define(); type is marked "
                    + $"[DomainEntity(Strict = true)].",
                Severity: OntologyDiagnosticSeverity.Warning,
                DomainName: descriptor.DomainName,
                TypeName: descriptor.Name,
                PropertyName: ingestedProp.Name);

            nonFatal.Add(diag);
            LogNonFatal(diag);
        }
    }

    private static HashSet<string> CollectHandPropertyNames(IReadOnlyList<PropertyDescriptor> properties)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < properties.Count; i++)
        {
            if (properties[i].Source == DescriptorSource.HandAuthored)
            {
                names.Add(properties[i].Name);
            }
        }

        return names;
    }

    private static void ValidateLanguageAgreement(
        List<ObjectTypeDescriptor> allObjectTypes,
        IReadOnlyDictionary<(string DomainName, string Name), ObjectTypeDescriptor> ingestedOriginals,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        foreach (var descriptor in allObjectTypes)
        {
            if (!ingestedOriginals.TryGetValue((descriptor.DomainName, descriptor.Name), out var ingested))
            {
                continue;
            }

            var handLanguage = descriptor.LanguageId;
            var ingestedLanguage = ingested.LanguageId;

            if (string.Equals(handLanguage, "dotnet", StringComparison.Ordinal)
                || string.Equals(handLanguage, ingestedLanguage, StringComparison.Ordinal))
            {
                continue;
            }

            fatal.Add(new OntologyDiagnostic(
                Id: "AONT208",
                Message:
                    $"AONT208: descriptor '{descriptor.DomainName}.{descriptor.Name}' has "
                    + $"LanguageId disagreement between hand ('{handLanguage}') and ingested "
                    + $"('{ingestedLanguage}') contributions.",
                Severity: OntologyDiagnosticSeverity.Error,
                DomainName: descriptor.DomainName,
                TypeName: descriptor.Name,
                PropertyName: null));
        }
    }

    private static void ValidateIngestedIntentInvariants(
        List<ObjectTypeDescriptor> allObjectTypes,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        foreach (var descriptor in allObjectTypes)
        {
            var offending = IngestedIntentInvariant.FindOffendingField(descriptor);
            if (offending is null)
            {
                continue;
            }

            fatal.Add(new OntologyDiagnostic(
                Id: "AONT205",
                Message:
                    $"AONT205: ingested descriptor '{descriptor.DomainName}.{descriptor.Name}' "
                    + $"contributes to intent-only field '{offending}'. Mechanical ingesters must "
                    + "leave Actions, Events, Lifecycle, InterfaceActionMappings, and "
                    + "ExternalLinkExtensionPoints empty — those are hand-authored or "
                    + "contract-authored intent.",
                Severity: OntologyDiagnosticSeverity.Error,
                DomainName: descriptor.DomainName,
                TypeName: descriptor.Name,
                PropertyName: offending));
        }
    }

    private void ReportUnreferencedIngestedTypes(
        List<ObjectTypeDescriptor> allObjectTypes,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal)
    {
        var handReferencedNames = CollectHandReferencedTypeNames(allObjectTypes);
        var handReferencedBareNames = new HashSet<string>(handReferencedNames.Count, StringComparer.Ordinal);
        foreach (var (_, name) in handReferencedNames)
        {
            handReferencedBareNames.Add(name);
        }

        foreach (var descriptor in allObjectTypes)
        {
            if (descriptor.Source != DescriptorSource.Ingested
                || handReferencedNames.Contains((descriptor.DomainName, descriptor.Name))
                || handReferencedBareNames.Contains(descriptor.Name))
            {
                continue;
            }

            var diag = new OntologyDiagnostic(
                Id: "AONT204",
                Message:
                    $"AONT204: ingested-only descriptor '{descriptor.DomainName}.{descriptor.Name}' "
                    + "is not referenced by any hand-authored type (no Links, ParentType, "
                    + "or KeyProperty references found).",
                Severity: OntologyDiagnosticSeverity.Info,
                DomainName: descriptor.DomainName,
                TypeName: descriptor.Name,
                PropertyName: null);

            nonFatal.Add(diag);
            LogNonFatal(diag);
        }
    }

    private static Dictionary<string, AuthorityLattice> ValidateAuthorityLattices(
        IReadOnlyList<DomainDescriptor> domains,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        var validLattices = new Dictionary<string, AuthorityLattice>(domains.Count, StringComparer.Ordinal);
        foreach (var domain in domains)
        {
            AuthorityLattice lattice;
            try
            {
                lattice = new AuthorityLattice(domain.AuthorityAxes, domain.Authorities);
                validLattices[domain.DomainName] = lattice;
            }
            catch (ArgumentException exception)
            {
                fatal.Add(AuthorityDiagnostic(domain.DomainName, exception.Message));
                continue;
            }

            ValidateDomainAuthorityReferences(domain, lattice, fatal);
        }

        return validLattices;
    }

    private static void ValidateDomainAuthorityReferences(
        DomainDescriptor domain,
        AuthorityLattice lattice,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        var actions = domain.ObjectTypes.SelectMany(objectType => objectType.Actions).ToArray();
        var authorityNames = domain.Authorities
            .Select(authority => authority.Name)
            .ToHashSet(StringComparer.Ordinal);

        foreach (var action in actions)
        {
            if (action.RequiredAuthority is { } requiredAuthority && !authorityNames.Contains(requiredAuthority))
            {
                fatal.Add(AuthorityDiagnostic(
                    domain.DomainName,
                    $"Action '{action.Name}' requires unknown authority '{requiredAuthority}'.",
                    action.Name));
            }
        }

        var usedAuthorities = actions
            .Select(action => action.RequiredAuthority)
            .Where(authority => authority is not null)
            .ToHashSet(StringComparer.Ordinal);
        foreach (var authority in domain.Authorities)
        {
            if (!usedAuthorities.Contains(authority.Name))
            {
                fatal.Add(AuthorityDiagnostic(
                    domain.DomainName,
                    $"Authority '{authority.Name}' is not required by any action.",
                    authority.Name));
            }

            ValidateExplicitAuthorityImplications(domain.DomainName, authority, authorityNames, lattice, fatal);
        }
    }

    private static void ValidateExplicitAuthorityImplications(
        string domainName,
        AuthorityDescriptor authority,
        HashSet<string> authorityNames,
        AuthorityLattice lattice,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        foreach (var implied in authority.ExplicitImplications)
        {
            if (!authorityNames.Contains(implied))
            {
                fatal.Add(AuthorityDiagnostic(
                    domainName,
                    $"Authority '{authority.Name}' implies unknown authority '{implied}'.",
                    authority.Name));
                continue;
            }

            if (!lattice.Satisfies(authority.Name, implied))
            {
                fatal.Add(AuthorityDiagnostic(
                    domainName,
                    $"Authority '{authority.Name}' declares that it implies '{implied}', "
                    + "but its product coordinates are not at least as strong on every axis.",
                    authority.Name));
            }
        }
    }

    // Contract-shape validation below owns malformed null entries and
    // reports them as AONT221. Keep the independent frame validator
    // null-safe so a hand-authored descriptor cannot pre-empt that
    // diagnostic with a NullReferenceException.
    private static void ValidateActionFrames(
        IReadOnlyList<ObjectTypeDescriptor> objectTypes,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        foreach (var objectType in objectTypes)
        {
            foreach (var action in objectType.Actions)
            {
                ValidateSingleActionFrame(objectType, action, fatal);
            }
        }
    }

    private static void ValidateSingleActionFrame(
        ObjectTypeDescriptor objectType,
        ActionDescriptor action,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        var frame = new HashSet<ActionResource>();
        for (var i = 0; i < action.TouchedResources.Count; i++)
        {
            var resource = action.TouchedResources[i];
            if (resource is not null)
            {
                frame.Add(resource);
            }
        }

        foreach (var resource in frame)
        {
            if (string.IsNullOrWhiteSpace(resource.Name))
            {
                fatal.Add(FrameDiagnostic(
                    objectType,
                    action,
                    $"The declared {resource.Kind} resource name is empty."));
            }
        }

        foreach (var postcondition in action.Postconditions)
        {
            if (postcondition is null)
            {
                continue;
            }

            var mutated = ResourceFor(postcondition);
            if (mutated is not null && !frame.Contains(mutated))
            {
                fatal.Add(FrameDiagnostic(
                    objectType,
                    action,
                    $"Postcondition mutates '{mutated.Kind}:{mutated.Name}' outside the declared frame."));
            }
        }
    }

    // AONT214 owns malformed lattices. Avoid duplicating that root failure as AONT216.
    //
    // AONT221 owns an invalid forward contract. Do not duplicate that root
    // failure as an authored-inverse disagreement merely because the
    // invalid action also names compensation.
    private void ValidateActionsAndInverses(
        Dictionary<string, AuthorityLattice> lattices,
        IReadOnlyList<ObjectTypeDescriptor> objectTypes,
        ImmutableArray<OntologyDiagnostic>.Builder fatal,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal)
    {
        var sessionsByObjectType = new Dictionary<ObjectTypeDescriptor, (ActionCalculusProofKernel.ProofSession Session, Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof> Proofs)>(ReferenceEqualityComparer.Instance);

        foreach (var objectType in objectTypes)
        {
            if (objectType.Actions.Count == 0 || !lattices.TryGetValue(objectType.DomainName, out var lattice))
            {
                continue;
            }

            ValidateObjectTypeCompensations(objectType, lattice, sessionsByObjectType, fatal);
        }

        var counters = default(ActionCoverageCounters);

        foreach (var objectType in objectTypes)
        {
            if (objectType.Actions.Count == 0)
            {
                continue;
            }

            this.ValidateObjectTypeActionContracts(objectType, sessionsByObjectType, fatal, nonFatal, ref counters);
        }

        if (counters.Total == 0)
        {
            return;
        }

        var percentage = counters.Composable * 100.0 / counters.Total;
        var coverage = new OntologyDiagnostic(
            Id: "AONT219",
            Message:
                $"AONT219: action composability coverage is {counters.Composable}/{counters.Total} "
                + $"({percentage:0.##}%): composable={counters.Composable}, opaque={counters.Opaque}, "
                + $"vacuous={counters.Vacuous}, invalid={counters.Invalid}, statically-unresolved=0.",
            Severity: OntologyDiagnosticSeverity.Info);
        nonFatal.Add(coverage);
        LogNonFatal(coverage);
    }

    private static void ValidateObjectTypeCompensations(
        ObjectTypeDescriptor objectType,
        AuthorityLattice lattice,
        Dictionary<ObjectTypeDescriptor, (ActionCalculusProofKernel.ProofSession Session, Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof> Proofs)> sessionsByObjectType,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        var actionsByName = TryBuildActionsByNameIfAnyCompensated(objectType.Actions);
        if (actionsByName is null)
        {
            return;
        }

        var (session, proofs) = GetOrCreateProofCache(sessionsByObjectType, objectType);
        for (var i = 0; i < objectType.Actions.Count; i++)
        {
            ValidateSingleActionCompensation(objectType, objectType.Actions[i], actionsByName, session, proofs, lattice, fatal);
        }
    }

    private static Dictionary<string, ActionDescriptor>? TryBuildActionsByNameIfAnyCompensated(
        IReadOnlyList<ActionDescriptor> actions)
    {
        var hasCompensation = false;
        for (var i = 0; i < actions.Count; i++)
        {
            if (actions[i].CompensatingActionName is not null)
            {
                hasCompensation = true;
                break;
            }
        }

        if (!hasCompensation)
        {
            return null;
        }

        var map = new Dictionary<string, ActionDescriptor>(actions.Count, StringComparer.Ordinal);
        for (var j = 0; j < actions.Count; j++)
        {
            var act = actions[j];
            if (act is not null)
            {
                map[act.Name] = act;
            }
        }

        return map;
    }

    private static void ValidateSingleActionCompensation(
        ObjectTypeDescriptor objectType,
        ActionDescriptor action,
        Dictionary<string, ActionDescriptor> actionsByName,
        ActionCalculusProofKernel.ProofSession session,
        Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof> proofs,
        AuthorityLattice lattice,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        if (action.CompensatingActionName is null)
        {
            return;
        }

        var forwardProof = GetOrAnalyzeAction(session, proofs, action, materializePredicates: true);
        if (forwardProof.Kind == ActionCalculusProofKernel.KernelProofKind.Invalid)
        {
            return;
        }

        actionsByName.TryGetValue(action.CompensatingActionName, out var authoredInverse);
        ActionCalculusProofKernel.KernelActionProof? authoredProofOpt = authoredInverse is not null
            ? GetOrAnalyzeAction(session, proofs, authoredInverse, materializePredicates: authoredInverse.CompensatingActionName is not null)
            : null;
        var analysis = ActionCalculus.AnalyzeInverseWithSession(
            session,
            in forwardProof,
            authoredInverse,
            authoredProofOpt,
            lattice);
        if (analysis.Status == ActionInverseAnalysisStatus.Proven)
        {
            return;
        }

        var detail = FormatInverseFailureDetail(analysis.Failures);
        fatal.Add(CompensationDiagnostic(objectType, action, detail));
    }

    private static string FormatInverseFailureDetail(ImmutableArray<ActionInverseFailure> failures)
    {
        if (failures.IsEmpty)
        {
            return "The authored inverse could not be proved.";
        }

        var messages = new string[failures.Length];
        for (var i = 0; i < failures.Length; i++)
        {
            messages[i] = failures[i].Message;
        }

        return string.Join(" ", messages);
    }

    private void ValidateObjectTypeActionContracts(
        ObjectTypeDescriptor objectType,
        Dictionary<ObjectTypeDescriptor, (ActionCalculusProofKernel.ProofSession Session, Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof> Proofs)> sessionsByObjectType,
        ImmutableArray<OntologyDiagnostic>.Builder fatal,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal,
        ref ActionCoverageCounters counters)
    {
        var expectedSubject = new ActionSubject(objectType.DomainName, objectType.Name);
        var duplicateActionNames = FindDuplicateActionNames(objectType.Actions);
        if (duplicateActionNames is not null)
        {
            ReportDuplicateActions(objectType, expectedSubject, duplicateActionNames, fatal);
        }

        var (session, proofs) = GetOrCreateProofCache(sessionsByObjectType, objectType);
        for (var i = 0; i < objectType.Actions.Count; i++)
        {
            this.ClassifySingleActionContract(
                objectType,
                objectType.Actions[i],
                expectedSubject,
                duplicateActionNames,
                session,
                proofs,
                fatal,
                nonFatal,
                ref counters);
        }
    }

    private static HashSet<string>? FindDuplicateActionNames(IReadOnlyList<ActionDescriptor> actions)
    {
        if (actions.Count <= 1)
        {
            return null;
        }

        var seenNames = new HashSet<string>(actions.Count, StringComparer.Ordinal);
        HashSet<string>? duplicates = null;
        for (var i = 0; i < actions.Count; i++)
        {
            if (!seenNames.Add(actions[i].Name))
            {
                (duplicates ??= new HashSet<string>(StringComparer.Ordinal)).Add(actions[i].Name);
            }
        }

        return duplicates;
    }

    private static void ReportDuplicateActions(
        ObjectTypeDescriptor objectType,
        ActionSubject expectedSubject,
        HashSet<string> duplicateActionNames,
        ImmutableArray<OntologyDiagnostic>.Builder fatal)
    {
        var duplicateGroups = new SortedDictionary<string, (ActionDescriptor First, int Count)>(StringComparer.Ordinal);
        for (var i = 0; i < objectType.Actions.Count; i++)
        {
            var action = objectType.Actions[i];
            if (!duplicateActionNames.Contains(action.Name))
            {
                continue;
            }

            if (duplicateGroups.TryGetValue(action.Name, out var existing))
            {
                duplicateGroups[action.Name] = (existing.First, existing.Count + 1);
            }
            else
            {
                duplicateGroups[action.Name] = (action, 1);
            }
        }

        foreach (var (name, group) in duplicateGroups)
        {
            fatal.Add(InvalidActionContractDiagnostic(
                objectType,
                group.First,
                $"Action identity '{expectedSubject}.{name}' is declared "
                + $"{group.Count.ToString(CultureInfo.InvariantCulture)} times; "
                + "action names must be unique within an ActionSubject."));
        }
    }

    private void ClassifySingleActionContract(
        ObjectTypeDescriptor objectType,
        ActionDescriptor action,
        ActionSubject expectedSubject,
        HashSet<string>? duplicateActionNames,
        ActionCalculusProofKernel.ProofSession session,
        Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof> proofs,
        ImmutableArray<OntologyDiagnostic>.Builder fatal,
        ImmutableArray<OntologyDiagnostic>.Builder nonFatal,
        ref ActionCoverageCounters counters)
    {
        counters.Total++;
        if (duplicateActionNames is not null && duplicateActionNames.Contains(action.Name))
        {
            counters.Invalid++;
            return;
        }

        if (!action.Subject.Equals(expectedSubject))
        {
            counters.Invalid++;
            fatal.Add(InvalidActionContractDiagnostic(
                objectType,
                action,
                $"Subject '{action.Subject}' does not match containing object '{expectedSubject}'."));
            return;
        }

        var proof = GetOrAnalyzeAction(session, proofs, action, materializePredicates: false);
        switch (proof.Kind)
        {
            case ActionCalculusProofKernel.KernelProofKind.Invalid:
                counters.Invalid++;
                fatal.Add(InvalidActionContractDiagnostic(
                    objectType,
                    action,
                    proof.Reason ?? "The action contract is invalid."));
                break;

            case ActionCalculusProofKernel.KernelProofKind.Opaque:
            {
                counters.Opaque++;
                var diagnostic = new OntologyDiagnostic(
                    Id: "AONT218",
                    Message:
                        $"AONT218: action '{action.Subject}/{action.Name}' is excluded from static "
                        + $"composition proof by custom predicate evaluator(s): "
                        + $"{string.Join(", ", proof.OpaqueKeys)}.",
                    Severity: OntologyDiagnosticSeverity.Warning,
                    DomainName: objectType.DomainName,
                    TypeName: objectType.Name,
                    PropertyName: action.Name);
                nonFatal.Add(diagnostic);
                LogNonFatal(diagnostic);
                break;
            }

            case ActionCalculusProofKernel.KernelProofKind.Closed when proof.HasNontrivialEffectiveGuarantee:
                counters.Composable++;
                break;

            case ActionCalculusProofKernel.KernelProofKind.Closed:
                counters.Vacuous++;
                break;

            default:
                throw new InvalidOperationException($"Unknown action proof kind '{proof.Kind}'.");
        }
    }

    private struct ActionCoverageCounters
    {
        public int Total;
        public int Composable;
        public int Opaque;
        public int Vacuous;
        public int Invalid;
    }

    private static (ActionCalculusProofKernel.ProofSession Session, Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof> Proofs) GetOrCreateProofCache(
        Dictionary<ObjectTypeDescriptor, (ActionCalculusProofKernel.ProofSession Session, Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof> Proofs)> map,
        ObjectTypeDescriptor objectType)
    {
        if (!map.TryGetValue(objectType, out var entry))
        {
            entry = (
                new ActionCalculusProofKernel.ProofSession(),
                new Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof>(objectType.Actions.Count, ReferenceEqualityComparer.Instance));
            map.Add(objectType, entry);
        }

        return entry;
    }

    private static ActionCalculusProofKernel.KernelActionProof GetOrAnalyzeAction(
        ActionCalculusProofKernel.ProofSession session,
        Dictionary<ActionDescriptor, ActionCalculusProofKernel.KernelActionProof> proofs,
        ActionDescriptor action,
        bool materializePredicates)
    {
        if (proofs.TryGetValue(action, out var existing))
        {
            if (!materializePredicates
                || existing.Kind != ActionCalculusProofKernel.KernelProofKind.Closed
                || (existing.Requirement is not null && existing.EffectiveGuarantee is not null))
            {
                return existing;
            }
        }

        var analyzed = session.AnalyzeAction(
            action,
            materializeRequirement: materializePredicates,
            materializeEffectiveGuarantee: materializePredicates,
            CancellationToken.None);
        proofs[action] = analyzed;
        return analyzed;
    }

    private static ActionResource? ResourceFor(ActionPostcondition postcondition) =>
        postcondition.Kind switch
        {
            PostconditionKind.ModifiesProperty when postcondition.PropertyName is not null =>
                ActionResource.Property(postcondition.PropertyName),
            PostconditionKind.CreatesLink when postcondition.LinkName is not null =>
                ActionResource.Link(postcondition.LinkName),
            PostconditionKind.EmitsEvent when postcondition.EventTypeName is not null =>
                ActionResource.Event(postcondition.EventTypeName),
            _ => null,
        };

    private static OntologyDiagnostic FrameDiagnostic(
        ObjectTypeDescriptor objectType,
        ActionDescriptor action,
        string detail) => new(
            Id: "AONT215",
            Message:
                $"AONT215: unsound action frame for '{objectType.DomainName}.{objectType.Name}.{action.Name}'. "
                + detail,
            Severity: OntologyDiagnosticSeverity.Error,
            DomainName: objectType.DomainName,
            TypeName: objectType.Name,
            PropertyName: action.Name);

    private static OntologyDiagnostic CompensationDiagnostic(
        ObjectTypeDescriptor objectType,
        ActionDescriptor action,
        string detail) => new(
            Id: "AONT216",
            Message:
                $"AONT216: authored compensation disagrees with the derived inverse for "
                + $"'{objectType.DomainName}.{objectType.Name}.{action.Name}'. {detail}",
            Severity: OntologyDiagnosticSeverity.Error,
            DomainName: objectType.DomainName,
            TypeName: objectType.Name,
            PropertyName: action.Name);

    private static OntologyDiagnostic InvalidActionContractDiagnostic(
        ObjectTypeDescriptor objectType,
        ActionDescriptor action,
        string detail) => new(
            Id: "AONT221",
            Message:
                $"AONT221: invalid predicate or action contract for "
                + $"'{objectType.DomainName}.{objectType.Name}.{action.Name}'. {detail}",
            Severity: OntologyDiagnosticSeverity.Error,
            DomainName: objectType.DomainName,
            TypeName: objectType.Name,
            PropertyName: action.Name);

    private static OntologyDiagnostic AuthorityDiagnostic(
        string domainName,
        string detail,
        string? memberName = null) => new(
            Id: "AONT214",
            Message: $"AONT214: invalid authority lattice in domain '{domainName}'. {detail}",
            Severity: OntologyDiagnosticSeverity.Error,
            DomainName: domainName,
            TypeName: null,
            PropertyName: memberName);

    // Hand-tagged links (or any link declared by a hand
    // descriptor) point at TargetTypeName in the same domain
    // unless the source is genuinely ingested-only on this
    // descriptor — which is impossible here because we
    // already gated on descriptor.Source.

    /// <summary>
    /// Collects every (DomainName, TargetName) pair that a hand-authored
    /// descriptor references via Links, ParentTypeName, or a property's
    /// ReferenceSymbolKey. Used by AONT204 to detect orphan ingested
    /// descriptors. Same-domain link targets are recorded under the
    /// hand descriptor's own domain; an empty string is used for the
    /// domain slot when the reference is domain-agnostic.
    /// </summary>
    private static HashSet<(string DomainName, string Name)> CollectHandReferencedTypeNames(
        List<ObjectTypeDescriptor> allObjectTypes)
    {
        var refs = new HashSet<(string, string)>();

        foreach (var descriptor in allObjectTypes)
        {
            if (descriptor.Source != DescriptorSource.HandAuthored)
            {
                continue;
            }

            if (descriptor.ParentTypeName is not null)
            {
                refs.Add((descriptor.DomainName, descriptor.ParentTypeName));
            }

            foreach (var link in descriptor.Links)
            {
                refs.Add((descriptor.DomainName, link.TargetTypeName));
            }
        }

        return refs;
    }

    /// <summary>
    /// Reads <see cref="DomainEntityAttribute"/> off a descriptor's
    /// <see cref="ObjectTypeDescriptor.ClrType"/> and reports whether
    /// the type opts in to strict mode. Returns <c>false</c> for
    /// ingested-only descriptors (no CLR type) — strictness is a
    /// hand-side opt-in by design.
    /// </summary>
    private static bool IsStrictDomainEntity(ObjectTypeDescriptor descriptor)
    {
        if (descriptor.ClrType is null)
        {
            return false;
        }

        var attr = (DomainEntityAttribute?)Attribute.GetCustomAttribute(
            descriptor.ClrType,
            typeof(DomainEntityAttribute));

        return attr is { Strict: true };
    }

    // Template should be a static expression

    /// <summary>
    /// Routes a non-fatal diagnostic through the wired structured logger.
    /// Warnings use <c>LogWarning</c>; info uses <c>LogInformation</c>.
    /// Each call carries structured properties
    /// <c>{DiagnosticId, DomainName, TypeName, PropertyName}</c> so log
    /// pipelines can filter by diagnostic id.
    /// </summary>
    private void LogNonFatal(OntologyDiagnostic diagnostic)
    {
        if (diagnostic.Severity == OntologyDiagnosticSeverity.Warning)
        {
#pragma warning disable CA2254
            _logger.LogWarning(
                "{DiagnosticId}: {Message} ({DomainName}.{TypeName}.{PropertyName})",
                diagnostic.Id,
                diagnostic.Message,
                diagnostic.DomainName,
                diagnostic.TypeName,
                diagnostic.PropertyName);
#pragma warning restore CA2254
            return;
        }

        if (diagnostic.Severity == OntologyDiagnosticSeverity.Info)
        {
#pragma warning disable CA2254
            _logger.LogInformation(
                "{DiagnosticId}: {Message} ({DomainName}.{TypeName}.{PropertyName})",
                diagnostic.Id,
                diagnostic.Message,
                diagnostic.DomainName,
                diagnostic.TypeName,
                diagnostic.PropertyName);
#pragma warning restore CA2254
        }
    }

    private static List<ResolvedCrossDomainLink> ResolveCrossDomainLinks(
        List<(string SourceDomain, CrossDomainLinkDescriptor Descriptor)> linkDescriptors,
        Dictionary<string, DomainDescriptor> domainLookup,
        Dictionary<string, Dictionary<string, ObjectTypeDescriptor>> objectTypeLookup,
        List<ObjectTypeDescriptor> allObjectTypes)
    {
        var resolved = new List<ResolvedCrossDomainLink>();

        foreach (var (sourceDomain, descriptor) in linkDescriptors)
        {
            if (!domainLookup.ContainsKey(descriptor.TargetDomain))
            {
                throw new OntologyCompositionException(
                    $"Cross-domain link '{descriptor.Name}' references unresolvable domain '{descriptor.TargetDomain}'.");
            }

            if (!objectTypeLookup.TryGetValue(descriptor.TargetDomain, out var targetDomainTypes)
                || !targetDomainTypes.TryGetValue(descriptor.TargetTypeName, out var targetObjectType))
            {
                throw new OntologyCompositionException(
                    $"Cross-domain link '{descriptor.Name}' references unresolvable object type '{descriptor.TargetTypeName}' in domain '{descriptor.TargetDomain}'.");
            }

            var sourceObjectType = allObjectTypes.FirstOrDefault(
                ot => ot.DomainName == sourceDomain && ot.ClrType == descriptor.SourceType);

            if (sourceObjectType is null)
            {
                throw new OntologyCompositionException(
                    $"Cross-domain link '{descriptor.Name}' references unresolvable source type '{descriptor.SourceType.Name}' in domain '{sourceDomain}'.");
            }

            resolved.Add(new ResolvedCrossDomainLink(
                Name: descriptor.Name,
                SourceDomain: sourceDomain,
                SourceObjectType: sourceObjectType,
                TargetDomain: descriptor.TargetDomain,
                TargetObjectType: targetObjectType,
                Cardinality: descriptor.Cardinality,
                Description: descriptor.Description));
        }

        return resolved;
    }

    // Find incoming cross-domain links targeting this object type
    //
    // Check domain constraint
    //
    // Check interface constraint
    private static void MatchExtensionPoints(
        List<ObjectTypeDescriptor> allObjectTypes,
        List<ResolvedCrossDomainLink> resolvedLinks,
        List<string> warnings)
    {
        for (var i = 0; i < allObjectTypes.Count; i++)
        {
            var objectType = allObjectTypes[i];
            if (objectType.ExternalLinkExtensionPoints.Count == 0)
            {
                continue;
            }

            allObjectTypes[i] = MatchObjectTypeExtensionPoints(objectType, resolvedLinks, warnings);
        }
    }

    private static ObjectTypeDescriptor MatchObjectTypeExtensionPoints(
        ObjectTypeDescriptor objectType,
        List<ResolvedCrossDomainLink> resolvedLinks,
        List<string> warnings)
    {
        var incomingLinks = CollectIncomingLinks(objectType, resolvedLinks);
        var updatedExtensionPoints = new List<ExternalLinkExtensionPoint>(objectType.ExternalLinkExtensionPoints.Count);

        foreach (var extensionPoint in objectType.ExternalLinkExtensionPoints)
        {
            var matchedNames = MatchSingleExtensionPoint(objectType, extensionPoint, incomingLinks, warnings);
            updatedExtensionPoints.Add(extensionPoint with
            {
                MatchedLinkNames = matchedNames.AsReadOnly(),
            });
        }

        return objectType with
        {
            ExternalLinkExtensionPoints = updatedExtensionPoints.AsReadOnly(),
        };
    }

    private static List<ResolvedCrossDomainLink> CollectIncomingLinks(
        ObjectTypeDescriptor objectType,
        List<ResolvedCrossDomainLink> resolvedLinks)
    {
        var incoming = new List<ResolvedCrossDomainLink>();
        for (var i = 0; i < resolvedLinks.Count; i++)
        {
            var link = resolvedLinks[i];
            if (link.TargetObjectType.Name == objectType.Name && link.TargetDomain == objectType.DomainName)
            {
                incoming.Add(link);
            }
        }

        return incoming;
    }

    private static List<string> MatchSingleExtensionPoint(
        ObjectTypeDescriptor objectType,
        ExternalLinkExtensionPoint extensionPoint,
        List<ResolvedCrossDomainLink> incomingLinks,
        List<string> warnings)
    {
        var matchedNames = new List<string>();
        foreach (var link in incomingLinks)
        {
            if (DoesIncomingLinkMatchExtensionPoint(objectType, extensionPoint, link, warnings))
            {
                matchedNames.Add(link.Name);
            }
        }

        return matchedNames;
    }

    private static bool DoesIncomingLinkMatchExtensionPoint(
        ObjectTypeDescriptor objectType,
        ExternalLinkExtensionPoint extensionPoint,
        ResolvedCrossDomainLink link,
        List<string> warnings)
    {
        if (extensionPoint.RequiredSourceDomain is not null
            && link.SourceDomain != extensionPoint.RequiredSourceDomain)
        {
            return false;
        }

        if (extensionPoint.RequiredSourceInterface is null)
        {
            return true;
        }

        if (SourceImplementsNamedInterface(link.SourceObjectType, extensionPoint.RequiredSourceInterface))
        {
            return true;
        }

        warnings.Add(
            $"Cross-domain link '{link.Name}' targets extension point '{extensionPoint.Name}' on '{objectType.Name}' but source type '{link.SourceObjectType.Name}' does not implement required interface '{extensionPoint.RequiredSourceInterface}'.");
        return false;
    }

    private static bool SourceImplementsNamedInterface(ObjectTypeDescriptor sourceType, string interfaceName)
    {
        for (var i = 0; i < sourceType.ImplementedInterfaces.Count; i++)
        {
            var iface = sourceType.ImplementedInterfaces[i];
            if (iface.Name == interfaceName || iface.InterfaceType.Name == interfaceName)
            {
                return true;
            }
        }

        return false;
    }

    // Keys are (DomainName, Name) so that two domains can legally host descriptors
    // that share a simple name (enforced by the AONT040 per-domain check above).
    //
    // Detect cycles using memoized walk (domain-scoped)
    private static void ValidateIsAHierarchy(List<ObjectTypeDescriptor> allObjectTypes)
    {
        var typesByKey = allObjectTypes.ToDictionary(ot => (ot.DomainName, ot.Name));

        foreach (var objectType in allObjectTypes)
        {
            if (objectType.ParentTypeName is null)
            {
                continue;
            }

            if (!typesByKey.ContainsKey((objectType.DomainName, objectType.ParentTypeName)))
            {
                throw new OntologyCompositionException(
                    $"Object type '{objectType.Name}' declares IS-A relationship with unregistered parent type '{objectType.ParentTypeName}'.");
            }
        }

        var verifiedAcyclic = new HashSet<(string DomainName, string Name)>(allObjectTypes.Count);
        foreach (var objectType in allObjectTypes)
        {
            if (objectType.ParentTypeName is null)
            {
                continue;
            }

            VerifyAcyclicIsAChain(objectType, typesByKey, verifiedAcyclic);
        }
    }

    private static void VerifyAcyclicIsAChain(
        ObjectTypeDescriptor startType,
        Dictionary<(string DomainName, string Name), ObjectTypeDescriptor> typesByKey,
        HashSet<(string DomainName, string Name)> verifiedAcyclic)
    {
        var currentDomain = startType.DomainName;
        if (verifiedAcyclic.Contains((currentDomain, startType.Name)))
        {
            return;
        }

        using var walk = BoundedGraphWalk<string>.Create(StringComparer.Ordinal);
        string? currentName = startType.Name;
        while (currentName is not null)
        {
            if (verifiedAcyclic.Contains((currentDomain, currentName)))
            {
                break;
            }

            if (!walk.MarkVisited(currentName))
            {
                throw new OntologyCompositionException(
                    $"IS-A hierarchy cycle detected involving type '{currentName}'.");
            }

            if (!typesByKey.TryGetValue((currentDomain, currentName), out var currentType))
            {
                break;
            }

            currentName = currentType.ParentTypeName;
        }

        foreach (var visitedName in walk.Visited)
        {
            verifiedAcyclic.Add((currentDomain, visitedName));
        }
    }

    // Try name-based lookup first, then fall back to type-based
    //
    // Also include the key property in the lookup (keys are valid interface targets)
    //
    // Build a set of interface property names covered by Via() mappings
    //
    // Check direct name match first
    //
    // Check Via() mapping
    private static void ValidateInterfaceImplementations(
        List<ObjectTypeDescriptor> allObjectTypes,
        List<InterfaceDescriptor> allInterfaces)
    {
        var interfaceByName = BuildInterfaceByNameMap(allInterfaces);
        var interfaceByType = BuildInterfaceByTypeMap(allInterfaces);

        foreach (var objectType in allObjectTypes)
        {
            foreach (var implementedInterface in objectType.ImplementedInterfaces)
            {
                ValidateSingleImplementedInterface(objectType, implementedInterface, interfaceByName, interfaceByType);
            }
        }
    }

    private static Dictionary<string, InterfaceDescriptor> BuildInterfaceByNameMap(List<InterfaceDescriptor> allInterfaces)
    {
        var map = new Dictionary<string, InterfaceDescriptor>(allInterfaces.Count, StringComparer.Ordinal);
        for (var i = 0; i < allInterfaces.Count; i++)
        {
            var iface = allInterfaces[i];
            map.TryAdd(iface.Name, iface);
        }

        return map;
    }

    private static Dictionary<Type, InterfaceDescriptor> BuildInterfaceByTypeMap(List<InterfaceDescriptor> allInterfaces)
    {
        var map = new Dictionary<Type, InterfaceDescriptor>(allInterfaces.Count);
        for (var i = 0; i < allInterfaces.Count; i++)
        {
            var iface = allInterfaces[i];
            map.TryAdd(iface.InterfaceType, iface);
        }

        return map;
    }

    private static void ValidateSingleImplementedInterface(
        ObjectTypeDescriptor objectType,
        InterfaceDescriptor implementedInterface,
        Dictionary<string, InterfaceDescriptor> interfaceByName,
        Dictionary<Type, InterfaceDescriptor> interfaceByType)
    {
        if (!interfaceByName.TryGetValue(implementedInterface.Name, out var interfaceDescriptor)
            && !interfaceByType.TryGetValue(implementedInterface.InterfaceType, out interfaceDescriptor))
        {
            return;
        }

        var objectPropertyLookup = BuildObjectPropertyTypeLookup(objectType);
        var viaMappedTargets = BuildViaMappedTargetsLookup(objectType, implementedInterface.Name);

        foreach (var interfaceProperty in interfaceDescriptor.Properties)
        {
            ValidateSingleInterfaceProperty(
                objectType.Name,
                implementedInterface.Name,
                interfaceProperty,
                objectPropertyLookup,
                viaMappedTargets);
        }
    }

    private static Dictionary<string, Type> BuildObjectPropertyTypeLookup(ObjectTypeDescriptor objectType)
    {
        var lookup = new Dictionary<string, Type>(objectType.Properties.Count + 1, StringComparer.Ordinal);
        for (var i = 0; i < objectType.Properties.Count; i++)
        {
            var prop = objectType.Properties[i];
            lookup[prop.Name] = prop.PropertyType;
        }

        if (objectType.KeyProperty is not null)
        {
            lookup.TryAdd(objectType.KeyProperty.Name, objectType.KeyProperty.PropertyType);
        }

        return lookup;
    }

    private static Dictionary<string, string> BuildViaMappedTargetsLookup(
        ObjectTypeDescriptor objectType,
        string interfaceName)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var i = 0; i < objectType.InterfacePropertyMappings.Count; i++)
        {
            var mapping = objectType.InterfacePropertyMappings[i];
            if (mapping.InterfaceName == interfaceName)
            {
                map[mapping.TargetPropertyName] = mapping.SourcePropertyName;
            }
        }

        return map;
    }

    private static void ValidateSingleInterfaceProperty(
        string objectTypeName,
        string implementedInterfaceName,
        PropertyDescriptor interfaceProperty,
        Dictionary<string, Type> objectPropertyLookup,
        Dictionary<string, string> viaMappedTargets)
    {
        if (objectPropertyLookup.TryGetValue(interfaceProperty.Name, out var objectPropertyType))
        {
            if (!interfaceProperty.PropertyType.IsAssignableFrom(objectPropertyType))
            {
                throw new OntologyCompositionException(
                    $"Object type '{objectTypeName}' implements interface '{implementedInterfaceName}' but property '{interfaceProperty.Name}' has incompatible type. Expected '{interfaceProperty.PropertyType.Name}', found '{objectPropertyType.Name}'.");
            }

            return;
        }

        if (viaMappedTargets.TryGetValue(interfaceProperty.Name, out var sourcePropName)
            && objectPropertyLookup.TryGetValue(sourcePropName, out var sourcePropertyType))
        {
            if (!interfaceProperty.PropertyType.IsAssignableFrom(sourcePropertyType))
            {
                throw new OntologyCompositionException(
                    $"Object type '{objectTypeName}' implements interface '{implementedInterfaceName}' but Via() mapped property '{sourcePropName}' has incompatible type for interface property '{interfaceProperty.Name}'. Expected '{interfaceProperty.PropertyType.Name}', found '{sourcePropertyType.Name}'.");
            }

            return;
        }

        throw new OntologyCompositionException(
            $"Object type '{objectTypeName}' implements interface '{implementedInterfaceName}' but is missing property '{interfaceProperty.Name}'.");
    }

    // Build lookup by InterfaceType since ObjectTypeBuilder uses typeof(TInterface).Name
    // while InterfaceBuilder uses the user-provided name
    private static void ValidateInterfaceActionMappings(
        List<ObjectTypeDescriptor> allObjectTypes,
        List<InterfaceDescriptor> allInterfaces)
    {
        var interfaceByType = BuildInterfaceByTypeMap(allInterfaces);

        foreach (var objectType in allObjectTypes)
        {
            foreach (var implementedInterface in objectType.ImplementedInterfaces)
            {
                ValidateImplementedInterfaceActions(objectType, implementedInterface, interfaceByType);
            }
        }
    }

    private static void ValidateImplementedInterfaceActions(
        ObjectTypeDescriptor objectType,
        InterfaceDescriptor implementedInterface,
        Dictionary<Type, InterfaceDescriptor> interfaceByType)
    {
        if (!interfaceByType.TryGetValue(implementedInterface.InterfaceType, out var interfaceDescriptor)
            || interfaceDescriptor.Actions.Count == 0)
        {
            return;
        }

        var mappedActionNames = new HashSet<string>(objectType.InterfaceActionMappings.Count, StringComparer.Ordinal);
        for (var i = 0; i < objectType.InterfaceActionMappings.Count; i++)
        {
            mappedActionNames.Add(objectType.InterfaceActionMappings[i].InterfaceActionName);
        }

        foreach (var interfaceAction in interfaceDescriptor.Actions)
        {
            if (!mappedActionNames.Contains(interfaceAction.Name))
            {
                throw new OntologyCompositionException(
                    $"Object type '{objectType.Name}' implements interface '{implementedInterface.Name}' but does not map interface action '{interfaceAction.Name}'. Use ActionVia() or ActionDefault() in the Implements<> mapping.");
            }
        }
    }

    // Exactly one initial state
    //
    // At least one terminal state
    //
    // Validate transition state references
    private static void ValidateLifecycles(List<ObjectTypeDescriptor> allObjectTypes)
    {
        foreach (var objectType in allObjectTypes)
        {
            if (objectType.Lifecycle is null)
            {
                continue;
            }

            var lifecycle = objectType.Lifecycle;

            var initialStates = lifecycle.States.Count(s => s.IsInitial);
            if (initialStates != 1)
            {
                throw new OntologyCompositionException(
                    $"Object type '{objectType.Name}' lifecycle must have exactly 1 initial state, found {initialStates}.");
            }

            var terminalStates = lifecycle.States.Count(s => s.IsTerminal);
            if (terminalStates < 1)
            {
                throw new OntologyCompositionException(
                    $"Object type '{objectType.Name}' lifecycle must have at least 1 terminal state, found 0.");
            }

            var stateNames = lifecycle.States.Select(s => s.Name).ToHashSet();
            foreach (var transition in lifecycle.Transitions)
            {
                if (!stateNames.Contains(transition.FromState))
                {
                    throw new OntologyCompositionException(
                        $"Object type '{objectType.Name}' lifecycle transition references undeclared state '{transition.FromState}'.");
                }

                if (!stateNames.Contains(transition.ToState))
                {
                    throw new OntologyCompositionException(
                        $"Object type '{objectType.Name}' lifecycle transition references undeclared state '{transition.ToState}'.");
                }
            }
        }
    }

    private static void ComputeTransitiveDerivationChains(List<ObjectTypeDescriptor> allObjectTypes)
    {
        for (var i = 0; i < allObjectTypes.Count; i++)
        {
            var objectType = allObjectTypes[i];
            if (!HasComputedDerivations(objectType.Properties))
            {
                continue;
            }

            allObjectTypes[i] = ComputeObjectTypeDerivations(objectType);
        }
    }

    private static bool HasComputedDerivations(IReadOnlyList<PropertyDescriptor> properties)
    {
        for (var i = 0; i < properties.Count; i++)
        {
            var prop = properties[i];
            if (prop.IsComputed && prop.DerivedFrom.Count > 0)
            {
                return true;
            }
        }

        return false;
    }

    private static ObjectTypeDescriptor ComputeObjectTypeDerivations(ObjectTypeDescriptor objectType)
    {
        var propCount = objectType.Properties.Count;
        var propertyLookup = new Dictionary<string, PropertyDescriptor>(propCount, StringComparer.Ordinal);
        var propertyNames = new string[propCount];
        var maxDegree = 0;
        for (var i = 0; i < propCount; i++)
        {
            var p = objectType.Properties[i];
            propertyLookup[p.Name] = p;
            propertyNames[i] = p.Name;
            maxDegree = Math.Max(maxDegree, p.DerivedFrom.Count);
        }

        using var buffer = PooledArrayLease<string>.Rent(maxDegree);
        var scratch = buffer.RawArray;
        if (DirectedCycleDetector.TryFindCycle(
                propertyNames,
                name => LocalDerivedTargets(propertyLookup[name], scratch),
                out var cyclePath,
                StringComparer.Ordinal))
        {
            throw new OntologyCompositionException(
                $"Derivation cycle detected involving property '{cyclePath[0]}'.");
        }

        var memo = new Dictionary<string, HashSet<DerivationSource>>(StringComparer.Ordinal);
        var updatedProperties = new List<PropertyDescriptor>(propCount);

        for (var i = 0; i < propCount; i++)
        {
            var prop = objectType.Properties[i];
            if (!prop.IsComputed || prop.DerivedFrom.Count == 0)
            {
                updatedProperties.Add(prop);
                continue;
            }

            var transitive = CollectTransitiveDerivationSources(prop, propertyLookup, memo);
            updatedProperties.Add(prop with
            {
                TransitiveDerivedFrom = transitive.ToList().AsReadOnly(),
            });
        }

        return objectType with
        {
            Properties = updatedProperties.AsReadOnly(),
        };
    }

    private static ReadOnlySpan<string> LocalDerivedTargets(PropertyDescriptor prop, string[] scratch)
    {
        var count = 0;
        for (var i = 0; i < prop.DerivedFrom.Count; i++)
        {
            var source = prop.DerivedFrom[i];
            if (source.Kind == DerivationSourceKind.Local && source.PropertyName is not null)
            {
                scratch[count++] = source.PropertyName;
            }
        }

        return scratch.AsSpan(0, count);
    }

    private static HashSet<DerivationSource> CollectTransitiveDerivationSources(
        PropertyDescriptor rootProp,
        Dictionary<string, PropertyDescriptor> propertyLookup,
        Dictionary<string, HashSet<DerivationSource>> memo)
    {
        if (memo.TryGetValue(rootProp.Name, out var cachedRoot))
        {
            return cachedRoot;
        }

        var transitive = new HashSet<DerivationSource>();
        using var walk = BoundedGraphWalk<string>.Create(
            StringComparer.Ordinal,
            Math.Max(propertyLookup.Count, 4));
        walk.MarkVisited(rootProp.Name);
        EnqueuePropertyDerivationSources(rootProp, memo, transitive, walk);

        while (walk.TryDequeueBfs(out var nextPropName))
        {
            if (!propertyLookup.TryGetValue(nextPropName, out var nextProp))
            {
                continue;
            }

            EnqueuePropertyDerivationSources(nextProp, memo, transitive, walk);
        }

        memo[rootProp.Name] = transitive;
        return transitive;
    }

    private static void EnqueuePropertyDerivationSources(
        PropertyDescriptor prop,
        Dictionary<string, HashSet<DerivationSource>> memo,
        HashSet<DerivationSource> transitive,
        BoundedGraphWalk<string> walk)
    {
        for (var i = 0; i < prop.DerivedFrom.Count; i++)
        {
            var source = prop.DerivedFrom[i];
            transitive.Add(source);
            if (source.Kind != DerivationSourceKind.Local || source.PropertyName is not { } localName)
            {
                continue;
            }

            if (memo.TryGetValue(localName, out var cachedTarget))
            {
                transitive.UnionWith(cachedTarget);
                continue;
            }

            walk.TryEnqueue(localName);
        }
    }

    // Keyed by (DomainName, Name) because descriptor names are unique only within a
    // domain — cross-domain name collisions are legal under the AONT040 invariant.
    //
    // Target type not found; other validations handle this
    //
    // If the inverse link also declares an inverse, verify symmetry
    private static void ValidateInverseLinks(List<ObjectTypeDescriptor> allObjectTypes)
    {
        var typesByKey = allObjectTypes.ToDictionary(ot => (ot.DomainName, ot.Name));

        foreach (var objectType in allObjectTypes)
        {
            foreach (var link in objectType.Links)
            {
                ValidateSingleInverseLink(objectType, link, typesByKey);
            }
        }
    }

    private static void ValidateSingleInverseLink(
        ObjectTypeDescriptor objectType,
        LinkDescriptor link,
        Dictionary<(string DomainName, string Name), ObjectTypeDescriptor> typesByKey)
    {
        if (link.InverseLinkName is null)
        {
            return;
        }

        if (!typesByKey.TryGetValue((objectType.DomainName, link.TargetTypeName), out var targetType))
        {
            return;
        }

        var inverseLink = FindLinkByName(targetType.Links, link.InverseLinkName);
        if (inverseLink is null)
        {
            throw new OntologyCompositionException(
                $"Link '{link.Name}' on '{objectType.Name}' declares inverse '{link.InverseLinkName}' but target type '{link.TargetTypeName}' has no link named '{link.InverseLinkName}'.");
        }

        if (inverseLink.InverseLinkName is not null && inverseLink.InverseLinkName != link.Name)
        {
            throw new OntologyCompositionException(
                $"Asymmetric inverse declaration: '{objectType.Name}.{link.Name}' declares inverse '{link.InverseLinkName}', but '{link.TargetTypeName}.{link.InverseLinkName}' declares inverse '{inverseLink.InverseLinkName}' instead of '{link.Name}'.");
        }
    }

    private static LinkDescriptor? FindLinkByName(IReadOnlyList<LinkDescriptor> links, string linkName)
    {
        for (var i = 0; i < links.Count; i++)
        {
            if (links[i].Name == linkName)
            {
                return links[i];
            }
        }

        return null;
    }

    /// <summary>
    /// AONT041 — MultiRegisteredTypeInLink (Track C3).
    /// Enforces the Option X freeze invariant that a descriptor identity (CLR type or
    /// SCIP SymbolKey) registered under more than one descriptor name cannot participate
    /// in structural links — neither as a link target nor as a link source, and neither
    /// in intra-domain <see cref="LinkDescriptor"/>s nor in <see cref="CrossDomainLinkDescriptor"/>s.
    /// The Basileus happy path is a multi-registered leaf type with no links anywhere —
    /// that remains legal.
    /// </summary>
    private static void ValidateMultiRegisteredTypesNotInLinks(
        IReadOnlyList<ObjectTypeDescriptor> allObjectTypes,
        IReadOnlyList<(string SourceDomain, CrossDomainLinkDescriptor Descriptor)> crossDomainLinks,
        IReadOnlyDictionary<Type, IReadOnlyList<string>> namesByType)
    {
        var index = MultiRegistrationIndex.Build(allObjectTypes, namesByType);

        foreach (var descriptor in allObjectTypes)
        {
            foreach (var link in descriptor.Links)
            {
                ValidateIntraDomainLinkNotMultiRegistered(descriptor, link, namesByType, in index);
            }

            ValidateSourceDescriptorNotMultiRegistered(descriptor, in index);
        }

        foreach (var (sourceDomain, link) in crossDomainLinks)
        {
            ValidateCrossDomainLinkNotMultiRegistered(sourceDomain, link, namesByType, in index);
        }
    }

    private static void ValidateIntraDomainLinkNotMultiRegistered(
        ObjectTypeDescriptor descriptor,
        LinkDescriptor link,
        IReadOnlyDictionary<Type, IReadOnlyList<string>> namesByType,
        in MultiRegistrationIndex index)
    {
        if (!index.DescriptorByDomainAndName.ContainsKey((descriptor.DomainName, link.TargetTypeName))
            && index.MultiRegisteredClrByName.TryGetValue(link.TargetTypeName, out var multiClrType))
        {
            var quotedNames = FormatQuotedStrings(namesByType[multiClrType]);
            throw new OntologyCompositionException(
                $"AONT041: CLR type '{multiClrType.FullName}' has multiple registrations " +
                $"({quotedNames}) but is also referenced as a link target " +
                $"in '{descriptor.Name}.{link.Name}'. Multi-registered types cannot participate in structural " +
                $"links. See #32 for a future relaxation path.");
        }

        if (index.DescriptorByDomainAndName.TryGetValue((descriptor.DomainName, link.TargetTypeName), out var targetDescriptor)
            && index.IsMultiRegistered(targetDescriptor.DomainName, targetDescriptor.Name))
        {
            var quotedRegs = FormatQuotedRegistrations(index.RegistrationsFor(targetDescriptor.DomainName, targetDescriptor.Name));
            var identityLabel = targetDescriptor.ClrType?.FullName
                ?? $"SymbolKey '{targetDescriptor.SymbolKey}'";
            throw new OntologyCompositionException(
                $"AONT041: descriptor identity '{identityLabel}' has multiple registrations " +
                $"({quotedRegs}) but is also " +
                $"referenced as a link target in '{descriptor.Name}.{link.Name}'. " +
                $"Multi-registered types cannot participate in structural links. " +
                $"See #32 for a future relaxation path.");
        }

        if (index.DescriptorByDomainAndClrSimpleName.TryGetValue((descriptor.DomainName, link.TargetTypeName), out var explicitNameTarget)
            && explicitNameTarget.ClrType is not null
            && explicitNameTarget.Name != explicitNameTarget.ClrType.Name)
        {
            throw new OntologyCompositionException(
                $"AONT041: Link '{descriptor.Name}.{link.Name}' targets CLR type " +
                $"'{explicitNameTarget.ClrType.FullName}' which is registered with explicit " +
                $"descriptor name '{explicitNameTarget.Name}' (default would be '{explicitNameTarget.ClrType.Name}'). " +
                $"A link target registered under a non-default name causes read/write table-name " +
                $"divergence. Either remove the explicit name or use the default registration. " +
                $"See #33 Finding 1.");
        }
    }

    private static void ValidateSourceDescriptorNotMultiRegistered(
        ObjectTypeDescriptor descriptor,
        in MultiRegistrationIndex index)
    {
        if (descriptor.Links.Count == 0 || !index.IsMultiRegistered(descriptor.DomainName, descriptor.Name))
        {
            return;
        }

        var quotedRegs = FormatQuotedRegistrations(index.RegistrationsFor(descriptor.DomainName, descriptor.Name));
        var quotedLinks = FormatQuotedLinkNames(descriptor.Links);
        var identityLabel = descriptor.ClrType?.FullName
            ?? $"SymbolKey '{descriptor.SymbolKey}'";
        throw new OntologyCompositionException(
            $"AONT041: descriptor identity '{identityLabel}' has multiple registrations " +
            $"({quotedRegs}) but also " +
            $"declares outgoing links ({quotedLinks}). " +
            $"Multi-registered types cannot participate in structural links. " +
            $"See #32 for a future relaxation path.");
    }

    private static void ValidateCrossDomainLinkNotMultiRegistered(
        string sourceDomain,
        CrossDomainLinkDescriptor link,
        IReadOnlyDictionary<Type, IReadOnlyList<string>> namesByType,
        in MultiRegistrationIndex index)
    {
        if (namesByType.TryGetValue(link.SourceType, out var srcNames) && srcNames.Count > 1)
        {
            var quotedSrcNames = FormatQuotedStrings(srcNames);
            throw new OntologyCompositionException(
                $"AONT041: CLR type '{link.SourceType.FullName}' has multiple registrations " +
                $"({quotedSrcNames}) but is declared as the source " +
                $"of cross-domain link '{link.Name}' in domain '{sourceDomain}'. Multi-registered " +
                $"types cannot participate in structural links. See #32 for a future relaxation path.");
        }

        if (!index.DescriptorByDomainAndName.TryGetValue((link.TargetDomain, link.TargetTypeName), out var targetDescriptor)
            || !index.IsMultiRegistered(targetDescriptor.DomainName, targetDescriptor.Name))
        {
            return;
        }

        var quotedTgtRegs = FormatQuotedRegistrations(index.RegistrationsFor(targetDescriptor.DomainName, targetDescriptor.Name));
        var identityLabel = targetDescriptor.ClrType?.FullName
            ?? $"SymbolKey '{targetDescriptor.SymbolKey}'";
        throw new OntologyCompositionException(
            $"AONT041: descriptor identity '{identityLabel}' has multiple registrations " +
            $"({quotedTgtRegs}) but is the target of cross-domain link " +
            $"'{link.Name}' from domain '{sourceDomain}' to '{link.TargetDomain}.{link.TargetTypeName}'. " +
            $"Multi-registered types cannot participate in structural links. See #32 for a future relaxation path.");
    }

    private static string FormatQuotedStrings(IReadOnlyList<string> values)
    {
        var formatted = new string[values.Count];
        for (var i = 0; i < values.Count; i++)
        {
            formatted[i] = $"'{values[i]}'";
        }

        return string.Join(", ", formatted);
    }

    private static string FormatQuotedRegistrations(IReadOnlyList<(string DomainName, string Name)> registrations)
    {
        var formatted = new string[registrations.Count];
        for (var i = 0; i < registrations.Count; i++)
        {
            var reg = registrations[i];
            formatted[i] = $"'{reg.DomainName}.{reg.Name}'";
        }

        return string.Join(", ", formatted);
    }

    private static string FormatQuotedLinkNames(IReadOnlyList<LinkDescriptor> links)
    {
        var formatted = new string[links.Count];
        for (var i = 0; i < links.Count; i++)
        {
            formatted[i] = $"'{links[i].Name}'";
        }

        return string.Join(", ", formatted);
    }

    private readonly struct MultiRegistrationIndex
    {
        private readonly Dictionary<(string DomainName, string Name), object> identityByDescriptor;
        private readonly Dictionary<object, List<(string DomainName, string Name)>> registrationsByIdentity;

        private MultiRegistrationIndex(
            Dictionary<(string DomainName, string Name), object> identityByDescriptor,
            Dictionary<object, List<(string DomainName, string Name)>> registrationsByIdentity,
            Dictionary<(string DomainName, string Name), ObjectTypeDescriptor> descriptorByDomainAndName,
            Dictionary<string, Type> multiRegisteredClrByName,
            Dictionary<(string DomainName, string ClrSimpleName), ObjectTypeDescriptor> descriptorByDomainAndClrSimpleName)
        {
            this.identityByDescriptor = identityByDescriptor;
            this.registrationsByIdentity = registrationsByIdentity;
            this.DescriptorByDomainAndName = descriptorByDomainAndName;
            this.MultiRegisteredClrByName = multiRegisteredClrByName;
            this.DescriptorByDomainAndClrSimpleName = descriptorByDomainAndClrSimpleName;
        }

        public Dictionary<(string DomainName, string Name), ObjectTypeDescriptor> DescriptorByDomainAndName { get; }

        public Dictionary<string, Type> MultiRegisteredClrByName { get; }

        public Dictionary<(string DomainName, string ClrSimpleName), ObjectTypeDescriptor> DescriptorByDomainAndClrSimpleName { get; }

        public static MultiRegistrationIndex Build(
            IReadOnlyList<ObjectTypeDescriptor> allObjectTypes,
            IReadOnlyDictionary<Type, IReadOnlyList<string>> namesByType)
        {
            var identityByDescriptor = new Dictionary<(string DomainName, string Name), object>();
            var registrationsByIdentity = new Dictionary<object, List<(string DomainName, string Name)>>();
            var descriptorByDomainAndName = new Dictionary<(string DomainName, string Name), ObjectTypeDescriptor>();
            var descriptorByDomainAndClrSimpleName = new Dictionary<(string DomainName, string ClrSimpleName), ObjectTypeDescriptor>();

            for (var i = 0; i < allObjectTypes.Count; i++)
            {
                var ot = allObjectTypes[i];
                descriptorByDomainAndName.TryAdd((ot.DomainName, ot.Name), ot);
                if (ot.ClrType is { } clrType)
                {
                    descriptorByDomainAndClrSimpleName.TryAdd((ot.DomainName, clrType.Name), ot);
                }

                RecordDescriptorIdentity(ot, identityByDescriptor, registrationsByIdentity);
            }

            var multiRegisteredClrByName = new Dictionary<string, Type>(StringComparer.Ordinal);
            foreach (var (clrType, names) in namesByType)
            {
                if (names.Count > 1)
                {
                    multiRegisteredClrByName.TryAdd(clrType.Name, clrType);
                }
            }

            return new MultiRegistrationIndex(
                identityByDescriptor,
                registrationsByIdentity,
                descriptorByDomainAndName,
                multiRegisteredClrByName,
                descriptorByDomainAndClrSimpleName);
        }

        public bool IsMultiRegistered(string domain, string name) =>
            this.identityByDescriptor.TryGetValue((domain, name), out var identity)
            && this.registrationsByIdentity.TryGetValue(identity, out var regs)
            && regs.Count > 1;

        public IReadOnlyList<(string DomainName, string Name)> RegistrationsFor(string domain, string name) =>
            this.identityByDescriptor.TryGetValue((domain, name), out var identity)
            && this.registrationsByIdentity.TryGetValue(identity, out var regs)
                ? regs
                : Array.Empty<(string, string)>();

        private static void RecordDescriptorIdentity(
            ObjectTypeDescriptor ot,
            Dictionary<(string DomainName, string Name), object> identityByDescriptor,
            Dictionary<object, List<(string DomainName, string Name)>> registrationsByIdentity)
        {
            object? identity = ot.ClrType is not null ? ot.ClrType : ot.SymbolKey;
            if (identity is null)
            {
                return;
            }

            identityByDescriptor[(ot.DomainName, ot.Name)] = identity;
            if (!registrationsByIdentity.TryGetValue(identity, out var list))
            {
                list = new List<(string DomainName, string Name)>();
                registrationsByIdentity[identity] = list;
            }

            list.Add((ot.DomainName, ot.Name));
        }
    }

    // DR-1 polyglot: ingested-only descriptors (null ClrType) don't participate
    // in CLR-keyed reference-property inference; they reach reference kinds via
    // PropertyDescriptor.ReferenceSymbolKey instead (DR-1, Task 4+).
    private static void InferPropertyKinds(List<ObjectTypeDescriptor> allObjectTypes)
    {
        var registeredClrTypes = CollectRegisteredClrTypes(allObjectTypes);

        for (var i = 0; i < allObjectTypes.Count; i++)
        {
            if (TryInferObjectTypePropertyKinds(allObjectTypes[i], registeredClrTypes, out var updated))
            {
                allObjectTypes[i] = updated;
            }
        }
    }

    private static HashSet<Type> CollectRegisteredClrTypes(List<ObjectTypeDescriptor> allObjectTypes)
    {
        var set = new HashSet<Type>();
        for (var i = 0; i < allObjectTypes.Count; i++)
        {
            if (allObjectTypes[i].ClrType is { } clrType)
            {
                set.Add(clrType);
            }
        }

        return set;
    }

    private static bool TryInferObjectTypePropertyKinds(
        ObjectTypeDescriptor objectType,
        HashSet<Type> registeredClrTypes,
        out ObjectTypeDescriptor updated)
    {
        var updatedProperties = new List<PropertyDescriptor>(objectType.Properties.Count);
        var hasChanges = false;

        foreach (var prop in objectType.Properties)
        {
            var inferredKind = InferSinglePropertyKind(prop, registeredClrTypes);
            if (inferredKind != prop.Kind)
            {
                hasChanges = true;
                updatedProperties.Add(prop with { Kind = inferredKind });
            }
            else
            {
                updatedProperties.Add(prop);
            }
        }

        updated = hasChanges
            ? objectType with { Properties = updatedProperties.AsReadOnly() }
            : objectType;
        return hasChanges;
    }

    private static PropertyKind InferSinglePropertyKind(PropertyDescriptor prop, HashSet<Type> registeredClrTypes)
    {
        if (prop.Kind == PropertyKind.Vector)
        {
            return PropertyKind.Vector;
        }

        if (prop.IsComputed)
        {
            return PropertyKind.Computed;
        }

        return IsReferenceType(prop.PropertyType, registeredClrTypes)
            ? PropertyKind.Reference
            : PropertyKind.Scalar;
    }

    // Check the direct type
    //
    // Check for Nullable<T>
    private static bool IsReferenceType(Type propertyType, HashSet<Type> registeredClrTypes)
    {
        if (registeredClrTypes.Contains(propertyType))
        {
            return true;
        }

        var underlying = Nullable.GetUnderlyingType(propertyType);
        if (underlying is not null && registeredClrTypes.Contains(underlying))
        {
            return true;
        }

        return false;
    }

    // Workflow metadata uses unqualified type names; under the AONT040 invariant the
    // same simple name can legitimately appear in two domains. Build a multi-valued
    // index so we can detect ambiguity rather than silently first-wins-binding to
    // one descriptor and producing a wrong workflow chain.
    //
    // Domain-keyed index for metadata that carries a DomainName via InDomain().
    // Keyed by (DomainName, ClrType.Name) so that Consumes<T>()/Produces<T>() — which
    // store typeof(T).Name — resolve to the right descriptor in the specified domain
    // even when the descriptor was registered with an explicit (non-CLR) name.
    // See #33 Finding 4. DR-1 polyglot: ingested-only types skipped here.
    private static List<WorkflowChain> BuildWorkflowChains(
        List<ObjectTypeDescriptor> allObjectTypes,
        List<WorkflowMetadataBuilder> workflowMetadata,
        List<string> warnings)
    {
        var chains = new List<WorkflowChain>();

        var objectTypesByName = allObjectTypes
            .GroupBy(ot => ot.Name)
            .ToDictionary(g => g.Key, g => g.ToList());

        var objectTypesByDomainAndClrName = allObjectTypes
            .Where(ot => ot.ClrType is not null)
            .GroupBy(ot => (ot.DomainName, ot.ClrType!.Name))
            .ToDictionary(g => g.Key, g => g.First());

        foreach (var metadata in workflowMetadata)
        {
            if (metadata.ConsumedTypeName is null || metadata.ProducedTypeName is null)
            {
                warnings.Add(
                    $"Workflow '{metadata.WorkflowName}' is missing consumed or produced type metadata; skipping.");
                continue;
            }

            ObjectTypeDescriptor consumedType;
            ObjectTypeDescriptor producedType;

            if (metadata.DomainName is not null)
            {
                if (!TryResolveDomainKeyed(
                        objectTypesByDomainAndClrName, metadata.DomainName, metadata.ConsumedTypeName,
                        metadata.WorkflowName, "consumed", warnings, out consumedType))
                {
                    continue;
                }

                if (!TryResolveDomainKeyed(
                        objectTypesByDomainAndClrName, metadata.DomainName, metadata.ProducedTypeName,
                        metadata.WorkflowName, "produced", warnings, out producedType))
                {
                    continue;
                }
            }
            else
            {
                if (!TryResolveUnambiguous(
                        objectTypesByName, metadata.ConsumedTypeName, metadata.WorkflowName, "consumed", warnings, out consumedType))
                {
                    continue;
                }

                if (!TryResolveUnambiguous(
                        objectTypesByName, metadata.ProducedTypeName, metadata.WorkflowName, "produced", warnings, out producedType))
                {
                    continue;
                }
            }

            chains.Add(new WorkflowChain(metadata.WorkflowName, consumedType, producedType));
        }

        return chains;
    }

    private static bool TryResolveDomainKeyed(
        Dictionary<(string DomainName, string ClrName), ObjectTypeDescriptor> objectTypesByDomainAndClrName,
        string domainName,
        string typeName,
        string workflowName,
        string role,
        List<string> warnings,
        out ObjectTypeDescriptor resolved)
    {
        resolved = null!;

        if (!objectTypesByDomainAndClrName.TryGetValue((domainName, typeName), out resolved!))
        {
            warnings.Add(
                $"Workflow '{workflowName}' references unknown {role} type '{typeName}' in domain '{domainName}'; skipping.");
            return false;
        }

        return true;
    }

    /// <summary>
    /// DR-3 + DR-10 (Tasks 13, 17): drains each registered
    /// <see cref="IOntologySource"/>'s <c>LoadAsync</c> and applies each
    /// emitted delta to the per-domain <see cref="OntologyBuilder"/>.
    /// Source-raised exceptions are wrapped in
    /// <see cref="OntologyCompositionException"/> with the offending
    /// <see cref="IOntologySource.SourceId"/> in the message so logs and
    /// incident reports attribute the failure to the right ingester.
    /// </summary>
    private async Task DrainSourcesAsync(
        Dictionary<string, OntologyBuilder> buildersByDomain,
        CancellationToken cancellationToken)
    {
        foreach (var source in _sources)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await DrainSourceCoreAsync(source, buildersByDomain, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (OntologyCompositionException)
            {
                throw;
            }
            catch (Exception ex)
            {
                throw new OntologyCompositionException(
                    $"IOntologySource '{source.SourceId}' raised during LoadAsync: {ex.Message}",
                    ex);
            }
        }
    }

    private static async Task DrainSourceCoreAsync(
        IOntologySource source,
        Dictionary<string, OntologyBuilder> buildersByDomain,
        CancellationToken cancellationToken)
    {
        await foreach (var delta in source.LoadAsync(cancellationToken).WithCancellation(cancellationToken))
        {
            var domainName = ResolveDeltaDomain(delta);
            if (domainName is null)
            {
                continue;
            }

            if (!buildersByDomain.TryGetValue(domainName, out var ontologyBuilder))
            {
                ontologyBuilder = new OntologyBuilder(domainName);
                buildersByDomain[domainName] = ontologyBuilder;
            }

            ontologyBuilder.ApplyDelta(delta);
        }
    }

    private static string? ResolveDeltaDomain(OntologyDelta delta) => delta switch
    {
        OntologyDelta.AddObjectType a => a.Descriptor.DomainName,
        OntologyDelta.UpdateObjectType u => u.Descriptor.DomainName,
        OntologyDelta.RemoveObjectType r => r.DomainName,
        OntologyDelta.AddProperty ap => ap.DomainName,
        OntologyDelta.RenameProperty rp => rp.DomainName,
        OntologyDelta.RemoveProperty rp => rp.DomainName,
        OntologyDelta.AddLink al => al.DomainName,
        OntologyDelta.RemoveLink rl => rl.DomainName,
        _ => null,
    };

    private static bool TryResolveUnambiguous(
        Dictionary<string, List<ObjectTypeDescriptor>> objectTypesByName,
        string typeName,
        string workflowName,
        string role,
        List<string> warnings,
        out ObjectTypeDescriptor resolved)
    {
        resolved = null!;

        if (!objectTypesByName.TryGetValue(typeName, out var matches) || matches.Count == 0)
        {
            warnings.Add(
                $"Workflow '{workflowName}' references unknown {role} type '{typeName}'; skipping.");
            return false;
        }

        if (matches.Count > 1)
        {
            var domains = string.Join(", ", matches.Select(m => $"'{m.DomainName}'"));
            warnings.Add(
                $"Workflow '{workflowName}' references {role} type '{typeName}' which is ambiguous across domains ({domains}); skipping.");
            return false;
        }

        resolved = matches[0];
        return true;
    }
}
