// =============================================================================
// <copyright file="ConventionAnalyzer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Rules;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers;

/// <summary>
/// The internal BFI analyzer (DR-18, DR-20). Reads <c>scopes.json</c> and
/// <c>exceptions.json</c> from the additional files once per compilation, constructs one shared
/// <see cref="BfiSymbolCache"/> per compilation, reports <c>BFI000</c> on configuration errors,
/// severity downgrades, or forbidden source suppressions, and registers all rules activated for
/// the project.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class ConventionAnalyzer : DiagnosticAnalyzer
{
    /// <inheritdoc/>
    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics => BfiCatalog.Supported;

    /// <inheritdoc/>
    public override void Initialize(AnalysisContext context)
    {
        if (context is null)
        {
            throw new ArgumentNullException(nameof(context));
        }

        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.Analyze | GeneratedCodeAnalysisFlags.ReportDiagnostics);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(Start);
    }

    // Package references alone miss the driver when a project receives it through a transitive dependency.
    private static bool ReferencesNpgsql(AnalyzerOptions options, Compilation compilation) =>
        options.AnalyzerConfigOptionsProvider.GlobalOptions.TryGetValue("build_property.BifrostConventionRing", out var ring)
        && ring is "Product" or "Test" or "Tool"
        && compilation.ReferencedAssemblyNames.Any(static reference => reference.Name == "Npgsql");

    private static void Start(CompilationStartAnalysisContext start)
    {
        var configuration = ConventionConfiguration.Load(start.Options, start.CancellationToken);
        var problems = new List<(string File, string Problem)>(configuration.Problems);
        foreach (var setting in SeverityGuard.Find(start.Compilation, start.Options, start.CancellationToken))
        {
            problems.Add((ExceptionFile.RelativePath, setting + "; a build setting may not turn a rule off"));
        }

        var suppressions = new ConcurrentQueue<string>();
        var active = false;
        var blockVsthrd = false;
        if (!configuration.Problems.Any())
        {
            var project = start.Compilation.AssemblyName;
            var reporter = new RuleReporter(configuration);
            var symbols = new BfiSymbolCache(start.Compilation);
            var ruleProblems = new List<string>();

            if (configuration.ActiveFor(BfiCatalog.Bfi001, project) is { } raw)
            {
                active = true;
                RawPersistenceRule.Register(start, raw, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi002, project) is { } enlisted)
            {
                active = true;
                EnlistedCommitRule.Register(start, enlisted, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi003, project) is { } staged)
            {
                active = true;
                StagedPublicationRule.Register(start, staged, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi004, project) is { } identity)
            {
                active = true;
                IdentityBoundaryRule.Register(start, identity, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi005, project) is { } time)
            {
                active = true;
                AmbientTimeRule.Register(start, time, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi006, project) is { } bounded)
            {
                active = true;
                BoundedWriterRule.Register(start, bounded, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi007, project) is { } position)
            {
                active = true;
                DurablePositionRule.Register(start, position, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi008, project) is { } detached)
            {
                active = true;
                blockVsthrd = true;
                DetachedLaunchAndDrainRule.Register(start, detached, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi009, project) is { } outcome)
            {
                active = true;
                ClosedOutcomeRule.Register(start, outcome, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi010, project) is { } capability)
            {
                active = true;
                ProviderCapabilityRule.Register(start, capability, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi011, project) is { } reservation)
            {
                active = true;
                ReservationAndConnectionScopeRule.Register(start, reservation, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi012, project) is { } http)
            {
                active = true;
                RawHttpBoundaryRule.Register(start, http, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi013, project) is { } determinism)
            {
                active = true;
                blockVsthrd = true;
                TestDeterminismRule.Register(start, determinism, symbols, reporter, configuration.RepositoryRoot, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi014, project) is { } nullForgiving)
            {
                active = true;
                JustifiedNullForgivingRule.Register(start, nullForgiving, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi015, project) is { } shape)
            {
                active = true;
                OutcomeAndTransitionShapeRule.Register(start, shape, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi016, project) is { } replay)
            {
                active = true;
                ContentCheckedReplayRule.Register(start, replay, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi017, project) is { } endpoints)
            {
                active = true;
                RawEndpointMappingRule.Register(start, endpoints, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi018, project) is { } concurrency)
            {
                active = true;
                ConcurrentMutationAndOrderingRule.Register(start, concurrency, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi019, project) is { } zeroArrow)
            {
                active = true;
                ZeroArrowControlFlowRule.Register(start, zeroArrow, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi020, project) is { } postgres)
            {
                active = true;
                CanonicalPostgresPlumbingRule.Register(start, postgres, symbols, reporter, ruleProblems);
            }
            else if (ReferencesNpgsql(start.Options, start.Compilation))
            {
                ruleProblems.Add("project '" + project + "' references Npgsql but is missing from rule '" + BfiCatalog.Bfi020 + "'");
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi021, project) is { } buffers)
            {
                active = true;
                BoundedBufferAndArrayPoolRule.Register(start, buffers, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi022, project) is { } json)
            {
                active = true;
                CanonicalJsonBufferRule.Register(start, json, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi023, project) is { } deadline)
            {
                active = true;
                CancellationAndDeadlineScopeRule.Register(start, deadline, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi024, project) is { } walks)
            {
                active = true;
                BitsetAndGraphWalkRule.Register(start, walks, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi025, project) is { } roslyn)
            {
                active = true;
                RoslynHelperHygieneRule.Register(start, roslyn, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi026, project) is { } lifecycle)
            {
                active = true;
                UniversalLifecycleAndRetryCeremonyRule.Register(start, lifecycle, symbols, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi027, project) is { } workflowGateway)
            {
                active = true;
                WorkflowCodeGatewayRule.Register(start, workflowGateway, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi028, project) is { } hotPersistence)
            {
                active = true;
                UnbatchedHotPathPersistenceRule.Register(start, hotPersistence, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi029, project) is { } lookupSubstrate)
            {
                active = true;
                LookupAndIdentifierSubstrateRule.Register(start, lookupSubstrate, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi030, project) is { } hotAsync)
            {
                active = true;
                HotPathAsyncAndTelemetryRule.Register(start, hotAsync, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi031, project) is { } digestIdentity)
            {
                active = true;
                DigestMatchAndValidatedIdentityRule.Register(start, digestIdentity, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi032, project) is { } cleanBreak)
            {
                active = true;
                CleanBreakRule.Register(start, cleanBreak, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi033, project) is { } liveWiring)
            {
                active = true;
                LiveProductionWiringRule.Register(start, liveWiring, configuration, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi034, project) is { } optimalDefaults)
            {
                active = true;
                OptimalDefaultsRule.Register(start, optimalDefaults, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi035, project) is { } verificationCost)
            {
                active = true;
                VerificationCostRule.Register(start, verificationCost, reporter, configuration.RepositoryRoot, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi036, project) is { } hybridConservation)
            {
                active = true;
                HybridCacheConservationRule.Register(start, hybridConservation, symbols, reporter, ruleProblems);
            }

            foreach (var problem in ruleProblems)
            {
                problems.Add((ScopeFile.RelativePath, problem));
            }

            if (active)
            {
                SuppressionGuard.Register(start, suppressions, blockVsthrd);
            }
        }

        if (problems.Count == 0 && !active)
        {
            return;
        }

        start.RegisterCompilationEndAction(end =>
        {
            var reported = new List<(string File, string Problem)>(problems);
            foreach (var suppression in suppressions.OrderBy(text => text, StringComparer.Ordinal))
            {
                reported.Add((ExceptionFile.RelativePath, suppression + "; a source suppression may not turn a rule off"));
            }

            foreach (var (file, problem) in reported)
            {
                end.ReportDiagnostic(Diagnostic.Create(
                    BfiCatalog.Configuration.Descriptor,
                    Location.None,
                    file,
                    problem,
                    BfiCatalog.Configuration.EntryPoint));
            }
        });
    }
}
