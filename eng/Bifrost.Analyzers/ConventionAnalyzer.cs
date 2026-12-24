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
/// The internal BFI analyzer (DR-18). It reads <c>scopes.json</c> and
/// <c>exceptions.json</c> from the additional files once per compilation, reports
/// <c>BFI000</c> when either is missing or invalid or when a build setting lowers the
/// severity of a BFI id, and otherwise registers only the
/// rules that the scope file activates for this project, with the guard that turns a
/// source suppression of a BFI id into <c>BFI000</c>. With no project in scope it
/// registers nothing after the configuration read.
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
        if (!configuration.Problems.Any())
        {
            var project = start.Compilation.AssemblyName;
            var reporter = new RuleReporter(configuration);
            var ruleProblems = new List<string>();
            if (configuration.ActiveFor(BfiCatalog.Bfi001, project) is { } raw)
            {
                active = true;
                RawPersistenceRule.Register(start, raw, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi004, project) is { } identity)
            {
                active = true;
                IdentityBoundaryRule.Register(start, identity, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi005, project) is { } time)
            {
                active = true;
                AmbientTimeRule.Register(start, time, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi007, project) is { } position)
            {
                active = true;
                DurablePositionRule.Register(start, position, reporter, ruleProblems);
            }

            if (configuration.ActiveFor(BfiCatalog.Bfi009, project) is { } outcome)
            {
                active = true;
                ClosedOutcomeRule.Register(start, outcome, reporter, ruleProblems);
            }

            foreach (var problem in ruleProblems)
            {
                problems.Add((ScopeFile.RelativePath, problem));
            }

            if (active)
            {
                SuppressionGuard.Register(start, suppressions);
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
