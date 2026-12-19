// =============================================================================
// <copyright file="RuleReporter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Reports a rule's diagnostic unless a recorded exception in
/// <c>eng/conventions/exceptions.json</c> covers the file. The exception list is the only
/// way to turn a rule off inside a project that the scope file activates.
/// </summary>
internal sealed class RuleReporter
{
    private readonly ConventionConfiguration configuration;

    /// <summary>Initializes a new instance of the <see cref="RuleReporter"/> class.</summary>
    /// <param name="configuration">The configuration of the compilation.</param>
    public RuleReporter(ConventionConfiguration configuration)
    {
        this.configuration = configuration;
    }

    /// <summary>Reports a diagnostic of a rule.</summary>
    /// <param name="report">The report callback of the analysis context.</param>
    /// <param name="rule">The catalog entry.</param>
    /// <param name="location">The location of the forbidden use.</param>
    /// <param name="symbol">The forbidden symbol, argument <c>{0}</c>.</param>
    /// <param name="place">The place or owner, argument <c>{1}</c>.</param>
    /// <param name="entryPoint">The correct entry point, argument <c>{2}</c>.</param>
    public void Report(Action<Diagnostic> report, BfiRule rule, Location location, string symbol, string place, string entryPoint)
    {
        if (this.configuration.IsExempt(rule.Id, location))
        {
            return;
        }

        report(Diagnostic.Create(rule.Descriptor, location, symbol, place, entryPoint));
    }
}
