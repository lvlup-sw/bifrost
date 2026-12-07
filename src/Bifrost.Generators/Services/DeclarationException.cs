// =============================================================================
// <copyright file="DeclarationException.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Generators.ServiceModel.Compilation;

namespace Strategos.Generators.Services;

internal sealed class DeclarationException(CompilerDiagnostic diagnostic, Location? location = null) : Exception(diagnostic.Message)
{
    internal Location? Location { get; } = location;

    internal CompilerDiagnostic Diagnostic { get; } = diagnostic;
}
