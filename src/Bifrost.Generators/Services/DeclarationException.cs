// =============================================================================
// <copyright file="DeclarationException.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Generators.ServiceModel.Compilation;

namespace Bifrost.Generators.Services;

internal sealed class DeclarationException(CompilerDiagnostic diagnostic, Location? location = null) : Exception(diagnostic.Message)
{
    internal Location? Location { get; } = location;

    internal Location? RelatedLocation { get; set; }

    internal CompilerDiagnostic Diagnostic { get; } = diagnostic;
}
