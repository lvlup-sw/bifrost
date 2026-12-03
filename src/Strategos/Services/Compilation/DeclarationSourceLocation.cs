// =============================================================================
// <copyright file="DeclarationSourceLocation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Services.Compilation;

/// <summary>A safe declaration location for diagnostics. C# paths use a basename, and JSON locations use RFC 6901 pointers.</summary>
public sealed record DeclarationSourceLocation(string? FileName, int? Line, int? Column, string? JsonPointer);
