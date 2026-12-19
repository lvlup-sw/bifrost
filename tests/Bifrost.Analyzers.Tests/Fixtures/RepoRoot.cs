// =============================================================================
// <copyright file="RepoRoot.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Analyzers.Tests.Fixtures;

/// <summary>Finds the repository root (the directory holding <c>bifrost.slnx</c>) from the test assembly.</summary>
internal static class RepoRoot
{
    /// <summary>Gets the absolute repository root.</summary>
    public static string Path { get; } = Find();

    /// <summary>Returns the absolute path of a repo-relative file that must exist.</summary>
    /// <param name="relativePath">The repo-relative, forward-slash path.</param>
    /// <returns>The absolute path.</returns>
    public static string File(string relativePath)
    {
        var absolute = System.IO.Path.Combine(Path, relativePath.Replace('/', System.IO.Path.DirectorySeparatorChar));
        if (!System.IO.File.Exists(absolute))
        {
            throw new FileNotFoundException($"'{relativePath}' does not exist under {Path}.", absolute);
        }

        return absolute;
    }

    private static string Find()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (System.IO.File.Exists(System.IO.Path.Combine(directory.FullName, "bifrost.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new DirectoryNotFoundException("bifrost.slnx was not found above " + AppContext.BaseDirectory);
    }
}
