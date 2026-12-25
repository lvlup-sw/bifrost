// -----------------------------------------------------------------------
// <copyright file="TestRepository.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

namespace Bifrost.Services.Tests;

/// <summary>Locates sources at run time, including in builds that map compiler paths to /_/.</summary>
internal static class TestRepository
{
    /// <summary>Gets the checkout containing the test assembly.</summary>
    public static string Root { get; } = FindRoot();

    private static string FindRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
            {
                return directory.FullName;
            }
        }

        throw new DirectoryNotFoundException("bifrost.slnx was not found above " + AppContext.BaseDirectory);
    }
}
