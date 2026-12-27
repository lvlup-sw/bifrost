// =============================================================================
// <copyright file="ProductVersion.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// A semantic version with the precedence rules the tests need, and the reader for the
/// current product version. The repository takes its version from MinVer, which reads
/// the highest <c>v</c>-prefixed tag reachable from HEAD, so the reader does the same:
/// the current version is at least that tag, and a build after the tag is a later
/// pre-release of the next patch. Comparing against the tag is therefore a lower bound
/// that never reports a release as not yet reached.
/// </summary>
/// <param name="Major">The major number.</param>
/// <param name="Minor">The minor number.</param>
/// <param name="Patch">The patch number.</param>
/// <param name="PreRelease">The pre-release label, or empty for a release.</param>
internal sealed record ProductVersion(int Major, int Minor, int Patch, string PreRelease) : IComparable<ProductVersion>
{
    private static readonly Regex Pattern = new(
        @"^v?(?<major>\d+)\.(?<minor>\d+)\.(?<patch>\d+)(?:-(?<pre>[0-9A-Za-z.-]+))?$",
        RegexOptions.CultureInvariant);

    /// <summary>Parses a version or a <c>v</c>-prefixed tag; returns <see langword="null"/> when the text is not one.</summary>
    /// <param name="text">The version or tag text.</param>
    /// <returns>The version, or <see langword="null"/>.</returns>
    public static ProductVersion? TryParse(string text)
    {
        var match = Pattern.Match(text.Trim());
        if (!match.Success)
        {
            return null;
        }

        return new ProductVersion(
            int.Parse(match.Groups["major"].Value, CultureInfo.InvariantCulture),
            int.Parse(match.Groups["minor"].Value, CultureInfo.InvariantCulture),
            int.Parse(match.Groups["patch"].Value, CultureInfo.InvariantCulture),
            match.Groups["pre"].Success ? match.Groups["pre"].Value : string.Empty);
    }

    /// <summary>Reads the current product version: the highest version tag reachable from HEAD, or 0.0.0 when none exists, as MinVer does.</summary>
    /// <returns>The current version.</returns>
    public static ProductVersion Current()
    {
        var tags = RunGit("tag", "--merged", "HEAD", "--list", "v[0-9]*")
            .Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(TryParse)
            .OfType<ProductVersion>()
            .ToList();

        return tags.Max() ?? new ProductVersion(0, 0, 0, "alpha.0");
    }

    /// <summary>Gets a value indicating whether this version is later than <paramref name="other"/>.</summary>
    /// <param name="other">The version to compare with.</param>
    /// <returns><see langword="true"/> when this version has higher precedence.</returns>
    public bool IsGreaterThan(ProductVersion other) => CompareTo(other) > 0;

    /// <inheritdoc/>
    public int CompareTo(ProductVersion? other)
    {
        if (other is null)
        {
            return 1;
        }

        var core = (Major, Minor, Patch).CompareTo((other.Major, other.Minor, other.Patch));
        if (core != 0)
        {
            return core;
        }

        if (PreRelease.Length == 0 || other.PreRelease.Length == 0)
        {
            return other.PreRelease.Length.CompareTo(PreRelease.Length);
        }

        return ComparePreRelease(PreRelease, other.PreRelease);
    }

    /// <inheritdoc/>
    public override string ToString() =>
        PreRelease.Length == 0 ? $"{Major}.{Minor}.{Patch}" : $"{Major}.{Minor}.{Patch}-{PreRelease}";

    private static int ComparePreRelease(string left, string right)
    {
        var l = left.Split('.');
        var r = right.Split('.');
        for (var i = 0; i < Math.Min(l.Length, r.Length); i++)
        {
            var leftNumeric = int.TryParse(l[i], NumberStyles.None, CultureInfo.InvariantCulture, out var ln);
            var rightNumeric = int.TryParse(r[i], NumberStyles.None, CultureInfo.InvariantCulture, out var rn);
            var order = (leftNumeric, rightNumeric) switch
            {
                (true, true) => ln.CompareTo(rn),
                (true, false) => -1,
                (false, true) => 1,
                _ => string.CompareOrdinal(l[i], r[i]),
            };
            if (order != 0)
            {
                return order;
            }
        }

        return l.Length.CompareTo(r.Length);
    }

    /// <summary>Runs git at the repository root and returns its output, or throws when git fails.</summary>
    /// <param name="arguments">The git arguments.</param>
    /// <returns>The standard output.</returns>
    internal static string RunGit(params string[] arguments) =>
        TryRunGit(arguments) is { ExitCode: 0 } run
            ? run.Output
            : throw new InvalidOperationException($"'git {string.Join(' ', arguments)}' failed: {TryRunGit(arguments).Error.Trim()}");

    /// <summary>Runs git at the repository root and returns its exit code and output.</summary>
    /// <param name="arguments">The git arguments.</param>
    /// <returns>The exit code, the standard output and the standard error.</returns>
    internal static (int ExitCode, string Output, string Error) TryRunGit(params string[] arguments)
    {
        var startInfo = new ProcessStartInfo("git")
        {
            WorkingDirectory = RepoTree.Root,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        foreach (var argument in arguments)
        {
            startInfo.ArgumentList.Add(argument);
        }

        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(startInfo)
            ?? throw new InvalidOperationException("Failed to launch 'git'.");
        var stdout = process.StandardOutput.ReadToEnd();
        var stderr = process.StandardError.ReadToEnd();
        process.WaitForExit();
        return (process.ExitCode, stdout, stderr);
    }
}
