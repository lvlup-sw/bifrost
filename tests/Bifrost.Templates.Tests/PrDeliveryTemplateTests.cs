using System.Text.RegularExpressions;

namespace Bifrost.Templates.Tests;

/// <summary>The template holds a complete solution, its package lists the template, and the content stays generic.</summary>
public sealed partial class PrDeliveryTemplateTests
{
    private static readonly string[] Projects =
    [
        "PrDelivery.AppHost/PrDelivery.AppHost.csproj",
        "PrDelivery.Catalog/PrDelivery.Catalog.csproj",
        "PrDelivery.Coordinator/PrDelivery.Coordinator.csproj",
        "PrDelivery.Runner/PrDelivery.Runner.csproj",
        "PrDelivery.Worker/PrDelivery.Worker.csproj",
        "PrDelivery.Tests/PrDelivery.Tests.csproj",
    ];

    [Test]
    public async Task Solution_ListsEveryProject_AndEveryProjectExists()
    {
        var solution = await File.ReadAllTextAsync(TemplatePaths.Content("PrDelivery.slnx"));

        foreach (var project in Projects)
        {
            await Assert.That(solution).Contains($"Path=\"{project}\"");
            await Assert.That(File.Exists(TemplatePaths.Content(project))).IsTrue().Because(project);
        }

        foreach (var file in new[] { "README.md", "Directory.Build.props", "Directory.Packages.props", "PrDelivery.Worker/Dockerfile" })
        {
            await Assert.That(File.Exists(TemplatePaths.Content(file))).IsTrue().Because(file);
        }
    }

    [Test]
    public async Task PackageVersions_UseOneBifrostVersion_ThatTheParameterReplaces()
    {
        var packages = await File.ReadAllTextAsync(TemplatePaths.Content("Directory.Packages.props"));
        var versions = BifrostVersion().Matches(packages).Select(match => match.Groups[1].Value).Distinct().ToList();

        await Assert.That(versions.Count).IsEqualTo(1);
        var template = await File.ReadAllTextAsync(TemplatePaths.Content(".template.config/template.json"));
        await Assert.That(template).Contains($"\"replaces\": \"{versions[0]}\"");
    }

    [Test]
    public async Task Content_NamesNoOrganizationServiceOrCredential()
    {
        var hits = Directory.EnumerateFiles(TemplatePaths.Template, "*", SearchOption.AllDirectories)
            .Where(path => !path.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal) &&
                !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            .SelectMany(path => File.ReadLines(path).Select(line => (path, line)))
            .Where(entry => Forbidden().IsMatch(entry.line))
            .Select(entry => $"{Path.GetRelativePath(TemplatePaths.Template, entry.path)}: {entry.line.Trim()}")
            .ToList();

        await Assert.That(hits).IsEmpty();
    }

    [Test]
    public async Task TemplatesPackage_ListsBothTemplates()
    {
        var readme = await File.ReadAllTextAsync(Path.Combine(TemplatePaths.Root, "templates", "Bifrost.Templates", "README.md"));

        await Assert.That(readme).Contains("`bifrost-aspire`");
        await Assert.That(readme).Contains("`bifrost-pr-delivery`");
    }

    [GeneratedRegex("Include=\"LevelUp\\.Bifrost[^\"]*\" Version=\"([^\"]+)\"")]
    private static partial Regex BifrostVersion();

    [GeneratedRegex("lvlup|hierophant|basileus|buildkite|coderabbit|ghp_|github_pat_|BEGIN [A-Z ]*PRIVATE KEY|LevelUp\\.(ServiceDefaults|Hosting)",
        RegexOptions.IgnoreCase)]
    private static partial Regex Forbidden();
}
