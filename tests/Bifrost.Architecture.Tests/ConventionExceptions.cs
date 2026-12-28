// =============================================================================
// <copyright file="ConventionExceptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Architecture.Tests;

/// <summary>One recorded exception of <c>eng/conventions/exceptions.json</c>.</summary>
/// <param name="Id">The exception id, such as <c>EX-001</c>.</param>
/// <param name="Boundary">A repository path prefix: a project directory or one file.</param>
/// <param name="Invariants">The invariants that the boundary does not yet meet.</param>
/// <param name="Rules">The analyzer rules that stay inactive for the boundary.</param>
/// <param name="Module">The accountable project or type.</param>
/// <param name="Reason">One sentence that says why the boundary is not converted.</param>
/// <param name="CompensatingCheck">The test or check that covers the boundary meanwhile.</param>
/// <param name="Expires">The release version at which the exception must be gone.</param>
internal sealed record ConventionException(
    string Id,
    string Boundary,
    IReadOnlyList<string> Invariants,
    IReadOnlyList<string> Rules,
    string Module,
    string Reason,
    string CompensatingCheck,
    string Expires);

/// <summary>
/// Reads the exception list and checks the Npgsql boundary inventory against it. The
/// check is a pure function of its inputs so a test can hand it a deliberately
/// incomplete list and require the same failure that a real gap would cause.
/// </summary>
internal static class ConventionExceptions
{
    /// <summary>Repo-relative path of the exception list.</summary>
    public const string Path = "eng/conventions/exceptions.json";

    /// <summary>The projects converted behind BFI001 owners in <c>scopes.json</c> (plus <c>src/Bifrost</c>) that therefore need no exception.</summary>
    public static readonly IReadOnlyList<string> WorkflowPath = LoadConvertedProjects();

    private static IReadOnlyList<string> LoadConvertedProjects()
    {
        var projects = new HashSet<string>(StringComparer.Ordinal) { "src/Bifrost" };
        using var document = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/scopes.json")));
        if (document.RootElement.TryGetProperty("rules", out var rules)
            && rules.TryGetProperty("BFI001", out var bfi001)
            && bfi001.TryGetProperty("projects", out var scoped))
        {
            foreach (var item in scoped.EnumerateArray())
            {
                var name = item.GetString();
                if (string.IsNullOrWhiteSpace(name))
                {
                    continue;
                }

                projects.Add("src/" + name);
            }
        }

        return projects.Order(StringComparer.Ordinal).ToList();
    }

    private static readonly Regex NpgsqlReference = new(
        @"<PackageReference\s+Include=""Npgsql",
        RegexOptions.CultureInvariant);

    private static readonly Regex NpgsqlToken = new(@"\bNpgsql", RegexOptions.CultureInvariant);

    private static readonly Regex LinkedCompile = new(@"<Compile\s+Include=""(?<path>[^""]+\.cs)""", RegexOptions.CultureInvariant);

    private static readonly Regex IdPattern = new(@"^EX-\d{3,}$", RegexOptions.CultureInvariant);

    private static readonly Regex InvariantPattern = new(@"^U-\d+$", RegexOptions.CultureInvariant);

    private static readonly Regex RulePattern = new(@"^BFI\d{3}$", RegexOptions.CultureInvariant);

    /// <summary>Loads the exception list from the repository.</summary>
    /// <returns>The exceptions in file order.</returns>
    public static IReadOnlyList<ConventionException> Load() => Parse(File.ReadAllText(RepoTree.RequireFile(Path)));

    /// <summary>Loads the exception list as it was at a commit.</summary>
    /// <param name="revision">A commit, tag or other git revision.</param>
    /// <returns>The exceptions, or <see langword="null"/> when the list did not exist at that commit.</returns>
    public static IReadOnlyList<ConventionException>? LoadAt(string revision) =>
        ProductVersion.TryRunGit("cat-file", "-e", $"{revision}:{Path}").ExitCode == 0
            ? Parse(ProductVersion.RunGit("show", $"{revision}:{Path}"))
            : null;

    /// <summary>
    /// Finds the commit that a change is compared with, the way <c>scripts/ci/lib.sh</c> does: <c>BASE_SHA</c> when it
    /// is set, the first parent of a tested merge commit, and otherwise the merge base with <c>origin/main</c> or
    /// <c>main</c>.
    /// </summary>
    /// <returns>The commit of the base branch.</returns>
    public static string BaseRevision()
    {
        var configured = Environment.GetEnvironmentVariable("BASE_SHA");
        if (!string.IsNullOrWhiteSpace(configured))
        {
            return ProductVersion.RunGit("rev-parse", "--verify", configured.Trim() + "^{commit}").Trim();
        }

        if (ProductVersion.TryRunGit("rev-parse", "--verify", "--quiet", "HEAD^2").ExitCode == 0)
        {
            return ProductVersion.RunGit("rev-parse", "HEAD^1").Trim();
        }

        foreach (var main in new[] { "origin/main", "main" })
        {
            var mergeBase = ProductVersion.TryRunGit("merge-base", "HEAD", main);
            if (mergeBase.ExitCode == 0)
            {
                return mergeBase.Output.Trim();
            }
        }

        throw new InvalidOperationException("No base commit: set BASE_SHA, or fetch main, so the exception list can be compared with its base.");
    }

    /// <summary>Finds the highest release tag reachable from HEAD, the release whose exception list stays fixed.</summary>
    /// <returns>The tag, or <see langword="null"/> when no release tag exists.</returns>
    public static string? LastReleaseTag()
    {
        var releases = ProductVersion.RunGit("tag", "--merged", "HEAD", "--list", "v[0-9]*")
            .Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(tag => (Tag: tag.Trim(), Version: ProductVersion.TryParse(tag)))
            .Where(item => item.Version is { PreRelease.Length: 0 })
            .ToList();

        return releases.Count == 0 ? null : releases.MaxBy(item => item.Version).Tag;
    }

    /// <summary>
    /// Discovers every project under <c>src/</c> whose restored reference closure contains the Npgsql package.
    /// The closure comes from <c>obj/project.assets.json</c>, so a reference through a project or through another
    /// package counts as much as a direct one. A project without restore output fails the discovery, because a
    /// check that cannot see the closure must not pass.
    /// </summary>
    /// <returns>The repo-relative project directories, in order.</returns>
    public static IReadOnlyList<string> DiscoverNpgsqlProjects() =>
        Directory.EnumerateFiles(RepoTree.RequireDirectory("src"), "*.csproj", SearchOption.AllDirectories)
            .Where(file => !file.Split(System.IO.Path.DirectorySeparatorChar).Any(part => part is "bin" or "obj"))
            .Where(ReferencesNpgsql)
            .Select(file => RepoTree.Relative(System.IO.Path.GetDirectoryName(file)!))
            .Order(StringComparer.Ordinal)
            .ToList();

    /// <summary>
    /// Lists the repo-relative source files of a project (including linked compile items) that name an Npgsql symbol or namespace.
    /// </summary>
    /// <param name="project">The repo-relative project directory.</param>
    /// <returns>The repo-relative paths of Npgsql-using source files.</returns>
    public static IReadOnlyList<string> NpgsqlUsingSourceFiles(string project)
    {
        var directory = RepoTree.RequireDirectory(project);
        var linked = Directory.EnumerateFiles(directory, "*.csproj")
            .SelectMany(file => LinkedCompile.Matches(File.ReadAllText(file))
                .Select(match => System.IO.Path.GetFullPath(System.IO.Path.Combine(directory, match.Groups["path"].Value.Replace('\\', System.IO.Path.DirectorySeparatorChar)))))
            .Where(File.Exists);
        return RepoTree.Files(project, "*.cs")
            .Concat(linked)
            .Where(file => NpgsqlToken.IsMatch(File.ReadAllText(file)))
            .Select(RepoTree.Relative)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>
    /// Tells whether a project uses Npgsql in its own source: any file under its directory, or any file that its
    /// project file links in, that names an Npgsql symbol or namespace.
    /// </summary>
    /// <param name="project">The repo-relative project directory.</param>
    /// <returns><see langword="true"/> when the project names Npgsql in its source.</returns>
    public static bool UsesNpgsqlInSource(string project) => NpgsqlUsingSourceFiles(project).Count != 0;

    /// <summary>
    /// Lists each project that is neither in the workflow path nor covered by an exception. A project that has
    /// Npgsql only in its reference closure, and names no Npgsql symbol in its own source, runs no SQL of its own and
    /// is not a boundary. It becomes one, and is reported, as soon as its source names Npgsql. File-scoped exceptions
    /// cover a project when every Npgsql-using source file of that project is covered.
    /// </summary>
    /// <param name="projects">The discovered Npgsql projects.</param>
    /// <param name="exceptions">The exception list.</param>
    /// <param name="usesNpgsql">Tells whether a project names Npgsql in its own source.</param>
    /// <param name="convertedProjects">Optional override for the converted workflow-path project set.</param>
    /// <returns>One message per unlisted project.</returns>
    public static IReadOnlyList<string> Unlisted(
        IEnumerable<string> projects,
        IReadOnlyList<ConventionException> exceptions,
        Func<string, bool> usesNpgsql,
        IEnumerable<string>? convertedProjects = null)
    {
        var converted = convertedProjects ?? WorkflowPath;
        return projects
            .Where(project => !converted.Contains(project, StringComparer.Ordinal))
            .Where(project => !IsCoveredByExceptions(project, exceptions))
            .Where(usesNpgsql)
            .Select(project => $"{project} references Npgsql, uses it in its source, is not in the workflow path and has no exception")
            .ToList();
    }

    private static bool IsCoveredByExceptions(string project, IReadOnlyList<ConventionException> exceptions)
    {
        if (exceptions.Any(e => Covers(e.Boundary, project)))
        {
            return true;
        }

        var files = NpgsqlUsingSourceFiles(project);
        return files.Count != 0 && files.All(file => exceptions.Any(e => Covers(e.Boundary, file)));
    }

    /// <summary>
    /// Lists each exception whose boundary no longer exists, whose accountable module does not resolve inside the
    /// boundary, or whose file-scoped <c>BFI001</c> exemption covers a source file with no persistence symbols.
    /// </summary>
    /// <param name="exceptions">The exception list.</param>
    /// <param name="exists">Tells whether a repo-relative path exists.</param>
    /// <param name="ownerResolves">Tells whether a module resolves inside a boundary.</param>
    /// <param name="fileUsesPersistence">Optional predicate checking whether a file-scoped boundary uses persistence symbols.</param>
    /// <returns>One message per stale exception.</returns>
    public static IReadOnlyList<string> Stale(
        IReadOnlyList<ConventionException> exceptions,
        Func<string, bool> exists,
        Func<string, string, bool> ownerResolves,
        Func<string, bool>? fileUsesPersistence = null)
    {
        var checkPersistence = fileUsesPersistence ?? FileUsesPersistenceInRepository;
        var problems = new List<string>();
        foreach (var e in exceptions)
        {
            if (!exists(e.Boundary))
            {
                problems.Add($"{e.Id} names boundary '{e.Boundary}' (module '{e.Module}'), which does not exist");
            }
            else if (!ownerResolves(e.Boundary, e.Module))
            {
                problems.Add($"{e.Id} names module '{e.Module}', which is not a project or a declared type in '{e.Boundary}'");
            }
            else if (e.Boundary.EndsWith(".cs", StringComparison.Ordinal)
                && e.Rules.Count == 1
                && string.Equals(e.Rules[0], "BFI001", StringComparison.Ordinal)
                && !checkPersistence(e.Boundary))
            {
                problems.Add($"{e.Id} exempts '{e.Boundary}' from BFI001, but the file uses no persistence symbol");
            }
        }

        return problems;
    }

    /// <summary>Tells whether a repository source file names an Npgsql or ADO.NET persistence symbol.</summary>
    /// <param name="boundary">The repo-relative source file path.</param>
    /// <returns><see langword="true"/> when the file is not a local C# file or mentions a persistence symbol.</returns>
    public static bool FileUsesPersistenceInRepository(string boundary)
    {
        var absolute = RepoTree.Absolute(boundary);
        if (!File.Exists(absolute))
        {
            return true;
        }

        var text = File.ReadAllText(absolute);
        return NpgsqlToken.IsMatch(text)
            || Regex.IsMatch(
                text,
                @"\b(DbCommand|DbBatch|DbConnection|DbDataSource|CreateCommand|CreateBatch|OpenConnection|OpenConnectionAsync|ExecuteNonQuery|ExecuteNonQueryAsync|ExecuteReader|ExecuteReaderAsync|ExecuteScalar|ExecuteScalarAsync|BeginTransaction|BeginTransactionAsync|BeginBinaryImport|BeginBinaryExport)\b",
                RegexOptions.CultureInvariant);
    }

    /// <summary>Tells whether a module is a project or a namespace-qualified type declared inside a repository boundary.</summary>
    /// <param name="boundary">The repo-relative boundary: a directory or one file.</param>
    /// <param name="module">The accountable module.</param>
    /// <returns><see langword="true"/> when the module resolves.</returns>
    public static bool OwnerResolvesInRepository(string boundary, string module)
    {
        var absolute = RepoTree.Absolute(boundary);
        var files = File.Exists(absolute)
            ? [absolute]
            : Directory.Exists(absolute) ? RepoTree.Files(boundary, "*.cs", "*.csproj") : [];
        if (files.Any(file => file.EndsWith(".csproj", StringComparison.Ordinal)
            && string.Equals(System.IO.Path.GetFileNameWithoutExtension(file), module, StringComparison.Ordinal)))
        {
            return true;
        }

        var dot = module.LastIndexOf('.');
        if (dot <= 0)
        {
            return false;
        }

        var declaration = new Regex(
            $@"\b(class|record|struct|interface|enum)\s+{Regex.Escape(module[(dot + 1)..])}\b",
            RegexOptions.CultureInvariant);
        var space = new Regex($@"\bnamespace\s+{Regex.Escape(module[..dot])}\s*[;{{]", RegexOptions.CultureInvariant);
        return files
            .Where(file => file.EndsWith(".cs", StringComparison.Ordinal))
            .Select(File.ReadAllText)
            .Any(text => declaration.IsMatch(text) && space.IsMatch(text));
    }

    /// <summary>
    /// Lists each way in which the exception list grew against a baseline. An exception of the baseline grows when its
    /// boundary leaves the old boundary, when it gains an invariant or a rule, or when its expiry moves later. When
    /// <paramref name="allowNew"/> is false, an id that the baseline does not have is growth too.
    /// </summary>
    /// <param name="baseline">The exception list of the baseline.</param>
    /// <param name="current">The exception list now.</param>
    /// <param name="allowNew">Whether a new id is allowed.</param>
    /// <param name="baselineName">The name of the baseline, for the messages.</param>
    /// <returns>One message per growth.</returns>
    public static IReadOnlyList<string> Grew(
        IReadOnlyList<ConventionException> baseline,
        IReadOnlyList<ConventionException> current,
        bool allowNew,
        string baselineName)
    {
        var problems = new List<string>();
        foreach (var now in current)
        {
            ProcessNow(baseline, allowNew, baselineName, problems, now);
        }

        return problems;

        static void ProcessNow(
            IReadOnlyList<ConventionException> baseline,
            bool allowNew,
            string baselineName,
            List<string> problems,
            ConventionException now)
        {
            var before = baseline.FirstOrDefault(e => string.Equals(e.Id, now.Id, StringComparison.Ordinal));
            if (before is null)
            {
                if (!allowNew)
                {
                    problems.Add($"{now.Id} is not in {baselineName}; the exception list may not grow after the release that recorded it");
                }

                return;
            }

            if (!Covers(before.Boundary, now.Boundary))
            {
                problems.Add($"{now.Id} moved its boundary from '{before.Boundary}' to '{now.Boundary}' against {baselineName}");
            }

            var invariants = now.Invariants.Except(before.Invariants, StringComparer.Ordinal).ToList();
            if (invariants.Count > 0)
            {
                problems.Add($"{now.Id} added the invariants {string.Join(", ", invariants)} against {baselineName}");
            }

            var rules = now.Rules.Except(before.Rules, StringComparer.Ordinal).ToList();
            if (rules.Count > 0)
            {
                problems.Add($"{now.Id} added the rules {string.Join(", ", rules)} against {baselineName}");
            }

            var expires = ProductVersion.TryParse(now.Expires);
            var expiredBefore = ProductVersion.TryParse(before.Expires);
            if (expires is not null && expiredBefore is not null && expires.IsGreaterThan(expiredBefore))
            {
                problems.Add($"{now.Id} moved its expiry from {expiredBefore} to {expires} against {baselineName}");
            }
        }
    }

    /// <summary>Parses an exception list from its JSON text.</summary>
    /// <param name="json">The text of an exception list.</param>
    /// <returns>The exceptions in file order.</returns>
    public static IReadOnlyList<ConventionException> Parse(string json)
    {
        using var document = JsonDocument.Parse(json);
        var list = new List<ConventionException>();
        foreach (var item in document.RootElement.GetProperty("exceptions").EnumerateArray())
        {
            list.Add(new ConventionException(
                Text(item, "id"),
                Text(item, "boundary"),
                Strings(item, "invariants"),
                Strings(item, "rules"),
                Text(item, "module"),
                Text(item, "reason"),
                Text(item, "compensatingCheck"),
                Text(item, "expires")));
        }

        return list;
    }

    /// <summary>Lists each exception whose expiry is not later than the current product version.</summary>
    /// <param name="exceptions">The exception list.</param>
    /// <param name="current">The current product version.</param>
    /// <returns>One message per expired or unreadable expiry.</returns>
    public static IReadOnlyList<string> Expired(IReadOnlyList<ConventionException> exceptions, ProductVersion current)
    {
        var problems = new List<string>();
        foreach (var exception in exceptions)
        {
            var expires = ProductVersion.TryParse(exception.Expires);
            if (expires is null || expires.PreRelease.Length != 0)
            {
                problems.Add($"{exception.Id} has expiry '{exception.Expires}', which is not a release version");
            }
            else if (!expires.IsGreaterThan(current))
            {
                problems.Add($"{exception.Id} expired at {expires} and the current version is {current}");
            }
        }

        return problems;
    }

    /// <summary>Lists each exception that lacks a required field or repeats an id.</summary>
    /// <param name="exceptions">The exception list.</param>
    /// <returns>One message per malformed field.</returns>
    public static IReadOnlyList<string> Malformed(IReadOnlyList<ConventionException> exceptions)
    {
        var problems = new List<string>();
        foreach (var group in exceptions.GroupBy(e => e.Id, StringComparer.Ordinal).Where(g => g.Count() > 1))
        {
            problems.Add($"id {group.Key} appears {group.Count()} times");
        }

        foreach (var group in exceptions
            .Where(e => !string.IsNullOrWhiteSpace(e.Boundary) && !string.IsNullOrWhiteSpace(e.Module))
            .SelectMany(e => e.Rules.Distinct(StringComparer.Ordinal).Select(rule => (e.Boundary, e.Module, Rule: rule, e.Id)))
            .GroupBy(item => (item.Boundary, item.Module, item.Rule))
            .Where(g => g.Count() > 1))
        {
            problems.Add($"boundary '{group.Key.Boundary}' (module '{group.Key.Module}') repeats rule {group.Key.Rule} across {string.Join(", ", group.Select(item => item.Id))}");
        }

        foreach (var e in exceptions)
        {
            if (!IdPattern.IsMatch(e.Id))
            {
                problems.Add($"'{e.Id}' is not an EX-NNN id");
            }

            if (e.Invariants.Count == 0 || e.Invariants.Any(i => !InvariantPattern.IsMatch(i)))
            {
                problems.Add($"{e.Id} lists no invariants or one that is not U-N");
            }

            if (e.Rules.Count == 0 || e.Rules.Any(r => !RulePattern.IsMatch(r)))
            {
                problems.Add($"{e.Id} lists no rules or one that is not BFINNN");
            }

            foreach (var (name, value) in new[] { ("boundary", e.Boundary), ("module", e.Module), ("reason", e.Reason), ("compensatingCheck", e.CompensatingCheck) })
            {
                if (!string.IsNullOrWhiteSpace(value))
                {
                    continue;
                }

                problems.Add($"{e.Id} has an empty {name}");
            }
        }

        return problems;
    }

    private static bool ReferencesNpgsql(string projectFile)
    {
        if (NpgsqlReference.IsMatch(File.ReadAllText(projectFile)))
        {
            return true;
        }

        var assets = System.IO.Path.Combine(System.IO.Path.GetDirectoryName(projectFile)!, "obj", "project.assets.json");
        if (!File.Exists(assets))
        {
            throw new FileNotFoundException(
                $"{RepoTree.Relative(projectFile)} has no restore output, so its reference closure is unknown. Restore or build the solution first.",
                assets);
        }

        using var document = JsonDocument.Parse(File.ReadAllText(assets));
        return document.RootElement.GetProperty("targets").EnumerateObject()
            .SelectMany(target => target.Value.EnumerateObject())
            .Any(library => string.Equals(library.Name.Split('/')[0], "Npgsql", StringComparison.OrdinalIgnoreCase));
    }

    private static bool Covers(string boundary, string project) =>
        string.Equals(boundary, project, StringComparison.Ordinal)
        || project.StartsWith(boundary.TrimEnd('/') + "/", StringComparison.Ordinal);

    private static string Text(JsonElement item, string name) =>
        item.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString()! : string.Empty;

    private static IReadOnlyList<string> Strings(JsonElement item, string name) =>
        item.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.Array
            ? value.EnumerateArray().Select(v => v.GetString() ?? string.Empty).ToList()
            : [];
}
