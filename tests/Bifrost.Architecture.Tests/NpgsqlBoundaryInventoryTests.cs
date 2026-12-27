// =============================================================================
// <copyright file="NpgsqlBoundaryInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Checks 10.2 to 10.5 of <c>docs/architecture/invariants/deterministic-checks.md</c>.
/// Every <c>src/</c> project whose reference closure contains Npgsql, and whose source
/// uses it, is onboarded behind a <c>BFI001</c> owner in <c>eng/Bifrost.Analyzers/scopes.json</c>.
/// <c>eng/conventions/exceptions.json</c> is permanently empty and locked (<c>allowNew: false</c>).
/// Each check carries a broken control that must fail the same pure check function.
/// </summary>
public class NpgsqlBoundaryInventoryTests
{
    private static readonly ProductVersion V410 = new(4, 1, 0, string.Empty);

    private static readonly ConventionException ControlSessionEntry = new(
        "EX-901",
        "src/Bifrost.Agents.AgentFramework.Npgsql",
        ["U-10"],
        ["BFI001"],
        "Bifrost.Agents.AgentFramework.PostgresDurableAgentSessionStore",
        "Control fixture for Npgsql boundary checks.",
        "Control check.",
        "4.3.0");

    private static readonly ConventionException ControlQuartzEntry = new(
        "EX-905",
        "src/Bifrost.Quartz",
        ["U-10"],
        ["BFI001"],
        "Bifrost.Quartz",
        "Control fixture for transitive Npgsql project.",
        "Control check.",
        "4.3.0");

    /// <summary>Permanent zero-exception lock: <c>eng/conventions/exceptions.json</c> must remain empty.</summary>
    [Test]
    public async Task Exceptions_ListIsEmptyAndPermanentlyLocked()
    {
        var current = ConventionExceptions.Load();

        await Assert.That(current).IsEmpty()
            .Because("all 119 exceptions have been retired; eng/conventions/exceptions.json is permanently locked at []");

        var reintroduction = ConventionExceptions.Grew(current, [ControlSessionEntry], allowNew: false, "permanent zero-exception lock");
        await Assert.That(reintroduction).HasCount().EqualTo(1);
    }

    /// <summary>The inventory is not empty, or the discovery has gone blind.</summary>
    [Test]
    public async Task Inventory_DiscoversTheKnownNpgsqlProjects()
    {
        var projects = ConventionExceptions.DiscoverNpgsqlProjects();

        await Assert.That(projects).Contains("src/Bifrost.Durable")
            .Because("discovery must see the workflow path's own Npgsql reference, otherwise it matches nothing");
        await Assert.That(projects).Contains("src/Bifrost.Agents.AgentFramework.Npgsql");
        await Assert.That(projects).Contains("src/Bifrost.Quartz")
            .Because("Bifrost.Quartz has Npgsql only through its reference to Bifrost.Durable, and runs SQL");
        await Assert.That(projects).Contains("src/Bifrost.Server")
            .Because("Bifrost.Server has Npgsql only through its project references");
    }

    /// <summary>The source scan sees a project that runs SQL and does not flag one that only carries the reference.</summary>
    [Test]
    public async Task Inventory_SourceUse_SeparatesBoundariesFromCarriers()
    {
        await Assert.That(ConventionExceptions.UsesNpgsqlInSource("src/Bifrost.Quartz")).IsTrue();
        await Assert.That(ConventionExceptions.UsesNpgsqlInSource("src/Bifrost.Durable.RabbitMQ")).IsTrue();
        await Assert.That(ConventionExceptions.UsesNpgsqlInSource("src/Bifrost.Aspire")).IsFalse();
    }

    /// <summary>Check 10.2: every Npgsql-using project is converted behind BFI001 with zero exceptions.</summary>
    [Test]
    public async Task Inventory_EveryNpgsqlProject_IsInTheWorkflowPathOrListed()
    {
        var unlisted = ConventionExceptions.Unlisted(
            ConventionExceptions.DiscoverNpgsqlProjects(),
            ConventionExceptions.Load(),
            ConventionExceptions.UsesNpgsqlInSource);

        await Assert.That(unlisted).IsEmpty()
            .Because($"every Npgsql-using project must be converted behind a BFI001 owner in scopes.json:\n" + string.Join("\n", unlisted));
    }

    /// <summary>Broken control for 10.2: removing a project from converted workflow projects leaves it unlisted.</summary>
    [Test]
    public async Task Inventory_IncompleteList_FailsTheUnlistedCheck()
    {
        var projects = ConventionExceptions.DiscoverNpgsqlProjects();
        var convertedWithoutAgentSession = ConventionExceptions.WorkflowPath
            .Where(p => p != "src/Bifrost.Agents.AgentFramework.Npgsql")
            .ToList();

        var unlisted = ConventionExceptions.Unlisted(
            projects,
            [],
            ConventionExceptions.UsesNpgsqlInSource,
            convertedWithoutAgentSession);

        await Assert.That(unlisted).HasCount().EqualTo(1);
        await Assert.That(unlisted[0]).Contains("src/Bifrost.Agents.AgentFramework.Npgsql");
        await Assert.That(ConventionExceptions.Unlisted(projects, [], ConventionExceptions.UsesNpgsqlInSource, ["src/Bifrost"])).IsNotEmpty();
    }

    /// <summary>
    /// Broken control for 10.2: a project that has Npgsql only through a project reference, and runs SQL, is reported
    /// when it is neither converted nor exempt.
    /// </summary>
    [Test]
    public async Task Inventory_TransitiveOnlyProjectWithoutAnException_IsReported()
    {
        var projects = ConventionExceptions.DiscoverNpgsqlProjects();
        var convertedWithoutQuartz = ConventionExceptions.WorkflowPath
            .Where(p => p != "src/Bifrost.Quartz")
            .ToList();

        var unlisted = ConventionExceptions.Unlisted(
            projects,
            [],
            ConventionExceptions.UsesNpgsqlInSource,
            convertedWithoutQuartz);

        await Assert.That(File.ReadAllText(RepoTree.RequireFile("src/Bifrost.Quartz/Bifrost.Quartz.csproj"))).DoesNotContain("Include=\"Npgsql")
            .Because("the control needs a project whose Npgsql reference is transitive only");
        await Assert.That(unlisted).HasCount().EqualTo(1);
        await Assert.That(unlisted[0]).Contains("src/Bifrost.Quartz");
    }

    /// <summary>Broken control for 10.2: a carrier project that starts to name Npgsql in its source is reported.</summary>
    [Test]
    public async Task Inventory_CarrierThatStartsToUseNpgsql_IsReported()
    {
        var projects = ConventionExceptions.DiscoverNpgsqlProjects();

        var unlisted = ConventionExceptions.Unlisted(
            projects,
            ConventionExceptions.Load(),
            project => project == "src/Bifrost.Aspire" || ConventionExceptions.UsesNpgsqlInSource(project));

        await Assert.That(projects).Contains("src/Bifrost.Aspire");
        await Assert.That(unlisted).HasCount().EqualTo(1);
        await Assert.That(unlisted[0]).Contains("src/Bifrost.Aspire");
    }

    /// <summary>Check 10.2 control: a file-scoped exception covers a project when every Npgsql-using file is covered, and fails when another file is uncovered.</summary>
    [Test]
    public async Task Inventory_FileScopedException_CoversProjectOnlyWhenAllNpgsqlFilesAreCovered()
    {
        var projects = ConventionExceptions.DiscoverNpgsqlProjects();
        var convertedWithoutTwo = ConventionExceptions.WorkflowPath
            .Where(p => p != "src/Bifrost.Quartz" && p != "src/Bifrost.Agents.AgentFramework.Npgsql")
            .ToList();
        var singleFileCovered = new[]
        {
            ControlSessionEntry with { Boundary = "src/Bifrost.Agents.AgentFramework.Npgsql/PostgresDurableAgentSessionStore.cs" },
            ControlQuartzEntry,
        };
        var partialMultiFile = new[]
        {
            ControlSessionEntry,
            ControlQuartzEntry with { Boundary = "src/Bifrost.Quartz/PostgresQuartzRecoveryFence.cs" },
        };

        var covered = ConventionExceptions.Unlisted(
            projects,
            singleFileCovered,
            ConventionExceptions.UsesNpgsqlInSource,
            convertedWithoutTwo);
        var uncovered = ConventionExceptions.Unlisted(
            projects,
            partialMultiFile,
            ConventionExceptions.UsesNpgsqlInSource,
            convertedWithoutTwo);

        await Assert.That(covered).IsEmpty();
        await Assert.That(uncovered).HasCount().EqualTo(1);
        await Assert.That(uncovered[0]).Contains("src/Bifrost.Quartz");
    }

    /// <summary>Check 10.3: each exception names a boundary that exists and an owner that resolves inside it.</summary>
    [Test]
    public async Task Exceptions_EveryBoundaryAndOwner_Exists()
    {
        var stale = ConventionExceptions.Stale(
            ConventionExceptions.Load(),
            Exists,
            ConventionExceptions.OwnerResolvesInRepository);

        await Assert.That(stale).IsEmpty()
            .Because("a stale exception hides a boundary that moved or was converted:\n" + string.Join("\n", stale));
    }

    /// <summary>Broken control for 10.3: a boundary that is gone is reported.</summary>
    [Test]
    public async Task Exceptions_StaleBoundary_FailsTheStaleCheck()
    {
        var stale = new[]
        {
            ControlSessionEntry with { Id = "EX-999", Boundary = "src/Bifrost.Removed.Long.Ago" },
        };

        var problems = ConventionExceptions.Stale(stale, Exists, ConventionExceptions.OwnerResolvesInRepository);

        await Assert.That(problems).HasCount().EqualTo(1);
        await Assert.That(problems[0]).Contains("EX-999");
    }

    /// <summary>Broken control for 10.3: an owner type that was renamed or moved, or a project that is not there, is reported.</summary>
    [Test]
    public async Task Exceptions_StaleOwner_FailsTheStaleCheck()
    {
        var session = ControlSessionEntry;
        var entries = new[]
        {
            session with { Id = "EX-901", Module = "Bifrost.Agents.AgentFramework.Npgsql.RenamedSessionStore" },
            session with { Id = "EX-902", Module = "Bifrost.Agents.AgentFramework.Moved.PostgresDurableAgentSessionStore" },
            session with { Id = "EX-903", Module = "Bifrost.Schema" },
            session,
        };

        var problems = ConventionExceptions.Stale(entries, Exists, ConventionExceptions.OwnerResolvesInRepository);

        await Assert.That(problems).HasCount().EqualTo(3);
        await Assert.That(problems.Any(p => p.Contains(session.Id, StringComparison.Ordinal) && p.Contains("PostgresDurableAgentSessionStore", StringComparison.Ordinal))).IsFalse();
    }

    /// <summary>Check 10.5: no exception grew against the base branch, and new exceptions are permanently blocked.</summary>
    [Test]
    public async Task Exceptions_DidNotGrowAgainstTheBaseBranch()
    {
        var revision = ConventionExceptions.BaseRevision();
        var baseline = ConventionExceptions.LoadAt(revision) ?? [];

        var grew = ConventionExceptions.Grew(baseline, ConventionExceptions.Load(), allowNew: false, $"the base {revision[..12]}");

        await Assert.That(grew).IsEmpty()
            .Because("eng/conventions/exceptions.json is permanently locked at [] (allowNew: false):\n" + string.Join("\n", grew));
    }

    /// <summary>Check 10.5: no exception grew against the last release, and the list of that release gained no entry.</summary>
    [Test]
    public async Task Exceptions_DidNotGrowAgainstTheLastRelease()
    {
        var tag = ConventionExceptions.LastReleaseTag();
        var baseline = tag is null ? null : ConventionExceptions.LoadAt(tag);

        var grew = baseline is null
            ? []
            : ConventionExceptions.Grew(baseline, ConventionExceptions.Load(), allowNew: false, $"release {tag}");

        await Assert.That(tag).IsNotNull().Because("the repository has release tags");
        await Assert.That(grew).IsEmpty()
            .Because("the exceptions of a release stay fixed until they expire:\n" + string.Join("\n", grew));
    }

    /// <summary>Broken control for 10.5: a wider boundary, a new invariant, a new rule, a later expiry and a new id are each reported.</summary>
    [Test]
    public async Task Exceptions_ThatGrew_FailTheGrowthCheck()
    {
        var baseline = new[] { ControlSessionEntry };
        var first = ControlSessionEntry;
        var grown = new[]
        {
            first with
            {
                Boundary = "src",
                Invariants = [.. first.Invariants, "U-19"],
                Rules = [.. first.Rules, "BFI009"],
                Expires = "4.4.0",
            },
            first with { Id = "EX-999", Boundary = "src/Bifrost.Server" },
        };
        var narrowed = new[]
        {
            first with { Boundary = first.Boundary + "/PostgresDurableAgentSessionStore.cs", Rules = [], Invariants = [] },
        };

        var problems = ConventionExceptions.Grew(baseline, grown, allowNew: false, "the control baseline");
        var newAllowed = ConventionExceptions.Grew(baseline, grown, allowNew: true, "the control baseline");

        await Assert.That(problems).HasCount().EqualTo(5);
        await Assert.That(problems.Any(p => p.Contains("EX-999", StringComparison.Ordinal))).IsTrue();
        await Assert.That(newAllowed).HasCount().EqualTo(4);
        await Assert.That(ConventionExceptions.Grew(baseline, narrowed, allowNew: false, "the control baseline")).IsEmpty()
            .Because("a narrower boundary and fewer rules are a shrink, not growth");
        await Assert.That(ConventionExceptions.Grew(baseline, baseline, allowNew: false, "the control baseline")).IsEmpty();
    }

    /// <summary>Check 10.4: no exception is at or past its release.</summary>
    [Test]
    public async Task Exceptions_NoneExpiredAtTheCurrentVersion()
    {
        var current = ProductVersion.Current();
        var expired = ConventionExceptions.Expired(ConventionExceptions.Load(), current);

        await Assert.That(expired).IsEmpty()
            .Because($"the current version is {current}; remove the exception by converting its boundary:\n" + string.Join("\n", expired));
    }

    /// <summary>Broken control for 10.4: an expiry at or below the current version, or not a release, is reported.</summary>
    [Test]
    public async Task Exceptions_ExpiredEntry_FailsTheExpiryCheck()
    {
        var template = ControlSessionEntry;
        var entries = new[]
        {
            template with { Id = "EX-901", Expires = "4.1.0" },
            template with { Id = "EX-902", Expires = "4.0.9" },
            template with { Id = "EX-903", Expires = "4.2.0-rc.1" },
            template with { Id = "EX-904", Expires = "4.1.1" },
        };

        var problems = ConventionExceptions.Expired(entries, V410);

        await Assert.That(problems).HasCount().EqualTo(3);
        await Assert.That(problems.Any(p => p.Contains("EX-904", StringComparison.Ordinal))).IsFalse();
    }

    /// <summary>The version reader orders releases and pre-releases the way MinVer does.</summary>
    [Test]
    public async Task ProductVersion_OrdersPreReleasesBeforeTheirRelease()
    {
        var rc = ProductVersion.TryParse("v4.2.0-rc.2") ?? throw new InvalidOperationException("Expected v4.2.0-rc.2 to parse.");
        var release = ProductVersion.TryParse("v4.2.0") ?? throw new InvalidOperationException("Expected v4.2.0 to parse.");
        var next = ProductVersion.TryParse("4.3.0") ?? throw new InvalidOperationException("Expected 4.3.0 to parse.");

        await Assert.That(rc.IsGreaterThan(release)).IsFalse();
        await Assert.That(release.IsGreaterThan(rc)).IsTrue();
        await Assert.That(next.IsGreaterThan(release)).IsTrue();
        await Assert.That(ProductVersion.TryParse("bifrost-contracts-v0.30.0")).IsNull();
        await Assert.That(ProductVersion.Current().IsGreaterThan(new ProductVersion(0, 0, 0, string.Empty))).IsTrue()
            .Because("the repository has release tags, so the current version is read from them");
    }

    /// <summary>Every exception has the required fields and a unique id.</summary>
    [Test]
    public async Task Exceptions_AreWellFormed()
    {
        var problems = ConventionExceptions.Malformed(ConventionExceptions.Load());

        await Assert.That(problems).IsEmpty()
            .Because($"{ConventionExceptions.Path} entries need an id, invariants, rules, module, reason, compensating check and expiry:\n" + string.Join("\n", problems));
    }

    /// <summary>Broken control for the shape check: an entry with no reason, no rule and a repeated id fails.</summary>
    [Test]
    public async Task Exceptions_IncompleteEntry_FailsTheShapeCheck()
    {
        var template = ControlSessionEntry;
        var entries = new[]
        {
            template,
            template with { Reason = " ", Rules = [] },
        };

        var problems = ConventionExceptions.Malformed(entries);

        await Assert.That(problems.Any(p => p.Contains("appears 2 times", StringComparison.Ordinal))).IsTrue();
        await Assert.That(problems.Any(p => p.Contains("empty reason", StringComparison.Ordinal))).IsTrue();
        await Assert.That(problems.Any(p => p.Contains("no rules", StringComparison.Ordinal))).IsTrue();

        var duplicateBoundaryRule = new[]
        {
            template,
            template with { Id = "EX-998" },
        };
        await Assert.That(ConventionExceptions.Malformed(duplicateBoundaryRule).Any(p => p.Contains("repeats rule BFI001", StringComparison.Ordinal))).IsTrue();

        var distinctModuleRule = new[]
        {
            template with { Id = "EX-910", Boundary = "src/Bifrost.Durable/Workflow/Sample.cs", Module = "Bifrost.Durable.Workflow.FirstType", Rules = ["BFI001"] },
            template with { Id = "EX-911", Boundary = "src/Bifrost.Durable/Workflow/Sample.cs", Module = "Bifrost.Durable.Workflow.SecondType", Rules = ["BFI001"] },
        };
        await Assert.That(ConventionExceptions.Malformed(distinctModuleRule)).IsEmpty();

        var staleFileProblems = ConventionExceptions.Stale(
            [template with { Id = "EX-912", Boundary = "src/Bifrost.Durable/Workflow/Sample.cs", Rules = ["BFI001"] }],
            exists: _ => true,
            ownerResolves: (_, _) => true,
            fileUsesPersistence: _ => false);
        await Assert.That(staleFileProblems).HasCount().EqualTo(1);
        await Assert.That(staleFileProblems[0]).Contains("EX-912");
    }

    private static bool Exists(string boundary)
    {
        var path = RepoTree.Absolute(boundary);
        return File.Exists(path) || Directory.Exists(path);
    }
}
