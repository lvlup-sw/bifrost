// =============================================================================
// <copyright file="ScopeFileTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// The scope file is the only switch for a rule, so it must be exact: an unknown rule, an
/// unimplemented rule or an unknown project fails, and the analyzer reports BFI000 rather
/// than leaving a rule silently off.
/// </summary>
public sealed class ScopeFileTests
{
    [Test]
    public async Task RepositoryScopeFileIsValidAndActivatesOnlyTheRulesOfThisStack()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(problems).IsEmpty();
        await Assert.That(scope!.Rules.Keys.Order(StringComparer.Ordinal)).IsEquivalentTo(BfiCatalog.ScopableIds().ToList());
        await Assert.That(scope.Rules.Where(rule => rule.Value.Projects.Length != 0).Select(rule => rule.Key)).IsEquivalentTo([BfiCatalog.Bfi001, BfiCatalog.Bfi004, BfiCatalog.Bfi005, BfiCatalog.Bfi007, BfiCatalog.Bfi009]);
    }

    [Test]
    public async Task UnknownRuleFails()
    {
        var problems = ScopeFile.TryParse("""{ "rules": { "BFX999": { "projects": [] } } }""", RepositoryScope.ProductProjects, out var scope);

        await Assert.That(scope).IsNull();
        await Assert.That(problems).Contains(problem => problem.Contains("unknown rule 'BFX999'", StringComparison.Ordinal));
    }

    [Test]
    public async Task UnimplementedRuleFails()
    {
        var text = $$"""{ "rules": { "{{BfiCatalog.Bfi002}}": { "projects": [] } } }""";

        var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(scope).IsNull();
        await Assert.That(problems).Contains(problem => problem.Contains("not implemented", StringComparison.Ordinal));
    }

    [Test]
    public async Task UnknownProjectFails()
    {
        var text = $$"""{ "rules": { "{{BfiCatalog.Bfi009}}": { "projects": ["Bifrost.Durable", "Bifrost.Nowhere"], "closedOutcomes": [] } } }""";

        var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(scope).IsNull();
        await Assert.That(problems).IsEquivalentTo(["rule '" + BfiCatalog.Bfi009 + "' names unknown project 'Bifrost.Nowhere'"]);
    }

    [Test]
    public async Task UnknownPropertyFails()
    {
        var text = $$"""{ "rules": { "{{BfiCatalog.Bfi005}}": { "projects": [], "exempt": ["Fixture.Product.Planner"] } } }""";

        var problems = ScopeFile.TryParse(text, RepositoryScope.ProductProjects, out _);

        await Assert.That(problems).Contains(problem => problem.Contains("unknown property 'exempt'", StringComparison.Ordinal));
    }

    [Test]
    public async Task AnalyzerReportsBfi000ForAnUnknownRule()
    {
        var result = await AnalyzerHarness.RunAsync("public sealed class C { }", """{ "rules": { "BFX999": { "projects": [] } } }""");

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains("BFX999");
    }

    [Test]
    public async Task AnalyzerReportsBfi000WhenTheConfigurationIsNotPassed()
    {
        var withoutScope = await AnalyzerHarness.RunAsync("public sealed class C { }", scope: null);
        var withoutExceptions = await AnalyzerHarness.RunAsync("public sealed class C { }", """{ "rules": {} }""", exceptions: null);

        await Assert.That(withoutScope.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(withoutExceptions.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
    }

    [Test]
    public async Task AnalyzerReportsBfi000ForAnExceptionNamingAnUnknownRule()
    {
        var exceptions = """{ "exceptions": [ { "id": "EX-900", "boundary": "src/Fixture.Product", "rules": ["BFX999"] } ] }""";

        var result = await AnalyzerHarness.RunAsync("public sealed class C { }", """{ "rules": {} }""", exceptions);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
    }

    [Test]
    public async Task AnActiveRuleWhoseSymbolsDoNotResolveReportsBfi000()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi001, """
        "restrictions": [ { "symbols": ["Fixture.Missing.Executor"], "owners": [] } ]
        """);

        var result = await AnalyzerHarness.RunAsync("public sealed class C { }", scope);

        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
    }

    [Test]
    public async Task RepositoryExceptionListParsesForTheAnalyzer()
    {
        var problems = ExceptionFile.TryParse(File.ReadAllText(RepoRoot.File(ExceptionFile.RelativePath)), out var file);

        await Assert.That(problems).IsEmpty();
        await Assert.That(file!.Exceptions).IsNotEmpty();
    }

    [Test]
    public async Task PartiallyUnresolvedSymbolsAndOverlappingProjectPrefixesReportBfi000()
    {
        const string source = """
            namespace Fixture.Product
            {
                public readonly record struct RunId(System.Guid Value);
                public sealed class KernelStore { }
                public sealed class Planner { }
            }
            """;

        var bfi001OwnerMissing = AnalyzerHarness.Scope(BfiCatalog.Bfi001, """
            "restrictions": [ { "symbols": ["System.DateTime.UtcNow"], "owners": ["Fixture.Product.KernelStore", "Fixture.Product.MissingOwner"] } ]
            """);
        var bfi004IdentityMissing = AnalyzerHarness.Scope(BfiCatalog.Bfi004, """
            "boundaries": ["Fixture.Product.KernelStore"], "identityTypes": ["Fixture.Product.RunId", "Fixture.Product.MissingIdentity"]
            """);
        var bfi005PartialMissing = AnalyzerHarness.Scope(BfiCatalog.Bfi005, """
            "deterministic": ["Fixture.Product.Planner", "Fixture.Product.MissingPlanner"], "symbols": ["System.DateTime.UtcNow"]
            """);
        var overlappingPrefix = $$"""
            { "rules": { "{{BfiCatalog.Bfi009}}": { "projects": ["Fixture", "Fixture.Product"], "closedOutcomes": ["Fixture.Product.MissingOutcome"] } } }
            """;

        var r1 = await AnalyzerHarness.RunAsync(source, bfi001OwnerMissing);
        var r4 = await AnalyzerHarness.RunAsync(source, bfi004IdentityMissing);
        var r5 = await AnalyzerHarness.RunAsync(source, bfi005PartialMissing);
        var r9 = await AnalyzerHarness.RunAsync(source, overlappingPrefix);

        await Assert.That(r1.Ids).Contains(BfiCatalog.Bfi000);
        await Assert.That(r4.Ids).Contains(BfiCatalog.Bfi000);
        await Assert.That(r5.Ids).Contains(BfiCatalog.Bfi000);
        await Assert.That(r9.Ids).Contains(BfiCatalog.Bfi000);
    }

    [Test]
    public async Task ATablesEntryThatMissesAnOwnerOrNamesAStrangerFails()
    {
        var scope = $$"""
        { "rules": { "{{BfiCatalog.Bfi001}}": { "projects": [], "restrictions": [ {
            "symbols": ["Fixture.Persistence.RawExecutor"],
            "owners": ["Fixture.Product.LeaseStore", "Fixture.Product.QueueStore"],
            "tables": { "Fixture.Product.LeaseStore": ["fixture.lease"], "Fixture.Product.Planner": ["fixture.plan"] } } ] } } }
        """;

        var problems = ScopeFile.TryParse(scope, RepositoryScope.ProductProjects, out var parsed);

        await Assert.That(parsed).IsNull();
        await Assert.That(problems).Contains(problem => problem.Contains("no entry for owner 'Fixture.Product.QueueStore'", StringComparison.Ordinal));
        await Assert.That(problems).Contains(problem => problem.Contains("names 'Fixture.Product.Planner', which is not an owner", StringComparison.Ordinal));
    }

    /// <summary>
    /// Task 3.13: BFI001, BFI004 and BFI009 are active for <c>Bifrost.Durable</c>, whose <c>Workflow/</c> directory is
    /// the workflow path. The owners of BFI001 include the six owners of the workflow tables, and each owner has its
    /// tables.
    /// </summary>
    [Test]
    public async Task TheWorkflowPathRulesAreActiveForBifrostDurableWithTheNamedOwners()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(problems).IsEmpty();
        foreach (var id in new[] { BfiCatalog.Bfi001, BfiCatalog.Bfi004, BfiCatalog.Bfi009 })
        {
            await Assert.That(scope!.ActiveFor(id, DurableProject)).IsNotNull().Because(id + " is active for " + DurableProject);
        }

        var tables = RepositoryTables();
        await Assert.That(scope!.Rules[BfiCatalog.Bfi001].Restrictions.Single().Owners).IsEquivalentTo(WorkflowOwners.Concat(ServerOwners));
        foreach (var owner in WorkflowOwners)
        {
            await Assert.That(tables[owner]).IsNotEmpty().Because(owner + " owns named workflow tables");
        }
    }

    /// <summary>
    /// Inside <c>Bifrost.Durable</c> each recorded exception names one file and one type, for BFI001 only. The type is
    /// not an owner, and no file of an owner is exempt. A document-path file that task 4.4 deletes expires at 4.2.0; a
    /// file of a type that the second stack moves behind an owner expires at 4.3.0, with its compensating check. The
    /// exception list therefore counts each type that runs SQL outside the owners.
    /// </summary>
    [Test]
    public async Task TheExceptionsInsideBifrostDurableNameOneFileOfATypeThatIsNotAnOwner()
    {
        using var document = JsonDocument.Parse(File.ReadAllText(RepoRoot.File(ExceptionFile.RelativePath)));
        var inside = document.RootElement.GetProperty("exceptions").EnumerateArray()
            .Where(entry => entry.GetProperty("boundary").GetString()!.StartsWith("src/" + DurableProject + "/", StringComparison.Ordinal))
            .ToList();
        var ownerFiles = OwnerFiles(DurableSources());

        await Assert.That(inside).IsNotEmpty();
        foreach (var entry in inside)
        {
            string boundary = entry.GetProperty("boundary").GetString()!;
            string module = entry.GetProperty("module").GetString()!;
            await Assert.That(boundary).EndsWith(".cs").Because(boundary + " names one file");
            await Assert.That(File.Exists(Path.Combine(RepoRoot.Path, boundary))).IsTrue().Because(boundary + " exists");
            await Assert.That(WorkflowOwners.Concat(ServerOwners)).DoesNotContain(module).Because(boundary + " names a type that is not an owner");
            await Assert.That(ownerFiles).DoesNotContain(boundary).Because(boundary + " declares an owner, and no file of an owner is exempt");
            await Assert.That(entry.GetProperty("rules").EnumerateArray().Select(rule => rule.GetString()!).ToList()).IsEquivalentTo([BfiCatalog.Bfi001]);
            await Assert.That(entry.GetProperty("expires").GetString()).IsEqualTo(DocumentPathModules.Contains(module) ? "4.2.0" : "4.3.0");
            await Assert.That(entry.GetProperty("compensatingCheck").GetString()).IsNotEmpty();
        }
    }

    /// <summary>
    /// No type that is not an owner writes a kernel table: <c>workflow_run</c>, <c>workflow_queue</c> or
    /// <c>workflow_slot</c>. Only the allocator, the dispatcher drain, the supervisor and the recovery control write
    /// <c>bifrost_allocation.intent</c> outside the owners, each in a file that the exception list names. A write from
    /// any other file of <c>Bifrost.Durable</c> fails.
    /// </summary>
    [Test]
    public async Task ANonOwnerWritesNoKernelTable()
    {
        var problems = KernelTableWriteProblems(DurableSources());

        await Assert.That(problems).IsEmpty().Because(string.Join("\n", problems));
    }

    /// <summary>Broken control: a file of a type that is not an owner and that writes <c>workflow_run</c> or <c>intent</c> is reported.</summary>
    [Test]
    public async Task AWriteToAKernelTableFromANonOwnerIsReported()
    {
        var sources = DurableSources();
        string probe = Path.Combine(RepoRoot.Path, "src", DurableProject, "Workflow", "Probe.cs");
        sources[probe] = "namespace Bifrost.Durable.Workflow; internal static class Probe { const string Sql = \"UPDATE bifrost_server.workflow_run SET revision = 2\"; }";
        string inspection = sources.Keys.Single(file => file.EndsWith(Path.Combine("Workflow", "PostgresWorkflowInspectionSource.cs"), StringComparison.Ordinal));
        sources[inspection] += "\n// INSERT INTO bifrost_allocation.intent (tenant) VALUES ('t')";

        var problems = KernelTableWriteProblems(sources);

        await Assert.That(problems).Contains("src/Bifrost.Durable/Workflow/Probe.cs writes bifrost_server.workflow_run and declares no owner");
        await Assert.That(problems).Contains("src/Bifrost.Durable/Workflow/PostgresWorkflowInspectionSource.cs writes bifrost_allocation.intent and declares no owner");
    }

    /// <summary>
    /// Each owner of BFI001 lists exactly the schema-qualified tables and store functions that its source names: a table
    /// that an owner starts to name, or one that it stops naming, changes the scope file in the same review.
    /// </summary>
    [Test]
    public async Task EachOwnerListsTheTablesThatItsSourceNames()
    {
        var problems = TableProblems(RepositoryTables(), WorkflowPathSources());

        await Assert.That(problems).IsEmpty().Because(string.Join("\n", problems));
    }

    /// <summary>Broken control: a table that the source names and the list omits, a stale entry and an owner that no file declares are each reported.</summary>
    [Test]
    public async Task ATableListThatDriftsFromTheSourceIsReported()
    {
        var tables = RepositoryTables().ToDictionary(pair => pair.Key, pair => pair.Value);
        const string Sweeper = "Bifrost.Durable.Workflow.WorkflowPendingDeadlineSweeper";
        tables[Sweeper] = [.. tables[Sweeper].Where(name => name != "bifrost_server.workflow_queue"), "bifrost_server.workflow_nowhere"];
        tables["Bifrost.Durable.Workflow.Gone"] = ["bifrost_server.workflow_run"];

        const string Store = "Bifrost.Server.ServerStepStore";
        tables[Store] = [.. tables[Store].Where(name => name != "bifrost_effects.attempt_step_memo")];

        var problems = TableProblems(tables, WorkflowPathSources());

        await Assert.That(problems).Contains(Sweeper + " names bifrost_server.workflow_queue in its source, and the scope file does not list it");
        await Assert.That(problems).Contains(Sweeper + " lists bifrost_server.workflow_nowhere, which its source does not name");
        await Assert.That(problems).Contains("Bifrost.Durable.Workflow.Gone is declared by no source file of " + DurableProject + " or " + ServerProject);
        await Assert.That(problems).Contains(Store + " names bifrost_effects.attempt_step_memo in its source, and the scope file does not list it");
    }

    /// <summary>A raw command in a type of <c>Bifrost.Durable</c> that the scope file does not name fails, against the real scope entry and the real Npgsql symbols.</summary>
    /// <param name="path">The repo-relative path of the fixture source.</param>
    [Test]
    [Arguments("src/Bifrost.Durable/Workflow/Probe.cs")]
    [Arguments("src/Bifrost.Durable/Workflow/Kernel/Probe.cs")]
    [Arguments("src/Bifrost.Durable/Allocation/Probe.cs")]
    public async Task ARawCommandOutsideTheOwnersFailsAgainstTheRealDeclarations(string path)
    {
        var result = await RunRealAsync(BfiCatalog.Bfi001, RawCommandIn("Bifrost.Durable.Workflow.Probe", "Planner"), path);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains("Npgsql.NpgsqlCommand");
    }

    /// <summary>The same command is valid in a named owner, and in a document-path file that the exception list names.</summary>
    /// <param name="space">The namespace of the fixture type.</param>
    /// <param name="type">The fixture type.</param>
    /// <param name="path">The repo-relative path of the fixture source.</param>
    [Test]
    [Arguments("Bifrost.Durable.Workflow", "SqlDeliveryAndEmissionStore", "src/Bifrost.Durable/Workflow/Probe.cs")]
    [Arguments("Bifrost.Durable.Workflow.Registry", "ProgramRegistry", "src/Bifrost.Durable/Workflow/Probe.cs")]
    [Arguments("Bifrost.Durable.Workflow.Probe", "Planner", "src/Bifrost.Durable/Workflow/WorkflowActivationStore.cs")]
    public async Task ARawCommandInAnOwnerOrADocumentPathFileIsValid(string space, string type, string path)
    {
        var result = await RunRealAsync(BfiCatalog.Bfi001, RawCommandIn(space, type), path);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>A default typed identity passed to the real wait protocol fails BFI004; an explicit absent claim and a real identity are valid.</summary>
    /// <param name="expression">The call or construction.</param>
    /// <param name="fails">Whether BFI004 must report it.</param>
    [Test]
    [Arguments("WorkflowKernel.WaitInput.Timer(run, WorkflowKernel.TimerInput.Sleep, visit, default(WorkflowKernel.WakeToken))", true)]
    [Arguments("new WorkflowKernel.StepLeaseClaim(default, WorkflowKernel.LeaseId.From(System.Guid.NewGuid()))", true)]
    [Arguments("new WorkflowKernel.CarrierLeaseClaim(default, WorkflowKernel.LeaseId.From(System.Guid.NewGuid()))", true)]
    [Arguments("WorkflowKernel.WaitTarget.Approval(visit, default(WorkflowKernel.WakeToken))", true)]
    [Arguments("WorkflowKernel.WaitInput.Timer(run, WorkflowKernel.TimerInput.Sleep, visit, wakeToken: null)", false)]
    [Arguments("WorkflowKernel.WaitTarget.Approval(visit, WorkflowKernel.WakeToken.From(System.Guid.NewGuid()))", false)]
    public async Task ADefaultIdentityAtTheRealWaitProtocolFails(string expression, bool fails)
    {
        var result = await RunRealAsync(BfiCatalog.Bfi004, $$"""
            using Bifrost.Durable.Workflow.Kernel;

            namespace Probe;

            internal static class Waits
            {
                internal static object Make(WorkflowKernel.RunKey run, WorkflowKernel.VisitId visit) => {{expression}};
            }
            """);

        string[] expected = fails ? [BfiCatalog.Bfi004] : [];
        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo(expected);
    }

    /// <summary>
    /// A swapped pair of typed identities does not compile against the real kernel declarations; the right order is the
    /// control. A step work id in place of the carrier work id of a carrier claim does not compile either.
    /// </summary>
    /// <param name="swapped">The swapped expression.</param>
    /// <param name="control">The same expression in the right order.</param>
    [Test]
    [Arguments("new WorkflowKernel.StepLeaseClaim(lease, work)", "new WorkflowKernel.StepLeaseClaim(work, lease)")]
    [Arguments("new WorkflowKernel.CarrierLeaseClaim(work, lease)", "new WorkflowKernel.CarrierLeaseClaim(WorkflowKernel.CarrierWorkId.From(work.Value), lease)")]
    [Arguments("WorkflowKernel.WaitTarget.Approval(wake, visit)", "WorkflowKernel.WaitTarget.Approval(visit, wake)")]
    [Arguments("WorkflowKernel.WaitInput.Timer(run, WorkflowKernel.TimerInput.Sleep, wake, visit)", "WorkflowKernel.WaitInput.Timer(run, WorkflowKernel.TimerInput.Sleep, visit, wake)")]
    public async Task ASwappedPairOfIdentitiesDoesNotCompile(string swapped, string control)
    {
        static string Source(string expression) => $$"""
            using Bifrost.Durable.Workflow.Kernel;

            namespace Probe;

            internal static class Identities
            {
                internal static object Make(
                    WorkflowKernel.RunKey run, WorkflowKernel.VisitId visit, WorkflowKernel.WorkId work, WorkflowKernel.LeaseId lease, WorkflowKernel.WakeToken wake) =>
                    {{expression}};
            }
            """;

        var bad = await RunRealAsync(BfiCatalog.Bfi004, Source(swapped));
        var good = await RunRealAsync(BfiCatalog.Bfi004, Source(control));

        await Assert.That(bad.CompilerErrors.Select(error => error.Id)).Contains("CS1503");
        await Assert.That(good.CompilerErrors).IsEmpty();
        await Assert.That(good.Ids).IsEmpty();
    }

    /// <summary>A fallback arm over a real closed outcome fails BFI009: the 15 codes, and a result class.</summary>
    /// <param name="body">The switch expression.</param>
    [Test]
    [Arguments("code switch { WorkflowKernel.WaitInputCode.Applied => 1, _ => 0 }")]
    [Arguments("result switch { { Code: WorkflowKernel.WaitInputCode.Applied } => 1, _ => 0 }")]
    [Arguments("failure switch { WorkflowKernel.DecisionFailureOutcome => 1 }")]
    public async Task AFallbackOverARealClosedOutcomeFails(string body)
    {
        var result = await RunRealAsync(BfiCatalog.Bfi009, ClosedConsumer(body));

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi009]);
    }

    /// <summary>
    /// A total switch over the real 15 codes, with one throwing arm for unnamed values, and the required match of a
    /// closed result are valid. The member names come from the real enum, so a new code breaks this control until the
    /// consumer handles it.
    /// </summary>
    [Test]
    public async Task ATotalMatchOverTheRealClosedOutcomesIsValid()
    {
        var codes = Enum.GetNames(Type.GetType("Bifrost.Durable.Workflow.Kernel.WorkflowKernel+WaitInputCode, Bifrost.Durable", throwOnError: true)!);
        string arms = string.Join(", ", codes.Select((name, index) => "WorkflowKernel.WaitInputCode." + name + " => " + index));
        var total = await RunRealAsync(BfiCatalog.Bfi009, ClosedConsumer("code switch { " + arms + ", _ => throw new System.InvalidOperationException() }"));
        var match = await RunRealAsync(BfiCatalog.Bfi009, ClosedConsumer("failure.Match(static _ => 1, static _ => 2, static _ => 3)"));
        var partial = await RunRealAsync(BfiCatalog.Bfi009, ClosedConsumer("code switch { " + string.Join(", ", arms.Split(", ").Skip(1)) + ", _ => throw new System.InvalidOperationException() }"));

        await Assert.That(codes.Length).IsEqualTo(15);
        await Assert.That(total.CompilerErrors).IsEmpty();
        await Assert.That(total.Ids).IsEmpty();
        await Assert.That(match.CompilerErrors).IsEmpty();
        await Assert.That(match.Ids).IsEmpty();
        await Assert.That(partial.Ids).IsEquivalentTo([BfiCatalog.Bfi009]);
    }

    /// <summary>
    /// Task 5.12: BFI001, BFI004, BFI007 and BFI009 are active for <c>Bifrost.Server</c>. BFI001 names the three server
    /// stores as owners, each with its tables, and BFI009 names the lease fence status of the server memo and effect
    /// routes as a closed outcome.
    /// </summary>
    [Test]
    public async Task TheWorkflowPathRulesAreActiveForBifrostServerWithItsStores()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);

        await Assert.That(problems).IsEmpty();
        foreach (var id in new[] { BfiCatalog.Bfi001, BfiCatalog.Bfi004, BfiCatalog.Bfi007, BfiCatalog.Bfi009 })
        {
            await Assert.That(scope!.ActiveFor(id, ServerProject)).IsNotNull().Because(id + " is active for " + ServerProject);
        }

        var tables = RepositoryTables();
        foreach (var owner in ServerOwners)
        {
            await Assert.That(scope!.Rules[BfiCatalog.Bfi001].Restrictions.Single().Owners).Contains(owner);
            await Assert.That(tables[owner]).IsNotEmpty().Because(owner + " owns named tables");
        }

        await Assert.That(scope!.Rules[BfiCatalog.Bfi009].ClosedOutcomes).Contains("Bifrost.Server.LeaseFenceStatus");
        await Assert.That(scope.Rules[BfiCatalog.Bfi001].Restrictions.Single().Owners).DoesNotContain("Bifrost.Server.ServerWorkflowRuntime")
            .Because("the server host of the kernel is not a store; its files that still run SQL are recorded exceptions");
    }

    /// <summary>
    /// Inside <c>Bifrost.Server</c> each recorded exception names one file of <c>ServerWorkflowRuntime</c>, for BFI001
    /// only, with the expiry 4.2.0: the server is the workflow path, so the release cannot carry it. No file of a server
    /// store is exempt.
    /// </summary>
    [Test]
    public async Task TheExceptionsInsideBifrostServerNameOneFileOfTheServerRuntimeAndExpireAtTheRelease()
    {
        using var document = JsonDocument.Parse(File.ReadAllText(RepoRoot.File(ExceptionFile.RelativePath)));
        var inside = document.RootElement.GetProperty("exceptions").EnumerateArray()
            .Where(entry => entry.GetProperty("boundary").GetString()!.StartsWith("src/" + ServerProject + "/", StringComparison.Ordinal))
            .ToList();
        var ownerFiles = OwnerFiles(ServerSources());

        await Assert.That(inside.Count).IsEqualTo(5);
        foreach (var entry in inside)
        {
            string boundary = entry.GetProperty("boundary").GetString()!;
            await Assert.That(boundary).EndsWith(".cs").Because(boundary + " names one file");
            await Assert.That(File.Exists(Path.Combine(RepoRoot.Path, boundary))).IsTrue().Because(boundary + " exists");
            await Assert.That(entry.GetProperty("module").GetString()).IsEqualTo("Bifrost.Server.ServerWorkflowRuntime");
            await Assert.That(ownerFiles).DoesNotContain(boundary).Because(boundary + " declares an owner, and no file of an owner is exempt");
            await Assert.That(entry.GetProperty("rules").EnumerateArray().Select(rule => rule.GetString()!).ToList()).IsEquivalentTo([BfiCatalog.Bfi001]);
            await Assert.That(entry.GetProperty("expires").GetString()).IsEqualTo("4.2.0");
            await Assert.That(entry.GetProperty("compensatingCheck").GetString()).IsNotEmpty();
        }
    }

    /// <summary>
    /// No file of <c>Bifrost.Server</c> that declares no owner writes a kernel table, except the recorded writes of the
    /// server runtime in <see cref="ServerRuntimeKernelWrites"/>.
    /// </summary>
    [Test]
    public async Task ANonOwnerOfTheServerWritesOnlyTheKernelTablesOfItsRecordedFiles()
    {
        var actual = KernelTableWriteProblems(ServerSources());
        var unallowlisted = actual.Except(ServerRuntimeKernelWrites, StringComparer.Ordinal).Select(static p => "unallowlisted: " + p);
        var unused = ServerRuntimeKernelWrites.Except(actual, StringComparer.Ordinal).Select(static p => "unused allowance: " + p);
        var problems = unallowlisted.Concat(unused).ToList();

        await Assert.That(problems).IsEmpty().Because(string.Join("\n", problems));
    }

    /// <summary>Broken control: a new kernel-table write from a recorded runtime file or from another server file is reported.</summary>
    [Test]
    public async Task ANewKernelTableWriteInTheServerIsReported()
    {
        var sources = ServerSources();
        string executor = sources.Keys.Single(file => file.EndsWith(Path.DirectorySeparatorChar + "HttpStepExecutor.cs", StringComparison.Ordinal));
        sources[executor] += "\n// UPDATE bifrost_server.workflow_slot SET depth = 0";
        string programs = sources.Keys.Single(file => file.EndsWith(Path.DirectorySeparatorChar + "ServerWorkflowRuntime.GroupCommit.cs", StringComparison.Ordinal));
        sources[programs] += "\n// DELETE FROM bifrost_server.workflow_run";
        string runtime = sources.Keys.Single(file => file.EndsWith(Path.DirectorySeparatorChar + "ServerWorkflowRuntime.cs", StringComparison.Ordinal));
        sources[runtime] += "\n// UPDATE bifrost_server.workflow_run SET revision = revision + 1";

        var problems = KernelTableWriteProblems(sources).Except(ServerRuntimeKernelWrites, StringComparer.Ordinal).ToList();

        await Assert.That(problems).IsEquivalentTo(
        [
            "src/Bifrost.Server/HttpStepExecutor.cs writes bifrost_server.workflow_slot and declares no owner",
            "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs writes bifrost_server.workflow_run and declares no owner",
            "src/Bifrost.Server/ServerWorkflowRuntime.cs writes bifrost_server.workflow_run (#4) and declares no owner",
        ]);
    }

    /// <summary>
    /// A raw command in a server type that is not a store fails BFI001 against the real scope entry, also in a file of
    /// <c>ServerWorkflowRuntime</c> that the exception list does not name, because the exception is by file.
    /// </summary>
    /// <param name="space">The namespace of the fixture type.</param>
    /// <param name="type">The fixture type.</param>
    /// <param name="path">The repo-relative path of the fixture source.</param>
    [Test]
    [Arguments("Bifrost.Server", "BifrostServerRoutes", "src/Bifrost.Server/Probe.cs")]
    [Arguments("Bifrost.Server", "ServerWorkflowRuntime", "src/Bifrost.Server/ServerWorkflowRuntime.Programs.cs")]
    [Arguments("Bifrost.Server", "ServerWorkflowRuntime", "src/Bifrost.Server/ServerWorkflowRuntime.Kernel.cs")]
    public async Task ARawCommandOutsideTheServerStoresFailsAgainstTheRealDeclarations(string space, string type, string path)
    {
        var result = await RunRealAsync(BfiCatalog.Bfi001, RawCommandIn(space, type), path, ServerProject);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains("Bifrost.Server.ServerStepStore");
    }

    /// <summary>The same command is valid in a server store, and in a recorded file of the server runtime.</summary>
    /// <param name="space">The namespace of the fixture type.</param>
    /// <param name="type">The fixture type.</param>
    /// <param name="path">The repo-relative path of the fixture source.</param>
    [Test]
    [Arguments("Bifrost.Server", "ServerStepStore", "src/Bifrost.Server/Probe.cs")]
    [Arguments("Bifrost.Server", "ServerDeploymentRegistry", "src/Bifrost.Server/Probe.cs")]
    [Arguments("Bifrost.Server", "OperationsStore", "src/Bifrost.Server/Probe.cs")]
    [Arguments("Bifrost.Server", "ServerWorkflowRuntime", "src/Bifrost.Server/ServerWorkflowRuntime.Waits.cs")]
    public async Task ARawCommandInAServerStoreOrARecordedRuntimeFileIsValid(string space, string type, string path)
    {
        var result = await RunRealAsync(BfiCatalog.Bfi001, RawCommandIn(space, type), path, ServerProject);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>A server call that passes a default typed identity to the real wait protocol fails BFI004; an explicit absent claim and a real identity are valid.</summary>
    /// <param name="expression">The call or construction.</param>
    /// <param name="fails">Whether BFI004 must report it.</param>
    [Test]
    [Arguments("WorkflowKernel.WaitInput.Timer(run, WorkflowKernel.TimerInput.Sleep, visit, default(WorkflowKernel.WakeToken))", true)]
    [Arguments("new WorkflowKernel.StepLeaseClaim(default, WorkflowKernel.LeaseId.From(System.Guid.NewGuid()))", true)]
    [Arguments("WorkflowKernel.WaitInput.Timer(run, WorkflowKernel.TimerInput.Sleep, visit, wakeToken: null)", false)]
    [Arguments("WorkflowKernel.WaitTarget.Approval(visit, WorkflowKernel.WakeToken.From(System.Guid.NewGuid()))", false)]
    public async Task ADefaultIdentityFromTheServerAtTheRealWaitProtocolFails(string expression, bool fails)
    {
        var result = await RunRealAsync(BfiCatalog.Bfi004, $$"""
            using Bifrost.Durable.Workflow.Kernel;

            namespace Bifrost.Server;

            internal static class ServerWaits
            {
                internal static object Make(WorkflowKernel.RunKey run, WorkflowKernel.VisitId visit) => {{expression}};
            }
            """, "src/Bifrost.Server/Probe.cs", ServerProject);

        string[] expected = fails ? [BfiCatalog.Bfi004] : [];
        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo(expected);
    }

    /// <summary>
    /// A server successor matrix over the real position catalog is valid when it reaches every position. One that leaves
    /// a position unreached, and a position declared outside a catalog, fail BFI007. The names come from the real
    /// catalog, so a new position breaks the valid control until the matrix names it.
    /// </summary>
    [Test]
    public async Task AServerSuccessorMatrixOverTheRealCatalogIsCheckedByBfi007()
    {
        var positions = Enum.GetNames(Type.GetType("Bifrost.Durable.Workflow.WorkflowDurablePosition, Bifrost.Durable", throwOnError: true)!);
        static string Matrix(IEnumerable<string> names, string extra) => $$"""
            using Bifrost.Conventions;
            using Bifrost.Durable.Workflow;

            namespace Bifrost.Server;

            [DurableSuccessorMatrix(typeof(WorkflowDurablePosition))]
            internal enum ServerHandOff
            {
                {{string.Join(",\n    ", names.Select(name => "[DurableSuccessor(WorkflowDurablePosition." + name + ")] To" + name))}},
            }

            internal enum ServerStray
            {
                {{extra}}
            }
            """;

        var valid = await RunRealAsync(BfiCatalog.Bfi007, Matrix(positions, "None,"), "src/Bifrost.Server/Probe.cs", ServerProject);
        var unreached = await RunRealAsync(BfiCatalog.Bfi007, Matrix(positions.Skip(1), "None,"), "src/Bifrost.Server/Probe.cs", ServerProject);
        var stray = await RunRealAsync(BfiCatalog.Bfi007, Matrix(positions, "[DurablePosition(Evidence = typeof(string))] Parked,"), "src/Bifrost.Server/Probe.cs", ServerProject);

        await Assert.That(valid.CompilerErrors).IsEmpty();
        await Assert.That(valid.Ids).IsEmpty();
        await Assert.That(unreached.CompilerErrors).IsEmpty();
        await Assert.That(unreached.Ids).IsEquivalentTo([BfiCatalog.Bfi007]);
        await Assert.That(unreached.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains(positions[0]);
        await Assert.That(stray.CompilerErrors).IsEmpty();
        await Assert.That(stray.Ids).IsEquivalentTo([BfiCatalog.Bfi007]);
    }

    /// <summary>
    /// A fallback arm over the server's lease fence status fails BFI009; a total match with one throwing arm for unnamed
    /// values is valid. The member names come from the real enum, so a new status breaks the valid control until the
    /// consumer handles it, as it breaks each route of the server.
    /// </summary>
    [Test]
    public async Task AFallbackOverTheServerLeaseFenceStatusFails()
    {
        var names = Enum.GetNames(Type.GetType("Bifrost.Server.LeaseFenceStatus, Bifrost.Server", throwOnError: true)!);
        static string Consumer(string body) => $$"""
            namespace Bifrost.Server;

            internal static class FenceRoutes
            {
                internal static int Status(LeaseFenceStatus status) => {{body}};
            }
            """;
        string arms = string.Join(", ", names.Select((name, index) => "LeaseFenceStatus." + name + " => " + index));

        var fallback = await RunRealAsync(BfiCatalog.Bfi009, Consumer("status switch { LeaseFenceStatus.Applied => 200, LeaseFenceStatus.Unauthorized => 401, LeaseFenceStatus.Forbidden => 403, _ => 409 }"), "src/Bifrost.Server/Probe.cs", ServerProject);
        var total = await RunRealAsync(BfiCatalog.Bfi009, Consumer("status switch { " + arms + ", _ => throw new System.Diagnostics.UnreachableException() }"), "src/Bifrost.Server/Probe.cs", ServerProject);
        var kernel = await RunRealAsync(BfiCatalog.Bfi009, ClosedConsumer("code switch { WorkflowKernel.WaitInputCode.Applied => 1, _ => 0 }"), "src/Bifrost.Server/Probe.cs", ServerProject);

        await Assert.That(names).IsEquivalentTo(["Applied", "Unauthorized", "Forbidden", "StaleLease"]);
        await Assert.That(fallback.CompilerErrors).IsEmpty();
        await Assert.That(fallback.Ids).IsEquivalentTo([BfiCatalog.Bfi009]);
        await Assert.That(total.CompilerErrors).IsEmpty();
        await Assert.That(total.Ids).IsEmpty();
        await Assert.That(kernel.Ids).IsEquivalentTo([BfiCatalog.Bfi009]);
    }

    /// <summary>The fixture assembly name: <c>Bifrost.Durable</c> lets it see its internal declarations.</summary>
    private const string FixtureAssembly = "Bifrost.Durable.Tests";

    private const string DurableProject = "Bifrost.Durable";

    private const string ServerProject = "Bifrost.Server";

    /// <summary>
    /// The fixture assembly name of the server fixtures: both <c>Bifrost.Durable</c> and <c>Bifrost.Server</c> grant it
    /// their internals, as they grant them to <c>Bifrost.Server</c> itself, so a fixture sees the kernel declarations and
    /// the server declarations that the server code uses.
    /// </summary>
    private const string ServerFixtureAssembly = "BifrostServerBench";

    /// <summary>The owners that task 5.12 adds for <c>Bifrost.Server</c>: the memo and effect store, the deployment catalog and the operations store.</summary>
    private static readonly string[] ServerOwners =
    [
        "Bifrost.Server.ServerStepStore",
        "Bifrost.Server.ServerDeploymentRegistry",
        "Bifrost.Server.OperationsStore",
    ];

    /// <summary>
    /// The kernel-table writes that the recorded files of <c>ServerWorkflowRuntime</c> still make (EX-116 to EX-120). The
    /// list can only shrink: a new write, in these files or in any other file of <c>Bifrost.Server</c>, fails.
    /// </summary>
    private static readonly string[] ServerRuntimeKernelWrites =
    [
        "src/Bifrost.Server/ServerWorkflowRuntime.cs writes bifrost_allocation.intent and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs writes bifrost_server.workflow_run and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs writes bifrost_server.workflow_run (#2) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs writes bifrost_server.workflow_run (#3) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs writes bifrost_allocation.intent and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs writes bifrost_allocation.intent (#2) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs writes bifrost_server.workflow_queue and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs writes bifrost_server.workflow_run and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs writes bifrost_server.workflow_run (#2) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs writes bifrost_server.workflow_run (#3) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs writes bifrost_allocation.intent and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs writes bifrost_allocation.intent (#2) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs writes bifrost_allocation.intent (#3) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs writes bifrost_allocation.intent (#4) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs writes bifrost_server.workflow_run and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs writes bifrost_server.workflow_run (#2) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs writes bifrost_server.workflow_run (#3) and declares no owner",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs writes bifrost_server.workflow_run (#4) and declares no owner",
    ];

    private static readonly Regex TableToken = new(@"\bbifrost_[a-z_]+\.[a-z_0-9]+\b", RegexOptions.CultureInvariant);

    /// <summary>The owners of the workflow tables that task 3.13 names: kernel, wait inputs, registry, terminal relay, deadline sweeper, carrier lease.</summary>
    private static readonly string[] WorkflowOwners =
    [
        "Bifrost.Durable.Workflow.Kernel.WorkflowKernel",
        "Bifrost.Durable.Workflow.Kernel.WorkflowKernel`2",
        "Bifrost.Durable.Workflow.EmbeddedWorkflowKernelStore",
        "Bifrost.Durable.Workflow.Registry.ProgramRegistry",
        "Bifrost.Durable.Workflow.SqlDeliveryAndEmissionStore",
        "Bifrost.Durable.Workflow.WorkflowPendingDeadlineSweeper",
        "Bifrost.Durable.Workflow.DirectStepExecutionService",
    ];

    /// <summary>
    /// The files of types that are not owners and that write <c>bifrost_allocation.intent</c>: the allocator, the dispatcher
    /// drain, the supervisor and the recovery control of the second stack. Each is a recorded exception of BFI001.
    /// </summary>
    private static readonly string[] IntentWriterFiles =
    [
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.FusedWorkflow.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Outcomes.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Supervision.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.WorkflowPending.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.WorkStop.cs",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.Drain.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.Operations.cs",
        "src/Bifrost.Durable/Workflow/WorkflowRecoveryControl.cs",
    ];

    private static readonly Regex KernelTableWrite = new(
        @"\b(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(bifrost_server\.workflow_(?:run|queue|slot)|bifrost_allocation\.intent)\b",
        RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);

    /// <summary>The types of the document path that task 4.4 deletes.</summary>
    private static readonly string[] DocumentPathModules =
    [
        "Bifrost.Durable.Workflow.DurableCoordinator",
        "Bifrost.Durable.Workflow.DurableRecordStore",
        "Bifrost.Durable.Workflow.WorkflowActivationStore",
    ];

    private static string RawCommandIn(string space, string type) => $$"""
        namespace {{space}}
        {
            internal static partial class {{type}}
            {
                internal static object Raw(Npgsql.NpgsqlConnection connection) => new Npgsql.NpgsqlCommand("SELECT 1", connection);
            }
        }
        """;

    private static string ClosedConsumer(string body) => $$"""
        using Bifrost.Durable.Workflow.Kernel;

        namespace Probe;

        internal static class Consumer
        {
            internal static int Use(WorkflowKernel.WaitInputCode code, WorkflowKernel.WaitInputResult result, WorkflowKernel.DecisionFailureOutcome failure) =>
                {{body}};
        }
        """;

    /// <summary>
    /// Compiles a fixture against the real <c>Bifrost.Durable</c> assembly, under the real scope entry of one rule and
    /// the real exception list. Only the project of the entry changes, to the fixture assembly.
    /// </summary>
    private static async Task<FixtureResult> RunRealAsync(string ruleId, string source, string path = "src/Bifrost.Durable/Workflow/Probe.cs", string project = DurableProject)
    {
        string assembly = project == ServerProject ? ServerFixtureAssembly : FixtureAssembly;
        var rule = JsonNode.Parse(RepositoryScope.Text)!["rules"]![ruleId]!.AsObject();
        await Assert.That(rule["projects"]!.AsArray().Select(name => name!.GetValue<string>())).Contains(project);
        var entry = (JsonObject)rule.DeepClone();
        entry["projects"] = new JsonArray(assembly);
        var scope = new JsonObject { ["rules"] = new JsonObject { [ruleId] = entry } }.ToJsonString();
        return await AnalyzerHarness.RunAsync(
            source,
            scope,
            exceptions: File.ReadAllText(RepoRoot.File(ExceptionFile.RelativePath)),
            sourcePath: path,
            assemblyName: assembly,
            productReferences: true);
    }

    private static Dictionary<string, IReadOnlyList<string>> RepositoryTables()
    {
        var restriction = JsonNode.Parse(RepositoryScope.Text)!["rules"]![BfiCatalog.Bfi001]!["restrictions"]!.AsArray().Single()!;
        return restriction["tables"]!.AsObject().ToDictionary(
            pair => pair.Key,
            pair => (IReadOnlyList<string>)pair.Value!.AsArray().Select(name => name!.GetValue<string>()).ToList(),
            StringComparer.Ordinal);
    }

    private static Dictionary<string, string> DurableSources() => Sources(DurableProject);

    private static Dictionary<string, string> ServerSources() => Sources(ServerProject);

    private static Dictionary<string, string> WorkflowPathSources() =>
        DurableSources().Concat(ServerSources()).ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);

    private static Dictionary<string, string> Sources(string project) =>
        Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src", project), "*.cs", SearchOption.AllDirectories)
            .Where(file => !file.Split(Path.DirectorySeparatorChar).Any(part => part is "bin" or "obj"))
            .ToDictionary(file => file, File.ReadAllText, StringComparer.Ordinal);

    /// <summary>Gives the repo-relative paths of the files that declare an owner of BFI001 in its namespace.</summary>
    private static HashSet<string> OwnerFiles(IReadOnlyDictionary<string, string> sources) =>
        WorkflowOwners.Concat(ServerOwners).SelectMany(owner => FilesDeclaring(owner, sources)).Select(Relative).ToHashSet(StringComparer.Ordinal);

    /// <summary>
    /// Lists each file of <c>Bifrost.Durable</c> that writes a kernel table and declares no owner. A write to
    /// <c>bifrost_allocation.intent</c> is allowed in the files of <see cref="IntentWriterFiles"/>.
    /// </summary>
    private static List<string> KernelTableWriteProblems(IReadOnlyDictionary<string, string> sources)
    {
        var owners = OwnerFiles(sources);
        var problems = new List<string>();
        var observedIntentWriters = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (file, text) in sources.OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            string relative = Relative(file);
            if (owners.Contains(relative))
            {
                continue;
            }

            var countsByTable = new SortedDictionary<string, int>(StringComparer.Ordinal);
            foreach (Match match in KernelTableWrite.Matches(text))
            {
                string table = match.Groups[1].Value.ToLowerInvariant();
                if (table == "bifrost_allocation.intent" && IntentWriterFiles.Contains(relative, StringComparer.Ordinal))
                {
                    observedIntentWriters.Add(relative);
                    continue;
                }

                countsByTable.TryGetValue(table, out int count);
                countsByTable[table] = count + 1;
            }

            foreach (var (table, count) in countsByTable)
            {
                for (int ordinal = 1; ordinal <= count; ordinal++)
                {
                    string suffix = ordinal == 1
                        ? string.Empty
                        : " (#" + ordinal.ToString(System.Globalization.CultureInfo.InvariantCulture) + ")";
                    problems.Add(relative + " writes " + table + suffix + " and declares no owner");
                }
            }
        }

        if (sources.Keys.Any(file => Relative(file).StartsWith("src/" + DurableProject + "/", StringComparison.Ordinal)))
        {
            foreach (string stale in IntentWriterFiles.Except(observedIntentWriters, StringComparer.Ordinal).Order(StringComparer.Ordinal))
            {
                problems.Add(stale + " is listed in IntentWriterFiles, and writes no bifrost_allocation.intent");
            }
        }

        return problems;
    }

    private static string Relative(string file) => Path.GetRelativePath(RepoRoot.Path, file).Replace(Path.DirectorySeparatorChar, '/');

    private static IEnumerable<string> FilesDeclaring(string owner, IReadOnlyDictionary<string, string> sources)
    {
        int dot = owner.LastIndexOf('.');
        string space = owner[..dot];
        string name = owner[(dot + 1)..];
        bool generic = name.Contains('`', StringComparison.Ordinal);
        string simple = generic ? name[..name.IndexOf('`', StringComparison.Ordinal)] : name;
        var declaration = new Regex(@"\b(class|record|struct|interface)\s+" + Regex.Escape(simple) + (generic ? "<" : @"(?![<\w])"), RegexOptions.CultureInvariant);
        var inSpace = new Regex(@"\bnamespace\s+" + Regex.Escape(space) + @"\s*[;{]", RegexOptions.CultureInvariant);
        return sources.Where(pair => declaration.IsMatch(pair.Value) && inSpace.IsMatch(pair.Value)).Select(pair => pair.Key);
    }

    /// <summary>
    /// Compares the tables of each owner with its source: the files that declare the owner type in its namespace. A
    /// generic owner such as <c>WorkflowKernel`2</c> is matched by its generic declaration only.
    /// </summary>
    private static List<string> TableProblems(IReadOnlyDictionary<string, IReadOnlyList<string>> tables, IReadOnlyDictionary<string, string> sources)
    {
        var problems = new List<string>();
        foreach (var (owner, listed) in tables.OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            int dot = owner.LastIndexOf('.');
            string space = owner[..dot];
            string name = owner[(dot + 1)..];
            bool generic = name.Contains('`', StringComparison.Ordinal);
            string simple = generic ? name[..name.IndexOf('`', StringComparison.Ordinal)] : name;
            var declaration = new Regex(@"\b(class|record|struct|interface)\s+" + Regex.Escape(simple) + (generic ? "<" : @"(?![<\w])"), RegexOptions.CultureInvariant);
            var inSpace = new Regex(@"\bnamespace\s+" + Regex.Escape(space) + @"\s*[;{]", RegexOptions.CultureInvariant);
            var files = sources.Values.Where(text => declaration.IsMatch(text) && inSpace.IsMatch(text)).ToList();
            if (files.Count == 0)
            {
                problems.Add(owner + " is declared by no source file of " + DurableProject + " or " + ServerProject);
                continue;
            }

            var named = files.SelectMany(text => TableToken.Matches(text).Select(match => match.Value)).ToHashSet(StringComparer.Ordinal);
            problems.AddRange(named.Except(listed, StringComparer.Ordinal).Order(StringComparer.Ordinal)
                .Select(table => owner + " names " + table + " in its source, and the scope file does not list it"));
            problems.AddRange(listed.Except(named, StringComparer.Ordinal).Order(StringComparer.Ordinal)
                .Select(table => owner + " lists " + table + ", which its source does not name"));
        }

        return problems;
    }
}
