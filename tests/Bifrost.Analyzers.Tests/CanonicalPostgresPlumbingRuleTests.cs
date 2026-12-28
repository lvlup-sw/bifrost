// =============================================================================
// <copyright file="CanonicalPostgresPlumbingRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json.Nodes;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Rules;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// BFI020 (U-21) and the two tightenings that it carries, reported as BFI011 and BFI001. Each ban has a fixture that
/// fails, with the id, the line and the entry point of the message, a neighbouring fixture that is valid, and a
/// fixture of its owner. The fixtures compile against the real Npgsql of the test host. The last group runs the code
/// that the plan cites as the bug of each ban, and the real primitives of <c>src/Shared/Postgres</c>, under the real
/// block of the repository scope file.
/// </summary>
public sealed class CanonicalPostgresPlumbingRuleTests
{
    private const string Usings = """
        using System;
        using System.Data;
        using System.Data.Common;
        using System.Threading;
        using System.Threading.Tasks;
        using Npgsql;
        using NpgsqlTypes;

        """;

    /// <summary>The owners of the fixtures: one type for each list, so a test shows which list grants what.</summary>
    private const string FixtureLists = """
        "lists": {
          "retryOwners": ["Fixture.Owners.Retry"],
          "retryGates": ["Fixture.Owners.Retry.ShouldRetry"],
          "commitOwners": ["Fixture.Owners.Commits"],
          "dataSourceOwners": ["Fixture.Owners.DataSources"],
          "arrayOwners": ["Fixture.Owners.Params"],
          "nullCheckOwners": ["Fixture.Owners.Rows"],
          "identifierTypes": ["Fixture.Owners.Quoted", "Fixture.Owners.Qualified"],
          "connectionOwners": ["Fixture.Owners.Connections"],
          "notificationOwners": ["Fixture.Owners.Notifications"]
        }
        """;

    private const string RetryEntry = "PostgresTransientRetry.Start with 'catch (Exception ex) when (retry.ShouldRetry(ex, transaction))'";

    private const string RetryOwner = """
        namespace Fixture.Owners
        {
            public struct Retry
            {
                public static bool IsTransientFault(Exception fault) => fault is TimeoutException;

                public bool ShouldRetry(Exception fault) => IsTransientFault(fault);
            }
        }

        """;

    private const string IdentifierTypes = """
        namespace Fixture.Owners
        {
            public readonly record struct Quoted(string Sql)
            {
                public static Quoted Of(string name) => new("\"" + name.Replace("\"", "\"\"") + "\"");

                public override string ToString() => this.Sql;
            }

            public readonly record struct Qualified(Quoted Schema, Quoted Name)
            {
                public override string ToString() => this.Schema.Sql + "." + this.Name.Sql;
            }
        }

        """;

    private static readonly string[] SharedPostgresDependencies =
    [
        "src/Shared/BifrostTransport/RetryTiming.cs",
        "src/Shared/Buffers/PooledLeaseToken.cs",
        "src/Shared/Concurrency/DeadlineScope.cs",
        "src/Shared/Concurrency/TrackedLoopOwner.cs",
        "src/Bifrost.Durable/Concurrency/PoolReentrancyDetector.cs",
    ];

    private static readonly string[] SourceRoots = ["src", "tests", "samples", "verification", "benchmarks", "eng", "scripts", "templates"];

    private static readonly string[] Namespaces = ["Bifrost.Postgres", "Bifrost.Schema.Postgres"];

    /// <summary>The projects that do not load the analyzer, so no scope can name them: the package and template consumers.</summary>
    private static readonly HashSet<string> RingFourProjects = new(StringComparer.Ordinal) { "ExternalSchedulersBench", "Consumer", "QueueConsumer", "Basileus.Smoke.Tests" };

    private static readonly EnumerationOptions SearchOptions = new() { RecurseSubdirectories = true, AttributesToSkip = FileAttributes.ReparsePoint };

    private static string FixtureScope => AnalyzerHarness.Scope(BfiCatalog.Bfi020, FixtureLists);

    [Test]
    [Arguments("catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.DeadlockDetected && attempt < 3) { await Task.Delay(1, ct); }", "Npgsql.PostgresException")]
    [Arguments("catch (PostgresException) { continue; }", "Npgsql.PostgresException")]
    [Arguments("catch (NpgsqlException ex) when (ex.IsTransient) { }", "Npgsql.NpgsqlException")]
    [Arguments("catch (DbException ex) when (ex.IsTransient) { }", "System.Data.Common.DbException")]
    [Arguments("catch (Exception ex) when (ex is PostgresException { SqlState: \"40001\" }) { }", "Npgsql.PostgresException")]
    [Arguments("catch (Exception ex) when (ex is NpgsqlException) { attempt++; }", "Npgsql.NpgsqlException")]
    [Arguments("catch (Exception ex) { if (ex is PostgresException pg && pg.SqlState == \"40P01\") { continue; } throw; }", "Npgsql.PostgresException")]
    [Arguments("catch (Exception ex) { if (((NpgsqlException)ex).IsTransient) { continue; } throw; }", "Npgsql.NpgsqlException")]
    public async Task ACatchOfAPostgresFaultThatLetsALoopRunAgainFails(string clause, string fault)
    {
        var run = await RunAsync($$"""
            namespace Fixture;

            public static class Caller
            {
                public static async Task<int> RunAsync(NpgsqlCommand command, CancellationToken ct)
                {
                    for (var attempt = 0; ; attempt++)
                    {
                        try
                        {
                            return await command.ExecuteNonQueryAsync(ct);
                        }
                        {{clause}}
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf(clause));
        await Assert.That(run.Findings[0].Message).Contains("'retry loop over " + fault + "' is raw Postgres plumbing in Fixture.Caller.RunAsync");
        await Assert.That(run.Findings[0].Message).Contains(RetryEntry);
    }

    [Test]
    public async Task ForwardedExceptionClassifiersAreCheckedAcrossCycles()
    {
        var run = await RunAsync("""
            namespace Fixture;
            public static class Caller
            {
                private static bool First(Exception error) => Second(error);
                private static bool Second(Exception error) => First(error) || Classify(error);
                private static bool Classify(Exception error) => error is PostgresException { SqlState: "40001" };
                private static bool Other(Exception error) => Other(error);

                public static void Run()
                {
                    while (true)
                    {
                        try { return; }
                        catch (Exception ex) when (First(ex)) { continue; }
                        catch (Exception ex) when (Other(ex)) { continue; }
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Single().Message).Contains("'retry loop over Npgsql.PostgresException'");
    }

    /// <summary>Each loop kind counts, and a <c>break</c> that only leaves a <c>switch</c> does not leave the loop.</summary>
    /// <param name="open">The loop header and the statements before the <c>try</c>.</param>
    /// <param name="close">The statements after the catch.</param>
    /// <param name="clause">The catch clause.</param>
    [Test]
    [Arguments("while (true) {", "}", "catch (PostgresException) { }")]
    [Arguments("do {", "} while (left-- > 0);", "catch (PostgresException) { }")]
    [Arguments("foreach (var item in new[] { 1, 2 }) {", "}", "catch (PostgresException) { }")]
    [Arguments("await foreach (var item in Items()) {", "}", "catch (PostgresException) { }")]
    [Arguments("while (true) { switch (left) { default:", "break; } }", "catch (PostgresException) { break; }")]
    [Arguments("while (true) { try {", "} finally { left--; } }", "catch (PostgresException) { }")]
    public async Task EachLoopKindAroundAPostgresCatchFails(string open, string close, string clause)
    {
        var run = await RunAsync($$"""
            namespace Fixture;

            public static class Caller
            {
                public static async Task RunAsync(NpgsqlCommand command, int left)
                {
                    {{open}}
                        try
                        {
                            await command.ExecuteNonQueryAsync();
                        }
                        {{clause}}
                    {{close}}
                }

                private static async System.Collections.Generic.IAsyncEnumerable<int> Items()
                {
                    await Task.Yield();
                    yield return 1;
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf(clause));
    }

    /// <summary>
    /// The neighbours of the retry loop: the same catch outside a loop, a catch that always leaves the loop, a catch of
    /// another fault, a catch in another callable than the loop, and a catch behind the declared retry gate.
    /// </summary>
    /// <param name="body">The body of the method.</param>
    [Test]
    [Arguments("try { await command.ExecuteNonQueryAsync(ct); } catch (PostgresException ex) when (ex.SqlState == \"40P01\") { await Task.Delay(1, ct); }")]
    [Arguments("while (true) { try { await command.ExecuteNonQueryAsync(ct); return; } catch (PostgresException ex) { throw new InvalidOperationException(ex.MessageText, ex); } }")]
    [Arguments("while (true) { try { await command.ExecuteNonQueryAsync(ct); } catch (PostgresException) { return; } }")]
    [Arguments("while (true) { try { await command.ExecuteNonQueryAsync(ct); } catch (NpgsqlException) { break; } }")]
    [Arguments("while (true) { try { await command.ExecuteNonQueryAsync(ct); return; } catch (TimeoutException) { } }")]
    [Arguments("while (true) { try { await command.ExecuteNonQueryAsync(ct); return; } catch (Exception ex) { Console.WriteLine(ex.Message); } }")]
    [Arguments("while (true) { try { await command.ExecuteNonQueryAsync(ct); return; } catch (Exception ex) when (ex is PostgresException) { throw; } catch (Exception) { } }")]
    [Arguments("while (true) { Func<Task> once = async () => { try { await command.ExecuteNonQueryAsync(ct); } catch (PostgresException) { } }; await once(); return; }")]
    [Arguments("while (true) { await Once(); return; async Task Once() { try { await command.ExecuteNonQueryAsync(ct); } catch (PostgresException) { } } }")]
    [Arguments("var retry = new Fixture.Owners.Retry(); while (true) { try { await command.ExecuteNonQueryAsync(ct); return; } catch (PostgresException ex) when (retry.ShouldRetry(ex)) { await Task.Yield(); } }")]
    [Arguments("var retry = new Fixture.Owners.Retry(); for (var attempt = 0; ; attempt++) { try { await command.ExecuteNonQueryAsync(ct); return; } catch (NpgsqlException ex) when (attempt < 3 && (retry.ShouldRetry(ex))) { } }")]
    public async Task ACatchThatIsNotAnUngatedRetryOfAPostgresFaultIsValid(string body)
    {
        var run = await RunAsync(RetryOwner + $$"""
            namespace Fixture
            {
                public static class Caller
                {
                    public static async Task RunAsync(NpgsqlCommand command, CancellationToken ct)
                    {
                        {{body}}
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEmpty();
    }

    /// <summary>The gate must hold for the catch to run: beside <c>||</c>, negated or in the block it does not.</summary>
    /// <param name="clause">The catch clause.</param>
    [Test]
    [Arguments("catch (PostgresException ex) when (retry.ShouldRetry(ex) || ex.IsTransient) { }")]
    [Arguments("catch (PostgresException ex) when (!retry.ShouldRetry(ex)) { }")]
    [Arguments("catch (PostgresException ex) { if (!retry.ShouldRetry(ex)) { throw; } }")]
    [Arguments("catch (PostgresException ex) when (Fixture.Owners.Retry.IsTransientFault(ex)) { }")]
    [Arguments("catch (PostgresException ex) when (other.ShouldRetry(ex)) { }")]
    public async Task ARetryThatTheGateDoesNotGuardFails(string clause)
    {
        var run = await RunAsync(RetryOwner + $$"""
            namespace Fixture
            {
                public sealed class Other { public bool ShouldRetry(Exception fault) => true; }

                public static class Caller
                {
                    public static async Task RunAsync(NpgsqlCommand command, Fixture.Owners.Retry retry, Other other)
                    {
                        while (true)
                        {
                            try
                            {
                                await command.ExecuteNonQueryAsync();
                                return;
                            }
                            {{clause}}
                        }
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf(clause));
    }

    [Test]
    public async Task ARetryLoopInItsOwnerIsValidAndInAnotherOwnerFails()
    {
        const string Loop = """
            while (true) { try { await command.ExecuteNonQueryAsync(); return; } catch (PostgresException ex) when (ex.SqlState == "40001") { } }
            """;
        var run = await RunAsync($$"""
            namespace Fixture.Owners
            {
                public struct Retry
                {
                    public static async Task RunAsync(NpgsqlCommand command) { {{Loop}} }

                    private sealed class Nested
                    {
                        public static async Task RunAsync(NpgsqlCommand command) { {{Loop}} }
                    }
                }

                public static class Commits
                {
                    public static async Task DrainAsync(NpgsqlCommand command) { {{Loop}} }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Message).Contains("in Fixture.Owners.Commits.DrainAsync");
    }

    [Test]
    public async Task ADirectCommitFailsAndItsNeighboursAreValid()
    {
        var run = await RunAsync("""
            namespace Fixture;

            public sealed class LedgerTransaction { public void Commit() { } public Task CommitAsync() => Task.CompletedTask; }

            public static class Caller
            {
                public static async Task RunAsync(NpgsqlTransaction tx, DbTransaction ado, IDbTransaction old, LedgerTransaction ledger, CancellationToken ct)
                {
                    await tx.SaveAsync("before", ct);
                    await tx.CommitAsync(ct);
                    tx.Commit();
                    await ado.CommitAsync(ct);
                    old.Commit();
                    Func<CancellationToken, Task> later = tx.CommitAsync;
                    await tx.RollbackAsync(ct);
                    ledger.Commit();
                    await ledger.CommitAsync();
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("await tx.CommitAsync(ct);"),
            run.LineOf("tx.Commit();"),
            run.LineOf("await ado.CommitAsync(ct);"),
            run.LineOf("old.Commit();"),
            run.LineOf("later = tx.CommitAsync;"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'NpgsqlTransaction.CommitAsync' is raw Postgres plumbing in Fixture.Caller.RunAsync");
        await Assert.That(run.Findings[0].Message).Contains("use FencedCommit.CommitAsync or FencedCommit.TryCommitAsync on the ScopedPgTransaction of WorkflowConnectionScope.BeginRepeatableAttemptAsync instead");
        await Assert.That(run.Findings[2].Message).Contains("'DbTransaction.CommitAsync'");
        await Assert.That(run.Findings[3].Message).Contains("'IDbTransaction.Commit'");
    }

    [Test]
    public async Task ACommitInADeclaredCommitOwnerIsValidAndInAnotherOwnerFails()
    {
        var run = await RunAsync("""
            namespace Fixture.Owners
            {
                public static class Commits
                {
                    public static Task CommitAsync(NpgsqlTransaction tx, CancellationToken ct) => tx.CommitAsync(ct);

                    private sealed class Box
                    {
                        public static void Commit(NpgsqlTransaction tx) => tx.Commit();
                    }
                }

                public struct Retry
                {
                    public static Task FinishAsync(NpgsqlTransaction tx) => tx.CommitAsync();
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf("FinishAsync"));
        await Assert.That(run.Findings[0].Message).Contains("in Fixture.Owners.Retry.FinishAsync");
    }

    [Test]
    public async Task ARawDataSourceFailsAndTheConfigurationOfABuilderIsValid()
    {
        var run = await RunAsync("""
            namespace Fixture;

            public static class Caller
            {
                public static NpgsqlDataSource Built(string text)
                {
                    var builder = new NpgsqlDataSourceBuilder(text);
                    builder.ConnectionStringBuilder.Pooling = false;
                    return builder.Build();
                }

                public static NpgsqlDataSource Slim(string text) => new NpgsqlSlimDataSourceBuilder(text).Build();

                public static NpgsqlDataSource Created(string text) => NpgsqlDataSource.Create(text);

                public static void Configure(NpgsqlDataSourceBuilder builder)
                {
                    builder.EnableParameterLogging();
                    builder.ConnectionStringBuilder.NoResetOnClose = true;
                }

                public static string Text(string text) => new NpgsqlConnectionStringBuilder(text) { Pooling = false }.ConnectionString;
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("var builder = new NpgsqlDataSourceBuilder(text);"),
            run.LineOf("return builder.Build();"),
            run.LineOf("Slim(string text)"),
            run.LineOf("Slim(string text)"),
            run.LineOf("NpgsqlDataSource.Create(text);"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'new NpgsqlDataSourceBuilder' is raw Postgres plumbing in Fixture.Caller.Built");
        await Assert.That(run.Findings[0].Message).Contains("use BifrostNpgsqlDataSourceDefaults.CreatePooled or BifrostNpgsqlDataSourceDefaults.CreateDedicated instead");
        await Assert.That(run.Findings[1].Message).Contains("'NpgsqlDataSourceBuilder.Build'");
        await Assert.That(run.Findings[4].Message).Contains("'NpgsqlDataSource.Create'");
    }

    [Test]
    public async Task ADataSourceInItsOwnerIsValid()
    {
        var run = await RunAsync("""
            namespace Fixture.Owners
            {
                public static class DataSources
                {
                    public static NpgsqlDataSource CreatePooled(string text, Action<NpgsqlDataSourceBuilder>? configure = null)
                    {
                        var builder = new NpgsqlDataSourceBuilder(text);
                        configure?.Invoke(builder);
                        return builder.Build();
                    }

                    public static NpgsqlDataSource Plain(string text) => NpgsqlDataSource.Create(text);
                }
            }

            namespace Fixture
            {
                public static class Caller
                {
                    public static NpgsqlDataSource Open(string text) =>
                        Fixture.Owners.DataSources.CreatePooled(text, static builder => builder.EnableParameterLogging());
                }
            }
            """);

        await Assert.That(run.Ids).IsEmpty();
    }

    /// <summary>No list names an owner of the command builder, so it fails in every type, the owners of the other bans included.</summary>
    [Test]
    public async Task ACommandBuilderFailsInEveryType()
    {
        var run = await RunAsync("""
            namespace Fixture
            {
                public static class Caller
                {
                    public static string Quote(string name) => new NpgsqlCommandBuilder().QuoteIdentifier(name);

                    public static NpgsqlCommand Plain() => new NpgsqlCommand("SELECT 1");
                }
            }

            namespace Fixture.Owners
            {
                public static class Params
                {
                    public static string Quote(string name)
                    {
                        NpgsqlCommandBuilder builder = new();
                        return builder.QuoteIdentifier(name);
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf("new NpgsqlCommandBuilder().QuoteIdentifier(name);"));
        await Assert.That(run.Findings[1].Line).IsEqualTo(run.LineOf("NpgsqlCommandBuilder builder = new();"));
        await Assert.That(run.Findings[0].Message).Contains("'new NpgsqlCommandBuilder' is raw Postgres plumbing in Fixture.Caller.Quote");
        await Assert.That(run.Findings[0].Message).Contains("use PgIdentifier.Quote, PgIdentifier.Qualify or PgIdentifier.RequireSimpleAscii for an identifier");
    }

    [Test]
    public async Task TheArrayFlagFailsAndAScalarTypeIsValid()
    {
        var run = await RunAsync("""
            namespace Fixture;

            public enum Shape { Scalar, Array }

            public static class Caller
            {
                public static void Bind(NpgsqlCommand command, long[] ids, NpgsqlDbType element)
                {
                    command.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = ids });
                    var dynamic = NpgsqlDbType.Array | element;
                    var hidden = (NpgsqlDbType)(int.MinValue | 19);
                    var scalar = NpgsqlDbType.Bigint;
                    var known = (NpgsqlDbType)19;
                    var shape = Shape.Array;
                    Console.WriteLine($"{dynamic}{hidden}{scalar}{known}{shape}");
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("NpgsqlDbType.Array | NpgsqlDbType.Bigint"),
            run.LineOf("NpgsqlDbType.Array | element"),
            run.LineOf("(NpgsqlDbType)(int.MinValue | 19)"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'NpgsqlDbType.Array' is raw Postgres plumbing in Fixture.Caller.Bind");
        await Assert.That(run.Findings[0].Message).Contains("use PgParamBuilder.Array<T>(elementDbType, PooledUnnestColumn<T>) or PgParamBuilder.TextArray instead");
        await Assert.That(run.Findings[2].Message).Contains("'NpgsqlDbType.Array as a number'");
    }

    [Test]
    public async Task RawArrayParameterConstructionFailsWithoutAnExplicitArrayFlag()
    {
        var run = await RunAsync("""
            using PgParamBuilder = Fixture.Owners.Params;
            using Keys = Npgsql.NpgsqlParameter<System.Guid[]>;

            namespace Fixture
            {
                public static class Caller
                {
                    public static void Bind(NpgsqlCommand command, int[] ids, Guid[] keys)
                    {
                        command.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Integer) });
                        command.Parameters.Add(new Keys("keys", keys));
                        NpgsqlParameter<int[]> inferred = new();
                        NpgsqlParameter boxed = new("ids", (object)ids);
                        command.Parameters.Add(new NpgsqlParameter { Value = ids });
                        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Text) });
                        command.Parameters.Add(new NpgsqlParameter<byte[][]>());
                        command.Parameters.Add(new NpgsqlParameter<char[]>("chars", PgParamBuilder.ArrayType(NpgsqlDbType.Char)));
                    }
                }
            }

            namespace Fixture.Owners
            {
                public static class Params
                {
                    public static NpgsqlDbType ArrayType(NpgsqlDbType element) => NpgsqlDbType.Array | element;
                    public static NpgsqlParameter<int[]> Bind(int[] ids) => new("ids", ids);
                }
            }
            """);

        await Assert.That(run.Ids.Distinct()).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("new NpgsqlParameter<int[]>"),
            run.LineOf("new Keys"),
            run.LineOf("inferred = new()"),
            run.LineOf("boxed = new"),
            run.LineOf("new NpgsqlParameter { Value"),
            run.LineOf("new NpgsqlParameter { NpgsqlDbType"),
            run.LineOf("new NpgsqlParameter<byte[][]>"),
            run.LineOf("new NpgsqlParameter<char[]>"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'new NpgsqlParameter<int[]>' is raw Postgres plumbing in Fixture.Caller.Bind");
        await Assert.That(run.Findings[0].Message).Contains("PgParamBuilder.Array<T>(elementDbType, PooledUnnestColumn<T>)");
    }

    [Test]
    public async Task ArrayAssignmentsToExistingParametersRequireTheArrayOwner()
    {
        var run = await RunAsync("""
            using PgParamBuilder = Fixture.Owners.Params;
            namespace Fixture
            {
                public sealed class OtherParameter { public object? Value { get; set; } }

                public static class Caller
                {
                    public static void Bind(NpgsqlCommand command, NpgsqlParameter<int[]> typed, int[] ids,
                        byte[] data, char[] text, byte[][] payloads, OtherParameter other)
                    {
                        var created = command.CreateParameter();
                        created.Value = ids;
                        command.Parameters[0].Value = (object)ids;
                        typed.TypedValue = ids;
                        created.NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Integer);
                        created.Value = payloads;

                        created.NpgsqlDbType = NpgsqlDbType.Bytea;
                        created.Value = data;
                        created.Value = text;
                        created.Value = DBNull.Value;
                        ((NpgsqlParameter<ArraySegment<int>>)command.Parameters[1]).TypedValue = new ArraySegment<int>(ids);
                        other.Value = ids;
                    }
                }
            }

            namespace Fixture.Owners
            {
                public static class Params
                {
                    public static NpgsqlDbType ArrayType(NpgsqlDbType element) => NpgsqlDbType.Array | element;
                    public static void Bind(NpgsqlParameter parameter, int[] ids) => parameter.Value = ids;
                }
            }
            """);

        await Assert.That(run.Ids.Distinct()).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("created.Value = ids;"),
            run.LineOf("command.Parameters[0].Value"),
            run.LineOf("typed.TypedValue = ids;"),
            run.LineOf("created.NpgsqlDbType = PgParamBuilder"),
            run.LineOf("created.Value = payloads;"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'NpgsqlParameter.Value'");
    }

    [Test]
    public async Task ScalarBuffersPreparedTypeLookupsAndUnrelatedParametersAreValid()
    {
        var run = await RunAsync("""
            using PgParamBuilder = Fixture.Owners.Params;
            namespace Fixture
            {
                public sealed class OtherParameter<T> { public T? Value { get; set; } }

                public static class Caller
                {
                    public static NpgsqlDbType ArrayType(NpgsqlDbType element) => element;

                    public static void Prepare(NpgsqlCommand command, byte[] payload, char[] text)
                    {
                        NpgsqlParameter<byte[]> bytes = new("data", payload) { NpgsqlDbType = NpgsqlDbType.Bytea };
                        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = payload });
                        command.Parameters.Add(new NpgsqlParameter<char[]> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = text });
                        command.Parameters.Add(new NpgsqlParameter<long>("id", ArrayType(NpgsqlDbType.Bigint)));
                        NpgsqlDbType[] signature = [PgParamBuilder.ArrayType(NpgsqlDbType.Integer), NpgsqlDbType.Bigint];
                        var prepared = (NpgsqlParameter<int[]>)command.Parameters[0];
                        var columns = new NpgsqlParameter<int[]>[2];
                        var other = new OtherParameter<int[]> { Value = [1, 2] };
                        var lookalike = new Other.NpgsqlParameter<int[]>();
                    }
                }
            }

            namespace Fixture.Owners
            {
                public static class Params
                {
                    public static NpgsqlDbType ArrayType(NpgsqlDbType element) => NpgsqlDbType.Array | element;
                }
            }

            namespace Other { public sealed class NpgsqlParameter<T> { } }
            """);

        await Assert.That(run.Findings).IsEmpty();
    }

    [Test]
    public async Task ExplicitArrayFlagsTakePrecedenceOverEnclosingCastsAndConstructions()
    {
        var run = await RunAsync("""
            using Kind = NpgsqlTypes.NpgsqlDbType;
            namespace Fixture;

            public static class Caller
            {
                public static void Bind()
                {
                    NpgsqlParameter<long[]> byName = new("ids", (Kind)(int)(Kind.Array | Kind.Bigint));
                    NpgsqlParameter<long[]> byNumber = new() { NpgsqlDbType = (Kind)(int.MinValue | 19) };
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf("byName = new"));
        await Assert.That(run.Findings[0].Message).Contains("'NpgsqlDbType.Array'");
        await Assert.That(run.Findings[1].Line).IsEqualTo(run.LineOf("byNumber = new"));
        await Assert.That(run.Findings[1].Message).Contains("'NpgsqlDbType.Array as a number'");
    }

    [Test]
    public async Task TheArrayFlagInItsOwnerIsValidAndInTheReaderOwnerFails()
    {
        var run = await RunAsync("""
            namespace Fixture.Owners
            {
                public readonly ref struct Params
                {
                    public static NpgsqlDbType Of(NpgsqlDbType element) => NpgsqlDbType.Array | element;
                }

                public readonly struct Rows
                {
                    public static NpgsqlDbType Of(NpgsqlDbType element) => NpgsqlDbType.Array | element;
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Message).Contains("in Fixture.Owners.Rows.Of");
    }

    [Test]
    public async Task ANullCheckOnAReaderFailsAndATypedReadIsValid()
    {
        var run = await RunAsync("""
            namespace Fixture;

            public sealed class Sheet { public bool IsDBNull(int column) => column < 0; }

            public static class Caller
            {
                public static async Task<string?> ReadAsync(NpgsqlDataReader reader, DbDataReader ado, IDataRecord record, Sheet sheet, CancellationToken ct)
                {
                    var first = reader.IsDBNull(0) ? null : reader.GetString(0);
                    var second = await reader.IsDBNullAsync(1, ct) ? null : reader.GetString(1);
                    var third = ado.IsDBNull(2) || record.IsDBNull(3);
                    Func<int, bool> probe = reader.IsDBNull;
                    var fourth = reader.GetFieldValue<string?>(4);
                    return sheet.IsDBNull(5) || third || probe(6) ? first ?? second : fourth;
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("reader.IsDBNull(0)"),
            run.LineOf("reader.IsDBNullAsync(1, ct)"),
            run.LineOf("ado.IsDBNull(2)"),
            run.LineOf("ado.IsDBNull(2)"),
            run.LineOf("probe = reader.IsDBNull;"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains(".IsDBNull' is raw Postgres plumbing in Fixture.Caller.ReadAsync");
        await Assert.That(run.Findings[0].Message).Contains("use PgRowReader.Over(reader) with IsNull(ordinal) or a typed accessor such as StringOrNull or Int64OrNull instead");
        await Assert.That(run.Findings[1].Message).Contains(".IsDBNullAsync'");
    }

    [Test]
    public async Task ANullCheckInItsOwnerIsValidAndInTheParameterOwnerFails()
    {
        var run = await RunAsync("""
            namespace Fixture.Owners
            {
                public readonly struct Rows
                {
                    public static string? StringOrNull(DbDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);
                }

                public readonly ref struct Params
                {
                    public static bool Missing(DbDataReader reader) => reader.IsDBNull(0);
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Message).Contains("in Fixture.Owners.Params.Missing");
    }

    /// <summary>No list names an owner of <c>AddWithValue</c>: each overload fails in every type.</summary>
    [Test]
    public async Task AddWithValueFailsInEveryTypeAndATypedParameterIsValid()
    {
        var run = await RunAsync("""
            namespace Fixture
            {
                public static class Caller
                {
                    public static void Bind(NpgsqlCommand command, NpgsqlBatchCommand batched, long id)
                    {
                        command.Parameters.AddWithValue("id", id);
                        command.Parameters.AddWithValue(id);
                        command.Parameters.AddWithValue("id", NpgsqlDbType.Bigint, id);
                        batched.Parameters.AddWithValue(NpgsqlDbType.Bigint, id);
                        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = id });
                    }
                }
            }

            namespace Fixture.Owners
            {
                public readonly ref struct Params
                {
                    public static void Text(NpgsqlParameterCollection parameters, string value) => parameters.AddWithValue(value);
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("AddWithValue(\"id\", id);"),
            run.LineOf("AddWithValue(id);"),
            run.LineOf("AddWithValue(\"id\", NpgsqlDbType.Bigint, id);"),
            run.LineOf("batched.Parameters.AddWithValue"),
            run.LineOf("parameters.AddWithValue(value);"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'NpgsqlParameterCollection.AddWithValue' is raw Postgres plumbing in Fixture.Caller.Bind");
        await Assert.That(run.Findings[0].Message).Contains("use PgParamBuilder.For(command.Parameters) with a typed method such as Text, BigInt, Uuid, Jsonb, TimestampTz or Array instead");
        await Assert.That(run.Findings[4].Message).Contains("in Fixture.Owners.Params.Text");
    }

    /// <summary>Each place that takes a command text fails for a hole that is neither a constant nor a typed identifier.</summary>
    /// <param name="statement">The statement that hands an interpolated text to a command.</param>
    [Test]
    [Arguments("using var made = new NpgsqlCommand($\"SELECT * FROM {table}\", connection);")]
    [Arguments("using NpgsqlCommand made = new($\"SELECT * FROM {table}\");")]
    [Arguments("var made = new NpgsqlBatchCommand($\"SELECT * FROM {table}\");")]
    [Arguments("command.CommandText = $\"SELECT * FROM {table}\";")]
    [Arguments("ado.CommandText = $\"SELECT * FROM {table}\";")]
    [Arguments("batched.CommandText = $\"SELECT * FROM {table}\";")]
    [Arguments("using var made = new NpgsqlCommand { CommandText = $\"SELECT * FROM {table}\" };")]
    [Arguments("using var made = source.CreateCommand($\"SELECT * FROM {table}\");")]
    [Arguments("using var made = Fixture.Caller.Command(connection, $\"SELECT * FROM {table}\");")]
    [Arguments("command.CommandText += $\" UNION ALL SELECT * FROM {table}\";")]
    [Arguments("command.CommandText = $\"\"\"\n    SELECT *\n    FROM {table}\n    \"\"\";")]
    public async Task AnInterpolatedCommandTextWithAnUntypedHoleFails(string statement)
    {
        var run = await RunAsync(IdentifierTypes + $$"""
            namespace Fixture
            {
                public static class Caller
                {
                    public static NpgsqlCommand Command(NpgsqlConnection connection, string sql) => new(sql, connection);

                    public static void Run(NpgsqlConnection connection, NpgsqlDataSource source, NpgsqlCommand command, DbCommand ado, NpgsqlBatchCommand batched, string table)
                    {
                        {{statement}}
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf("FROM {table}"));
        await Assert.That(run.Findings[0].Message).Contains("'command text hole {table} of type string' is raw Postgres plumbing in Fixture.Caller.Run");
        await Assert.That(run.Findings[0].Message).Contains(
            "use a constant command text with PgParamBuilder parameters, or a QuotedPgIdentifier or QualifiedPgObject from PgIdentifier.Quote, PgIdentifier.Qualify or PgIdentifier.RequireSimpleAscii instead");
    }

    /// <summary>A hole is valid as a constant or as a declared identifier type; a text that is not written at the command is not read.</summary>
    /// <param name="text">The expression that becomes the command text.</param>
    [Test]
    [Arguments("\"SELECT 1\"")]
    [Arguments("$\"SELECT * FROM {Schema}.runs LIMIT {Limit}\"")]
    [Arguments("$\"SELECT {nameof(Caller)}\"")]
    [Arguments("$\"SELECT * FROM {quoted} JOIN {qualified} ON true\"")]
    [Arguments("$\"SELECT * FROM {Fixture.Owners.Quoted.Of(table)}\"")]
    [Arguments("\"SELECT * FROM \" + quoted + \" WHERE id = $1\"")]
    [Arguments("\"LISTEN \" + Schema")]
    [Arguments("wide ? \"SELECT * FROM runs\" : \"SELECT id FROM runs\"")]
    [Arguments("wide ? $\"SELECT * FROM {quoted}\" : $\"SELECT id FROM {qualified}\"")]
    [Arguments("table")]
    [Arguments("string.Concat(\"SELECT * FROM \", table)")]
    [Arguments("Sql.ReadRuns")]
    [Arguments("Sql.ReadOf(table)")]
    public async Task ACommandTextOfConstantsAndTypedIdentifiersIsValid(string text)
    {
        var run = await RunAsync(IdentifierTypes + $$"""
            namespace Fixture
            {
                public static class Sql
                {
                    public static readonly string ReadRuns = $"SELECT * FROM {Caller.Schema}.runs";

                    public static string ReadOf(string table) => "SELECT * FROM " + table;
                }

                public static class Caller
                {
                    public const string Schema = "bifrost";
                    public const int Limit = 10;

                    public static void Run(NpgsqlConnection connection, NpgsqlCommand command, string table, bool wide, Fixture.Owners.Quoted quoted, Fixture.Owners.Qualified qualified)
                    {
                        using var made = new NpgsqlCommand({{text}}, connection);
                        command.CommandText = {{text}};
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEmpty();
    }

    /// <summary>
    /// A concatenation is the same text as an interpolation, so its operands follow the rule of a hole, and a hole takes
    /// nothing but a constant or an identifier: not the text of an identifier, and not a choice between constants.
    /// </summary>
    /// <param name="text">The expression that becomes the command text.</param>
    /// <param name="part">The part that the message names.</param>
    [Test]
    [Arguments("\"SELECT * FROM \" + table", "'command text operand table of type string'")]
    [Arguments("\"SELECT * FROM \" + quoted.Sql", "'command text operand quoted.Sql of type string'")]
    [Arguments("\"SELECT * FROM runs LIMIT \" + limit", "'command text operand limit of type int'")]
    [Arguments("$\"SELECT * FROM {quoted.Sql}\"", "'command text hole {quoted.Sql} of type string'")]
    [Arguments("$\"SELECT * FROM {quoted.ToString()}\"", "'command text hole {quoted.ToString()} of type string'")]
    [Arguments("$\"SELECT * FROM runs LIMIT {limit}\"", "'command text hole {limit} of type int'")]
    [Arguments("$\"SELECT * FROM runs{(wide ? \" FOR UPDATE\" : \"\")}\"", "of type string'")]
    [Arguments("$\"SELECT * FROM {Sql.Table}\"", "'command text hole {Sql.Table} of type string'")]
    [Arguments("wide ? \"SELECT 1\" : $\"SELECT * FROM {table}\"", "'command text hole {table} of type string'")]
    [Arguments("null ?? $\"SELECT * FROM {table}\"", "'command text hole {table} of type string'")]
    [Arguments("(string)$\"SELECT * FROM {(object)table}\"", "of type object'")]
    public async Task AnOperandOrAHoleThatIsNeitherAConstantNorAnIdentifierFails(string text, string part)
    {
        var run = await RunAsync(IdentifierTypes + $$"""
            namespace Fixture
            {
                public static class Sql
                {
                    public static readonly string Table = "runs";
                }

                public static class Caller
                {
                    public static void Run(NpgsqlCommand command, string table, int limit, bool wide, Fixture.Owners.Quoted quoted)
                    {
                        command.CommandText = {{text}};
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf("command.CommandText = "));
        await Assert.That(run.Findings[0].Message).Contains(part);
    }

    /// <summary>
    /// A text behind a local or a read-only field is read at its initializer and reported at each command that uses it,
    /// so the finding of one local does not appear twice at one place.
    /// </summary>
    [Test]
    public async Task ATextBehindALocalOrAReadOnlyFieldIsReadAtItsInitializerAndReportedAtTheUse()
    {
        var run = await RunAsync(IdentifierTypes + """
            namespace Fixture
            {
                public sealed class Store
                {
                    private static readonly string Lock = $"SELECT 1 FROM {Environment.MachineName}.locks FOR UPDATE";
                    private static readonly string Fine = $"SELECT 1 FROM {nameof(Store)}";
                    private readonly string read;
                    private string mutable = $"SELECT 1 FROM {Environment.MachineName}.runs";

                    public Store(string table) => this.read = "SELECT * FROM " + table;

                    public void Run(NpgsqlConnection connection, NpgsqlCommand command, string table, Fixture.Owners.Quoted quoted)
                    {
                        var sql = $"DELETE FROM {table}";
                        var good = $"DELETE FROM {quoted}";
                        var joined = sql + " WHERE id = $1";
                        using var first = new NpgsqlCommand(sql, connection);
                        using var second = new NpgsqlCommand(good, connection);
                        command.CommandText = joined;
                        command.CommandText = Lock;
                        command.CommandText = Fine;
                        command.CommandText = this.read;
                        command.CommandText = this.mutable;
                        sql = "SELECT 1";
                        command.CommandText = sql;
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("new NpgsqlCommand(sql, connection);"),
            run.LineOf("command.CommandText = joined;"),
            run.LineOf("command.CommandText = Lock;"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'command text hole {table} of type string'");
        await Assert.That(run.Findings[1].Message).Contains("'command text hole {table} of type string'");
        await Assert.That(run.Findings[2].Message).Contains("'command text hole {Environment.MachineName} of type string in Lock'");
    }

    [Test]
    public async Task AFieldUsedBothAsAWholeCommandAndAsAnOperandKeepsEachContext()
    {
        var run = await RunAsync("""
            namespace Fixture;
            public static class Store
            {
                private static readonly string Tail = Environment.MachineName ?? "";

                public static void Run(NpgsqlCommand command)
                {
                    command.CommandText = Tail;
                    command.CommandText = "SELECT " + Tail;
                    command.CommandText = Tail;
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Single().Line).IsEqualTo(run.LineOf("+ Tail;"));
    }

    /// <summary>The type of a hole is one exact declared type: a type of the same simple name in another namespace is not it.</summary>
    [Test]
    public async Task AnIdentifierTypeIsMatchedByItsFullName()
    {
        var run = await RunAsync(IdentifierTypes + """
            namespace Fixture.Impostor
            {
                public readonly record struct Quoted(string Sql)
                {
                    public override string ToString() => this.Sql;
                }
            }

            namespace Fixture
            {
                public static class Caller
                {
                    public static void Run(NpgsqlCommand command, Fixture.Impostor.Quoted fake, Fixture.Owners.Quoted? maybe)
                    {
                        command.CommandText = $"SELECT * FROM {fake}";
                        command.CommandText = $"SELECT 1 FROM {maybe}";
                    }
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings[0].Message).Contains("{fake} of type Quoted");
        await Assert.That(run.Findings[1].Message).Contains("{maybe} of type Quoted?");
    }

    /// <summary>The tightening of BFI011: every raw way to a connection fails, and is reported under the id of that rule.</summary>
    [Test]
    public async Task ARawConnectionFailsAsTheConnectionScopeRuleAndAnOpenOfAHeldConnectionIsValid()
    {
        var run = await RunAsync("""
            namespace Fixture;

            public static class Caller
            {
                public static async Task RunAsync(NpgsqlDataSource source, DbDataSource ado, NpgsqlConnection held, string text, CancellationToken ct)
                {
                    await using var first = await source.OpenConnectionAsync(ct);
                    using var second = source.OpenConnection();
                    await using var third = source.CreateConnection();
                    await using var fourth = new NpgsqlConnection(text);
                    await using var fifth = await ado.OpenConnectionAsync(ct);
                    Func<CancellationToken, ValueTask<NpgsqlConnection>> open = source.OpenConnectionAsync;
                    await using var sixth = NpgsqlFactory.Instance.CreateConnection();
                    Func<DbConnection?> create = NpgsqlFactory.Instance.CreateConnection;
                    DbProviderFactory factory = NpgsqlFactory.Instance;
                    using var seventh = factory.CreateConnection();
                    Func<DbConnection?> make = factory.CreateConnection;
                    _ = NpgsqlFactory.Instance.CreateConnectionStringBuilder();
                    _ = OtherFactory.CreateConnection();
                    await held.OpenAsync(ct);
                    await using var command = source.CreateCommand("SELECT 1");
                    await using var batch = held.CreateBatch();
                }
            }

            public static class OtherFactory
            {
                public static DbConnection? CreateConnection() => null;
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo(
            [BfiCatalog.Bfi011, BfiCatalog.Bfi011, BfiCatalog.Bfi011, BfiCatalog.Bfi011,
             BfiCatalog.Bfi011, BfiCatalog.Bfi011, BfiCatalog.Bfi011, BfiCatalog.Bfi011,
             BfiCatalog.Bfi011, BfiCatalog.Bfi011]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("await source.OpenConnectionAsync(ct);"),
            run.LineOf("source.OpenConnection();"),
            run.LineOf("source.CreateConnection();"),
            run.LineOf("new NpgsqlConnection(text);"),
            run.LineOf("await ado.OpenConnectionAsync(ct);"),
            run.LineOf("open = source.OpenConnectionAsync;"),
            run.LineOf("sixth = NpgsqlFactory.Instance.CreateConnection();"),
            run.LineOf("create = NpgsqlFactory.Instance.CreateConnection;"),
            run.LineOf("seventh = factory.CreateConnection();"),
            run.LineOf("make = factory.CreateConnection;"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'NpgsqlDataSource.OpenConnectionAsync'");
        await Assert.That(run.Findings[0].Message).Contains("in Fixture.Caller.RunAsync; use WorkflowConnectionScope.OpenAsync, OpenDedicatedAsync or OpenFromConnectionStringAsync");
        await Assert.That(run.Findings[3].Message).Contains("'new NpgsqlConnection'");
        await Assert.That(run.Findings[4].Message).Contains("'DbDataSource.OpenConnectionAsync'");
        await Assert.That(run.Findings[6].Message).Contains("'NpgsqlFactory.CreateConnection'");
    }

    [Test]
    public async Task ARawConnectionInItsOwnerIsValidAndInTheNotificationOwnerFails()
    {
        var run = await RunAsync("""
            namespace Fixture.Owners
            {
                public struct Connections
                {
                    public static ValueTask<NpgsqlConnection> OpenAsync(NpgsqlDataSource source, CancellationToken ct) => source.OpenConnectionAsync(ct);

                    public static NpgsqlConnection Dedicated(string text) => new NpgsqlConnection(text);

                    public static DbConnection? FromFactory() => NpgsqlFactory.Instance.CreateConnection();
                }

                public sealed class Notifications
                {
                    public static NpgsqlConnection Listen(NpgsqlDataSource source) => source.OpenConnection();
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
        await Assert.That(run.Findings[0].Message).Contains("in Fixture.Owners.Notifications.Listen");
    }

    /// <summary>The tightening of BFI001: the notification event and the wait of a connection, reported under the id of that rule.</summary>
    [Test]
    public async Task ANotificationHandlerOrWaitFailsAsTheRawPersistenceRuleAndOtherEventsAndWaitsAreValid()
    {
        var run = await RunAsync("""
            namespace Fixture;

            public static class Caller
            {
                public static async Task ListenAsync(NpgsqlConnection connection, Task other, CancellationToken ct)
                {
                    connection.Notification += OnNotification;
                    connection.Notice += OnNotice;
                    await connection.WaitAsync(ct);
                    connection.Wait(TimeSpan.FromSeconds(1));
                    connection.Notification -= OnNotification;
                    await other.WaitAsync(ct);
                    other.Wait(ct);
                }

                private static void OnNotification(object sender, NpgsqlNotificationEventArgs args) { }

                private static void OnNotice(object sender, NpgsqlNoticeEventArgs args) { }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi001, BfiCatalog.Bfi001, BfiCatalog.Bfi001, BfiCatalog.Bfi001]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("connection.Notification += OnNotification;"),
            run.LineOf("await connection.WaitAsync(ct);"),
            run.LineOf("connection.Wait(TimeSpan.FromSeconds(1));"),
            run.LineOf("connection.Notification -= OnNotification;"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'NpgsqlConnection.Notification' is a raw persistence executor or protected mutation that only Fixture.Owners.Notifications may use");
        await Assert.That(run.Findings[0].Message).Contains("call PostgresNotificationSession.ConnectAsync and PostgresNotificationSession.WaitNextAsync instead");
        await Assert.That(run.Findings[1].Message).Contains("'NpgsqlConnection.WaitAsync'");
    }

    [Test]
    public async Task ANotificationInItsOwnerIsValidAndInTheConnectionOwnerFails()
    {
        var run = await RunAsync("""
            namespace Fixture.Owners
            {
                public sealed class Notifications
                {
                    public static Task NextAsync(NpgsqlConnection connection, NotificationEventHandler handler, CancellationToken ct)
                    {
                        connection.Notification += handler;
                        return connection.WaitAsync(ct);
                    }
                }

                public struct Connections
                {
                    public static Task NextAsync(NpgsqlConnection connection, CancellationToken ct) => connection.WaitAsync(ct);
                }
            }
            """);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi001]);
        await Assert.That(run.Findings[0].Line).IsEqualTo(run.LineOf("=> connection.WaitAsync(ct);"));
    }

    /// <summary>
    /// A source suppression of the rule, or of a rule that it reports for, does not turn it off: the guard reports
    /// each one as the configuration diagnostic, without a location that a suppression could reach.
    /// </summary>
    [Test]
    public async Task ASourceSuppressionOfTheRuleIsReportedAsTheConfigurationDiagnostic()
    {
        var result = await AnalyzerHarness.RunAsync(
            Usings + $$"""
            namespace Fixture;

            public static class Caller
            {
                [System.Diagnostics.CodeAnalysis.SuppressMessage("Bifrost.Conventions", "{{BfiCatalog.Bfi020}}:Raw Postgres plumbing")]
                public static void Bind(NpgsqlCommand command) => command.Parameters.AddWithValue(1);

            #pragma warning disable {{BfiCatalog.Bfi020}}, {{BfiCatalog.Bfi011}}
                public static NpgsqlConnection Open(string text) => new NpgsqlConnection(new NpgsqlCommandBuilder().QuoteIdentifier(text));
            #pragma warning restore {{BfiCatalog.Bfi020}}, {{BfiCatalog.Bfi011}}
            }
            """,
            FixtureScope,
            productReferences: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var messages = result.Diagnostics
            .Where(diagnostic => !diagnostic.IsSuppressed && diagnostic.Id == BfiCatalog.Bfi000)
            .Select(diagnostic => diagnostic.GetMessage(CultureInfo.InvariantCulture))
            .ToList();
        await Assert.That(messages.Count).IsEqualTo(3);
        await Assert.That(messages).Contains(message => message.Contains("disables " + BfiCatalog.Bfi020 + " with #pragma", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("disables " + BfiCatalog.Bfi011 + " with #pragma", StringComparison.Ordinal));
        await Assert.That(messages).Contains(message => message.Contains("suppresses " + BfiCatalog.Bfi020 + " with [System.Diagnostics.CodeAnalysis.SuppressMessage]", StringComparison.Ordinal));
        await Assert.That(result.Diagnostics.Select(diagnostic => diagnostic.Id)).Contains(BfiCatalog.Bfi020);
    }

    /// <summary>An exemption written in the keys of the shared schema that this rule does not read is a configuration error, not a silent no-op.</summary>
    /// <param name="properties">The properties of the scope block.</param>
    /// <param name="problem">The problem that the configuration diagnostic names.</param>
    [Test]
    [Arguments("\"owners\": [\"Fixture.Caller\"]", "it takes no 'owners', 'symbols' or 'restrictions'")]
    [Arguments("\"symbols\": [\"Npgsql.NpgsqlCommand\"]", "it takes no 'owners', 'symbols' or 'restrictions'")]
    [Arguments("\"lists\": { \"retryGates\": [\"ShouldRetry\"] }", "names retry gate 'ShouldRetry', which is not a 'Namespace.Type.Method'")]
    public async Task AScopeThatTheRuleDoesNotReadIsAConfigurationError(string properties, string problem)
    {
        var result = await AnalyzerHarness.RunAsync(
            Usings + """
            namespace Fixture;

            public static class Caller
            {
                public static void Bind(NpgsqlCommand command) => command.Parameters.AddWithValue(1);
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi020, properties),
            productReferences: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi000]);
        await Assert.That(result.Diagnostics.Single(diagnostic => diagnostic.Id == BfiCatalog.Bfi000).GetMessage(CultureInfo.InvariantCulture)).Contains(problem);
    }

    /// <summary>With no list at all there is no owner and no identifier type: the rule is at its strictest, and it does not throw.</summary>
    [Test]
    public async Task AnEmptyScopeGrantsNothing()
    {
        var run = await RunAsync(
            """
            namespace Fixture.Owners
            {
                public static class Commits
                {
                    public static Task CommitAsync(NpgsqlTransaction tx) => tx.CommitAsync();
                }
            }
            """,
            AnalyzerHarness.Scope(BfiCatalog.Bfi020, string.Empty));

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
    }

    /// <summary>A project in the scope that does not reference Npgsql has nothing to check, and the rule stays silent in it.</summary>
    [Test]
    public async Task ACompilationWithoutNpgsqlIsNotChecked()
    {
        var result = await AnalyzerHarness.RunAsync(
            """
            namespace Fixture;

            public sealed class DbException : System.Exception { public bool IsTransient => true; }

            public static class Caller
            {
                public static void Run(System.Action work)
                {
                    while (true)
                    {
                        try { work(); return; } catch (DbException fault) when (fault.IsTransient) { }
                    }
                }
            }
            """,
            FixtureScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>
    /// The bug of plan item P3 (<c>PostgresWorkDispatcher</c> before the change): the commit is inside the <c>try</c>
    /// of the retry loop, so a lost acknowledgment of <c>COMMIT</c> runs the batch again. Under the real scope the
    /// commit and the loop both fail.
    /// </summary>
    [Test]
    public async Task TheCommitInsideTheRetryLoopOfTheWorkDispatcherFailsUnderTheRepositoryScope()
    {
        var run = await RunAsync(
            """
            namespace Bifrost.Durable.Allocation;

            internal sealed class PostgresWorkDispatcher
            {
                internal async Task<bool> AdmitBatchAsync(NpgsqlConnection connection, NpgsqlCommand admit, CancellationToken cancellationToken)
                {
                    bool committed = false;
                    for (int attempt = 0; !committed; ++attempt)
                    {
                        await using var tx = await connection.BeginTransactionAsync(cancellationToken);
                        try
                        {
                            admit.Transaction = tx;
                            await admit.ExecuteNonQueryAsync(cancellationToken);
                            await tx.CommitAsync(cancellationToken);
                            committed = true;
                            break;
                        }
                        catch (PostgresException exception) when (
                            (exception.SqlState == PostgresErrorCodes.DeadlockDetected ||
                             exception.SqlState == PostgresErrorCodes.SerializationFailure) &&
                            attempt < 3)
                        {
                            await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(1, 6) * (attempt + 1)), cancellationToken);
                        }
                    }

                    return committed;
                }

                private static async Task<NpgsqlDataReader> ExecuteShardCommandAsync(NpgsqlCommand command, CancellationToken cancellationToken)
                {
                    for (int attempt = 0; ; ++attempt)
                    {
                        try
                        {
                            return await command.ExecuteReaderAsync(cancellationToken);
                        }
                        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.DeadlockDetected && attempt < 3)
                        {
                            await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(2, 12) * (attempt + 1)), cancellationToken);
                        }
                    }
                }
            }
            """,
            RepositoryScopeForFixture());

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("await tx.CommitAsync(cancellationToken);"),
            run.LineOf("(exception.SqlState == PostgresErrorCodes.DeadlockDetected ||") - 1,
            run.LineOf("catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.DeadlockDetected && attempt < 3)"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'NpgsqlTransaction.CommitAsync'");
        await Assert.That(run.Findings[1].Message).Contains("'retry loop over Npgsql.PostgresException'");
    }

    /// <summary>A transport fault after COMMIT must consult the transaction that was actually committed.</summary>
    [Test]
    public async Task AScopedCommitRequiresItsTransactionInTheRetryGate()
    {
        var run = await RunAsync(
            $$"""
            using Bifrost.Postgres;
            namespace Fixture;

            internal static class Attempts
            {
                {{ScopedCommitAttempt("Omitted", "error")}}
                {{ScopedCommitAttempt("Missing", "error, null")}}
                {{ScopedCommitAttempt("WrongTransaction", "error, other")}}
                {{ScopedCommitAttempt("WrongOverload", "error, autocommit: false")}}
                {{ScopedCommitAttempt("Forwarded", "transaction: active, exception: error")}}
                {{ScopedCommitAttempt("Cleared", "error, active", "Clear(ref active); await FencedCommit.CommitAsync(tx, ct);")}}
                {{ScopedCommitAttempt("Replaced", "exception: error, transaction: active", "Replace(out active); await FencedCommit.CommitAsync(tx, ct);")}}
                private static void Clear(ref ScopedPgTransaction? value) => value = null;
                private static void Replace(out ScopedPgTransaction? value) => value = null;
            }
            """,
            RepositoryScopeForFixture(),
            SharedPostgresSources());

        await Assert.That(run.Ids.Distinct()).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("retry.ShouldRetry(error)"),
            run.LineOf("retry.ShouldRetry(error, null)"),
            run.LineOf("retry.ShouldRetry(error, other)"),
            run.LineOf("retry.ShouldRetry(error, autocommit: false)"),
            run.LineOf("retry.ShouldRetry(error, active)"),
            run.LineOf("retry.ShouldRetry(exception: error, transaction: active)"),
        ]);
    }

    /// <summary>A single-shot commit records no outcome, so no gate argument makes its retry safe.</summary>
    [Test]
    [Arguments("await FencedCommit.CommitOnceAsync(tx.Transaction, ct);", "error")]
    [Arguments("await FencedCommit.CommitOnceAsync(tx.Transaction, ct);", "error, active")]
    [Arguments("FencedCommit.CommitOnce(tx.Transaction);", "error")]
    [Arguments("FencedCommit.CommitOnce(tx.Transaction);", "error, active")]
    public async Task ASingleShotCommitCannotBeRetriedThroughTheGate(string commit, string arguments)
    {
        var run = await RunCommitAttemptAsync(commit, arguments);

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Single().Line).IsEqualTo(run.LineOf($"retry.ShouldRetry({arguments})"));
    }

    /// <summary>A single-shot commit outside the attempted block is the caller's own and does not disturb the gate.</summary>
    [Test]
    public async Task ASingleShotCommitOutsideTheAttemptIsAllowed()
    {
        var run = await RunAsync(
            $$"""
            using Bifrost.Postgres;
            namespace Fixture;

            internal static class Attempts
            {
                internal static Task Commit(NpgsqlTransaction transaction) => FencedCommit.CommitOnceAsync(transaction);

                {{ScopedCommitAttempt("Guarded", "error, active")}}
            }
            """,
            RepositoryScopeForFixture(),
            SharedPostgresSources());

        await Assert.That(run.Ids).IsEmpty();
    }

    private static Task<Run> RunCommitAttemptAsync(string commit, string arguments) =>
        RunAsync(
            $$"""
            using Bifrost.Postgres;
            namespace Fixture;

            internal static class Attempts
            {
                {{ScopedCommitAttempt("Attempt", arguments, commit)}}
            }
            """,
            RepositoryScopeForFixture(),
            SharedPostgresSources());

    private static string ScopedCommitAttempt(
        string name,
        string arguments,
        string commit = "await FencedCommit.CommitAsync(cancellationToken: ct, transaction: tx);") => $$"""
        internal static async Task {{name}}(WorkflowConnectionScope scope, ScopedPgTransaction? other, CancellationToken ct)
        {
            var retry = PostgresTransientRetry.Start(maxAttempts: 3);
            while (true)
            {
                ScopedPgTransaction? active = null;
                try
                {
                    await using var tx = await scope.BeginRepeatableAttemptAsync(cancellationToken: ct);
                    active = tx;
                    {{commit}}
                    return;
                }
                catch (NpgsqlException error) when (retry.ShouldRetry({{arguments}}))
                {
                    await retry.DelayNextAsync(ct);
                }
            }
        }
        """;

    /// <summary>The caller compiles alongside the shared identifier source and must not supply its own SQL.</summary>
    [Test]
    public async Task AQuotedIdentifierCannotBeConstructedWithUncheckedSql()
    {
        const string path = "src/Shared/Postgres/PgIdentifier.cs";
        var result = await AnalyzerHarness.RunAsync(
            """
            using Bifrost.Postgres;
            internal static class Consumer
            {
                internal static QuotedPgIdentifier Valid(string name) => PgIdentifier.Quote(name);
                internal static QuotedPgIdentifier Invalid(string name) => new QuotedPgIdentifier(name, name);
            }
            """,
            RepositoryScopeForFixture(),
            markers: true,
            others: [(path, File.ReadAllText(RepoRoot.File(path)))],
            productReferences: true);

        await Assert.That(result.CompilerErrors.Select(error => error.Id)).IsEquivalentTo(["CS1729"]);
        await Assert.That(result.Ids).IsEmpty();
    }

    /// <summary>
    /// The same batch written with the canonical primitives is valid under the real scope. The fixture compiles the
    /// real files of <c>src/Shared/Postgres</c>, so the gate and the owners are the real ones, and it shows that the
    /// rule finds nothing in the primitives themselves.
    /// </summary>
    [Test]
    public async Task TheCanonicalRetryAndThePrimitivesThemselvesAreValidUnderTheRepositoryScope()
    {
        var run = await RunAsync(
            """
            namespace Bifrost.Durable.Allocation
            {
                using Bifrost.Postgres;

                internal sealed class PostgresWorkDispatcher
                {
                    internal async Task AdmitBatchAsync(NpgsqlDataSource dataSource, string schema, long[] ids, CancellationToken cancellationToken)
                    {
                        var runs = PgIdentifier.Qualify(schema, "runs");
                        var retry = PostgresTransientRetry.Start(maxAttempts: 4);
                        while (true)
                        {
                            await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
                            await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, cancellationToken);
                            try
                            {
                                await using var admit = new NpgsqlCommand($"UPDATE {runs} SET admitted = true WHERE id = ANY($1) AND tenant = $2", scope.Connection, tx.Transaction);
                                using var column = PooledUnnestColumn<long>.CopyFrom(ids.AsSpan());
                                PgParamBuilder.For(admit.Parameters).Array(NpgsqlDbType.Bigint, column).Text("tenant");
                                await using var reader = await admit.ExecuteReaderAsync(cancellationToken);
                                var row = PgRowReader.Over(reader);
                                _ = await reader.ReadAsync(cancellationToken) ? row.StringOrNull(0) : null;
                                await reader.CloseAsync();
                                await FencedCommit.CommitAsync(tx, cancellationToken);
                                return;
                            }
                            catch (PostgresException exception) when (retry.ShouldRetry(exception, tx))
                            {
                                await retry.DelayNextAsync(cancellationToken);
                            }
                        }
                    }

                    internal static NpgsqlDataSource Open(string connectionString) => BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
                }
            }
            """,
            RepositoryScopeForFixture(),
            SharedPostgresSources());

        await Assert.That(run.Ids).IsEmpty();
    }

    /// <summary>
    /// The check that the test above is not empty: without the owner lists of the repository block the same real
    /// primitives fail, each in the file of its ban. So each list of the block is what makes its primitive valid.
    /// </summary>
    [Test]
    public async Task ThePrimitivesFailWithoutTheOwnerListsOfTheRepositoryScope()
    {
        var run = await RunAsync(
            "namespace Fixture { public static class Nothing { } }",
            AnalyzerHarness.Scope(BfiCatalog.Bfi020, string.Empty),
            SharedPostgresSources());
        var found = run.Findings
            .Select(finding => Path.GetFileNameWithoutExtension(finding.Path) + " " + finding.Id + " " + finding.Message.Split('\'')[1])
            .Distinct(StringComparer.Ordinal)
            .ToList();

        await Assert.That(found).Contains("PostgresTransientRetry " + BfiCatalog.Bfi020 + " NpgsqlTransaction.CommitAsync");
        await Assert.That(found).Contains("BifrostNpgsqlDataSourceDefaults " + BfiCatalog.Bfi020 + " new NpgsqlDataSourceBuilder");
        await Assert.That(found).Contains("BifrostNpgsqlDataSourceDefaults " + BfiCatalog.Bfi020 + " NpgsqlDataSourceBuilder.Build");
        await Assert.That(found).Contains("PgParamBuilder " + BfiCatalog.Bfi020 + " NpgsqlDbType.Array");
        await Assert.That(found).Contains("PgRowReader " + BfiCatalog.Bfi020 + " DbDataReader.IsDBNull");
        await Assert.That(found).Contains("WorkflowConnectionScope " + BfiCatalog.Bfi011 + " NpgsqlDataSource.OpenConnectionAsync");
        await Assert.That(found).Contains("PostgresNotificationSession " + BfiCatalog.Bfi001 + " NpgsqlConnection.WaitAsync");
        await Assert.That(found).Contains("PostgresNotificationSession " + BfiCatalog.Bfi001 + " NpgsqlConnection.Notification");
        await Assert.That(found).Contains("PostgresTransientRetry " + BfiCatalog.Bfi020 + " retry loop over Npgsql.PostgresException");
        await Assert.That(found.Where(entry => entry.Contains("AddWithValue", StringComparison.Ordinal) || entry.Contains("NpgsqlCommandBuilder", StringComparison.Ordinal)).ToList()).IsEmpty();
    }

    /// <summary>
    /// The bugs of plan items P4 and P6 before the change: the unescaped schema name of <c>WolverineDurableMessaging</c>,
    /// the hand-written quoter of <c>RecoveryPostgresSnapshot</c>, and the data source of <c>QuartzWakeDataSource</c>
    /// that drops the prepared-statement defaults.
    /// </summary>
    [Test]
    public async Task TheUnescapedIdentifiersAndTheRawDataSourceOfThePlanFailUnderTheRepositoryScope()
    {
        var run = await RunAsync(
            """
            namespace Bifrost.Durable.Wolverine
            {
                internal sealed class WolverineDurableMessaging
                {
                    internal static async Task<object?> LockAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string schemaName, Guid id, bool byDestination)
                    {
                        string destinationFilter = byDestination ? " AND received_at = $2" : string.Empty;
                        await using var lockCmd = new NpgsqlCommand(
                            $"SELECT status FROM \"{schemaName}\".wolverine_incoming_envelopes WHERE id = $1{destinationFilter} FOR UPDATE",
                            connection,
                            transaction);
                        lockCmd.Parameters.AddWithValue(id);
                        return await lockCmd.ExecuteScalarAsync();
                    }
                }
            }

            namespace Bifrost.Durable.Workflow.Recovery
            {
                internal static class RecoveryPostgresSnapshot
                {
                    internal static NpgsqlCommand Count(NpgsqlTransaction transaction, string schema) =>
                        Command(transaction, $"SELECT count(*) FROM {QuoteIdentifier(schema)}.workflow_run");

                    private static NpgsqlCommand Command(NpgsqlTransaction transaction, string sql) => new(sql, transaction.Connection, transaction);

                    private static string QuoteIdentifier(string name) => $"\"{name}\"";
                }
            }

            namespace Bifrost.Quartz
            {
                internal static class QuartzWakeDataSource
                {
                    internal static NpgsqlDataSource Create(string connectionString)
                    {
                        var builder = new NpgsqlDataSourceBuilder(connectionString);
                        builder.ConnectionStringBuilder.NoResetOnClose = true;
                        return builder.Build();
                    }
                }
            }
            """,
            RepositoryScopeForFixture());

        await Assert.That(run.Ids).IsEquivalentTo(
            [BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020, BfiCatalog.Bfi020]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("wolverine_incoming_envelopes"),
            run.LineOf("wolverine_incoming_envelopes"),
            run.LineOf("lockCmd.Parameters.AddWithValue(id);"),
            run.LineOf("FROM {QuoteIdentifier(schema)}.workflow_run"),
            run.LineOf("var builder = new NpgsqlDataSourceBuilder(connectionString);"),
            run.LineOf("return builder.Build();"),
        ]);
        await Assert.That(run.Findings[0].Message).Contains("'command text hole {destinationFilter} of type string'");
        await Assert.That(run.Findings[1].Message).Contains("'command text hole {schemaName} of type string'");
        await Assert.That(run.Findings[3].Message).Contains("'command text hole {QuoteIdentifier(schema)} of type string'");
    }

    /// <summary>
    /// The listener of plan item P6 before the change (<c>WorkflowCatalogChangeListener</c>): a raw pooled connection,
    /// its notification event and its wait. Under the real scope each fails under the id of the rule that owns it.
    /// </summary>
    [Test]
    public async Task TheRawListenLoopOfThePlanFailsUnderTheRepositoryScope()
    {
        var run = await RunAsync(
            """
            namespace Bifrost.Durable.Workflow.Registry;

            internal sealed class WorkflowCatalogChangeListener
            {
                private const string ChannelName = "bifrost_workflow_catalog";
                private readonly NpgsqlDataSource dataSource;

                internal WorkflowCatalogChangeListener(NpgsqlDataSource dataSource) => this.dataSource = dataSource;

                private async Task ListenAsync(CancellationToken stoppingToken)
                {
                    await using var connection = await this.dataSource.OpenConnectionAsync(stoppingToken);
                    connection.Notification += this.OnNotification;
                    try
                    {
                        await using (var listen = new NpgsqlCommand("LISTEN " + ChannelName, connection))
                        {
                            await listen.ExecuteNonQueryAsync(stoppingToken);
                        }

                        while (!stoppingToken.IsCancellationRequested)
                        {
                            await connection.WaitAsync(stoppingToken);
                        }
                    }
                    finally
                    {
                        connection.Notification -= this.OnNotification;
                    }
                }

                private void OnNotification(object sender, NpgsqlNotificationEventArgs args)
                {
                }
            }
            """,
            RepositoryScopeForFixture());

        await Assert.That(run.Ids).IsEquivalentTo([BfiCatalog.Bfi011, BfiCatalog.Bfi001, BfiCatalog.Bfi001, BfiCatalog.Bfi001]);
        await Assert.That(run.Findings.Select(finding => finding.Line)).IsEquivalentTo(
        [
            run.LineOf("this.dataSource.OpenConnectionAsync(stoppingToken);"),
            run.LineOf("connection.Notification += this.OnNotification;"),
            run.LineOf("await connection.WaitAsync(stoppingToken);"),
            run.LineOf("connection.Notification -= this.OnNotification;"),
        ]);
        await Assert.That(run.Findings[1].Message).Contains("that only Bifrost.Postgres.PostgresNotificationSession may use");
    }

    /// <summary>
    /// The repository block names each owner in both namespaces that compile it, each name is a type that
    /// <c>src/Shared/Postgres</c> declares, and no other file declares a type in those namespaces. Owners are matched by
    /// name, so a second declaration of the namespace would be a second owner; this is the check that there is none.
    /// </summary>
    [Test]
    public async Task EachOwnerOfTheRepositoryScopeIsATypeOfTheSharedPostgresSourcesAndNothingElseDeclaresItsNamespace()
    {
        var lists = RepositoryBlock()["lists"]!.AsObject();
        var declared = Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src", "Shared", "Postgres"), "*.cs")
            .SelectMany(file => System.Text.RegularExpressions.Regex.Matches(File.ReadAllText(file), @"^internal (?:static |sealed |readonly |ref |record )*(?:class|struct) (\w+)", System.Text.RegularExpressions.RegexOptions.Multiline))
            .Select(match => match.Groups[1].Value)
            .ToHashSet(StringComparer.Ordinal);
        var named = CanonicalPostgresPlumbingRule.ListNames
            .SelectMany(list => lists[list]!.AsArray().Select(name => (List: list, Name: name!.GetValue<string>())))
            .ToList();
        var unknown = named
            .Where(entry => !Namespaces.Any(space => entry.Name.StartsWith(space + ".", StringComparison.Ordinal)
                && declared.Contains(entry.Name[(space.Length + 1)..].Split('.')[0])))
            .ToList();
        var intruders = SourceRoots
            .Select(root => Path.Combine(RepoRoot.Path, root))
            .Where(Directory.Exists)
            .SelectMany(root => Directory.EnumerateFiles(root, "*.cs", SearchOptions))
            .Where(file => !Path.GetRelativePath(RepoRoot.Path, file).Replace('\\', '/').StartsWith("src/Shared/Postgres/", StringComparison.Ordinal))
            .Where(file => !Path.GetRelativePath(RepoRoot.Path, file).Split(Path.DirectorySeparatorChar).Any(part => part is "bin" or "obj" or "node_modules"))
            .Where(file => Namespaces.Any(space => System.Text.RegularExpressions.Regex.IsMatch(File.ReadAllText(file), @"^\s*namespace\s+" + System.Text.RegularExpressions.Regex.Escape(space) + @"\s*[;{]?\s*$", System.Text.RegularExpressions.RegexOptions.Multiline)))
            .Select(file => Path.GetRelativePath(RepoRoot.Path, file))
            .ToList();

        await Assert.That(lists.Select(list => list.Key).Order(StringComparer.Ordinal)).IsEquivalentTo(CanonicalPostgresPlumbingRule.ListNames.Order(StringComparer.Ordinal));
        await Assert.That(named.Count).IsGreaterThanOrEqualTo(CanonicalPostgresPlumbingRule.ListNames.Length);
        await Assert.That(unknown).IsEmpty();
        await Assert.That(intruders).IsEmpty();
        await Assert.That(RepositoryBlock().ContainsKey("owners")).IsFalse();
        await Assert.That(RepositoryBlock().ContainsKey("restrictions")).IsFalse();
    }

    /// <summary>
    /// The rule is active, and its project list covers each project that names Npgsql or the shared Postgres sources in
    /// its project file. The projects that reach Npgsql only through a reference are in the list too; the enrollment
    /// test of the closed world proves those from the restored reference closure.
    /// </summary>
    [Test]
    public async Task TheRepositoryScopeActivatesTheRuleForEachProjectThatNamesNpgsql()
    {
        var problems = ScopeFile.TryParse(RepositoryScope.Text, RepositoryScope.ProductProjects, out var scope);
        await Assert.That(problems).IsEmpty();
        var projects = scope!.Rules[BfiCatalog.Bfi020].Projects;
        var naming = new[] { "src", "tests", "samples", "verification", "benchmarks", "eng" }
            .Select(root => Path.Combine(RepoRoot.Path, root))
            .Where(Directory.Exists)
            .SelectMany(root => Directory.EnumerateFiles(root, "*.csproj", SearchOptions))
            .Where(file => !Path.GetRelativePath(RepoRoot.Path, file).Split(Path.DirectorySeparatorChar).Any(part => part is "bin" or "obj" or "node_modules"))
            .Where(file => File.ReadAllText(file) is var text
                && (text.Contains("PackageReference Include=\"Npgsql", StringComparison.Ordinal) || text.Contains("Shared/Postgres/", StringComparison.Ordinal)))
            .Select(file => Path.GetFileNameWithoutExtension(file))
            .Where(name => RingFourProjects.Contains(name) is false)
            .Distinct(StringComparer.Ordinal)
            .ToList();

        await Assert.That(projects.Length).IsGreaterThanOrEqualTo(45);
        await Assert.That(naming.Count).IsGreaterThanOrEqualTo(6);
        await Assert.That(naming.Except(projects, StringComparer.Ordinal).ToList()).IsEmpty();
        await Assert.That(projects).Contains("Bifrost.Durable").And.Contains("Bifrost.Server").And.Contains("Bifrost.Schema").And.Contains("Bifrost.Durable.Tests");
    }

    private static JsonObject RepositoryBlock() => JsonNode.Parse(RepositoryScope.Text)!["rules"]![BfiCatalog.Bfi020]!.AsObject();

    /// <summary>The real block of the repository scope file, with the fixture assembly as its only project.</summary>
    private static string RepositoryScopeForFixture()
    {
        var block = (JsonObject)RepositoryBlock().DeepClone();
        block["projects"] = new JsonArray(AnalyzerHarness.Project);
        return new JsonObject { ["rules"] = new JsonObject { [BfiCatalog.Bfi020] = block } }.ToJsonString();
    }

    /// <summary>Loads the shared PostgreSQL implementations and their source dependencies for the fixture compilation.</summary>
    private static List<(string Path, string Text)> SharedPostgresSources() =>
        Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src", "Shared", "Postgres"), "*.cs")
            .Select(file => Path.GetRelativePath(RepoRoot.Path, file).Replace('\\', '/'))
            .Concat(SharedPostgresDependencies)
            .Order(StringComparer.Ordinal)
            .Select(path => (path, File.ReadAllText(RepoRoot.File(path))))
            .ToList();

    private static async Task<Run> RunAsync(string body, string? scope = null, IReadOnlyList<(string Path, string Text)>? others = null)
    {
        var source = Usings + body;
        var result = await AnalyzerHarness.RunAsync(source, scope ?? FixtureScope, markers: others is not null, others: others, productReferences: true);
        await Assert.That(result.CompilerErrors.Select(error => error.ToString()).ToList()).IsEmpty();
        var findings = result.Diagnostics
            .Select(diagnostic => new Finding(
                diagnostic.Id,
                diagnostic.Location.GetLineSpan().StartLinePosition.Line + 1,
                diagnostic.Location.GetLineSpan().Path,
                diagnostic.GetMessage(CultureInfo.InvariantCulture)))
            .OrderBy(finding => finding.Path, StringComparer.Ordinal)
            .ThenBy(finding => finding.Line)
            .ThenBy(finding => finding.Message, StringComparer.Ordinal)
            .ToList();
        return new Run(source, findings);
    }

    private sealed record Finding(string Id, int Line, string Path, string Message);

    private sealed record Run(string Source, IReadOnlyList<Finding> Findings)
    {
        public IReadOnlyList<string> Ids => this.Findings.Select(finding => finding.Id).ToList();

        /// <summary>The 1-based line of the one place where the fixture holds the text.</summary>
        public int LineOf(string text)
        {
            var at = this.Source.IndexOf(text, StringComparison.Ordinal);
            if (at < 0 || this.Source.IndexOf(text, at + 1, StringComparison.Ordinal) >= 0)
            {
                throw new InvalidOperationException("The fixture must hold '" + text + "' exactly once.");
            }

            return this.Source.AsSpan(0, at).Count('\n') + 1;
        }
    }
}
