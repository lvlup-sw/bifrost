// =============================================================================
// <copyright file="ExchangeCounter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Reflection;
using Bifrost.Postgres;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Counts the exchanges that one test sends to PostgreSQL (task 3.2, DR-15). An exchange is one command or one batch
/// that Npgsql completes. The count comes from the Npgsql command log of one data source, so a query that a code path
/// adds is counted and the gate fails. Open the data source with <see cref="Open"/>, run the code path with its
/// <see cref="CountedSource.DataSource"/>, and call <see cref="CountedSource.ExpectAsync"/> or compare
/// <see cref="CountedSource.Exchanges"/>.
/// </summary>
internal sealed class ExchangeCounter : ILoggerProvider
{
    private readonly System.Collections.Concurrent.ConcurrentQueue<string> completed = new();
    private readonly RunScopedExchangeCounter scoped = new();
    private long exchanges;
    private int muted;
    private Action<string>? afterExchange;

    /// <summary>Gets the number of exchanges that were completed on the data sources of this counter.</summary>
    public long Exchanges => Interlocked.Read(ref this.exchanges);

    /// <summary>Gets the async-flow run-scoped exchange counter preventing background sweeper noise in count gates.</summary>
    public RunScopedExchangeCounter Scoped => this.scoped;

    /// <summary>Enters a logical run-scoped counting window on the current async flow.</summary>
    /// <param name="scopeId">The unique scope identifier.</param>
    /// <returns>A disposable scope handle.</returns>
    public RunScopedExchangeCounter.ScopeHandle EnterRunScope(string scopeId) => this.scoped.EnterScope(scopeId);

    /// <summary>
    /// Stops the counting until the returned scope is disposed. A case uses it for the exchanges of a competing session, which
    /// must not count as the exchanges of the call that it measures.
    /// </summary>
    /// <returns>The scope that restores the counting.</returns>
    public IDisposable Mute()
    {
        Interlocked.Increment(ref this.muted);
        return new Unmute(this);
    }

    /// <summary>Gets the logged text of each completed exchange, in completion order, each cut to 300 characters.</summary>
    public IReadOnlyList<string> Log => [.. this.completed.Select(static text => Brief(text))];

    /// <summary>Counts the completed exchanges whose full logged text matches <paramref name="pattern"/>.</summary>
    /// <param name="pattern">The pattern.</param>
    /// <returns>The number of exchanges.</returns>
    public long CountMatching(System.Text.RegularExpressions.Regex pattern) => this.completed.Count(text => pattern.IsMatch(text));

    /// <summary>Counts the completed exchanges whose logged text contains <paramref name="fragment"/>, such as a function name.</summary>
    /// <param name="fragment">The text to look for.</param>
    /// <returns>The number of exchanges.</returns>
    public long Count(string fragment) => this.completed.Count(text => text.Contains(fragment, StringComparison.Ordinal));

    /// <summary>Opens a data source that this counter watches.</summary>
    /// <param name="connectionString">The connection string of the database.</param>
    /// <returns>The data source and its counter.</returns>
    public static CountedSource Open(string connectionString)
    {
        var counter = new ExchangeCounter();
        var loggers = LoggerFactory.Create(builder => builder.SetMinimumLevel(LogLevel.Trace).AddProvider(counter));
        var builder = BifrostNpgsqlDataSourceDefaults.CreateBuilder(connectionString);
        builder.UseLoggerFactory(loggers);
        return new CountedSource(counter, loggers, BifrostNpgsqlDataSourceDefaults.BuildConfigured(builder));
    }

    private static string Brief(string text)
    {
        string flat = string.Join(' ', text.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));
        return flat.Length <= 300 ? flat : flat[..300];
    }

    /// <inheritdoc/>
    public ILogger CreateLogger(string categoryName) => new Counting(this, categoryName == "Npgsql.Command");

    /// <inheritdoc/>
    public void Dispose()
    {
    }

    /// <summary>A data source with the counter that watches it.</summary>
    internal sealed class CountedSource : IAsyncDisposable
    {
        private readonly ExchangeCounter counter;
        private readonly ILoggerFactory loggers;

        internal CountedSource(ExchangeCounter counter, ILoggerFactory loggers, NpgsqlDataSource dataSource)
        {
            this.counter = counter;
            this.loggers = loggers;
            this.DataSource = dataSource;
        }

        /// <summary>Gets the data source whose exchanges are counted.</summary>
        public NpgsqlDataSource DataSource { get; }

        /// <summary>Gets the number of exchanges so far.</summary>
        public long Exchanges => this.counter.Exchanges;

        /// <summary>Gets settlement and claim calls on this source.</summary>
        public long LaneCalls => CountGates.LaneCalls(this.counter);

        /// <summary>Gets settlement calls on this source.</summary>
        public long FinishCalls => CountGates.Finishes(this.counter);

        /// <summary>Gets new protocol calls on this source, including batch signal ingress.</summary>
        public long NewCalls => CountGates.NewCalls(this.counter);

        /// <summary>
        /// Sets code that runs on the thread of the driver as soon as an exchange has completed, before the caller sees its
        /// result. A case uses it to make another session win a race at an exact point. Pass null to remove it.
        /// </summary>
        /// <param name="hook">The code. It gets the logged text of the exchange.</param>
        public void AfterEachExchange(Action<string>? hook) => Volatile.Write(ref this.counter.afterExchange, hook);

        /// <summary>Gets the logged text of each exchange so far, for the message of a failed gate.</summary>
        public IReadOnlyList<string> Log => this.counter.Log;

        /// <summary>Stops the counting until the returned scope is disposed.</summary>
        /// <returns>The scope that restores the counting.</returns>
        public IDisposable Mute() => this.counter.Mute();

        /// <summary>Counts the exchanges so far whose full text matches <paramref name="pattern"/>.</summary>
        /// <param name="pattern">The pattern.</param>
        /// <returns>The number of exchanges.</returns>
        public long CountMatching(System.Text.RegularExpressions.Regex pattern) => this.counter.CountMatching(pattern);

        /// <summary>Counts the exchanges so far whose text contains <paramref name="fragment"/>.</summary>
        /// <param name="fragment">The text to look for.</param>
        /// <returns>The number of exchanges.</returns>
        public long Count(string fragment) => this.counter.Count(fragment);

        /// <summary>Runs <paramref name="work"/> and fails when it does not send exactly <paramref name="expected"/> exchanges.</summary>
        /// <param name="expected">The number of exchanges that the code path is allowed to send.</param>
        /// <param name="work">The code path.</param>
        /// <returns>A task that ends when the gate has been checked.</returns>
        public async Task ExpectAsync(long expected, Func<NpgsqlDataSource, Task> work)
        {
            ArgumentNullException.ThrowIfNull(work);
            long before = this.Exchanges;
            await work(this.DataSource);
            long sent = this.Exchanges - before;
            if (sent != expected)
            {
                throw new InvalidOperationException($"The code path sent {sent} exchanges; the gate allows {expected}.");
            }
        }

        /// <inheritdoc/>
        public async ValueTask DisposeAsync()
        {
            await this.DataSource.DisposeAsync();
            this.loggers.Dispose();
        }
    }

    private sealed class Unmute(ExchangeCounter owner) : IDisposable
    {
        public void Dispose() => Interlocked.Decrement(ref owner.muted);
    }

    private sealed class Counting(ExchangeCounter owner, bool commandCategory) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => commandCategory;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!commandCategory)
            {
                return;
            }

            string text = formatter(state, exception);
            if (Volatile.Read(ref owner.muted) != 0 || !text.Contains("execution completed", StringComparison.Ordinal))
            {
                return;
            }

            Interlocked.Increment(ref owner.exchanges);
            owner.scoped.RecordExchange();
            owner.completed.Enqueue(text);
            Volatile.Read(ref owner.afterExchange)?.Invoke(text);
        }
    }
}

/// <summary>The two hosts whose hot path DR-15 gates.</summary>
internal enum CountHost
{
    /// <summary>The embedded host in <c>Bifrost.Durable</c>.</summary>
    Embedded,

    /// <summary>The server host in <c>Bifrost.Server</c>.</summary>
    Server,
}

/// <summary>
/// Marks a test as the case of one count job of DR-15 for one host (task 3.12). The test must carry the literal number of
/// the design in its assertion. <see cref="CountGates.Missing"/> lists each job of the catalog that has no marked case.
/// </summary>
/// <param name="job">The id of a job of <see cref="CountGates.Catalog"/>.</param>
/// <param name="host">The host that the case measures.</param>
[AttributeUsage(AttributeTargets.Method, AllowMultiple = true)]
internal sealed class CountGateAttribute(string job, CountHost host) : Attribute
{
    /// <summary>Gets the id of the job.</summary>
    public string Job => job;

    /// <summary>Gets the host.</summary>
    public CountHost Host => host;
}

/// <summary>One count job of DR-15: an operation or a total, with the number that the design states for it.</summary>
/// <param name="Id">The stable id of the job.</param>
/// <param name="Hosts">The hosts that need a case.</param>
/// <param name="Number">The number of the design, as text.</param>
/// <param name="Deferred">
/// The hosts that cannot run the job yet, with the task of the plan that gives them the capability and a marker: a name that
/// the product source of the host does not contain until then. A test of the host proves the marker absent, so a deferral that
/// has ended fails and asks for the case.
/// </param>
internal sealed record CountJob(string Id, CountHost[] Hosts, string Number, IReadOnlyDictionary<CountHost, Deferral>? Deferred = null);

/// <summary>A count case that waits for a capability of the host.</summary>
/// <param name="Task">The task of the plan that adds the capability.</param>
/// <param name="Marker">A name of the product source that appears when the capability exists.</param>
internal sealed record Deferral(string Task, string Marker);

/// <summary>
/// The catalog of the count jobs of DR-15 and the check that each job has a case on each host that it names. A job with
/// no case fails by its name, so a count that nobody measures cannot pass.
/// </summary>
internal static class CountGates
{
    private static readonly CountHost[] Both = [CountHost.Embedded, CountHost.Server];

    private static readonly System.Text.RegularExpressions.Regex NewProtocolCall = new(
        @"bifrost_server\.(read_workflow_snapshots|register_wait|start_children|deliver_signals_batch|apply_wait_inputs|renew_leases|hand_off_cross_pool|migrate_run|abandon_run|claim_emission_relays|settle_emission_relays|publish_program|activate_program|claim_workflow_names|retire_program|publish_adapter|read_program_catalog)_v1\(",
        System.Text.RegularExpressions.RegexOptions.Compiled);

    private static readonly string[] FinishFunctions =
    [
        "hand_off_lease_v2(",
        "hand_off_lease_compact_v1(",
        "hand_off_v2(",
        "advance_leases_v2(",
        "finish_carriers_v2(",
        "finish_parallel_arms_v1(",
        "hand_off_cross_pool_v1(",
    ];

    /// <summary>Counts lane settlements, including the final arm that also claims its parent join.</summary>
    public static long Finishes(ExchangeCounter counter) => FinishFunctions.Sum(counter.Count);

    /// <summary>Counts lane settlements and claims through the same protocol on both hosts.</summary>
    public static long LaneCalls(ExchangeCounter counter) => Finishes(counter) + counter.Count("claim_queued_leases_v2(");

    /// <summary>Counts idle traffic through any new protocol entry, including signal batches.</summary>
    public static long NewCalls(ExchangeCounter counter) => counter.CountMatching(NewProtocolCall);

    private static Dictionary<CountHost, Deferral> ServerFrom(string task, string marker) =>
        new() { [CountHost.Server] = new Deferral(task, marker) };

    /// <summary>Gets the count jobs of DR-15.</summary>
    public static IReadOnlyList<CountJob> Catalog { get; } =
    [
        new("pure-nodes", Both, "0 exchanges for each pure node", ServerFrom("5.1", "WorkflowPlanner")),
        new("three-step-same-pool", Both, "4 lane calls, no snapshot read, no allocator row"),
        new("compensable-job", Both, "1 exchange, 2 with an external evidence provider"),
        new("cross-pool-step", Both, "1 exchange with room, 1 and a claim without"),
        new("wait-entry", Both, "1 exchange to enter a wait or buffer an early signal"),
        new("approval-or-signal", Both, "2 exchanges, warm or cold"),
        new("lost-race", Both, "3 exchanges after one lost race"),
        new("settle-child-or-arm", Both, "1 exchange, then 2 for the parent"),
        new("buffered-signal-chain", Both, "1 more exchange for each further buffered signal"),
        new("statements-per-run", [CountHost.Embedded], "at most 0.20 statements for each run"),
        new("wal-bytes-per-run", Both, "at most 4,750 (embedded) and 5,400 (server) bytes for each run"),
        new("hot-ratio", Both, "at least 0.99 of the updates of workflow_run are HOT"),
        new("seq-scans", Both, "0 sequential scans of workflow_run"),
        new("allocator-rows", Both, "0 allocator rows for a run in a plain pool, also after an approval, a signal or a failure"),
        new("fork-wal", Both, "the WAL of one arm settlement does not grow with the number of arms"),
        new("idle-statements", Both, "an idle host sends no statement that v4.1.0 does not send"),
        new("admission-buffers", Both, "10,000 run-ready and overdue rows add 0 buffers to a start"),
    ];

    /// <summary>
    /// Counts the shared buffers that one start admission reads: the hits and the reads of the start item of
    /// <c>advance_leases_v2</c> in <paramref name="pool"/>, run under <c>EXPLAIN (ANALYZE, BUFFERS)</c> and rolled back. The
    /// function is the same for both hosts. The call starts a run of the tenant <c>t</c> under the scope that the caller names.
    /// The call runs twice on one session, and the second count is returned. The first call plans again the statements of
    /// the function that an <c>ANALYZE</c> made stale, and those planner reads of the catalog are not reads of an admission.
    /// </summary>
    /// <param name="source">A data source of a database with the workflow and allocation stores.</param>
    /// <param name="pool">The pool of the start. Its row is made when missing.</param>
    /// <param name="scope">The scope of the run that the call starts.</param>
    /// <returns>The number of shared buffers that the call touched.</returns>
    public static async Task<long> StartBuffersAsync(NpgsqlDataSource source, string pool, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        await using (var make = new NpgsqlCommand(
            "INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy) VALUES ($1, 400, 400, 'fifo:1') ON CONFLICT DO NOTHING",
            connection))
        {
            PgParamBuilder.For(make.Parameters).Text(pool);
            await make.ExecuteNonQueryAsync();
        }

        long previous = -1;
        long buffers = 0;
        for (int pass = 0; pass < 4; pass++)
        {
            await using var transaction = await connection.BeginTransactionAsync();
            string sql = $$"""
                EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
                SELECT * FROM bifrost_server.advance_leases_v2(
                    '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                    ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[$1::text], ARRAY[gen_random_uuid()],
                    ARRAY['dep'], ARRAY['digest'], ARRAY['Running'], ARRAY['first'], ARRAY['{"s":1}'], ARRAY['{}'],
                    ARRAY['op'], ARRAY['effect'], ARRAY['{}'], ARRAY[true],
                    ARRAY[gen_random_uuid()], ARRAY[gen_random_uuid()], ARRAY[gen_random_uuid()],
                    $2::text, 400, 400, 200, 200, interval '1 minute', 1, false, '', NULL, 'fifo:1', true, true)
                """;
            await using var explain = new NpgsqlCommand(sql, connection, transaction);
            PgParamBuilder.For(explain.Parameters)
                .Text(scope)
                .Text(pool);
            string json = (string)(await explain.ExecuteScalarAsync())!;
            await transaction.RollbackAsync();
            using var document = System.Text.Json.JsonDocument.Parse(json);
            var plan = document.RootElement[0].GetProperty("Plan");
            buffers = plan.GetProperty("Shared Hit Blocks").GetInt64() + plan.GetProperty("Shared Read Blocks").GetInt64();
            if (pass > 0 && buffers == previous)
            {
                break;
            }

            previous = buffers;
        }

        return buffers;
    }

    /// <summary>Adds <paramref name="count"/> run-ready and overdue timer rows to the queue of <paramref name="pool"/> and analyzes the table.</summary>
    /// <param name="source">A data source of a database with the workflow store.</param>
    /// <param name="pool">The pool of the rows.</param>
    /// <param name="count">The number of rows. Kind 6 (run ready) and kind 5 (approval timeout, overdue) alternate.</param>
    /// <returns>A task that ends when the rows are committed.</returns>
    public static async Task AddDueRowsAsync(NpgsqlDataSource source, string pool, int count)
    {
        await using var insert = source.CreateCommand(
            """
            INSERT INTO bifrost_server.workflow_queue (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT $1, 'due', 'flow', 1, 'due-' || g, gen_random_uuid(), clock_timestamp(), clock_timestamp() - interval '1 hour',
                   CASE WHEN g % 2 = 0 THEN 6 ELSE 5 END
            FROM generate_series(1, $2) AS g
            """);
        PgParamBuilder.For(insert.Parameters)
            .Text(pool)
            .Int(count);
        await insert.ExecuteNonQueryAsync();
        await using var analyze = source.CreateCommand("ANALYZE bifrost_server.workflow_queue");
        await analyze.ExecuteNonQueryAsync();
    }

    /// <summary>Lists the (job, host) pairs of <paramref name="catalog"/> that no marked method of <paramref name="assembly"/> covers.</summary>
    /// <param name="catalog">The jobs to check.</param>
    /// <param name="assembly">The test assembly.</param>
    /// <param name="host">The host of the assembly.</param>
    /// <returns>The ids of the jobs with no case.</returns>
    public static IReadOnlyList<string> Missing(IEnumerable<CountJob> catalog, Assembly assembly, CountHost host)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(assembly);
        var covered = assembly.GetTypes()
            .SelectMany(type => type.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
            .SelectMany(method => method.GetCustomAttributes<CountGateAttribute>())
            .Where(attribute => attribute.Host == host)
            .Select(attribute => attribute.Job)
            .ToHashSet(StringComparer.Ordinal);
        return
        [
            .. catalog
                .Where(job => job.Hosts.Contains(host) && job.Deferred?.ContainsKey(host) != true && !covered.Contains(job.Id))
                .Select(job => job.Id),
        ];
    }
}

/// <summary>
/// Marks a test as the restart case of one durable position for one host (task 3.14, U-12). The test stops the host, starts
/// a fresh one with empty queues, and sees the duty of the position found and finished. <see cref="RecoveryCases.Missing"/>
/// lists each position of the declaration that has no marked case.
/// </summary>
/// <param name="position">The name of a member of <c>WorkflowDurablePosition</c>, or <see cref="RecoveryCases.StaleCallback"/>.</param>
/// <param name="host">The host that the case restarts.</param>
[AttributeUsage(AttributeTargets.Method, AllowMultiple = true)]
internal sealed class RecoveryCaseAttribute(string position, CountHost host) : Attribute
{
    /// <summary>Gets the name of the position.</summary>
    public string Position => position;

    /// <summary>Gets the host.</summary>
    public CountHost Host => host;
}

/// <summary>
/// The restart cases of the durable positions (task 3.14). The positions come from the one declaration in
/// <c>Bifrost.Durable</c>, so a position that is added there fails here until each host has its case or a proven deferral.
/// </summary>
internal static class RecoveryCases
{
    /// <summary>The case in which a callback of an old generation tries to acknowledge a duty of the new one.</summary>
    public const string StaleCallback = "stale-callback";

    /// <summary>The full name of the declaration.</summary>
    public const string Declaration = "Bifrost.Durable.Workflow.WorkflowDurablePosition, Bifrost.Durable";

    /// <summary>
    /// Gets the positions that a host cannot recover yet, with the task of the plan that adds the capability and a marker
    /// that the product source of the host does not contain until then.
    /// </summary>
    public static IReadOnlyDictionary<(string Position, CountHost Host), Deferral> Deferred { get; } =
        new Dictionary<(string Position, CountHost Host), Deferral>
        {
            [("DeliveryPending", CountHost.Server)] = new("5.1", "ClaimEmissionRelaysAsync"),
            [("CarriedStep", CountHost.Server)] = new("5.5", "ClaimCarriedStepsAsync"),
        };

    /// <summary>Gets the names of the positions of the declaration and the stale callback case.</summary>
    /// <returns>The names, in declaration order.</returns>
    public static IReadOnlyList<string> Catalog() =>
        [.. Enum.GetNames(Type.GetType(Declaration, throwOnError: true)!), StaleCallback];

    /// <summary>Lists the positions of <paramref name="catalog"/> that no marked method of <paramref name="assembly"/> covers for <paramref name="host"/>.</summary>
    /// <param name="catalog">The positions to check.</param>
    /// <param name="assembly">The test assembly.</param>
    /// <param name="host">The host of the assembly.</param>
    /// <returns>The positions with no case and no deferral.</returns>
    public static IReadOnlyList<string> Missing(IEnumerable<string> catalog, Assembly assembly, CountHost host)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(assembly);
        var covered = assembly.GetTypes()
            .SelectMany(type => type.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
            .SelectMany(method => method.GetCustomAttributes<RecoveryCaseAttribute>())
            .Where(attribute => attribute.Host == host)
            .Select(attribute => attribute.Position)
            .ToHashSet(StringComparer.Ordinal);
        return [.. catalog.Where(position => !Deferred.ContainsKey((position, host)) && !covered.Contains(position))];
    }

    /// <summary>Lists the marked positions of <paramref name="assembly"/> that are not in the catalog, such as a renamed position.</summary>
    /// <param name="assembly">The test assembly.</param>
    /// <returns>The unknown names.</returns>
    public static IReadOnlyList<string> Unknown(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);
        var known = Catalog().ToHashSet(StringComparer.Ordinal);
        return
        [
            .. assembly.GetTypes()
                .SelectMany(type => type.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
                .SelectMany(method => method.GetCustomAttributes<RecoveryCaseAttribute>())
                .Select(attribute => attribute.Position)
                .Where(position => !known.Contains(position))
                .Distinct(StringComparer.Ordinal),
        ];
    }
}
