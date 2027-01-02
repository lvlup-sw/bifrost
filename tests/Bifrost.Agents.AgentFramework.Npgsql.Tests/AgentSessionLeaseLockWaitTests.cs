// =============================================================================
// <copyright file="AgentSessionLeaseLockWaitTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Text.Json;

using Bifrost.Durable.Allocation;

using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Agents.AgentFramework.Npgsql.Tests;

/// <summary>
/// The lease cases of the agent session commit and renewal (defect B-13, requirement DR-17, invariant U-10).
/// </summary>
/// <remarks>
/// Each case starts at a public method of <see cref="PostgresDurableAgentSessionStore"/>, on installed migrations,
/// under a workload role, and checks the returned outcome and the stored row. The stale result of the store is an
/// <see cref="InvalidOperationException"/>. The two control cases run the SQL text from before the fix through the
/// same lock-wait case, and that text must write after the lease expired. A case fails, and never skips, when the
/// database is missing.
/// </remarks>
public sealed class AgentSessionLeaseLockWaitTests
{
    private const string CommitStatement = "payload = $5::json";
    private const string RenewStatement = "lease_expires_at = GREATEST(";

    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(3);

    [Before(Class)]
    public static Task WarmTemplateAsync() => SessionBench.WarmTemplateAsync();

    [Test]
    public async Task ACommitWhoseLeaseExpiresDuringTheLockWaitIsStaleAndStoresNothing()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(Lease);
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();

        LockWaitResult<WriteOutcome> result = await LockWaitHarness.RunAsync(bench.Case(
            "agent session commit",
            CommitStatement,
            before,
            token => CommitAsync(bench.Store, lease, token)));

        await AssertBlockedUntilTheExpiryPassedAsync(result, CommitStatement);
        await Assert.That(StaleWriteViolations(result.RequireOutcome(), before, await bench.ReadRowAsync())).IsEmpty();
    }

    [Test]
    public async Task TheCommitSqlFromBeforeTheFixWritesAfterTheExpiryInTheSameCase()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(Lease);
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();

        LockWaitResult<WriteOutcome> result = await LockWaitHarness.RunAsync(bench.Case(
            "agent session commit, SQL from before the fix",
            CommitStatement,
            before,
            token => bench.RunSqlFromBeforeTheFixAsync(SqlFromBeforeTheFix.Commit, lease, """{"turn":1}""", token)));

        await AssertBlockedUntilTheExpiryPassedAsync(result, CommitStatement);
        SessionRow after = await bench.ReadRowAsync();
        IReadOnlyList<string> violations = StaleWriteViolations(result.RequireOutcome(), before, after);
        await Assert.That(violations.Count).IsEqualTo(2).Because("the old text passes each earlier check and then fails the case: " + string.Join(" ", violations));
        await Assert.That(result.RequireOutcome()).IsEqualTo(WriteOutcome.Applied);
        await Assert.That(after.Revision).IsEqualTo(before.Revision + 1);
        await Assert.That(after.Payload).IsEqualTo("""{"turn":1}""");
        await Assert.That(after.LeaseToken).IsNull();
    }

    [Test]
    public async Task ACommitUnderALiveLeaseStoresThePayloadAndEndsTheTurn()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(TimeSpan.FromMinutes(5));
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();

        WriteOutcome outcome = await CommitAsync(bench.Store, lease, CancellationToken.None);

        SessionRow after = await bench.ReadRowAsync();
        await Assert.That(outcome).IsEqualTo(WriteOutcome.Applied);
        await Assert.That(after.Revision).IsEqualTo(before.Revision + 1);
        await Assert.That(after.Payload).IsEqualTo("""{"turn":1}""");
        await Assert.That(after.LeaseToken).IsNull();
        await Assert.That(after.LeaseExpiresAt).IsNull();
        await Assert.That(after.UpdatedAt).IsGreaterThan(before.UpdatedAt);
    }

    [Test]
    public async Task ACommitUnderALeaseThatIsExpiredAtEntryIsStaleAndStoresNothing()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(TimeSpan.FromMinutes(5));
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        await bench.ExpireLeaseAsync();
        SessionRow before = await bench.ReadRowAsync();

        WriteOutcome outcome = await CommitAsync(bench.Store, lease, CancellationToken.None);

        await Assert.That(StaleWriteViolations(outcome, before, await bench.ReadRowAsync())).IsEmpty();
    }

    [Test]
    public async Task ACommitAfterAnotherOwnerTookTheTurnIsStaleAndLeavesTheNewOwnerIntact()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(TimeSpan.FromMinutes(5));
        AgentSessionLease replaced = await bench.Store.CheckOutAsync(bench.Session);
        await bench.ExpireLeaseAsync();
        AgentSessionLease successor = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();

        WriteOutcome outcome = await CommitAsync(bench.Store, replaced, CancellationToken.None);

        SessionRow after = await bench.ReadRowAsync();
        await Assert.That(StaleWriteViolations(outcome, before, after)).IsEmpty();
        await Assert.That(after.LeaseToken).IsEqualTo(successor.LeaseToken);
        await Assert.That(await CommitAsync(bench.Store, successor, CancellationToken.None)).IsEqualTo(WriteOutcome.Applied);
    }

    [Test]
    public async Task ACommitWithAWrongRevisionOrAWrongScopeIsStaleAndStoresNothing()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(TimeSpan.FromMinutes(5));
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();
        AgentSessionLease[] mismatched =
        [
            lease with { Version = lease.Version + 1 },
            lease with { Session = bench.Session with { Tenant = bench.Session.Tenant + "-other" } },
            lease with { Session = bench.Session with { SessionId = bench.Session.SessionId + "-other" } },
            lease with { LeaseToken = Guid.CreateVersion7() },
        ];

        foreach (AgentSessionLease wrong in mismatched)
        {
            WriteOutcome outcome = await CommitAsync(bench.Store, wrong, CancellationToken.None);
            await Assert.That(StaleWriteViolations(outcome, before, await bench.ReadRowAsync())).IsEmpty();
        }

        await Assert.That(await bench.RowCountAsync()).IsEqualTo(1L);
    }

    [Test]
    public async Task ARenewalWhoseLeaseExpiresDuringTheLockWaitIsStaleAndDoesNotExtendTheLease()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(Lease);
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();

        LockWaitResult<WriteOutcome> result = await LockWaitHarness.RunAsync(bench.Case(
            "agent session renewal",
            RenewStatement,
            before,
            token => RenewAsync(bench.Store, lease, token)));

        await AssertBlockedUntilTheExpiryPassedAsync(result, RenewStatement);
        await Assert.That(StaleWriteViolations(result.RequireOutcome(), before, await bench.ReadRowAsync())).IsEmpty();
    }

    [Test]
    public async Task TheRenewalSqlFromBeforeTheFixExtendsTheLeaseAfterTheExpiryInTheSameCase()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(Lease);
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();

        LockWaitResult<WriteOutcome> result = await LockWaitHarness.RunAsync(bench.Case(
            "agent session renewal, SQL from before the fix",
            RenewStatement,
            before,
            token => bench.RunSqlFromBeforeTheFixAsync(SqlFromBeforeTheFix.Renew, lease, bench.LeaseDuration, token)));

        await AssertBlockedUntilTheExpiryPassedAsync(result, RenewStatement);
        SessionRow after = await bench.ReadRowAsync();
        IReadOnlyList<string> violations = StaleWriteViolations(result.RequireOutcome(), before, after);
        await Assert.That(violations.Count).IsEqualTo(2).Because("the old text passes each earlier check and then fails the case: " + string.Join(" ", violations));
        await Assert.That(result.RequireOutcome()).IsEqualTo(WriteOutcome.Applied);
        await Assert.That(after.LeaseToken).IsEqualTo(lease.LeaseToken);
        await Assert.That(after.LeaseExpiresAt!.Value).IsGreaterThan(before.LeaseExpiresAt!.Value).Because("the old text extended the lease after it had expired");
    }

    [Test]
    public async Task ARenewalUnderALiveLeaseExtendsItAndNeverShortensIt()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(TimeSpan.FromMinutes(5));
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();

        WriteOutcome outcome = await RenewAsync(bench.Store, lease, CancellationToken.None);

        SessionRow renewed = await bench.ReadRowAsync();
        await Assert.That(outcome).IsEqualTo(WriteOutcome.Applied);
        await Assert.That(renewed.LeaseExpiresAt!.Value).IsGreaterThan(before.LeaseExpiresAt!.Value);
        await Assert.That(renewed.UpdatedAt).IsGreaterThan(before.UpdatedAt);
        await Assert.That(renewed with { LeaseExpiresAt = before.LeaseExpiresAt, UpdatedAt = before.UpdatedAt }).IsEqualTo(before);

        await using NpgsqlDataSource shortSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(bench.WorkloadConnectionString);
        await using PostgresDurableAgentSessionStore shortStore = new(shortSource, options => options.LeaseDuration = TimeSpan.FromSeconds(1));
        await Assert.That(await RenewAsync(shortStore, lease, CancellationToken.None)).IsEqualTo(WriteOutcome.Applied);
        await Assert.That((await bench.ReadRowAsync()).LeaseExpiresAt).IsEqualTo(renewed.LeaseExpiresAt);
    }

    [Test]
    public async Task ARenewalOfALeaseThatIsExpiredAtEntryIsStaleAndDoesNotExtendTheLease()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(TimeSpan.FromMinutes(5));
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        await bench.ExpireLeaseAsync();
        SessionRow before = await bench.ReadRowAsync();

        WriteOutcome outcome = await RenewAsync(bench.Store, lease, CancellationToken.None);

        await Assert.That(StaleWriteViolations(outcome, before, await bench.ReadRowAsync())).IsEmpty();
    }

    [Test]
    public async Task ARenewalAfterAnotherOwnerTookTheTurnIsStaleAndLeavesTheNewLeaseIntact()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(TimeSpan.FromMinutes(5));
        AgentSessionLease replaced = await bench.Store.CheckOutAsync(bench.Session);
        await bench.ExpireLeaseAsync();
        AgentSessionLease successor = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();

        WriteOutcome outcome = await RenewAsync(bench.Store, replaced, CancellationToken.None);

        SessionRow after = await bench.ReadRowAsync();
        await Assert.That(StaleWriteViolations(outcome, before, after)).IsEmpty();
        await Assert.That(after.LeaseToken).IsEqualTo(successor.LeaseToken);
    }

    [Test]
    public async Task ARenewalWithAWrongRevisionOrAWrongScopeIsStaleAndDoesNotExtendTheLease()
    {
        await using SessionBench bench = await SessionBench.CreateAsync(TimeSpan.FromMinutes(5));
        AgentSessionLease lease = await bench.Store.CheckOutAsync(bench.Session);
        SessionRow before = await bench.ReadRowAsync();
        AgentSessionLease[] mismatched =
        [
            lease with { Version = lease.Version + 1 },
            lease with { Session = bench.Session with { Tenant = bench.Session.Tenant + "-other" } },
            lease with { Session = bench.Session with { SessionId = bench.Session.SessionId + "-other" } },
            lease with { LeaseToken = Guid.CreateVersion7() },
        ];

        foreach (AgentSessionLease wrong in mismatched)
        {
            WriteOutcome outcome = await RenewAsync(bench.Store, wrong, CancellationToken.None);
            await Assert.That(StaleWriteViolations(outcome, before, await bench.ReadRowAsync())).IsEmpty();
        }

        await Assert.That(await bench.RowCountAsync()).IsEqualTo(1L);
    }

    /// <summary>
    /// Checks the facts that come before the verdict: the intended statement was seen blocked by the holder while
    /// the lease was live, and the holder released only after database time had passed the expiry.
    /// </summary>
    private static async Task AssertBlockedUntilTheExpiryPassedAsync(LockWaitResult<WriteOutcome> result, string statement)
    {
        await Assert.That(result.BlockedProcessIds.Count).IsEqualTo(1);
        await Assert.That(result.BlockedStatements[0]).Contains(statement);
        await Assert.That(result.BlockedStatements[0]).Contains("bifrost_effects.agent_session");
        await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
        await Assert.That(result.ExpiryPassedAt).IsGreaterThan(result.LeaseExpiry);
    }

    /// <summary>
    /// Returns what is wrong with a write that had no live lease. A correct store returns its stale result and
    /// leaves the row as it was, so the list is empty.
    /// </summary>
    private static IReadOnlyList<string> StaleWriteViolations(WriteOutcome outcome, SessionRow before, SessionRow after)
    {
        List<string> violations = [];
        if (outcome != WriteOutcome.Stale)
        {
            violations.Add($"The write returned {outcome} and not its stale result.");
        }

        if (after != before)
        {
            violations.Add($"The stored row changed from {before} to {after}.");
        }

        return violations;
    }

    /// <summary>
    /// Tells the stale result of the store apart from every other failure. Only the exact exception type with the stale
    /// message of the store counts, so a disposed connection or another invalid operation is not read as stale.
    /// </summary>
    private static bool IsStaleLease(InvalidOperationException exception) =>
        exception.GetType() == typeof(InvalidOperationException)
        && exception.Message.Contains("is stale or no longer active", StringComparison.Ordinal);

    private static async Task<WriteOutcome> CommitAsync(PostgresDurableAgentSessionStore store, AgentSessionLease lease, CancellationToken cancellationToken)
    {
        using JsonDocument payload = JsonDocument.Parse("""{"turn":1}""");
        try
        {
            await store.CommitAsync(lease, payload.RootElement, cancellationToken);
            return WriteOutcome.Applied;
        }
        catch (InvalidOperationException exception) when (IsStaleLease(exception))
        {
            return WriteOutcome.Stale;
        }
    }

    private static async Task<WriteOutcome> RenewAsync(PostgresDurableAgentSessionStore store, AgentSessionLease lease, CancellationToken cancellationToken)
    {
        try
        {
            await store.RenewLeaseAsync(lease, cancellationToken);
            return WriteOutcome.Applied;
        }
        catch (InvalidOperationException exception) when (IsStaleLease(exception))
        {
            return WriteOutcome.Stale;
        }
    }

    /// <summary>The result of one write: it was applied, or the store gave its stale result.</summary>
    private enum WriteOutcome
    {
        Applied,
        Stale,
    }

    /// <summary>
    /// The statements of <see cref="PostgresDurableAgentSessionStore"/> as they were before the fix of B-13. Each
    /// checks the lease in the same scan that finds the row, which is before the row lock, so a lease that expires
    /// during the lock wait still authorizes the write. They stay here as the deliberately broken implementation.
    /// </summary>
    private static class SqlFromBeforeTheFix
    {
        public const string Commit = """
            UPDATE bifrost_effects.agent_session AS s
            SET payload = $5::json,
                revision = s.revision + 1,
                lease_token = NULL,
                lease_expires_at = NULL,
                updated_at = clock_timestamp()
            WHERE s.tenant = $1
              AND s.session_id = $2
              AND s.revision = $3
              AND s.lease_token = $4
              AND s.lease_expires_at > clock_timestamp()
            """;

        public const string Renew = """
            UPDATE bifrost_effects.agent_session AS s
            SET lease_expires_at = GREATEST(s.lease_expires_at, clock_timestamp() + $5),
                updated_at = clock_timestamp()
            WHERE s.tenant = $1
              AND s.session_id = $2
              AND s.revision = $3
              AND s.lease_token = $4
              AND s.lease_expires_at > clock_timestamp()
            """;
    }

    /// <summary>The stored session row. A case compares it before and after a write.</summary>
    private sealed record SessionRow(long Revision, string? Payload, Guid? LeaseToken, DateTimeOffset? LeaseExpiresAt, DateTimeOffset UpdatedAt);

    /// <summary>
    /// One private database with the installed migrations, a workload role, and a session store that connects as
    /// that role.
    /// </summary>
    private sealed class SessionBench : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string databaseName;
        private readonly string ownerConnectionString;
        private readonly LockWaitWorkloadRole role;
        private readonly NpgsqlDataSource workload;

        private SessionBench(
            string adminConnectionString,
            string databaseName,
            string ownerConnectionString,
            LockWaitWorkloadRole role,
            NpgsqlDataSource workload,
            TimeSpan leaseDuration)
        {
            this.adminConnectionString = adminConnectionString;
            this.databaseName = databaseName;
            this.ownerConnectionString = ownerConnectionString;
            this.role = role;
            this.workload = workload;
            this.LeaseDuration = leaseDuration;
            this.Store = new PostgresDurableAgentSessionStore(workload, options => options.LeaseDuration = leaseDuration);
        }

        public PostgresDurableAgentSessionStore Store { get; }

        public TimeSpan LeaseDuration { get; }

        public AgentSessionIdentity Session { get; } = new() { Tenant = "contoso", SessionId = "lease-case" };

        public string WorkloadConnectionString => this.role.ConnectionString;

        public static async Task WarmTemplateAsync()
        {
            string? baseConnectionString = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
            if (string.IsNullOrWhiteSpace(baseConnectionString))
            {
                return;
            }

            await using var leased = await PostgresTestTemplateDatabase.LeaseFromTemplateAsync(
                baseConnectionString,
                "agent_session_lease",
                "agent_lease",
                InitializeTemplateAsync);
        }

        public static async Task<SessionBench> CreateAsync(TimeSpan leaseDuration)
        {
            string baseConnectionString = LockWaitHarness.RequireConnectionString();
            (string databaseName, string owner, string adminConnectionString) = await PostgresTestTemplateDatabase.CreateFromTemplateAsync(
                baseConnectionString,
                "agent_session_lease",
                "agent_lease",
                InitializeTemplateAsync);
            LockWaitWorkloadRole? role = null;
            NpgsqlDataSource? workloadSource = null;
            try
            {
                role = await LockWaitWorkloadRole.CreateAsync(owner, "bifrost_effects");
                workloadSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(role.ConnectionString);
                return new SessionBench(adminConnectionString, databaseName, owner, role, workloadSource, leaseDuration);
            }
            catch
            {
                if (workloadSource is not null)
                {
                    await ProcessWorkloadSourceAsync(workloadSource);
                }

                if (role is not null)
                {
                    await ProcessRoleAsync(role);
                }

                try
                {
                    await ExecuteAsync(adminConnectionString, $"DROP DATABASE IF EXISTS {PgIdentifier.Quote(databaseName)} WITH (FORCE)");
                }
                catch
                {
                }

                throw;
            }

            static async ValueTask ProcessWorkloadSourceAsync(NpgsqlDataSource workloadSource)
            {
                try
                {
                    await workloadSource.DisposeAsync();
                }
                catch
                {
                }
            }

            static async ValueTask ProcessRoleAsync(LockWaitWorkloadRole role)
            {
                try
                {
                    await role.DisposeAsync();
                }
                catch
                {
                }
            }
        }

        /// <summary>Builds the lock-wait case of one write: the holder locks the session row and changes nothing.</summary>
        public LockWaitCase<WriteOutcome> Case(string name, string statement, SessionRow before, Func<CancellationToken, Task<WriteOutcome>> write) =>
            new()
            {
                Name = name,
                ConnectionString = this.role.ConnectionString,
                HolderSql = "SELECT 1 FROM bifrost_effects.agent_session WHERE tenant = 'contoso' AND session_id = 'lease-case' FOR UPDATE",
                LeaseExpiry = before.LeaseExpiresAt,
                BlockedStatement = statement,
                Release = LockWaitRelease.Rollback,
                Write = write,
            };

        /// <summary>Runs one statement from before the fix, with the parameters that the store binds, as the workload role.</summary>
        public async Task<WriteOutcome> RunSqlFromBeforeTheFixAsync<TLast>(string sql, AgentSessionLease lease, TLast last, CancellationToken cancellationToken)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.workload, cancellationToken);
            var connection = connectionScope.Connection;
            await using NpgsqlCommand command = new(sql, connection);
            PgParamBuilder.For(command.Parameters)
                .Text(lease.Session.Tenant)
                .Text(lease.Session.SessionId)
                .BigInt(lease.Version)
                .Uuid(lease.LeaseToken)
                .Custom(last);
            return await command.ExecuteNonQueryAsync(cancellationToken) == 1 ? WriteOutcome.Applied : WriteOutcome.Stale;
        }

        public async Task<SessionRow> ReadRowAsync()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.workload);
            var connection = connectionScope.Connection;
            await using NpgsqlCommand command = new(
                "SELECT revision, payload::text, lease_token, lease_expires_at, updated_at FROM bifrost_effects.agent_session WHERE tenant = $1 AND session_id = $2",
                connection);
            PgParamBuilder.For(command.Parameters)
                .Text(this.Session.Tenant)
                .Text(this.Session.SessionId);
            await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            return new SessionRow(
                reader.GetInt64(0),
                PgRowReader.Over(reader).StringOrNull(1),
                PgRowReader.Over(reader).GuidOrNull(2),
                PgRowReader.Over(reader).DateTimeOffsetOrNull(3),
                reader.GetFieldValue<DateTimeOffset>(4));
        }

        public async Task<long> RowCountAsync()
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.workload);
            var connection = connectionScope.Connection;
            await using NpgsqlCommand command = new("SELECT count(*) FROM bifrost_effects.agent_session", connection);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        /// <summary>Moves the expiry of the lease into the past, as when the owner stopped renewing it.</summary>
        public Task ExpireLeaseAsync() => ExecuteAsync(
            this.ownerConnectionString,
            "UPDATE bifrost_effects.agent_session SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = 'contoso' AND session_id = 'lease-case'");

        public async ValueTask DisposeAsync()
        {
            await this.Store.DisposeAsync();
            await this.workload.DisposeAsync();
            await this.role.DisposeAsync();
            await ExecuteAsync(this.adminConnectionString, $"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.databaseName)} WITH (FORCE)");
        }

        private static async Task InitializeTemplateAsync(string connectionString, CancellationToken cancellationToken)
        {
            await using NpgsqlDataSource ownerSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            await using PostgresDurableAgentSessionStore installer = new(ownerSource);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(ownerSource, cancellationToken);
            await using NpgsqlTransaction transaction = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
            await new PostgresAllocator().InitializeAsync(transaction, cancellationToken);
            await installer.InitializeAsync(transaction, cancellationToken);
            await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        }

        private static async Task ExecuteAsync(string connectionString, string sql)
        {
            await using var connectionLeaseScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
            var connection = connectionLeaseScope.Connection;
            await using NpgsqlCommand command = new(sql, connection);
            await command.ExecuteNonQueryAsync();
        }
    }
}
