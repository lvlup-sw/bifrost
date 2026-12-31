// =============================================================================
// <copyright file="ServerStepStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Globalization;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Buffers;
using Bifrost.Caching;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using BitFaster.Caching;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// Result of attempting a lease-fenced remote memo or effect write on <c>Bifrost.Server</c>. It is a closed outcome
/// (U-19, BFI009): each consumer handles every member, so a new member fails the build at each route.
/// </summary>
[Bifrost.Conventions.ClosedOutcome]
public enum LeaseFenceStatus
{
    /// <summary>The lease token matched the active unexpired allocator lease and the operation committed.</summary>
    Applied,

    /// <summary>The lease token signature was invalid or malformed.</summary>
    Unauthorized,

    /// <summary>The lease token targeted a different tenant or resource than the request body.</summary>
    Forbidden,

    /// <summary>The lease token has expired or was superseded on <c>bifrost_allocation.intent</c>.</summary>
    StaleLease,
}

/// <summary>
/// Persists lease-token-fenced remote handler sub-step memos in <c>bifrost_effects.attempt_step_memo</c>
/// and pre-authorized non-idempotent external effects in <c>bifrost_effects.review_case</c>.
/// </summary>
public sealed partial class ServerStepStore
{
    private const short ExternalEffectKind = 1;
    private const short ObservationUncertain = 1;
    private const short ObservationAborted = 2;
    private const short ObservationApplied = 3;
    private static readonly long DefaultReplayTicks = TimeSpan.FromDays(7).Ticks;

    private const string LoadMemosSql = """
        SELECT m.step_key, m.schema_id, m.payload::text,
               CASE WHEN m.schema_id = 'bifrost:operation-quota.v1' AND length($2) = 32 THEN EXISTS (
                   SELECT 1 FROM bifrost_effects.attempt_step_memo
                   WHERE tenant = $1 AND effect_scope = '' AND step_key = 'bind:' || $2 || ':' || m.step_key
               ) ELSE false END
        FROM bifrost_effects.attempt_step_memo m
        WHERE m.tenant = $1 AND m.effect_scope = $2
        ORDER BY step_key
        """;

    /// <summary>
    /// Calls <c>bifrost_server.write_attempt_step_memos_batch_v1</c> to persist a coalesced batch of sub-step memos
    /// under carrier (<c>bifrost_allocation.intent</c>) or kernel (<c>workflow_slot</c> + <c>workflow_run</c>)
    /// <c>FOR SHARE</c> lease fences locked in canonical key order with post-lock <c>clock_timestamp()</c> (U-10, PG001, PG003).
    /// </summary>
    private const string WriteMemosBatchCallSql =
        "SELECT o_ord, o_applied, o_payload, o_schema_id, o_forbidden FROM bifrost_server.write_attempt_step_memos_batch_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";

    /// <summary>
    /// Locks the carrier lease of an effect permit or observation and decides whether it is active. The statement
    /// follows the ownership protocol of U-10. <c>locked</c> first locks the intent row by its identity. Then
    /// <c>checked</c> samples <c>clock_timestamp()</c> once, after the lock, and only a lease whose expiry is later
    /// than that sample is active. A check of the expiry in the scan that finds the row runs before the lock: after a
    /// lock wait it can accept a lease that expired during the wait, so the time check is outside that scan. The lock
    /// stays until the transaction ends, so no other owner can take the lease before the permit or observation commits.
    /// </summary>
    private const string LockActiveLeaseSql = """
        WITH locked AS MATERIALIZED (
            SELECT lease_expires_at
            FROM bifrost_allocation.intent
            WHERE tenant = $1
              AND invocation_id = $2
              AND generation = $3
              AND work_id = $4
              AND lease_id = $5
              AND outcome_kind IS NULL
            FOR NO KEY UPDATE
        ),
        checked AS MATERIALIZED (
            SELECT locked.lease_expires_at, clock_timestamp() AS observed_at FROM locked
        )
        SELECT 1 FROM checked WHERE lease_expires_at > observed_at
        """;

    // An effect permit refers to an intent row, and recovery finds an unconfirmed effect through that row. A run with
    // a kernel lease has none, so the permit transaction first gives the run a carrier lease with the same ids.
    private const string MaterializeCarrierSql = "SELECT bifrost_server.materialize_carrier_v2($1, $2, $3, $4, $5)";

    private const string HasUnconfirmedEffectSql = """
        SELECT EXISTS (
            SELECT 1
            FROM bifrost_effects.review_case
            WHERE tenant = $1
              AND invocation_id = $2
              AND work_id = $3
              AND kind = 1
              AND (observation IS NULL OR observation = 1)
        )
        """;

    private readonly NpgsqlDataSource dataSource;
    private readonly ServerLeaseTokenCodec tokenCodec;
    private readonly TimeProvider clock;
    private readonly ServerMemoWriteLane? memoLane;
    private readonly ConcurrentDictionary<string, ActiveFetchAttempt> activeFetch = new(StringComparer.Ordinal);
    private readonly ICache<(string Tenant, Guid InvocationId, Guid WorkId), byte> touchedEffectPermits =
        BoundedCache.Lru<(string Tenant, Guid InvocationId, Guid WorkId), byte>(65_536);

    internal bool HasTouchedExternalEffectPermit(string tenant, Guid invocationId, Guid workId) =>
        this.touchedEffectPermits.TryGet((tenant, invocationId, workId), out _);

    internal ActiveFetchAttempt TrackFetch(string token, FetchHandlerBinding binding) => new(this, token, binding);

    internal bool AdmitsCallback(string? query, bool hasBinding, string tenant, string token)
    {
        if (string.IsNullOrEmpty(token)) return false;
        if (this.activeFetch.TryGetValue(token, out var attempt))
            return attempt.Binding.Query == query && attempt.Binding.Tenant == tenant;
        return !hasBinding;
    }

    // The endpoint check rejects misrouted requests. Only the ticket acquired
    // after token validation admits a write, through commit or rollback.
    internal sealed class ActiveFetchAttempt : IAsyncDisposable
    {
        private readonly Lock gate = new();
        private readonly ServerStepStore store;
        private readonly string token;
        private int writers;
        private bool closed;
        private TaskCompletionSource? drained;

        internal ActiveFetchAttempt(ServerStepStore store, string token, FetchHandlerBinding binding)
        {
            this.store = store;
            this.token = token;
            this.Binding = binding;
            if (!binding.Callbacks || !store.activeFetch.TryAdd(token, this))
                throw new InvalidOperationException("Fetch callbacks require a unique synchronous attempt.");
        }

        internal FetchHandlerBinding Binding { get; }

        internal IDisposable? TryEnter()
        {
            lock (this.gate)
            {
                if (this.closed) return null;
                this.writers++;
                return new Writer(this);
            }
        }

        internal ValueTask CloseAsync()
        {
            lock (this.gate)
            {
                if (!this.closed)
                {
                    this.closed = true;
                    this.store.activeFetch.TryRemove(new KeyValuePair<string, ActiveFetchAttempt>(this.token, this));
                }

                if (this.writers == 0) return ValueTask.CompletedTask;
                this.drained ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                return new ValueTask(this.drained.Task);
            }
        }

        public ValueTask DisposeAsync() => this.CloseAsync();

        private sealed class Writer(ActiveFetchAttempt attempt) : IDisposable
        {
            private ActiveFetchAttempt? owner = attempt;

            public void Dispose()
            {
                if (Interlocked.Exchange(ref this.owner, null) is not { } active) return;
                lock (active.gate)
                {
                    if (--active.writers == 0) active.drained?.TrySetResult();
                }
            }
        }
    }

    /// <summary>Initializes a new instance of the <see cref="ServerStepStore"/> class.</summary>
    /// <param name="dataSource">The workload PostgreSQL data source.</param>
    /// <param name="tokenCodec">The scoped lease token verifier.</param>
    /// <param name="clock">Optional clock for token expiration checks.</param>
    public ServerStepStore(
        NpgsqlDataSource dataSource,
        ServerLeaseTokenCodec tokenCodec,
        TimeProvider? clock = null)
        : this(dataSource, tokenCodec, clock, memoLane: null)
    {
    }

    internal ServerStepStore(
        NpgsqlDataSource dataSource,
        ServerLeaseTokenCodec tokenCodec,
        TimeProvider? clock,
        ServerMemoWriteLane? memoLane)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(tokenCodec);
        this.dataSource = dataSource;
        this.tokenCodec = tokenCodec;
        this.clock = clock ?? TimeProvider.System;
        this.memoLane = memoLane;
    }

    /// <summary>Computes a <c>sha256:&lt;64 lowercase hex&gt;</c> digest over the UTF-8 JSON representation of <paramref name="element"/>.</summary>
    /// <param name="element">The JSON payload.</param>
    /// <returns>The prefixed lowercase SHA-256 digest.</returns>
    public static string ComputePrefixedSha256(JsonElement element)
    {
        ReadOnlySpan<byte> utf8 = JsonMarshal.GetRawUtf8Value(element);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(utf8, hash);
        return string.Create(71, hash, static (chars, digest) =>
        {
            "sha256:".CopyTo(chars);
            Convert.TryToHexStringLower(digest, chars[7..], out _);
        });
    }

    /// <summary>Reads all previously committed sub-step memos for <c>(tenant, effectScope)</c> in a single query.</summary>
    /// <param name="tenant">The owning tenant.</param>
    /// <param name="effectScope">The invariant visit effect scope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The ordered memo entries for inline retry hydration.</returns>
    public async ValueTask<IReadOnlyList<HandlerMemoEntryV1>> LoadMemoSnapshotAsync(
        string tenant,
        string effectScope,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(effectScope);

        var entries = new List<HandlerMemoEntryV1>();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(LoadMemosSql, connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(effectScope);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string stepKey = reader.GetString(0);
            string? schemaId = PgRowReader.Over(reader).StringOrNull(1);
            bool metered = reader.GetBoolean(3);
            string rawJson = metered ? "true" : reader.GetString(2);
            JsonElement value = DetachedJson.ParseElement(rawJson);
            entries.Add(new HandlerMemoEntryV1
            {
                StepKey = stepKey,
                Metered = metered ? true : null,
                SchemaId = schemaId,
                Digest = ComputePrefixedSha256(value),
                Value = value,
            });
        }

        return entries;
    }

    /// <summary>
    /// Persists a sub-step memo under the active lease token fence, rejecting expired, evicted, or cross-effect-scope writes.
    /// </summary>
    /// <param name="request">The fenced memo write request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The fence status, stored JSON payload, and stored schema identifier when applied.</returns>
    [Bifrost.Conventions.HotExecutionPath]
    public ValueTask<(LeaseFenceStatus Status, JsonElement? StoredValue, string? StoredSchemaId)> WriteFencedMemoAsync(
        ServerMemoWriteRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        string rawValueJson = request.Value switch
        {
            null => "null",
            JsonElement element => element.GetRawText(),
            _ => JsonSerializer.Serialize(request.Value, ServerWireJson.Options),
        };
        return this.WriteFencedMemoRawAsync(
            request.LeaseToken,
            request.Tenant,
            request.EffectScope,
            request.InvocationId,
            request.WorkId,
            request.StepKey,
            request.SchemaId,
            rawValueJson,
            parseStoredValue: true,
            cancellationToken);
    }

    [Bifrost.Conventions.HotExecutionPath]
    internal async ValueTask<(LeaseFenceStatus Status, JsonElement? StoredValue, string? StoredSchemaId)> WriteFencedMemoRawAsync(
        string leaseToken,
        string tenant,
        string effectScope,
        Guid? invocationId,
        Guid? workId,
        string stepKey,
        string? schemaId,
        string rawValueJson,
        bool parseStoredValue,
        CancellationToken cancellationToken = default)
    {
        var check = this.VerifyTokenClaims(
            leaseToken,
            tenant,
            effectScope,
            invocationId,
            workId,
            out var claims, out var callback);
        using var writer = callback;
        if (check != LeaseFenceStatus.Applied || claims is null)
        {
            return (check, null, null);
        }

        var item = new ServerMemoWriteLane.MemoWriteBatchItem(
            claims.Tenant,
            claims.InvocationId,
            claims.Generation,
            claims.WorkId,
            claims.LeaseId,
            claims.EffectScope,
            stepKey,
            schemaId,
            rawValueJson,
            parseStoredValue);

        bool batchSafe = IsPostgresJsonbCompatible(rawValueJson, stepKey, schemaId);
        ServerMemoWriteLane.MemoWriteBatchOutcome outcome = batchSafe && this.memoLane is { } lane
            ? await lane.EnqueueAsync(item, cancellationToken)
            : await this.ExecuteSingleMemoWriteAsync(item, cancellationToken);
        if (outcome.Fault is not null)
        {
            ExceptionDispatchInfo.Throw(outcome.Fault);
        }

        return (outcome.Status, outcome.StoredValue, outcome.StoredSchemaId);
    }

    private static bool IsPostgresJsonbCompatible(string rawValueJson, string stepKey, string? schemaId)
    {
        if (stepKey.IndexOf('\0') >= 0 || (schemaId is not null && schemaId.IndexOf('\0') >= 0))
        {
            return false;
        }

        if (rawValueJson.IndexOf('\0') >= 0)
        {
            return false;
        }

        return !ContainsEscapedNullCodePoint(rawValueJson);
    }

    private static bool ContainsEscapedNullCodePoint(string json)
    {
        int index = 0;
        while ((index = json.IndexOf("\\u0000", index, StringComparison.OrdinalIgnoreCase)) >= 0)
        {
            if ((CountPrecedingBackslashes(json, index) & 1) == 0)
            {
                return true;
            }

            index += 6;
        }

        return false;
    }

    private static int CountPrecedingBackslashes(string json, int index)
    {
        int backslashes = 0;
        for (int i = index - 1; i >= 0 && json[i] == '\\'; i--)
        {
            backslashes++;
        }

        return backslashes;
    }

    private static bool IsPostgresDataError(PostgresException exception) =>
        exception.SqlState is { Length: >= 2 } state && state.StartsWith("22", StringComparison.Ordinal);

    private async ValueTask<ServerMemoWriteLane.MemoWriteBatchOutcome> ExecuteSingleMemoWriteAsync(
        ServerMemoWriteLane.MemoWriteBatchItem item,
        CancellationToken cancellationToken)
    {
        using var inputLease = PooledArrayLease<ServerMemoWriteLane.MemoWriteBatchItem>.Rent(1);
        using var outputLease = PooledArrayLease<ServerMemoWriteLane.MemoWriteBatchOutcome>.Rent(1);
        inputLease.Span[0] = item;
        outputLease.Span[0] = new ServerMemoWriteLane.MemoWriteBatchOutcome(LeaseFenceStatus.StaleLease, null, null);
        await ExecuteMemoWriteBatchCoreAsync(this.dataSource, inputLease.Memory[..1], outputLease.Memory[..1], cancellationToken);
        return outputLease.Span[0];
    }

    internal static async ValueTask ExecuteMemoWriteBatchAsync(
        NpgsqlDataSource dataSource,
        ReadOnlyMemory<ServerMemoWriteLane.MemoWriteBatchItem> inputs,
        Memory<ServerMemoWriteLane.MemoWriteBatchOutcome> outputs,
        CancellationToken cancellationToken)
    {
        PostgresException? batchFault = null;
        try
        {
            await ExecuteMemoWriteBatchCoreAsync(dataSource, inputs, outputs, cancellationToken);
            return;
        }
        catch (PostgresException ex) when (inputs.Length > 1 && IsPostgresDataError(ex))
        {
            batchFault = ex;
        }

        _ = batchFault;
        for (int i = 0; i < inputs.Length; i++)
        {
            var isolatedOutcome = await ExecuteMemoWriteIsolatedAsync(dataSource, inputs.Span[i], cancellationToken);
            outputs.Span[i] = isolatedOutcome;
        }
    }

    private static async ValueTask<ServerMemoWriteLane.MemoWriteBatchOutcome> ExecuteMemoWriteIsolatedAsync(
        NpgsqlDataSource dataSource,
        ServerMemoWriteLane.MemoWriteBatchItem item,
        CancellationToken cancellationToken)
    {
        using var singleIn = PooledArrayLease<ServerMemoWriteLane.MemoWriteBatchItem>.Rent(1);
        using var singleOut = PooledArrayLease<ServerMemoWriteLane.MemoWriteBatchOutcome>.Rent(1);
        singleIn.Span[0] = item;
        singleOut.Span[0] = new ServerMemoWriteLane.MemoWriteBatchOutcome(LeaseFenceStatus.StaleLease, null, null);
        try
        {
            await ExecuteMemoWriteBatchCoreAsync(dataSource, singleIn.Memory[..1], singleOut.Memory[..1], cancellationToken);
            return singleOut.Span[0];
        }
        catch (PostgresException ex) when (IsPostgresDataError(ex))
        {
            return new ServerMemoWriteLane.MemoWriteBatchOutcome(LeaseFenceStatus.StaleLease, null, null, Fault: ex);
        }
    }

    private static async ValueTask ExecuteMemoWriteBatchCoreAsync(
        NpgsqlDataSource dataSource,
        ReadOnlyMemory<ServerMemoWriteLane.MemoWriteBatchItem> inputs,
        Memory<ServerMemoWriteLane.MemoWriteBatchOutcome> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        using var ords = PooledUnnestColumn<int>.Rent(count);
        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var invocationIds = PooledUnnestColumn<Guid>.Rent(count);
        using var generations = PooledUnnestColumn<long>.Rent(count);
        using var workIds = PooledUnnestColumn<Guid>.Rent(count);
        using var leaseIds = PooledUnnestColumn<Guid>.Rent(count);
        using var effectScopes = PooledUnnestColumn<string>.Rent(count);
        using var stepKeys = PooledUnnestColumn<string>.Rent(count);
        using var schemaIds = PooledUnnestColumn<string?>.Rent(count);
        using var payloads = PooledUnnestColumn<string>.Rent(count);

        PopulateMemoWriteBatchArrays(
            inputs.Span,
            ords.Span,
            tenants.Span,
            invocationIds.Span,
            generations.Span,
            workIds.Span,
            leaseIds.Span,
            effectScopes.Span,
            stepKeys.Span,
            schemaIds.Span,
            payloads.Span);

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var command = new NpgsqlCommand(WriteMemosBatchCallSql, connectionScope.Connection);
        PgParamBuilder.For(command.Parameters)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Uuid, invocationIds)
            .Array(NpgsqlDbType.Bigint, generations)
            .Array(NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlDbType.Uuid, leaseIds)
            .Array(NpgsqlDbType.Text, effectScopes)
            .Array(NpgsqlDbType.Text, stepKeys)
            .Array(NpgsqlDbType.Text, schemaIds)
            .Array(NpgsqlDbType.Text, payloads);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await ReadMemoWriteBatchOutcomesAsync(reader, inputs, outputs, cancellationToken);
    }

    private static void PopulateMemoWriteBatchArrays(
        ReadOnlySpan<ServerMemoWriteLane.MemoWriteBatchItem> items,
        Span<int> ords,
        Span<string> tenants,
        Span<Guid> invocationIds,
        Span<long> generations,
        Span<Guid> workIds,
        Span<Guid> leaseIds,
        Span<string> effectScopes,
        Span<string> stepKeys,
        Span<string?> schemaIds,
        Span<string> payloads)
    {
        for (int i = 0; i < items.Length; i++)
        {
            var item = items[i];
            ords[i] = i;
            tenants[i] = item.Tenant;
            invocationIds[i] = item.InvocationId;
            generations[i] = item.Generation;
            workIds[i] = item.WorkId;
            leaseIds[i] = item.LeaseId;
            effectScopes[i] = item.EffectScope;
            stepKeys[i] = item.StepKey;
            schemaIds[i] = item.SchemaId;
            payloads[i] = item.RawValueJson;
        }
    }

    private static async ValueTask ReadMemoWriteBatchOutcomesAsync(
        NpgsqlDataReader reader,
        ReadOnlyMemory<ServerMemoWriteLane.MemoWriteBatchItem> inputs,
        Memory<ServerMemoWriteLane.MemoWriteBatchOutcome> outputs,
        CancellationToken cancellationToken)
    {
        for (int i = 0; i < outputs.Length; i++)
        {
            outputs.Span[i] = new ServerMemoWriteLane.MemoWriteBatchOutcome(LeaseFenceStatus.StaleLease, null, null);
        }

        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            if ((uint)ord >= (uint)outputs.Length)
            {
                continue;
            }

            if (!row.Boolean(1) || row.IsNull(2))
            {
                outputs.Span[ord] = new ServerMemoWriteLane.MemoWriteBatchOutcome(ServerAlertSignals.StaleResult(), null, null);
                continue;
            }

            if (row.Boolean(4))
            {
                outputs.Span[ord] = new ServerMemoWriteLane.MemoWriteBatchOutcome(LeaseFenceStatus.Forbidden, null, null);
                continue;
            }

            JsonElement? storedValue = inputs.Span[ord].ParseStoredValue
                ? DetachedJson.ParseElement(row.String(2))
                : null;
            string? storedSchemaId = row.StringOrNull(3);
            outputs.Span[ord] = new ServerMemoWriteLane.MemoWriteBatchOutcome(
                LeaseFenceStatus.Applied,
                storedValue,
                storedSchemaId);
        }
    }

    /// <summary>
    /// Acquires a durable pre-execution permit in <c>bifrost_effects.review_case</c> fenced by <paramref name="request"/>'s lease token.
    /// </summary>
    /// <param name="request">The unary effect authorization request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The fence status and response payload when authorized or replayed.</returns>
    /// <remarks>A prior abort authorizes a new send only when its evidence covers the latest permit.</remarks>
    public async ValueTask<(LeaseFenceStatus Status, EffectAuthorizeResponseV1? Response)> AuthorizeEffectAsync(
        EffectAuthorizeRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        using var activity = BifrostServerTelemetry.Source.StartActivity("bifrost.server.effect.authorize");
        if (!Guid.TryParse(request.InvocationId, out Guid invocationId) || !Guid.TryParse(request.WorkId, out Guid workId))
        {
            return (LeaseFenceStatus.Unauthorized, null);
        }

        var check = this.VerifyTokenClaims(request.LeaseToken, request.Tenant, request.EffectScope, invocationId, workId, out var claims, out var callback);
        using var writer = callback;
        if (check != LeaseFenceStatus.Applied || claims is null)
        {
            return (check, null);
        }

        if (claims.MeteredLaunch.HasValue) return (LeaseFenceStatus.Forbidden, null);
        this.touchedEffectPermits.AddOrUpdate((claims.Tenant, claims.InvocationId, claims.WorkId), 1);
        Guid occurrenceId = ServerIdentity.DeriveGuid("effect-scope", claims.Tenant, claims.EffectScope);
        Guid caseId = ServerIdentity.DeriveGuid("effect-case", claims.Tenant, occurrenceId.ToString("N"), request.EffectKey);
        BifrostServerTelemetry.SetEffectTags(activity, claims.InvocationId, claims.WorkId, caseId);

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        if (!await LockActiveLeaseAsync(tx, claims, cancellationToken) &&
            !await MaterializeCarrierAsync(tx, claims, cancellationToken) &&
            !await LockActiveLeaseAsync(tx, claims, cancellationToken))
        {
            return (ServerAlertSignals.StaleResult(), null);
        }

        await using var existingCmd = new NpgsqlCommand(
            """
            SELECT revision, last_send_revision, observation, evidence, payload_digest, invocation_id, work_id, destination,
                   proof_revision
            FROM bifrost_effects.review_case
            WHERE tenant = $1 AND case_id = $2
            FOR UPDATE
            """,
            connection,
            tx);
        PgParamBuilder.For(existingCmd.Parameters)
            .Text(claims.Tenant)
            .Uuid(caseId);

        long existingRev = 0;
        long? lastSendRev = null;
        short? observation = null;
        string? evidence = null;
        string? storedDigest = null;
        string? destination = null;
        long? proofRevision = null;
        Guid existingInvocationId = default;
        Guid existingWorkId = default;
        bool found = false;
        await using (var reader = await existingCmd.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                found = true;
                existingRev = reader.GetInt64(0);
                lastSendRev = PgRowReader.Over(reader).Int64OrNull(1);
                observation = PgRowReader.Over(reader).Int16OrNull(2);
                evidence = PgRowReader.Over(reader).StringOrNull(3);
                storedDigest = PgRowReader.Over(reader).StringOrNull(4);
                existingInvocationId = reader.GetGuid(5);
                existingWorkId = reader.GetGuid(6);
                destination = PgRowReader.Over(reader).StringOrNull(7);
                proofRevision = PgRowReader.Over(reader).Int64OrNull(8);
            }
        }

        if (!found)
        {
            await InsertReviewCaseAsync(
                tx,
                claims,
                caseId,
                occurrenceId,
                request.EffectKey,
                request.Resource,
                request.PayloadDigest,
                observation: null,
                evidence: null,
                cancellationToken);

            await AppendEffectEventAsync(tx, claims.Tenant, caseId, 1, claims.LeaseId, observation: null, proofRevision: null, "{\"event\":\"authorized\"}", cancellationToken);
            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
            return (LeaseFenceStatus.Applied, new EffectAuthorizeResponseV1
            {
                Disposition = EffectPermitDispositionV1.Granted,
                PermitId = PermitId(caseId, 1),
                FenceRevision = 1,
            });
        }

        bool sameResource = string.Equals(destination, request.Resource, StringComparison.Ordinal);
        if (!sameResource || !string.Equals(storedDigest, request.PayloadDigest, StringComparison.Ordinal))
        {
            Guid conflictCaseId = ServerIdentity.DeriveGuid(
                "effect-conflict",
                claims.Tenant,
                caseId.ToString("N"),
                claims.WorkId.ToString("N"),
                request.Resource,
                request.PayloadDigest);
            string conflictEvidence = JsonSerializer.Serialize(new
            {
                reason = sameResource ? "PayloadDigestMismatch" : "DestinationMismatch",
                originalCaseId = caseId.ToString("N"),
                storedDigest,
                requestedDigest = request.PayloadDigest,
            });
            await RecordConflictAsync(
                tx,
                claims,
                conflictCaseId,
                occurrenceId,
                request.EffectKey,
                request.Resource,
                request.PayloadDigest,
                conflictEvidence,
                cancellationToken);
            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
            return (LeaseFenceStatus.Applied, new EffectAuthorizeResponseV1
            {
                Disposition = EffectPermitDispositionV1.QuarantinedReviewRequired,
                PermitId = PermitId(caseId, lastSendRev ?? existingRev),
                FenceRevision = (int)Math.Clamp(existingRev, 1, int.MaxValue),
            });
        }

        if (observation == ObservationApplied)
        {
            object? recorded = null;
            if (!string.IsNullOrWhiteSpace(evidence))
            {
                recorded = DetachedJson.ParseElement(evidence);
            }

            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
            return (LeaseFenceStatus.Applied, new EffectAuthorizeResponseV1
            {
                Disposition = EffectPermitDispositionV1.AlreadyObserved,
                PermitId = PermitId(caseId, lastSendRev ?? existingRev),
                FenceRevision = (int)Math.Clamp(existingRev, 1, int.MaxValue),
                RecordedObservation = recorded,
            });
        }

        if (observation == ObservationAborted && lastSendRev.HasValue && proofRevision == lastSendRev)
        {
            long nextRev = existingRev + 1;
            await using var reopen = new NpgsqlCommand(
                """
                UPDATE bifrost_effects.review_case
                SET revision = $3,
                    last_send_revision = $3,
                    work_id = $4,
                    owner = $5,
                    invocation_id = $6,
                    generation = $7,
                    scope = $8,
                    observation = NULL,
                    evidence = NULL,
                    proof_revision = NULL
                WHERE tenant = $1 AND case_id = $2
                """,
                connection,
                tx);
            PgParamBuilder.For(reopen.Parameters)
                .Text(claims.Tenant)
                .Uuid(caseId)
                .BigInt(nextRev)
                .Uuid(claims.WorkId)
                .Text(claims.LeaseId.ToString("N"))
                .Uuid(claims.InvocationId)
                .BigInt(claims.Generation)
                .Text(claims.Scope);
            await reopen.ExecuteNonQueryAsync(cancellationToken);

            await AppendEffectEventAsync(tx, claims.Tenant, caseId, nextRev, claims.LeaseId, observation: null, proofRevision: null, "{\"event\":\"reauthorized\"}", cancellationToken);
            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
            return (LeaseFenceStatus.Applied, new EffectAuthorizeResponseV1
            {
                Disposition = EffectPermitDispositionV1.Granted,
                PermitId = PermitId(caseId, nextRev),
                FenceRevision = (int)Math.Clamp(nextRev, 1, int.MaxValue),
            });
        }

        if (existingInvocationId != claims.InvocationId || existingWorkId != claims.WorkId)
        {
            Guid reenterConflictCaseId = ServerIdentity.DeriveGuid(
                "effect-unconfirmed-reentry",
                claims.Tenant,
                caseId.ToString("N"),
                claims.WorkId.ToString("N"));
            string reentryEvidence = JsonSerializer.Serialize(new
            {
                reason = "PriorPermitUnconfirmed",
                originalCaseId = caseId.ToString("N"),
            });
            await RecordConflictAsync(
                tx,
                claims,
                reenterConflictCaseId,
                occurrenceId,
                request.EffectKey,
                request.Resource,
                request.PayloadDigest,
                reentryEvidence,
                cancellationToken);
        }

        await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        return (LeaseFenceStatus.Applied, new EffectAuthorizeResponseV1
        {
            Disposition = EffectPermitDispositionV1.QuarantinedReviewRequired,
            PermitId = PermitId(caseId, lastSendRev ?? existingRev),
            FenceRevision = (int)Math.Clamp(existingRev, 1, int.MaxValue),
        });
    }

    /// <summary>
    /// Records the post-I/O observation for an authorized external effect permit under the active lease token fence.
    /// </summary>
    /// <param name="request">The unary effect observation request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The fence status and committed observation response.</returns>
    public async ValueTask<(LeaseFenceStatus Status, EffectObserveResponseV1? Response)> ObserveEffectAsync(
        EffectObserveRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        using var activity = BifrostServerTelemetry.Source.StartActivity("bifrost.server.effect.observe");
        if (!Guid.TryParse(request.InvocationId, out Guid invocationId) ||
            !Guid.TryParse(request.WorkId, out Guid workId))
        {
            return (LeaseFenceStatus.Unauthorized, null);
        }

        var check = this.VerifyTokenClaims(request.LeaseToken, request.Tenant, request.EffectScope, invocationId, workId, out var claims, out var callback);
        using var writer = callback;
        if (check != LeaseFenceStatus.Applied || claims is null)
        {
            return (check, null);
        }

        if (claims.MeteredLaunch.HasValue) return (LeaseFenceStatus.Forbidden, null);
        Guid occurrenceId = ServerIdentity.DeriveGuid("effect-scope", claims.Tenant, claims.EffectScope);
        Guid caseId = ServerIdentity.DeriveGuid("effect-case", claims.Tenant, occurrenceId.ToString("N"), request.EffectKey);
        if (request.PermitId is not { Length: > 33 and <= 52 } permit || permit[32] != '.' ||
            !long.TryParse(permit.AsSpan(33), NumberStyles.None, CultureInfo.InvariantCulture, out long sendRevision) ||
            sendRevision <= 0 || permit != PermitId(caseId, sendRevision))
        {
            return (ServerAlertSignals.StaleResult(), null);
        }

        BifrostServerTelemetry.SetEffectTags(activity, claims.InvocationId, claims.WorkId, caseId);

        short obsCode = request.Outcome switch
        {
            EffectObservationDispositionV1.Applied => ObservationApplied,
            EffectObservationDispositionV1.Aborted => ObservationAborted,
            _ => ObservationUncertain,
        };
        string evidenceJson = request.Observation is JsonElement obsElement
            ? obsElement.GetRawText()
            : request.Observation is not null
                ? JsonSerializer.Serialize(request.Observation)
                : JsonSerializer.Serialize(new { outcome = request.Outcome.ToString(), reason = request.Reason });

        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        if (!await LockActiveLeaseAsync(tx, claims, cancellationToken))
        {
            return (ServerAlertSignals.StaleResult(), null);
        }

        await using var update = new NpgsqlCommand(
            """
            WITH owned AS MATERIALIZED (
                SELECT tenant, case_id, revision, observation, evidence, proof_revision
                FROM bifrost_effects.review_case
                WHERE tenant = $1 AND case_id = $2 AND item_key = $5 AND occurrence_id = $6
                  AND work_id = $7 AND invocation_id = $8 AND owner = $9 AND last_send_revision = $10
                  AND generation = $11 AND scope = $12 AND kind = 1 AND adapter_version = 'bifrost.handler.v1'
                FOR UPDATE
            ), applied AS (
                UPDATE bifrost_effects.review_case c
                SET revision = c.revision + 1, observation = $3, evidence = $4,
                    proof_revision = CASE WHEN $3 = 2 THEN c.last_send_revision ELSE NULL END
                FROM owned o
                WHERE c.tenant = o.tenant AND c.case_id = o.case_id
                  AND o.revision = $10 AND c.revision = o.revision AND o.observation IS NULL
                RETURNING c.revision, c.proof_revision
            )
            SELECT revision, proof_revision, true FROM applied
            UNION ALL
            SELECT revision, proof_revision, false FROM owned
            WHERE revision = $10 + 1 AND observation = $3 AND evidence = $4
            """,
            connection,
            tx);
        PgParamBuilder.For(update.Parameters)
            .Text(claims.Tenant)
            .Uuid(caseId)
            .SmallInt(obsCode)
            .Text(evidenceJson)
            .Text(request.EffectKey)
            .Uuid(occurrenceId)
            .Uuid(claims.WorkId)
            .Uuid(claims.InvocationId)
            .Text(claims.LeaseId.ToString("N"))
            .BigInt(sendRevision)
            .BigInt(claims.Generation)
            .Text(claims.Scope);

        bool inserted;
        long newRevision;
        long? proofRevision;
        await using (var reader = await update.ExecuteReaderAsync(cancellationToken))
        {
            if (!await reader.ReadAsync(cancellationToken))
            {
                return (ServerAlertSignals.StaleResult(), null);
            }

            inserted = reader.GetBoolean(2);
            newRevision = reader.GetInt64(0);
            proofRevision = PgRowReader.Over(reader).Int64OrNull(1);
        }

        if (inserted)
            await AppendEffectEventAsync(tx, claims.Tenant, caseId, newRevision, claims.LeaseId, obsCode, proofRevision, evidenceJson, cancellationToken);
        await FencedCommit.CommitOnceAsync(tx, cancellationToken);

        return (LeaseFenceStatus.Applied, new EffectObserveResponseV1
        {
            Acknowledged = true,
            Quarantined = obsCode == ObservationUncertain,
            RecordedRevision = (int)Math.Clamp(newRevision, 1, int.MaxValue),
        });
    }

    /// <summary>
    /// Checks whether <c>(tenant, invocationId, workId)</c> holds any external effect permit whose observation
    /// was never confirmed (<c>NULL</c> or <c>uncertain</c>), requiring <c>ReviewRequired</c> quarantine.
    /// </summary>
    /// <param name="tenant">The tenant partition.</param>
    /// <param name="invocationId">The invocation identifier.</param>
    /// <param name="workId">The allocator work identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true"/> if an unconfirmed external effect permit exists.</returns>
    public async ValueTask<bool> HasUnconfirmedExternalEffectsAsync(
        string tenant,
        Guid invocationId,
        Guid workId,
        CancellationToken cancellationToken = default)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(HasUnconfirmedEffectSql, connection);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Uuid(invocationId)
            .Uuid(workId);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    internal static async ValueTask<bool> HasUnconfirmedExternalEffectsInTransactionAsync(
        NpgsqlTransaction tx,
        string tenant,
        Guid invocationId,
        Guid workId,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(HasUnconfirmedEffectSql, tx.Connection, tx);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Uuid(invocationId)
            .Uuid(workId);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static async Task InsertReviewCaseAsync(
        NpgsqlTransaction tx,
        ScopedLeaseTokenClaims claims,
        Guid caseId,
        Guid occurrenceId,
        string effectKey,
        string resource,
        string payloadDigest,
        short? observation,
        string? evidence,
        CancellationToken cancellationToken)
    {
        await using var insertCase = new NpgsqlCommand(
            """
            INSERT INTO bifrost_effects.review_case (
                tenant, scope, generation, invocation_id, case_id, work_id, kind,
                occurrence_id, item_key, destination, account, adapter_version, payload_digest,
                replay_ticks, first_send_at, replay_until, last_send_revision, created_at,
                revision, owner, observation, evidence, proof_revision
            )
            VALUES (
                $1, $2, $3, $4, $5, $6, $7,
                $8, $9, $10, $1, 'bifrost.handler.v1', $11,
                $12, clock_timestamp(), clock_timestamp() + interval '7 days', 1, clock_timestamp(),
                1, $13, $14, $15, NULL
            )
            """,
            tx.Connection,
            tx);
        PgParamBuilder.For(insertCase.Parameters)
            .Text(claims.Tenant)
            .Text(claims.Scope)
            .BigInt(claims.Generation)
            .Uuid(claims.InvocationId)
            .Uuid(caseId)
            .Uuid(claims.WorkId)
            .SmallInt(ExternalEffectKind)
            .Uuid(occurrenceId)
            .Text(effectKey)
            .Text(resource)
            .Text(payloadDigest)
            .BigInt(DefaultReplayTicks)
            .Text(claims.LeaseId.ToString("N"))
            .SmallInt((short?)observation)
            .Text(evidence);
        await insertCase.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async Task RecordConflictAsync(
        NpgsqlTransaction tx,
        ScopedLeaseTokenClaims claims,
        Guid caseId,
        Guid occurrenceId,
        string effectKey,
        string resource,
        string payloadDigest,
        string evidence,
        CancellationToken cancellationToken)
    {
        await using var upsert = new NpgsqlCommand(
            """
            INSERT INTO bifrost_effects.review_case (
                tenant, scope, generation, invocation_id, case_id, work_id, kind,
                occurrence_id, item_key, destination, account, adapter_version, payload_digest,
                replay_ticks, first_send_at, replay_until, last_send_revision, created_at,
                revision, owner, observation, evidence, proof_revision
            )
            VALUES (
                $1, $2, $3, $4, $5, $6, $7,
                $8, $9, $10, $1, 'bifrost.handler.v1', $11,
                $12, clock_timestamp(), clock_timestamp() + interval '7 days', 1, clock_timestamp(),
                1, $13, 1, $14, NULL
            )
            ON CONFLICT (tenant, case_id) DO NOTHING
            """,
            tx.Connection,
            tx);
        PgParamBuilder.For(upsert.Parameters)
            .Text(claims.Tenant)
            .Text(claims.Scope)
            .BigInt(claims.Generation)
            .Uuid(claims.InvocationId)
            .Uuid(caseId)
            .Uuid(claims.WorkId)
            .SmallInt(ExternalEffectKind)
            .Uuid(occurrenceId)
            .Text($"{effectKey}#conflict:{caseId:N}")
            .Text(resource)
            .Text(payloadDigest)
            .BigInt(DefaultReplayTicks)
            .Text(claims.LeaseId.ToString("N"))
            .Text(evidence);
        if (await upsert.ExecuteNonQueryAsync(cancellationToken) == 1)
            await AppendEffectEventAsync(tx, claims.Tenant, caseId, 1, claims.LeaseId, ObservationUncertain, null, evidence, cancellationToken);
    }

    private static async Task<bool> LockActiveLeaseAsync(
        NpgsqlTransaction tx,
        ScopedLeaseTokenClaims claims,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(LockActiveLeaseSql, tx.Connection, tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(claims.Tenant)
            .Uuid(claims.InvocationId)
            .BigInt(claims.Generation)
            .Uuid(claims.WorkId)
            .Uuid(claims.LeaseId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken);
    }

    private static async Task<bool> MaterializeCarrierAsync(
        NpgsqlTransaction tx,
        ScopedLeaseTokenClaims claims,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(MaterializeCarrierSql, tx.Connection, tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(claims.Tenant)
            .Uuid(claims.InvocationId)
            .BigInt(claims.Generation)
            .Uuid(claims.WorkId)
            .Uuid(claims.LeaseId);
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static async Task AppendEffectEventAsync(
        NpgsqlTransaction tx,
        string tenant,
        Guid caseId,
        long revision,
        Guid leaseId,
        short? observation,
        long? proofRevision,
        string evidence,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_effects.event (tenant, case_id, revision, lease_id, observation, proof_revision, evidence, recorded_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, clock_timestamp())
            """,
            tx.Connection,
            tx);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(caseId)
            .BigInt(revision)
            .Uuid(leaseId)
            .SmallInt((short?)observation)
            .BigInt(proofRevision)
            .Text(evidence);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    // A reopened send under the very same lease must still fence a delayed observation.
    private static string PermitId(Guid caseId, long revision) =>
        string.Create(CultureInfo.InvariantCulture, $"{caseId:N}.{revision}");

    // Signed Fetch claims require the live synchronous execution on the issuing host.
    private LeaseFenceStatus VerifyTokenClaims(
        string? leaseToken,
        string expectedTenant,
        string? expectedEffectScope,
        Guid? expectedInvocationId,
        Guid? expectedWorkId,
        out ScopedLeaseTokenClaims? claims,
        out IDisposable? callback)
    {
        callback = null;
        bool valid = this.tokenCodec.TryValidate(leaseToken, this.clock.GetUtcNow(), out claims, out bool expired);
        if (!valid || claims is null || leaseToken is null)
        {
            return expired ? ServerAlertSignals.StaleResult() : LeaseFenceStatus.Unauthorized;
        }

        if (!string.Equals(claims.Tenant, expectedTenant, StringComparison.Ordinal))
        {
            return LeaseFenceStatus.Forbidden;
        }

        if (expectedEffectScope is not null && !string.Equals(claims.EffectScope, expectedEffectScope, StringComparison.Ordinal))
        {
            return LeaseFenceStatus.Forbidden;
        }

        if (expectedInvocationId.HasValue && claims.InvocationId != expectedInvocationId.Value)
        {
            return LeaseFenceStatus.Forbidden;
        }

        if (expectedWorkId.HasValue && claims.WorkId != expectedWorkId.Value)
        {
            return LeaseFenceStatus.Forbidden;
        }

        if (claims.FetchAttempt is { } attempt &&
            (!this.activeFetch.TryGetValue(leaseToken, out var active) ||
             !attempt.StartsWith(active.Binding.Digest + ".", StringComparison.Ordinal) ||
             (callback = active.TryEnter()) is null))
        {
            return LeaseFenceStatus.Forbidden;
        }

        return LeaseFenceStatus.Applied;
    }
}
