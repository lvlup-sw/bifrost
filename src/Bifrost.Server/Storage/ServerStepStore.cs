// =============================================================================
// <copyright file="ServerStepStore.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts.Generated;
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
    /// Inserts one memo under the lease of the step. A step lease has one of two forms (#533 DR-10): an intent row
    /// (a carrier lease), or the run row with a slot row (a kernel lease). The fence accepts either, and a run
    /// never has both. The statement follows the ownership protocol of U-10. Each lease form first locks its row
    /// by its identity. Then <c>checked</c> samples <c>clock_timestamp()</c> once, after the lock. Only a lease
    /// whose expiry is later than that sample is active, so an expiry equal to the sample is stale, and a lease
    /// that expires during the lock wait inserts nothing. A check of the expiry in the scan that finds the row
    /// runs before the lock and is not enough. The share lock stays until the insert commits, so no other owner
    /// can take the lease between the decision and the insert.
    /// </summary>
    private const string FencedWriteMemoSql = """
        WITH carrier_lease AS MATERIALIZED (
            SELECT i.lease_expires_at
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = $1
              AND i.invocation_id = $2
              AND i.generation = $3
              AND i.work_id = $4
              AND i.lease_id = $5
              AND i.outcome_kind IS NULL
            FOR SHARE
        ),
        kernel_lease AS MATERIALIZED (
            SELECT wr.lease_expires_at
            FROM bifrost_server.workflow_slot AS s
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = s.tenant
             AND wr.workflow_name = s.workflow_name
             AND wr.workflow_version = s.workflow_version
             AND wr.scope = s.scope
            WHERE s.tenant = $1
              AND s.work_id = $4
              AND s.invocation_id = $2
              AND wr.active_work_id = s.work_id
              AND wr.generation = $3
              AND wr.status = 'Running'
              AND wr.lease_id = $5
            FOR SHARE OF wr
        ),
        locked AS MATERIALIZED (
            SELECT lease_expires_at FROM carrier_lease
            UNION ALL
            SELECT lease_expires_at FROM kernel_lease
        ),
        checked AS MATERIALIZED (
            SELECT locked.lease_expires_at, clock_timestamp() AS observed_at FROM locked
        ),
        active_lease AS MATERIALIZED (
            SELECT 1 AS ok FROM checked WHERE lease_expires_at > observed_at
        ),
        inserted AS (
            INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
            SELECT $1, $6, $7, $8, $9::jsonb
            FROM active_lease
            ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
            RETURNING payload::text AS payload_text, schema_id
        ),
        existing AS (
            SELECT m.payload::text AS payload_text, m.schema_id
            FROM bifrost_effects.attempt_step_memo AS m
            WHERE m.tenant = $1
              AND m.effect_scope = $6
              AND m.step_key = $7
              AND EXISTS (SELECT 1 FROM active_lease)
        )
        SELECT
            EXISTS (SELECT 1 FROM active_lease),
            COALESCE((SELECT payload_text FROM inserted), (SELECT payload_text FROM existing)),
            CASE
                WHEN EXISTS (SELECT 1 FROM inserted) THEN (SELECT schema_id FROM inserted)
                ELSE (SELECT schema_id FROM existing)
            END,
            CASE WHEN (SELECT schema_id FROM existing) = 'bifrost:operation-quota.v1' AND length($6) = 32 THEN EXISTS (
                SELECT 1 FROM bifrost_effects.attempt_step_memo
                WHERE tenant = $1 AND effect_scope = '' AND step_key = 'bind:' || $6 || ':' || $7
            ) ELSE false END
        """;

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
    private readonly ConcurrentDictionary<string, ActiveFetchAttempt> activeFetch = new(StringComparer.Ordinal);

    internal ActiveFetchAttempt TrackFetch(string token, FetchHandlerBinding binding)
    {
        var attempt = new ActiveFetchAttempt(this, token, binding);
        if (!binding.Callbacks || !this.activeFetch.TryAdd(token, attempt))
            throw new InvalidOperationException("Fetch callbacks require a unique synchronous attempt.");
        return attempt;
    }

    internal bool AdmitsCallback(string? query, bool hasBinding, string tenant, string token)
    {
        if (string.IsNullOrEmpty(token)) return false;
        if (this.activeFetch.TryGetValue(token, out var attempt))
            return attempt.Binding.Query == query && attempt.Binding.Tenant == tenant;
        return !hasBinding;
    }

    // The endpoint check rejects misrouted requests. Only the ticket acquired
    // after token validation admits a write, through commit or rollback.
    internal sealed class ActiveFetchAttempt(ServerStepStore store, string token, FetchHandlerBinding binding) : IAsyncDisposable
    {
        private readonly Lock gate = new();
        private int writers;
        private bool closed;
        private TaskCompletionSource? drained;

        internal FetchHandlerBinding Binding { get; } = binding;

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
                    store.activeFetch.TryRemove(new KeyValuePair<string, ActiveFetchAttempt>(token, this));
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
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(tokenCodec);
        this.dataSource = dataSource;
        this.tokenCodec = tokenCodec;
        this.clock = clock ?? TimeProvider.System;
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
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(LoadMemosSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = effectScope });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string stepKey = reader.GetString(0);
            string? schemaId = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetString(1);
            bool metered = reader.GetBoolean(3);
            string rawJson = metered ? "true" : reader.GetString(2);
            using var doc = JsonDocument.Parse(rawJson);
            JsonElement cloned = doc.RootElement.Clone();
            entries.Add(new HandlerMemoEntryV1
            {
                StepKey = stepKey,
                Metered = metered ? true : null,
                SchemaId = schemaId,
                Digest = ComputePrefixedSha256(cloned),
                Value = cloned,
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
    public async ValueTask<(LeaseFenceStatus Status, JsonElement? StoredValue, string? StoredSchemaId)> WriteFencedMemoAsync(
        ServerMemoWriteRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var check = this.VerifyTokenClaims(
            request.LeaseToken,
            request.Tenant,
            request.EffectScope,
            request.InvocationId,
            request.WorkId,
            out var claims, out var callback);
        using var writer = callback;
        if (check != LeaseFenceStatus.Applied || claims is null)
        {
            return (check, null, null);
        }

        string rawValueJson = request.Value switch
        {
            null => "null",
            JsonElement element => element.GetRawText(),
            _ => JsonSerializer.Serialize(request.Value, ServerWireJson.Options),
        };

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(FencedWriteMemoSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = claims.Tenant });
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = claims.InvocationId });
        command.Parameters.Add(new NpgsqlParameter<long> { NpgsqlDbType = NpgsqlDbType.Bigint, TypedValue = claims.Generation });
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = claims.WorkId });
        command.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = claims.LeaseId });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = claims.EffectScope });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = request.StepKey });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)request.SchemaId ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = rawValueJson });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken) || !reader.GetBoolean(0))
        {
            return (ServerAlertSignals.StaleResult(), null, null);
        }

        string storedText = reader.GetString(1);
        string? storedSchemaId = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2);
        if (reader.GetBoolean(3)) return (LeaseFenceStatus.Forbidden, null, null);
        using var parsed = JsonDocument.Parse(storedText);
        return (LeaseFenceStatus.Applied, parsed.RootElement.Clone(), storedSchemaId);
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
        Guid occurrenceId = DeriveDeterministicGuid("effect-scope", claims.Tenant, claims.EffectScope);
        Guid caseId = DeriveDeterministicGuid("effect-case", claims.Tenant, occurrenceId.ToString("N"), request.EffectKey);
        activity?.SetTag("bifrost.invocation.id", claims.InvocationId);
        activity?.SetTag("bifrost.work.id", claims.WorkId);
        activity?.SetTag("bifrost.effect.case.id", caseId);

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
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
        existingCmd.Parameters.AddWithValue(claims.Tenant);
        existingCmd.Parameters.AddWithValue(caseId);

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
                lastSendRev = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetInt64(1);
                observation = await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetInt16(2);
                evidence = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
                storedDigest = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
                existingInvocationId = reader.GetGuid(5);
                existingWorkId = reader.GetGuid(6);
                destination = await reader.IsDBNullAsync(7, cancellationToken) ? null : reader.GetString(7);
                proofRevision = await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetInt64(8);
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
            await tx.CommitAsync(cancellationToken);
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
            Guid conflictCaseId = DeriveDeterministicGuid(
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
            await tx.CommitAsync(cancellationToken);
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
                using var doc = JsonDocument.Parse(evidence);
                recorded = doc.RootElement.Clone();
            }

            await tx.CommitAsync(cancellationToken);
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
            reopen.Parameters.AddWithValue(claims.Tenant);
            reopen.Parameters.AddWithValue(caseId);
            reopen.Parameters.AddWithValue(nextRev);
            reopen.Parameters.AddWithValue(claims.WorkId);
            reopen.Parameters.AddWithValue(claims.LeaseId.ToString("N"));
            reopen.Parameters.AddWithValue(claims.InvocationId);
            reopen.Parameters.AddWithValue(claims.Generation);
            reopen.Parameters.AddWithValue(claims.Scope);
            await reopen.ExecuteNonQueryAsync(cancellationToken);

            await AppendEffectEventAsync(tx, claims.Tenant, caseId, nextRev, claims.LeaseId, observation: null, proofRevision: null, "{\"event\":\"reauthorized\"}", cancellationToken);
            await tx.CommitAsync(cancellationToken);
            return (LeaseFenceStatus.Applied, new EffectAuthorizeResponseV1
            {
                Disposition = EffectPermitDispositionV1.Granted,
                PermitId = PermitId(caseId, nextRev),
                FenceRevision = (int)Math.Clamp(nextRev, 1, int.MaxValue),
            });
        }

        if (existingInvocationId != claims.InvocationId || existingWorkId != claims.WorkId)
        {
            Guid reenterConflictCaseId = DeriveDeterministicGuid(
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

        await tx.CommitAsync(cancellationToken);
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
        Guid occurrenceId = DeriveDeterministicGuid("effect-scope", claims.Tenant, claims.EffectScope);
        Guid caseId = DeriveDeterministicGuid("effect-case", claims.Tenant, occurrenceId.ToString("N"), request.EffectKey);
        if (request.PermitId is not { Length: > 33 and <= 52 } permit || permit[32] != '.' ||
            !long.TryParse(permit.AsSpan(33), NumberStyles.None, CultureInfo.InvariantCulture, out long sendRevision) ||
            sendRevision <= 0 || permit != PermitId(caseId, sendRevision))
        {
            return (ServerAlertSignals.StaleResult(), null);
        }

        activity?.SetTag("bifrost.invocation.id", claims.InvocationId);
        activity?.SetTag("bifrost.work.id", claims.WorkId);
        activity?.SetTag("bifrost.effect.case.id", caseId);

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

        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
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
        update.Parameters.AddWithValue(claims.Tenant);
        update.Parameters.AddWithValue(caseId);
        update.Parameters.AddWithValue(obsCode);
        update.Parameters.AddWithValue(evidenceJson);
        update.Parameters.AddWithValue(request.EffectKey);
        update.Parameters.AddWithValue(occurrenceId);
        update.Parameters.AddWithValue(claims.WorkId);
        update.Parameters.AddWithValue(claims.InvocationId);
        update.Parameters.AddWithValue(claims.LeaseId.ToString("N"));
        update.Parameters.AddWithValue(sendRevision);
        update.Parameters.AddWithValue(claims.Generation);
        update.Parameters.AddWithValue(claims.Scope);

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
            proofRevision = await reader.IsDBNullAsync(1, cancellationToken) ? null : reader.GetInt64(1);
        }

        if (inserted)
            await AppendEffectEventAsync(tx, claims.Tenant, caseId, newRevision, claims.LeaseId, obsCode, proofRevision, evidenceJson, cancellationToken);
        await tx.CommitAsync(cancellationToken);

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
        await using var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(HasUnconfirmedEffectSql, connection);
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(invocationId);
        command.Parameters.AddWithValue(workId);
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
        command.Parameters.AddWithValue(tenant);
        command.Parameters.AddWithValue(invocationId);
        command.Parameters.AddWithValue(workId);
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
        insertCase.Parameters.AddWithValue(claims.Tenant);
        insertCase.Parameters.AddWithValue(claims.Scope);
        insertCase.Parameters.AddWithValue(claims.Generation);
        insertCase.Parameters.AddWithValue(claims.InvocationId);
        insertCase.Parameters.AddWithValue(caseId);
        insertCase.Parameters.AddWithValue(claims.WorkId);
        insertCase.Parameters.AddWithValue(ExternalEffectKind);
        insertCase.Parameters.AddWithValue(occurrenceId);
        insertCase.Parameters.AddWithValue(effectKey);
        insertCase.Parameters.AddWithValue(resource);
        insertCase.Parameters.AddWithValue(payloadDigest);
        insertCase.Parameters.AddWithValue(DefaultReplayTicks);
        insertCase.Parameters.AddWithValue(claims.LeaseId.ToString("N"));
        insertCase.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint, Value = (object?)observation ?? DBNull.Value });
        insertCase.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)evidence ?? DBNull.Value });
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
        upsert.Parameters.AddWithValue(claims.Tenant);
        upsert.Parameters.AddWithValue(claims.Scope);
        upsert.Parameters.AddWithValue(claims.Generation);
        upsert.Parameters.AddWithValue(claims.InvocationId);
        upsert.Parameters.AddWithValue(caseId);
        upsert.Parameters.AddWithValue(claims.WorkId);
        upsert.Parameters.AddWithValue(ExternalEffectKind);
        upsert.Parameters.AddWithValue(occurrenceId);
        upsert.Parameters.AddWithValue($"{effectKey}#conflict:{caseId:N}");
        upsert.Parameters.AddWithValue(resource);
        upsert.Parameters.AddWithValue(payloadDigest);
        upsert.Parameters.AddWithValue(DefaultReplayTicks);
        upsert.Parameters.AddWithValue(claims.LeaseId.ToString("N"));
        upsert.Parameters.AddWithValue(evidence);
        if (await upsert.ExecuteNonQueryAsync(cancellationToken) == 1)
            await AppendEffectEventAsync(tx, claims.Tenant, caseId, 1, claims.LeaseId, ObservationUncertain, null, evidence, cancellationToken);
    }

    private static async Task<bool> LockActiveLeaseAsync(
        NpgsqlTransaction tx,
        ScopedLeaseTokenClaims claims,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(LockActiveLeaseSql, tx.Connection, tx);
        cmd.Parameters.AddWithValue(claims.Tenant);
        cmd.Parameters.AddWithValue(claims.InvocationId);
        cmd.Parameters.AddWithValue(claims.Generation);
        cmd.Parameters.AddWithValue(claims.WorkId);
        cmd.Parameters.AddWithValue(claims.LeaseId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken);
    }

    private static async Task<bool> MaterializeCarrierAsync(
        NpgsqlTransaction tx,
        ScopedLeaseTokenClaims claims,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(MaterializeCarrierSql, tx.Connection, tx);
        cmd.Parameters.AddWithValue(claims.Tenant);
        cmd.Parameters.AddWithValue(claims.InvocationId);
        cmd.Parameters.AddWithValue(claims.Generation);
        cmd.Parameters.AddWithValue(claims.WorkId);
        cmd.Parameters.AddWithValue(claims.LeaseId);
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
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(caseId);
        cmd.Parameters.AddWithValue(revision);
        cmd.Parameters.AddWithValue(leaseId);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Smallint, Value = (object?)observation ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)proofRevision ?? DBNull.Value });
        cmd.Parameters.AddWithValue(evidence);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    // A reopened send under the very same lease must still fence a delayed observation.
    private static string PermitId(Guid caseId, long revision) =>
        string.Create(CultureInfo.InvariantCulture, $"{caseId:N}.{revision}");

    private static Guid DeriveDeterministicGuid(string domain, params ReadOnlySpan<string> parts)
    {
        using var incremental = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        incremental.AppendData(Encoding.UTF8.GetBytes(domain));
        foreach (string part in parts)
        {
            incremental.AppendData([0]);
            incremental.AppendData(Encoding.UTF8.GetBytes(part));
        }

        Span<byte> hash = stackalloc byte[32];
        incremental.GetHashAndReset(hash);
        Span<byte> guidBytes = stackalloc byte[16];
        hash[..16].CopyTo(guidBytes);
        guidBytes[6] = (byte)((guidBytes[6] & 0x0F) | 0x50);
        guidBytes[8] = (byte)((guidBytes[8] & 0x3F) | 0x80);
        return new Guid(guidBytes, bigEndian: true);
    }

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
