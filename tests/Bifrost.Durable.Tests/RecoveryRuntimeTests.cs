using System.Text.Json.Nodes;

using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Workflow.Recovery;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies rewind fencing with independently initialized PostgreSQL systems.</summary>
[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
[RecoveryRuntimeTests.IndependentRecoveryRequired]
public sealed class RecoveryRuntimeTests
{
    private const string WorkloadVariable = "BIFROST_ALLOCATION_TEST_CONN";
    private const string ControlVariable = "BIFROST_RECOVERY_CONTROL_TEST_CONN";
    private const string RestorePointId = "approved-recovery-point";

    [Test]
    public async Task UnscopedPreFenceIngressPreventsAClaimOfCompleteScopedRecovery()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(WorkloadVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ControlVariable)!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new RevocationAuthority());
        var prior = await gate.InitializeAsync($"unscoped-ingress-{Guid.NewGuid():N}");
        var restore = (await TimeAsync(control)).AddMinutes(-1);
        await using (var ingress = await gate.EnterAsync(prior, null, RecoveryMutation.Ingress, Guid.NewGuid()))
        {
            await ingress.RecordCommittedAsync();
        }

        await gate.PauseClaimsAsync(prior);
        var current = await gate.FenceAsync(new(prior, "observed-fence", RestorePointId, restore));
        var through = await TimeAsync(control);
        var scope = new RecoveryScope("tenant", "otherwise-clear");
        var result = await gate.ReconcileScopeAsync(current, scope, new ReconciliationAuthority
        {
            Evidence = new(current, scope, "incomplete-scope", RestorePointId, restore, through, [], Enumerations(restore, through), [], []),
        });
        await Assert.That(result.Cleared).IsFalse();
        await Assert.That(result.Reasons).Contains("The rewind interval includes protected ingress with no recorded recovery scope.");
    }

    [Test]
    public async Task InitializingACurrentControlSchemaDoesNotBlockPermitReaders()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(WorkloadVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ControlVariable)!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new RevocationAuthority());
        var epoch = await gate.InitializeAsync($"current-control-{Guid.NewGuid():N}");
        await using var readerScope = await WorkflowConnectionScope.OpenAsync(control);
        var reader = readerScope.Connection;
        await using var snapshot = await reader.BeginTransactionAsync();
        await using var readPermit = new NpgsqlCommand(
            "LOCK TABLE bifrost_recovery_control.permit IN ACCESS SHARE MODE", reader, snapshot);
        await readPermit.ExecuteNonQueryAsync();

        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
        await Assert.That(await gate.InitializeAsync(epoch.Installation, timeout.Token)).IsEqualTo(epoch);
    }

    [Test]
    public async Task LegacyAcknowledgedWorkflowWriteRequiresAnExactIndependentProof()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(WorkloadVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ControlVariable)!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new RevocationAuthority());
        var prior = await gate.InitializeAsync($"legacy-write-{Guid.NewGuid():N}");
        var scope = new RecoveryScope("tenant", "legacy");
        var operation = Guid.NewGuid();
        var restore = await TimeAsync(control);
        await using var write = await gate.EnterAsync(prior, scope, RecoveryMutation.WorkflowWrite, operation);
        var permit = (await gate.ReadUnsettledScopeAsync(prior, scope)).Single();
        await write.RecordCommittedAsync();

        await gate.PauseClaimsAsync(prior);
        var current = await gate.FenceAsync(new(prior, "observed-fence", RestorePointId, restore));
        var through = await TimeAsync(control);
        var authority = new ReconciliationAuthority
        {
            Evidence = new(current, scope, "missing", RestorePointId, restore, through, [], Enumerations(restore, through), [], []),
        };
        var missing = await gate.ReconcileScopeAsync(current, scope, authority);
        await Assert.That(missing.Cleared).IsFalse();
        await Assert.That(missing.Reasons).Contains("A protected workload mutation without a native receipt has no exact independent proof.");

        through = await TimeAsync(control);
        authority.Evidence = new(current, scope, "matched", RestorePointId, restore, through, [], Enumerations(restore, through),
            [new(operation, "independent-legacy-commit", RecoveryEvidenceDisposition.Applied, true, permit.PermitId, permit.Mutation)], []);
        await Assert.That((await gate.ReconcileScopeAsync(current, scope, authority)).Cleared).IsTrue();
    }

    [Test]
    public async Task AcknowledgedLaunchAndCallbackRequireSeparateExactProofs()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(WorkloadVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ControlVariable)!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new RevocationAuthority());
        var before = await gate.InitializeAsync($"provider-census-{Guid.NewGuid():N}");
        var scope = new RecoveryScope("tenant", "provider");
        var unrelated = scope with { Scope = "different" };
        var operation = Guid.NewGuid();

        await RecordAsync(scope, RecoveryMutation.WorkerLaunch, Guid.NewGuid());
        var restore = await TimeAsync(control);
        await RecordAsync(scope, RecoveryMutation.WorkerLaunch, operation);
        await RecordAsync(scope, RecoveryMutation.Callback, operation);
        await RecordAsync(unrelated, RecoveryMutation.Callback, operation);
        await Assert.ThrowsAsync<RecoveryGateException>(() => gate.ReadScopeRewindPermitsAsync(before, scope));

        await gate.PauseClaimsAsync(before);
        var recovered = await gate.FenceAsync(new(before, "observed-fence", RestorePointId, restore));
        var permits = await gate.ReadScopeRewindPermitsAsync(recovered, scope);
        await Assert.That(permits.Count).IsEqualTo(2);
        await Assert.That(permits.All(value => value.Epoch == before && value.Scope == scope && value.OperationId == operation &&
            value.Acknowledged && !value.RequiresWorkloadReceipt && value.StartedAt >= restore)).IsTrue();
        await Assert.That(await gate.ReadUnsettledScopeAsync(recovered, scope)).IsEmpty();

        var missing = await ReconcileAsync("missing");
        await Assert.That(missing.Cleared).IsFalse();
        await Assert.That(missing.Reasons).Contains("An independently recorded worker launch permit has no exact provider proof.");
        await Assert.That(missing.Reasons).Contains("An independently recorded callback permit has no exact provider proof.");

        var launch = Applied(permits.Single(value => value.Mutation == RecoveryMutation.WorkerLaunch));
        var callback = Applied(permits.Single(value => value.Mutation == RecoveryMutation.Callback));
        await Assert.That((await ReconcileAsync("launch-only", launch)).Cleared).IsFalse();
        await Assert.That((await ReconcileAsync("wrong-kind", launch, callback with { Mutation = RecoveryMutation.WorkerLaunch })).Cleared)
            .IsFalse();
        await Assert.That((await ReconcileAsync("claimed-excluded", launch,
            callback with { Disposition = RecoveryEvidenceDisposition.Excluded })).Cleared).IsFalse();
        await Assert.That((await ReconcileAsync("matched", launch, callback)).Cleared).IsTrue();

        async Task RecordAsync(RecoveryScope target, RecoveryMutation mutation, Guid id)
        {
            await using var permit = await gate.EnterAsync(before, target, mutation, id);
            await permit.RecordCommittedAsync();
        }

        async Task<RecoveryScopeReconciliation> ReconcileAsync(string id, params RecoveryMutationEvidence[] proofs)
        {
            var through = await TimeAsync(control);
            return await gate.ReconcileScopeAsync(recovered, scope, new ReconciliationAuthority
            {
                Evidence = new(recovered, scope, id, RestorePointId, restore, through, [], Enumerations(restore, through), proofs, []),
            });
        }

        static RecoveryMutationEvidence Applied(RecoveryRewindPermit permit) =>
            new(permit.OperationId, $"provider-receipt:{permit.PermitId:N}", RecoveryEvidenceDisposition.Applied,
                true, permit.PermitId, permit.Mutation);
    }

    [Test]
    [ControllerRecoveryFenceTests.ShellRequired]
    public async Task RuntimeFenceRequiresTheExactControllerReceiptBeforeAdvancingTheEpoch()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(WorkloadVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ControlVariable)!);
        using var fixture = new ControllerFenceFixture();
        var gate = new PostgresRecoveryRuntimeGate(control, workload, fixture.Authority());
        var prior = await gate.InitializeAsync($"controller-{Guid.NewGuid():N}");
        var cutoff = DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.UtcNow.AddMinutes(-2).ToUnixTimeMilliseconds());
        var evidence = new RecoveryFenceEvidence(prior, "immutable-provider-proof", RestorePointId, cutoff);
        await gate.PauseClaimsAsync(prior);
        var observation = ControllerFenceFixture.Observation(evidence);
        observation["old_callback_credentials_revoked"] = false;
        fixture.Write(observation);
        await Assert.ThrowsAsync<RecoveryGateException>(() => gate.FenceAsync(evidence));
        await Assert.That((await gate.ReadStatusAsync(prior)).Phase).IsEqualTo(RecoveryRuntimePhase.Paused);

        fixture.Write(ControllerFenceFixture.Observation(evidence));
        var next = await gate.FenceAsync(evidence);
        await Assert.That(next.Value).IsEqualTo(prior.Value + 1);
        await Assert.That(await gate.FenceAsync(evidence)).IsEqualTo(next);
        await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifyHostAsync(prior));
    }

    [Test]
    [ControllerRecoveryFenceTests.ShellRequired]
    public async Task ControllerScopeEvidenceIsBoundToTheExactIndependentFenceAndPermit()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(WorkloadVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ControlVariable)!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new RevocationAuthority());
        var before = await gate.InitializeAsync($"controller-scope-{Guid.NewGuid():N}");
        var scope = new RecoveryScope("tenant", "workflow");
        var restore = await TimeAsync(control);
        var launch = Guid.NewGuid();
        await using (var permit = await gate.EnterAsync(before, scope, RecoveryMutation.WorkerLaunch, launch))
        {
            await permit.RecordCommittedAsync();
        }

        using var fixture = new ControllerFenceFixture();
        var authority = fixture.ScopeAuthority(gate);
        await Assert.ThrowsAsync<RecoveryGateException>(() => authority.ReadScopeAsync(before, scope, CancellationToken.None).AsTask());
        await gate.PauseClaimsAsync(before);
        var epoch = await gate.FenceAsync(new(before, "observed-fence", RestorePointId, restore));
        var accepted = (await gate.ReadScopeRewindPermitsAsync(epoch, scope)).Single();
        await using var fenceClock = control.CreateCommand("""
            SELECT fenced_at FROM bifrost_recovery_control.fence WHERE installation = $1 AND epoch = $2
            """);
        PgParamBuilder.For(fenceClock.Parameters)
            .Text(before.Installation)
            .BigInt(before.Value);
        var fencedAt = new DateTimeOffset((DateTime)(await fenceClock.ExecuteScalarAsync())!);
        var through = await TimeAsync(control);

        var request = new JsonObject
        {
            ["contract"] = "bifrost-runtime-scope/v1",
            ["installation"] = epoch.Installation,
            ["epoch"] = epoch.Value,
            ["tenant"] = scope.Tenant,
            ["scope"] = scope.Scope,
            ["fence_evidence_id"] = "observed-fence",
            ["restore_point_id"] = RestorePointId,
            ["restored_through"] = restore,
            ["fenced_at"] = fencedAt,
        };
        var reply = new JsonObject
        {
            ["request"] = request,
            ["evidence_id"] = "scope-observation",
            ["observed_through"] = through,
            ["required_destinations"] = new JsonArray(),
            ["enumerations"] = new JsonArray(Enumeration("ingress"), Enumeration("workload")),
            ["mutations"] = new JsonArray(),
            ["effects"] = new JsonArray(),
        };

        foreach (var (key, substitution) in new (string, JsonNode?)[]
        {
            ("contract", "incorrect-version"), ("installation", "different-installation"), ("epoch", epoch.Value + 1),
            ("tenant", "different-tenant"), ("scope", "different-scope"), ("fence_evidence_id", "another-fence"),
            ("restore_point_id", "another-point"), ("restored_through", restore.AddSeconds(1)), ("fenced_at", fencedAt.AddTicks(10)),
        })
        {
            var foreign = reply.DeepClone().AsObject();
            foreign["request"]!.AsObject()[key] = substitution;
            fixture.Write(foreign);
            await Assert.ThrowsAsync<RecoveryGateException>(() => authority.ReadScopeAsync(epoch, scope, CancellationToken.None).AsTask());
        }

        foreach (var invalid in new[]
        {
            new JsonObject { ["bad_shape"] = true }.ToJsonString(),
            reply.ToJsonString().Insert(1, "\"evidence_id\":\"duplicate\","),
            Changed("observed_through", fencedAt.AddTicks(-10)),
            Changed("enumerations", null),
            Changed("enumerations", new JsonArray((JsonNode?)null)),
        })
        {
            fixture.Write(invalid);
            await Assert.ThrowsAsync<RecoveryGateException>(() => authority.ReadScopeAsync(epoch, scope, CancellationToken.None).AsTask());
        }

        fixture.Write(reply);
        var missing = await gate.ReconcileScopeAsync(epoch, scope, authority);
        await Assert.That(missing.Cleared).IsFalse();
        await Assert.That(missing.Reasons).Contains("An independently recorded worker launch permit has no exact provider proof.");
        var sent = JsonNode.Parse(await File.ReadAllTextAsync(fixture.RequestPath));
        await Assert.That(JsonNode.DeepEquals(sent, request)).IsTrue();

        through = await TimeAsync(control);
        reply["observed_through"] = through;
        reply["enumerations"] = new JsonArray(Enumeration("ingress"), Enumeration("workload"));
        reply["evidence_id"] = "scope-with-provider-proof";
        reply["mutations"] = new JsonArray(new JsonObject
        {
            ["operation_id"] = launch,
            ["receipt_id"] = "provider-launch-receipt",
            ["disposition"] = (int)RecoveryEvidenceDisposition.Applied,
            ["matched_in_restored_state"] = true,
            ["permit_id"] = accepted.PermitId,
            ["mutation"] = (int)accepted.Mutation,
        });
        var incompleteProof = reply.DeepClone().AsObject();
        incompleteProof["mutations"]!.AsArray()[0]!.AsObject().Remove("disposition");
        fixture.Write(incompleteProof);
        await Assert.ThrowsAsync<RecoveryGateException>(() => authority.ReadScopeAsync(epoch, scope, CancellationToken.None).AsTask());

        fixture.Write(reply);
        await Assert.That((await gate.ReconcileScopeAsync(epoch, scope, authority)).Cleared).IsTrue();

        JsonObject Enumeration(string source) => new()
        {
            ["authority"] = source,
            ["after"] = restore,
            ["through"] = through,
            ["complete"] = true,
        };

        string Changed(string key, JsonNode? value)
        {
            var invalid = reply.DeepClone().AsObject();
            invalid[key] = value;
            return invalid.ToJsonString();
        }
    }

    /// <summary>Checks revocation, unsettled permits and quarantine through a replacement epoch.</summary>
    [Test]
    public async Task FencesStaleCallbacksAndAllowsOnlyReconciledScopes()
    {
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(WorkloadVariable)!);
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ControlVariable)!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new RevocationAuthority());
        var original = await gate.InitializeAsync($"fixture-{Guid.NewGuid():N}");
        await gate.VerifyHostAsync(original);
        var old = new RecoveryRuntimeSession(gate, original);
        var scope = new RecoveryScope("tenant", "unsettled");
        var operation = Guid.NewGuid();
        await using var launch = await old.EnterAsync(scope, RecoveryMutation.WorkerLaunch, operation);
        await using var callback = await old.EnterAsync(scope, RecoveryMutation.Callback, operation);
        var restore = DateTimeOffset.UtcNow.AddMinutes(-2);

        var paused = await gate.PauseClaimsAsync(original);
        await Assert.That(paused.Phase).IsEqualTo(RecoveryRuntimePhase.Paused);
        await Assert.That(paused.InFlight).IsEqualTo(2);
        await Assert.That(paused.WritesSettled).IsFalse();
        await Assert.ThrowsAsync<RecoveryGateException>(() => old.EnterAsync(scope, RecoveryMutation.Claim, operation).AsTask());
        await Assert.ThrowsAsync<RecoveryGateException>(() => gate.FenceAsync(new(original, "unverified", RestorePointId, restore)));
        var fence = new RecoveryFenceEvidence(original, "observed-fence", RestorePointId, restore);
        var current = await gate.FenceAsync(fence);
        await Assert.That(current.Value).IsEqualTo(original.Value + 1);
        await Assert.That(await gate.FenceAsync(fence)).IsEqualTo(current);
        await Assert.ThrowsAsync<RecoveryGateException>(() => gate.VerifyHostAsync(original));
        await gate.VerifyHostAsync(current);
        await Assert.That((await gate.ReadStatusAsync(current)).Uncertain).IsEqualTo(2);
        var unsettled = await gate.ReadUnsettledScopeAsync(current, scope);
        await Assert.That(unsettled.All(item => item.OperationId == operation)).IsTrue();

        var replacement = new RecoveryRuntimeSession(gate, current);
        await Assert.ThrowsAsync<RecoveryGateException>(() => replacement.EnterCallbackAsync(original, scope, operation).AsTask());
        var census = new ReconciliationAuthority();
        var through = await TimeAsync(control);
        census.Evidence = new(current, scope, "unavailable-destination", RestorePointId, restore, through,
            ["destination"], Enumerations(restore, through), [], []);
        await Assert.That((await gate.ReconcileScopeAsync(current, scope, census)).Cleared).IsFalse();
        await Assert.ThrowsAsync<RecoveryGateException>(() => replacement.EnterAsync(scope, RecoveryMutation.Ingress, operation).AsTask());

        var unaffected = new RecoveryScope("tenant", "unaffected");
        census.Evidence = new(current, unaffected, "complete-unaffected", RestorePointId, restore, through,
            [], Enumerations(restore, through), [], []);
        await Assert.That((await gate.ReconcileScopeAsync(current, unaffected, census)).Cleared).IsTrue();
        await using (var accepted = await replacement.EnterAsync(unaffected, RecoveryMutation.Ingress, Guid.NewGuid()))
        {
            await accepted.RecordCommittedAsync();
        }

        var launchProof = Exclude(unsettled.Single(item => item.Mutation == RecoveryMutation.WorkerLaunch));
        through = await TimeAsync(control);
        census.Evidence = new(current, scope, "complete-launch-only", RestorePointId, restore, through,
            [], Enumerations(restore, through), [launchProof], []);
        await Assert.That((await gate.ReconcileScopeAsync(current, scope, census)).Cleared).IsFalse();
        var callbackProof = Exclude((await gate.ReadUnsettledScopeAsync(current, scope)).Single());
        await Assert.That(callbackProof.Mutation).IsEqualTo(RecoveryMutation.Callback);
        through = await TimeAsync(control);
        census.Evidence = new(current, scope, "complete-both", RestorePointId, restore, through,
            [], Enumerations(restore, through), [launchProof, callbackProof], []);
        await Assert.That((await gate.ReconcileScopeAsync(current, scope, census)).Cleared).IsTrue();
        await Assert.That((await gate.ReadStatusAsync(current)).WritesSettled).IsTrue();
    }

    /// <summary>Rejects two logical databases initialized on the same PostgreSQL system.</summary>
    [Test]
    public async Task RejectsAnIndependentDatabaseOnTheWorkloadSystem()
    {
        var databaseName = $"recovery_fixture_{Guid.NewGuid():N}";
        var original = Environment.GetEnvironmentVariable(WorkloadVariable)!;
        await using var workload = BifrostNpgsqlDataSourceDefaults.CreatePooled(original);
        await using (var create = workload.CreateCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(databaseName)))
        {
            await create.ExecuteNonQueryAsync();
        }

        try
        {
            var other = new NpgsqlConnectionStringBuilder(original) { Database = databaseName };
            await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(other.ConnectionString);
            var gate = new PostgresRecoveryRuntimeGate(control, workload, new RevocationAuthority());
            await Assert.ThrowsAsync<RecoveryGateException>(() => gate.InitializeAsync("same-cluster"));
        }
        finally
        {
            await using var delete = workload.CreateCommand($"DROP DATABASE {PgIdentifier.Quote(databaseName)} WITH (FORCE)");
            await delete.ExecuteNonQueryAsync();
        }
    }

    private static RecoveryEnumeration[] Enumerations(DateTimeOffset after, DateTimeOffset through) =>
        [new("ingress", after, through, true), new("workload", after, through, true)];

    private static RecoveryMutationEvidence Exclude(RecoveryUnsettledMutation permit) =>
        new(permit.OperationId, "independent-operation-exclusion", RecoveryEvidenceDisposition.Excluded, true, permit.PermitId, permit.Mutation);

    private static async Task<DateTimeOffset> TimeAsync(NpgsqlDataSource dataSource)
    {
        await using var command = dataSource.CreateCommand("SELECT clock_timestamp()");
        return new DateTimeOffset((DateTime)(await command.ExecuteScalarAsync())!);
    }

    private sealed class RevocationAuthority : IRecoveryFenceAuthority
    {
        public ValueTask<bool> VerifyRevocationAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken) =>
            ValueTask.FromResult(evidence.EvidenceId == "observed-fence");
    }

    private sealed class ReconciliationAuthority : IRecoveryReconciliationAuthority
    {
        public RecoveryScopeEvidence Evidence { get; set; } = null!;

        public ValueTask<RecoveryScopeEvidence> ReadScopeAsync(RecoveryEpoch epoch, RecoveryScope scope,
            CancellationToken cancellationToken) => ValueTask.FromResult(this.Evidence);
    }

    internal sealed class IndependentRecoveryRequiredAttribute() : SkipAttribute("Set BIFROST_RECOVERY_CONTROL_TEST_CONN to an independent disposable PostgreSQL system")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext testContext) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(ControlVariable)));
    }
}
