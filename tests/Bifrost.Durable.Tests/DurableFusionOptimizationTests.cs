using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;

using Npgsql;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Wolverine;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies sticky activation caching, UTF-8 payload spines, <c>NpgsqlBatch</c> read pipelining, <see cref="PostgresWakeNotifier"/>, and co-located eager step fusion.</summary>
public sealed class DurableFusionOptimizationTests
{
    private const string SchemaName = "fusion.test.schema.v1";
    private const string PoolName = "fusion-test-pool";
    private const string TenantId = "tenant-fusion-test";

    /// <summary>Verifies warm <c>DurableActivationExecutionCache</c> and <c>InferenceCompletion.RequiresEvidence</c> hits allocate zero bytes and reject tampered manifests.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task StickyActivationExecutionCacheResolvesWarmPlansWithZeroAllocationAndRejectsTamperedManifests()
    {
        var baseUtc = new DateTimeOffset(2028, 3, 15, 10, 0, 0, TimeSpan.Zero);
        var compiled = CompileTwoStepService();
        var bindings = new TestBindings(compiled.Coordinator);
        var worker = compiled.Worker.Jobs.Single();
        var inferenceSettings = JsonSerializer.SerializeToElement(new
        {
            env = "prod",
            workerInference = new Dictionary<string, object>
            {
                [$"{worker.Key.Name}@{worker.Key.Version}"] = new { model = "gpt-test-1" },
            },
        });
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [new ActivatedJobExecutable(worker.Key, worker.Handler.Id, HashHex("worker"), HashHex("handler"), HashHex("in"), HashHex(SchemaName))],
            inferenceSettings);
        var activation = new WorkflowActivation(manifest, compiled.Coordinator, bindings);
        var catalog = new WorkflowActivationCatalog(activation);
        var workflowKey = compiled.Coordinator.Workflows.Single().Key;

        using var factsDoc = JsonDocument.Parse(JsonSerializer.Serialize(baseUtc.AddMinutes(10)));
        var inputs = WorkflowActivationInputs.Capture(baseUtc, factsDoc.RootElement);
        var runIdentity = new WorkflowRunIdentity(TenantId, "scope-cache-1", 1, workflowKey, compiled.Digest)
        {
            ActivationId = manifest.Identity,
        };
        using var stateDoc = JsonDocument.Parse("""{"step":1}""");
        string detachedManifestCopy = new string(manifest.CanonicalJson.ToCharArray());
        var savedRun = new WorkflowRunDocument(
            WorkflowRunDocument.Key(runIdentity),
            runIdentity,
            inputs,
            detachedManifestCopy,
            """{"step":0}""",
            stateDoc.RootElement,
            1,
            Guid.NewGuid(),
            Guid.NewGuid(),
            "step-1",
            Guid.NewGuid(),
            ImmutableDictionary<string, int>.Empty);

        var otherJob = new VersionedKey("other", 1);
        for (int w = 0; w < 8; w++)
        {
            _ = DurableActivationExecutionCache.Restore(catalog, savedRun, baseUtc);
            _ = InferenceCompletion.RequiresEvidence(detachedManifestCopy, worker.Key);
            _ = InferenceCompletion.RequiresEvidence(manifest, worker.Key);
            _ = InferenceCompletion.RequiresEvidence(detachedManifestCopy, otherJob);
        }

        long allocBefore = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 200; i++)
        {
            var plan = DurableActivationExecutionCache.Restore(catalog, savedRun, baseUtc);
            if (plan.Table.Entry != "step-1")
            {
                throw new InvalidOperationException("Unexpected entry node.");
            }

            bool req1 = InferenceCompletion.RequiresEvidence(detachedManifestCopy, worker.Key);
            bool req2 = InferenceCompletion.RequiresEvidence(manifest, worker.Key);
            bool reqMissing = InferenceCompletion.RequiresEvidence(detachedManifestCopy, otherJob);
            if (!req1 || !req2 || reqMissing)
            {
                throw new InvalidOperationException("Unexpected inference requirement result.");
            }
        }

        long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
        await Assert.That(allocDelta).IsEqualTo(0L);

        var sameLengthTampered = savedRun with { ActivationManifest = manifest.CanonicalJson.Replace("\"prod\"", "\"stag\"") };
        await Assert.That(() => DurableActivationExecutionCache.Restore(catalog, sameLengthTampered, baseUtc))
            .Throws<InvalidOperationException>();

        var unknownActivationRun = savedRun with
        {
            Run = runIdentity with { ActivationId = new string('f', 64) },
        };
        await Assert.That(() => DurableActivationExecutionCache.Restore(catalog, unknownActivationRun, baseUtc))
            .Throws<InvalidOperationException>();

        await Parallel.ForEachAsync(
            Enumerable.Range(0, 24),
            async (idx, _) =>
            {
                var plan = DurableActivationExecutionCache.Restore(catalog, savedRun, baseUtc.AddSeconds(idx % 4));
                var intent = plan.Planner.Prepare(runIdentity, "step-1", Guid.NewGuid(), stateDoc.RootElement);
                await Assert.That(intent.Node).IsEqualTo("step-1");
            });
    }

    /// <summary>Verifies <see cref="AllocationRequest"/> zero-copy UTF-8 construction preserves value equality, <c>with</c> mutations, deconstruction, and SHA-256 fingerprint parity.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task AllocationRequestUtf8SpinePreservesValueEqualityMutationDeconstructionAndFingerprintParity()
    {
        var deadline = PostgresAllocator.ToPostgresTimestamp(new DateTimeOffset(2028, 5, 1, 0, 0, 0, TimeSpan.Zero));
        var invocationId = Guid.NewGuid();
        string[] payloads =
        [
            """{"hello":"world","n":42}""",
            "{\"unicode\":\"αβγ-日本語-🚀\",\"escaped\":\"line1\\nline2\"}",
            "{\"large\":\"" + new string('x', 8192) + "\"}",
        ];

        Span<byte> hashUtf8 = stackalloc byte[32];
        Span<byte> hashString = stackalloc byte[32];
        Span<byte> hashMutated = stackalloc byte[32];
        byte[][] utf8CompareList = new byte[payloads.Length][];
        string[] jsonCopy = payloads;

        for (int idx = 0; idx < jsonCopy.Length; idx++)
        {
            string json = jsonCopy[idx];
            byte[] utf8 = Encoding.UTF8.GetBytes(json);
            var fromUtf8 = new AllocationRequest(
                TenantId,
                "scope-eq",
                1,
                invocationId,
                PoolName,
                "op-eq",
                new ReadOnlyMemory<byte>(utf8),
                deadline)
            {
                FairnessKey = "lane-a",
                FirstGrantAfter = deadline.AddMinutes(-2),
            };
            var fromString = new AllocationRequest(
                TenantId,
                "scope-eq",
                1,
                invocationId,
                PoolName,
                "op-eq",
                json,
                deadline)
            {
                FairnessKey = "lane-a",
                FirstGrantAfter = deadline.AddMinutes(-2),
            };

            PostgresAllocator.WriteFingerprint(fromUtf8, hashUtf8);
            PostgresAllocator.WriteFingerprint(fromString, hashString);
            bool matchesOrig = hashUtf8.SequenceEqual(hashString);
            utf8CompareList[idx] = hashUtf8.ToArray();

            var withSameUtf8 = fromUtf8 with { Scope = "scope-eq-2" };
            int preservedLen = withSameUtf8.PayloadUtf8.Length;

            var withNewPayload = fromUtf8 with { Payload = """{"mutated":true}""" };
            bool clearedUtf8 = withNewPayload.PayloadUtf8.IsEmpty;
            string mutatedStr = withNewPayload.Payload;

            PostgresAllocator.WriteFingerprint(withNewPayload, hashMutated);
            bool matchesMutated = hashMutated.SequenceEqual(utf8CompareList[idx]);

            (string t, string s, long g, Guid inv, string p, string op, string materialized, DateTimeOffset dl) = fromUtf8;
            if (!matchesOrig || matchesMutated || preservedLen != utf8.Length || !clearedUtf8 || mutatedStr != """{"mutated":true}""")
            {
                throw new InvalidOperationException("UTF-8 AllocationRequest invariant failed.");
            }

            if (!fromUtf8.Equals(fromString) || !fromString.Equals(fromUtf8) || fromUtf8.GetHashCode() != fromString.GetHashCode())
            {
                throw new InvalidOperationException("UTF-8 AllocationRequest equality failed.");
            }

            if ((t, s, g, inv, p, op, materialized, dl) != (TenantId, "scope-eq", 1L, invocationId, PoolName, "op-eq", json, deadline))
            {
                throw new InvalidOperationException("UTF-8 AllocationRequest deconstruct failed.");
            }
        }

        await Assert.That(utf8CompareList.Length).IsEqualTo(3);

        var emptyUtf8 = new AllocationRequest(TenantId, "scope", 1, invocationId, PoolName, "op", ReadOnlyMemory<byte>.Empty, deadline);
        await Assert.That(() =>
        {
            Span<byte> digest = stackalloc byte[32];
            PostgresAllocator.WriteFingerprint(emptyUtf8, digest);
        }).Throws<ArgumentException>();
    }

    /// <summary>Verifies <c>EnsureUniqueElementProperties</c> and <c>ReadOutcomeAsync</c> reject unescaped/escaped duplicate JSON properties and tampered result payloads.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task EnsureUniqueElementPropertiesAndVerifiedResultCacheEnforceRfc8259DuplicateAndTamperGuards()
    {
        string[] validDocuments =
        [
            """{"a":1,"b":"two","nested":{"a":10,"c":[true,false,null,{"x":1,"y":2}]}}""",
            "{" + string.Join(',', Enumerable.Range(0, 80).Select(i => $"\"k{i}\":{i}")) + "}",
            """{"escaped\u0041":1,"escapedB":2}""",
        ];
        foreach (string valid in validDocuments)
        {
            using var doc = JsonDocument.Parse(valid);
            DurableOutcomeWriter.EnsureUniqueElementProperties(doc.RootElement);
        }

        string[] duplicateDocuments =
        [
            """{"dup":1,"dup":2}""",
            """{"nested":[{"ok":1,"dup":true,"dup":false}]}""",
            """{"a":1,"\u0061":2}""",
            "{" + string.Join(',', Enumerable.Range(0, 70).Select(i => $"\"p{i}\":{i}")) + ",\"p5\":99}",
        ];
        foreach (string invalid in duplicateDocuments)
        {
            using var doc = JsonDocument.Parse(invalid);
            await Assert.That(() => DurableOutcomeWriter.EnsureUniqueElementProperties(doc.RootElement))
                .Throws<JsonException>();
        }

        var readOutcomeMethod = typeof(DurableCoordinator).GetMethod("ReadOutcomeAsync", BindingFlags.Static | BindingFlags.NonPublic)!;
        var readOutcome = readOutcomeMethod.CreateDelegate<Func<WorkflowTransactionContext, DispatchIntent, OutcomeNotification, AllocationOutcomeReceipt, CancellationToken, Task<CommittedDispatchOutcome?>>>();

        var run = new WorkflowRunIdentity(TenantId, "scope-res", 1, new VersionedKey("wf", 1), new string('a', 64))
        {
            ActivationId = new string('b', 64),
        };
        var invocationId = Guid.NewGuid();
        var workId = Guid.NewGuid();
        var executable = new ActivatedJobExecutable(new VersionedKey("job", 1), "h", HashHex("1"), HashHex("2"), HashHex("3"), HashHex(SchemaName));
        var intent = new DispatchIntent(
            run,
            "step-1",
            Guid.NewGuid(),
            invocationId,
            new VersionedKey("job", 1),
            "op-1",
            SchemaName,
            SchemaName,
            DateTimeOffset.UtcNow.AddMinutes(5),
            [.. "{}"u8])
        {
            Executable = executable,
        };
        var address = intent.Address;
        var notice = new OutcomeNotification(address, workId, 1);
        string validResultJson = """{"status":"ok","value":123}""";
        string validDigest = DurableOutcomeWriter.Digest(validResultJson);
        var receipt = new AllocationOutcomeReceipt(
            1,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: validDigest),
            DateTimeOffset.UtcNow);
        string docKey = WorkflowResultDocument.Key(workId, 1);

        var sessionValid = CreateSingleResultSession(
            docKey,
            new WorkflowResultDocument(docKey, address, run.ActivationId!, SchemaName, validDigest, validResultJson));
        var ctxValid = CreateMockTransactionContext(sessionValid, invocationId);

        var firstRead = await readOutcome(ctxValid, intent, notice, receipt, CancellationToken.None);
        var secondRead = await readOutcome(ctxValid, intent, notice, receipt, CancellationToken.None);
        await Assert.That(firstRead).IsNotNull();
        await Assert.That(secondRead).IsNotNull();
        await Assert.That(secondRead!.Result.GetProperty("value").GetInt32()).IsEqualTo(123);

        var sessionTamperedJson = CreateSingleResultSession(
            docKey,
            new WorkflowResultDocument(docKey, address, run.ActivationId!, SchemaName, validDigest, """{"status":"ok","value":999}"""));
        var tamperedRead = await readOutcome(CreateMockTransactionContext(sessionTamperedJson, invocationId), intent, notice, receipt, CancellationToken.None);
        await Assert.That(tamperedRead).IsNull();

        var sessionDeleted = CreateSingleResultSession(docKey, null);
        var deletedRead = await readOutcome(CreateMockTransactionContext(sessionDeleted, invocationId), intent, notice, receipt, CancellationToken.None);
        await Assert.That(deletedRead).IsNull();
    }

    /// <summary>Verifies <c>NpgsqlBatch</c> read pipelining executes <see cref="PostgresAllocator.ObserveVisitAsync"/>, deferred workflow inspection, and <c>DurableTenantCounts.ReadAsync</c> in a single SQL round-trip.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task NpgsqlBatchPipeliningHalvesWireRoundTripsAcrossObserveVisitDeferredInspectAndTenantCounts()
    {
        using var server = new TestWirePgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString);
        var allocator = new PostgresAllocator();
        var invocationId = server.SampleInvocationId;
        var deadline = PostgresAllocator.ToPostgresTimestamp(new DateTimeOffset(2028, 8, 1, 0, 0, 0, TimeSpan.Zero));
        var limits = new AllocationLimits { Pool = 16, PerTenant = 16 };

        await using var conn = await dataSource.OpenConnectionAsync();
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await using (var flushBegin = new NpgsqlCommand("SELECT 1", conn, tx))
            {
                await flushBegin.ExecuteNonQueryAsync();
            }

            server.ResetRoundTrips();
            var snapshot = await allocator.ObserveVisitAsync(tx, TenantId, "scope-batch", invocationId);
            long observeRts = server.SyncRoundTrips;
            await Assert.That(snapshot).IsNotNull();
            await Assert.That(observeRts).IsEqualTo(1L);
        }

        var request = new AllocationRequest(
            TenantId,
            "scope-batch",
            1,
            invocationId,
            PoolName,
            "op-batch",
            """{"k":1}"""u8.ToArray(),
            deadline);
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await using (var flushBegin = new NpgsqlCommand("SELECT 1", conn, tx))
            {
                await flushBegin.ExecuteNonQueryAsync();
            }

            server.ResetRoundTrips();
            var deferred = await allocator.AdmitWorkflowAsync(tx, request, limits, CancellationToken.None, allowNewAllocation: false);
            long inspectRts = server.SyncRoundTrips;
            await Assert.That(deferred.Status).IsEqualTo(AdmissionStatus.Full);
            await Assert.That(inspectRts).IsEqualTo(1L);
        }

        var compiled = CompileTwoStepService();
        var bindings = new TestBindings(compiled.Coordinator);
        var worker = compiled.Worker.Jobs.Single();
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [new ActivatedJobExecutable(worker.Key, worker.Handler.Id, HashHex("w"), HashHex("h"), HashHex("i"), HashHex(SchemaName))],
            JsonSerializer.SerializeToElement(new { }));
        var catalog = new WorkflowActivationCatalog(new WorkflowActivation(manifest, compiled.Coordinator, bindings));
        var countsReader = new DurableTenantCounts(dataSource, allocator, catalog, new AllowTenantCountAccess());

        using (var warmConn = await dataSource.OpenConnectionAsync())
        {
        }

        server.ResetRoundTrips();
        var counts = await countsReader.ReadAsync(
            new RemoteJobPrincipal { TenantId = TenantId, ActorId = "actor-1" },
            new JobKeyV1(manifest.Service, worker.Key.Name, worker.Key.Version),
            PoolName,
            CancellationToken.None);
        long totalRtsWithBeginAndClose = server.SyncRoundTrips;
        await Assert.That(counts).IsNotNull();
        await Assert.That(counts!.ReservedPending).IsEqualTo(7L);
        await Assert.That(counts.Succeeded).IsEqualTo(19L);
        await Assert.That(totalRtsWithBeginAndClose).IsLessThanOrEqualTo(3L);
    }

    /// <summary>Verifies <see cref="PostgresWakeNotifier"/> coalesces 64 concurrent notifications, prevents lost wakeups, wakes <see cref="PostgresWorkDispatcher"/> on <c>NOTIFY</c>, and degrades gracefully when <c>LISTEN</c> is unavailable.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task PostgresWakeNotifierCoalescesConcurrentNotifiesPreventsLostWakeupsAndDegradesGracefully()
    {
        using var server = new TestWirePgServer();
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString);
        await using var notifier = new PostgresWakeNotifier(dataSource, reconnectDelay: TimeSpan.FromMilliseconds(40));

        long epochBefore = notifier.ReadEpoch(PoolName);
        notifier.PulseLocal(PoolName);
        var prePulsed = notifier.WaitForWakeAsync(PoolName, epochBefore, TimeSpan.FromSeconds(5));
        await Assert.That(prePulsed.IsCompletedSuccessfully).IsTrue();
        await Assert.That(await prePulsed).IsTrue();

        var notifyTasks = Enumerable.Range(0, 64)
            .Select(_ => notifier.NotifyAsync(PoolName).AsTask())
            .ToArray();
        await Task.WhenAll(notifyTasks);
        await Assert.That(notifier.SentNotifyCommandCount).IsLessThanOrEqualTo(2L);

        var limits = new AllocationLimits { Pool = 8, PerTenant = 8 };
        server.PrepareIdleGrantGate();
        await using (var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            PoolName,
            limits,
            (_, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "ok")),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 1,
                PrefetchPerWorker = 0,
                MaxGrantBatchSize = 4,
                CompletionBatchSize = 4,
                CompletionFlushInterval = TimeSpan.Zero,
                PollDelay = TimeSpan.FromSeconds(30),
                WakeNotifier = notifier,
            }))
        {
            using var wakeTimeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
            var runTask = dispatcher.RunUntilCompletedAsync(1, wakeTimeout.Token);
            await server.WaitForIdleGrantAsync();
            await server.WaitForListenerRegistrationAsync();

            server.EnqueueGrantsAndSendNotify(1, PoolName);
            await Assert.That(await runTask.WaitAsync(wakeTimeout.Token)).IsEqualTo(1L);
        }

        using var noListenServer = new TestWirePgServer { RejectListenCommands = true };
        await using var fallbackDataSource = NpgsqlDataSource.Create(noListenServer.ConnectionString);
        await using var fallbackNotifier = new PostgresWakeNotifier(fallbackDataSource, reconnectDelay: TimeSpan.FromMilliseconds(50));
        noListenServer.PrepareIdleGrantGate();
        await using (var fallbackDispatcher = new PostgresWorkDispatcher(
            fallbackDataSource,
            PoolName,
            limits,
            (_, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "ok")),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 1,
                PrefetchPerWorker = 0,
                MaxGrantBatchSize = 4,
                CompletionBatchSize = 4,
                CompletionFlushInterval = TimeSpan.Zero,
                PollDelay = TimeSpan.FromMilliseconds(35),
                WakeNotifier = fallbackNotifier,
            }))
        {
            var fallbackRun = fallbackDispatcher.RunUntilCompletedAsync(1);
            await noListenServer.WaitForIdleGrantAsync();
            noListenServer.EnqueueGrantsAndSendNotify(1, PoolName);
            long completed = await fallbackRun;
            await Assert.That(completed).IsEqualTo(1L);
        }
    }

    /// <summary>Verifies co-located eager admission and eager outcome resume fuse a 2-step advance without queue polling, respect opt-out <see cref="DurableWorkflowOptions"/>, and bypass automatically when an <see cref="ITransactionObserver"/> is present.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task EagerCoLocatedFastPathFusesTransactionsRespectsOptionsAndBypassesObserverAndRecovery()
    {
        using var eagerHarness = await CoLocatedTestHost.CreateAsync(
            workflowOptions: new DurableWorkflowOptions
            {
                EnableEagerAdmission = true,
                EnableEagerOutcomeResume = true,
            },
            observer: null);

        var run1 = eagerHarness.NewRun("scope-eager-on");
        var intent1 = (await eagerHarness.StartWorkflowAsync(run1))!;
        var visit1 = eagerHarness.Documents.Get<WorkflowVisitDocument>(intent1.InvocationId);
        await Assert.That(visit1.Visit.WorkId).IsNotNull();
        await Assert.That(visit1.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingOutcome);

        Guid work1 = visit1.Visit.WorkId!.Value;
        Guid lease1 = eagerHarness.Server.AssignLease(work1);
        var outcome1 = await eagerHarness.CompleteVisitAsync(intent1.Address, work1, lease1);
        await Assert.That(outcome1.Status).IsEqualTo(OutcomeStatus.Applied);

        var advancedRun = eagerHarness.Documents.Get<WorkflowRunDocument>(WorkflowRunDocument.Key(run1));
        await Assert.That(advancedRun.NextNode).IsEqualTo("step-2");
        await Assert.That(advancedRun.CurrentInvocation).IsNotNull();
        await Assert.That(advancedRun.CurrentInvocation).IsNotEqualTo(intent1.InvocationId);

        var visit2 = eagerHarness.Documents.Get<WorkflowVisitDocument>(advancedRun.CurrentInvocation!.Value);
        await Assert.That(visit2.Visit.WorkId).IsNotNull();
        await Assert.That(visit2.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingOutcome);

        var duplicateDelivery = await eagerHarness.ResumeAsync(
            new OutcomeNotification(intent1.Address, work1, outcome1.Receipt!.Revision));
        await Assert.That(duplicateDelivery.Disposition).IsEqualTo(ContinuationDisposition.Ignored);

        using var optOutHarness = await CoLocatedTestHost.CreateAsync(
            workflowOptions: new DurableWorkflowOptions
            {
                EnableEagerAdmission = false,
                EnableEagerOutcomeResume = false,
            },
            observer: null);
        var run2 = optOutHarness.NewRun("scope-eager-off");
        var optOutIntent = (await optOutHarness.StartWorkflowAsync(run2))!;
        var optOutVisit = optOutHarness.Documents.Get<WorkflowVisitDocument>(optOutIntent.InvocationId);
        await Assert.That(optOutVisit.Visit.WorkId).IsNull();
        await Assert.That(optOutVisit.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingAdmission);

        var admitted = await optOutHarness.AdmitAsync(optOutIntent.Address);
        await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
        Guid work2 = admitted.Receipt!.WorkId;
        Guid lease2 = optOutHarness.Server.AssignLease(work2);
        var outcome2 = await optOutHarness.CompleteVisitAsync(optOutIntent.Address, work2, lease2);
        await Assert.That(outcome2.Status).IsEqualTo(OutcomeStatus.Applied);

        var unresumedRun = optOutHarness.Documents.Get<WorkflowRunDocument>(WorkflowRunDocument.Key(run2));
        await Assert.That(unresumedRun.NextNode).IsEqualTo("step-1");

        var manualResume = await optOutHarness.ResumeAsync(
            new OutcomeNotification(optOutIntent.Address, work2, outcome2.Receipt!.Revision));
        await Assert.That(manualResume.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        await Assert.That(optOutHarness.Documents.Get<WorkflowRunDocument>(WorkflowRunDocument.Key(run2)).NextNode)
            .IsEqualTo("step-2");

        var noopObserver = new NoopTransactionObserver();
        using var observedHarness = await CoLocatedTestHost.CreateAsync(
            workflowOptions: new DurableWorkflowOptions
            {
                EnableEagerAdmission = true,
                EnableEagerOutcomeResume = true,
            },
            observer: noopObserver);
        var run3 = observedHarness.NewRun("scope-observed");
        var observedIntent = (await observedHarness.StartWorkflowAsync(run3))!;
        var observedVisit = observedHarness.Documents.Get<WorkflowVisitDocument>(observedIntent.InvocationId);
        await Assert.That(observedVisit.Visit.WorkId).IsNull();
        await Assert.That(observedVisit.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingAdmission);
        await Assert.That(noopObserver.CheckpointCount).IsGreaterThan(0);
    }

    /// <summary>Verifies <c>InferenceCompletion.ExtractInferenceJobs</c> skips non-<c>PortableIdentity</c> keys without throwing and rejects leading-zero version suffixes with 100% parity against <c>TryGetPin</c>.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task ExtractInferenceJobsSkipsInvalidIdentifiersRejectsLeadingZerosAndPreservesExactTryGetPinParity()
    {
        var compiled = CompileTwoStepService();
        var bindings = new TestBindings(compiled.Coordinator);
        var worker = compiled.Worker.Jobs.Single();
        string maxLenValidName = new string('x', 128);
        string overMaxLenName = new string('x', 129);

        var workerInferenceMap = new Dictionary<string, object>
        {
            ["foo/bar@1"] = new { model = "m1" },
            ["$comment@1"] = new { model = "m1" },
            ["_disabled@1"] = new { model = "m1" },
            ["-leading@1"] = new { model = "m1" },
            [".dot@1"] = new { model = "m1" },
            [":colon@1"] = new { model = "m1" },
            ["svc@job@1"] = new { model = "m1" },
            ["unicode-ω@1"] = new { model = "m1" },
            [$"{overMaxLenName}@1"] = new { model = "m1" },
            ["@1"] = new { model = "m1" },
            ["compute@01"] = new { model = "m1" },
            ["compute@007"] = new { model = "m1" },
            ["compute@0"] = new { model = "m1" },
            ["compute@-1"] = new { model = "m1" },
            ["compute@+1"] = new { model = "m1" },
            ["compute@99999999999999999999"] = new { model = "m1" },
            ["a@1"] = new { model = "m-valid-1" },
            ["Z9._:-end@42"] = new { model = "m-valid-2" },
            [$"{maxLenValidName}@2147483647"] = new { model = "m-valid-3" },
        };

        var settingsElement = JsonSerializer.SerializeToElement(new { workerInference = workerInferenceMap });
        var manifest = ActivationManifest.Create(
            compiled.Coordinator,
            compiled.Worker,
            bindings.ArtifactDigest,
            bindings.Bindings,
            bindings.Readers,
            [new ActivatedJobExecutable(worker.Key, worker.Handler.Id, HashHex("w"), HashHex("h"), HashHex("i"), HashHex(SchemaName))],
            settingsElement);

        VersionedKey[] probes =
        [
            new VersionedKey("compute", 1),
            new VersionedKey("compute", 7),
            new VersionedKey("job", 1),
            new VersionedKey("disabled", 1),
            new VersionedKey("a", 1),
            new VersionedKey("Z9._:-end", 42),
            new VersionedKey(maxLenValidName, int.MaxValue),
        ];

        foreach (var probe in probes)
        {
            bool expectedFromSettings = InferenceCompletion.RequiresEvidence(manifest.EffectiveSettings, probe);
            bool actualFromManifest = InferenceCompletion.RequiresEvidence(manifest, probe);
            bool actualFromJson = InferenceCompletion.RequiresEvidence(manifest.CanonicalJson, probe);
            await Assert.That(actualFromManifest).IsEqualTo(expectedFromSettings);
            await Assert.That(actualFromJson).IsEqualTo(expectedFromSettings);
        }

        await Assert.That(InferenceCompletion.RequiresEvidence(manifest, new VersionedKey("compute", 1))).IsFalse();
        await Assert.That(InferenceCompletion.RequiresEvidence(manifest.CanonicalJson, new VersionedKey("compute", 1))).IsFalse();
        await Assert.That(InferenceCompletion.RequiresEvidence(manifest, new VersionedKey("a", 1))).IsTrue();
        await Assert.That(InferenceCompletion.RequiresEvidence(manifest, new VersionedKey("Z9._:-end", 42))).IsTrue();
        await Assert.That(InferenceCompletion.RequiresEvidence(manifest, new VersionedKey(maxLenValidName, int.MaxValue))).IsTrue();
    }

    /// <summary>Verifies <see cref="AllocationRequest"/> handles empty and ill-formed UTF-8 buffers without null <see cref="AllocationRequest.Payload"/>, transitivity violations, or SHA-256 fingerprint divergence.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task AllocationRequestEmptyAndIllFormedUtf8PreserveNonNullPayloadTransitiveEqualityAndFingerprintParity()
    {
        var deadline = PostgresAllocator.ToPostgresTimestamp(new DateTimeOffset(2028, 9, 1, 0, 0, 0, TimeSpan.Zero));
        var invocationId = Guid.NewGuid();

        var emptyFromUtf8 = new AllocationRequest(
            TenantId,
            "scope-empty",
            1,
            invocationId,
            PoolName,
            "op-empty",
            ReadOnlyMemory<byte>.Empty,
            deadline);
        var emptyFromString = new AllocationRequest(
            TenantId,
            "scope-empty",
            1,
            invocationId,
            PoolName,
            "op-empty",
            string.Empty,
            deadline);

        await Assert.That(emptyFromUtf8.Payload).IsNotNull();
        await Assert.That(emptyFromUtf8.Payload).IsEqualTo(string.Empty);
        await Assert.That(emptyFromUtf8).IsEqualTo(emptyFromString);
        await Assert.That(emptyFromString).IsEqualTo(emptyFromUtf8);
        await Assert.That(emptyFromUtf8.GetHashCode()).IsEqualTo(emptyFromString.GetHashCode());

        Exception? emptyUtf8Ex = null;
        try
        {
            Span<byte> tmp = stackalloc byte[32];
            PostgresAllocator.WriteFingerprint(emptyFromUtf8, tmp);
        }
        catch (Exception ex)
        {
            emptyUtf8Ex = ex;
        }

        await Assert.That(emptyUtf8Ex).IsNotNull();
        await Assert.That(emptyUtf8Ex!.GetType()).IsEqualTo(typeof(ArgumentException));

        var nullStringReq = new AllocationRequest(TenantId, "scope-null", 1, invocationId, PoolName, "op-null", (string)null!, deadline);
        Exception? nullStrEx = null;
        try
        {
            Span<byte> tmp = stackalloc byte[32];
            PostgresAllocator.WriteFingerprint(nullStringReq, tmp);
        }
        catch (Exception ex)
        {
            nullStrEx = ex;
        }

        await Assert.That(nullStrEx).IsNotNull();
        await Assert.That(nullStrEx!.GetType()).IsEqualTo(typeof(ArgumentNullException));

        byte[][] invalidUtf8Payloads =
        [
            [0xFF],
            [0xC3, 0x28],
            [0xE2, 0x28, 0xA1],
            [0xF0, 0x28, 0x8C, 0xBC],
            [(byte)'{', (byte)'"', 0xFF, (byte)'"', (byte)':', (byte)'1', (byte)'}'],
        ];

        Span<byte> fpA = stackalloc byte[32];
        Span<byte> fpB = stackalloc byte[32];
        Span<byte> fpC = stackalloc byte[32];
        Span<byte> fpDeconstructed = stackalloc byte[32];

        for (int idx = 0; idx < invalidUtf8Payloads.Length; idx++)
        {
            byte[] badBytes = invalidUtf8Payloads[idx];
            string decoded = Encoding.UTF8.GetString(badBytes);
            byte[] reencoded = Encoding.UTF8.GetBytes(decoded);

            var reqFromBadUtf8 = new AllocationRequest(
                TenantId,
                "scope-ill",
                1,
                invocationId,
                PoolName,
                "op-ill",
                new ReadOnlyMemory<byte>(badBytes),
                deadline);
            var reqFromString = new AllocationRequest(
                TenantId,
                "scope-ill",
                1,
                invocationId,
                PoolName,
                "op-ill",
                decoded,
                deadline);
            var reqFromReencodedUtf8 = new AllocationRequest(
                TenantId,
                "scope-ill",
                1,
                invocationId,
                PoolName,
                "op-ill",
                new ReadOnlyMemory<byte>(reencoded),
                deadline);

            (string dt, string ds, long dg, Guid dinv, string dp, string dop, string dpay, DateTimeOffset ddl) = reqFromBadUtf8;
            var reqAfterDeconstruct = new AllocationRequest(dt, ds, dg, dinv, dp, dop, dpay, ddl);

            PostgresAllocator.WriteFingerprint(reqFromBadUtf8, fpA);
            PostgresAllocator.WriteFingerprint(reqFromString, fpB);
            PostgresAllocator.WriteFingerprint(reqFromReencodedUtf8, fpC);
            PostgresAllocator.WriteFingerprint(reqAfterDeconstruct, fpDeconstructed);

            byte[] expectedPayloadSha256 = SHA256.HashData(Encoding.UTF8.GetBytes(reqFromBadUtf8.Payload));
            if (!fpA.SequenceEqual(fpB) ||
                !fpB.SequenceEqual(fpC) ||
                !fpA.SequenceEqual(fpDeconstructed) ||
                !fpA.SequenceEqual(expectedPayloadSha256))
            {
                throw new InvalidOperationException("SHA-256 fingerprint diverged on ill-formed UTF-8.");
            }

            AllocationRequest[] group = [reqFromBadUtf8, reqFromString, reqFromReencodedUtf8, reqAfterDeconstruct];
            for (int i = 0; i < group.Length; i++)
            {
                for (int j = 0; j < group.Length; j++)
                {
                    if (!group[i].Equals(group[j]) || group[i].GetHashCode() != group[j].GetHashCode())
                    {
                        throw new InvalidOperationException("AllocationRequest equivalence relation violated.");
                    }
                }
            }

            var facts = new PendingIntentFacts(
                TenantId,
                invocationId,
                "scope-ill",
                1,
                PoolName,
                "op-ill",
                expectedPayloadSha256,
                deadline,
                null,
                null,
                PendingEligible: true);
            if (!facts.Matches(reqFromBadUtf8) || !facts.Matches(reqFromString) || !facts.Matches(reqFromReencodedUtf8))
            {
                throw new InvalidOperationException("PendingIntentFacts.Matches diverged across equal requests.");
            }
        }
    }

    /// <summary>Verifies concurrent <see cref="PostgresWakeNotifier.NotifyAsync"/>, <see cref="PostgresWakeNotifier.ScheduleNotify"/>, and <see cref="PostgresWakeNotifier.DisposeAsync"/> never fault in-flight batches with <see cref="ObjectDisposedException"/> or leave background flushes running after disposal.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    public async Task PostgresWakeNotifierConcurrentNotifyScheduleAndDisposeNeverThrowsObjectDisposedOrLeaksInFlightFlushes()
    {
        using var server = new TestWirePgServer(seedBatchSample: false)
        {
            NotifyResponseDelay = TimeSpan.FromMilliseconds(8),
        };
        await using var dataSource = NpgsqlDataSource.Create(server.ConnectionString);

        for (int round = 0; round < 20; round++)
        {
            var notifier = new PostgresWakeNotifier(dataSource, reconnectDelay: TimeSpan.FromMilliseconds(25));
            using var startBarrier = new ManualResetEventSlim(false);
            var callerTasks = new Task[24];

            for (int i = 0; i < 12; i++)
            {
                int idx = i;
                callerTasks[i] = Task.Run(async () =>
                {
                    startBarrier.Wait();
                    string targetPool = (idx & 1) == 0 ? PoolName : "secondary-pool";
                    ValueTask pendingNotify;
                    try
                    {
                        pendingNotify = notifier.NotifyAsync(targetPool);
                    }
                    catch (ObjectDisposedException)
                    {
                        return;
                    }

                    try
                    {
                        await pendingNotify;
                    }
                    catch (OperationCanceledException)
                    {
                    }
                });
            }

            for (int i = 12; i < 24; i++)
            {
                int idx = i;
                callerTasks[i] = Task.Run(() =>
                {
                    startBarrier.Wait();
                    string targetPool = (idx & 1) == 0 ? PoolName : "secondary-pool";
                    notifier.ScheduleNotify(targetPool);
                });
            }

            startBarrier.Set();
            await Task.Delay(2);
            await notifier.DisposeAsync();

            long countAtDisposeReturn = server.PgNotifyExecutions;
            await Task.WhenAll(callerTasks);
            await Task.Delay(25);
            long countAfterSettle = server.PgNotifyExecutions;

            await Assert.That(countAfterSettle).IsEqualTo(countAtDisposeReturn);
            await Assert.That(() => notifier.NotifyAsync(PoolName).AsTask()).Throws<ObjectDisposedException>();
            notifier.ScheduleNotify(PoolName);
            await Task.Delay(10);
            await Assert.That(server.PgNotifyExecutions).IsEqualTo(countAtDisposeReturn);
        }
    }

    /// <summary>Verifies <see cref="PostgresWakeNotifier"/> and <see cref="PostgresWorkDispatcher"/> wake in real PostgreSQL before <c>PollDelay</c> expires when a database connection is configured.</summary>
    /// <returns>The asynchronous test.</returns>
    // A notification sent before the listener holds LISTEN is lost, and the dispatcher then wakes only
    // at the long poll. So the test waits for the listener, not for a fixed time.
    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task LivePostgresWorkDispatcherWakesOnPgNotifyBeforeLongPollDelay()
    {
        string connectionString = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!;
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var allocator = new PostgresAllocator();
        await using (var conn = await dataSource.OpenConnectionAsync())
        await using (var initTx = await conn.BeginTransactionAsync())
        {
            await allocator.InitializeAsync(initTx);
            await initTx.CommitAsync();
        }

        string pool = $"wake-live-{Guid.NewGuid():N}";
        string scope = $"scope-{Guid.NewGuid():N}";
        var limits = new AllocationLimits { Pool = 4, PerTenant = 4 };
        var pending = new WorkflowPendingLimits { Pool = 32, PerTenant = 32 };
        await using var notifier = new PostgresWakeNotifier(dataSource);
        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            pool,
            limits,
            (_, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "done")),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 1,
                PrefetchPerWorker = 0,
                PollDelay = TimeSpan.FromSeconds(10),
                WakeNotifier = notifier,
            });

        var runTask = dispatcher.RunUntilCompletedAsync(1);
        using (var listening = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(5))))
        {
            while (!notifier.IsListening)
            {
                await Task.Delay(10, listening.Token);
            }
        }

        long wakeStart = Stopwatch.GetTimestamp();
        await using (var conn = await dataSource.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await allocator.SetGenerationAsync(tx, TenantId, scope, 1);
            var req = new AllocationRequest(
                TenantId,
                scope,
                1,
                Guid.NewGuid(),
                pool,
                "op-live-1",
                """{"ok":true}"""u8.ToArray(),
                DateTimeOffset.UtcNow.AddMinutes(5));
            await allocator.RecordWorkflowIntentAsync(tx, req, pending, 0, limits);
            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool);
            await tx.CommitAsync();
        }

        long completed = await runTask;
        await Assert.That(completed).IsEqualTo(1L);
        await Assert.That(Stopwatch.GetElapsedTime(wakeStart)).IsLessThan(TimeSpan.FromSeconds(Math.Min(2 * TestTiming.Scale, 5)));
    }

    /// <summary>
    /// Verifies that <see cref="PostgresWakeNotifier"/> never returns a connection with a live <c>LISTEN</c>
    /// subscription to a <c>NoResetOnClose = true</c> pool after its listener scope stops.
    /// </summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task PostgresWakeNotifierNeverReturnsLiveListenConnectionToNoResetPool()
    {
        string baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN")!;
        var csBuilder = new NpgsqlConnectionStringBuilder(baseConn)
        {
            NoResetOnClose = true,
            Pooling = true,
            MinPoolSize = 0,
            MaxPoolSize = 3,
        };
        await using var dataSource = NpgsqlDataSource.Create(csBuilder.ConnectionString);
        await using var notifier = new PostgresWakeNotifier(dataSource, reconnectDelay: TimeSpan.FromMilliseconds(25));

        await using (var scope = notifier.AcquireScope())
        {
            await notifier.WaitForWakeAsync("listen-pool-check", notifier.ReadEpoch("listen-pool-check"), TimeSpan.FromMilliseconds(5));
            using var waitListening = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (!notifier.IsListening)
            {
                await Task.Delay(15, waitListening.Token);
            }
        }

        var checkedOut = new List<NpgsqlConnection>(3);
        try
        {
            for (int i = 0; i < 3; i++)
            {
                var conn = await dataSource.OpenConnectionAsync();
                checkedOut.Add(conn);
                await using var check = new NpgsqlCommand("SELECT count(*) FROM pg_listening_channels()", conn);
                long listeningCount = Convert.ToInt64(await check.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
                await Assert.That(listeningCount).IsEqualTo(0L);
            }
        }
        finally
        {
            foreach (var conn in checkedOut)
            {
                await conn.DisposeAsync();
            }
        }
    }

    private static CompiledService CompileTwoStepService()
    {
        var service = Service.Create("fusion-test-svc");
        var pool = service.Pool("workers");
        var schema = new Schema<JsonElement>(SchemaName);
        var job = service.Job("compute", 1, schema, schema).In(pool).Handler("fusion.compute");
        service.Workflow("pipeline", 1, schema)
            .Dispatch("step-1", job, d => d
                .Request("fusion.req", PassThrough)
                .Deadline("fusion.deadline", ReadDeadline)
                .OnSuccess("fusion.reduce", ReduceResult, "step-2"))
            .Dispatch("step-2", job, d => d
                .Request("fusion.req", PassThrough)
                .Deadline("fusion.deadline", ReadDeadline)
                .OnSuccess("fusion.reduce", ReduceResult, "done"))
            .End("done");
        return ServiceCompiler.Compile(service.Build()).Service!;
    }

    private static JsonElement PassThrough(JsonElement state) => state;

    private static DateTimeOffset ReadDeadline(JsonElement state) => DateTimeOffset.UnixEpoch;

    private static JsonElement ReduceResult(JsonElement state, JsonElement result) => result;

    private static string HashHex(string text) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(text)));

    private static IDocumentSession CreateSingleResultSession(string expectedKey, WorkflowResultDocument? document) =>
        CallbackProxy.Create<IDocumentSession>((method, args) =>
        {
            if (method.Name == nameof(IDocumentSession.LoadAsync) && args.Length > 0 && Equals(args[0], expectedKey))
            {
                return Task.FromResult(document);
            }

            if (method.ReturnType == typeof(ValueTask))
            {
                return ValueTask.CompletedTask;
            }

            if (method.ReturnType == typeof(Task))
            {
                return Task.CompletedTask;
            }

            return null;
        });

    private static WorkflowTransactionContext CreateMockTransactionContext(IDocumentSession session, Guid invocationId)
    {
        var emptyServices = new ServiceCollection().BuildServiceProvider();
        var options = new WolverineOptions();
        var runtime = CallbackProxy.Create<IWolverineRuntime>((method, _) =>
            method.Name switch
            {
                "get_Services" => emptyServices,
                "get_Options" => options,
                "get_DurabilitySettings" => options.Durability,
                _ => null,
            });
        var outbox = new MessageContext(runtime);
        var ctor = typeof(WorkflowTransactionContext).GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic)[0];
        return (WorkflowTransactionContext)ctor.Invoke([null!, session, outbox, ExecutionTransaction.Resume, invocationId, null, null, false]);
    }

    private static string ResolveShortSocketDirectory()
    {
        string?[] candidates =
        [
            Environment.GetEnvironmentVariable("BENCH_SOCKET_DIR"),
            Environment.GetEnvironmentVariable("TMPDIR"),
            Path.GetTempPath(),
        ];

        foreach (string? candidate in candidates)
        {
            if (string.IsNullOrWhiteSpace(candidate))
            {
                continue;
            }

            string dir = candidate.TrimEnd(Path.DirectorySeparatorChar);
            if (dir.Length > 84)
            {
                continue;
            }

            try
            {
                Directory.CreateDirectory(dir);
                string probe = Path.Combine(dir, $".sock-probe-{Guid.NewGuid():N}");
                File.WriteAllBytes(probe, []);
                File.Delete(probe);
                return dir;
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        string fallback = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), ".cache");
        Directory.CreateDirectory(fallback);
        return fallback;
    }

    private sealed class AllowTenantCountAccess : IRemoteTenantCountAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken) =>
            ValueTask.FromResult(true);
    }

    private sealed class NoopTransactionObserver : ITransactionObserver
    {
        private int count;

        public int CheckpointCount => Volatile.Read(ref this.count);

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.count);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class TestBindings(CoordinatorManifest coordinator) : IActivatedContinuationBindings, IDurableResultReader
    {
        private readonly string readerDigest = HashHex(SchemaName);

        public string ArtifactDigest { get; } = HashHex("test-coordinator-artifact");

        public ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(coordinator).Bindings.Select(b => new ActivationComponent(b.Id, HashHex(b.Id)))];

        public ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(coordinator).SchemaIds.Select(s => new ActivationComponent(s, HashHex(s)))];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments, WorkflowActivationContext context) =>
            binding.Id switch
            {
                "fusion.req" => arguments[0],
                "fusion.deadline" => context.Facts,
                "fusion.reduce" => arguments[1],
                _ => throw new InvalidOperationException($"Unexpected binding '{binding.Id}'."),
            };

        public bool Accepts(string schema, string expectedDigest, JsonElement result) =>
            schema == SchemaName && expectedDigest == this.readerDigest && result.ValueKind == JsonValueKind.Object;
    }

    public class CallbackProxy : DispatchProxy
    {
        internal Func<MethodInfo, object?[], object?>? Handler { get; set; }

        internal static T Create<T>(Func<MethodInfo, object?[], object?> handler)
            where T : class
        {
            var proxy = Create<T, CallbackProxy>();
            ((CallbackProxy)(object)proxy).Handler = handler;
            return proxy;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            this.Handler is not null && targetMethod is not null
                ? this.Handler(targetMethod, args ?? [])
                : null;
    }

    private sealed class InMemoryMartenStore
    {
        private readonly ConcurrentDictionary<(Type DocType, object Id), object> docs = new();

        public InMemoryMartenStore()
        {
            this.Store = CallbackProxy.Create<IDocumentStore>((method, _) =>
                method.Name switch
                {
                    nameof(IDocumentStore.LightweightSession) => this.CreateSession(),
                    nameof(IDocumentStore.QuerySession) => this.CreateSession(),
                    nameof(IAsyncDisposable.DisposeAsync) => ValueTask.CompletedTask,
                    _ => null,
                });
        }

        public IDocumentStore Store { get; }

        public T Get<T>(object id)
            where T : class =>
            this.docs.TryGetValue((typeof(T), id), out object? found)
                ? (T)found
                : throw new KeyNotFoundException($"Missing {typeof(T).Name}({id}).");

        private IDocumentSession CreateSession() =>
            CallbackProxy.Create<IDocumentSession>((method, args) =>
            {
                if (method.Name is nameof(IDocumentSession.Insert) or nameof(IDocumentSession.Store) && args.Length > 0 && args[0] is Array arr)
                {
                    foreach (object? item in arr)
                    {
                        switch (item)
                        {
                            case WorkflowRunDocument runDoc:
                                this.docs[(typeof(WorkflowRunDocument), runDoc.Id)] = runDoc;
                                break;
                            case WorkflowRunSeedDocument seedDoc:
                                this.docs[(typeof(WorkflowRunSeedDocument), seedDoc.Id)] = seedDoc;
                                break;
                            case WorkflowActivationDocument activationDoc:
                                this.docs[(typeof(WorkflowActivationDocument), activationDoc.Id)] = activationDoc;
                                break;
                            case WorkflowVisitDocument visitDoc:
                                this.docs[(typeof(WorkflowVisitDocument), visitDoc.Id)] = visitDoc;
                                break;
                            case WorkflowResultDocument resDoc:
                                this.docs[(typeof(WorkflowResultDocument), resDoc.Id)] = resDoc;
                                break;
                        }
                    }

                    return null;
                }

                if (method.Name == nameof(IDocumentSession.LoadManyAsync) && method.IsGenericMethod && args.Length > 0)
                {
                    Type docType = method.GetGenericArguments()[0];
                    Type listType = typeof(List<>).MakeGenericType(docType);
                    var list = (System.Collections.IList)Activator.CreateInstance(listType)!;
                    foreach (object? arg in args)
                    {
                        if (arg is System.Collections.IEnumerable keys && arg is not string)
                        {
                            foreach (object? k in keys)
                            {
                                if (k is not null && this.docs.TryGetValue((docType, k), out object? found))
                                {
                                    list.Add(found);
                                }
                            }
                        }
                    }

                    Type readOnlyListType = typeof(IReadOnlyList<>).MakeGenericType(docType);
                    return typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(readOnlyListType).Invoke(null, [list]);
                }

                if (method.Name == nameof(IDocumentSession.LoadAsync) && method.IsGenericMethod && args.Length > 0 && args[0] is { } key)
                {
                    Type docType = method.GetGenericArguments()[0];
                    this.docs.TryGetValue((docType, key), out object? val);
                    return typeof(Task).GetMethod(nameof(Task.FromResult))!.MakeGenericMethod(docType).Invoke(null, [val]);
                }

                if (method.Name == nameof(IDocumentSession.SaveChangesAsync))
                {
                    return Task.CompletedTask;
                }

                if (method.ReturnType == typeof(ValueTask))
                {
                    return ValueTask.CompletedTask;
                }

                if (method.ReturnType == typeof(Task))
                {
                    return Task.CompletedTask;
                }

                return null;
            });
    }

    private sealed class CoLocatedTestHost : IDisposable
    {
        private readonly IHost host;
        private readonly NpgsqlDataSource dataSource;
        private readonly JsonDocument stateDoc;
        private readonly JsonDocument resultDoc;
        private readonly WorkflowActivationInputs inputs;
        private readonly VersionedKey workflowKey;
        private readonly string graphDigest;
        private readonly DurableTypedResult typedResult;

        private CoLocatedTestHost(
            TestWirePgServer server,
            NpgsqlDataSource dataSource,
            InMemoryMartenStore documents,
            IHost host,
            JsonDocument stateDoc,
            JsonDocument resultDoc,
            WorkflowActivationInputs inputs,
            VersionedKey workflowKey,
            string graphDigest,
            DurableTypedResult typedResult)
        {
            this.Server = server;
            this.dataSource = dataSource;
            this.Documents = documents;
            this.host = host;
            this.stateDoc = stateDoc;
            this.resultDoc = resultDoc;
            this.inputs = inputs;
            this.workflowKey = workflowKey;
            this.graphDigest = graphDigest;
            this.typedResult = typedResult;
        }

        public TestWirePgServer Server { get; }

        public InMemoryMartenStore Documents { get; }

        public static async Task<CoLocatedTestHost> CreateAsync(DurableWorkflowOptions workflowOptions, ITransactionObserver? observer)
        {
            var server = new TestWirePgServer(seedBatchSample: false);
            var dataSource = NpgsqlDataSource.Create(server.ConnectionString);
            var documents = new InMemoryMartenStore();
            var compiled = CompileTwoStepService();
            var bindings = new TestBindings(compiled.Coordinator);
            var worker = compiled.Worker.Jobs.Single();
            var manifest = ActivationManifest.Create(
                compiled.Coordinator,
                compiled.Worker,
                bindings.ArtifactDigest,
                bindings.Bindings,
                bindings.Readers,
                [new ActivatedJobExecutable(worker.Key, worker.Handler.Id, HashHex("w"), HashHex("h"), HashHex("i"), HashHex(SchemaName))],
                JsonSerializer.SerializeToElement(new { }));
            var catalog = new WorkflowActivationCatalog(new WorkflowActivation(manifest, compiled.Coordinator, bindings));
            var routes = new DurableDispatchRoutes(
                [compiled.Dispatcher],
                [new DurableJobRoute(compiled.Digest, worker.Key, PoolName, new AllocationLimits { Pool = 32, PerTenant = 32 }) { Pending = new WorkflowPendingLimits { Pool = 128, PerTenant = 128 } }]);

            static HostActivationCheck RoleCheck(RoleRequirements req, string digest) =>
                new(
                    req,
                    new HostRegistration(HostExecutionMode.Durable, req.Bindings, req.SchemaIds, req.Header.RequiredCapabilities, req.Resources),
                    req.Header.Role,
                    digest,
                    HostConfigurationSource.CSharp("DurableFusionTest", 1),
                    req.Header.RoleSchemaVersion);

            var host = Host.CreateDefaultBuilder()
                .UseWolverine(opts =>
                {
                    opts.UseBifrostDurableWorkflow(
                        server.ConnectionString,
                        new DurableWorkflowSchemas { Documents = "fusion_docs", Messages = "fusion_msg", Queues = "fusion_queue" },
                        configured =>
                        {
                            configured.EnableEagerAdmission = workflowOptions.EnableEagerAdmission;
                            configured.EnableEagerOutcomeResume = workflowOptions.EnableEagerOutcomeResume;
                            configured.EnableRemotePoolNotify = workflowOptions.EnableRemotePoolNotify;
                            configured.BatchDispatch = workflowOptions.BatchDispatch;
                        },
                        RoleCheck(RoleArtifacts.Requirements(compiled.Coordinator), compiled.Digest),
                        RoleCheck(RoleArtifacts.Requirements(compiled.Dispatcher), compiled.Digest),
                        RoleCheck(RoleArtifacts.Requirements(compiled.Worker), compiled.Digest));
                    opts.Durability.Mode = DurabilityMode.Solo;
                    opts.Durability.DurabilityMetricsEnabled = false;
                    opts.Durability.ScheduledJobPollingTime = TimeSpan.FromHours(1);
                    opts.Durability.NodeReassignmentPollingTime = TimeSpan.FromHours(1);
                    opts.DisableAllExternalListeners = true;
                    opts.Services.RemoveAll<IDocumentStore>();
                    opts.Services.AddSingleton(documents.Store);
                    opts.Services.AddSingleton(catalog);
                    opts.Services.AddSingleton(routes);
                    opts.Services.AddSingleton<IDurableResultReader>(bindings);
                    if (observer is not null)
                    {
                        opts.Services.AddSingleton(observer);
                    }

                    var preflight = opts.Services
                        .Where(d => d.ServiceType == typeof(IHostedService) &&
                                    d.ImplementationType?.FullName?.Contains("Preflight", StringComparison.Ordinal) == true)
                        .ToList();
                    foreach (var descriptor in preflight)
                    {
                        opts.Services.Remove(descriptor);
                    }
                })
                .Build();
            await host.StartAsync();

            var stateDoc = JsonDocument.Parse("""{"step":0}""");
            var resultDoc = JsonDocument.Parse("""{"step":1,"ok":true}""");
            using var deadlineDoc = JsonDocument.Parse(JsonSerializer.Serialize(DateTimeOffset.UtcNow.AddMinutes(10)));
            var inputs = WorkflowActivationInputs.Capture(DateTimeOffset.UtcNow, deadlineDoc.RootElement);
            var typedResult = new DurableTypedResult(SchemaName, resultDoc.RootElement);

            return new CoLocatedTestHost(
                server,
                dataSource,
                documents,
                host,
                stateDoc,
                resultDoc,
                inputs,
                compiled.Coordinator.Workflows.Single().Key,
                compiled.Digest,
                typedResult);
        }

        public WorkflowRunIdentity NewRun(string scope) =>
            new(TenantId, scope, 1, this.workflowKey, this.graphDigest);

        public async Task<DispatchIntent?> StartWorkflowAsync(WorkflowRunIdentity run)
        {
            await using var scope = this.host.Services.CreateAsyncScope();
            var coordinator = scope.ServiceProvider.GetRequiredService<DurableCoordinator>();
            return await coordinator.StartAsync(run, this.stateDoc.RootElement, this.inputs);
        }

        public async Task<AdmissionResult> AdmitAsync(DispatchAddress address)
        {
            await using var scope = this.host.Services.CreateAsyncScope();
            var dispatcher = scope.ServiceProvider.GetRequiredService<DurableDispatcher>();
            return await dispatcher.AdmitAsync(new DurableAdmissionMessage(address));
        }

        public async Task<OutcomeResult> CompleteVisitAsync(DispatchAddress address, Guid workId, Guid leaseId)
        {
            await using var scope = this.host.Services.CreateAsyncScope();
            var writer = scope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();
            return await writer.CompleteAsync(
                address,
                workId,
                leaseId,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded),
                this.typedResult);
        }

        public async Task<ContinuationDecision> ResumeAsync(OutcomeNotification notice)
        {
            await using var scope = this.host.Services.CreateAsyncScope();
            var coordinator = scope.ServiceProvider.GetRequiredService<DurableCoordinator>();
            return await coordinator.ResumeAsync(notice);
        }

        public void Dispose()
        {
            this.host.Dispose();
            this.dataSource.Dispose();
            this.Server.Dispose();
            this.stateDoc.Dispose();
            this.resultDoc.Dispose();
        }
    }

    private sealed class TestWirePgServer : IDisposable
    {
        private const int OidBool = 16;
        private const int OidBytea = 17;
        private const int OidInt8 = 20;
        private const int OidInt2 = 21;
        private const int OidInt4 = 23;
        private const int OidText = 25;
        private const int OidVoid = 2278;
        private const int OidUuid = 2950;
        private const int OidTimestampTz = 1184;
        private const int OidInterval = 1186;
        private const long PgEpochTicks = 630822816000000000L;

        private readonly string socketDir;
        private readonly string socketPath;
        private readonly Socket listener;
        private readonly CancellationTokenSource cts = new();
        private readonly ConcurrentDictionary<NetworkStream, SemaphoreSlim> listeners = new();
        private readonly ConcurrentDictionary<Guid, IntentRecord> intents = new();
        private TaskCompletionSource<bool> idleGrantTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private TaskCompletionSource<bool> listenerRegisteredTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private long syncRoundTrips;
        private long pgNotifyExecutions;
        private int activeNotifySyncs;
        private int remainingGrants;

        public TestWirePgServer(bool seedBatchSample = true)
        {
            this.socketDir = ResolveShortSocketDirectory();
            int port = Random.Shared.Next(20_000, 60_000);
            this.socketPath = Path.Combine(this.socketDir, $".s.PGSQL.{port}");
            if (File.Exists(this.socketPath))
            {
                File.Delete(this.socketPath);
            }

            this.listener = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
            this.listener.Bind(new UnixDomainSocketEndPoint(this.socketPath));
            this.listener.Listen(32);
            var csb = new NpgsqlConnectionStringBuilder
            {
                Host = this.socketDir,
                Port = port,
                Database = "postgres",
                Username = "postgres",
                SslMode = SslMode.Disable,
                Pooling = true,
                MinPoolSize = 0,
                MaxPoolSize = 16,
                MaxAutoPrepare = 0,
                NoResetOnClose = true,
            };
            this.ConnectionString = csb.ConnectionString + ";Server Compatibility Mode=NoTypeLoading";

            if (seedBatchSample)
            {
                this.intents[this.SampleInvocationId] = new IntentRecord(TenantId, "scope-batch", 1, this.SampleInvocationId)
                {
                    Pending = true,
                };
            }

            _ = Task.Run(() => this.AcceptLoopAsync(this.cts.Token));
        }

        public string ConnectionString { get; }

        public Guid SampleInvocationId { get; } = Guid.Parse("33333333-4444-5555-6666-777777777777");

        public bool RejectListenCommands { get; set; }

        public TimeSpan NotifyResponseDelay { get; set; }

        public long SyncRoundTrips => Interlocked.Read(ref this.syncRoundTrips);

        public long PgNotifyExecutions => Interlocked.Read(ref this.pgNotifyExecutions);

        public int ActiveNotifySyncs => Volatile.Read(ref this.activeNotifySyncs);

        public void ResetRoundTrips() => Interlocked.Exchange(ref this.syncRoundTrips, 0);

        public void PrepareIdleGrantGate() =>
            this.idleGrantTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task WaitForIdleGrantAsync() => this.idleGrantTcs.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)));

        public Task WaitForListenerRegistrationAsync() => this.listenerRegisteredTcs.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(5)));

        public Guid AssignLease(Guid workId)
        {
            Guid leaseId = Guid.NewGuid();
            var match = this.intents.Values.FirstOrDefault(r => r.WorkId == workId);
            if (match is not null)
            {
                match.LeaseId = leaseId;
            }

            return leaseId;
        }

        public void EnqueueGrantsAndSendNotify(int count, string pool)
        {
            Interlocked.Add(ref this.remainingGrants, count);
            this.BroadcastNotification(pool);
        }

        public void Dispose()
        {
            this.cts.Cancel();
            try
            {
                this.listener.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }

            try
            {
                if (File.Exists(this.socketPath))
                {
                    File.Delete(this.socketPath);
                }
            }
            catch (IOException)
            {
            }

            this.cts.Dispose();
        }

        private static async ValueTask<int> ReadHeaderAsync(NetworkStream stream, byte[] buffer, CancellationToken ct)
        {
            int first = await stream.ReadAsync(buffer.AsMemory(0, 1), ct);
            if (first == 0)
            {
                return 0;
            }

            await stream.ReadExactlyAsync(buffer.AsMemory(1, 4), ct);
            return 5;
        }

        private static async Task SendFrameAsync(NetworkStream stream, SemaphoreSlim gate, List<byte> data, CancellationToken ct)
        {
            byte[] bytes = data.ToArray();
            await gate.WaitAsync(ct);
            try
            {
                await stream.WriteAsync(bytes, ct);
            }
            finally
            {
                gate.Release();
            }
        }

        private static string ReadCString(byte[] buf, int start, out int next)
        {
            int zero = Array.IndexOf(buf, (byte)0, start);
            if (zero < 0)
            {
                next = buf.Length;
                return Encoding.UTF8.GetString(buf, start, buf.Length - start);
            }

            next = zero + 1;
            return Encoding.UTF8.GetString(buf, start, zero - start);
        }

        private static void AddInt32(List<byte> buf, int value)
        {
            Span<byte> tmp = stackalloc byte[4];
            BinaryPrimitives.WriteInt32BigEndian(tmp, value);
            buf.AddRange(tmp);
        }

        private static void AddInt16(List<byte> buf, short value)
        {
            Span<byte> tmp = stackalloc byte[2];
            BinaryPrimitives.WriteInt16BigEndian(tmp, value);
            buf.AddRange(tmp);
        }

        private static void WriteSimple(List<byte> buf, byte code)
        {
            buf.Add(code);
            AddInt32(buf, 4);
        }

        private static void WriteParamStatus(List<byte> buf, string name, string val)
        {
            byte[] nb = Encoding.UTF8.GetBytes(name);
            byte[] vb = Encoding.UTF8.GetBytes(val);
            buf.Add((byte)'S');
            AddInt32(buf, 4 + nb.Length + 1 + vb.Length + 1);
            buf.AddRange(nb);
            buf.Add(0);
            buf.AddRange(vb);
            buf.Add(0);
        }

        private static void WriteReady(List<byte> buf, byte txState)
        {
            buf.Add((byte)'Z');
            AddInt32(buf, 5);
            buf.Add(txState);
        }

        private static void WriteCommandComplete(List<byte> buf, string tag)
        {
            byte[] tb = Encoding.UTF8.GetBytes(tag);
            buf.Add((byte)'C');
            AddInt32(buf, 4 + tb.Length + 1);
            buf.AddRange(tb);
            buf.Add(0);
        }

        private static void WriteError(List<byte> buf, string message)
        {
            byte[] sev = "ERROR"u8.ToArray();
            byte[] code = "42601"u8.ToArray();
            byte[] msg = Encoding.UTF8.GetBytes(message);
            buf.Add((byte)'E');
            AddInt32(buf, 4 + 1 + sev.Length + 1 + 1 + code.Length + 1 + 1 + msg.Length + 1 + 1);
            buf.Add((byte)'S');
            buf.AddRange(sev);
            buf.Add(0);
            buf.Add((byte)'C');
            buf.AddRange(code);
            buf.Add(0);
            buf.Add((byte)'M');
            buf.AddRange(msg);
            buf.Add(0);
            buf.Add(0);
        }

        private static void WriteParamDesc(List<byte> buf, int[] oids)
        {
            buf.Add((byte)'t');
            AddInt32(buf, 4 + 2 + (oids.Length * 4));
            AddInt16(buf, (short)oids.Length);
            foreach (int oid in oids)
            {
                AddInt32(buf, oid);
            }
        }

        private static void WriteRowDesc(List<byte> buf, int[] oids)
        {
            int len = 4 + 2;
            for (int i = 0; i < oids.Length; i++)
            {
                len += 3 + 4 + 2 + 4 + 2 + 4 + 2;
            }

            buf.Add((byte)'T');
            AddInt32(buf, len);
            AddInt16(buf, (short)oids.Length);
            for (int i = 0; i < oids.Length; i++)
            {
                buf.Add((byte)'c');
                buf.Add((byte)('0' + (i % 10)));
                buf.Add(0);
                AddInt32(buf, 0);
                AddInt16(buf, 0);
                AddInt32(buf, oids[i]);
                AddInt16(buf, -1);
                AddInt32(buf, -1);
                AddInt16(buf, 1);
            }
        }

        private static void WriteDataRow(List<byte> buf, byte[]?[] cols)
        {
            int len = 4 + 2;
            foreach (byte[]? col in cols)
            {
                len += 4 + (col?.Length ?? 0);
            }

            buf.Add((byte)'D');
            AddInt32(buf, len);
            AddInt16(buf, (short)cols.Length);
            foreach (byte[]? col in cols)
            {
                if (col is null)
                {
                    AddInt32(buf, -1);
                }
                else
                {
                    AddInt32(buf, col.Length);
                    buf.AddRange(col);
                }
            }
        }

        private static byte[] EncodeBool(bool v) => [v ? (byte)1 : (byte)0];

        private static byte[] EncodeInt2(short v)
        {
            byte[] b = new byte[2];
            BinaryPrimitives.WriteInt16BigEndian(b, v);
            return b;
        }

        private static byte[] EncodeInt4(int v)
        {
            byte[] b = new byte[4];
            BinaryPrimitives.WriteInt32BigEndian(b, v);
            return b;
        }

        private static byte[] EncodeInt8(long v)
        {
            byte[] b = new byte[8];
            BinaryPrimitives.WriteInt64BigEndian(b, v);
            return b;
        }

        private static byte[] EncodeUuid(Guid v)
        {
            byte[] b = new byte[16];
            v.TryWriteBytes(b, bigEndian: true, out _);
            return b;
        }

        private static byte[] EncodeTimestamp(DateTimeOffset utc)
        {
            long micros = (utc.UtcDateTime.Ticks - PgEpochTicks) / TimeSpan.TicksPerMicrosecond;
            return EncodeInt8(micros);
        }

        private static byte[] EncodeInterval(TimeSpan span)
        {
            byte[] b = new byte[16];
            long micros = span.Ticks / TimeSpan.TicksPerMicrosecond;
            BinaryPrimitives.WriteInt64BigEndian(b.AsSpan(0, 8), micros);
            return b;
        }

        private void BroadcastNotification(string payloadText)
        {
            byte[] chan = Encoding.UTF8.GetBytes(PostgresWakeNotifier.ChannelName);
            byte[] pay = Encoding.UTF8.GetBytes(payloadText);
            var frame = new List<byte>(32 + chan.Length + pay.Length)
            {
                (byte)'A',
            };
            AddInt32(frame, 4 + 4 + chan.Length + 1 + pay.Length + 1);
            AddInt32(frame, 1);
            frame.AddRange(chan);
            frame.Add(0);
            frame.AddRange(pay);
            frame.Add(0);
            byte[] raw = frame.ToArray();

            foreach (var entry in this.listeners)
            {
                _ = Task.Run(async () =>
                {
                    await entry.Value.WaitAsync();
                    try
                    {
                        await entry.Key.WriteAsync(raw);
                    }
                    catch
                    {
                    }
                    finally
                    {
                        entry.Value.Release();
                    }
                });
            }
        }

        private async Task AcceptLoopAsync(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                Socket client;
                try
                {
                    client = await this.listener.AcceptAsync(ct);
                }
                catch
                {
                    break;
                }

                _ = Task.Run(() => this.ServeClientAsync(client, ct), CancellationToken.None);
            }
        }

        private async Task ServeClientAsync(Socket socket, CancellationToken ct)
        {
            await using var stream = new NetworkStream(socket, ownsSocket: true);
            using var gate = new SemaphoreSlim(1, 1);
            try
            {
                byte[] hdr = new byte[8];
                await stream.ReadExactlyAsync(hdr, ct);
                int startupLen = BinaryPrimitives.ReadInt32BigEndian(hdr.AsSpan(0, 4));
                int code = BinaryPrimitives.ReadInt32BigEndian(hdr.AsSpan(4, 4));
                if (code == 80877103)
                {
                    await stream.WriteAsync(new byte[] { (byte)'N' }, ct);
                    await stream.ReadExactlyAsync(hdr, ct);
                    startupLen = BinaryPrimitives.ReadInt32BigEndian(hdr.AsSpan(0, 4));
                }

                if (startupLen > 8)
                {
                    await stream.ReadExactlyAsync(new byte[startupLen - 8], ct);
                }

                var init = new List<byte>(256) { (byte)'R' };
                AddInt32(init, 8);
                AddInt32(init, 0);
                WriteParamStatus(init, "server_version", "16.16");
                WriteParamStatus(init, "client_encoding", "UTF8");
                WriteParamStatus(init, "DateStyle", "ISO, MDY");
                WriteParamStatus(init, "integer_datetimes", "on");
                WriteParamStatus(init, "TimeZone", "UTC");
                init.Add((byte)'K');
                AddInt32(init, 12);
                AddInt32(init, 1);
                AddInt32(init, 2);
                WriteReady(init, (byte)'I');
                await stream.WriteAsync(init.ToArray(), ct);

                var statements = new Dictionary<string, (string Sql, int[] Oids)>(StringComparer.Ordinal);
                var portals = new Dictionary<string, (string Sql, byte[]?[] Params)>(StringComparer.Ordinal);
                byte txState = (byte)'I';
                bool faultedBatch = false;
                bool batchHasNotify = false;
                var outBuf = new List<byte>(4096);
                byte[] msgHdr = new byte[5];

                while (!ct.IsCancellationRequested)
                {
                    if (await ReadHeaderAsync(stream, msgHdr, ct) == 0)
                    {
                        break;
                    }

                    byte type = msgHdr[0];
                    int len = BinaryPrimitives.ReadInt32BigEndian(msgHdr.AsSpan(1, 4)) - 4;
                    byte[] payload = len > 0 ? new byte[len] : [];
                    if (len > 0)
                    {
                        await stream.ReadExactlyAsync(payload, ct);
                    }

                    if (type == (byte)'X')
                    {
                        break;
                    }

                    if (type == (byte)'Q')
                    {
                        string q = ReadCString(payload, 0, out _);
                        UpdateTx(q, ref txState);
                        outBuf.Clear();
                        if (q.Contains("LISTEN", StringComparison.OrdinalIgnoreCase) && this.RejectListenCommands)
                        {
                            WriteError(outBuf, "LISTEN disabled");
                        }
                        else
                        {
                            if (q.Contains("LISTEN", StringComparison.OrdinalIgnoreCase))
                            {
                                this.listeners[stream] = gate;
                                this.listenerRegisteredTcs.TrySetResult(true);
                            }

                            WriteCommandComplete(outBuf, q.Contains("LISTEN", StringComparison.OrdinalIgnoreCase) ? "LISTEN" : "OK");
                        }

                        WriteReady(outBuf, txState);
                        Interlocked.Increment(ref this.syncRoundTrips);
                        await SendFrameAsync(stream, gate, outBuf, ct);
                        outBuf.Clear();
                        continue;
                    }

                    if (faultedBatch && type != (byte)'S')
                    {
                        continue;
                    }

                    if (type == (byte)'P')
                    {
                        string name = ReadCString(payload, 0, out int idx);
                        string sql = ReadCString(payload, idx, out int oidIdx);
                        int pCount = oidIdx + 2 <= payload.Length ? BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(oidIdx, 2)) : 0;
                        int[] oids = pCount > 0 ? new int[pCount] : [];
                        for (int i = 0; i < pCount; i++)
                        {
                            int oid = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(oidIdx + 2 + (i * 4), 4));
                            oids[i] = oid == 0 ? OidText : oid;
                        }

                        statements[name] = (sql, oids);
                        WriteSimple(outBuf, (byte)'1');
                    }
                    else if (type == (byte)'B')
                    {
                        string portal = ReadCString(payload, 0, out int idx);
                        string stmt = ReadCString(payload, idx, out int fmtIdx);
                        int nFmt = BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(fmtIdx, 2));
                        int valIdx = fmtIdx + 2 + (nFmt * 2);
                        int nParams = BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(valIdx, 2));
                        var vals = nParams > 0 ? new byte[]?[nParams] : [];
                        int cur = valIdx + 2;
                        for (int p = 0; p < nParams; p++)
                        {
                            int pLen = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(cur, 4));
                            cur += 4;
                            if (pLen >= 0)
                            {
                                vals[p] = payload.AsSpan(cur, pLen).ToArray();
                                cur += pLen;
                            }
                        }

                        string sql = statements.TryGetValue(stmt, out var s) ? s.Sql : string.Empty;
                        portals[portal] = (sql, vals);
                        WriteSimple(outBuf, (byte)'2');
                    }
                    else if (type == (byte)'D')
                    {
                        byte target = payload[0];
                        string name = ReadCString(payload, 1, out _);
                        string sql;
                        if (target == (byte)'S')
                        {
                            var st = statements.TryGetValue(name, out var s) ? s : (string.Empty, Array.Empty<int>());
                            WriteParamDesc(outBuf, st.Item2);
                            sql = st.Item1;
                        }
                        else
                        {
                            sql = portals.TryGetValue(name, out var p) ? p.Sql : string.Empty;
                        }

                        var spec = this.HandleQuery(sql, [], ref txState, execute: false, stream, gate);
                        if (spec.Error is not null)
                        {
                            WriteError(outBuf, spec.Error);
                            faultedBatch = true;
                        }
                        else if (spec.Oids.Length == 0)
                        {
                            WriteSimple(outBuf, (byte)'n');
                        }
                        else
                        {
                            WriteRowDesc(outBuf, spec.Oids);
                        }
                    }
                    else if (type == (byte)'E')
                    {
                        string portalName = ReadCString(payload, 0, out _);
                        var p = portals.TryGetValue(portalName, out var found) ? found : (string.Empty, Array.Empty<byte[]?>());
                        if (p.Item1.Contains("pg_notify", StringComparison.OrdinalIgnoreCase))
                        {
                            batchHasNotify = true;
                        }

                        var spec = this.HandleQuery(p.Item1, p.Item2, ref txState, execute: true, stream, gate);
                        if (spec.Error is not null)
                        {
                            WriteError(outBuf, spec.Error);
                            faultedBatch = true;
                        }
                        else
                        {
                            foreach (var row in spec.Rows)
                            {
                                WriteDataRow(outBuf, row);
                            }

                            WriteCommandComplete(outBuf, spec.Tag);
                        }
                    }
                    else if (type == (byte)'C')
                    {
                        WriteSimple(outBuf, (byte)'3');
                    }
                    else if (type == (byte)'S')
                    {
                        bool delayNotify = batchHasNotify && this.NotifyResponseDelay > TimeSpan.Zero;
                        batchHasNotify = false;
                        faultedBatch = false;
                        WriteReady(outBuf, txState);
                        Interlocked.Increment(ref this.syncRoundTrips);
                        if (delayNotify)
                        {
                            Interlocked.Increment(ref this.activeNotifySyncs);
                            try
                            {
                                await Task.Delay(this.NotifyResponseDelay, ct);
                                await SendFrameAsync(stream, gate, outBuf, ct);
                            }
                            finally
                            {
                                Interlocked.Decrement(ref this.activeNotifySyncs);
                            }
                        }
                        else
                        {
                            await SendFrameAsync(stream, gate, outBuf, ct);
                        }

                        outBuf.Clear();
                    }
                }
            }
            finally
            {
                this.listeners.TryRemove(stream, out _);
            }
        }

        private static void UpdateTx(string sql, ref byte txState)
        {
            if (sql.StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase))
            {
                txState = (byte)'T';
            }
            else if (sql.StartsWith("COMMIT", StringComparison.OrdinalIgnoreCase) || sql.StartsWith("ROLLBACK", StringComparison.OrdinalIgnoreCase))
            {
                txState = (byte)'I';
            }
        }

        private QueryResult HandleQuery(string sql, byte[]?[] args, ref byte txState, bool execute, NetworkStream stream, SemaphoreSlim gate)
        {
            if (execute)
            {
                UpdateTx(sql, ref txState);
            }

            if (sql.StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase) ||
                sql.StartsWith("COMMIT", StringComparison.OrdinalIgnoreCase) ||
                sql.StartsWith("ROLLBACK", StringComparison.OrdinalIgnoreCase) ||
                sql.StartsWith("SAVEPOINT", StringComparison.OrdinalIgnoreCase) ||
                sql.StartsWith("RELEASE", StringComparison.OrdinalIgnoreCase))
            {
                return new([], [], "OK");
            }

            if (sql.Contains("LISTEN", StringComparison.OrdinalIgnoreCase))
            {
                if (this.RejectListenCommands)
                {
                    return new([], [], "ERROR", Error: "LISTEN disabled");
                }

                if (execute)
                {
                    this.listeners[stream] = gate;
                    this.listenerRegisteredTcs.TrySetResult(true);
                }

                return new([], [], "LISTEN");
            }

            if (sql.Contains("pg_notify", StringComparison.OrdinalIgnoreCase))
            {
                int[] oids = [OidVoid];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                Interlocked.Increment(ref this.pgNotifyExecutions);
                string targetPool = args.Length > 0 && args[0] is { } p ? Encoding.UTF8.GetString(p) : PoolName;
                this.BroadcastNotification(targetPool);
                return new(oids, [[Array.Empty<byte>()]], "SELECT 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.generation", StringComparison.Ordinal))
            {
                return new([], [], "INSERT 0 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.intent", StringComparison.Ordinal))
            {
                if (execute && args.Length >= 9 && args[1] is { Length: 16 } invBytes)
                {
                    string tenant = args[0] is { } tb ? Encoding.UTF8.GetString(tb) : TenantId;
                    Guid inv = new Guid(invBytes, bigEndian: true);
                    string scope = args[2] is { } sb ? Encoding.UTF8.GetString(sb) : "scope";
                    long gen = args[3] is { Length: 8 } gb ? BinaryPrimitives.ReadInt64BigEndian(gb) : 1L;
                    if (gen != 1L) return new([OidInt8], [[EncodeInt8(1L)]], "SELECT 1");
                    DateTimeOffset? dl = null;
                    if (args[8] is { Length: 8 } dlBytes)
                    {
                        long micros = BinaryPrimitives.ReadInt64BigEndian(dlBytes);
                        dl = new DateTimeOffset((micros * TimeSpan.TicksPerMicrosecond) + PgEpochTicks, TimeSpan.Zero);
                    }

                    this.intents[inv] = new IntentRecord(tenant, scope, gen, inv)
                    {
                        DeadlineUtc = dl,
                    };
                }

                return execute ? new([OidInt8], [[EncodeInt8(0L)]], "SELECT 1") : new([OidInt8], [], "SELECT 0");
            }

            if (sql.Contains("SELECT generation FROM bifrost_allocation.generation", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8];
                return execute ? new(oids, [[EncodeInt8(1L)]], "SELECT 1") : new(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT o.revision, o.outcome_kind, o.result_reference", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8, OidInt2, OidText, OidText, OidTimestampTz, OidInt8, OidUuid];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                Guid invId = args.Length > 2 && args[2] is { Length: 16 } b ? new Guid(b, bigEndian: true) : this.SampleInvocationId;
                this.intents.TryGetValue(invId, out var row);
                return new(
                    oids,
                    [[
                        row?.OutcomeRevision > 0 ? EncodeInt8(row.OutcomeRevision) : null,
                        row?.OutcomeRevision > 0 ? EncodeInt2((short)row.OutcomeKind) : null,
                        row?.ResultRef is not null ? Encoding.UTF8.GetBytes(row.ResultRef) : null,
                        null,
                        row?.RecordedAtUtc is { } t ? EncodeTimestamp(t) : null,
                        EncodeInt8(row?.Generation ?? 1L),
                        row?.WorkId is { } w ? EncodeUuid(w) : null,
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT workflow_capacity = $2", StringComparison.Ordinal))
            {
                int[] oids = [OidBool];
                return execute ? new(oids, [[EncodeBool(true)]], "SELECT 1") : new(oids, [], "SELECT 0");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.workflow_pending", StringComparison.Ordinal))
            {
                if (execute && args.Length >= 2 && args[1] is { Length: 16 } invBytes)
                {
                    Guid inv = new Guid(invBytes, bigEndian: true);
                    if (this.intents.TryGetValue(inv, out var row))
                    {
                        row.Pending = true;
                    }
                }

                return new([], [], "INSERT 0 1");
            }

            if (sql.Contains("SELECT e.invocation_id IS NOT NULL, e.matches, e.pruned", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidBool, OidBool, OidUuid, OidUuid, OidTimestampTz, OidBool, OidBool, OidBool, OidBool];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                return new(
                    oids,
                    [[
                        EncodeBool(true),
                        EncodeBool(true),
                        EncodeBool(false),
                        EncodeUuid(this.SampleInvocationId),
                        null,
                        null,
                        EncodeBool(true),
                        EncodeBool(false),
                        EncodeBool(false),
                        EncodeBool(false),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("FROM bifrost_allocation.intent", StringComparison.Ordinal) &&
                sql.Contains("request_fingerprint = $7", StringComparison.Ordinal))
            {
                int[] oids = [OidUuid, OidUuid, OidTimestampTz, OidBool, OidBool];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                Guid inv = args.Length > 1 && args[1] is { Length: 16 } b ? new Guid(b, bigEndian: true) : this.SampleInvocationId;
                if (this.intents.TryGetValue(inv, out var row))
                {
                    return new(
                        oids,
                        [[
                            EncodeUuid(row.InvocationId),
                            row.WorkId is { } w ? EncodeUuid(w) : null,
                            row.AdmittedAtUtc is { } a ? EncodeTimestamp(a) : null,
                            EncodeBool(true),
                            EncodeBool(false),
                        ]],
                        "SELECT 1");
                }

                return new(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT last_workflow_tenant, last_workflow_position", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidInt8];
                return execute ? new(oids, [[null, EncodeInt8(1L)]], "SELECT 1") : new(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT clock_timestamp() >= $9", StringComparison.Ordinal) ||
                sql.Contains("SELECT count(*) FILTER (WHERE counts_pool) < $3 AND count(*) FILTER", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidBool, OidBool, OidBool];
                bool isCapacity = sql.Contains("SELECT count(*) FILTER (WHERE counts_pool) < $3", StringComparison.Ordinal);
                return execute
                    ? new(oids, [[EncodeBool(isCapacity), EncodeBool(false), EncodeBool(false), EncodeBool(false)]], "SELECT 1")
                    : new(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT (SELECT count(*) FROM (", StringComparison.Ordinal) &&
                sql.Contains("LIMIT $9) AS open_rows) >= $9", StringComparison.Ordinal))
            {
                int[] oids = [OidBool];
                return execute ? new(oids, [[EncodeBool(false)]], "SELECT 1") : new(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT checks.too_long, checks.expired, checks.invalid_policy, checks.available, allocated.admitted_at", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidBool, OidBool, OidBool, OidTimestampTz];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                DateTimeOffset now = PostgresAllocator.ToPostgresTimestamp(DateTimeOffset.UtcNow);
                return new(oids, [[EncodeBool(false), EncodeBool(false), EncodeBool(false), EncodeBool(true), EncodeTimestamp(now)]], "SELECT 1");
            }

            if (sql.Contains("SELECT tenant, lane_key, scope, generation, invocation_id FROM fast", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidText, OidText, OidInt8, OidUuid];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                var next = this.intents.Values.FirstOrDefault(r => r.Pending && r.WorkId is null);
                if (next is null)
                {
                    return new(oids, [], "SELECT 0");
                }

                return new(
                    oids,
                    [[
                        Encoding.UTF8.GetBytes(next.Tenant),
                        Array.Empty<byte>(),
                        Encoding.UTF8.GetBytes(next.Scope),
                        EncodeInt8(next.Generation),
                        EncodeUuid(next.InvocationId),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT i.deadline, i.fairness_key", StringComparison.Ordinal))
            {
                bool full = sql.Contains("i.request_fingerprint", StringComparison.Ordinal);
                int[] oids = full
                    ? [OidTimestampTz, OidText, OidText, OidText, OidBytea, OidTimestampTz, OidBool]
                    : [OidTimestampTz, OidText];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                Guid inv = args.Length > 3 && args[3] is { Length: 16 } b ? new Guid(b, bigEndian: true) : Guid.Empty;
                DateTimeOffset dl = this.intents.TryGetValue(inv, out var row) && row.DeadlineUtc is { } storedDl
                    ? storedDl
                    : PostgresAllocator.ToPostgresTimestamp(DateTimeOffset.UtcNow.AddMinutes(10));
                return full
                    ? new(oids, [[EncodeTimestamp(dl), null, Encoding.UTF8.GetBytes(PoolName), "op"u8.ToArray(), new byte[32], null, EncodeBool(true)]], "SELECT 1")
                    : new(oids, [[EncodeTimestamp(dl), null]], "SELECT 1");
            }

            if (sql.Contains("UPDATE bifrost_allocation.intent AS i", StringComparison.Ordinal) &&
                sql.Contains("SET work_id = $3", StringComparison.Ordinal))
            {
                int[] oids = [OidTimestampTz, OidBool];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                Guid inv = args.Length > 1 && args[1] is { Length: 16 } ib ? new Guid(ib, bigEndian: true) : Guid.Empty;
                Guid work = args.Length > 2 && args[2] is { Length: 16 } wb ? new Guid(wb, bigEndian: true) : Guid.NewGuid();
                DateTimeOffset now = PostgresAllocator.ToPostgresTimestamp(DateTimeOffset.UtcNow);
                if (this.intents.TryGetValue(inv, out var row))
                {
                    row.WorkId = work;
                    row.AdmittedAtUtc = now;
                    row.Pending = false;
                }

                return new(oids, [[EncodeTimestamp(now), EncodeBool(false)]], "SELECT 1");
            }

            if (sql.Contains("UPDATE bifrost_allocation.intent i", StringComparison.Ordinal) &&
                sql.Contains("SET external_recheck_at = NULL, outcome_kind = $3", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8, OidInt2, OidText, OidText, OidTimestampTz];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                Guid work = args.Length > 1 && args[1] is { Length: 16 } wb ? new Guid(wb, bigEndian: true) : Guid.Empty;
                short kind = args.Length > 2 && args[2] is { Length: 2 } kb ? BinaryPrimitives.ReadInt16BigEndian(kb) : (short)1;
                string? resRef = args.Length > 3 && args[3] is { Length: > 0 } rb ? Encoding.UTF8.GetString(rb) : null;
                DateTimeOffset now = PostgresAllocator.ToPostgresTimestamp(DateTimeOffset.UtcNow);
                var match = this.intents.Values.FirstOrDefault(r => r.WorkId == work);
                long rev = 1;
                if (match is not null)
                {
                    match.OutcomeRevision++;
                    rev = match.OutcomeRevision;
                    match.OutcomeKind = kind;
                    match.ResultRef = resRef;
                    match.RecordedAtUtc = now;
                }

                return new(oids, [[EncodeInt8(rev), EncodeInt2(kind), resRef is not null ? Encoding.UTF8.GetBytes(resRef) : null, null, EncodeTimestamp(now)]], "SELECT 1");
            }

            if (sql.Contains("SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool=$1)", StringComparison.Ordinal))
            {
                int[] oids = [OidBool];
                bool any = this.intents.Values.Any(r => r.Pending && r.WorkId is null);
                return execute ? new(oids, [[EncodeBool(any)]], "SELECT 1") : new(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1 AND tenant = $2", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8];
                return execute ? new(oids, [[EncodeInt8(7L)]], "SELECT 1") : new(oids, [], "SELECT 0");
            }

            if (sql.Contains("SELECT count(*) FILTER (WHERE outcome_kind IS NULL", StringComparison.Ordinal))
            {
                int[] oids = [OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8, OidInt8];
                return execute
                    ? new(
                        oids,
                        [[
                            EncodeInt8(1L),
                            EncodeInt8(2L),
                            EncodeInt8(0L),
                            EncodeInt8(19L),
                            EncodeInt8(0L),
                            EncodeInt8(0L),
                            EncodeInt8(0L),
                            EncodeInt8(0L),
                            EncodeInt8(0L),
                            EncodeInt8(0L),
                            EncodeInt8(0L),
                        ]],
                        "SELECT 1")
                    : new(oids, [], "SELECT 0");
            }

            if (sql.Contains("grant_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidUuid, OidTimestampTz, OidUuid, OidText, OidTimestampTz];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                while (true)
                {
                    int cur = Volatile.Read(ref this.remainingGrants);
                    if (cur <= 0)
                    {
                        this.idleGrantTcs.TrySetResult(true);
                        return new(oids, [], "SELECT 0");
                    }

                    if (Interlocked.CompareExchange(ref this.remainingGrants, cur - 1, cur) == cur)
                    {
                        DateTimeOffset now = PostgresAllocator.ToPostgresTimestamp(DateTimeOffset.UtcNow);
                        return new(
                            oids,
                            [[
                                Encoding.UTF8.GetBytes(TenantId),
                                EncodeUuid(Guid.NewGuid()),
                                EncodeUuid(Guid.NewGuid()),
                                EncodeTimestamp(now),
                                EncodeUuid(Guid.NewGuid()),
                                """{"ok":true}"""u8.ToArray(),
                                EncodeTimestamp(now.AddMinutes(5)),
                            ]],
                            "SELECT 1");
                    }
                }
            }

            if (sql.Contains("complete_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidInt8, OidTimestampTz];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                DateTimeOffset now = PostgresAllocator.ToPostgresTimestamp(DateTimeOffset.UtcNow);
                return new(oids, [[Encoding.UTF8.GetBytes(TenantId), EncodeUuid(Guid.NewGuid()), EncodeInt8(1L), EncodeTimestamp(now)]], "SELECT 1");
            }

            if (sql.Contains("handoff_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidText, OidUuid, OidUuid, OidInt8, OidTimestampTz, OidUuid, OidText, OidTimestampTz];
                if (!execute)
                {
                    return new(oids, [], "SELECT 0");
                }

                DateTimeOffset now = PostgresAllocator.ToPostgresTimestamp(DateTimeOffset.UtcNow);
                return new(
                    oids,
                    [[
                        EncodeBool(false),
                        Encoding.UTF8.GetBytes(TenantId),
                        EncodeUuid(Guid.NewGuid()),
                        null,
                        EncodeInt8(1L),
                        EncodeTimestamp(now),
                        null,
                        null,
                        null,
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("INSERT INTO fusion_msg.wolverine_outgoing_envelopes", StringComparison.Ordinal) ||
                sql.Contains("wolverine_", StringComparison.Ordinal) ||
                sql.Contains("fusion_queue", StringComparison.Ordinal))
            {
                return new([], [], "INSERT 0 1");
            }

            return new([], [], "OK");
        }

        private sealed record QueryResult(int[] Oids, byte[]?[][] Rows, string Tag, string? Error = null);

        private sealed class IntentRecord(string tenant, string scope, long generation, Guid invocationId)
        {
            public string Tenant { get; } = tenant;

            public string Scope { get; } = scope;

            public long Generation { get; } = generation;

            public Guid InvocationId { get; } = invocationId;

            public bool Pending { get; set; }

            public DateTimeOffset? DeadlineUtc { get; set; }

            public Guid? WorkId { get; set; }

            public DateTimeOffset? AdmittedAtUtc { get; set; }

            public Guid? LeaseId { get; set; }

            public long OutcomeRevision { get; set; }

            public short OutcomeKind { get; set; }

            public string? ResultRef { get; set; }

            public DateTimeOffset? RecordedAtUtc { get; set; }
        }
    }
}
