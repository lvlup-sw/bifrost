using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Globalization;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using NpgsqlTypes;

namespace Bifrost.Durable.Tests;

public sealed class PostgresAllocatorOptimizationTests
{
    private const string Schema = "test.result.v1";
    private const string DigestHex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    private const string HarnessTag = "t05-opt-harness";
    private const string HarnessSqlPrefix = "/* " + HarnessTag + " */ ";

    /// <summary>Both implementations must agree even for deliberately null inputs, in sequence and in parallel.</summary>
    [Test]
    public async Task DeliveryIdMatchesReferenceAnonymousObjectHashByteForByteAcrossEdgeCases()
    {
        string[] tenants =
        [
            "tenant-alpha",
            "t",
            "tenant-αβγ-日本語-🚀",
            "tenant\"with\\quotes\nand\ttabs\r\0end",
            "tenant+html<tag>&'single'",
            new string('z', 5000),
            null!,
        ];
        string[] kinds = ["job", "schedule", "kind-\u001f-control", null!];
        JobKeyV1[] jobs =
        [
            new JobKeyV1("svc-1", "job-1", 1),
            new JobKeyV1("svc-unicode-ω-🧪", "job-\"quoted\"+1", 9_007_199_254_740_991L),
            new JobKeyV1("svc", "job", long.MaxValue),
            new JobKeyV1("svc", "job", long.MinValue),
            new JobKeyV1("svc", "job", 0),
            new JobKeyV1(null!, null!, 42),
        ];
        string[] deliveryKeys =
        [
            "delivery-001",
            "deliv/with\\slash\"quote<>&'+\n",
            "emoji-🔥-key",
            new string('k', 6000),
            null!,
        ];

        var cases = new List<(string Tenant, string Kind, JobKeyV1 Job, string Key)>();
        foreach (var t in tenants)
        {
            foreach (var k in kinds)
            {
                ProcessJobs(jobs, deliveryKeys, cases, t, k);
            }
        }

        foreach (var c in cases)
        {
            Guid expected = ReferenceDeliveryId(c.Tenant, c.Kind, c.Job, c.Key);
            Guid actual = DurableStandaloneJobStore.DeliveryId(c.Tenant, c.Kind, c.Job, c.Key);
            await Assert.That(actual).IsEqualTo(expected);
        }

        await Parallel.ForEachAsync(
            Enumerable.Range(0, 64),
            async (workerIdx, _) =>
            {
                for (int i = 0; i < cases.Count; i++)
                {
                    var c = cases[(i + workerIdx) % cases.Count];
                    Guid expected = ReferenceDeliveryId(c.Tenant, c.Kind, c.Job, c.Key);
                    Guid actual = DurableStandaloneJobStore.DeliveryId(c.Tenant, c.Kind, c.Job, c.Key);
                    await Assert.That(actual).IsEqualTo(expected);
                }
            });

        static void ProcessJobs(
            JobKeyV1[] jobs,
            string[] deliveryKeys,
            List<(string Tenant, string Kind, JobKeyV1 Job, string Key)> cases,
            string t,
            string k)
        {
            foreach (var j in jobs)
            {
                foreach (var d in deliveryKeys)
                {
                    cases.Add((t, k, j, d));
                }
            }
        }
    }

    [Test]
    public async Task TrySerializeValidatedJobStartInputMatchesWireJsonAcrossValidInvalidAndBoundaryEnvelopes()
    {
        var validKey = new JobKeyV1("Svc_01.a:b-c", "Job_99:run-1.v", 1);
        string[] validPayloads =
        [
            "0",
            "9223372036854775807",
            "true",
            "false",
            "null",
            "\"plain-string-🚀\"",
            """{"a":1,"b":[1,2,3],"nested":{"ok":true,"msg":"hello + <world>"}}""",
            "{\"big\":\"" + new string('a', 8192) + "\"}",
        ];

        long[] validVersions = [1L, 9L, 10L, 99L, 100L, 999999L, 9_007_199_254_740_991L];
        foreach (long version in validVersions)
        {
            var key = validKey with { Version = version };
            foreach (string raw in validPayloads)
            {
                using var doc = JsonDocument.Parse(raw);
                var start = new JobStartV1(1, key, "deliv_1:a.b-c", "schema.input:v1", doc.RootElement);
                byte[] expectedWire = WireJson.Serialize(start);
                byte[] expectedInput = JsonSerializer.SerializeToUtf8Bytes(start.Input);

                bool ok = DurableStandaloneJobStore.TrySerializeValidatedJobStartInput(start, out byte[] actualInput, out int actualWireLen);
                await Assert.That(ok).IsTrue();
                await Assert.That(actualWireLen).IsEqualTo(expectedWire.Length);
                await Assert.That(actualInput.AsSpan().SequenceEqual(expectedInput)).IsTrue();
            }
        }

        var boundaryKey = new JobKeyV1("svc", "job", 1);
        using (var probeDoc = JsonDocument.Parse("\"\""))
        {
            var probeStart = new JobStartV1(1, boundaryKey, "dk", "sc", probeDoc.RootElement);
            int emptyStringWireLen = WireJson.Serialize(probeStart).Length;
            int exactChars = 1_048_576 - emptyStringWireLen;

            using var exactDoc = JsonDocument.Parse("\"" + new string('x', exactChars) + "\"");
            var exactStart = new JobStartV1(1, boundaryKey, "dk", "sc", exactDoc.RootElement);
            await Assert.That(WireJson.Serialize(exactStart).Length).IsEqualTo(1_048_576);
            bool exactOk = DurableStandaloneJobStore.TrySerializeValidatedJobStartInput(exactStart, out _, out int exactLen);
            await Assert.That(exactOk).IsTrue();
            await Assert.That(exactLen).IsEqualTo(1_048_576);

            using var oneOverDoc = JsonDocument.Parse("\"" + new string('x', exactChars + 1) + "\"");
            var oneOverStart = new JobStartV1(1, boundaryKey, "dk", "sc", oneOverDoc.RootElement);
            await Assert.That(WireJson.Serialize(oneOverStart).Length).IsEqualTo(1_048_577);
            bool oneOverOk = DurableStandaloneJobStore.TrySerializeValidatedJobStartInput(oneOverStart, out _, out _);
            await Assert.That(oneOverOk).IsFalse();
        }

        await Assert.That(DurableStandaloneJobStore.TrySerializeValidatedJobStartInput(null, out _, out _)).IsFalse();

        using var validObjDoc = JsonDocument.Parse("""{"k":1}""");
        JsonElement validElem = validObjDoc.RootElement;
        string maxIdent = new string('a', 128);
        var maxIdentStart = new JobStartV1(1, new JobKeyV1(maxIdent, maxIdent, 1), maxIdent, maxIdent, validElem);
        await Assert.That(DurableStandaloneJobStore.TrySerializeValidatedJobStartInput(maxIdentStart, out _, out int maxIdentLen)).IsTrue();
        await Assert.That(maxIdentLen).IsEqualTo(WireJson.Serialize(maxIdentStart).Length);

        string tooLongIdent = new string('a', 129);
        JobStartV1[] invalidStarts =
        [
            new JobStartV1(0, validKey, "dk", "sc", validElem),
            new JobStartV1(2, validKey, "dk", "sc", validElem),
            new JobStartV1(1, null!, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Service = string.Empty }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Service = "-bad" }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Service = ".bad" }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Service = "bad/slash" }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Service = "bad\nline" }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Service = "bad-α" }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Service = tooLongIdent }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Job = null! }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Job = "_bad" }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Version = 0 }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Version = -5 }, "dk", "sc", validElem),
            new JobStartV1(1, validKey with { Version = 9_007_199_254_740_992L }, "dk", "sc", validElem),
            new JobStartV1(1, validKey, null!, "sc", validElem),
            new JobStartV1(1, validKey, ":bad", "sc", validElem),
            new JobStartV1(1, validKey, "dk", null!, validElem),
            new JobStartV1(1, validKey, "dk", "bad space", validElem),
            new JobStartV1(1, validKey, "dk", "sc", default),
        ];

        foreach (var bad in invalidStarts)
        {
            await Assert.That(DurableStandaloneJobStore.TrySerializeValidatedJobStartInput(bad, out _, out _)).IsFalse();
        }

        using var dupInputDoc = JsonDocument.Parse("""{"dup":1,"dup":2}""");
        var dupStart = new JobStartV1(1, validKey, "dk", "sc", dupInputDoc.RootElement);
        Assert.Throws<JsonException>(() => WireJson.Serialize(dupStart));
        await Assert.That(DurableStandaloneJobStore.TrySerializeValidatedJobStartInput(dupStart, out _, out _)).IsFalse();

        using var escapedDupDoc = JsonDocument.Parse("""{"a":1,"\u0061":2}""");
        var escapedDupStart = new JobStartV1(1, validKey, "dk", "sc", escapedDupDoc.RootElement);
        Assert.Throws<JsonException>(() => WireJson.Serialize(escapedDupStart));
        await Assert.That(DurableStandaloneJobStore.TrySerializeValidatedJobStartInput(escapedDupStart, out _, out _)).IsFalse();
    }

    [Test]
    public async Task PreparedBatchSessionAndBatchMethodsSerializeExactArraySegmentsAcrossShrinkingAndGrowingBatches()
    {
        var invocationId = Guid.NewGuid();
        var deadline = new DateTimeOffset(2027, 5, 1, 0, 0, 0, TimeSpan.Zero);
        var sample = new AllocationRequest("tenant-batch", "scope-batch", 1, invocationId, "pool-batch", "op-1", "{\"ok\":1}", deadline);
        byte[] fp = SHA256.HashData(Encoding.UTF8.GetBytes(sample.Payload));

        using var server = new MiniPgResponder(sample, fp);
        await using var dataSource = server.CreateDataSource();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        var allocator = new PostgresAllocator();
        var limits = new AllocationLimits
        {
            Pool = 64,
            PerTenant = 32,
            FairnessKey = new DurableFairnessLimits { Pending = 256, Concurrency = 8 },
            RelaxedPriority = new DurableRelaxedPriority(4, 16),
        };

        await using var session = await PostgresWorkDispatcher.PreparedBatchSession.CreateAsync(
            connection,
            "pool-batch",
            limits,
            limits.RelaxedPriority.Bind(),
            TimeSpan.FromMinutes(5),
            initialCompletionCapacity: 16,
            asynchronousGrantCommit: false,
            CancellationToken.None);

        int[] batchSizes = [40, 7, 1, 25, 3];
        var grantDest = new List<AllocatedWorkGrant>();
        foreach (int size in batchSizes)
        {
            var batch = new List<AllocationCompletionItem>(size);
            for (int i = 0; i < size; i++)
            {
                var outcome = (i & 1) == 0
                    ? new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: $"ref-{size}-{i}")
                    : new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: $"err-{size}-{i}");
                batch.Add(new AllocationCompletionItem(
                    $"tenant-{size}-{i}",
                    new Guid(i + 1, (short)size, 0, 1, 2, 3, 4, 5, 6, 7, 8),
                    new Guid(i + 501, (short)size, 0, 1, 2, 3, 4, 5, 6, 7, 8),
                    outcome));
            }

            int completed = await session.ExecuteCompleteAsync(batch, CancellationToken.None);
            await Assert.That(completed).IsEqualTo(size);
            await Assert.That(server.LastArrayElementCounts).IsEquivalentTo([size, size, size, size, size, size]);
            await Assert.That(server.LastFirstTenantElement).IsEqualTo($"tenant-{size}-0");
            await Assert.That(server.LastFinalTenantElement).IsEqualTo($"tenant-{size}-{size - 1}");

            grantDest.Clear();
            server.BatchGrantsToReturn = 5;
            int handoffCompleted = await session.ExecuteHandoffAsync(batch, maxGrants: 5, replaceAcceptedOnly: true, grantDest, CancellationToken.None);
            await Assert.That(handoffCompleted).IsEqualTo(size);
            await Assert.That(grantDest.Count).IsEqualTo(5);
            await Assert.That(server.LastArrayElementCounts).IsEquivalentTo([size, size, size, size, size, size]);
            await Assert.That(server.LastHandoffMaxGrants).IsEqualTo(5);
            await Assert.That(server.LastHandoffReplaceOnly).IsTrue();

            var oneShotCompleted = await allocator.CompleteBatchAsync(connection, batch, CancellationToken.None);
            await Assert.That(oneShotCompleted.Count).IsEqualTo(size);
            await Assert.That(server.LastArrayElementCounts).IsEquivalentTo([size, size, size, size, size, size]);

            server.BatchGrantsToReturn = 3;
            var oneShotHandoff = await allocator.HandoffBatchAsync(
                connection, batch, "pool-batch", 3, limits, TimeSpan.FromMinutes(2), replaceAcceptedOnly: false, CancellationToken.None);
            await Assert.That(oneShotHandoff.Completed.Count).IsEqualTo(size);
            await Assert.That(oneShotHandoff.Granted.Count).IsEqualTo(3);
            await Assert.That(server.LastArrayElementCounts).IsEquivalentTo([size, size, size, size, size, size]);
        }
    }

    [Test]
    public async Task ToPostgresTimestampAndPendingIntentFactsMatchNpgsqlPgTimestampAcrossSubMicrosecondTicks()
    {
        Type pgTimestampType = typeof(NpgsqlConnection).Assembly.GetType("Npgsql.Internal.Converters.PgTimestamp", throwOnError: true) ?? throw new InvalidOperationException("Expected non-null value.");
        MethodInfo encode = pgTimestampType.GetMethod("Encode", BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic) ?? throw new InvalidOperationException("Expected non-null value.");
        MethodInfo decode = pgTimestampType.GetMethod("DecodeDateTime", BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic)
            ?? pgTimestampType.GetMethods(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic).First(m => m.Name.Contains("Decode"));

        DateTimeOffset[] bases =
        [
            new DateTimeOffset(1999, 12, 31, 23, 59, 59, TimeSpan.Zero),
            new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 12, 6, 11, 30, 45, TimeSpan.Zero),
            new DateTimeOffset(2027, 6, 15, 8, 15, 0, TimeSpan.FromHours(2)),
            new DateTimeOffset(2027, 6, 15, 8, 15, 0, TimeSpan.FromMinutes(-330)),
        ];

        var samples = new List<DateTimeOffset> { DateTimeOffset.MinValue, DateTimeOffset.MaxValue };
        foreach (var b in bases)
        {
            for (int deltaTicks = -15; deltaTicks <= 15; deltaTicks++)
            {
                samples.Add(b.AddTicks(deltaTicks));
            }
        }

        foreach (var sample in samples)
        {
            long pgMicros = (long)(encode.Invoke(null, [sample.UtcDateTime, true]) ?? throw new InvalidOperationException("Expected non-null value."));
            DateTime decodedUtc = (DateTime)(decode.Invoke(null, [pgMicros, DateTimeKind.Utc, true]) ?? throw new InvalidOperationException("Expected non-null value."));
            var expected = new DateTimeOffset(decodedUtc, TimeSpan.Zero);
            var actual = PostgresAllocator.ToPostgresTimestamp(sample);
            await Assert.That(actual.UtcTicks).IsEqualTo(expected.UtcTicks);
        }

        string largePayload = "{\"blob\":\"" + new string('x', 2048) + "\"}";
        byte[] fp = SHA256.HashData(Encoding.UTF8.GetBytes(largePayload));
        var baseDeadline = new DateTimeOffset(2027, 6, 1, 12, 0, 0, TimeSpan.Zero);
        var baseFirstGrant = baseDeadline.AddMinutes(-5);
        long dbDeadlineMicros = (long)(encode.Invoke(null, [baseDeadline.UtcDateTime, true]) ?? throw new InvalidOperationException("Expected non-null value."));
        long dbFirstGrantMicros = (long)(encode.Invoke(null, [baseFirstGrant.UtcDateTime, true]) ?? throw new InvalidOperationException("Expected non-null value."));
        var dbDeadline = new DateTimeOffset((DateTime)(decode.Invoke(null, [dbDeadlineMicros, DateTimeKind.Utc, true]) ?? throw new InvalidOperationException("Expected non-null value.")), TimeSpan.Zero);
        var dbFirstGrant = new DateTimeOffset((DateTime)(decode.Invoke(null, [dbFirstGrantMicros, DateTimeKind.Utc, true]) ?? throw new InvalidOperationException("Expected non-null value.")), TimeSpan.Zero);

        var invocationId = Guid.NewGuid();
        var facts = new PendingIntentFacts(
            "tenant-a",
            invocationId,
            "scope-a",
            3,
            "pool-a",
            "op-a",
            fp,
            dbDeadline,
            "lane-α",
            dbFirstGrant,
            PendingEligible: true);

        for (int extraTicks = 0; extraTicks < 10; extraTicks++)
        {
            var request = new AllocationRequest(
                "tenant-a",
                "scope-a",
                3,
                invocationId,
                "pool-a",
                "op-a",
                largePayload,
                baseDeadline.AddTicks(extraTicks))
            {
                FairnessKey = "lane-α",
                FirstGrantAfter = baseFirstGrant.AddTicks(9 - extraTicks),
            };

            await Assert.That(facts.Matches(request)).IsTrue();
        }

        var baselineRequest = new AllocationRequest(
            "tenant-a",
            "scope-a",
            3,
            invocationId,
            "pool-a",
            "op-a",
            largePayload,
            baseDeadline.AddTicks(7))
        {
            FairnessKey = "lane-α",
            FirstGrantAfter = baseFirstGrant.AddTicks(3),
        };

        await Assert.That(facts.Matches(baselineRequest with { Deadline = baseDeadline.AddTicks(10) })).IsFalse();
        await Assert.That(facts.Matches(baselineRequest with { FirstGrantAfter = baseFirstGrant.AddTicks(10) })).IsFalse();
        await Assert.That(facts.Matches(baselineRequest with { Payload = "{\"blob\":\"mutated\"}" })).IsFalse();
        await Assert.That(facts.Matches(baselineRequest with { FairnessKey = "lane-β" })).IsFalse();
        await Assert.That(facts.Matches(baselineRequest with { FairnessKey = null })).IsFalse();
        await Assert.That(facts.Matches(baselineRequest with { OperationKey = "op-other" })).IsFalse();
        await Assert.That(facts.Matches(baselineRequest with { FirstGrantAfter = null })).IsFalse();
        await Assert.That((facts with { PendingEligible = false }).Matches(baselineRequest)).IsFalse();
    }

    [Test]
    public async Task GrantAuthorizedWorkflowAndInspectDeferredWorkflowPreserveStatusOrderingAndSharedPoolCaps()
    {
        var invocationId = Guid.NewGuid();
        var deadline = new DateTimeOffset(2027, 5, 1, 0, 0, 0, TimeSpan.Zero).AddTicks(7);
        var request = new AllocationRequest("tenant-1", "scope-1", 2, invocationId, "shared-pool", "op-1", "{\"k\":1}", deadline);
        byte[] fp = SHA256.HashData(Encoding.UTF8.GetBytes(request.Payload));

        using var server = new MiniPgResponder(request, fp)
        {
            ActiveOpenRows = 2,
            GenerationValue = 2L,
        };
        await using var dataSource = server.CreateDataSource();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        var allocator = new PostgresAllocator();

        var batchLimits = new AllocationLimits { Pool = 2, PerTenant = 2 };
        var interactiveLimits = new AllocationLimits { Pool = 4, PerTenant = 4 };

        await using (var tx = await connection.BeginTransactionAsync())
        {
            bool authorizeCalled = false;
            var (winner, result) = await allocator.GrantAuthorizedWorkflowAsync(
                tx,
                "shared-pool",
                batchLimits,
                (_, facts, _) =>
                {
                    authorizeCalled = true;
                    return ValueTask.FromResult<WorkflowGrantAuthorization?>(
                        facts.Matches(request) ? new WorkflowGrantAuthorization(interactiveLimits, DateTimeOffset.MaxValue) : null);
                },
                CancellationToken.None,
                poolCeiling: 4);

            await Assert.That(authorizeCalled).IsTrue();
            await Assert.That(winner).IsNotNull();
            await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Accepted);
            await Assert.That(server.LastFusedPoolLimit).IsEqualTo(4);
            await Assert.That(server.LastFusedTenantLimit).IsEqualTo(4);
        }

        server.ForceInvalidPolicy = true;
        await using (var tx = await connection.BeginTransactionAsync())
        {
            var (winner, result) = await allocator.GrantNextWorkflowAsync(
                tx,
                "shared-pool",
                interactiveLimits,
                static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.UnixEpoch),
                CancellationToken.None);

            await Assert.That(winner).IsNotNull();
            await Assert.That(result.Status).IsEqualTo(AdmissionStatus.InvalidPolicy);
            await Assert.That(server.FusedGrantCallCount).IsEqualTo(2);
        }

        var mismatchedLimits = new AllocationLimits
        {
            Pool = 2,
            PerTenant = 2,
            FairnessKey = new DurableFairnessLimits { Pending = 4, Concurrency = 1 },
            RelaxedPriority = new DurableRelaxedPriority(0),
        };

        await using (var tx = await connection.BeginTransactionAsync())
        {
            await Assert.ThrowsAsync<ArgumentNullException>(async () =>
                await allocator.AdmitWorkflowAsync(tx, null!, mismatchedLimits, CancellationToken.None, allowNewAllocation: false));
        }

        server.InspectMode = MiniPgResponder.DeferredInspectMode.Conflict;
        await using (var tx = await connection.BeginTransactionAsync())
        {
            var res = await allocator.AdmitWorkflowAsync(tx, request, mismatchedLimits, CancellationToken.None, allowNewAllocation: false);
            await Assert.That(res.Status).IsEqualTo(AdmissionStatus.Conflict);
        }

        server.InspectMode = MiniPgResponder.DeferredInspectMode.Pruned;
        await using (var tx = await connection.BeginTransactionAsync())
        {
            var res = await allocator.AdmitWorkflowAsync(tx, request, mismatchedLimits, CancellationToken.None, allowNewAllocation: false);
            await Assert.That(res.Status).IsEqualTo(AdmissionStatus.Pruned);
        }

        server.InspectMode = MiniPgResponder.DeferredInspectMode.Duplicate;
        await using (var tx = await connection.BeginTransactionAsync())
        {
            var res = await allocator.AdmitWorkflowAsync(tx, request, mismatchedLimits, CancellationToken.None, allowNewAllocation: false);
            await Assert.That(res.Status).IsEqualTo(AdmissionStatus.Duplicate);
            await Assert.That(res.Receipt).IsNotNull();
        }

        server.InspectMode = MiniPgResponder.DeferredInspectMode.Superseded;
        server.GenerationValue = 5L;
        await using (var tx = await connection.BeginTransactionAsync())
        {
            var res = await allocator.AdmitWorkflowAsync(tx, request, mismatchedLimits, CancellationToken.None, allowNewAllocation: false);
            await Assert.That(res.Status).IsEqualTo(AdmissionStatus.Superseded);
        }

        server.InspectMode = MiniPgResponder.DeferredInspectMode.Missing;
        server.GenerationValue = 2L;
        await using (var tx = await connection.BeginTransactionAsync())
        {
            var res = await allocator.AdmitWorkflowAsync(tx, request, mismatchedLimits, CancellationToken.None, allowNewAllocation: false);
            await Assert.That(res.Status).IsEqualTo(AdmissionStatus.UnknownInvocation);
        }

        server.InspectMode = MiniPgResponder.DeferredInspectMode.PendingEligible;
        await using (var tx = await connection.BeginTransactionAsync())
        {
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
                await allocator.AdmitWorkflowAsync(tx, request, mismatchedLimits, CancellationToken.None, allowNewAllocation: false));
        }
    }

    [Test]
    public async Task DigestAndResultValidationEnforceStrictRfc8259AcrossObjectsArraysPrimitivesAndDepth()
    {
        string small = """{"alpha":1,"nested":{"x":true,"y":false},"beta":{"x":true,"y":false},"unicode":"αβγ🚀"}""";
        var manyPropsBuilder = new StringBuilder(8192);
        manyPropsBuilder.Append('{');
        for (int i = 0; i < 300; i++)
        {
            if (i > 0)
            {
                manyPropsBuilder.Append(',');
            }

            manyPropsBuilder.Append(CultureInfo.InvariantCulture, $"\"prop_{i}\":{i}");
        }

        manyPropsBuilder.Append('}');
        string largeManyProps = manyPropsBuilder.ToString();

        await Assert.That(DurableOutcomeWriter.Digest(small))
            .IsEqualTo(Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(small))));
        await Assert.That(DurableOutcomeWriter.Digest(largeManyProps))
            .IsEqualTo(Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(largeManyProps))));

        var writer = CreateOutcomeWriter(new AcceptAnyJsonReader());
        var intent = CreateIntent();

        foreach (string valid in new[] { small, largeManyProps, "[1,2,3]", "\"str-value\"", "42", "true" })
        {
            using var doc = JsonDocument.Parse(valid);
            string expectedDigest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(valid)));
            string? returned = InvokeValidateResult(
                writer,
                intent,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: expectedDigest),
                new DurableTypedResult(Schema, doc.RootElement));
            await Assert.That(returned).IsEqualTo(valid);
        }

        string[] invalidDuplicates =
        [
            """{"dup":1,"dup":2}""",
            """{"outer":{"inner":1,"inner":2}}""",
            """{"outer":{"a":1,"b":2},"outer":3}""",
            """{"a":1,"\u0061":2}""",
        ];

        foreach (string dup in invalidDuplicates)
        {
            using var dupDoc = JsonDocument.Parse(dup);
            Assert.Throws<JsonException>(() => InvokeValidateResult(
                writer,
                intent,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded),
                new DurableTypedResult(Schema, dupDoc.RootElement)));
        }

        Assert.Throws<JsonException>(() => DurableOutcomeWriter.EnsureUniqueJsonProperties("{\"a\":1} {\"b\":2}"u8));

        using var trailingCommaArray = JsonDocument.Parse("[1, 2, ]", new JsonDocumentOptions { AllowTrailingCommas = true });
        Assert.Throws<JsonException>(() => InvokeValidateResult(
            writer,
            intent,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, trailingCommaArray.RootElement)));

        using var commentedArray = JsonDocument.Parse("[1 /*comment*/, 2]", new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip });
        Assert.Throws<JsonException>(() => InvokeValidateResult(
            writer,
            intent,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, commentedArray.RootElement)));

        string deepArray = new string('[', 65) + "1" + new string(']', 65);
        using var deepArrayDoc = JsonDocument.Parse(deepArray, new JsonDocumentOptions { MaxDepth = 128 });
        Assert.Throws<JsonException>(() => InvokeValidateResult(
            writer,
            intent,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, deepArrayDoc.RootElement)));
    }

    [Test]
    public async Task PreparedShardSessionAndStripeShardedSqlInvariantsPreserveRankAssignedShardAndSentinels()
    {
        var deadline = new DateTimeOffset(2027, 5, 1, 0, 0, 0, TimeSpan.Zero);
        var sample = new AllocationRequest("tenant-1", "scope-1", 1, Guid.NewGuid(), "pool-sharded", "op-1", "{}", deadline)
        {
            FairnessKey = "lane-1",
        };
        byte[] fp = SHA256.HashData(Encoding.UTF8.GetBytes(sample.Payload));
        using var server = new MiniPgResponder(sample, fp);
        await using var dataSource = server.CreateDataSource();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;

        var relaxedLimits = new AllocationLimits
        {
            Pool = 32,
            PerTenant = 16,
            FairnessKey = new DurableFairnessLimits { Pending = 256, Concurrency = 8 },
            RelaxedPriority = new DurableRelaxedPriority(4, 16),
            ReceiptRetention = TimeSpan.FromMinutes(10),
            MaximumAdmissionWindow = TimeSpan.FromMinutes(30),
        };

        await using var shardSession = await PostgresWorkDispatcher.PreparedShardSession.CreateAsync(
            connection,
            "pool-sharded",
            shardIndex: 1,
            relaxedLimits,
            TimeSpan.FromMinutes(3),
            initialCompletionCapacity: 16,
            asynchronousGrantCommit: false,
            CancellationToken.None);

        var shardGrants = new List<PostgresWorkDispatcher.ShardedWorkItem>();
        server.BatchGrantsToReturn = 4;
        await shardSession.ExecuteGrantAsync(wanted: 6, shardGrants, CancellationToken.None);
        await Assert.That(shardGrants.Count).IsEqualTo(4);
        await Assert.That(server.LastShardIndex).IsEqualTo(1);
        await Assert.That(server.LastGrantWanted).IsEqualTo(6);
        await Assert.That(shardGrants[0].AssignedShard).IsEqualTo(1);
        await Assert.That(shardGrants[0].Grant.Rank).IsEqualTo(-42L);
        await Assert.That(shardGrants[3].Grant.Rank).IsEqualTo(-39L);

        int[] batchSizes = [0, 1, 7, 16, 40, 9, 0, 12];
        foreach (int size in batchSizes)
        {
            var batch = new List<AllocationCompletionItem>(size);
            for (int i = 0; i < size; i++)
            {
                batch.Add(new AllocationCompletionItem(
                    $"shard-tenant-{size}-{i}",
                    Guid.NewGuid(),
                    Guid.NewGuid(),
                    new AllocationOutcome(
                        i % 2 == 0 ? AllocationOutcomeKind.Succeeded : AllocationOutcomeKind.Failed,
                        ResultReference: i % 2 == 0 ? $"res-{i}" : null,
                        Reason: i % 2 == 0 ? null : $"err-{i}")));
            }

            int completed = await shardSession.ExecuteCompleteAsync(batch, CancellationToken.None);
            await Assert.That(completed).IsEqualTo(size);
            await Assert.That(server.LastArrayElementCounts).IsEquivalentTo([size, size, size, size, size, size]);
            if (size == 0)
            {
                await Assert.That(server.LastFirstTenantElement).IsNull();
            }
            else
            {
                await Assert.That(server.LastFirstTenantElement).IsEqualTo($"shard-tenant-{size}-0");
                await Assert.That(server.LastFinalTenantElement).IsEqualTo($"shard-tenant-{size}-{size - 1}");
            }

            shardGrants.Clear();
            server.BatchGrantsToReturn = 3;
            int handoffApplied = await shardSession.ExecuteHandoffAsync(batch, maxGrants: 7, shardGrants, CancellationToken.None);
            await Assert.That(handoffApplied).IsEqualTo(size);
            await Assert.That(shardGrants.Count).IsEqualTo(3);
            await Assert.That(server.LastShardIndex).IsEqualTo(1);
            await Assert.That(server.LastHandoffMaxGrants).IsEqualTo(7);
            await Assert.That(shardGrants[0].AssignedShard).IsEqualTo(1);
            await Assert.That(shardGrants[0].Grant.Rank).IsEqualTo(-42L);
        }

        server.RemainingShardedGrants = 24;
        long observedRanks = 0;
        await using (var shardedDispatcher = new PostgresWorkDispatcher(
            dataSource,
            "pool-sharded",
            relaxedLimits,
            (grant, _) =>
            {
                if (grant.Rank != 0)
                {
                    Interlocked.Increment(ref observedRanks);
                }

                return ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "ok"));
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 2,
                PrefetchPerWorker = 3,
                MaxShardSessions = 2,
                MaxGrantBatchSize = 8,
                CompletionBatchSize = 8,
                CompletionFlushInterval = TimeSpan.Zero,
                PollDelay = TimeSpan.Zero,
            }))
        {
            long drained = await shardedDispatcher.DrainAsync();
            await Assert.That(drained).IsEqualTo(24L);
            await Assert.That(observedRanks).IsEqualTo(24L);
            await Assert.That(server.EnsurePoolShardsCallCount).IsGreaterThanOrEqualTo(1);
        }

        var allocator = new PostgresAllocator();
        var pendingBounds = new WorkflowPendingLimits { Pool = 128, PerTenant = 64 };
        var unkeyedSample = sample with { FairnessKey = null };

        await using (var tx = await connection.BeginTransactionAsync())
        {
            var fifoStatus = await allocator.RecordWorkflowIntentAsync(
                tx, unkeyedSample, pendingBounds, 3, new AllocationLimits { Pool = 8, PerTenant = 4, FirstInFirstOut = true });
            await Assert.That(fifoStatus).IsEqualTo(IntentStatus.Recorded);
            await Assert.That(server.LastRecordedInitialStripe).IsEqualTo(-10002);

            var poolRankStatus = await allocator.RecordWorkflowIntentAsync(
                tx,
                unkeyedSample,
                pendingBounds,
                3,
                new AllocationLimits { Pool = 8, PerTenant = 4, VirtualPriority = new DurableVirtualPriority(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(30), PoolWide: true) });
            await Assert.That(poolRankStatus).IsEqualTo(IntentStatus.Recorded);
            await Assert.That(server.LastRecordedInitialStripe).IsEqualTo(-10001);

            var relaxedStatus = await allocator.RecordWorkflowIntentAsync(
                tx, sample, pendingBounds, 3, relaxedLimits);
            await Assert.That(relaxedStatus).IsEqualTo(IntentStatus.Recorded);
            await Assert.That(server.LastRecordedInitialStripe).IsEqualTo(-16);

            var exactStatus = await allocator.RecordWorkflowIntentAsync(
                tx,
                sample,
                pendingBounds,
                3,
                new AllocationLimits { Pool = 8, PerTenant = 4, FairnessKey = new DurableFairnessLimits { Pending = 64, Concurrency = 4 } });
            await Assert.That(exactStatus).IsEqualTo(IntentStatus.Recorded);
            await Assert.That(server.LastRecordedInitialStripe).IsEqualTo(0);

            _ = await allocator.ClaimAsync(tx, sample.Tenant, Guid.NewGuid(), TimeSpan.FromMinutes(1));
            await Assert.That(server.LastClaimSql).Contains("fast_claim = false");

            server.ActiveOpenRows = 0;
            _ = await allocator.GrantNextWorkflowAsync(
                tx,
                sample.Pool,
                new AllocationLimits { Pool = 8, PerTenant = 4, FirstInFirstOut = true },
                static (_, _) => ValueTask.FromResult<DateTimeOffset?>(null),
                CancellationToken.None);
            await Assert.That(server.LastSelectionSql).Contains("p.dispatch_stripe = -2");

            _ = await allocator.GrantNextWorkflowAsync(
                tx,
                sample.Pool,
                new AllocationLimits { Pool = 8, PerTenant = 4, VirtualPriority = new DurableVirtualPriority(TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(30), PoolWide: true) },
                static (_, _) => ValueTask.FromResult<DateTimeOffset?>(null),
                CancellationToken.None);
            await Assert.That(server.LastSelectionSql).Contains("p.dispatch_stripe = -1");

            _ = await allocator.GrantNextWorkflowAsync(
                tx,
                sample.Pool,
                new AllocationLimits { Pool = 8, PerTenant = 4, FairnessKey = new DurableFairnessLimits { Pending = 64, Concurrency = 4 } },
                static (_, _) => ValueTask.FromResult<DateTimeOffset?>(null),
                CancellationToken.None);
            await Assert.That(server.LastSelectionSql).Contains("p.dispatch_stripe >= 0");

            _ = await allocator.GrantNextWorkflowAsync(
                tx,
                sample.Pool,
                relaxedLimits,
                static (_, _) => ValueTask.FromResult<DateTimeOffset?>(null),
                CancellationToken.None);
            await Assert.That(server.LastSelectionSql).Contains("p.dispatch_stripe >= 0");
            await Assert.That(server.LastSelectionSql).Contains("p.dispatch_stripe >= 0 AND p.dispatch_stripe < $8");
        }
    }

    [Test]
    public async Task BatchCompletionValidationPreservesCompletionsParamNameAcrossAllCollectionTypes()
    {
        var validWorkId = Guid.NewGuid();
        var validLeaseId = Guid.NewGuid();
        var validOutcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "ref-1");
        var validItem = new AllocationCompletionItem("tenant-valid", validWorkId, validLeaseId, validOutcome);

        AllocationCompletionItem[] invalidItems =
        [
            validItem with { Tenant = null! },
            validItem with { Tenant = "   " },
            validItem with { Tenant = new string('t', 513) },
            validItem with { WorkId = Guid.Empty },
            validItem with { LeaseId = Guid.Empty },
            validItem with { Outcome = new AllocationOutcome(AllocationOutcomeKind.Cancelled, Reason: "cancelled") },
            validItem with { Outcome = new AllocationOutcome(AllocationOutcomeKind.Superseded, Reason: "superseded") },
        ];

        var deadline = new DateTimeOffset(2027, 5, 1, 0, 0, 0, TimeSpan.Zero);
        var sample = new AllocationRequest("tenant-valid", "scope-1", 1, Guid.NewGuid(), "pool-param", "op-1", "{}", deadline);
        byte[] fp = SHA256.HashData(Encoding.UTF8.GetBytes(sample.Payload));
        using var server = new MiniPgResponder(sample, fp);
        await using var dataSource = server.CreateDataSource();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource);
        var connection = connectionScope.Connection;
        var allocator = new PostgresAllocator();
        var limits = new AllocationLimits { Pool = 8, PerTenant = 4 };
        var relaxedLimits = new AllocationLimits { Pool = 8, PerTenant = 4, RelaxedPriority = new DurableRelaxedPriority(4, 16) };
        await using var session = await PostgresWorkDispatcher.PreparedBatchSession.CreateAsync(
            connection,
            "pool-param",
            limits,
            topology: null,
            TimeSpan.FromMinutes(1),
            initialCompletionCapacity: 8,
            asynchronousGrantCommit: false,
            CancellationToken.None);
        await using var shardSession = await PostgresWorkDispatcher.PreparedShardSession.CreateAsync(
            connection,
            "pool-param",
            shardIndex: 0,
            relaxedLimits,
            TimeSpan.FromMinutes(1),
            initialCompletionCapacity: 8,
            asynchronousGrantCommit: false,
            CancellationToken.None);
        var grantDest = new List<AllocatedWorkGrant>();
        var shardGrantDest = new List<PostgresWorkDispatcher.ShardedWorkItem>();

        foreach (var bad in invalidItems)
        {
            IReadOnlyList<AllocationCompletionItem>[] collections =
            [
                new[] { validItem, bad },
                new List<AllocationCompletionItem> { validItem, bad },
                new ReadOnlyCompletionList([validItem, bad]),
            ];

            foreach (var collection in collections)
            {
                await ProcessCollectionAsync(connection, allocator, limits, session, shardSession, grantDest, shardGrantDest, collection);
            }
        }

        static async ValueTask ProcessCollectionAsync(
            NpgsqlConnection? connection,
            PostgresAllocator? allocator,
            AllocationLimits limits,
            PostgresWorkDispatcher.PreparedBatchSession? session,
            PostgresWorkDispatcher.PreparedShardSession? shardSession,
            List<AllocatedWorkGrant>? grantDest,
            List<PostgresWorkDispatcher.ShardedWorkItem>? shardGrantDest,
            IReadOnlyList<AllocationCompletionItem>? collection)
        {
            var packEx = Assert.Throws<ArgumentException>(() =>
                PostgresAllocator.PackCompletions(collection, out _, out _, out _, out _, out _, out _));
            await Assert.That(packEx?.ParamName).IsEqualTo("completions");

            var completeEx = await Assert.ThrowsAsync<ArgumentException>(async () =>
                await allocator.CompleteBatchAsync(connection, collection, CancellationToken.None));
            await Assert.That(completeEx?.ParamName).IsEqualTo("completions");

            var handoffEx = await Assert.ThrowsAsync<ArgumentException>(async () =>
                await allocator.HandoffBatchAsync(connection, collection, "pool-param", 2, limits, TimeSpan.FromMinutes(1), cancellationToken: CancellationToken.None));
            await Assert.That(handoffEx?.ParamName).IsEqualTo("completions");

            var sessionCompleteEx = await Assert.ThrowsAsync<ArgumentException>(async () =>
                await session.ExecuteCompleteAsync(collection, CancellationToken.None));
            await Assert.That(sessionCompleteEx?.ParamName).IsEqualTo("completions");

            var sessionHandoffEx = await Assert.ThrowsAsync<ArgumentException>(async () =>
                await session.ExecuteHandoffAsync(collection, 2, true, grantDest, CancellationToken.None));
            await Assert.That(sessionHandoffEx?.ParamName).IsEqualTo("completions");

            var shardCompleteEx = await Assert.ThrowsAsync<ArgumentException>(async () =>
                await shardSession.ExecuteCompleteAsync(collection, CancellationToken.None));
            await Assert.That(shardCompleteEx?.ParamName).IsEqualTo("completions");

            var shardHandoffEx = await Assert.ThrowsAsync<ArgumentException>(async () =>
                await shardSession.ExecuteHandoffAsync(collection, 2, shardGrantDest, CancellationToken.None));
            await Assert.That(shardHandoffEx?.ParamName).IsEqualTo("completions");
        }
    }

    [Test]
    [NotInParallel]
    [PostgresAllocatorTests.SkipIfNoAllocationDatabase]
    public async Task ShardedKeyedRelaxedFastClaimsAndCollapsedBurstDrainsRecordZeroOpenWorkWritesAndDrainCounters()
    {
        string baseConn = Environment.GetEnvironmentVariable("BIFROST_DURABLE_WAL_TEST_CONN")
            ?? (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        await using var db = await PrivateAllocatorDatabase.CreateAsync(baseConn);

        string harnessConnString = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            ApplicationName = HarnessTag,
            Pooling = false,
        }.ConnectionString;
        string workerConnString = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            ApplicationName = "t05-opt-worker",
            MaxPoolSize = 32,
            NoResetOnClose = true,
            MaxAutoPrepare = 32,
            AutoPrepareMinUsages = 2,
        }.ConnectionString;

        var allocator = new PostgresAllocator();
        await using var dataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(workerConnString);
        await using var harnessConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConnString);
        var harnessConn = harnessConnScope.Connection;

        await using (var initTx = await harnessConn.BeginTransactionAsync())
        {
            await allocator.InitializeAsync(initTx);
            await FencedCommit.CommitOnceAsync(initTx);
        }

        bool hasPgStatStatements = await TryEnablePgStatStatementsAsync(harnessConn);
        var initialStats = await ReadAllocationTableWriteStatsAsync(harnessConn);
        await Assert.That(initialStats.TotalWrites).IsEqualTo(0L);

        var limits = new AllocationLimits
        {
            Pool = 128,
            PerTenant = 128,
            FairnessKey = new DurableFairnessLimits { Pending = 2_048, Concurrency = 32 },
            RelaxedPriority = new DurableRelaxedPriority(4, 16),
        };
        var successOutcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");

        const string sqlPool = "keyed-sql-pool";
        const string sqlScope = "scope-keyed-sql-pool";
        const int sqlPoolJobs = 160;
        var deadline = DateTimeOffset.UtcNow.AddHours(1);

        await using (var seedTx = await harnessConn.BeginTransactionAsync())
        {
            await allocator.SetGenerationAsync(seedTx, "tenant-keyed", sqlScope, 1);
            for (int i = 0; i < sqlPoolJobs; i++)
            {
                var req = new AllocationRequest(
                    "tenant-keyed",
                    sqlScope,
                    1,
                    Guid.NewGuid(),
                    sqlPool,
                    string.Create(CultureInfo.InvariantCulture, $"sql-op-{i}"),
                    string.Create(CultureInfo.InvariantCulture, $"{{\"idx\":{i}}}"),
                    deadline)
                {
                    FairnessKey = string.Create(CultureInfo.InvariantCulture, $"k{i % 8}"),
                };
                var recorded = await allocator.RecordWorkflowIntentAsync(
                    seedTx,
                    req,
                    new WorkflowPendingLimits { Pool = 2_048, PerTenant = 2_048 },
                    i % 4,
                    limits,
                    CancellationToken.None);
                await Assert.That(recorded).IsEqualTo(IntentStatus.Recorded);
            }

            await FencedCommit.CommitOnceAsync(seedTx);
        }

        await using (var ensureCmd = new NpgsqlCommand(PostgresAllocator.EnsurePoolShardsSql, harnessConn))
        {
            PgParamBuilder.For(ensureCmd.Parameters)
                .Text(sqlPool)
                .Int(2)
                .Int(limits.Pool)
                .Int(limits.PerTenant)
                .Int(limits.FairnessKey!.Concurrency)
                .Int(limits.FairnessKey.Pending)
                .Text(limits.OrderingIdentity)
                .Int(RelaxedDispatchTopology.AlgorithmVersion)
                .Int(4)
                .Bool(true)
                .Int(16);
            int actualShards = (int)((await ensureCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(actualShards).IsEqualTo(2);
        }

        var shard0Leases = new List<(string Tenant, Guid WorkId, Guid LeaseId)>();
        var shard1Leases = new List<(string Tenant, Guid WorkId, Guid LeaseId)>();

        await using (var txGrant = await harnessConn.BeginTransactionAsync())
        {
            shard0Leases.AddRange(await GrantKeyedShardBatchInTxAsync(harnessConn, txGrant, sqlPool, shard: 0, wanted: 32, keyCap: 16));
            shard1Leases.AddRange(await GrantKeyedShardBatchInTxAsync(harnessConn, txGrant, sqlPool, shard: 1, wanted: 32, keyCap: 16));
            await Assert.That(await ReadXactOpenWorkAndHistoryWritesAsync(harnessConn, txGrant)).IsEqualTo(0L);
            await FencedCommit.CommitOnceAsync(txGrant);
        }

        await Assert.That(shard0Leases.Count + shard1Leases.Count).IsEqualTo(64);

        var handoffSlice = shard0Leases.GetRange(0, 16);
        shard0Leases.RemoveRange(0, 16);
        var replacementLeases = new List<(string Tenant, Guid WorkId, Guid LeaseId)>();

        await using (var txHandoff = await harnessConn.BeginTransactionAsync())
        {
            await HandleProcessForAsync(harnessConn, handoffSlice, replacementLeases, txHandoff);
        }

        shard0Leases.AddRange(replacementLeases);

        await using (var txComplete = await harnessConn.BeginTransactionAsync())
        {
            await using (var shardCompleteCmd = new NpgsqlCommand(
                """
                SELECT count(*)::integer
                FROM bifrost_allocation.complete_relaxed_shard_batch(
                    $1, $2, $3,
                    array_fill(1::smallint, ARRAY[cardinality($1)]),
                    array_fill('done'::text, ARRAY[cardinality($1)]),
                    array_fill(''::text, ARRAY[cardinality($1)]),
                    $4)
                """,
                harnessConn,
                txComplete))
            {
                await ProcessForAsync(shard0Leases, shardCompleteCmd);
            }

            var shard1Items = shard1Leases
                .Select(x => new AllocationCompletionItem(x.Tenant, x.WorkId, x.LeaseId, successOutcome))
                .ToArray();
            var appliedShard1 = await allocator.CompleteBatchAsync(txComplete, shard1Items);
            await Assert.That(appliedShard1.Count).IsEqualTo(shard1Leases.Count);
            await Assert.That(await ReadXactOpenWorkAndHistoryWritesAsync(harnessConn, txComplete)).IsEqualTo(0L);
            await FencedCommit.CommitOnceAsync(txComplete);
        }

        await using (var sqlPoolDrainDispatcher = new PostgresWorkDispatcher(
            dataSource,
            sqlPool,
            limits,
            (_, _) => ValueTask.FromResult(successOutcome),
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 15,
                MaxShardSessions = 2,
                CompletionBatchSize = 32,
            }))
        {
            long tailDrained = await sqlPoolDrainDispatcher.DrainAsync();
            await Assert.That(tailDrained).IsEqualTo(sqlPoolJobs - 80L);
        }

        const string hostedPool = "keyed-hosted-pool";
        const string hostedScope = "scope-keyed-hosted-pool";
        const int lowDepthJobs = 64;
        const int burstJobs = 512;

        var isHarness = new AsyncLocal<bool>();
        int countingActive = 0;
        int dispatcherStatements = 0;
        int openWorkStatements = 0;

        using var activityListener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == "Npgsql",
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (Volatile.Read(ref countingActive) == 0 || isHarness.Value)
                {
                    return;
                }

                if (!(activity.GetTagItem("db.namespace") is string ns &&
                    string.Equals(ns, db.DatabaseName, StringComparison.Ordinal)))
                {
                    return;
                }

                Interlocked.Increment(ref dispatcherStatements);
                string? stmt = (activity.GetTagItem("db.query.text") ?? activity.GetTagItem("db.statement")) as string;
                if (stmt is not null &&
                    (stmt.Contains("bifrost_allocation.open_work", StringComparison.Ordinal) ||
                     stmt.Contains("bifrost_allocation.work_history", StringComparison.Ordinal)))
                {
                    Interlocked.Increment(ref openWorkStatements);
                }
            },
        };
        ActivitySource.AddActivityListener(activityListener);

        var handled = new ConcurrentDictionary<Guid, int>();
        await using var hostedDispatcher = new PostgresWorkDispatcher(
            dataSource,
            hostedPool,
            limits,
            (grant, _) =>
            {
                handled.AddOrUpdate(grant.InvocationId, 1, static (_, n) => n + 1);
                return ValueTask.FromResult(successOutcome);
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 4,
                PrefetchPerWorker = 31,
                MaxShardSessions = 2,
                CompletionBatchSize = 32,
            });
        await hostedDispatcher.WarmAsync();

        using var runCts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        Task<long> hostedRunTask = hostedDispatcher.RunUntilCompletedAsync(lowDepthJobs + burstJobs, runCts.Token);

        await SeedKeyedPoolAsync(harnessConn, allocator, hostedPool, hostedScope, limits, startOrdinal: 0, lowDepthJobs, deadline, notify: true);
        await hostedDispatcher.WaitForCompletedCountAsync(lowDepthJobs, runCts.Token);

        isHarness.Value = true;
        await using (var prepCmd = new NpgsqlCommand("VACUUM ANALYZE; CHECKPOINT;", harnessConn))
        {
            await prepCmd.ExecuteNonQueryAsync();
        }

        var beforeBurstTableStats = await ReadAllocationTableWriteStatsAsync(harnessConn);
        await Assert.That(beforeBurstTableStats.TotalWrites).IsEqualTo(0L);

        await SeedKeyedPoolAsync(harnessConn, allocator, hostedPool, hostedScope, limits, startOrdinal: lowDepthJobs, burstJobs, deadline, notify: false);

        long pgStatCallsBefore = hasPgStatStatements
            ? await ReadPgStatStatementCallsAsync(harnessConn, db.DatabaseName)
            : 0L;
        long pgStatOpenWorkBefore = hasPgStatStatements
            ? await ReadPgStatOpenWorkStatementCallsAsync(harnessConn, db.DatabaseName)
            : 0L;
        string startLsn;
        await using (var startLsnCmd = new NpgsqlCommand("SELECT pg_current_wal_insert_lsn()::text", harnessConn))
        {
            startLsn = (string)((await startLsnCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        }

        Interlocked.Exchange(ref dispatcherStatements, 0);
        Interlocked.Exchange(ref openWorkStatements, 0);
        Volatile.Write(ref countingActive, 1);

        await using (var wakeTx = await harnessConn.BeginTransactionAsync())
        {
            await PostgresWakeNotifier.NotifyInTransactionAsync(wakeTx, hostedPool);
            await FencedCommit.CommitOnceAsync(wakeTx);
        }

        isHarness.Value = false;

        long totalHostedCompleted = await hostedRunTask;
        Volatile.Write(ref countingActive, 0);

        await Assert.That(totalHostedCompleted).IsEqualTo((long)(lowDepthJobs + burstJobs));
        await Assert.That(handled.Count).IsEqualTo(lowDepthJobs + burstJobs);
        await Assert.That(handled.Values.All(static count => count == 1)).IsTrue();
        await Assert.That(hostedDispatcher.LowDepthExpansions).IsGreaterThanOrEqualTo(1L);

        isHarness.Value = true;
        long walBytes;
        await using (var diffCmd = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint", harnessConn))
        {
            PgParamBuilder.For(diffCmd.Parameters).Text(startLsn);
            walBytes = (long)((await diffCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        }

        dataSource.Clear();
        await using (var waitBackendsCmd = new NpgsqlCommand(
            HarnessSqlPrefix + "SELECT count(*)::bigint FROM pg_stat_activity WHERE datname = $1 AND application_name = 't05-opt-worker'",
            harnessConn))
        {
            PgParamBuilder.For(waitBackendsCmd.Parameters).Text(db.DatabaseName);
            using var waitCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while ((long)((await waitBackendsCmd.ExecuteScalarAsync(waitCts.Token)) ?? throw new InvalidOperationException("Expected non-null value.")) > 0)
            {
                await Task.Yield();
            }
        }

        var finalTableStats = await ReadAllocationTableWriteStatsAsync(harnessConn);
        await Assert.That(finalTableStats.OpenWorkInserts).IsEqualTo(0L);
        await Assert.That(finalTableStats.OpenWorkUpdates).IsEqualTo(0L);
        await Assert.That(finalTableStats.OpenWorkDeletes).IsEqualTo(0L);
        await Assert.That(finalTableStats.WorkHistoryInserts).IsEqualTo(0L);
        await Assert.That(finalTableStats.WorkHistoryUpdates).IsEqualTo(0L);
        await Assert.That(finalTableStats.WorkHistoryDeletes).IsEqualTo(0L);

        await Assert.That(Volatile.Read(ref openWorkStatements)).IsEqualTo(0);
        double stmtsPerJob = (double)Volatile.Read(ref dispatcherStatements) / burstJobs;
        await Assert.That(stmtsPerJob).IsLessThanOrEqualTo(0.25);

        double walBytesPerJob = (double)walBytes / burstJobs;
        await Assert.That(walBytesPerJob).IsLessThan(2_000.0);

        if (hasPgStatStatements)
        {
            long pgStatCallsAfter = await ReadPgStatStatementCallsAsync(harnessConn, db.DatabaseName);
            long pgStatOpenWorkAfter = await ReadPgStatOpenWorkStatementCallsAsync(harnessConn, db.DatabaseName);
            await Assert.That(pgStatOpenWorkAfter - pgStatOpenWorkBefore).IsEqualTo(0L);
            await Assert.That((double)(pgStatCallsAfter - pgStatCallsBefore) / burstJobs).IsLessThanOrEqualTo(0.30);
        }

        await using var censusCmd = new NpgsqlCommand(
            """
            SELECT
                (SELECT count(*) FROM bifrost_allocation.workflow_pending),
                (SELECT count(*) FROM bifrost_allocation.open_work),
                (SELECT count(*) FROM bifrost_allocation.work_history),
                (SELECT count(*) FROM bifrost_allocation.shard_held_work),
                (SELECT coalesce(sum(active_count), 0)::bigint FROM bifrost_allocation.pool),
                (SELECT coalesce(sum(active_count), 0)::bigint FROM bifrost_allocation.pool_tenant_active),
                (SELECT coalesce(sum(active_count), 0)::bigint FROM bifrost_allocation.pool_shard),
                (SELECT coalesce(sum(active_count), 0)::bigint FROM bifrost_allocation.pool_shard_key),
                (SELECT count(*) FROM bifrost_allocation.intent AS i
                 CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
                 WHERE i.work_id IS NOT NULL AND o.outcome_kind = 1)
            """,
            harnessConn);
        await using var censusReader = await censusCmd.ExecuteReaderAsync();
        await Assert.That(await censusReader.ReadAsync()).IsTrue();
        await Assert.That(censusReader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(censusReader.GetInt64(1)).IsEqualTo(0L);
        await Assert.That(censusReader.GetInt64(2)).IsEqualTo(0L);
        await Assert.That(censusReader.GetInt64(3)).IsEqualTo(0L);
        await Assert.That(censusReader.GetInt64(4)).IsEqualTo(0L);
        await Assert.That(censusReader.GetInt64(5)).IsEqualTo(0L);
        await Assert.That(censusReader.GetInt64(6)).IsEqualTo(0L);
        await Assert.That(censusReader.GetInt64(7)).IsEqualTo(0L);
        await Assert.That(censusReader.GetInt64(8)).IsEqualTo((long)(sqlPoolJobs + lowDepthJobs + burstJobs));

        static async ValueTask ProcessForAsync(
            List<(string Tenant, Guid WorkId, Guid LeaseId)> shard0Leases,
            NpgsqlCommand shardCompleteCmd)
        {
            PgParamBuilder.For(shardCompleteCmd.Parameters).TextArray(shard0Leases.Select(static x => x.Tenant).ToArray());
            PgParamBuilder.For(shardCompleteCmd.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(shard0Leases.Select(static x => x.WorkId).ToArray()));
            PgParamBuilder.For(shardCompleteCmd.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(shard0Leases.Select(static x => x.LeaseId).ToArray()));
            PgParamBuilder.For(shardCompleteCmd.Parameters).Text(sqlPool);
            int completedShard0 = (int)((await shardCompleteCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(completedShard0).IsEqualTo(shard0Leases.Count);
        }

        static async ValueTask HandleProcessForAsync(
            NpgsqlConnection harnessConn,
            List<(string Tenant, Guid WorkId, Guid LeaseId)> handoffSlice,
            List<(string Tenant, Guid WorkId, Guid LeaseId)> replacementLeases,
            NpgsqlTransaction txHandoff)
        {
            await using var handoffCmd = new NpgsqlCommand(
                """
                SELECT finished, tenant, work_id, lease_id
                FROM bifrost_allocation.handoff_relaxed_shard_batch(
                    $1, $2, $3,
                    array_fill(1::smallint, ARRAY[cardinality($1)]),
                    array_fill('done'::text, ARRAY[cardinality($1)]),
                    array_fill(''::text, ARRAY[cardinality($1)]),
                    $4, 0, 16, false, 16, interval '0', NULL::interval, true, interval '5 minutes')
                """,
                harnessConn,
                txHandoff);
            PgParamBuilder.For(handoffCmd.Parameters).TextArray(handoffSlice.Select(static x => x.Tenant).ToArray());
            PgParamBuilder.For(handoffCmd.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(handoffSlice.Select(static x => x.WorkId).ToArray()));
            PgParamBuilder.For(handoffCmd.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(handoffSlice.Select(static x => x.LeaseId).ToArray()));
            PgParamBuilder.For(handoffCmd.Parameters).Text(sqlPool);

            int finishedCount = 0;
            await using (var reader = await handoffCmd.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    CheckGetBoolean(replacementLeases, ref finishedCount, reader);
                }
            }

            await Assert.That(finishedCount).IsEqualTo(16);
            await Assert.That(replacementLeases.Count).IsEqualTo(16);
            await Assert.That(await ReadXactOpenWorkAndHistoryWritesAsync(harnessConn, txHandoff)).IsEqualTo(0L);
            await FencedCommit.CommitOnceAsync(txHandoff);

            static void CheckGetBoolean(
                List<(string Tenant, Guid WorkId, Guid LeaseId)> replacementLeases,
                ref int finishedCount,
                NpgsqlDataReader reader)
            {
                if (reader.GetBoolean(0))
                {
                    finishedCount++;
                }
                else
                {
                    replacementLeases.Add((reader.GetString(1), reader.GetGuid(2), reader.GetGuid(3)));
                }
            }
        }
    }

    private static async Task SeedKeyedPoolAsync(
        NpgsqlConnection connection,
        PostgresAllocator allocator,
        string pool,
        string scope,
        AllocationLimits limits,
        int startOrdinal,
        int count,
        DateTimeOffset deadline,
        bool notify)
    {
        byte[] payloadFingerprint = SHA256.HashData("{}"u8);
        await using var tx = await connection.BeginTransactionAsync();
        await allocator.SetGenerationAsync(tx, "tenant-hosted", scope, 1);

        var firstRequest = new AllocationRequest(
            "tenant-hosted",
            scope,
            1,
            Guid.NewGuid(),
            pool,
            string.Create(CultureInfo.InvariantCulture, $"hosted-op-{startOrdinal}"),
            "{}",
            deadline)
        {
            FairnessKey = string.Create(CultureInfo.InvariantCulture, $"k{startOrdinal % 8}"),
        };
        var firstStatus = await allocator.RecordWorkflowIntentAsync(
            tx,
            firstRequest,
            new WorkflowPendingLimits { Pool = 4_096, PerTenant = 4_096 },
            startOrdinal % 4,
            limits,
            CancellationToken.None);
        await Assert.That(firstStatus).IsEqualTo(IntentStatus.Recorded);

        if (count > 1)
        {
            await using var bulkCmd = new NpgsqlCommand(
                HarnessSqlPrefix + """
                WITH gen AS MATERIALIZED (
                    SELECT ($1 + gs)::integer AS idx, gen_random_uuid() AS vid
                    FROM generate_series(1, $2) AS gs
                ), ins_intent AS (
                    INSERT INTO bifrost_allocation.intent
                        (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key)
                    SELECT 'tenant-hosted', g.vid, $3, 1, $4, 'hosted-op-' || g.idx::text, $5, '{}', $6, 'k' || (g.idx % 8)::text
                    FROM gen AS g
                    RETURNING invocation_id
                )
                INSERT INTO bifrost_allocation.workflow_pending
                    (tenant, invocation_id, pool, priority)
                SELECT 'tenant-hosted', g.vid, $4, (g.idx % 4)::integer
                FROM gen AS g
                JOIN ins_intent AS ii ON ii.invocation_id = g.vid
                ORDER BY g.idx
                """,
                connection,
                tx);
            PgParamBuilder.For(bulkCmd.Parameters)
                .Int(startOrdinal)
                .Int(count - 1)
                .Text(scope)
                .Text(pool)
                .Bytea(payloadFingerprint)
                .TimestampTz(deadline.ToUniversalTime());
            await bulkCmd.ExecuteNonQueryAsync();
        }

        await using (var analyzeCmd = new NpgsqlCommand(HarnessSqlPrefix + "ANALYZE bifrost_allocation.intent, bifrost_allocation.workflow_pending;", connection, tx))
        {
            await analyzeCmd.ExecuteNonQueryAsync();
        }

        if (notify)
        {
            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool);
        }

        await FencedCommit.CommitOnceAsync(tx);
    }

    private static async Task<List<(string Tenant, Guid WorkId, Guid LeaseId)>> GrantKeyedShardBatchInTxAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string pool,
        int shard,
        int wanted,
        int keyCap)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT tenant, work_id, lease_id
            FROM bifrost_allocation.grant_relaxed_shard_batch(
                $1, $2, $3, $4, interval '0', NULL::interval, true, interval '5 minutes')
            """,
            connection,
            transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Int(shard)
            .Int(wanted)
            .Int(keyCap);
        var leases = new List<(string, Guid, Guid)>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            leases.Add((reader.GetString(0), reader.GetGuid(1), reader.GetGuid(2)));
        }

        return leases;
    }

    private static async Task<long> ReadXactOpenWorkAndHistoryWritesAsync(NpgsqlConnection connection, NpgsqlTransaction transaction)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT coalesce(sum(n_tup_ins + n_tup_upd + n_tup_del), 0)::bigint
            FROM pg_stat_xact_user_tables
            WHERE schemaname = 'bifrost_allocation'
              AND relname IN ('open_work', 'work_history')
            """,
            connection,
            transaction);
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<AllocationTableWriteStats> ReadAllocationTableWriteStatsAsync(NpgsqlConnection connection)
    {
        await using (var flushCmd = new NpgsqlCommand(HarnessSqlPrefix + "SELECT pg_stat_force_next_flush(), pg_stat_clear_snapshot()", connection))
        {
            await flushCmd.ExecuteNonQueryAsync();
        }

        await using var cmd = new NpgsqlCommand(
            HarnessSqlPrefix + """
            SELECT
                coalesce((SELECT n_tup_ins FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'open_work'), 0)::bigint,
                coalesce((SELECT n_tup_upd FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'open_work'), 0)::bigint,
                coalesce((SELECT n_tup_del FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'open_work'), 0)::bigint,
                coalesce((SELECT n_tup_ins FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'work_history'), 0)::bigint,
                coalesce((SELECT n_tup_upd FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'work_history'), 0)::bigint,
                coalesce((SELECT n_tup_del FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'work_history'), 0)::bigint
            """,
            connection);
        await using var reader = await cmd.ExecuteReaderAsync();
        await reader.ReadAsync();
        return new AllocationTableWriteStats(
            reader.GetInt64(0),
            reader.GetInt64(1),
            reader.GetInt64(2),
            reader.GetInt64(3),
            reader.GetInt64(4),
            reader.GetInt64(5));
    }

    private static async Task<bool> TryEnablePgStatStatementsAsync(NpgsqlConnection connection)
    {
        await using var preloadCmd = new NpgsqlCommand(HarnessSqlPrefix + "SELECT current_setting('shared_preload_libraries')", connection);
        string preload = (string)((await preloadCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        if (!preload.Contains("pg_stat_statements", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        try
        {
            await using var extCmd = new NpgsqlCommand(HarnessSqlPrefix + "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", connection);
            await extCmd.ExecuteNonQueryAsync();
            await using var probeCmd = new NpgsqlCommand(HarnessSqlPrefix + "SELECT count(*)::bigint FROM pg_stat_statements WHERE false", connection);
            _ = await probeCmd.ExecuteScalarAsync();
            return true;
        }
        catch (PostgresException)
        {
            return false;
        }
    }

    private static async Task<long> ReadPgStatStatementCallsAsync(NpgsqlConnection connection, string databaseName)
    {
        await using var cmd = new NpgsqlCommand(
            HarnessSqlPrefix + """
            SELECT coalesce(sum(s.calls), 0)::bigint
            FROM pg_stat_statements AS s
            JOIN pg_database AS d ON d.oid = s.dbid
            WHERE d.datname = $1
              AND s.toplevel
              AND s.query NOT LIKE '%t05-opt-harness%'
              AND s.query NOT LIKE '%pg_notify%'
            """,
            connection);
        PgParamBuilder.For(cmd.Parameters).Text(databaseName);
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<long> ReadPgStatOpenWorkStatementCallsAsync(NpgsqlConnection connection, string databaseName)
    {
        await using var cmd = new NpgsqlCommand(
            HarnessSqlPrefix + """
            SELECT coalesce(sum(s.calls), 0)::bigint
            FROM pg_stat_statements AS s
            JOIN pg_database AS d ON d.oid = s.dbid
            WHERE d.datname = $1
              AND s.toplevel
              AND s.query NOT LIKE '%t05-opt-harness%'
              AND (s.query LIKE '%bifrost_allocation.open_work%' OR s.query LIKE '%bifrost_allocation.work_history%')
            """,
            connection);
        PgParamBuilder.For(cmd.Parameters).Text(databaseName);
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private readonly record struct AllocationTableWriteStats(
        long OpenWorkInserts,
        long OpenWorkUpdates,
        long OpenWorkDeletes,
        long WorkHistoryInserts,
        long WorkHistoryUpdates,
        long WorkHistoryDeletes)
    {
        public long TotalWrites =>
            this.OpenWorkInserts +
            this.OpenWorkUpdates +
            this.OpenWorkDeletes +
            this.WorkHistoryInserts +
            this.WorkHistoryUpdates +
            this.WorkHistoryDeletes;
    }

    private sealed class PrivateAllocatorDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;

        private PrivateAllocatorDatabase(string adminConnectionString, string databaseName, string connectionString)
        {
            this.adminConnectionString = adminConnectionString;
            this.DatabaseName = databaseName;
            this.ConnectionString = connectionString;
        }

        public string DatabaseName { get; }

        public string ConnectionString { get; }

        public static async Task<PrivateAllocatorDatabase> CreateAsync(string baseConnectionString)
        {
            string dbName = $"bifrost_opt_{Guid.NewGuid():N}";
            await using (var adminConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConnectionString))
            {
                var adminConn = adminConnScope.Connection;
                await using var createCmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), adminConn);
                await createCmd.ExecuteNonQueryAsync();
            }

            var builder = new NpgsqlConnectionStringBuilder(baseConnectionString)
            {
                Database = dbName,
            };
            return new PrivateAllocatorDatabase(baseConnectionString, dbName, builder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var adminConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var adminConn = adminConnScope.Connection;
            await using var dropCmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.DatabaseName)} WITH (FORCE)", adminConn);
            await dropCmd.ExecuteNonQueryAsync();
        }
    }

    private static Guid ReferenceDeliveryId(string tenant, string kind, JobKeyV1 job, string deliveryKey) =>
        new(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new { tenant, kind, job.Service, job.Job, job.Version, deliveryKey })).AsSpan(0, 16));

    private static DurableOutcomeWriter CreateOutcomeWriter(IDurableResultReader reader)
    {
        var writer = (DurableOutcomeWriter)RuntimeHelpers.GetUninitializedObject(typeof(DurableOutcomeWriter));
        var field = typeof(DurableOutcomeWriter)
            .GetFields(BindingFlags.Instance | BindingFlags.NonPublic)
            .Single(f => f.FieldType == typeof(IDurableResultReader));
        field.SetValue(writer, reader);
        return writer;
    }

    private static DispatchIntent CreateIntent()
    {
        var job = new VersionedKey("opt-job", 1);
        var run = new WorkflowRunIdentity("tenant", "scope", 1, new VersionedKey("opt-wf", 1), new string('b', 64))
        {
            ActivationId = "act-1",
        };
        return new DispatchIntent(
            run,
            "step",
            Guid.NewGuid(),
            Guid.NewGuid(),
            job,
            "in.v1",
            Schema,
            "op-1",
            DateTimeOffset.UtcNow.AddMinutes(5),
            ImmutableArray.Create("{}"u8.ToArray()))
        {
            Executable = new ActivatedJobExecutable(job, "handler", DigestHex, DigestHex, DigestHex, DigestHex),
        };
    }

    /// <summary>Verifies that sharded worker guarded mini-batching re-enqueues unstarted grants immediately when a handler transitions to async.</summary>
    [Test]
    public async Task ShardedDispatcherGuardedMiniBatchReEnqueuesUnstartedTailWhenHandlerGoesAsync()
    {
        const int totalGrants = 64;
        var sample = new AllocationRequest(
            "tenant-minibatch",
            "scope-minibatch",
            1,
            Guid.NewGuid(),
            "pool-minibatch",
            "op-1",
            "{\"ok\":1}",
            new DateTimeOffset(2027, 5, 1, 0, 0, 0, TimeSpan.Zero))
        {
            FairnessKey = "fk-minibatch",
        };
        byte[] fp = SHA256.HashData(Encoding.UTF8.GetBytes(sample.Payload));

        using var server = new MiniPgResponder(sample, fp);
        server.RemainingShardedGrants = totalGrants;
        await using var dataSource = server.CreateDataSource();

        var relaxedLimits = new AllocationLimits
        {
            Pool = 64,
            PerTenant = 64,
            FairnessKey = new DurableFairnessLimits { Pending = 256, Concurrency = 64 },
            RelaxedPriority = new DurableRelaxedPriority(4, 16),
        };

        int seen = 0;
        var blockedEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseBlocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var dispatcher = new PostgresWorkDispatcher(
            dataSource,
            "pool-minibatch",
            relaxedLimits,
            (grant, _) =>
            {
                int seq = Interlocked.Increment(ref seen);
                if (seq == 9)
                {
                    blockedEntered.TrySetResult();
                    return WaitAndSucceedAsync(releaseBlocked.Task);
                }

                if (seq >= 15)
                {
                    releaseBlocked.TrySetResult();
                }

                return ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "ok"));
            },
            new PostgresWorkDispatcherOptions
            {
                WorkerCount = 2,
                PrefetchPerWorker = 16,
                MaxShardSessions = 2,
                MaxGrantBatchSize = 16,
                CompletionBatchSize = 8,
                CompletionFlushInterval = TimeSpan.Zero,
                PollDelay = TimeSpan.Zero,
            });

        long drained = await dispatcher.DrainAsync().WaitAsync(TimeSpan.FromSeconds(15));
        await Assert.That(blockedEntered.Task.IsCompletedSuccessfully).IsTrue();
        await Assert.That(releaseBlocked.Task.IsCompletedSuccessfully).IsTrue();
        await Assert.That(drained).IsEqualTo(totalGrants);
        await Assert.That(seen).IsEqualTo(totalGrants);

        static async ValueTask<AllocationOutcome> WaitAndSucceedAsync(Task gate)
        {
            await gate.WaitAsync(TimeSpan.FromSeconds(10));
            return new AllocationOutcome(AllocationOutcomeKind.Succeeded, ResultReference: "ok-async");
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ValidateResult")]
    private static extern string? InvokeValidateResult(
        DurableOutcomeWriter writer,
        DispatchIntent intent,
        AllocationOutcome outcome,
        DurableTypedResult? result);

    private sealed class AcceptAnyJsonReader : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == Schema && readerDigest == DigestHex && result.ValueKind != JsonValueKind.Undefined;
    }

    private sealed class ReadOnlyCompletionList(AllocationCompletionItem[] items) : IReadOnlyList<AllocationCompletionItem>
    {
        public int Count => items.Length;

        public AllocationCompletionItem this[int index] => items[index];

        public IEnumerator<AllocationCompletionItem> GetEnumerator() => ((IEnumerable<AllocationCompletionItem>)items).GetEnumerator();

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => items.GetEnumerator();
    }

    private sealed class MiniPgResponder : IDisposable
    {
        private const int OidBool = 16;
        private const int OidBytea = 17;
        private const int OidInt8 = 20;
        private const int OidInt4 = 23;
        private const int OidText = 25;
        private const int OidTimestampTz = 1184;
        private const int OidUuid = 2950;
        private static readonly DateTime PgEpoch = new(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        private readonly string socketDir;
        private readonly string socketPath;
        private readonly Socket listener;
        private readonly CancellationTokenSource cts = new();
        private readonly Task acceptTask;
        private readonly AllocationRequest sample;
        private readonly byte[] fingerprint;

        public MiniPgResponder(AllocationRequest sample, byte[] fingerprint)
        {
            this.sample = sample;
            this.fingerprint = fingerprint;
            this.socketDir = ResolveShortSocketDirectory();
            this.Port = Random.Shared.Next(20000, 58000);
            this.socketPath = Path.Combine(this.socketDir, $".s.PGSQL.{this.Port}");
            if (File.Exists(this.socketPath))
            {
                File.Delete(this.socketPath);
            }

            this.listener = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
            this.listener.Bind(new UnixDomainSocketEndPoint(this.socketPath));
            this.listener.Listen(4);
            this.acceptTask = Task.Run(() => this.AcceptLoopAsync(this.cts.Token));
        }

        public enum DeferredInspectMode
        {
            Conflict,
            Pruned,
            Duplicate,
            Superseded,
            Missing,
            PendingEligible,
        }

        public int Port { get; }

        public int ActiveOpenRows { get; set; }

        public bool ForceInvalidPolicy { get; set; }

        public int LastFusedPoolLimit { get; private set; }

        public int LastFusedTenantLimit { get; private set; }

        public int FusedGrantCallCount { get; private set; }

        public long GenerationValue { get; set; } = 1L;

        public DeferredInspectMode InspectMode { get; set; } = DeferredInspectMode.PendingEligible;

        public int BatchGrantsToReturn { get; set; }

        public int[] LastArrayElementCounts { get; private set; } = [];

        public string? LastFirstTenantElement { get; private set; }

        public string? LastFinalTenantElement { get; private set; }

        public int LastHandoffMaxGrants { get; private set; }

        public bool LastHandoffReplaceOnly { get; private set; }

        public int LastShardIndex { get; private set; } = -1;

        public int LastGrantWanted { get; private set; }

        public int RemainingShardedGrants
        {
            get => Volatile.Read(ref this.remainingShardedGrants);
            set => Volatile.Write(ref this.remainingShardedGrants, value);
        }

        public int EnsurePoolShardsCallCount => Volatile.Read(ref this.ensurePoolShardsCalls);

        public int LastRecordedInitialStripe { get; private set; } = int.MinValue;

        public string LastClaimSql { get; private set; } = string.Empty;

        public string LastSelectionSql { get; private set; } = string.Empty;

        private int remainingShardedGrants;
        private int ensurePoolShardsCalls;

        public NpgsqlDataSource CreateDataSource()
        {
            var csb = new NpgsqlConnectionStringBuilder
            {
                Host = this.socketDir,
                Port = this.Port,
                Username = "test",
                Database = "test",
                Pooling = false,
                ServerCompatibilityMode = ServerCompatibilityMode.NoTypeLoading,
                NoResetOnClose = true,
            };
            return BifrostNpgsqlDataSourceDefaults.CreatePooled(csb.ConnectionString);
        }

        public void Dispose()
        {
            this.cts.Cancel();
            this.listener.Dispose();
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
        }

        private static string ResolveShortSocketDirectory()
        {
            var candidates = new List<string?>
            {
                Environment.GetEnvironmentVariable("BENCH_SOCKET_DIR"),
                Environment.GetEnvironmentVariable("TMPDIR"),
                Path.GetTempPath(),
            };
            if (Environment.GetEnvironmentVariable("DOTNET_CLI_HOME") is { Length: > 0 } cliHome)
            {
                var info = new DirectoryInfo(cliHome);
                candidates.Add(info.Parent?.FullName);
                candidates.Add(info.Parent?.Parent?.FullName);
            }

            foreach (string? candidate in candidates)
            {
                if (string.IsNullOrWhiteSpace(candidate))
                {
                    continue;
                }

                string trimmed = candidate.TrimEnd(Path.DirectorySeparatorChar);
                if (trimmed.Length > 88)
                {
                    continue;
                }

                try
                {
                    Directory.CreateDirectory(trimmed);
                    string probe = Path.Combine(trimmed, $".probe-{Guid.NewGuid():N}");
                    File.WriteAllBytes(probe, []);
                    File.Delete(probe);
                    return trimmed;
                }
                catch (IOException)
                {
                }
                catch (UnauthorizedAccessException)
                {
                }
            }

            throw new InvalidOperationException("No writable short Unix-domain socket directory (<89 bytes) was found.");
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
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }

                _ = Task.Run(() => this.ServeClientAsync(client, ct), CancellationToken.None);
            }
        }

        private async Task ServeClientAsync(Socket socket, CancellationToken ct)
        {
            await using var stream = new NetworkStream(socket, ownsSocket: true);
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
                byte[] rest = new byte[startupLen - 8];
                await stream.ReadExactlyAsync(rest, ct);
            }

            var init = new List<byte>(256);
            init.Add((byte)'R');
            AddInt32(init, 8);
            AddInt32(init, 0);
            WriteParam(init, "server_version", "16.16");
            WriteParam(init, "client_encoding", "UTF8");
            WriteParam(init, "integer_datetimes", "on");
            WriteParam(init, "TimeZone", "UTC");
            init.Add((byte)'K');
            AddInt32(init, 12);
            AddInt32(init, 1);
            AddInt32(init, 2);
            WriteReady(init, (byte)'I');
            await stream.WriteAsync(init.ToArray(), ct);

            var statements = new Dictionary<string, (string Sql, int[] ParamOids)>(StringComparer.Ordinal);
            var portals = new Dictionary<string, (string Sql, byte[][] Params)>(StringComparer.Ordinal);
            byte txState = (byte)'I';
            var outBuf = new List<byte>(4096);
            byte[] msgHdr = new byte[5];

            while (!ct.IsCancellationRequested)
            {
                int read = await ReadHeaderAsync(stream, msgHdr, ct);
                if (read == 0)
                {
                    break;
                }

                byte msgType = msgHdr[0];
                int len = BinaryPrimitives.ReadInt32BigEndian(msgHdr.AsSpan(1, 4)) - 4;
                byte[] payload = len > 0 ? new byte[len] : [];
                if (len > 0)
                {
                    await stream.ReadExactlyAsync(payload, ct);
                }

                if (msgType == (byte)'X')
                {
                    break;
                }

                if (msgType == (byte)'Q')
                {
                    string q = ReadCString(payload, 0, out _);
                    UpdateTx(q, ref txState);
                    outBuf.Clear();
                    WriteComplete(outBuf, "OK");
                    WriteReady(outBuf, txState);
                    await stream.WriteAsync(outBuf.ToArray(), ct);
                    outBuf.Clear();
                    continue;
                }

                if (msgType == (byte)'P')
                {
                    HandleReadCString2(statements, outBuf, payload);
                }
                else if (msgType == (byte)'B')
                {
                    string portalName = ReadCString(payload, 0, out int idx);
                    string stmtName = ReadCString(payload, idx, out int fmtIdx);
                    byte[][] boundParams = ParseBindParameters(payload, fmtIdx);
                    string sql = statements.TryGetValue(stmtName, out var s) ? s.Sql : string.Empty;
                    portals[portalName] = (sql, boundParams);
                    WriteSimple(outBuf, (byte)'2');
                }
                else if (msgType == (byte)'D')
                {
                    HandleReadCString(statements, portals, ref txState, outBuf, payload);
                }
                else if (msgType == (byte)'E')
                {
                    string portalName = ReadCString(payload, 0, out _);
                    var portal = portals.TryGetValue(portalName, out var p) ? p : (string.Empty, Array.Empty<byte[]>());
                    var spec = this.Resolve(portal.Item1, portal.Item2, ref txState, execute: true);
                    ProcessRows(outBuf, spec);

                    WriteComplete(outBuf, spec.Tag);
                }
                else if (msgType == (byte)'C')
                {
                    WriteSimple(outBuf, (byte)'3');
                }
                else if (msgType == (byte)'S')
                {
                    WriteReady(outBuf, txState);
                    await stream.WriteAsync(outBuf.ToArray(), ct);
                    outBuf.Clear();
                }
            }

            void HandleReadCString(
                Dictionary<string, (string Sql, int[] ParamOids)> statements,
                Dictionary<string, (string Sql, byte[][] Params)> portals,
                ref byte txState,
                List<byte> outBuf,
                byte[] payload)
            {
                byte target = payload[0];
                string name = ReadCString(payload, 1, out _);
                string sql;
                if (target == (byte)'S')
                {
                    var stmt = statements.TryGetValue(name, out var s) ? s : (string.Empty, Array.Empty<int>());
                    outBuf.Add((byte)'t');
                    AddInt32(outBuf, 6 + (stmt.Item2.Length * 4));
                    AddInt16(outBuf, (short)stmt.Item2.Length);
                    foreach (int oid in stmt.Item2)
                    {
                        AddInt32(outBuf, oid);
                    }

                    sql = stmt.Item1;
                }
                else
                {
                    sql = portals.TryGetValue(name, out var p) ? p.Sql : string.Empty;
                }

                var spec = this.Resolve(sql, [], ref txState, execute: false);
                if (spec.Oids.Length == 0)
                {
                    WriteSimple(outBuf, (byte)'n');
                }
                else
                {
                    WriteRowDesc(outBuf, spec.Oids);
                }
            }

            static void HandleReadCString2(
                Dictionary<string, (string Sql, int[] ParamOids)> statements,
                List<byte> outBuf,
                byte[] payload)
            {
                string stmtName = ReadCString(payload, 0, out int idx);
                string sql = ReadCString(payload, idx, out int oidIdx);
                int paramCount = oidIdx + 2 <= payload.Length
                    ? BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(oidIdx, 2))
                    : 0;
                int[] paramOids = paramCount > 0 ? new int[paramCount] : [];
                for (int k = 0; k < paramCount; k++)
                {
                    int rawOid = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(oidIdx + 2 + (k * 4), 4));
                    paramOids[k] = rawOid == 0 ? OidText : rawOid;
                }

                statements[stmtName] = (sql, paramOids);
                WriteSimple(outBuf, (byte)'1');
            }

            static void ProcessRows(List<byte> outBuf, RowSpec spec)
            {
                foreach (var r in spec.Rows)
                {
                    WriteRow(outBuf, r);
                }
            }
        }

        /// <remarks>The pool-capacity probe compares open work and the resident counter against parameter nine.</remarks>
        private RowSpec Resolve(string sql, byte[][] boundParams, ref byte txState, bool execute)
        {
            if (execute)
            {
                UpdateTx(sql, ref txState);
            }

            if (sql.StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("COMMIT", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("ROLLBACK", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("SAVEPOINT", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("RELEASE", StringComparison.OrdinalIgnoreCase))
            {
                return new RowSpec([], [], "OK");
            }

            if (sql.Contains("ensure_pool_shards", StringComparison.Ordinal))
            {
                int[] oids = [OidInt4];
                if (!execute)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                Interlocked.Increment(ref this.ensurePoolShardsCalls);
                int desired = boundParams.Length > 1 && boundParams[1].Length == 4
                    ? BinaryPrimitives.ReadInt32BigEndian(boundParams[1])
                    : 1;
                int actual = Volatile.Read(ref this.remainingShardedGrants) > 0 ? Math.Clamp(desired, 1, 4) : 0;
                return new RowSpec(oids, [[EncodeInt4(actual)]], "SELECT 1");
            }

            if (sql.Contains("grant_relaxed_shard_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidUuid, OidTimestampTz, OidUuid, OidText, OidTimestampTz, OidInt8, OidInt4];
                if (!execute)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int shard = boundParams.Length > 1 && boundParams[1].Length == 4
                    ? BinaryPrimitives.ReadInt32BigEndian(boundParams[1])
                    : 0;
                int wanted = boundParams.Length > 2 && boundParams[2].Length == 4
                    ? BinaryPrimitives.ReadInt32BigEndian(boundParams[2])
                    : 0;
                this.LastShardIndex = shard;
                this.LastGrantWanted = wanted;
                int grants = this.TakeShardedGrants(wanted);
                var ts = EncodeTimestamp(this.sample.Deadline.UtcDateTime);
                byte[]?[][] rows = new byte[]?[grants][];
                for (int i = 0; i < grants; i++)
                {
                    rows[i] =
                    [
                        EncodeText("t-shard"),
                        EncodeUuid(Guid.NewGuid()),
                        EncodeUuid(Guid.NewGuid()),
                        ts,
                        EncodeUuid(Guid.NewGuid()),
                        EncodeText("{}"),
                        ts,
                        EncodeInt8(-42L + i),
                        EncodeInt4(shard),
                    ];
                }

                return new RowSpec(oids, rows, $"SELECT {grants}");
            }

            if (sql.Contains("complete_relaxed_shard_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidInt8, OidTimestampTz];
                if (!execute)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int count = this.RecordCompletionArrays(boundParams);
                var ts = EncodeTimestamp(this.sample.Deadline.UtcDateTime);
                byte[]?[][] rows = new byte[]?[count][];
                for (int i = 0; i < count; i++)
                {
                    rows[i] = [EncodeText($"t-{i}"), EncodeUuid(Guid.NewGuid()), EncodeInt8(1L), ts];
                }

                return new RowSpec(oids, rows, $"SELECT {count}");
            }

            if (sql.Contains("handoff_relaxed_shard_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidText, OidUuid, OidUuid, OidInt8, OidTimestampTz, OidUuid, OidText, OidTimestampTz, OidInt8, OidInt4];
                if (!execute)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int count = this.RecordCompletionArrays(boundParams);
                int shard = boundParams.Length > 7 && boundParams[7].Length == 4
                    ? BinaryPrimitives.ReadInt32BigEndian(boundParams[7])
                    : 0;
                int maxGrants = boundParams.Length > 8 && boundParams[8].Length == 4
                    ? BinaryPrimitives.ReadInt32BigEndian(boundParams[8])
                    : -1;
                this.LastShardIndex = shard;
                this.LastHandoffMaxGrants = maxGrants;
                int grants = this.TakeShardedGrants(maxGrants);
                int total = count + grants;
                var ts = EncodeTimestamp(this.sample.Deadline.UtcDateTime);
                byte[]?[][] rows = new byte[]?[total][];
                for (int i = 0; i < count; i++)
                {
                    rows[i] = [EncodeBool(true), EncodeText($"t-{i}"), null, EncodeUuid(Guid.NewGuid()), EncodeInt8(1L), ts, null, null, null, null, null];
                }

                for (int i = 0; i < grants; i++)
                {
                    rows[count + i] =
                    [
                        EncodeBool(false),
                        EncodeText("t-shard"),
                        EncodeUuid(Guid.NewGuid()),
                        EncodeUuid(Guid.NewGuid()),
                        null,
                        ts,
                        EncodeUuid(Guid.NewGuid()),
                        EncodeText("{}"),
                        ts,
                        EncodeInt8(-42L + i),
                        EncodeInt4(shard),
                    ];
                }

                return new RowSpec(oids, rows, $"SELECT {total}");
            }

            if (sql.Contains("complete_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidText, OidUuid, OidInt8, OidTimestampTz];
                if (!execute)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int count = this.RecordCompletionArrays(boundParams);
                var ts = EncodeTimestamp(this.sample.Deadline.UtcDateTime);
                byte[]?[][] rows = new byte[]?[count][];
                for (int i = 0; i < count; i++)
                {
                    rows[i] = [EncodeText($"t-{i}"), EncodeUuid(Guid.NewGuid()), EncodeInt8(1L), ts];
                }

                return new RowSpec(oids, rows, $"SELECT {count}");
            }

            if (sql.Contains("handoff_workflow_batch", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidText, OidUuid, OidUuid, OidInt8, OidTimestampTz, OidUuid, OidText, OidTimestampTz];
                if (!execute)
                {
                    return new RowSpec(oids, [], "SELECT 0");
                }

                int count = this.RecordCompletionArrays(boundParams);
                this.LastHandoffMaxGrants = boundParams.Length > 7 && boundParams[7].Length == 4
                    ? BinaryPrimitives.ReadInt32BigEndian(boundParams[7])
                    : -1;
                this.LastHandoffReplaceOnly = boundParams.Length > 8 && boundParams[8].Length == 1 && boundParams[8][0] != 0;
                int grants = this.BatchGrantsToReturn;
                int total = count + grants;
                var ts = EncodeTimestamp(this.sample.Deadline.UtcDateTime);
                byte[]?[][] rows = new byte[]?[total][];
                for (int i = 0; i < count; i++)
                {
                    rows[i] = [EncodeBool(true), EncodeText($"t-{i}"), null, EncodeUuid(Guid.NewGuid()), EncodeInt8(1L), ts, null, null, null];
                }

                for (int i = 0; i < grants; i++)
                {
                    rows[count + i] =
                    [
                        EncodeBool(false),
                        EncodeText("t-grant"),
                        EncodeUuid(Guid.NewGuid()),
                        EncodeUuid(Guid.NewGuid()),
                        null,
                        ts,
                        EncodeUuid(Guid.NewGuid()),
                        EncodeText("{}"),
                        ts,
                    ];
                }

                return new RowSpec(oids, rows, $"SELECT {total}");
            }

            if (sql.Contains("grant_workflow_batch", StringComparison.Ordinal))
            {
                return new RowSpec([OidText, OidUuid, OidUuid, OidTimestampTz, OidUuid, OidText, OidTimestampTz], [], "SELECT 0");
            }

            if (sql.Contains("SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1)", StringComparison.Ordinal))
            {
                return new RowSpec([OidBool], [[EncodeBool(false)]], "SELECT 1");
            }

            if (sql.Contains("sweep_idle_key_turns", StringComparison.Ordinal))
            {
                return new RowSpec([OidInt4], [[EncodeInt4(0)]], "SELECT 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.intent", StringComparison.Ordinal))
            {
                long requested = boundParams.Length > 3 && boundParams[3].Length == 8
                    ? BinaryPrimitives.ReadInt64BigEndian(boundParams[3])
                    : 0;
                long result = requested == this.GenerationValue ? 0 : this.GenerationValue;
                return new RowSpec([OidInt8], [[EncodeInt8(result)]], "SELECT 1");
            }

            if (sql.Contains("SELECT generation FROM bifrost_allocation.generation", StringComparison.Ordinal))
            {
                return new RowSpec([OidInt8], [[EncodeInt8(this.GenerationValue)]], "SELECT 1");
            }

            if (sql.Contains("FROM bifrost_allocation.open_work AS i WHERE i.pool = $1", StringComparison.Ordinal)
                && sql.Contains("AS open_rows", StringComparison.Ordinal)
                && sql.Contains(">= $9", StringComparison.Ordinal))
            {
                int ceiling = boundParams.Length > 8 && boundParams[8].Length == 4
                    ? BinaryPrimitives.ReadInt32BigEndian(boundParams[8])
                    : 0;
                return new RowSpec([OidBool], [[EncodeBool(this.ActiveOpenRows >= ceiling)]], "SELECT 1");
            }

            if (sql.Contains("SELECT last_workflow_tenant, last_workflow_position", StringComparison.Ordinal))
            {
                return new RowSpec([OidText, OidInt8], [[null, EncodeInt8(10L)]], "SELECT 1");
            }

            if (sql.Contains("SELECT tenant, lane_key, scope, generation, invocation_id FROM fast", StringComparison.Ordinal))
            {
                if (execute)
                {
                    this.LastSelectionSql = sql;
                }

                return new RowSpec(
                    [OidText, OidText, OidText, OidInt8, OidUuid],
                    [[
                        EncodeText(this.sample.Tenant),
                        EncodeText(string.Empty),
                        EncodeText(this.sample.Scope),
                        EncodeInt8(this.sample.Generation),
                        EncodeUuid(this.sample.InvocationId),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT i.deadline, i.fairness_key, i.pool, i.operation_key", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidTimestampTz, OidText, OidText, OidText, OidBytea, OidTimestampTz, OidBool],
                    [[
                        EncodeTimestamp(this.sample.Deadline.UtcDateTime),
                        null,
                        EncodeText(this.sample.Pool),
                        EncodeText(this.sample.OperationKey),
                        this.fingerprint,
                        null,
                        EncodeBool(true),
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT i.deadline, i.fairness_key", StringComparison.Ordinal))
            {
                return new RowSpec(
                    [OidTimestampTz, OidText],
                    [[EncodeTimestamp(this.sample.Deadline.UtcDateTime), null]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT checks.too_long, checks.expired, checks.invalid_policy, checks.available, allocated.admitted_at", StringComparison.Ordinal))
            {
                int poolCap = boundParams.Length > 2 ? BinaryPrimitives.ReadInt32BigEndian(boundParams[2]) : 0;
                int tenantCap = boundParams.Length > 3 ? BinaryPrimitives.ReadInt32BigEndian(boundParams[3]) : 0;
                if (execute)
                {
                    this.LastFusedPoolLimit = poolCap;
                    this.LastFusedTenantLimit = tenantCap;
                    this.FusedGrantCallCount++;
                }

                bool available = this.ActiveOpenRows < poolCap && this.ActiveOpenRows < tenantCap;
                bool invalidPolicy = this.ForceInvalidPolicy;
                bool granted = available && !invalidPolicy;
                return new RowSpec(
                    [OidBool, OidBool, OidBool, OidBool, OidTimestampTz],
                    [[
                        EncodeBool(false),
                        EncodeBool(false),
                        EncodeBool(invalidPolicy),
                        EncodeBool(available),
                        granted ? EncodeTimestamp(this.sample.Deadline.UtcDateTime.AddMinutes(-1)) : null,
                    ]],
                    "SELECT 1");
            }

            if (sql.Contains("SELECT e.invocation_id IS NOT NULL, e.matches, e.pruned", StringComparison.Ordinal))
            {
                int[] oids = [OidBool, OidBool, OidBool, OidUuid, OidUuid, OidTimestampTz, OidBool, OidBool, OidBool, OidBool];
                byte[]?[] row = this.InspectMode switch
                {
                    DeferredInspectMode.Conflict =>
                    [
                        EncodeBool(true), EncodeBool(false), EncodeBool(false), EncodeUuid(this.sample.InvocationId), null, null,
                        EncodeBool(true), EncodeBool(false), EncodeBool(false), EncodeBool(false),
                    ],
                    DeferredInspectMode.Pruned =>
                    [
                        EncodeBool(true), EncodeBool(true), EncodeBool(true), EncodeUuid(this.sample.InvocationId), null, null,
                        EncodeBool(true), EncodeBool(false), EncodeBool(false), EncodeBool(false),
                    ],
                    DeferredInspectMode.Duplicate =>
                    [
                        EncodeBool(true), EncodeBool(true), EncodeBool(false), EncodeUuid(this.sample.InvocationId),
                        EncodeUuid(Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")),
                        EncodeTimestamp(this.sample.Deadline.UtcDateTime.AddMinutes(-2)),
                        EncodeBool(true), EncodeBool(false), EncodeBool(false), EncodeBool(false),
                    ],
                    DeferredInspectMode.Superseded =>
                    [
                        EncodeBool(true), EncodeBool(true), EncodeBool(false), EncodeUuid(this.sample.InvocationId), null, null,
                        EncodeBool(true), EncodeBool(false), EncodeBool(false), EncodeBool(false),
                    ],
                    DeferredInspectMode.Missing =>
                    [
                        EncodeBool(false), null, null, null, null, null,
                        EncodeBool(true), EncodeBool(false), EncodeBool(false), EncodeBool(false),
                    ],
                    _ =>
                    [
                        EncodeBool(true), EncodeBool(true), EncodeBool(false), EncodeUuid(this.sample.InvocationId), null, null,
                        EncodeBool(true), EncodeBool(false), EncodeBool(false), EncodeBool(false),
                    ],
                };
                return new RowSpec(oids, [row], "SELECT 1");
            }

            if (sql.Contains("FROM bifrost_allocation.intent", StringComparison.Ordinal)
                && sql.Contains("request_fingerprint = $7", StringComparison.Ordinal))
            {
                return new RowSpec([OidUuid, OidUuid, OidTimestampTz, OidBool, OidBool], [], "SELECT 0");
            }

            if (sql.Contains("SELECT workflow_capacity = $2 AND workflow_tenant_capacity = $3", StringComparison.Ordinal))
            {
                return new RowSpec([OidBool], [[EncodeBool(true)]], "SELECT 1");
            }

            if (sql.Contains("INSERT INTO bifrost_allocation.workflow_pending", StringComparison.Ordinal))
            {
                if (execute && boundParams.Length > 11 && boundParams[11].Length == 4)
                {
                    this.LastRecordedInitialStripe = BinaryPrimitives.ReadInt32BigEndian(boundParams[11]);
                }

                return new RowSpec([], [], "INSERT 0 1");
            }

            if (sql.Contains("SELECT g.generation, i.invocation_id", StringComparison.Ordinal))
            {
                if (!sql.Contains("p.virtual_policy", StringComparison.Ordinal))
                    return new RowSpec([OidInt8, OidUuid], [[EncodeInt8(1L), EncodeUuid(this.sample.InvocationId)]], "SELECT 1");
                return new RowSpec([OidInt8, OidUuid, OidText, OidText, OidBool],
                    [[EncodeInt8(1L), EncodeUuid(this.sample.InvocationId), EncodeText(this.sample.Pool), null, EncodeBool(false)]], "SELECT 1");
            }

            if (sql.Contains("SELECT c.lease_expires_at, c.payload", StringComparison.Ordinal))
            {
                if (execute)
                {
                    this.LastClaimSql = sql;
                }

                return new RowSpec([OidTimestampTz, OidText, OidInt8], [], "SELECT 0");
            }

            return new RowSpec([], [], "SELECT 0");
        }

        private int RecordCompletionArrays(byte[][] boundParams)
        {
            var counts = new int[6];
            for (int i = 0; i < 6 && i < boundParams.Length; i++)
            {
                counts[i] = ReadBinaryArrayCount(boundParams[i]);
            }

            this.LastArrayElementCounts = counts;
            string[] decodedTenants = DecodeTextArray(boundParams[0]);
            this.LastFirstTenantElement = decodedTenants.Length > 0 ? decodedTenants[0] : null;
            this.LastFinalTenantElement = decodedTenants.Length > 0 ? decodedTenants[^1] : null;
            return counts[0];
        }

        private int TakeShardedGrants(int wanted)
        {
            if (wanted <= 0)
            {
                return 0;
            }

            while (true)
            {
                int rem = Volatile.Read(ref this.remainingShardedGrants);
                if (rem <= 0)
                {
                    int fixedBatch = this.BatchGrantsToReturn;
                    this.BatchGrantsToReturn = 0;
                    return Math.Min(fixedBatch, wanted);
                }

                int take = Math.Min(rem, wanted);
                if (Interlocked.CompareExchange(ref this.remainingShardedGrants, rem - take, rem) == rem)
                {
                    return take;
                }
            }
        }

        private static int ReadBinaryArrayCount(byte[] raw)
        {
            if (raw.Length < 16)
            {
                return 0;
            }

            int ndim = BinaryPrimitives.ReadInt32BigEndian(raw.AsSpan(0, 4));
            return ndim <= 0 ? 0 : BinaryPrimitives.ReadInt32BigEndian(raw.AsSpan(12, 4));
        }

        private static string[] DecodeTextArray(byte[] raw)
        {
            int count = ReadBinaryArrayCount(raw);
            if (count == 0)
            {
                return [];
            }

            var items = new string[count];
            int cursor = 20;
            for (int i = 0; i < count; i++)
            {
                int elemLen = BinaryPrimitives.ReadInt32BigEndian(raw.AsSpan(cursor, 4));
                cursor += 4;
                items[i] = elemLen <= 0 ? string.Empty : Encoding.UTF8.GetString(raw, cursor, elemLen);
                if (elemLen > 0)
                {
                    cursor += elemLen;
                }
            }

            return items;
        }

        private static byte[][] ParseBindParameters(byte[] payload, int fmtIdx)
        {
            int formatCount = BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(fmtIdx, 2));
            int idx = fmtIdx + 2 + (formatCount * 2);
            int paramCount = BinaryPrimitives.ReadInt16BigEndian(payload.AsSpan(idx, 2));
            idx += 2;
            var values = new byte[paramCount][];
            for (int i = 0; i < paramCount; i++)
            {
                int plen = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(idx, 4));
                idx += 4;
                if (plen <= 0)
                {
                    values[i] = [];
                }
                else
                {
                    values[i] = payload.AsSpan(idx, plen).ToArray();
                    idx += plen;
                }
            }

            return values;
        }

        private static void UpdateTx(string sql, ref byte txState)
        {
            if (sql.StartsWith("BEGIN", StringComparison.OrdinalIgnoreCase))
            {
                txState = (byte)'T';
            }
            else if (sql.StartsWith("COMMIT", StringComparison.OrdinalIgnoreCase)
                || sql.StartsWith("ROLLBACK", StringComparison.OrdinalIgnoreCase))
            {
                txState = (byte)'I';
            }
        }

        private static async Task<int> ReadHeaderAsync(NetworkStream stream, byte[] buf, CancellationToken ct)
        {
            int read = 0;
            while (read < 5)
            {
                int n = await stream.ReadAsync(buf.AsMemory(read, 5 - read), ct);
                if (n == 0)
                {
                    return 0;
                }

                read += n;
            }

            return read;
        }

        private static string ReadCString(byte[] buf, int offset, out int next)
        {
            int end = Array.IndexOf(buf, (byte)0, offset);
            if (end < 0)
            {
                end = buf.Length;
            }

            next = Math.Min(buf.Length, end + 1);
            return Encoding.UTF8.GetString(buf, offset, end - offset);
        }

        private static void WriteSimple(List<byte> buf, byte t)
        {
            buf.Add(t);
            AddInt32(buf, 4);
        }

        private static void WriteParam(List<byte> buf, string k, string v)
        {
            byte[] kb = Encoding.UTF8.GetBytes(k);
            byte[] vb = Encoding.UTF8.GetBytes(v);
            buf.Add((byte)'S');
            AddInt32(buf, 4 + kb.Length + 1 + vb.Length + 1);
            buf.AddRange(kb);
            buf.Add(0);
            buf.AddRange(vb);
            buf.Add(0);
        }

        private static void WriteReady(List<byte> buf, byte state)
        {
            buf.Add((byte)'Z');
            AddInt32(buf, 5);
            buf.Add(state);
        }

        private static void WriteComplete(List<byte> buf, string tag)
        {
            byte[] tb = Encoding.UTF8.GetBytes(tag);
            buf.Add((byte)'C');
            AddInt32(buf, 4 + tb.Length + 1);
            buf.AddRange(tb);
            buf.Add(0);
        }

        private static void WriteRowDesc(List<byte> buf, int[] oids)
        {
            buf.Add((byte)'T');
            AddInt32(buf, 6 + (oids.Length * 21));
            AddInt16(buf, (short)oids.Length);
            for (int i = 0; i < oids.Length; i++)
            {
                buf.Add((byte)'c');
                buf.Add((byte)('0' + (i % 10)));
                buf.Add(0);
                AddInt32(buf, 0);
                AddInt16(buf, 0);
                AddInt32(buf, oids[i]);
                AddInt16(buf, oids[i] switch
                {
                    OidBool => 1,
                    OidInt4 => 4,
                    OidInt8 or OidTimestampTz => 8,
                    OidUuid => 16,
                    _ => -1,
                });
                AddInt32(buf, -1);
                AddInt16(buf, 1);
            }
        }

        private static void WriteRow(List<byte> buf, byte[]?[] cols)
        {
            int body = 2;
            foreach (byte[]? c in cols)
            {
                body += 4 + (c?.Length ?? 0);
            }

            buf.Add((byte)'D');
            AddInt32(buf, 4 + body);
            AddInt16(buf, (short)cols.Length);
            foreach (byte[]? c in cols)
            {
                if (c is null)
                {
                    AddInt32(buf, -1);
                }
                else
                {
                    AddInt32(buf, c.Length);
                    buf.AddRange(c);
                }
            }
        }

        private static byte[] EncodeBool(bool v) => [v ? (byte)1 : (byte)0];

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

        private static byte[] EncodeTimestamp(DateTime utc) => EncodeInt8((utc.Ticks - PgEpoch.Ticks) / 10);

        private static byte[] EncodeUuid(Guid g)
        {
            byte[] b = new byte[16];
            g.TryWriteBytes(b, bigEndian: true, out _);
            return b;
        }

        private static byte[] EncodeText(string s) => Encoding.UTF8.GetBytes(s);

        private static void AddInt16(List<byte> buf, short v)
        {
            Span<byte> s = stackalloc byte[2];
            BinaryPrimitives.WriteInt16BigEndian(s, v);
            buf.Add(s[0]);
            buf.Add(s[1]);
        }

        private static void AddInt32(List<byte> buf, int v)
        {
            Span<byte> s = stackalloc byte[4];
            BinaryPrimitives.WriteInt32BigEndian(s, v);
            buf.Add(s[0]);
            buf.Add(s[1]);
            buf.Add(s[2]);
            buf.Add(s[3]);
        }

        private sealed record RowSpec(int[] Oids, byte[]?[][] Rows, string Tag);
    }
}
