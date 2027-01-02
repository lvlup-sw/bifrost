// =============================================================================
// <copyright file="Wave2RulesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// Positive and broken-control unit tests for all Wave 2 Roslyn rules:
/// <c>BFI000</c> (VSTHRD002/VSTHRD103 suppression guard), <c>BFI002</c>, <c>BFI003</c>,
/// widened <c>BFI004</c> (32-bit duration narrowing), <c>BFI006</c>, <c>BFI008</c> (detached
/// launches, discard catches, and AST-dominance sync-over-async), <c>BFI010</c>, and
/// <c>BFI011</c>–<c>BFI018</c>.
/// </summary>
public sealed class Wave2RulesTests
{
    [Test]
    public async Task Bfi002RejectsEnlistedCommitAndAllowsOwner()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi002, """
            "participants": ["Fixture.Participant"],
            "owners": ["Fixture.TxOwner"]
            """);
        const string source = """
            namespace Fixture;
            public sealed class FakeTransaction { public void Commit() { } }
            public sealed class Participant { public void Bad(FakeTransaction tx) => tx.Commit(); }
            public sealed class TxOwner { public void Good(FakeTransaction tx) => tx.Commit(); }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi002]);
    }

    [Test]
    public async Task Bfi003RejectsStagedPublicationWithoutReceiptAndAllowsWithReceipt()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi003, """
            "stagingTypes": ["Fixture.Stager"],
            "receipts": ["Fixture.CommittedMoveReceipt"],
            "symbols": ["Fixture.Gate.Open"]
            """);
        const string source = """
            namespace Fixture;
            public readonly struct CommittedMoveReceipt { }
            public static class Gate
            {
                public static void Open() { }
                public static void Open(CommittedMoveReceipt receipt) { }
            }
            public sealed class Stager
            {
                public void Bad() => Gate.Open();
                public void Good(CommittedMoveReceipt receipt) => Gate.Open(receipt);
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi003]);
    }

    [Test]
    public async Task Bfi004RejectsLossyInt32MillisecondNarrowingOnTimeSpan()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi004, """
            "boundaries": [],
            "identityTypes": [],
            "checkDurationNarrowing": true
            """);
        const string source = """
            using System;
            namespace Fixture;
            public sealed class SleepPlanner
            {
                public int BadCast(TimeSpan delay) => (int)delay.TotalMilliseconds;
                public int BadConvert(TimeSpan delay) => Convert.ToInt32(delay.TotalMilliseconds);
                public double BadClamp(TimeSpan delay) => Math.Min(delay.TotalMilliseconds, int.MaxValue);
                public long Good(TimeSpan delay) => (long)delay.TotalMilliseconds;
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi004, BfiCatalog.Bfi004, BfiCatalog.Bfi004]);
    }

    [Test]
    public async Task Bfi006RejectsBoundedWriterBypassWithoutReservation()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi006, """
            "owners": ["Fixture.PoolOwner"],
            "receipts": ["Fixture.SlotReservation"],
            "symbols": ["Fixture.Lane.Execute"]
            """);
        const string source = """
            namespace Fixture;
            public readonly struct SlotReservation { }
            public static class Lane
            {
                public static void Execute() { }
                public static void Execute(SlotReservation reservation) { }
            }
            public sealed class Caller
            {
                public void Bad() => Lane.Execute();
                public void Good(SlotReservation r) => Lane.Execute(r);
            }
            public sealed class PoolOwner
            {
                public void GoodOwner() => Lane.Execute();
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi006]);
    }

    [Test]
    public async Task Bfi008RejectsDetachedLaunchDiscardCatchAndSyncOverAsyncWhileAllowingIsCompletedDominatedFastPath()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi008, """
            "owners": ["Fixture.TrackedLoopOwner"]
            """);
        const string source = """
            using System;
            using System.Threading.Tasks;
            namespace Fixture;
            public sealed class Worker
            {
                public void BadDetached() => _ = Task.Run(() => 1);
                public int BadBlocking(Task<int> t) => t.GetAwaiter().GetResult();
                public int BadBlockingResult(ValueTask<int> vt) => vt.Result;
                public void BadEventHandler(Task t)
                {
                    Action handler = () => t.GetAwaiter().GetResult();
                    handler();
                }
                public void BadDiscardCatch()
                {
                    try { throw new InvalidOperationException(); }
                    catch (Exception ex) { _ = ex; }
                }
                public int GoodFastPath(ValueTask<int> vt)
                {
                    if (vt.IsCompletedSuccessfully)
                    {
                        return vt.Result;
                    }
                    return 0;
                }
                public int GoodEarlyExit(Task<int> t)
                {
                    if (!t.IsCompleted)
                    {
                        return 0;
                    }
                    return t.GetAwaiter().GetResult();
                }
            }
            public sealed class TrackedLoopOwner
            {
                public Task GoodRun() => Task.Run(() => 1);
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([
            BfiCatalog.Bfi008,
            BfiCatalog.Bfi008,
            BfiCatalog.Bfi008,
            BfiCatalog.Bfi008,
            BfiCatalog.Bfi008,
            BfiCatalog.Bfi008,
        ]);
    }

    [Test]
    public async Task Bfi008RejectsDeadlinePaddingInsideTimerOwnersAndAcceptsRelativeDelay()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi008, """
            "owners": ["Fixture.WakeTimer"],
            "lists": {
              "wakePaddingOwners": ["Bifrost.Concurrency.WakeHorizonPolicy"]
            }
            """);
        const string source = """
            using System;
            namespace Fixture
            {
                public sealed class WakeTimer
                {
                    public DateTimeOffset Padded(DateTimeOffset dueAt) => dueAt + TimeSpan.FromMilliseconds(15);
                    public DateTimeOffset AlsoPadded(DateTimeOffset wakeUtc) => wakeUtc.Add(TimeSpan.FromTicks(1));
                    public DateTime Shifted(DateTime deadline) => deadline.AddSeconds(1);
                    public DateTimeOffset MicrosPadded(DateTimeOffset dueAt) => dueAt + TimeSpan.FromMilliseconds(0, 1000);
                    public DateTimeOffset MicrosAdded(DateTimeOffset wakeUtc) => wakeUtc.Add(TimeSpan.FromMilliseconds(0, 1000));
                    public DateTimeOffset ZeroNetPlus(DateTimeOffset dueAt) => dueAt + TimeSpan.FromMilliseconds(1, -1000);
                    public DateTimeOffset ZeroNetAdd(DateTimeOffset wakeUtc) => wakeUtc.Add(TimeSpan.FromMilliseconds(1, -1000));
                    public DateTimeOffset Relative(DateTimeOffset now) => now + TimeSpan.FromMinutes(1);
                    public DateTimeOffset Earlier(DateTimeOffset dueAt) => dueAt + TimeSpan.FromSeconds(-1);
                    public DateTimeOffset Zero(DateTimeOffset dueAt) => dueAt.AddMilliseconds(0);
                }
            }
            namespace Bifrost.Concurrency
            {
                internal static class WakeHorizonPolicy
                {
                    public static DateTimeOffset Retry(DateTimeOffset wakeAt) => wakeAt.AddMilliseconds(5);
                }
            }
            """;
        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);
        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi008, BfiCatalog.Bfi008, BfiCatalog.Bfi008, BfiCatalog.Bfi008, BfiCatalog.Bfi008]);
    }

    [Test]
    public async Task Bfi000RejectsVsthrd002AndVsthrd103SuppressionsWhenBfi008IsActive()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi008, string.Empty);
        const string source = """
            using System.Diagnostics.CodeAnalysis;
            namespace Fixture;
            public sealed class Suppressed
            {
                [SuppressMessage("Usage", "VSTHRD002:Avoid problematic synchronous waits", Justification = "test")]
                public void One() { }

                public void Two()
                {
            #pragma warning disable VSTHRD103
                    _ = 1;
            #pragma warning restore VSTHRD103
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000, BfiCatalog.Bfi000]);
    }

    [Test]
    public async Task Bfi010ValidatesProviderCapabilityMembersUniquenessAndTestBinding()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi010, string.Empty);
        const string source = """
            using Bifrost.Conventions;
            namespace Fixture;

            [ProviderCapability("Deliver", RequiredMember = "DeliverAsync", TestBinding = "DeliveryTests")]
            public sealed class GoodProvider
            {
                public void DeliverAsync() { }
            }

            [ProviderCapability("Deliver", RequiredMember = "MissingAsync")]
            public sealed class BadProvider
            {
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi010, BfiCatalog.Bfi010]);
    }

    [Test]
    public async Task Bfi011RejectsUnscopedSlotReservationAndAllowsUsingOrTransfer()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi011, string.Empty);
        const string source = """
            using System;
            namespace Fixture;
            public readonly struct SlotReservation : IDisposable { public void Dispose() { } }
            public sealed class Reservations
            {
                public static SlotReservation Acquire() => default;
                public void Bad()
                {
                    var leaked = Acquire();
                    _ = leaked;
                }
                public void GoodUsing()
                {
                    using var scoped = Acquire();
                }
                public SlotReservation GoodTransfer() => Acquire();
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    public async Task Bfi012RejectsRawHttpClientAndAllowsHttp2RelayClient()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi012, string.Empty);
        const string source = """
            using System.Net.Http;
            namespace Fixture;
            public sealed class BadCaller
            {
                public HttpClient Create() => new HttpClient();
                public HttpRequestMessage Req() => new HttpRequestMessage();
            }
            public sealed class Http2RelayClient
            {
                public HttpClient Create() => new HttpClient();
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi012, BfiCatalog.Bfi012]);
    }

    [Test]
    public async Task Bfi013RejectsTaskDelayRawZipCreateDatabaseAndBlockingWaitsInTests()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi013, string.Empty);
        const string createDbToken = "CREATE " + "DATABASE test_db";
        string source = $$"""
            using System;
            using System.Linq;
            using System.Threading.Tasks;
            using Bifrost.Conventions;
            namespace Fixture;
            public sealed class SampleTests
            {
                public async Task Bad(Task<int> t, int[] a, int[] b)
                {
                    await Task.Delay(10);
                    _ = a.Zip(b);
                    _ = "{{createDbToken}}";
                    _ = t.Result;
                }

                [LockWaitTimingControl]
                public Task GoodLockProbe() => Task.Delay(10);

                public Task GoodFakeTime(TimeProvider time) => Task.Delay(TimeSpan.FromSeconds(1), time);
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi013, BfiCatalog.Bfi013, BfiCatalog.Bfi013, BfiCatalog.Bfi013]);
    }

    [Test]
    public async Task Bfi014RejectsUnexplainedPostfixNullForgivingAndAllowsJustifiedOne()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi014, string.Empty);
        const string source = """
            namespace Fixture;
            public sealed class NullForgivingSample
            {
                public int Bad(string? s) => s!.Length;

                public int BadInBlock(string? s)
                {
                    return s!.Length;
                }

                // Non-null invariant guaranteed by caller contract.
                public int GoodPrevLine(string? s) => s!.Length;

                public int GoodSameLine(string? s) => s!.Length; // Verified non-null above.

                /// <summary>Caller guarantees non-null payload before indexing.</summary>
                public int GoodWithXmlDoc(string? s)
                {
                    return s!.Length;
                }

                public string GoodNullLiteralSentinel() => null!;

                public int GoodFlowNotNull(string? s)
                {
                    if (s is null)
                    {
                        return 0;
                    }

                    return s!.Length;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi014, BfiCatalog.Bfi014]);
    }

    [Test]
    public async Task Bfi015RejectsOptionalInitOnCanonicalTransitionAndUnannotatedOutcome()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi015, string.Empty);
        const string source = """
            using Bifrost.Conventions;
            namespace Fixture;

            [CanonicalTransition]
            public sealed record BadTransition(string Pool, int Retries = 0)
            {
                public string? SideChannel { get; init; }
            }

            [CanonicalTransition]
            public sealed record GoodTransition(string Pool, int Retries);

            public enum UnannotatedOutcome { A, B }

            [ClosedOutcome]
            public enum AnnotatedOutcome { A, B }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi015, BfiCatalog.Bfi015, BfiCatalog.Bfi015]);
    }

    [Test]
    public async Task Bfi015RejectsRawStringStagedJsonOnCanonicalTransition()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi015, string.Empty);
        const string source = """
            using Bifrost.Conventions;
            namespace Fixture;

            [ClosedOutcome]
            public abstract record StagedDispatchEnvelope
            {
                public sealed record Reconstructible(string Metadata) : StagedDispatchEnvelope;
                public sealed record Explicit(string Json) : StagedDispatchEnvelope;
            }

            [CanonicalTransition]
            public sealed class BadTransition
            {
                public string StagedJson => "{}";
            }

            [CanonicalTransition]
            public sealed class GoodTransition
            {
                public StagedDispatchEnvelope StagedDispatch => new StagedDispatchEnvelope.Reconstructible("{}");
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi015]);
    }

    [Test]
    public async Task Bfi016RejectsBareReplayKeyAndAllowsContentCheckedOperation()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi016, """
            "boundaries": ["Fixture.Store"]
            """);
        const string source = """
            using System;
            namespace Fixture;
            public readonly record struct ContentCheckedOperation<T>(string Key);
            public sealed class Store
            {
                public void BadString(string operationKey) { }
                public void BadGuid(Guid idempotencyKey) { }
                public void Good(ContentCheckedOperation<int> op) { }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi016, BfiCatalog.Bfi016]);
    }

    [Test]
    public async Task Bfi017RejectsRawEndpointMappingOutsideAuthenticatedRouteBuilders()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi017, string.Empty);
        const string source = """
            namespace Microsoft.AspNetCore.Builder
            {
                public interface IEndpointRouteBuilder { }
                public static class EndpointRouteBuilderExtensions
                {
                    public static void MapPost(this IEndpointRouteBuilder app, string pattern) { }
                }
            }
            namespace Fixture
            {
                using Microsoft.AspNetCore.Builder;
                public static class Routes
                {
                    public static void MapBad(IEndpointRouteBuilder app) => app.MapPost("/v1/unauth");
                    public static void MapPeerAuthenticatedPost(IEndpointRouteBuilder app, string path) => app.MapPost(path);
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi017]);
    }

    [Test]
    public async Task Bfi018RejectsSplitTryRemoveVolatileWakeFlagAndUnorderedDictionaryFirst()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi018, string.Empty);
        const string source = """
            using System.Collections.Concurrent;
            using System.Collections.Generic;
            using System.Linq;
            namespace Fixture;
            public sealed class BadConcurrency
            {
                private volatile bool wakePending;

                public void SplitRemove(ConcurrentDictionary<string, int> map, string k)
                {
                    if (map.TryGetValue(k, out var existing))
                    {
                        map.TryRemove(k, out _);
                    }
                    _ = this.wakePending;
                }

                public void AtomicRemove(ConcurrentDictionary<string, int> map, string k)
                {
                    if (map.TryGetValue(k, out var existing))
                    {
                        map.TryRemove(KeyValuePair.Create(k, existing));
                    }
                }

                public int BadUnordered(Dictionary<string, int> map) => map.Values.First();
                public int GoodOrdered(Dictionary<string, int> map) => map.Values.OrderBy(x => x).First();
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi018, BfiCatalog.Bfi018, BfiCatalog.Bfi018]);
    }

    [Test]
    public async Task Bfi014RejectsUnrelatedBranchGuardElementAccessAndThisField()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi014, string.Empty);
        const string source = """
            namespace Fixture;
            public sealed class UnjustifiedNullForgivingSamples
            {
                private string? field;

                public int BadElementAccess(string?[] items) => items[0]!.Length;

                public int BadThisField() => this.field!.Length;

                public int BadUnrelatedIfBranch(bool enabled, string? s)
                {
                    if (enabled)
                    {
                        return s!.Length;
                    }

                    return 0;
                }

                public int BadUnrelatedPriorNull(string? s)
                {
                    string? other = null;
                    _ = other;
                    return s!.Length;
                }

                public int GoodRelatedIfBranch(string? s)
                {
                    if (s is not null)
                    {
                        return s!.Length;
                    }

                    return 0;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi014, BfiCatalog.Bfi014, BfiCatalog.Bfi014, BfiCatalog.Bfi014]);
    }

    [Test]
    [Arguments("if (other is null) System.Console.WriteLine(s); return s!.Length;", true)]
    [Arguments("if (s is null) System.Console.WriteLine(s); return s!.Length;", true)]
    [Arguments("if (s is null) return 0; s = null; return s!.Length;", true)]
    [Arguments("if (a.Value != null) return b.Value!.Length; return 0;", true)]
    [Arguments("return s is null ? s!.Length : 0;", true)]
    [Arguments("return s is not null || s!.Length > 0 ? 1 : 0;", true)]
    [Arguments("return s switch { null => s!.Length, _ => 0 };", true)]
    [Arguments("return GetMethod(nameof(Value))!.Length;", true)]
    [Arguments("return typeof(Sample).GetMethod(nameof(Value))!.Name.Length;", true)]
    [Arguments("if (a.Value != null) return a.Value!.Length; return 0;", false)]
    [Arguments("if (s is null) throw new System.Exception(); return s!.Length;", false)]
    [Arguments("System.ArgumentNullException.ThrowIfNull(s); return s!.Length;", false)]
    [Arguments("return s is null ? 0 : s!.Length;", false)]
    [Arguments("return s is not null && s!.Length > 0 ? 1 : 0;", false)]
    [Arguments("return s switch { null => 0, _ => s!.Length };", false)]
    public async Task Bfi014RequiresNonNullFlowForTheExactOperand(string body, bool expectDiagnostic)
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi014, string.Empty);
        var source = $$"""
            namespace Fixture;
            public sealed class Sample
            {
                public string? Value { get; set; }
                private static string? GetMethod(string name) => null;
                public int Read(string? s, string? other, Sample a, Sample b)
                {
                    {{body}}
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        if (expectDiagnostic)
        {
            await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi014]);
            await Assert.That(result.Diagnostics[0].Location.SourceSpan.Start).IsEqualTo(source.IndexOf("!.", StringComparison.Ordinal));
        }
        else
        {
            await Assert.That(result.Ids).IsEmpty();
        }
    }

    [Test]
    public async Task Bfi014DoesNotTrustAnAssertionInsideALocalFunction()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi014, string.Empty);
        const string source = """
            using System.Threading.Tasks;
            using TUnit.Assertions;
            using TUnit.Assertions.Extensions;

            public sealed class Sample
            {
                public async Task Check(string? value)
                {
                    await Assert.That(value).IsNotNull();
                    value = null;
                    int Deferred() => value!.Length;
                    _ = Deferred();
                }

                public async Task CheckBefore(string? value)
                {
                    await Assert.That(value).IsNotNull();
                    int Deferred() => value!.Length;
                    value = null;
                    _ = Deferred();
                }
            }
            """;
        var result = await AnalyzerHarness.RunAsync(source, scope, productReferences: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi014, BfiCatalog.Bfi014]);
    }

    [Test]
    public async Task Bfi014OnlyTrustsTUnitAssertionsForTheGuardedValue()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi014, string.Empty);
        const string source = """
            using System;
            using System.Threading.Tasks;
            using TUnit.Assertions;
            using TUnit.Assertions.Extensions;

            public sealed class Sample
            {
                public string? Value { get; set; }
                private string? Read() => null;
                private static void Clear(ref string? value) => value = null;

                public async Task Check(Sample a, Sample b, string? s, int? n, string? captured)
                {
                    await Assert.That(a.Value).IsNotNull();
                    var valid = a.Value!.Length;
                    await Assert.That(a.Value).IsNotNull();
                    var wrongReceiver = b.Value!.Length;
                    await Assert.That(s).IsNull();
                    var wrongTest = s!.Length;
                    await Assert.That(Read()).IsNotNull();
                    var freshCall = Read()!.Length;
                    await Assert.That(n.HasValue).IsTrue();
                    var number = n!.Value;
                    await Assert.That(s).IsNotNull();
                    s = null;
                    var reset = s!.Length;
                    await Assert.That(s).IsNotNull();
                    Clear(ref s);
                    var changedByRef = s!.Length;
                    await Assert.That(captured).IsNotNull();
                    Func<int> deferred = () => captured!.Length;
                    captured = null;
                    await Assert.That(b.Value).IsNotNull();
                    b.Value = null;
                    var cleared = b.Value!.Length;
                    var error = await Assert.ThrowsAsync<Exception>(() => Task.FromException(new Exception()));
                    var message = error!.Message;
                    error = null;
                    var stale = error!.Message;
                }
            }
            """;
        var result = await AnalyzerHarness.RunAsync(source, scope, productReferences: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        var lines = source.Split('\n');
        var failures = result.Diagnostics.Select(d => lines[d.Location.GetLineSpan().StartLinePosition.Line].Trim());
        await Assert.That(failures).IsEquivalentTo([
            "var wrongReceiver = b.Value!.Length;",
            "var wrongTest = s!.Length;",
            "var freshCall = Read()!.Length;",
            "var reset = s!.Length;",
            "var changedByRef = s!.Length;",
            "Func<int> deferred = () => captured!.Length;",
            "var cleared = b.Value!.Length;",
            "var stale = error!.Message;",
        ]);
    }

    [Test]
    public async Task Bfi013RejectsReassignedReceiverAndMismatchedMemberChainCompletionGuards()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi013, string.Empty);
        const string source = """
            using System.Threading.Tasks;
            namespace Fixture;
            public sealed class Holder { public Task<int> Task { get; } = System.Threading.Tasks.Task.FromResult(1); }
            public sealed class SyncOverAsyncBypassSamples
            {
                public bool BadOrReassignment(Task<int> task, Task<int> pending) =>
                    !task.IsCompleted || ((task = pending) != null && task.Result > 0);

                public bool BadAndReassignment(Task<int> task, Task<int> pending) =>
                    task.IsCompleted && ((task = pending) != null && task.Result > 0);

                public bool BadMismatchedChain(Holder first, Holder second) =>
                    !first.Task.IsCompleted || second.Task.Result > 0;

                public bool GoodSameChain(Holder first) =>
                    !first.Task.IsCompleted || first.Task.Result > 0;
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi013, BfiCatalog.Bfi013, BfiCatalog.Bfi013]);
    }

    [Test]
    public async Task Bfi006RejectsDirectStepExecutorBypassAcrossPerRestrictionOwnersAndAllowsRegistry()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi006, """
            "restrictions": [
              {
                "symbols": ["Fixture.Lane.Dispatch"],
                "owners": ["Fixture.KernelService"],
                "receipts": ["Fixture.SlotReservation"],
                "entryPoint": "Lane.Dispatch(SlotReservation)"
              },
              {
                "symbols": ["Fixture.IStepExecutor.ExecuteAsync"],
                "owners": ["Fixture.PoolGrantRegistry"],
                "receipts": ["Fixture.StepDispatchToken"],
                "entryPoint": "PoolGrantRegistry.ExecuteAsync(IStepExecutor, StepDispatchToken)"
              }
            ]
            """);
        const string source = """
            namespace Fixture;
            public readonly struct SlotReservation { }
            public readonly struct StepDispatchToken { }
            public interface IStepExecutor { void ExecuteAsync(); }
            public static class Lane
            {
                public static void Dispatch() { }
                public static void Dispatch(SlotReservation reservation) { }
            }
            public sealed class PoolGrantRegistry
            {
                public void ExecuteAsync(IStepExecutor executor, StepDispatchToken token) => executor.ExecuteAsync();
            }
            public sealed class KernelService
            {
                public void GoodSlotOwner() => Lane.Dispatch();
                public void BadStepBypass(IStepExecutor executor) => executor.ExecuteAsync();
                public void GoodStepDispatch(PoolGrantRegistry registry, IStepExecutor executor, StepDispatchToken token) =>
                    registry.ExecuteAsync(executor, token);
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi006]);
    }

    [Test]
    public async Task Bfi011RejectsUnscopedStepDispatchTokenAndAllowsUsingScope()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi011, """
            "scopedResources": ["Fixture.StepDispatchToken"]
            """);
        const string source = """
            using System;
            namespace Fixture;
            public readonly struct StepDispatchToken : IDisposable { public void Dispose() { } }
            public sealed class GrantRegistry
            {
                public StepDispatchToken TryActivate() => new StepDispatchToken();
                public void BadLeak() { _ = TryActivate(); }
                public void GoodScoped() { using var token = TryActivate(); }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi011]);
    }

    [Test]
    public async Task Bfi022RejectsAdHocJsonSerializerOptionsAndZeroAllocViolations()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi022, """
            "lists": {
              "writerOwners": ["Fixture.PooledJsonWriterScope"],
              "sortOwners": ["Fixture.CanonicalJson"],
              "detachOwners": ["Fixture.DetachedJson"],
              "optionsOwners": ["Fixture.BifrostJsonOptions"],
              "zeroAllocTargets": ["Fixture.CanonicalJsonDigest"]
            },
            "settings": {
              "optionsEntryPoint": "BifrostJsonOptions",
              "zeroAllocEntryPoint": "JsonMarshal.GetRawUtf8Value"
            }
            """);
        const string source = """
            using System.Text.Json;
            namespace Fixture;
            public static class BifrostJsonOptions
            {
                public static JsonSerializerOptions GoodOwner() => new JsonSerializerOptions();
            }
            public sealed class BadCaller
            {
                public JsonSerializerOptions AdHoc() => new JsonSerializerOptions();
                public string AllowedOutsideCanonical(JsonElement e, JsonProperty p) => (e.GetString() ?? "") + p.Name;
            }
            public static class CanonicalJsonDigest
            {
                public static string BadAlloc(JsonElement e, JsonProperty p) => (e.GetString() ?? "") + p.Name;
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi022, BfiCatalog.Bfi022, BfiCatalog.Bfi022]);
    }
}
