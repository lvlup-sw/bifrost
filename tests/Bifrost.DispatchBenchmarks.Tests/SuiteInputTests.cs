// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

public sealed class SuiteInputTests
{
    [Test]
    public async Task ThePayloadGeneratorMatchesAllReferenceVectors()
    {
        await Assert.That(SuitePayload.VerifyVectors()).IsEqualTo(24);
        string vectors = await File.ReadAllTextAsync(Harness.PathOf("testdata/payloads.json"));
        using var wrong = JsonDocument.Parse(vectors.Replace("8a5999068b21d9e2", "8a5999068b21d9e3", StringComparison.Ordinal));
        await Assert.That(() => SuitePayload.VerifyVectors(wrong.RootElement)).Throws<InvalidOperationException>();
        using var empty = JsonDocument.Parse("[]");
        await Assert.That(() => SuitePayload.VerifyVectors(empty.RootElement)).Throws<InvalidOperationException>();
        await Assert.That(() => SuitePayload.Create("zeros", 657, 0, 64)).Throws<ArgumentException>();
    }

    [Test]
    public async Task TheProfileHasNoFallbackValues()
    {
        BenchProfile profile = TestProfile.Load();
        await Assert.That(profile.Sha256).IsEqualTo(Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(TestProfile.Json()))));
        await Assert.That((profile.Int("contract.retry.max_attempts"), profile.Has("contract.retry"), profile.Has("contract.retry.limit"))).IsEqualTo((3, true, false));
        await Assert.That(() => profile.Int("contract.retry.limit")).Throws<KeyNotFoundException>();
        await Assert.That(() => profile.Int("contract.retry")).Throws<InvalidDataException>();
        await Assert.That(() => profile.Text("contract.producers")).Throws<InvalidDataException>();
    }

    [Test]
    public async Task TheCensusNamesTheFirstDifferences()
    {
        (int, string)[] expected = [(0, "charge"), (0, "charge"), (1, "charge")];
        await Assert.That(SuiteCensus.Same("entries", expected, expected.Reverse())).IsEqualTo(3);
        await Assert.That(() => SuiteCensus.Same("entries", expected, [(0, "charge"), (1, "charge"), (2, "charge")])).Throws<InvalidOperationException>()
            .WithMessage("Census of entries failed with 2 differences. First: (0, charge): expected 2, observed 1; (2, charge): expected 0, observed 1.");
        await Assert.That(() => SuiteCensus.Equal("held slots", 0, 1)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task TheHandlerLogCountsConcurrentBodies()
    {
        var log = new HandlerLog();
        using (log.Enter(0, "a", 1))
        {
            using (log.Enter(1, "a", 1))
            {
                await Assert.That(log.Reset).Throws<InvalidOperationException>();
            }
        }

        log.Enter(1, "b", 2).Dispose();
        await Assert.That(log.Peak).IsEqualTo(2);
        SuiteCensus.Same("entries", [(0, "a", 1), (1, "a", 1), (1, "b", 2)], log.Entries.Select(entry => (entry.Run, entry.Step, entry.Attempt)));
        SuiteCensus.Same("bodies", [(0, "a"), (1, "a"), (1, "b")], log.Bodies.Select(body => (body.Run, body.Step)));
        log.Reset();
        await Assert.That((log.Peak, log.Entries.Count, log.Bodies.Count)).IsEqualTo((0, 0, 0));
    }

    [Test]
    public async Task ABodyThatEndsBeforeItsDelayFailsTheCensus()
    {
        await Assert.That(() => SuiteCensus.Delayed(2, 10, [new(0, "a", 9), new(1, "a", 30)])).ThrowsNothing();
        await Assert.That(() => SuiteCensus.Delayed(2, 10, [new(0, "a", 10), new(1, "b", 8.96)])).Throws<InvalidOperationException>()
            .WithMessage("1 of 2 bodies ended before their delay of 10 ms. First: b of run 1 took 9.0 ms.");
        await Assert.That(() => SuiteCensus.Delayed(2, 10, [new(0, "a", 10)])).Throws<InvalidOperationException>()
            .WithMessage("Census of bodies that wait 10 ms failed: expected 2, observed 1.");
    }

    [Test]
    public async Task ADelayNeverEndsTooEarly()
    {
        var log = new HandlerLog();
        await Task.WhenAll(Enumerable.Range(0, 200).Select(async run =>
        {
            using (log.Enter(run, "wait", 1))
            {
                await SuiteDelay.WaitAsync(20, CancellationToken.None);
            }
        }));
        await Assert.That(log.Bodies.Min(body => body.Ms)).IsGreaterThanOrEqualTo(20);
    }
}
