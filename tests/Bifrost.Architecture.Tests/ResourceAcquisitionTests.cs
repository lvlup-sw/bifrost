// =============================================================================
// <copyright file="ResourceAcquisitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Concurrency;

namespace Bifrost.Architecture.Tests;

/// <summary>Checks ownership on failed setup, handoff and reuse of an acquisition slot.</summary>
public sealed class ResourceAcquisitionTests
{
    [Test]
    public async Task DisposingAnOldCopyCannotReleaseItsSuccessor()
    {
        var releases = new List<string>();
        using (var first = ResourceAcquisition.Own(new Probe(releases, "first")))
        {
            var copy = first;
            using var transferred = first.Transfer();
            using var next = ResourceAcquisition.Own(new Probe(releases, "second"));
            copy.Dispose();
            await Assert.That(releases).IsEmpty();
            await Assert.That(() => copy.Value).Throws<ObjectDisposedException>();
        }

        await Assert.That(releases.SequenceEqual(["second", "first"])).IsTrue();
    }

    [Test]
    public async Task FailedOwnerConstructionKeepsCleanupArmed()
    {
        var releases = new List<string>();
        await Assert.That(async () =>
        {
            await using var setup = ResourceAcquisition.OwnAsync(new Probe(releases, "partial"));
            await Task.Yield();
            await using var transferred = setup.TransferTo(Reject(setup.Value));
        }).Throws<InvalidOperationException>();
        await Assert.That(releases.SequenceEqual(["partial"])).IsTrue();

        static Probe Reject(Probe value) => throw new InvalidOperationException(value.Name);
    }

    [Test]
    public async Task AsyncHandoffKeepsOnlyTheFinalOwnerResponsible()
    {
        var releases = new List<string>();
        await using (var setup = ResourceAcquisition.OwnAsync(new Probe(releases, "complete")))
        {
            await using var receiver = setup.TransferTo(new Receiver(setup.Value));
            await setup.DisposeAsync();
            await Assert.That(releases).IsEmpty();
        }

        await Assert.That(releases.SequenceEqual(["complete"])).IsTrue();
    }

    private sealed class Receiver(Probe resource) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => resource.DisposeAsync();
    }

    private sealed class Probe(List<string> releases, string name) : IDisposable, IAsyncDisposable
    {
        internal string Name { get; } = name;

        public void Dispose() => releases.Add(this.Name);

        public ValueTask DisposeAsync()
        {
            this.Dispose();
            return default;
        }
    }
}
