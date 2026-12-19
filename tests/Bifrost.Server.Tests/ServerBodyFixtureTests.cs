using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;

namespace Bifrost.Server.Tests;

/// <summary>
/// The start, signal, snapshot, memo and deployment fixtures of the contract equal the JSON of the
/// records that <c>Bifrost.Server</c> has today, written with the options of the server endpoints, so the
/// generated bodies change no wire form.
/// </summary>
public sealed class ServerBodyFixtureTests
{
    private static string FixturePath { get; } = Path.Combine(FindRepoRoot(), "src", "Bifrost.Platform.Contracts", "fixtures", "server-bodies-v1", "cases.json");

    [Test]
    public async Task StartFixtureEqualsTheRecord() => await AssertEqualAsync<ServerWorkflowStartRequest, WorkflowStartRequestV1>("WorkflowStartRequestV1");

    [Test]
    public async Task SignalFixtureEqualsTheRecord() => await AssertEqualAsync<ServerWorkflowSignalRequest, WorkflowSignalRequestV1>("WorkflowSignalRequestV1");

    [Test]
    public async Task SignalWithStartFixtureEqualsTheRecord() => await AssertEqualAsync<ServerWorkflowSignalWithStartRequest, WorkflowSignalWithStartRequestV1>("WorkflowSignalWithStartRequestV1");

    [Test]
    public async Task SnapshotFixtureEqualsTheRecord() => await AssertEqualAsync<ServerWorkflowSnapshot, WorkflowSnapshotV1>("WorkflowSnapshotV1");

    [Test]
    public async Task MemoFixtureEqualsTheRecord() => await AssertEqualAsync<ServerMemoWriteRequest, MemoWriteRequestV1>("MemoWriteRequestV1");

    [Test]
    public async Task DeploymentRegisterFixtureEqualsTheRecord() => await AssertEqualAsync<ServerRegisterDeploymentRequest, DeploymentRegisterRequestV1>("DeploymentRegisterRequestV1");

    [Test]
    public async Task DeploymentStatusFixtureEqualsTheRecord() => await AssertEqualAsync<ServerDeploymentStatus, DeploymentStatusV1>("DeploymentStatusV1");

    /// <summary>A fixture that differs from the record in one member is detected.</summary>
    [Test]
    public async Task BrokenControl_ARenamedMemberIsNotEqual()
    {
        using var fixtures = JsonDocument.Parse(await File.ReadAllTextAsync(FixturePath));
        var json = fixtures.RootElement.GetProperty("MemoWriteRequestV1").GetRawText().Replace("\"schemaId\"", "\"schema_id\"", StringComparison.Ordinal);
        using var broken = JsonDocument.Parse(json);
        await Assert.That(RoundTrips<ServerMemoWriteRequest>(broken.RootElement)).IsFalse();
    }

    /// <summary>
    /// The fixture round-trips through the server record with the serializer
    /// options that the server endpoints use, and through the generated body
    /// with the contract options. The fixtures hold generations and counts
    /// above <see cref="int.MaxValue"/>, so a narrowed member fails here.
    /// </summary>
    private static async Task AssertEqualAsync<TRecord, TBody>(string name)
    {
        using var fixtures = JsonDocument.Parse(await File.ReadAllTextAsync(FixturePath));
        await Assert.That(RoundTrips<TRecord>(fixtures.RootElement.GetProperty(name))).IsTrue()
            .Because($"{name} must equal the JSON of {typeof(TRecord).Name}.");
        var body = fixtures.RootElement.GetProperty(name).Deserialize<TBody>(ContractsJson.Options);
        await Assert.That(JsonElement.DeepEquals(fixtures.RootElement.GetProperty(name), JsonSerializer.SerializeToElement(body, ContractsJson.Options)))
            .IsTrue().Because($"{name} must round-trip through {typeof(TBody).Name}.");
    }

    private static bool RoundTrips<TRecord>(JsonElement fixture)
    {
        var value = fixture.Deserialize<TRecord>(ServerWireJson.Options);
        var copy = JsonSerializer.SerializeToElement(value, ServerWireJson.Options);
        return JsonElement.DeepEquals(fixture, copy);
    }

    private static string FindRepoRoot()
    {
        var directory = AppContext.BaseDirectory;
        while (directory is not null && !File.Exists(Path.Combine(directory, "bifrost.slnx")))
        {
            directory = Path.GetDirectoryName(directory);
        }

        return directory ?? throw new InvalidOperationException("The repository root was not found.");
    }
}
