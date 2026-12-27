// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.TenantLimits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Net;
using Bifrost.Contracts.Generated;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bifrost.Server.Tests;

public sealed partial class ServerDeploymentRegistryTests
{
    /// <summary>
    /// The server does not apply the <c>perTenantConcurrency</c> of a published pool. It accepts the program and logs
    /// each pool in which one tenant can run more steps than the program states: one time at publish and one time at
    /// activation. A repeated call logs nothing. A pool that the server does not serve runs in the default pool, so its
    /// value is compared with the limit of the default pool.
    /// </summary>
    [Test]
    public async Task PublishAndActivationReportATenantLimitThatTheServerDoesNotApply()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireDatabase());
        await using var server = await StartPortableHostAsync(db.ConnectionString, counter: null, configure: static opts =>
        {
            opts.DefaultPoolCapacity = 16;
            opts.AddPool("tight", 8);
            opts.AddPool("open", 8);
        });
        using var log = new TenantLimitLog();
        server.App.Services.GetRequiredService<ILoggerFactory>().AddProvider(log);
        var program = TenantLimitProgram(("tight", 2), ("open", 8), ("elsewhere", 1));
        string[] expected =
        [
            $"The program {program.Digest} states for its pool elsewhere a perTenantConcurrency of 1. The server does not apply it. In the served pool default, one tenant can run 16 steps at the same time.",
            $"The program {program.Digest} states for its pool tight a perTenantConcurrency of 2. The server does not apply it. In the served pool tight, one tenant can run 8 steps at the same time.",
        ];
        using var http = PublisherClient(server.BaseUri);
        var publish = new ProgramPublishRequestV1 { Format = 4, Digest = program.Digest, Document = program.PortableJson };

        using var published = await http.PostAsync("/bifrost/v1/programs:publish", JsonBody(publish));
        await Assert.That(published.StatusCode).IsEqualTo(HttpStatusCode.Created);
        await Assert.That(log.Take()).IsEquivalentTo(expected);
        using var repeated = await http.PostAsync("/bifrost/v1/programs:publish", JsonBody(publish));
        await Assert.That(repeated.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(log.Take()).IsEmpty();

        await ActivateAsync(server.BaseUri, program);
        await Assert.That(log.Take()).IsEquivalentTo(expected);
        await ActivateAsync(server.BaseUri, program);
        await Assert.That(log.Take()).IsEmpty();

        await PublishAsync(server.BaseUri, TenantLimitProgram(("tight", 8), ("open", 9)));
        await Assert.That(log.Take()).IsEmpty();
    }

    /// <summary>A program with one job for each pool. Its one workflow runs the job of the first pool.</summary>
    private static CompiledService TenantLimitProgram(params (string Pool, int PerTenant)[] pools)
    {
        string poolDefinitions = string.Join(',', pools.Select(static pool =>
            $$"""{"key":"{{pool.Pool}}","ordering":"FirstInFirstOut","capacity":64,"perTenantConcurrency":{{pool.PerTenant}},"minimumCapacity":1,"maximumCapacity":64}"""));
        string jobDefinitions = string.Join(',', pools.Select(static pool =>
            $$"""{"key":{"name":"add-{{pool.Pool}}","version":1},"pool":"{{pool.Pool}}","inputSchema":"{{PortableSchema}}","resultSchema":"{{PortableSchema}}","recovery":"Idempotent","receiptRetention":"PT86400S","handler":"accounts.add"}"""));
        string json = $$"""
            {"formatVersion":4,"serviceKey":"accounts",
             "schemas":[{"id":"{{PortableSchema}}","digest":"{{PortableShapeDigest}}","shape":{{PortableShape}}}],
             "pools":[{{poolDefinitions}}],
             "jobs":[{{jobDefinitions}}],
             "workflows":[{{TwoStepFlow("limit-flow", "add-" + pools[0].Pool, "add-" + pools[0].Pool)}}],
             "schedules":[],"requiredCapabilities":[],"roleContracts":[],"imports":[]}
            """;
        var compilation = ServiceCompiler.CompileJson(json);
        return compilation.IsSuccess && compilation.Service is { } service
            ? service
            : throw new InvalidOperationException("The program did not compile: " + string.Join("; ", compilation.Diagnostics.Select(static d => $"{d.Code} {d.Path} {d.Message}")));
    }

    /// <summary>Keeps the messages of the event <c>TenantLimitNotApplied</c>.</summary>
    private sealed class TenantLimitLog : ILoggerProvider, ILogger
    {
        private ConcurrentQueue<string> messages = new();

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (eventId.Name == "TenantLimitNotApplied" && logLevel == LogLevel.Warning)
            {
                this.messages.Enqueue(formatter(state, exception));
            }
        }

        public void Dispose()
        {
        }

        internal string[] Take() => [.. Interlocked.Exchange(ref this.messages, new())];
    }
}
