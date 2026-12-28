// =============================================================================
// <copyright file="ServerRegistrationLifetimeTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.DependencyInjection;
using TUnit.Core;

namespace Bifrost.Server.Tests;

/// <summary>Registered transports are owned throughout construction, including when a dependency fails.</summary>
public sealed class ServerRegistrationLifetimeTests
{
    [Test]
    [Arguments(typeof(HttpStepExecutor), 1)]
    [Arguments(typeof(HttpRemoteContinuationBindings), 1)]
    [Arguments(typeof(ServerDeploymentRegistry), 2)]
    public async Task FailedActivationReleasesEveryTransportBeforeProviderShutdown(Type service, int expected)
    {
        var transports = new TransportFactory();
        var services = new ServiceCollection();
        services.AddBifrostServer("Host=127.0.0.1;Database=unused", transports.Configure);
        services.AddSingleton<IServerHandlerEndpointResolver>(static _ => throw new MissingEndpointException());

        await using (var provider = services.BuildServiceProvider())
        {
            await Assert.That(() => provider.GetRequiredService(service)).Throws<MissingEndpointException>();
            await transports.AssertCountsAsync(expected, disposed: 1);
        }

        await transports.AssertCountsAsync(expected, disposed: 1);
    }

    [Test]
    public async Task SuccessfulActivationKeepsEveryTransportUntilProviderShutdown()
    {
        var transports = new TransportFactory();
        var services = new ServiceCollection();
        services.AddBifrostServer("Host=127.0.0.1;Database=unused", transports.Configure);

        await using (var provider = services.BuildServiceProvider())
        {
            _ = provider.GetRequiredService<HttpStepExecutor>();
            _ = provider.GetRequiredService<ServerDeploymentRegistry>();
            _ = provider.GetRequiredService<HttpRemoteContinuationBindings>();
            await transports.AssertCountsAsync(3, disposed: 0);
        }

        await transports.AssertCountsAsync(3, disposed: 1);
    }

    private sealed class MissingEndpointException : Exception;

    private sealed class TransportFactory
    {
        private readonly List<Counter> counters = [];

        internal void Configure(BifrostServerOptions options)
        {
            options.LeaseSigningKey = new byte[32];
            options.HandlerHttpMessageHandlerFactory = this.Create;
        }

        internal async Task AssertCountsAsync(int expected, int disposed)
        {
            await Assert.That(this.counters.Count).IsEqualTo(expected);
            foreach (var counter in this.counters)
            {
                await Assert.That(counter.Disposals).IsEqualTo(disposed);
            }
        }

        private HttpMessageHandler Create()
        {
            var counter = new Counter();
            this.counters.Add(counter);
            return new ProbeTransport(counter);
        }
    }

    private sealed class Counter
    {
        public int Disposals { get; set; }
    }

    private sealed class ProbeTransport(Counter counter) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("Registration must not contact the handler.");

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                counter.Disposals++;
            }

            base.Dispose(disposing);
        }
    }
}
