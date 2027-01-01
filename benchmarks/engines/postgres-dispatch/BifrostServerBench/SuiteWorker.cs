// =============================================================================
// <copyright file="SuiteWorker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts.Generated;
using Bifrost.Server.Sdk;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>The SDK worker of a suite cell. It serves the handlers of one workload over HTTP/2.</summary>
internal static class SuiteWorker
{
    private static readonly JsonSerializerOptions StateJson = Bifrost.Buffers.BifrostJsonOptions.Create(
        JsonSerializerDefaults.Web,
        static options => options.DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull);

    public static JsonElement ToJson(SuiteState state) => JsonSerializer.SerializeToElement(state, StateJson);

    /// <summary>
    /// Starts the worker on a loopback port. With <paramref name="keys"/> it refuses a dispatch without a valid signature and signs its
    /// callbacks. <paramref name="around"/> runs for each handler call and calls the body of the handler.
    /// </summary>
    public static async Task<Program.RunningApp> StartAsync(
        BenchProfile profile, SuiteWorkload workload, Uri callbacks, SuiteKeys? keys, int port, ISuiteSite site, Func<SuiteStep, Func<Task<SuiteState>>, Task<SuiteState>> around)
    {
        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = keys is null ? Environments.Development : Environments.Production });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = profile.Int("contract.http2_max_streams");
            kestrel.Listen(IPAddress.Loopback, port, listen =>
            {
                listen.Protocols = HttpProtocols.Http2;
                if (keys?.Tls is not { } tls)
                {
                    return;
                }

                using X509Certificate2 peer = tls.LoadServer();
                SuiteTls.Listen(listen, tls.LoadWorker(), peer);
            });
        });
        builder.Services.AddBifrostHandlerSdk(
            sdk =>
            {
                sdk.DeploymentName = SuiteClient.Deployment;
                sdk.ServerBaseUri = callbacks;
                sdk.AutoRegisterDeployment = false;
                if (keys is not null)
                {
                    sdk.TransportSigningKey = keys.Transport;
                    sdk.TransportSigningKeyId = SuiteKeys.TransportId;
                }

                if (keys?.Tls is not { } tls)
                {
                    return;
                }

                sdk.RequireClientCertificate = true;
                using X509Certificate2 server = tls.LoadServer();
                sdk.AllowedClientCertificateThumbprints.Add(server.Thumbprint);
                sdk.ServerHttpMessageHandlerFactory = () => SuiteTls.Dial(tls.LoadWorker(), tls.LoadServer());
            },
            registry =>
            {
                foreach (string job in workload.Jobs)
                {
                    registry.AddJobContract(new HandlerJobContractV1
                    {
                        JobName = job,
                        JobVersion = 1,
                        RequestSchemaId = SuiteProgram.Schema,
                        RequestSchemaDigest = workload.Program.SchemaDigest,
                        ResultSchemaId = SuiteProgram.Schema,
                        ResultSchemaDigest = workload.Program.SchemaDigest,
                    }).AddRawJobHandler(
                        job,
                        1,
                        (context, input, cancellationToken) =>
                        {
                            var state = input.Deserialize<SuiteState>(StateJson) ?? throw new InvalidOperationException("Missing step state.");
                            return RunAroundAsync(new SuiteStep(context, job, state, site), workload, around, cancellationToken);
                        },
                        SuiteProgram.Schema,
                        SuiteProgram.Schema);
                }
            });
        WebApplication app = builder.Build();
        app.MapBifrostHandlerSdk();
        await app.StartAsync();
        return new Program.RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async ValueTask<JsonElement> RunAroundAsync(
        SuiteStep step,
        SuiteWorkload workload,
        Func<SuiteStep, Func<Task<SuiteState>>, Task<SuiteState>> around,
        CancellationToken cancellationToken) =>
        ToJson(await around(step, () => workload.Body(step, cancellationToken).AsTask()));
}
