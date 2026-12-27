using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Bifrost.Aspire;

namespace Bifrost.Inspector.Tests;

public sealed class BifrostAspireExtensionsTests
{
    [Test]
    public async Task WithBifrostInspectorRegistersDashboardUrlAnnotationAndCallback()
    {
        var builder = DistributedApplication.CreateBuilder();
        var resource = builder.AddContainer("order-api", "bifrost/order-api", "latest")
            .WithHttpEndpoint(port: 5080, targetPort: 8080, name: "http")
            .WithBifrostInspector();

        var inspectorAnnotation = resource.Resource.Annotations
            .OfType<BifrostInspectorAnnotation>()
            .Single();
        await Assert.That(inspectorAnnotation.Path).IsEqualTo("/bifrost");
        await Assert.That(inspectorAnnotation.DisplayText).IsEqualTo("Workflows & Pools");
        await Assert.That(inspectorAnnotation.EndpointName).IsNull();

        var urlCallbacks = resource.Resource.Annotations
            .OfType<ResourceUrlsCallbackAnnotation>()
            .ToArray();
        await Assert.That(urlCallbacks).IsNotEmpty();

        var urls = new List<ResourceUrlAnnotation>
        {
            new() { Url = "http://localhost:5080", Endpoint = resource.GetEndpoint("http"), DisplayText = "Service root" },
        };
        var context = new ResourceUrlsCallbackContext(
            new DistributedApplicationExecutionContext(DistributedApplicationOperation.Run),
            resource.Resource,
            urls);

        foreach (var callback in urlCallbacks)
        {
            await callback.Callback(context);
        }

        await Assert.That(urls[0].DisplayText).IsEqualTo("Service root");
        await Assert.That(urls[0].Url).IsEqualTo("http://localhost:5080");
        await Assert.That(urls.Any(u => u.DisplayText == "Workflows & Pools" && u.Url.EndsWith("/bifrost", StringComparison.Ordinal)))
            .IsTrue();
    }

    [Test]
    public async Task WithBifrostInspectorSupportsNamedEndpointCustomization()
    {
        var builder = DistributedApplication.CreateBuilder();
        var resource = builder.AddContainer("custom-api", "bifrost/custom-api", "latest")
            .WithHttpEndpoint(port: 5090, targetPort: 8080, name: "management")
            .WithBifrostInspector(path: "ops/bifrost", displayText: "Bifrost Console", endpointName: "management");

        var inspectorAnnotation = resource.Resource.Annotations
            .OfType<BifrostInspectorAnnotation>()
            .Single();
        await Assert.That(inspectorAnnotation.Path).IsEqualTo("/ops/bifrost");
        await Assert.That(inspectorAnnotation.DisplayText).IsEqualTo("Bifrost Console");
        await Assert.That(inspectorAnnotation.EndpointName).IsEqualTo("management");

        var urlCallbacks = resource.Resource.Annotations
            .OfType<ResourceUrlsCallbackAnnotation>()
            .ToArray();
        await Assert.That(urlCallbacks).IsNotEmpty();
    }

    [Test]
    public async Task WithBifrostTelemetryConfiguresMeterActivitySourceAndExperimentalOtelHints()
    {
        var builder = DistributedApplication.CreateBuilder();
        var resource = builder.AddContainer("order-worker", "bifrost/order-worker", "latest")
            .WithBifrostTelemetry();

        var envVars = new Dictionary<string, object>(StringComparer.Ordinal);
        var context = new EnvironmentCallbackContext(
            new DistributedApplicationExecutionContext(DistributedApplicationOperation.Run),
            resource.Resource,
            envVars);

        foreach (var annotation in resource.Resource.Annotations.OfType<EnvironmentCallbackAnnotation>())
        {
            await annotation.Callback(context);
        }

        await Assert.That(envVars[BifrostAspireExtensions.TelemetryEnabledVariable]).IsEqualTo("true");
        await Assert.That((envVars[BifrostAspireExtensions.MetersVariable].ToString() ?? throw new InvalidOperationException("Expected non-null value.")).Split(','))
            .IsEquivalentTo(["Bifrost.Execution", "Bifrost.Dispatch.PostgreSql", "Bifrost.Durable", "Bifrost.Scheduling", "Bifrost.Steps"]);
        await Assert.That((envVars[BifrostAspireExtensions.ActivitySourcesVariable].ToString() ?? throw new InvalidOperationException("Expected non-null value.")).Split(','))
            .IsEquivalentTo(["Bifrost.AspNetCore", "Bifrost.Client", "Bifrost.Durable", "Bifrost.Durable.Producer", "Bifrost.Agents.AgentFramework", "Bifrost.Steps", "Bifrost.Server", "Bifrost.Server.Sdk"]);
        await Assert.That(envVars["OTEL_DOTNET_EXPERIMENTAL_OTLP_EMIT_EXCEPTION_LOG_ATTRIBUTES"]).IsEqualTo("true");
        await Assert.That(envVars["OTEL_DOTNET_EXPERIMENTAL_OTLP_EMIT_EVENT_LOG_ATTRIBUTES"]).IsEqualTo("true");
        await Assert.That(envVars["OTEL_DOTNET_EXPERIMENTAL_OTLP_RETRY"]).IsEqualTo("in_memory");
    }

    [Test]
    public async Task WithBifrostTelemetryPublishesCoreNamesAndNoExperimentalVariablesOutsideRunMode()
    {
        var builder = DistributedApplication.CreateBuilder(["--operation", "publish", "--publisher", "manifest", "--output-path", Path.GetTempPath()]);
        await Assert.That(builder.ExecutionContext.IsPublishMode).IsTrue();
        var resource = builder.AddContainer("order-worker", "bifrost/order-worker", "latest")
            .WithBifrostTelemetry();

        var envVars = new Dictionary<string, object>(StringComparer.Ordinal);
        var context = new EnvironmentCallbackContext(builder.ExecutionContext, resource.Resource, envVars);
        foreach (var annotation in resource.Resource.Annotations.OfType<EnvironmentCallbackAnnotation>())
        {
            await annotation.Callback(context);
        }

        await Assert.That((envVars[BifrostAspireExtensions.MetersVariable].ToString() ?? throw new InvalidOperationException("Expected non-null value.")).Split(','))
            .IsEquivalentTo(Bifrost.Diagnostics.BifrostTelemetry.MeterNames);
        await Assert.That((envVars[BifrostAspireExtensions.ActivitySourcesVariable].ToString() ?? throw new InvalidOperationException("Expected non-null value.")).Split(','))
            .IsEquivalentTo(Bifrost.Diagnostics.BifrostTelemetry.ActivitySourceNames);
        await Assert.That(envVars.Keys.Where(key => key.StartsWith("OTEL_DOTNET_EXPERIMENTAL_", StringComparison.Ordinal))).IsEmpty();
    }

    [Test]
    public async Task WithBifrostOperatorCommandsRegistersBurstProbeAndHealthRefreshHttpCommands()
    {
        var builder = DistributedApplication.CreateBuilder();
        var resource = builder.AddContainer("order-api", "bifrost/order-api", "latest")
            .WithHttpEndpoint(port: 5080, targetPort: 8080, name: "http")
            .WithBifrostOperatorCommands("/bifrost");

        var commands = resource.Resource.Annotations
            .OfType<ResourceCommandAnnotation>()
            .ToDictionary(c => c.Name, StringComparer.Ordinal);

        await Assert.That(commands.ContainsKey(BifrostAspireExtensions.BurstProbeCommandName)).IsTrue();
        await Assert.That(commands.ContainsKey(BifrostAspireExtensions.RefreshHealthCommandName)).IsTrue();

        var burst = commands[BifrostAspireExtensions.BurstProbeCommandName];
        await Assert.That(burst.DisplayName).IsEqualTo("Trigger Bifrost burst probe");
        await Assert.That(burst.IsHighlighted).IsTrue();

        var refresh = commands[BifrostAspireExtensions.RefreshHealthCommandName];
        await Assert.That(refresh.DisplayName).IsEqualTo("Refresh Bifrost pool & schedule health");
    }

    [Test]
    public async Task AddBifrostServerAndWithBifrostServerWireHttp2PostgresTelemetryAndPublishManifest()
    {
        string tempManifestDir = Path.Combine(Path.GetTempPath(), "bifrost_aspire_manifest_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(tempManifestDir);
        try
        {
            var builder = DistributedApplication.CreateBuilder([
                "--operation",
                "publish",
                "--publisher",
                "manifest",
                "--output-path",
                tempManifestDir,
            ]);

            var database = builder.AddConnectionString("bifrost-db");
            var server = builder.AddBifrostServer("bifrost-server", database, endpoints =>
            {
                endpoints.Http2Port = 8480;
                endpoints.HttpPort = 8481;
            });
            var handler = builder.AddContainer("order-handler", "ghcr.io/lvlup-sw/order-handler", "v1")
                .WithHttpEndpoint(targetPort: 8080, name: "http2")
                .WithEndpoint("http2", ep => ep.Transport = "http2")
                .WithBifrostServer(server, deploymentId: "orders-v1");

            var serverRpcEndpoint = server.Resource.Annotations.OfType<EndpointAnnotation>().Single(e => e.Name == BifrostServerResource.PrimaryEndpointName);
            await Assert.That(serverRpcEndpoint.Transport).IsEqualTo("http2");
            var serverUiEndpoint = server.Resource.Annotations.OfType<EndpointAnnotation>().Single(e => e.Name == BifrostServerResource.ManagementEndpointName);
            await Assert.That(serverUiEndpoint.Port).IsEqualTo(8481);

            var handlerEnv = new Dictionary<string, object>(StringComparer.Ordinal);
            var handlerEnvCtx = new EnvironmentCallbackContext(builder.ExecutionContext, handler.Resource, handlerEnv);
            foreach (var envAnn in handler.Resource.Annotations.OfType<EnvironmentCallbackAnnotation>())
            {
                await envAnn.Callback(handlerEnvCtx);
            }

            await Assert.That(handlerEnv.ContainsKey(BifrostAspireExtensions.ServerUrlVariable)).IsTrue();
            await Assert.That(handlerEnv.ContainsKey(BifrostAspireExtensions.HandlerAdvertiseUrlVariable)).IsTrue();
            await Assert.That(handlerEnv[BifrostAspireExtensions.DeploymentIdVariable]).IsEqualTo("orders-v1");
            await Assert.That(handlerEnv[BifrostAspireExtensions.ActivitySourcesVariable].ToString() ?? throw new InvalidOperationException("Expected non-null value."))
                .Contains("Bifrost.Server,Bifrost.Server.Sdk");

            using var app = builder.Build();
            await app.RunAsync();

            string manifestPath = Path.Combine(tempManifestDir, "aspire-manifest.json");
            await Assert.That(File.Exists(manifestPath)).IsTrue();
            string manifestJson = await File.ReadAllTextAsync(manifestPath);
            await Assert.That(manifestJson).Contains("\"bifrost-server\"");
            await Assert.That(manifestJson).Contains("\"order-handler\"");
            await Assert.That(manifestJson).Contains("\"transport\": \"http2\"");
            await Assert.That(manifestJson).Contains("BIFROST_POSTGRES_CONNECTION");
            await Assert.That(manifestJson).Contains("BIFROST_SERVER_URL");
        }
        finally
        {
            if (Directory.Exists(tempManifestDir))
            {
                Directory.Delete(tempManifestDir, recursive: true);
            }
        }
    }
}
