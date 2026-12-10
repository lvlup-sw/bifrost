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
        await Assert.That(envVars[BifrostAspireExtensions.MetersVariable].ToString()!.Split(','))
            .IsEquivalentTo(["Bifrost.Execution", "Bifrost.Dispatch.PostgreSql", "Bifrost.Durable", "Bifrost.Scheduling", "Bifrost.Steps"]);
        await Assert.That(envVars[BifrostAspireExtensions.ActivitySourcesVariable].ToString()!.Split(','))
            .IsEquivalentTo(["Bifrost.AspNetCore", "Bifrost.Client", "Bifrost.Durable", "Bifrost.Agents.AgentFramework", "Bifrost.Steps", "Bifrost.Server", "Bifrost.Server.Sdk"]);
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

        await Assert.That(envVars[BifrostAspireExtensions.MetersVariable].ToString()!.Split(','))
            .IsEquivalentTo(Bifrost.Diagnostics.BifrostTelemetry.MeterNames);
        await Assert.That(envVars[BifrostAspireExtensions.ActivitySourcesVariable].ToString()!.Split(','))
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
}
