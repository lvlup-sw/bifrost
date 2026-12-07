using System.Text.Json.Serialization;
using Bifrost.Contracts;
using Strategos.Execution;
using Strategos.Services;
using R = Strategos.Services.Routes;

[Service("fresh-service")]
public static partial class Echo
{
    public static R.Pool Echoes { get; } = new("echoes") { PerTenantConcurrency = 1 };

    public static R.Job<EchoRequest, string> EchoJob { get; } = new("echo", 1, "echo.input.v1", "echo.output.v1")
    {
        Pool = Echoes,
        HandlerKey = "echo.run",
        Recovery = JobRecovery.Idempotent,
        ReceiptRetention = TimeSpan.FromSeconds(2),
    };
}

internal sealed class EchoHandler
{
    internal ValueTask<string> HandleAsync(EchoRequest request, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(request.Text);
    }
}

internal sealed class SamplePolicy : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job, JobStartOperation operation,
        CancellationToken cancellationToken) => ValueTask.FromResult(
        principal == new RemoteJobPrincipal("tenant-a", "producer") && job == Echo.Jobs.EchoV1.Key
            ? JobStartAccess.Allowed : JobStartAccess.Concealed);
}

[JsonSerializable(typeof(EchoRequest))]
[JsonSerializable(typeof(string))]
internal partial class SampleJson : JsonSerializerContext;
