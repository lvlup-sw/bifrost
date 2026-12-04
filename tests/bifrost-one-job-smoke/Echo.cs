using System.Text.Json.Serialization;
using Bifrost.Contracts;
using Strategos.Execution;
using Strategos.Services;

[Service("fresh-service")]
internal static partial class Echo
{
    public static void Define(ServiceBuilder service)
    {
        var pool = service.Pool("echoes").PerTenantConcurrency(1);
        service.Job("echo", 1, new Schema<EchoRequest>("echo.input.v1"), new Schema<string>("echo.output.v1"))
            .In(pool).Handler("echo.run").Recovery(JobRecovery.Idempotent);
    }
}

internal sealed record EchoRequest(string Text);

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
