using System;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

var job = new JobKeyV1("probe", "compute", 1);
var input = RemoteJobInput.Create(job, "probe.number", ProbeJson.Default.Int32, value => value > 0);
var services = new ServiceCollection();
services.AddSingleton<IRemoteJobAdmission, ProbeStore>();
services.AddBifrostTypedJobAdmission(input);
using var provider = services.BuildServiceProvider();
using var scope = provider.CreateScope();
var port = scope.ServiceProvider.GetRequiredKeyedService<IRemoteJobAdmission>(job);
var request = new JobRequestV1(1, job, "tenant", "invocation", "operation", 1, "probe.number",
    JsonSerializer.SerializeToElement(-1, ProbeJson.Default.Int32), DateTimeOffset.UtcNow.AddHours(1));
var decision = await port.SubmitAsync(new RemoteJobPrincipal { TenantId = "tenant", ActorId = "producer" }, request);
if (decision.Disposition != RemoteJobAdmissionDisposition.InvalidPayload)
{
    throw new InvalidOperationException("Worker-only admission accepted invalid input.");
}

internal sealed class ProbeStore : IRemoteJobAdmission
{
    public ValueTask<RemoteJobAdmission> SubmitAsync(RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default) =>
        throw new InvalidOperationException("Invalid input reached the admission writer.");

    public ValueTask<RemoteJobAdmission> FindReceiptAsync(RemoteJobPrincipal principal, JobRequestV1 request, CancellationToken cancellationToken = default) =>
        ValueTask.FromResult(new RemoteJobAdmission(RemoteJobAdmissionDisposition.NotFound));
}

[JsonSerializable(typeof(int))]
internal partial class ProbeJson : JsonSerializerContext;
