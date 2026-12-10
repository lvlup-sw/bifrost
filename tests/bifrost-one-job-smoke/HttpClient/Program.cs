using System.Net;
using System.Net.Http.Headers;
using System.Text.Json.Serialization;
using Bifrost.Client;
using Bifrost.Contracts;

var origin = new Uri(args.Single());
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
var ct = timeout.Token;
using var owner = Connect("fixture-owner", new LoseCommittedResponse());
using var foreign = Connect("fixture-foreign");
using var anonymous = Connect(null);
var jobs = Jobs(owner);
var other = Jobs(foreign);
var job = EchoContract.Jobs.EchoV1;
var capabilities = await new BifrostClient(owner).Inspection.GetCapabilitiesAsync(job.Key, ct);
if (capabilities is not { Durable: false, ExternalWait: false } || capabilities.ReceiptRetention <= TimeSpan.Zero ||
    await new BifrostClient(owner).Inspection.GetCapabilitiesAsync(job.Key with { Version = 2 }, ct) is not null)
{
    throw new InvalidOperationException("The HTTP-only producer could not discover this local job’s retention and capabilities.");
}

const string delivery = "lost-response";
try
{
    await jobs.StartJobAsync(job, new("first"), delivery, ct);
    throw new Exception("The first response was not lost.");
}
catch (LostResponseException)
{
}

var recovered = await jobs.RecoverAsync(job, delivery, ct);
if (recovered is not JobStartResult<string>.Accepted { Replayed: true } confirmed ||
    await jobs.StartJobAsync(job, new("first"), delivery, ct) != recovered ||
    await jobs.StartJobAsync(job, new("changed"), delivery, ct) is not JobStartResult<string>.Rejected { Reason: JobStartFailure.Conflict })
{
    throw new InvalidOperationException("A committed start could not be recovered and replayed after response loss.");
}

var work = confirmed.Receipt;
if (await other.RecoverAsync(job, delivery, ct) is not JobStartResult<string>.Rejected { Reason: JobStartFailure.NotFound } ||
    await other.GetStatusAsync(job.Ticket(work), ct) is not null || await other.GetResultAsync(job.Ticket(work), ct) is not null ||
    await Jobs(anonymous).RecoverAsync(job, delivery, ct) is not JobStartResult<string>.Rejected { Reason: JobStartFailure.Unauthenticated })
{
    throw new InvalidOperationException("The HTTP carrier exposed a receipt or result outside its authenticated tenant.");
}

var staleVersion = job with { Key = new("fresh-service", "echo", 2) };
if (await jobs.StartJobAsync(staleVersion, new("first"), "stale-version", ct) is not JobStartResult<string>.Rejected { Reason: JobStartFailure.NotFound } ||
    await jobs.StartJobAsync(job with { InputSchema = "old.input" }, new("wrong"), "stale-input", ct)
        is not JobStartResult<string>.Rejected { Reason: JobStartFailure.InvalidRequest })
{
    throw new InvalidOperationException("A stale version or input schema reached a handler.");
}

await CheckResult(job, work, "first");
try
{
    await jobs.GetResultAsync((job with { ResultSchema = "old.output" }).Ticket(work), ct);
    throw new Exception("The client deserialized a result with a stale schema.");
}
catch (InvalidDataException)
{
}

if (await jobs.StartJobAsync(job, new("second"), "distinct", ct) is not JobStartResult<string>.Accepted { Replayed: false } second ||
    second.Receipt.WorkId == confirmed.Receipt.WorkId)
{
    throw new InvalidOperationException("A distinct start must produce its own work and scope.");
}

await CheckResult(job, second.Receipt, "second");
var untilExpiry = confirmed.Receipt.AdmissionDeadline - DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(25);
if (untilExpiry > TimeSpan.Zero)
{
    await Task.Delay(untilExpiry, ct);
}

if (await jobs.RecoverAsync(job, delivery, ct) is not JobStartResult<string>.Rejected { Reason: JobStartFailure.Expired } ||
    await jobs.StartJobAsync(job, new("first"), delivery, ct) is not JobStartResult<string>.Rejected { Reason: JobStartFailure.Expired } ||
    await jobs.GetStatusAsync(job.Ticket(work), ct) is not null || await jobs.GetResultAsync(job.Ticket(work), ct) is not null)
{
    throw new InvalidOperationException("An expired delivery was reissued or exposed retained data.");
}

Console.WriteLine("HTTP-only client passed response loss, recovery, duplicate suppression, conflict, stale handles, tenant isolation, status, result and expiry.");

HttpClient Connect(string? token, HttpMessageHandler? handler = null)
{
    var client = new HttpClient(handler ?? new SocketsHttpHandler()) { BaseAddress = origin };
    if (token is not null)
    {
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
    }

    return client;
}

static IJobClient Jobs(HttpClient client) => new BifrostClient(client).Jobs(HttpJson.Default.Options);

async Task CheckResult(JobHandle<EchoRequest, string> handle, ReceiptV1 id, string expected)
{
    while ((await jobs.GetStatusAsync(handle.Ticket(id), ct))?.State != JobStateV1.Succeeded)
    {
        await Task.Delay(10, ct);
    }

    if (await jobs.GetResultAsync(handle.Ticket(id), ct) is not { Outcome: OutcomeKindV1.Succeeded } result || result.Value != expected)
    {
        throw new InvalidOperationException("The HTTP result did not match the typed request.");
    }
}

internal sealed class LostResponseException : HttpRequestException;

internal sealed class LoseCommittedResponse() : DelegatingHandler(new SocketsHttpHandler())
{
    private int dropped;
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
        var response = await base.SendAsync(request, ct);
        if (response.StatusCode == HttpStatusCode.Accepted && Interlocked.Exchange(ref dropped, 1) == 0)
        {
            response.Dispose();
            throw new LostResponseException();
        }

        return response;
    }
}



[JsonSerializable(typeof(EchoRequest))]
[JsonSerializable(typeof(string))]
internal partial class HttpJson : JsonSerializerContext;
