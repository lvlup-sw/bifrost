using Bifrost.Contracts;

namespace Bifrost.Transport.Tests;

/// <summary>Checks that the typed client returns the ticket of an accepted start and refuses a receipt that names other work.</summary>
public sealed class JobClientTicketTests
{
    private static readonly DateTimeOffset Now = new(2028, 2, 29, 12, 0, 0, TimeSpan.Zero);
    private static readonly JobKeyV1 Job = new("order-export", "export", 2);
    private static readonly JobHandle<ExportInput, string> Handle = new(Job, "exports.input.v1", "exports.output.v1");

    /// <summary>A start and a recovery carry a ticket that the reads accept with no call to the handle.</summary>
    [Test]
    public async Task AcceptedStartAndRecoveryCarryTheTicketOfTheirWork()
    {
        var workId = Guid.NewGuid();
        var receipt = Receipt(Job, workId.ToString("N"));
        var transport = new FixedTransport(receipt);
        var client = new JobClient(transport, TransportTestJsonContext.Default.Options);

        var started = await client.StartJobAsync(Handle, new ExportInput("batch", 1), "delivery");
        var recovered = await client.RecoverAsync(Handle, "delivery");
        var status = await client.GetStatusAsync(((JobStartResult<string>.Accepted)started).Ticket);

        await Assert.That(started).IsEqualTo(new JobStartResult<string>.Accepted(Handle.Ticket(workId), receipt, false));
        await Assert.That(recovered).IsEqualTo(new JobStartResult<string>.Accepted(Handle.Ticket(workId), receipt, true));
        await Assert.That(transport.StatusRead).IsEqualTo((Job, workId));
        await Assert.That(status).IsNull();
    }

    /// <summary>A rejected start keeps the reason and the retry delay of the carrier.</summary>
    [Test]
    public async Task RejectedStartKeepsReasonAndRetryDelay()
    {
        var transport = new FixedTransport(null, TimeSpan.FromSeconds(3));
        var client = new JobClient(transport, TransportTestJsonContext.Default.Options);

        var started = await client.StartJobAsync(Handle, new ExportInput("batch", 1), "delivery");

        await Assert.That(started).IsEqualTo(new JobStartResult<string>.Rejected(JobStartFailure.Full, TimeSpan.FromSeconds(3)));
    }

    /// <summary>A receipt for another job or with no valid work ID is a carrier fault, so the client raises InvalidDataException.</summary>
    [Test]
    [Arguments("other-job")]
    [Arguments("bad-work-id")]
    public async Task ReceiptThatNamesOtherWorkRaisesInvalidData(string fault)
    {
        var receipt = fault == "other-job"
            ? Receipt(Job with { Job = "other" }, Guid.NewGuid().ToString("N"))
            : Receipt(Job, "not-a-guid");
        var client = new JobClient(new FixedTransport(receipt), TransportTestJsonContext.Default.Options);

        await Assert.That(async () => await client.StartJobAsync(Handle, new ExportInput("batch", 1), "delivery")).Throws<InvalidDataException>();
        await Assert.That(async () => await client.RecoverAsync(Handle, "delivery")).Throws<InvalidDataException>();
    }

    private static ReceiptV1 Receipt(JobKeyV1 job, string workId) =>
        new(1, job, "tenant-a", "server-issued", "delivery", workId, 1, Now, Now.AddHours(1));

    private sealed class FixedTransport(ReceiptV1? receipt, TimeSpan? retryAfter = null) : IJobStartTransport
    {
        public ReceiptV1? Receipt => receipt;

        public (JobKeyV1 Job, Guid WorkId)? StatusRead { get; private set; }

        public ValueTask<JobStartResult> StartAsync(JobStartV1 start, CancellationToken cancellationToken) =>
            ValueTask.FromResult(Result(replayed: false));

        public ValueTask<JobStartResult> RecoverAsync(JobStartKeyV1 key, CancellationToken cancellationToken) =>
            ValueTask.FromResult(Result(replayed: true));

        public ValueTask<JobStatusV1?> GetStatusAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken)
        {
            this.StatusRead = (job, workId);
            return ValueTask.FromResult<JobStatusV1?>(null);
        }

        public ValueTask<JobResultV1?> GetResultAsync(JobKeyV1 job, Guid workId, CancellationToken cancellationToken) =>
            ValueTask.FromResult<JobResultV1?>(null);

        private JobStartResult Result(bool replayed) => receipt is null
            ? new JobStartResult.Rejected(JobStartFailure.Full, retryAfter)
            : new JobStartResult.Accepted(receipt, replayed);
    }
}
