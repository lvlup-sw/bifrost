using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Contracts;

namespace Strategos.Execution;

/// <summary>The input contract for one versioned job, shared by trusted callers and HTTP ingress.</summary>
public sealed class RemoteJobInput
{
    private readonly Func<JsonElement, bool> validate;

    private RemoteJobInput(JobKeyV1 job, string schema, Func<JsonElement, bool> validate)
    {
        this.Job = job;
        this.Schema = schema;
        this.validate = validate;
    }

    /// <summary>The service and versioned job selected by the host.</summary>
    public JobKeyV1 Job { get; }

    /// <summary>The input schema accepted by this version.</summary>
    public string Schema { get; }

    /// <summary>Binds application JSON metadata and an optional validation rule once for both carriers.</summary>
    public static RemoteJobInput Create<T>(JobKeyV1 job, string schema, JsonTypeInfo<T> metadata, Func<T, bool>? validate = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        ArgumentNullException.ThrowIfNull(metadata);
        _ = WireJson.Serialize(job);
        return new(job, schema, payload =>
        {
            T? value;
            try
            {
                value = payload.Deserialize(metadata);
            }
            catch (JsonException)
            {
                return false;
            }

            return validate is null || (value is not null && validate(value));
        });
    }

    /// <summary>Checks the input against the configured job version, JSON metadata and application rule.</summary>
    public bool Accepts(JobRequestV1 request) =>
        request.Job == this.Job && request.InputSchema == this.Schema && request.Input.ValueKind != JsonValueKind.Undefined &&
        this.validate(request.Input);

    /// <summary>Submits the issued request after verifying its trusted tenant, job and payload.</summary>
    /// <remarks>The admission port applies its current visit grant and commits or replays the receipt.</remarks>
    public ValueTask<RemoteJobAdmission> SubmitAsync(IRemoteJobAdmission admission, RemoteJobPrincipal principal, JobRequestV1 request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(admission);
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(request);
        if (principal.TenantId != request.TenantId || request.Job != this.Job)
        {
            return ValueTask.FromResult(new RemoteJobAdmission(RemoteJobAdmissionDisposition.NotFound));
        }

        return this.Accepts(request)
            ? admission.SubmitAsync(principal, request, cancellationToken)
            : ValueTask.FromResult(new RemoteJobAdmission(RemoteJobAdmissionDisposition.InvalidPayload));
    }
}
