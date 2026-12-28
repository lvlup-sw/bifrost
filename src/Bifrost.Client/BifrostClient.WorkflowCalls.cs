using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Concurrency;
using Bifrost.Buffers;
using Bifrost.Contracts.Generated;
using Bifrost.Transport;

namespace Bifrost.Client;

/// <summary>A workflow submission. Only a nonempty operation key enables replay within the same tenant and scope.</summary>
public sealed record ClientWorkflowStart(
    [property: JsonPropertyName("workflowName")] string WorkflowName,
    [property: JsonPropertyName("workflowVersion")] int WorkflowVersion,
    [property: JsonPropertyName("scope")] string Scope,
    [property: JsonPropertyName("initialState")] StateEnvelopeV1 InitialState,
    [property: JsonPropertyName("operationKey")] string? OperationKey = null,
    [property: JsonPropertyName("deploymentId")] string? DeploymentId = null);

/// <summary>One absolute deadline shared by submissions and attachments. Execution may outlive this deadline.</summary>
public sealed record WorkflowCallPolicy(DateTimeOffset DeadlineUtc)
{
    /// <summary>Gets the maximum number of sends, including the initial request.</summary>
    public int MaxAttempts { get; init; } = 3;

    /// <summary>Gets the full-jitter window for the first retry.</summary>
    public TimeSpan InitialBackoff { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Gets the maximum exponential window. Retry-After may require a longer wait.</summary>
    public TimeSpan MaximumBackoff { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>Gets the clock for deadlines and delays.</summary>
    public TimeProvider Clock { get; init; } = TimeProvider.System;

    internal TimeSpan Remaining()
    {
        ArgumentNullException.ThrowIfNull(this.Clock);
        ArgumentOutOfRangeException.ThrowIfLessThan(this.MaxAttempts, 1);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(this.InitialBackoff, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(this.MaximumBackoff, this.InitialBackoff);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(this.MaximumBackoff.TotalMilliseconds, uint.MaxValue - 1d);
        var remaining = this.DeadlineUtc - this.Clock.GetUtcNow();
        ArgumentOutOfRangeException.ThrowIfGreaterThan(remaining.TotalMilliseconds, uint.MaxValue - 1d);
        return remaining <= TimeSpan.Zero ? throw new TimeoutException("Workflow call deadline elapsed.") : remaining;
    }
}

/// <summary>Deadline-aware workflow calls.</summary>
public sealed partial class BifrostClient
{
    /// <summary>Submits immutable bytes to a deadline-aware server. A timed-out submission can be queried by scope.</summary>
    public async Task<ClientWorkflowSnapshot> StartWorkflowAsync(
        ClientWorkflowStart start, WorkflowCallPolicy policy, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(start);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentException.ThrowIfNullOrWhiteSpace(start.WorkflowName);
        ArgumentException.ThrowIfNullOrWhiteSpace(start.Scope);
        ArgumentNullException.ThrowIfNull(start.InitialState);
        cancellationToken.ThrowIfCancellationRequested();
        var bytes = JsonSerializer.SerializeToUtf8Bytes(start, ServerWireDefaults.Options);
        return await this.CallWorkflowAsync("workflows:start-with-deadline", bytes, !string.IsNullOrWhiteSpace(start.OperationKey),
            policy, cancellationToken) ?? throw new HttpRequestException("Missing workflow start response.");
    }

    /// <summary>Attaches to an existing run using the remaining call budget.</summary>
    public Task<ClientWorkflowSnapshot?> AttachWithDeadlineAsync(
        string workflowName, int workflowVersion, string scope, WorkflowCallPolicy policy, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentException.ThrowIfNullOrWhiteSpace(scope);
        return this.CallWorkflowAsync(
            $"workflows/{Uri.EscapeDataString(workflowName)}/{workflowVersion}:attach?scope={Uri.EscapeDataString(scope)}",
            null, true, policy, cancellationToken);
    }

    // A keyed start may already be committed. Preserve its original bytes.
    // A shorter transport timeout may leave time for another attempt.
    private async Task<ClientWorkflowSnapshot?> CallWorkflowAsync(
        string suffix, byte[]? body, bool replayable, WorkflowCallPolicy policy, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(policy);
        var path = this.BuildServerPath(suffix);
        using var deadline = DeadlineScope.Start(cancellationToken, policy.Remaining(), policy.Clock);
        try
        {
            return await this.SendWorkflowAsync(path, body, replayable, policy, deadline.Token);
        }
        catch (OperationCanceledException error) when (deadline.IsDeadlineExpired)
        {
            throw deadline.Translate(error, "Workflow call deadline elapsed. Query by scope before resubmitting.");
        }
    }

    private async Task<ClientWorkflowSnapshot?> SendWorkflowAsync(
        string path, byte[]? body, bool replayable, WorkflowCallPolicy policy, CancellationToken token)
    {
        var retry = BackoffRetry.Start(
            policy.Clock, policy.InitialBackoff, policy.MaximumBackoff, replayable ? policy.MaxAttempts : 1);
        while (true)
        {
            token.ThrowIfCancellationRequested();
            _ = policy.Remaining();
            using var request = new HttpRequestMessage(body is null ? HttpMethod.Get : HttpMethod.Post, path)
            {
                Version = this.httpClient.DefaultRequestVersion,
                VersionPolicy = this.httpClient.DefaultVersionPolicy,
            };
            request.Headers.Add("Bifrost-Call-Deadline", policy.DeadlineUtc.UtcDateTime.ToString("O", CultureInfo.InvariantCulture));
            if (body is not null)
            {
                request.Content = new ByteArrayContent(body);
                request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            }

            var delay = RetryTiming.Delay(retry.Attempt, policy.InitialBackoff, policy.MaximumBackoff, Random.Shared);
            try
            {
                using var response = await BoundedStreamReader.SendBufferedAsync(this.httpClient, request, token);
                token.ThrowIfCancellationRequested();
                if (body is null && response.StatusCode == HttpStatusCode.NotFound)
                {
                    return null;
                }

                if (!retry.CanRetry || !CanRetryWorkflow(response.StatusCode))
                {
                    return await ReadSnapshotAsync(response, token);
                }

                delay = WorkflowRetryDelay(response, policy, delay);
            }
            catch (HttpRequestException ex) when (retry.ShouldRetry(ex) && ex.HttpRequestError is
                HttpRequestError.ConnectionError or HttpRequestError.ResponseEnded or HttpRequestError.NameResolutionError)
            {
            }
            catch (OperationCanceledException ex) when (retry.ShouldRetry(ex) && !token.IsCancellationRequested && ex.InnerException is TimeoutException)
            {
            }

            if (delay >= policy.Remaining())
            {
                throw new TimeoutException("No remaining call budget for a retry.");
            }

            await retry.DelayNextAsync(TimeSpan.FromMilliseconds(Math.Ceiling(delay.TotalMilliseconds)), token);
        }
    }

    private static bool CanRetryWorkflow(HttpStatusCode status) =>
        status is HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests or HttpStatusCode.BadGateway
            or HttpStatusCode.ServiceUnavailable or HttpStatusCode.GatewayTimeout;

    private static TimeSpan WorkflowRetryDelay(HttpResponseMessage response, WorkflowCallPolicy policy, TimeSpan delay)
    {
        var header = response.Headers.RetryAfter;
        var minimum = header?.Date is { } date ? date - policy.Clock.GetUtcNow() : header?.Delta;
        if (minimum > delay)
        {
            delay = minimum.Value;
        }

        if (response.StatusCode != HttpStatusCode.RequestTimeout && delay >= policy.Remaining())
        {
            response.EnsureSuccessStatusCode();
        }

        return delay;
    }

    private static async ValueTask<ClientWorkflowSnapshot> ReadSnapshotAsync(HttpResponseMessage response, CancellationToken token)
    {
        response.EnsureSuccessStatusCode();
        await using var stream = await BoundedStreamReader.OpenContentAsync(response.Content, token);
        var snapshot = await JsonSerializer.DeserializeAsync<ClientWorkflowSnapshot>(stream, ServerWireDefaults.Options, token);
        token.ThrowIfCancellationRequested();
        return snapshot ?? throw new HttpRequestException("Server returned an empty workflow snapshot.");
    }
}
