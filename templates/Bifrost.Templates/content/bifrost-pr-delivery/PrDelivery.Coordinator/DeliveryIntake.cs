using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using PrDelivery.Catalog;

namespace PrDelivery.Coordinator;

/// <summary>The body of <c>POST /deliveries</c>: one pull request revision and its files.</summary>
public sealed record DeliveryRequest(string Repository, int Number, string Head, string Base, ImmutableArray<SourceFile> Files);

/// <summary>The answer to an accepted delivery.</summary>
/// <param name="Scope">The run scope of the pull request.</param>
/// <param name="Generation">The generation of this head.</param>
/// <param name="DeliveryKey">The delivery key of the run. A redelivery returns the same key.</param>
/// <param name="Replayed">True when the run already existed.</param>
public sealed record DeliveryReceipt(string Scope, long Generation, string DeliveryKey, bool Replayed);

/// <summary>
/// Intake for pull request revisions. It checks the request, gives each new head of a pull request the next generation,
/// and starts one <see cref="DeliverPullRequest"/> run for each repository, pull request and head.
/// </summary>
public sealed class DeliveryIntake(NpgsqlDataSource database, IServiceScopeFactory scopes, DeliveryOptions options)
{
    /// <summary>The schema of the intake table.</summary>
    public const string Schema = "pr_delivery";

    /// <summary>Creates the intake table.</summary>
    public static async Task MigrateAsync(NpgsqlDataSource database, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(database);
        await using var command = database.CreateCommand($"""
            CREATE SCHEMA IF NOT EXISTS {Schema};
            CREATE TABLE IF NOT EXISTS {Schema}.revisions (
                repository text NOT NULL,
                number integer NOT NULL,
                head text NOT NULL,
                base text NOT NULL,
                generation bigint NOT NULL,
                deadline timestamptz NOT NULL,
                PRIMARY KEY (repository, number, head),
                UNIQUE (repository, number, generation));
            """);
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Maps <c>POST /deliveries</c> behind a bearer token.</summary>
    public static RouteHandlerBuilder Map(IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        return endpoints.MapPost("/deliveries", async (HttpContext http, DeliveryIntake intake, CancellationToken cancellationToken) =>
        {
            if (!intake.Authenticated(http.Request.Headers.Authorization.ToString()))
            {
                return Results.Unauthorized();
            }

            if (http.Features.Get<IHttpMaxRequestBodySizeFeature>() is { IsReadOnly: false } bodyLimit)
            {
                bodyLimit.MaxRequestBodySize = 2L * DeliveryLimits.MaxTotalBytes;
            }

            DeliveryRequest? request;
            try
            {
                request = await http.Request.ReadFromJsonAsync<DeliveryRequest>(DeliveryJson.Options, cancellationToken);
            }
            catch (BadHttpRequestException error)
            {
                return Results.Problem(error.Message, statusCode: error.StatusCode);
            }
            catch (Exception error) when (error is JsonException or InvalidOperationException)
            {
                return Results.BadRequest(new { error = "Send a JSON delivery request." });
            }

            if (Refusal(request) is { } refusal)
            {
                return Results.BadRequest(new { error = refusal });
            }

            var receipt = await intake.AcceptAsync(request!, cancellationToken);
            return receipt is null
                ? Results.Conflict(new { error = "This head is registered with another base, or a newer head replaced it." })
                : Results.Ok(receipt);
        });
    }

    /// <summary>Returns the reason a request is refused, or null when it is valid.</summary>
    public static string? Refusal(DeliveryRequest? request) => request is null
        ? "Send a JSON delivery request."
        : DeliveryLimits.Refusal(request.Repository, request.Number, request.Head, request.Base,
            request.Files.IsDefault ? null : request.Files);

    /// <summary>Compares a bearer token with the configured intake token in constant time.</summary>
    public bool Authenticated(string? authorization)
    {
        const string prefix = "Bearer ";
        if (authorization is null || !authorization.StartsWith(prefix, StringComparison.Ordinal))
        {
            return false;
        }

        var presented = SHA256.HashData(Encoding.UTF8.GetBytes(authorization[prefix.Length..]));
        var expected = SHA256.HashData(Encoding.UTF8.GetBytes(options.IntakeToken));
        return CryptographicOperations.FixedTimeEquals(presented, expected);
    }

    /// <summary>
    /// Registers the revision and starts its run. Returns null when the head is registered with another base, or a newer head replaced it.
    /// </summary>
    public async Task<DeliveryReceipt?> AcceptAsync(DeliveryRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (Refusal(request) is { } refusal)
        {
            throw new ArgumentException(refusal, nameof(request));
        }

        if (await this.RegisterAsync(request, cancellationToken) is not var (generation, deadline))
        {
            return null;
        }

        var revision = new PullRequestRevision(request.Repository, request.Number, request.Head, request.Base, generation);
        var state = new DeliveryState(revision, request.Files, deadline);
        var delivery = DeliveryKey(revision);
        await using var scope = scopes.CreateAsyncScope();
        var policy = scope.ServiceProvider.GetRequiredService<DeliveryStartPolicy>();
        policy.Authorize(new RemoteJobPrincipal { TenantId = options.Tenant, ActorId = "pr-delivery-intake" }, revision, delivery);
        var result = await scope.ServiceProvider.GetRequiredService<IWorkflowClient>()
            .StartWorkflowAsync(DeliveryCatalog.Workflows.DeliverPullRequestV1, state, delivery, cancellationToken);
        return result switch
        {
            WorkflowStartResult.Accepted accepted => new DeliveryReceipt(revision.Scope, generation, delivery, accepted.Replayed),
            WorkflowStartResult.Rejected { Reason: JobStartFailure.Conflict } => null,
            WorkflowStartResult.Rejected rejected => throw new InvalidOperationException($"The run did not start: {rejected.Reason}."),
            _ => throw new InvalidOperationException("Unknown start result."),
        };
    }

    /// <summary>The delivery key of a revision: its scope and generation.</summary>
    public static string DeliveryKey(PullRequestRevision revision)
    {
        ArgumentNullException.ThrowIfNull(revision);
        return "delivery." + DeliveryIdentity.Digest(revision.Scope, revision.Generation.ToString(System.Globalization.CultureInfo.InvariantCulture), revision.Head);
    }

    private async Task<(long Generation, DateTimeOffset Deadline)?> RegisterAsync(DeliveryRequest request, CancellationToken cancellationToken)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var lockCommand = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(hashtextextended($1 || '#' || $2::text, 0))", connection, transaction))
        {
            PgParamBuilder.For(lockCommand.Parameters)
                .Text(request.Repository)
                .Int(request.Number);
            await lockCommand.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var command = new NpgsqlCommand($"""
            INSERT INTO {Schema}.revisions (repository, number, head, base, generation, deadline)
            SELECT $1, $2, $3, $4, COALESCE(MAX(generation), 0) + 1, $5 FROM {Schema}.revisions WHERE repository = $1 AND number = $2
            ON CONFLICT (repository, number, head) DO NOTHING
            """, connection, transaction))
        {
            PgParamBuilder.For(command.Parameters)
                .Text(request.Repository)
                .Int(request.Number)
                .Text(request.Head)
                .Text(request.Base)
                .TimestampTz(DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.Add(options.AdmissionWindow).ToUnixTimeSeconds()));
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        (long, DateTimeOffset)? registered = null;
        await using (var read = new NpgsqlCommand(
            $"SELECT generation, base, deadline FROM {Schema}.revisions WHERE repository = $1 AND number = $2 AND head = $3", connection, transaction))
        {
            PgParamBuilder.For(read.Parameters)
                .Text(request.Repository)
                .Int(request.Number)
                .Text(request.Head);
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken) && reader.GetString(1) == request.Base)
            {
                registered = (reader.GetInt64(0), await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken));
            }
        }

        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return registered;
    }
}

/// <summary>Grants one start: the revision that intake checked, under its scope and generation.</summary>
public sealed class DeliveryStartPolicy : IDurableWorkflowStartPolicy
{
    private PullRequestRevision? revision;
    private string? delivery;

    /// <summary>The principal of the start. Set by <see cref="Authorize"/>.</summary>
    public RemoteJobPrincipal Principal { get; private set; } = new() { TenantId = string.Empty, ActorId = string.Empty };

    /// <summary>Allows one start in this scope.</summary>
    public void Authorize(RemoteJobPrincipal principal, PullRequestRevision checkedRevision, string deliveryKey)
    {
        if (this.revision is not null)
        {
            throw new InvalidOperationException("Each start has its own scope.");
        }

        this.Principal = principal;
        this.revision = checkedRevision;
        this.delivery = deliveryKey;
    }

    /// <inheritdoc/>
    public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
        string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken)
    {
        var handle = DeliveryCatalog.Workflows.DeliverPullRequestV1;
        if (this.revision is not { } expected || principal != this.Principal || service != DeliveryCatalog.ServiceKey ||
            workflow.Name != handle.Workflow || workflow.Version != handle.Version || stateSchema != handle.StateSchema ||
            deliveryKey != this.delivery || DeliveryJson.Read<DeliveryState>(initialState).Revision != expected)
        {
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Forbidden));
        }

        return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, DeliveryJson.Element(expected),
            expected.Scope, expected.Generation));
    }
}
