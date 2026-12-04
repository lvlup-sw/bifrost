using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using System.Text.Json.Serialization;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Durable.Workflow;
using Strategos.Services;

namespace Strategos.PrAssurance;

internal sealed class AssuranceIngressTls
{
    private readonly byte[] clientPin;

    internal AssuranceIngressTls(IPAddress address, int port, X509Certificate2 serverCertificate, string clientCertificateSha256,
        string actor, AssuranceAuthority authority)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(port);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(port, 65_535);
        ArgumentException.ThrowIfNullOrWhiteSpace(clientCertificateSha256);
        if (clientCertificateSha256.Length != 64 || !clientCertificateSha256.All(char.IsAsciiHexDigit))
        {
            throw new ArgumentException("Supply the trusted client certificate SHA-256 in hexadecimal.", nameof(clientCertificateSha256));
        }

        _ = new OperationKey(actor);
        this.Address = address;
        this.Port = port;
        this.ServerCertificate = serverCertificate;
        this.clientPin = Convert.FromHexString(clientCertificateSha256);
        this.Actor = actor;
        this.Authority = authority;
    }

    internal IPAddress Address { get; }
    internal int Port { get; }
    internal X509Certificate2 ServerCertificate { get; }
    internal string Actor { get; }
    internal AssuranceAuthority Authority { get; }

    internal bool Trusts(X509Certificate2? presented)
    {
        var now = DateTimeOffset.UtcNow;
        return presented is not null && now >= presented.NotBefore.ToUniversalTime() && now <= presented.NotAfter.ToUniversalTime() &&
            CryptographicOperations.FixedTimeEquals(this.clientPin, presented.GetCertHash(HashAlgorithmName.SHA256));
    }
}

internal sealed record AssuranceIntakeReceipt(ReviewSnapshot Snapshot, Guid InvocationId);

internal static class AssuranceIngressHttp
{
    private const int MaximumBodyBytes = 16 * 1024;
    private static readonly JsonSerializerOptions IntakeJson = new(AssuranceJson.Options)
    {
        PropertyNameCaseInsensitive = false,
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    };

    internal static void Configure(IWebHostBuilder web, AssuranceIngressTls settings, string graphDigest)
    {
        web.UseKestrel(server => server.Listen(settings.Address, settings.Port, endpoint =>
            endpoint.UseHttps(https =>
            {
                https.ServerCertificate = settings.ServerCertificate;
                https.ClientCertificateMode = ClientCertificateMode.RequireCertificate;
                https.ClientCertificateValidation = (certificate, _, _) => settings.Trusts(certificate);
            })));
        web.ConfigureServices(services => services.AddRouting());
        web.Configure(app =>
        {
            app.UseRouting();
            app.UseEndpoints(endpoints => endpoints.MapPost("/assurance/v1/reviews",
                (HttpContext context, DurableCoordinator coordinator) => ReceiveAsync(context, coordinator, settings, graphDigest)));
        });
    }

    private static async Task<IResult> ReceiveAsync(HttpContext context, DurableCoordinator coordinator,
        AssuranceIngressTls settings, string graphDigest)
    {
        context.Response.Headers.CacheControl = "no-store";
        var ct = context.RequestAborted;
        if (!settings.Trusts(await context.Connection.GetClientCertificateAsync(ct).ConfigureAwait(false)))
        {
            return Results.StatusCode(StatusCodes.Status403Forbidden);
        }

        if (!context.Request.HasJsonContentType())
        {
            return Results.StatusCode(StatusCodes.Status415UnsupportedMediaType);
        }

        var bytes = new byte[MaximumBodyBytes + 1];
        int length = await context.Request.Body.ReadAtLeastAsync(bytes, bytes.Length, throwOnEndOfStream: false, ct).ConfigureAwait(false);
        if (length > MaximumBodyBytes)
        {
            return Results.StatusCode(StatusCodes.Status413PayloadTooLarge);
        }

        try
        {
            using var document = JsonDocument.Parse(bytes.AsMemory(0, length), new JsonDocumentOptions { AllowDuplicateProperties = false });
            var contribution = document.RootElement.Deserialize<AssuranceEvent>(IntakeJson);
            if (contribution is null)
            {
                return Results.BadRequest();
            }

            var ingress = new AssuranceIngress(coordinator, graphDigest);
            var (snapshot, intent) = await ingress.AcceptAsync(settings.Authority, contribution, ct, settings.Actor)
                .ConfigureAwait(false);
            if (intent is null)
            {
                return Results.Conflict();
            }

            return Results.Json(new AssuranceIntakeReceipt(snapshot, intent.InvocationId), IntakeJson,
                statusCode: StatusCodes.Status202Accepted);
        }
        catch (UnauthorizedAccessException)
        {
            return Results.StatusCode(StatusCodes.Status403Forbidden);
        }
        catch (WorkflowStartConflictException)
        {
            return Results.Conflict();
        }
        catch (Exception error) when (error is ArgumentException or JsonException)
        {
            return Results.BadRequest();
        }
    }
}
