using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;

using Marten;
using Microsoft.Extensions.DependencyInjection;

using Strategos.Durable.Workflow;
using Strategos.Services.Compilation;

namespace Strategos.PrAssurance;

internal static partial class AssuranceVerification
{
    private static async Task VerifyHttpsIngressAsync(CompiledService compiled, string database)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = deadline.Token;
        using var server = Certificate("loopback", client: false);
        using var client = Certificate("approved-delivery", client: true);
        using var stranger = Certificate("other-delivery", client: true);
        const string actor = "assurance-ingress-fixture";
        var authority = new AssuranceAuthority(Tenant, Installation, [Repository], [AssuranceIngress.Grant]);
        var settings = new AssuranceIngressTls(IPAddress.Loopback, 0, server, client.GetCertHashString(HashAlgorithmName.SHA256), actor, authority);
        await using var host = await AssuranceHost.StartAsync(database, compiled, AssuranceRole.Coordinator,
            new AssuranceControls(), poolCapacity: 1, cancellationToken: ct, ingressTls: settings).ConfigureAwait(false);
        var address = host.IngressAddress ?? throw new InvalidOperationException("The HTTPS ingress has no listener.");
        using var approved = Client(address, client);
        using var denied = Client(address, stranger);

        const string path = "/assurance/v1/reviews";
        var now = DateTimeOffset.UtcNow;
        var contribution = new AssuranceEvent(Repository, 44, FirstHead, Base, "review-v1", 1, "review", now.AddMinutes(4), now);
        bool rejected = false;
        try
        {
            using var response = await denied.PostAsJsonAsync(path, contribution, AssuranceJson.Options, ct).ConfigureAwait(false);
            rejected = response.StatusCode == HttpStatusCode.Forbidden;
        }
        catch (HttpRequestException)
        {
            rejected = true;
        }

        Require(rejected, "An unpinned client certificate reached the assurance intake.");
        using var foreign = await approved.PostAsJsonAsync(path, contribution with { Repository = "fixture/other" },
            AssuranceJson.Options, ct).ConfigureAwait(false);
        Require(foreign.StatusCode == HttpStatusCode.Forbidden, "A pinned sender escaped its installation repository grant.");

        using var oversized = new StringContent(new string('x', (16 * 1024) + 1), Encoding.UTF8, "application/json");
        using var oversizedResponse = await approved.PostAsync(path, oversized, ct).ConfigureAwait(false);
        Require(oversizedResponse.StatusCode == HttpStatusCode.RequestEntityTooLarge, "The assurance intake accepted an oversized body.");

        using var accepted = await approved.PostAsJsonAsync(path, contribution, AssuranceJson.Options, ct).ConfigureAwait(false);
        Require(accepted.StatusCode == HttpStatusCode.Accepted && accepted.Headers.CacheControl?.NoStore == true,
            "The authenticated intake did not acknowledge a durable workflow start.");
        var receipt = await accepted.Content.ReadFromJsonAsync<AssuranceIntakeReceipt>(AssuranceJson.Options, ct).ConfigureAwait(false);
        Require(receipt is { InvocationId: var invocation } && invocation != Guid.Empty, "The intake receipt lost its original invocation.");

        using var replay = await approved.PostAsJsonAsync(path, contribution, AssuranceJson.Options, ct).ConfigureAwait(false);
        Require(replay.StatusCode == HttpStatusCode.Accepted &&
            await replay.Content.ReadFromJsonAsync<AssuranceIntakeReceipt>(AssuranceJson.Options, ct).ConfigureAwait(false) == receipt,
            "The authenticated replay did not return the original invocation.");
        using var conflict = await approved.PostAsJsonAsync(path, contribution with { Summary = "altered" },
            AssuranceJson.Options, ct).ConfigureAwait(false);
        Require(conflict.StatusCode == HttpStatusCode.Conflict, "A changed replay overwrote the immutable intake event.");

        var verified = receipt!;
        await using var session = host.Services.GetRequiredService<IDocumentStore>().QuerySession();
        var run = AssuranceDefinition.Run(verified.Snapshot, compiled.Digest);
        var saved = await session.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct).ConfigureAwait(false);
        Require(saved?.IngressActor == actor && saved.FirstInvocation == verified.InvocationId,
            "The coordinator did not retain the TLS-authenticated actor and original visit.");

        using var advanced = await approved.PostAsJsonAsync(path, contribution with { Generation = 3, Head = CurrentHead },
            AssuranceJson.Options, ct).ConfigureAwait(false);
        using var stale = await approved.PostAsJsonAsync(path, contribution with { Generation = 2 },
            AssuranceJson.Options, ct).ConfigureAwait(false);
        Require(advanced.StatusCode == HttpStatusCode.Accepted && stale.StatusCode == HttpStatusCode.Conflict,
            "An unseen older transport event crossed the coordinator's generation fence.");
        Console.WriteLine("PR Assurance HTTPS intake verified a pinned sender, repository scope, durable replay, and generation fencing.");

        HttpClient Client(Uri listener, X509Certificate2 certificate)
        {
            var handler = new HttpClientHandler { AllowAutoRedirect = false };
            handler.ClientCertificates.Add(certificate);
            handler.ServerCertificateCustomValidationCallback = (_, presented, _, _) =>
                presented is not null && presented.RawData.AsSpan().SequenceEqual(server.RawData);
            return new HttpClient(handler) { BaseAddress = listener, Timeout = TimeSpan.FromSeconds(10) };
        }
    }

    private static X509Certificate2 Certificate(string name, bool client)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            new OidCollection { new(client ? "1.3.6.1.5.5.7.3.2" : "1.3.6.1.5.5.7.3.1") }, true));
        if (!client)
        {
            var names = new SubjectAlternativeNameBuilder();
            names.AddIpAddress(IPAddress.Loopback);
            request.CertificateExtensions.Add(names.Build());
        }

        return request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddMinutes(10));
    }
}
