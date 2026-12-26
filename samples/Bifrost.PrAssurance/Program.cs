using System.Globalization;
using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Net.Http.Headers;
using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.PrAssurance;
using Microsoft.Extensions.DependencyInjection;

if (args is ["--write-definition", var output])
{
    await File.WriteAllTextAsync(output, AssuranceDefinition.CompiledService.PortableJson + "\n");
    return 0;
}

if (args is ["--worker", var assignment])
{
    var workerEvidence = new PrivateEvidence(Required("BIFROST_ASSURANCE_EVIDENCE"));
    var request = JsonSerializer.Deserialize<IsolatedWorkerRequest>(await File.ReadAllTextAsync(assignment), AssuranceJson.WorkerWire) ??
        throw new JsonException("A worker assignment is required.");
    await using var worker = new AssuranceWorker(workerEvidence);
    var result = await worker.RunAsync(request);
    Console.WriteLine(JsonSerializer.Serialize(result, AssuranceJson.WorkerWire));
    return result.State == IsolatedWorkerState.Succeeded ? 0 : 1;
}

if (args is ["--check-definition"])
{
    Console.WriteLine($"pr-assurance {AssuranceDefinition.CheckDefinition().Digest}");
    return 0;
}

if (args is ["--viewer-demo"])
{
    await AssuranceVerification.DemoAsync(AssuranceDefinition.CheckDefinition(), Required("BIFROST_ASSURANCE_POSTGRES"),
        Authority(AssuranceIngress.Grant), Required("BIFROST_ASSURANCE_REPOSITORY"));
    return 0;
}

if (args is ["--viewer"])
{
    var viewer = new AssuranceViewer(Required("BIFROST_ASSURANCE_TENANT"),
        long.Parse(Required("BIFROST_ASSURANCE_INSTALLATION"), CultureInfo.InvariantCulture),
        Required("BIFROST_ASSURANCE_REPOSITORY"), Required("BIFROST_ASSURANCE_VIEWER_PASSWORD"));
    await viewer.RunAsync(Required("BIFROST_ASSURANCE_POSTGRES"), AssuranceDefinition.CheckDefinition(),
        int.Parse(Environment.GetEnvironmentVariable("BIFROST_ASSURANCE_VIEWER_PORT") ?? "5088", CultureInfo.InvariantCulture));
    return 0;
}

if (args is ["--verify"])
{
    await AssuranceVerification.RunAsync(AssuranceDefinition.CheckDefinition(), Required("BIFROST_ALLOCATION_TEST_CONN"));
    return 0;
}

if (args is not (["--migrate" or "--coordinator" or "--dispatcher" or "--ingress"] or
    ["--ingest" or "--publish" or "--repair" or "--repair-status", _] or
    ["--decide-repair", _, _, _, "approve" or "reject"]))
{
    Console.Error.WriteLine("Usage: --check-definition | --verify | --viewer | --viewer-demo | --migrate | --coordinator | --ingress | --ingest EVENT.json | --dispatcher | --publish SNAPSHOT.json | --worker ASSIGNMENT.json | --repair SNAPSHOT.json | --repair-status SNAPSHOT.json | --decide-repair SNAPSHOT.json CURSOR_ID DECISION_ID approve|reject");
    return 2;
}

using var stopping = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    stopping.Cancel();
};
var role = args[0] switch
{
    "--coordinator" or "--ingress" or "--ingest" or "--repair" or "--repair-status" or "--decide-repair" => AssuranceRole.Coordinator,
    "--dispatcher" => AssuranceRole.Dispatcher,
    "--migrate" => AssuranceRole.Dispatcher | AssuranceRole.Coordinator,
    _ => AssuranceRole.Publisher,
};
var compiled = AssuranceDefinition.CheckDefinition();
var controls = new AssuranceControls
{
    AdmissionsPaused = Environment.GetEnvironmentVariable("BIFROST_ASSURANCE_PAUSE_ADMISSION") == "1",
    PublicationPaused = Environment.GetEnvironmentVariable("BIFROST_ASSURANCE_PAUSE_PUBLICATION") == "1",
};
var capacity = int.Parse(Environment.GetEnvironmentVariable("BIFROST_ASSURANCE_CAPACITY") ?? "16", CultureInfo.InvariantCulture);
using var runnerClient = role == AssuranceRole.Dispatcher
    ? Client(new Uri(Required("BIFROST_ASSURANCE_LAUNCHER_URL")), Required("BIFROST_ASSURANCE_LAUNCHER_TOKEN"))
    : null;
var evidence = role == AssuranceRole.Dispatcher ? new PrivateEvidence(Required("BIFROST_ASSURANCE_EVIDENCE")) : null;
var publisherAuthority = role == AssuranceRole.Publisher ? Authority(AdvisoryPublisher.Grant) : null;
var publisherPolicy = publisherAuthority is { } authority
    ? AdvisoryPublisher.Protection(authority, Required("BIFROST_ASSURANCE_REPOSITORY")) : null;
var limits = role == AssuranceRole.Dispatcher
    ? new SupervisorLimits { Budget = Required("BIFROST_ASSURANCE_BUDGET"), CpuSlots = 1, ProviderPermits = 1, SpendLimit = long.Parse(Required("BIFROST_ASSURANCE_SPEND"), CultureInfo.InvariantCulture), LaunchSpend = long.Parse(Required("BIFROST_ASSURANCE_SPEND_PER_LAUNCH"), CultureInfo.InvariantCulture), WaitSlots = 1, ExternalWait = TimeSpan.FromMinutes(3), HeartbeatLease = TimeSpan.FromMinutes(1), ExecutionTimeout = TimeSpan.FromMinutes(3) }
    : null;
using var ingressCertificate = args[0] == "--ingress"
    ? X509CertificateLoader.LoadPkcs12FromFile(Required("BIFROST_ASSURANCE_SERVER_CERTIFICATE"),
        Environment.GetEnvironmentVariable("BIFROST_ASSURANCE_SERVER_CERTIFICATE_PASSWORD"))
    : null;
var ingressTls = ingressCertificate is null ? null : new AssuranceIngressTls(
    IPAddress.Parse(Required("BIFROST_ASSURANCE_LISTEN_ADDRESS")),
    int.Parse(Required("BIFROST_ASSURANCE_LISTEN_PORT"), CultureInfo.InvariantCulture),
    ingressCertificate,
    Required("BIFROST_ASSURANCE_CLIENT_CERTIFICATE_SHA256"),
    Required("BIFROST_ASSURANCE_INGRESS_ACTOR"),
    Authority(AssuranceIngress.Grant));
await using var host = await AssuranceHost.StartAsync(Required("BIFROST_ASSURANCE_POSTGRES"), compiled, role, controls, capacity,
    runnerClient is null ? null : new HttpIsolatedWorkerLauncher(runnerClient, enforcesLaunchAuthority: true),
    evidence, limits, migrate: args[0] == "--migrate", start: args[0] != "--migrate",
    automaticPolling: args[0] == "--dispatcher", publication: publisherPolicy, cancellationToken: stopping.Token, ingressTls: ingressTls);
try
{
    switch (args[0])
    {
        case "--migrate":
            return 0;
        case "--ingest":
            var evt = JsonSerializer.Deserialize<AssuranceEvent>(await File.ReadAllTextAsync(args[1], stopping.Token), AssuranceJson.Options)
                ?? throw new JsonException("A trusted ingress event is required.");
            var ingress = host.Services.GetRequiredService<AssuranceIngress>();
            var accepted = await ingress.AcceptAsync(Authority(AssuranceIngress.Grant), evt, stopping.Token);
            Console.WriteLine(JsonSerializer.Serialize(accepted.Snapshot, AssuranceJson.Options));
            return 0;
        case "--repair":
        case "--repair-status":
        case "--decide-repair":
            var review = JsonSerializer.Deserialize<ReviewSnapshot>(await File.ReadAllTextAsync(args[1], stopping.Token), AssuranceJson.Options)
                ?? throw new JsonException("A review snapshot is required.");
            var repairs = new AssuranceRepair(host);
            if (args[0] == "--decide-repair")
            {
                var grant = Required("BIFROST_ASSURANCE_OPERATOR_GRANT");
                var decisionId = Guid.Parse(args[3]);
                var approve = args[4] == "approve";
                var decision = await repairs.DecideAsync(review, Authority(grant), grant, Required("BIFROST_ASSURANCE_OPERATOR"),
                    Guid.Parse(args[2]), decisionId, approve, stopping.Token);
                var receipt = decision.Receipt;
                Console.WriteLine(JsonSerializer.Serialize(new { Node = receipt?.Node, DecisionId = receipt?.DecisionId, Actor = receipt?.Actor, Outcome = receipt?.Outcome?.ToString() },
                    AssuranceJson.Options));
                return receipt?.DecisionId == decisionId && receipt.Outcome ==
                    (approve ? DurableApprovalOutcome.Approved : DurableApprovalOutcome.Rejected) ? 0 : 1;
            }

            var reader = Authority(AssuranceIngress.Grant);
            if (args[0] == "--repair")
            {
                await repairs.StartAsync(review, reader, Required("BIFROST_ASSURANCE_OPERATOR"), stopping.Token);
            }

            var repair = await repairs.StatusAsync(review, reader, stopping.Token);
            Console.WriteLine(JsonSerializer.Serialize(new { repair.NextNode, repair.CursorId, AssuranceJson.Read<RepairState>(repair.State).Candidate },
                AssuranceJson.Options));
            return 0;
        case "--publish":
            var snapshot = JsonSerializer.Deserialize<ReviewSnapshot>(await File.ReadAllTextAsync(args[1], stopping.Token), AssuranceJson.Options)
                ?? throw new JsonException("A review snapshot is required.");
            AssuranceIngress.ValidateSha(snapshot.Head);
            AssuranceIngress.ValidateSha(snapshot.Base);
            using (var github = Client(new Uri("https://api.github.com/"), Required("BIFROST_ASSURANCE_GITHUB_INSTALLATION_TOKEN")))
            {
                github.DefaultRequestHeaders.Accept.ParseAdd("application/vnd.github+json");
                var publisher = new AdvisoryPublisher(host.StateReader(), new PrivateEvidence(Required("BIFROST_ASSURANCE_EVIDENCE")),
                    new AdvisorySlots(host.DataSource), host.Services.GetRequiredService<WorkflowEffectJournal>(),
                    new GitHubAdvisories(github, long.Parse(Required("BIFROST_ASSURANCE_GITHUB_APP_ID"), CultureInfo.InvariantCulture)), controls);
                var publication = await publisher.PublishAsync(
                    publisherAuthority ?? throw new InvalidOperationException("Publisher authority is required for publish mode."),
                    snapshot,
                    stopping.Token);
                Console.WriteLine(publication);
                return publication == PublicationDisposition.Published ? 0 : 1;
            }

        default:
            await host.WaitAsync(stopping.Token);
            return 0;
    }
}
catch (OperationCanceledException) when (stopping.IsCancellationRequested)
{
    return 0;
}

static string Required(string name) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } value
    ? value : throw new InvalidOperationException($"Set {name} for this role.");

static AssuranceAuthority Authority(string grant) => new(Required("BIFROST_ASSURANCE_TENANT"),
    long.Parse(Required("BIFROST_ASSURANCE_INSTALLATION"), CultureInfo.InvariantCulture),
    [Required("BIFROST_ASSURANCE_REPOSITORY")], [grant]);

static HttpClient Client(Uri address, string token)
{
    var client = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false }) { BaseAddress = address, Timeout = TimeSpan.FromSeconds(10) };
    client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
    client.DefaultRequestHeaders.UserAgent.ParseAdd("bifrost-pr-assurance/1");
    return client;
}
