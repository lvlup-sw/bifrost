using System.Text.Json.Serialization.Metadata;
using Marten;
using Microsoft.Extensions.DependencyInjection;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Services;
using Strategos.Services.Compilation;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.Postgresql;
using Wolverine.Runtime;

namespace Strategos.PrAssurance;

/// <summary>Compares the native production registrations with the property-authored host for each deployment role.</summary>
internal static class AssuranceHostParity
{
    private static readonly (Type Message, string Queue, AssuranceRole Listener)[] RoutedMessages =
    [
        (typeof(DurableAdmissionMessage), DurableWorkflowRegistration.AdmissionQueue, AssuranceRole.Dispatcher),
        (typeof(DurableOutcomeMessage), DurableWorkflowRegistration.OutcomeQueue, AssuranceRole.Coordinator),
        (typeof(DurableApprovalTimeout), DurableWorkflowRegistration.OutcomeQueue, AssuranceRole.Coordinator),
        (typeof(ReviewAssessed), "assurance_case", AssuranceRole.Coordinator),
        (typeof(RepairClosed), "assurance_case", AssuranceRole.Coordinator),
        (typeof(PatchAuthorized), "assurance_case", AssuranceRole.Coordinator),
    ];

    internal static async Task VerifyAsync(CompiledService service, string database, IIsolatedWorkerLauncher runner,
        PrivateEvidence evidence, SupervisorLimits limits, CancellationToken ct)
    {
        foreach (var role in new[] { AssuranceRole.Coordinator, AssuranceRole.Dispatcher, AssuranceRole.Publisher })
        {
            var baseline = await ObserveAsync(role, ConfigureNative).ConfigureAwait(false);
            var declared = await ObserveAsync(role, AssuranceHostDefinition.Apply).ConfigureAwait(false);
            if (baseline.Schema != declared.Schema || !declared.Schema.Contains("mt_doc_assurancecaseupdate", StringComparison.Ordinal) ||
                !declared.Schema.Contains("mt_doc_patchpublicationintent", StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"Marten produced different document mappings for {role}.");
            }

            if (!baseline.Routes.SequenceEqual(declared.Routes))
            {
                throw new InvalidOperationException($"Wolverine produced different endpoints or subscriptions for {role}.");
            }
        }

        async Task<(string Schema, string[] Routes)> ObserveAsync(AssuranceRole role, Action<WolverineOptions, string, AssuranceRole> configure)
        {
            await using var host = await AssuranceHost.StartAsync(database, service, role, new(), 1, runner, evidence, limits,
                cancellationToken: ct, configureHost: configure).ConfigureAwait(false);
            return (host.Services.GetRequiredService<IDocumentStore>().Storage.ToDatabaseScript(), Routes(host, role).ToArray());
        }
    }

    private static IEnumerable<string> Routes(AssuranceHost host, AssuranceRole role)
    {
        var runtime = host.Services.GetRequiredService<IWolverineRuntime>();
        foreach (var endpoint in runtime.Options.Transports.AllEndpoints()
            .Where(endpoint => endpoint.Uri.Scheme == "postgresql").OrderBy(endpoint => endpoint.Uri.AbsoluteUri, StringComparer.Ordinal))
        {
            yield return $"{endpoint.Uri} {endpoint.IsListener} {endpoint.Mode}";
        }

        foreach (var (type, queue, listener) in RoutedMessages)
        {
            var destinations = runtime.ExplainRoutingFor(type).FinalRoutes.Select(route => route.Endpoint).OrderBy(uri => uri.AbsoluteUri, StringComparer.Ordinal).ToArray();
            var expectsPublication = queue != "assurance_case" || role == AssuranceRole.Coordinator;
            if (expectsPublication)
            {
                var endpoint = runtime.Options.Transports.AllEndpoints().Single(item => item.Uri.Scheme == "postgresql" && item.Uri.Host == queue);
                if (destinations.Length != 1 || destinations[0] != endpoint.Uri || endpoint.Mode != EndpointMode.Durable ||
                    endpoint.IsListener != (role == listener))
                {
                    throw new InvalidOperationException($"{role} has an unexpected publication, durability, or listener for {type.Name}.");
                }
            }
            else if (destinations.Any(uri => uri.Scheme == "postgresql" && uri.Host == queue))
            {
                throw new InvalidOperationException($"{role} exposes a coordinator terminal route for {type.Name}.");
            }

            yield return $"{type.FullName} {string.Join(',', destinations.Select(uri => uri.AbsoluteUri))}";
        }
    }

    private static void ConfigureNative(WolverineOptions options, string database, AssuranceRole role)
    {
        options.UseStrategosWorkflowPostgresql(database, "assurance_docs", "assurance_messages", "assurance_queue", store =>
        {
            DurableWorkflowDocuments.Configure(store);
            store.Schema.For<AssuranceCaseUpdate>();
            store.Schema.For<PatchPublicationIntent>();
        });

        options.PublishMessage<DurableAdmissionMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.AdmissionQueue).UseDurableOutbox();
        options.PublishMessage<DurableOutcomeMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();
        options.PublishMessage<DurableApprovalTimeout>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();

        if (role.HasFlag(AssuranceRole.Coordinator))
        {
            Register<ReviewAssessed>(AssuranceCaseHandler.Assessed);
            Register<RepairClosed>(AssuranceCaseHandler.Closed);
            Register<PatchAuthorized>(AssuranceCaseHandler.Authorized);
            options.ListenToPostgresqlQueue("assurance_case").UseDurableInbox();
            options.Discovery.IncludeType(typeof(AssuranceCaseHandler));
            options.Discovery.IncludeType(typeof(DurableOutcomeHandler));
            options.Discovery.IncludeType(typeof(DurableApprovalTimeoutHandler));
            options.ListenToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableInbox();
        }

        if (role.HasFlag(AssuranceRole.Dispatcher))
        {
            options.Discovery.IncludeType(typeof(AssuranceAdmissionHandler));
            options.ListenToPostgresqlQueue(DurableWorkflowRegistration.AdmissionQueue).UseDurableInbox();
        }

        void Register<T>(string schema) where T : class, IWorkflowTerminalMessage
        {
            options.Services.AddWorkflowTerminalMessage(schema, 1, AssuranceDefinition.ComponentDigest(schema),
                (JsonTypeInfo<T>)AssuranceJson.Options.GetTypeInfo(typeof(T)));
            options.PublishMessage<T>().ToPostgresqlQueue("assurance_case").UseDurableOutbox();
        }
    }
}
