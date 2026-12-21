using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.Postgresql;
using Wolverine.Runtime;

namespace Bifrost.PrAssurance;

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
            var baseline = await ObserveAsync(role, ConfigureNative);
            var declared = await ObserveAsync(role, AssuranceHostDefinition.Apply);
            if (baseline.Schema != declared.Schema || baseline.Schema != AssuranceHostDefinition.DocumentSchema)
            {
                throw new InvalidOperationException($"DurableRecordStore produced different schema bindings for {role}.");
            }

            if (!baseline.Routes.SequenceEqual(declared.Routes))
            {
                throw new InvalidOperationException($"Wolverine produced different endpoints or subscriptions for {role}.");
            }
        }

        async Task<(string Schema, string[] Routes)> ObserveAsync(AssuranceRole role, Action<WolverineOptions, string, AssuranceRole> configure)
        {
            await using var host = await AssuranceHost.StartAsync(database, service, role, new(), 1, runner, evidence, limits,
                cancellationToken: ct, configureHost: configure);
            var store = host.Services.GetRequiredService<DurableRecordStore>();
            await using var session = store.QuerySession();
            _ = await session.ListAllAsync<AssuranceCaseUpdate>(ct);
            _ = await session.ListAllAsync<PatchPublicationIntent>(ct);
            return (store.Options.DatabaseSchemaName, Routes(host, role).ToArray());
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
            var expectsPublication = queue != "assurance_case" || role is AssuranceRole.Coordinator or AssuranceRole.Dispatcher;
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
        options.UseBifrostWorkflowPostgresql(
            database,
            new DurableWorkflowSchemas { Documents = AssuranceHostDefinition.DocumentSchema, Messages = "assurance_messages", Queues = "assurance_queue" },
            store =>
            {
                store.RegisterCustomRecord<AssuranceCaseUpdate>(
                    static update => update.Id.ToString("N"),
                    (JsonTypeInfo<AssuranceCaseUpdate>)AssuranceJson.Options.GetTypeInfo(typeof(AssuranceCaseUpdate)));
                store.RegisterCustomRecord<PatchPublicationIntent>(
                    static intent => intent.Id.ToString("N"),
                    (JsonTypeInfo<PatchPublicationIntent>)AssuranceJson.Options.GetTypeInfo(typeof(PatchPublicationIntent)));
            });

        options.PublishMessage<DurableAdmissionMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.AdmissionQueue).UseDurableOutbox();
        options.PublishMessage<DurableOutcomeMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();
        options.PublishMessage<DurableApprovalTimeout>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();

        if ((role & (AssuranceRole.Coordinator | AssuranceRole.Dispatcher)) != 0)
        {
            Register<ReviewAssessed>(AssuranceCaseHandler.Assessed);
            Register<RepairClosed>(AssuranceCaseHandler.Closed);
            Register<PatchAuthorized>(AssuranceCaseHandler.Authorized);
        }

        if (role.HasFlag(AssuranceRole.Coordinator))
        {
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
