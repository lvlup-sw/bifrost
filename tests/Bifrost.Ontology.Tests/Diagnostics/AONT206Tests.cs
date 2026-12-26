using System.Collections.Immutable;

using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Tests.TestInfrastructure;

namespace Bifrost.Ontology.Tests.Diagnostics;

/// <summary>
/// DR-7 (Task 28): AONT206 is an opt-in info-severity hygiene hint
/// flagged when a hand-declared property is ALSO contributed by the
/// ingested side. Gated behind the MSBuild property
/// <c>OntologyEnableHygieneHints</c> — wired through
/// <see cref="OntologyOptions.EnableHygieneHints"/>. Off by default so
/// existing graphs are not flooded with cosmetic hints.
/// </summary>
public class AONT206Tests
{
    private static readonly DateTimeOffset Timestamp =
        new(2026, 5, 10, 12, 0, 0, TimeSpan.Zero);

    public sealed class HandPos
    {
        public string Id { get; set; } = string.Empty;
        public string Symbol { get; set; } = string.Empty;
    }

    private sealed class HandPositionOntology : DomainOntology
    {
        public override string DomainName => "Trading";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<HandPos>("Position", obj =>
            {
                obj.Key(p => p.Id);
                obj.Property(p => p.Symbol);
            });
        }
    }

    // Same property name as the hand declaration:
    // hygiene-hint territory.
    private static TestOntologySource BuildSourceWithOverlappingSymbol() =>
        new()
        {
            SourceId = "marten-typescript",
            Deltas = ImmutableArray.Create<OntologyDelta>(
                new OntologyDelta.AddObjectType(
                    new ObjectTypeDescriptor
                    {
                        Name = "Position",
                        DomainName = "Trading",
                        ClrType = null,
                        SymbolKey = "scip-typescript ./pos.ts#Position",
                        LanguageId = "typescript",
                        Source = DescriptorSource.Ingested,
                        SourceId = "marten-typescript",
                        Properties = new List<PropertyDescriptor>
                        {
                            new("Symbol", typeof(string)) { Source = DescriptorSource.Ingested },
                        },
                    })
                {
                    SourceId = "marten-typescript",
                    Timestamp = Timestamp,
                }),
        };

    [Test]
    public async Task Build_HandPropertyAlsoIngested_AONT206InfoWhenEnabled()
    {
        var options = new OntologyOptions { EnableHygieneHints = true };

        var graph = await new OntologyGraphBuilder()
            .WithOptions(options)
            .AddDomain<HandPositionOntology>()
            .AddSources(new IOntologySource[] { BuildSourceWithOverlappingSymbol() })
            .BuildAsync();

        var aont206 = graph.NonFatalDiagnostics.FirstOrDefault(d => d.Id == "AONT206");
        await Assert.That(aont206).IsNotNull();
        await Assert.That(aont206!.Severity)
            .IsEqualTo(Bifrost.Ontology.Diagnostics.OntologyDiagnosticSeverity.Info);
        await Assert.That(aont206.PropertyName).IsEqualTo("Symbol");
    }

    [Test]
    public async Task AddOntology_EnableHygieneHints_ReachesTheGraphBuilder()
    {
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        services.AddOntology(options =>
        {
            options.EnableHygieneHints = true;
            options.AddDomain<HandPositionOntology>().AddSource<OverlappingSymbolSource>();
        });

        await using var provider = Microsoft.Extensions.DependencyInjection.ServiceCollectionContainerBuilderExtensions.BuildServiceProvider(services);
        var graph = await provider.InitializeOntologyAsync();

        await Assert.That(graph.NonFatalDiagnostics.Any(d => d.Id == "AONT206")).IsTrue();
    }

    private sealed class OverlappingSymbolSource : IOntologySource
    {
        private readonly TestOntologySource inner = BuildSourceWithOverlappingSymbol();

        public string SourceId => this.inner.SourceId;

        public IAsyncEnumerable<OntologyDelta> LoadAsync(CancellationToken cancellationToken) => this.inner.LoadAsync(cancellationToken);

        public IAsyncEnumerable<OntologyDelta> SubscribeAsync(CancellationToken cancellationToken) => this.inner.SubscribeAsync(cancellationToken);
    }

    // No WithOptions call — default EnableHygieneHints is false; the
    // hint must not fire.
    [Test]
    public async Task Build_HandPropertyAlsoIngested_NoAONT206ByDefault()
    {
        var graph = await new OntologyGraphBuilder()
            .AddDomain<HandPositionOntology>()
            .AddSources(new IOntologySource[] { BuildSourceWithOverlappingSymbol() })
            .BuildAsync();

        await Assert.That(graph.NonFatalDiagnostics.Any(d => d.Id == "AONT206")).IsFalse();
    }
}
