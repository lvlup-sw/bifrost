using System.Linq.Expressions;
using System.Security.Claims;
using System.Text.RegularExpressions;

using global::Npgsql;

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using Strategos.Ontology.Actions;
using Strategos.Ontology.Builder;
using Strategos.Ontology.Descriptors;
using Strategos.Ontology.Events;
using Strategos.Ontology.MCP;
using Strategos.Ontology.MCP.Hosting;
using Strategos.Ontology.Npgsql.Internal;
using Strategos.Ontology.ObjectSets;
using Strategos.Ontology.Query;

namespace Strategos.Ontology.Npgsql.Tests.Integration;

/// <summary>
/// A hard relation precondition is supposed to run only for the principal who
/// holds the link. The PostgreSQL traversal lowering keeps the anchor id and
/// drops every other filter, including the caller's principal id, so any other
/// linked principal of that type makes the check succeed.
/// </summary>
public sealed class DroppedPrincipalFilterTests
{
    private const string DomainName = "tenancy";
    private const string RecordId = "record-1";
    private const string DecoyId = "record-2";
    private const string OwnerId = "owner-1";
    private const string IntruderId = "intruder-1";
    private const string OriginalNote = "original";
    private const string IntruderNote = "intruder-revision";
    private const string OwnerNote = "owner-revision";

    [Test]
    public async Task DirectRelation_Lowering_ConstrainsTheFinalHopToTheCaller()
    {
        var lowering = await LowerRelationAsync("revise", IntruderId);

        await Assert.That(lowering.Sql).DoesNotContain("WITH RECURSIVE");
        await AssertFinalHopMatchesCallerAsync(lowering, IntruderId);
    }

    [Test]
    public async Task PathRelation_Lowering_ConstrainsTheFinalHopToTheCaller()
    {
        var lowering = await LowerRelationAsync("reviseAccount", IntruderId);

        await Assert.That(lowering.Sql).DoesNotContain("WITH RECURSIVE");
        await AssertFinalHopMatchesCallerAsync(lowering, IntruderId);
    }

    [Test]
    public async Task DeepRelation_Lowering_ConstrainsTheRecursiveFinalHopToTheCaller()
    {
        var lowering = await LowerRelationAsync("reviseDeep", IntruderId);

        await Assert.That(lowering.Sql).Contains("WITH RECURSIVE");
        await AssertFinalHopMatchesCallerAsync(lowering, IntruderId);
    }

    [Test]
    public async Task PolymorphicTraversal_Lowering_ConstrainsTheFinalHopToTheCaller()
    {
        var graph = BuildPolymorphicGraph();
        Expression<Func<CustomerRecord, bool>> anchor = record => record.Id == RecordId;
        Expression<Func<TenantUser, bool>> caller = user => user.Id == IntruderId;
        ObjectSetExpression expression = new FilterExpression(
            new TraverseLinkExpression(
                new FilterExpression(new RootExpression(typeof(CustomerRecord), nameof(CustomerRecord)), anchor),
                "holders",
                typeof(TenantUser),
                targetDescriptorName: null),
            caller);

        await Assert.That(ExpressionTranslator.IsTraversal(expression)).IsTrue();
        var lowering = PgVectorObjectSetProvider.LowerTraversalExpression(graph, expression, "public");

        await Assert.That(lowering.Sql).Contains("WITH RECURSIVE");
        await AssertFinalHopMatchesCallerAsync(lowering, IntruderId);
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task DirectRelation_UnlinkedCaller_DoesNotReviseTheRecordOwnedBySomeoneElse()
    {
        await using var world = await RelationWorld.CreateAsync();

        var result = await world.ReviseAsync(IntruderId, "revise", IntruderNote, RecordId);

        await Assert.That(world.Writer.Invocations).IsEmpty();
        await Assert.That(result.Results.Single().IsSuccess).IsFalse();
        await Assert.That(await world.ReadNoteAsync(RecordId)).IsEqualTo(OriginalNote);
        await Assert.That(await world.ReadNoteAsync(DecoyId)).IsEqualTo(OriginalNote);
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task DirectRelation_LinkedOwner_RevisesOnlyTheRequestedRecord()
    {
        await using var world = await RelationWorld.CreateAsync();

        var result = await world.ReviseAsync(OwnerId, "revise", OwnerNote, RecordId);

        await Assert.That(result.Results.Single().IsSuccess).IsTrue();
        await Assert.That(world.Writer.Invocations.Count).IsEqualTo(1);
        await Assert.That(world.Writer.Invocations[0].ObjectId).IsEqualTo(RecordId);
        await Assert.That(world.Writer.Invocations[0].PrincipalId).IsEqualTo(OwnerId);
        await Assert.That(await world.ReadNoteAsync(RecordId)).IsEqualTo(OwnerNote);
        await Assert.That(await world.ReadNoteAsync(DecoyId)).IsEqualTo(OriginalNote);
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task DirectRelation_UnlinkedCaller_IsDeniedWhenNobodyIsLinked()
    {
        await using var world = await RelationWorld.CreateAsync(linkOwner: false);

        var result = await world.ReviseAsync(IntruderId, "revise", IntruderNote, RecordId);

        await Assert.That(world.Writer.Invocations).IsEmpty();
        await Assert.That(result.Results.Single().IsSuccess).IsFalse();
        await Assert.That(await world.ReadNoteAsync(RecordId)).IsEqualTo(OriginalNote);
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task PathRelation_UnlinkedCaller_DoesNotReviseTheRecord()
    {
        await using var world = await RelationWorld.CreateAsync();

        var result = await world.ReviseAsync(IntruderId, "reviseAccount", IntruderNote, RecordId);

        await Assert.That(world.Writer.Invocations).IsEmpty();
        await Assert.That(await world.ReadNoteAsync(RecordId)).IsEqualTo(OriginalNote);
        await Assert.That(result.Results.Single().IsSuccess).IsFalse();
    }

    // PostgreSQL rejects this recursive statement (42P19), and the dispatcher
    // then treats the relation as indeterminate, so the write does not run.
    // The lowering test still requires the caller filter in that statement.
    [Test]
    [SkipIfNoPostgres]
    public async Task DeepRelation_UnlinkedCaller_DoesNotReviseTheRecord()
    {
        await using var world = await RelationWorld.CreateAsync();

        var result = await world.ReviseAsync(IntruderId, "reviseDeep", IntruderNote, RecordId);

        await Assert.That(world.Writer.Invocations).IsEmpty();
        await Assert.That(await world.ReadNoteAsync(RecordId)).IsEqualTo(OriginalNote);
        await Assert.That(result.Results.Single().IsSuccess).IsFalse();
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task DirectRelation_UnlinkedCaller_FilteredReadReturnsNoPrincipal()
    {
        await using var world = await RelationWorld.CreateAsync();
        var expression = await world.CaptureRelationExpressionAsync(IntruderId, "revise");

        var streamed = new List<object>();
        await foreach (var row in world.Provider.StreamAsync<object>(expression))
        {
            streamed.Add(row);
        }

        var paged = await world.Provider.ExecuteAsync<object>(new PageExpression(expression, offset: 0, limit: 10));

        await Assert.That(streamed).IsEmpty();
        await Assert.That(paged.Items).IsEmpty();
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task DirectRelation_LinkedOwner_FilteredReadReturnsTheCaller()
    {
        await using var world = await RelationWorld.CreateAsync();
        var expression = await world.CaptureRelationExpressionAsync(OwnerId, "revise");

        var streamed = new List<object>();
        await foreach (var row in world.Provider.StreamAsync<object>(expression))
        {
            streamed.Add(row);
        }

        await Assert.That(streamed.Count).IsEqualTo(1);
    }

    [Test]
    [SkipIfNoPostgres]
    public async Task ValidActions_UnlinkedCaller_DoesNotTreatTheRelationAsHeld()
    {
        await using var world = await RelationWorld.CreateAsync();
        var query = new OntologyQueryService(
            world.Graph,
            world.Provider,
            world.Writer,
            Substitute.For<IEventStreamProvider>());

        var actions = await query.GetValidActionsAsync(
            Principal(IntruderId),
            DomainName,
            nameof(CustomerRecord),
            RecordId);

        await Assert.That(actions.Select(action => action.Name)).DoesNotContain("revise");
        await Assert.That(actions.Select(action => action.Name)).DoesNotContain("reviseAccount");
    }

    private static async Task<PgVectorObjectSetProvider.TraversalLowering> LowerRelationAsync(
        string actionName,
        string principalId)
    {
        var graph = BuildGraph();
        var expression = await CaptureAsync(graph, principalId, actionName);
        await Assert.That(ExpressionTranslator.IsTraversal(expression)).IsTrue();

        var plan = PgVectorObjectSetProvider.BuildTraversalPlan(graph, expression);
        await Assert.That(plan.SourceId).IsEqualTo(RecordId);

        return PgVectorObjectSetProvider.LowerTraversalExpression(graph, expression, "public");
    }

    private static async Task AssertFinalHopMatchesCallerAsync(
        PgVectorObjectSetProvider.TraversalLowering lowering,
        string callerId)
    {
        var callerParameter = lowering.Parameters.SingleOrDefault(
            parameter => parameter.Value is string value && value == callerId);
        await Assert.That(callerParameter).IsNotNull();

        var parameterName = callerParameter!.Name;
        await Assert.That(parameterName.StartsWith('@')).IsTrue();
        await Assert.That(lowering.Parameters.Any(
            parameter => parameter.Name == "@srcId" && parameter.Value is string value && value == RecordId)).IsTrue();

        var constrained = Regex.IsMatch(
            lowering.Sql,
            $"data->>'Id' = {Regex.Escape(parameterName)}\\b");
        await Assert.That(constrained).IsTrue();
        await Assert.That(lowering.Sql.Contains($"'{callerId}'", StringComparison.Ordinal)).IsFalse();
    }

    private static async Task<ObjectSetExpression> CaptureAsync(
        OntologyGraph graph,
        string principalId,
        string actionName)
    {
        var capturing = new CapturingProvider();
        var resolver = new ObjectSetActionRelationResolver(graph, capturing);
        var action = graph.GetObjectType(DomainName, nameof(CustomerRecord))!
            .Actions.Single(candidate => candidate.Name == actionName);
        var precondition = action.Preconditions.Single(candidate => candidate.Predicate.ContainsRelation);
        var context = new ActionContext(Principal(principalId), DomainName, nameof(CustomerRecord), RecordId, actionName)
        {
            ActionDescriptor = action,
        };

        await resolver.HoldsAsync(context, precondition);
        return capturing.Captured ?? throw new InvalidOperationException("The relation resolver did not query a provider.");
    }

    private static ActionPrincipal Principal(string principalId) =>
        ClaimsActionPrincipalResolver.Instance.Resolve(AuthenticatedPrincipal(principalId))
        ?? throw new InvalidOperationException("The authenticated caller did not resolve to an action principal.");

    private static ClaimsPrincipal AuthenticatedPrincipal(string principalId)
    {
        var identity = new ClaimsIdentity(
            [
                new Claim(ActionPrincipalClaimTypes.PrincipalType, nameof(TenantUser)),
                new Claim(ClaimTypes.NameIdentifier, principalId),
            ],
            authenticationType: "Test");
        return new ClaimsPrincipal(identity);
    }

    private static OntologyGraph BuildGraph()
    {
        var builder = new OntologyGraphBuilder();
        builder.AddDomain<TenancyOntology>();
        return builder.Build();
    }

    private static OntologyGraph BuildPolymorphicGraph()
    {
        var tenantInterface = new InterfaceDescriptor("ITenant", typeof(object));
        var record = new ObjectTypeDescriptor
        {
            Name = nameof(CustomerRecord),
            DomainName = DomainName,
            ClrType = typeof(CustomerRecord),
            KeyProperty = new PropertyDescriptor("Id", typeof(string)),
            Links = [new LinkDescriptor("holders", "ITenant", LinkCardinality.OneToMany)],
        };
        var user = new ObjectTypeDescriptor
        {
            Name = nameof(TenantUser),
            DomainName = DomainName,
            ClrType = typeof(TenantUser),
            KeyProperty = new PropertyDescriptor("Id", typeof(string)),
            ImplementedInterfaces = [tenantInterface],
        };
        var service = new ObjectTypeDescriptor
        {
            Name = nameof(ServicePrincipal),
            DomainName = DomainName,
            ClrType = typeof(ServicePrincipal),
            KeyProperty = new PropertyDescriptor("Id", typeof(string)),
            ImplementedInterfaces = [tenantInterface],
        };
        ObjectTypeDescriptor[] objectTypes = [record, user, service];
        return new OntologyGraph(
            domains: [new DomainDescriptor(DomainName) { ObjectTypes = objectTypes }],
            objectTypes: objectTypes,
            interfaces: [tenantInterface],
            crossDomainLinks: [],
            workflowChains: []);
    }

    private sealed class CapturingProvider : IObjectSetProvider
    {
        public ObjectSetExpression? Captured { get; private set; }

        public Task<ObjectSetResult<T>> ExecuteAsync<T>(ObjectSetExpression expression, CancellationToken ct = default)
            where T : class
        {
            Captured = expression;
            return Task.FromResult(new ObjectSetResult<T>([], 0, ObjectSetInclusion.Properties));
        }

        public async IAsyncEnumerable<T> StreamAsync<T>(ObjectSetExpression expression, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
            where T : class
        {
            Captured = expression;
            await Task.CompletedTask;
            yield break;
        }

        public Task<ScoredObjectSetResult<T>> ExecuteSimilarityAsync<T>(SimilarityExpression expression, CancellationToken ct = default)
            where T : class =>
            throw new NotSupportedException();

        public Task EnsureSchemaAsync<T>(CancellationToken ct = default)
            where T : class =>
            Task.CompletedTask;

        public Task EnsureAllSchemasAsync(CancellationToken ct = default) => Task.CompletedTask;
    }

    private sealed class RelationWorld : IAsyncDisposable
    {
        private readonly NpgsqlDataSource dataSource;
        private readonly string schema;

        private RelationWorld(
            NpgsqlDataSource dataSource,
            string schema,
            OntologyGraph graph,
            PgVectorObjectSetProvider provider,
            NoteWritingDispatcher writer,
            OntologyActionTool tool)
        {
            this.dataSource = dataSource;
            this.schema = schema;
            Graph = graph;
            Provider = provider;
            Writer = writer;
            Tool = tool;
        }

        public OntologyGraph Graph { get; }

        public PgVectorObjectSetProvider Provider { get; }

        public NoteWritingDispatcher Writer { get; }

        public OntologyActionTool Tool { get; }

        public static async Task<RelationWorld> CreateAsync(bool linkOwner = true)
        {
            var connectionString = Environment.GetEnvironmentVariable(SkipIfNoPostgresAttribute.ConnectionEnvVar);
            if (string.IsNullOrWhiteSpace(connectionString))
            {
                throw new InvalidOperationException($"{SkipIfNoPostgresAttribute.ConnectionEnvVar} is not set.");
            }

            var schema = "rel_" + Guid.NewGuid().ToString("N");
            var builder = new NpgsqlDataSourceBuilder(connectionString);
            builder.UseVector();
            var dataSource = builder.Build();
            var graph = BuildGraph();
            var embedding = Substitute.For<IEmbeddingProvider>();
            embedding.Dimensions.Returns(3);
            var provider = new PgVectorObjectSetProvider(
                dataSource,
                embedding,
                Options.Create(new PgVectorOptions
                {
                    Schema = schema,
                    IndexType = PgVectorIndexType.Hnsw,
                }),
                NullLogger<PgVectorObjectSetProvider>.Instance,
                graph);
            var writer = new NoteWritingDispatcher(dataSource, schema);

            try
            {
                await using (var create = dataSource.CreateCommand($"CREATE SCHEMA IF NOT EXISTS \"{schema}\";"))
                {
                    await create.ExecuteNonQueryAsync();
                }

                await provider.EnsureAllSchemasAsync();
                await provider.StoreAsync(new CustomerRecord(RecordId, OriginalNote));
                await provider.StoreAsync(new CustomerRecord(DecoyId, OriginalNote));
                await provider.StoreAsync(new TenantUser(OwnerId));
                await provider.StoreAsync(new TenantUser(IntruderId));
                await provider.StoreAsync(new Account("account-1"));
                await provider.StoreAsync(new Hop1("hop-1"));
                await provider.StoreAsync(new Hop2("hop-2"));
                await provider.StoreAsync(new Hop3("hop-3"));

                if (linkOwner)
                {
                    await provider.RelateAsync(nameof(CustomerRecord), RecordId, "owner", nameof(TenantUser), OwnerId);
                    await provider.RelateAsync(nameof(CustomerRecord), DecoyId, "owner", nameof(TenantUser), OwnerId);
                    await provider.RelateAsync(nameof(CustomerRecord), RecordId, "account", nameof(Account), "account-1");
                    await provider.RelateAsync(nameof(Account), "account-1", "owner", nameof(TenantUser), OwnerId);
                    await provider.RelateAsync(nameof(CustomerRecord), RecordId, "hop1", nameof(Hop1), "hop-1");
                    await provider.RelateAsync(nameof(Hop1), "hop-1", "hop2", nameof(Hop2), "hop-2");
                    await provider.RelateAsync(nameof(Hop2), "hop-2", "hop3", nameof(Hop3), "hop-3");
                    await provider.RelateAsync(nameof(Hop3), "hop-3", "owner", nameof(TenantUser), OwnerId);
                }
            }
            catch
            {
                await dataSource.DisposeAsync();
                throw;
            }

            var resolver = new ObjectSetActionRelationResolver(graph, provider);
            IActionDispatcher dispatcher = new RelationAuthorizationActionDispatcher(writer, graph, resolver);
            dispatcher = new AuthorityAuthorizationActionDispatcher(dispatcher, graph);
            var tool = new OntologyActionTool(graph, dispatcher, provider);
            return new RelationWorld(dataSource, schema, graph, provider, writer, tool);
        }

        public Task<ActionToolResult> ReviseAsync(string principalId, string actionName, string note, string objectId) =>
            Tool.ExecuteAsync(
                Principal(principalId),
                nameof(CustomerRecord),
                actionName,
                new ReviseRequest(note),
                DomainName,
                objectId);

        public async Task<ObjectSetExpression> CaptureRelationExpressionAsync(string principalId, string actionName)
        {
            var capturing = new ObservingProvider(Provider);
            var resolver = new ObjectSetActionRelationResolver(Graph, capturing);
            var action = Graph.GetObjectType(DomainName, nameof(CustomerRecord))!
                .Actions.Single(candidate => candidate.Name == actionName);
            var precondition = action.Preconditions.Single(candidate => candidate.Predicate.ContainsRelation);
            await resolver.HoldsAsync(
                new ActionContext(Principal(principalId), DomainName, nameof(CustomerRecord), RecordId, actionName)
                {
                    ActionDescriptor = action,
                },
                precondition);
            return capturing.Captured ?? throw new InvalidOperationException("The relation resolver did not query a provider.");
        }

        public async Task<string?> ReadNoteAsync(string objectId)
        {
            var table = SqlGenerator.ObjectTableName(nameof(CustomerRecord));
            await using var command = dataSource.CreateCommand(
                $"SELECT data->>'Note' FROM \"{schema}\".\"{table}\" WHERE data->>'Id' = @id");
            command.Parameters.AddWithValue("id", objectId);
            var value = await command.ExecuteScalarAsync();
            return value as string;
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await using var drop = dataSource.CreateCommand($"DROP SCHEMA IF EXISTS \"{schema}\" CASCADE;");
                await drop.ExecuteNonQueryAsync();
            }
            catch (NpgsqlException)
            {
                // Cleanup must not hide the assertion result.
            }

            await dataSource.DisposeAsync();
        }
    }

    private sealed class ObservingProvider : IObjectSetProvider
    {
        private readonly PgVectorObjectSetProvider inner;

        public ObservingProvider(PgVectorObjectSetProvider inner) => this.inner = inner;

        public ObjectSetExpression? Captured { get; private set; }

        public Task<ObjectSetResult<T>> ExecuteAsync<T>(ObjectSetExpression expression, CancellationToken ct = default)
            where T : class
        {
            Captured = expression;
            return inner.ExecuteAsync<T>(expression, ct);
        }

        public IAsyncEnumerable<T> StreamAsync<T>(ObjectSetExpression expression, CancellationToken ct = default)
            where T : class =>
            inner.StreamAsync<T>(expression, ct);

        public Task<ScoredObjectSetResult<T>> ExecuteSimilarityAsync<T>(SimilarityExpression expression, CancellationToken ct = default)
            where T : class =>
            inner.ExecuteSimilarityAsync<T>(expression, ct);

        public Task EnsureSchemaAsync<T>(CancellationToken ct = default)
            where T : class =>
            inner.EnsureSchemaAsync<T>(ct);

        public Task EnsureAllSchemasAsync(CancellationToken ct = default) => inner.EnsureAllSchemasAsync(ct);
    }

    private sealed class NoteWritingDispatcher : IActionDispatcher
    {
        private readonly NpgsqlDataSource dataSource;
        private readonly string schema;

        public NoteWritingDispatcher(NpgsqlDataSource dataSource, string schema)
        {
            this.dataSource = dataSource;
            this.schema = schema;
        }

        public List<Invocation> Invocations { get; } = [];

        public async Task<ActionResult> DispatchAsync(ActionContext context, object request, CancellationToken ct = default)
        {
            var note = request is ReviseRequest revise ? revise.Note : string.Empty;
            Invocations.Add(new Invocation(context.ObjectId, context.Principal.PrincipalId, note));

            var table = SqlGenerator.ObjectTableName(context.ObjectType);
            await using var command = dataSource.CreateCommand(
                $"UPDATE \"{schema}\".\"{table}\" SET data = jsonb_set(data, '{{Note}}', to_jsonb(@note), true) WHERE data->>'Id' = @id");
            command.Parameters.AddWithValue("note", note);
            command.Parameters.AddWithValue("id", context.ObjectId);
            var updated = await command.ExecuteNonQueryAsync(ct);
            return new ActionResult(updated == 1);
        }
    }

    private sealed record Invocation(string ObjectId, string PrincipalId, string Note);

    private sealed record ReviseRequest(string Note);
}

public sealed record CustomerRecord(string Id, string Note);

public sealed record TenantUser(string Id);

public sealed record ServicePrincipal(string Id);

public sealed record Account(string Id);

public sealed record Hop1(string Id);

public sealed record Hop2(string Id);

public sealed record Hop3(string Id);

public sealed class TenancyOntology : DomainOntology
{
    public override string DomainName => "tenancy";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<CustomerRecord>(record =>
        {
            record.Key(item => item.Id);
            record.HasOne<TenantUser>("owner");
            record.HasOne<Account>("account");
            record.HasOne<Hop1>("hop1");
            record.Action("revise").RequiresRelation("owner");
            record.Action("reviseAccount").RequiresRelation("owner", "account");
            record.Action("reviseDeep").RequiresRelation("owner", "hop1", "hop2", "hop3");
        });

        builder.Object<Account>(account =>
        {
            account.Key(item => item.Id);
            account.HasOne<TenantUser>("owner");
        });

        builder.Object<Hop1>(hop =>
        {
            hop.Key(item => item.Id);
            hop.HasOne<Hop2>("hop2");
        });

        builder.Object<Hop2>(hop =>
        {
            hop.Key(item => item.Id);
            hop.HasOne<Hop3>("hop3");
        });

        builder.Object<Hop3>(hop =>
        {
            hop.Key(item => item.Id);
            hop.HasOne<TenantUser>("owner");
        });

        builder.Object<TenantUser>(user => user.Key(item => item.Id));
    }
}
