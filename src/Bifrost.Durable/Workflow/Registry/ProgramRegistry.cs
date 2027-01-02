// =============================================================================
// <copyright file="ProgramRegistry.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text;
using Bifrost.Definitions;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Registry;

/// <summary>The operations of the program registry that need a decision of the publication policy (DR-9).</summary>
internal enum ProgramRegistryOperation
{
    /// <summary>Store the bytes of a program.</summary>
    Publish,

    /// <summary>Move the pointer of a service to a program.</summary>
    Activate,

    /// <summary>Stop new starts of a program.</summary>
    Retire,

    /// <summary>Store a schema adapter.</summary>
    PublishAdapter,
}

/// <summary>
/// The access policy of publication. Publication has its own type and its own policy, apart from the policies of start,
/// signal and approval (DR-9). A registry without a policy refuses every write: it fails closed.
/// </summary>
/// <param name="principal">The authenticated caller. The tenant of the operation is the tenant of the principal.</param>
/// <param name="operation">The operation.</param>
/// <param name="cancellationToken">A token that cancels the decision.</param>
/// <returns>True when the caller can do the operation for its tenant.</returns>
internal delegate ValueTask<bool> AuthorizeProgramOperation(
    RemoteJobPrincipal principal, ProgramRegistryOperation operation, CancellationToken cancellationToken);

/// <summary>The limits that publication applies to each tenant (DR-9).</summary>
/// <param name="MaxStoredBytes">The most program bytes that one tenant can store.</param>
/// <param name="MaxPublications">The most programs that one tenant can publish in one <paramref name="RateWindow"/>.</param>
/// <param name="RateWindow">The window of the rate limit.</param>
internal sealed record ProgramPublicationLimits(long MaxStoredBytes, int MaxPublications, TimeSpan RateWindow)
{
    /// <summary>Gets the starting limits: 64 MiB of programs and 60 publications in one hour for each tenant.</summary>
    internal static ProgramPublicationLimits Default { get; } = new(64L << 20, 60, TimeSpan.FromHours(1));

    /// <summary>Throws when a limit is not positive.</summary>
    internal void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(this.MaxStoredBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(this.MaxPublications);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(this.RateWindow, TimeSpan.Zero);
    }
}

/// <summary>The digest of a program or of a schema adapter: the lowercase SHA-256 of its exact bytes.</summary>
internal readonly record struct ProgramDigest
{
    private ProgramDigest(string value) => this.Value = value;

    /// <summary>Gets the 64 lowercase hexadecimal characters.</summary>
    internal string Value { get; }

    /// <summary>Makes a digest from its text.</summary>
    /// <param name="value">64 lowercase hexadecimal characters.</param>
    /// <returns>The digest.</returns>
    /// <exception cref="ArgumentException">The text is not a digest.</exception>
    internal static ProgramDigest From(string value) =>
        value is { Length: 64 } && value.All(static c => c is (>= '0' and <= '9') or (>= 'a' and <= 'f'))
            ? new ProgramDigest(value)
            : throw new ArgumentException("A program digest is 64 lowercase hexadecimal characters.", nameof(value));

    /// <summary>Computes the digest of bytes.</summary>
    /// <param name="bytes">The exact bytes.</param>
    /// <returns>The digest.</returns>
    internal static ProgramDigest Of(ReadOnlySpan<byte> bytes) => new(PortablePlatform.Sha256Hex(bytes));

    /// <inheritdoc/>
    public override string ToString() => this.Value;
}

/// <summary>The identity of a service whose active program a pointer names: the service schema and the service key.</summary>
/// <param name="Schema">The service schema. Empty for the server host.</param>
/// <param name="Key">The service key.</param>
internal readonly record struct ProgramService(string Schema, string Key);

/// <summary>The command of <see cref="ProgramRegistry.ActivateAsync"/>: move the pointer of a service by compare-and-set.</summary>
/// <param name="Service">The service.</param>
/// <param name="Digest">The program that becomes active.</param>
/// <param name="ActivationId">The identity of the activation. A run pins it with the digest.</param>
/// <param name="ExpectedDigest">The program that the caller expects the pointer to name now, or null when the service has no pointer yet.</param>
/// <param name="WorkflowNames">The workflow names of the program. The service takes them, and a name of another service refuses the activation.</param>
/// <param name="ExpectedActivationId">The activation id that the caller expects the pointer to hold now, or null when not constrained by activation id.</param>
internal sealed record ProgramActivation(
    ProgramService Service,
    ProgramDigest Digest,
    string ActivationId,
    ProgramDigest? ExpectedDigest,
    ImmutableArray<string> WorkflowNames,
    string? ExpectedActivationId = null)
{
    /// <summary>Makes the command for a compiled program, with the names of its workflows.</summary>
    /// <param name="service">The service.</param>
    /// <param name="program">The compiled program.</param>
    /// <param name="activationId">The identity of the activation.</param>
    /// <param name="expectedDigest">The program that the pointer names now, or null.</param>
    /// <param name="expectedActivationId">The activation id that the pointer holds now, or null.</param>
    /// <returns>The command.</returns>
    internal static ProgramActivation For(
        ProgramService service,
        CompiledService program,
        string activationId,
        ProgramDigest? expectedDigest,
        string? expectedActivationId = null)
    {
        ArgumentNullException.ThrowIfNull(program);
        return new(service, ProgramDigest.From(program.Digest), activationId, expectedDigest,
            [.. program.Graph.Workflows.Select(static workflow => workflow.Key.Name).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)],
            expectedActivationId);
    }
}

/// <summary>The outcome of <see cref="ProgramRegistry.PublishAsync"/>. A closed type: decide with <see cref="Match{T}"/> (U-19).</summary>
[Bifrost.Conventions.ClosedOutcome]
internal abstract class ProgramPublishOutcome
{
    private ProgramPublishOutcome()
    {
    }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(
        Func<Stored, T> published,
        Func<Stored, T> duplicate,
        Func<string, T> invalid,
        Func<long, T> overByteLimit,
        Func<long, T> overRateLimit,
        Func<T> forbidden);

    /// <summary>The facts of a stored program.</summary>
    /// <param name="Digest">The digest of the program.</param>
    /// <param name="Epoch">The catalog epoch of the tenant after the call.</param>
    /// <param name="StoredBytes">The program bytes that the tenant stores after the call.</param>
    /// <param name="UnprovedActions">The ontology action references of the program that have no build-time proof.</param>
    internal sealed record Stored(ProgramDigest Digest, long Epoch, long StoredBytes, ImmutableArray<string> UnprovedActions);

    /// <summary>The program was stored by this call.</summary>
    internal sealed class Published(Stored stored) : ProgramPublishOutcome
    {
        internal override T Match<T>(Func<Stored, T> published, Func<Stored, T> duplicate, Func<string, T> invalid, Func<long, T> overByteLimit, Func<long, T> overRateLimit, Func<T> forbidden) => published(stored);
    }

    /// <summary>The program was stored before. The call wrote nothing.</summary>
    internal sealed class Duplicate(Stored stored) : ProgramPublishOutcome
    {
        internal override T Match<T>(Func<Stored, T> published, Func<Stored, T> duplicate, Func<string, T> invalid, Func<long, T> overByteLimit, Func<long, T> overRateLimit, Func<T> forbidden) => duplicate(stored);
    }

    /// <summary>The bytes are not a valid format 4 program, or they do not hash to their digest. Nothing was stored.</summary>
    internal sealed class Invalid(string reason) : ProgramPublishOutcome
    {
        internal override T Match<T>(Func<Stored, T> published, Func<Stored, T> duplicate, Func<string, T> invalid, Func<long, T> overByteLimit, Func<long, T> overRateLimit, Func<T> forbidden) => invalid(reason);
    }

    /// <summary>The program would pass the stored-byte limit of the tenant. The value is the bytes that the tenant stores.</summary>
    internal sealed class OverByteLimit(long storedBytes) : ProgramPublishOutcome
    {
        internal override T Match<T>(Func<Stored, T> published, Func<Stored, T> duplicate, Func<string, T> invalid, Func<long, T> overByteLimit, Func<long, T> overRateLimit, Func<T> forbidden) => overByteLimit(storedBytes);
    }

    /// <summary>The tenant published its limit of programs in the rate window. The value is the bytes that the tenant stores.</summary>
    internal sealed class OverRateLimit(long storedBytes) : ProgramPublishOutcome
    {
        internal override T Match<T>(Func<Stored, T> published, Func<Stored, T> duplicate, Func<string, T> invalid, Func<long, T> overByteLimit, Func<long, T> overRateLimit, Func<T> forbidden) => overRateLimit(storedBytes);
    }

    /// <summary>The policy refused the caller, or the registry has no policy.</summary>
    internal sealed class Forbidden : ProgramPublishOutcome
    {
        internal override T Match<T>(Func<Stored, T> published, Func<Stored, T> duplicate, Func<string, T> invalid, Func<long, T> overByteLimit, Func<long, T> overRateLimit, Func<T> forbidden) => forbidden();
    }
}

/// <summary>The outcome of <see cref="ProgramRegistry.ActivateAsync"/>. A closed type: decide with <see cref="Match{T}"/> (U-19).</summary>
[Bifrost.Conventions.ClosedOutcome]
internal abstract class ProgramActivationOutcome
{
    private ProgramActivationOutcome()
    {
    }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(
        Func<Pointer, T> activated,
        Func<Pointer, T> duplicate,
        Func<Pointer?, T> conflict,
        Func<T> notFound,
        Func<T> retired,
        Func<NameOwner, T> nameOwned,
        Func<T> forbidden);

    /// <summary>The pointer of the service.</summary>
    /// <param name="Digest">The active program.</param>
    /// <param name="ActivationId">The identity of the activation.</param>
    /// <param name="Epoch">The catalog epoch of the tenant after the call.</param>
    internal sealed record Pointer(ProgramDigest Digest, string ActivationId, long Epoch);

    /// <summary>A workflow name that another service owns.</summary>
    /// <param name="WorkflowName">The name.</param>
    /// <param name="Owner">The service that owns it.</param>
    internal sealed record NameOwner(string WorkflowName, ProgramService Owner);

    /// <summary>The pointer moved to the program.</summary>
    internal sealed class Activated(Pointer pointer) : ProgramActivationOutcome
    {
        internal override T Match<T>(Func<Pointer, T> activated, Func<Pointer, T> duplicate, Func<Pointer?, T> conflict, Func<T> notFound, Func<T> retired, Func<NameOwner, T> nameOwned, Func<T> forbidden) => activated(pointer);
    }

    /// <summary>The pointer already named the program with this activation. The call wrote nothing.</summary>
    internal sealed class Duplicate(Pointer pointer) : ProgramActivationOutcome
    {
        internal override T Match<T>(Func<Pointer, T> activated, Func<Pointer, T> duplicate, Func<Pointer?, T> conflict, Func<T> notFound, Func<T> retired, Func<NameOwner, T> nameOwned, Func<T> forbidden) => duplicate(pointer);
    }

    /// <summary>The pointer did not name the expected program. The value is the pointer as it is, or null when the service has none.</summary>
    internal sealed class Conflict(Pointer? current) : ProgramActivationOutcome
    {
        internal override T Match<T>(Func<Pointer, T> activated, Func<Pointer, T> duplicate, Func<Pointer?, T> conflict, Func<T> notFound, Func<T> retired, Func<NameOwner, T> nameOwned, Func<T> forbidden) => conflict(current);
    }

    /// <summary>The tenant has no program with the digest.</summary>
    internal sealed class NotFound : ProgramActivationOutcome
    {
        internal override T Match<T>(Func<Pointer, T> activated, Func<Pointer, T> duplicate, Func<Pointer?, T> conflict, Func<T> notFound, Func<T> retired, Func<NameOwner, T> nameOwned, Func<T> forbidden) => notFound();
    }

    /// <summary>The program is retired, so it cannot become active.</summary>
    internal sealed class Retired : ProgramActivationOutcome
    {
        internal override T Match<T>(Func<Pointer, T> activated, Func<Pointer, T> duplicate, Func<Pointer?, T> conflict, Func<T> notFound, Func<T> retired, Func<NameOwner, T> nameOwned, Func<T> forbidden) => retired();
    }

    /// <summary>Another service owns a workflow name of the program.</summary>
    internal sealed class NameOwned(NameOwner owner) : ProgramActivationOutcome
    {
        internal override T Match<T>(Func<Pointer, T> activated, Func<Pointer, T> duplicate, Func<Pointer?, T> conflict, Func<T> notFound, Func<T> retired, Func<NameOwner, T> nameOwned, Func<T> forbidden) => nameOwned(owner);
    }

    /// <summary>The policy refused the caller, or the registry has no policy.</summary>
    internal sealed class Forbidden : ProgramActivationOutcome
    {
        internal override T Match<T>(Func<Pointer, T> activated, Func<Pointer, T> duplicate, Func<Pointer?, T> conflict, Func<T> notFound, Func<T> retired, Func<NameOwner, T> nameOwned, Func<T> forbidden) => forbidden();
    }
}

/// <summary>The outcome of <see cref="ProgramRegistry.RetireAsync"/>. A closed type: decide with <see cref="Match{T}"/> (U-19).</summary>
[Bifrost.Conventions.ClosedOutcome]
internal abstract class ProgramRetireOutcome
{
    private ProgramRetireOutcome()
    {
    }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(Func<long, T> retired, Func<long, T> duplicate, Func<T> notFound, Func<T> active, Func<T> forbidden);

    /// <summary>The program stops new starts from now. The value is the catalog epoch of the tenant after the call.</summary>
    internal sealed class Retired(long epoch) : ProgramRetireOutcome
    {
        internal override T Match<T>(Func<long, T> retired, Func<long, T> duplicate, Func<T> notFound, Func<T> active, Func<T> forbidden) => retired(epoch);
    }

    /// <summary>The program was retired before.</summary>
    internal sealed class Duplicate(long epoch) : ProgramRetireOutcome
    {
        internal override T Match<T>(Func<long, T> retired, Func<long, T> duplicate, Func<T> notFound, Func<T> active, Func<T> forbidden) => duplicate(epoch);
    }

    /// <summary>The tenant has no program with the digest.</summary>
    internal sealed class NotFound : ProgramRetireOutcome
    {
        internal override T Match<T>(Func<long, T> retired, Func<long, T> duplicate, Func<T> notFound, Func<T> active, Func<T> forbidden) => notFound();
    }

    /// <summary>A pointer names the program, so it cannot be retired.</summary>
    internal sealed class Active : ProgramRetireOutcome
    {
        internal override T Match<T>(Func<long, T> retired, Func<long, T> duplicate, Func<T> notFound, Func<T> active, Func<T> forbidden) => active();
    }

    /// <summary>The policy refused the caller, or the registry has no policy.</summary>
    internal sealed class Forbidden : ProgramRetireOutcome
    {
        internal override T Match<T>(Func<long, T> retired, Func<long, T> duplicate, Func<T> notFound, Func<T> active, Func<T> forbidden) => forbidden();
    }
}

/// <summary>The outcome of <see cref="ProgramRegistry.PublishAdapterAsync"/>. A closed type: decide with <see cref="Match{T}"/> (U-19).</summary>
[Bifrost.Conventions.ClosedOutcome]
internal abstract class SchemaAdapterPublishOutcome
{
    private SchemaAdapterPublishOutcome()
    {
    }

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(Func<ProgramDigest, T> published, Func<ProgramDigest, T> duplicate, Func<string, T> invalid, Func<T> conflict, Func<T> forbidden);

    /// <summary>The adapter was stored by this call. The value is its digest.</summary>
    internal sealed class Published(ProgramDigest digest) : SchemaAdapterPublishOutcome
    {
        internal override T Match<T>(Func<ProgramDigest, T> published, Func<ProgramDigest, T> duplicate, Func<string, T> invalid, Func<T> conflict, Func<T> forbidden) => published(digest);
    }

    /// <summary>The same adapter was stored before.</summary>
    internal sealed class Duplicate(ProgramDigest digest) : SchemaAdapterPublishOutcome
    {
        internal override T Match<T>(Func<ProgramDigest, T> published, Func<ProgramDigest, T> duplicate, Func<string, T> invalid, Func<T> conflict, Func<T> forbidden) => duplicate(digest);
    }

    /// <summary>The document is not a valid adapter, or its expression does not give the target schema. Nothing was stored.</summary>
    internal sealed class Invalid(string reason) : SchemaAdapterPublishOutcome
    {
        internal override T Match<T>(Func<ProgramDigest, T> published, Func<ProgramDigest, T> duplicate, Func<string, T> invalid, Func<T> conflict, Func<T> forbidden) => invalid(reason);
    }

    /// <summary>Another adapter is stored for the same source and target schemas.</summary>
    internal sealed class Conflict : SchemaAdapterPublishOutcome
    {
        internal override T Match<T>(Func<ProgramDigest, T> published, Func<ProgramDigest, T> duplicate, Func<string, T> invalid, Func<T> conflict, Func<T> forbidden) => conflict();
    }

    /// <summary>The policy refused the caller, or the registry has no policy.</summary>
    internal sealed class Forbidden : SchemaAdapterPublishOutcome
    {
        internal override T Match<T>(Func<ProgramDigest, T> published, Func<ProgramDigest, T> duplicate, Func<string, T> invalid, Func<T> conflict, Func<T> forbidden) => forbidden();
    }
}

/// <summary>One program in a read of the catalog.</summary>
/// <param name="Digest">The digest.</param>
/// <param name="Active">True when the pointer of the service names the program.</param>
/// <param name="ActivationId">The identity of the activation when the program is active, or null.</param>
/// <param name="Format">The format of the program.</param>
/// <param name="SemanticsVersion">The evaluator semantics version that the program was published for.</param>
/// <param name="Retired">True when the program refuses new starts.</param>
/// <param name="Unproved">True when the program has an action reference without a build-time proof.</param>
/// <param name="Bytes">The exact bytes, or null when the caller said that it holds them.</param>
internal sealed record ProgramCatalogEntry(
    ProgramDigest Digest, bool Active, string? ActivationId, short Format, int SemanticsVersion, bool Retired, bool Unproved, byte[]? Bytes);

/// <summary>A read of the catalog of one tenant: its epoch and the programs that the read named.</summary>
/// <param name="Epoch">The catalog epoch of the tenant. Zero when the tenant never wrote its catalog.</param>
/// <param name="Programs">The active program of the service first, then each named program.</param>
internal sealed record ProgramCatalogView(long Epoch, ImmutableArray<ProgramCatalogEntry> Programs)
{
    /// <summary>Gets the active program of the service, or null.</summary>
    internal ProgramCatalogEntry? Active => this.Programs.FirstOrDefault(static entry => entry.Active);
}

/// <summary>A stored schema adapter.</summary>
/// <param name="Digest">The digest of the adapter document.</param>
/// <param name="Document">The exact bytes of the <c>ServiceSchemaAdapterV4</c> document.</param>
internal sealed record StoredSchemaAdapter(ProgramDigest Digest, ReadOnlyMemory<byte> Document);

/// <summary>
/// The program registry (DR-9): the typed commands over the registry functions of the <c>workflow</c> store. Each
/// command is one exchange. The functions lock the catalog epoch row of the tenant first, so writers of one tenant run in
/// turn, and each write raises the epoch in its own transaction.
/// </summary>
/// <remarks>
/// <para>
/// The registry checks a program and an adapter on the host before it sends them: the bytes must compile as a format 4
/// program whose digest is the hash of the bytes. A program is never deleted. Each write asks the publication policy
/// first, and a registry without a policy refuses every write.
/// </para>
/// <para>
/// The registry is the one owner of the registry tables. It sends two plain reads by primary key: of a stored adapter,
/// because no registry function returns adapters, and of the owner of a workflow name, which a server start of a
/// published program needs before it can name the service whose pointer it follows.
/// </para>
/// </remarks>
internal sealed class ProgramRegistry
{
    private const string PublishSql =
        "SELECT o_code, o_epoch, o_stored_bytes, o_proof_status, o_unproved_actions FROM bifrost_server.publish_program_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)";

    private const string ActivateSql =
        "SELECT o_code, o_epoch, o_active_digest, o_activation_id, o_conflict_name, o_owner_schema, o_owner_key FROM bifrost_server.activate_program_v1($1, $2, $3, $4, $5, $6, $7, $8, $9)";

    private const string ClaimNamesSql =
        "SELECT o_workflow_name, o_owned, o_owner_schema, o_owner_key FROM bifrost_server.claim_workflow_names_v1($1, $2, $3, $4)";

    private const string RetireSql = "SELECT o_code, o_epoch FROM bifrost_server.retire_program_v1($1, $2)";

    private const string PublishAdapterSql = "SELECT o_code, o_epoch FROM bifrost_server.publish_adapter_v1($1, $2, $3, $4, $5, $6)";

    private const string ReadCatalogSql =
        "SELECT o_epoch, o_active, o_graph_digest, o_activation_id, o_format, o_semantics_version, o_retired, o_proof_status, o_program " +
        "FROM bifrost_server.read_program_catalog_v1($1, $2, $3, $4, $5)";

    private const string ReadAdapterSql =
        "SELECT a.adapter_digest, a.adapter FROM bifrost_server.portable_schema_adapter AS a " +
        "WHERE a.tenant = $1 AND a.source_digest = $2 AND a.target_digest = $3";

    private const string ReadOwnerSql =
        "SELECT o.service_schema, o.service_key FROM bifrost_server.portable_workflow_owner AS o " +
        "WHERE o.tenant = $1 AND o.workflow_name = $2";

    private readonly NpgsqlDataSource dataSource;
    private readonly AuthorizeProgramOperation? policy;
    private readonly ProgramPublicationLimits limits;
    private readonly IProgramArtifactCache? artifactCache;

    /// <summary>Initializes a new instance of the <see cref="ProgramRegistry"/> class.</summary>
    /// <param name="dataSource">The database of the <c>workflow</c> store.</param>
    /// <param name="policy">The publication policy, or null. Without one, every write is <c>Forbidden</c>.</param>
    /// <param name="limits">The limits of each tenant, or null for <see cref="ProgramPublicationLimits.Default"/>.</param>
    /// <param name="artifactCache">Optional shared cache seam for Class C artifacts and Class D.1 pointers.</param>
    internal ProgramRegistry(
        NpgsqlDataSource dataSource,
        AuthorizeProgramOperation? policy,
        ProgramPublicationLimits? limits = null,
        IProgramArtifactCache? artifactCache = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        this.dataSource = dataSource;
        this.policy = policy;
        this.limits = limits ?? ProgramPublicationLimits.Default;
        this.limits.Validate();
        this.artifactCache = artifactCache;
    }

    /// <summary>Gets the optional shared cache seam for Class C artifacts and Class D.1 activation pointers.</summary>
    internal IProgramArtifactCache? ArtifactCache => this.artifactCache;

    /// <summary>
    /// Gives the ontology action references of a program, as <c>domain/object/action</c>, that have no build-time proof.
    /// A published document carries no proof, so each reference is unproved unless the caller names it as proved.
    /// </summary>
    /// <param name="program">The compiled program.</param>
    /// <param name="proved">The references that a build-time proof covers, or null.</param>
    /// <returns>The unproved references in ordinal order, each once.</returns>
    internal static ImmutableArray<string> UnprovedActions(CompiledService program, IReadOnlySet<string>? proved)
    {
        ArgumentNullException.ThrowIfNull(program);
        var found = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var workflow in program.Graph.Workflows)
        {
            foreach (var node in workflow.Nodes)
            {
                Add(found, node.Action, proved);
                Add(found, node.Compensation?.InverseAction, proved);
            }
        }

        return [.. found];
    }

    /// <summary>
    /// Publishes the exact bytes of a format 4 program for the tenant of the caller. The host compiles the bytes first;
    /// the store checks the digest again, and the rate and stored-byte limits of the tenant under its lock.
    /// </summary>
    /// <param name="principal">The caller.</param>
    /// <param name="document">The exact UTF-8 bytes of the program.</param>
    /// <param name="proved">The action references that a build-time proof covers, or null.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed outcome. A refused call stores nothing.</returns>
    internal async ValueTask<ProgramPublishOutcome> PublishAsync(
        RemoteJobPrincipal principal, byte[] document, IReadOnlySet<string>? proved, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(document);
        if (!await this.AllowsAsync(principal, ProgramRegistryOperation.Publish, cancellationToken))
        {
            return new ProgramPublishOutcome.Forbidden();
        }

        if (CompileProgram(document) is not { } program)
        {
            return new ProgramPublishOutcome.Invalid("The bytes are not a valid format 4 program whose digest is the SHA-256 of the bytes.");
        }

        var unproved = UnprovedActions(program, proved);
        await using var command = this.dataSource.CreateCommand(PublishSql);
        PgParamBuilder.For(command.Parameters)
            .Text(principal.TenantId)
            .Text(program.Digest)
            .Bytea(document)
            .SmallInt((short)program.Graph.FormatVersion)
            .Int(Bifrost.Execution.Portable.PortableProgramCache.SemanticsVersion)
            .Text(principal.ActorId)
            .TextArray([.. unproved])
            .BigInt(this.limits.MaxStoredBytes)
            .Int(this.limits.MaxPublications)
            .Interval(this.limits.RateWindow);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("publish_program_v1 returned no row.");
        }

        object?[] row = ReadRow(reader);
        short code = (short)row[0]!;
        long stored = row[2] as long? ?? 0;
        await reader.CloseAsync();
        if (code is 1 or 2 && this.artifactCache is { } cache)
        {
            await cache.SetProgramBytesAsync(principal.TenantId, program.Digest, document, cancellationToken);
        }

        return code switch
        {
            1 => new ProgramPublishOutcome.Published(Stored(row, program.Digest, stored)),
            2 => new ProgramPublishOutcome.Duplicate(Stored(row, program.Digest, stored)),
            3 => new ProgramPublishOutcome.Invalid("The store refused the bytes: they do not hash to the digest."),
            4 => new ProgramPublishOutcome.OverByteLimit(stored),
            5 => new ProgramPublishOutcome.OverRateLimit(stored),
            _ => throw new InvalidOperationException($"publish_program_v1 returned the unknown code {code}."),
        };
    }

    /// <summary>
    /// Moves the pointer of a service to a published program by compare-and-set, and takes the workflow names of the
    /// program for the service. Two calls with one expected digest give one <c>Activated</c> and one <c>Conflict</c>.
    /// </summary>
    /// <param name="principal">The caller.</param>
    /// <param name="activation">The command.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed outcome.</returns>
    internal async ValueTask<ProgramActivationOutcome> ActivateAsync(
        RemoteJobPrincipal principal, ProgramActivation activation, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(activation);
        ArgumentException.ThrowIfNullOrWhiteSpace(activation.ActivationId);
        if (!await this.AllowsAsync(principal, ProgramRegistryOperation.Activate, cancellationToken))
        {
            return new ProgramActivationOutcome.Forbidden();
        }

        using var names = PooledUnnestColumn<string>.Rent(activation.WorkflowNames.Length);
        activation.WorkflowNames.AsSpan().CopyTo(names.Span);
        await using var command = this.dataSource.CreateCommand(ActivateSql);
        PgParamBuilder.For(command.Parameters)
            .Text(principal.TenantId)
            .Text(activation.Service.Schema)
            .Text(activation.Service.Key)
            .Text(activation.Digest.Value)
            .Text(activation.ActivationId)
            .Text(activation.ExpectedDigest?.Value)
            .Text(principal.ActorId)
            .Array(NpgsqlDbType.Text, names)
            .Text(activation.ExpectedActivationId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("activate_program_v1 returned no row.");
        }

        object?[] row = ReadRow(reader);
        short code = (short)row[0]!;
        long epoch = row[1] as long? ?? 0;
        ProgramActivationOutcome.Pointer? pointer = row[2] is string active && row[3] is string activationId
            ? new(ProgramDigest.From(active), activationId, epoch)
            : null;
        await reader.CloseAsync();
        if (code is 1 or 2 && this.artifactCache is { } cache)
        {
            await cache.InvalidateActivationPointersAsync(
                principal.TenantId,
                activation.Service,
                activation.WorkflowNames.AsMemory(),
                epoch,
                CancellationToken.None);
        }

        return code switch
        {
            1 => new ProgramActivationOutcome.Activated(pointer ?? throw Missing("activate_program_v1")),
            2 => new ProgramActivationOutcome.Duplicate(pointer ?? throw Missing("activate_program_v1")),
            3 => new ProgramActivationOutcome.Conflict(pointer),
            4 => new ProgramActivationOutcome.NotFound(),
            5 => new ProgramActivationOutcome.Retired(),
            6 => new ProgramActivationOutcome.NameOwned(new((string)row[4]!, new ProgramService((string)row[5]!, (string)row[6]!))),
            _ => throw new InvalidOperationException($"activate_program_v1 returned the unknown code {code}."),
        };
    }

    /// <summary>
    /// Takes workflow names for a compiled service at registration. When another service owns one name, it takes none
    /// and returns the owner of that name.
    /// </summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="service">The service.</param>
    /// <param name="workflowNames">The names.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The first name that another service owns, or null when the service owns every name now.</returns>
    internal async ValueTask<ProgramActivationOutcome.NameOwner?> ClaimNamesAsync(
        string tenant, ProgramService service, IReadOnlyList<string> workflowNames, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentNullException.ThrowIfNull(workflowNames);
        using var names = PooledUnnestColumn<string>.CopyFrom(workflowNames);
        await using var command = this.dataSource.CreateCommand(ClaimNamesSql);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(service.Schema)
            .Text(service.Key)
            .Array(NpgsqlDbType.Text, names);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        ProgramActivationOutcome.NameOwner? owned = null;
        while (await reader.ReadAsync(cancellationToken))
        {
            object?[] row = ReadRow(reader);
            if (owned is null && row[1] is false && row[2] is string ownerSchema)
            {
                owned = new((string)row[0]!, new ProgramService(ownerSchema, (string)row[3]!));
            }
        }

        return owned;
    }

    /// <summary>Retires a program: it refuses new starts from now, and runs pinned to it go on. A program is never deleted.</summary>
    /// <param name="principal">The caller.</param>
    /// <param name="digest">The program.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed outcome.</returns>
    internal async ValueTask<ProgramRetireOutcome> RetireAsync(RemoteJobPrincipal principal, ProgramDigest digest, CancellationToken cancellationToken)
    {
        if (!await this.AllowsAsync(principal, ProgramRegistryOperation.Retire, cancellationToken))
        {
            return new ProgramRetireOutcome.Forbidden();
        }

        await using var command = this.dataSource.CreateCommand(RetireSql);
        PgParamBuilder.For(command.Parameters)
            .Text(principal.TenantId)
            .Text(digest.Value);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("retire_program_v1 returned no row.");
        }

        object?[] row = ReadRow(reader);
        short code = (short)row[0]!;
        long epoch = row[1] as long? ?? 0;
        await reader.CloseAsync();
        if (code is 1 or 2 && this.artifactCache is { } cache)
        {
            await cache.InvalidateProgramRetirementAsync(principal.TenantId, digest.Value, epoch, CancellationToken.None);
        }

        return code switch
        {
            1 => new ProgramRetireOutcome.Retired(epoch),
            2 => new ProgramRetireOutcome.Duplicate(epoch),
            4 => new ProgramRetireOutcome.NotFound(),
            7 => new ProgramRetireOutcome.Active(),
            _ => throw new InvalidOperationException($"retire_program_v1 returned the unknown code {code}."),
        };
    }

    /// <summary>
    /// Publishes a schema adapter document (<c>ServiceSchemaAdapterV4</c>). The host checks the closed contract of the
    /// document and, with the shapes of the pinned schemas, the type of its expression. The adapter is keyed by the
    /// digests of its source and target schemas, and its own digest is the SHA-256 of its exact bytes.
    /// </summary>
    /// <param name="principal">The caller.</param>
    /// <param name="document">The exact UTF-8 bytes of the adapter document.</param>
    /// <param name="shapes">Gives the shape of a pinned schema by its digest, or null when the host has no store of schemas.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed outcome.</returns>
    internal async ValueTask<SchemaAdapterPublishOutcome> PublishAdapterAsync(
        RemoteJobPrincipal principal, byte[] document, Func<string, string?>? shapes, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(document);
        if (!await this.AllowsAsync(principal, ProgramRegistryOperation.PublishAdapter, cancellationToken))
        {
            return new SchemaAdapterPublishOutcome.Forbidden();
        }

        if (SchemaAdapterDocument.TryRead(document, shapes, out var adapter, out string? fault) is false || adapter is null)
        {
            return new SchemaAdapterPublishOutcome.Invalid(fault ?? "Invalid schema adapter document.");
        }

        await using var command = this.dataSource.CreateCommand(PublishAdapterSql);
        PgParamBuilder.For(command.Parameters)
            .Text(principal.TenantId)
            .Text(adapter.SourceDigest)
            .Text(adapter.TargetDigest)
            .Bytea(document)
            .Text(adapter.Digest.Value)
            .Text(principal.ActorId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("publish_adapter_v1 returned no row.");
        }

        short code = (short)ReadRow(reader)[0]!;
        await reader.CloseAsync();
        if (code is 1 or 2 && this.artifactCache is { } cache)
        {
            await cache.SetAdapterBytesAsync(
                principal.TenantId,
                adapter.SourceDigest,
                adapter.TargetDigest,
                document,
                cancellationToken);
        }

        return code switch
        {
            1 => new SchemaAdapterPublishOutcome.Published(adapter.Digest),
            2 => new SchemaAdapterPublishOutcome.Duplicate(adapter.Digest),
            3 => new SchemaAdapterPublishOutcome.Invalid("The store refused the bytes: they do not hash to the digest."),
            8 => new SchemaAdapterPublishOutcome.Conflict(),
            _ => throw new InvalidOperationException($"publish_adapter_v1 returned the unknown code {code}."),
        };
    }

    /// <summary>
    /// Reads the catalog of a tenant in one exchange: its epoch, the active program of a service, and the named programs.
    /// The bytes come only for the digests that the caller does not hold.
    /// </summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="service">The service whose pointer the read follows.</param>
    /// <param name="digests">The programs to read by digest, or null.</param>
    /// <param name="held">The programs whose bytes the caller holds, or null.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The view.</returns>
    internal async ValueTask<ProgramCatalogView> ReadCatalogAsync(
        string tenant, ProgramService service, IReadOnlyCollection<string>? digests, IReadOnlyCollection<string>? held, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        await using var command = this.dataSource.CreateCommand(ReadCatalogSql);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(service.Schema)
            .Text(service.Key)
            .TextArray(digests is null ? null : [.. digests])
            .TextArray(held is null ? null : [.. held]);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        long epoch = 0;
        var programs = ImmutableArray.CreateBuilder<ProgramCatalogEntry>();
        while (await reader.ReadAsync(cancellationToken))
        {
            object?[] row = ReadRow(reader);
            epoch = (long)row[0]!;
            programs.Add(new ProgramCatalogEntry(
                ProgramDigest.From((string)row[2]!),
                (bool)row[1]!,
                row[3] as string,
                (short)row[4]!,
                (int)row[5]!,
                (bool)row[6]!,
                (short)row[7]! != 0,
                row[8] as byte[]));
        }

        var list = programs.ToImmutable();
        if (this.artifactCache is { } cache)
        {
            await CacheLoadedProgramsAsync(cache, tenant, list, cancellationToken);
        }

        return new ProgramCatalogView(epoch, list);
    }

    private static async ValueTask CacheLoadedProgramsAsync(
        IProgramArtifactCache cache,
        string tenant,
        ImmutableArray<ProgramCatalogEntry> entries,
        CancellationToken cancellationToken)
    {
        for (int i = 0; i < entries.Length; i++)
        {
            if (entries[i].Bytes is { } bytes)
            {
                await cache.SetProgramBytesAsync(tenant, entries[i].Digest.Value, bytes, cancellationToken);
            }
        }
    }

    /// <summary>Reads the adapter of a tenant from one schema to another, by the digests of the two schemas.</summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="sourceSchemaDigest">The digest of the source schema.</param>
    /// <param name="targetSchemaDigest">The digest of the target schema.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The adapter, or null when the tenant has none for the pair.</returns>
    internal async ValueTask<StoredSchemaAdapter?> ReadAdapterAsync(
        string tenant, string sourceSchemaDigest, string targetSchemaDigest, CancellationToken cancellationToken)
    {
        if (this.artifactCache is { } cache
            && await cache.TryGetAdapterBytesAsync(tenant, sourceSchemaDigest, targetSchemaDigest, cancellationToken) is { } cachedBytes)
        {
            return new StoredSchemaAdapter(ProgramDigest.Of(cachedBytes.Span), cachedBytes);
        }

        await using var command = this.dataSource.CreateCommand(ReadAdapterSql);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(sourceSchemaDigest)
            .Text(targetSchemaDigest);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        object?[] row = ReadRow(reader);
        byte[] document = (byte[])row[1]!;
        if (this.artifactCache is { } writeCache)
        {
            await writeCache.SetAdapterBytesAsync(tenant, sourceSchemaDigest, targetSchemaDigest, document, cancellationToken);
        }

        return new StoredSchemaAdapter(ProgramDigest.From((string)row[0]!), document);
    }

    /// <summary>Reads the service that owns a workflow name of a tenant, by the primary key of the owner table.</summary>
    /// <param name="tenant">The tenant.</param>
    /// <param name="workflowName">The workflow name.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The service, or null when no published service owns the name.</returns>
    internal async ValueTask<ProgramService?> ReadOwnerAsync(string tenant, string workflowName, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(workflowName);
        await using var command = this.dataSource.CreateCommand(ReadOwnerSql);
        PgParamBuilder.For(command.Parameters)
            .Text(tenant)
            .Text(workflowName);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        object?[] row = ReadRow(reader);
        return new ProgramService((string)row[0]!, (string)row[1]!);
    }

    /// <summary>Compiles the bytes of a program. Null when they are not a format 4 program whose digest is the hash of the bytes.</summary>
    /// <param name="document">The exact UTF-8 bytes.</param>
    /// <returns>The compiled program, or null.</returns>
    internal static CompiledService? CompileProgram(ReadOnlySpan<byte> document)
    {
        string text;
        try
        {
            text = new UTF8Encoding(false, true).GetString(document);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }

        var compiled = ServiceCompiler.CompileJson(text);
        return compiled.Service is { } program
            && program.Graph.FormatVersion == CanonicalGraphJson.PortableFormatVersion
            && string.Equals(program.Digest, PortablePlatform.Sha256Hex(document), StringComparison.Ordinal)
                ? program
                : null;
    }

    private static void Add(SortedSet<string> found, WorkflowActionReference? action, IReadOnlySet<string>? proved)
    {
        if (action is null)
        {
            return;
        }

        string name = action.DomainName + "/" + action.ObjectTypeName + "/" + action.ActionName;
        if (proved?.Contains(name) is not true)
        {
            found.Add(name);
        }
    }

    private static ProgramPublishOutcome.Stored Stored(object?[] row, string digest, long stored) => new(
        ProgramDigest.From(digest),
        row[1] as long? ?? 0,
        stored,
        row[4] is string[] unproved ? [.. unproved] : []);

    /// <summary>Reads each column of the current row, with null for a database null.</summary>
    private static object?[] ReadRow(NpgsqlDataReader reader)
    {
        var pg = PgRowReader.Over(reader);
        var row = new object?[reader.FieldCount];
        for (int column = 0; column < row.Length; column++)
        {
            row[column] = pg.IsNull(column) ? null : pg.Value<object>(column);
        }

        return row;
    }

    private static InvalidOperationException Missing(string function) => new($"{function} returned no pointer for an applied activation.");

    /// <summary>
    /// Asks the publication policy whether the caller can do an operation for its tenant. A registry without a policy
    /// answers false. A route asks first when it must read the catalog before the write, so that a refused caller
    /// learns nothing from the read.
    /// </summary>
    /// <param name="principal">The caller.</param>
    /// <param name="operation">The operation.</param>
    /// <param name="cancellationToken">A token that cancels the decision.</param>
    /// <returns>True when the caller can do the operation.</returns>
    internal async ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, ProgramRegistryOperation operation, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        return this.policy is { } authorize
            && !string.IsNullOrWhiteSpace(principal.TenantId)
            && !string.IsNullOrWhiteSpace(principal.ActorId)
            && await authorize(principal, operation, cancellationToken);
    }
}
