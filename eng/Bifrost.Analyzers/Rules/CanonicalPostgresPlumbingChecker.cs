// =============================================================================
// <copyright file="CanonicalPostgresPlumbingChecker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The checks of BFI020 for one compilation. Each callback first rejects the common case with a name or a kind
/// comparison, so a file without Npgsql plumbing costs no allocation; the owner sets and the message text are read
/// only after a restricted symbol matched.
/// </summary>
internal sealed class CanonicalPostgresPlumbingChecker
{
    private const string CommandTextProperty = "CommandText";
    private const string NotificationEvent = "Notification";
    private const string DbTypeName = "NpgsqlDbType";

    private const string RetryEntry =
        "PostgresTransientRetry.Start with 'catch (Exception ex) when (retry.ShouldRetry(ex, transaction))' and retry.DelayNextAsync, or PostgresTransientRetry.RunTransactionalAsync";

    private const string CommitEntry =
        "FencedCommit.CommitAsync or FencedCommit.TryCommitAsync on the ScopedPgTransaction of WorkflowConnectionScope.BeginRepeatableAttemptAsync";

    private const string DataSourceEntry = "BifrostNpgsqlDataSourceDefaults.CreatePooled or BifrostNpgsqlDataSourceDefaults.CreateDedicated";

    private const string CommandBuilderEntry =
        "PgIdentifier.Quote, PgIdentifier.Qualify or PgIdentifier.RequireSimpleAscii for an identifier, and a written command text with PgParamBuilder parameters";

    private const string ArrayEntry = "PgParamBuilder.Array<T>(elementDbType, PooledUnnestColumn<T>) or PgParamBuilder.TextArray";

    private const string NullCheckEntry = "PgRowReader.Over(reader) with IsNull(ordinal) or a typed accessor such as StringOrNull or Int64OrNull";

    private const string AddWithValueEntry =
        "PgParamBuilder.For(command.Parameters) with a typed method such as Text, BigInt, Uuid, Jsonb, TimestampTz or Array";

    private const string CommandTextEntry =
        "a constant command text with PgParamBuilder parameters, or a QuotedPgIdentifier or QualifiedPgObject from PgIdentifier.Quote, PgIdentifier.Qualify or PgIdentifier.RequireSimpleAscii";

    private const string ConnectionEntry =
        "WorkflowConnectionScope.OpenAsync, OpenDedicatedAsync or OpenFromConnectionStringAsync, or WorkflowConnectionScope.Borrow for a connection that the caller already holds";

    private const string NotificationEntry = "PostgresNotificationSession.ConnectAsync and PostgresNotificationSession.WaitNextAsync";

    private readonly CanonicalPostgresPlumbingSymbols symbols;
    private readonly CanonicalPostgresPlumbingCommandText commandText;
    private readonly RuleReporter reporter;
    private readonly CanonicalPostgresPlumbingRetryLoop retryLoop;
    private readonly Clause retry;
    private readonly Clause commit;
    private readonly Clause dataSource;
    private readonly Clause commandBuilder;
    private readonly Clause array;
    private readonly Clause nullCheck;
    private readonly Clause addWithValue;
    private readonly Clause text;
    private readonly Clause connection;
    private readonly Clause notification;

    /// <summary>Initializes a new instance of the <see cref="CanonicalPostgresPlumbingChecker"/> class.</summary>
    /// <param name="scope">The rule scope, whose lists name the owners.</param>
    /// <param name="symbols">The resolved declarations.</param>
    /// <param name="reporter">The reporter.</param>
    public CanonicalPostgresPlumbingChecker(RuleScope scope, CanonicalPostgresPlumbingSymbols symbols, RuleReporter reporter)
    {
        this.symbols = symbols;
        this.reporter = reporter;
        this.retryLoop = new CanonicalPostgresPlumbingRetryLoop(
            symbols,
            Set(scope.List(CanonicalPostgresPlumbingRule.RetryGates)),
            Set(scope.List(CanonicalPostgresPlumbingRule.RetryOwners)));
        this.commandText = new CanonicalPostgresPlumbingCommandText(Set(scope.List(CanonicalPostgresPlumbingRule.IdentifierTypes)));
        var plumbing = BfiCatalog.CanonicalPostgresPlumbing;
        var none = ImmutableArray<string>.Empty;
        this.retry = new Clause(plumbing, scope.List(CanonicalPostgresPlumbingRule.RetryOwners), RetryEntry);
        this.commit = new Clause(plumbing, scope.List(CanonicalPostgresPlumbingRule.CommitOwners), CommitEntry);
        this.dataSource = new Clause(plumbing, scope.List(CanonicalPostgresPlumbingRule.DataSourceOwners), DataSourceEntry);
        this.commandBuilder = new Clause(plumbing, none, CommandBuilderEntry);
        this.array = new Clause(plumbing, scope.List(CanonicalPostgresPlumbingRule.ArrayOwners), ArrayEntry);
        this.nullCheck = new Clause(plumbing, scope.List(CanonicalPostgresPlumbingRule.NullCheckOwners), NullCheckEntry);
        this.addWithValue = new Clause(plumbing, none, AddWithValueEntry);
        this.text = new Clause(plumbing, none, CommandTextEntry);
        this.connection = new Clause(
            BfiCatalog.ReservationAndConnectionScope,
            scope.List(CanonicalPostgresPlumbingRule.ConnectionOwners),
            ConnectionEntry);
        this.notification = new Clause(
            BfiCatalog.RawPersistence,
            scope.List(CanonicalPostgresPlumbingRule.NotificationOwners),
            NotificationEntry,
            namesOwners: true);
    }

    /// <summary>Checks a call: a restricted method, and the text arguments of a call that hands out a command.</summary>
    /// <param name="context">The operation context.</param>
    public void CheckInvocation(OperationAnalysisContext context)
    {
        var invocation = (IInvocationOperation)context.Operation;
        var method = invocation.TargetMethod;
        if (this.symbols.IsCommand(method.ReturnType))
        {
            this.CheckTextArguments(context, invocation.Arguments);
        }

        this.CheckMethod(context, method);
    }

    /// <summary>Checks a method group, so a restricted method does not escape as a delegate.</summary>
    /// <param name="context">The operation context.</param>
    public void CheckMethodReference(OperationAnalysisContext context) =>
        this.CheckMethod(context, ((IMethodReferenceOperation)context.Operation).Method);

    /// <summary>Checks a connection, builder, command text or array parameter at construction.</summary>
    /// <param name="context">The operation context.</param>
    public void CheckCreation(OperationAnalysisContext context)
    {
        var creation = (IObjectCreationOperation)context.Operation;
        var kind = this.symbols.CreationOf(creation.Type);
        if (kind == CanonicalPostgresPlumbingSymbols.Creation.None)
        {
            return;
        }

        if (kind == CanonicalPostgresPlumbingSymbols.Creation.Command)
        {
            this.CheckTextArguments(context, creation.Arguments);
            return;
        }

        if (kind == CanonicalPostgresPlumbingSymbols.Creation.Parameter)
        {
            this.CheckArrayParameter(context, creation);
            return;
        }

        var clause = kind switch
        {
            CanonicalPostgresPlumbingSymbols.Creation.Connection => this.connection,
            CanonicalPostgresPlumbingSymbols.Creation.CommandBuilder => this.commandBuilder,
            _ => this.dataSource,
        };
        this.Report(context, clause, creation.Syntax.GetLocation(), "new " + (creation.Type?.Name ?? "command"));
    }

    /// <summary>Checks command text assignments and array bindings on a parameter obtained earlier.</summary>
    /// <param name="context">The operation context.</param>
    public void CheckAssignment(OperationAnalysisContext context)
    {
        var assignment = (IAssignmentOperation)context.Operation;
        if (assignment.Target is not IPropertyReferenceOperation target)
        {
            return;
        }

        var property = target.Property;
        if (property.Name == CommandTextProperty
            && CanonicalPostgresPlumbingSymbols.IsOrDerivesFrom(property.ContainingType, this.symbols.Commands))
        {
            this.CheckText(context, assignment.Value, appended: assignment is ICompoundAssignmentOperation);
            return;
        }

        if (!IsBindingProperty(property.Name)
            || assignment.Parent is IObjectOrCollectionInitializerOperation { Parent: IObjectCreationOperation }
            || this.symbols.CreationOf(property.ContainingType) != CanonicalPostgresPlumbingSymbols.Creation.Parameter
            || !this.IsArrayBinding(assignment.Value))
        {
            return;
        }

        this.Report(context, this.array, NameLocation(target.Syntax), property.ContainingType.Name + "." + property.Name);
    }

    /// <summary>Checks a read of <c>NpgsqlDbType.Array</c>.</summary>
    /// <param name="context">The operation context.</param>
    public void CheckFieldReference(OperationAnalysisContext context)
    {
        if (!this.symbols.IsArrayMember(((IFieldReferenceOperation)context.Operation).Field))
        {
            return;
        }

        this.Report(context, this.array, context.Operation.Syntax.GetLocation(), DbTypeName + ".Array");
    }

    /// <summary>Checks a use of the <c>NpgsqlConnection.Notification</c> event.</summary>
    /// <param name="context">The operation context.</param>
    public void CheckEventReference(OperationAnalysisContext context)
    {
        var used = ((IEventReferenceOperation)context.Operation).Event;
        if (used.Name != NotificationEvent || !CanonicalPostgresPlumbingSymbols.IsOrDerivesFrom(used.ContainingType, this.symbols.Connections))
        {
            return;
        }

        this.Report(context, this.notification, NameLocation(context.Operation.Syntax), used.ContainingType.Name + "." + used.Name);
    }

    /// <summary>
    /// Checks a cast to <c>NpgsqlDbType</c> of a constant number that carries the array flag, which would set the flag
    /// without naming it.
    /// </summary>
    /// <param name="context">The operation context.</param>
    public void CheckCast(OperationAnalysisContext context)
    {
        if (!this.IsNumericArrayFlag(context.Operation) || this.ContainsArrayFlag(context.Operation))
        {
            return;
        }

        this.Report(context, this.array, context.Operation.Syntax.GetLocation(), DbTypeName + ".Array as a number");
    }

    /// <summary>Checks a catch clause that retries a Postgres fault in a loop.</summary>
    /// <param name="context">The syntax context.</param>
    public void CheckCatch(SyntaxNodeAnalysisContext context)
    {
        var clause = (CatchClauseSyntax)context.Node;
        var fault = this.retryLoop.RetriedFault(clause, context.SemanticModel, context.CancellationToken);
        if (fault is null)
        {
            return;
        }

        this.retry.Report(
            this.reporter,
            context.ReportDiagnostic,
            context.ContainingSymbol,
            clause.CatchKeyword.GetLocation(),
            "retry loop over " + fault);
    }

    private static HashSet<string> Set(ImmutableArray<string> names) => new(names, StringComparer.Ordinal);

    /// <summary>One-dimensional byte and character arrays also represent scalar binary, JSON and text values.</summary>
    private static bool IsArrayPayload(ITypeSymbol? type) =>
        type is IArrayTypeSymbol array
        && !(array.IsSZArray && array.ElementType.SpecialType is SpecialType.System_Byte or SpecialType.System_Char);

    private static Location NameLocation(SyntaxNode syntax)
    {
        var target = syntax is InvocationExpressionSyntax invocation ? invocation.Expression : syntax;
        return target switch
        {
            MemberAccessExpressionSyntax member => member.Name.GetLocation(),
            MemberBindingExpressionSyntax binding => binding.Name.GetLocation(),
            _ => target.GetLocation(),
        };
    }

    private void CheckArrayParameter(OperationAnalysisContext context, IObjectCreationOperation creation)
    {
        if (creation.Type is not INamedTypeSymbol type || !this.BindsArray(type, creation) || this.ContainsArrayFlag(creation))
        {
            return;
        }

        this.Report(context, this.array, creation.Syntax.GetLocation(), "new " + type.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat));
    }

    private bool BindsArray(INamedTypeSymbol type, IObjectCreationOperation creation)
    {
        if (type.TypeArguments.Length == 1 && IsArrayPayload(type.TypeArguments[0]))
        {
            return true;
        }

        foreach (var argument in creation.Arguments)
        {
            if (this.IsArrayBinding(argument.Value))
            {
                return true;
            }
        }

        foreach (var item in creation.Initializer?.Initializers ?? ImmutableArray<IOperation>.Empty)
        {
            if (item is ISimpleAssignmentOperation { Target: IPropertyReferenceOperation target } assignment
                && IsBindingProperty(target.Property.Name) && this.IsArrayBinding(assignment.Value))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsBindingProperty(string name) => name is "Value" or "TypedValue" or DbTypeName;

    private bool IsArrayBinding(IOperation value)
    {
        var input = RoslynUnwrap.BuiltInConversions(value);
        return IsArrayPayload(input.Type)
            || (input is IInvocationOperation { TargetMethod: { IsStatic: true, Name: "ArrayType" } method } && this.array.Owns(method));
    }

    /// <summary>The flag itself has a more precise diagnostic than an enclosing cast or parameter creation.</summary>
    private bool ContainsArrayFlag(IOperation root)
    {
        foreach (var part in root.Descendants())
        {
            if ((part is IFieldReferenceOperation field && this.symbols.IsArrayMember(field.Field)) || this.IsNumericArrayFlag(part))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsNumericArrayFlag(IOperation operation) =>
        operation is IConversionOperation { IsImplicit: false, ConstantValue: { HasValue: true, Value: int bits }, Type: { } type }
        && bits < 0 && CanonicalPostgresPlumbingSymbols.Contains(this.symbols.DbTypes, type.OriginalDefinition);

    private void CheckMethod(OperationAnalysisContext context, IMethodSymbol method)
    {
        var clause = this.ClauseOf(method);
        if (clause is null)
        {
            return;
        }

        this.Report(context, clause, NameLocation(context.Operation.Syntax), method.ContainingType.Name + "." + method.Name);
    }

    private Clause? ClauseOf(IMethodSymbol method)
    {
        switch (method.Name)
        {
            case "AddWithValue":
                return this.If(method, this.symbols.ParameterCollections, this.addWithValue);
            case "Commit":
            case "CommitAsync":
                return this.If(method, this.symbols.Transactions, this.commit);
            case "IsDBNull":
            case "IsDBNullAsync":
                return this.If(method, this.symbols.Readers, this.nullCheck);
            case "Create":
                return method.IsStatic ? this.If(method, this.symbols.DataSourceFactories, this.dataSource) : null;
            case "Build":
            case "BuildMultiHost":
                return this.If(method, this.symbols.DataSourceBuilders, this.dataSource);
            case "OpenConnection":
            case "OpenConnectionAsync":
            case "CreateConnection":
                return this.If(method, this.symbols.ConnectionFactories, this.connection);
            case "Wait":
            case "WaitAsync":
                return this.If(method, this.symbols.Connections, this.notification);
            default:
                return null;
        }
    }

    private Clause? If(IMethodSymbol method, ImmutableArray<INamedTypeSymbol> declaring, Clause clause) =>
        CanonicalPostgresPlumbingSymbols.IsOrDerivesFrom(method.ContainingType, declaring) ? clause : null;

    private void CheckTextArguments(OperationAnalysisContext context, ImmutableArray<IArgumentOperation> arguments)
    {
        foreach (var argument in arguments)
        {
            if (argument.Parameter?.Type.SpecialType == SpecialType.System_String)
            {
                this.CheckText(context, argument.Value, appended: false);
            }
        }
    }

    private void CheckText(OperationAnalysisContext context, IOperation value, bool appended)
    {
        var parts = this.commandText.InvalidParts(value, appended, context.Compilation, context.CancellationToken);
        if (parts is null)
        {
            return;
        }

        foreach (var part in parts)
        {
            this.Report(context, this.text, part.Syntax.GetLocation(), part.Text);
        }
    }

    private void Report(OperationAnalysisContext context, Clause clause, Location location, string symbol) =>
        clause.Report(this.reporter, context.ReportDiagnostic, context.ContainingSymbol, location, symbol);

    /// <summary>One ban: its catalog entry, the types that may still use the symbol, and the entry point to name.</summary>
    private sealed class Clause
    {
        private readonly BfiRule rule;
        private readonly HashSet<string> owners;
        private readonly string entryPoint;
        private readonly string? ownerText;

        public Clause(BfiRule rule, ImmutableArray<string> owners, string entryPoint, bool namesOwners = false)
        {
            this.rule = rule;
            this.owners = Set(owners);
            this.entryPoint = entryPoint;
            this.ownerText = !namesOwners ? null : owners.IsEmpty ? "no type" : string.Join(" or ", owners);
        }

        public bool Owns(ISymbol? symbol) => TypeNames.EnclosingIn(symbol, this.owners) is not null;

        public void Report(RuleReporter reporter, Action<Diagnostic> report, ISymbol? containing, Location location, string symbol)
        {
            if (this.Owns(containing))
            {
                return;
            }

            reporter.Report(report, this.rule, location, symbol, this.ownerText ?? Place(containing), this.entryPoint);
        }

        private static string Place(ISymbol? containing)
        {
            var type = containing as INamedTypeSymbol ?? containing?.ContainingType;
            if (containing is null || type is null)
            {
                return containing?.Name ?? "this project";
            }

            return ReferenceEquals(type, containing) ? TypeNames.FullName(type) : TypeNames.FullName(type) + "." + containing.Name;
        }
    }
}
