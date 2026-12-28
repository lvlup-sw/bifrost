// =============================================================================
// <copyright file="CancellationAndDeadlineScopeRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI023 (U-21): keeps timeouts, linked cancellation, mutexes, wake signals and tracked tasks in their canonical
/// owners. The rule has three clauses of its own and two that tighten an older rule; the older rule's id is reported
/// for those, so each diagnostic names the invariant that it protects.
/// </summary>
/// <remarks>
/// <para>
/// <b>(a) Raw sources.</b> A call or a method group of <c>CancellationTokenSource.CreateLinkedTokenSource</c> or
/// <c>CancelAfter</c>, and a construction of <c>CancellationTokenSource</c> with any argument (the constructors that
/// take a delay), is reported outside the <c>owners</c> of the scope file. A constructor initializer
/// <c>: base(delay)</c> of a derived source counts. The parameterless constructor stays legal: a source that only
/// <c>Cancel()</c> ends has no timer and no link. <c>DeadlineScope.Cutoff.Arm</c> is the same timer behind an owner,
/// and its token cannot tell the expiry from the cancellation of the caller. So a call or a method group of it is
/// reported outside <see cref="CutoffArmersList"/>, the types whose lifetime the cutoff ends. A cutoff that only links
/// and cancels stays legal.
/// </para>
/// <para>
/// <b>(b) The deadline lock</b> is in <see cref="CancellationAndDeadlineScopeLock"/>.
/// </para>
/// <para>
/// <b>(c) Unfiltered cancellation.</b> A <c>catch</c> of <c>OperationCanceledException</c>, or of a type derived from
/// it, that has no <c>when</c> filter is reported in two shapes. The first is a block that is only <c>throw;</c>, when
/// the same <c>try</c> has a <c>catch (Exception)</c> or a bare <c>catch</c>, or when the member calls
/// <c>TrySetCanceled</c> or <c>SetCanceled</c> of a <c>TaskCompletionSource</c>. The second, which the plan does not
/// spell out, is a block that itself calls <c>TrySetCanceled</c> or <c>SetCanceled</c>: it is the shape of the
/// <c>CachingEmbeddingProvider</c> defect that the plan cites, where the catch does not rethrow. In both shapes the
/// cancellation of a callee's timeout leaves as the cancellation of the caller. A <c>when</c> filter makes the catch
/// legal, because it names whose cancellation it is. Clause (c) has no owner: it holds in every type.
/// </para>
/// <para>
/// <b>Tightened BFI018</b> is in <see cref="CancellationAndDeadlineScopeSemaphores"/> and <b>tightened BFI008</b> is
/// in <see cref="CancellationAndDeadlineScopeTaskStores"/>. They run in each project that this rule is active for,
/// which is all of Ring 1, and not only in the projects of the BFI018 and BFI008 blocks.
/// </para>
/// <para>
/// <b>Configuration.</b> The bans are fixed in code. The scope file gives only owners: <c>owners</c> for clause (a),
/// the list <see cref="CutoffArmersList"/> for the timer of a cutoff, and the lists <see cref="SemaphoreOwnersList"/>
/// and <see cref="TaskOwnersList"/> for the two tightened rules. Code nested inside an owner is the owner. An owner
/// name that does not resolve is a configuration problem, and so is a <c>symbols</c> or <c>restrictions</c> key, which the rule would not read.
/// </para>
/// </remarks>
internal static class CancellationAndDeadlineScopeRule
{
    /// <summary>The list of the types that may construct and wait on a mutex or wake <c>SemaphoreSlim</c>.</summary>
    public const string SemaphoreOwnersList = "semaphoreOwners";

    /// <summary>The list of the types that may store an unawaited task in a field or a collection.</summary>
    public const string TaskOwnersList = "taskOwners";

    /// <summary>The list of the types that may start the grace period of a <c>DeadlineScope.Cutoff</c>.</summary>
    public const string CutoffArmersList = "cutoffArmers";

    private const string SourceName = "System.Threading.CancellationTokenSource";
    private const string CanceledName = "System.OperationCanceledException";
    private const string ExceptionName = "System.Exception";
    private const string CompletionName = "System.Threading.Tasks.TaskCompletionSource";
    private const string CompletionOfTName = "System.Threading.Tasks.TaskCompletionSource`1";
    private const string FilterEntryPoint = "a when filter that names the token whose cancellation this is, or DeadlineScope.Translate";

    /// <summary>
    /// Gets the names of the string lists that the rule reads from the <c>lists</c> object of its scope with
    /// <see cref="RuleScope.List"/>. The scope file may carry no other list name for this rule.
    /// </summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(SemaphoreOwnersList, TaskOwnersList, CutoffArmersList);

    /// <summary>
    /// Gets the names of the values that the rule reads from the <c>settings</c> object of its scope with
    /// <see cref="RuleScope.Setting"/>. The scope file may carry no other setting name for this rule.
    /// </summary>
    public static ImmutableArray<string> SettingNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Registers BFI023 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems, which the analyzer reports as the configuration diagnostic.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        if (!scope.Symbols.IsEmpty || !scope.Restrictions.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' reads no 'symbols' and no 'restrictions': its bans are fixed, and the scope file names only owners");
        }

        var canceled = symbols.Type(CanceledName);
        var deadlines = new CancellationAndDeadlineScopeLock(symbols, canceled, scope.EntryPoint, reporter);
        var semaphores = new CancellationAndDeadlineScopeSemaphores(
            symbols,
            Owners(start.Compilation, scope, scope.List(SemaphoreOwnersList), "semaphore owner", problems),
            reporter);
        var tasks = new CancellationAndDeadlineScopeTaskStores(
            symbols,
            Owners(start.Compilation, scope, scope.List(TaskOwnersList), "task owner", problems),
            reporter);
        var checks = new Checks(
            symbols,
            canceled,
            Owners(start.Compilation, scope, scope.Owners, "cancellation owner", problems),
            Owners(start.Compilation, scope, scope.List(CutoffArmersList), "cutoff armer", problems),
            scope.EntryPoint,
            reporter,
            deadlines,
            semaphores,
            tasks);

        start.RegisterOperationAction(checks.OnInvocation, OperationKind.Invocation);
        start.RegisterOperationAction(checks.OnMethodReference, OperationKind.MethodReference);
        start.RegisterOperationAction(checks.OnCreation, OperationKind.ObjectCreation);
        start.RegisterOperationAction(checks.OnSimpleAssignment, OperationKind.SimpleAssignment);
        start.RegisterOperationAction(tasks.CheckAssignment, OperationKind.CoalesceAssignment);
        start.RegisterOperationAction(tasks.CheckInitializer, OperationKind.FieldInitializer, OperationKind.PropertyInitializer);
        start.RegisterOperationAction(tasks.CheckElements, OperationKind.ArrayCreation, OperationKind.CollectionExpression);
        start.RegisterSyntaxNodeAction(checks.OnCatch, SyntaxKind.CatchClause);
        if (deadlines.IsActive)
        {
            start.RegisterOperationAction(deadlines.CheckTokenRead, OperationKind.PropertyReference);
            start.RegisterOperationAction(deadlines.CheckAssignment, OperationKind.DeconstructionAssignment);
        }

        if (!semaphores.IsActive)
        {
            return;
        }

        start.RegisterOperationAction(semaphores.CheckLocal, OperationKind.VariableDeclarator);
        start.RegisterSymbolAction(semaphores.CheckDeclaredSymbol, SymbolKind.Field, SymbolKind.Property, SymbolKind.Parameter, SymbolKind.Method, SymbolKind.NamedType);
    }

    /// <summary>Names the place of a diagnostic: the type and the member that contain the code.</summary>
    /// <param name="containing">The symbol that contains the operation or the syntax node.</param>
    /// <returns>The text of message argument <c>{1}</c>.</returns>
    internal static string Place(ISymbol? containing)
    {
        if (containing is null)
        {
            return "caller";
        }

        if (containing is INamedTypeSymbol || containing.ContainingType is null)
        {
            return containing.Name;
        }

        return containing.ContainingType.Name + "." + containing.Name;
    }

    /// <summary>
    /// Finds the declaration whose body is one member: a method, a constructor, an accessor, a property, a field, or
    /// the compilation unit for a top-level statement. Lambdas and local functions belong to the member around them.
    /// </summary>
    /// <param name="node">A node inside the member.</param>
    /// <returns>The declaration, or <paramref name="node"/> when it has no such ancestor.</returns>
    internal static SyntaxNode MemberRoot(SyntaxNode node)
    {
        for (var current = node; current is not null; current = current.Parent)
        {
            if (current is BaseMethodDeclarationSyntax or AccessorDeclarationSyntax or BasePropertyDeclarationSyntax or BaseFieldDeclarationSyntax or CompilationUnitSyntax)
            {
                return current;
            }
        }

        return node;
    }

    private static HashSet<string> Owners(Compilation compilation, RuleScope scope, ImmutableArray<string> names, string role, List<string> problems)
    {
        var owners = new HashSet<string>(names, StringComparer.Ordinal);
        foreach (var name in names)
        {
            if (!compilation.GetTypesByMetadataName(name).IsEmpty || TypeNames.BelongsToUnreferencedScopedProject(compilation, scope, name))
            {
                continue;
            }

            problems.Add("rule '" + scope.Id + "' names " + role + " '" + name + "', which does not resolve in this project");
        }

        return owners;
    }

    /// <summary>
    /// The state of one compilation: the resolved well-known types, the owners, and the three helpers. One instance
    /// serves every callback, and it holds no mutable state, so concurrent callbacks are safe.
    /// </summary>
    private sealed class Checks
    {
        private readonly INamedTypeSymbol? source;
        private readonly INamedTypeSymbol? canceled;
        private readonly INamedTypeSymbol? exception;
        private readonly INamedTypeSymbol? completion;
        private readonly INamedTypeSymbol? completionOfT;
        private readonly HashSet<string> owners;
        private readonly HashSet<string> cutoffArmers;
        private readonly string entryPoint;
        private readonly RuleReporter reporter;
        private readonly CancellationAndDeadlineScopeLock deadlines;
        private readonly CancellationAndDeadlineScopeSemaphores semaphores;
        private readonly CancellationAndDeadlineScopeTaskStores tasks;

        public Checks(
            BfiSymbolCache symbols,
            INamedTypeSymbol? canceled,
            HashSet<string> owners,
            HashSet<string> cutoffArmers,
            string entryPoint,
            RuleReporter reporter,
            CancellationAndDeadlineScopeLock deadlines,
            CancellationAndDeadlineScopeSemaphores semaphores,
            CancellationAndDeadlineScopeTaskStores tasks)
        {
            this.source = symbols.Type(SourceName);
            this.canceled = canceled;
            this.exception = symbols.Type(ExceptionName);
            this.completion = symbols.Type(CompletionName);
            this.completionOfT = symbols.Type(CompletionOfTName);
            this.owners = owners;
            this.cutoffArmers = cutoffArmers;
            this.entryPoint = entryPoint;
            this.reporter = reporter;
            this.deadlines = deadlines;
            this.semaphores = semaphores;
            this.tasks = tasks;
        }

        public void OnInvocation(OperationAnalysisContext context)
        {
            var invocation = (IInvocationOperation)context.Operation;
            var method = invocation.TargetMethod;
            if (this.IsSource(method.ContainingType))
            {
                this.CheckSourceMember(context, method);
                return;
            }

            if (this.deadlines.IsCutoffArm(method))
            {
                this.CheckCutoffArm(context);
                return;
            }

            if (this.semaphores.Declares(method))
            {
                this.semaphores.CheckMember(context, method, invocation.Instance);
                return;
            }

            this.tasks.CheckCall(context, invocation);
        }

        public void OnMethodReference(OperationAnalysisContext context)
        {
            var reference = (IMethodReferenceOperation)context.Operation;
            if (this.IsSource(reference.Method.ContainingType))
            {
                this.CheckSourceMember(context, reference.Method);
                return;
            }

            if (this.deadlines.IsCutoffArm(reference.Method))
            {
                this.CheckCutoffArm(context);
                return;
            }

            if (this.semaphores.Declares(reference.Method))
            {
                this.semaphores.CheckMember(context, reference.Method, reference.Instance);
            }
        }

        public void OnCreation(OperationAnalysisContext context)
        {
            var creation = (IObjectCreationOperation)context.Operation;
            if (creation.Constructor is { } constructor && this.IsSource(constructor.ContainingType))
            {
                this.CheckSourceMember(context, constructor);
                return;
            }

            this.semaphores.CheckCreation(context, creation);
        }

        public void OnSimpleAssignment(OperationAnalysisContext context)
        {
            this.deadlines.CheckAssignment(context);
            this.tasks.CheckAssignment(context);
        }

        public void OnCatch(SyntaxNodeAnalysisContext context)
        {
            var clause = (CatchClauseSyntax)context.Node;
            if (clause.Filter is not null || clause.Declaration is null || this.canceled is null)
            {
                return;
            }

            var rethrows = clause.Block.Statements.Count == 1 && clause.Block.Statements[0] is ThrowStatementSyntax { Expression: null };
            if (!rethrows && !NamesCompletionCancel(clause.Block))
            {
                return;
            }

            var caught = context.SemanticModel.GetTypeInfo(clause.Declaration.Type, context.CancellationToken).Type;
            if (!this.IsCancellation(caught))
            {
                return;
            }

            var shape = rethrows ? this.RethrowShape(clause, context) : this.CompletionShape(clause, context);
            if (shape is null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.CancellationAndDeadlineScope,
                Location.Create(clause.SyntaxTree, TextSpan.FromBounds(clause.CatchKeyword.SpanStart, clause.Declaration.Span.End)),
                "catch (" + clause.Declaration.Type + ") without a when filter " + shape,
                Place(context.ContainingSymbol),
                FilterEntryPoint);
        }

        private static bool NamesCompletionCancel(SyntaxNode root)
        {
            foreach (var node in root.DescendantNodes())
            {
                if (node is InvocationExpressionSyntax call && CompletionCancelName(call) is not null)
                {
                    return true;
                }
            }

            return false;
        }

        private static string? CompletionCancelName(InvocationExpressionSyntax call)
        {
            var name = call.Expression switch
            {
                MemberAccessExpressionSyntax access => access.Name.Identifier.ValueText,
                MemberBindingExpressionSyntax binding => binding.Name.Identifier.ValueText,
                _ => null,
            };
            return name is "TrySetCanceled" or "SetCanceled" ? name : null;
        }

        private bool IsSource(INamedTypeSymbol? type) =>
            this.source is not null && SymbolEqualityComparer.Default.Equals(type, this.source);

        private void CheckSourceMember(OperationAnalysisContext context, IMethodSymbol method)
        {
            var banned = method.MethodKind == MethodKind.Constructor
                ? method.Parameters.Length != 0
                : method.Name is "CreateLinkedTokenSource" or "CancelAfter";
            if (!banned || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.CancellationAndDeadlineScope,
                context.Operation.Syntax.GetLocation(),
                method.MethodKind == MethodKind.Constructor ? "new CancellationTokenSource(" + ParameterTypes(method) + ")" : "CancellationTokenSource." + method.Name,
                Place(context.ContainingSymbol),
                this.entryPoint);
        }

        private void CheckCutoffArm(OperationAnalysisContext context)
        {
            if (TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null
                || TypeNames.EnclosingIn(context.ContainingSymbol, this.cutoffArmers) is not null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.CancellationAndDeadlineScope,
                context.Operation.Syntax.GetLocation(),
                "DeadlineScope.Cutoff.Arm",
                Place(context.ContainingSymbol),
                this.entryPoint);
        }

        private static string ParameterTypes(IMethodSymbol method)
        {
            var text = string.Empty;
            foreach (var parameter in method.Parameters)
            {
                text += (text.Length == 0 ? string.Empty : ", ") + parameter.Type.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat);
            }

            return text;
        }

        private bool IsCancellation(ITypeSymbol? caught)
        {
            for (var type = caught; type is not null; type = type.BaseType)
            {
                if (SymbolEqualityComparer.Default.Equals(type, this.canceled))
                {
                    return true;
                }
            }

            return false;
        }

        private string? RethrowShape(CatchClauseSyntax clause, SyntaxNodeAnalysisContext context)
        {
            if (clause.Parent is TryStatementSyntax attempt && this.HasGeneralCatch(attempt, context))
            {
                return "rethrows beside a catch (Exception) on the same try";
            }

            return this.CancelsCompletion(MemberRoot(clause), context) ? "rethrows in a member that calls TrySetCanceled" : null;
        }

        private string? CompletionShape(CatchClauseSyntax clause, SyntaxNodeAnalysisContext context) =>
            this.CancelsCompletion(clause.Block, context) ? "calls TrySetCanceled" : null;

        private bool HasGeneralCatch(TryStatementSyntax attempt, SyntaxNodeAnalysisContext context)
        {
            foreach (var sibling in attempt.Catches)
            {
                if (sibling.Declaration is null)
                {
                    return true;
                }

                var caught = context.SemanticModel.GetTypeInfo(sibling.Declaration.Type, context.CancellationToken).Type;
                if (this.exception is not null && SymbolEqualityComparer.Default.Equals(caught, this.exception))
                {
                    return true;
                }
            }

            return false;
        }

        private bool CancelsCompletion(SyntaxNode root, SyntaxNodeAnalysisContext context)
        {
            foreach (var node in root.DescendantNodes())
            {
                if (node is InvocationExpressionSyntax call && CompletionCancelName(call) is not null && this.IsCompletionMember(call, context))
                {
                    return true;
                }
            }

            return false;
        }

        private bool IsCompletionMember(InvocationExpressionSyntax call, SyntaxNodeAnalysisContext context)
        {
            var owner = context.SemanticModel.GetSymbolInfo(call, context.CancellationToken).Symbol?.ContainingType?.OriginalDefinition;
            return owner is not null
                && (SymbolEqualityComparer.Default.Equals(owner, this.completion) || SymbolEqualityComparer.Default.Equals(owner, this.completionOfT));
        }
    }
}
