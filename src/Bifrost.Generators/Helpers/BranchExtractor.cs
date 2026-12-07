// -----------------------------------------------------------------------
// <copyright file="BranchExtractor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Bifrost.Generators.Models;
using Bifrost.Generators.Polyfills;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bifrost.Generators.Helpers;

/// <summary>
/// Extracts branch models from a workflow definition.
/// </summary>
internal static class BranchExtractor
{
    // Find all Branch() method calls
    // Sort by source position to ensure branches are in workflow order
    // This is critical for identifying consecutive branches (those immediately following other branches)
    //
    // Sort by End position for correct chain order (inner invocations have smaller End)
    //
    // Link consecutive branches and return only head branches

    /// <summary>
    /// Extracts branch models from the workflow DSL for saga handler generation.
    /// </summary>
    /// <param name="context">The parse context containing pre-computed lookups.</param>
    /// <returns>A list of branch models in the order they appear in the workflow.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="context"/> is null.</exception>
    public static IReadOnlyList<BranchModel> Extract(FluentDslParseContext context)
    {
        ThrowHelper.ThrowIfNull(context, nameof(context));

        var branchInvocations = context.AllInvocations
            .Where(inv => SyntaxHelper.IsMethodCall(inv, "Branch"))
            .OrderBy(inv => inv.Span.End)
            .ToList();

        if (branchInvocations.Count == 0)
        {
            return [];
        }

        var branches = new List<BranchModel>();
        var branchIndex = 0;

        foreach (var branchInvocation in branchInvocations)
        {
            context.CancellationToken.ThrowIfCancellationRequested();

            if (TryParseBranch(branchInvocation, context.SemanticModel, context.WorkflowName ?? string.Empty, branchIndex, out var branchModel, context.CancellationToken))
            {
                branches.Add(branchModel);
                branchIndex++;
            }
        }

        return LinkConsecutiveBranches(branches);
    }

    // If this is a consecutive branch (empty PreviousStepName), just add it as-is
    //
    // This is a head branch - collect and link consecutive branches that follow it
    //
    // Add all the consecutive branches as-is (for step handler generation)

    /// <summary>
    /// Links consecutive branches together while preserving all branches in the output list.
    /// </summary>
    /// <param name="branches">The list of all parsed branches.</param>
    /// <returns>A list containing all branches, with head branches having NextConsecutiveBranch linked.</returns>
    /// <remarks>
    /// <para>
    /// Consecutive branches are identified by having an empty <c>PreviousStepName</c>.
    /// For example, in this workflow:
    /// <code>
    /// .Join&lt;AggregateVotes&gt;()
    /// .Branch(state => state.Cond1, ...)
    /// .Branch(state => state.Cond2, ...)
    /// .Branch(state => state.Cond3, ...)
    /// .Then&lt;NextStep&gt;()
    /// </code>
    /// Branch 1 has <c>PreviousStepName = "AggregateVotes"</c> (head branch).
    /// Branches 2 and 3 have <c>PreviousStepName = ""</c> (consecutive branches).
    /// </para>
    /// <para>
    /// This method links them: Branch1.NextConsecutiveBranch → Branch2.NextConsecutiveBranch → Branch3.
    /// ALL branches are returned in the output list (needed for step handler generation),
    /// but only head branches have NextConsecutiveBranch populated.
    /// </para>
    /// </remarks>
    private static IReadOnlyList<BranchModel> LinkConsecutiveBranches(List<BranchModel> branches)
    {
        if (branches.Count == 0)
        {
            return branches;
        }

        var result = new List<BranchModel>();
        var i = 0;

        while (i < branches.Count)
        {
            var current = branches[i];

            if (string.IsNullOrEmpty(current.PreviousStepName))
            {
                result.Add(current);
                i++;
                continue;
            }

            var (linkedHead, consecutiveBranches, nextIndex) = CollectAndLinkConsecutiveGroup(branches, i);
            result.Add(linkedHead);

            result.AddRange(consecutiveBranches);

            i = nextIndex;
        }

        return result;
    }

    /// <summary>
    /// Collects consecutive branches following a head branch and links them into a chain.
    /// </summary>
    /// <param name="branches">All branches in order.</param>
    /// <param name="headIndex">The index of the head branch.</param>
    /// <returns>The linked head branch, the list of consecutive branches, and the next index to process.</returns>
    private static (BranchModel LinkedHead, List<BranchModel> ConsecutiveBranches, int NextIndex) CollectAndLinkConsecutiveGroup(
        List<BranchModel> branches,
        int headIndex)
    {
        var head = branches[headIndex];
        var consecutiveBranches = new List<BranchModel>();

        var j = headIndex + 1;
        while (j < branches.Count && string.IsNullOrEmpty(branches[j].PreviousStepName))
        {
            consecutiveBranches.Add(branches[j]);
            j++;
        }

        var linkedHead = consecutiveBranches.Count > 0
            ? BuildConsecutiveChain(head, consecutiveBranches)
            : head;

        return (linkedHead, consecutiveBranches, j);
    }

    // Build the chain from the end backwards
    // e.g., if we have [Branch1, Branch2, Branch3], we build:
    // Branch2.NextConsecutiveBranch = Branch3
    // Branch1.NextConsecutiveBranch = Branch2
    //
    // Link head to the chain

    /// <summary>
    /// Builds a linked chain of consecutive branches starting from the head branch.
    /// </summary>
    /// <param name="headBranch">The head branch.</param>
    /// <param name="consecutiveBranches">The consecutive branches that follow the head.</param>
    /// <returns>The head branch with consecutive branches linked via NextConsecutiveBranch.</returns>
    private static BranchModel BuildConsecutiveChain(BranchModel headBranch, List<BranchModel> consecutiveBranches)
    {
        if (consecutiveBranches.Count == 0)
        {
            return headBranch;
        }

        var linkedTail = consecutiveBranches[consecutiveBranches.Count - 1];
        for (var k = consecutiveBranches.Count - 2; k >= 0; k--)
        {
            linkedTail = consecutiveBranches[k] with { NextConsecutiveBranch = linkedTail };
        }

        return headBranch with { NextConsecutiveBranch = linkedTail };
    }

    // Skip branches that immediately follow a RepeatUntil loop
    // These are handled by the loop exit handler via BranchOnExitId
    //
    // First argument: discriminator (lambda or method reference)
    //
    // Find previous step (the receiver of the Branch call)
    //
    // Find rejoin step (step after this branch in the chain)
    //
    // Determine the loop prefix for this branch (if inside a loop)
    // Branch case steps need the same prefix as the branch's previous/rejoin steps
    //
    // Parse branch cases from remaining arguments
    private static bool TryParseBranch(
        InvocationExpressionSyntax invocation,
        SemanticModel semanticModel,
        string workflowName,
        int branchIndex,
        out BranchModel branchModel,
        CancellationToken cancellationToken)
    {
        branchModel = default!;

        var arguments = invocation.ArgumentList.Arguments;
        if (arguments.Count < 2)
        {
            return false;
        }

        if (IsBranchAfterLoop(invocation))
        {
            return false;
        }

        var discriminatorArg = arguments[0];
        if (!TryExtractDiscriminatorInfo(
            discriminatorArg,
            semanticModel,
            branchIndex,
            out var propertyPath,
            out var typeName,
            out var isEnum,
            out var isMethod,
            out var discriminatorExpression))
        {
            return false;
        }

        var previousStepName = FindPreviousStepName(invocation, semanticModel);

        var rejoinStepName = FindRejoinStepName(invocation, semanticModel);

        var loopPrefix = DetermineLoopPrefix(invocation);

        var cases = new List<BranchCaseModel>();
        for (var i = 1; i < arguments.Count; i++)
        {
            if (TryParseBranchCase(arguments[i], semanticModel, propertyPath, cancellationToken, out var caseModel))
            {
                cases.Add(caseModel);
            }
        }

        var branchId = $"{workflowName}-Branch{branchIndex}-{propertyPath}";

        branchModel = new BranchModel(
            BranchId: branchId,
            PreviousStepName: previousStepName ?? string.Empty,
            DiscriminatorPropertyPath: propertyPath,
            DiscriminatorTypeName: typeName,
            IsEnumDiscriminator: isEnum,
            IsMethodDiscriminator: isMethod,
            Cases: cases,
            RejoinStepName: rejoinStepName,
            LoopPrefix: loopPrefix)
        {
            HasUnresolvedCases = cases.Count != arguments.Count - 1,
            DiscriminatorExpression = discriminatorExpression,
        };

        return true;
    }

    internal static bool TryExtractDiscriminatorInfo(
        ArgumentSyntax discriminatorArg,
        SemanticModel semanticModel,
        int branchIndex,
        out string propertyPath,
        out string typeName,
        out bool isEnum,
        out bool isMethod,
        out string? discriminatorExpression)
    {
        propertyPath = string.Empty;
        typeName = string.Empty;
        isEnum = false;
        isMethod = false;
        discriminatorExpression = null;

        var lambda = discriminatorArg.Expression switch
        {
            SimpleLambdaExpressionSyntax simple => simple,
            ParenthesizedLambdaExpressionSyntax parens => (LambdaExpressionSyntax)parens,
            _ => null
        };

        if (lambda is not null)
        {
            return TryExtractLambdaDiscriminator(
                lambda,
                semanticModel,
                branchIndex,
                out propertyPath,
                out typeName,
                out isEnum,
                out isMethod,
                out discriminatorExpression);
        }

        if (discriminatorArg.Expression is IdentifierNameSyntax identifier)
        {
            return TryExtractMethodReferenceDiscriminator(identifier, semanticModel, out propertyPath, out typeName, out isEnum, out isMethod);
        }

        if (discriminatorArg.Expression is MemberAccessExpressionSyntax qualifiedMethod &&
            semanticModel.GetSymbolInfo(qualifiedMethod).Symbol is IMethodSymbol methodSymbol)
        {
            propertyPath = methodSymbol.Name;
            typeName = methodSymbol.ReturnType is INamedTypeSymbol namedReturn ? namedReturn.Name : methodSymbol.ReturnType.Name;
            isEnum = methodSymbol.ReturnType.TypeKind == TypeKind.Enum;
            discriminatorExpression = $"{qualifiedMethod.WithoutTrivia().NormalizeWhitespace().ToFullString()}(State)";
            return !string.IsNullOrEmpty(propertyPath);
        }

        return false;
    }

    /// <summary>
    /// Extracts discriminator info from a lambda expression.
    /// Handles property access (<c>state =&gt; state.Prop</c>), parameterless state methods (<c>state =&gt; state.Method()</c>),
    /// and general expressions (<c>state =&gt; state.Amount &gt; 100</c>).
    /// </summary>
    private static bool TryExtractLambdaDiscriminator(
        LambdaExpressionSyntax lambda,
        SemanticModel semanticModel,
        int branchIndex,
        out string propertyPath,
        out string typeName,
        out bool isEnum,
        out bool isMethod,
        out string? discriminatorExpression)
    {
        propertyPath = string.Empty;
        typeName = string.Empty;
        isEnum = false;
        isMethod = false;
        discriminatorExpression = null;

        var parameterName = lambda switch
        {
            SimpleLambdaExpressionSyntax simple => simple.Parameter.Identifier.ValueText,
            ParenthesizedLambdaExpressionSyntax { ParameterList.Parameters.Count: 1 } parens =>
                parens.ParameterList.Parameters[0].Identifier.ValueText,
            _ => null,
        };

        var body = lambda switch
        {
            SimpleLambdaExpressionSyntax simple => simple.Body as ExpressionSyntax,
            ParenthesizedLambdaExpressionSyntax parens => parens.Body as ExpressionSyntax,
            _ => null,
        };

        if (body is null || string.IsNullOrEmpty(parameterName))
        {
            return false;
        }

        if (body is MemberAccessExpressionSyntax memberAccess &&
            IsRootedAtParameter(memberAccess, parameterName!))
        {
            return TryExtractPropertyDiscriminator(memberAccess, semanticModel, out propertyPath, out typeName, out isEnum);
        }

        if (body is InvocationExpressionSyntax invocationBody &&
            invocationBody.ArgumentList.Arguments.Count == 0 &&
            invocationBody.Expression is MemberAccessExpressionSyntax invokedMember &&
            IsRootedAtParameter(invokedMember, parameterName!))
        {
            isMethod = true;
            return TryExtractMethodInvocationDiscriminator(invocationBody, invokedMember, semanticModel, out propertyPath, out typeName, out isEnum);
        }

        var typeInfo = semanticModel.GetTypeInfo(body);
        var resolvedType = typeInfo.Type ?? typeInfo.ConvertedType;
        if (resolvedType is null || resolvedType.TypeKind == TypeKind.Error)
        {
            return false;
        }

        typeName = resolvedType is INamedTypeSymbol namedType ? namedType.Name : resolvedType.Name;
        isEnum = resolvedType.TypeKind == TypeKind.Enum;
        propertyPath = $"Guard{branchIndex}";
        var rewritten = new LambdaParameterToStateRewriter(parameterName!).Visit(body) ?? body;
        discriminatorExpression = $"({rewritten.WithoutTrivia().NormalizeWhitespace().ToFullString()})";
        return true;
    }

    private static bool IsRootedAtParameter(MemberAccessExpressionSyntax memberAccess, string parameterName)
    {
        ExpressionSyntax current = memberAccess;
        while (current is MemberAccessExpressionSyntax nested)
        {
            current = nested.Expression;
        }

        return current is IdentifierNameSyntax id &&
            string.Equals(id.Identifier.ValueText, parameterName, StringComparison.Ordinal);
    }

    private sealed class LambdaParameterToStateRewriter(string parameterName) : CSharpSyntaxRewriter
    {
        public override SyntaxNode? VisitIdentifierName(IdentifierNameSyntax node)
        {
            if (!string.Equals(node.Identifier.ValueText, parameterName, StringComparison.Ordinal))
            {
                return base.VisitIdentifierName(node);
            }

            if (node.Parent is MemberAccessExpressionSyntax memberAccess && memberAccess.Name == node)
            {
                return node;
            }

            if (node.Parent is NameColonSyntax or NameEqualsSyntax)
            {
                return node;
            }

            if (node.Parent is AssignmentExpressionSyntax assignment &&
                assignment.Left == node &&
                assignment.Parent is InitializerExpressionSyntax)
            {
                return node;
            }

            return SyntaxFactory.IdentifierName("State").WithTriviaFrom(node);
        }
    }

    /// <summary>
    /// Extracts discriminator info from a property access expression (state => state.Property).
    /// </summary>
    private static bool TryExtractPropertyDiscriminator(
        MemberAccessExpressionSyntax memberAccess,
        SemanticModel semanticModel,
        out string propertyPath,
        out string typeName,
        out bool isEnum)
    {
        propertyPath = SyntaxHelper.ExtractPropertyPath(memberAccess);
        typeName = "Object";
        isEnum = false;

        var typeInfo = semanticModel.GetTypeInfo(memberAccess);
        if (typeInfo.Type is INamedTypeSymbol namedType)
        {
            typeName = namedType.Name;
            isEnum = namedType.TypeKind == TypeKind.Enum;
        }

        return !string.IsNullOrEmpty(propertyPath);
    }

    // Extract method name with parentheses for proper code generation
    // This generates: State.IsInCrisisMode() (like property but with method call syntax)
    //
    // Most method discriminators return bool

    /// <summary>
    /// Extracts discriminator info from a method invocation on state (state => state.IsInCrisisMode()).
    /// Treats as property-style access but includes () in the path for method call syntax.
    /// </summary>
    private static bool TryExtractMethodInvocationDiscriminator(
        InvocationExpressionSyntax invocationBody,
        MemberAccessExpressionSyntax invokedMember,
        SemanticModel semanticModel,
        out string propertyPath,
        out string typeName,
        out bool isEnum)
    {
        propertyPath = invokedMember.Name.Identifier.Text + "()";
        typeName = "Boolean";
        isEnum = false;

        var typeInfo = semanticModel.GetTypeInfo(invocationBody);
        if (typeInfo.Type is INamedTypeSymbol namedType)
        {
            typeName = namedType.Name;
            isEnum = namedType.TypeKind == TypeKind.Enum;
        }

        return !string.IsNullOrEmpty(propertyPath);
    }

    /// <summary>
    /// Extracts discriminator info from a method reference identifier (e.g., DetermineOutcome).
    /// </summary>
    private static bool TryExtractMethodReferenceDiscriminator(
        IdentifierNameSyntax identifier,
        SemanticModel semanticModel,
        out string propertyPath,
        out string typeName,
        out bool isEnum,
        out bool isMethod)
    {
        propertyPath = identifier.Identifier.Text;
        typeName = "Object";
        isEnum = false;
        isMethod = true;

        var symbolInfo = semanticModel.GetSymbolInfo(identifier);
        if (symbolInfo.Symbol is IMethodSymbol methodSymbol)
        {
            var returnType = methodSymbol.ReturnType;
            if (returnType is INamedTypeSymbol returnNamedType)
            {
                typeName = returnNamedType.Name;
                isEnum = returnNamedType.TypeKind == TypeKind.Enum;
            }
            else
            {
                typeName = returnType.Name;
            }
        }

        return !string.IsNullOrEmpty(propertyPath);
    }

    // Get the receiver of the Branch call (what .Branch() is called on)
    //
    // Check if the receiver is a RepeatUntil call

    /// <summary>
    /// Checks if this Branch invocation immediately follows a RepeatUntil loop.
    /// </summary>
    /// <param name="branchInvocation">The Branch invocation to check.</param>
    /// <returns>True if the Branch's receiver is a RepeatUntil call.</returns>
    private static bool IsBranchAfterLoop(InvocationExpressionSyntax branchInvocation)
    {
        if (branchInvocation.Expression is MemberAccessExpressionSyntax memberAccess)
        {
            if (SyntaxHelper.StripTransparent(memberAccess.Expression) is InvocationExpressionSyntax previousInvocation)
            {
                return SyntaxHelper.IsMethodCall(previousInvocation, "RepeatUntil");
            }
        }

        return false;
    }

    // Determine the loop prefix for this branch (if inside a loop)
    //
    // Walk backwards to find the previous step
    //
    // Phase name includes instance name and loop prefix so it matches the step list
    //
    // If the previous call is also a Branch, don't recurse - this branch follows another branch
    // Return null to indicate this branch is part of a chain and should be evaluated
    // after the previous branch's rejoin (handled by RejoinStepName chain)
    //
    // Recurse backwards if the previous call isn't a step and isn't a branch
    private static string? FindPreviousStepName(InvocationExpressionSyntax branchInvocation, SemanticModel semanticModel)
    {
        var loopPrefix = DetermineLoopPrefix(branchInvocation);

        if (branchInvocation.Expression is MemberAccessExpressionSyntax memberAccess)
        {
            if (SyntaxHelper.StripTransparent(memberAccess.Expression) is InvocationExpressionSyntax previousInvocation)
            {
                if (StepExtractor.TryGetRoutingPhaseName(previousInvocation, semanticModel, loopPrefix, out var phaseName))
                {
                    return phaseName;
                }

                if (SyntaxHelper.IsMethodCall(previousInvocation, "Branch"))
                {
                    return null;
                }

                return FindPreviousStepName(previousInvocation, semanticModel);
            }
        }

        return null;
    }

    // Determine if this branch is inside a loop and get the loop prefix
    //
    // Walk the chain of calls starting from this branch to find the next step
    // For consecutive branches like .Branch(cond1).Branch(cond2).Then<Step>(),
    // we need to walk through all the branches to find the final step
    //
    // If it's a step, we found the rejoin point
    //
    // If it's another branch, continue walking from that branch
    private static string? FindRejoinStepName(
        InvocationExpressionSyntax branchInvocation,
        SemanticModel semanticModel)
    {
        var loopPrefix = DetermineLoopPrefix(branchInvocation);

        var currentInvocation = branchInvocation;

        while (currentInvocation is not null)
        {
            var nextInvocation = FindNextChainedInvocation(currentInvocation);

            if (nextInvocation is null)
            {
                break;
            }

            if (StepExtractor.TryGetRoutingPhaseName(nextInvocation, semanticModel, loopPrefix, out var phaseName))
            {
                return phaseName;
            }

            if (SyntaxHelper.IsMethodCall(nextInvocation, "Branch"))
            {
                currentInvocation = nextInvocation;
                continue;
            }

            break;
        }

        return null;
    }

    /// <summary>
    /// Finds the next invocation that is chained off the given invocation (i.e., the caller of this invocation).
    /// </summary>
    private static InvocationExpressionSyntax? FindNextChainedInvocation(InvocationExpressionSyntax invocation)
    {
        var receiver = SyntaxHelper.IncludeTransparentParents(invocation);
        return receiver.Parent is MemberAccessExpressionSyntax memberAccess
            && memberAccess.Expression == receiver
            && memberAccess.Parent is InvocationExpressionSyntax nextInvocation
                ? nextInvocation
                : null;
    }

    /// <summary>
    /// Determines the loop prefix for a branch invocation by walking up the syntax tree
    /// to find parent RepeatUntil lambda bodies.
    /// </summary>
    /// <param name="branchInvocation">The branch invocation syntax.</param>
    /// <returns>The combined loop prefix (e.g., "Outer_Inner"), or null if not in a loop.</returns>
    private static string? DetermineLoopPrefix(InvocationExpressionSyntax branchInvocation)
    {
        var loopNames = new List<string>();
        var current = branchInvocation.Parent;

        while (current is not null)
        {
            if (current is LambdaExpressionSyntax lambda)
            {
                var loopName = FindContainingLoopName(lambda);
                if (loopName is not null)
                {
                    loopNames.Insert(0, loopName);
                }
            }

            current = current.Parent;
        }

        if (loopNames.Count == 0)
        {
            return null;
        }

        return string.Join("_", loopNames);
    }

    // The lambda's parent should be ArgumentSyntax -> ArgumentListSyntax -> InvocationExpressionSyntax (RepeatUntil)
    //
    // RepeatUntil has 4 arguments: condition, loopName, body, maxIterations
    // The body is the 3rd argument (index 2)
    //
    // Check if this lambda is the body argument
    //
    // Extract the loop name from the second argument

    /// <summary>
    /// Finds the loop name if the given lambda is the body argument of a RepeatUntil call.
    /// </summary>
    /// <param name="lambda">The lambda expression to check.</param>
    /// <returns>The loop name, or null if not a RepeatUntil body.</returns>
    private static string? FindContainingLoopName(LambdaExpressionSyntax lambda)
    {
        if (lambda.Parent is not ArgumentSyntax arg)
        {
            return null;
        }

        if (arg.Parent is not ArgumentListSyntax argList)
        {
            return null;
        }

        if (argList.Parent is not InvocationExpressionSyntax invocation)
        {
            return null;
        }

        if (!SyntaxHelper.IsMethodCall(invocation, "RepeatUntil"))
        {
            return null;
        }

        var arguments = invocation.ArgumentList.Arguments;
        if (arguments.Count < 3)
        {
            return null;
        }

        var bodyArgIndex = 2;
        if (arguments.Count <= bodyArgIndex || arguments[bodyArgIndex] != arg)
        {
            return null;
        }

        var loopNameArg = arguments[1];
        if (loopNameArg.Expression is LiteralExpressionSyntax literal
            && literal.Kind() == SyntaxKind.StringLiteralExpression)
        {
            return literal.Token.ValueText;
        }

        return null;
    }

    /// <summary>
    /// Applies a loop prefix to a step name.
    /// </summary>
    /// <param name="stepName">The step name.</param>
    /// <param name="prefix">The loop prefix, or null for no prefix.</param>
    /// <returns>The prefixed step name, or the original if no prefix.</returns>
    private static string? ApplyPrefix(string? stepName, string? prefix)
    {
        if (prefix is null || stepName is null)
        {
            return stepName;
        }

        return $"{prefix}_{stepName}";
    }

    // Extract the case value and path builder argument from When() or Otherwise()
    //
    // Extract path builder lambda
    //
    // Extract steps from the path builder
    private static bool TryParseBranchCase(
        ArgumentSyntax caseArg,
        SemanticModel semanticModel,
        string branchPropertyPath,
        CancellationToken cancellationToken,
        out BranchCaseModel caseModel)
    {
        caseModel = default!;

        if (caseArg.Expression is not InvocationExpressionSyntax caseInvocation)
        {
            return false;
        }

        if (!TryExtractCaseArguments(caseInvocation, out var caseValueLiteral, out var pathBuilderArg))
        {
            return false;
        }

        var pathLambda = pathBuilderArg.Expression switch
        {
            SimpleLambdaExpressionSyntax simple => simple,
            ParenthesizedLambdaExpressionSyntax parens => (LambdaExpressionSyntax)parens,
            _ => null
        };

        if (pathLambda is null)
        {
            return false;
        }

        var stepNames = new List<string>();
        var isTerminal = false;
        ParseBranchPathBody(pathLambda, semanticModel, stepNames, ref isTerminal, cancellationToken);

        if (stepNames.Count == 0)
        {
            return false;
        }

        var branchPathPrefix = $"{branchPropertyPath}_{caseValueLiteral.Replace(".", "_").Replace(" ", "_")}";

        caseModel = new BranchCaseModel(
            CaseValueLiteral: caseValueLiteral,
            BranchPathPrefix: branchPathPrefix,
            StepNames: stepNames,
            IsTerminal: isTerminal);

        return true;
    }

    // isWhen

    /// <summary>
    /// Extracts the case value literal and path builder argument from a When() or Otherwise() invocation.
    /// </summary>
    private static bool TryExtractCaseArguments(
        InvocationExpressionSyntax caseInvocation,
        out string caseValueLiteral,
        out ArgumentSyntax pathBuilderArg)
    {
        caseValueLiteral = string.Empty;
        pathBuilderArg = default!;

        var isOtherwise = SyntaxHelper.IsMethodCall(caseInvocation, "Otherwise");
        var isWhen = SyntaxHelper.IsMethodCall(caseInvocation, "When");

        if (!isWhen && !isOtherwise)
        {
            return false;
        }

        var caseArgs = caseInvocation.ArgumentList.Arguments;

        if (isOtherwise)
        {
            if (caseArgs.Count < 1)
            {
                return false;
            }

            caseValueLiteral = "default";
            pathBuilderArg = caseArgs[0];
            return true;
        }

        if (caseArgs.Count < 2)
        {
            return false;
        }

        caseValueLiteral = ExtractCaseValueLiteral(caseArgs[0]);
        pathBuilderArg = caseArgs[1];
        return true;
    }

    // Enum value: ClaimType.Auto
    //
    // String literal: "pdf"
    //
    // Boolean: true/false
    //
    // Numeric: 1, 2, etc.
    //
    // Default fallback
    private static string ExtractCaseValueLiteral(ArgumentSyntax valueArg)
    {
        var expression = valueArg.Expression;

        return expression switch
        {
            MemberAccessExpressionSyntax memberAccess => memberAccess.ToString(),
            LiteralExpressionSyntax literal when literal.Kind() == SyntaxKind.StringLiteralExpression => literal.Token.ValueText,
            LiteralExpressionSyntax literal when literal.Kind() == SyntaxKind.TrueLiteralExpression => "true",
            LiteralExpressionSyntax literal when literal.Kind() == SyntaxKind.FalseLiteralExpression => "false",
            LiteralExpressionSyntax literal when literal.Kind() == SyntaxKind.NumericLiteralExpression => literal.Token.ValueText,
            _ => expression.ToString()
        };
    }

    // Keep InstanceName ?? StepName. Loop prefix stays on BranchModel.LoopPrefix
    // because BranchHandlerEmitter prefixes FirstStepName at emit time.

    /// <summary>
    /// Collects a branch case's own <c>Then&lt;T&gt;</c> steps and its <c>Complete()</c> declaration
    /// from the case's path lambda, in source order.
    /// </summary>
    /// <param name="pathLambda">The case's path-builder lambda.</param>
    /// <param name="semanticModel">The semantic model for type resolution.</param>
    /// <param name="stepNames">Receives the case's step names, in source order.</param>
    /// <param name="isTerminal">Set when the case declares <c>Complete()</c>.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <remarks>
    /// Only invocations written DIRECTLY in the case's lambda count. A raw descendant walk also
    /// captures the <c>Then&lt;THandler&gt;</c> written inside a step's
    /// <c>OnLowConfidence(alt =&gt; alt.Then&lt;THandler&gt;())</c> — and because that nested call
    /// sorts ahead of the step that owns it, the handler became the case's FIRST step and the
    /// branch's routing switch dispatched straight to it, skipping the case's own steps entirely.
    /// It also put this list out of agreement with the step names the step extractor produces for
    /// the same case, which is what the path-end lookup is keyed on. The step extractor already
    /// stops at nested-lambda boundaries; this shares the same walker so both agree.
    /// Instance names from <c>Then&lt;T&gt;("Instance")</c> are kept so routing maps key by
    /// phase name (effective name), not bare type.
    /// </remarks>
    private static void ParseBranchPathBody(
        LambdaExpressionSyntax pathLambda,
        SemanticModel semanticModel,
        List<string> stepNames,
        ref bool isTerminal,
        CancellationToken cancellationToken)
    {
        var allInvocations = InvocationChainWalker.CollectInvocationsInLambda(pathLambda);

        foreach (var inv in allInvocations)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (SyntaxHelper.IsMethodCall(inv, "Then"))
            {
                if (StepExtractor.TryGetStepNameAndInstanceName(inv, semanticModel, out var stepName, out var instanceName))
                {
                    stepNames.Add(instanceName ?? stepName);
                }
            }
            else if (SyntaxHelper.IsMethodCall(inv, "Complete"))
            {
                isTerminal = true;
            }
        }
    }
}
