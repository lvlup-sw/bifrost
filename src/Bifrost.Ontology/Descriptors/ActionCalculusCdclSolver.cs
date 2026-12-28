using System.Numerics;
using System.Runtime.CompilerServices;
using Bifrost.Buffers;
using Bifrost.Ontology.ActionLogic;

namespace Bifrost.Ontology.Descriptors;

internal static partial class ActionCalculusProofKernel
{
    private sealed class CdclSolver
    {
        private const int TrueLit = -2;
        private const int FalseLit = -3;
        private const int ReasonNone = -1;
        private const int ReasonDecision = -2;
        private const int ReasonUnit = -3;
        private const int BinaryReasonBase = -4;
        private const double VarDecay = 0.95;

        private readonly List<FormulaNode> arenaNodes;
        private readonly List<int> arenaOperandPool;
        private readonly List<PredicateLiteral> arenaLiterals;
        private readonly CompiledDomain[] domains;
        private readonly byte[] domainModes;
        private readonly int[] domainFirstVars;
        private readonly int[] assignedDomainCells;

        private sbyte[] assigns;
        private sbyte[] savedPhases;
        private int[] levels;
        private int[] reasons;
        private int[] varDomainSlots;
        private int[] varCellIndexes;
        private double[] activities;
        private WatcherList[] longWatches;
        private IntList[] binaryWatches;
        private int varCount;

        private int[] clauseArena;
        private int clauseArenaSize;
        private int problemClauseCount;
        private List<int> learnedCrefs;
        private int maxLearnedClauses;

        private int[] trail;
        private int trailSize;
        private int[] trailLim;
        private int decisionLevel;
        private int qhead;
        private int bhead;

        private int[] heap;
        private int[] heapPos;
        private int heapSize;
        private double varInc = 1.0;

        private int[] seenStamps;
        private int currentStamp;
        private List<int> learnedBuffer;
        private Dictionary<int, int>? tseitinCache;
        private Dictionary<SubsetVarKey, int>? subsetVarCache;
        private List<ulong>? subsetWordPool;
        private bool unsatAtZero;

        internal CdclSolver(
            List<FormulaNode> arenaNodes,
            List<int> arenaOperandPool,
            List<PredicateLiteral> arenaLiterals,
            CompiledDomain[] domains,
            int[] resourceToSlot,
            int rootFormulaId,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            this.arenaNodes = arenaNodes;
            this.arenaOperandPool = arenaOperandPool;
            this.arenaLiterals = arenaLiterals;
            this.domains = domains;
            domainModes = new byte[domains.Length];
            domainFirstVars = new int[domains.Length];
            assignedDomainCells = new int[domains.Length];
            assignedDomainCells.AsSpan().Fill(-1);

            var estimatedVars = 8;
            for (var d = 0; d < domains.Length; d++)
            {
                estimatedVars += EstimateDomainVariables(domains[d].CellCount);
            }

            assigns = new sbyte[estimatedVars];
            savedPhases = new sbyte[estimatedVars];
            levels = new int[estimatedVars];
            reasons = new int[estimatedVars];
            reasons.AsSpan().Fill(ReasonNone);
            varDomainSlots = new int[estimatedVars];
            varCellIndexes = new int[estimatedVars];
            activities = new double[estimatedVars];
            longWatches = new WatcherList[estimatedVars * 2];
            binaryWatches = new IntList[estimatedVars * 2];
            clauseArena = new int[Math.Max(128, estimatedVars * 8)];
            learnedCrefs = new List<int>(64);
            trail = new int[estimatedVars];
            trailLim = new int[estimatedVars + 8];
            heap = new int[estimatedVars];
            heapPos = new int[estimatedVars];
            heapPos.AsSpan().Fill(-1);
            seenStamps = new int[estimatedVars];
            learnedBuffer = new List<int>(32);

            InitializeDomains(ref budget, cancellationToken);
            if (!unsatAtZero)
            {
                AssertFormulaTrue(rootFormulaId, resourceToSlot, ref budget, cancellationToken);
            }

            if (!unsatAtZero && !Propagate(ref budget, out _))
            {
                unsatAtZero = true;
            }

            maxLearnedClauses = Math.Max(96, (problemClauseCount / 2) + 64);
            BuildOrderHeap();
        }

        internal CompiledDomain[] Domains => domains;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int EstimateDomainVariables(int cellCount)
        {
            if (cellCount == 2)
            {
                return 1;
            }

            return cellCount >= 3 ? cellCount : 0;
        }

        internal bool Solve(
            ref SolverBudget budget,
            CancellationToken cancellationToken,
            out int[]? witnessCells)
        {
            if (unsatAtZero)
            {
                witnessCells = null;
                return false;
            }

            var lubyIndex = 1;
            var conflictsUntilRestart = ComputeLuby(lubyIndex) * 64;

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!Propagate(ref budget, out var conflict))
                {
                    if (!HandleSearchConflict(conflict, ref lubyIndex, ref conflictsUntilRestart, ref budget, out witnessCells))
                    {
                        return false;
                    }

                    continue;
                }

                var nextLit = PickBranchLiteral();
                if (nextLit < 0)
                {
                    witnessCells = ExtractWitnessCells();
                    return true;
                }

                PushDecisionLevel();
                Enqueue(nextLit, ReasonDecision, ref budget);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool HandleSearchConflict(
            SolverConflict conflict,
            ref int lubyIndex,
            ref int conflictsUntilRestart,
            ref SolverBudget budget,
            out int[]? witnessCells)
        {
            witnessCells = null;
            if (decisionLevel == 0)
            {
                unsatAtZero = true;
                return false;
            }

            AnalyzeConflictAndBackjump(conflict, ref budget);
            DecayVarActivity();

            if (--conflictsUntilRestart > 0)
            {
                return true;
            }

            lubyIndex++;
            conflictsUntilRestart = ComputeLuby(lubyIndex) * 64;
            BacktrackTo(0);
            if (learnedCrefs.Count >= maxLearnedClauses)
            {
                ReduceLearnedDatabase();
            }

            return true;
        }

        internal bool SolveWithDomainAssumptions(
            int[] partialAssignment,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            if (unsatAtZero)
            {
                return false;
            }

            if (decisionLevel > 0)
            {
                BacktrackTo(0);
            }

            if (!Propagate(ref budget, out _))
            {
                unsatAtZero = true;
                return false;
            }

            using var assumptionLitsLease = PooledArrayLease<int>.Rent(domains.Length);
            var assumptionLits = assumptionLitsLease.RawArray;
            var assumptionCount = 0;
            for (var d = 0; d < domains.Length; d++)
            {
                var cell = partialAssignment[d];
                if (cell < 0 || domainModes[d] == 1)
                {
                    continue;
                }

                assumptionLits[assumptionCount++] = GetCellLiteral(d, cell);
            }

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!Propagate(ref budget, out var conflict))
                {
                    if (!HandleAssumptionConflict(conflict, ref budget))
                    {
                        return false;
                    }

                    continue;
                }

                if (!TrySelectAssumptionOrBranchLiteral(assumptionLits, assumptionCount, out var nextLit, out var satisfied))
                {
                    return satisfied;
                }

                PushDecisionLevel();
                Enqueue(nextLit, ReasonDecision, ref budget);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool HandleAssumptionConflict(SolverConflict conflict, ref SolverBudget budget)
        {
            if (decisionLevel == 0)
            {
                unsatAtZero = true;
                return false;
            }

            AnalyzeConflictAndBackjump(conflict, ref budget);
            DecayVarActivity();
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TrySelectAssumptionOrBranchLiteral(
            int[] assumptionLits,
            int assumptionCount,
            out int nextLit,
            out bool satisfied)
        {
            for (var a = 0; a < assumptionCount; a++)
            {
                var assumeLit = assumptionLits[a];
                var val = LitValue(assumeLit);
                if (val == 1)
                {
                    continue;
                }

                if (val == -1)
                {
                    BacktrackTo(0);
                    nextLit = -1;
                    satisfied = false;
                    return false;
                }

                nextLit = assumeLit;
                satisfied = false;
                return true;
            }

            nextLit = PickBranchLiteral();
            if (nextLit < 0)
            {
                BacktrackTo(0);
                satisfied = true;
                return false;
            }

            satisfied = false;
            return true;
        }

        private static int PosLit(int v) => v << 1;

        private static int NegLit(int v) => (v << 1) | 1;

        private static int NegateEncoded(int lit) => lit switch
        {
            TrueLit => FalseLit,
            FalseLit => TrueLit,
            _ => lit ^ 1,
        };

        private static int EncodeBinaryReason(int otherFalseLit) => BinaryReasonBase - otherFalseLit;

        private static int DecodeBinaryReason(int reasonCode) => BinaryReasonBase - reasonCode;

        private static int ComputeLuby(int i)
        {
            var size = 1;
            var seq = 0;
            while (size < i + 1)
            {
                seq++;
                size = (2 * size) + 1;
            }

            while (size - 1 != i)
            {
                size = (size - 1) >> 1;
                seq--;
                i %= size;
            }

            return 1 << seq;
        }

        private sbyte LitValue(int lit)
        {
            var val = assigns[lit >> 1];
            if (val == 0)
            {
                return 0;
            }

            return (lit & 1) == 0 ? val : (sbyte)(-val);
        }

        private int NewVar(int domainSlot, int cellIndex, sbyte initialPhase)
        {
            var v = varCount++;
            if (v >= assigns.Length)
            {
                var nextCap = assigns.Length * 2;
                Array.Resize(ref assigns, nextCap);
                Array.Resize(ref savedPhases, nextCap);
                Array.Resize(ref levels, nextCap);
                var oldLen = reasons.Length;
                Array.Resize(ref reasons, nextCap);
                reasons.AsSpan(oldLen).Fill(ReasonNone);
                Array.Resize(ref varDomainSlots, nextCap);
                Array.Resize(ref varCellIndexes, nextCap);
                Array.Resize(ref activities, nextCap);
                Array.Resize(ref longWatches, nextCap * 2);
                Array.Resize(ref binaryWatches, nextCap * 2);
                Array.Resize(ref trail, nextCap);
                Array.Resize(ref trailLim, nextCap + 8);
                Array.Resize(ref heap, nextCap);
                var oldHeapLen = heapPos.Length;
                Array.Resize(ref heapPos, nextCap);
                heapPos.AsSpan(oldHeapLen).Fill(-1);
                Array.Resize(ref seenStamps, nextCap);
            }

            savedPhases[v] = initialPhase;
            varDomainSlots[v] = domainSlot;
            varCellIndexes[v] = cellIndex;
            return v;
        }

        private void InitializeDomains(ref SolverBudget budget, CancellationToken cancellationToken)
        {
            for (var d = 0; d < domains.Length; d++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var domain = domains[d];
                var cellCount = domain.CellCount;
                if (cellCount == 1)
                {
                    domainModes[d] = 1;
                    domainFirstVars[d] = -1;
                    assignedDomainCells[d] = 0;
                    budget.Charge(domain.GetCellKeyWeight(0) + SearchKeyOverhead);
                }
                else if (cellCount == 2)
                {
                    domainModes[d] = 2;
                    domainFirstVars[d] = NewVar(d, -1, initialPhase: -1);
                }
                else
                {
                    InitializeMultiCellDomain(d, cellCount, ref budget);
                    if (unsatAtZero)
                    {
                        return;
                    }
                }
            }
        }

        private void InitializeMultiCellDomain(int d, int cellCount, ref SolverBudget budget)
        {
            domainModes[d] = 3;
            var first = varCount;
            domainFirstVars[d] = first;
            using var aloLease = PooledArrayLease<int>.Rent(cellCount);
            var aloSpan = aloLease.Span;
            for (var c = 0; c < cellCount; c++)
            {
                var v = NewVar(d, c, initialPhase: 1);
                aloSpan[c] = PosLit(v);
            }

            AddProblemClause(aloSpan, ref budget);
        }

        private int GetCellLiteral(int domainSlot, int cellIndex)
        {
            var mode = domainModes[domainSlot];
            if (mode == 1)
            {
                return cellIndex == 0 ? TrueLit : FalseLit;
            }

            if (mode == 2)
            {
                var v = domainFirstVars[domainSlot];
                return cellIndex == 0 ? NegLit(v) : PosLit(v);
            }

            return PosLit(domainFirstVars[domainSlot] + cellIndex);
        }

        private void AssertFormulaTrue(
            int arenaId,
            int[] resourceToSlot,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            if (unsatAtZero)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var node = arenaNodes[arenaId];
            switch (node.Kind)
            {
                case NodeKind.False:
                    unsatAtZero = true;
                    return;
                case NodeKind.True:
                    return;
                case NodeKind.BooleanAtom:
                case NodeKind.Comparison:
                    AssertEncodedLiteral(EncodeAtom(arenaId, resourceToSlot, ref budget), ref budget);
                    return;
                case NodeKind.Not:
                    AssertFormulaFalse(node.SingleOperand, resourceToSlot, ref budget, cancellationToken);
                    return;
                case NodeKind.All:
                {
                    for (var i = 0; i < node.OperandCount; i++)
                    {
                        AssertFormulaTrue(arenaOperandPool[node.OperandStart + i], resourceToSlot, ref budget, cancellationToken);
                        if (unsatAtZero)
                        {
                            return;
                        }
                    }

                    return;
                }

                case NodeKind.Any:
                {
                    var buf = new List<int>(node.OperandCount);
                    if (CollectDisjunctionPositive(arenaId, resourceToSlot, buf, ref budget, cancellationToken))
                    {
                        return;
                    }

                    using var rentedLease = PooledArrayLease<int>.Rent(buf.Count);
                    buf.CopyTo(rentedLease.RawArray);
                    AddProblemClause(rentedLease.Span, ref budget);
                    return;
                }
            }
        }

        private void AssertFormulaFalse(
            int arenaId,
            int[] resourceToSlot,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            if (unsatAtZero)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            var node = arenaNodes[arenaId];
            switch (node.Kind)
            {
                case NodeKind.False:
                    return;
                case NodeKind.True:
                    unsatAtZero = true;
                    return;
                case NodeKind.BooleanAtom:
                case NodeKind.Comparison:
                    AssertEncodedLiteral(NegateEncoded(EncodeAtom(arenaId, resourceToSlot, ref budget)), ref budget);
                    return;
                case NodeKind.Not:
                    AssertFormulaTrue(node.SingleOperand, resourceToSlot, ref budget, cancellationToken);
                    return;
                case NodeKind.Any:
                {
                    for (var i = 0; i < node.OperandCount; i++)
                    {
                        AssertFormulaFalse(arenaOperandPool[node.OperandStart + i], resourceToSlot, ref budget, cancellationToken);
                        if (unsatAtZero)
                        {
                            return;
                        }
                    }

                    return;
                }

                case NodeKind.All:
                {
                    var buf = new List<int>(node.OperandCount);
                    if (CollectDisjunctionNegative(arenaId, resourceToSlot, buf, ref budget, cancellationToken))
                    {
                        return;
                    }

                    using var rentedLease = PooledArrayLease<int>.Rent(buf.Count);
                    buf.CopyTo(rentedLease.RawArray);
                    AddProblemClause(rentedLease.Span, ref budget);
                    return;
                }
            }
        }

        private bool CollectDisjunctionPositive(
            int arenaId,
            int[] resourceToSlot,
            List<int> destination,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var node = arenaNodes[arenaId];
            if (node.Kind == NodeKind.Any)
            {
                for (var i = 0; i < node.OperandCount; i++)
                {
                    if (CollectDisjunctionPositive(arenaOperandPool[node.OperandStart + i], resourceToSlot, destination, ref budget, cancellationToken))
                    {
                        return true;
                    }
                }

                return false;
            }

            if (node.Kind == NodeKind.Not && arenaNodes[node.SingleOperand].Kind == NodeKind.All)
            {
                return CollectDisjunctionNegative(node.SingleOperand, resourceToSlot, destination, ref budget, cancellationToken);
            }

            var lit = EncodeNode(arenaId, resourceToSlot, ref budget, cancellationToken);
            if (lit == TrueLit)
            {
                return true;
            }

            if (lit != FalseLit)
            {
                destination.Add(lit);
            }

            return false;
        }

        private bool CollectDisjunctionNegative(
            int arenaId,
            int[] resourceToSlot,
            List<int> destination,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var node = arenaNodes[arenaId];
            if (node.Kind == NodeKind.All)
            {
                for (var i = 0; i < node.OperandCount; i++)
                {
                    if (CollectDisjunctionNegative(arenaOperandPool[node.OperandStart + i], resourceToSlot, destination, ref budget, cancellationToken))
                    {
                        return true;
                    }
                }

                return false;
            }

            if (node.Kind == NodeKind.Not && arenaNodes[node.SingleOperand].Kind == NodeKind.Any)
            {
                return CollectDisjunctionPositive(node.SingleOperand, resourceToSlot, destination, ref budget, cancellationToken);
            }

            var lit = NegateEncoded(EncodeNode(arenaId, resourceToSlot, ref budget, cancellationToken));
            if (lit == TrueLit)
            {
                return true;
            }

            if (lit != FalseLit)
            {
                destination.Add(lit);
            }

            return false;
        }

        private int EncodeNode(
            int arenaId,
            int[] resourceToSlot,
            ref SolverBudget budget,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var node = arenaNodes[arenaId];
            switch (node.Kind)
            {
                case NodeKind.False:
                    return FalseLit;
                case NodeKind.True:
                    return TrueLit;
                case NodeKind.BooleanAtom:
                case NodeKind.Comparison:
                    return EncodeAtom(arenaId, resourceToSlot, ref budget);
                case NodeKind.Not:
                    return NegateEncoded(EncodeNode(node.SingleOperand, resourceToSlot, ref budget, cancellationToken));
            }

            tseitinCache ??= new Dictionary<int, int>(32);
            if (tseitinCache.TryGetValue(arenaId, out var cached))
            {
                return cached;
            }

            budget.Charge(12 + (node.OperandCount * 4L));
            var isAll = node.Kind == NodeKind.All;
            using var childrenLease = PooledArrayLease<int>.Rent(node.OperandCount);
            var children = childrenLease.Span;
            var activeCount = 0;
            for (var i = 0; i < node.OperandCount; i++)
            {
                var childLit = EncodeNode(arenaOperandPool[node.OperandStart + i], resourceToSlot, ref budget, cancellationToken);
                if (isAll && childLit == FalseLit)
                {
                    tseitinCache[arenaId] = FalseLit;
                    return FalseLit;
                }

                if (!isAll && childLit == TrueLit)
                {
                    tseitinCache[arenaId] = TrueLit;
                    return TrueLit;
                }

                if ((isAll && childLit == TrueLit) || (!isAll && childLit == FalseLit))
                {
                    continue;
                }

                children[activeCount++] = childLit;
            }

            if (activeCount == 0)
            {
                var emptyResult = isAll ? TrueLit : FalseLit;
                tseitinCache[arenaId] = emptyResult;
                return emptyResult;
            }

            if (activeCount == 1)
            {
                var single = children[0];
                tseitinCache[arenaId] = single;
                return single;
            }

            var gateVar = NewVar(-1, -1, initialPhase: 1);
            var gatePos = PosLit(gateVar);
            var gateNeg = NegLit(gateVar);
            EmitTseitinGateClauses(isAll, gatePos, gateNeg, children.Slice(0, activeCount), ref budget);
            tseitinCache[arenaId] = gatePos;
            return gatePos;
        }

        private void EmitTseitinGateClauses(
            bool isAll,
            int gatePos,
            int gateNeg,
            ReadOnlySpan<int> children,
            ref SolverBudget budget)
        {
            using var longClauseLease = PooledArrayLease<int>.Rent(children.Length + 1);
            var longClause = longClauseLease.Span;
            Span<int> bin = stackalloc int[2];
            if (isAll)
            {
                longClause[0] = gatePos;
                for (var i = 0; i < children.Length; i++)
                {
                    bin[0] = gateNeg;
                    bin[1] = children[i];
                    AddProblemClause(bin, ref budget);
                    longClause[i + 1] = children[i] ^ 1;
                }
            }
            else
            {
                longClause[0] = gateNeg;
                for (var i = 0; i < children.Length; i++)
                {
                    bin[0] = gatePos;
                    bin[1] = children[i] ^ 1;
                    AddProblemClause(bin, ref budget);
                    longClause[i + 1] = children[i];
                }
            }

            AddProblemClause(longClause, ref budget);
        }

        private int EncodeAtom(int arenaId, int[] resourceToSlot, ref SolverBudget budget)
        {
            var node = arenaNodes[arenaId];
            var slot = resourceToSlot[node.ResourceId];
            var domain = domains[slot];
            var cellCount = domain.CellCount;

            if (node.Kind == NodeKind.BooleanAtom)
            {
                return GetCellLiteral(slot, domain.BooleanTrueCellIndex);
            }

            var targetCell = domain.GetLiteralCellIndex(arenaLiterals[node.LiteralIndex]);
            if (node.ComparisonOp == PredicateComparisonOperator.Equal)
            {
                return targetCell < 0 ? FalseLit : GetCellLiteral(slot, targetCell);
            }

            if (node.ComparisonOp == PredicateComparisonOperator.NotEqual && (targetCell >= 0 || domain.NullCellIndex < 0))
            {
                return targetCell < 0 ? TrueLit : NegateEncoded(GetCellLiteral(slot, targetCell));
            }

            var wordCount = (cellCount + 63) >> 6;
            using var wordsLease = PooledArrayLease<ulong>.RentCleared(wordCount);
            var words = wordsLease.Span;
            var trueCount = 0;
            var singleTrueCell = -1;
            var singleFalseCell = -1;
            for (var c = 0; c < cellCount; c++)
            {
                if (EvaluateCellComparison(c, domain.NullCellIndex, node.ComparisonOp, targetCell))
                {
                    words[c >> 6] |= 1UL << (c & 63);
                    trueCount++;
                    singleTrueCell = c;
                }
                else
                {
                    singleFalseCell = c;
                }
            }

            if (trueCount == 0)
            {
                return FalseLit;
            }

            if (trueCount == cellCount)
            {
                return TrueLit;
            }

            if (trueCount == 1)
            {
                return GetCellLiteral(slot, singleTrueCell);
            }

            if (trueCount == cellCount - 1)
            {
                return NegateEncoded(GetCellLiteral(slot, singleFalseCell));
            }

            var inverted = (words[0] & 1UL) != 0;
            if (inverted)
            {
                for (var w = 0; w < wordCount; w++)
                {
                    words[w] = ~words[w];
                }

                var tailBits = cellCount & 63;
                if (tailBits != 0)
                {
                    words[wordCount - 1] &= (1UL << tailBits) - 1UL;
                }
            }

            subsetVarCache ??= new Dictionary<SubsetVarKey, int>(16);
            subsetWordPool ??= new List<ulong>(32);
            var poolStart = subsetWordPool.Count;
            var hash = unchecked((slot * 397) ^ wordCount);
            for (var w = 0; w < wordCount; w++)
            {
                subsetWordPool.Add(words[w]);
                hash = HashCode.Combine(hash, words[w]);
            }

            var key = new SubsetVarKey(slot, subsetWordPool, poolStart, wordCount, hash);
            if (subsetVarCache.TryGetValue(key, out var existingVar))
            {
                subsetWordPool.RemoveRange(poolStart, wordCount);
                return inverted ? NegLit(existingVar) : PosLit(existingVar);
            }

            var subVar = NewVar(-1, -1, initialPhase: 1);
            subsetVarCache.Add(key, subVar);
            var posSub = PosLit(subVar);
            var negSub = NegLit(subVar);
            budget.Charge(cellCount * 2L);
            Span<int> channel = stackalloc int[2];
            for (var c = 0; c < cellCount; c++)
            {
                var inCanonical = (words[c >> 6] & (1UL << (c & 63))) != 0;
                var notCellLit = NegateEncoded(GetCellLiteral(slot, c));
                channel[0] = inCanonical ? posSub : negSub;
                channel[1] = notCellLit;
                AddProblemClause(channel, ref budget);
            }

            return inverted ? negSub : posSub;
        }

        private void AssertEncodedLiteral(int lit, ref SolverBudget budget)
        {
            if (unsatAtZero || lit == TrueLit)
            {
                return;
            }

            if (lit == FalseLit)
            {
                unsatAtZero = true;
                return;
            }

            var val = LitValue(lit);
            if (val == -1)
            {
                unsatAtZero = true;
                return;
            }

            if (val == 0)
            {
                Enqueue(lit, ReasonUnit, ref budget);
            }
        }

        private void AddProblemClause(Span<int> rawLits, ref SolverBudget budget)
        {
            if (unsatAtZero)
            {
                return;
            }

            var write = 0;
            for (var i = 0; i < rawLits.Length; i++)
            {
                var lit = rawLits[i];
                if (lit == TrueLit)
                {
                    return;
                }

                if (lit == FalseLit)
                {
                    continue;
                }

                var val = LitValue(lit);
                if (val == 1)
                {
                    return;
                }

                if (val == -1)
                {
                    continue;
                }

                rawLits[write++] = lit;
            }

            if (write == 0)
            {
                unsatAtZero = true;
                return;
            }

            if (write > 1 && !TryDeduplicateClauseLiterals(rawLits, ref write))
            {
                return;
            }

            if (write == 1)
            {
                Enqueue(rawLits[0], ReasonUnit, ref budget);
                if (!Propagate(ref budget, out _))
                {
                    unsatAtZero = true;
                }

                return;
            }

            problemClauseCount++;
            for (var i = 0; i < write; i++)
            {
                activities[rawLits[i] >> 1] += 1.0;
            }

            if (write == 2)
            {
                var a = rawLits[0];
                var b = rawLits[1];
                binaryWatches[a ^ 1].Add(b);
                binaryWatches[b ^ 1].Add(a);
                return;
            }

            var cref = AllocateClause(rawLits.Slice(0, write), isLearned: false, lbd: 0);
            longWatches[rawLits[0]].Add(cref, rawLits[1]);
            longWatches[rawLits[1]].Add(cref, rawLits[0]);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool TryDeduplicateClauseLiterals(Span<int> rawLits, ref int write)
        {
            var slice = rawLits.Slice(0, write);
            slice.Sort();
            var unique = 1;
            for (var i = 1; i < slice.Length; i++)
            {
                if (slice[i] == (slice[unique - 1] ^ 1))
                {
                    return false;
                }

                if (slice[i] == slice[unique - 1])
                {
                    continue;
                }

                slice[unique++] = slice[i];
            }

            write = unique;
            return true;
        }

        private int AllocateClause(ReadOnlySpan<int> lits, bool isLearned, int lbd)
        {
            var wordsNeeded = 2 + lits.Length;
            if (clauseArenaSize + wordsNeeded > clauseArena.Length)
            {
                var nextLen = Math.Max(clauseArena.Length * 2, clauseArenaSize + wordsNeeded + 64);
                Array.Resize(ref clauseArena, nextLen);
            }

            var cref = clauseArenaSize;
            clauseArenaSize += wordsNeeded;
            clauseArena[cref] = (lits.Length << 2) | (isLearned ? 1 : 0);
            clauseArena[cref + 1] = lbd;
            lits.CopyTo(clauseArena.AsSpan(cref + 2, lits.Length));
            return cref;
        }

        private void PushDecisionLevel()
        {
            trailLim[decisionLevel++] = trailSize;
        }

        private void Enqueue(int lit, int reasonCode, ref SolverBudget budget)
        {
            var v = lit >> 1;
            assigns[v] = (lit & 1) == 0 ? (sbyte)1 : (sbyte)-1;
            levels[v] = decisionLevel;
            reasons[v] = reasonCode;
            trail[trailSize++] = lit;

            var slot = varDomainSlots[v];
            if (slot >= 0)
            {
                var mode = domainModes[slot];
                if (mode == 2)
                {
                    var cell = (lit & 1) == 0 ? 1 : 0;
                    assignedDomainCells[slot] = cell;
                    budget.Charge(domains[slot].GetCellKeyWeight(cell) + SearchKeyOverhead);
                }
                else if (mode == 3 && (lit & 1) == 0)
                {
                    var cell = varCellIndexes[v];
                    assignedDomainCells[slot] = cell;
                    budget.Charge(domains[slot].GetCellKeyWeight(cell) + SearchKeyOverhead);
                }
            }
            else
            {
                budget.Charge(4);
            }
        }

        private bool Propagate(ref SolverBudget budget, out SolverConflict conflict)
        {
            while (true)
            {
                while (bhead < trailSize)
                {
                    var bp = trail[bhead++];
                    if (!PropagateTheoryAndBinary(bp, ref budget, out conflict))
                    {
                        return false;
                    }
                }

                if (qhead >= trailSize)
                {
                    conflict = default;
                    return true;
                }

                var p = trail[qhead++];
                if (!PropagateLongWatches(p, ref budget, out conflict))
                {
                    return false;
                }
            }
        }

        private bool PropagateTheoryAndBinary(int p, ref SolverBudget budget, out SolverConflict conflict)
        {
            var pv = p >> 1;
            var slot = varDomainSlots[pv];
            if (slot >= 0 && (p & 1) == 0 && domainModes[slot] == 3)
            {
                if (!PropagateDomainExclusion(p, pv, slot, ref budget, out conflict))
                {
                    return false;
                }
            }

            ref var binList = ref binaryWatches[p];
            var count = binList.Count;
            if (count > 0 && binList.Items is { } items)
            {
                if (!PropagateBinaryWatches(p, items, count, ref budget, out conflict))
                {
                    return false;
                }
            }

            conflict = default;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool PropagateDomainExclusion(
            int p,
            int pv,
            int slot,
            ref SolverBudget budget,
            out SolverConflict conflict)
        {
            var chosenCell = varCellIndexes[pv];
            var firstVar = domainFirstVars[slot];
            var cellCount = domains[slot].CellCount;
            var negChosen = p ^ 1;
            var encodedReason = EncodeBinaryReason(negChosen);
            budget.Charge(cellCount * 2L);
            for (var c = 0; c < cellCount; c++)
            {
                if (c == chosenCell)
                {
                    continue;
                }

                var negOther = NegLit(firstVar + c);
                var val = LitValue(negOther);
                if (val == -1)
                {
                    conflict = SolverConflict.Binary(negChosen, negOther);
                    return false;
                }

                if (val == 0)
                {
                    Enqueue(negOther, encodedReason, ref budget);
                }
            }

            conflict = default;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool PropagateBinaryWatches(
            int p,
            int[] items,
            int count,
            ref SolverBudget budget,
            out SolverConflict conflict)
        {
            var negP = p ^ 1;
            var binReason = EncodeBinaryReason(negP);
            budget.Charge(count * 2L);
            for (var i = 0; i < count; i++)
            {
                var implied = items[i];
                var val = LitValue(implied);
                if (val == -1)
                {
                    conflict = SolverConflict.Binary(negP, implied);
                    return false;
                }

                if (val == 0)
                {
                    Enqueue(implied, binReason, ref budget);
                }
            }

            conflict = default;
            return true;
        }

        /// <summary>Propagates long watches; <c>count &gt; 0</c> guarantees <c>watchList.Crefs</c> and <c>watchList.Blockers</c> are allocated.</summary>
        private bool PropagateLongWatches(int p, ref SolverBudget budget, out SolverConflict conflict)
        {
            var falseLit = p ^ 1;
            ref var watchList = ref longWatches[falseLit];
            var count = watchList.Count;
            if (count == 0 || watchList.Crefs is not { } crefs || watchList.Blockers is not { } blockers)
            {
                conflict = default;
                return true;
            }

            var i = 0;
            var j = 0;
            while (i < count)
            {
                var blocker = blockers[i];
                if (LitValue(blocker) == 1)
                {
                    crefs[j] = crefs[i];
                    blockers[j] = blocker;
                    j++;
                    i++;
                    continue;
                }

                var cref = crefs[i];
                i++;
                budget.Charge(4);

                if ((clauseArena[cref] & 2) != 0)
                {
                    continue;
                }

                if (clauseArena[cref + 2] == falseLit)
                {
                    clauseArena[cref + 2] = clauseArena[cref + 3];
                    clauseArena[cref + 3] = falseLit;
                }

                var first = clauseArena[cref + 2];
                if (first != blocker && LitValue(first) == 1)
                {
                    crefs[j] = cref;
                    blockers[j] = first;
                    j++;
                    continue;
                }

                var len = clauseArena[cref] >> 2;
                if (TryMoveWatchedLiteral(cref, first, falseLit, cref + 2 + len))
                {
                    continue;
                }

                crefs[j] = cref;
                blockers[j] = first;
                j++;

                if (LitValue(first) == -1)
                {
                    conflict = CopyRemainingWatchesOnConflict(ref watchList, crefs, blockers, i, j, count, cref);
                    return false;
                }

                Enqueue(first, cref, ref budget);
            }

            watchList.Count = j;
            conflict = default;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryMoveWatchedLiteral(int cref, int first, int falseLit, int end)
        {
            for (var k = cref + 4; k < end; k++)
            {
                var cand = clauseArena[k];
                if (LitValue(cand) == -1)
                {
                    continue;
                }

                clauseArena[cref + 3] = cand;
                clauseArena[k] = falseLit;
                longWatches[cand].Add(cref, first);
                return true;
            }

            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static SolverConflict CopyRemainingWatchesOnConflict(
            ref WatcherList watchList,
            int[] crefs,
            int[] blockers,
            int i,
            int j,
            int count,
            int cref)
        {
            while (i < count)
            {
                crefs[j] = crefs[i];
                blockers[j] = blockers[i];
                j++;
                i++;
            }

            watchList.Count = j;
            return SolverConflict.Clause(cref);
        }

        private void AnalyzeConflictAndBackjump(SolverConflict conflict, ref SolverBudget budget)
        {
            var stamp = NextStamp();
            learnedBuffer.Clear();
            learnedBuffer.Add(0);
            var pathCount = 0;

#if NET11_0_OR_GREATER
            switch (conflict)
            {
                case BinaryConflict(var litA, var litB):
                    SeedConflictLiteral(litA, stamp, ref pathCount);
                    SeedConflictLiteral(litB, stamp, ref pathCount);
                    budget.Charge(SearchKeyOverhead + 16);
                    break;
                case ClauseConflict(var cref):
                    var len = clauseArena[cref] >> 2;
                    budget.Charge(SearchKeyOverhead + (len * 8L));
                    for (var i = 0; i < len; i++)
                    {
                        SeedConflictLiteral(clauseArena[cref + 2 + i], stamp, ref pathCount);
                    }

                    break;
            }
#else
            if (conflict.IsBinary)
            {
                SeedConflictLiteral(conflict.LitA, stamp, ref pathCount);
                SeedConflictLiteral(conflict.LitB, stamp, ref pathCount);
                budget.Charge(SearchKeyOverhead + 16);
            }
            else
            {
                var cref = conflict.Cref;
                var len = clauseArena[cref] >> 2;
                budget.Charge(SearchKeyOverhead + (len * 8L));
                for (var i = 0; i < len; i++)
                {
                    SeedConflictLiteral(clauseArena[cref + 2 + i], stamp, ref pathCount);
                }
            }
#endif

            var idx = trailSize - 1;
            int uipLit;
            while (true)
            {
                while (seenStamps[trail[idx] >> 1] != stamp)
                {
                    idx--;
                }

                uipLit = trail[idx--];
                var v = uipLit >> 1;
                seenStamps[v] = 0;
                pathCount--;
                if (pathCount == 0)
                {
                    break;
                }

                var r = reasons[v];
                if (r <= BinaryReasonBase)
                {
                    budget.Charge(6);
                    SeedConflictLiteral(DecodeBinaryReason(r), stamp, ref pathCount);
                }
                else if (r >= 0)
                {
                    SeedClauseReasonLiterals(r, v, stamp, ref pathCount, ref budget);
                }
            }

            var assertingLit = uipLit ^ 1;
            learnedBuffer[0] = assertingLit;

            if (learnedBuffer.Count == 1)
            {
                BacktrackTo(0);
                Enqueue(assertingLit, ReasonUnit, ref budget);
                return;
            }

            var maxIdx = 1;
            var btLevel = levels[learnedBuffer[1] >> 1];
            for (var i = 2; i < learnedBuffer.Count; i++)
            {
                var lvl = levels[learnedBuffer[i] >> 1];
                if (lvl <= btLevel)
                {
                    continue;
                }

                btLevel = lvl;
                maxIdx = i;
            }

            if (maxIdx != 1)
            {
                (learnedBuffer[1], learnedBuffer[maxIdx]) = (learnedBuffer[maxIdx], learnedBuffer[1]);
            }

            if (learnedBuffer.Count == 2)
            {
                var a = learnedBuffer[0];
                var b = learnedBuffer[1];
                binaryWatches[a ^ 1].Add(b);
                binaryWatches[b ^ 1].Add(a);
                BacktrackTo(btLevel);
                Enqueue(a, EncodeBinaryReason(b), ref budget);
                return;
            }

            var lbd = ComputeLbd(learnedBuffer);
            using var rentedLease = PooledArrayLease<int>.Rent(learnedBuffer.Count);
            learnedBuffer.CopyTo(rentedLease.RawArray);
            var learnedCref = AllocateClause(rentedLease.Span, isLearned: true, lbd);

            learnedCrefs.Add(learnedCref);
            longWatches[learnedBuffer[0]].Add(learnedCref, learnedBuffer[1]);
            longWatches[learnedBuffer[1]].Add(learnedCref, learnedBuffer[0]);
            BacktrackTo(btLevel);
            Enqueue(learnedBuffer[0], learnedCref, ref budget);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SeedClauseReasonLiterals(
            int r,
            int excludedVar,
            int stamp,
            ref int pathCount,
            ref SolverBudget budget)
        {
            var rLen = clauseArena[r] >> 2;
            budget.Charge(4 + (rLen * 4L));
            for (var k = 0; k < rLen; k++)
            {
                var q = clauseArena[r + 2 + k];
                if ((q >> 1) != excludedVar)
                {
                    SeedConflictLiteral(q, stamp, ref pathCount);
                }
            }
        }

        private void SeedConflictLiteral(int q, int stamp, ref int pathCount)
        {
            var v = q >> 1;
            var lvl = levels[v];
            if (lvl == 0 || seenStamps[v] == stamp)
            {
                return;
            }

            seenStamps[v] = stamp;
            BumpVarActivity(v);
            if (lvl == decisionLevel)
            {
                pathCount++;
            }
            else
            {
                learnedBuffer.Add(q);
            }
        }

        private int ComputeLbd(List<int> lits)
        {
            var stamp = NextStamp();
            var lbd = 0;
            for (var i = 0; i < lits.Count; i++)
            {
                var lvl = levels[lits[i] >> 1];
                if (lvl >= seenStamps.Length || seenStamps[lvl] == stamp)
                {
                    continue;
                }

                seenStamps[lvl] = stamp;
                lbd++;
            }

            return lbd;
        }

        private int NextStamp()
        {
            if (++currentStamp == int.MaxValue)
            {
                Array.Clear(seenStamps, 0, seenStamps.Length);
                currentStamp = 1;
            }

            return currentStamp;
        }

        private void BacktrackTo(int targetLevel)
        {
            if (decisionLevel <= targetLevel)
            {
                return;
            }

            var stop = trailLim[targetLevel];
            for (var t = trailSize - 1; t >= stop; t--)
            {
                var lit = trail[t];
                var v = lit >> 1;
                var slot = varDomainSlots[v];
                if (slot < 0)
                {
                    savedPhases[v] = assigns[v];
                }
                else if (domainModes[slot] == 2)
                {
                    savedPhases[v] = assigns[v];
                    assignedDomainCells[slot] = -1;
                }
                else if ((lit & 1) == 0)
                {
                    assignedDomainCells[slot] = -1;
                }

                assigns[v] = 0;
                reasons[v] = ReasonNone;
                HeapInsert(v);
            }

            trailSize = stop;
            qhead = stop;
            bhead = stop;
            decisionLevel = targetLevel;
        }

        private int PickBranchLiteral()
        {
            while (heapSize > 0)
            {
                var v = HeapPopMax();
                if (assigns[v] != 0)
                {
                    continue;
                }

                var slot = varDomainSlots[v];
                if (slot >= 0 && domainModes[slot] == 3)
                {
                    return PosLit(v);
                }

                return savedPhases[v] >= 0 ? PosLit(v) : NegLit(v);
            }

            return -1;
        }

        private int[] ExtractWitnessCells()
        {
            var result = new int[domains.Length];
            for (var d = 0; d < domains.Length; d++)
            {
                result[d] = ResolveDomainWitnessCell(d);
            }

            return result;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int ResolveDomainWitnessCell(int d)
        {
            var mode = domainModes[d];
            if (mode == 1)
            {
                return 0;
            }

            if (mode == 2)
            {
                var v = domainFirstVars[d];
                return assigns[v] > 0 ? 1 : 0;
            }

            var cell = assignedDomainCells[d];
            if (cell >= 0)
            {
                return cell;
            }

            var first = domainFirstVars[d];
            var count = domains[d].CellCount;
            for (var c = 0; c < count; c++)
            {
                if (assigns[first + c] >= 0)
                {
                    return c;
                }
            }

            return cell;
        }

        private void ReduceLearnedDatabase()
        {
            learnedCrefs.Sort((a, b) => clauseArena[a + 1].CompareTo(clauseArena[b + 1]));
            var keepLimit = learnedCrefs.Count / 2;
            var write = 0;
            for (var i = 0; i < learnedCrefs.Count; i++)
            {
                var cref = learnedCrefs[i];
                var lbd = clauseArena[cref + 1];
                if (i < keepLimit || lbd <= 2 || IsClauseLocked(cref))
                {
                    learnedCrefs[write++] = cref;
                }
                else
                {
                    clauseArena[cref] |= 2;
                }
            }

            if (write < learnedCrefs.Count)
            {
                learnedCrefs.RemoveRange(write, learnedCrefs.Count - write);
            }

            maxLearnedClauses = (int)(maxLearnedClauses * 1.15) + 32;
        }

        private bool IsClauseLocked(int cref)
        {
            var w0 = clauseArena[cref + 2];
            if (LitValue(w0) == 1 && reasons[w0 >> 1] == cref)
            {
                return true;
            }

            var w1 = clauseArena[cref + 3];
            return LitValue(w1) == 1 && reasons[w1 >> 1] == cref;
        }

        private void BumpVarActivity(int v)
        {
            var next = activities[v] + varInc;
            activities[v] = next;
            if (next > 1e100)
            {
                for (var i = 0; i < varCount; i++)
                {
                    activities[i] *= 1e-100;
                }

                varInc *= 1e-100;
            }

            if (heapPos[v] >= 0)
            {
                HeapSiftUp(heapPos[v]);
            }
        }

        private void DecayVarActivity()
        {
            varInc /= VarDecay;
        }

        private bool HasHigherPriority(int varA, int varB)
        {
            var actA = activities[varA];
            var actB = activities[varB];
            return actA > actB || (actA == actB && varA < varB);
        }

        private void BuildOrderHeap()
        {
            heapSize = 0;
            for (var v = 0; v < varCount; v++)
            {
                if (assigns[v] == 0)
                {
                    var idx = heapSize++;
                    heap[idx] = v;
                    heapPos[v] = idx;
                }
                else
                {
                    heapPos[v] = -1;
                }
            }

            for (var i = (heapSize / 2) - 1; i >= 0; i--)
            {
                HeapSiftDown(i);
            }
        }

        private void HeapInsert(int v)
        {
            if (heapPos[v] >= 0)
            {
                return;
            }

            var idx = heapSize++;
            heap[idx] = v;
            heapPos[v] = idx;
            HeapSiftUp(idx);
        }

        private int HeapPopMax()
        {
            var top = heap[0];
            heapPos[top] = -1;
            heapSize--;
            if (heapSize > 0)
            {
                var last = heap[heapSize];
                heap[0] = last;
                heapPos[last] = 0;
                HeapSiftDown(0);
            }

            return top;
        }

        private void HeapSiftUp(int idx)
        {
            var v = heap[idx];
            while (idx > 0)
            {
                var parent = (idx - 1) >> 1;
                var pv = heap[parent];
                if (!HasHigherPriority(v, pv))
                {
                    break;
                }

                heap[idx] = pv;
                heapPos[pv] = idx;
                idx = parent;
            }

            heap[idx] = v;
            heapPos[v] = idx;
        }

        private void HeapSiftDown(int idx)
        {
            var v = heap[idx];
            while (true)
            {
                var left = (idx << 1) + 1;
                if (left >= heapSize)
                {
                    break;
                }

                var right = left + 1;
                var bestChild = right < heapSize && HasHigherPriority(heap[right], heap[left])
                    ? right
                    : left;
                var cv = heap[bestChild];
                if (!HasHigherPriority(cv, v))
                {
                    break;
                }

                heap[idx] = cv;
                heapPos[cv] = idx;
                idx = bestChild;
            }

            heap[idx] = v;
            heapPos[v] = idx;
        }
    }

#if NET11_0_OR_GREATER
    private readonly record struct ClauseConflict(int Cref);

    private readonly record struct BinaryConflict(int LitA, int LitB);

    [Union]
    private readonly struct SolverConflict
    {
        private readonly bool isBinary;
        private readonly int first;
        private readonly int second;

        public SolverConflict(ClauseConflict value)
        {
            isBinary = false;
            first = value.Cref;
            second = 0;
        }

        public SolverConflict(BinaryConflict value)
        {
            isBinary = true;
            first = value.LitA;
            second = value.LitB;
        }

        public object Value => isBinary
            ? new BinaryConflict(first, second)
            : new ClauseConflict(first);

        public bool HasValue => true;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out ClauseConflict value)
        {
            if (!isBinary)
            {
                value = new ClauseConflict(first);
                return true;
            }

            value = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out BinaryConflict value)
        {
            if (isBinary)
            {
                value = new BinaryConflict(first, second);
                return true;
            }

            value = default;
            return false;
        }

        internal static SolverConflict Clause(int cref) => new(new ClauseConflict(cref));

        internal static SolverConflict Binary(int litA, int litB) => new(new BinaryConflict(litA, litB));
    }
#else
    private readonly struct SolverConflict
    {
        private SolverConflict(bool isBinary, int cref, int litA, int litB)
        {
            IsBinary = isBinary;
            Cref = cref;
            LitA = litA;
            LitB = litB;
        }

        internal bool IsBinary { get; }

        internal int Cref { get; }

        internal int LitA { get; }

        internal int LitB { get; }

        internal static SolverConflict Clause(int cref) => new(isBinary: false, cref, -1, -1);

        internal static SolverConflict Binary(int litA, int litB) => new(isBinary: true, -1, litA, litB);
    }
#endif

    private struct WatcherList
    {
        internal int[]? Crefs;
        internal int[]? Blockers;
        internal int Count;

        // Crefs and Blockers are allocated and resized together, so a live Crefs always has a matching Blockers array.
        internal void Add(int cref, int blocker)
        {
            if (Crefs is null)
            {
                Crefs = new int[4];
                Blockers = new int[4];
            }
            else if (Count == Crefs.Length)
            {
                var next = Crefs.Length * 2;
                Array.Resize(ref Crefs, next);
                Array.Resize(ref Blockers, next);
            }

            Crefs[Count] = cref;
            Blockers![Count] = blocker;
            Count++;
        }
    }

    private struct IntList
    {
        internal int[]? Items;
        internal int Count;

        internal void Add(int item)
        {
            if (Items is null)
            {
                Items = new int[4];
            }
            else if (Count == Items.Length)
            {
                Array.Resize(ref Items, Items.Length * 2);
            }

            Items[Count++] = item;
        }
    }

    private readonly struct SubsetVarKey : IEquatable<SubsetVarKey>
    {
        private readonly List<ulong> pool;

        internal SubsetVarKey(int domainSlot, List<ulong> pool, int start, int length, int hash)
        {
            DomainSlot = domainSlot;
            this.pool = pool;
            Start = start;
            Length = length;
            Hash = hash;
        }

        internal int DomainSlot { get; }

        internal int Start { get; }

        internal int Length { get; }

        internal int Hash { get; }

        public bool Equals(SubsetVarKey other)
        {
            if (Hash != other.Hash || DomainSlot != other.DomainSlot || Length != other.Length)
            {
                return false;
            }

            for (var i = 0; i < Length; i++)
            {
                if (pool[Start + i] != other.pool[other.Start + i])
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => obj is SubsetVarKey other && Equals(other);

        public override int GetHashCode() => Hash;
    }

    private readonly struct DomainCacheKey : IEquatable<DomainCacheKey>
    {
        private readonly List<int> pool;

        internal DomainCacheKey(int resourceId, List<int> pool, int start, int count, int hash)
        {
            ResourceId = resourceId;
            this.pool = pool;
            Start = start;
            Count = count;
            Hash = hash;
        }

        internal int ResourceId { get; }

        internal int Start { get; }

        internal int Count { get; }

        internal int Hash { get; }

        public bool Equals(DomainCacheKey other)
        {
            if (Hash != other.Hash || ResourceId != other.ResourceId || Count != other.Count)
            {
                return false;
            }

            for (var i = 0; i < Count; i++)
            {
                if (pool[Start + i] != other.pool[other.Start + i])
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => obj is DomainCacheKey other && Equals(other);

        public override int GetHashCode() => Hash;
    }
}
