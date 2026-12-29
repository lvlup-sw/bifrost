// =============================================================================
// <copyright file="RankFusionDistributionBasedTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

using Bifrost.Ontology.Retrieval;

namespace Bifrost.Ontology.Tests.Retrieval;

/// <summary>
/// PR-B Tasks 18 and 19: <see cref="RankFusion.DistributionBased"/> Qdrant parity
/// + edge cases.
/// </summary>
public sealed class RankFusionDistributionBasedTests
{
    private const double ParityTolerance = 1e-9;
    private const double EdgeTolerance = 1e-9;

    private static readonly string OraclePath = Path.Combine(
        AppContext.BaseDirectory, "Retrieval", "Fixtures", "qdrant-dbsf-oracle.json");

    private sealed record OracleScored(string DocumentId, double Score);
    private sealed record OracleExpected(string DocumentId, double FusedScore, int Rank);
    private sealed record OracleQuery(
        string QueryId,
        string Description,
        IReadOnlyList<IReadOnlyList<OracleScored>> Lists,
        IReadOnlyList<double>? Weights,
        int TopK,
        IReadOnlyList<OracleExpected> ExpectedFused);

    private static IReadOnlyList<OracleQuery> LoadOracle()
    {
        using var stream = File.OpenRead(OraclePath);
        using var doc = JsonDocument.Parse(stream);
        var queries = doc.RootElement.GetProperty("queries");
        var results = new List<OracleQuery>();
        foreach (var q in queries.EnumerateArray())
        {
            ProcessGetProperty(results, q);
        }

        return results;

        static void ProcessGetProperty(List<OracleQuery> results, JsonElement q)
        {
            var lists = new List<IReadOnlyList<OracleScored>>();
            foreach (var lst in q.GetProperty("lists").EnumerateArray())
            {
                var items = new List<OracleScored>();
                foreach (var item in lst.EnumerateArray())
                {
                    items.Add(new OracleScored(
                        item.GetProperty("document_id").GetString()!,
                        item.GetProperty("score").GetDouble()));
                }

                lists.Add(items);
            }

            IReadOnlyList<double>? weights = null;
            var weightsEl = q.GetProperty("weights");
            if (weightsEl.ValueKind == JsonValueKind.Array)
            {
                weights = weightsEl.EnumerateArray().Select(e => e.GetDouble()).ToList();
            }

            var expected = new List<OracleExpected>();
            foreach (var ex in q.GetProperty("expected_fused").EnumerateArray())
            {
                expected.Add(new OracleExpected(
                    ex.GetProperty("document_id").GetString()!,
                    ex.GetProperty("fused_score").GetDouble(),
                    ex.GetProperty("rank").GetInt32()));
            }

            results.Add(new OracleQuery(
                q.GetProperty("query_id").GetString()!,
                q.GetProperty("description").GetString()!,
                lists,
                weights,
                q.GetProperty("top_k").GetInt32(),
                expected));
        }
    }

    private static IReadOnlyList<ScoredCandidate> ToCandidates(IReadOnlyList<OracleScored> scores) =>
        scores.Select(static score => new ScoredCandidate(score.DocumentId, score.Score)).ToList();

    // Same length.
    //
    // Per-doc score within tolerance + identical ordering + rank.
    [Test]
    public async Task DistributionBased_AgainstQdrantOracle_AllQueriesMatch_Within1eMinus9()
    {
        var oracle = LoadOracle();
        await Assert.That(oracle.Count).IsEqualTo(6);

        foreach (var query in oracle)
        {
            var lists = query.Lists.Select(ToCandidates).ToList();

            var actual = RankFusion.DistributionBased(
                lists,
                weights: query.Weights,
                topK: query.TopK);

            await Assert.That(actual.Count)
                .IsEqualTo(query.ExpectedFused.Count);

            for (int i = 0; i < actual.Count; i++)
            {
                var e = query.ExpectedFused[i];
                var a = actual[i];
                await Assert.That(a.DocumentId).IsEqualTo(e.DocumentId);
                await Assert.That(a.Rank).IsEqualTo(e.Rank);
                await Assert.That(Math.Abs(a.FusedScore - e.FusedScore))
                    .IsLessThanOrEqualTo(ParityTolerance);
            }
        }
    }

    // ---------------------------------------------------------------------
    // PR-B Task 19: edge cases
    // ---------------------------------------------------------------------

    [Test]
    public async Task DistributionBased_EmptyInput_ReturnsEmptyList()
    {
        var actual = RankFusion.DistributionBased(
            Array.Empty<IReadOnlyList<ScoredCandidate>>(),
            weights: null,
            topK: 10);
        await Assert.That(actual.Count).IsEqualTo(0);
    }

    [Test]
    public async Task DistributionBased_SingleElementList_NormalizesToHalf()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[] { new ScoredCandidate("X", 99.0) },
        };
        var actual = RankFusion.DistributionBased(lists, weights: null, topK: 10);
        await Assert.That(actual.Count).IsEqualTo(1);
        await Assert.That(actual[0].DocumentId).IsEqualTo("X");
        await Assert.That(Math.Abs(actual[0].FusedScore - 0.5)).IsLessThanOrEqualTo(EdgeTolerance);
    }

    [Test]
    public async Task DistributionBased_ZeroVarianceList_AllElementsNormalizeToHalf()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[]
            {
                new ScoredCandidate("A", 5.0),
                new ScoredCandidate("B", 5.0),
                new ScoredCandidate("C", 5.0),
            },
        };
        var actual = RankFusion.DistributionBased(lists, weights: null, topK: 10);
        await Assert.That(actual.Count).IsEqualTo(3);
        foreach (var fused in actual)
        {
            await Assert.That(Math.Abs(fused.FusedScore - 0.5)).IsLessThanOrEqualTo(EdgeTolerance);
        }
    }

    // Mean = 0, sigma = sqrt(2/3) ≈ 0.8165, low = -2.449, high = +2.449,
    // so all scores lie in [low, high] and normalize linearly.
    // Highest score "A" should be greater than B, then C.
    [Test]
    public async Task DistributionBased_MixedPositiveAndNegativeScores_NormalizesCorrectly()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[]
            {
                new ScoredCandidate("A", 1.0),
                new ScoredCandidate("B", 0.0),
                new ScoredCandidate("C", -1.0),
            },
        };
        var actual = RankFusion.DistributionBased(lists, weights: null, topK: 10);
        await Assert.That(actual.Count).IsEqualTo(3);
        await Assert.That(actual[0].DocumentId).IsEqualTo("A");
        await Assert.That(actual[1].DocumentId).IsEqualTo("B");
        await Assert.That(actual[2].DocumentId).IsEqualTo("C");
        await Assert.That(actual[0].FusedScore).IsGreaterThan(actual[1].FusedScore);
        await Assert.That(actual[1].FusedScore).IsGreaterThan(actual[2].FusedScore);
    }

    // Same data as the oracle's q4-outlier-heavy. The earlier version of
    // this test compared DBSF to a hand-rolled min-max baseline, claiming
    // DBSF "clamps the outlier" — that was true of the prior in-house
    // implementation but is NOT true of qdrant's DBSF (no clamping).
    // After the 2026-05-16 reconciliation (issue #79) this test instead
    // asserts the deterministic ordering and the documented top-doc
    // score, both sourced from the q4 oracle entry. The full per-doc
    // parity check lives in DistributionBased_AgainstQdrantOracle_*.
    //
    // outlier — no clamping
    //
    // d-A from oracle q4-outlier-heavy (qdrant 1.12.1 output).
    [Test]
    public async Task DistributionBased_OutlierPath_MatchesOracleFixture()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[]
            {
                new ScoredCandidate("d-A", 1.0),
                new ScoredCandidate("d-B", 0.8),
                new ScoredCandidate("d-C", 0.6),
                new ScoredCandidate("d-D", 0.4),
            },
            new[]
            {
                new ScoredCandidate("d-A", 100.0),
                new ScoredCandidate("d-B", 2.0),
                new ScoredCandidate("d-C", 1.5),
                new ScoredCandidate("d-D", 1.0),
            },
        };

        var dbsf = RankFusion.DistributionBased(lists, weights: null, topK: 10);

        await Assert.That(dbsf.Count).IsEqualTo(4);
        await Assert.That(dbsf[0].DocumentId).IsEqualTo("d-A");
        await Assert.That(dbsf[1].DocumentId).IsEqualTo("d-B");
        await Assert.That(dbsf[2].DocumentId).IsEqualTo("d-C");
        await Assert.That(dbsf[3].DocumentId).IsEqualTo("d-D");

        const double ExpectedTopScore = 1.4436405786799975;
        await Assert.That(Math.Abs(dbsf[0].FusedScore - ExpectedTopScore))
            .IsLessThanOrEqualTo(EdgeTolerance);
    }

    [Test]
    public async Task DistributionBased_WeightsLengthMismatch_ThrowsArgumentException()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[] { new ScoredCandidate("A", 1.0), new ScoredCandidate("B", 0.5) },
            new[] { new ScoredCandidate("A", 0.9) },
        };
        await Assert.That(() => RankFusion.DistributionBased(lists, weights: new[] { 1.0 }, topK: 10))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task DistributionBased_NegativeWeight_ThrowsArgumentException()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[] { new ScoredCandidate("A", 1.0), new ScoredCandidate("B", 0.5) },
            new[] { new ScoredCandidate("A", 0.9), new ScoredCandidate("B", 0.4) },
        };
        await Assert.That(() => RankFusion.DistributionBased(lists, weights: new[] { 1.0, -0.5 }, topK: 10))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task DistributionBased_TopKZero_ReturnsEmptyList()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[] { new ScoredCandidate("A", 1.0), new ScoredCandidate("B", 0.5) },
        };
        var actual = RankFusion.DistributionBased(lists, weights: null, topK: 0);
        await Assert.That(actual.Count).IsEqualTo(0);
    }

    [Test]
    public async Task DistributionBased_NaNWeight_ThrowsArgumentException()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[] { new ScoredCandidate("A", 1.0), new ScoredCandidate("B", 0.5) },
        };
        await Assert.That(() => RankFusion.DistributionBased(lists, weights: new[] { double.NaN }, topK: 5))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task DistributionBased_PositiveInfinityWeight_ThrowsArgumentException()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[] { new ScoredCandidate("A", 1.0), new ScoredCandidate("B", 0.5) },
        };
        await Assert.That(() => RankFusion.DistributionBased(lists, weights: new[] { double.PositiveInfinity }, topK: 5))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task DistributionBased_ExtremeFiniteScores_RescalesWithoutOverflowOrNaN()
    {
        var extremeSpanList = new[]
        {
            new ScoredCandidate("E-High", 1e200),
            new ScoredCandidate("E-Low", -1e200),
        };
        var finiteList = new[]
        {
            new ScoredCandidate("F-1", 10.0),
            new ScoredCandidate("F-2", 5.0),
            new ScoredCandidate("F-3", 1.0),
        };

        var smallTopK = RankFusion.DistributionBased(
            new IReadOnlyList<ScoredCandidate>[] { extremeSpanList, finiteList },
            weights: null,
            topK: 2);
        var fullTopK = RankFusion.DistributionBased(
            new IReadOnlyList<ScoredCandidate>[] { extremeSpanList, finiteList },
            weights: null,
            topK: 10);

        await Assert.That(smallTopK.Count).IsEqualTo(2);
        await Assert.That(fullTopK.Count).IsEqualTo(5);
        await Assert.That(smallTopK[0].DocumentId).IsEqualTo(fullTopK[0].DocumentId);
        await Assert.That(smallTopK[1].DocumentId).IsEqualTo(fullTopK[1].DocumentId);
        foreach (var item in fullTopK)
        {
            await Assert.That(double.IsFinite(item.FusedScore)).IsTrue();
        }

        var nonSpanExtreme = new NonContiguousReadOnlyList<ScoredCandidate>(
        [
            new ScoredCandidate("Max-Pos", double.MaxValue),
            new ScoredCandidate("Max-Neg", -double.MaxValue),
        ]);
        var nonSpanResult = RankFusion.DistributionBased(
            new IReadOnlyList<ScoredCandidate>[] { nonSpanExtreme, finiteList },
            weights: null,
            topK: 3);

        await Assert.That(nonSpanResult.Count).IsEqualTo(3);
        foreach (var item in nonSpanResult)
        {
            await Assert.That(double.IsFinite(item.FusedScore)).IsTrue();
        }
    }

    [Test]
    public async Task DistributionBased_ExtremeEqualScores_ZeroVarianceNormalizesToHalf()
    {
        var lists = new IReadOnlyList<ScoredCandidate>[]
        {
            new[]
            {
                new ScoredCandidate("A", double.MaxValue),
                new ScoredCandidate("B", double.MaxValue),
            },
        };

        var actual = RankFusion.DistributionBased(lists, weights: null, topK: 5);

        await Assert.That(actual.Count).IsEqualTo(2);
        await Assert.That(Math.Abs(actual[0].FusedScore - 0.5)).IsLessThanOrEqualTo(EdgeTolerance);
        await Assert.That(Math.Abs(actual[1].FusedScore - 0.5)).IsLessThanOrEqualTo(EdgeTolerance);
    }

    private sealed class NonContiguousReadOnlyList<T>(IReadOnlyList<T> inner) : IReadOnlyList<T>
    {
        public int Count => inner.Count;

        public T this[int index] => inner[index];

        public IEnumerator<T> GetEnumerator() => inner.GetEnumerator();

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => inner.GetEnumerator();
    }
}
