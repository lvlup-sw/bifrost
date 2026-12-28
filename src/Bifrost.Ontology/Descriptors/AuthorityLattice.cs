using System.Collections.Frozen;
using System.Collections.Immutable;

namespace Bifrost.Ontology.Descriptors;

/// <summary>
/// Evaluates the product order declared by a domain's authority axes and literals.
/// </summary>
public sealed class AuthorityLattice
{
    private readonly FrozenDictionary<string, FrozenDictionary<string, int>> _ranks;
    private readonly FrozenDictionary<string, int>[] _axisRanks;
    private readonly FrozenDictionary<string, ResolvedAuthority> _authorities;

    /// <summary>
    /// Initializes a new instance of the <see cref="AuthorityLattice"/> class.
    /// </summary>
    /// <param name="axes">Independent axes whose levels run weakest to strongest.</param>
    /// <param name="authorities">Named literals positioned on every axis.</param>
    public AuthorityLattice(
        IEnumerable<AuthorityAxisDescriptor> axes,
        IEnumerable<AuthorityDescriptor> authorities)
    {
        ArgumentNullException.ThrowIfNull(axes);
        ArgumentNullException.ThrowIfNull(authorities);

        var axisArray = axes.ToImmutableArray();
        var authorityArray = authorities.ToImmutableArray();
        Validate(axisArray, authorityArray);

        Axes = axisArray;
        Authorities = authorityArray;
        var axisRanks = new FrozenDictionary<string, int>[axisArray.Length];
        var rankMap = new Dictionary<string, FrozenDictionary<string, int>>(axisArray.Length, StringComparer.Ordinal);
        for (int i = 0; i < axisArray.Length; i++)
        {
            var axis = axisArray[i];
            var levels = new Dictionary<string, int>(axis.Levels.Length, StringComparer.Ordinal);
            for (int r = 0; r < axis.Levels.Length; r++)
            {
                levels[axis.Levels[r]] = r;
            }

            var frozenLevels = levels.ToFrozenDictionary(StringComparer.Ordinal);
            axisRanks[i] = frozenLevels;
            rankMap[axis.Name] = frozenLevels;
        }

        _axisRanks = axisRanks;
        _ranks = rankMap.ToFrozenDictionary(StringComparer.Ordinal);

        var resolvedMap = new Dictionary<string, ResolvedAuthority>(authorityArray.Length, StringComparer.Ordinal);
        for (int a = 0; a < authorityArray.Length; a++)
        {
            var authority = authorityArray[a];
            var coordinates = new int[axisArray.Length];
            for (int i = 0; i < axisArray.Length; i++)
            {
                coordinates[i] = axisRanks[i][authority.Coordinates[axisArray[i].Name]];
            }

            resolvedMap[authority.Name] = new ResolvedAuthority(authority, coordinates);
        }

        _authorities = resolvedMap.ToFrozenDictionary(StringComparer.Ordinal);
    }

    private sealed record ResolvedAuthority(AuthorityDescriptor Descriptor, int[] Ranks);

    /// <summary>
    /// Gets the independent axes that define this product order.
    /// </summary>
    public ImmutableArray<AuthorityAxisDescriptor> Axes { get; }

    /// <summary>
    /// Gets the named literals in this lattice.
    /// </summary>
    public ImmutableArray<AuthorityDescriptor> Authorities { get; }

    /// <summary>
    /// Returns whether <paramref name="grantedAuthority"/> is at least as strong
    /// as <paramref name="requiredAuthority"/> on every axis.
    /// </summary>
    public bool Satisfies(string grantedAuthority, string requiredAuthority)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantedAuthority);
        var granted = ResolveEntry(grantedAuthority);
        if (string.IsNullOrWhiteSpace(requiredAuthority))
        {
            return true;
        }

        var required = ResolveEntry(requiredAuthority);
        return SatisfiesResolved(granted.Ranks, required.Ranks);
    }

    internal bool TrySatisfies(string grantedAuthority, string requiredAuthority)
    {
        if (string.IsNullOrWhiteSpace(grantedAuthority)
            || !_authorities.TryGetValue(grantedAuthority, out var granted))
        {
            return false;
        }

        if (string.IsNullOrWhiteSpace(requiredAuthority))
        {
            return true;
        }

        return _authorities.TryGetValue(requiredAuthority, out var required)
            && SatisfiesResolved(granted.Ranks, required.Ranks);
    }

    private static bool SatisfiesResolved(int[] grantedRanks, int[] requiredRanks)
    {
        for (int i = 0; i < grantedRanks.Length; i++)
        {
            if (grantedRanks[i] < requiredRanks[i])
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Returns whether a named grant satisfies a (possibly composite) requirement.
    /// </summary>
    public bool Satisfies(string grantedAuthority, AuthorityRequirement requirement)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantedAuthority);
        ArgumentNullException.ThrowIfNull(requirement);

        var granted = ResolveEntry(grantedAuthority);
        var axes = Axes;
        for (int i = 0; i < axes.Length; i++)
        {
            var axis = axes[i];
            if (!requirement.Coordinates.TryGetValue(axis.Name, out var requiredLevel))
            {
                continue;
            }

            if (!_axisRanks[i].TryGetValue(requiredLevel, out var requiredRank))
            {
                throw new ArgumentException(
                    $"Requirement names unknown level '{requiredLevel}' on authority axis '{axis.Name}'.",
                    nameof(requirement));
            }

            if (granted.Ranks[i] < requiredRank)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Returns whether <paramref name="candidate"/> is pointwise no stronger than
    /// <paramref name="limit"/>. This is the authority arm of action refinement.
    /// </summary>
    public bool IsAtMost(AuthorityRequirement candidate, AuthorityRequirement limit)
    {
        ArgumentNullException.ThrowIfNull(candidate);
        ArgumentNullException.ThrowIfNull(limit);

        ValidateRequirement(candidate, nameof(candidate));
        ValidateRequirement(limit, nameof(limit));

        foreach (var axis in Axes)
        {
            var candidateRank = RankOf(candidate, axis);
            var limitRank = RankOf(limit, axis);
            if (candidateRank > limitRank)
            {
                return false;
            }
        }

        return true;
    }

    private void ValidateRequirement(AuthorityRequirement requirement, string parameterName)
    {
        foreach (var coordinate in requirement.Coordinates)
        {
            if (!_ranks.TryGetValue(coordinate.Key, out var levels))
            {
                throw new ArgumentException(
                    $"Requirement names unknown authority axis '{coordinate.Key}'.",
                    parameterName);
            }

            if (!levels.ContainsKey(coordinate.Value))
            {
                throw new ArgumentException(
                    $"Requirement names unknown level '{coordinate.Value}' on authority axis "
                    + $"'{coordinate.Key}'.",
                    parameterName);
            }
        }
    }

    /// <summary>
    /// Computes the least requirement at least as strong as every named authority.
    /// </summary>
    public AuthorityRequirement Join(params string[] authorityNames) =>
        Join((IEnumerable<string>)authorityNames);

    /// <summary>
    /// Computes the least requirement at least as strong as every named authority.
    /// </summary>
    public AuthorityRequirement Join(IEnumerable<string> authorityNames)
    {
        ArgumentNullException.ThrowIfNull(authorityNames);
        var names = authorityNames
            .Where(name => !string.IsNullOrWhiteSpace(name))
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToImmutableArray();

        var joined = ImmutableDictionary.CreateBuilder<string, string>(StringComparer.Ordinal);
        var axes = Axes;
        for (int i = 0; i < axes.Length; i++)
        {
            var axisName = axes[i].Name;
            if (ResolveMaximumAxisLevel(names, i, axisName) is { } maximumLevel)
            {
                joined[axisName] = maximumLevel;
            }
        }

        return new AuthorityRequirement
        {
            Coordinates = joined.ToImmutable(),
            SourceAuthorities = names,
        };
    }

    private string? ResolveMaximumAxisLevel(ImmutableArray<string> names, int axisIndex, string axisName)
    {
        var maximumRank = -1;
        string? maximumLevel = null;
        foreach (var name in names)
        {
            var authority = ResolveEntry(name);
            var rank = authority.Ranks[axisIndex];
            if (rank <= maximumRank)
            {
                continue;
            }

            maximumRank = rank;
            maximumLevel = authority.Descriptor.Coordinates[axisName];
        }

        return maximumLevel;
    }

    /// <summary>
    /// Resolves a named authority literal.
    /// </summary>
    public AuthorityDescriptor Resolve(string authorityName) =>
        ResolveEntry(authorityName).Descriptor;

    private ResolvedAuthority ResolveEntry(string authorityName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(authorityName);
        return _authorities.TryGetValue(authorityName, out var authority)
            ? authority
            : throw new KeyNotFoundException($"Unknown authority '{authorityName}'.");
    }

    private int RankOf(AuthorityRequirement requirement, AuthorityAxisDescriptor axis)
    {
        if (!requirement.Coordinates.TryGetValue(axis.Name, out var level))
        {
            return -1;
        }

        if (!_ranks[axis.Name].TryGetValue(level, out var rank))
        {
            throw new ArgumentException(
                $"Requirement names unknown level '{level}' on authority axis '{axis.Name}'.",
                nameof(requirement));
        }

        return rank;
    }

    private static void Validate(
        ImmutableArray<AuthorityAxisDescriptor> axes,
        ImmutableArray<AuthorityDescriptor> authorities)
    {
        if (axes.Select(axis => axis.Name).Distinct(StringComparer.Ordinal).Count() != axes.Length)
        {
            throw new ArgumentException("Authority axis names must be unique.", nameof(axes));
        }

        if (authorities.Select(authority => authority.Name).Distinct(StringComparer.Ordinal).Count()
            != authorities.Length)
        {
            throw new ArgumentException("Authority literal names must be unique.", nameof(authorities));
        }

        foreach (var axis in axes)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(axis.Name);
            if (axis.Levels.IsDefaultOrEmpty
                || axis.Levels.Any(string.IsNullOrWhiteSpace)
                || axis.Levels.Distinct(StringComparer.Ordinal).Count() != axis.Levels.Length)
            {
                throw new ArgumentException(
                    $"Authority axis '{axis.Name}' must contain distinct, non-empty levels.",
                    nameof(axes));
            }
        }

        var axisNames = axes.Select(axis => axis.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var authority in authorities)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(authority.Name);
            if (!authority.Coordinates.Keys.ToHashSet(StringComparer.Ordinal).SetEquals(axisNames))
            {
                throw new ArgumentException(
                    $"Authority '{authority.Name}' must declare exactly one level on every axis.",
                    nameof(authorities));
            }

            foreach (var axis in axes)
            {
                if (!axis.Levels.Contains(authority.Coordinates[axis.Name], StringComparer.Ordinal))
                {
                    throw new ArgumentException(
                        $"Authority '{authority.Name}' names unknown level "
                        + $"'{authority.Coordinates[axis.Name]}' on axis '{axis.Name}'.",
                        nameof(authorities));
                }
            }
        }
    }
}
