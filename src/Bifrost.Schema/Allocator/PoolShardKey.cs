namespace Bifrost.Schema.Allocator;

internal sealed class PoolShardKey
{
    public required string Pool { get; set; }

    public int Shard { get; set; }

    public required string Tenant { get; set; }

    public required string Key { get; set; }

    public int ActiveCount { get; set; }

    public long LastTurn { get; set; }
}
