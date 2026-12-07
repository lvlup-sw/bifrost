namespace Bifrost.Schema.Allocator;

internal sealed class PoolShard
{
    public required string Pool { get; set; }

    public int Shard { get; set; }

    public int ShardCount { get; set; }

    public int StripeStart { get; set; }

    public int StripeEnd { get; set; }

    public int Capacity { get; set; }

    public int TenantCapacity { get; set; }

    public int KeyCapacity { get; set; }

    public int ActiveCount { get; set; }

    public long RngState { get; set; }
}
