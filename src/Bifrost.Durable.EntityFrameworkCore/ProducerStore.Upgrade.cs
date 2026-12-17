namespace Bifrost.Durable.EntityFrameworkCore;

public sealed partial class ProducerStore
{
    /// <summary>Checks readiness for current producer writes after upgrading the database and before enabling traffic.</summary>
    public async Task VerifyWriterSchemaAsync(CancellationToken cancellationToken = default)
    {
        await using var query = this.source.CreateCommand("""
            WITH required(table_name,column_name,kind,nullable) AS (VALUES
                ('command','tenant','text',false),('command','command_id','uuid',false),
                ('delivery','tenant','text',false),('delivery','command_id','uuid',false),
                ('delivery','delivery_id','uuid',false),('delivery','ordering_key','text',false),
                ('delivery','destination','text',false),('delivery','origin','text',false),
                ('delivery','payload','text',false),('delivery','occurrence','text',true),
                ('delivery','policy_revision','bigint',true),('delivery','partition_sequence','bigint',true),
                ('delivery','eligible_at','timestamp with time zone',false),
                ('partition_sequence','tenant','text',false),('partition_sequence','ordering_key','text',false),
                ('partition_sequence','position','bigint',false)
            )
            SELECT NOT EXISTS (
                SELECT FROM required r WHERE NOT EXISTS (
                    SELECT FROM information_schema.columns c
                    WHERE c.table_schema='bifrost_producer' AND c.table_name=r.table_name AND c.column_name=r.column_name
                      AND c.data_type=r.kind AND (c.is_nullable='YES')=r.nullable))
              AND EXISTS (SELECT FROM pg_index WHERE indexrelid=to_regclass('bifrost_producer.producer_partition_sequence')
                  AND indrelid=to_regclass('bifrost_producer.delivery') AND indisvalid AND indisunique
                  AND pg_get_indexdef(indexrelid) LIKE '%(tenant, ordering_key, partition_sequence) WHERE (partition_sequence IS NOT NULL)')
              AND EXISTS (SELECT FROM pg_constraint WHERE conrelid=to_regclass('bifrost_producer.partition_sequence')
                  AND contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant, ordering_key)')
              AND EXISTS (SELECT FROM pg_constraint WHERE conrelid=to_regclass('bifrost_producer.command')
                  AND contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant, command_id)')
            """);
        if (await query.ExecuteScalarAsync(cancellationToken) is not true)
            throw new InvalidOperationException("Incompatible producer schema. Upgrade the outbox before starting current writers.");
    }
}
