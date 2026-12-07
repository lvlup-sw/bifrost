using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Schema;

internal sealed record StoreDefinition(string Name, string Schema, string LockKey, bool HasLegacyLedger,
    Func<NpgsqlConnection, DbContext> Open, (string Id, string Digest)[] History)
{
    internal string HistorySchema => "bifrost_" + Name + "_history";

    internal static StoreDefinition Get(string store) => store switch
    {
        "allocator" => new("allocator", "strategos_allocation", "879029934981130682", true,
            connection => new Allocator.AllocatorContext(new DbContextOptionsBuilder<Allocator.AllocatorContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_allocator_history")).Options),
            [
                ("20261204000002_AllocationAndRetention", "ca677645dc62b0987fe783077fc0dc416ee7bff01bcc6b8e17e5ee1d7fa95fa8"),
                ("20261204000003_WorkflowPending", "47905e09933e2fa98e43b9435cc3288a9a2dc3ed06d517eb391763a6bc8c877b"),
                ("20261204000004_RecoveryIngress", "77e0baf59624150e54dc1d98e8f88d872f5372a512fed7c3770b33639d35b510"),
                ("20261204000005_RecoveryWorkload", "6d1770c2eb5499d60f9959221021da8e1073c344c341a535b5bce337ba32ee0c"),
                ("20261204000006_FairnessKey", "98a1b4453cea10685d1a4508056c17faa92bb27a6063c52446e930fc471cd3f2"),
                ("20261204000007_RelaxedPriority", "e2d595160ecb942e874d0e92a7dc2ca8054431144e33cb9fafac74b2cb402b3e"),
                ("20261204000008_AttemptHistory", "caa28f32f36bd0ec7dcdd3eb44a8e88046f667a437e1b57820056b1d9df7ee31"),
                ("20261204000009_WorkSearch", "e1ace1f51f7e67e722e00f1eab4b936235eb1fb166a874b7bd2148474ccdf69a"),
                ("20261204000010_AttemptCompletion", "8d4d46453ff072a333d3713188feb023252389ea721fdba51374b2952c0c260e"),
                ("20261204000011_WorkPoolSearch", "44f4c5083b4e57f2fdcd8bd1c9b0bd7f100decde434121d215c7d7f03f474534"),
                ("20261204000012_ExternalRecheck", "3d9e422e041893c206a437080b4f38ccc7e9717f8931f2d15e72ee7e15e0db95"),
                ("20261204000013_SupervisionCounts", "f107429cafd7b5119905b880f112348b6386bf1d5e89114b4051d49f7f1ad9ce"),
                ("20261204000014_LeaseProvenance", "d1e6ae763d1ec572eade775bd63c54959c99ff6967529df13d43315e2bf67c38"),
                ("20261204000015_VirtualPriority", "28d018e2064eb47bcaf1cea929a7a76e56cb3941230e2cbdb3ca9aeb3df629b1"),
                ("20261204000016_FirstGrantEligibility", "9252c4c0d0c807e8846aa0fb216570fab58676a52ba418ea80146c701bb45db6"),
                ("20261204000017_WorkHistory", "efc02c5549846cf04df7386192dbd76948d7af7a055c6f5fd621f672d0a20d36"),
                ("20261204000018_KeyedPriority", "632362bd87083704700eb683d327d44a1d87d7645afca2f195ddc67664479b02"),
                ("20261204000019_IndexedKeyTurns", "21b0af0d2340011a3115d2a0b240fba5ac715d13a1daa9257f8a748cf7f1b064"),
                ("20261204000020_SetBasedWorkflowDispatch", "97bc5338de397bef55aefdbbdb4f2f53b24dca7c1ac6c352987f727891aa954b"),
                ("20261204000021_StripeShardedRelaxedDispatch", "21f00caeff88d5e427843407c2a7404dc251f80a44c7127929f719f8b53a788a"),
                ("20261204000022_CompactDispatchWal", "9ed700d9d64562342587456441375b2afa1da703045c94b301739141e81b1f58"),
            ]),
        "effects" => new("effects", "strategos_effects", "903188073508112117", true,
            connection => new Effects.EffectsContext(new DbContextOptionsBuilder<Effects.EffectsContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_effects_history")).Options),
            [
                ("20261204000001_Effects", "5b68e09d1ae3054b657c29b76d32c7f50e8f3069d1e32bce8cf8db795aa0a95f"),
                ("20261204000002_OutcomeEffect", "848b3150f593d85797455c79f22a700573cc5cdca898eef5fa514a54800c3ae5"),
                ("20261204000003_Publication", "4fc9a197ee877ad4068520d75485889c3b9848df58bfd78a0d4b98138529d1f6"),
                ("20261204000004_WorkerOccurrence", "1c7ddf03488e5c863acc7247f959b25c5ed955ecfcd544e8dca2705a9149f0b6"),
            ]),
        "scheduler" => new("scheduler", "strategos_schedule", "811573072998744127", true,
            connection => new Scheduler.SchedulerContext(new DbContextOptionsBuilder<Scheduler.SchedulerContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_scheduler_history")).Options),
            [
                ("20261204000001_Schema", "be73e524dc8d4a3595f261f31d4a5677ef591c06848a7c8cc5d79a5ff90985e9"),
                ("20261204000002_ManualOccurrenceSchema", "2beb3fe19e1292d97de904b14d502c150772f770799dc107f036896cb7138b47"),
                ("20261204000003_ScheduleCapacitySchema", "80ad762e8bf09610eabdcbc75efe8f2350b15d03efc5582212ad6a54fa73cf01"),
                ("20261204000004_OccurrenceHistorySchema", "645eac83126e6bb3420f2051deac2cd157fb47f0b6e54854c39100a20738efad"),
                ("20261204000005_OccurrenceArchiveSchema", "d0cbbbb139179f697c2ae4c02f0949f250b54f7e9791cdf38f5d46083ae332e9"),
                ("20261204000006_OccurrenceRetentionSchema", "04609374b9bf9453ad670a3f379d71e749d9e682bab8adc0bff429f015c7f560"),
                ("20261204000007_PortableHandover", "2e32c691101513d07f2b7681fae1404d74a12942ede4232dff5fedc56ea6e3e6"),
                ("20261204000008_RetainTransferredSchedule", "005a3bb290c17cdc112d0d7626d79a8e233a065b4b350177503dc582e37cf208"),
                ("20261204000009_CleanupFence", "5517169fab0de0c012d48320344996af926a6c497888a82822652a9495fc9621"),
                ("20261204000010_OccurrenceReason", "dafe1ca9493f50a2980c0e7e1fa0b37fc6a12fb1beec693e472a194c2f318355"),
                ("20261204000011_ScheduleChangeHistory", "ca5e963da288823ce7514f56acf62d0841c0d1ce6236a6ee3473195787f4e0be"),
            ]),
        "control" => new("control", "strategos_recovery_control", "hashtextextended('strategos_recovery_control.schema', 0)", false,
            connection => new Control.ControlContext(new DbContextOptionsBuilder<Control.ControlContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_control_history")).Options),
            [
                ("20261204000001_InitialControl", "68f13afe9234f6c3b9413f8b6a3b32b72ee116aec6b08d619f21b4082bf00314"),
                ("20261204000002_QuartzEpoch", "1a484af046768d4479cf422eed9048733257c2eb89b8e72ff6f4156e4df16ad0"),
            ]),
        "catalog" => new("catalog", "strategos_recovery", "hashtextextended('strategos_recovery.catalog.schema', 0)", false,
            connection => new Catalog.CatalogContext(new DbContextOptionsBuilder<Catalog.CatalogContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_catalog_history")).Options),
            [
                ("20261204000001_InitialCatalog", "ec7e325e3189b9266b7a721bd345cb248dcc58470c28a1a235b9015a5d79f5fe"),
            ]),
        "runner" => new("runner", "strategos_worker_runner", "hashtextextended('strategos_worker_runner.schema', 0)", false,
            connection => new Runner.RunnerContext(new DbContextOptionsBuilder<Runner.RunnerContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_runner_history")).Options),
            [
                ("20261204000001_InitialRunner", "d59c6e8e2bdac4c737d8a547cb778e686a11d1e873ab80f51d2724118bf78732"),
            ]),
        _ => throw new ArgumentException("Unknown schema store.", nameof(store)),
    };
}
