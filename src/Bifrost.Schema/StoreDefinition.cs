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
                ("20261204000002_AllocationAndRetention", "8a9d6d21c6eca77c51eea94ee13cb7db56aad254052a69b42cc5e0991790c0e7"),
                ("20261204000003_WorkflowPending", "79195ffc254a36218abe341474af63ef33d35868e9e61d6f32da2e7ad63c6151"),
                ("20261204000004_RecoveryIngress", "650f8a9d4fbcbc096ee06763609a5941096aa7f05cf86b0c37508b58438fca99"),
                ("20261204000005_RecoveryWorkload", "f8ba7459e252bac4aedc8cadd835a15e42402b23d8d7001749b583021a918ef1"),
                ("20261204000006_FairnessKey", "16ac8b44db71799cea609ddcb2e2efb13c451cfcdc1e24cdbbd37a7c60badb22"),
                ("20261204000007_RelaxedPriority", "47484868141869a8ba635887fe3841f38c5e931aa29bc482ffadf8646aafc48a"),
                ("20261204000008_AttemptHistory", "1977d3e6d5940cdfefa90945130e5e0a6283f8292b3b336c5744d9344a4ea29b"),
                ("20261204000009_WorkSearch", "30ec7da06571f820a6375955eaa7f52480af458bd1c49655d2686692ef589555"),
                ("20261204000010_AttemptCompletion", "2e9edfdbf93be35852fdb4e98997a96de5570413735650a9850c5296c7a49f1b"),
                ("20261204000011_WorkPoolSearch", "8398b6ff27e73e28c7287ef441378ecd7be6e1b381bf6e75c504ef473eac22d0"),
                ("20261204000012_ExternalRecheck", "69aea844a86ab0244a13e4bb28638ec13624762684a2fef11d6a1b73fef1839c"),
                ("20261204000013_SupervisionCounts", "b505de6c0ffef739a3db9a0b2b095d14db34b7fb277742ada096fc0110110a12"),
                ("20261204000014_LeaseProvenance", "0ec4a1e80c755c1deb9023b649fc6f4740b63e52d536d4781d122693671c51f1"),
            ]),
        "effects" => new("effects", "strategos_effects", "903188073508112117", true,
            connection => new Effects.EffectsContext(new DbContextOptionsBuilder<Effects.EffectsContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_effects_history")).Options),
            [
                ("20261204000001_Effects", "0f06e1b3b1bf78c55faf8510a8fbba2a9c96769f6b01cc40de135310cc091308"),
                ("20261204000002_OutcomeEffect", "1428438d91ebb7e7813eebe64aa474c4aad3d6f208c855aae88f43ec72a2c93a"),
                ("20261204000003_Publication", "158e9801de84361d91a62d005219bd90c8ca1b0902b9cafc106d6bbc9cfee419"),
                ("20261204000004_WorkerOccurrence", "03cf8eae2e537d8fbd8c0287eadb367029def76691fd301022a9eb3c0edcc398"),
            ]),
        "scheduler" => new("scheduler", "strategos_schedule", "811573072998744127", true,
            connection => new Scheduler.SchedulerContext(new DbContextOptionsBuilder<Scheduler.SchedulerContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_scheduler_history")).Options),
            [
                ("20261204000001_Schema", "92548d2b875c268af6b0b42cc0ab2ac97eeb53150d0afa45ec07d0cd4536b937"),
                ("20261204000002_ManualOccurrenceSchema", "9c238cde3d66b3bfd247856a772be261eee40038d3491db08d66a929f309b762"),
                ("20261204000003_ScheduleCapacitySchema", "e30e249dbb4485a7a1d48150eff92e191be4d066ee3316356cf49671f67bc923"),
                ("20261204000004_OccurrenceHistorySchema", "10738dfa2adcc7ef89d28b74d1f2dc91c1ce24f635210ef00aa72edf74b6a100"),
                ("20261204000005_OccurrenceArchiveSchema", "0216688c6a3a0ceffb3b0ded30f1f8b4b4cfd317283231d4fdde70c033af5e97"),
                ("20261204000006_OccurrenceRetentionSchema", "2e64489981ac2f3dbd8bfc2b86890e8c6039f849c9409436fac8a0b2ed8210a8"),
                ("20261204000007_PortableHandover", "934c69d28aca5967b7ce27d9dc6281174ab9e9381de7c32ef24f7475cdd917fc"),
                ("20261204000008_RetainTransferredSchedule", "d5e7dcf05ca953abb877a60f09fe0a7e41744fb40ea0408441d7f4f63903e355"),
                ("20261204000009_CleanupFence", "62ff231c360307aa67649b6cd730fe5f54ba111d599653cf847789647e1e27e6"),
            ]),
        "control" => new("control", "strategos_recovery_control", "hashtextextended('strategos_recovery_control.schema', 0)", false,
            connection => new Control.ControlContext(new DbContextOptionsBuilder<Control.ControlContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_control_history")).Options),
            [
                ("20261204000001_InitialControl", "cd96ed04f511a9db23a2c4553a416be84daaf2c03c1a33d042b985b43bef8f49"),
                ("20261204000002_QuartzEpoch", "49e7eccc9b32d7ea55bbbb6fedf47845794a1d657e6e4b5113210b5f334dcc2a"),
            ]),
        "catalog" => new("catalog", "strategos_recovery", "hashtextextended('strategos_recovery.catalog.schema', 0)", false,
            connection => new Catalog.CatalogContext(new DbContextOptionsBuilder<Catalog.CatalogContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_catalog_history")).Options),
            [
                ("20261204000001_InitialCatalog", "9b865db45ceb8823d4e34910253ffdf90e1b1d3d525ac6efbaf86322e0e88a2b"),
            ]),
        "runner" => new("runner", "strategos_worker_runner", "hashtextextended('strategos_worker_runner.schema', 0)", false,
            connection => new Runner.RunnerContext(new DbContextOptionsBuilder<Runner.RunnerContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_runner_history")).Options),
            [
                ("20261204000001_InitialRunner", "46ba9c1ec0edabeee7eaadfb2abff65c7c95f2ee1b51054ef6e33734017cf874"),
            ]),
        _ => throw new ArgumentException("Unknown schema store.", nameof(store)),
    };
}
