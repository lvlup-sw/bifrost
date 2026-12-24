using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Schema;

internal sealed record StoreDefinition(string Name, string Schema, string LockKey, bool HasLegacyLedger,
    Func<NpgsqlConnection, DbContext> Open, (string Id, string Digest)[] History)
{
    internal string HistorySchema => "bifrost_" + Name + "_history";

    internal static StoreDefinition Get(string store) => store switch
    {
        "allocator" => new("allocator", "bifrost_allocation", "879029934981130682", true,
            connection => new Allocator.AllocatorContext(new DbContextOptionsBuilder<Allocator.AllocatorContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_allocator_history")).Options),
            [
                ("20261204000002_AllocationAndRetention", "15b481517e72a101e96db6ae844ac1fbe999724d0d24c40b05b8285188bff600"),
                ("20261204000003_WorkflowPending", "1c12f5ec459281ece562a48671d687a18aca8dbef86693b062d4dd2c879fb822"),
                ("20261204000004_RecoveryIngress", "dd318f12a330923d79e197ab0507891c6fc92b7147e0e227063a7814193e1339"),
                ("20261204000005_RecoveryWorkload", "38e6271f46010d6e68b180512136334a29667df403455db05d09f760586cfad6"),
                ("20261204000006_FairnessKey", "33d35069b34ea2409a6aa6876cb3f51d182b043cf711aaec04485f3c6ef467f4"),
                ("20261204000007_RelaxedPriority", "672c24a1059990ad0366dc2f338a2f796958d9d2d32dcd294151cd9d2d37640f"),
                ("20261204000008_AttemptHistory", "0e378716e318c3f1c897529bf3845f2d18c24130b9cdc44ac242476ec3bddf13"),
                ("20261204000009_WorkSearch", "bdb17a48180d6b00edb8f3f04c6b2627057f589968c370f21ae980fd764e2fb0"),
                ("20261204000010_AttemptCompletion", "649424650fa3f952f31fadd5646043dd7c43b21ddfef3577d7b82839461b72b6"),
                ("20261204000011_WorkPoolSearch", "3e3cc47b47d65ea2b12cea5fa23869bc1fd9efe29c0cd263768ed555124b72fc"),
                ("20261204000012_ExternalRecheck", "ccda9faa4f12aaa069db572d15758c31e4e38dc414b42c93e766cf8af8f1c3b2"),
                ("20261204000013_SupervisionCounts", "f117bf4d92d9a8a20b667803748a036fbabad82733822d791c1ea00ce2312e40"),
                ("20261204000014_LeaseProvenance", "943f968ec41269c22358eb68b825b4f7279d94ffa1ef014836fb8ab7c7f77325"),
                ("20261204000015_VirtualPriority", "5802aa94c9a03e8309c173f0358038b7d7f1927ef2c8712ee0d96f5953548e42"),
                ("20261204000016_FirstGrantEligibility", "58f0c781db9c2a3f5c98557ba8eebf96b88158b1f1d0f25eeab8a533f69cdc78"),
                ("20261204000017_WorkHistory", "da04f623d006b63131e97daf9dd250f272f1cebe578c50b8ff761113002f6090"),
                ("20261204000018_KeyedPriority", "ae551fc63f601bf4552481b0c8c30e8200beac859375203ca6effa0aabd1678d"),
                ("20261204000019_IndexedKeyTurns", "51fae08cf0717572203c9f78cd08e21a3d9ef66a1410c4fdf64f246dc1f9ddd6"),
                ("20261204000020_SetBasedWorkflowDispatch", "578f8346a9d60d531d688e4da622049f4a755b4f02924e4e92854a60fa688313"),
                ("20261204000021_StripeShardedRelaxedDispatch", "b09008a9460c7baa90e0781c142cfa7881ebfb430d8df066313b38a0e0ea8499"),
                ("20261204000022_CompactDispatchWal", "39d2ed4f30f471c72db2bf345f8d42a2ac85919717d3f5fd4a9b65f6849457ae"),
                ("20261204000023_VirtualAttemptJournal", "a86bb0a50c4f7299cfedbb28d8325bb9f9ee5935d2c7d531d24fcd23e8b54442"),
                ("20261204000024_IndexPinnedRelaxedPlans", "7d00c1fbcbed3770b34312fc40eae7c2253cd5a184ecad3b09f6b4c0d211e3fa"),
                ("20261204000025_OrderedKeyTurnLocks", "2a43393e2acb0331fe8c772fd87cc60aa0832ab5eaeec2f5705dd33eb20c18ca"),
                ("20261204000026_ConcurrentWorkflowRecording", "4da4faedf08505b5ef1a84cafe4a275f330829a51b61ced0477921a34316dc49"),
                ("20261204000027_ManagedRecovery", "11a60e6bc12cd5c25e3874fc82f3ed6378fe7f4dedb39924e773df8a703be38f"),
                ("20261204000028_SupervisedLeaseProvenance", "b015b7bf39985ccd91c54bc15c23e20eb30ee845567a860fea44feaae7379c45"),
                ("20261204000029_ScheduledRetryFreesTenantPlace", "6992597348002ecda874e92619db7a036988c1eeb59106d3cf536a55393f4930"),
                ("20261204000030_WorkflowPendingDeadlineIndex", "7753b42604b855f4651122f3454e1bc3adfda40b8a526fa0ea03fbe0558ecf7e"),
                ("20261204000031_ResidentKeyTurns", "7a3fe1b0af47acf20a27748b23d7b90ed78cd55460e121ab15cb8137c28db499"),
                ("20261204000032_HotCompletionsAndVirtualOutcomes", "d69c07b69238e9c7404ed324b7cb13c1f55733a2bb7e9defd16ab7498cc50019"),
                ("20261204000033_RemoteAdmissionV1", "2cadeceb827d8ad2c3b83f19bd2e21911e6b3abb64894074b456724fad41c824"),
                ("20261204000034_GenericPlanFifoClaims", "c9ece8b3e35865553742ddf8b5818240e2c5845bf1d59f304f0e586644d7f262"),
                ("20261204000035_LowDepthRelaxedCollapse", "c1f9c8f90211399f27eede8c2c89bbf5bc07f9ace2c14d91e4d2a3db3e526fea"),
                ("20261204000036_FastDispatchTransitions", "d0cd36fae727f29f03e97ad14cd76c2e4c4d4f02be9fbce4e7ebca2cbce66382"),
                ("20261204000037_CompactHotLeaseAndPoolCounts", "75267fde3432312762cc9eb50f7feca71e5671520a6c92cce5541c82356fbf29"),
                ("20261204000038_HeapLocalCompletions", "f07f15d107167f72d3fd00f409bdfb144d3a9e984b272f35b3cde8420c3e68e6"),
                ("20261204000039_NewShardRecoveryRows", "340099b85c1e1c85b4ec294c1de312e65b866f5509237cc660653e4fb359b38d"),
                ("20261204000040_ReuseHandoffScopes", "07119617b6c4153e37676f8b1d5ed00952806054191b0cc196d48df9a08fc624"),
                ("20261204000041_DispatchReviewHardening", "5c861344310cc51dd5e0e026fce48d5e1bb66ae3275d0366190496474bdb50bf"),
                ("20261204000042_RemoteAdmissionCapacityLock", "ef3d4baf718e158fb624122f5a5fb8e57af74ca9d6d2dc48d523a971f4a1b7da"),
                ("20261204000043_KeyedShardedFastTransitions", "666d40f6e871e2a94a385e16a70ea41ebbb2c77c5094be70d98eb324b5cff12b"),
                ("20261204000044_BatchedStandalonePermitFenceAndCompactWal", "0ad2b107040f907704ced88020ef040f4d1ad159e09c59f8ff707f063e0066c4"),
                ("20261204000045_SupervisorQuotasBatchesAndEvidence", "e47fe18c6bfdcbe98c1ea39debe232fcdc30804daf8635937fcca2134bb60515"),
                ("20261204000046_StandaloneAndSupervisedVisits", "5d2a97812b443a015d887ff315f3ee03424fb873fc1d7a3a359e0b9240aa09d4"),
                ("20261204000047_ClaimReplica", "12b0cb04d8bbc959301a1c2d025e73b9657bdf2e29b164454bc58cb20841002e"),
                ("20261204000048_LastClaim", "8781302190529e6e52ef8d492697b9617a53b1feacb59e1a417092befaf0e7e3"),
                ("20261204000049_ContinuationTurns", "32f29aefe4fcdf3738aaf0ef926151b75fd20dca47a95babe23fa764ace9c944"),
                ("20261217000050_OperatorQueues", "59cf37211ddb3e0aaedba116e32204bc35278f42f66ba56dd62287f8009953a0"),
                ("20261222000051_SetBasedClaimAndOperatorGuard", "f034c6b282aa72a48d123ae0afaae01a4389a490147bb373846d2b626ed3c2e9"),
                ("20261222000052_RecoveryFloorSelection", "50a280ef87ab80f6914af60b4873a6076e3bed09f2bb1134fe666abf322ee0f0"),
            ]),
        "effects" => new("effects", "bifrost_effects", "903188073508112117", true,
            connection => new Effects.EffectsContext(new DbContextOptionsBuilder<Effects.EffectsContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_effects_history")).Options),
            [
                ("20261204000001_Effects", "b775f78bcd18ba544731149d22bdb74c559be3a1720ddf968b3844362c3be7a3"),
                ("20261204000002_OutcomeEffect", "d5ad92be521d8b4953268dbe24735399ed4b4cfb880936bcda1466bc9b4a0e3e"),
                ("20261204000003_Publication", "79f8d817bcebadbed28b05c6f8d33a9f8bd7750e0659edc082a5d84c5a4c4782"),
                ("20261204000004_WorkerOccurrence", "23d6a08be87d6daa947022d571613f5e5e07bcf136d491f477e03062765c9510"),
                ("20261204000005_AttemptStepMemo", "9870459c9be65424b8ed005439bec14ce11d6f54c60c622dcc143db940c7525b"),
                ("20261204000006_AgentBelief", "d61cf5f0bb5f4335cb0f3345c5b6902bd65974a7a6d554683acbb4801971d8fb"),
                ("20261204000007_DurableAgentSessions", "86140174abb852ce88982d25c3f0a688681a3074ef8c49d399c5a468b151a21e"),
                ("20261215000008_SharedCommands", "4bccb1b1b9e598d764709cc4c3f434157630ebc0f8f698c571cc19e213e6d608"),
                ("20261215000009_CommandTiming", "8bb2222533dc7ce535f6c43b05bb97bfe23ba74cd7e0b400e1daa20a54426ef0"),
                ("20261216000010_ProviderBudgets", "609d0612ea28ed07f827615b1511fdd02f709114ab695d87401a3100927df9d6"),
            ]),
        "scheduler" => new("scheduler", "bifrost_schedule", "811573072998744127", true,
            connection => new Scheduler.SchedulerContext(new DbContextOptionsBuilder<Scheduler.SchedulerContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_scheduler_history")).Options),
            [
                ("20261204000001_Schema", "08e98a8024a9a6eb52ebe776259c41b154e733c2c822e726a72b7fde0f65d2c9"),
                ("20261204000002_ManualOccurrenceSchema", "9434f66c8617e8325280b8365c97a7852afb1d10f23db94652888096acbcb448"),
                ("20261204000003_ScheduleCapacitySchema", "a33c670b904a4e3cf4b8c5d303ba3212549e4738859ae315a8483d68b4946f6e"),
                ("20261204000004_OccurrenceHistorySchema", "43a82f9d96a5b0c346efe199a1c25891720f42d71c289db9705f59744be4ed77"),
                ("20261204000005_OccurrenceArchiveSchema", "2e1e46ff83a59076df1ed0be72e0c63e98bc94d814aa0c76a14e29b52a998700"),
                ("20261204000006_OccurrenceRetentionSchema", "622d6a4fad6b7d82169cd8408549ce07956038a75b8831aef0ccee0f8c25dc18"),
                ("20261204000007_PortableHandover", "a325573c3567514bf9bd21aa6e13766268be6459194f96e50a69d04507a3e220"),
                ("20261204000008_RetainTransferredSchedule", "4ee0aff80d7067ea205a9c02a8bda1664ce1927b565352104c98f2f5055dbea0"),
                ("20261204000009_CleanupFence", "ab00d38820bfa2c80f2581720ede25cce744425655ff05e9c98de43b4536121b"),
                ("20261204000010_OccurrenceReason", "9df6aa7d8efc820889b8e302830572c0b946ced69406bc662cb46982caf94a61"),
                ("20261204000011_ScheduleChangeHistory", "dd673250b1a5994f44adfd66daede391b66c2541716651f86de7ddf8f811a0a5"),
                ("20261204000012_RuntimeCalendarRequests", "2478fbfcd9276125979c7bb0e5f9a8545f5d6681629d3734f5e7bfb58b1dcdec"),
                ("20261204000013_CalendarOwnership", "bf970af0c7e40ca1e74a658ab89da735f0bb7e942c6aa0a3f3755a6339a28f20"),
                ("20261204000014_CalendarReplica", "d374a5b57dee6212e76bcc985bcb71f2e3a012749e683ab6a27c48fc7c0143e5"),
            ]),
        "control" => new("control", "bifrost_recovery_control", "hashtextextended('bifrost_recovery_control.schema', 0)", false,
            connection => new Control.ControlContext(new DbContextOptionsBuilder<Control.ControlContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_control_history")).Options),
            [
                ("20261204000001_InitialControl", "17046163f58552247e38cae7459d8b94bdc2afc426b0a7311d69c490a578718e"),
                ("20261204000002_QuartzEpoch", "db69f567fa1da448a147c9ac83c73b20e74352804926de0ac302cf747a810ff0"),
            ]),
        "catalog" => new("catalog", "bifrost_recovery", "hashtextextended('bifrost_recovery.catalog.schema', 0)", false,
            connection => new Catalog.CatalogContext(new DbContextOptionsBuilder<Catalog.CatalogContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_catalog_history")).Options),
            [
                ("20261204000001_InitialCatalog", "4d30edcd39153a2c882345e16150c1ef9f16bcfa422780209805923f6c2049d5"),
            ]),
        "runner" => new("runner", "bifrost_worker_runner", "hashtextextended('bifrost_worker_runner.schema', 0)", false,
            connection => new Runner.RunnerContext(new DbContextOptionsBuilder<Runner.RunnerContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_runner_history")).Options),
            [
                ("20261204000001_InitialRunner", "b9c6050daaadde317c078b1fb56ca749379275084e69d63c550cf4a40ed686cd"),
            ]),
        "workflow" => new("workflow", "bifrost_server", "hashtextextended('bifrost_server.workflow.schema', 0)", false,
            connection => new Workflow.WorkflowContext(new DbContextOptionsBuilder<Workflow.WorkflowContext>()
                .UseNpgsql(connection, options => options.MigrationsHistoryTable("history", "bifrost_workflow_history")).Options),
            [
                ("20261204000001_WorkflowKernel", "ecf0d01d8a219ad7edf3eaf2ac89569091cad57fc78e629de30da640ec34fc4d"),
                ("20261204000002_CompactKernelRows", "de231be3617e4f810c635ae93d3bb1c0da41a2e9cd50cc5738d4a9f6141291ec"),
                ("20261204000003_IndexPinnedWorkflowRunPlans", "b9c10f7651afd831927691a9dc0ac4867ac45d8edb5d8c714d631f5b130fd7d4"),
                ("20261204000004_KernelTimedWaits", "40c6c19358791a0e7987ba046b14f632fe2260bba3ee6fd497ebcd4e105559ae"),
                ("20261204000005_KernelSignalsAndApprovals", "c4cd4eeb94c7226058276aa8f1acb2434f7447bd2eb77157065a2863b78b8a56"),
                ("20261204000006_KernelCompositionAndCompensation", "aa4e9b3a43246236711dbbbdb4da2d3828f8615c2084358b2e7c9d79a0f889fb"),
                ("20261204000007_KernelEmissionAndDeliveryReceipts", "29e8953f51f6b44a86a10960ba465b013a01292f66535065150ef9909db0453c"),
                ("20261217000008_PortableWorkflows", "358b8dc83303f87baeb7f0380966087ebad88575779cc292cdf1faafc05f6acb"),
                ("20261222000009_AdaptiveLaneCursor", "95df1fbaaafb3722def55005fd53423696075ddb61d14968385bac5cd10ed61a"),
            ]),
        _ => throw new ArgumentException("Unknown schema store.", nameof(store)),
    };
}
