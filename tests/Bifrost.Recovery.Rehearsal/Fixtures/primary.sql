CREATE SCHEMA fixture_documents;
CREATE SCHEMA fixture_bus;
CREATE SCHEMA bifrost_allocation;
CREATE SCHEMA bifrost_server;
CREATE SCHEMA bifrost_workflow_history;
CREATE TABLE bifrost_workflow_history.history ("MigrationId" varchar(150) PRIMARY KEY, "ProductVersion" varchar(32) NOT NULL);
INSERT INTO bifrost_workflow_history.history VALUES
    ('20261204000001_WorkflowKernel', '10.0.4'),
    ('20261204000002_CompactKernelRows', '10.0.4'),
    ('20261204000003_IndexPinnedWorkflowRunPlans', '10.0.4'),
    ('20261204000004_KernelTimedWaits', '10.0.4'),
    ('20261204000005_KernelSignalsAndApprovals', '10.0.4'),
    ('20261204000006_KernelCompositionAndCompensation', '10.0.4'),
    ('20261204000007_KernelEmissionAndDeliveryReceipts', '10.0.4'),
    ('20261217000008_PortableWorkflows', '10.0.4');
CREATE TABLE bifrost_server.workflow_activation (service_schema text NOT NULL, activation_id text NOT NULL, canonical_json text NOT NULL);
CREATE TABLE bifrost_server.workflow_run (service_schema text NOT NULL, tenant text NOT NULL, deployment_id text NOT NULL, graph_digest text NOT NULL);
CREATE VIEW bifrost_server.workflow_run_generations AS SELECT * FROM bifrost_server.workflow_run;
CREATE TABLE bifrost_allocation.work_result (service_schema text NOT NULL, payload jsonb NOT NULL);
CREATE TABLE bifrost_allocation.visit_record (service_schema text NOT NULL, payload jsonb NOT NULL);
CREATE TABLE bifrost_allocation.supervisor_launch (service_schema text NOT NULL, launch_id uuid PRIMARY KEY, payload jsonb NOT NULL);
CREATE TABLE fixture_bus.messages (id uuid PRIMARY KEY, body jsonb);
CREATE TABLE bifrost_allocation.migration (version integer PRIMARY KEY);
CREATE TABLE bifrost_allocation.intent (
    tenant text NOT NULL, work_id uuid NOT NULL, scope text NOT NULL, generation bigint NOT NULL,
    invocation_id uuid NOT NULL, PRIMARY KEY (tenant, work_id)
);
CREATE TABLE bifrost_allocation.outcome (
    tenant text NOT NULL, work_id uuid NOT NULL, revision bigint NOT NULL, result_reference text,
    outcome_kind smallint NOT NULL, PRIMARY KEY (tenant, work_id, revision)
);
CREATE TABLE fixture_bus.artifacts (id text PRIMARY KEY, registration jsonb NOT NULL);
INSERT INTO bifrost_server.workflow_activation VALUES ('fixture_documents', '1d8af984a53b8dadb6a6038e50fdb1f36e72f2fd056dc997efa66f8f6b2ecd44', '{"formatVersion":1,"service":"fixture","graphDigest":"eef93e1d14482804277fca0172464032d1a4fdbcc338524059fa1e861454ad4d","coordinatorArtifact":"b862cd9370c910b74c141a93f95f95dba2114b033ff4938d742e9f267990f4f1","coordinatorBindings":{"reduce":"bf83568a9f5d03f5fcc641ded4976e6d9e19139d4ed5f8d16c4418d727a322a0"},"coordinatorReaders":{"fixture.result.v1":"9f9de70523e6c6ee7858605c630784601931a1d48887be64578550af6f633ae0"},"workers":[{"job":"fixture_job","version":1,"handler":"fixture_handler","artifactDigest":"8207e5e2d4e6a26ac056cd76abfcff44191daae5f9fd6c47a3d51868d5b49867","handlerDigest":"c27f8209b932cdfa8e96717425ab5f30a256f94ed6e2a00fd6bc5afebaf266f4","inputReaderDigest":"9f9de70523e6c6ee7858605c630784601931a1d48887be64578550af6f633ae0","resultReaderDigest":"9f9de70523e6c6ee7858605c630784601931a1d48887be64578550af6f633ae0"}],"settings":{}}');
INSERT INTO bifrost_server.workflow_run VALUES ('fixture_documents', 'tenant', '1d8af984a53b8dadb6a6038e50fdb1f36e72f2fd056dc997efa66f8f6b2ecd44', 'eef93e1d14482804277fca0172464032d1a4fdbcc338524059fa1e861454ad4d');
INSERT INTO bifrost_allocation.work_result VALUES ('fixture_documents', '{"Id":"11111111111141118111111111111111:1","Address":{"Tenant":"tenant","Scope":"fixture-scope","Generation":1,"InvocationId":"22222222-2222-4222-8222-222222222222"},"Schema":"fixture.result.v1","ActivationId":"1d8af984a53b8dadb6a6038e50fdb1f36e72f2fd056dc997efa66f8f6b2ecd44","Json":"42","Digest":"73475cb40a568e8da8a045ced110137e159f890ac4da883b6b17dc651b3a8049"}');
INSERT INTO bifrost_allocation.visit_record VALUES ('fixture_documents', '{"Visit":{"WorkId":"11111111-1111-4111-8111-111111111111","Intent":{"Run":{"Tenant":"tenant","Scope":"fixture-scope","Generation":1,"ActivationId":"1d8af984a53b8dadb6a6038e50fdb1f36e72f2fd056dc997efa66f8f6b2ecd44"},"InvocationId":"22222222-2222-4222-8222-222222222222","Job":{"Name":"fixture_job","Version":1},"ResultSchema":"fixture.result.v1","Executable":{"Handler":"fixture_handler","ArtifactDigest":"8207e5e2d4e6a26ac056cd76abfcff44191daae5f9fd6c47a3d51868d5b49867","HandlerDigest":"c27f8209b932cdfa8e96717425ab5f30a256f94ed6e2a00fd6bc5afebaf266f4","InputReaderDigest":"9f9de70523e6c6ee7858605c630784601931a1d48887be64578550af6f633ae0","ResultReaderDigest":"9f9de70523e6c6ee7858605c630784601931a1d48887be64578550af6f633ae0"}}}}');
INSERT INTO bifrost_allocation.migration VALUES (3);
INSERT INTO bifrost_allocation.intent VALUES
    ('tenant', '11111111-1111-4111-8111-111111111111', 'fixture-scope', 1, '22222222-2222-4222-8222-222222222222');
INSERT INTO bifrost_allocation.outcome VALUES ('tenant', '11111111-1111-4111-8111-111111111111', 1, '73475cb40a568e8da8a045ced110137e159f890ac4da883b6b17dc651b3a8049', 1);
INSERT INTO bifrost_allocation.supervisor_launch VALUES ('fixture_documents', '33333333-3333-4333-8333-333333333333', '{"Id":"33333333-3333-4333-8333-333333333333","WorkId":"11111111-1111-4111-8111-111111111111","Request":{"Address":{"Tenant":"tenant","Scope":"fixture-scope","Generation":1,"InvocationId":"22222222-2222-4222-8222-222222222222"}},"Artifact":{"ObjectVersion":"object_version_1","Reference":{"SchemaVersion":1,"Location":"fixture_location","Sha256":"70ea06053509b85e86aaa7ae9a844c489068f32741581cb6b773af42e272d088","MediaType":"text/plain","Length":16}},"ArtifactRegistration":{"Id":"@RECEIPT@","Reference":{"Scope":"tenant","Kind":6,"Location":"fixture_location","Version":"object_version_1","Size":16,"Sha256":"70ea06053509b85e86aaa7ae9a844c489068f32741581cb6b773af42e272d088","KeyVersion":"key_version_1"},"RegisteredAt":"@REGISTERED@","RetainUntil":"@RETAIN@"}}');
