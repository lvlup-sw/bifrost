// =============================================================================
// <copyright file="20261204000045_SupervisorQuotasBatchesAndEvidence.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Adds pure-SQL tables in <c>bifrost_allocation</c> for supervised worker launches, budgets, retained in-process
/// launch outputs, named dependency token buckets, inline metered operations, dependency transitions, keyed batches,
/// reconciliation cases, and inference provenance (#575, #593).
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000045_SupervisorQuotasBatchesAndEvidence")]
internal sealed class SupervisorQuotasBatchesAndEvidence : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE IF NOT EXISTS bifrost_allocation.supervisor_budget (
                service_schema text COLLATE "C" NOT NULL,
                budget_id text COLLATE "C" NOT NULL,
                limits_json jsonb NOT NULL,
                cpu integer NOT NULL DEFAULT 0,
                providers integer NOT NULL DEFAULT 0,
                waits integer NOT NULL DEFAULT 0,
                spend bigint NOT NULL DEFAULT 0,
                updated_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
                CONSTRAINT supervisor_budget_pkey PRIMARY KEY (service_schema, budget_id)
            );

            CREATE TABLE IF NOT EXISTS bifrost_allocation.supervisor_launch (
                service_schema text COLLATE "C" NOT NULL,
                launch_id uuid NOT NULL,
                work_id uuid NOT NULL,
                tenant text COLLATE "C" NOT NULL,
                scope text COLLATE "C" NOT NULL,
                generation bigint NOT NULL,
                invocation_id uuid NOT NULL,
                budget_id text COLLATE "C" NOT NULL,
                launch_number integer NOT NULL,
                phase integer NOT NULL,
                metered boolean NOT NULL DEFAULT false,
                dependency_key text COLLATE "C" NULL,
                dependency_held boolean NOT NULL DEFAULT false,
                dependency_wake_until timestamp with time zone NULL,
                wait_until timestamp with time zone NULL,
                outcome_kind integer NULL,
                wait_count bigint NOT NULL DEFAULT 0,
                payload jsonb NOT NULL,
                updated_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
                CONSTRAINT supervisor_launch_pkey PRIMARY KEY (service_schema, launch_id)
            );

            CREATE INDEX IF NOT EXISTS supervisor_launch_work_idx
                ON bifrost_allocation.supervisor_launch (service_schema, work_id, launch_number DESC);

            CREATE INDEX IF NOT EXISTS supervisor_launch_active_budget_idx
                ON bifrost_allocation.supervisor_launch (service_schema, budget_id, tenant, phase)
                WHERE phase <> 2;

            CREATE INDEX IF NOT EXISTS supervisor_launch_active_dep_idx
                ON bifrost_allocation.supervisor_launch (service_schema, dependency_key)
                WHERE phase <> 2;

            CREATE TABLE IF NOT EXISTS bifrost_allocation.launch_output (
                service_schema text COLLATE "C" NOT NULL,
                launch_id uuid NOT NULL,
                effect_id uuid NOT NULL,
                activation_id text COLLATE "C" NOT NULL,
                executable_digest text COLLATE "C" NOT NULL,
                result_json text NOT NULL,
                expires_at timestamp with time zone NOT NULL,
                CONSTRAINT launch_output_pkey PRIMARY KEY (service_schema, launch_id)
            );

            CREATE INDEX IF NOT EXISTS launch_output_expires_idx
                ON bifrost_allocation.launch_output (service_schema, expires_at);

            CREATE TABLE IF NOT EXISTS bifrost_allocation.dependency_bucket (
                service_schema text COLLATE "C" NOT NULL,
                dependency_key text COLLATE "C" NOT NULL,
                quota_json jsonb NOT NULL,
                tokens numeric NOT NULL,
                refilled_at timestamp with time zone NOT NULL,
                operator_adjusted boolean NOT NULL DEFAULT false,
                previous_quota_json jsonb NULL,
                adjusted_at timestamp with time zone NULL,
                CONSTRAINT dependency_bucket_pkey PRIMARY KEY (service_schema, dependency_key)
            );

            CREATE TABLE IF NOT EXISTS bifrost_allocation.inline_operation (
                service_schema text COLLATE "C" NOT NULL,
                operation_id text COLLATE "C" NOT NULL,
                tenant text COLLATE "C" NOT NULL,
                work_id uuid NOT NULL,
                launch_id uuid NOT NULL,
                resource_key text COLLATE "C" NOT NULL,
                phase integer NOT NULL,
                holding boolean NOT NULL DEFAULT false,
                reason text NULL,
                retry_at timestamp with time zone NULL,
                payload jsonb NOT NULL,
                CONSTRAINT inline_operation_pkey PRIMARY KEY (service_schema, operation_id)
            );

            CREATE INDEX IF NOT EXISTS inline_operation_holding_resource_idx
                ON bifrost_allocation.inline_operation (service_schema, resource_key)
                WHERE holding;

            CREATE INDEX IF NOT EXISTS inline_operation_holding_launch_idx
                ON bifrost_allocation.inline_operation (service_schema, launch_id)
                WHERE holding;

            CREATE INDEX IF NOT EXISTS inline_operation_work_idx
                ON bifrost_allocation.inline_operation (service_schema, work_id);

            CREATE INDEX IF NOT EXISTS inline_operation_waiter_idx
                ON bifrost_allocation.inline_operation (service_schema, resource_key, retry_at)
                WHERE reason = 'operation-capacity';

            CREATE TABLE IF NOT EXISTS bifrost_allocation.dependency_transition (
                service_schema text COLLATE "C" NOT NULL,
                work_id uuid NOT NULL,
                revision bigint NOT NULL,
                launch_number integer NOT NULL,
                recorded_at timestamp with time zone NOT NULL,
                phase integer NOT NULL,
                retired boolean NOT NULL,
                permit_held boolean NOT NULL,
                wait_count bigint NOT NULL,
                CONSTRAINT dependency_transition_pkey PRIMARY KEY (service_schema, work_id, revision)
            );

            CREATE TABLE IF NOT EXISTS bifrost_allocation.batch_group (
                service_schema text COLLATE "C" NOT NULL,
                group_id uuid NOT NULL,
                budget text COLLATE "C" NOT NULL,
                partition_key text COLLATE "C" NOT NULL,
                is_open boolean NOT NULL,
                settled boolean NOT NULL DEFAULT false,
                has_review boolean NOT NULL DEFAULT false,
                activation_id text COLLATE "C" NOT NULL,
                check_at timestamp with time zone NULL,
                cleanup_at timestamp with time zone NULL,
                payload jsonb NOT NULL,
                CONSTRAINT batch_group_pkey PRIMARY KEY (service_schema, group_id)
            );

            CREATE INDEX IF NOT EXISTS batch_group_open_partition_idx
                ON bifrost_allocation.batch_group (service_schema, partition_key)
                WHERE is_open;

            CREATE INDEX IF NOT EXISTS batch_group_check_idx
                ON bifrost_allocation.batch_group (service_schema, check_at, group_id)
                WHERE check_at IS NOT NULL;

            CREATE INDEX IF NOT EXISTS batch_group_cleanup_idx
                ON bifrost_allocation.batch_group (service_schema, cleanup_at)
                WHERE cleanup_at IS NOT NULL;

            CREATE TABLE IF NOT EXISTS bifrost_allocation.batch_item (
                service_schema text COLLATE "C" NOT NULL,
                item_id uuid NOT NULL,
                tenant text COLLATE "C" NOT NULL,
                budget text COLLATE "C" NOT NULL,
                partition_key text COLLATE "C" NOT NULL,
                group_id uuid NOT NULL,
                pending boolean NOT NULL,
                state integer NOT NULL,
                payload jsonb NOT NULL,
                CONSTRAINT batch_item_pkey PRIMARY KEY (service_schema, item_id)
            );

            CREATE INDEX IF NOT EXISTS batch_item_pending_budget_idx
                ON bifrost_allocation.batch_item (service_schema, budget)
                WHERE pending;

            CREATE INDEX IF NOT EXISTS batch_item_pending_partition_idx
                ON bifrost_allocation.batch_item (service_schema, partition_key)
                WHERE pending;

            CREATE INDEX IF NOT EXISTS batch_item_group_idx
                ON bifrost_allocation.batch_item (service_schema, group_id);

            CREATE TABLE IF NOT EXISTS bifrost_allocation.reconciliation_case (
                service_schema text COLLATE "C" NOT NULL,
                case_id text COLLATE "C" NOT NULL,
                tenant text COLLATE "C" NOT NULL,
                scope text COLLATE "C" NOT NULL,
                generation bigint NOT NULL,
                invocation_id uuid NOT NULL,
                revision bigint NOT NULL,
                reason text NOT NULL,
                opened_at timestamp with time zone NOT NULL,
                recovered_by text NULL,
                recovered_at timestamp with time zone NULL,
                CONSTRAINT reconciliation_case_pkey PRIMARY KEY (service_schema, case_id)
            );

            CREATE TABLE IF NOT EXISTS bifrost_allocation.inference_evidence (
                service_schema text COLLATE "C" NOT NULL,
                evidence_id text COLLATE "C" NOT NULL,
                payload jsonb NOT NULL,
                CONSTRAINT inference_evidence_pkey PRIMARY KEY (service_schema, evidence_id)
            );
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 45,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
