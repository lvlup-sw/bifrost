// =============================================================================
// <copyright file="20261204000046_StandaloneAndSupervisedVisits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Adds pure-SQL tables in <c>bifrost_allocation</c> for standalone and supervised dispatch visits, committed work
/// results, allocator-backed coordinator records, and standalone PostgreSQL internal wake and handled-message queues
/// so <c>LevelUp.Bifrost.Durable</c> operates with zero Marten or Wolverine dependencies (#575, #593).
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000046_StandaloneAndSupervisedVisits")]
internal sealed class StandaloneAndSupervisedVisits : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE IF NOT EXISTS bifrost_allocation.visit_record (
                service_schema text COLLATE "C" NOT NULL,
                invocation_id uuid NOT NULL,
                tenant text COLLATE "C" NOT NULL,
                scope text COLLATE "C" NOT NULL,
                generation bigint NOT NULL,
                work_id uuid NULL,
                operation_key text COLLATE "C" NULL,
                delivery_id uuid NULL,
                phase integer NOT NULL,
                pool text COLLATE "C" NOT NULL,
                payload jsonb NOT NULL,
                updated_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
                CONSTRAINT visit_record_pkey PRIMARY KEY (service_schema, invocation_id)
            );

            CREATE INDEX IF NOT EXISTS visit_record_work_idx
                ON bifrost_allocation.visit_record (service_schema, work_id)
                WHERE work_id IS NOT NULL;

            CREATE INDEX IF NOT EXISTS visit_record_scope_op_idx
                ON bifrost_allocation.visit_record (service_schema, tenant, scope, operation_key);

            CREATE INDEX IF NOT EXISTS visit_record_delivery_idx
                ON bifrost_allocation.visit_record (service_schema, delivery_id)
                WHERE delivery_id IS NOT NULL;

            CREATE TABLE IF NOT EXISTS bifrost_allocation.work_result (
                service_schema text COLLATE "C" NOT NULL,
                result_id text COLLATE "C" NOT NULL,
                work_id uuid NULL,
                revision bigint NOT NULL DEFAULT 0,
                payload jsonb NOT NULL,
                recorded_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
                CONSTRAINT work_result_pkey PRIMARY KEY (service_schema, result_id)
            );

            CREATE INDEX IF NOT EXISTS work_result_work_idx
                ON bifrost_allocation.work_result (service_schema, work_id)
                WHERE work_id IS NOT NULL;

            CREATE TABLE IF NOT EXISTS bifrost_allocation.coordinator_record (
                service_schema text COLLATE "C" NOT NULL,
                record_kind text COLLATE "C" NOT NULL,
                record_id text COLLATE "C" NOT NULL,
                tenant text COLLATE "C" NULL,
                scope text COLLATE "C" NULL,
                run_id uuid NULL,
                sequence bigint NULL,
                parent_id uuid NULL,
                signal_name text COLLATE "C" NULL,
                payload jsonb NOT NULL,
                updated_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
                CONSTRAINT coordinator_record_pkey PRIMARY KEY (service_schema, record_kind, record_id)
            );

            CREATE INDEX IF NOT EXISTS coordinator_record_scope_idx
                ON bifrost_allocation.coordinator_record (service_schema, record_kind, tenant, scope)
                WHERE tenant IS NOT NULL;

            CREATE INDEX IF NOT EXISTS coordinator_record_run_seq_idx
                ON bifrost_allocation.coordinator_record (service_schema, record_kind, run_id, sequence)
                WHERE run_id IS NOT NULL;

            CREATE UNIQUE INDEX IF NOT EXISTS coordinator_history_sequence_idx
                ON bifrost_allocation.coordinator_record (service_schema, run_id, sequence)
                WHERE record_kind = 'history';

            CREATE TABLE IF NOT EXISTS bifrost_allocation.legacy_import (
                service_schema text COLLATE "C" PRIMARY KEY,
                recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );

            CREATE INDEX IF NOT EXISTS coordinator_record_parent_idx
                ON bifrost_allocation.coordinator_record (service_schema, record_kind, parent_id)
                WHERE parent_id IS NOT NULL;

            CREATE TABLE IF NOT EXISTS bifrost_allocation.internal_message (
                service_schema text COLLATE "C" NOT NULL,
                message_id uuid NOT NULL,
                queue_name text COLLATE "C" NOT NULL,
                message_kind text COLLATE "C" NOT NULL,
                payload jsonb NOT NULL,
                headers jsonb NULL,
                not_before timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
                attempts integer NOT NULL DEFAULT 0,
                lease_until timestamp with time zone NULL,
                created_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
                CONSTRAINT internal_message_pkey PRIMARY KEY (service_schema, message_id)
            );

            CREATE INDEX IF NOT EXISTS internal_message_due_idx
                ON bifrost_allocation.internal_message (service_schema, queue_name, not_before);

            CREATE TABLE IF NOT EXISTS bifrost_allocation.handled_message (
                service_schema text COLLATE "C" NOT NULL,
                message_id uuid NOT NULL,
                keep_until timestamp with time zone NOT NULL,
                handled_at timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
                CONSTRAINT handled_message_pkey PRIMARY KEY (service_schema, message_id)
            );

            CREATE INDEX IF NOT EXISTS handled_message_keep_idx
                ON bifrost_allocation.handled_message (service_schema, keep_until);
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 46,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
