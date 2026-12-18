// =============================================================================
// <copyright file="20261204000007_KernelEmissionAndDeliveryReceipts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds pure-SQL <c>workflow_delivery_receipt</c> and <c>workflow_emission_receipt</c> tables in
/// <c>bifrost_server</c> for idempotent producer starts and terminal message emissions (#575, #593 Layer 6).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261204000007_KernelEmissionAndDeliveryReceipts")]
internal sealed class KernelEmissionAndDeliveryReceipts : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string DeliveryAndEmissionReceiptTables = """
        CREATE TABLE bifrost_server.workflow_delivery_receipt (
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            delivery_id uuid NOT NULL,
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            delivery_key text COLLATE "C" NOT NULL,
            state_schema text COLLATE "C" NOT NULL,
            service_name text COLLATE "C" NOT NULL,
            payload jsonb NOT NULL,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            CONSTRAINT workflow_delivery_receipt_pkey PRIMARY KEY (service_schema, delivery_id)
        );

        CREATE INDEX workflow_delivery_receipt_run_idx
            ON bifrost_server.workflow_delivery_receipt (service_schema, tenant, scope, generation);

        CREATE TABLE bifrost_server.workflow_emission_receipt (
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            emission_id uuid NOT NULL,
            tenant text COLLATE "C" NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            end_node text COLLATE "C" NOT NULL,
            revision bigint NOT NULL,
            message_schema text COLLATE "C" NOT NULL,
            message_version integer NOT NULL,
            codec_digest text COLLATE "C" NOT NULL,
            payload_digest text COLLATE "C" NOT NULL,
            payload jsonb NOT NULL,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            CONSTRAINT workflow_emission_receipt_pkey PRIMARY KEY (service_schema, emission_id)
        );

        CREATE INDEX workflow_emission_receipt_run_idx
            ON bifrost_server.workflow_emission_receipt (service_schema, tenant, scope, generation, revision);
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(DeliveryAndEmissionReceiptTables);
    }
}
