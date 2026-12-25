// =============================================================================
// <copyright file="20261222000010_CrossDomainInvocations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds durable cross-domain invocation outbox and inbox tables for Revision 14 Item 2 (Issue #652).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261222000010_CrossDomainInvocations")]
internal sealed class CrossDomainInvocations : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_server.domain_invocation_outbox (
                invocation_id uuid PRIMARY KEY,
                source_domain text COLLATE "C" NOT NULL,
                target_domain text COLLATE "C" NOT NULL,
                source_run_id uuid NOT NULL,
                source_visit_id uuid NOT NULL,
                source_epoch bigint NOT NULL CHECK (source_epoch >= 1),
                contract_digest text COLLATE "C" NOT NULL,
                request_fingerprint bytea NOT NULL,
                request_payload jsonb NOT NULL,
                state smallint NOT NULL DEFAULT 0 CHECK (state IN (0, 1, 2)),
                reply_fingerprint bytea,
                reply_payload jsonb,
                reply_applied_at timestamptz,
                created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                UNIQUE (source_run_id, source_visit_id)
            );

            CREATE INDEX domain_invocation_outbox_waiting_idx
                ON bifrost_server.domain_invocation_outbox (target_domain, created_at)
                WHERE state = 0;

            CREATE TABLE bifrost_server.domain_invocation_inbox (
                invocation_id uuid PRIMARY KEY,
                source_domain text COLLATE "C" NOT NULL,
                target_domain text COLLATE "C" NOT NULL,
                source_run_id uuid NOT NULL,
                source_visit_id uuid NOT NULL,
                contract_digest text COLLATE "C" NOT NULL,
                request_fingerprint bytea NOT NULL,
                target_run_id uuid NOT NULL,
                state smallint NOT NULL DEFAULT 0 CHECK (state IN (0, 1)),
                reply_fingerprint bytea,
                reply_payload jsonb,
                reply_delivered_at timestamptz,
                received_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );

            CREATE INDEX domain_invocation_inbox_undelivered_idx
                ON bifrost_server.domain_invocation_inbox (source_domain, received_at)
                WHERE state = 1 AND reply_delivered_at IS NULL;
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
