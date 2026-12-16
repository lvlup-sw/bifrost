// =============================================================================
// <copyright file="20261204000042_RemoteAdmissionCapacityLock.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Serializes remote admissions per pool inside <c>bifrost_allocation.admit_remote_v1</c> by locking the
/// <c>bifrost_allocation.pool</c> row <c>FOR NO KEY UPDATE</c> before any generation or intent write and
/// touching the pool row when a <c>workflow_pending</c> entry is inserted, preventing concurrent
/// <c>READ COMMITTED</c> or <c>REPEATABLE READ</c> admissions from exceeding <c>workflow_capacity</c> or
/// <c>workflow_tenant_capacity</c>.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000042_RemoteAdmissionCapacityLock")]
internal sealed class RemoteAdmissionCapacityLock : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE OR REPLACE FUNCTION bifrost_allocation.admit_remote_v1(
                p_client_major integer,
                p_client_minor integer,
                p_tenant text,
                p_scope text,
                p_generation bigint,
                p_invocation_id uuid,
                p_pool text,
                p_operation_key text,
                p_request_fingerprint bytea,
                p_payload text,
                p_deadline timestamptz,
                p_fairness_key text DEFAULT NULL,
                p_first_grant_after timestamptz DEFAULT NULL,
                p_priority integer DEFAULT 0,
                OUT status text,
                OUT invocation_id uuid,
                OUT work_id uuid,
                OUT admitted_at timestamptz,
                OUT server_major integer,
                OUT server_minor integer)
            LANGUAGE plpgsql AS $$
            DECLARE
                v_current_gen bigint;
                v_inserted integer;
                v_existing_inv uuid;
                v_existing_work uuid;
                v_existing_admitted timestamptz;
                v_matches boolean;
                v_pool_cap integer;
                v_tenant_cap integer;
            BEGIN
                SELECT c.major_version, c.minor_version
                INTO server_major, server_minor
                FROM bifrost_allocation.remote_admission_contract_v1() AS c;

                IF p_client_major IS NULL OR p_client_minor IS NULL OR p_client_major <> server_major THEN
                    RAISE EXCEPTION 'BIFROST_REMOTE_ADMISSION_MAJOR_MISMATCH:client=%.%,server=%.%',
                        coalesce(p_client_major, -1), coalesce(p_client_minor, -1), server_major, server_minor
                        USING ERRCODE = '22023';
                END IF;

                IF p_client_minor < 0 OR p_client_minor > server_minor THEN
                    RAISE EXCEPTION 'BIFROST_REMOTE_ADMISSION_MINOR_UNSUPPORTED:client=%.%,server=%.%',
                        p_client_major, p_client_minor, server_major, server_minor
                        USING ERRCODE = '22023';
                END IF;

                IF p_generation IS NULL OR p_generation <= 0 THEN
                    RAISE EXCEPTION 'Generation must be positive.' USING ERRCODE = '22023';
                END IF;

                SELECT p.workflow_capacity, coalesce(p.workflow_tenant_capacity, p.workflow_capacity)
                INTO v_pool_cap, v_tenant_cap
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                  AND p.workflow_capacity IS NOT NULL
                FOR NO KEY UPDATE;

                IF v_pool_cap IS NULL THEN
                    RAISE EXCEPTION 'BIFROST_UNPROVISIONED_POOL:%', coalesce(p_pool, '(null)')
                        USING ERRCODE = '22023';
                END IF;

                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                VALUES (p_tenant, p_scope, p_generation)
                ON CONFLICT (tenant, scope) DO NOTHING;

                SELECT g.generation INTO v_current_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = p_scope
                FOR SHARE;

                IF v_current_gen > p_generation THEN
                    status := 'Superseded';
                    invocation_id := p_invocation_id;
                    work_id := NULL;
                    admitted_at := NULL;
                    RETURN;
                ELSIF v_current_gen IS NULL OR v_current_gen <> p_generation THEN
                    status := 'UnknownGeneration';
                    invocation_id := p_invocation_id;
                    work_id := NULL;
                    admitted_at := NULL;
                    RETURN;
                END IF;

                INSERT INTO bifrost_allocation.intent
                    (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key, first_grant_after)
                VALUES
                    (p_tenant, p_invocation_id, p_scope, p_generation, p_pool, p_operation_key, p_request_fingerprint, p_payload, p_deadline, p_fairness_key, p_first_grant_after)
                ON CONFLICT DO NOTHING;
                GET DIAGNOSTICS v_inserted = ROW_COUNT;

                IF v_inserted = 0 THEN
                    SELECT i.invocation_id, i.work_id, i.admitted_at,
                           (i.scope = p_scope AND i.generation = p_generation AND i.pool = p_pool
                            AND i.operation_key = p_operation_key AND i.request_fingerprint = p_request_fingerprint
                            AND i.fairness_key IS NOT DISTINCT FROM p_fairness_key
                            AND i.first_grant_after IS NOT DISTINCT FROM p_first_grant_after)
                    INTO v_existing_inv, v_existing_work, v_existing_admitted, v_matches
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = p_tenant
                      AND (i.invocation_id = p_invocation_id OR (i.scope = p_scope AND i.pool = p_pool AND i.operation_key = p_operation_key))
                    ORDER BY (i.invocation_id = p_invocation_id) DESC
                    LIMIT 1;

                    IF NOT coalesce(v_matches, false) THEN
                        status := 'Conflict';
                        invocation_id := coalesce(v_existing_inv, p_invocation_id);
                        work_id := NULL;
                        admitted_at := NULL;
                        RETURN;
                    END IF;

                    status := 'Duplicate';
                    invocation_id := v_existing_inv;
                    work_id := v_existing_work;
                    admitted_at := v_existing_admitted;
                    RETURN;
                END IF;

                INSERT INTO bifrost_allocation.workflow_pending (tenant, invocation_id, pool, priority)
                SELECT p_tenant, p_invocation_id, p_pool, coalesce(p_priority, 0)
                WHERE (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool LIMIT v_pool_cap) AS c1) < v_pool_cap
                  AND (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant LIMIT v_tenant_cap) AS c2) < v_tenant_cap;
                GET DIAGNOSTICS v_inserted = ROW_COUNT;

                IF v_inserted = 0 THEN
                    DELETE FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = p_tenant AND i.invocation_id = p_invocation_id AND i.work_id IS NULL;
                    status := 'PendingOverloaded';
                    invocation_id := p_invocation_id;
                    work_id := NULL;
                    admitted_at := NULL;
                    RETURN;
                END IF;

                UPDATE bifrost_allocation.pool
                SET workflow_capacity = workflow_capacity
                WHERE pool = p_pool;

                PERFORM pg_notify('bifrost_pool_wake', p_pool);

                status := 'Recorded';
                invocation_id := p_invocation_id;
                work_id := NULL;
                admitted_at := NULL;
            END
            $$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 42,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
