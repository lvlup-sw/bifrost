// =============================================================================
// <copyright file="20261204000030_RemoteAdmissionV1.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Adds the versioned <c>bifrost_allocation.admit_remote_v1</c> and <c>bifrost_allocation.remote_admission_contract_v1</c>
/// PL/pgSQL entry points so application domain transactions can admit jobs and workflow starts atomically with a
/// major/minor contract handshake and transactional <c>pg_notify</c> wake delivery while decoupling client minor
/// versions from internal <c>Bifrost.Server</c> allocator migrations.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000030_RemoteAdmissionV1")]
internal sealed class RemoteAdmissionV1 : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE OR REPLACE FUNCTION bifrost_allocation.remote_admission_contract_v1(
                OUT major_version integer,
                OUT minor_version integer)
            LANGUAGE plpgsql STABLE AS $$
            DECLARE
                override_raw text := NULLIF(current_setting('bifrost.remote_admission_server_version', true), '');
            BEGIN
                IF override_raw IS NOT NULL THEN
                    major_version := split_part(override_raw, '.', 1)::integer;
                    minor_version := split_part(override_raw, '.', 2)::integer;
                ELSE
                    major_version := 1;
                    minor_version := 0;
                END IF;
            END
            $$;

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

                INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
                VALUES (p_pool, 65536, 65536, 'fifo:1')
                ON CONFLICT (pool) DO UPDATE
                SET workflow_capacity = coalesce(bifrost_allocation.pool.workflow_capacity, 65536),
                    workflow_tenant_capacity = coalesce(bifrost_allocation.pool.workflow_tenant_capacity, 65536),
                    virtual_policy = CASE
                        WHEN bifrost_allocation.pool.workflow_capacity IS NULL AND bifrost_allocation.pool.relaxed_version = 0
                            THEN coalesce(bifrost_allocation.pool.virtual_policy, 'fifo:1')
                        ELSE bifrost_allocation.pool.virtual_policy
                    END
                WHERE bifrost_allocation.pool.workflow_capacity IS NULL;

                SELECT coalesce(p.workflow_capacity, 65536), coalesce(p.workflow_tenant_capacity, 65536)
                INTO v_pool_cap, v_tenant_cap
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR KEY SHARE;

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
                            AND i.fairness_key IS NOT DISTINCT FROM p_fairness_key)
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
            value: 30,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
