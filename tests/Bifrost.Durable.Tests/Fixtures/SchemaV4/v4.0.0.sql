SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

CREATE SCHEMA bifrost_allocator_history;

CREATE SCHEMA bifrost_catalog_history;

CREATE SCHEMA bifrost_control_history;

CREATE SCHEMA bifrost_effects_history;

CREATE SCHEMA bifrost_runner_history;

CREATE SCHEMA bifrost_scheduler_history;

CREATE SCHEMA strategos_allocation;

CREATE SCHEMA strategos_effects;

CREATE SCHEMA strategos_recovery;

CREATE SCHEMA strategos_recovery_control;

CREATE SCHEMA strategos_schedule;

CREATE SCHEMA strategos_worker_runner;

CREATE FUNCTION strategos_allocation.log_admitted_work() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM strategos_allocation.record_work_history(NEW.tenant, NEW.work_id, 'admitted', NEW.admitted_at,
        jsonb_build_object('state','pending','attempts',0,'failures',0,'waits',0,'permit',false,
            'eligible',NEW.first_grant_after));
    RETURN NULL;
END
$$;

CREATE FUNCTION strategos_allocation.log_work_attempt() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM strategos_allocation.record_work_history(NEW.tenant, NEW.work_id,
        CASE NEW.kind WHEN 1 THEN 'lease-granted' ELSE 'lease-expired' END, NEW.recorded_at,
        jsonb_build_object('attempts', NEW.attempt));
    RETURN NULL;
END
$$;

CREATE FUNCTION strategos_allocation.log_work_outcome() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM strategos_allocation.record_work_history(NEW.tenant, NEW.work_id, 'outcome', NEW.recorded_at,
        jsonb_build_object('state', CASE NEW.outcome_kind WHEN 1 THEN 'succeeded' WHEN 2 THEN 'failed'
            WHEN 3 THEN 'cancelled' WHEN 4 THEN 'review-required' WHEN 5 THEN 'superseded' END,
            'terminal', true, 'eligible', NULL, 'failureCode', CASE WHEN NEW.outcome_kind = 2 THEN
                CASE WHEN NEW.reason = 'DeadlineElapsed' THEN 'DeadlineElapsed' ELSE 'ExecutionFailed' END END),
        NEW.lease_id IS NOT NULL AND NEW.outcome_kind = 2 AND NEW.reason IS DISTINCT FROM 'DeadlineElapsed',
        NEW.decision_id, NEW.actor, NEW.decision_reason);
    RETURN NULL;
END
$$;

CREATE FUNCTION strategos_allocation.record_work_history(p_tenant text, p_work uuid, p_kind text, p_at timestamp with time zone, p_change jsonb, p_failure boolean DEFAULT false, p_decision uuid DEFAULT NULL::uuid, p_actor text DEFAULT NULL::text, p_evidence text DEFAULT NULL::text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE previous strategos_allocation.work_history%ROWTYPE;
DECLARE next_snapshot jsonb;
BEGIN
    PERFORM 1 FROM strategos_allocation.intent WHERE tenant = p_tenant AND work_id = p_work FOR NO KEY UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'Work history requires an issued work receipt'; END IF;
    SELECT * INTO previous FROM strategos_allocation.work_history
        WHERE tenant = p_tenant AND work_id = p_work ORDER BY revision DESC LIMIT 1;
    next_snapshot := coalesce(previous.snapshot, '{}'::jsonb) || p_change;
    IF previous.snapshot->>'terminal' = 'true' AND p_kind <> 'outcome' THEN
        next_snapshot := next_snapshot || jsonb_build_object('state',previous.snapshot->'state','eligible',NULL);
    END IF;
    IF p_failure AND next_snapshot->>'failures' IS NOT NULL
        AND (p_kind <> 'outcome' OR NOT (next_snapshot ? 'launch')) THEN
        next_snapshot := next_snapshot || jsonb_build_object('failures', (next_snapshot->>'failures')::bigint + 1);
    END IF;
    INSERT INTO strategos_allocation.work_history VALUES (p_tenant, p_work, coalesce(previous.revision, 0) + 1,
        p_kind, p_at, next_snapshot, coalesce(previous.from_admission, p_kind = 'admitted'), p_decision, p_actor, p_evidence);
END
$$;

CREATE FUNCTION strategos_allocation.remember_lease() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.lease_id IS NOT NULL THEN
        NEW.ever_leased := true;
    ELSIF TG_OP = 'UPDATE' THEN
        NEW.ever_leased := OLD.ever_leased;
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION strategos_recovery_control.guard_quartz_mutation() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path TO 'pg_catalog'
    AS $$
BEGIN
    PERFORM 1 FROM strategos_recovery_control.quartz_issued_epoch(TG_TABLE_SCHEMA::name);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Quartz login does not own the current recovery epoch' USING ERRCODE = '42501';
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION strategos_recovery_control.quartz_issued_epoch(store name) RETURNS TABLE(installation text, epoch bigint)
    LANGUAGE sql SECURITY DEFINER
    SET search_path TO 'pg_catalog'
    AS $$
    SELECT active.installation, active.epoch
    FROM strategos_recovery_control.quartz_login AS issued
    JOIN strategos_recovery_control.installation AS active
        ON active.installation = issued.installation AND active.epoch = issued.epoch
    JOIN pg_catalog.pg_roles AS login ON login.oid = issued.login_oid
    WHERE issued.schema_name = store AND issued.login_oid = SESSION_USER::regrole::oid
        AND active.phase IN (0, 2)
        AND login.rolcanlogin AND NOT login.rolsuper AND NOT login.rolcreaterole AND NOT login.rolcreatedb
        AND NOT login.rolreplication AND NOT login.rolbypassrls
        AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = login.oid)
        AND NOT pg_catalog.has_schema_privilege(login.oid, store::text, 'CREATE')
        AND NOT pg_catalog.has_schema_privilege(login.oid, 'strategos_recovery_control', 'CREATE')
        AND NOT pg_catalog.has_table_privilege(login.oid, 'strategos_recovery_control.quartz_login', 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
        AND NOT pg_catalog.has_table_privilege(login.oid, 'strategos_recovery_control.installation', 'INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
    FOR SHARE OF active
$$;

CREATE FUNCTION strategos_schedule.log_calendar_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE lifecycle integer := coalesce((NEW.body->>'Lifecycle')::integer,0);
DECLARE change_kind text;
BEGIN
    IF TG_OP = 'INSERT' THEN change_kind := 'Registered';
    ELSIF NEW.generation <> OLD.generation THEN change_kind := 'Replaced';
    ELSIF lifecycle IS DISTINCT FROM coalesce((OLD.body->>'Lifecycle')::integer,0) THEN
        change_kind := CASE lifecycle WHEN 0 THEN 'Resumed' WHEN 1 THEN 'Paused' WHEN 2 THEN 'Removed' END;
    ELSE RETURN NULL;
    END IF;
    PERFORM strategos_schedule.record_change(NEW.service,NEW.tenant,NEW.schedule_key,change_kind,NEW.generation,
        coalesce((NEW.body->>'Revision')::bigint,0));
    RETURN NULL;
END
$$;

CREATE FUNCTION strategos_schedule.log_occurrence_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE rev bigint := coalesce((NEW.body->>'ScheduleRevision')::bigint,0);
BEGIN
    IF TG_OP = 'INSERT' AND NEW.is_manual THEN
        PERFORM strategos_schedule.record_change(NEW.service,NEW.tenant,NEW.schedule_key,'Triggered',NEW.generation,
            rev,NEW.id);
        RETURN NULL;
    END IF;
    IF TG_OP = 'INSERT' OR NEW.disposition IS DISTINCT FROM OLD.disposition OR NEW.work_id IS DISTINCT FROM OLD.work_id OR
        (OLD.lease_token IS NOT NULL AND NEW.lease_token IS NULL AND NOT NEW.archived) THEN
        PERFORM strategos_schedule.record_change(NEW.service,NEW.tenant,NEW.schedule_key,'Occurrence',NEW.generation,
            rev,NEW.id,NEW.work_id,NEW.disposition);
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION strategos_schedule.record_change(s text, t text, k text, event_kind text, gen bigint, rev bigint, occurrence text DEFAULT NULL::text, work uuid DEFAULT NULL::uuid, status smallint DEFAULT NULL::smallint, missed bigint DEFAULT NULL::bigint, policy text DEFAULT NULL::text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE position bigint;
DECLARE epoch uuid;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(jsonb_build_array(s,t,k)::text, 461106));
    SELECT sequence + 1, history_id INTO position, epoch FROM strategos_schedule.calendar_change
        WHERE service=s AND tenant=t AND schedule_key=k ORDER BY sequence DESC LIMIT 1;
    IF NOT FOUND THEN position := 1; epoch := gen_random_uuid(); END IF;
    INSERT INTO strategos_schedule.calendar_change VALUES (s,t,k,position,event_kind,clock_timestamp(),gen,rev,
        occurrence,work,status,missed,policy,epoch);
    IF position > 1024 THEN
        DELETE FROM strategos_schedule.calendar_change WHERE service=s AND tenant=t AND schedule_key=k AND sequence=position-1024;
    END IF;
END
$$;

CREATE FUNCTION strategos_schedule.retain_transferred_schedule() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'The transferred schedule is read-only' USING ERRCODE = '23514';
END;
$$;

SET default_tablespace = '';

SET default_table_access_method = heap;

CREATE TABLE bifrost_allocator_history.history (
    "MigrationId" character varying(150) NOT NULL,
    "ProductVersion" character varying(32) NOT NULL
);

CREATE TABLE bifrost_catalog_history.history (
    "MigrationId" character varying(150) NOT NULL,
    "ProductVersion" character varying(32) NOT NULL
);

CREATE TABLE bifrost_control_history.history (
    "MigrationId" character varying(150) NOT NULL,
    "ProductVersion" character varying(32) NOT NULL
);

CREATE TABLE bifrost_effects_history.history (
    "MigrationId" character varying(150) NOT NULL,
    "ProductVersion" character varying(32) NOT NULL
);

CREATE TABLE bifrost_runner_history.history (
    "MigrationId" character varying(150) NOT NULL,
    "ProductVersion" character varying(32) NOT NULL
);

CREATE TABLE bifrost_scheduler_history.history (
    "MigrationId" character varying(150) NOT NULL,
    "ProductVersion" character varying(32) NOT NULL
);

CREATE TABLE strategos_allocation.attempt_event (
    tenant text NOT NULL COLLATE pg_catalog."C",
    work_id uuid NOT NULL,
    sequence bigint NOT NULL,
    attempt bigint NOT NULL,
    kind smallint NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    lease_fingerprint bytea,
    outcome_revision bigint,
    CONSTRAINT attempt_event_check CHECK (((attempt > 0) AND (attempt <= sequence))),
    CONSTRAINT attempt_event_check1 CHECK (((kind = 1) = (lease_fingerprint IS NOT NULL))),
    CONSTRAINT attempt_event_completion_check CHECK (((kind = 3) = (outcome_revision IS NOT NULL))),
    CONSTRAINT attempt_event_kind_check CHECK ((kind = ANY (ARRAY[1, 2, 3]))),
    CONSTRAINT attempt_event_lease_fingerprint_check CHECK ((octet_length(lease_fingerprint) = 32)),
    CONSTRAINT attempt_event_sequence_check CHECK ((sequence > 0))
);

CREATE TABLE strategos_allocation.generation (
    tenant text NOT NULL COLLATE pg_catalog."C",
    scope text NOT NULL COLLATE pg_catalog."C",
    generation bigint NOT NULL,
    CONSTRAINT generation_generation_check CHECK ((generation > 0))
);

CREATE TABLE strategos_allocation.ingress_receipt (
    permit_id uuid NOT NULL,
    installation text NOT NULL COLLATE pg_catalog."C",
    epoch bigint NOT NULL,
    tenant text COLLATE pg_catalog."C",
    scope text COLLATE pg_catalog."C",
    operation_id uuid NOT NULL,
    CONSTRAINT ingress_receipt_check CHECK (((tenant IS NULL) = (scope IS NULL))),
    CONSTRAINT ingress_receipt_epoch_check CHECK ((epoch > 0))
);

CREATE TABLE strategos_allocation.intent (
    tenant text NOT NULL COLLATE pg_catalog."C",
    invocation_id uuid NOT NULL,
    scope text NOT NULL COLLATE pg_catalog."C",
    generation bigint NOT NULL,
    pool text NOT NULL COLLATE pg_catalog."C",
    operation_key text NOT NULL COLLATE pg_catalog."C",
    request_fingerprint bytea NOT NULL,
    payload text,
    deadline timestamp with time zone NOT NULL,
    work_id uuid,
    admitted_at timestamp with time zone,
    lease_id uuid,
    lease_expires_at timestamp with time zone,
    outcome_kind smallint,
    revision bigint DEFAULT 0 NOT NULL,
    receipt_replay_until timestamp with time zone,
    pruned_at timestamp with time zone,
    fairness_key text COLLATE pg_catalog."C",
    external_recheck_at timestamp with time zone,
    supervisor_waiting boolean,
    supervisor_retry_at timestamp with time zone,
    ever_leased boolean DEFAULT false,
    first_grant_after timestamp with time zone,
    CONSTRAINT intent_check CHECK (((work_id IS NULL) = (admitted_at IS NULL))),
    CONSTRAINT intent_check1 CHECK (((lease_id IS NULL) = (lease_expires_at IS NULL))),
    CONSTRAINT intent_check2 CHECK (((lease_id IS NULL) OR ((work_id IS NOT NULL) AND (outcome_kind IS NULL)))),
    CONSTRAINT intent_check3 CHECK (((outcome_kind IS NULL) = (revision = 0))),
    CONSTRAINT intent_check4 CHECK (((supervisor_retry_at IS NULL) OR (supervisor_waiting IS FALSE))),
    CONSTRAINT intent_fairness_key_check CHECK ((octet_length(fairness_key) <= 512)),
    CONSTRAINT intent_generation_check CHECK ((generation > 0)),
    CONSTRAINT intent_outcome_kind CHECK (((outcome_kind IS NULL) OR ((work_id IS NOT NULL) AND ((outcome_kind >= 1) AND (outcome_kind <= 5))))),
    CONSTRAINT intent_pruned_payload CHECK (((payload IS NULL) = (pruned_at IS NOT NULL))),
    CONSTRAINT intent_pruned_receipt CHECK (((pruned_at IS NULL) OR ((work_id IS NOT NULL) AND (outcome_kind IS NOT NULL) AND (outcome_kind = ANY (ARRAY[1, 2, 3, 5])) AND (receipt_replay_until IS NOT NULL) AND (pruned_at >= receipt_replay_until)))),
    CONSTRAINT intent_request_fingerprint_check CHECK ((octet_length(request_fingerprint) = 32)),
    CONSTRAINT intent_revision_check CHECK ((revision >= 0))
);

CREATE TABLE strategos_allocation.migration (
    version integer NOT NULL
);

CREATE TABLE strategos_allocation.outcome (
    tenant text NOT NULL COLLATE pg_catalog."C",
    work_id uuid NOT NULL,
    revision bigint NOT NULL,
    outcome_kind smallint NOT NULL,
    result_reference text,
    reason text,
    lease_id uuid,
    decision_id uuid,
    expected_revision bigint,
    actor text,
    decision_reason text,
    recorded_at timestamp with time zone NOT NULL,
    CONSTRAINT outcome_check CHECK (((outcome_kind = 1) = (result_reference IS NOT NULL))),
    CONSTRAINT outcome_check1 CHECK (((decision_id IS NULL) = (expected_revision IS NULL))),
    CONSTRAINT outcome_check2 CHECK (((decision_id IS NULL) = (actor IS NULL))),
    CONSTRAINT outcome_check3 CHECK (((decision_id IS NULL) = (decision_reason IS NULL))),
    CONSTRAINT outcome_check4 CHECK (((lease_id IS NULL) OR (decision_id IS NULL))),
    CONSTRAINT outcome_kind_check CHECK (((outcome_kind >= 1) AND (outcome_kind <= 5))),
    CONSTRAINT outcome_revision_check CHECK ((revision > 0))
);

CREATE TABLE strategos_allocation.pool (
    pool text NOT NULL COLLATE pg_catalog."C",
    workflow_capacity integer,
    workflow_tenant_capacity integer,
    last_workflow_tenant text COLLATE pg_catalog."C",
    fairness_pending integer,
    fairness_concurrency integer,
    relaxed_version integer DEFAULT 0 NOT NULL,
    relaxed_sizing_input integer DEFAULT 0 NOT NULL,
    relaxed_explicit boolean DEFAULT false NOT NULL,
    relaxed_stripes integer DEFAULT 0 NOT NULL,
    last_workflow_position bigint DEFAULT 0 NOT NULL,
    virtual_policy text,
    CONSTRAINT pool_check CHECK (((workflow_capacity IS NULL) = (workflow_tenant_capacity IS NULL))),
    CONSTRAINT pool_check1 CHECK (((fairness_pending IS NULL) = (fairness_concurrency IS NULL))),
    CONSTRAINT pool_check2 CHECK ((((relaxed_version = 0) AND (relaxed_sizing_input = 0) AND (NOT relaxed_explicit) AND (relaxed_stripes = 0)) OR ((relaxed_version = 1) AND (relaxed_sizing_input > 0) AND (workflow_capacity IS NOT NULL) AND (fairness_pending IS NULL) AND ((relaxed_stripes >= 1) AND (relaxed_stripes <= 1024)) AND ((relaxed_stripes & (relaxed_stripes - 1)) = 0)))),
    CONSTRAINT pool_fairness_concurrency_check CHECK ((fairness_concurrency > 0)),
    CONSTRAINT pool_fairness_pending_check CHECK ((fairness_pending > 0)),
    CONSTRAINT pool_last_workflow_position_check CHECK ((last_workflow_position >= 0)),
    CONSTRAINT pool_workflow_capacity_check CHECK ((workflow_capacity > 0)),
    CONSTRAINT pool_workflow_tenant_capacity_check CHECK ((workflow_tenant_capacity > 0))
);

CREATE TABLE strategos_allocation.work_history (
    tenant text NOT NULL COLLATE pg_catalog."C",
    work_id uuid NOT NULL,
    revision bigint NOT NULL,
    kind text NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    snapshot jsonb NOT NULL,
    from_admission boolean NOT NULL,
    decision_id uuid,
    actor text,
    evidence text,
    CONSTRAINT work_history_revision_check CHECK ((revision > 0))
);

CREATE TABLE strategos_allocation.workflow_pending (
    tenant text NOT NULL COLLATE pg_catalog."C",
    invocation_id uuid NOT NULL,
    pool text NOT NULL COLLATE pg_catalog."C",
    priority integer NOT NULL,
    "position" bigint NOT NULL,
    virtual_time bigint
);

ALTER TABLE strategos_allocation.workflow_pending ALTER COLUMN "position" ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME strategos_allocation.workflow_pending_position_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);

CREATE TABLE strategos_allocation.workload_receipt (
    permit_id uuid NOT NULL,
    installation text NOT NULL COLLATE pg_catalog."C",
    epoch bigint NOT NULL,
    tenant text COLLATE pg_catalog."C",
    scope text COLLATE pg_catalog."C",
    operation_id uuid NOT NULL,
    mutation smallint NOT NULL,
    CONSTRAINT workload_receipt_check CHECK (((tenant IS NULL) = (scope IS NULL))),
    CONSTRAINT workload_receipt_epoch_check CHECK ((epoch > 0)),
    CONSTRAINT workload_receipt_mutation_check CHECK ((mutation = ANY (ARRAY[1, 2])))
);

CREATE TABLE strategos_effects.decision (
    tenant text NOT NULL COLLATE pg_catalog."C",
    decision_id uuid NOT NULL,
    case_id uuid NOT NULL,
    case_revision bigint NOT NULL,
    actor text NOT NULL,
    reason text NOT NULL,
    fingerprint text NOT NULL,
    work_revision bigint,
    workflow_revision bigint
);

CREATE TABLE strategos_effects.event (
    tenant text NOT NULL COLLATE pg_catalog."C",
    case_id uuid NOT NULL,
    revision bigint NOT NULL,
    recorded_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    lease_id uuid,
    observation smallint,
    evidence text,
    proof_revision bigint
);

CREATE TABLE strategos_effects.migration (
    version integer NOT NULL
);

CREATE TABLE strategos_effects.outcome_effect (
    tenant text NOT NULL COLLATE pg_catalog."C",
    scope text NOT NULL COLLATE pg_catalog."C",
    generation bigint NOT NULL,
    invocation_id uuid NOT NULL,
    work_id uuid NOT NULL,
    outcome_revision bigint NOT NULL,
    case_id uuid NOT NULL,
    case_revision bigint NOT NULL,
    CONSTRAINT outcome_effect_generation_check CHECK ((generation > 0))
);

CREATE TABLE strategos_effects.publication_anchor (
    tenant text NOT NULL COLLATE pg_catalog."C",
    case_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    workflow_revision bigint NOT NULL,
    workflow_name text NOT NULL,
    workflow_version integer NOT NULL,
    graph_digest text NOT NULL,
    activation_id text NOT NULL,
    work_id uuid NOT NULL,
    outcome_revision bigint NOT NULL,
    CONSTRAINT publication_anchor_outcome_revision_check CHECK ((outcome_revision > 0)),
    CONSTRAINT publication_anchor_workflow_revision_check CHECK ((workflow_revision > 0)),
    CONSTRAINT publication_anchor_workflow_version_check CHECK ((workflow_version > 0))
);

CREATE TABLE strategos_effects.review_case (
    tenant text NOT NULL COLLATE pg_catalog."C",
    scope text NOT NULL COLLATE pg_catalog."C",
    generation bigint NOT NULL,
    invocation_id uuid NOT NULL,
    case_id uuid NOT NULL,
    work_id uuid,
    kind smallint NOT NULL,
    occurrence_id uuid,
    item_key text COLLATE pg_catalog."C",
    destination text COLLATE pg_catalog."C",
    account text COLLATE pg_catalog."C",
    adapter_version text COLLATE pg_catalog."C",
    payload_digest text,
    replay_ticks bigint,
    first_send_at timestamp with time zone,
    replay_until timestamp with time zone,
    last_send_revision bigint,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    revision bigint DEFAULT 1 NOT NULL,
    owner text,
    observation smallint,
    evidence text,
    proof_revision bigint,
    CONSTRAINT effect_case_fields CHECK ((((kind = 0) AND (work_id IS NULL) AND (occurrence_id IS NULL) AND (first_send_at IS NULL)) OR ((kind = ANY (ARRAY[1, 2, 3])) AND (work_id IS NOT NULL) AND (occurrence_id IS NOT NULL) AND (item_key IS NOT NULL) AND (destination IS NOT NULL) AND (account IS NOT NULL) AND (adapter_version IS NOT NULL) AND (payload_digest IS NOT NULL) AND (replay_ticks IS NOT NULL) AND (first_send_at IS NOT NULL) AND (replay_until IS NOT NULL) AND (last_send_revision IS NOT NULL)))),
    CONSTRAINT effect_case_kind CHECK (((kind >= 0) AND (kind <= 3))),
    CONSTRAINT review_case_check1 CHECK (((last_send_revision IS NULL) OR ((last_send_revision >= 1) AND (last_send_revision <= revision)))),
    CONSTRAINT review_case_check2 CHECK (((observation IS NULL) = (evidence IS NULL))),
    CONSTRAINT review_case_check3 CHECK (((proof_revision IS NULL) OR (observation = 2))),
    CONSTRAINT review_case_generation_check CHECK ((generation > 0)),
    CONSTRAINT review_case_observation_check CHECK (((observation >= 1) AND (observation <= 3))),
    CONSTRAINT review_case_revision_check CHECK ((revision > 0))
);

CREATE TABLE strategos_recovery.artifact_registration (
    id text NOT NULL,
    reference bytea NOT NULL,
    retain_until timestamp with time zone NOT NULL,
    registered_at timestamp with time zone NOT NULL,
    CONSTRAINT artifact_registration_check CHECK ((retain_until > registered_at)),
    CONSTRAINT artifact_registration_id_check CHECK ((length(id) = 64))
);

CREATE TABLE strategos_recovery.point (
    system_identifier text NOT NULL,
    timeline bigint NOT NULL,
    "position" pg_lsn NOT NULL,
    payload bytea NOT NULL,
    sha256 text NOT NULL,
    retain_until timestamp with time zone NOT NULL,
    sealed_at timestamp with time zone NOT NULL,
    CONSTRAINT point_check CHECK ((retain_until > sealed_at)),
    CONSTRAINT point_sha256_check CHECK ((length(sha256) = 64)),
    CONSTRAINT point_timeline_check CHECK ((timeline > 0))
);

CREATE TABLE strategos_recovery_control.effect_send (
    installation text NOT NULL,
    epoch bigint NOT NULL,
    tenant text NOT NULL,
    scope text NOT NULL,
    effect_id uuid NOT NULL,
    operation_id uuid NOT NULL,
    work_id uuid NOT NULL,
    destination text NOT NULL,
    payload_digest text NOT NULL,
    first_send_at timestamp with time zone NOT NULL,
    replay_until timestamp with time zone NOT NULL,
    send_revision bigint NOT NULL,
    recorded_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT effect_send_send_revision_check CHECK ((send_revision > 0))
);

CREATE TABLE strategos_recovery_control.fence (
    installation text NOT NULL,
    epoch bigint NOT NULL,
    evidence_id text NOT NULL,
    restore_point_id text NOT NULL,
    restored_through timestamp with time zone NOT NULL,
    fenced_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL
);

CREATE TABLE strategos_recovery_control.installation (
    installation text NOT NULL,
    workload_system text NOT NULL,
    epoch bigint NOT NULL,
    phase smallint NOT NULL,
    CONSTRAINT installation_epoch_check CHECK ((epoch > 0)),
    CONSTRAINT installation_phase_check CHECK (((phase >= 0) AND (phase <= 2)))
);

CREATE TABLE strategos_recovery_control.permit (
    id uuid NOT NULL,
    installation text NOT NULL,
    epoch bigint NOT NULL,
    tenant text,
    scope text,
    operation_id uuid NOT NULL,
    mutation smallint NOT NULL,
    disposition smallint DEFAULT 0 NOT NULL,
    started_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    resolved_at timestamp with time zone,
    workload_receipt boolean DEFAULT false NOT NULL,
    CONSTRAINT permit_check CHECK (((tenant IS NULL) = (scope IS NULL))),
    CONSTRAINT permit_disposition_check CHECK (((disposition >= 0) AND (disposition <= 3))),
    CONSTRAINT permit_mutation_check CHECK (((mutation >= 0) AND (mutation <= 4)))
);

CREATE TABLE strategos_recovery_control.quartz_login (
    schema_name name NOT NULL,
    installation text NOT NULL,
    epoch bigint NOT NULL,
    login_oid oid NOT NULL
);

CREATE TABLE strategos_recovery_control.scope (
    installation text NOT NULL,
    epoch bigint NOT NULL,
    tenant text NOT NULL,
    scope text NOT NULL,
    evidence_id text NOT NULL,
    report jsonb NOT NULL,
    cleared boolean NOT NULL,
    observed_through timestamp with time zone NOT NULL
);

CREATE TABLE strategos_recovery_control.scope_observation (
    installation text NOT NULL,
    epoch bigint NOT NULL,
    tenant text NOT NULL,
    scope text NOT NULL,
    evidence_id text NOT NULL,
    report jsonb NOT NULL
);

CREATE TABLE strategos_schedule.archived_occurrence (
    id text NOT NULL COLLATE pg_catalog."C",
    body jsonb NOT NULL
);

CREATE TABLE strategos_schedule.calendar_change (
    service text NOT NULL COLLATE pg_catalog."C",
    tenant text NOT NULL COLLATE pg_catalog."C",
    schedule_key text NOT NULL COLLATE pg_catalog."C",
    sequence bigint NOT NULL,
    kind text NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    generation bigint NOT NULL,
    revision bigint NOT NULL,
    occurrence_id text,
    work_id uuid,
    disposition smallint,
    missed_count bigint,
    missed_policy text,
    history_id uuid NOT NULL,
    CONSTRAINT calendar_change_sequence_check CHECK ((sequence > 0))
);

CREATE TABLE strategos_schedule.capacity (
    service text NOT NULL COLLATE pg_catalog."C",
    schedules_per_tenant integer NOT NULL,
    schedules_per_service integer NOT NULL,
    pending_per_tenant integer NOT NULL,
    pending_per_service integer NOT NULL,
    manual_slots_per_service integer NOT NULL,
    CONSTRAINT capacity_manual_slots_per_service_check CHECK ((manual_slots_per_service > 0)),
    CONSTRAINT capacity_pending_per_service_check CHECK ((pending_per_service > 0)),
    CONSTRAINT capacity_pending_per_tenant_check CHECK ((pending_per_tenant > 0)),
    CONSTRAINT capacity_schedules_per_service_check CHECK ((schedules_per_service > 0)),
    CONSTRAINT capacity_schedules_per_tenant_check CHECK ((schedules_per_tenant > 0))
);

CREATE TABLE strategos_schedule.migration (
    version integer NOT NULL
);

CREATE TABLE strategos_schedule.occurrence (
    id text NOT NULL COLLATE pg_catalog."C",
    service text NOT NULL COLLATE pg_catalog."C",
    tenant text NOT NULL COLLATE pg_catalog."C",
    schedule_key text NOT NULL COLLATE pg_catalog."C",
    generation bigint NOT NULL,
    nominal_at timestamp with time zone NOT NULL,
    deadline timestamp with time zone NOT NULL,
    available_at timestamp with time zone NOT NULL,
    body jsonb NOT NULL,
    disposition smallint DEFAULT 0 NOT NULL,
    lease_token uuid,
    lease_expires_at timestamp with time zone,
    work_id uuid,
    is_manual boolean DEFAULT false NOT NULL,
    archived boolean DEFAULT false NOT NULL,
    delivered_at timestamp with time zone,
    reason text,
    CONSTRAINT occurrence_archive_marker CHECK (((NOT archived) OR ((disposition = 1) AND (work_id IS NOT NULL) AND (body = '{}'::jsonb)))),
    CONSTRAINT occurrence_check CHECK (((lease_token IS NULL) = (lease_expires_at IS NULL))),
    CONSTRAINT occurrence_check1 CHECK (((lease_token IS NULL) OR (disposition = 0))),
    CONSTRAINT occurrence_check2 CHECK (((work_id IS NULL) OR (disposition = 1))),
    CONSTRAINT occurrence_delivered_at CHECK (((delivered_at IS NULL) OR ((disposition = 1) AND (work_id IS NOT NULL)))),
    CONSTRAINT occurrence_disposition_check CHECK (((disposition >= 0) AND (disposition <= 5))),
    CONSTRAINT occurrence_generation_check CHECK ((generation > 0))
);

CREATE TABLE strategos_schedule.portable_handover (
    source_key text NOT NULL COLLATE pg_catalog."C",
    decision uuid NOT NULL,
    request_digest text NOT NULL COLLATE pg_catalog."C",
    service text NOT NULL COLLATE pg_catalog."C",
    tenant text NOT NULL COLLATE pg_catalog."C",
    schedule_key text NOT NULL COLLATE pg_catalog."C",
    cleanup_fenced boolean DEFAULT false NOT NULL
);

CREATE TABLE strategos_schedule.portable_manual_receipt (
    service text NOT NULL COLLATE pg_catalog."C",
    tenant text NOT NULL COLLATE pg_catalog."C",
    schedule_key text NOT NULL COLLATE pg_catalog."C",
    request_id text NOT NULL COLLATE pg_catalog."C",
    original_id text NOT NULL COLLATE pg_catalog."C"
);

CREATE TABLE strategos_schedule.schedule (
    service text NOT NULL COLLATE pg_catalog."C",
    tenant text NOT NULL COLLATE pg_catalog."C",
    schedule_key text NOT NULL COLLATE pg_catalog."C",
    generation bigint NOT NULL,
    fingerprint text NOT NULL,
    next_at timestamp with time zone,
    body jsonb NOT NULL,
    CONSTRAINT schedule_generation_check CHECK ((generation > 0))
);

CREATE TABLE strategos_worker_runner.launch (
    launch_id uuid NOT NULL,
    request jsonb NOT NULL,
    deployment jsonb,
    stopping boolean DEFAULT false NOT NULL,
    tombstone jsonb,
    CONSTRAINT launch_check CHECK ((stopping OR (deployment IS NOT NULL))),
    CONSTRAINT launch_check1 CHECK (((tombstone IS NULL) OR stopping))
);

COPY bifrost_allocator_history.history ("MigrationId", "ProductVersion") FROM stdin;
20261204000002_AllocationAndRetention	10.0.4
20261204000003_WorkflowPending	10.0.4
20261204000004_RecoveryIngress	10.0.4
20261204000005_RecoveryWorkload	10.0.4
20261204000006_FairnessKey	10.0.4
20261204000007_RelaxedPriority	10.0.4
20261204000008_AttemptHistory	10.0.4
20261204000009_WorkSearch	10.0.4
20261204000010_AttemptCompletion	10.0.4
20261204000011_WorkPoolSearch	10.0.4
20261204000012_ExternalRecheck	10.0.4
20261204000013_SupervisionCounts	10.0.4
20261204000014_LeaseProvenance	10.0.4
20261204000015_VirtualPriority	10.0.4
20261204000016_FirstGrantEligibility	10.0.4
20261204000017_WorkHistory	10.0.4
\.

COPY bifrost_catalog_history.history ("MigrationId", "ProductVersion") FROM stdin;
20261204000001_InitialCatalog	10.0.4
\.

COPY bifrost_control_history.history ("MigrationId", "ProductVersion") FROM stdin;
20261204000001_InitialControl	10.0.4
20261204000002_QuartzEpoch	10.0.4
\.

COPY bifrost_effects_history.history ("MigrationId", "ProductVersion") FROM stdin;
20261204000001_Effects	10.0.4
20261204000002_OutcomeEffect	10.0.4
20261204000003_Publication	10.0.4
20261204000004_WorkerOccurrence	10.0.4
\.

COPY bifrost_runner_history.history ("MigrationId", "ProductVersion") FROM stdin;
20261204000001_InitialRunner	10.0.4
\.

COPY bifrost_scheduler_history.history ("MigrationId", "ProductVersion") FROM stdin;
20261204000001_Schema	10.0.4
20261204000002_ManualOccurrenceSchema	10.0.4
20261204000003_ScheduleCapacitySchema	10.0.4
20261204000004_OccurrenceHistorySchema	10.0.4
20261204000005_OccurrenceArchiveSchema	10.0.4
20261204000006_OccurrenceRetentionSchema	10.0.4
20261204000007_PortableHandover	10.0.4
20261204000008_RetainTransferredSchedule	10.0.4
20261204000009_CleanupFence	10.0.4
20261204000010_OccurrenceReason	10.0.4
20261204000011_ScheduleChangeHistory	10.0.4
\.

COPY strategos_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision) FROM stdin;
\.

COPY strategos_allocation.generation (tenant, scope, generation) FROM stdin;
tenant	scope	1
\.

COPY strategos_allocation.ingress_receipt (permit_id, installation, epoch, tenant, scope, operation_id) FROM stdin;
\.

COPY strategos_allocation.intent (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, work_id, admitted_at, lease_id, lease_expires_at, outcome_kind, revision, receipt_replay_until, pruned_at, fairness_key, external_recheck_at, supervisor_waiting, supervisor_retry_at, ever_leased, first_grant_after) FROM stdin;
tenant	00000000-0000-0000-0000-000000000001	scope	1	pool	delivery	\\xabababababababababababababababababababababababababababababababab	original	2026-12-08 21:56:05.923916+00	\N	\N	\N	\N	\N	0	\N	\N	\N	\N	\N	\N	f	\N
\.

COPY strategos_allocation.migration (version) FROM stdin;
2
3
4
5
6
7
8
9
10
11
12
13
14
15
16
17
\.

COPY strategos_allocation.outcome (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, decision_id, expected_revision, actor, decision_reason, recorded_at) FROM stdin;
\.

COPY strategos_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, last_workflow_tenant, fairness_pending, fairness_concurrency, relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes, last_workflow_position, virtual_policy) FROM stdin;
\.

COPY strategos_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission, decision_id, actor, evidence) FROM stdin;
\.

COPY strategos_allocation.workflow_pending (tenant, invocation_id, pool, priority, "position", virtual_time) FROM stdin;
\.

COPY strategos_allocation.workload_receipt (permit_id, installation, epoch, tenant, scope, operation_id, mutation) FROM stdin;
\.

COPY strategos_effects.decision (tenant, decision_id, case_id, case_revision, actor, reason, fingerprint, work_revision, workflow_revision) FROM stdin;
\.

COPY strategos_effects.event (tenant, case_id, revision, recorded_at, lease_id, observation, evidence, proof_revision) FROM stdin;
\.

COPY strategos_effects.migration (version) FROM stdin;
1
2
3
4
\.

COPY strategos_effects.outcome_effect (tenant, scope, generation, invocation_id, work_id, outcome_revision, case_id, case_revision) FROM stdin;
\.

COPY strategos_effects.publication_anchor (tenant, case_id, workflow_id, workflow_revision, workflow_name, workflow_version, graph_digest, activation_id, work_id, outcome_revision) FROM stdin;
\.

COPY strategos_effects.review_case (tenant, scope, generation, invocation_id, case_id, work_id, kind, occurrence_id, item_key, destination, account, adapter_version, payload_digest, replay_ticks, first_send_at, replay_until, last_send_revision, created_at, revision, owner, observation, evidence, proof_revision) FROM stdin;
tenant	scope	1	00000000-0000-0000-0000-000000000001	00000000-0000-0000-0000-000000000002	\N	0	\N	\N	\N	\N	\N	\N	\N	\N	\N	\N	2026-12-07 21:56:05.926109+00	1	\N	\N	\N	\N
\.

COPY strategos_recovery.artifact_registration (id, reference, retain_until, registered_at) FROM stdin;
\.

COPY strategos_recovery.point (system_identifier, timeline, "position", payload, sha256, retain_until, sealed_at) FROM stdin;
source	1	0/CAFE	\\xb0	aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa	2026-12-08 21:56:05.928823+00	2026-12-07 21:56:05.928823+00
\.

COPY strategos_recovery_control.effect_send (installation, epoch, tenant, scope, effect_id, operation_id, work_id, destination, payload_digest, first_send_at, replay_until, send_revision, recorded_at) FROM stdin;
\.

COPY strategos_recovery_control.fence (installation, epoch, evidence_id, restore_point_id, restored_through, fenced_at) FROM stdin;
\.

COPY strategos_recovery_control.installation (installation, workload_system, epoch, phase) FROM stdin;
installation	workload	7	2
\.

COPY strategos_recovery_control.permit (id, installation, epoch, tenant, scope, operation_id, mutation, disposition, started_at, resolved_at, workload_receipt) FROM stdin;
\.

COPY strategos_recovery_control.quartz_login (schema_name, installation, epoch, login_oid) FROM stdin;
\.

COPY strategos_recovery_control.scope (installation, epoch, tenant, scope, evidence_id, report, cleared, observed_through) FROM stdin;
\.

COPY strategos_recovery_control.scope_observation (installation, epoch, tenant, scope, evidence_id, report) FROM stdin;
\.

COPY strategos_schedule.archived_occurrence (id, body) FROM stdin;
\.

COPY strategos_schedule.calendar_change (service, tenant, schedule_key, sequence, kind, recorded_at, generation, revision, occurrence_id, work_id, disposition, missed_count, missed_policy, history_id) FROM stdin;
svc	tenant	schedule	1	Registered	2026-12-07 21:56:05.928124+00	1	0	\N	\N	\N	\N	\N	729b5924-69a0-4e62-bb53-0d2589e8d8b0
\.

COPY strategos_schedule.capacity (service, schedules_per_tenant, schedules_per_service, pending_per_tenant, pending_per_service, manual_slots_per_service) FROM stdin;
\.

COPY strategos_schedule.migration (version) FROM stdin;
1
2
3
4
5
6
7
8
9
10
11
\.

COPY strategos_schedule.occurrence (id, service, tenant, schedule_key, generation, nominal_at, deadline, available_at, body, disposition, lease_token, lease_expires_at, work_id, is_manual, archived, delivered_at, reason) FROM stdin;
\.

COPY strategos_schedule.portable_handover (source_key, decision, request_digest, service, tenant, schedule_key, cleanup_fenced) FROM stdin;
\.

COPY strategos_schedule.portable_manual_receipt (service, tenant, schedule_key, request_id, original_id) FROM stdin;
\.

COPY strategos_schedule.schedule (service, tenant, schedule_key, generation, fingerprint, next_at, body) FROM stdin;
svc	tenant	schedule	1	digest	\N	{}
\.

COPY strategos_worker_runner.launch (launch_id, request, deployment, stopping, tombstone) FROM stdin;
00000000-0000-0000-0000-000000000001	{}	{}	f	\N
\.

SELECT pg_catalog.setval('strategos_allocation.workflow_pending_position_seq', 1, false);

ALTER TABLE ONLY bifrost_allocator_history.history
    ADD CONSTRAINT "PK_history" PRIMARY KEY ("MigrationId");

ALTER TABLE ONLY bifrost_catalog_history.history
    ADD CONSTRAINT "PK_history" PRIMARY KEY ("MigrationId");

ALTER TABLE ONLY bifrost_control_history.history
    ADD CONSTRAINT "PK_history" PRIMARY KEY ("MigrationId");

ALTER TABLE ONLY bifrost_effects_history.history
    ADD CONSTRAINT "PK_history" PRIMARY KEY ("MigrationId");

ALTER TABLE ONLY bifrost_runner_history.history
    ADD CONSTRAINT "PK_history" PRIMARY KEY ("MigrationId");

ALTER TABLE ONLY bifrost_scheduler_history.history
    ADD CONSTRAINT "PK_history" PRIMARY KEY ("MigrationId");

ALTER TABLE ONLY strategos_allocation.attempt_event
    ADD CONSTRAINT attempt_event_outcome_once UNIQUE (tenant, work_id, outcome_revision);

ALTER TABLE ONLY strategos_allocation.attempt_event
    ADD CONSTRAINT attempt_event_pkey PRIMARY KEY (tenant, work_id, sequence);

ALTER TABLE ONLY strategos_allocation.generation
    ADD CONSTRAINT generation_pkey PRIMARY KEY (tenant, scope);

ALTER TABLE ONLY strategos_allocation.ingress_receipt
    ADD CONSTRAINT ingress_receipt_pkey PRIMARY KEY (permit_id);

ALTER TABLE ONLY strategos_allocation.intent
    ADD CONSTRAINT intent_pkey PRIMARY KEY (tenant, invocation_id);

ALTER TABLE ONLY strategos_allocation.intent
    ADD CONSTRAINT intent_tenant_pool_scope_operation_key_key UNIQUE (tenant, pool, scope, operation_key);

ALTER TABLE ONLY strategos_allocation.intent
    ADD CONSTRAINT intent_tenant_work_id_key UNIQUE (tenant, work_id);

ALTER TABLE ONLY strategos_allocation.migration
    ADD CONSTRAINT migration_pkey PRIMARY KEY (version);

ALTER TABLE ONLY strategos_allocation.outcome
    ADD CONSTRAINT outcome_pkey PRIMARY KEY (tenant, work_id, revision);

ALTER TABLE ONLY strategos_allocation.outcome
    ADD CONSTRAINT outcome_tenant_work_id_decision_id_key UNIQUE (tenant, work_id, decision_id);

ALTER TABLE ONLY strategos_allocation.outcome
    ADD CONSTRAINT outcome_tenant_work_id_lease_id_key UNIQUE (tenant, work_id, lease_id);

ALTER TABLE ONLY strategos_allocation.pool
    ADD CONSTRAINT pool_pkey PRIMARY KEY (pool);

ALTER TABLE ONLY strategos_allocation.work_history
    ADD CONSTRAINT work_history_pkey PRIMARY KEY (tenant, work_id, revision);

ALTER TABLE ONLY strategos_allocation.workflow_pending
    ADD CONSTRAINT workflow_pending_pkey PRIMARY KEY (tenant, invocation_id);

ALTER TABLE ONLY strategos_allocation.workload_receipt
    ADD CONSTRAINT workload_receipt_pkey PRIMARY KEY (permit_id);

ALTER TABLE ONLY strategos_effects.decision
    ADD CONSTRAINT decision_pkey PRIMARY KEY (tenant, decision_id);

ALTER TABLE ONLY strategos_effects.event
    ADD CONSTRAINT event_pkey PRIMARY KEY (tenant, case_id, revision);

ALTER TABLE ONLY strategos_effects.migration
    ADD CONSTRAINT migration_pkey PRIMARY KEY (version);

ALTER TABLE ONLY strategos_effects.outcome_effect
    ADD CONSTRAINT outcome_effect_pkey PRIMARY KEY (tenant, work_id, outcome_revision);

ALTER TABLE ONLY strategos_effects.publication_anchor
    ADD CONSTRAINT publication_anchor_pkey PRIMARY KEY (tenant, case_id);

ALTER TABLE ONLY strategos_effects.review_case
    ADD CONSTRAINT review_case_pkey PRIMARY KEY (tenant, case_id);

ALTER TABLE ONLY strategos_effects.review_case
    ADD CONSTRAINT review_case_tenant_invocation_id_occurrence_id_item_key_key UNIQUE (tenant, invocation_id, occurrence_id, item_key);

ALTER TABLE ONLY strategos_recovery.artifact_registration
    ADD CONSTRAINT artifact_registration_pkey PRIMARY KEY (id);

ALTER TABLE ONLY strategos_recovery.point
    ADD CONSTRAINT point_pkey PRIMARY KEY (system_identifier, timeline, "position");

ALTER TABLE ONLY strategos_recovery_control.effect_send
    ADD CONSTRAINT effect_send_pkey PRIMARY KEY (installation, effect_id, send_revision);

ALTER TABLE ONLY strategos_recovery_control.fence
    ADD CONSTRAINT fence_installation_evidence_id_key UNIQUE (installation, evidence_id);

ALTER TABLE ONLY strategos_recovery_control.fence
    ADD CONSTRAINT fence_pkey PRIMARY KEY (installation, epoch);

ALTER TABLE ONLY strategos_recovery_control.installation
    ADD CONSTRAINT installation_pkey PRIMARY KEY (installation);

ALTER TABLE ONLY strategos_recovery_control.permit
    ADD CONSTRAINT permit_pkey PRIMARY KEY (id);

ALTER TABLE ONLY strategos_recovery_control.quartz_login
    ADD CONSTRAINT quartz_login_login_oid_key UNIQUE (login_oid);

ALTER TABLE ONLY strategos_recovery_control.quartz_login
    ADD CONSTRAINT quartz_login_pkey PRIMARY KEY (schema_name, epoch);

ALTER TABLE ONLY strategos_recovery_control.scope_observation
    ADD CONSTRAINT scope_observation_pkey PRIMARY KEY (installation, epoch, tenant, scope, evidence_id);

ALTER TABLE ONLY strategos_recovery_control.scope
    ADD CONSTRAINT scope_pkey PRIMARY KEY (installation, epoch, tenant, scope);

ALTER TABLE ONLY strategos_schedule.archived_occurrence
    ADD CONSTRAINT archived_occurrence_pkey PRIMARY KEY (id);

ALTER TABLE ONLY strategos_schedule.calendar_change
    ADD CONSTRAINT calendar_change_pkey PRIMARY KEY (service, tenant, schedule_key, sequence);

ALTER TABLE ONLY strategos_schedule.capacity
    ADD CONSTRAINT capacity_pkey PRIMARY KEY (service);

ALTER TABLE ONLY strategos_schedule.migration
    ADD CONSTRAINT migration_pkey PRIMARY KEY (version);

ALTER TABLE ONLY strategos_schedule.occurrence
    ADD CONSTRAINT occurrence_pkey PRIMARY KEY (id);

ALTER TABLE ONLY strategos_schedule.portable_handover
    ADD CONSTRAINT portable_handover_decision_key UNIQUE (decision);

ALTER TABLE ONLY strategos_schedule.portable_handover
    ADD CONSTRAINT portable_handover_pkey PRIMARY KEY (source_key);

ALTER TABLE ONLY strategos_schedule.portable_handover
    ADD CONSTRAINT portable_handover_service_tenant_schedule_key_key UNIQUE (service, tenant, schedule_key);

ALTER TABLE ONLY strategos_schedule.portable_manual_receipt
    ADD CONSTRAINT portable_manual_receipt_pkey PRIMARY KEY (service, tenant, schedule_key, request_id);

ALTER TABLE ONLY strategos_schedule.schedule
    ADD CONSTRAINT schedule_pkey PRIMARY KEY (service, tenant, schedule_key);

ALTER TABLE ONLY strategos_worker_runner.launch
    ADD CONSTRAINT launch_pkey PRIMARY KEY (launch_id);

CREATE INDEX intent_open_fairness ON strategos_allocation.intent USING btree (pool, tenant, fairness_key) WHERE ((fairness_key IS NOT NULL) AND (work_id IS NOT NULL) AND (outcome_kind IS NULL));

CREATE INDEX intent_open_pool ON strategos_allocation.intent USING btree (pool, tenant) WHERE ((work_id IS NOT NULL) AND (outcome_kind IS NULL));

CREATE INDEX intent_retained_pool_search ON strategos_allocation.intent USING btree (tenant, pool, admitted_at DESC, work_id DESC) WHERE ((work_id IS NOT NULL) AND (pruned_at IS NULL));

CREATE INDEX intent_retained_scope_search ON strategos_allocation.intent USING btree (tenant, scope, generation, admitted_at, work_id) WHERE ((work_id IS NOT NULL) AND (pruned_at IS NULL));

CREATE INDEX workflow_pending_pool_order ON strategos_allocation.workflow_pending USING btree (pool, tenant, priority DESC, "position");

CREATE INDEX effect_case_visit ON strategos_effects.review_case USING btree (tenant, scope, generation, invocation_id, created_at, case_id);

CREATE INDEX publication_unsettled_destination ON strategos_effects.review_case USING btree (tenant, scope, destination, account, generation, created_at, case_id) WHERE ((kind = 3) AND ((observation IS NULL) OR (observation = 1)));

CREATE INDEX worker_effect_occurrence ON strategos_effects.review_case USING btree (tenant, occurrence_id, item_key) WHERE (kind = ANY (ARRAY[1, 2]));

CREATE INDEX ix_strategos_recovery_effect_send_scope ON strategos_recovery_control.effect_send USING btree (installation, tenant, scope, epoch);

CREATE INDEX ix_strategos_recovery_rewind ON strategos_recovery_control.permit USING btree (installation, tenant, scope, epoch) WHERE (disposition = ANY (ARRAY[0, 1, 3]));

CREATE INDEX ix_strategos_recovery_unsettled ON strategos_recovery_control.permit USING btree (installation, epoch, disposition) WHERE (disposition = ANY (ARRAY[0, 3]));

CREATE INDEX occurrence_history ON strategos_schedule.occurrence USING btree (service, tenant, schedule_key, nominal_at, id);

CREATE INDEX occurrence_hot_delivery_history ON strategos_schedule.occurrence USING btree (service, tenant, schedule_key, is_manual, delivered_at, id) INCLUDE (deadline) WHERE ((disposition = 1) AND (work_id IS NOT NULL) AND (delivered_at IS NOT NULL) AND (NOT archived));

CREATE UNIQUE INDEX occurrences_calendar_identity ON strategos_schedule.occurrence USING btree (service, tenant, schedule_key, generation, nominal_at) WHERE (NOT is_manual);

CREATE INDEX occurrences_manual_pending ON strategos_schedule.occurrence USING btree (service) WHERE (is_manual AND (disposition = 0));

CREATE INDEX occurrences_pending ON strategos_schedule.occurrence USING btree (service, nominal_at, tenant, schedule_key, id) WHERE (disposition = 0);

CREATE INDEX schedule_due ON strategos_schedule.schedule USING btree (service, next_at, tenant, schedule_key) WHERE (next_at IS NOT NULL);

CREATE TRIGGER log_admitted_work AFTER UPDATE OF work_id ON strategos_allocation.intent FOR EACH ROW WHEN (((old.work_id IS NULL) AND (new.work_id IS NOT NULL))) EXECUTE FUNCTION strategos_allocation.log_admitted_work();

CREATE TRIGGER log_inserted_work AFTER INSERT ON strategos_allocation.intent FOR EACH ROW WHEN ((new.work_id IS NOT NULL)) EXECUTE FUNCTION strategos_allocation.log_admitted_work();

CREATE TRIGGER log_work_attempt AFTER INSERT ON strategos_allocation.attempt_event FOR EACH ROW WHEN ((new.kind = ANY (ARRAY[1, 2]))) EXECUTE FUNCTION strategos_allocation.log_work_attempt();

CREATE TRIGGER log_work_outcome AFTER INSERT ON strategos_allocation.outcome FOR EACH ROW EXECUTE FUNCTION strategos_allocation.log_work_outcome();

CREATE TRIGGER remember_lease BEFORE INSERT OR UPDATE OF lease_id, ever_leased ON strategos_allocation.intent FOR EACH ROW EXECUTE FUNCTION strategos_allocation.remember_lease();

CREATE CONSTRAINT TRIGGER log_calendar_change AFTER INSERT OR UPDATE ON strategos_schedule.schedule DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION strategos_schedule.log_calendar_change();

CREATE CONSTRAINT TRIGGER log_occurrence_change AFTER INSERT OR UPDATE ON strategos_schedule.occurrence DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION strategos_schedule.log_occurrence_change();

ALTER TABLE ONLY strategos_allocation.attempt_event
    ADD CONSTRAINT attempt_event_outcome FOREIGN KEY (tenant, work_id, outcome_revision) REFERENCES strategos_allocation.outcome(tenant, work_id, revision);

ALTER TABLE ONLY strategos_allocation.attempt_event
    ADD CONSTRAINT attempt_event_tenant_work_id_fkey FOREIGN KEY (tenant, work_id) REFERENCES strategos_allocation.intent(tenant, work_id);

ALTER TABLE ONLY strategos_allocation.intent
    ADD CONSTRAINT intent_tenant_scope_fkey FOREIGN KEY (tenant, scope) REFERENCES strategos_allocation.generation(tenant, scope);

ALTER TABLE ONLY strategos_allocation.outcome
    ADD CONSTRAINT outcome_tenant_work_id_fkey FOREIGN KEY (tenant, work_id) REFERENCES strategos_allocation.intent(tenant, work_id);

ALTER TABLE ONLY strategos_allocation.work_history
    ADD CONSTRAINT work_history_tenant_work_id_fkey FOREIGN KEY (tenant, work_id) REFERENCES strategos_allocation.intent(tenant, work_id);

ALTER TABLE ONLY strategos_allocation.workflow_pending
    ADD CONSTRAINT workflow_pending_pool_fkey FOREIGN KEY (pool) REFERENCES strategos_allocation.pool(pool);

ALTER TABLE ONLY strategos_allocation.workflow_pending
    ADD CONSTRAINT workflow_pending_tenant_invocation_id_fkey FOREIGN KEY (tenant, invocation_id) REFERENCES strategos_allocation.intent(tenant, invocation_id);

ALTER TABLE ONLY strategos_effects.decision
    ADD CONSTRAINT decision_tenant_case_id_case_revision_fkey FOREIGN KEY (tenant, case_id, case_revision) REFERENCES strategos_effects.event(tenant, case_id, revision);

ALTER TABLE ONLY strategos_effects.event
    ADD CONSTRAINT event_tenant_case_id_fkey FOREIGN KEY (tenant, case_id) REFERENCES strategos_effects.review_case(tenant, case_id);

ALTER TABLE ONLY strategos_effects.outcome_effect
    ADD CONSTRAINT outcome_effect_tenant_case_id_case_revision_fkey FOREIGN KEY (tenant, case_id, case_revision) REFERENCES strategos_effects.event(tenant, case_id, revision);

ALTER TABLE ONLY strategos_effects.outcome_effect
    ADD CONSTRAINT outcome_effect_tenant_invocation_id_fkey FOREIGN KEY (tenant, invocation_id) REFERENCES strategos_allocation.intent(tenant, invocation_id);

ALTER TABLE ONLY strategos_effects.outcome_effect
    ADD CONSTRAINT outcome_effect_tenant_work_id_outcome_revision_fkey FOREIGN KEY (tenant, work_id, outcome_revision) REFERENCES strategos_allocation.outcome(tenant, work_id, revision);

ALTER TABLE ONLY strategos_effects.publication_anchor
    ADD CONSTRAINT publication_anchor_tenant_case_id_fkey FOREIGN KEY (tenant, case_id) REFERENCES strategos_effects.review_case(tenant, case_id);

ALTER TABLE ONLY strategos_effects.publication_anchor
    ADD CONSTRAINT publication_anchor_tenant_work_id_outcome_revision_fkey FOREIGN KEY (tenant, work_id, outcome_revision) REFERENCES strategos_allocation.outcome(tenant, work_id, revision);

ALTER TABLE ONLY strategos_effects.review_case
    ADD CONSTRAINT review_case_tenant_invocation_id_fkey FOREIGN KEY (tenant, invocation_id) REFERENCES strategos_allocation.intent(tenant, invocation_id);

ALTER TABLE ONLY strategos_recovery_control.effect_send
    ADD CONSTRAINT effect_send_installation_fkey FOREIGN KEY (installation) REFERENCES strategos_recovery_control.installation(installation);

ALTER TABLE ONLY strategos_recovery_control.fence
    ADD CONSTRAINT fence_installation_fkey FOREIGN KEY (installation) REFERENCES strategos_recovery_control.installation(installation);

ALTER TABLE ONLY strategos_recovery_control.permit
    ADD CONSTRAINT permit_installation_fkey FOREIGN KEY (installation) REFERENCES strategos_recovery_control.installation(installation);

ALTER TABLE ONLY strategos_recovery_control.quartz_login
    ADD CONSTRAINT quartz_login_installation_fkey FOREIGN KEY (installation) REFERENCES strategos_recovery_control.installation(installation);

ALTER TABLE ONLY strategos_recovery_control.scope
    ADD CONSTRAINT scope_installation_fkey FOREIGN KEY (installation) REFERENCES strategos_recovery_control.installation(installation);

ALTER TABLE ONLY strategos_recovery_control.scope_observation
    ADD CONSTRAINT scope_observation_installation_fkey FOREIGN KEY (installation) REFERENCES strategos_recovery_control.installation(installation);

ALTER TABLE ONLY strategos_schedule.archived_occurrence
    ADD CONSTRAINT archived_occurrence_id_fkey FOREIGN KEY (id) REFERENCES strategos_schedule.occurrence(id);

ALTER TABLE ONLY strategos_schedule.occurrence
    ADD CONSTRAINT occurrence_service_tenant_schedule_key_fkey FOREIGN KEY (service, tenant, schedule_key) REFERENCES strategos_schedule.schedule(service, tenant, schedule_key);

ALTER TABLE ONLY strategos_schedule.portable_manual_receipt
    ADD CONSTRAINT portable_manual_receipt_service_tenant_schedule_key_fkey FOREIGN KEY (service, tenant, schedule_key) REFERENCES strategos_schedule.portable_handover(service, tenant, schedule_key);

REVOKE ALL ON FUNCTION strategos_recovery_control.guard_quartz_mutation() FROM PUBLIC;

REVOKE ALL ON FUNCTION strategos_recovery_control.quartz_issued_epoch(store name) FROM PUBLIC;

