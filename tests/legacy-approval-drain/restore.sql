SET LOCAL client_min_messages TO warning;
-- A fresh disposable schema holds only the historical columns read by the operator.
CREATE SCHEMA IF NOT EXISTS workflow_documents;
CREATE SCHEMA IF NOT EXISTS bifrost_durable;
CREATE TABLE IF NOT EXISTS workflow_documents.mt_doc_workflowrundocument (id uuid PRIMARY KEY, data jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS workflow_documents.mt_doc_workflowapprovaldocument (id uuid PRIMARY KEY, data jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS workflow_documents.mt_doc_workflowvisitdocument (id uuid PRIMARY KEY, data jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS bifrost_durable.workflow_intent
(tenant text, generation_scope text, generation bigint, pool text, operation_key text, invocation_id uuid,
 work_id uuid, allocation_namespace text);
CREATE TABLE IF NOT EXISTS bifrost_durable.workflow_outcome
(tenant text, work_id uuid, revision bigint, state integer);
TRUNCATE workflow_documents.mt_doc_workflowrundocument, workflow_documents.mt_doc_workflowapprovaldocument,
         workflow_documents.mt_doc_workflowvisitdocument, bifrost_durable.workflow_intent, bifrost_durable.workflow_outcome;
CREATE TEMP TABLE capture AS SELECT :'capture'::jsonb AS row;
INSERT INTO workflow_documents.mt_doc_workflowrundocument SELECT (v->>'Id')::uuid,v FROM capture, jsonb_array_elements(row->'runs') v;
INSERT INTO workflow_documents.mt_doc_workflowapprovaldocument SELECT (v->>'Id')::uuid,v FROM capture, jsonb_array_elements(nullif(row->'approvals','null')) v;
INSERT INTO workflow_documents.mt_doc_workflowvisitdocument SELECT (v->>'Id')::uuid,v FROM capture, jsonb_array_elements(nullif(row->'visits','null')) v;
INSERT INTO bifrost_durable.workflow_intent SELECT i.* FROM capture, jsonb_populate_recordset(null::bifrost_durable.workflow_intent,nullif(row->'intents','null')) i;
INSERT INTO bifrost_durable.workflow_outcome SELECT o.* FROM capture, jsonb_populate_recordset(null::bifrost_durable.workflow_outcome,nullif(row->'outcomes','null')) o;
