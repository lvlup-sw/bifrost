CREATE SCHEMA strategos_recovery;
CREATE TABLE strategos_recovery.artifact_registration (
    id text PRIMARY KEY, reference bytea NOT NULL, retain_until timestamptz NOT NULL, registered_at timestamptz NOT NULL
);
INSERT INTO strategos_recovery.artifact_registration VALUES ('@RECEIPT@',
    convert_to('{"Scope":"tenant","Kind":6,"Location":"fixture_location","Version":"object_version_1","Size":16,"Sha256":"70ea06053509b85e86aaa7ae9a844c489068f32741581cb6b773af42e272d088","KeyVersion":"key_version_1"}', 'UTF8'), '@RETAIN@', '@REGISTERED@');
