INSERT INTO bifrost_recovery.artifact_registration (id, reference, retain_until, registered_at) VALUES ('@RECEIPT@',
    '\x00'::bytea || convert_to('{"Scope":"tenant","Kind":6,"Location":"fixture_location","Version":"object_version_1","Size":16,"Sha256":"70ea06053509b85e86aaa7ae9a844c489068f32741581cb6b773af42e272d088","KeyVersion":"key_version_1"}', 'UTF8'), '@RETAIN@', '@REGISTERED@');
