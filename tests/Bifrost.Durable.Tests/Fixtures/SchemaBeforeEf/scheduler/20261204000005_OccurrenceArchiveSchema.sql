ALTER TABLE bifrost_schedule.occurrence ADD COLUMN archived boolean NOT NULL DEFAULT false;
ALTER TABLE bifrost_schedule.occurrence ADD CONSTRAINT occurrence_archive_marker
    CHECK (NOT archived OR (disposition = 1 AND work_id IS NOT NULL AND body = '{}'::jsonb));
CREATE TABLE bifrost_schedule.archived_occurrence (
    id text COLLATE "C" PRIMARY KEY REFERENCES bifrost_schedule.occurrence (id),
    body jsonb NOT NULL
);

INSERT INTO bifrost_schedule.migration(version) VALUES (5);
